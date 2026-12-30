package manager

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// Check for old imports whose RAR volumes were joined in the wrong order
// (what is checked and why: pkg/usenet/volumeorder.go). It only runs when
// asked for over the API. The API is the one of cli_debrid's built-in mount,
// so cli_debrid shows both on the same page.

// More statuses of a file, next to those of the check.
const (
	volumesFixed     = "fixed"
	volumesReplacing = "replacing" // handed to repair
)

var (
	ErrVolumeBusy     = errors.New("the file is being played; try again when it is closed")
	ErrVolumeNotFixed = errors.New("nothing to fix for this file")
	ErrVolumeNoUsenet = errors.New("usenet is not set up")
)

const (
	volumeCheckRate  = 10 << 20         // bytes per second
	volumeCheckQuiet = 30 * time.Second // wait until no file was read for this long
	volumeStateFile  = "volume_order.json"
	volumeRules      = 2   // raised when results saved by older versions can be wrong
	volumeSample     = 200 // imports read to estimate the download
)

// VolumeFile is the result for one file (only files that need attention).
type VolumeFile struct {
	JobID   string `json:"job_id"` // the NZB's id
	Folder  string `json:"folder"`
	File    string `json:"file"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	Volumes int    `json:"volumes,omitempty"`
	Moved   int    `json:"moved,omitempty"`
	Source  int    `json:"source"` // index in the NZB's files
	// The fix (usenet.VolumeOrder); Sum ties it to the segment map.
	Order   []int         `json:"order,omitempty"`
	Dropped int           `json:"dropped,omitempty"`
	Tail    map[int]int64 `json:"tail,omitempty"`
	Sum     string        `json:"sum,omitempty"`
	// CutEnd is only set in API answers (onlyCutEnd).
	CutEnd bool `json:"cut_end,omitempty"`
}

// onlyCutEnd reports whether every volume was in its place and only the file's last
// article is cut short. That is most often what lies after the video, so the
// file plays; the page shouldn't call it "wrong order".
func (f VolumeFile) onlyCutEnd() bool {
	if f.Moved > 0 || f.Dropped > 0 || len(f.Tail) != 1 || len(f.Order) == 0 {
		return false
	}
	_, ok := f.Tail[f.Order[len(f.Order)-1]-1]
	return ok
}

// VolumeRun is the state of the check.
type VolumeRun struct {
	Status    string    `json:"status"` // idle, running, stopped, completed
	Paused    bool      `json:"paused"` // waiting for playback to end
	Total     int       `json:"total"`
	Done      int       `json:"done"`
	Bytes     int64     `json:"bytes"`
	StartedAt time.Time `json:"started_at"`
	EndedAt   time.Time `json:"ended_at"`
}

// VolumeStatus is what the API reports.
type VolumeStatus struct {
	Run      VolumeRun      `json:"run"`
	Migrated int            `json:"migrated"` // imports the check covers
	Checked  int            `json:"checked"`
	Estimate int64          `json:"estimate_bytes"` // download left for the unchecked ones
	Counts   map[string]int `json:"counts"`
	Files    []VolumeFile   `json:"files"`
}

type volumeState struct {
	Run VolumeRun `json:"run"`
	// Rules is the volumeRules the results were made with.
	Rules int `json:"rules"`
	// Old lists the imports that were there when this version first started:
	// later ones have their volumes in order.
	Old     []string                `json:"old"`
	Checked map[string]bool         `json:"checked"`
	Files   map[string][]VolumeFile `json:"files"`
}

// dropOldResults forgets results of 2.5.33, which misread RAR4 headers and
// could say a part is missing from a good file. Fixed files stay, for Undo.
func (s *volumeState) dropOldResults() {
	s.Rules = volumeRules
	s.Checked = map[string]bool{}
	for id, files := range s.Files {
		var fixed []VolumeFile
		for _, f := range files {
			if f.Status == volumesFixed {
				fixed = append(fixed, f)
			}
		}
		if len(fixed) == 0 {
			delete(s.Files, id)
			continue
		}
		s.Files[id], s.Checked[id] = fixed, true
	}
}

type volumeChecker struct {
	fixMu  sync.Mutex // one fix or undo at a time
	mu     sync.Mutex
	st     volumeState
	loaded bool
	cancel context.CancelFunc
	// suspend: a stop for a restart, saved as still running.
	suspend bool
	done    chan struct{} // closed when the run ends
}

func volumeStatePath() string {
	return filepath.Join(config.GetMainPath(), "usenet", volumeStateFile)
}

// openVolumeState loads saved results and resumes a check a restart cut short.
func (m *Manager) openVolumeState() {
	if m.usenet == nil {
		return
	}
	v := &m.volumes
	v.mu.Lock()
	resume := false
	if !v.loaded {
		b, err := os.ReadFile(volumeStatePath())
		if err == nil {
			err = json.Unmarshal(b, &v.st)
		}
		if err != nil {
			if !os.IsNotExist(err) {
				m.logger.Warn().Err(err).Msg("Volume order results unreadable; starting over")
			}
			ids, err := m.usenet.NZBStorage().GetAllNZBIDs()
			if err != nil {
				m.logger.Warn().Err(err).Msg("Volume order check not available")
				v.mu.Unlock()
				return
			}
			v.st = volumeState{Rules: volumeRules, Old: ids, Run: VolumeRun{Status: "idle"}}
			defer func() {
				v.mu.Lock()
				m.saveVolumes()
				v.mu.Unlock()
			}()
		}
		if v.st.Checked == nil {
			v.st.Checked = map[string]bool{}
		}
		if v.st.Files == nil {
			v.st.Files = map[string][]VolumeFile{}
		}
		if v.st.Rules < volumeRules {
			m.logger.Info().Int("imports", len(v.st.Checked)).Msg("Volume order results of an older version dropped; those imports are checked again")
			v.st.dropOldResults()
			m.saveVolumes()
		}
		v.loaded = true
		if resume = v.st.Run.Status == "running"; resume {
			v.st.Run.Status = "stopped"
		}
	}
	v.mu.Unlock()
	if resume {
		_, _ = m.StartVolumeCheck(false)
	}
}

// saveVolumes writes the results; volumes.mu is held.
func (m *Manager) saveVolumes() {
	b, err := json.Marshal(m.volumes.st)
	if err == nil {
		if err = os.WriteFile(volumeStatePath()+".tmp", b, 0o644); err == nil {
			err = os.Rename(volumeStatePath()+".tmp", volumeStatePath())
		}
	}
	if err != nil {
		m.logger.Warn().Err(err).Msg("Saving volume order results failed")
	}
}

// oldImports lists the covered imports that still exist; volumes.mu is held.
func (m *Manager) oldImports() []string {
	ids, err := m.usenet.NZBStorage().GetAllNZBIDs()
	if err != nil {
		return nil
	}
	have := make(map[string]bool, len(ids))
	for _, id := range ids {
		have[id] = true
	}
	var out []string
	for _, id := range m.volumes.st.Old {
		if have[id] {
			out = append(out, id)
		}
	}
	return out
}

// VolumeCheckStatus reports the check and the files needing attention. With
// estimate it also works out roughly what is left to download.
func (m *Manager) VolumeCheckStatus(estimate bool) (VolumeStatus, error) {
	m.openVolumeState()
	v := &m.volumes
	v.mu.Lock()
	if m.usenet == nil || !v.loaded {
		v.mu.Unlock()
		return VolumeStatus{}, ErrVolumeNoUsenet
	}
	out := VolumeStatus{Run: v.st.Run, Counts: map[string]int{}, Files: []VolumeFile{}}
	var left []string
	for _, id := range m.oldImports() {
		out.Migrated++
		if v.st.Checked[id] {
			out.Checked++
		} else {
			left = append(left, id)
		}
		for _, f := range v.st.Files[id] {
			out.Counts[f.Status]++
			f.CutEnd = f.onlyCutEnd()
			f.Order, f.Tail, f.Sum = nil, nil, ""
			out.Files = append(out.Files, f)
		}
	}
	v.mu.Unlock()
	sort.Slice(out.Files, func(a, b int) bool {
		if out.Files[a].Folder != out.Files[b].Folder {
			return out.Files[a].Folder < out.Files[b].Folder
		}
		return out.Files[a].File < out.Files[b].File
	})
	if estimate {
		out.Estimate = m.estimateVolumes(left)
	}
	return out, nil
}

// estimateVolumes reads a sample of the imports: segment maps are big, and a
// library has thousands.
func (m *Manager) estimateVolumes(ids []string) int64 {
	step := max(1, len(ids)/volumeSample)
	var bytes, read int64
	for i := 0; i < len(ids); i += step {
		nzb, err := m.usenet.NZBStorage().GetNZBUncached(ids[i])
		if err != nil {
			continue
		}
		read++
		for _, f := range nzb.Files {
			if !f.IsDeleted && len(f.Segments) > 0 {
				if n := len(usenet.VolumeStarts(f.Segments)); n > 1 {
					bytes += int64(n) * f.Segments[len(f.Segments)/2].Bytes
				}
			}
		}
	}
	if read == 0 {
		return 0
	}
	return int64(float64(bytes) / float64(read) * float64(len(ids)))
}

// StartVolumeCheck checks every covered import not checked yet (all of them
// with again). One run at a time.
func (m *Manager) StartVolumeCheck(again bool) (VolumeRun, error) {
	m.openVolumeState()
	v := &m.volumes
	v.mu.Lock()
	defer v.mu.Unlock()
	if m.usenet == nil || !v.loaded {
		return VolumeRun{}, ErrVolumeNoUsenet
	}
	if v.st.Run.Status == "running" {
		return v.st.Run, nil
	}
	if again {
		v.st.Checked = map[string]bool{}
	}
	var todo []string
	for _, id := range m.oldImports() {
		if !v.st.Checked[id] {
			todo = append(todo, id)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	v.cancel, v.done = cancel, make(chan struct{})
	v.st.Run = VolumeRun{Status: "running", Total: len(todo), StartedAt: time.Now()}
	m.saveVolumes()
	go m.runVolumeCheck(ctx, m.usenet, todo, v.done)
	return v.st.Run, nil
}

// StopVolumeCheck stops a running check; the next start carries on.
func (m *Manager) StopVolumeCheck() bool {
	v := &m.volumes
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.st.Run.Status != "running" || v.cancel == nil {
		return false
	}
	v.cancel()
	return true
}

// suspendVolumeCheck stops the check for a restart; it resumes after it.
func (m *Manager) suspendVolumeCheck() {
	v := &m.volumes
	v.mu.Lock()
	v.suspend = true
	v.mu.Unlock()
	if m.StopVolumeCheck() {
		select {
		case <-v.done:
		case <-time.After(5 * time.Second): // an article is still coming in; closing usenet ends it
		}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.suspend, v.loaded = false, false // read again when usenet is back
}

func (m *Manager) runVolumeCheck(ctx context.Context, u *usenet.Usenet, todo []string, done chan struct{}) {
	defer close(done)
	v := &m.volumes
	var rate volumeRate
	fetch := func(ctx context.Context, id string) (*nntp.YencMetadata, error) {
		m.waitVolumesQuiet(ctx)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		meta, err := u.FetchVolumeStart(ctx, id)
		if err == nil {
			v.mu.Lock()
			v.st.Run.Bytes += int64(meta.PartSize)
			v.mu.Unlock()
			rate.wait(ctx, int64(meta.PartSize))
		}
		return meta, err
	}
	failed := 0
	for i, id := range todo {
		if ctx.Err() != nil {
			break
		}
		files, err := m.checkVolumes(ctx, u, fetch, id)
		if ctx.Err() != nil {
			break
		}
		v.mu.Lock()
		if err == nil {
			failed = 0
			v.st.Checked[id] = true
			delete(v.st.Files, id)
			if len(files) > 0 {
				v.st.Files[id] = files
			}
		} else if !errors.Is(err, usenet.ErrNZBNotFound) {
			failed++
			m.logger.Warn().Err(err).Str("nzo_id", id).Msg("Volume order check failed; it is tried again next run")
		}
		v.st.Run.Done++
		if i%20 == 19 {
			m.saveVolumes()
		}
		v.mu.Unlock()
		if failed >= 20 {
			m.logger.Warn().Msg("Volume order check stopped: the usenet servers keep failing")
			break
		}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.st.Run.EndedAt, v.st.Run.Paused = time.Now(), false
	v.st.Run.Status = "completed"
	if ctx.Err() != nil && v.suspend {
		v.st.Run.Status = "running"
	} else if ctx.Err() != nil || failed >= 20 {
		v.st.Run.Status = "stopped"
	}
	m.saveVolumes()
	m.logger.Info().Str("status", v.st.Run.Status).Int("done", v.st.Run.Done).Int("total", v.st.Run.Total).Msg("Volume order check")
}

// waitVolumesQuiet waits while something is playing.
func (m *Manager) waitVolumesQuiet(ctx context.Context) {
	set := func(p bool) {
		m.volumes.mu.Lock()
		m.volumes.st.Run.Paused = p
		m.volumes.mu.Unlock()
	}
	paused := false
	for ctx.Err() == nil {
		busy := false
		since := utils.NowUnix() - int64(volumeCheckQuiet/time.Second)
		for _, s := range m.GetActiveStreams() {
			// Only DFS streams keep LastActive fresh.
			busy = busy || s.Client != "DFS" || s.LastActive > since
		}
		if !busy {
			break
		}
		if !paused {
			paused = true
			set(true)
		}
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
	if paused {
		set(false)
	}
}

// volumeRate spaces out downloads to volumeCheckRate.
type volumeRate struct {
	mu   sync.Mutex
	next time.Time
}

func (r *volumeRate) wait(ctx context.Context, n int64) {
	r.mu.Lock()
	if now := time.Now(); r.next.Before(now) {
		r.next = now
	}
	r.next = r.next.Add(time.Duration(n * int64(time.Second) / volumeCheckRate))
	d := time.Until(r.next)
	r.mu.Unlock()
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// checkVolumes returns an import's files that need attention.
func (m *Manager) checkVolumes(ctx context.Context, u *usenet.Usenet, fetch usenet.VolumeFetcher, id string) ([]VolumeFile, error) {
	nzb, err := u.NZBStorage().GetNZBUncached(id)
	if err != nil {
		if errors.Is(err, usenet.ErrNZBNotFound) {
			return nil, err
		}
		return nil, nil // unreadable: the health check reports it
	}
	var out []VolumeFile
	for i := range nzb.Files {
		f := &nzb.Files[i]
		if f.IsDeleted || len(f.Segments) == 0 {
			continue
		}
		o, err := usenet.CheckVolumeOrder(ctx, fetch, f)
		if err != nil {
			return nil, err
		}
		if o.Status == usenet.VolumesOK {
			continue
		}
		vf := VolumeFile{JobID: id, Folder: m.nzbFolder(nzb), File: f.Name, Status: o.Status, Reason: o.Reason,
			Volumes: o.Volumes, Moved: o.Moved, Source: i}
		if o.Status == usenet.VolumesSwapped {
			vf.Order, vf.Dropped, vf.Tail, vf.Sum = o.Order, o.Dropped, o.Tail, volumeSum(f)
		}
		out = append(out, vf)
	}
	return out, nil
}

// nzbFolder is the import's folder on the mount.
func (m *Manager) nzbFolder(nzb *storage.NZB) string {
	if entry, err := m.GetEntry(nzb.ID); err == nil && entry != nil {
		return entry.GetFolder()
	}
	return nzb.Name
}

func volumeSum(f *storage.NZBFile) string {
	h := sha256.New()
	for _, s := range f.Segments {
		fmt.Fprintln(h, s.MessageID, s.Bytes, s.SegmentDataStart)
	}
	return hex.EncodeToString(h.Sum(nil)[:12])
}

// ---- fixing ----------------------------------------------------------------

var reNZBID = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// cachedFileDropper is a mount with a disk cache of file contents (DFS).
type cachedFileDropper interface {
	DropCachedFile(entryName, filename string) bool
}

// dropCachedFiles removes the mount's cached bytes of an import's files;
// false when one is open.
func (m *Manager) dropCachedFiles(nzb *storage.NZB) bool {
	d, ok := m.mountManager.(cachedFileDropper)
	if !ok {
		return true
	}
	folder, all := m.nzbFolder(nzb), true
	for _, f := range nzb.Files {
		all = d.DropCachedFile(folder, f.Name) && all
	}
	return all
}

func (m *Manager) volumesBusy(nzb *storage.NZB) bool {
	folder := m.nzbFolder(nzb)
	for _, s := range m.GetActiveStreams() {
		if s.EntryName == folder {
			return true
		}
	}
	for _, f := range nzb.Files {
		if m.usenet.IsFileOpen(nzb.ID, f.Name) {
			return true
		}
	}
	return !m.dropCachedFiles(nzb)
}

func (m *Manager) volumeFiles(id string) ([]VolumeFile, error) {
	m.openVolumeState()
	if m.usenet == nil {
		return nil, ErrVolumeNoUsenet
	}
	if !reNZBID.MatchString(id) || !m.usenet.NZBStorage().Exists(id) {
		return nil, usenet.ErrNZBNotFound
	}
	m.volumes.mu.Lock()
	defer m.volumes.mu.Unlock()
	return append([]VolumeFile(nil), m.volumes.st.Files[id]...), nil
}

// FixVolumes puts an import's swapped volumes in order. The import as it was
// is kept until UndoVolumes.
func (m *Manager) FixVolumes(id string) error {
	m.volumes.fixMu.Lock()
	defer m.volumes.fixMu.Unlock()
	files, err := m.volumeFiles(id)
	if err != nil {
		return err
	}
	nzb, err := m.usenet.NZBStorage().GetNZBUncached(id)
	if err != nil {
		return err
	}
	n := 0
	for _, f := range files {
		if f.Status != usenet.VolumesSwapped {
			continue
		}
		if f.Source >= len(nzb.Files) || volumeSum(&nzb.Files[f.Source]) != f.Sum {
			return usenet.ErrVolumeChanged
		}
		if err := usenet.ApplyVolumeOrder(&nzb.Files[f.Source], usenet.VolumeOrder{Order: f.Order, Dropped: f.Dropped, Tail: f.Tail}); err != nil {
			return err
		}
		n++
	}
	if n == 0 {
		return ErrVolumeNotFixed
	}
	if m.volumesBusy(nzb) {
		return ErrVolumeBusy
	}
	if err := m.usenet.SaveVolumeFix(nzb); err != nil {
		return err
	}
	m.volumesMoved(nzb, usenet.VolumesSwapped, volumesFixed)
	m.logger.Info().Str("nzo_id", id).Int("files", n).Msg("Volumes put in order")
	return nil
}

// UndoVolumes puts a fixed import back as it was before FixVolumes.
func (m *Manager) UndoVolumes(id string) error {
	m.volumes.fixMu.Lock()
	defer m.volumes.fixMu.Unlock()
	if _, err := m.volumeFiles(id); err != nil {
		return err
	}
	if !m.usenet.HasVolumeBackup(id) {
		return ErrVolumeNotFixed
	}
	nzb, err := m.usenet.NZBStorage().GetNZBUncached(id)
	if err != nil {
		return err
	}
	if m.volumesBusy(nzb) {
		return ErrVolumeBusy
	}
	if nzb, err = m.usenet.UndoVolumeFix(id); err != nil {
		return err
	}
	m.volumesMoved(nzb, volumesFixed, usenet.VolumesSwapped)
	return nil
}

// volumesMoved drops what the mount cached meanwhile and saves the results.
func (m *Manager) volumesMoved(nzb *storage.NZB, from, to string) {
	if !m.dropCachedFiles(nzb) {
		m.logger.Warn().Str("nzo_id", nzb.ID).Msg("The file was opened during the volume fix; its cached data may be old until the cache is purged")
	}
	m.setVolumeStatus(nzb.ID, from, to)
}

func (m *Manager) setVolumeStatus(id, from, to string) {
	v := &m.volumes
	v.mu.Lock()
	defer v.mu.Unlock()
	for i := range v.st.Files[id] {
		if v.st.Files[id][i].Status == from {
			v.st.Files[id][i].Status = to
		}
	}
	m.saveVolumes()
}

// ReplaceVolumes hands files with missing data to repair.
func (m *Manager) ReplaceVolumes(id string) error {
	files, err := m.volumeFiles(id)
	if err != nil {
		return err
	}
	entry, err := m.GetEntry(id)
	if err != nil || entry == nil || m.repair == nil {
		return usenet.ErrNZBNotFound
	}
	n := 0
	for _, f := range files {
		if f.Status != usenet.VolumesIncomplete {
			continue
		}
		var size int64
		if ef := entry.Files[f.File]; ef != nil {
			size = ef.Size
		}
		m.repair.markFileBroken(entry, entry.GetFolder(), f.File, "usenet_manifest_invalid", size)
		n++
	}
	if n == 0 {
		return ErrVolumeNotFixed
	}
	m.setVolumeStatus(id, usenet.VolumesIncomplete, volumesReplacing)
	return nil
}
