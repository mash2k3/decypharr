package usenet

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

// Volume order check for files imported before 2.5.33.
//
// Versions before October 2026 could join the volumes of a RAR set with
// scrambled names in the wrong order. New imports are right, but the segment
// maps saved back then still hold the wrong order: every article exists, so
// health checks pass, but the film jumps back and forth at the swapped
// volumes. Each volume's first article still says which volume it is: in the
// RAR5 main header, or in the yEnc name.
//
// CheckVolumeOrder reads that one article per volume; FixVolumes rewrites the
// segment map and downloads nothing. pkg/manager runs them (volumeorder.go).

// Volume order results for one file.
const (
	VolumesOK         = "ok"
	VolumesSwapped    = "swapped"    // every volume is there, in the wrong order: fixable
	VolumesIncomplete = "incomplete" // the RAR header says the file is bigger: data is missing
	VolumesUnknown    = "unknown"    // the volumes can't be told apart
)

var ErrVolumeChanged = errors.New("the import changed since it was checked; check it again")

var errVolumeNumbers = errors.New("volumes have no readable numbers")

const (
	volumeCheckWorkers = 4       // articles at once
	volumeHeaderBytes  = 1 << 16 // decoded bytes kept of an article; RAR headers are at the start
	volumeBackupDir    = "volume_order_backup"
)

// VolumeOrder is the check's result for one file.
type VolumeOrder struct {
	Status, Reason string
	Volumes, Moved int
	// The fix, in segment indexes of the map: [from, to) pairs in their new
	// order, segments left out, and new lengths.
	Order   []int
	Dropped int
	Tail    map[int]int64
}

func (o VolumeOrder) is(status, reason string) VolumeOrder {
	o.Status, o.Reason = status, reason
	return o
}

// VolumeFetcher returns an article's yEnc header and its first decoded bytes.
type VolumeFetcher func(ctx context.Context, messageID string) (*nntp.YencMetadata, error)

// FetchVolumeStart is the VolumeFetcher that asks the usenet servers.
func (u *Usenet) FetchVolumeStart(ctx context.Context, messageID string) (*nntp.YencMetadata, error) {
	if u.headerFetcher != nil {
		return u.headerFetcher(ctx, messageID)
	}
	var meta *nntp.YencMetadata
	err := u.nntp.ExecuteWithFailover(ctx, func(conn *nntp.Connection) error {
		m, e := conn.GetHeaderPrefix(messageID, volumeHeaderBytes)
		meta = m
		return e
	})
	return meta, err
}

// VolumeStarts returns the segments that begin a volume: a volume's header is
// skipped in its first article, and the article before it is usually short.
func VolumeStarts(segs []storage.NZBSegment) []int {
	var full int64
	for _, s := range segs {
		full = max(full, s.SegmentDataStart+s.Bytes)
	}
	out := []int{0}
	for i := 1; i < len(segs); i++ {
		if segs[i].SegmentDataStart > 0 || segs[i-1].SegmentDataStart+segs[i-1].Bytes < full {
			out = append(out, i)
		}
	}
	return out
}

var (
	rePartVolume = regexp.MustCompile(`(?i)\.part0*(\d+)\.rar$`)
	reOldVolume  = regexp.MustCompile(`(?i)\.([r-z])(\d{2})$`)
)

// nameVolume is the 0-based volume number in a RAR volume's name, -1 if none.
func nameVolume(name string) int {
	if m := rePartVolume.FindStringSubmatch(name); m != nil {
		n, err := strconv.Atoi(m[1])
		if err != nil {
			return -1
		}
		return n - 1
	}
	if m := reOldVolume.FindStringSubmatch(name); m != nil {
		n, _ := strconv.Atoi(m[2])
		return int(strings.ToLower(m[1])[0]-'r')*100 + n + 1
	}
	if strings.HasSuffix(strings.ToLower(name), ".rar") {
		return 0
	}
	return -1
}

type volumeBlock struct {
	from, to int   // segments [from, to)
	header   int   // number from the RAR header, -1 if unknown
	name     int   // number from the yEnc name, -1 if unknown
	have     int64 // bytes of the file the map takes from this volume
	want     int64 // bytes of the file the RAR header says it holds, -1 if unknown
	partial  bool  // the first block, begun inside a volume shared with another file
	first    *nntp.YencMetadata
	last     *nntp.YencMetadata
}

// strayPieces finds articles the map uses twice. When a set's last volume was
// sorted too early, the volumes were also cut at the wrong length and the
// difference filled with the start of the next one: a short second use of its
// first article.
func strayPieces(segs []storage.NZBSegment) map[int]bool {
	stray := map[int]bool{}
	best := make(map[string]int, len(segs))
	for i, s := range segs {
		k, dup := best[s.MessageID]
		switch {
		case !dup:
			best[s.MessageID] = i
		case s.Bytes > segs[k].Bytes:
			stray[k], best[s.MessageID] = true, i
		default:
			stray[i] = true
		}
	}
	return stray
}

// contiguous reports whether the segments cover the file from 0 in order.
func contiguous(segs []storage.NZBSegment) bool {
	var off int64
	for _, s := range segs {
		if s.StartOffset != off || s.Bytes <= 0 || s.EndOffset != off+s.Bytes-1 {
			return false
		}
		off += s.Bytes
	}
	return len(segs) > 0
}

// CheckVolumeOrder reads the first article of each volume of one file. Only
// errors worth retrying are returned; everything else is a result.
func CheckVolumeOrder(ctx context.Context, fetch VolumeFetcher, file *storage.NZBFile) (VolumeOrder, error) {
	var out VolumeOrder
	all := file.Segments
	if !contiguous(all) {
		return out.is(VolumesUnknown, "the segment map has holes"), nil
	}
	stray := strayPieces(all)
	var at []int // index in the map of each segment that is kept
	var segs []storage.NZBSegment
	for i, s := range all {
		if !stray[i] {
			at, segs = append(at, i), append(segs, s)
		}
	}
	starts := VolumeStarts(segs)
	if len(starts) == 1 && len(stray) == 0 {
		return out.is(VolumesOK, ""), nil // posted whole, or one volume
	}
	if len(starts) > max(4, len(segs)/4) {
		return out.is(VolumesUnknown, "volume edges can't be told from the map"), nil
	}
	metas := make([]*nntp.YencMetadata, len(starts))
	errs := make([]error, len(starts))
	sem := make(chan struct{}, volumeCheckWorkers)
	var wg sync.WaitGroup
	for i, s := range starts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			metas[i], errs[i] = fetch(ctx, segs[s].MessageID)
		}()
	}
	wg.Wait()
	var blocks []volumeBlock
	var unpacked int64
	encrypted := false
	for i, meta := range metas {
		if errs[i] != nil {
			if nntp.IsArticleNotFoundError(errs[i]) {
				return out.is(VolumesUnknown, "an article is missing; the health check covers it"), nil
			}
			return out, errs[i]
		}
		to := len(segs)
		if i+1 < len(starts) {
			to = starts[i+1]
		}
		b := volumeBlock{from: starts[i], to: to, header: -1, want: -1, name: nameVolume(meta.Name), first: meta, last: meta}
		if meta.Part > 1 {
			// Not a volume's first article: more of the volume before it, or
			// (first block) a file that begins inside a shared volume.
			if n := len(blocks); n > 0 {
				prev := &blocks[n-1]
				if prev.last.Name == meta.Name && prev.last.Size == meta.Size &&
					int64(prev.last.Part)+int64(prev.to-starts[i-1]) == int64(meta.Part) {
					prev.to, prev.last = to, meta
					continue
				}
				return out.is(VolumesUnknown, "a volume starts in the middle"), nil
			}
			b.partial = true
		}
		if number, files, ok := parser.VolumeHeader(meta.Snippet); ok {
			b.header = number
			for _, f := range files {
				if !f.IsDirectory && (len(files) == 1 || f.Name == file.InternalPath || filepath.Base(f.Name) == file.Name) {
					unpacked, b.want = max(unpacked, f.UncompressedSize), f.PackedSize
					encrypted = encrypted || f.IsEncrypted
				}
			}
		}
		blocks = append(blocks, b)
	}
	encrypted = encrypted || file.IsEncrypted
	out.Volumes = len(blocks)
	// Proven: the volumes' headers add up to the whole file, so nothing is
	// missing and each volume's share is known.
	var size, wanted int64
	known := true
	for i := range blocks {
		b := &blocks[i]
		for _, s := range segs[b.from:b.to] {
			b.have += s.Bytes
		}
		if i == 0 && b.partial {
			b.want = b.have // no header; the sum below still has to come out right
		}
		size, wanted, known = size+b.have, wanted+b.want, known && b.want >= 0
	}
	proven := known && (wanted == unpacked || encrypted && wanted > unpacked && wanted-unpacked < 16)
	if !proven && unpacked > size {
		return out.is(VolumesIncomplete, fmt.Sprintf("the RAR header says %d bytes, the file has %d", unpacked, size)), nil
	}
	if len(stray) > 0 && !proven {
		return out.is(VolumesUnknown, "articles used twice, and the RAR headers don't add up"), nil
	}
	tail := map[int]int64{}
	if proven {
		for _, b := range blocks {
			if b.have == b.want {
				continue
			}
			// The volume's last article was cut at the wrong place. Its full
			// length has to exist: every article mapped, inside the volume.
			last := b.to - 1
			n := segs[last].Bytes + b.want - b.have
			if encrypted || n <= 0 || int64(b.to-b.from) != int64(b.first.Total) ||
				segs[b.from].SegmentDataStart+b.want > b.first.Size || segs[last].SegmentDataStart+n > b.first.PartSize {
				return out.is(VolumesUnknown, "a volume's share of the file doesn't match its header"), nil
			}
			tail[at[last]] = n
		}
	}
	change := len(stray) > 0 || len(tail) > 0
	if len(blocks) < 2 && !change {
		return out.is(VolumesOK, ""), nil
	}
	num, err := blockNumbers(blocks)
	if err != nil {
		return out.is(VolumesUnknown, err.Error()), nil
	}
	seen := map[int]bool{}
	sorted := true
	for i, n := range num {
		if seen[n] {
			return out.is(VolumesUnknown, fmt.Sprintf("volume %d is there twice", n+1)), nil
		}
		seen[n] = true
		sorted = sorted && (i == 0 || num[i-1] < n)
	}
	if sorted && !change {
		return out.is(VolumesOK, ""), nil
	}
	order := make([]int, len(num))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(a, b int) bool { return num[order[a]] < num[order[b]] })
	if !proven {
		// A skipped number is harmless when the headers prove the size (posters
		// do skip numbers); without that only a full run of numbers will do,
		// and every volume but the first and last must carry the same amount
		// of data (headers differ by a few bytes).
		if num[order[len(order)-1]]-num[order[0]] != len(num)-1 {
			return out.is(VolumesUnknown, "volume numbers have gaps"), nil
		}
		for i := 2; i < len(order)-1; i++ {
			if d := blocks[order[i]].have - blocks[order[1]].have; d > 256 || d < -256 {
				return out.is(VolumesUnknown, "volumes differ in size"), nil
			}
		}
	}
	for i, k := range order {
		if i != k {
			out.Moved++
		}
		for x := blocks[k].from; x < blocks[k].to; x++ {
			if n := len(out.Order); n > 0 && x > blocks[k].from && out.Order[n-1] == at[x] {
				out.Order[n-1]++
			} else {
				out.Order = append(out.Order, at[x], at[x]+1)
			}
		}
	}
	out.Dropped, out.Tail = len(stray), tail
	return out.is(VolumesSwapped, ""), nil
}

// blockNumbers numbers every block from one source: RAR headers when all have
// one, else yEnc names. A first block that begins inside a shared volume has
// no header; it stays first.
func blockNumbers(blocks []volumeBlock) ([]int, error) {
	for _, of := range []func(volumeBlock) int{
		func(b volumeBlock) int { return b.header }, func(b volumeBlock) int { return b.name }} {
		out := make([]int, len(blocks))
		ok := true
		for i, b := range blocks {
			out[i] = of(b)
			if out[i] < 0 && i == 0 && b.partial {
				continue // stays -1: before every numbered volume
			}
			ok = ok && out[i] >= 0
		}
		if ok {
			return out, nil
		}
	}
	return nil, errVolumeNumbers
}

// ApplyVolumeOrder lays a file's segments out as a check worked out.
func ApplyVolumeOrder(file *storage.NZBFile, o VolumeOrder) error {
	seen := make([]bool, len(file.Segments))
	var out []storage.NZBSegment
	var off int64
	for i := 0; i+1 < len(o.Order); i += 2 {
		for k := o.Order[i]; k < o.Order[i+1]; k++ {
			if k < 0 || k >= len(seen) || seen[k] {
				return ErrVolumeChanged
			}
			seen[k] = true
			s := file.Segments[k]
			if n, ok := o.Tail[k]; ok {
				s.Bytes = n
			}
			s.StartOffset, s.EndOffset = off, off+s.Bytes-1
			off += s.Bytes
			out = append(out, s)
		}
	}
	if len(out) == 0 || len(out)+o.Dropped != len(seen) {
		return ErrVolumeChanged
	}
	if !file.IsEncrypted { // an encrypted file's size is its plaintext's
		file.Size = off
	}
	file.Segments = out
	return nil
}

// IsFileOpen reports whether something reads the file right now.
func (u *Usenet) IsFileOpen(nzoID, filename string) bool {
	e, ok := u.fs.Load(fsKey(nzoID, filename))
	return ok && e.refCount.Load() > 0
}

func volumeBackupPath(id string) string {
	return filepath.Join(config.GetMainPath(), "usenet", volumeBackupDir, id+metaFileExtension)
}

// HasVolumeBackup reports whether a volume fix of this import can be undone.
func (u *Usenet) HasVolumeBackup(id string) bool {
	_, err := os.Stat(volumeBackupPath(id))
	return err == nil
}

// SaveVolumeFix backs the import up, then stores it with its new segment maps.
func (u *Usenet) SaveVolumeFix(nzb *storage.NZB) error {
	data, err := os.ReadFile(u.nzbStorage.metaFilePath(nzb.ID))
	if err != nil {
		return err
	}
	path := volumeBackupPath(nzb.ID)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(path+".tmp", data, 0o644); err != nil {
		return err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	return u.replaceNZB(nzb)
}

// UndoVolumeFix puts the import back as it was before SaveVolumeFix.
func (u *Usenet) UndoVolumeFix(id string) (*storage.NZB, error) {
	backup := &NZBStorage{metaDir: filepath.Dir(volumeBackupPath(id)), logger: u.logger}
	nzb, err := backup.GetNZB(id)
	if err != nil {
		return nil, err
	}
	if err := u.replaceNZB(nzb); err != nil {
		return nil, err
	}
	return nzb, os.Remove(volumeBackupPath(id))
}

func (u *Usenet) replaceNZB(nzb *storage.NZB) error {
	var sum int64
	for i := range nzb.Files {
		sum += nzb.Files[i].Size
	}
	nzb.TotalSize = sum
	if err := u.nzbStorage.AddNZB(nzb); err != nil {
		return err
	}
	for i := range nzb.Files {
		key := fsKey(nzb.ID, nzb.Files[i].Name)
		u.retireEntry(key) // open readers finish on the old map
		u.failedFiles.Delete(key)
	}
	if u.onLayoutFixed != nil {
		u.onLayoutFixed(nzb)
	}
	return nil
}
