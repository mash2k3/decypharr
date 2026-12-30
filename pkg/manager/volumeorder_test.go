package manager

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

const (
	volData = 20_000 // file bytes per RAR volume
	volPart = 4_000  // decoded bytes per article
)

func rarVint(n int) []byte { return binary.AppendUvarint(nil, uint64(n)) }

func rarBlock(fields ...[]byte) []byte {
	body := bytes.Join(fields, nil)
	body = append(rarVint(len(body)), body...)
	return append(binary.LittleEndian.AppendUint32(nil, crc32.ChecksumIEEE(body)), body...)
}

// rarVolumes stores a file in RAR5 volumes; off is where its data starts in each.
func rarVolumes(name string, file []byte) (vols [][]byte, off []int) {
	n := (len(file) + volData - 1) / volData
	for i := 0; i < n; i++ {
		data := file[i*volData : min(len(file), (i+1)*volData)]
		v := []byte("Rar!\x1a\x07\x01\x00")
		if i == 0 {
			v = append(v, rarBlock(rarVint(1), rarVint(0), rarVint(1))...)
		} else {
			v = append(v, rarBlock(rarVint(1), rarVint(0), rarVint(3), rarVint(i))...)
		}
		flags := 2
		if i > 0 {
			flags |= 8
		}
		if i < n-1 {
			flags |= 16
		}
		v = append(v, rarBlock(rarVint(2), rarVint(flags), rarVint(len(data)), rarVint(0), rarVint(len(file)),
			rarVint(0), rarVint(0), rarVint(1), rarVint(len(name)), []byte(name))...)
		off = append(off, len(v))
		v = append(v, data...)
		vols = append(vols, append(v, rarBlock(rarVint(5), rarVint(0), rarVint(0))...))
	}
	return vols, off
}

func yencArticle(name string, vol []byte, k int) string {
	total := (len(vol) + volPart - 1) / volPart
	lo, hi := k*volPart, min(len(vol), (k+1)*volPart)
	var b strings.Builder
	fmt.Fprintf(&b, "=ybegin part=%d total=%d line=128 size=%d name=%s\r\n=ypart begin=%d end=%d\r\n", k+1, total, len(vol), name, lo+1, hi)
	for i, v := range vol[lo:hi] {
		if i > 0 && i%128 == 0 {
			b.WriteString("\r\n")
		}
		if c := v + 42; c == 0 || c == '\n' || c == '\r' || c == '=' || c == '.' {
			b.WriteByte('=')
			b.WriteByte(c + 64)
		} else {
			b.WriteByte(c)
		}
	}
	fmt.Fprintf(&b, "\r\n=yend size=%d part=%d pcrc32=%08x\r\n.\r\n", hi-lo, k+1, crc32.ChecksumIEEE(vol[lo:hi]))
	return b.String()
}

type volumeFixture struct {
	m     *Manager
	asked atomic.Int64 // articles downloaded
	raw   map[string][]byte
}

// newVolumeFixture starts a manager with a usenet server that serves the given
// articles.
func newVolumeFixture(t *testing.T) *volumeFixture {
	t.Helper()
	f := &volumeFixture{raw: map[string][]byte{}}
	articles := map[string]string{}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_, _ = c.Write([]byte("200 ready\r\n"))
				r := bufio.NewReader(c)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					w := append(strings.Fields(line), "", "")
					reply := "500 what\r\n"
					switch strings.ToUpper(w[0]) {
					case "AUTHINFO":
						if reply = "281 ok\r\n"; strings.EqualFold(w[1], "USER") {
							reply = "381 more\r\n"
						}
					case "DATE":
						reply = "111 20261229000000\r\n"
					case "BODY":
						reply = "430 no such article\r\n"
						if a, ok := articles[strings.Trim(w[1], "<>")]; ok {
							f.asked.Add(1)
							reply = "222 body\r\n" + a
						}
					}
					if _, err := c.Write([]byte(reply)); err != nil {
						return
					}
				}
			}()
		}
	}()

	vols, _ := rarVolumes("movie.mkv", volMovie)
	for i, v := range vols {
		for k := 0; k*volPart < len(v); k++ {
			id := fmt.Sprintf("v%d-%d@x", i, k)
			f.raw[id] = v[k*volPart : min(len(v), (k+1)*volPart)]
			articles[id] = yencArticle(fmt.Sprintf("%x", (i+3)*7919), v, k)
		}
	}

	dir := t.TempDir()
	config.SetConfigPath(dir)
	cfg := config.Get()
	old := cfg.Usenet
	t.Cleanup(func() { cfg.Usenet = old })
	addr := ln.Addr().(*net.TCPAddr)
	cfg.Usenet.Providers = []config.UsenetProvider{{Host: "127.0.0.1", Port: addr.Port, MaxConnections: 4, Username: "u", Password: "p"}}
	cfg.Usenet.DiskBufferPath = filepath.Join(dir, "streams")
	u, err := usenet.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = u.Close() })
	store, err := storage.NewStorage(filepath.Join(dir, "db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	f.m = &Manager{storage: store, usenet: u, config: cfg, logger: zerolog.Nop(), activeStreams: xsync.NewMap[string, *ActiveStream]()}
	f.m.repair = &Repair{manager: f.m, logger: zerolog.Nop()}
	u.SetLayoutFixedHook(func(nzb *storage.NZB) { f.m.syncEntryFileSizes(nzb, nzb.TotalSize) })
	return f
}

// volMovie fills 7 volumes, the last one short.
var volMovie = func() []byte {
	b := make([]byte, 130_000)
	rand.New(rand.NewSource(1)).Read(b)
	return b
}()

// add stores the movie as an import with its volumes joined in the given
// order. cut damages it the way old versions did when they sorted the last
// volume too early (order must end "last, second to last"): both lose their
// end, and the start of the second to last follows the last one's start.
func (f *volumeFixture) add(t *testing.T, id string, order []int, cut bool) {
	t.Helper()
	vols, start := rarVolumes("movie.mkv", volMovie)
	var segs []storage.NZBSegment
	var off int64
	put := func(id string, k int, n, at int) {
		segs = append(segs, storage.NZBSegment{Number: k + 1, MessageID: id, Bytes: int64(n), SegmentDataStart: int64(at),
			StartOffset: off, EndOffset: off + int64(n) - 1})
		off += int64(n)
	}
	for p, i := range order {
		end := start[i] + min(volData, len(volMovie)-i*volData)
		for k := 0; k*volPart < len(vols[i]); k++ {
			lo, hi := max(start[i], k*volPart), min(end, (k+1)*volPart)
			if hi <= lo {
				continue
			}
			if cut && hi == end && p >= len(order)-2 {
				hi -= 30
			}
			put(fmt.Sprintf("v%d-%d@x", i, k), k, hi-lo, lo-k*volPart)
			if cut && k == 0 && p == len(order)-2 {
				put(fmt.Sprintf("v%d-0@x", order[p+1]), 0, 700, 0)
			}
		}
	}
	nzb := &storage.NZB{ID: id, Name: "Movie", TotalSize: off, Files: []storage.NZBFile{{NzbID: id, Name: "Renamed.mkv",
		InternalPath: "movie.mkv", Size: off, Segments: segs, FileType: storage.NZBFileTypeRar, IsStored: true}}}
	if err := f.m.usenet.NZBStorage().AddNZB(nzb); err != nil {
		t.Fatal(err)
	}
	if err := f.m.storage.AddOrUpdate(&storage.Entry{Protocol: config.ProtocolNZB, InfoHash: id, Name: id, Size: off, Bytes: off,
		Files: map[string]*storage.File{"Renamed.mkv": {Name: "Renamed.mkv", InfoHash: id, Size: off}}}); err != nil {
		t.Fatal(err)
	}
}

// read is what the mount would serve.
func (f *volumeFixture) read(t *testing.T, id string) []byte {
	t.Helper()
	nzb, err := f.m.usenet.NZBStorage().GetNZBUncached(id)
	if err != nil {
		t.Fatal(err)
	}
	var out []byte
	for _, s := range nzb.Files[0].Segments {
		if s.StartOffset != int64(len(out)) {
			t.Fatalf("hole at %d", len(out))
		}
		out = append(out, f.raw[s.MessageID][s.SegmentDataStart:s.SegmentDataStart+s.Bytes]...)
	}
	if int64(len(out)) != nzb.Files[0].Size {
		t.Fatalf("size %d, segments hold %d", nzb.Files[0].Size, len(out))
	}
	return out
}

func (f *volumeFixture) check(t *testing.T) map[string]VolumeFile {
	t.Helper()
	if _, err := f.m.StartVolumeCheck(true); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		st, err := f.m.VolumeCheckStatus(false)
		if err != nil {
			t.Fatal(err)
		}
		if st.Run.Status == "completed" {
			out := map[string]VolumeFile{}
			for _, x := range st.Files {
				out[x.JobID] = x
			}
			return out
		}
	}
	t.Fatal("check never finished")
	return nil
}

func TestOldImportsWithSwappedVolumes(t *testing.T) {
	f := newVolumeFixture(t)
	f.add(t, "good", []int{0, 1, 2, 3, 4, 5, 6}, false)
	f.add(t, "swapped", []int{0, 1, 3, 2, 4, 5, 6}, false)
	f.add(t, "cut", []int{0, 1, 2, 3, 4, 6, 5}, true)
	f.add(t, "missing", []int{0, 1, 2, 4, 5, 6}, false)
	st, err := f.m.VolumeCheckStatus(true)
	if err != nil || st.Migrated != 4 || st.Run.Status != "idle" || st.Estimate < 20*volPart || st.Estimate > 40*volPart {
		t.Fatalf("before: %v %+v", err, st)
	}
	f.add(t, "new", []int{0, 1, 3, 2, 4, 5, 6}, false) // imported after this version first started: not covered

	got := f.check(t)
	if len(got) != 3 || got["swapped"].Status != usenet.VolumesSwapped || got["cut"].Status != usenet.VolumesSwapped ||
		got["missing"].Status != usenet.VolumesIncomplete || got["swapped"].File != "Renamed.mkv" || got["swapped"].Folder != "swapped" {
		t.Fatalf("found: %+v", got)
	}

	for _, id := range []string{"swapped", "cut"} {
		broken := f.read(t, id)
		stream := f.m.registerStream(id, "Renamed.mkv", 1, "nzb", "", "DFS")
		if err := f.m.FixVolumes(id); err != ErrVolumeBusy {
			t.Fatalf("%s fixed while playing: %v", id, err)
		}
		f.m.activeStreams.Delete(stream)
		asked := f.asked.Load()
		if err := f.m.FixVolumes(id); err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		if f.asked.Load() != asked {
			t.Fatal("a fix must not download anything")
		}
		if !bytes.Equal(f.read(t, id), volMovie) {
			t.Fatalf("%s: still wrong after the fix", id)
		}
		if e, _ := f.m.GetEntry(id); e.Files["Renamed.mkv"].Size != int64(len(volMovie)) || e.Size != int64(len(volMovie)) {
			t.Fatalf("%s: the mount shows the wrong size: %+v", id, e.Files["Renamed.mkv"])
		}
		if err := f.m.FixVolumes(id); err != ErrVolumeNotFixed {
			t.Fatalf("second fix: %v", err)
		}
		if err := f.m.UndoVolumes(id); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(f.read(t, id), broken) {
			t.Fatal("undo didn't bring the old map back")
		}
		if err := f.m.FixVolumes(id); err != nil {
			t.Fatal(err)
		}
	}

	if err := f.m.ReplaceVolumes("swapped"); err != ErrVolumeNotFixed {
		t.Fatalf("a file with nothing missing was sent to repair: %v", err)
	}
	if err := f.m.ReplaceVolumes("missing"); err != nil {
		t.Fatal(err)
	}
	if h, _ := f.m.storage.GetEntryHealth("missing"); h == nil || len(h.BrokenFiles) != 1 || h.BrokenFiles[0].Reason != "usenet_manifest_invalid" {
		t.Fatalf("not handed to repair: %+v", h)
	}
	if err := f.m.FixVolumes("../x"); err != usenet.ErrNZBNotFound {
		t.Fatalf("bad id: %v", err)
	}
	if got := f.check(t); len(got) != 1 || got["missing"].Status != usenet.VolumesIncomplete {
		t.Fatalf("second check: %+v", got)
	}
}

// An import that only lost the end of its last article is told apart from one
// with volumes out of order, and the same fix gives the end back.
func TestOldImportWithOnlyItsEndCut(t *testing.T) {
	f := newVolumeFixture(t)
	f.add(t, "end", []int{0, 1, 2, 3, 4, 5, 6}, false)
	f.add(t, "swapped", []int{0, 1, 3, 2, 4, 5, 6}, false)
	nzb, err := f.m.usenet.NZBStorage().GetNZBUncached("end")
	if err != nil {
		t.Fatal(err)
	}
	file := &nzb.Files[0]
	last := &file.Segments[len(file.Segments)-1]
	last.Bytes, last.EndOffset, file.Size = last.Bytes-30, last.EndOffset-30, file.Size-30
	if err := f.m.usenet.NZBStorage().AddNZB(nzb); err != nil {
		t.Fatal(err)
	}
	got := f.check(t)
	if x := got["end"]; x.Status != usenet.VolumesSwapped || !x.CutEnd || x.Tail != nil {
		t.Fatalf("cut end: %+v", x)
	}
	if x := got["swapped"]; x.Status != usenet.VolumesSwapped || x.CutEnd {
		t.Fatalf("swapped: %+v", x)
	}
	if err := f.m.FixVolumes("end"); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(f.read(t, "end"), volMovie) {
		t.Fatal("the end is still missing after the fix")
	}
}

// A check cut short by a restart carries on, without repeating imports.
func TestVolumeCheckResumes(t *testing.T) {
	f := newVolumeFixture(t)
	f.add(t, "one", []int{0, 1, 3, 2, 4, 5, 6}, false)
	f.check(t)
	asked := f.asked.Load()
	f.m.volumes.mu.Lock()
	f.m.volumes.st.Run.Status = "running"
	f.m.saveVolumes()
	f.m.volumes.loaded = false
	f.m.volumes.st = volumeState{}
	f.m.volumes.mu.Unlock()
	f.m.openVolumeState()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		st, err := f.m.VolumeCheckStatus(false)
		if err == nil && st.Run.Status == "completed" {
			if len(st.Files) != 1 {
				t.Fatalf("results lost: %+v", st)
			}
			break
		}
		if time.Now().After(end) {
			t.Fatalf("didn't resume: %v %+v", err, st)
		}
	}
	if f.asked.Load() != asked {
		t.Fatal("a finished import was checked again")
	}
	if _, err := os.Stat(volumeStatePath()); err != nil {
		t.Fatal(err)
	}
}

func TestVolumeCheckWaitsForPlayback(t *testing.T) {
	f := newVolumeFixture(t)
	f.add(t, "one", []int{0, 1, 3, 2, 4, 5, 6}, false)
	f.m.registerStream("Other", "x.mkv", 1, "nzb", "", "DFS")
	if _, err := f.m.StartVolumeCheck(false); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)
	if st, _ := f.m.VolumeCheckStatus(false); !st.Run.Paused || f.asked.Load() != 0 {
		t.Fatalf("checked during playback: %+v", st.Run)
	}
	f.m.suspendVolumeCheck() // a restart: saved as running, so it resumes
	if b, _ := os.ReadFile(volumeStatePath()); !bytes.Contains(b, []byte(`"status":"running"`)) {
		t.Fatalf("a restart would forget the check: %s", b)
	}
}

func TestOldVolumeResultsAreCheckedAgain(t *testing.T) {
	st := volumeState{
		Checked: map[string]bool{"ok": true, "bad": true, "handed": true, "mixed": true},
		Files: map[string][]VolumeFile{
			"bad":    {{Status: usenet.VolumesIncomplete}},
			"handed": {{Status: volumesReplacing}},
			"mixed":  {{File: "a", Status: volumesFixed}, {File: "b", Status: usenet.VolumesUnknown}},
		},
	}
	st.dropOldResults()
	if len(st.Checked) != 1 || !st.Checked["mixed"] {
		t.Errorf("checked: %v", st.Checked)
	}
	if len(st.Files) != 1 || len(st.Files["mixed"]) != 1 || st.Files["mixed"][0].File != "a" {
		t.Errorf("files: %v", st.Files)
	}
	if st.Rules != volumeRules {
		t.Errorf("rules: %d", st.Rules)
	}
}
