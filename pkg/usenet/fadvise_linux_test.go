//go:build linux

package usenet

import (
	"os"
	"testing"
	"unsafe"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"golang.org/x/sys/unix"
)

// residentPages reports how many of the file's pages are in the page cache.
func residentPages(t *testing.T, path string) int {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	mem, err := unix.Mmap(int(f.Fd()), 0, int(info.Size()), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Munmap(mem)
	page := os.Getpagesize()
	vec := make([]byte, (len(mem)+page-1)/page)
	if _, _, errno := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&mem[0])), uintptr(len(mem)), uintptr(unsafe.Pointer(&vec[0]))); errno != 0 {
		t.Fatal(errno)
	}
	n := 0
	for _, v := range vec {
		if v&1 != 0 {
			n++
		}
	}
	return n
}

func TestGetNZBUncachedDropsMetaFromPageCache(t *testing.T) {
	dir := t.TempDir()
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err == nil && fs.Type == unix.TMPFS_MAGIC {
		t.Skip("tmpfs pages can't be dropped; needs a disk-backed temp dir")
	}

	s := &NZBStorage{metaDir: dir, logger: zerolog.Nop()}
	segs := make([]storage.NZBSegment, 2000)
	for i := range segs {
		segs[i] = storage.NZBSegment{Number: i + 1, MessageID: "part-message-id-long-enough-to-fill-pages@example.invalid", Bytes: 750000}
	}
	nzb := &storage.NZB{ID: "probe", Name: "probe", Files: []storage.NZBFile{{Name: "a.mkv", Segments: segs}}}
	if err := s.AddNZB(nzb); err != nil {
		t.Fatal(err)
	}
	path := s.metaFilePath("probe")
	// Write it back so its pages are clean and can be dropped.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	f.Close()

	got, err := s.GetNZB("probe")
	if err != nil {
		t.Fatal(err)
	}
	if residentPages(t, path) == 0 {
		t.Fatal("GetNZB should leave the file in the page cache")
	}

	got2, err := s.GetNZBUncached("probe")
	if err != nil {
		t.Fatal(err)
	}
	if len(got2.Files) != 1 || len(got2.Files[0].Segments) != len(got.Files[0].Segments) {
		t.Fatalf("uncached read decoded differently: %+v", got2.Files)
	}
	if n := residentPages(t, path); n != 0 {
		t.Fatalf("GetNZBUncached left %d page(s) in the page cache", n)
	}
}
