package reader

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/rs/zerolog"
)

// newMemoryOnlyCache builds a MemoryOnly cache of n 1 MB segments (one buffer
// block each), with DiskPath pointing at an empty folder.
func newMemoryOnlyCache(t *testing.T, n int) (*SegmentCache, string) {
	t.Helper()
	const segSize = 1 << 20
	segs := make([]SegmentMeta, n)
	for i := range segs {
		segs[i] = SegmentMeta{
			MessageID:   fmt.Sprintf("<seg%d@test>", i),
			Number:      i + 1,
			Bytes:       segSize,
			StartOffset: int64(i) * segSize,
			EndOffset:   int64(i+1)*segSize - 1,
		}
	}
	cfg := DefaultConfig()
	cfg.DiskPath = t.TempDir()
	cfg.MemoryOnly = true
	cfg.PrefetchAhead = 1
	cache, err := NewSegmentCache(context.Background(), segs, cfg, &ReaderStats{}, zerolog.Nop())
	if err != nil {
		t.Fatalf("NewSegmentCache: %v", err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	return cache, cfg.DiskPath
}

func TestMemoryOnlyCacheWritesNothingUnderDiskPath(t *testing.T) {
	cache, dir := newMemoryOnlyCache(t, 4)
	data := bytes.Repeat([]byte{3}, 1<<20)
	if err := cache.Put(1, data); err != nil {
		t.Fatal(err)
	}
	got, ok := cache.Get(1)
	if !ok || !bytes.Equal(got, data) {
		t.Fatal("segment not readable from RAM")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("MemoryOnly cache created %d entries under DiskPath", len(entries))
	}
}

func TestMemoryOnlyCacheRefetchesSegmentsPushedOutOfRAM(t *testing.T) {
	// PrefetchAhead 1 gives the 64 MB floor: 64 segments fit, the rest push
	// the oldest out.
	cache, _ := newMemoryOnlyCache(t, 70)
	for i := 0; i < 70; i++ {
		if err := cache.Put(i, bytes.Repeat([]byte{byte(i)}, 1<<20)); err != nil {
			t.Fatal(err)
		}
	}
	if st := SegmentState(cache.states[0].Load()); st != StateEmpty {
		t.Fatalf("oldest segment should be Empty (to re-fetch), got %v", st)
	}
	if _, ok := cache.Get(0); ok {
		t.Fatal("pushed-out segment should not read from the cache")
	}
	if got, ok := cache.Get(69); !ok || got[0] != 69 {
		t.Fatal("newest segment should still be in RAM")
	}
}

func TestMemoryOnlyStreamSize(t *testing.T) {
	const mb = 1 << 20
	if got := memoryOnlyStreamSize(1000*mb, 1000, 1); got != 64*mb {
		t.Fatalf("small read-ahead should use the 64 MB floor, got %d", got/mb)
	}
	if got := memoryOnlyStreamSize(1000*mb, 1000, 100); got != 232*mb {
		t.Fatalf("100 x 1 MB read-ahead: want 2x + 32 MB = 232 MB, got %d", got/mb)
	}
	if got := memoryOnlyStreamSize(1000*mb, 1000, 10000); got != 512*mb {
		t.Fatalf("huge read-ahead should cap at 512 MB, got %d", got/mb)
	}
}
