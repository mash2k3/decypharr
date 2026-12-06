package buffer

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func fill(b byte, n int) []byte { return bytes.Repeat([]byte{b}, n) }

func newMemoryOnly(t *testing.T, p *Pool, memSize int64, onEvict func(off, length int64)) (*Buffer, string) {
	t.Helper()
	diskPath := filepath.Join(t.TempDir(), "segments.bin")
	b, err := p.NewBuffer(Config{
		MemorySize: memSize,
		MemoryOnly: true,
		DiskPath:   diskPath,
		TotalSize:  64 * blockSize,
		OnEvict:    onEvict,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b, diskPath
}

func TestMemoryOnlyWritesNothingToDisk(t *testing.T) {
	p := NewPool(PoolConfig{Name: "t"})
	defer p.Close()
	b, diskPath := newMemoryOnly(t, p, 4*blockSize, nil)

	if _, err := b.WriteAt(fill(7, 2*blockSize), 0); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 2*blockSize)
	if _, err := b.ReadAt(got, 0); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if !bytes.Equal(got, fill(7, 2*blockSize)) {
		t.Fatal("read back different bytes")
	}
	if err := b.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(diskPath); !os.IsNotExist(err) {
		t.Fatalf("no disk file should exist, stat err=%v", err)
	}
	if st := b.Stats(); st.Flushes != 0 || st.WritesThrough != 0 {
		t.Fatalf("expected no disk writes, got %+v", st)
	}
}

func TestMemoryOnlyDropsOldestBlockAndReportsIt(t *testing.T) {
	p := NewPool(PoolConfig{Name: "t"})
	defer p.Close()
	var mu sync.Mutex
	var evicted []Range
	b, _ := newMemoryOnly(t, p, 2*blockSize, func(off, length int64) {
		mu.Lock()
		evicted = append(evicted, Range{off, length})
		mu.Unlock()
	})
	defer b.Close()

	for i := 0; i < 3; i++ {
		if _, err := b.WriteAt(fill(byte(i+1), blockSize), int64(i)*blockSize); err != nil {
			t.Fatal(err)
		}
	}

	// The first block was dropped to make room for the third.
	if _, err := b.ReadAt(make([]byte, 10), 0); !errors.Is(err, ErrNotPresent) {
		t.Fatalf("dropped block should read ErrNotPresent, got %v", err)
	}
	if b.HasRange(0, blockSize) {
		t.Fatal("dropped block still reported present")
	}
	got := make([]byte, blockSize)
	if _, err := b.ReadAt(got, 2*blockSize); err != nil || !bytes.Equal(got, fill(3, blockSize)) {
		t.Fatalf("newest block unreadable: %v", err)
	}
	mu.Lock()
	first := append([]Range(nil), evicted...)
	mu.Unlock()
	if len(first) != 1 || first[0] != (Range{0, blockSize}) {
		t.Fatalf("expected one eviction of block 0, got %+v", first)
	}

	// Writing the range again makes it readable again (the caller's re-fetch).
	if _, err := b.WriteAt(fill(9, blockSize), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := b.ReadAt(got, 0); err != nil || !bytes.Equal(got, fill(9, blockSize)) {
		t.Fatalf("re-written block unreadable: %v", err)
	}
}

func TestMemoryOnlyPoolPressureKeepsStreamSize(t *testing.T) {
	// Pool budget of 4 blocks, shared by two streams with room for 8 each.
	p := NewPool(PoolConfig{Name: "t", MemoryBudget: 4 * blockSize})
	defer p.Close()
	a, _ := newMemoryOnly(t, p, 8*blockSize, nil)
	defer a.Close()
	b, _ := newMemoryOnly(t, p, 8*blockSize, nil)
	defer b.Close()

	for i := 0; i < 3; i++ {
		if _, err := a.WriteAt(fill(1, blockSize), int64(i)*blockSize); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		if _, err := b.WriteAt(fill(2, blockSize), int64(i)*blockSize); err != nil {
			t.Fatal(err)
		}
	}
	// a filled 3 of 4; b got 1 free block, then had to swap. b must not
	// have emptied itself, and a keeps its blocks: no cross-stream eviction.
	if got := a.Stats().BlocksInRAM; got != 3 {
		t.Fatalf("stream a lost blocks: %d resident, want 3", got)
	}
	if got := b.Stats().BlocksInRAM; got < 1 {
		t.Fatalf("stream b emptied itself under pool pressure: %d resident", got)
	}
	got := make([]byte, blockSize)
	if _, err := b.ReadAt(got, 2*blockSize); err != nil {
		t.Fatalf("stream b's newest block unreadable: %v", err)
	}
}

func TestMemoryOnlyDiscard(t *testing.T) {
	p := NewPool(PoolConfig{Name: "t"})
	defer p.Close()
	b, _ := newMemoryOnly(t, p, 4*blockSize, nil)
	defer b.Close()
	if _, err := b.WriteAt(fill(5, 2*blockSize), 0); err != nil {
		t.Fatal(err)
	}
	if err := b.Discard(0, blockSize); err != nil {
		t.Fatal(err)
	}
	if b.HasRange(0, blockSize) || !b.HasRange(blockSize, blockSize) {
		t.Fatal("discard removed the wrong range")
	}
	if got := b.Stats().BlocksInRAM; got != 1 {
		t.Fatalf("discarded block still resident: %d blocks", got)
	}
}
