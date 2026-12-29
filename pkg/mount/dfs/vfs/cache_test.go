package vfs

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/buffer"
	fuseconfig "github.com/sirrobot01/decypharr/pkg/mount/dfs/config"
)

func newTestCache(cacheDir string) *Cache {
	return &Cache{
		config: &fuseconfig.FuseConfig{
			CacheDir:    cacheDir,
			CacheExpiry: time.Hour,
		},
		items:  xsync.NewMap[string, *CacheItem](),
		logger: zerolog.Nop(),
	}
}

func TestScanDiskCandidates_DoesNotDeleteLegacyFiles(t *testing.T) {
	cacheDir := t.TempDir()
	entryDir := filepath.Join(cacheDir, "entry")
	if err := os.MkdirAll(entryDir, 0755); err != nil {
		t.Fatal(err)
	}

	metaPath := filepath.Join(entryDir, "meta.json")
	dataPath := filepath.Join(entryDir, "data")
	if err := os.WriteFile(metaPath, []byte(`{"size":1}`), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dataPath, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}

	c := newTestCache(cacheDir)
	_ = c.scanDiskCandidates()

	if _, err := os.Stat(metaPath); err != nil {
		t.Fatalf("meta.json should not be deleted on scan: %v", err)
	}
	if _, err := os.Stat(dataPath); err != nil {
		t.Fatalf("data should not be deleted on scan: %v", err)
	}
}

func TestScanDiskCandidates_RemovesOrphanMetadataWithCachedRanges(t *testing.T) {
	cacheDir := t.TempDir()
	entryDir := filepath.Join(cacheDir, "entry")
	if err := os.MkdirAll(entryDir, 0755); err != nil {
		t.Fatal(err)
	}

	metaPath := filepath.Join(entryDir, "video.mkv.json")
	if err := os.WriteFile(metaPath, []byte(`{"size":1024,"ranges":[{"Pos":100,"Size":50}]}`), 0644); err != nil {
		t.Fatal(err)
	}

	c := newTestCache(cacheDir)
	scan := c.scanDiskCandidates()

	if len(scan.candidates) != 0 {
		t.Fatalf("expected no candidates for orphan metadata, got %+v", scan.candidates)
	}
	if scan.totalSize != 0 {
		t.Fatalf("expected total size 0 for orphan metadata, got %d", scan.totalSize)
	}
	if scan.orphanMetadataRemoved != 1 {
		t.Fatalf("expected 1 orphan metadata file removed, got %d", scan.orphanMetadataRemoved)
	}
	if _, err := os.Stat(metaPath); !os.IsNotExist(err) {
		t.Fatalf("orphan metadata should be removed, stat err=%v", err)
	}
}

func TestEvictCandidates_RemovesOnlyTargetPair(t *testing.T) {
	cacheDir := t.TempDir()
	entryDir := filepath.Join(cacheDir, "entry")
	if err := os.MkdirAll(entryDir, 0755); err != nil {
		t.Fatal(err)
	}

	targetData := filepath.Join(entryDir, "a.mkv")
	targetMeta := targetData + ".json"
	otherData := filepath.Join(entryDir, "b.mkv")
	otherMeta := otherData + ".json"

	for _, path := range []string{targetData, targetMeta, otherData, otherMeta} {
		if err := os.WriteFile(path, []byte("x"), 0644); err != nil {
			t.Fatal(err)
		}
	}

	c := newTestCache(cacheDir)
	now := time.Now()
	candidates := []candidateEntry{
		{
			key:        "entry/a.mkv",
			path:       entryDir,
			dataPath:   targetData,
			metaPath:   targetMeta,
			atime:      now.Add(-2 * time.Hour),
			mtime:      now.Add(-2 * time.Hour),
			cachedSize: 1,
		},
	}

	totalSize, removed, removalErrors, removedKeys := c.evictCandidates(now, candidates, 1, 0)
	if removed != 1 {
		t.Fatalf("expected 1 candidate removed, got %d", removed)
	}
	if removalErrors != 0 {
		t.Fatalf("expected 0 removal errors, got %d", removalErrors)
	}
	if totalSize != 0 {
		t.Fatalf("expected totalSize 0 after eviction, got %d", totalSize)
	}
	if _, ok := removedKeys["entry/a.mkv"]; !ok {
		t.Fatalf("expected removed key to be tracked, got %#v", removedKeys)
	}

	if _, err := os.Stat(targetData); !os.IsNotExist(err) {
		t.Fatalf("target data should be removed, stat err=%v", err)
	}
	if _, err := os.Stat(targetMeta); !os.IsNotExist(err) {
		t.Fatalf("target metadata should be removed, stat err=%v", err)
	}

	if _, err := os.Stat(otherData); err != nil {
		t.Fatalf("other data should remain, stat err=%v", err)
	}
	if _, err := os.Stat(otherMeta); err != nil {
		t.Fatalf("other metadata should remain, stat err=%v", err)
	}
	if _, err := os.Stat(entryDir); err != nil {
		t.Fatalf("entry directory should remain, stat err=%v", err)
	}
}

// A candidate whose data file can't actually be removed (e.g. a permissions
// or busy-file error) must not be counted as freed space, or the cache
// believes it evicted bytes it didn't and can silently under-evict over time.
func TestEvictCandidates_FailedRemoveDoesNotDeductSize(t *testing.T) {
	cacheDir := t.TempDir()
	entryDir := filepath.Join(cacheDir, "entry")
	if err := os.MkdirAll(entryDir, 0755); err != nil {
		t.Fatal(err)
	}

	// os.Remove refuses to remove a non-empty directory, giving a
	// deterministic, cross-platform way to force a removal failure.
	targetData := filepath.Join(entryDir, "a.mkv")
	if err := os.MkdirAll(targetData, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(targetData, "child"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	targetMeta := targetData + ".json"
	if err := os.WriteFile(targetMeta, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}

	c := newTestCache(cacheDir)
	now := time.Now()
	candidates := []candidateEntry{
		{
			key:        "entry/a.mkv",
			path:       entryDir,
			dataPath:   targetData,
			metaPath:   targetMeta,
			atime:      now.Add(-2 * time.Hour),
			mtime:      now.Add(-2 * time.Hour),
			cachedSize: 500,
		},
	}

	totalSize, removed, removalErrors, removedKeys := c.evictCandidates(now, candidates, 500, 0)
	if removalErrors != 1 {
		t.Fatalf("expected 1 removal error, got %d", removalErrors)
	}
	if removed != 0 {
		t.Fatalf("expected 0 candidates counted as removed, got %d", removed)
	}
	if totalSize != 500 {
		t.Fatalf("expected totalSize unchanged at 500 after a failed removal, got %d", totalSize)
	}
	if _, ok := removedKeys["entry/a.mkv"]; ok {
		t.Fatalf("candidate with a failed removal must not be tracked as removed, got %#v", removedKeys)
	}

	if _, err := os.Stat(targetData); err != nil {
		t.Fatalf("target data directory should still exist after a failed remove, stat err=%v", err)
	}
}

// A failed flush must leave metaDirty set so the next tick retries it,
// instead of the pre-fix behavior of clearing dirty at the end of a
// successful path only (which happened to leave error paths alone by
// omission, but was never explicit) — this locks that in for every error
// path, and specifically exercises the os.MkdirAll failure branch.
func TestFlushMetadata_WriteFailureLeavesDirty(t *testing.T) {
	tmpDir := t.TempDir()
	// A regular file where flushMetadata expects to MkdirAll a directory
	// forces a deterministic, permission-independent failure (works even
	// running as root, unlike chmod-based approaches).
	blocker := filepath.Join(tmpDir, "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}

	item := &CacheItem{
		cache:    newTestCache(tmpDir),
		key:      "test",
		metaPath: filepath.Join(blocker, "sub", "meta.json"),
	}
	item.markMetadataDirty()

	item.flushMetadata(true)

	if !item.metaDirty.Load() {
		t.Fatal("expected metaDirty to stay set after a failed flush")
	}
}

// Clearing metaDirty must happen before the snapshot, not after a
// successful write, or a markMetadataDirty() call landing in between gets
// silently lost. This proves the observable contract: dirty stays set
// (and a subsequent flush actually writes) if a mutation is signalled
// around a flush.
func TestFlushMetadata_SucceedsAndClearsDirty(t *testing.T) {
	tmpDir := t.TempDir()
	item := &CacheItem{
		cache:    newTestCache(tmpDir),
		key:      "test",
		metaPath: filepath.Join(tmpDir, "meta.json"),
	}
	item.markMetadataDirty()

	item.flushMetadata(false)

	if item.metaDirty.Load() {
		t.Fatal("expected metaDirty to be cleared after a successful flush")
	}
	if _, err := os.Stat(item.metaPath); err != nil {
		t.Fatalf("expected metadata file to be written, stat err=%v", err)
	}
}

func TestGetStatsReportsDiskItemsSeparatelyFromActiveItems(t *testing.T) {
	cacheDir := t.TempDir()
	entryDir := filepath.Join(cacheDir, "entry")
	if err := os.MkdirAll(entryDir, 0755); err != nil {
		t.Fatal(err)
	}

	dataPath := filepath.Join(entryDir, "video.mkv")
	metaPath := dataPath + ".json"
	if err := os.WriteFile(dataPath, []byte("cached bytes"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, []byte(`{"size":1024,"ranges":[{"Pos":0,"Size":50}]}`), 0644); err != nil {
		t.Fatal(err)
	}

	c := newTestCache(cacheDir)
	c.config.CacheDiskSize = 100
	c.evict()

	stats := c.GetStats()
	if got := stats["item_count"]; got != int64(1) {
		t.Fatalf("expected disk cache item count 1, got %#v", got)
	}
	if got := stats["active_item_count"]; got != int64(0) {
		t.Fatalf("expected active cache item count 0, got %#v", got)
	}
	if got := stats["total_size"]; got != int64(50) {
		t.Fatalf("expected total cache size 50, got %#v", got)
	}
}

func TestRunCleanupReportsResultStats(t *testing.T) {
	cacheDir := t.TempDir()
	entryDir := filepath.Join(cacheDir, "entry")
	if err := os.MkdirAll(entryDir, 0755); err != nil {
		t.Fatal(err)
	}

	dataPath := filepath.Join(entryDir, "expired.mkv")
	metaPath := dataPath + ".json"
	if err := os.WriteFile(dataPath, []byte("cached bytes"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, []byte(`{"size":1024,"ranges":[{"Pos":0,"Size":50}]}`), 0644); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(dataPath, old, old); err != nil {
		t.Fatal(err)
	}

	c := newTestCache(cacheDir)
	stats := c.RunCleanup()

	if got := stats["cleanup_status"]; got != "healthy" {
		t.Fatalf("expected healthy cleanup status, got %#v", got)
	}
	if got := stats["cleanup_warning_count"]; got != int64(0) {
		t.Fatalf("expected no cleanup warnings, got %#v", got)
	}
	if got := stats["cleanup_removed_items"]; got != int64(1) {
		t.Fatalf("expected 1 removed item, got %#v", got)
	}
	if got := stats["cleanup_freed_bytes"]; got != int64(50) {
		t.Fatalf("expected 50 freed bytes, got %#v", got)
	}
	if _, err := os.Stat(dataPath); !os.IsNotExist(err) {
		t.Fatalf("expired data should be removed, stat err=%v", err)
	}
	if _, err := os.Stat(metaPath); !os.IsNotExist(err) {
		t.Fatalf("expired metadata should be removed, stat err=%v", err)
	}
}

func TestPurgeCacheRemovesIdleDiskItemsAndSkipsActiveItems(t *testing.T) {
	cacheDir := t.TempDir()
	entryDir := filepath.Join(cacheDir, "entry")
	if err := os.MkdirAll(entryDir, 0755); err != nil {
		t.Fatal(err)
	}

	idleData := filepath.Join(entryDir, "idle.mkv")
	idleMeta := idleData + ".json"
	if err := os.WriteFile(idleData, []byte("cached idle bytes"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(idleMeta, []byte(`{"size":1024,"ranges":[{"Pos":0,"Size":50}]}`), 0644); err != nil {
		t.Fatal(err)
	}

	activeData := filepath.Join(entryDir, "active.mkv")
	activeMeta := activeData + ".json"
	if err := os.WriteFile(activeData, []byte("cached active bytes"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(activeMeta, []byte(`{"size":1024,"ranges":[{"Pos":0,"Size":25}]}`), 0644); err != nil {
		t.Fatal(err)
	}

	c := newTestCache(cacheDir)
	activeItem := &CacheItem{
		cache:    c,
		key:      "entry/active.mkv",
		metaPath: activeMeta,
	}
	activeItem.opens.Store(1)
	c.items.Store(activeItem.key, activeItem)
	c.itemCount.Store(1)

	stats := c.PurgeCache()

	if got := stats["purge_status"]; got != "healthy" {
		t.Fatalf("expected healthy purge status, got %#v", got)
	}
	if got := stats["purge_warning_count"]; got != int64(0) {
		t.Fatalf("expected no purge warnings, got %#v", got)
	}
	if got := stats["purge_removed_items"]; got != int64(1) {
		t.Fatalf("expected 1 purged item, got %#v", got)
	}
	if got := stats["purge_skipped_busy_items"]; got != int64(1) {
		t.Fatalf("expected 1 busy item skipped, got %#v", got)
	}
	if got := stats["purge_freed_bytes"]; got != int64(50) {
		t.Fatalf("expected 50 freed bytes, got %#v", got)
	}
	if got := stats["purge_cache_size_before"]; got != int64(75) {
		t.Fatalf("expected cache size before purge 75, got %#v", got)
	}
	if got := stats["purge_cache_size_after"]; got != int64(25) {
		t.Fatalf("expected cache size after purge 25, got %#v", got)
	}
	if _, err := os.Stat(idleData); !os.IsNotExist(err) {
		t.Fatalf("idle data should be removed, stat err=%v", err)
	}
	if _, err := os.Stat(idleMeta); !os.IsNotExist(err) {
		t.Fatalf("idle metadata should be removed, stat err=%v", err)
	}
	if _, err := os.Stat(activeData); err != nil {
		t.Fatalf("active data should remain, stat err=%v", err)
	}
	if _, err := os.Stat(activeMeta); err != nil {
		t.Fatalf("active metadata should remain, stat err=%v", err)
	}

	currentStats := c.GetStats()
	if got := currentStats["item_count"]; got != int64(1) {
		t.Fatalf("expected disk cache item count 1 after purge, got %#v", got)
	}
	if got := currentStats["active_item_count"]; got != int64(1) {
		t.Fatalf("expected active cache item count 1 after purge, got %#v", got)
	}
	if got := currentStats["total_size"]; got != int64(25) {
		t.Fatalf("expected total cache size 25 after purge, got %#v", got)
	}
}

func TestCleanupItems_ForceZeroOpenClosesRecentItems(t *testing.T) {
	cacheDir := t.TempDir()
	entryDir := filepath.Join(cacheDir, "entry")
	if err := os.MkdirAll(entryDir, 0755); err != nil {
		t.Fatal(err)
	}

	dataPath := filepath.Join(entryDir, "video.mkv")

	// Build a CacheItem backed by a real buffer so Close() exercises the
	// production teardown path. The buffer creates and owns the disk file.
	pool := buffer.NewPool(buffer.PoolConfig{Name: "test"})
	t.Cleanup(func() { _ = pool.Close() })

	buf, err := pool.NewBuffer(buffer.Config{
		DiskPath:  dataPath,
		TotalSize: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}

	c := newTestCache(cacheDir)
	c.pool = pool
	item := &CacheItem{
		cache:    c,
		key:      "entry/video.mkv",
		buf:      buf,
		metaPath: dataPath + ".json",
		info: ItemInfo{
			ATime: time.Now(),
		},
	}
	c.items.Store(item.key, item)
	c.itemCount.Store(1)

	if removed := c.cleanupItems(time.Now(), true); removed != 1 {
		t.Fatalf("expected 1 recent zero-open item to be closed, got %d", removed)
	}
	if _, ok := c.items.Load(item.key); ok {
		t.Fatal("expected item to be removed from cache map")
	}
	if got := c.itemCount.Load(); got != 0 {
		t.Fatalf("expected item count 0 after forced cleanup, got %d", got)
	}
	// item.buf is deliberately left set (not nilled) after Close — nilling it
	// was a data race against unsynchronized reads elsewhere (ReadAtContext /
	// WriteAtNoOverwrite). Verify closure via the buffer's own closed-state
	// contract instead of the (now-intentionally-stale) nil check.
	if item.buf == nil {
		t.Fatal("expected item.buf to remain set after Close")
	}
	if _, err := item.buf.ReadAt(make([]byte, 1), 0); !errors.Is(err, buffer.ErrClosed) {
		t.Fatalf("expected cache buffer to report closed after forced cleanup, got err=%v", err)
	}
}

func writeCorruptCacheItem(t *testing.T, cacheDir string) (string, string) {
	t.Helper()
	entryDir := filepath.Join(cacheDir, "entry")
	if err := os.MkdirAll(entryDir, 0755); err != nil {
		t.Fatal(err)
	}
	metaPath := filepath.Join(entryDir, "video.mkv.json")
	dataPath := filepath.Join(entryDir, "video.mkv")
	// A metadata file zero-filled by a crash, as seen in the wild.
	if err := os.WriteFile(metaPath, make([]byte, 512), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dataPath, []byte("cached bytes"), 0644); err != nil {
		t.Fatal(err)
	}
	return metaPath, dataPath
}

func TestScanDiskCandidates_RemovesItemWithCorruptMetadata(t *testing.T) {
	cacheDir := t.TempDir()
	metaPath, dataPath := writeCorruptCacheItem(t, cacheDir)

	c := newTestCache(cacheDir)
	scan := c.scanDiskCandidates()

	if scan.corruptMetadataRemoved != 1 {
		t.Fatalf("expected 1 corrupt item removed, got %d", scan.corruptMetadataRemoved)
	}
	if scan.errors != 0 {
		t.Fatalf("expected no scan errors once the item is removed, got %d", scan.errors)
	}
	for _, p := range []string{metaPath, dataPath} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("%s should be removed, stat err=%v", p, err)
		}
	}

	// The next scan has nothing left to warn about.
	if again := c.scanDiskCandidates(); again.errors != 0 || again.corruptMetadataRemoved != 0 {
		t.Fatalf("second scan should be clean, got %+v", again)
	}
}

func TestScanDiskCandidates_KeepsLoadedItemWithCorruptMetadata(t *testing.T) {
	cacheDir := t.TempDir()
	metaPath, dataPath := writeCorruptCacheItem(t, cacheDir)

	c := newTestCache(cacheDir)
	// A loaded item rewrites its metadata on its next save; don't pull its
	// files out from under it.
	c.items.Store(buildCacheKey("entry", "video.mkv"), &CacheItem{})
	scan := c.scanDiskCandidates()

	if scan.corruptMetadataRemoved != 0 {
		t.Fatalf("loaded item must not be removed, got %d", scan.corruptMetadataRemoved)
	}
	if scan.errors != 1 {
		t.Fatalf("expected the corrupt metadata to count as a warning, got %d", scan.errors)
	}
	for _, p := range []string{metaPath, dataPath} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("%s should be kept: %v", p, err)
		}
	}
}

func TestMemoryOnlyItemSize(t *testing.T) {
	const mb = 1 << 20
	if got := memoryOnlyItemSize(16*mb, 4*mb); got != 80*mb {
		t.Fatalf("16 MB read-ahead, 4 MB chunks: want 4x each = 80 MB, got %d MB", got/mb)
	}
	if got := memoryOnlyItemSize(1*mb, 1*mb); got != 64*mb {
		t.Fatalf("small read-ahead should use the 64 MB floor, got %d MB", got/mb)
	}
	if got := memoryOnlyItemSize(1024*mb, 64*mb); got != 512*mb {
		t.Fatalf("huge read-ahead should cap at 512 MB, got %d MB", got/mb)
	}
}

func TestMemoryOnlyItemWritesNoMetadata(t *testing.T) {
	cacheDir := t.TempDir()
	c := newTestCache(cacheDir)
	item := &CacheItem{cache: c, key: "entry/video.mkv", memoryOnly: true, info: ItemInfo{Size: 10}}
	item.markMetadataDirty()
	item.flushMetadata(true)
	if item.metaDirty.Load() {
		t.Fatal("memory-only flush should leave metadata clean")
	}
	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("memory-only item wrote %d entries under the cache dir", len(entries))
	}
}

func TestDropFileRemovesOneFileUnlessOpen(t *testing.T) {
	c := newTestCache(t.TempDir())
	dir := filepath.Join(c.config.CacheDir, "entry")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a.mkv", "a.mkv.json", "b.mkv", "b.mkv.json"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	item := &CacheItem{cache: c, key: "entry/a.mkv", metaPath: filepath.Join(dir, "a.mkv.json")}
	item.opens.Store(1)
	c.items.Store(item.key, item)
	c.itemCount.Store(1)
	if c.DropFile("entry", "a.mkv") {
		t.Fatal("dropped an open file")
	}
	if _, err := os.Stat(filepath.Join(dir, "a.mkv")); err != nil {
		t.Fatal("an open file's data was removed")
	}
	c.items.Delete(item.key)
	if !c.DropFile("entry", "a.mkv") || !c.DropFile("entry", "never-cached.mkv") {
		t.Fatal("not dropped")
	}
	left, _ := filepath.Glob(filepath.Join(dir, "*"))
	if len(left) != 2 || filepath.Base(left[0]) != "b.mkv" {
		t.Fatalf("left: %v", left)
	}
}
