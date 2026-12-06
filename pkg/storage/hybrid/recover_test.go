package hybrid

import (
	"os"
	"path/filepath"
	"testing"
)

func writeRecords(t *testing.T, path string, keys ...string) {
	t.Helper()
	s, err := New(Config{DataPath: path, SyncInterval: -1})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for _, k := range keys {
		if err := s.Put(k, []byte("value-"+k), &EntryMeta{Provider: "p"}); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func backups(t *testing.T, path string) []string {
	t.Helper()
	m, err := filepath.Glob(path + ".corrupt-*")
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// A process killed mid-append leaves the last record cut short. Opening the
// store must keep the records before it instead of failing outright.
func TestNewRecoversFromTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "provider_metrics.db")
	writeRecords(t, path, "a", "b", "c")

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	full := info.Size()
	if err := os.Truncate(path, full-5); err != nil {
		t.Fatal(err)
	}

	s, err := New(Config{DataPath: path, SyncInterval: -1})
	if err != nil {
		t.Fatalf("open after torn tail: %v", err)
	}
	for _, k := range []string{"a", "b"} {
		if v, err := s.Get(k); err != nil || string(v) != "value-"+k {
			t.Fatalf("get %s = %q, %v", k, v, err)
		}
	}
	if s.Exists("c") {
		t.Fatal("torn record c should be gone")
	}
	if b := backups(t, path); len(b) != 1 {
		t.Fatalf("want one backup of the original file, got %v", b)
	}

	// New writes land right after the last good record and survive a reopen.
	if err := s.Put("d", []byte("value-d"), nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = New(Config{DataPath: path, SyncInterval: -1})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s.Close()
	for _, k := range []string{"a", "b", "d"} {
		if v, err := s.Get(k); err != nil || string(v) != "value-"+k {
			t.Fatalf("after reopen get %s = %q, %v", k, v, err)
		}
	}
	if b := backups(t, path); len(b) != 1 {
		t.Fatalf("clean reopen should not back up again, got %v", b)
	}
}

// Garbage at the end (a record whose lengths point past the file) is cut too.
func TestNewRecoversFromGarbageTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "entries.db")
	writeRecords(t, path, "a", "b")

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0xff, 0xff, 0xff, 0x7f, 1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	f.Close()

	s, err := New(Config{DataPath: path, SyncInterval: -1})
	if err != nil {
		t.Fatalf("open after garbage tail: %v", err)
	}
	defer s.Close()
	if s.Len() != 2 {
		t.Fatalf("want 2 records, got %d", s.Len())
	}
}

func TestNewCleanFileMakesNoBackup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	writeRecords(t, path, "a")
	s, err := New(Config{DataPath: path, SyncInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if b := backups(t, path); len(b) != 0 {
		t.Fatalf("unexpected backup %v", b)
	}
}
