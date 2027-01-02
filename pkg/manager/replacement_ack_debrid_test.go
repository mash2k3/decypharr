package manager

import (
	"errors"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func TestAcknowledgeReplacementClearsDebridFile(t *testing.T) {
	for _, reason := range []string{"hoster_unavailable", "missing_provider_link", "empty_download_link"} {
		t.Run(reason, func(t *testing.T) {
			store, err := storage.NewStorage(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			files := map[string]*storage.File{}
			for _, name := range []string{"extra.mkv", "S01E01.mkv", "S01E02.mkv"} {
				files[name] = &storage.File{Name: name, InfoHash: "hash", Size: 100}
			}
			// extra.mkv was never registered; S01E02 belongs to item 102.
			if err := store.AddOrUpdate(&storage.Entry{
				Protocol: config.ProtocolTorrent, InfoHash: "hash", Name: "Pack", Files: files,
				CliDebridIDs: map[string]int64{"S01E01.mkv": 101, "S01E02.mkv": 102},
			}); err != nil {
				t.Fatal(err)
			}
			record := func(name string, id int64) storage.BrokenFile {
				return storage.BrokenFile{EntryName: "Pack", FileName: name, InfoHash: "hash",
					Protocol: config.ProtocolTorrent, CliDebridID: id, Reason: reason}
			}
			if err := store.SaveEntryHealth(&storage.EntryHealth{
				EntryName: "Pack", Protocol: config.ProtocolTorrent, Status: storage.HealthBroken,
				BrokenFiles: []storage.BrokenFile{record("extra.mkv", 0), record("S01E02.mkv", 102)},
			}); err != nil {
				t.Fatal(err)
			}
			repair := &Repair{manager: &Manager{storage: store}}
			ack := func(name string) (*ReplacementAckResult, error) {
				return repair.AcknowledgeReplacement(ReplacementAckRequest{
					EntryName: "Pack", FileName: name, InfoHash: "hash", CliDebridID: 101, Reason: reason})
			}

			result, err := ack("extra.mkv")
			if err != nil || result.Status != "removed" || result.EntryDeleted {
				t.Fatalf("result = %#v, err = %v", result, err)
			}
			// Another item's file is still refused.
			var ackErr *ReplacementAckError
			if _, err := ack("S01E02.mkv"); !errors.As(err, &ackErr) || ackErr.Code != "stale_target" {
				t.Fatalf("other item's file: err = %v", err)
			}
			item, err := store.GetEntryItem("Pack")
			if err != nil {
				t.Fatal(err)
			}
			if !item.Files["extra.mkv"].Deleted || item.Files["S01E01.mkv"].Deleted || item.Files["S01E02.mkv"].Deleted {
				t.Fatalf("unexpected files: %#v", item.Files)
			}
			health, _ := store.GetEntryHealth("Pack")
			if health == nil || len(health.BrokenFiles) != 1 || health.BrokenFiles[0].FileName != "S01E02.mkv" {
				t.Fatalf("health = %#v", health)
			}
		})
	}
}
