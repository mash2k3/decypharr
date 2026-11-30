package debridlink

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

func newTestProvider(t *testing.T, handler http.HandlerFunc) *DebridLink {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get().AllowedExt = []string{"mkv"}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	provider, err := New(config.Debrid{Name: "debridlink", APIKey: "token"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	provider.Host = server.URL
	return provider
}

const listTorrent = `{"id":%q,"status":%d,"downloadPercent":%d,"files":[{"id":"f","name":"a.mkv","size":2000,"downloadUrl":"https://files.example/a"}]}`

// A seeding torrent reports a status other than 100 but is fully downloaded,
// so it must be listed and read as downloaded.
func TestSeedingTorrentIsListed(t *testing.T) {
	provider := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, `{"success":true,"value":[`+listTorrent+`,`+listTorrent+`,`+listTorrent+`],"pagination":{"page":0,"pages":1,"next":-1}}`,
			"seeding", 8, 100, "finished", 100, 100, "downloading", 4, 40)
	})
	torrents, err := provider.GetTorrents()
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, torrent := range torrents {
		ids = append(ids, torrent.Id)
	}
	sort.Strings(ids)
	if fmt.Sprint(ids) != "[finished seeding]" {
		t.Fatalf("listed %v, want [finished seeding]", ids)
	}

	torrent := &types.Torrent{Id: "seeding", Files: map[string]types.File{}}
	provider = newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, `{"success":true,"value":[`+listTorrent+`]}`, "seeding", 8, 100)
	})
	if err := provider.UpdateTorrent(torrent); err != nil {
		t.Fatal(err)
	}
	if torrent.Status != types.TorrentStatusDownloaded {
		t.Fatalf("seeding torrent status = %s, want downloaded", torrent.Status)
	}
}

// A page with no finished torrent must not end the walk, and a page shorter
// than perPage (the API caps it) must not either while pagination says more.
func TestListingWalksEveryPage(t *testing.T) {
	pages := []string{
		`{"success":true,"value":[` + fmt.Sprintf(listTorrent, "busy", 4, 10) + `],"pagination":{"page":0,"pages":3,"next":1}}`,
		`{"success":true,"value":[` + fmt.Sprintf(listTorrent, "one", 100, 100) + `],"pagination":{"page":1,"pages":3,"next":2}}`,
		`{"success":true,"value":[` + fmt.Sprintf(listTorrent, "two", 8, 100) + `],"pagination":{"page":2,"pages":3,"next":-1}}`,
	}
	var requested []string
	provider := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		page := r.URL.Query().Get("page")
		requested = append(requested, page)
		var n int
		_, _ = fmt.Sscan(page, &n)
		if n >= len(pages) {
			_, _ = fmt.Fprint(w, `{"success":true,"value":[]}`)
			return
		}
		_, _ = fmt.Fprint(w, pages[n])
	})
	torrents, err := provider.GetTorrents()
	if err != nil {
		t.Fatal(err)
	}
	if len(torrents) != 2 {
		t.Fatalf("listed %d torrents, want 2", len(torrents))
	}
	if fmt.Sprint(requested) != "[0 1 2]" {
		t.Fatalf("requested pages %v, want [0 1 2]", requested)
	}
}

// Without a pagination object the walk reads on until an empty page.
func TestListingWithoutPagination(t *testing.T) {
	var calls int
	provider := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Query().Get("page") == "0" {
			_, _ = fmt.Fprintf(w, `{"success":true,"value":[`+listTorrent+`]}`, "busy", 4, 10)
			return
		}
		if r.URL.Query().Get("page") == "1" {
			_, _ = fmt.Fprintf(w, `{"success":true,"value":[`+listTorrent+`]}`, "done", 100, 100)
			return
		}
		_, _ = fmt.Fprint(w, `{"success":true,"value":[]}`)
	})
	torrents, err := provider.GetTorrents()
	if err != nil {
		t.Fatal(err)
	}
	if len(torrents) != 1 || torrents[0].Id != "done" || calls != 3 {
		t.Fatalf("torrents=%d calls=%d, want 1 torrent after 3 calls", len(torrents), calls)
	}
}

// premiumLeft is seconds left, not a Unix timestamp.
func TestProfileExpirationFromSecondsLeft(t *testing.T) {
	const left = 25916840 // about 300 days
	provider := newTestProvider(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, `{"success":true,"value":{"username":"u","premiumLeft":%d}}`, left)
	})
	profile, err := provider.GetProfile()
	if err != nil {
		t.Fatal(err)
	}
	want := time.Now().Add(left * time.Second)
	if d := profile.Expiration.Sub(want); d < -time.Minute || d > time.Minute {
		t.Fatalf("expiration = %s, want about %s", profile.Expiration, want)
	}
	if profile.Type != "premium" {
		t.Fatalf("type = %s, want premium", profile.Type)
	}
}
