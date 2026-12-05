package parser

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Tensai75/nzbparser"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/types"
)

// testdata/nested_rar: a stored RAR5 set (x7Qp.part1-2.rar, obfuscated names)
// holding a stored RAR4 scene set (show.e02.1080p-grp.rar/.r00/.r01) that
// holds media.mkv. Made with the Clyde engine's rartest writer and checked
// with 7z. Same layout as URANiME's BD episode NZBs (issue godver3/clyde#632).

const nestedArticle = 32 * 1024

func yencBody(data []byte) string {
	var b strings.Builder
	fmt.Fprintf(&b, "=ybegin line=128 size=%d name=x.bin\r\n", len(data))
	col := 0
	for _, v := range data {
		c := v + 42
		if c == 0 || c == '\n' || c == '\r' || c == '=' || c == '\t' || c == ' ' || c == '.' {
			b.WriteByte('=')
			c += 64
			col++
		}
		b.WriteByte(c)
		col++
		if col >= 128 {
			b.WriteString("\r\n")
			col = 0
		}
	}
	fmt.Fprintf(&b, "\r\n=yend size=%d\r\n.\r\n", len(data))
	return b.String()
}

// articleServer serves BODY <id> from articles.
func articleServer(t *testing.T, articles map[string][]byte) (string, int) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = c.Write([]byte("200 ready\r\n"))
				r := bufio.NewReader(c)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					fields := strings.Fields(strings.TrimSpace(line))
					if len(fields) == 0 {
						continue
					}
					switch strings.ToUpper(fields[0]) {
					case "AUTHINFO":
						if len(fields) > 1 && strings.EqualFold(fields[1], "USER") {
							_, _ = c.Write([]byte("381 more\r\n"))
						} else {
							_, _ = c.Write([]byte("281 ok\r\n"))
						}
					case "BODY":
						id := ""
						if len(fields) > 1 {
							id = strings.Trim(fields[1], "<>")
						}
						data, ok := articles[id]
						if !ok {
							_, _ = c.Write([]byte("430 no such article\r\n"))
							continue
						}
						_, _ = c.Write([]byte("222 0 <" + id + "> body\r\n" + yencBody(data)))
					case "QUIT":
						_, _ = c.Write([]byte("205 bye\r\n"))
						return
					default:
						_, _ = c.Write([]byte("500 what\r\n"))
					}
				}
			}(c)
		}
	}()
	addr := ln.Addr().(*net.TCPAddr)
	return addr.IP.String(), addr.Port
}

// nestedFixture posts the outer volumes as articles and returns the RAR group
// for them, the article store and the media the inner set holds.
func nestedFixture(t *testing.T) (*FileGroup, map[string][]byte, []byte) {
	t.Helper()
	dir := filepath.Join("testdata", "nested_rar")
	media, err := os.ReadFile(filepath.Join(dir, "media.mkv"))
	if err != nil {
		t.Fatal(err)
	}
	articles := map[string][]byte{}
	group := &FileGroup{BaseName: "x7Qp", Type: storage.NZBFileTypeRar, Groups: map[string]struct{}{"alt.binaries.test": {}}}
	var sizes []int64
	for v := 1; v <= 2; v++ {
		vol, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("x7Qp.part%d.rar", v)))
		if err != nil {
			t.Fatal(err)
		}
		file := nzbparser.NzbFile{Filename: fmt.Sprintf("x7Qp.part%d.rar", v), Number: v}
		for i, n := 0, 1; i < len(vol); i, n = i+nestedArticle, n+1 {
			id := fmt.Sprintf("v%ds%d@test", v, n)
			articles[id] = vol[i:min(i+nestedArticle, len(vol))]
			file.Segments = append(file.Segments, nzbparser.NzbSegment{Number: n, Id: id, Bytes: nestedArticle + 1024})
		}
		group.Files = append(group.Files, file)
		sizes = append(sizes, int64(len(vol)))
	}
	group.metadata = &fileAnalysisResult{fileSize: sizes[0], lastFileSize: sizes[1], segmentSize: nestedArticle}
	return group, articles, media
}

func nestedClient(t *testing.T, articles map[string][]byte) *nntp.Client {
	t.Helper()
	host, port := articleServer(t, articles)
	cfg := &config.Config{}
	cfg.Usenet.Providers = []config.UsenetProvider{{Host: host, Port: port, Username: "u", Password: "p", MaxConnections: 4}}
	client, err := nntp.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// readSegments reassembles a file the way the mount serves it: each segment
// is [SegmentDataStart, SegmentDataStart+Bytes) of its article.
func readSegments(t *testing.T, articles map[string][]byte, segs []storage.NZBSegment) []byte {
	t.Helper()
	var out []byte
	for _, s := range segs {
		a, ok := articles[s.MessageID]
		if !ok {
			t.Fatalf("segment names unknown article %q", s.MessageID)
		}
		if s.SegmentDataStart < 0 || s.SegmentDataStart+s.Bytes > int64(len(a)) {
			t.Fatalf("segment window [%d,+%d) outside article %q of %d bytes", s.SegmentDataStart, s.Bytes, s.MessageID, len(a))
		}
		out = append(out, a[s.SegmentDataStart:s.SegmentDataStart+s.Bytes]...)
	}
	return out
}

func TestNestedRARServesTheInnerMedia(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	group, articles, media := nestedFixture(t)
	client := nestedClient(t, articles)
	p := NewParser(client, 4, zerolog.Nop())
	ctx := context.Background()

	outer, err := NewRARParser(client, 4, zerolog.Nop()).Process(ctx, group, "")
	if err != nil {
		t.Fatalf("outer RAR: %v", err)
	}
	if len(outer) != 3 {
		t.Fatalf("outer RAR holds %d files, want the 3 inner volumes", len(outer))
	}

	files := p.unnestRAR(ctx, outer, "", 0)
	if len(files) != 1 {
		names := []string{}
		for _, f := range files {
			names = append(names, f.Name)
		}
		t.Fatalf("after unnesting: %v, want only the inner media", names)
	}
	f := files[0]
	if f.Name != "show.e02.1080p-grp.mkv" || f.FileType != storage.NZBFileTypeMedia || !f.IsStored {
		t.Fatalf("got %q type %v stored %v", f.Name, f.FileType, f.IsStored)
	}
	if f.Size != int64(len(media)) {
		t.Fatalf("size %d, want %d", f.Size, len(media))
	}
	if got := readSegments(t, articles, f.Segments); !bytes.Equal(got, media) {
		t.Fatalf("served bytes differ from the media (%d vs %d bytes)", len(got), len(media))
	}
}

func TestUnnestLeavesOtherFilesAlone(t *testing.T) {
	p := NewParser(nil, 1, zerolog.Nop())
	files := []*storage.NZBFile{
		{Name: "movie.mkv", IsStored: true, FileType: storage.NZBFileTypeMedia, Segments: []storage.NZBSegment{{MessageID: "a", Bytes: 1}}},
		// Compressed or encrypted inner volumes aren't slices of the articles.
		{Name: "x.rar", IsStored: false, Segments: []storage.NZBSegment{{MessageID: "b", Bytes: 1}}},
		{Name: "y.rar", IsStored: true, IsEncrypted: true, Segments: []storage.NZBSegment{{MessageID: "c", Bytes: 1}}},
	}
	got := p.unnestRAR(context.Background(), files, "", 0)
	if len(got) != 3 {
		t.Fatalf("got %d files, want all 3 kept", len(got))
	}
}

func TestSlicedSegmentsCompose(t *testing.T) {
	// A volume cut out of an outer archive: its segments are already windows.
	base := []storage.NZBSegment{
		{MessageID: "a", Bytes: 100, SegmentDataStart: 50},
		{MessageID: "b", Bytes: 200, SegmentDataStart: 0},
	}
	part := &types.RARVolumePart{PartNumber: 0, DataOffset: 80, UnpackedSize: 40}
	got, err := (&RARParser{}).buildSegmentsForVolumePart(part, base, map[int]int64{0: 0})
	if err != nil {
		t.Fatal(err)
	}
	// [80,120) of the volume: 20 bytes from a at 50+80, then 20 from b at 0.
	if len(got) != 2 || got[0].MessageID != "a" || got[0].SegmentDataStart != 130 || got[0].Bytes != 20 ||
		got[1].MessageID != "b" || got[1].SegmentDataStart != 0 || got[1].Bytes != 20 {
		t.Fatalf("got %+v", got)
	}
}

func TestSliceWindow(t *testing.T) {
	d := []byte("0123456789")
	for _, c := range []struct {
		start, n int64
		want     string
	}{{0, 10, "0123456789"}, {3, 4, "3456"}, {8, 5, "89"}, {12, 1, ""}, {-1, 2, "01"}} {
		if got := string(sliceWindow(d, c.start, c.n)); got != c.want {
			t.Errorf("sliceWindow(%d,%d)=%q want %q", c.start, c.n, got, c.want)
		}
	}
}
