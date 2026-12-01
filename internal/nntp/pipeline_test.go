package nntp

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/textproto"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	nntpyenc "github.com/sirrobot01/decypharr/internal/nntp/yenc"
)

// Two answers already back to back in the reader (pipelining): decoding the
// first must leave the second whole. The decoders buffer ahead; reading the
// connection directly they swallowed it.
func TestStreamBodyLeavesTheNextAnswerInTheReader(t *testing.T) {
	for _, pureGo := range []bool{false, true} {
		t.Run(fmt.Sprintf("pureGo=%v", pureGo), func(t *testing.T) {
			original := nntpyenc.UsePureGo
			nntpyenc.UsePureGo = pureGo
			defer func() { nntpyenc.UsePureGo = original }()
			payloads := [][]byte{bytes.Repeat([]byte("first-article-"), 3000), bytes.Repeat([]byte("second-article-"), 3000)}
			clientSide, serverSide := net.Pipe()
			reader := bufio.NewReaderSize(clientSide, 256*1024)
			conn := &Connection{conn: clientSide, reader: reader, text: textproto.NewReader(reader),
				writer: bufio.NewWriter(clientSide), logger: zerolog.Nop()}
			t.Cleanup(func() { _ = clientSide.Close(); _ = serverSide.Close() })
			go func() {
				r := bufio.NewReader(serverSide)
				if _, err := r.ReadString('\n'); err != nil {
					return
				}
				both := "222 0 <a> body\r\n" + yencTestBody(payloads[0]) + "222 0 <b> body\r\n" + yencTestBody(payloads[1])
				_, _ = io.WriteString(serverSide, both) // both answers in one write
				_, _ = r.ReadString('\n')               // the second BODY
			}()
			for i, want := range payloads {
				var out bytes.Buffer
				if _, err := conn.StreamBody(fmt.Sprintf("art-%d", i), &out); err != nil {
					t.Fatalf("article %d: %v", i, err)
				}
				if !bytes.Equal(out.Bytes(), want) {
					t.Fatalf("article %d: wrong bytes", i)
				}
			}
		})
	}
}

// pipeServer answers BODY <id> with id's article after delay; ids in drop
// make it close the connection instead.
type pipeServer struct {
	host    string
	port    int
	accepts atomic.Int64
	mu      sync.Mutex
	arts    map[string][]byte
	drop    map[string]bool
	delay   time.Duration
	// maxQueued: most BODY commands received but not yet answered on one
	// connection at once (2+ = requests really overlapped).
	maxQueued atomic.Int64
}

func startPipeServer(t *testing.T, delay time.Duration, arts map[string][]byte) *pipeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	s := &pipeServer{arts: arts, drop: map[string]bool{}, delay: delay}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.accepts.Add(1)
			go s.serve(c)
		}
	}()
	a := ln.Addr().(*net.TCPAddr)
	s.host, s.port = a.IP.String(), a.Port
	return s
}

// serve reads commands and answers them on separate goroutines, so a
// pipelined command is received while the answer before it is still due.
func (s *pipeServer) serve(c net.Conn) {
	defer c.Close()
	_, _ = c.Write([]byte("200 ready\r\n"))
	ids := make(chan string, 64)
	var queued atomic.Int64
	go func() {
		defer close(ids)
		r := bufio.NewReader(c)
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			f := strings.Fields(line)
			id := ""
			if len(f) >= 2 && strings.EqualFold(f[0], "BODY") {
				id = strings.Trim(f[1], "<>")
				if q := queued.Add(1); q > s.maxQueued.Load() {
					s.maxQueued.Store(q)
				}
			}
			ids <- id
		}
	}()
	for id := range ids {
		if id == "" {
			_, _ = c.Write([]byte("200 ok\r\n"))
			continue
		}
		s.mu.Lock()
		data, ok := s.arts[id]
		drop := s.drop[id]
		s.mu.Unlock()
		if drop {
			return
		}
		time.Sleep(s.delay)
		queued.Add(-1)
		if !ok {
			_, _ = c.Write([]byte("430 no such article\r\n"))
			continue
		}
		_, _ = c.Write([]byte("222 0 <" + id + "> body\r\n" + yencTestBody(data)))
	}
}

func pipeClient(t *testing.T, s *pipeServer, maxConns, depth int) *Client {
	t.Helper()
	cfg := &config.Config{}
	cfg.Usenet.PipelineDepth = depth
	cfg.Usenet.Providers = []config.UsenetProvider{{Host: s.host, Port: s.port, MaxConnections: maxConns}}
	c, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func readAheadCtx() context.Context {
	return WithPipeline(WithWorkClass(context.Background(), WorkClassBackground))
}

func fetch(c *Client, ctx context.Context, id string, onTurn func()) ([]byte, error) {
	var out bytes.Buffer
	err := c.ExecuteWithFailover(ctx, func(conn *Connection) error {
		out.Reset()
		_, _, err := conn.StreamBodyPartTurn(id, &out, onTurn)
		return err
	})
	return out.Bytes(), err
}

func articles(n int) map[string][]byte {
	m := map[string][]byte{}
	for i := range n {
		m[fmt.Sprintf("a%d", i)] = bytes.Repeat([]byte(fmt.Sprintf("article-%d-", i)), 2000)
	}
	return m
}

// With depth 2, overlapping read-ahead shares connections (4 requests on 2),
// every article arrives intact, and no slot is left taken.
func TestPipelinedReadAheadSharesConnections(t *testing.T) {
	arts := articles(4)
	s := startPipeServer(t, 150*time.Millisecond, arts)
	c := pipeClient(t, s, 8, 2)
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := range 4 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("a%d", i)
			got, err := fetch(c, readAheadCtx(), id, nil)
			if err == nil && !bytes.Equal(got, arts[id]) {
				err = fmt.Errorf("wrong bytes")
			}
			errs[i] = err
		}(i)
		time.Sleep(10 * time.Millisecond)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("article %d: %v", i, err)
		}
	}
	if n := s.accepts.Load(); n != 2 {
		t.Fatalf("%d connections, want 2", n)
	}
	if n := len(c.pools[s.host].slots); n != 0 {
		t.Fatalf("%d slots still taken", n)
	}
}

// Off (the default), the same requests each take a connection.
func TestPipelineOffUsesOwnConnections(t *testing.T) {
	arts := articles(3)
	s := startPipeServer(t, 150*time.Millisecond, arts)
	c := pipeClient(t, s, 8, 0)
	var wg sync.WaitGroup
	for i := range 3 {
		wg.Add(1)
		go func(i int) { defer wg.Done(); _, _ = fetch(c, readAheadCtx(), fmt.Sprintf("a%d", i), nil) }(i)
		time.Sleep(10 * time.Millisecond)
	}
	wg.Wait()
	if n := s.accepts.Load(); n != 3 {
		t.Fatalf("%d connections, want 3", n)
	}
}

// Playback never shares: a stream read opens its own connection even when
// a read-ahead one has room.
func TestPlaybackNeverSharesAConnection(t *testing.T) {
	arts := articles(2)
	s := startPipeServer(t, 150*time.Millisecond, arts)
	c := pipeClient(t, s, 8, 4)
	done := make(chan error, 1)
	go func() { _, err := fetch(c, readAheadCtx(), "a0", nil); done <- err }()
	time.Sleep(20 * time.Millisecond)
	if _, err := fetch(c, WithWorkClass(context.Background(), WorkClassStream), "a1", nil); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := s.accepts.Load(); n != 2 {
		t.Fatalf("%d connections, want 2", n)
	}
}

// Read-ahead waiting for a slot is handed a place on a shared connection
// when one opens: with one connection, two read-ahead streams share it
// instead of taking turns.
func TestQueuedReadAheadJoinsSharedConnection(t *testing.T) {
	arts := articles(12)
	s := startPipeServer(t, 20*time.Millisecond, arts)
	c := pipeClient(t, s, 1, 2)
	var wg sync.WaitGroup
	for w := range 2 {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < 12; i += 2 {
				id := fmt.Sprintf("a%d", i)
				if got, err := fetch(c, readAheadCtx(), id, nil); err != nil || !bytes.Equal(got, arts[id]) {
					t.Errorf("%s: %v", id, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if n := s.accepts.Load(); n != 1 {
		t.Fatalf("%d connections, want 1", n)
	}
	if q := s.maxQueued.Load(); q < 2 {
		t.Fatalf("requests never overlapped on the connection (most queued at once: %d): they took turns", q)
	}
	if n := len(c.pools[s.host].slots); n != 0 {
		t.Fatalf("%d slots still taken", n)
	}
}

// A read-ahead queued behind another on a shared connection is only "on the
// wire" (onTurn, which the fetcher's playback hedge uses) once the answer
// ahead of it has been read.
func TestQueuedSharedRequestIsNotOnTheWireUntilItsTurn(t *testing.T) {
	arts := articles(2)
	s := startPipeServer(t, 200*time.Millisecond, arts)
	c := pipeClient(t, s, 1, 2)
	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _, _ = fetch(c, readAheadCtx(), "a0", nil) }()
	time.Sleep(20 * time.Millisecond)
	var onTurnAt time.Duration
	go func() {
		defer wg.Done()
		_, _ = fetch(c, readAheadCtx(), "a1", func() { onTurnAt = time.Since(start) })
	}()
	wg.Wait()
	if n := s.accepts.Load(); n != 1 {
		t.Fatalf("%d connections, want the second request to share", n)
	}
	if onTurnAt < 150*time.Millisecond {
		t.Fatalf("queued request on the wire after %v, before the one ahead was read", onTurnAt)
	}
}

// When the server drops the connection while answering the first request,
// the one queued behind it fails over to a fresh connection instead of
// reading a broken stream, and no slot leaks.
func TestPipelinedDroppedConnectionRetriesQueuedRequest(t *testing.T) {
	arts := articles(2)
	s := startPipeServer(t, 100*time.Millisecond, arts)
	s.drop["a0"] = true
	c := pipeClient(t, s, 4, 2)
	var wg sync.WaitGroup
	var err0, err1 error
	var got1 []byte
	wg.Add(2)
	go func() { defer wg.Done(); _, err0 = fetch(c, readAheadCtx(), "a0", nil) }()
	time.Sleep(10 * time.Millisecond)
	go func() { defer wg.Done(); got1, err1 = fetch(c, readAheadCtx(), "a1", nil) }()
	wg.Wait()
	if err0 == nil {
		t.Fatal("dropped article reported fetched")
	}
	if err1 != nil || !bytes.Equal(got1, arts["a1"]) {
		t.Fatalf("queued article: %v", err1)
	}
	time.Sleep(50 * time.Millisecond)
	if n := len(c.pools[s.host].slots); n != 0 {
		t.Fatalf("%d slots still taken", n)
	}
}
