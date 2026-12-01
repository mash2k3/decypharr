package nntp

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

func TestLoadBalancedParse(t *testing.T) {
	for in, want := range map[string]bool{"": false, "fill": false, "balanced": true, " Balanced ": true, "junk": false} {
		if got := LoadBalanced(in); got != want {
			t.Errorf("LoadBalanced(%q) = %v, want %v", in, got, want)
		}
	}
}

func countServed(t *testing.T, client *Client, owners map[*Connection]string, n int) map[string]int {
	t.Helper()
	served := map[string]int{}
	for range n {
		err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
			served[owners[conn]]++
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return served
}

// Fill first (default): an idle client always uses the highest-priority
// primary. Balanced: idle primaries take turns; the backup is never used.
func TestBalancedSpreadsOverPrimaries(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "a.example.com", MaxConnections: 1, Priority: 1},
		{Host: "b.example.com", MaxConnections: 1, Priority: 2},
		{Host: "c.example.com", MaxConnections: 1, Priority: 3},
		{Host: "backup.example.com", MaxConnections: 1, Priority: 4, Backup: true},
	}
	client, owners := failoverTestClient(t, providers)
	if s := countServed(t, client, owners, 30); s["a.example.com"] != 30 {
		t.Fatalf("fill first: %v, want everything on a", s)
	}

	client, owners = failoverTestClient(t, providers)
	client.balanced = true
	s := countServed(t, client, owners, 30)
	if s["backup.example.com"] != 0 {
		t.Fatalf("balanced used the backup: %v", s)
	}
	for _, h := range []string{"a.example.com", "b.example.com", "c.example.com"} {
		if s[h] < 8 {
			t.Fatalf("balanced: %v, want each primary about 10", s)
		}
	}
}

// The busier primary (slots in use over max) goes after the idle one.
func TestBalancedOrderPrefersLeastLoaded(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "a.example.com", MaxConnections: 1},
		{Host: "b.example.com", MaxConnections: 1},
	}
	client, _ := failoverTestClient(t, providers)
	client.balanced = true
	client.pools["a.example.com"].slots <- struct{}{} // a fully busy
	for range 5 {
		order := client.balancedOrder(context.Background(), providerExclusions{}, false)
		if order[0].Host != "b.example.com" {
			t.Fatalf("order %v: the idle provider should come first", order)
		}
	}
}

// Balanced never reorders backups: once the primary lacks an article the
// highest-priority backup is asked every time, not a share by load.
func TestBalancedKeepsBackupOrder(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "a.example.com", MaxConnections: 1, Priority: 1},
		{Host: "b1.example.com", MaxConnections: 1, Priority: 2, Backup: true},
		{Host: "b2.example.com", MaxConnections: 1, Priority: 3, Backup: true},
	}
	client, owners := failoverTestClient(t, providers)
	client.balanced = true
	served := map[string]int{}
	for range 20 {
		err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
			if owners[conn] == "a.example.com" {
				return classifyNNTPError(430, "No such article")
			}
			served[owners[conn]]++
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if served["b1.example.com"] != 20 || served["b2.example.com"] != 0 {
		t.Fatalf("backups served %v, want all on b1", served)
	}
}

// Balanced only changes who is asked first: an article missing on every
// provider is still proof, and a transient failure anywhere still isn't.
func TestBalancedKeepsProofRules(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "a.example.com", MaxConnections: 1},
		{Host: "b.example.com", MaxConnections: 1},
		{Host: "backup.example.com", MaxConnections: 1, Backup: true},
	}
	client, owners := failoverTestClient(t, providers)
	client.balanced = true
	for range 4 {
		asked := map[string]int{}
		err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
			asked[owners[conn]]++
			return classifyNNTPError(430, "No such article")
		})
		if !IsArticleNotFoundError(err) {
			t.Fatalf("err = %v, want article not found", err)
		}
		if len(asked) != 3 {
			t.Fatalf("asked %v, want every provider incl. the backup", asked)
		}
	}
	err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		if owners[conn] == "backup.example.com" {
			return NewTimeoutError(errors.New("read deadline"))
		}
		return classifyNNTPError(430, "No such article")
	})
	if err == nil || IsArticleNotFoundError(err) {
		t.Fatalf("err = %v, want transient", err)
	}
}

// A primary that keeps lacking one file's articles is asked last for that
// file, but still asked when the others lack one too.
func TestMissHintAsksShortRetentionProviderLast(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "short.example.com", MaxConnections: 1},
		{Host: "full.example.com", MaxConnections: 1},
	}
	client, owners := failoverTestClient(t, providers)
	client.balanced = true
	var hint MissHint
	ctx := WithMissHint(context.Background(), &hint)
	shortAsked := 0
	for range 20 {
		err := client.ExecuteWithFailover(ctx, func(conn *Connection) error {
			if owners[conn] == "short.example.com" {
				shortAsked++
				return classifyNNTPError(430, "No such article")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if shortAsked > missDemote {
		t.Fatalf("short-retention provider asked %d times for one file, want at most %d", shortAsked, missDemote)
	}
	before := shortAsked
	err := client.ExecuteWithFailover(ctx, func(conn *Connection) error {
		if owners[conn] == "short.example.com" {
			shortAsked++
		}
		return classifyNNTPError(430, "No such article")
	})
	if !IsArticleNotFoundError(err) || shortAsked != before+1 {
		t.Fatalf("err=%v asked=%d: demoted provider must still be asked for proof", err, shortAsked-before)
	}
}

// A retry that moved from a timed-out provider to another one, which then
// said "no such article", is not proof: the first never answered. Before,
// the not-found excluded the first provider (connProvider) instead of the
// one that answered, and the result came back as article-not-found.
func TestRetrySwitchKeepsResultTransient(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "a.example.com", MaxConnections: 1},
		{Host: "b.example.com", MaxConnections: 1},
	}
	client, owners := failoverTestClient(t, providers)
	client.retries = 1
	err := client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		if owners[conn] == "a.example.com" {
			return NewTimeoutError(errors.New("read deadline"))
		}
		return classifyNNTPError(430, "No such article")
	})
	if err == nil || IsArticleNotFoundError(err) {
		t.Fatalf("err = %v, want transient (a timed out, never answered)", err)
	}
}

// widen gives a test pool n slots (failoverTestClient makes them 1).
func widen(pp *ProviderPool, n int) {
	pp.slots = make(chan struct{}, n)
	pp.max = n
}

// Balanced weighs speed: an idle fast provider is asked first; the slow one
// once the fast one is busy enough that it would deliver later
// ((slots in use + 1) x time per MB / max).
func TestBalancedPrefersFastProviderUntilBusy(t *testing.T) {
	providers := []config.UsenetProvider{
		{Host: "slow.example.com", MaxConnections: 10},
		{Host: "fast.example.com", MaxConnections: 10},
	}
	client, _ := failoverTestClient(t, providers)
	client.balanced = true
	slow, fast := client.pools["slow.example.com"], client.pools["fast.example.com"]
	widen(slow, 10)
	widen(fast, 10)
	for range 20 {
		slow.recordSpeed(1<<20, 500*time.Millisecond)
		fast.recordSpeed(1<<20, 100*time.Millisecond)
	}
	first := func() string { return client.balancedOrder(context.Background(), providerExclusions{}, false)[0].Host }
	for range 6 {
		if got := first(); got != "fast.example.com" {
			t.Fatalf("idle: %s first", got)
		}
	}
	for range 5 { // (5+1) x 100 = 600 > slow (0+1) x 500
		fast.slots <- struct{}{}
	}
	if got := first(); got != "slow.example.com" {
		t.Fatalf("fast busy: %s first", got)
	}
}

// A provider not measured yet counts as the fastest measured one (so it is
// tried), small bodies don't move the average, and one slow sample doesn't
// sideline a provider for good: the verdict fades and it is asked again.
func TestBalancedSpeedUnmeasuredAndFade(t *testing.T) {
	now := time.Now()
	old := nowFunc
	nowFunc = func() time.Time { return now }
	defer func() { nowFunc = old }()
	providers := []config.UsenetProvider{
		{Host: "a.example.com", MaxConnections: 10},
		{Host: "b.example.com", MaxConnections: 10},
	}
	client, _ := failoverTestClient(t, providers)
	client.balanced = true
	a, b := client.pools["a.example.com"], client.pools["b.example.com"]
	widen(a, 10)
	widen(b, 10)
	first := func() string { return client.balancedOrder(context.Background(), providerExclusions{}, false)[0].Host }
	a.recordSpeed(1<<20, 100*time.Millisecond)
	a.recordSpeed(1000, time.Second) // ignored
	if v, _ := a.speedFaded(now); v < 99 || v > 101 {
		t.Fatalf("speed %v, want 100", v)
	}
	a.slots <- struct{}{}
	if got := first(); got != "b.example.com" {
		t.Fatalf("unmeasured b not tried: %s first", got)
	}
	b.recordSpeed(1<<20, 3*time.Second) // one slow fetch
	a.slots <- struct{}{}                // a: (2+1) x 100 = 300 vs b 3000
	if got := first(); got != "a.example.com" {
		t.Fatalf("fresh slow verdict: %s first", got)
	}
	now = now.Add(4 * time.Minute)
	a.recordSpeed(1<<20, 100*time.Millisecond)
	if got := first(); got != "b.example.com" {
		t.Fatalf("after 4 min: %s first, b never re-measured", got)
	}
}

// Only successful bodies count, and a sample left on a connection by a
// failed request is not credited to the next one.
func TestBodySampleCreditedOnlyOnSuccess(t *testing.T) {
	providers := []config.UsenetProvider{{Host: "a.example.com", MaxConnections: 1}}
	client, _ := failoverTestClient(t, providers)
	pool := client.pools["a.example.com"]
	_ = client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		conn.bodySampleBytes, conn.bodySampleDur = 1<<20, 900*time.Millisecond
		return &Error{Type: ErrorTypeArticleNotFound, Message: "gone"}
	})
	_ = client.ExecuteWithFailover(context.Background(), func(conn *Connection) error { return nil })
	if v, _ := pool.speedFaded(time.Now()); v != 0 {
		t.Fatalf("failed request's sample credited: %v ms/MB", v)
	}
	_ = client.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		conn.bodySampleBytes, conn.bodySampleDur = 1<<20, 200*time.Millisecond
		return nil
	})
	if v, _ := pool.speedFaded(time.Now()); v < 199 || v > 201 {
		t.Fatalf("speed %v, want 200", v)
	}
}
