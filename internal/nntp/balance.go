package nntp

import (
	"context"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// LoadBalanced reports whether the config asks for balanced primaries
// (Usenet.PrimaryLoadMode = "balanced"); anything else is fill-first.
func LoadBalanced(mode string) bool {
	return strings.EqualFold(strings.TrimSpace(mode), "balanced")
}

// balancedOrder returns the eligible primaries (the caller never asks it
// for the backup tier, which keeps priority order), the one expected to
// deliver soonest first: (slots in use + 1) x its recent time per MB /
// max. A fast provider with free slots takes the work; a slow one gets
// requests once the fast ones are busy, and a slow verdict fades over
// about a minute so the provider is asked and re-measured again. Equal
// scores start at a rotating position so idle providers take turns. Providers the request's
// miss hint says keep lacking this file's articles go last: still asked,
// never skipped, so "missing on every provider" proof is unchanged.
func (c *Client) balancedOrder(ctx context.Context, exclusions providerExclusions, useBackups bool) []config.UsenetProvider {
	eligible := make([]config.UsenetProvider, 0, len(c.providers))
	for _, p := range c.providers {
		if p.Backup == useBackups && !exclusions.excludes(p) {
			eligible = append(eligible, p)
		}
	}
	if len(eligible) < 2 {
		return eligible
	}
	n := len(eligible)
	start := int(c.rr.Add(1) % uint64(n))
	rotated := make([]config.UsenetProvider, n)
	for i := range eligible {
		rotated[i] = eligible[(start+i)%n]
	}
	type load struct {
		score   float64
		demoted bool
	}
	hint := missHintFrom(ctx)
	now := nowFunc()
	speeds := make([]float64, n)
	fades := make([]float64, n)
	fastest := 0.0
	for i, p := range rotated {
		speeds[i], fades[i] = c.pools[p.Host].speedFaded(now)
		if speeds[i] > 0 && (fastest == 0 || speeds[i] < fastest) {
			fastest = speeds[i]
		}
	}
	if fastest == 0 {
		fastest = 1
	}
	loads := make([]load, n)
	for i, p := range rotated {
		pp := c.pools[p.Host]
		// An unmeasured provider counts as fast as the fastest measured
		// one, so it gets asked and measured; an old slow verdict drifts
		// back toward the fastest.
		s := speeds[i]
		if s <= 0 {
			s = fastest
		}
		if s > fastest {
			s = fastest + (s-fastest)*fades[i]
		}
		loads[i] = load{score: float64(len(pp.slots)+1) * s / float64(max(pp.max, 1))}
		if hint != nil {
			loads[i].demoted = hint.demoted(p.Host)
		}
	}
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		la, lb := loads[idx[a]], loads[idx[b]]
		if la.demoted != lb.demoted {
			return lb.demoted
		}
		return la.score < lb.score
	})
	out := make([]config.UsenetProvider, n)
	for i, j := range idx {
		out[i] = rotated[j]
	}
	return out
}

// speedAlpha weighs each new sample in a provider's time per MB;
// speedMinBytes: smaller bodies are mostly round trip and not counted;
// speedFade: a speed measured this long ago counts e^-1 as much.
const (
	speedAlpha    = 0.2
	speedMinBytes = 64 << 10
	speedFade     = time.Minute
)

// nowFunc is the clock for speed ages (tests move it).
var nowFunc = time.Now

// recordSpeed adds one delivered article body to the provider's time per MB.
func (pp *ProviderPool) recordSpeed(n int64, d time.Duration) {
	if n < speedMinBytes || d <= 0 {
		return
	}
	sample := float64(d) / float64(time.Millisecond) / (float64(n) / (1 << 20))
	for {
		old := pp.msPerMB.Load()
		next := sample
		if cur := math.Float64frombits(old); cur > 0 {
			next = cur + speedAlpha*(sample-cur)
		}
		if pp.msPerMB.CompareAndSwap(old, math.Float64bits(next)) {
			pp.speedAt.Store(nowFunc().UnixNano())
			return
		}
	}
}

// speedFaded returns the provider's time per MB (0 = not measured) and the
// weight that measurement still carries at now.
func (pp *ProviderPool) speedFaded(now time.Time) (msPerMB, fade float64) {
	fade = 1
	if at := pp.speedAt.Load(); at > 0 {
		if age := now.Sub(time.Unix(0, at)); age > 0 {
			fade = math.Exp(-float64(age) / float64(speedFade))
		}
	}
	return math.Float64frombits(pp.msPerMB.Load()), fade
}

// noteBodySpeed credits the article body conn just downloaded (if any) to
// its provider's speed.
func (c *Client) noteBodySpeed(conn *Connection, provider config.UsenetProvider) {
	if conn == nil {
		return
	}
	n, d := conn.takeBodySample()
	if pp, ok := c.pools[provider.Host]; ok && n > 0 {
		pp.recordSpeed(n, d)
	}
}

// missDemote: after this many "no such article" answers for one file, a
// provider is asked last for that file's segments (balanced mode only), so
// a shorter-retention primary stops costing a round trip per segment of an
// old post.
const missDemote = 3

// MissHint remembers, for one file, which providers (by host) didn't have
// its articles. Safe for concurrent use; the zero value is ready.
type MissHint struct {
	mu     sync.Mutex
	misses map[string]int
}

func (h *MissHint) miss(host string) {
	h.mu.Lock()
	if h.misses == nil {
		h.misses = map[string]int{}
	}
	h.misses[host]++
	h.mu.Unlock()
}

func (h *MissHint) hit(host string) {
	h.mu.Lock()
	if h.misses[host] > 0 {
		h.misses[host]--
	}
	h.mu.Unlock()
}

func (h *MissHint) demoted(host string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.misses[host] >= missDemote
}

type missHintKey struct{}

// WithMissHint attaches a file's hint to the requests made with ctx.
func WithMissHint(ctx context.Context, h *MissHint) context.Context {
	if h == nil {
		return ctx
	}
	return context.WithValue(ctx, missHintKey{}, h)
}

func missHintFrom(ctx context.Context) *MissHint {
	h, _ := ctx.Value(missHintKey{}).(*MissHint)
	return h
}
