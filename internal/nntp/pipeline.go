package nntp

import (
	"context"

	"github.com/sirrobot01/decypharr/internal/config"
)

// BODY pipelining for read-ahead (Usenet.PipelineDepth, ported from
// cli_debrid's built-in engine). With a depth above 1, background
// read-ahead requests share a checked-out connection: each sends its BODY
// while the answer before it is still arriving and reads its own answer in
// turn (Connection.turn), so the connection never sits idle for a round
// trip between articles. Only requests tagged WithPipeline (the stream
// fetcher's prefetch) share, and only with each other: playback reads,
// imports and repair always get a connection of their own, so a seek
// never waits behind read-ahead.
//
// The first request on a connection checks it out as usual (slot, budget)
// and offers it; requests that ride it take no slot. The connection goes
// back to the pool (or is released, if any request on it broke it) when
// the last request on it is done.

type pipelineKey struct{}

// WithPipeline marks ctx's requests as read-ahead that may share a
// connection with other read-ahead (when pipelining is on).
func WithPipeline(ctx context.Context) context.Context {
	return context.WithValue(ctx, pipelineKey{}, true)
}

// MaxPipelineDepth caps Usenet.PipelineDepth. Measured on live servers,
// depth 2 roughly doubles read-ahead per connection and above it nothing
// is gained, while the first seconds after a seek fill slower: a playback
// read that wants a segment queued read-ahead holds waits for it (one
// download per disk slot), and cancelling it closes the shared connection.
const MaxPipelineDepth = 4

// NormalizePipelineDepth maps the config value to 1 (off) .. MaxPipelineDepth.
func NormalizePipelineDepth(d int) int {
	return min(max(d, 1), MaxPipelineDepth)
}

// mayShare reports whether ctx's request may share a connection.
func (c *Client) mayShare(ctx context.Context) bool {
	if c.pipelineDepth <= 1 || ctx == nil {
		return false
	}
	ok, _ := ctx.Value(pipelineKey{}).(bool)
	return ok && WorkClassIsExplicitlyBackground(ctx)
}

// offer lets other read-ahead requests share conn, which the caller just
// checked out for read-ahead.
func (c *Client) offer(pp *ProviderPool, conn *Connection) {
	pp.mu.Lock()
	conn.riders = 1
	conn.shareBroken = false
	pp.ridable = append(pp.ridable, conn)
	pp.signalRideLocked()
	pp.mu.Unlock()
}

// ride joins a shared read-ahead connection of pp with room, or returns nil.
func (c *Client) ride(pp *ProviderPool) *Connection {
	pp.mu.Lock()
	defer pp.mu.Unlock()
	for _, conn := range pp.ridable {
		if !conn.shareBroken && conn.riders < c.pipelineDepth && !conn.IsClosed() {
			conn.riders++
			return conn
		}
	}
	return nil
}

// rideWait returns a channel closed the next time a place on one of pp's
// shared connections may have opened (offer, or a request on one finished).
// Read-ahead waiting for a slot also waits on it: otherwise it would only
// ever get a connection of its own, once every request on a shared one was
// done, and requests would take turns instead of overlapping.
func (pp *ProviderPool) rideWait() <-chan struct{} {
	pp.mu.Lock()
	defer pp.mu.Unlock()
	if pp.rideSignal == nil {
		pp.rideSignal = make(chan struct{})
	}
	return pp.rideSignal
}

func (pp *ProviderPool) signalRideLocked() {
	if pp.rideSignal != nil {
		close(pp.rideSignal)
		pp.rideSignal = nil
	}
}

// leaveShared ends one request's use of conn. It returns true when the
// caller must give the connection back to the pool (put/release): conn was
// not shared, or this was the last request on it. broken marks a shared
// connection unusable so nobody joins it again.
func (c *Client) leaveShared(conn *Connection, broken bool) bool {
	pp, ok := c.pools[conn.address]
	if !ok || c.pipelineDepth <= 1 {
		return true
	}
	pp.mu.Lock()
	defer pp.mu.Unlock()
	if conn.riders == 0 {
		return true
	}
	conn.shareBroken = conn.shareBroken || broken
	conn.riders--
	if conn.riders == 0 || conn.shareBroken {
		for i, r := range pp.ridable {
			if r == conn {
				pp.ridable = append(pp.ridable[:i:i], pp.ridable[i+1:]...)
				break
			}
		}
	}
	if conn.riders > 0 {
		if !conn.shareBroken {
			pp.signalRideLocked()
		}
		return false
	}
	conn.shareBroken = false
	return true
}

// rideAny joins a shared read-ahead connection on the providers the
// request may use now, in the order a new connection would be taken
// (primaries, balanced or by priority; backups only once every primary is
// excluded or paused).
func (c *Client) rideAny(ctx context.Context, exclusions providerExclusions) (*Connection, config.UsenetProvider, bool) {
	usable := func(p config.UsenetProvider) bool {
		pp := c.pools[p.Host]
		return pp != nil && !exclusions.excludes(p) && !pp.paused()
	}
	useBackups := true
	for _, p := range c.providers {
		if !p.Backup && usable(p) {
			useBackups = false
			break
		}
	}
	scan := c.providers
	if c.balanced && !useBackups {
		scan = c.balancedOrder(ctx, exclusions, useBackups)
	}
	for _, p := range scan {
		if p.Backup != useBackups || !usable(p) {
			continue
		}
		if conn := c.ride(c.pools[p.Host]); conn != nil {
			return conn, p, true
		}
	}
	return nil, config.UsenetProvider{}, false
}
