package reader

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/nntp"
)

// SegmentFetcher handles downloading segments from NNTP with deduplication and retry.
//
// Key features:
//   - Request deduplication: Only one goroutine fetches a segment at a time
//   - Semaphore for connection limiting
//   - Background prefetch queue for read-ahead
//   - Streams directly to disk via cache's StreamWriter
type SegmentFetcher struct {
	client *nntp.Client
	cache  *SegmentCache
	config Config
	logger zerolog.Logger
	stats  *ReaderStats

	// Concurrency control
	semaphore chan struct{} // Limits concurrent downloads

	// Request deduplication
	inFlight   map[int]*fetchPromise
	inFlightMu sync.Mutex

	// Background prefetch
	prefetchCh     chan int
	prefetchQueued []atomic.Uint64 // one deduplication bit per segment
	prefetchWg     sync.WaitGroup

	// acceptShortArticles is set once every provider served the same short
	// article for a segment: the stored layout overstates the articles
	// (estimated sizes), so checking the rest of this file's segments would
	// only re-download each one from every provider.
	acceptShortArticles atomic.Bool

	// miss remembers which providers keep lacking this file's articles;
	// in balanced load mode they are asked last for its segments.
	miss nntp.MissHint

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
}

// fetchPromise allows multiple goroutines to wait for the same segment download.
type fetchPromise struct {
	done chan struct{}
	err  error
	// prefetch: a background read-ahead fetch, which a playback read may
	// cancel after waiting hedgeAfter (see joinOrHedge). cancel ends it.
	prefetch bool
	cancel   context.CancelFunc
	onWire   atomic.Int64 // unix ns the download got a connection (0 = still queued)
}

// Live hedge (Ether's liveHedgeDelay, as in cli_debrid's built-in engine):
// a playback read waiting on a background prefetch of the same segment
// gives it hedgeAfter, then cancels it and downloads the segment itself.
// Before, it waited however long the prefetch took, up to DownloadTimeout
// on a stalled connection. Two downloads can't share a segment's disk slot,
// so the slow one is cancelled instead of raced. The wait scales with how
// long downloads normally take (shared by every file), so an ordinary
// download on a full line is never thrown away. Vars for tests.
var (
	hedgeMin     = 400 * time.Millisecond
	hedgeMax     = 8 * time.Second
	hedgeDefault = 3 * time.Second // before any download time is known
	fetchNs      atomic.Int64      // moving average, connection to finished segment
)

func hedgeAfter() time.Duration {
	avg := fetchNs.Load()
	if avg == 0 {
		return hedgeDefault
	}
	return min(max(time.Duration(3*avg), hedgeMin), hedgeMax)
}

func noteFetchTime(p *fetchPromise) {
	at := p.onWire.Load()
	if at == 0 {
		return
	}
	d := time.Now().UnixNano() - at
	if old := fetchNs.Load(); old == 0 {
		fetchNs.Store(d)
	} else {
		fetchNs.Store(old + (d-old)/8)
	}
}

type promiseKey struct{}

// joinOrHedge waits on a background prefetch for up to hedgeAfter from when
// it got a connection (or from now, if it is still queued). hedged=true
// means it was cancelled and has finished: the caller fetches itself.
func (sf *SegmentFetcher) joinOrHedge(ctx context.Context, p *fetchPromise) (hedged bool, err error) {
	wait := hedgeAfter()
	if at := p.onWire.Load(); at != 0 {
		wait -= time.Since(time.Unix(0, at))
	}
	t := time.NewTimer(max(wait, 0))
	defer t.Stop()
	select {
	case <-p.done:
		if p.err != nil && (errors.Is(p.err, context.Canceled) || errors.Is(p.err, context.DeadlineExceeded)) {
			return true, nil // the prefetch gave up on its own; that's not our error
		}
		return false, p.err
	case <-ctx.Done():
		return false, ctx.Err()
	case <-sf.ctx.Done():
		return false, sf.ctx.Err()
	case <-t.C:
	}
	sf.stats.Hedges.Add(1)
	p.cancel()
	select {
	case <-p.done: // closing its connection ends it promptly
	case <-ctx.Done():
		return false, ctx.Err()
	}
	if p.err == nil {
		return false, nil // it finished in the meantime
	}
	return true, nil
}

// NewSegmentFetcher creates a new segment fetcher.
func NewSegmentFetcher(
	ctx context.Context,
	client *nntp.Client,
	cache *SegmentCache,
	config Config,
	stats *ReaderStats,
	logger zerolog.Logger,
) *SegmentFetcher {
	ctx, cancel := context.WithCancel(ctx)

	maxConns := config.MaxConnections
	if maxConns < 1 {
		maxConns = 8
	}

	sf := &SegmentFetcher{
		client:     client,
		cache:      cache,
		config:     config,
		logger:     logger.With().Str("component", "fetcher").Logger(),
		stats:      stats,
		semaphore:  make(chan struct{}, maxConns),
		inFlight:   make(map[int]*fetchPromise),
		prefetchCh: make(chan int, 256), // Buffer for prefetch hints
		// A packed atomic bitmap keeps duplicate suppression cheap even for
		// very large NZBs: 100k segments consume about 12 KiB, versus roughly
		// 400 KiB for one atomic.Bool per segment.
		prefetchQueued: make([]atomic.Uint64, (cache.SegmentCount()+63)/64),
		ctx:            ctx,
		cancel:         cancel,
	}

	// Start fewer prefetch workers than foreground connection slots. Seeky
	// callers such as ffprobe can jump to the tail while head read-ahead is
	// still running; reserving at least one slot prevents background prefetch
	// from starving the blocking read that the caller is waiting on.
	numPrefetchWorkers := maxConns - 1
	if numPrefetchWorkers > 0 {
		for i := 0; i < numPrefetchWorkers; i++ {
			sf.prefetchWg.Add(1)
			go sf.prefetchWorker(i)
		}
	}

	return sf
}

// Fetch downloads a segment synchronously, with deduplication.
// Multiple goroutines calling Fetch for the same segment will share the download.
func (sf *SegmentFetcher) Fetch(ctx context.Context, segIdx int) error {
	// Fast path: already cached, or wait out an in-progress eviction so we
	// don't dedup/fetch against a segment whose disk range is mid-punch.
	for {
		state := sf.cache.GetState(segIdx)
		if state == StateEvicting {
			if err := sf.cache.WaitForEvictionRelease(ctx, segIdx); err != nil {
				return err
			}
			continue // slot is Empty now; re-evaluate
		}
		switch state {
		case StateOnDisk:
			return nil
		case StateFailed:
			return sf.cache.GetError(segIdx)
		}
		break
	}

	// Check if someone else is already fetching
	sf.inFlightMu.Lock()
	if promise, ok := sf.inFlight[segIdx]; ok {
		sf.inFlightMu.Unlock()
		if promise.prefetch && !nntp.WorkClassIsExplicitlyBackground(ctx) {
			hedged, err := sf.joinOrHedge(ctx, promise)
			if !hedged {
				return err
			}
			return sf.Fetch(ctx, segIdx) // the slow prefetch is gone: fetch it ourselves
		}
		// Wait for existing fetch
		select {
		case <-promise.done:
			return promise.err
		case <-ctx.Done():
			return ctx.Err()
		case <-sf.ctx.Done():
			return sf.ctx.Err()
		}
	}

	// We're the first - create promise
	promise := &fetchPromise{done: make(chan struct{}), prefetch: nntp.WorkClassIsExplicitlyBackground(ctx)}
	fetchCtx := ctx
	if promise.prefetch {
		var cancel context.CancelFunc
		fetchCtx, cancel = context.WithCancel(ctx)
		defer cancel()
		promise.cancel = cancel
	}
	sf.inFlight[segIdx] = promise
	sf.inFlightMu.Unlock()

	// Actually fetch
	err := sf.doFetch(context.WithValue(fetchCtx, promiseKey{}, promise), segIdx)
	if err == nil {
		noteFetchTime(promise)
	}
	promise.err = err

	// Cleanup before waking waiters: a hedging reader that retries on
	// wake-up must not find this finished promise still in flight.
	sf.inFlightMu.Lock()
	if sf.inFlight[segIdx] == promise {
		delete(sf.inFlight, segIdx)
	}
	sf.inFlightMu.Unlock()
	close(promise.done)

	return err
}

// doFetch performs the actual NNTP download.
func (sf *SegmentFetcher) doFetch(ctx context.Context, segIdx int) error {
	seg := sf.cache.GetSegment(segIdx)
	if seg == nil {
		return ErrSegmentNotFound
	}

	// Try to mark as fetching (atomic transition Empty -> Fetching)
	if !sf.cache.MarkFetching(segIdx) {
		// Someone else is fetching or it's already cached
		state := sf.cache.GetState(segIdx)
		switch state {
		case StateOnDisk:
			return nil
		case StateFailed:
			return sf.cache.GetError(segIdx)
		case StateFetching:
			// Wait for the other fetcher
			return sf.cache.WaitForSegment(ctx, segIdx)
		case StateEvicting:
			// An evictor grabbed the slot between Fetch's check and here.
			// Wait for the punch to finish, then retry the fetch into the
			// released range.
			if err := sf.cache.WaitForEvictionRelease(ctx, segIdx); err != nil {
				return err
			}
			return sf.doFetch(ctx, segIdx)
		}
	}

	// Acquire connection slot
	select {
	case sf.semaphore <- struct{}{}:
		defer func() { <-sf.semaphore }()
	case <-ctx.Done():
		sf.cache.ReleaseFetching(segIdx)
		return ctx.Err()
	case <-sf.ctx.Done():
		sf.cache.ReleaseFetching(segIdx)
		return sf.ctx.Err()
	}

	messageID := seg.MessageID
	timeout := sf.config.DownloadTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}

	downloadCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	class := nntp.WorkClassStream
	if nntp.WorkClassIsExplicitlyBackground(ctx) {
		class = nntp.WorkClassBackground
	}
	downloadCtx = nntp.WithWorkClass(downloadCtx, class)

	// ExecuteWithFailover already retries per provider and across providers —
	// a single call is sufficient.  An outer retry loop would multiply the
	// total attempts by retries×providers, leading to very long failure times.
	// The one exception: when every provider served an article too short for
	// the segment, fetch once more accepting it (see acceptShortArticles).
	err := sf.fetchBody(downloadCtx, seg, segIdx, messageID)
	if err != nil && nntp.IsArticleMismatchError(err) && downloadCtx.Err() == nil {
		if sf.acceptShortArticles.CompareAndSwap(false, true) {
			sf.logger.Warn().Int("segment", segIdx).Err(err).
				Msg("every provider served a short article; accepting short articles for this file")
		}
		err = sf.fetchBody(downloadCtx, seg, segIdx, messageID)
	}

	if err != nil {
		sf.stats.DownloadErrors.Add(1)
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			sf.cache.ReleaseFetching(segIdx)
			return err
		}
		sf.cache.MarkFailed(segIdx, err)
		return err
	}

	sf.stats.Downloads.Add(1)
	return nil
}

// fetchBody downloads one segment's body into the cache, failing over across
// providers. A provider whose article decodes shorter than the segment's slot
// holds a different post under that Message-ID (seen on Easynews/Frugal for
// obfuscated releases while other providers had the real one); that is an
// ArticleMismatch, so the next provider is tried instead of committing data
// that belongs to another file.
func (sf *SegmentFetcher) fetchBody(downloadCtx context.Context, seg *SegmentMeta, segIdx int, messageID string) error {
	expected := seg.SegmentDataStart + seg.Bytes
	promise, _ := downloadCtx.Value(promiseKey{}).(*fetchPromise)
	return sf.client.ExecuteWithFailover(nntp.WithMissHint(downloadCtx, &sf.miss), func(conn *nntp.Connection) error {
		stopCancel := context.AfterFunc(downloadCtx, func() {
			_ = conn.Close()
		})
		defer stopCancel()

		// Get the segment writer for the disk cache.
		writer := sf.cache.StreamWriter(segIdx)
		if writer == nil {
			return ErrCacheClosed
		}

		// Stream the decoded body into the chosen tier.
		// onWire is set when this request's answer is next on the wire: a
		// pipelined read-ahead may still be queued behind others on a
		// shared connection, and a playback read must not wait for it as
		// if it were already downloading (joinOrHedge).
		n, part, err := conn.StreamBodyPartTurn(messageID, writer, func() {
			if promise != nil {
				promise.onWire.CompareAndSwap(0, time.Now().UnixNano())
			}
		})
		if err != nil {
			writer.Discard()
			if ctxErr := downloadCtx.Err(); ctxErr != nil {
				return ctxErr
			}
			return err
		}
		if ctxErr := downloadCtx.Err(); ctxErr != nil {
			writer.Discard()
			return ctxErr
		}

		// Treat zero-byte articles as missing — the article exists on the
		// server but its body is empty/corrupted after yEnc decoding.
		if n == 0 {
			writer.Discard()
			return &nntp.Error{
				Type:    nntp.ErrorTypeArticleNotFound,
				Message: "article produced no data after decoding",
			}
		}

		sf.checkYencPart(seg, messageID, part, n, expected)

		if seg.Bytes > 0 && n < expected && !sf.acceptShortArticles.Load() {
			writer.Discard()
			return &nntp.Error{
				Type:    nntp.ErrorTypeArticleMismatch,
				Message: fmt.Sprintf("article decoded to %d bytes, segment needs %d", n, expected),
			}
		}

		// Commit (updates cache state to StateOnDisk). A decoded body that is
		// entirely consumed by the yEnc dataStart skip (truncated/corrupt
		// article whose real payload is shorter than the header) commits
		// nothing even though n > 0 above — treat that the same as the
		// zero-byte case instead of leaving the segment wedged in
		// StateFetching forever.
		if !writer.Finalize() {
			writer.Discard()
			return &nntp.Error{
				Type:    nntp.ErrorTypeArticleNotFound,
				Message: "article body entirely consumed by header skip, no data committed",
			}
		}

		return nil
	})
}

// checkYencPart logs (only) an article whose yEnc header claims a different
// part than the segment slot it fills: a Message-ID collision that decodes
// to the same size or larger than the slot is served as-is today, so this
// shows whether that ever happens before playback behaviour is changed.
// NZBs number segments from 1 (some from 0), so both are accepted.
func (sf *SegmentFetcher) checkYencPart(seg *SegmentMeta, messageID string, part nntp.YencPart, n, expected int64) {
	if part.Part <= 0 || seg.Number < 0 {
		return
	}
	if part.Part == int64(seg.Number) || part.Part == int64(seg.Number)+1 {
		return
	}
	sf.logger.Warn().
		Str("message_id", messageID).
		Int("segment_number", seg.Number).
		Int64("yenc_part", part.Part).
		Int64("yenc_total", part.Total).
		Int64("decoded_bytes", n).
		Int64("slot_bytes", expected).
		Bool("served", n >= expected).
		Msg("yEnc part does not match the segment slot (possible Message-ID collision); logged only")
}

func (sf *SegmentFetcher) markPrefetchQueued(segIdx int) bool {
	if segIdx < 0 || segIdx >= sf.cache.SegmentCount() {
		return false
	}
	word := &sf.prefetchQueued[segIdx>>6]
	mask := uint64(1) << uint(segIdx&63)
	for {
		old := word.Load()
		if old&mask != 0 {
			return false
		}
		if word.CompareAndSwap(old, old|mask) {
			return true
		}
	}
}

func (sf *SegmentFetcher) clearPrefetchQueued(segIdx int) {
	if segIdx < 0 || segIdx >= sf.cache.SegmentCount() {
		return
	}
	word := &sf.prefetchQueued[segIdx>>6]
	mask := uint64(1) << uint(segIdx&63)
	word.And(^mask)
}

// QueuePrefetch adds a segment to the background prefetch queue (non-blocking).
func (sf *SegmentFetcher) QueuePrefetch(segIdx int) {
	// Check if already cached
	state := sf.cache.GetState(segIdx)
	if state == StateOnDisk || state == StateFetching {
		return
	}
	// State remains Empty while a hint is waiting in prefetchCh. Track that
	// interval separately so frequent small ReadAt calls cannot enqueue the
	// same read-ahead window hundreds of times and crowd useful hints out.
	if !sf.markPrefetchQueued(segIdx) {
		return
	}

	select {
	case sf.prefetchCh <- segIdx:
		// Queued successfully
	default:
		sf.clearPrefetchQueued(segIdx)
		// Queue full, drop the hint
		sf.stats.PrefetchMisses.Add(1)
	}
}

// QueuePrefetchRange queues multiple segments for prefetch.
func (sf *SegmentFetcher) QueuePrefetchRange(startSeg, endSeg int) {
	for i := startSeg; i <= endSeg; i++ {
		sf.QueuePrefetch(i)
	}
}

// prefetchWorker processes segments from the prefetch queue.
func (sf *SegmentFetcher) prefetchWorker(id int) {
	defer sf.prefetchWg.Done()

	for {
		select {
		case <-sf.ctx.Done():
			return
		case segIdx, ok := <-sf.prefetchCh:
			if !ok {
				return
			}
			sf.prefetchOne(segIdx)
			sf.clearPrefetchQueued(segIdx)
		}
	}
}

// prefetchOne uses the deduplicated, failover-aware single-segment fetch path.
func (sf *SegmentFetcher) prefetchOne(segIdx int) {
	state := sf.cache.GetState(segIdx)
	if state == StateOnDisk {
		sf.stats.PrefetchHits.Add(1)
		return
	}

	// Read-ahead may share a connection with other read-ahead when
	// pipelining is on (nntp.WithPipeline); playback reads never do.
	fetchCtx, cancel := context.WithTimeout(nntp.WithPipeline(nntp.WithWorkClass(sf.ctx, nntp.WorkClassBackground)), sf.config.DownloadTimeout)
	err := sf.Fetch(fetchCtx, segIdx)
	cancel()

	if err != nil && err != context.Canceled && err != context.DeadlineExceeded {
		sf.logger.Debug().Err(err).Int("segment", segIdx).Msg("prefetch failed")
	}
}

// EnsureSegments fetches all segments in the range, returning when all are
// available. Missing segments are fetched concurrently — the connection
// semaphore still caps real parallelism — so a cold multi-segment read (a
// seek, or playback catching up to the prefetch front) pays roughly one
// download's latency instead of one per segment. In steady-state playback the
// background prefetch workers have already downloaded them, so this usually
// just confirms cache presence. fetchWithRetry keeps a single transient
// segment failure from tearing down the whole stream.
func (sf *SegmentFetcher) EnsureSegments(ctx context.Context, startSeg, endSeg int) error {
	var missing []int
	for i := startSeg; i <= endSeg; i++ {
		if sf.cache.GetState(i) != StateOnDisk {
			missing = append(missing, i)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	if len(missing) == 1 {
		return sf.fetchWithRetry(ctx, missing[0])
	}

	errs := make([]error, len(missing))
	var wg sync.WaitGroup
	for j, segIdx := range missing {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[j] = sf.fetchWithRetry(ctx, segIdx)
		}()
	}
	wg.Wait()

	// Report the failure of the lowest segment: that's where the caller's
	// read would have stopped under the old sequential behavior.
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// CancelPendingPrefetch drains every queued prefetch hint. The reader calls
// this when it detects a seek: hints for the abandoned window would otherwise
// keep the prefetch workers — and the connection slots they hold — busy
// downloading data the player just jumped away from (up to a full read-ahead
// window of stale segments) while the blocking foreground read competes for
// leftovers. In-flight downloads are left to finish: a segment completes in
// well under a second and lands in the cache anyway; only not-yet-started
// work is dropped.
func (sf *SegmentFetcher) CancelPendingPrefetch() {
	for {
		select {
		case segIdx := <-sf.prefetchCh:
			sf.clearPrefetchQueued(segIdx)
			sf.stats.PrefetchCancelled.Add(1)
		default:
			return
		}
	}
}

// fetchWithRetry fetches a single segment, retrying transient failures so a
// momentary provider hiccup or stall does not tear down the whole stream.
// Permanent failures (article-not-found) and cancellations return immediately.
func (sf *SegmentFetcher) fetchWithRetry(ctx context.Context, segIdx int) error {
	maxAttempts := sf.config.MaxRetries
	if maxAttempts < 1 {
		maxAttempts = 3
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			// Clear the failed state so the segment can be re-fetched, then
			// back off briefly before retrying. ResetFailed is a CAS: if a
			// concurrent reader fetched the segment meanwhile it stays OnDisk.
			sf.cache.ResetFailed(segIdx)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-sf.ctx.Done():
				return sf.ctx.Err()
			case <-time.After(sf.retryBackoff(attempt)):
			}
		}

		err := sf.Fetch(ctx, segIdx)
		if err == nil {
			return nil
		}
		lastErr = err

		// Don't retry permanent errors or cancellations.
		if nntp.IsArticleNotFoundError(err) || ctx.Err() != nil || sf.ctx.Err() != nil {
			return err
		}
	}
	return lastErr
}

// retryBackoff returns the delay before the given (1-indexed) retry attempt.
func (sf *SegmentFetcher) retryBackoff(attempt int) time.Duration {
	base := sf.config.RetryDelay
	if base <= 0 {
		base = time.Second
	}
	d := base << (attempt - 1)
	if maxDelay := 5 * time.Second; d > maxDelay {
		d = maxDelay
	}
	return d
}

// Close stops all workers and waits for them to finish.
//
// prefetchCh is deliberately never closed: QueuePrefetch can race Close (a
// ReadAtContext already past the reader's closed check), and a send on a
// closed channel panics even inside a select. Workers exit via sf.ctx instead,
// and the channel is garbage-collected with the fetcher.
func (sf *SegmentFetcher) Close() {
	sf.cancel()
	sf.prefetchWg.Wait()
}

// Error types
var (
	ErrSegmentNotFound = &segmentError{msg: "segment not found"}
	ErrCacheClosed     = &segmentError{msg: "cache closed"}
)

type segmentError struct {
	msg string
}

func (e *segmentError) Error() string {
	return e.msg
}
