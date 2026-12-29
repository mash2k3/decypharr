package manager

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/go-co-op/gocron/v2"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/manager/link"
	"github.com/sirrobot01/decypharr/pkg/notifications"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
	"github.com/sirrobot01/decypharr/pkg/version"
	"golang.org/x/sync/singleflight"
)

// Manager handles unified torrent management - replaces wire.Store completely
type Manager struct {
	storage      *storage.Storage
	migrator     *Migrator
	repair       *Repair
	clients      *xsync.Map[string, debrid.Client]
	arr          *arr.Storage
	logger       zerolog.Logger
	ready        chan struct{}
	readyOnce    sync.Once
	streamClient *http.Client

	// Migration jobs tracking
	migrationJobs   *xsync.Map[string, *storage.SwitcherJob]
	refreshInterval time.Duration

	config *config.Config

	// Processing workers
	scheduler    gocron.Scheduler
	cetScheduler gocron.Scheduler
	queue        *Queue

	// downloading
	refreshSG singleflight.Group
	// submitSG coalesces concurrent submissions of the same torrent.
	submitSG    singleflight.Group
	linkService *link.Service

	// repair
	fixer *Fixer
	ctx   context.Context

	customFolders *CustomFolders
	mountManager  MountManager
	volumes       volumeChecker // volumeorder.go

	startTime     time.Time
	usenetTimeout time.Duration

	rootInfo   *FileInfo
	entry      *EntryCache
	downloader *Downloader
	usenet     *usenet.Usenet

	// Debrid speed test results storage
	debridSpeedTestResults *xsync.Map[string, debridTypes.SpeedTestResult]

	// Active streams tracking
	activeStreams *xsync.Map[string, *ActiveStream]

	interactive *InteractiveMonitor

	plexProtection *plexProtectionState

	// In-flight queue-processor dispatches, keyed by InfoHash, to prevent
	// duplicate goroutines from processing the same entry when the scheduler
	// re-fires before the previous pass has updated the queue row.
	processingEntries *xsync.Map[string, struct{}]

	// Unified active-download queue for torrent and NZB imports.
	jobQueue  *JobQueue
	nzbSyncMu sync.Mutex

	// Notifications service
	Notifications *notifications.Service

	// nameHydrationTried records hash-named placements already given their one
	// detail fetch this process (see needsSummaryNameHydration).
	nameHydrationTried sync.Map
}

// New creates a new Manager instance
func New() *Manager {
	cfg := config.Get()
	_logger := logger.New("manager")

	strg, err := storage.NewStorage(filepath.Join(config.GetMainPath(), "db"))
	if err != nil {
		panic(fmt.Errorf("failed to create manager storage: %w", err))
	}

	// Initialize debrid registry
	ctx := context.Background()

	// Optimized transport for high-performance streaming with HTTP/2 multiplexing
	// DNS resolver with caching
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,  // Fast connection timeout
		KeepAlive: 30 * time.Second, // Keep connections alive
	}

	torboxCap := newHostConnCap(torboxConnsPerHost)
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: true,
			MinVersion:         tls.VersionTLS12,
			ClientSessionCache: tls.NewLRUClientSessionCache(200),
		},
		TLSHandshakeTimeout:    20 * time.Second,
		MaxIdleConns:           1000,
		MaxIdleConnsPerHost:    500,
		MaxConnsPerHost:        500,
		IdleConnTimeout:        120 * time.Second,
		DisableCompression:     false, // Enable compression for better multiplexing
		DialContext:            torboxCap.wrap(dialer.DialContext),
		Proxy:                  http.ProxyFromEnvironment,
		MaxResponseHeaderBytes: 1 << 20,  // 1MB header buffer for CDN responses
		WriteBufferSize:        32 << 10, // 32KB write buffer
		ReadBufferSize:         32 << 10, // 32KB read buffer
	}

	torboxCap.closeIdle = transport.CloseIdleConnections
	streamClient := &http.Client{
		Timeout:   0,
		Transport: transport,
	}

	usenetTimeout, err := utils.ParseDuration(cfg.Usenet.ProcessingTimeout)
	if err != nil {
		usenetTimeout = 10 * time.Minute
	}

	instance := &Manager{
		storage:                strg,
		clients:                xsync.NewMap[string, debrid.Client](),
		logger:                 _logger,
		migrationJobs:          xsync.NewMap[string, *storage.SwitcherJob](),
		config:                 cfg,
		arr:                    arr.NewStorage(),
		queue:                  newQueue(strg, cfg.RemoveStalledAfter),
		ctx:                    ctx,
		ready:                  make(chan struct{}),
		streamClient:           streamClient,
		usenetTimeout:          usenetTimeout,
		debridSpeedTestResults: xsync.NewMap[string, debridTypes.SpeedTestResult](),
		activeStreams:          xsync.NewMap[string, *ActiveStream](),
		processingEntries:      xsync.NewMap[string, struct{}](),
	}

	instance.init()

	// Create migrator
	return instance
}

func (m *Manager) init() {
	cfg := config.Get()
	scheduler, err := gocron.NewScheduler(gocron.WithLocation(time.Local), gocron.WithGlobalJobOptions(gocron.WithTags("decypharr-manager")))
	if err != nil {
		scheduler, _ = gocron.NewScheduler(gocron.WithGlobalJobOptions(gocron.WithTags("decypharr-manager")))
	}

	// Create CET scheduler for time-specific jobs
	cetLocation, err := time.LoadLocation("CET")
	if err != nil {
		cetLocation = time.UTC
	}
	cetScheduler, err := gocron.NewScheduler(gocron.WithLocation(cetLocation), gocron.WithGlobalJobOptions(gocron.WithTags("decypharr-cet")))
	if err != nil {
		cetScheduler, _ = gocron.NewScheduler(gocron.WithGlobalJobOptions(gocron.WithTags("decypharr-cet")))
	}

	m.config = cfg

	// Recreate queue with new config
	m.queue = newQueue(m.storage, cfg.RemoveStalledAfter)

	// Clear debrid clients so they get recreated with new config
	m.clients = xsync.NewMap[string, debrid.Client]()

	// Reset ready channel and syncTorrents.Once for the next start
	m.ready = make(chan struct{})
	m.readyOnce = sync.Once{}

	m.scheduler = scheduler
	m.cetScheduler = cetScheduler
	m.migrator = NewMigrator(m.storage)
	m.downloader = NewDownloadManager(m)

	// Initialize HTTP pool for streaming
	// Note: We can't create a single pool for all files because the LinkRefresh callback
	// needs torrent+filename context. Instead, manager.Stream will create a pool per request
	// and cache it. This is actually better because different files may have different
	// download links from different CDNs.

	refreshInterval, err := utils.ParseDuration(cfg.RefreshInterval)
	if err != nil {
		refreshInterval = 15 * time.Minute
	}
	m.refreshInterval = refreshInterval

	// initialize debrid clients
	m.initDebridClients()

	// Initialize usenet client
	m.initUsenet()

	// Initialize link service
	m.initLinkService()

	// Init custom folders
	m.initCustomFolders()

	// Initialize fixer
	m.fixer = NewFixer(m)

	// Set mount paths
	m.setMountPaths()

	m.initEntryCache()

	// Initialize notifications service
	m.Notifications = notifications.New(&m.config.Notifications, m.logger)

	// Initialize repair service. It registers with the scheduler in StartWorker.
	m.repair = NewRepair(m)

	// Initialize the unified active-download queue after all processors exist.
	m.initJobQueue()
}

func (m *Manager) initUsenet() {
	usenetClient, err := usenet.New(m.storage.ProviderMetricsStore())
	if err != nil {
		m.logger.Warn().Msg("Usenet client not configured")
		m.usenet = nil
		return
	}
	m.usenet = usenetClient
	// A file whose layout was re-measured from yEnc headers may have a new
	// size; keep the entry's listing in step.
	m.usenet.SetLayoutFixedHook(func(nzb *storage.NZB) {
		m.syncEntryFileSizes(nzb, nzb.TotalSize)
	})
	m.startInteractiveMonitor(m.config)
}

// initLinkService initializes the link service
func (m *Manager) initLinkService() {
	// Pass nil repairer — CLI handles torrent re-insertion via the debrid repair
	// engine. Decypharr's own re-insertion creates ghost entries with raw RD
	// filenames that break the CLI rename mapping.
	m.linkService = link.New(
		m.clients,
		m.refreshTorrent,
		nil,
		func(entry *storage.Entry) error { return m.AddOrUpdate(entry, nil) },
		m.streamClient,
		m.config.Retries,
		logger.New("link"),
	)
}

func (m *Manager) initJobQueue() {
	m.jobQueue = NewJobQueue(m.ctx, m.config.MaxActiveDownloads, func(ctx context.Context, job *Job) {
		m.NotifyBackgroundActivity()
		defer m.NotifyBackgroundActivity()
		m.processJob(ctx, job)
	})
	// Restoring a large active-download queue can take 60-90 minutes
	// (re-parsing every in-flight NZB/torrent). Running it synchronously
	// here blocked Manager construction — and therefore the HTTP server —
	// for the whole duration, during which arrs see "download client
	// unavailable". Background it instead, with the same panic-recovery
	// pattern JobQueue.runJob uses, so a panic here can't take the process
	// down before it's even finished starting.
	go func() {
		defer func() {
			if r := recover(); r != nil {
				m.logger.Error().
					Interface("panic", r).
					Bytes("stack", debug.Stack()).
					Msg("Recovered from panic while restoring active download jobs")
			}
		}()
		m.restoreActiveDownloadJobs()
	}()
}

func (m *Manager) processJob(ctx context.Context, job *Job) {
	if job == nil {
		return
	}
	var err error
	switch job.Type {
	case JobTypeTorrent:
		err = m.processTorrentJob(ctx, job)
	case JobTypeNZB:
		err = m.processNZBJob(ctx, job)
	default:
		err = fmt.Errorf("unknown job type: %s", job.Type)
	}

	if err != nil {
		if ctx.Err() != nil {
			return
		}
		if isTooManyActiveDownloads(err) {
			if job.Entry != nil {
				job.Entry.Status = debridTypes.TorrentStatusQueued
				_ = m.queue.Update(job.Entry)
			}
			m.jobQueue.Retry(job, 30*time.Second)
			return
		}
		m.logger.Error().Err(err).Str("job_id", job.ID).Str("type", string(job.Type)).Msg("Active download failed")
		if job.Entry != nil {
			job.Entry.MarkAsError(err)
			_ = m.queue.Update(job.Entry)
		}
		return
	}
	// The worker slot is released as soon as the job is handed off. Waiting
	// here until the entry left the downloading state parked a worker for the
	// whole post-download lifecycle, including the symlink action's mount
	// wait, so a handful of slow imports stalled every job behind them.
	// processQueuedEntries drives the entry from here.
}

func (m *Manager) migrate() {
	// Check if migration has already been done
	status, err := m.migrator.GetStatus()
	if err == nil && !status.Running && status.Completed > 0 {
		m.logger.Info().
			Int("completed", status.Completed).
			Int("errors", status.Errors).
			Msg("Migration already completed previously")
		return
	}

	// GetReader migration stats to see if there are cache files
	stats, err := m.migrator.GetStats()
	if err != nil {
		m.logger.Warn().Err(err).Msg("Failed to get migration stats")
		return
	}

	cacheFiles, ok := stats["cache_files"].(int)
	if !ok || cacheFiles == 0 {
		return
	}

	cacheTorrents, ok := stats["cache_torrents"].(int)
	if !ok {
		cacheTorrents = 0
	}

	m.logger.Info().
		Int("cache_files", cacheFiles).
		Int("unique_torrents", cacheTorrents).
		Msg("Found cache files, starting automatic migration...")

	// Start migration with backup
	if err := m.migrator.Start(); err != nil {
		m.logger.Error().Err(err).Msg("Failed to start automatic migration")
		return
	}

	m.logger.Info().Msg("Automatic migration started successfully")
}

// Start starts the manager and all its components
func (m *Manager) Start(ctx context.Context) error {
	m.startTime = time.Now()
	m.logger.Info().
		Str("version", version.GetInfo().String()).
		Str("mount_type", string(m.config.Mount.Type)).
		Str("notifications", fmt.Sprintf("%v", m.Notifications.IsEnabled())).
		Str("mount_path", m.config.Mount.MountPath).
		Msg("Starting manager")

	// run the migration process
	m.migrate()

	go func() {
		m.syncTorrents(ctx)
		// Clear Bad flags only for entries that are healthy on RD (downloaded).
		// Genuinely broken entries (hoster unavailable, dead) stay Bad.
		m.clearBadFlagsForHealthyTorrents()
		// Remove ghost entries — raw-RD-named duplicates of CLI-renamed entries.
		m.deleteGhostEntries()
		// Remove sidecar dirs with no matching storage entry (orphans from
		// deleted torrents or old UUID-keyed Decypharr versions).
		m.deleteOrphanSidecars()
		// Sync NZBs
		if err := m.syncNZBs(ctx); err != nil {
			m.logger.Error().Err(err).Msg("Failed to perform initial NZB syncTorrents")
		}
		// Remove queue entries whose NZB meta file is missing — these are orphaned
		// references from a previous instance (e.g. after migrating from decypharr
		// to cli_mount). They would otherwise stall at 0% indefinitely.
		m.purgeOrphanNZBQueueEntries()
		m.purgeCompletedQueueEntriesWithoutStorage()
		if fixNZB := os.Getenv("DECYPHARR_FIX_NZB_SIZES"); fixNZB == "1" {
			m.logger.Info().Msg("Starting NZB file size correction as requested by environment variable")
			m.fixNZBFileSizes(ctx)
		}
	}()

	go m.openVolumeState()

	// Start workers
	if err := m.StartWorker(ctx); err != nil {
		return fmt.Errorf("failed to start manager worker: %w", err)
	}

	// Close ready channel once, safe for multiple calls
	m.readyOnce.Do(func() {
		close(m.ready)
	})

	// Start the mount manager if set
	// This also start thr mounting process
	if m.mountManager != nil {
		if err := m.mountManager.Start(ctx); err != nil {
			// If mount manager fails to start, we log the error but continue running the manager
			m.logger.Error().Err(err).Msg("Failed to start mount manager, continuing without mounting")
			return nil
		}
	}

	return nil
}

// Stop stops the manager and cleans up all resources
func (m *Manager) Stop() error {
	m.logger.Info().Msg("Stopping manager")

	// Stop mount manager first
	if m.mountManager != nil {
		m.logger.Info().Msg("Stopping mount manager")
		if err := m.mountManager.Stop(); err != nil {
			m.logger.Warn().Err(err).Msg("Failed to stop mount manager")
		}
	}

	// Stop schedulers
	if m.scheduler != nil {
		if err := m.scheduler.Shutdown(); err != nil {
			m.logger.Warn().Err(err).Msg("Failed to shutdown scheduler")
		}
	}
	if m.cetScheduler != nil {
		if err := m.cetScheduler.Shutdown(); err != nil {
			m.logger.Warn().Err(err).Msg("Failed to shutdown CET scheduler")
		}
	}

	if m.jobQueue != nil {
		m.logger.Info().Msg("Closing active download queue")
		m.jobQueue.Close()
	}

	m.suspendVolumeCheck()

	// Close usenet connection manager if active
	if m.usenet != nil {
		m.logger.Info().Msg("Closing usenet connections")
		if err := m.usenet.Close(); err != nil {
			m.logger.Warn().Err(err).Msg("Failed to close usenet")
		}
	}

	if m.repair != nil {
		m.repair.Stop()
	}

	// Close storage
	if m.storage != nil {
		m.logger.Info().Msg("Closing storage database")
		if err := m.storage.Close(); err != nil {
			m.logger.Warn().Err(err).Msg("Failed to close storage")
		}
	}

	m.logger.Info().Msg("Manager stopped successfully")
	return nil
}

// Reset resets the manager with the new configuration
// This is called after config changes (e.g., setup wizard) to apply new settings
func (m *Manager) Reset() error {
	m.logger.Info().Msg("Resetting manager with new configuration")

	// Stop resources before resetting
	if err := m.Stop(); err != nil {
		m.logger.Warn().Err(err).Msg("Failed to stop manager during reset")
	}

	// Reopen storage database (it was closed by Stop)
	strg, err := storage.NewStorage(filepath.Join(config.GetMainPath(), "db"))
	if err != nil {
		return fmt.Errorf("failed to reopen storage after reset: %w", err)
	}
	m.storage = strg

	// Reload configuration
	m.init()
	m.logger.Info().Msg("Manager reset complete")
	return nil
}

func (m *Manager) GetStats() (map[string]interface{}, error) {
	count, err := m.storage.Count()
	if err != nil {
		return nil, err
	}

	diskSize := m.storage.DiskSize()
	activeJobs := 0
	completedJobs := 0
	failedJobs := 0
	m.migrationJobs.Range(func(_ string, job *storage.SwitcherJob) bool {
		switch job.Status {
		case storage.SwitcherStatusPending, storage.SwitcherStatusInProgress:
			activeJobs++
		case storage.SwitcherStatusCompleted:
			completedJobs++
		case storage.SwitcherStatusFailed, storage.SwitcherStatusCancelled:
			failedJobs++
		}
		return true
	})

	return map[string]interface{}{
		"total_torrents": count,
		"storage_stats":  map[string]interface{}{"total_size": diskSize},
		"active_jobs":    activeJobs,
		"completed_jobs": completedJobs,
		"failed_jobs":    failedJobs,
	}, nil
}

func (m *Manager) IsReady() chan struct{} {
	return m.ready
}

func (m *Manager) Uptime() time.Duration {
	return time.Since(m.startTime)
}

func (m *Manager) StartTime() time.Time {
	return m.startTime
}

// CRUD operations

func (m *Manager) GetEntryItem(torrentName string) (*storage.EntryItem, error) {
	return m.storage.GetEntryItem(torrentName)
}

func (m *Manager) GetEntryByName(torrentName, filename string) (*storage.Entry, error) {
	// First get entry
	entry, err := m.storage.GetEntryItem(torrentName)
	if err != nil {
		return nil, err
	}

	// Find the file in the entry
	file, err := entry.GetFile(filename)
	if err != nil {
		return nil, err
	}
	return m.GetEntry(file.InfoHash)
}

func (m *Manager) AddOrUpdate(entry *storage.Entry, callback func(t *storage.Entry)) error {
	entry.UpdatedAt = time.Now()
	if err := m.storage.AddOrUpdate(entry); err != nil {
		return err
	}
	if callback != nil {
		go callback(entry)
	}
	return nil
}

// GetEntry gets a torrent by name
func (m *Manager) GetEntry(infohash string) (*storage.Entry, error) {
	return m.storage.Get(infohash)
}

// ReportLiveReadFailure marks a mounted file broken off a real read failure
// (a FUSE backend reporting a failed Read) instead of waiting for the next
// repair sweep to independently rediscover it. See Repair.RecordLiveReadFailure.
func (m *Manager) ReportLiveReadFailure(infoHash, entryName, fileName string, size int64) {
	if m.repair == nil {
		return
	}
	m.repair.RecordLiveReadFailure(infoHash, entryName, fileName, size)
}

// ReportPermanentUsenetReadFailure is ReportLiveReadFailure for read paths that
// don't classify errors themselves (WebDAV). It only marks the file broken when
// the usenet layer has flagged it permanently failed (missing article, or a
// segment that decodes short), so a timeout or other transient error never does.
func (m *Manager) ReportPermanentUsenetReadFailure(infoHash, entryName, fileName string, size int64) {
	if m.usenet == nil || m.usenet.IsFilePermanentlyFailed(infoHash, fileName) == nil {
		return
	}
	m.ReportLiveReadFailure(infoHash, entryName, fileName, size)
}

// RefreshTorrent forces an immediate sync for a specific torrent by infohash.
// Used after re-insertion to pick up the new RD ID without waiting for the 2-min sync cycle.
func (m *Manager) RefreshTorrent(infohash string) (*storage.Entry, error) {
	return m.refreshTorrent(infohash)
}

// RefreshTorrentByRdID syncs a torrent using a specific RD torrent ID, bypassing the
// stale placement ID in storage. Used after CLI re-insertion when RD assigned a new ID.
func (m *Manager) RefreshTorrentByRdID(infohash string, rdID string) (*storage.Entry, error) {
	return m.refreshTorrentByRdID(infohash, rdID)
}

// RefreshTorrentByProviderID syncs a newly-created torrent directly by the
// provider ID returned to the submitting application.
func (m *Manager) RefreshTorrentByProviderID(infohash, provider, providerID string) (*storage.Entry, error) {
	return m.refreshTorrentByProviderID(infohash, provider, providerID)
}

func (m *Manager) EntryExists(infohash string) (bool, error) {
	return m.storage.Exists(infohash)
}

// GetNZBFirstSegmentID returns the first segment MessageID for an NZB entry.
// Used by the CLI sync endpoint to populate nzb_segment_id in the CLI DB.
func (m *Manager) GetNZBFirstSegmentID(infoHash string) string {
	if m.usenet == nil {
		return ""
	}
	nzb, err := m.usenet.GetNZB(infoHash)
	if err != nil || nzb == nil {
		return ""
	}
	for _, f := range nzb.Files {
		if len(f.Segments) > 0 {
			return f.Segments[0].MessageID
		}
	}
	return ""
}

// ClearBadFlag loads the entry from storage, clears Bad=false, and saves it back.
// Called after CLI re-insertion so Decypharr doesn't block playback with "marked as bad".
func (m *Manager) ClearBadFlag(infohash string) {
	entry, err := m.storage.Get(infohash)
	if err != nil || entry == nil {
		return
	}
	if !entry.Bad {
		return
	}
	entry.Bad = false
	if err := m.storage.AddOrUpdate(entry); err != nil {
		m.logger.Warn().Err(err).Str("infohash", infohash).Msg("Failed to clear Bad flag")
		return
	}
	m.logger.Info().Str("infohash", infohash).Str("name", entry.Name).Msg("Cleared Bad flag after re-insertion sync")
}

// clearBadFlagsForHealthyTorrents clears Bad=false only for entries whose
// infohash is present on the debrid provider as a downloaded torrent.
// Called on startup so re-inserted torrents recover automatically after restart.
func (m *Manager) clearBadFlagsForHealthyTorrents() {
	// Build set of downloaded infohashes from all providers
	healthyHashes := make(map[string]bool)
	m.clients.Range(func(_ string, client debrid.Client) bool {
		torrents, err := client.GetTorrents()
		if err != nil {
			return true
		}
		for _, t := range torrents {
			if t.InfoHash != "" {
				healthyHashes[t.InfoHash] = true
			}
		}
		return true
	})
	if len(healthyHashes) == 0 {
		return
	}
	cleared := 0
	_ = m.storage.ForEach(func(entry *storage.Entry) error {
		if !entry.Bad {
			return nil
		}
		if !healthyHashes[entry.InfoHash] {
			return nil // Not on RD as downloaded — leave Bad=true
		}
		entry.Bad = false
		if err := m.storage.AddOrUpdate(entry); err != nil {
			return nil
		}
		m.logger.Info().Str("infohash", entry.InfoHash).Str("name", entry.Name).Msg("Cleared Bad flag on startup (torrent healthy on RD)")
		cleared++
		return nil
	})
	if cleared > 0 {
		m.logger.Info().Int("cleared", cleared).Msg("Cleared Bad flags for healthy torrents on startup")
	}
}

// deleteGhostEntries removes ghost torrent entries — raw-RD-named duplicates of
// CLI-renamed entries. Two cases handled:
//
//  1. Entries sharing the same EntryItem folder name where one is CLI-renamed
//     and the other is not (same content, different folder name format).
//
//  2. Stale raw-name entryItem keys with no backing entry row, detected via
//     info-hash (see Case 3 below) — NOT by file size. An earlier revision of
//     this function also matched broken raw-named entries against CLI-renamed
//     entries purely by exact file size ("Case 2"). That heuristic was removed:
//     file size is not a unique key — unrelated releases routinely land on the
//     same byte count (standardized encode/bitrate tiers), which caused it to
//     misidentify distinct, valid torrents as "ghosts" of each other and delete
//     them from the debrid provider. Do not reintroduce a size-only match here;
//     any replacement must key off info-hash or another value that is actually
//     unique per torrent.
func (m *Manager) deleteGhostEntries() {
	deleted := 0

	// Case 1: entries sharing same EntryItem folder name
	_ = m.storage.ForEachEntryItem(func(item *storage.EntryItem) error {
		if item == nil {
			return nil
		}
		hashSet := make(map[string]struct{})
		for _, f := range item.Files {
			if f != nil && f.InfoHash != "" {
				hashSet[f.InfoHash] = struct{}{}
			}
		}
		if len(hashSet) < 2 {
			return nil
		}

		type entryScore struct {
			entry      *storage.Entry
			hasRenamed bool
		}
		var candidates []entryScore
		for hash := range hashSet {
			e, err := m.storage.Get(hash)
			if err != nil || e == nil || e.Protocol != "torrent" {
				continue
			}
			hasRenamed := e.Name != "" && e.OriginalFilename != "" && e.Name != e.OriginalFilename
			candidates = append(candidates, entryScore{entry: e, hasRenamed: hasRenamed})
		}
		if len(candidates) < 2 {
			return nil
		}

		var primary *storage.Entry
		for _, c := range candidates {
			if c.hasRenamed {
				primary = c.entry
				break
			}
		}
		if primary == nil {
			return nil
		}

		for _, c := range candidates {
			if c.entry.InfoHash == primary.InfoHash || c.hasRenamed {
				continue
			}
			m.deleteEntryAndRDTorrent(c.entry, &deleted)
		}
		return nil
	})

	// Case 3: stale raw-name entryItem keys with no backing entry row.
	// When cli_mount renames an entry it creates a new entryItem under the new
	// name but may leave the old raw-name key in items.db. The old key has no
	// entry row of its own — its files point to hashes that belong to the
	// CLI-renamed entry. Detect these by finding entryItem keys that:
	//   a) look like a raw filename (contain '.' but no '{imdb-' tag)
	//   b) every file in the item points to a hash whose entry is CLI-renamed
	//      (entry.Name != entry.OriginalFilename)
	_ = m.storage.ForEachEntryItem(func(item *storage.EntryItem) error {
		if item == nil || item.Name == "" {
			return nil
		}
		// Skip if it looks like a CLI-renamed folder name
		if strings.Contains(item.Name, "{imdb-") {
			return nil
		}
		// Must look like a raw filename (has extension or dots typical of raw RD names)
		if !strings.Contains(item.Name, ".") {
			return nil
		}
		// Check if all files in this item belong to CLI-renamed entries
		if len(item.Files) == 0 {
			return nil
		}
		allRenamed := true
		for _, f := range item.Files {
			if f == nil || f.InfoHash == "" {
				allRenamed = false
				break
			}
			e, err := m.storage.Get(f.InfoHash)
			if err != nil || e == nil {
				allRenamed = false
				break
			}
			if e.Name == "" || e.OriginalFilename == "" || e.Name == e.OriginalFilename {
				allRenamed = false
				break
			}
			// e.Name != e.OriginalFilename only proves the Entry record was
			// renamed at some point — it does not prove a live EntryItem
			// actually exists under that new name. A rename creates a new
			// EntryItem via updateEntryItem() but never deletes the old
			// one, so this check alone can't distinguish "the renamed copy
			// still exists" from "it was itself deleted/never fully
			// registered, and this raw-named item is the only copy left."
			// Confirmed live: this exact gap deleted a file's sole
			// remaining index entry. Verify a distinct, reachable renamed
			// EntryItem genuinely contains a file with this same info hash
			// before trusting it as a safe-to-delete duplicate.
			renamed, rerr := m.storage.GetEntryItem(e.Name)
			if rerr != nil || renamed == nil || renamed.Name == item.Name {
				allRenamed = false
				break
			}
			hasMatchingFile := false
			for _, rf := range renamed.Files {
				if rf != nil && rf.InfoHash == f.InfoHash {
					hasMatchingFile = true
					break
				}
			}
			if !hasMatchingFile {
				allRenamed = false
				break
			}
		}
		if allRenamed {
			_ = m.storage.DeleteEntryItemByName(item.Name)
			_ = m.storage.DeleteEntryHealth(item.Name)
			deleted++
			m.logger.Info().Str("ghost", item.Name).Msg("Deleted stale raw-name entryItem (all files belong to CLI-renamed entry)")
		}
		return nil
	})

	if deleted > 0 {
		m.logger.Info().Int("deleted", deleted).Msg("Deleted ghost torrent entries on startup")
	}
}

// deleteEntryAndRDTorrent deletes a ghost entry from RD and Decypharr storage.
func (m *Manager) deleteEntryAndRDTorrent(e *storage.Entry, count *int) {
	client := m.ProviderClient(e.ActiveProvider)
	if client != nil {
		placement := e.GetActiveProvider()
		if placement != nil && placement.ID != "" {
			if err := client.DeleteTorrent(placement.ID); err != nil {
				m.logger.Debug().Err(err).Str("name", e.Name).Msg("Failed to delete ghost torrent from RD")
			} else {
				m.logger.Info().Str("name", e.Name).Str("infohash", e.InfoHash).Msg("Deleted ghost torrent from RD")
			}
		}
	}
	if err := m.storage.Delete(e.InfoHash); err != nil {
		m.logger.Warn().Err(err).Str("infohash", e.InfoHash).Msg("Failed to delete ghost entry from storage")
	} else {
		*count++
	}
}

// ClearAllBadFlags resets Bad=false for every entry in storage.
// Called via API to recover all entries marked bad by failed repair attempts.
func (m *Manager) ClearAllBadFlags() int {
	cleared := 0
	_ = m.storage.ForEach(func(entry *storage.Entry) error {
		if !entry.Bad {
			return nil
		}
		entry.Bad = false
		if err := m.storage.AddOrUpdate(entry); err != nil {
			m.logger.Warn().Err(err).Str("infohash", entry.InfoHash).Msg("Failed to clear Bad flag")
			return nil
		}
		m.logger.Info().Str("infohash", entry.InfoHash).Str("name", entry.Name).Msg("Cleared Bad flag on bulk reset")
		cleared++
		return nil
	})
	return cleared
}

func (m *Manager) GetTorrents(filter func(*storage.Entry) bool) ([]*storage.Entry, error) {
	// Use streaming to avoid loading all torrents into memory at once
	var torrents []*storage.Entry
	err := m.storage.ForEach(func(t *storage.Entry) error {
		if filter == nil || filter(t) {
			torrents = append(torrents, t)
		}
		return nil
	})
	return torrents, err
}

func (m *Manager) GetTorrentsCount() (int, error) {
	return m.storage.Count()
}

// DeleteEntry deletes a torrent by infohash
func (m *Manager) DeleteEntry(infohash string, removePlacements bool) error {
	torr, err := m.GetEntry(infohash)
	if err != nil {
		return err
	}
	// Delete active placements from debrid clients
	if removePlacements {
		go m.RemoveTorrentPlacements(torr)
	}

	if err := m.storage.Delete(infohash); err != nil {
		return err
	}

	// Browse/mount deletion previously only removed entries.db rows, leaving
	// completed jobs as ghosts in queue.db (ffprobe reject, repair teardown,
	// manual browse delete, etc.). Best-effort queue cleanup here keeps both
	// stores aligned.
	if m.queue != nil {
		if _, err := m.queue.GetTorrent(infohash); err == nil {
			if err := m.queue.DeleteEntryOnly(infohash); err != nil {
				m.logger.Warn().Err(err).Str("infohash", infohash).Str("name", torr.Name).Msg("Failed to remove queue entry after storage delete")
			} else {
				m.logger.Info().Str("infohash", infohash).Str("name", torr.Name).Msg("Removed queue entry after storage delete")
			}
		}
	}

	// Clean up NZB metadata so WebDAV stops serving the file path after deletion
	if torr.Protocol == config.ProtocolNZB && m.usenet != nil {
		if err := m.usenet.Delete(infohash); err != nil {
			m.logger.Warn().Err(err).Str("infohash", infohash).Msg("Failed to delete NZB metadata after queue entry deletion")
		}
	}

	// Remove any sidecar files stored for this entry
	m.deleteSidecars(infohash)
	// Refresh entry cache
	m.RefreshEntries(true)
	return nil
}

func (m *Manager) DeleteTorrents(infohashes []string, removeFromDebrid bool) error {
	for _, infohash := range infohashes {
		if err := m.DeleteEntry(infohash, removeFromDebrid); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) GetMigrationJob(jobID string) (*storage.SwitcherJob, error) {
	job, exists := m.migrationJobs.Load(jobID)
	if !exists {
		return nil, fmt.Errorf("migration job not found: %s", jobID)
	}
	return job, nil
}

// SubmitJob submits an import to the unified active-download queue.
func (m *Manager) SubmitJob(job *Job) error {
	if m.jobQueue == nil {
		return fmt.Errorf("active download queue not initialized")
	}
	if err := m.jobQueue.Submit(job); err != nil {
		return err
	}
	m.NotifyBackgroundActivity()
	return nil
}
