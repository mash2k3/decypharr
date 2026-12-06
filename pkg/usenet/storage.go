package usenet

import (
	"errors"
	"fmt"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"google.golang.org/protobuf/proto"
)

const (
	metaFileExtension = ".meta"
	metaDirName       = "meta"
)

// ErrNZBNotFound is returned by GetNZB specifically when the meta file
// genuinely doesn't exist on disk (os.IsNotExist), as opposed to some other
// transient read failure (permission, I/O, resource limits). Callers that
// decide whether to permanently purge a queue entry based on this error
// must check for this specific sentinel rather than treating any non-nil
// error the same way - a transient failure isn't proof the entry is an
// orphan.
var ErrNZBNotFound = errors.New("nzb not found")

const (
	NZBStatusPending     = "pending"
	NZBStatusParsing     = "parsing"
	NZBStatusDownloading = "downloading"
	NZBStatusCompleted   = "completed"
	NZBStatusFailed      = "failed"
)

// NZBStorage handles file-based persistence of NZB metadata using protobuf
type NZBStorage struct {
	metaDir string
	logger  zerolog.Logger
	mu      sync.RWMutex // Protects file operations and cached stats

	// Cached stats for fast Stats() reads without filesystem scans.
	metaCount      int
	metaTotalBytes int64
}

// NewNZBStorage creates a new file-based NZB storage
func NewNZBStorage() (*NZBStorage, error) {
	metaDir := filepath.Join(config.GetMainPath(), "usenet", metaDirName)
	if err := os.MkdirAll(metaDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create meta directory: %w", err)
	}

	s := &NZBStorage{
		metaDir: metaDir,
		logger:  logger.New("nzb-storage"),
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.recalculateStatsLocked(); err != nil {
		return nil, fmt.Errorf("failed to initialize NZB stats cache: %w", err)
	}

	return s, nil
}

// metaFilePath returns the path for a given NZB ID
func (s *NZBStorage) metaFilePath(id string) string {
	return filepath.Join(s.metaDir, id+metaFileExtension)
}

// recalculateStatsLocked rebuilds cached stats by scanning metadata files.
// Caller must hold s.mu.
func (s *NZBStorage) recalculateStatsLocked() error {
	entries, err := os.ReadDir(s.metaDir)
	if err != nil {
		return fmt.Errorf("failed to read meta directory: %w", err)
	}

	count := 0
	var totalSize int64
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != metaFileExtension {
			continue
		}
		count++
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("failed to stat meta file %s: %w", entry.Name(), err)
		}
		totalSize += info.Size()
	}

	s.metaCount = count
	s.metaTotalBytes = totalSize
	return nil
}

// AddNZB saves an NZB to file storage
func (s *NZBStorage) AddNZB(nzb *storage.NZB) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	pb := nzbToProto(nzb)
	data, err := proto.Marshal(pb)
	if err != nil {
		return fmt.Errorf("failed to marshal NZB: %w", err)
	}

	path := s.metaFilePath(nzb.ID)
	var oldSize int64
	alreadyExists := false
	if info, statErr := os.Stat(path); statErr == nil {
		alreadyExists = true
		oldSize = info.Size()
	} else if !os.IsNotExist(statErr) {
		return fmt.Errorf("failed to stat existing NZB meta file: %w", statErr)
	}

	// Write atomically using temp file
	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return fmt.Errorf("failed to write NZB meta file: %w", err)
	}

	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to rename NZB meta file: %w", err)
	}

	newSize := int64(len(data))
	if alreadyExists {
		s.metaTotalBytes += newSize - oldSize
	} else {
		s.metaCount++
		s.metaTotalBytes += newSize
	}

	return nil
}

// GetNZB retrieves an NZB from file storage
func (s *NZBStorage) GetNZB(id string) (*storage.NZB, error) {
	return s.getNZB(id, false)
}

// GetNZBUncached retrieves an NZB like GetNZB, then asks the kernel to drop
// the meta file from its page cache. For bulk one-off reads such as a repair
// sweep: a sweep reads thousands of meta files (often megabytes each) that
// nothing reads again soon, and the cached copies are charged to the
// container's memory, so its memory use climbs by gigabytes.
func (s *NZBStorage) GetNZBUncached(id string) (*storage.NZB, error) {
	return s.getNZB(id, true)
}

func (s *NZBStorage) getNZB(id string, dropCache bool) (*storage.NZB, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	path := s.metaFilePath(id)
	data, err := readMetaFile(path, dropCache)
	if err != nil {
		if os.IsNotExist(err) {
			// Only call the manifest missing when its directory is there: an
			// unmounted data dir makes every read ENOENT, and that must not
			// mark the whole library permanently broken.
			if _, dirErr := os.Stat(s.metaDir); dirErr != nil {
				return nil, fmt.Errorf("%w: %s: meta directory unavailable: %v", ErrNZBNotFound, id, dirErr)
			}
			return nil, fmt.Errorf("%w: %s: %w", ErrNZBNotFound, id, customerror.UsenetManifestMissingError)
		}
		return nil, fmt.Errorf("failed to read NZB meta file: %w", err)
	}

	var pb NZBProto
	if err := proto.Unmarshal(data, &pb); err != nil {
		return nil, fmt.Errorf("failed to unmarshal NZB %s: %w: %w", id, err, customerror.UsenetManifestInvalidError)
	}

	return protoToNZB(&pb), nil
}

// readMetaFile reads a whole meta file; with dropCache it then drops the
// file's pages from the kernel's page cache.
func readMetaFile(path string, dropCache bool) ([]byte, error) {
	if !dropCache {
		return os.ReadFile(path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	dropFileCache(f)
	return data, nil
}

// GetNZBHeader retrieves an NZB. Currently identical to GetNZB — this fork's
// meta files use a single full-decode protobuf format, not upstream's
// separate v2 header-only codec (deliberately deferred; see the NNTP 2.4
// backport notes). Kept as a distinct method so callers that only need
// scalar/file metadata, not the full segment map, express that intent now
// and get the cheaper path for free if a header-only codec lands later.
func (s *NZBStorage) GetNZBHeader(id string) (*storage.NZB, error) {
	return s.GetNZB(id)
}

// DeleteNZB removes an NZB from file storage
func (s *NZBStorage) DeleteNZB(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	path := s.metaFilePath(id)
	var oldSize int64
	alreadyExists := false
	if info, statErr := os.Stat(path); statErr == nil {
		alreadyExists = true
		oldSize = info.Size()
	} else if !os.IsNotExist(statErr) {
		return fmt.Errorf("failed to stat NZB meta file before delete: %w", statErr)
	}

	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to delete NZB meta file: %w", err)
	}

	if alreadyExists {
		if s.metaCount > 0 {
			s.metaCount--
		}
		s.metaTotalBytes -= oldSize
		if s.metaTotalBytes < 0 {
			s.metaTotalBytes = 0
		}
	}

	return nil
}

// ForEachNZB iterates over all NZBs in storage
func (s *NZBStorage) ForEachNZB(fn func(*storage.NZB) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entries, err := os.ReadDir(s.metaDir)
	if err != nil {
		return fmt.Errorf("failed to read meta directory: %w", err)
	}

	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != metaFileExtension {
			continue
		}

		path := filepath.Join(s.metaDir, entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			s.logger.Warn().Err(err).Str("file", entry.Name()).Msg("Failed to read NZB meta file")
			continue
		}

		var pb NZBProto
		if err := proto.Unmarshal(data, &pb); err != nil {
			s.logger.Warn().Err(err).Str("file", entry.Name()).Msg("Failed to unmarshal NZB")
			continue
		}

		nzb := protoToNZB(&pb)
		if err := fn(nzb); err != nil {
			return err
		}
	}

	return nil
}

// GetAllNZBIDs returns all NZB IDs in storage
func (s *NZBStorage) GetAllNZBIDs() ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entries, err := os.ReadDir(s.metaDir)
	if err != nil {
		return nil, fmt.Errorf("failed to read meta directory: %w", err)
	}

	var ids []string
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != metaFileExtension {
			continue
		}
		// Extract ID from filename (remove .meta extension)
		id := entry.Name()[:len(entry.Name())-len(metaFileExtension)]
		ids = append(ids, id)
	}

	return ids, nil
}

// Exists checks if an NZB exists in storage
func (s *NZBStorage) Exists(id string) bool {
	path := s.metaFilePath(id)
	_, err := os.Stat(path)
	return err == nil
}

// Count returns the number of NZBs in storage
func (s *NZBStorage) Count() (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.metaCount, nil
}

// Stats returns storage statistics
func (s *NZBStorage) Stats() map[string]interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return map[string]interface{}{
		"count":       s.metaCount,
		"total_bytes": s.metaTotalBytes,
		"meta_dir":    s.metaDir,
	}
}

// ============================================================================
// Conversion functions between storage.NZB and NZBProto
// ============================================================================

func nzbToProto(nzb *storage.NZB) *NZBProto {
	pb := &NZBProto{
		Id:               nzb.ID,
		Name:             nzb.Name,
		Title:            nzb.Title,
		Path:             nzb.Path,
		TotalSize:        nzb.TotalSize,
		DatePostedUnix:   nzb.DatePosted.Unix(),
		Category:         nzb.Category,
		Groups:           nzb.Groups,
		Downloaded:       nzb.Downloaded,
		AddedOnUnix:      nzb.AddedOn.Unix(),
		LastActivityUnix: nzb.LastActivity.Unix(),
		Status:           nzb.Status,
		Progress:         nzb.Progress,
		Percentage:       nzb.Percentage,
		SizeDownloaded:   nzb.SizeDownloaded,
		Eta:              nzb.ETA,
		Speed:            nzb.Speed,
		CompletedOnUnix:  nzb.CompletedOn.Unix(),
		IsBad:            nzb.IsBad,
		Storage:          nzb.Storage,
		FailMessage:      nzb.FailMessage,
		Password:         nzb.Password,
	}

	pb.Files = make([]*NZBFileProto, len(nzb.Files))
	for i, f := range nzb.Files {
		pb.Files[i] = nzbFileToProto(&f)
	}

	return pb
}

func nzbFileToProto(f *storage.NZBFile) *NZBFileProto {
	pb := &NZBFileProto{
		NzbId:         f.NzbID,
		Name:          f.Name,
		InternalPath:  f.InternalPath,
		Size:          f.Size,
		StartOffset:   f.StartOffset,
		Groups:        f.Groups,
		FileType:      string(f.FileType),
		Password:      f.Password,
		IsDeleted:     f.IsDeleted,
		IsStored:      f.IsStored,
		SegmentSize:   f.SegmentSize,
		EncryptionKey: f.EncryptionKey,
		EncryptionIv:  f.EncryptionIV,
		IsEncrypted:   f.IsEncrypted,
	}

	pb.Segments = make([]*NZBSegmentProto, len(f.Segments))
	for i, s := range f.Segments {
		pb.Segments[i] = &NZBSegmentProto{
			Number:           int32(s.Number),
			MessageId:        s.MessageID,
			Bytes:            s.Bytes,
			StartOffset:      s.StartOffset,
			EndOffset:        s.EndOffset,
			Group:            s.Group,
			SegmentDataStart: s.SegmentDataStart,
		}
	}

	return pb
}

func protoToNZB(pb *NZBProto) *storage.NZB {
	nzb := &storage.NZB{
		ID:             pb.Id,
		Name:           pb.Name,
		Title:          pb.Title,
		Path:           pb.Path,
		TotalSize:      pb.TotalSize,
		DatePosted:     time.Unix(pb.DatePostedUnix, 0),
		Category:       pb.Category,
		Groups:         pb.Groups,
		Downloaded:     pb.Downloaded,
		AddedOn:        time.Unix(pb.AddedOnUnix, 0),
		LastActivity:   time.Unix(pb.LastActivityUnix, 0),
		Status:         pb.Status,
		Progress:       pb.Progress,
		Percentage:     pb.Percentage,
		SizeDownloaded: pb.SizeDownloaded,
		ETA:            pb.Eta,
		Speed:          pb.Speed,
		CompletedOn:    time.Unix(pb.CompletedOnUnix, 0),
		IsBad:          pb.IsBad,
		Storage:        pb.Storage,
		FailMessage:    pb.FailMessage,
		Password:       pb.Password,
	}

	nzb.Files = make([]storage.NZBFile, len(pb.Files))
	for i, f := range pb.Files {
		nzb.Files[i] = protoToNZBFile(f)
	}

	return nzb
}

func protoToNZBFile(pb *NZBFileProto) storage.NZBFile {
	f := storage.NZBFile{
		NzbID:         pb.NzbId,
		Name:          pb.Name,
		InternalPath:  pb.InternalPath,
		Size:          pb.Size,
		StartOffset:   pb.StartOffset,
		Groups:        pb.Groups,
		FileType:      storage.NZBFileType(pb.FileType),
		Password:      pb.Password,
		IsDeleted:     pb.IsDeleted,
		IsStored:      pb.IsStored,
		SegmentSize:   pb.SegmentSize,
		EncryptionKey: pb.EncryptionKey,
		EncryptionIV:  pb.EncryptionIv,
		IsEncrypted:   pb.IsEncrypted,
	}

	f.Segments = make([]storage.NZBSegment, len(pb.Segments))
	for i, s := range pb.Segments {
		f.Segments[i] = storage.NZBSegment{
			Number:           int(s.Number),
			MessageID:        s.MessageId,
			Bytes:            s.Bytes,
			StartOffset:      s.StartOffset,
			EndOffset:        s.EndOffset,
			Group:            s.Group,
			SegmentDataStart: s.SegmentDataStart,
		}
	}

	return f
}
