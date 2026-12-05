package parser

import (
	"bytes"
	"context"
	"fmt"
	"html"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Tensai75/nzbparser"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sourcegraph/conc/iter"
)

var ErrMoreRarDataNeeded = fmt.Errorf("rar: need more data")

var (
	// defaultMaxSnippetSize is used for content-type detection via magic bytes.
	// TS sync-byte check at offset 188 is the deepest we go, so 512 bytes is ample.
	defaultMaxSnippetSize = 512
	// metadataOnly requests the yEnc header (name/size/offsets) without any
	// decoded payload — the connection is drained and returned to the pool.
	metadataOnly = 0
	// seasonRegex matches season indicators like S06, S01, or Season 6 in release names.
	seasonRegex = regexp.MustCompile(`(?i)[.\s]S(\d{1,2})[.\s]|Season\s(\d{1,2})`)
	// obfuscatedHexSuffix matches obfuscated filenames like abc.xyz.06535e0171b4a3.mkv
	// where the base name ends with a hex hash of 8+ characters.
	obfuscatedHexSuffix = regexp.MustCompile(`^(.+)\.([a-f0-9]{8,})$`)
)

// NZBParser provides a simplified, robust NZB parser
type NZBParser struct {
	logger        zerolog.Logger
	manager       *nntp.Client // Connection manager for parsing operations
	maxConcurrent int          // Max concurrent connections
	par2Descs     []Par2FileDesc
	// set by processFileGroups when the main content failed and only a small
	// leftover (usually an unlabelled sample) parsed
	incomplete error
}

// leftoverRatio: when an archive group fails, the largest file that did parse
// must be at least this fraction of the largest failed group, or the NZB is
// rejected.
const leftoverRatio = 4

// leftoverOnly returns an error when archive groups failed and the largest
// file that parsed is too small to be the content (less than 1/leftoverRatio
// of the largest failed group).
//
// It compares largest against largest, not totals, so a season pack where
// some episodes' RAR sets failed still imports the episodes that parsed (each
// is about the size of a failed set), while a lone sample left next to a
// failed main archive is rejected.
func leftoverOnly(files []storage.NZBFile, largestFailedGroup int64) error {
	if largestFailedGroup <= 0 {
		return nil
	}
	var largestKept int64
	for _, f := range files {
		largestKept = max(largestKept, f.Size)
	}
	if largestKept*leftoverRatio >= largestFailedGroup {
		return nil
	}
	return fmt.Errorf("main archive failed to parse (%d MB unreadable); largest other file that parsed is %d MB",
		largestFailedGroup>>20, largestKept>>20)
}

func largestFileSize(files []storage.NZBFile) int64 {
	var n int64
	for _, f := range files {
		n = max(n, f.Size)
	}
	return n
}

// par2SideFile: files whose absence says nothing about the release.
var par2SideFile = regexp.MustCompile(`(?i)\.(par2|nfo|txt|sfv|srr|nzb|md5|url|jpe?g|png|srt|sub|idx|ass)$`)

// absentPar2Content returns the length and name of the largest non-side
// file the PAR2 index lists that the NZB doesn't post (0 when none). Posted
// groups PAR2 can't name could be any absent file, so absent files only
// count when there are more of them than such groups.
func absentPar2Content(descs []Par2FileDesc, groups []FileGroup, kept []storage.NZBFile) (int64, string) {
	if len(descs) == 0 {
		return 0, ""
	}
	key := func(name string) string { return strings.ToLower(path.Base(strings.ReplaceAll(name, "\\", "/"))) }
	listed := make(map[string]bool, len(descs))
	for _, d := range descs {
		listed[key(d.FileName)] = true
	}
	posted := map[string]bool{}
	unmatched := 0
	for _, g := range groups {
		names := []string{g.ActualFilename, g.BaseName}
		for _, f := range g.Files {
			names = append(names, f.Filename)
		}
		known := false
		for _, n := range names {
			if n == "" {
				continue
			}
			posted[key(n)] = true
			known = known || listed[key(n)]
		}
		if !known {
			unmatched++
		}
	}
	for _, f := range kept {
		posted[key(f.Name)] = true
	}
	absent := 0
	var largest int64
	var name string
	for _, d := range descs {
		if posted[key(d.FileName)] {
			continue
		}
		absent++
		if !par2SideFile.MatchString(d.FileName) && int64(d.FileLength) > largest {
			largest, name = int64(d.FileLength), d.FileName
		}
	}
	if absent <= unmatched {
		return 0, ""
	}
	return largest, name
}

func groupBytes(g *FileGroup) int64 {
	var n int64
	for _, f := range g.Files {
		for _, s := range f.Segments {
			n += int64(s.Bytes)
		}
	}
	return n
}

type fileAnalysisResult struct {
	fileSize     int64 // Total decoded size of the NZB file entry.
	lastFileSize int64 // Total decoded size of the last NZB file entry in the group.
	segmentSize  int64 // Decoded size of a single yEnc part/segment.
}

type contentResult struct {
	file           nzbparser.NzbFile
	fileType       storage.NZBFileType
	actualFilename string
	fileSize       int64 // decoded size of the part (from yEnc), if available
	segmentSize    int64 // decoded size of a segment (from yEnc), if available
	partNumber     int64 // yEnc part number, if available
	partBegin      int64 // yEnc begin offset, if available
}

type filePartMeta struct {
	fileSize    int64
	segmentSize int64
	partNumber  int64
	partBegin   int64
}

type FileGroup struct {
	BaseName       string
	ActualFilename string
	Type           storage.NZBFileType
	Files          []nzbparser.NzbFile
	metadata       *fileAnalysisResult
	fileMeta       map[string]filePartMeta
	Groups         map[string]struct{}
	par2Attempted  bool // true once PAR2 deobfuscation has been attempted for this group
}

func (f *FileGroup) getMetadata() *fileAnalysisResult {
	if f.metadata != nil {
		return f.metadata
	}
	// Heuristic: assume segment is ~97% of reported bytes (yEnc overhead)
	if len(f.Files) == 0 || len(f.Files[0].Segments) == 0 {
		return &fileAnalysisResult{}
	}

	metadata := &fileAnalysisResult{}
	// Estimate actual segment size from reported bytes (account for ~3% yEnc overhead)
	reportedBytes := int64(f.Files[0].Segments[0].Bytes)
	if reportedBytes <= 0 {
		reportedBytes = 750000 // Default 750KB segment
	}
	metadata.segmentSize = int64(float64(reportedBytes) * 0.97)
	if metadata.segmentSize <= 0 {
		metadata.segmentSize = reportedBytes
	}
	metadata.fileSize = metadata.segmentSize * int64(len(f.Files[0].Segments))
	metadata.lastFileSize = metadata.segmentSize * int64(len(f.Files[len(f.Files)-1].Segments))
	f.metadata = metadata
	return f.metadata
}

// NewParser creates a new simplified NZB parser with a connection manager
func NewParser(manager *nntp.Client, maxConcurrent int, logger zerolog.Logger) *NZBParser {
	return &NZBParser{
		logger:        logger,
		manager:       manager,
		maxConcurrent: maxConcurrent,
	}
}

var (
	// RAR file patterns - simplified and more accurate
	rarMainPattern       = regexp.MustCompile(`\.rar$`)
	rarPartPattern       = regexp.MustCompile(`\.r\d{2}$`) // .r00, .r01, etc.
	rarVolumePattern     = regexp.MustCompile(`\.part\d+\.rar$`)
	ignoreExtensions     = []string{".sfv", ".nfo", ".jpg", ".png", ".txt", ".srt", ".idx", ".sub"}
	sevenZMainPattern    = regexp.MustCompile(`\.7z$`)
	sevenZPartPattern    = regexp.MustCompile(`\.7z\.\d{3}$`)
	extWithNumberPattern = regexp.MustCompile(`\.[^ "\.]*\.\d+$`)
	volPar2Pattern       = regexp.MustCompile(`(?i)\.vol\d+\+\d+\.par2?$`)
	partPattern          = regexp.MustCompile(`(?i)\.part\d+\.[^ "\.]*$`)
	regularExtPattern    = regexp.MustCompile(`\.[^ "\.]*$`)
)

func (p *NZBParser) Parse(ctx context.Context, filename string, content []byte) (nzb *storage.NZB, groups map[string]*FileGroup, err error) {
	// Recover from panics to prevent crashes
	defer func() {
		if r := recover(); r != nil {
			p.logger.Error().Interface("panic", r).Str("filename", filename).Msg("Panic recovered in Parse")
			err = fmt.Errorf("parse panic: %v", r)
		}
	}()

	// Some NZB writers leave subject empty and put the file description in
	// poster; nzbparser merges files by subject, gluing them into one blob.
	if fixed, n := normalizeNZBSubjects(content); n > 0 {
		p.logger.Info().Int("files", n).Str("filename", filename).Msg("NZB had empty subjects; using the poster attribute")
		content = fixed
	}

	// Parse raw XML
	raw, err := nzbparser.Parse(bytes.NewReader(content))
	if err != nil {
		return nil, nil, fmt.Errorf("failed to parse NZB content: %w", err)
	}
	unescapeSegmentIDs(raw)

	// Create base NZB structure
	nzb = &storage.NZB{
		Files:    []storage.NZBFile{},
		Status:   "parsed",
		Name:     determineNZBName(filename, raw.Meta),
		Title:    raw.Meta["title"],
		Password: raw.Meta["password"],
	}
	// Group files by base Name and type
	fileGroups := p.groupFiles(ctx, raw.Files)

	if len(fileGroups) == 0 {
		return nil, nil, fmt.Errorf("no valid file groups found in NZB")
	}

	// Stat the first segment to confirm connectivity
	checked := false
	for _, group := range fileGroups {
		if len(group.Files) == 0 || len(group.Files[0].Segments) == 0 {
			continue
		}
		segment := group.Files[0].Segments[0]
		err = p.manager.ExecuteWithFailover(ctx, func(conn *nntp.Connection) error {
			_, _, statErr := conn.Stat(segment.Id)
			return statErr
		})
		if err != nil {
			return nil, nil, fmt.Errorf("failed to stat segment %s <%s>: %w", group.ActualFilename, segment.Id, err)
		}
		checked = true
		break
	}
	if !checked {
		return nil, nil, fmt.Errorf("no segments available to stat in NZB")
	}

	nzb.ID = uuid.New().String()
	return nzb, fileGroups, nil
}

// extractSeason attempts to extract a season number from an NZB title.
func extractSeason(name string) string {
	m := seasonRegex.FindStringSubmatch(name)
	if m != nil {
		if m[1] != "" {
			return m[1]
		}
		return m[2]
	}
	return ""
}

// looksObfuscated checks if media files still have obfuscated hash-based names.
func looksObfuscated(files []*storage.NZBFile) bool {
	if len(files) < 2 {
		return false
	}
	var commonPrefix string
	for _, f := range files {
		base := strings.TrimSuffix(f.Name, filepath.Ext(f.Name))
		m := obfuscatedHexSuffix.FindStringSubmatch(base)
		if m == nil {
			return false
		}
		if commonPrefix == "" {
			commonPrefix = m[1]
		} else if m[1] != commonPrefix {
			return false
		}
	}
	return commonPrefix != ""
}

func looksObfuscatedName(name string) bool {
	base := strings.TrimSuffix(name, filepath.Ext(name))
	if base == "" {
		return true
	}
	if obfuscatedHexSuffix.MatchString(base) {
		return true
	}
	if strings.ContainsAny(base, ".-_ []()") {
		return false
	}
	hasLetter := false
	hasDigit := false
	for _, r := range base {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z':
			hasLetter = true
		case r >= '0' && r <= '9':
			hasDigit = true
		default:
			return false
		}
	}
	return len(base) >= 12 && hasLetter && hasDigit
}

func shouldKeepDetectedMediaNames(mediaFiles []*storage.NZBFile) bool {
	if len(mediaFiles) == 0 {
		return true
	}
	unique := make(map[string]struct{}, len(mediaFiles))
	for _, mf := range mediaFiles {
		if looksObfuscatedName(mf.Name) {
			return false
		}
		unique[mf.Name] = struct{}{}
	}
	return len(unique) == len(mediaFiles)
}

func logMediaNameDecision(logger zerolog.Logger, action, reason, oldName, newName string) {
	event := logger.Debug().
		Str("action", action).
		Str("reason", reason).
		Str("old_name", oldName)
	if newName != "" {
		event = event.Str("new_name", newName)
	}
	event.Msg("Media filename decision")
}

// renameMediaFiles applies configured fallback naming only when a meaningful
// filename could not already be discovered from yEnc headers, PAR2 entries, or
// the NZB itself.
func renameMediaFiles(files []storage.NZBFile, mode config.DeobfuscateMode, nzbName string, logger zerolog.Logger) {
	var mediaFiles []*storage.NZBFile
	for i := range files {
		if files[i].FileType == storage.NZBFileTypeMedia {
			mediaFiles = append(mediaFiles, &files[i])
		}
	}
	sort.Slice(mediaFiles, func(i, j int) bool {
		return mediaFiles[i].Number < mediaFiles[j].Number
	})
	if len(mediaFiles) == 1 {
		// Always rename single-file NZBs to the NZB entry name when deobfuscation
		// is enabled. For single files the NZB entry name (set by cli_debrid) is
		// always more useful than whatever the indexer embedded in the NZB subject
		// line — whether that is a raw release name, a hash, or anything else.
		// The looksObfuscatedName guard only makes sense for multi-file packs where
		// individual per-episode names should be preserved.
		oldName := mediaFiles[0].Name
		fileExt := filepath.Ext(mediaFiles[0].Name)
		nzbExt := filepath.Ext(nzbName)
		if fileExt != "" && !strings.EqualFold(nzbExt, fileExt) {
			mediaFiles[0].Name = nzbName + fileExt
		} else {
			mediaFiles[0].Name = nzbName
		}
		logMediaNameDecision(logger, "fallback_renamed", "single_file_nzb_name", oldName, mediaFiles[0].Name)
		return
	}
	if shouldKeepDetectedMediaNames(mediaFiles) {
		for _, mf := range mediaFiles {
			logMediaNameDecision(logger, "kept_discovered", "multi_unique_meaningful_names", mf.Name, mf.Name)
		}
		return
	}
	if len(mediaFiles) > 1 && !looksObfuscated(mediaFiles) {
		unique := make(map[string]struct{}, len(mediaFiles))
		for _, mf := range mediaFiles {
			unique[mf.Name] = struct{}{}
		}
		if len(unique) == len(mediaFiles) {
			for _, mf := range mediaFiles {
				logMediaNameDecision(logger, "kept_discovered", "multi_unique_non_obfuscated_names", mf.Name, mf.Name)
			}
			return
		}
	}
	for i, mf := range mediaFiles {
		oldName := mf.Name
		fileExt := filepath.Ext(mf.Name)
		if mode == config.DeobfuscateModeSeasonEp {
			if season := extractSeason(nzbName); season != "" {
				seasonNum, _ := strconv.Atoi(season)
				mf.Name = fmt.Sprintf("S%02dE%02d%s", seasonNum, i+1, fileExt)
			} else {
				mf.Name = fmt.Sprintf("%s - %02d%s", nzbName, i+1, fileExt)
			}
		} else {
			mf.Name = fmt.Sprintf("%s - %02d%s", nzbName, i+1, fileExt)
		}
		logMediaNameDecision(logger, "fallback_renamed", "configured_mode", oldName, mf.Name)
	}
}

func (p *NZBParser) isDeobfuscationEnabled() bool {
	cfg := config.Get()
	return cfg.Usenet.DeobfuscateMode.IsValid() && cfg.Usenet.DeobfuscateMode != config.DeobfuscateModeOff
}

func (p *NZBParser) Process(ctx context.Context, nzb *storage.NZB, groups map[string]*FileGroup) (result *storage.NZB, err error) {
	// Recover from panics to prevent crashes
	defer func() {
		if r := recover(); r != nil {
			p.logger.Error().Interface("panic", r).Str("nzb", nzb.Name).Msg("Panic recovered in Process")
			err = fmt.Errorf("process panic: %v", r)
		}
	}()

	// Parse each group (with deferred archive option)
	p.par2Descs = nil
	p.incomplete = nil
	files := p.processFileGroups(ctx, groups, nzb.Password)

	if p.incomplete != nil {
		return nil, p.incomplete
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no valid files found in NZB")
	}

	cfg := config.Get()

	// Before renaming: see dropSamples.
	files, skippedFiles := dropSamples(files, cfg)
	var skippedErr error
	if skippedFiles > 0 {
		skippedErr = config.ErrFileIsSample
	}

	// Handle deobfuscation renaming for media files
	if p.isDeobfuscationEnabled() {
		renameMediaFiles(files, cfg.Usenet.DeobfuscateMode, nzb.Name, p.logger)
	}

	// Before the size/sample filter, so a duplicate renamed as a sample is
	// filtered like any other sample.
	if renamed := uniquifyFileNames(files); renamed > 0 {
		p.logger.Warn().Int("renamed", renamed).Str("nzb", nzb.Name).
			Msg("Files with duplicate names in NZB were renamed so each one is listed and streamed separately")
	}

	// Calculate total Size
	for _, file := range files {
		if err := cfg.IsFileAllowed(file.Name, file.Size); err != nil {
			skippedFiles++
			skippedErr = err
			continue
		}
		nzb.TotalSize += file.Size
		file.NzbID = nzb.ID
		nzb.Files = append(nzb.Files, file)
	}
	if skippedFiles > 0 {
		p.logger.Info().Err(skippedErr).Int("skipped_files", skippedFiles).Str("nzb", nzb.Name).Msg("Some files were skipped due to size or extension restrictions")
	}
	if len(nzb.Files) == 0 {
		if skippedFiles > 0 {
			return nil, fmt.Errorf("all files were skipped due to size or extension restrictions(error %v)", skippedErr)
		}
		return nil, fmt.Errorf("no valid files found in NZB after processing")
	}
	return nzb, nil
}

// dropSamples removes samples (when AllowSamples is off) by their real names
// and archive paths, and returns how many it removed. It must run before
// renameMediaFiles: when the sample is the only media file left (the main
// file sat in a nested archive), the single-file rename gives it the NZB name
// and the later filter can no longer tell it is a sample, so an 85 MB sample
// was served as the episode.
func dropSamples(files []storage.NZBFile, cfg *config.Config) ([]storage.NZBFile, int) {
	kept := files[:0]
	dropped := 0
	for _, file := range files {
		if cfg.IsSampleBlocked(file.Name) || (file.InternalPath != "" && cfg.IsSampleBlocked(file.InternalPath)) {
			dropped++
			continue
		}
		kept = append(kept, file)
	}
	return kept, dropped
}

// sampleSizeRatio: a file sharing its name with one at least this many times
// its size is that release's sample.
const sampleSizeRatio = 4

// uniquifyFileNames gives every file in an NZB a distinct name. The manager
// keys an entry's files by name (last one wins) while the stream path picked
// the first match, so two files sharing a name (e.g. a main file and a sample
// from separate obfuscated RAR sets) were listed with one file's size and
// streamed from the other.
//
// Within a group of same-named files the largest keeps the name, whatever its
// position. A much smaller one (under 1/sampleSizeRatio of it) is the sample
// and becomes "<name>-sample<ext>": the AllowSamples filter then drops it, and
// Plex ignores "-sample" files when samples are allowed. Others get " (2)",
// " (3)", ... before the extension. Returns how many files were renamed.
func uniquifyFileNames(files []storage.NZBFile) int {
	taken := make(map[string]struct{}, len(files))
	groups := make(map[string][]int, len(files))
	var order []string
	for i := range files {
		key := strings.ToLower(files[i].Name)
		taken[key] = struct{}{}
		if _, ok := groups[key]; !ok {
			order = append(order, key)
		}
		groups[key] = append(groups[key], i)
	}
	free := func(candidate string) bool {
		_, used := taken[strings.ToLower(candidate)]
		return !used
	}

	renamed := 0
	for _, key := range order {
		idxs := groups[key]
		if len(idxs) < 2 {
			continue
		}
		largest := idxs[0]
		for _, i := range idxs[1:] {
			if files[i].Size > files[largest].Size {
				largest = i
			}
		}
		for _, i := range idxs {
			if i == largest {
				continue
			}
			name := files[i].Name
			ext := filepath.Ext(name)
			base := strings.TrimSuffix(name, ext)
			isSample := files[i].Size > 0 && files[i].Size*sampleSizeRatio < files[largest].Size
			candidate := ""
			for n := 1; ; n++ {
				switch {
				case isSample && n == 1:
					candidate = base + "-sample" + ext
				case isSample:
					candidate = fmt.Sprintf("%s-sample (%d)%s", base, n, ext)
				case n == 1:
					continue
				default:
					candidate = fmt.Sprintf("%s (%d)%s", base, n, ext)
				}
				if free(candidate) {
					break
				}
			}
			taken[strings.ToLower(candidate)] = struct{}{}
			files[i].Name = candidate
			renamed++
		}
	}
	return renamed
}

func (p *NZBParser) groupFiles(ctx context.Context, files nzbparser.NzbFiles) map[string]*FileGroup {
	// Assign XML document order as Number for files with uniform Number values.
	// This preserves upload order for obfuscated archives where the subject
	// line doesn't contain file number patterns like [X/Y].
	if len(files) > 1 {
		allSameNumber := true
		firstNum := files[0].Number
		for _, f := range files[1:] {
			if f.Number != firstNum {
				allSameNumber = false
				break
			}
		}
		if allSameNumber {
			for i := range files {
				files[i].Number = i + 1
			}
		}
	}

	var unknownFiles []nzbparser.NzbFile
	var allFiles []contentResult

	for _, file := range files {
		if len(file.Segments) == 0 {
			continue
		}

		fileType := p.detectFileType(file.Filename)
		if fileType == storage.NZBFileTypePar2 {
			allFiles = append(allFiles, contentResult{
				file:           file,
				fileType:       fileType,
				actualFilename: file.Filename,
			})
			continue
		}

		if fileType == storage.NZBFileTypeUnknown {
			unknownFiles = append(unknownFiles, file)
		} else {
			allFiles = append(allFiles, contentResult{
				file:           file,
				fileType:       fileType,
				actualFilename: file.Filename,
			})
		}
	}

	unknownResults := p.batchDetectContentTypes(ctx, unknownFiles)

	// Obfuscated posts can give one volume a real-looking subject
	// ("<random>.part01.rar") and leave the rest extensionless. The
	// extensionless ones group by their yEnc names, so the subject-named one
	// lands in a group of its own and the archive is split in two: one half
	// serves only its first volume, the other has no start. Once content
	// detection has found RAR volumes, read the yEnc names of the
	// subject-named RAR files too so every volume groups by its real name.
	if containsRarResult(unknownResults) {
		var subjectRars []nzbparser.NzbFile
		var subjectRarIdx []int
		for i, item := range allFiles {
			if item.fileType == storage.NZBFileTypeRar {
				subjectRars = append(subjectRars, item.file)
				subjectRarIdx = append(subjectRarIdx, i)
			}
		}
		for j, r := range p.batchDetectContentTypes(ctx, subjectRars) {
			if r.fileType == storage.NZBFileTypeRar && r.actualFilename != "" {
				allFiles[subjectRarIdx[j]] = r
			}
		}
	}

	// Add unknown results
	allFiles = append(allFiles, unknownResults...)

	groups := p.groupProcessedFiles(allFiles)

	// Merge obfuscated RAR groups - when subjects are random strings,
	// each RAR volume gets its own group. This merges them back together.
	groups = p.mergeObfuscatedRarGroups(groups)

	return groups
}

func containsRarResult(results []contentResult) bool {
	for _, r := range results {
		if r.fileType == storage.NZBFileTypeRar && r.actualFilename != "" {
			return true
		}
	}
	return false
}

// mergeObfuscatedRarGroups detects and merges RAR FileGroups that likely belong
// to the same multi-volume archive but couldn't be grouped due to obfuscated
// subjects/filenames.
//
// Obfuscation detection: When an NZB has random subjects (e.g., "yXIBWWn7qKVUVpS6")
// instead of descriptive filenames (e.g., "movie.part01.rar"), each RAR volume
// ends up in its own single-file group. This function merges those back together.
func (p *NZBParser) mergeObfuscatedRarGroups(groups map[string]*FileGroup) map[string]*FileGroup {
	// Collect all single-file RAR groups (potential obfuscation victims)
	var singleFileRarGroups []*FileGroup
	var otherGroups []*FileGroup

	for _, group := range groups {
		if group.Type == storage.NZBFileTypeRar && len(group.Files) == 1 {
			singleFileRarGroups = append(singleFileRarGroups, group)
		} else {
			otherGroups = append(otherGroups, group)
		}
	}

	// If we have multiple single-file RAR groups, this is likely obfuscation
	// Merge them into a single group
	if len(singleFileRarGroups) > 1 {
		p.logger.Debug().
			Int("single_file_rar_groups", len(singleFileRarGroups)).
			Msg("Detected potential obfuscated RAR archive, merging groups")

		// Create a merged group using the first group as base
		mergedGroup := &FileGroup{
			BaseName:       singleFileRarGroups[0].BaseName,
			ActualFilename: singleFileRarGroups[0].ActualFilename,
			Type:           storage.NZBFileTypeRar,
			Files:          make([]nzbparser.NzbFile, 0, len(singleFileRarGroups)),
			Groups:         make(map[string]struct{}),
		}

		// Merge all files from single-file RAR groups
		for _, group := range singleFileRarGroups {
			mergedGroup.Files = append(mergedGroup.Files, group.Files...)
			for g := range group.Groups {
				mergedGroup.Groups[g] = struct{}{}
			}
		}

		// Sort merged files by their NZB file Number (index in original NZB)
		// This preserves upload order which typically matches volume order
		// for multi-volume RAR archives uploaded sequentially
		sort.Slice(mergedGroup.Files, func(i, j int) bool {
			// Use the NZB file Number field which represents order in NZB
			return mergedGroup.Files[i].Number < mergedGroup.Files[j].Number
		})

		// Rebuild the groups map with the merged group
		result := make(map[string]*FileGroup)
		result[mergedGroup.BaseName] = mergedGroup
		for _, group := range otherGroups {
			result[group.BaseName] = group
		}

		p.logger.Info().
			Int("merged_files", len(mergedGroup.Files)).
			Str("group_name", mergedGroup.BaseName).
			Msg("Merged obfuscated RAR groups into single group")

		return result
	}

	// No merging needed
	return groups
}

// Batch process unknown files in parallel
func (p *NZBParser) batchDetectContentTypes(ctx context.Context, unknownFiles []nzbparser.NzbFile) []contentResult {
	if len(unknownFiles) == 0 {
		return nil
	}

	// Use up to maxConcurrent workers — same budget as the rest of the parser.
	workers := min(len(unknownFiles), p.maxConcurrent)

	mapper := iter.Mapper[nzbparser.NzbFile, contentResult]{
		MaxGoroutines: workers, // limit concurrency
	}

	mapped := mapper.Map(unknownFiles, func(f *nzbparser.NzbFile) contentResult {
		// You can still pass ctx through to your inner function.
		detectedType, actualFilename, err := p.detectFileTypeByContent(ctx, *f)
		if err != nil {
			p.logger.Trace().
				Err(err).
				Str("file", f.Filename).
				Msg("Failed to detect file type by content")
		}

		return contentResult{
			file:           *f,
			fileType:       detectedType,
			actualFilename: actualFilename,
		}
	})

	processed := make([]contentResult, 0, len(mapped))
	for _, r := range mapped {
		processed = append(processed, r)
	}
	return processed
}

// Group already processed files (fast)
func (p *NZBParser) groupProcessedFiles(allFiles []contentResult) map[string]*FileGroup {
	groups := make(map[string]*FileGroup)

	for _, item := range allFiles {
		// Skip unwanted files
		if item.fileType == storage.NZBFileTypeIgnore {
			continue
		}

		// If we only got the name from yEnc, try to infer type from it.
		if item.fileType == storage.NZBFileTypeUnknown && item.actualFilename != "" {
			if detected := p.detectFileType(item.actualFilename); detected != storage.NZBFileTypeUnknown {
				item.fileType = detected
			}
		}

		var groupKey string
		if item.actualFilename != "" && item.actualFilename != item.file.Filename {
			groupKey = p.getBaseFilename(item.actualFilename)
		} else {
			groupKey = item.file.Basefilename
		}
		if groupKey == "" {
			groupKey = p.getBaseFilename(item.file.Filename)
			if groupKey == "" {
				groupKey = item.file.Filename
			}
		}

		// Keep PAR2 files in their own groups even when they share the same logical
		// base name as the actual payload archive.
		if item.fileType == storage.NZBFileTypePar2 {
			parName := item.actualFilename
			if parName == "" {
				parName = item.file.Filename
			}
			if parName != "" {
				groupKey = "par2::" + parName
			}
		}

		group, exists := groups[groupKey]
		if !exists {
			group = &FileGroup{
				ActualFilename: item.actualFilename,
				BaseName:       groupKey,
				Type:           item.fileType,
				Files:          []nzbparser.NzbFile{},
				fileMeta:       make(map[string]filePartMeta),
				Groups:         make(map[string]struct{}),
			}
			groups[groupKey] = group
		} else if group.Type == storage.NZBFileTypeUnknown && item.fileType != storage.NZBFileTypeUnknown {
			group.Type = item.fileType
		}
		if group.ActualFilename == "" && item.actualFilename != "" {
			group.ActualFilename = item.actualFilename
		}

		// Update filename — only when content detection actually produced
		// one. A file whose yEnc header carried no name would otherwise
		// blank out a perfectly good subject-derived filename, losing the
		// only extension source for that file.
		if item.actualFilename != "" {
			item.file.Filename = item.actualFilename
		}

		group.Files = append(group.Files, item.file)
		for _, g := range item.file.Groups {
			group.Groups[g] = struct{}{}
		}

		if item.fileSize > 0 || item.segmentSize > 0 || item.partNumber > 0 || item.partBegin > 0 {
			if group.fileMeta == nil {
				group.fileMeta = make(map[string]filePartMeta)
			}
			metaKey := fileMetaKey(item.file)
			if metaKey != "" {
				meta := group.fileMeta[metaKey]
				if meta.fileSize == 0 && item.fileSize > 0 {
					meta.fileSize = item.fileSize
				}
				if meta.segmentSize == 0 && item.segmentSize > 0 {
					meta.segmentSize = item.segmentSize
				}
				if meta.partNumber == 0 && item.partNumber > 0 {
					meta.partNumber = item.partNumber
				}
				if meta.partBegin == 0 && item.partBegin > 0 {
					meta.partBegin = item.partBegin
				}
				group.fileMeta[metaKey] = meta
			}
		}
	}

	return groups
}

func (p *NZBParser) getBaseFilename(filename string) string {
	if filename == "" {
		return ""
	}

	// First remove any quotes and trim spaces
	cleaned := strings.Trim(filename, `" -`)

	// Check for vol\d+\+\d+\.par2? (PAR2 Volume files)
	if volPar2Pattern.MatchString(cleaned) {
		return volPar2Pattern.ReplaceAllString(cleaned, "")
	}

	// Check for part\d+\.[^ "\.]* (part files like .part01.rar)

	if partPattern.MatchString(cleaned) {
		return partPattern.ReplaceAllString(cleaned, "")
	}

	// Check for [^ "\.]*\.\d+ (extensions with numbers like .7z.001, .r01, etc.)
	if extWithNumberPattern.MatchString(cleaned) {
		return extWithNumberPattern.ReplaceAllString(cleaned, "")
	}

	// Check for regular extensions [^ "\.]*

	if regularExtPattern.MatchString(cleaned) {
		return regularExtPattern.ReplaceAllString(cleaned, "")
	}

	return cleaned
}

// Simplified file type detection
func (p *NZBParser) detectFileType(filename string) storage.NZBFileType {
	lower := strings.ToLower(filename)

	// Check for media first
	if utils.IsMediaFile(lower) {
		return storage.NZBFileTypeMedia
	}

	// Check rar next
	if p.isRarFile(lower) {
		return storage.NZBFileTypeRar
	}

	if strings.HasSuffix(lower, ".par2") {
		return storage.NZBFileTypePar2
	}

	// Check for 7z files
	if sevenZMainPattern.MatchString(lower) || sevenZPartPattern.MatchString(lower) {
		return storage.NZBFileTypeSevenZip
	}

	if strings.HasSuffix(lower, ".zip") || strings.HasSuffix(lower, ".tar") ||
		strings.HasSuffix(lower, ".gz") || strings.HasSuffix(lower, ".bz2") {
		if strings.HasSuffix(lower, ".zip") {
			return storage.NZBFileTypeZip
		}
		return storage.NZBFileTypeUnknown
	}

	// Check for ignored file types
	for _, ext := range ignoreExtensions {
		if strings.HasSuffix(lower, ext) {
			return storage.NZBFileTypeIgnore
		}
	}
	// Default to unknown type
	return storage.NZBFileTypeUnknown
}

// Simplified RAR detection
func (p *NZBParser) isRarFile(filename string) bool {
	return rarMainPattern.MatchString(filename) ||
		rarPartPattern.MatchString(filename) ||
		rarVolumePattern.MatchString(filename)
}

func (p *NZBParser) processFileGroups(ctx context.Context, groups map[string]*FileGroup, password string) []storage.NZBFile {
	if len(groups) == 0 {
		return nil
	}
	rarCounts, sevenZCounts, zipCounts, mediaCounts, deferredCounts := 0, 0, 0, 0, 0

	// Process PAR2 groups first to build deobfuscation data.
	// Prefer the smallest candidate first because the main/index PAR2 usually
	// has the fewest segments, while recovery volumes often contain no FileDesc packets.
	par2Groups := make([]*FileGroup, 0)
	for _, g := range groups {
		if g.Type == storage.NZBFileTypePar2 && len(g.Files) > 0 {
			par2Groups = append(par2Groups, g)
		}
	}
	sort.SliceStable(par2Groups, func(i, j int) bool {
		si := len(par2Groups[i].Files[0].Segments)
		sj := len(par2Groups[j].Files[0].Segments)
		if si != sj {
			return si < sj
		}
		if par2Groups[i].ActualFilename != par2Groups[j].ActualFilename {
			return par2Groups[i].ActualFilename < par2Groups[j].ActualFilename
		}
		return par2Groups[i].BaseName < par2Groups[j].BaseName
	})
	for _, g := range par2Groups {
		p.logger.Debug().
			Str("group", g.BaseName).
			Int("segments", len(g.Files[0].Segments)).
			Msg("Processing PAR2 group for deobfuscation")
		_, _ = p.processFileGroup(ctx, g, password)
		if len(p.par2Descs) > 0 {
			break
		}
	}

	// Convert map into slice of *values*, not pointers
	fileGroups := make([]FileGroup, 0, len(groups))
	for _, g := range groups {
		if len(g.Files) == 0 {
			continue
		}
		if g.Type == storage.NZBFileTypePar2 {
			continue
		}
		fileGroups = append(fileGroups, *g)
	}

	// Use a Mapper with limited concurrency to prevent goroutine explosion
	// when nested with RAR/archive parsers that also use parallel processing
	mapper := iter.Mapper[FileGroup, []*storage.NZBFile]{
		MaxGoroutines: p.maxConcurrent,
	}

	var failedMu sync.Mutex
	var largestFailedGroup int64
	results := mapper.Map(fileGroups, func(g *FileGroup) []*storage.NZBFile {
		files, err := p.processFileGroup(ctx, g, password)
		if err != nil {
			p.logger.Warn().Err(err).Str("group", g.BaseName).Msg("Failed to process file group")
			switch g.Type {
			case storage.NZBFileTypeRar, storage.NZBFileTypeSevenZip, storage.NZBFileTypeZip, storage.NZBFileTypeUnknown:
				failedMu.Lock()
				largestFailedGroup = max(largestFailedGroup, groupBytes(g))
				failedMu.Unlock()
			}
			return nil
		}
		switch g.Type {
		case storage.NZBFileTypeRar, storage.NZBFileTypeSevenZip, storage.NZBFileTypeZip, storage.NZBFileTypeUnknown:
			// A RAR set stored inside the archive: open it in place.
			files = p.unnestRAR(ctx, files, password, 0)
		}
		return files
	})

	// Filter nils
	var files []storage.NZBFile
	for _, groupFiles := range results {
		for _, f := range groupFiles {
			if f != nil {
				files = append(files, *f)
				// Count types
				switch f.FileType {
				case storage.NZBFileTypeRar:
					rarCounts++
				case storage.NZBFileTypeSevenZip:
					sevenZCounts++
				case storage.NZBFileTypeZip:
					zipCounts++
				case storage.NZBFileTypeMedia:
					mediaCounts++
				}
			}
		}
	}

	// The main archive failed (missing first volume, missing articles) and only
	// a small file survived - e.g. an unlabelled sample "238235-0.mkv" next to
	// a 2.4 GB RAR set. Serving it would put a one-minute clip in the library.
	// Skip it when the context ended: groups then fail from the timeout or
	// cancel, not because the release is incomplete, and the caller needs the
	// timeout error rather than "main archive failed to parse".
	if err := leftoverOnly(files, largestFailedGroup); err != nil && ctx.Err() == nil {
		p.logger.Warn().Err(err).Int("kept_files", len(files)).Msg("Rejecting NZB: main archive failed and only a small leftover parsed")
		p.incomplete = err
		return nil
	}
	// Same for a file the PAR2 index lists that the NZB never posts: a movie
	// NZB carrying only the sample of the film its PAR2 describes would put
	// the sample in the library.
	if absent, name := absentPar2Content(p.par2Descs, fileGroups, files); absent > 0 && ctx.Err() == nil {
		if leftoverOnly(files, absent) != nil {
			err := fmt.Errorf("%q (%d MB) is listed in the PAR2 index but not posted in the NZB; largest file that parsed is %d MB",
				name, absent>>20, largestFileSize(files)>>20)
			p.logger.Warn().Err(err).Int("kept_files", len(files)).Msg("Rejecting NZB: main file not posted and only a small leftover parsed")
			p.incomplete = err
			return nil
		}
	}

	// Count deferred archives
	for _, g := range fileGroups {
		switch g.Type {
		case storage.NZBFileTypeRar, storage.NZBFileTypeSevenZip, storage.NZBFileTypeZip:
			deferredCounts++
		}
	}

	return files
}

// Simplified individual group processing
func (p *NZBParser) processFileGroup(ctx context.Context, group *FileGroup, password string) ([]*storage.NZBFile, error) {
	if err := p.enrichGroupWithFileInfo(ctx, group); err != nil {
		return nil, err
	}

	switch group.Type {
	case storage.NZBFileTypeMedia:
		return wrapNZBFile(p.processMediaFile(group, password))
	case storage.NZBFileTypePar2:
		return p.processPar2Group(ctx, group)
	case storage.NZBFileTypeUnknown:
		if len(p.par2Descs) > 0 {
			return p.par2DeobfuscationAttempt(ctx, group, password)
		}
		return nil, fmt.Errorf("unsupported file type: %v", group.Type)
	case storage.NZBFileTypeRar:
		rarParser := NewRARParser(p.manager, p.maxConcurrent, p.logger)
		files, err := rarParser.Process(ctx, group, password)
		if err == nil {
			if verr := p.verifyMediaHeaders(ctx, files); verr != nil {
				// Volumes were stitched in the wrong order and the RAR headers
				// couldn't say which is right. PAR2 knows every volume's real
				// filename (.partNN.rar), so rename from it and retry; if that
				// isn't possible, fail the import rather than serve garbage.
				if len(p.par2Descs) > 0 && !group.par2Attempted {
					return p.par2DeobfuscationAttempt(ctx, group, password)
				}
				return nil, verr
			}
		}
		if err != nil && strings.Contains(err.Error(), "unknown RAR format") {
			p.logger.Warn().Str("group", group.BaseName).Msg("RAR parser failed with unknown format, attempting fallback to SevenZip parser")
			zipParser := NewSevenZParser(p.manager, p.maxConcurrent, p.logger)
			files, err = zipParser.Process(ctx, group, password)
			if err != nil && strings.Contains(err.Error(), "unexpected id") {
				p.logger.Warn().Str("group", group.BaseName).Msg("SevenZip parser also failed, attempting fallback to ZIP parser")
				realZipParser := NewZIPParser(p.manager, p.maxConcurrent, p.logger)
				files, err = realZipParser.Process(ctx, group, password)
				if err != nil && (strings.Contains(err.Error(), "central directory") || strings.Contains(err.Error(), "signature not found")) {
					return p.par2DeobfuscationAttempt(ctx, group, password)
				}
			}
		}
		return files, err
	case storage.NZBFileTypeSevenZip:
		zipParser := NewSevenZParser(p.manager, p.maxConcurrent, p.logger)
		files, err := zipParser.Process(ctx, group, password)
		if err != nil && strings.Contains(err.Error(), "unexpected id") {
			p.logger.Warn().Str("group", group.BaseName).Msg("SevenZip parser failed with unexpected id, attempting fallback to RAR parser")
			rarParser := NewRARParser(p.manager, p.maxConcurrent, p.logger)
			files, err = rarParser.Process(ctx, group, password)
			if err != nil && strings.Contains(err.Error(), "unknown RAR format") {
				p.logger.Warn().Str("group", group.BaseName).Msg("RAR parser also failed, attempting fallback to ZIP parser")
				realZipParser := NewZIPParser(p.manager, p.maxConcurrent, p.logger)
				files, err = realZipParser.Process(ctx, group, password)
				if err != nil && (strings.Contains(err.Error(), "central directory") || strings.Contains(err.Error(), "signature not found")) {
					return p.par2DeobfuscationAttempt(ctx, group, password)
				}
			}
		}
		return files, err
	case storage.NZBFileTypeZip:
		zipParser := NewZIPParser(p.manager, p.maxConcurrent, p.logger)
		files, err := zipParser.Process(ctx, group, password)
		if err != nil && (strings.Contains(err.Error(), "central directory") || strings.Contains(err.Error(), "signature not found")) {
			p.logger.Warn().Str("group", group.BaseName).Msg("ZIP parser failed, attempting fallback to SevenZip parser")
			sevenZParser := NewSevenZParser(p.manager, p.maxConcurrent, p.logger)
			files, err = sevenZParser.Process(ctx, group, password)
			if err != nil && strings.Contains(err.Error(), "unexpected id") {
				p.logger.Warn().Str("group", group.BaseName).Msg("SevenZip parser also failed, attempting fallback to RAR parser")
				rarParser := NewRARParser(p.manager, p.maxConcurrent, p.logger)
				files, err = rarParser.Process(ctx, group, password)
				if err != nil && strings.Contains(err.Error(), "unknown RAR format") {
					return p.par2DeobfuscationAttempt(ctx, group, password)
				}
			}
		}
		return files, err
	default:
		return nil, fmt.Errorf("unsupported file type: %v", group.Type)
	}
}

// applyYencRarVolumeNames renames a RAR group's volumes to the filenames from
// their yEnc headers when the NZB subjects don't say which volume is which
// (obfuscated uploads use fake "<random>.rar" names and fake [x/y] counters,
// so the subject order is meaningless) but the yEnc headers do (.partNN.rar,
// .rNN). It only applies when every volume has a yEnc name and those names
// give each volume a distinct position, so a partial set never mixes naming
// schemes. Reports whether it renamed anything.
func applyYencRarVolumeNames(group *FileGroup, yencNames []string) bool {
	if len(group.Files) < 2 || len(yencNames) != len(group.Files) {
		return false
	}
	if rarVolumeNamesOrdered(func(i int) string { return group.Files[i].Filename }, len(group.Files)) {
		return false
	}
	if !rarVolumeNamesOrdered(func(i int) string { return yencNames[i] }, len(yencNames)) {
		return false
	}
	for i := range group.Files {
		group.Files[i].Filename = yencNames[i]
	}
	return true
}

// rarVolumeNamesOrdered reports whether n names each map to a distinct, known
// RAR volume position.
func rarVolumeNamesOrdered(name func(int) string, n int) bool {
	seen := make(map[int]struct{}, n)
	for i := 0; i < n; i++ {
		nm := name(i)
		if nm == "" {
			return false
		}
		order := getRARVolumeOrder(nm)
		if order == 999999 {
			return false
		}
		if _, dup := seen[order]; dup {
			return false
		}
		seen[order] = struct{}{}
	}
	return true
}

func (p *NZBParser) enrichGroupWithFileInfo(ctx context.Context, group *FileGroup) error {
	if len(group.Files) == 0 {
		return nil
	}

	sort.Slice(group.Files, func(i, j int) bool {
		if group.Files[i].Number != group.Files[j].Number {
			return group.Files[i].Number < group.Files[j].Number
		}
		return group.Files[i].Filename < group.Files[j].Filename
	})

	// Use a mapper to fetch metadata for all files in parallel.
	type fetchResult struct {
		index int
		meta  filePartMeta
		name  string // filename from the yEnc header
		err   error
	}

	indices := make([]int, len(group.Files))
	for i := range indices {
		indices[i] = i
	}

	workers := min(len(group.Files), p.maxConcurrent)
	mapper := iter.Mapper[int, fetchResult]{
		MaxGoroutines: workers,
	}

	results := mapper.Map(indices, func(idx *int) fetchResult {
		i := *idx
		file := group.Files[i]
		if len(file.Segments) == 0 {
			return fetchResult{index: i, err: fmt.Errorf("no segments in file %d", i)}
		}
		var data *nntp.YencMetadata
		var err error
		// A missing header means every segment of the group gets an estimated
		// size, and estimated slots that are bigger than the real articles make
		// reads fail later. Retry transient failures; a 430 won't change.
		for attempt := 0; attempt < metadataFetchAttempts; attempt++ {
			if attempt > 0 {
				select {
				case <-ctx.Done():
					return fetchResult{index: i, err: ctx.Err()}
				case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
				}
			}
			err = p.manager.ExecuteWithFailover(ctx, func(conn *nntp.Connection) error {
				d, e := conn.GetHeaderPrefix(file.Segments[0].Id, metadataOnly)
				data = d
				return e
			})
			if err == nil || nntp.IsArticleNotFoundError(err) || ctx.Err() != nil {
				break
			}
		}
		if err != nil {
			return fetchResult{index: i, err: err}
		}
		return fetchResult{
			index: i,
			meta: filePartMeta{
				fileSize:    data.Size,
				segmentSize: data.End - data.Begin + 1,
			},
			name: data.Name,
		}
	})

	if group.Type == storage.NZBFileTypeRar {
		yencNames := make([]string, len(group.Files))
		for _, res := range results {
			if res.err == nil {
				yencNames[res.index] = res.name
			}
		}
		if applyYencRarVolumeNames(group, yencNames) {
			p.logger.Info().
				Str("group", group.BaseName).
				Int("volumes", len(group.Files)).
				Msg("Obfuscated RAR volume names replaced with yEnc header names for volume ordering")
		}
	}

	if group.fileMeta == nil {
		group.fileMeta = make(map[string]filePartMeta)
	}

	for _, res := range results {
		if res.err != nil {
			p.logger.Debug().Err(res.err).Int("index", res.index).Msg("Failed to fetch metadata for file part, will use estimation")
			continue
		}
		metaKey := fileMetaKey(group.Files[res.index])
		group.fileMeta[metaKey] = res.meta
	}

	p.trimTrailingSurplus(ctx, group, func(ctx context.Context, id string) (*nntp.YencMetadata, error) {
		var d *nntp.YencMetadata
		err := p.manager.ExecuteWithFailover(ctx, func(conn *nntp.Connection) error {
			m, e := conn.GetHeaderPrefix(id, metadataOnly)
			d = m
			return e
		})
		return d, err
	})

	// Set group-wide metadata using first file as reference
	firstMetaKey := fileMetaKey(group.Files[0])
	firstMeta, hasFirst := group.fileMeta[firstMetaKey]
	if !hasFirst {
		// Volumes of one post share a segment size, so another file's real
		// header beats the 97% estimate.
		firstMeta, hasFirst = borrowFileMeta(group)
	}
	if !hasFirst {
		reportedBytes := int64(group.Files[0].Segments[0].Bytes)
		if reportedBytes <= 0 {
			reportedBytes = 750000
		}
		segmentSize := int64(float64(reportedBytes) * 0.97)
		firstMeta = filePartMeta{
			segmentSize: segmentSize,
			fileSize:    segmentSize * int64(len(group.Files[0].Segments)),
		}
	}

	lastMetaKey := fileMetaKey(group.Files[len(group.Files)-1])
	lastMeta, hasLast := group.fileMeta[lastMetaKey]
	if !hasLast {
		lastMeta = filePartMeta{
			fileSize: firstMeta.segmentSize * int64(len(group.Files[len(group.Files)-1].Segments)),
		}
	}

	group.metadata = &fileAnalysisResult{
		fileSize:     firstMeta.fileSize,
		lastFileSize: lastMeta.fileSize,
		segmentSize:  firstMeta.segmentSize,
	}
	return nil
}

const metadataFetchAttempts = 3

// borrowFileMeta builds first-file metadata from another file's fetched yEnc
// header when the first file's couldn't be read. A non-last file's size is
// used as-is (volumes are the same size); the last file only lends its
// segment size, since it is usually shorter.
func borrowFileMeta(group *FileGroup) (filePartMeta, bool) {
	firstSegs := int64(len(group.Files[0].Segments))
	var fromLast filePartMeta
	for i, f := range group.Files {
		meta, ok := group.fileMeta[fileMetaKey(f)]
		if !ok || meta.segmentSize <= 0 {
			continue
		}
		if i < len(group.Files)-1 && meta.fileSize > 0 && int64(len(f.Segments)) == firstSegs {
			return filePartMeta{segmentSize: meta.segmentSize, fileSize: meta.fileSize}, true
		}
		if fromLast.segmentSize == 0 {
			fromLast = filePartMeta{segmentSize: meta.segmentSize, fileSize: meta.segmentSize * firstSegs}
		}
	}
	return fromLast, fromLast.segmentSize > 0
}

// Process regular media files
func (p *NZBParser) processMediaFile(group *FileGroup, password string) *storage.NZBFile {
	if len(group.Files) == 0 {
		return nil
	}

	// Sort files for consistent ordering
	sort.Slice(group.Files, func(i, j int) bool {
		return group.Files[i].Number < group.Files[j].Number
	})

	// Determine extension
	ext := determineExtension(group)
	if ext == "" {
		ext = filepath.Ext(group.ActualFilename)
	}

	// If the file was falsely classified as an archive initially, its extension might be fake (e.g. .001)
	if ext != "" && (regexp.MustCompile(`^\.\d+$`).MatchString(ext) || ext == ".rar" || ext == ".7z") {
		baseExt := filepath.Ext(group.BaseName)
		if utils.IsMediaFile(group.BaseName) {
			ext = baseExt
		} else {
			ext = ".mkv"
		}
	}

	if ext == "" {
		return nil
	}

	name := group.BaseName
	if !strings.HasSuffix(strings.ToLower(name), strings.ToLower(ext)) {
		name = name + ext
	}

	file := &storage.NZBFile{
		Name:     name,
		Groups:   getGroupsList(group.Groups),
		Segments: []storage.NZBSegment{},
		Password: password,
		FileType: group.Type,
		Number:   group.Files[0].Number,
	}

	currentOffset := int64(0)
	for index, nzbFile := range group.Files {
		totalSize, segments := getNZBSegments(index, nzbFile, group)
		if len(segments) == 0 && len(nzbFile.Segments) > 0 {
			// getNZBSegments rejected this file's segment range (holed,
			// duplicate, or an unfetchable segment) rather than the file
			// genuinely having no segments. Splicing a hole into the merged
			// stream here would produce a file whose offsets don't line up
			// with its actual data — reject the whole file instead.
			p.logger.Warn().Str("file", nzbFile.Filename).Str("group", group.BaseName).
				Msg("rejecting media file: segment validation failed")
			return nil
		}
		file.Segments = append(file.Segments, segments...)
		currentOffset += totalSize
	}
	file.Size = currentOffset
	return file
}

func (p *NZBParser) detectFileTypeByContent(ctx context.Context, file nzbparser.NzbFile) (storage.NZBFileType, string, error) {
	if len(file.Segments) == 0 {
		return storage.NZBFileTypeUnknown, "", fmt.Errorf("no segments in file %s", file.Filename)
	}

	// Download first segment to check file signature
	firstSegment := file.Segments[0]
	var data *nntp.YencMetadata
	// GetHeaderPrefix returns the connection to the pool after draining;
	// only a small snippet is needed for magic-byte / filename detection.
	err := p.manager.ExecuteWithFailover(ctx, func(conn *nntp.Connection) error {
		d, e := conn.GetHeaderPrefix(firstSegment.Id, defaultMaxSnippetSize)
		data = d
		return e
	})
	if err != nil {
		return storage.NZBFileTypeUnknown, "", fmt.Errorf("failed to fetch segment header for file %s: %w", file.Filename, err)
	}

	if data.Name != "" {
		fileType := p.detectFileType(data.Name)
		if fileType != storage.NZBFileTypeUnknown {
			return fileType, data.Name, nil
		}
	}

	fileType := p.detectFileTypeFromContent(data.Snippet)
	name := data.Name
	if fileType == storage.NZBFileTypeMedia {
		// Obfuscated posts often carry no extension, or a random dotted
		// suffix that only looks like one ("a8f3.d9x"). processMediaFile and
		// the extension filter drop a media file without a real media
		// extension, so give it the one its signature implies. Real media
		// extensions and split parts ("x.001") are left alone so they keep
		// grouping.
		if name == "" {
			name = file.Filename
		}
		if name != "" && !hasKnownExtension(name) {
			name += mediaExtensionFromContent(data.Snippet)
		}
	}
	return fileType, name, nil
}

var splitPartExtRE = regexp.MustCompile(`^\.\d+$`)

// hasKnownExtension reports whether name ends in a media extension or a
// numbered split-part extension (.001).
func hasKnownExtension(name string) bool {
	ext := filepath.Ext(name)
	return ext != "" && (utils.IsMediaFile(name) || splitPartExtRE.MatchString(ext))
}

// mediaExtensionFromContent returns the extension a media signature implies,
// or "" when the bytes don't identify a specific container.
func mediaExtensionFromContent(data []byte) string {
	switch {
	case len(data) >= 4 && bytes.Equal(data[:4], []byte{0x1A, 0x45, 0xDF, 0xA3}):
		return ".mkv"
	case len(data) >= 8 && bytes.Equal(data[4:8], []byte("ftyp")):
		return ".mp4"
	case len(data) >= 12 && bytes.Equal(data[:4], []byte("RIFF")) && bytes.Equal(data[8:12], []byte("AVI ")):
		return ".avi"
	case len(data) >= 4 && (bytes.Equal(data[:4], []byte{0x00, 0x00, 0x01, 0xBA}) || bytes.Equal(data[:4], []byte{0x00, 0x00, 0x01, 0xB3})):
		return ".mpg"
	case len(data) > 188 && data[0] == 0x47 && data[188] == 0x47:
		return ".ts"
	}
	return ""
}

func (p *NZBParser) detectFileTypeFromContent(data []byte) storage.NZBFileType {
	if len(data) == 0 {
		return storage.NZBFileTypeUnknown
	}

	// Check for RAR signatures (both RAR 4.x and 5.x)
	if len(data) >= 7 {
		// RAR 4.x signature
		if bytes.Equal(data[:7], []byte("Rar!\x1A\x07\x00")) {
			return storage.NZBFileTypeRar
		}
	}
	if len(data) >= 8 {
		// RAR 5.x signature
		if bytes.Equal(data[:8], []byte("Rar!\x1A\x07\x01\x00")) {
			return storage.NZBFileTypeRar
		}
	}

	// Check for ZIP signature
	if len(data) >= 4 && bytes.Equal(data[:4], []byte{0x50, 0x4B, 0x03, 0x04}) {
		return storage.NZBFileTypeZip
	}

	// Check for 7z signature
	if len(data) >= 6 && bytes.Equal(data[:6], []byte{0x37, 0x7A, 0xBC, 0xAF, 0x27, 0x1C}) {
		return storage.NZBFileTypeSevenZip
	}

	// Check for common media file signatures
	if len(data) >= 4 {
		// Matroska (MKV/WebM)
		if bytes.Equal(data[:4], []byte{0x1A, 0x45, 0xDF, 0xA3}) {
			return storage.NZBFileTypeMedia
		}

		// MP4/MOV (check for 'ftyp' at offset 4)
		if len(data) >= 8 && bytes.Equal(data[4:8], []byte("ftyp")) {
			return storage.NZBFileTypeMedia
		}

		// AVI
		if len(data) >= 12 && bytes.Equal(data[:4], []byte("RIFF")) &&
			bytes.Equal(data[8:12], []byte("AVI ")) {
			return storage.NZBFileTypeMedia
		}
	}

	// MPEG checks need more specific patterns
	if len(data) >= 4 {
		// MPEG-1/2 Program Stream
		if bytes.Equal(data[:4], []byte{0x00, 0x00, 0x01, 0xBA}) {
			return storage.NZBFileTypeMedia
		}

		// MPEG-1/2 Video Stream
		if bytes.Equal(data[:4], []byte{0x00, 0x00, 0x01, 0xB3}) {
			return storage.NZBFileTypeMedia
		}
	}

	// Check for Transport Stream (TS files)
	if len(data) >= 1 && data[0] == 0x47 {
		// Additional validation for TS files
		if len(data) > 188 && data[188] == 0x47 {
			return storage.NZBFileTypeMedia
		}
	}

	return storage.NZBFileTypeUnknown
}

// unescapeSegmentIDs decodes XML entities in message-ids. nzbparser keeps a
// <segment>'s inner XML raw, so an id like "a&amp;b@x" was sent to the
// server escaped, answered 430 and looked missing (a false dead file).
func unescapeSegmentIDs(raw *nzbparser.Nzb) {
	if raw == nil {
		return
	}
	for i := range raw.Files {
		for j := range raw.Files[i].Segments {
			if id := raw.Files[i].Segments[j].Id; strings.Contains(id, "&") {
				raw.Files[i].Segments[j].Id = html.UnescapeString(id)
			}
		}
	}
}
