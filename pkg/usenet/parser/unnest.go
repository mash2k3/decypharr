package parser

import (
	"context"
	"path"
	"regexp"
	"sort"
	"strings"

	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/types"
)

// Some releases post an archive that stores another RAR set: scene groups'
// ".rar/.r00.." volumes wrapped in an obfuscated outer RAR ("x.part1.rar"
// holding "release.r08"...). The outer parse then yields only inner volumes,
// none of them media, and every one was skipped as "file extension not
// allowed". Inner volumes stored uncompressed are byte ranges of the outer
// volumes, so the inner set can be parsed in place: its volumes are the outer
// file's (already sliced) segments, and its members' segments are slices of
// those. Nothing is downloaded or copied.

// reInnerRarVolume matches a RAR volume name: x.rar, x.part01.rar, x.r00.
var reInnerRarVolume = regexp.MustCompile(`(?i)(\.part\d+)?\.(rar|r\d{2,3})$`)

// maxUnnestDepth bounds archives inside archives inside archives.
const maxUnnestDepth = 2

// unnestRAR replaces the stored inner RAR volumes among files with the files
// of those inner sets. Sets that fail to parse are left as they were (the
// extension filter later skips them, as before).
func (p *NZBParser) unnestRAR(ctx context.Context, files []*storage.NZBFile, password string, depth int) []*storage.NZBFile {
	if depth >= maxUnnestDepth {
		return files
	}
	sets := map[string][]int{}
	for i, f := range files {
		if f == nil || !reInnerRarVolume.MatchString(f.Name) || len(f.Segments) == 0 {
			continue
		}
		if !f.IsStored || f.IsEncrypted {
			// Compressed or encrypted outer data: the inner bytes are not
			// plain slices of the posted articles.
			continue
		}
		dir := path.Dir(f.InternalPath)
		key := dir + "\x00" + strings.ToLower(reInnerRarVolume.ReplaceAllString(f.Name, ""))
		sets[key] = append(sets[key], i)
	}
	if len(sets) == 0 {
		return files
	}

	keys := make([]string, 0, len(sets))
	for k := range sets {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	drop := map[int]bool{}
	var added []*storage.NZBFile
	for _, k := range keys {
		idxs := sets[k]
		inner := make([]*storage.NZBFile, len(idxs))
		for i, idx := range idxs {
			inner[i] = files[idx]
		}
		label := inner[0].Name
		members, err := p.parseInnerRAR(ctx, inner, password)
		if err != nil {
			p.logger.Warn().Err(err).Str("inner_archive", label).Int("volumes", len(inner)).
				Msg("Archive stored inside an archive could not be opened")
			continue
		}
		if verr := p.verifyMediaHeaders(ctx, members); verr != nil {
			p.logger.Warn().Err(verr).Str("inner_archive", label).
				Msg("Archive stored inside an archive does not hold readable media")
			continue
		}
		p.logger.Info().Str("inner_archive", label).Int("volumes", len(inner)).Int("files", len(members)).
			Msg("Opened archive stored inside an archive")
		for _, idx := range idxs {
			drop[idx] = true
		}
		added = append(added, p.unnestRAR(ctx, members, password, depth+1)...)
	}

	kept := files[:0]
	for i, f := range files {
		if !drop[i] {
			kept = append(kept, f)
		}
	}
	return append(kept, added...)
}

// parseInnerRAR parses a RAR set whose volumes are files extracted from an
// outer archive.
func (p *NZBParser) parseInnerRAR(ctx context.Context, inner []*storage.NZBFile, password string) ([]*storage.NZBFile, error) {
	// Inner volumes carry their real names: order by them (.rar, .r00, ...
	// or .part1.rar, .part2.rar, ...).
	sort.SliceStable(inner, func(i, j int) bool {
		oi, oj := getRARVolumeOrder(inner[i].Name), getRARVolumeOrder(inner[j].Name)
		if oi != oj {
			return oi < oj
		}
		return inner[i].Name < inner[j].Name
	})

	volumes := make([]*types.Volume, 0, len(inner))
	var baseSegments []storage.NZBSegment
	volumeInfos := make([]storage.ArchiveVolumeInfo, 0, len(inner))
	groupSet := map[string]struct{}{}
	for i, f := range inner {
		segs := make([]storage.NZBSegment, len(f.Segments))
		copy(segs, f.Segments)
		size := int64(0)
		for _, s := range segs {
			size += s.Bytes
		}
		volumes = append(volumes, &types.Volume{Index: i, Name: f.Name, Size: size, Segments: segs, Sliced: true})
		start := len(baseSegments)
		baseSegments = append(baseSegments, segs...)
		volumeInfos = append(volumeInfos, storage.ArchiveVolumeInfo{
			Name: f.Name, Size: size, SegmentStart: start, SegmentEnd: len(baseSegments),
		})
		for _, g := range f.Groups {
			groupSet[g] = struct{}{}
		}
	}

	rp := NewRARParser(p.manager, p.maxConcurrent, p.logger)
	rp.slicedVolumes = true
	archiveInfo, err := rp.parseArchive(ctx, volumes, password)
	if err != nil {
		return nil, err
	}
	label := reInnerRarVolume.ReplaceAllString(inner[0].Name, "")
	return rp.buildFiles(archiveInfo, baseSegments, volumeInfos, getGroupsList(groupSet), password, label, label)
}
