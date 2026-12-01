package parser

import (
	"testing"

	"github.com/Tensai75/nzbparser"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

func TestLeftoverOnly(t *testing.T) {
	const mb = int64(1) << 20
	cases := []struct {
		name   string
		kept   []int64
		failed int64 // largest failed archive group
		reject bool
	}{
		// Silicon Valley S01E02 ROVERS: 2.4 GB RAR set without its first
		// volume failed; only the unlabelled 85 MB sample 238235-0.mkv parsed.
		{"sample left after main RAR failed", []int64{85 * mb}, 2400 * mb, true},
		{"several small leftovers still rejected", []int64{85 * mb, 90 * mb, 2 * mb}, 2400 * mb, true},
		{"nothing failed", []int64{85 * mb}, 0, false},
		{"only small extras failed (nfo/sfv/jpg)", []int64{2300 * mb}, 3 * mb, false},
		{"real content parsed beside a failed archive", []int64{2300 * mb}, 2400 * mb, false},
		// Season pack, one RAR set per episode: 8 of 10 failed, 2 parsed.
		// The two that parsed are real episodes and should import.
		{"season pack with most episodes failed", []int64{1000 * mb, 1010 * mb}, 1020 * mb, false},
		{"just at the ratio", []int64{600 * mb}, 2400 * mb, false},
		{"just under the ratio", []int64{599 * mb}, 2400 * mb, true},
	}
	for _, c := range cases {
		files := make([]storage.NZBFile, 0, len(c.kept))
		for _, k := range c.kept {
			files = append(files, storage.NZBFile{Size: k})
		}
		if got := leftoverOnly(files, c.failed) != nil; got != c.reject {
			t.Errorf("%s: reject=%v, want %v", c.name, got, c.reject)
		}
	}
}

func TestAbsentPar2Content(t *testing.T) {
	const mb = 1 << 20
	desc := func(name string, size uint64) Par2FileDesc { return Par2FileDesc{FileName: name, FileLength: size} }
	group := func(name string) FileGroup {
		return FileGroup{BaseName: name, ActualFilename: name, Files: []nzbparser.NzbFile{{Filename: name}}}
	}
	kept := func(name string, size int64) storage.NZBFile { return storage.NZBFile{Name: name, Size: size} }

	// Movie NZB posting only the sample of the film its PAR2 lists.
	descs := []Par2FileDesc{desc("Movie.2024.mkv", 3000*mb), desc("Movie.2024.sample.mkv", 60*mb)}
	got, name := absentPar2Content(descs, []FileGroup{group("Movie.2024.sample.mkv")},
		[]storage.NZBFile{kept("Movie.2024.sample.mkv", 60*mb)})
	if got != 3000*mb || name != "Movie.2024.mkv" {
		t.Fatalf("sample-only: %d %q", got, name)
	}
	if leftoverOnly([]storage.NZBFile{kept("Movie.2024.sample.mkv", 60*mb)}, got) == nil {
		t.Fatal("sample-only NZB not rejected")
	}

	// Season pack missing one episode: absent, but the episodes that are
	// there are as large, so leftoverOnly lets it through.
	descs = []Par2FileDesc{desc("Show.S01E01.mkv", 900*mb), desc("Show.S01E02.mkv", 900*mb), desc("Show.S01E03.mkv", 900*mb)}
	eps := []storage.NZBFile{kept("Show.S01E01.mkv", 900*mb), kept("Show.S01E03.mkv", 900*mb)}
	got, _ = absentPar2Content(descs, []FileGroup{group("Show.S01E01.mkv"), group("Show.S01E03.mkv")}, eps)
	if got != 900*mb || leftoverOnly(eps, got) != nil {
		t.Fatalf("pack missing one episode rejected (absent %d)", got)
	}

	// Only a side file is absent: nothing counts.
	descs = []Par2FileDesc{desc("Clip.mkv", 10*mb), desc("Clip.nfo", 50*mb)}
	if got, _ := absentPar2Content(descs, []FileGroup{group("Clip.mkv")}, []storage.NZBFile{kept("Clip.mkv", 10*mb)}); got != 0 {
		t.Fatalf("absent nfo counted: %d", got)
	}

	// The main file is posted under an obfuscated name PAR2 can't match: it
	// could be the "absent" one, so nothing counts.
	descs = []Par2FileDesc{desc("Movie.2024.mkv", 3000*mb)}
	if got, _ := absentPar2Content(descs, []FileGroup{group("a8f3c1d9e2.bin")}, nil); got != 0 {
		t.Fatalf("obfuscated posting counted as absent: %d", got)
	}

	// No PAR2: nothing to compare.
	if got, _ := absentPar2Content(nil, []FileGroup{group("x.mkv")}, nil); got != 0 {
		t.Fatal("no PAR2 but absent content")
	}
}
