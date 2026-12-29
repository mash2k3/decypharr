package parser

import (
	"encoding/binary"
	"testing"
)

// rar4Volume builds the start of a stored RAR4 volume: marker, archive header,
// a file header and some data. The packed data may go on past the end.
func rar4Volume(name string, packed, unpacked uint64, large bool) []byte {
	le := binary.LittleEndian
	out := []byte("Rar!\x1a\x07\x00")
	main := make([]byte, 13)
	main[2] = RAR4HeaderTypeArchive
	le.PutUint16(main[3:], 0x0011) // volume, new names
	le.PutUint16(main[5:], 13)
	out = append(out, main...)

	h := make([]byte, 32)
	h[2] = RAR4HeaderTypeFile
	flags := uint16(RAR4HeaderFlagLongBlock | 0x0002) // goes on in the next volume
	le.PutUint32(h[7:], uint32(packed))
	le.PutUint32(h[11:], uint32(unpacked))
	h[15] = 2                        // made on Windows
	le.PutUint32(h[16:], 0xc0fe86f2) // CRC
	h[24], h[25] = 20, 0x30          // RAR 2.0, stored
	le.PutUint16(h[26:], uint16(len(name)))
	le.PutUint32(h[28:], 0x20)
	if large {
		flags |= RAR4FileFlagHighSize
		h = le.AppendUint32(h, uint32(packed>>32))
		h = le.AppendUint32(h, uint32(unpacked>>32))
	}
	h = append(h, name...)
	le.PutUint16(h[3:], flags)
	le.PutUint16(h[5:], uint16(len(h)))
	return append(append(out, h...), make([]byte, 500)...)
}

// The volume check took sizes from the CRC and the file name (2.5.33): "the RAR
// header says 3343194043441410562 bytes" for a file of 3234536474.
func TestVolumeHeaderRAR4(t *testing.T) {
	for _, tt := range []struct {
		name     string
		unpacked uint64
		large    bool
	}{
		{"Die.Kaiserin.S02E02.mkv", 3234536474, false},
		{"Die.Kaiserin.S02E02.mkv", 3234536474, true}, // 64-bit sizes, small file
		{"Yes.Live.at.Montreux.2003.mkv", 11740139636, true},
	} {
		number, files, ok := VolumeHeader(rar4Volume(tt.name, 100_000_000, tt.unpacked, tt.large))
		if !ok || number != -1 || len(files) != 1 {
			t.Fatalf("%s large=%v: number %d, %d files, ok %v", tt.name, tt.large, number, len(files), ok)
		}
		f := files[0]
		if f.Name != tt.name || f.PackedSize != 100_000_000 || f.UncompressedSize != int64(tt.unpacked) || !f.IsStored {
			t.Errorf("large=%v: got %q packed %d unpacked %d stored %v", tt.large, f.Name, f.PackedSize, f.UncompressedSize, f.IsStored)
		}
	}
}

func TestVolumeHeaderRAR4SeveralFiles(t *testing.T) {
	data := rar4Volume("a.nfo", 500, 500, false)
	data = append(data, rar4Volume("b.mkv", 9_000, 90_000, false)[20:]...) // no marker, no archive header
	_, files, _ := VolumeHeader(data)
	if len(files) != 2 || files[1].Name != "b.mkv" || files[1].UncompressedSize != 90_000 {
		t.Fatalf("got %d files: %+v", len(files), files)
	}
	for n := range data { // cut anywhere: no panic
		VolumeHeader(data[:n])
	}
}
