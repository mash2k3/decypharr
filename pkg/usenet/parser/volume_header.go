package parser

import (
	"bytes"
	"encoding/binary"

	"github.com/rs/zerolog"
)

// VolumeHeader reads what the start of a RAR volume says about it: its 0-based
// volume number (-1 when the headers don't carry one: RAR4, encrypted headers)
// and the files listed there. ok is false when data isn't a RAR volume.
func VolumeHeader(data []byte) (number int, files []*RARFileEntry, ok bool) {
	p := &RARParser{logger: zerolog.Nop()}
	switch detectRARVersion(data) {
	case RARVersion5:
		number = -1
		r := bytes.NewReader(data[len(RAR5Signature):])
		if h, _, _, err := p.readRAR5Header(r); err == nil && h.Type == RAR5HeaderTypeMain {
			number = parseRAR5MainVolumeNumber(h.Data)
		}
		files, _ = p.parseRAR5Headers(data, 0, "", "")
		return number, files, true
	case RARVersion4:
		return -1, p.rar4VolumeFiles(data), true
	}
	return -1, nil, false
}

// rar4VolumeFiles lists the files in the RAR4 headers at the start of data.
// It doesn't use parseRAR4Headers: readRAR4Header takes the packed size out of
// a file header's data, so parseRAR4FileHeader reads every field 4 bytes late
// there (sizes made of the CRC and the file name).
func (p *RARParser) rar4VolumeFiles(data []byte) []*RARFileEntry {
	var files []*RARFileEntry
	for off := int64(7); off+7 <= int64(len(data)); { // 7: the marker block, then the smallest block
		b := data[off:]
		h := &rar4Header{Type: b[2], Flags: binary.LittleEndian.Uint16(b[3:]), HeadSize: binary.LittleEndian.Uint16(b[5:])}
		if h.HeadSize < 7 || int(h.HeadSize) > len(b) || h.Type == RAR4HeaderTypeEnd {
			break
		}
		h.Data = b[7:h.HeadSize]
		next := off + int64(h.HeadSize)
		if h.Type == RAR4HeaderTypeFile {
			f := p.parseRAR4FileHeader(h, 0, "", next)
			if f == nil {
				break
			}
			files = append(files, f)
			next += f.PackedSize
		} else if h.Flags&RAR4HeaderFlagLongBlock != 0 && len(h.Data) >= 4 {
			next += int64(binary.LittleEndian.Uint32(h.Data))
		}
		if next <= off {
			break
		}
		off = next
	}
	return files
}
