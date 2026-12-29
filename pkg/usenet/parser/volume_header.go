package parser

import (
	"bytes"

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
		files, _ = p.parseRAR4Headers(data, 0, "")
		return -1, files, true
	}
	return -1, nil, false
}
