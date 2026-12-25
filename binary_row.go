package table

import (
	"cmp"
	"encoding/base64"
	"encoding/binary"
	"slices"
	"strconv"

	"github.com/kelindar/table/internal/codec"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func (k Type) binary() bool { return k&binaryType != 0 }

type rowPayload struct {
	json []byte
	data []byte
}

const inlineLimit = 64

// Keep small scalar rows in their existing JSON allocation. Even an
// incompressible row would otherwise pay for a frame on every lookup.
// The caller gives up ownership of the buffer after publication.
func (p rowPayload) freeze(mode checkpointMode) []byte {
	if p.inline() {
		return p.json
	}
	frame := p.compress()
	// The encoder sometimes reserves more space than the original JSON.
	// Use that allocation for fast reads without retaining a larger buffer.
	// Checkpoint construction already needs the frame on disk.
	if mode == cacheRows && len(p.data) == 0 && len(p.json) > inlineLimit && len(p.json) <= cap(frame) {
		if cap(p.json) <= cap(frame) {
			return p.json
		}
		return append(frame[:0], p.json...)
	}
	return frame
}

func (p rowPayload) inline() bool {
	return len(p.data) == 0 && cap(p.json) <= inlineLimit
}

func (p rowPayload) compress() []byte {
	return codec.Compress(codec.JoinRow(p.json, p.data))
}

func splitRow(raw []byte) (rowPayload, error) {
	doc, data, ok := codec.SplitRow(raw)
	if !ok {
		return rowPayload{}, ErrInvalidValue
	}
	return rowPayload{json: doc, data: data}, nil
}

func (p *rowPayload) load(payload []byte, maxBytes int64) error {
	if p.json != nil {
		return nil
	}
	if len(payload) == 0 {
		p.json = []byte("{}")
		return nil
	}
	if payload[0] == '{' {
		p.json = slices.Clone(payload)
		return nil
	}
	var err error
	*p, err = decompressRowPayload(payload, maxBytes)
	return err
}

func binaryOffset(ref gjson.Result, size, limit int) (int, bool) {
	if ref.Type != gjson.Number {
		return 0, false
	}
	offset, err := strconv.Atoi(ref.Raw)
	return offset, err == nil && offset >= 0 && offset <= limit-size
}

// Fixed-width fields have a schema-defined size. Variable-width fields
// include a length prefix so even empty values occupy a distinct span.
func binaryRange(ref gjson.Result, width int, data []byte) (binarySpan, bool) {
	off, ok := binaryOffset(ref, width, len(data))
	if !ok {
		return binarySpan{}, false
	}
	if width > 0 {
		return binarySpan{off: off, size: width}, true
	}
	n, k := binary.Uvarint(data[off:])
	if k <= 0 || n > uint64(len(data)-off-k) {
		return binarySpan{}, false
	}
	return binarySpan{off: off, size: k + int(n), header: k}, true
}

func (p *rowPayload) patch(field string, c cell, defs fields) error {
	var err error
	if !c.Type.binary() {
		p.json, err = patchRowJSON(p.json, field, c)
		return err
	}
	path := jsonPath(field)
	ref := gjson.GetBytes(p.json, path)
	if c.Type == TypeBlob {
		return p.patchBlob(path, ref, c.Text, defs)
	}
	if ref.Type == gjson.Number {
		offset, ok := binaryOffset(ref, len(c.Text), len(p.data))
		if !ok {
			return ErrInvalidValue
		}
		copy(p.data[offset:], c.Text)
		return nil
	}
	p.json, err = sjson.SetBytesOptions(p.json, path, len(p.data), &sjson.Options{Optimistic: true, ReplaceInPlace: true})
	if err == nil {
		p.data = append(p.data, c.Text...)
	}
	return err
}

func binaryJSON(s string, d definition) (cell, bool) {
	if d.size > 0 && len(s) != base64.StdEncoding.EncodedLen(d.size) {
		return cell{}, false
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil {
		return cell{}, false
	}
	c := binaryCell(d.kind, raw)
	if d.size > 0 && !d.validBinary(c.Text) {
		return cell{}, false
	}
	return c, true
}

// Reject gaps, duplicate offsets and overlapping fields before replay.
// Otherwise an in-place overwrite could silently modify another field.
type binarySpan struct{ off, size, header int }

func coversBinary(spans []binarySpan, size int) bool {
	slices.SortFunc(spans, func(a, b binarySpan) int { return cmp.Compare(a.off, b.off) })
	end := 0
	for _, s := range spans {
		if s.off != end {
			return false
		}
		end += s.size
	}
	return end == size
}

// Resize only when a BLOB changes length. Offsets before it remain valid.
// All patches operate on a private copy of the decompressed row.
func (p *rowPayload) patchBlob(path string, ref gjson.Result, value string, defs fields) error {
	var header [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(header[:], uint64(len(value)))
	if !ref.Exists() {
		doc, err := sjson.SetBytes(p.json, path, len(p.data))
		if err != nil {
			return err
		}
		p.json = doc
		p.data = append(p.data, header[:n]...)
		p.data = append(p.data, value...)
		return nil
	}
	old, ok := binaryRange(ref, 0, p.data)
	if !ok {
		return ErrInvalidValue
	}
	delta := n + len(value) - old.size
	if delta != 0 {
		end := old.off + old.size
		for id, d := range defs {
			if !d.kind.binary() {
				continue
			}
			key := jsonPath(id)
			other := gjson.GetBytes(p.json, key)
			if other.Type != gjson.Number || other.Int() < int64(end) {
				continue
			}
			doc, err := sjson.SetBytes(p.json, key, other.Int()+int64(delta))
			if err != nil {
				return err
			}
			p.json = doc
		}
		p.data = resizeField(p.data, end, delta)
	}
	copy(p.data[old.off:], header[:n])
	copy(p.data[old.off+n:], value)
	return nil
}
