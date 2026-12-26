package table

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"slices"
	"strconv"

	"github.com/kelindar/table/internal/codec"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/simd"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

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
	if len(p.data) > 0 {
		return freezeBinary(p.json, p.data, mode)
	}
	frame := codec.Compress(p.json)
	// The encoder sometimes reserves more space than the original JSON.
	// Use that allocation for fast reads without retaining a larger buffer.
	// Checkpoint construction already needs the frame on disk.
	if mode != keepFrames && len(p.json) > inlineLimit && len(p.json) <= cap(frame) {
		if cap(p.json) <= cap(frame) {
			return p.json
		}
		return append(frame[:0], p.json...)
	}
	return frame
}

func freezeBinary(doc, data []byte, mode checkpointMode) []byte {
	frame := codec.JoinRow(doc, data)
	if mode == cacheRows && len(frame) <= 16<<10 {
		return frame
	}
	return codec.Compress(frame)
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

func (p *rowPayload) load(payload []byte) error {
	var err error
	switch {
	case len(payload) == 0:
		p.json = []byte("{}")
	case payload[0] == '{':
		p.json = slices.Clone(payload)
	case payload[0] == codec.BinaryRowTag:
		*p, err = splitRow(slices.Clone(payload))
	default:
		*p, err = decompressRowPayload(payload, 0)
	}
	return err
}

func (p *rowPayload) patch(field string, c cell, defs fields) error {
	var err error
	if !c.Type.Binary() {
		p.json, err = patchRowJSON(p.json, field, c)
		return err
	}
	path := codec.Path(field)
	ref := gjson.GetBytes(p.json, path)
	if c.Type == column.Blob {
		return p.patchBlob(path, ref, c.Text, defs)
	}
	if ref.Type == gjson.Number {
		span, ok := codec.BinaryRange(ref, len(c.Text), p.data)
		if !ok {
			return ErrInvalidValue
		}
		copy(p.data[span.Offset:], c.Text)
		return nil
	}
	p.json, err = sjson.SetBytesOptions(p.json, path, len(p.data), &sjson.Options{Optimistic: true, ReplaceInPlace: true})
	if err == nil {
		p.data = append(p.data, c.Text...)
	}
	return err
}

func binaryJSON(s string, d definition) (cell, bool) {
	if d.Size > 0 && len(s) != base64.StdEncoding.EncodedLen(d.Size) {
		return cell{}, false
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil {
		return cell{}, false
	}
	c := cell{Type: d.Kind, Text: codec.Borrow(raw)}
	if d.Size > 0 && !d.Kind.VectorWidth().Valid(c.Text, d.Dims) {
		return cell{}, false
	}
	return c, true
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
	old, ok := codec.BinaryRange(ref, 0, p.data)
	if !ok {
		return ErrInvalidValue
	}
	delta := n + len(value) - old.Size
	if delta != 0 {
		end := old.Offset + old.Size
		for id, d := range defs {
			if !d.Kind.Binary() {
				continue
			}
			key := codec.Path(id)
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
		p.data = codec.Resize(p.data, end, delta)
	}
	copy(p.data[old.Offset:], header[:n])
	copy(p.data[old.Offset+n:], value)
	return nil
}

func patchRowJSON(raw []byte, field string, value cell) ([]byte, error) {
	if value.Type == column.Text {
		return codec.SetText(raw, field, value.Text)
	}
	opts := &sjson.Options{Optimistic: true, ReplaceInPlace: true}
	var encoded []byte
	switch {
	case value.Type == column.JSON:
		encoded = []byte(value.Text)
	case value.Type == column.Real || value.Type == column.Dictionary:
		encoded = strconv.AppendFloat(nil, value.Number, 'f', -1, 64)
	case value.Type.Binary():
		encoded = simd.Base64JSON(value.Text)
	default:
		return sjson.SetBytesOptions(raw, codec.Path(field), value.Value(), opts)
	}
	return sjson.SetRawBytesOptions(raw, codec.Path(field), encoded, opts)
}

func decompressRowPayload(payload []byte, maxBytes int64) (rowPayload, error) {
	var buf rowBuffer
	return buf.unpack(payload, maxBytes)
}

// rowBuffer owns scratch space. The next unpack invalidates both row sections.
type rowBuffer []byte

// Cached payloads are locally constructed or already size-checked by
// validateCheckpoint. Disk reads always use unpack with the schema limit.
func (buf *rowBuffer) cached(payload []byte) (rowPayload, error) {
	if payload[0] == codec.BinaryRowTag {
		return splitRow(payload)
	}
	return buf.unpack(payload, 0)
}

func (buf *rowBuffer) unpack(payload []byte, maxBytes int64) (rowPayload, error) {
	raw, err := codec.DecompressInto(*buf, payload, maxBytes)
	switch {
	case errors.Is(err, codec.ErrTooLarge):
		return rowPayload{}, ErrTooLarge
	case err != nil:
		return rowPayload{}, err
	}
	*buf = raw
	return splitRow(raw)
}
