// Package row handles encoded rows and their binary sections.
package row

import (
	"encoding/binary"
	"errors"
	"slices"
	"strconv"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/simd"
	"github.com/kelindar/table/internal/store"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ErrInvalidValue reports an invalid field value or corrupt row layout.
var ErrInvalidValue = errors.New("table: invalid value")

// Mode controls how a row is frozen after a write.
type Mode uint8

const (
	// KeepFrames retains encoded frames for checkpoint writes.
	KeepFrames Mode = iota
	// CacheRows allows uncompressed rows in memory.
	CacheRows
)

// Payload holds JSON fields and their optional binary data.
type Payload struct {
	JSON []byte
	Data []byte
}

// InlineLimit is the largest allocation retained for a small scalar row.
const InlineLimit = 64

// Freeze takes ownership of the row and returns an immutable payload.
// Keep small scalar rows in their existing JSON allocation. Even an
// incompressible row would otherwise pay for a frame on every lookup.
func (p Payload) Freeze(mode Mode) []byte {
	if p.inline() {
		return p.JSON
	}
	if len(p.Data) > 0 {
		return freezeBinary(p.JSON, p.Data, mode)
	}
	frame := codec.Compress(p.JSON)
	// The encoder sometimes reserves more space than the original JSON.
	// Use that allocation for fast reads without retaining a larger buffer.
	// Checkpoint construction already needs the frame on disk.
	if mode != KeepFrames && len(p.JSON) > InlineLimit && len(p.JSON) <= cap(frame) {
		if cap(p.JSON) <= cap(frame) {
			return p.JSON
		}
		return append(frame[:0], p.JSON...)
	}
	return frame
}

func freezeBinary(doc, data []byte, mode Mode) []byte {
	frame := codec.JoinRow(doc, data)
	if mode == CacheRows && len(frame) <= 16<<10 {
		return frame
	}
	return codec.Compress(frame)
}

func (p Payload) inline() bool {
	return len(p.Data) == 0 && cap(p.JSON) <= InlineLimit
}

// Compress returns a compressed frame even for a small scalar row.
func (p Payload) Compress() []byte {
	return codec.Compress(codec.JoinRow(p.JSON, p.Data))
}

func splitRow(raw []byte) (Payload, error) {
	doc, data, ok := codec.SplitRow(raw)
	if !ok {
		return Payload{}, ErrInvalidValue
	}
	return Payload{JSON: doc, Data: data}, nil
}

// Load prepares a private, mutable copy of an existing payload for editing.
// A decoded JSON section retains any separately supplied binary data.
func (p *Payload) Load(payload []byte) error {
	var err error
	switch {
	case len(payload) == 0:
		p.JSON = []byte("{}")
	case payload[0] == '{':
		p.JSON = slices.Clone(payload)
	case payload[0] == codec.BinaryRowTag:
		*p, err = splitRow(slices.Clone(payload))
	default:
		var buf Buffer
		*p, err = buf.Unpack(payload, 0)
	}
	return err
}

// Patch updates a field and relocates binary offsets when needed.
func (p *Payload) Patch(field string, c schema.Cell, defs map[string]schema.Definition) error {
	var err error
	if !c.Type.Binary() {
		p.JSON, err = PatchJSON(p.JSON, field, c)
		return err
	}
	path := codec.Path(field)
	ref := gjson.GetBytes(p.JSON, path)
	if c.Type == schema.Blob {
		return p.patchBlob(path, ref, c.Text, defs)
	}
	if ref.Type == gjson.Number {
		span, ok := codec.BinaryRange(ref, len(c.Text), p.Data)
		if !ok {
			return ErrInvalidValue
		}
		copy(p.Data[span.Offset:], c.Text)
		return nil
	}
	p.JSON, err = sjson.SetBytesOptions(p.JSON, path, len(p.Data), &sjson.Options{Optimistic: true, ReplaceInPlace: true})
	if err == nil {
		p.Data = append(p.Data, c.Text...)
	}
	return err
}

// Resize only when a BLOB changes length. Offsets before it remain valid.
// All patches operate on a private copy of the decompressed row.
func (p *Payload) patchBlob(path string, ref gjson.Result, value string, defs map[string]schema.Definition) error {
	var header [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(header[:], uint64(len(value)))
	if !ref.Exists() {
		doc, err := sjson.SetBytes(p.JSON, path, len(p.Data))
		if err != nil {
			return err
		}
		p.JSON = doc
		p.Data = append(p.Data, header[:n]...)
		p.Data = append(p.Data, value...)
		return nil
	}
	old, ok := codec.BinaryRange(ref, 0, p.Data)
	if !ok {
		return ErrInvalidValue
	}
	delta := n + len(value) - old.Size
	if delta != 0 {
		if err := p.resize(old.Offset+old.Size, delta, defs); err != nil {
			return err
		}
	}
	copy(p.Data[old.Offset:], header[:n])
	copy(p.Data[old.Offset+n:], value)
	return nil
}

// resize shifts the suffix of the binary section and its references together.
func (p *Payload) resize(end, delta int, defs map[string]schema.Definition) error {
	for id, d := range defs {
		if !d.Kind.Binary() {
			continue
		}
		key := codec.Path(id)
		other := gjson.GetBytes(p.JSON, key)
		if other.Type != gjson.Number || other.Int() < int64(end) {
			continue
		}
		doc, err := sjson.SetBytes(p.JSON, key, other.Int()+int64(delta))
		if err != nil {
			return err
		}
		p.JSON = doc
	}
	p.Data = codec.Resize(p.Data, end, delta)
	return nil
}

// PatchJSON writes one field to a mutable JSON document.
func PatchJSON(raw []byte, field string, value schema.Cell) ([]byte, error) {
	if value.Type == schema.Text {
		return codec.SetText(raw, field, value.Text)
	}
	opts := &sjson.Options{Optimistic: true, ReplaceInPlace: true}
	var encoded []byte
	switch {
	case value.Type == schema.JSON:
		encoded = []byte(value.Text)
	case value.Type == schema.Real || value.Type == schema.Dictionary:
		var buf [32]byte
		number := strconv.AppendFloat(buf[:0], value.Number, 'f', -1, 64)
		if out := codec.PatchScalar(raw, field, codec.Borrow(number), ""); out != nil {
			return out, nil
		}
		encoded = slices.Clone(number)
	case value.Type.Binary():
		encoded = simd.Base64JSON(value.Text)
	default:
		return sjson.SetBytesOptions(raw, codec.Path(field), value.Value(), opts)
	}
	return sjson.SetRawBytesOptions(raw, codec.Path(field), encoded, opts)
}

// Buffer owns scratch space. The next Unpack invalidates both row sections.
type Buffer []byte

// Cached reads a previously validated payload, borrowing uncompressed data.
func (buf *Buffer) Cached(payload []byte) (Payload, error) {
	switch {
	case len(payload) == 0:
		return Payload{}, nil
	case payload[0] == '{', payload[0] == codec.BinaryRowTag:
		return splitRow(payload)
	default:
		return buf.Unpack(payload, 0)
	}
}

// Unpack decompresses a stored frame into scratch space owned by buf.
func (buf *Buffer) Unpack(payload []byte, maxBytes int64) (Payload, error) {
	raw, err := codec.DecompressInto(*buf, payload, maxBytes)
	switch {
	case errors.Is(err, codec.ErrTooLarge):
		return Payload{}, store.ErrTooLarge
	case err != nil:
		return Payload{}, err
	}
	*buf = raw
	return splitRow(raw)
}
