package table

import (
	"cmp"
	"encoding/base64"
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
	if p.json != nil {
		return nil
	}
	if len(payload) == 0 {
		p.json = []byte("{}")
		return nil
	}
	var err error
	*p, err = decompressRowPayload(payload, 0)
	return err
}

func binaryOffset(ref gjson.Result, size, limit int) (int, bool) {
	if ref.Type != gjson.Number {
		return 0, false
	}
	offset, err := strconv.Atoi(ref.Raw)
	return offset, err == nil && offset >= 0 && offset <= limit-size
}

func (p *rowPayload) patch(field string, c cell) error {
	var err error
	if !c.Type.binary() {
		p.json, err = patchRowJSON(p.json, field, c)
		return err
	}
	path := jsonPath(field)
	if ref := gjson.GetBytes(p.json, path); ref.Type == gjson.Number {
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
	if len(s) != base64.StdEncoding.EncodedLen(d.size) {
		return cell{}, false
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil || !d.validBinary(raw) {
		return cell{}, false
	}
	return cell{Type: d.kind, Text: string(raw)}, true
}

// Reject gaps, duplicate offsets and overlapping fields before replay.
// Otherwise an in-place overwrite could silently modify another field.
type binarySpan struct{ off, size int }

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
