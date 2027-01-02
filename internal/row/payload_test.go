package row

import (
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/sjson"
)

func TestRowFreeze(t *testing.T) {
	for _, tc := range []struct {
		name     string
		size     int
		capacity int
		data     []byte
		inline   bool
	}{
		{"small", 64, 64, nil, true},
		{"large", 65, 65, nil, false},
		{"shrunk", 16, 512, nil, false},
		{"binary", 14, 14, []byte{1, 2}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := make([]byte, 0, tc.capacity)
			doc = append(doc, `{"name":"`+strings.Repeat("x", tc.size-11)+`"}`...)
			payload := Payload{JSON: doc, Data: tc.data}.Freeze(CacheRows)
			assert.Equal(t, tc.inline, payload[0] == '{')
			var edit Payload
			require.NoError(t, edit.Load(payload))
			assert.Equal(t, doc, edit.JSON)
			assert.Equal(t, tc.data, edit.Data)
			edit.JSON[0] = '!'
			var snapshot Payload
			require.NoError(t, snapshot.Load(payload))
			assert.Equal(t, byte('{'), snapshot.JSON[0])
		})
	}
}

func TestDecodedRow(t *testing.T) {
	for _, doc := range [][]byte{nil, []byte(`{"img":0}`)} {
		p := Payload{Data: []byte{1, 42}}
		require.NoError(t, p.Load(doc))
		assert.Equal(t, []byte{1, 42}, p.Data)
		p.JSON[0] = '!'
		if doc != nil {
			assert.Equal(t, byte('{'), doc[0])
		}
	}
}

func TestRowCapacity(t *testing.T) {
	const data = `{"f00":42,"f01":42,"f02":42,"f03":42,"f04":42,"f05":42,"f06":42,"f07":42,"f08":42,"f09":42,"f10":42,"f11":42,"f12":42,"f13":42,"f14":42,"f15":42}`
	for _, capacity := range []int{len(data), len(data) * 2} {
		p := Payload{JSON: append(make([]byte, 0, capacity), data...)}
		frame := p.Freeze(KeepFrames)
		require.NotEqual(t, byte('{'), frame[0])
		decoded, err := codec.Decompress(frame, int64(len(data)))
		require.NoError(t, err)
		assert.Equal(t, data, string(decoded))

		cached := p.Freeze(CacheRows)
		assert.LessOrEqual(t, cap(cached), cap(frame))
		if len(data) <= cap(frame) {
			assert.Equal(t, data, string(cached))
		}
		var edited Payload
		require.NoError(t, edited.Load(cached))
		edited.JSON[0] = '!'
		assert.NotEqual(t, byte('!'), cached[0])
	}
}

func TestDecompressionLimit(t *testing.T) {
	payload := codec.Compress([]byte(`{"value":"` + strings.Repeat("x", 512) + `"}`))
	// An oversized advertised size is rejected before decoding even a truncated body.
	_, err := new(Buffer).Unpack(payload[:len(payload)-1], 16)
	assert.ErrorIs(t, err, store.ErrTooLarge)
}

func TestInvalidPayload(t *testing.T) {
	_, err := splitRow([]byte{2})
	assert.ErrorIs(t, err, ErrInvalidValue)
	broken := Payload{JSON: []byte(`{"a":8}`), Data: make([]byte, 4)}
	assert.ErrorIs(t, broken.Patch("a", schema.Cell{Type: schema.Vector16, Text: "abcd"}, nil), ErrInvalidValue)
	for _, data := range [][]byte{{128}, {9, 1}} {
		invalid := Payload{JSON: []byte(`{"b":0}`), Data: data}
		assert.ErrorIs(t, invalid.Patch("b", schema.Cell{Type: schema.Blob}, nil), ErrInvalidValue)
	}
	_, err = new(Buffer).Unpack([]byte{0}, 1)
	assert.Error(t, err)
}

func TestBlobOffsets(t *testing.T) {
	defs := map[string]schema.Definition{"a.x": {Kind: schema.Blob}, "v": {Kind: schema.Vector16, Size: 4}, "n": {Kind: schema.Integer}}
	var p Payload
	require.NoError(t, p.Load(nil))
	require.NoError(t, p.Patch("a.x", schema.Cell{Type: schema.Blob, Text: "abc"}, defs))
	require.NoError(t, p.Patch("v", schema.Cell{Type: schema.Vector16, Text: "abcd"}, defs))
	require.NoError(t, p.Patch("n", schema.Cell{Type: schema.Integer, Integer: 1}, defs))
	require.NoError(t, p.Patch("v", schema.Cell{Type: schema.Vector16, Text: "wxyz"}, defs))
	require.NoError(t, p.Patch("a.x", schema.Cell{Type: schema.Blob, Text: strings.Repeat("a", 128)}, defs))
	assert.JSONEq(t, `{"a.x":0,"v":130,"n":1}`, string(p.JSON))
	assert.Equal(t, "wxyz", string(p.Data[130:]))
	require.NoError(t, p.Patch("a.x", schema.Cell{Type: schema.Blob}, defs))
	assert.JSONEq(t, `{"a.x":0,"v":1,"n":1}`, string(p.JSON))
	assert.Equal(t, "wxyz", string(p.Data[1:]))
}

func TestCachedPayload(t *testing.T) {
	p := Payload{JSON: []byte(`{"x":0}`), Data: []byte{1, 2}}
	var buf Buffer
	empty, err := buf.Cached(nil)
	require.NoError(t, err)
	assert.Empty(t, empty)
	inline, err := buf.Cached(p.JSON)
	require.NoError(t, err)
	assert.Same(t, &p.JSON[0], &inline.JSON[0])
	for _, frame := range [][]byte{p.Freeze(CacheRows), p.Freeze(KeepFrames), p.Compress()} {
		got, err := buf.Cached(frame)
		require.NoError(t, err)
		assert.Equal(t, p, got)
	}
}

func TestPatchNumber(t *testing.T) {
	for _, doc := range []string{"{}", "{ }", `{"v":0,"other":1}`, `{"v":{"n":1},"other":1}`, `{"x.y":9}`, `{"v":-123.456}`} {
		for _, field := range []string{"v", "x.y", "0", ":key", `x"y`} {
			for _, n := range []float64{0, -1.5, math.SmallestNonzeroFloat64, math.MaxFloat64} {
				value := strconv.AppendFloat(nil, n, 'f', -1, 64)
				want, err := sjson.SetRawBytesOptions([]byte(doc), codec.Path(field), value, &sjson.Options{Optimistic: true, ReplaceInPlace: true})
				require.NoError(t, err)
				got, err := PatchJSON([]byte(doc), field, schema.Cell{Type: schema.Real, Number: n})
				require.NoError(t, err)
				assert.Equal(t, string(want), string(got))
			}
		}
	}
}

func TestPatchJSON(t *testing.T) {
	for _, tc := range []struct {
		v    schema.Cell
		want string
	}{
		{schema.Cell{Type: schema.Text, Text: "abc"}, `{"v":"abc"}`},
		{schema.Cell{Type: schema.Real, Number: 1.5}, `{"v":1.5}`},
		{schema.Cell{Type: schema.JSON, Text: "[2]"}, `{"v":[2]}`},
		{schema.Cell{Type: schema.Blob, Text: "abc"}, `{"v":"YWJj"}`},
	} {
		raw, err := PatchJSON([]byte("{}"), "v", tc.v)
		require.NoError(t, err)
		assert.JSONEq(t, tc.want, string(raw))
	}
}
