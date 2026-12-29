package codec

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/tidwall/gjson"
)

func TestBinaryRange(t *testing.T) {
	data := []byte{4, 2, 0, 128}
	for _, tc := range []struct {
		ref   string
		width int
		want  Span
	}{
		{"1", 3, Span{Offset: 1, Size: 3}},
		{"1", 0, Span{Offset: 1, Size: 3, Header: 1}},
		{"2", 0, Span{Offset: 2, Size: 1, Header: 1}},
		{"0", 0, Span{}}, // length exceeds remaining bytes
		{"3", 0, Span{}}, // truncated varint
		{"4", 1, Span{}},
		{"-1", 1, Span{}},
		{"1", -1, Span{}},
		{"1.5", 1, Span{}},
		{`"1"`, 1, Span{}},
	} {
		got, ok := BinaryRange(gjson.Parse(tc.ref), tc.width, data)
		assert.Equal(t, tc.want.Size > 0, ok, "%+v", tc)
		assert.Equal(t, tc.want, got)
		assert.Equal(t, ok, got.Bytes(data) != nil, "%+v", tc)
	}
}

func TestCovers(t *testing.T) {
	spans := []Span{{Offset: 2, Size: 1}, {Size: 2}}
	assert.True(t, Covers(spans, 3))
	assert.False(t, Covers(spans, 4))
	for _, offset := range []int{0, 1, 3} {
		spans[1].Offset = offset
		assert.False(t, Covers(spans, 3))
	}
}

func TestLookupBlob(t *testing.T) {
	data := []byte{1, 'x', 0, 128}
	doc := []byte(`{"a":0,"empty":2,"truncated":3,"end":4,"neg":-1,"big":9223372036854775807}`)
	v, ok := LookupBlob(doc, data, "a")
	assert.True(t, ok)
	assert.Equal(t, []byte("x"), v)
	v, ok = LookupBlob(doc, data, "empty")
	assert.True(t, ok)
	assert.Equal(t, []byte{}, v)
	for _, name := range []string{"truncated", "end", "neg", "missing", "big"} {
		_, ok = LookupBlob(doc, data, name)
		assert.False(t, ok, name)
	}
}
