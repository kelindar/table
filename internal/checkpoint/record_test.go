package checkpoint

import (
	"maps"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHeader(t *testing.T) {
	valid := codec.Stamp{Physical: 1, Actor: "a"}
	c := codec.Checkpoint{SchemaHash: 2, MaxClock: valid, Coverage: []string{"b.bin", "a.bin"}}
	require.NoError(t, ValidateHeader(c, 2))
	assert.Equal(t, []string{"a.bin", "b.bin"}, c.Coverage)
	assert.NoError(t, ValidateHeader(codec.Checkpoint{}, 0))

	for name, bad := range map[string]codec.Checkpoint{
		"schema":        c,
		"duplicate":     {Coverage: []string{"x.bin", "y.bin", "x.bin"}},
		"path":          {Coverage: []string{"../a.bin"}},
		"extension":     {Coverage: []string{"a"}},
		"missing actor": {MaxClock: codec.Stamp{Physical: 1}},
		"partial clock": {MaxClock: codec.Stamp{Logical: 1}},
		"missing clock": {Records: map[string]codec.Record{"x": {Fields: codec.Fields{Existence: valid}}}},
	} {
		t.Run(name, func(t *testing.T) {
			assert.ErrorIs(t, ValidateHeader(bad, 0), ErrInvalidSegment)
		})
	}
}

func TestRowCache(t *testing.T) {
	clock := codec.Stamp{Physical: 1, Actor: "a"}
	defs := map[string]schema.Definition{"x": {Kind: schema.Integer}}
	c := codec.Checkpoint{MaxClock: clock, Records: map[string]codec.Record{
		"empty": {Fields: codec.Fields{Existence: clock}},
		"base":  {Fields: codec.Fields{Existence: clock}, Base: &column.Ref{}},
	}}
	docs := map[string]string{"a": `{"x":1}`, "b": `{"x":2}`}
	for id, doc := range docs {
		c.Records[id] = codec.Record{Fields: testFields(map[string]codec.Stamp{"x": clock}, clock), Payload: codec.Compress([]byte(doc))}
	}
	require.NoError(t, ValidateRows(c, defs, 64, 0, row.KeepFrames))
	for id, doc := range docs {
		assert.Equal(t, codec.Compress([]byte(doc)), c.Records[id].Payload)
	}
	require.NoError(t, ValidateRows(c, defs, 64, 0, row.CacheRows))
	for id, doc := range docs {
		assert.Equal(t, []byte(doc), c.Records[id].Payload)
	}
}

func TestRowValidation(t *testing.T) {
	clock := codec.Stamp{Physical: 1, Actor: "a"}
	future := codec.Stamp{Physical: 2, Actor: "b"}
	defs := map[string]schema.Definition{"x": {Kind: schema.Blob}}
	const doc = `{"x":0}`
	for name, tc := range map[string]struct {
		doc    string
		data   []byte
		marker codec.Stamp
		valid  bool
	}{
		"blob":          {doc, []byte{1, 'a'}, clock, true},
		"oversize":      {doc, []byte{2, 'a', 'b'}, clock, false},
		"unreferenced":  {doc, []byte{1, 'a', 'b'}, clock, false},
		"truncated":     {doc, []byte{1}, clock, false},
		"future edit":   {doc, []byte{1, 'a'}, future, false},
		"invalid JSON":  {"{", nil, clock, false},
		"missing field": {"{}", nil, clock, false},
	} {
		t.Run(name, func(t *testing.T) {
			payload := row.Payload{JSON: []byte(tc.doc), Data: tc.data}.Compress()
			r := codec.Record{Fields: testFields(map[string]codec.Stamp{"x": tc.marker}, clock), Payload: payload}
			c := codec.Checkpoint{MaxClock: clock, Records: map[string]codec.Record{"item": r}}
			err := ValidateRows(c, defs, 64, 1, row.CacheRows)
			if tc.valid {
				require.NoError(t, err)
				assert.Equal(t, payload, c.Records["item"].Payload)
				c.MaxClock = codec.Stamp{}
				assert.ErrorIs(t, ValidateRows(c, defs, 64, 1, row.CacheRows), ErrInvalidSegment)
			} else {
				assert.ErrorIs(t, err, ErrInvalidSegment)
			}
		})
	}
}

func TestBinarySpans(t *testing.T) {
	stamp := codec.Stamp{Physical: 1, Actor: "writer"}
	defs := map[string]schema.Definition{}
	fields := codec.Fields{Existence: stamp}
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		defs[name] = schema.Definition{Kind: schema.Blob}
		fields.Advance(name, stamp)
	}
	// The fifth range spills past local scratch. Empty blobs still consume a header.
	data := []byte{0, 1, 7, 0, 0, 0}
	for _, tc := range []struct {
		doc   string
		valid bool
	}{
		{`{"e":5,"c":3,"b":1,"a":0,"d":4}`, true},
		{`{"a":0,"b":1,"c":3,"d":4,"e":4}`, false},
		{`{"a":0,"b":1,"c":3,"d":4,"e":6}`, false},
		{`{"a":0,"b":1,"c":3,"d":4,"e":"5"}`, false},
	} {
		raw := row.Payload{JSON: []byte(tc.doc), Data: data}
		assert.Equal(t, tc.valid, validFields(raw, fields, stamp, defs, 1), tc.doc)
	}
}

func TestMergeRecord(t *testing.T) {
	early := codec.Stamp{Physical: 1, Actor: "a"}
	late := codec.Stamp{Physical: 2, Actor: "b"}
	current := codec.Record{Exists: true, Fields: testFields(map[string]codec.Stamp{"x": late}, early), Payload: []byte(`{"x":1}`)}
	incoming := codec.Record{Fields: testFields(map[string]codec.Stamp{"x": early, "y": late}, late), Payload: codec.Compress([]byte(`{"x":0,"y":2}`))}
	got, err := MergeRecord(current, incoming, nil)
	require.NoError(t, err)
	assert.False(t, got.Exists)
	assert.Equal(t, late, got.Existence)
	assert.Equal(t, map[string]codec.Stamp{"x": late, "y": late}, maps.Collect(got.All))
	assert.JSONEq(t, `{"x":1,"y":2}`, string(got.Payload))
	assert.JSONEq(t, `{"x":1}`, string(current.Payload))
	incoming.Payload = []byte{0xff}
	again, err := MergeRecord(got, incoming, nil)
	require.NoError(t, err)
	assert.Equal(t, got, again)
}

func TestMergeColumn(t *testing.T) {
	marker := codec.Stamp{Physical: 1, Actor: "a"}
	b := new(column.Block)
	b.Row.Append(0, 0, []byte(`{"x":1}`))
	require.True(t, b.SealRows(1))
	incoming := codec.Record{Base: &column.Ref{Block: b}, Fields: testFields(map[string]codec.Stamp{"x": marker})}
	got, err := MergeRecord(codec.Record{}, incoming, map[string]schema.Definition{"x": {Kind: schema.Integer}})
	require.NoError(t, err)
	assert.Nil(t, got.Base)
	assert.Equal(t, map[string]codec.Stamp{"x": marker}, maps.Collect(got.All))
	assert.JSONEq(t, `{"x":1}`, string(got.Payload))
}

func TestMergeCorruption(t *testing.T) {
	stamp := codec.Stamp{Physical: 2, Actor: "b"}
	for name, tc := range map[string]struct{ left, right []byte }{
		"bad source":      {nil, []byte{0xff}},
		"missing field":   {nil, []byte("{}")},
		"bad destination": {[]byte{0xff}, []byte(`{"x":1}`)},
	} {
		t.Run(name, func(t *testing.T) {
			left := codec.Record{Payload: tc.left}
			right := codec.Record{Fields: testFields(map[string]codec.Stamp{"x": stamp}), Payload: tc.right}
			_, err := MergeRecord(left, right, nil)
			assert.Error(t, err)
			assert.Empty(t, left.Fields)
		})
	}
}

func testFields(values map[string]codec.Stamp, existence ...codec.Stamp) codec.Fields {
	f := codec.NewFields(len(values))
	if len(existence) > 0 {
		f.Existence = existence[0]
	}
	for k, v := range values {
		f.Advance(k, v)
	}
	return f
}
