package codec

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"strings"
	"testing"

	kbinary "github.com/kelindar/binary"
	"github.com/kelindar/table/internal/column"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeebo/xxh3"
)

// Keep the original map-based representation independent of the live record.
type checkpointWire struct {
	SchemaHash uint64
	Coverage   []string
	MaxClock   Stamp
	Records    map[string]wireRecord
}

type wireRecord struct {
	Exists    bool
	Existence Stamp
	Fields    map[string]Stamp
	Payload   []byte
}

func wire(c Checkpoint) checkpointWire {
	w := checkpointWire{c.SchemaHash, c.Coverage, c.MaxClock, make(map[string]wireRecord, len(c.Records))}
	for id, r := range c.Records {
		w.Records[id] = wireRecord{r.Exists, r.Existence, maps.Collect(r.All), r.Payload}
	}
	return w
}

func TestCheckpointCodec(t *testing.T) {
	marker := Stamp{Physical: 123, Logical: 2, Actor: "writer"}
	wide := make(map[string]Stamp)
	for i := range smallLimit + 1 {
		wide[fmt.Sprintf("col-%d", i)] = marker
	}
	for _, tc := range []struct {
		name    string
		records map[string]wireRecord
	}{
		{"empty", map[string]wireRecord{}},
		{"row", map[string]wireRecord{
			"row": {Exists: true, Existence: marker, Fields: map[string]Stamp{"name": marker}, Payload: []byte{1, 2, 3}},
		}},
		{"deleted", map[string]wireRecord{"row": {Existence: marker, Fields: map[string]Stamp{}}}},
		{"wide", map[string]wireRecord{"row": {Existence: marker, Fields: wide}}},
		{"multiple", map[string]wireRecord{
			"row":     {Exists: true, Existence: marker, Fields: map[string]Stamp{"name": marker, "score": {Physical: -1, Logical: ^uint32(0), Actor: "other"}}, Payload: []byte{1, 2, 3}},
			"deleted": {Existence: marker, Fields: map[string]Stamp{}},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			originalWire := checkpointWire{SchemaHash: 42, Coverage: []string{"segment.bin"}, MaxClock: marker, Records: tc.records}
			original, err := kbinary.Marshal(originalWire)
			require.NoError(t, err)
			var checkpoint Checkpoint
			require.NoError(t, kbinary.Unmarshal(original, &checkpoint))
			assert.Equal(t, originalWire, wire(checkpoint))
			encoded, err := kbinary.Marshal(checkpoint)
			require.NoError(t, err)
			if tc.name != "multiple" && tc.name != "wide" {
				assert.Equal(t, original, encoded)
			}

			var previous checkpointWire
			require.NoError(t, kbinary.Unmarshal(encoded, &previous))
			assert.Equal(t, originalWire, previous)

			for i := range encoded {
				assert.Error(t, kbinary.Unmarshal(encoded[:i], &Checkpoint{}), "prefix %d", i)
			}

			var streamed Checkpoint
			require.NoError(t, kbinary.NewDecoder(bytes.NewBuffer(encoded)).Decode(&streamed))
			assert.Equal(t, originalWire, wire(streamed))
			clear(original)
			clear(encoded)
			assert.Equal(t, originalWire, wire(checkpoint))
			assert.Equal(t, originalWire, wire(streamed))
		})
	}

	t.Run("key limit", func(t *testing.T) {
		_, err := kbinary.Marshal(Checkpoint{Records: map[string]Record{strings.Repeat("x", 1<<16): {}}})
		assert.Error(t, err)
	})
	t.Run("count limit", func(t *testing.T) {
		header, err := kbinary.Marshal(checkpointWire{})
		require.NoError(t, err)
		for _, count := range []uint64{2, uint64(^uint(0) >> 1), ^uint64(0)} {
			data := binary.AppendUvarint(bytes.Clone(header[:len(header)-1]), count)
			assert.Error(t, kbinary.Unmarshal(data, &Checkpoint{}))
			assert.Error(t, kbinary.NewDecoder(bytes.NewBuffer(data)).Decode(&Checkpoint{}))
		}
	})
}

func FuzzCheckpointCodec(f *testing.F) {
	data, err := kbinary.Marshal(checkpointWire{Records: map[string]wireRecord{"row": {Exists: true, Fields: map[string]Stamp{"name": {Physical: 1, Actor: "writer"}}, Payload: []byte{1, 2}}}})
	require.NoError(f, err)
	f.Add(data)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var checkpoint Checkpoint
		_ = kbinary.Unmarshal(data, &checkpoint)
	})
}

func BenchmarkCheckpointCodec(b *testing.B) {
	marker := Stamp{Physical: 123, Logical: 2, Actor: "writer"}
	checkpoint := Checkpoint{SchemaHash: 42, Coverage: []string{"segment.bin"}, MaxClock: marker, Records: make(map[string]Record, 1000)}
	for i := range 1000 {
		fields := NewFields(2)
		fields.Existence = marker
		fields.Advance("name", marker)
		fields.Advance("score", marker)
		checkpoint.Records[fmt.Sprintf("row-%d", i)] = Record{
			Exists: true, Fields: fields,
			Payload: Compress(fmt.Appendf(nil, `{"name":"row-%d","score":%d}`, i, i)),
		}
	}
	encoded, err := Pack(3, checkpoint)
	require.NoError(b, err)
	b.Run("encode/1000", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := Pack(3, checkpoint); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("decode/1000", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := Unpack(3, encoded, &Checkpoint{}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// Corrupted map entries or clocks must not overwrite a valid row on replay.
func TestInvalidCheckpoint(t *testing.T) {
	marker := Stamp{Physical: 1, Logical: 98765, Actor: "writer"}
	data, err := kbinary.Marshal(checkpointWire{MaxClock: marker, Records: map[string]wireRecord{
		"row-a": {Exists: true, Existence: marker, Fields: map[string]Stamp{"col-a": marker, "col-b": marker}},
		"row-b": {Exists: true, Existence: marker},
	}})
	require.NoError(t, err)
	logical := binary.AppendUvarint(nil, uint64(marker.Logical))
	overflow := binary.AppendUvarint(nil, 1<<32+uint64(marker.Logical))
	last := bytes.LastIndex(data, logical)
	require.Positive(t, last)
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{"row", bytes.Replace(data, []byte("row-b"), []byte("row-a"), 1)},
		{"field", bytes.Replace(data, []byte("col-b"), []byte("col-a"), 1)},
		{"existence", bytes.Replace(data, []byte("row-a\x01"), []byte("row-a\x02"), 1)},
		{"clock", bytes.Replace(data, logical, overflow, 1)},
		{"stamp", append(bytes.Clone(data[:last]), bytes.Replace(data[last:], logical, overflow, 1)...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NotEqual(t, data, tc.raw)
			assert.Error(t, kbinary.Unmarshal(tc.raw, &Checkpoint{}))
			assert.Error(t, kbinary.NewDecoder(bytes.NewReader(tc.raw)).Decode(&Checkpoint{}))
		})
	}
}

func TestStamp(t *testing.T) {
	base := Stamp{Physical: 1, Logical: 2, Actor: "a"}
	assert.True(t, base.Valid())
	assert.False(t, Stamp{Physical: 1, Actor: "../x"}.Valid())
	assert.False(t, Stamp{Actor: "a"}.Valid())
	assert.False(t, base.Newer(base))
	for _, next := range []Stamp{{Physical: 2}, {Physical: 1, Logical: 3}, {Physical: 1, Logical: 2, Actor: "b"}} {
		assert.True(t, next.Newer(base))
		assert.False(t, base.Newer(next))
	}
}

func TestStampOrder(t *testing.T) {
	marker := Stamp{Physical: 1, Logical: 2, Actor: "a"}
	assert.True(t, Stamp{Physical: 2}.Newer(marker))
	assert.True(t, Stamp{Physical: 1, Logical: 2}.Newer(Stamp{Physical: 1, Logical: 1}))
	assert.True(t, Stamp{Physical: 1, Logical: 2, Actor: "b"}.Newer(Stamp{Physical: 1, Logical: 2, Actor: "a"}))
	assert.False(t, marker.Newer(marker))
}

const slotField = "data"

// Use the production encoder to exercise the borrowed slot reader.
func slotFixture(t *testing.T, n, width int) []byte {
	t.Helper()
	stamp := Stamp{Physical: 17, Logical: 3, Actor: "writer"}
	c := Checkpoint{SchemaHash: 3, MaxClock: stamp, Records: make(map[string]Record)}
	b := column.Block{Fields: make(map[string]*column.Values)}
	for i := range n {
		id := fmt.Sprint(i)
		c.Slots = append(c.Slots, id)
		r := Record{Exists: i != 0}
		r.Existence = stamp
		r.Advance(slotField, stamp)
		c.Records[id] = r
		b.AppendBinary(slotField, uint32(i), width, bytes.Repeat([]byte{byte(i)}, max(width, i*5+1)))
	}
	frame, err := Pack(22, struct {
		Meta  Checkpoint
		Block column.Block
	}{c, b})
	require.NoError(t, err)
	return frame
}

func TestBinarySlot(t *testing.T) {
	ceiling := Stamp{Physical: 21, Actor: "reader"}
	for _, n := range []int{1, 17, 64} {
		for _, width := range []int{0, 320} {
			t.Run(fmt.Sprintf("%d/%d", n, width), func(t *testing.T) {
				frame := slotFixture(t, n, width)
				for i := range n {
					c := Checkpoint{SchemaHash: 3, MaxClock: ceiling}
					r, data := c.BinarySlot(22, frame, fmt.Sprint(i), slotField, width)
					require.Equal(t, bytes.Repeat([]byte{byte(i)}, max(width, i*5+1)), data)
					require.Equal(t, i != 0, r.Exists)
					require.Equal(t, "writer", r.Existence.Actor)
					marker, ok := r.Get(slotField)
					require.True(t, ok)
					require.Equal(t, r.Existence, marker)
				}
			})
		}
	}
}

func TestSlotFallback(t *testing.T) {
	ceiling := Stamp{Physical: 21, Actor: "reader"}
	frame := slotFixture(t, 2, 0)
	for _, tc := range []struct {
		name      string
		frame     []byte
		id, field string
		hash      uint64
		width     int
	}{
		{"absent key", frame, "x", slotField, 3, 0},
		{"different field", frame, "0", "other", 3, 0},
		{"schema mismatch", frame, "1", slotField, 1, 0},
		{"multiple words", slotFixture(t, 65, 0), "1", slotField, 3, 0},
		{"unexpected offsets", frame, "0", slotField, 3, 4},
		{"incorrect width", slotFixture(t, 2, 320), "0", slotField, 3, 0},
		{"invalid checksum", frame[:len(frame)-1], "1", slotField, 3, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := Checkpoint{SchemaHash: tc.hash, MaxClock: ceiling}
			_, data := c.BinarySlot(22, tc.frame, tc.id, tc.field, tc.width)
			require.Nil(t, data)
		})
	}
	// Even when the framing checksum is valid, short metadata must fall back.
	for end := headerSize; end < len(frame); end++ {
		b := bytes.Clone(frame[:end])
		binary.BigEndian.PutUint32(b[6:], uint32(end-headerSize))
		binary.BigEndian.PutUint64(b[10:], xxh3.Hash(b[headerSize:]))
		c := Checkpoint{SchemaHash: 3, MaxClock: ceiling}
		_, data := c.BinarySlot(22, b, "1", slotField, 0)
		require.Nil(t, data)
	}
}
