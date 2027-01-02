package codec

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"math"
	"reflect"
	"strings"

	kbinary "github.com/kelindar/binary"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/identity"
)

// Checkpoint retains durable rows and the segments safe to prune after publication.
type Checkpoint struct {
	SchemaHash uint64
	Coverage   []string // Sorted by validation.
	MaxClock   Stamp
	Records    map[string]Record
	Slots      []string // Encode column references in slot order instead of row payloads.
}

// Record owns either a delta payload or an immutable base slot.
// The checkpoint codec writes only Payload. Column blocks have their own envelope.
type Record struct {
	Exists bool
	Fields
	Payload []byte
	Base    *column.Ref `binary:"-"`
}

// Stamp orders concurrent values; Actor breaks equal clocks.
type Stamp struct {
	Physical int64
	Logical  uint32
	Actor    string
}

// Valid reports whether a stamp identifies a persisted write.
func (a Stamp) Valid() bool {
	return a.Physical > 0 && identity.Valid(a.Actor)
}

// Newer compares hybrid timestamps, using the writer ID to break ties.
func (a Stamp) Newer(b Stamp) bool {
	return a.Physical > b.Physical || a.Physical == b.Physical &&
		(a.Logical > b.Logical || a.Logical == b.Logical && a.Actor > b.Actor)
}

// Encode record and field maps directly without reflection over their entries.
type checkpointCodec struct{}

func (*Checkpoint) GetBinaryCodec() kbinary.Codec { return checkpointCodec{} }

func (checkpointCodec) EncodeTo(e *kbinary.Encoder, value reflect.Value) error {
	checkpoint := value.Interface().(Checkpoint)
	e.WriteUvarint(checkpoint.SchemaHash)
	if err := e.Encode(checkpoint.Coverage); err != nil {
		return err
	}
	writeCheckpointStamp(e, checkpoint.MaxClock)
	e.WriteUvarint(uint64(len(checkpoint.Records)))
	for id, record := range checkpoint.entries {
		if err := writeCheckpointKey(e, id); err != nil {
			return err
		}
		if record.Exists {
			e.WriteUvarint(1)
		} else {
			e.WriteUvarint(0)
		}
		writeCheckpointStamp(e, record.Existence)
		e.WriteUvarint(uint64(record.Len()))
		for field, marker := range record.All {
			if err := writeCheckpointKey(e, field); err != nil {
				return err
			}
			writeCheckpointStamp(e, marker)
		}
		e.WriteUvarint(uint64(len(record.Payload)))
		e.Write(record.Payload)
	}
	return nil
}

// Column metadata substitutes an eight-byte slot reference without copying the record map.
func (c Checkpoint) entries(yield func(string, Record) bool) {
	if c.Slots == nil {
		maps.All(c.Records)(yield)
		return
	}
	var slot [8]byte
	for i, id := range c.Slots {
		r := c.Records[id]
		size := uint32(len(r.Payload))
		if r.Base != nil {
			size = r.Base.FrameSize
		}
		binary.LittleEndian.PutUint32(slot[:], uint32(i))
		binary.LittleEndian.PutUint32(slot[4:], size)
		r.Payload = slot[:]
		if !yield(id, r) {
			return
		}
	}
}

func (checkpointCodec) DecodeTo(d *kbinary.Decoder, value reflect.Value) error {
	checkpoint := value.Addr().Interface().(*Checkpoint)
	var err error
	if checkpoint.SchemaHash, err = d.ReadUvarint(); err != nil {
		return err
	}
	if err := d.Decode(&checkpoint.Coverage); err != nil {
		return err
	}
	// Field IDs and actors repeat across rows. Own each distinct string once.
	intern := make(map[string]string)
	if checkpoint.MaxClock, err = readCheckpointStamp(d, intern, ""); err != nil {
		return err
	}
	count, size, err := checkpointCount(d, 8)
	if err != nil {
		return err
	}
	records := make(map[string]Record, size)
	var layouts Layouts
	for range count {
		// The one-byte existence flag immediately follows the row ID.
		length, err := d.ReadUint16()
		if err != nil {
			return err
		}
		header, err := d.Slice(int(length) + 1)
		switch {
		case err != nil:
			return err
		case header[length] > 1:
			return fmt.Errorf("table: invalid checkpoint existence flag")
		}
		id := string(header[:length])
		record := Record{Exists: header[length] == 1}
		if record.Existence, err = readCheckpointStamp(d, intern, checkpoint.MaxClock.Actor); err != nil {
			return err
		}
		fields, capacity, err := checkpointCount(d, 5)
		if err != nil {
			return err
		}
		record.Fields = layouts.Start(record.Existence, capacity)
		for range fields {
			key, err := readCheckpointKey(d)
			if err != nil {
				return err
			}
			field := checkpointString(intern, key)
			marker, err := readCheckpointStamp(d, intern, checkpoint.MaxClock.Actor)
			if err != nil {
				return err
			}
			record.Advance(field, marker)
		}
		if record.Len() != fields {
			return fmt.Errorf("table: duplicate checkpoint field")
		}
		layouts.Share(&record.Fields)
		payload, err := d.ReadSlice()
		if err != nil {
			return err
		}
		record.Payload = append([]byte(nil), payload...)
		records[id] = record
	}
	if len(records) != count {
		return fmt.Errorf("table: duplicate checkpoint row")
	}
	checkpoint.Records = records
	return nil
}

// Only preallocate when the remaining input can hold every entry.
func checkpointCount(d *kbinary.Decoder, minBytes int) (int, int, error) {
	count, err := d.ReadUvarint()
	var capacity int
	switch available := d.Available(); {
	case err != nil:
		return 0, 0, err
	case count > math.MaxInt || available >= 0 && count > uint64(available/minBytes):
		return 0, 0, io.ErrUnexpectedEOF
	case available >= 0:
		capacity = int(count)
	}
	return int(count), capacity, nil
}

func readCheckpointKey(d *kbinary.Decoder) ([]byte, error) {
	length, err := d.ReadUint16()
	if err != nil {
		return nil, err
	}
	return d.Slice(int(length))
}

func checkpointString(strings map[string]string, raw []byte) string {
	if value, ok := strings[string(raw)]; ok {
		return value
	}
	value := string(raw)
	strings[value] = value
	return value
}

func readCheckpointStamp(d *kbinary.Decoder, strings map[string]string, actor string) (Stamp, error) {
	physical, err := d.ReadVarint()
	if err != nil {
		return Stamp{}, err
	}
	logical, err := d.ReadUvarint()
	switch {
	case err != nil:
		return Stamp{}, err
	case logical > math.MaxUint32:
		return Stamp{}, fmt.Errorf("table: checkpoint logical clock overflow")
	}
	raw, err := d.ReadSlice()
	if err != nil {
		return Stamp{}, err
	}
	// A single-writer checkpoint can reuse the header actor directly.
	if actor != string(raw) {
		actor = checkpointString(strings, raw)
	}
	return Stamp{Physical: physical, Logical: uint32(logical), Actor: actor}, nil
}

func writeCheckpointStamp(e *kbinary.Encoder, marker Stamp) {
	e.WriteVarint(marker.Physical)
	e.WriteUvarint(uint64(marker.Logical))
	e.WriteString(marker.Actor)
}

func writeCheckpointKey(e *kbinary.Encoder, key string) error {
	if len(key) > 1<<16-1 {
		return fmt.Errorf("table: checkpoint map key exceeds 65535 bytes")
	}
	e.WriteUint16(uint16(len(key)))
	e.Write(kbinary.ToBytes(key))
	return nil
}

// BinarySlot reads a single dense binary column from a checksummed frame.
// It borrows the selected bytes. Other layouts use the normal decoder.
func (c *Checkpoint) BinarySlot(kind byte, data []byte, id, field string, width int) (Record, []byte) {
	var r Record
	if Validate(kind, data) != nil {
		return r, nil
	}
	d := slotReader(data[headerSize:])
	if d.number() != c.SchemaHash || d.number() != 0 {
		return r, nil
	}
	clock := d.stamp()
	n := d.number()
	if !clock.Valid() || clock.Newer(c.MaxClock) || n == 0 || n > 64 {
		return r, nil
	}
	r, slot := d.record(id, field, int(n), clock, c.MaxClock.Actor)
	if slot < 0 {
		return r, nil
	}
	return r, d.value(field, int(n), slot, width)
}

// Dense blocks from bulk loads have one field stamp per row. Match the
// two serialized clocks directly and let the regular decoder handle edits.
func (d *slotReader) record(id, field string, n int, clock Stamp, actor string) (Record, int) {
	var r Record
	slot := -1
	for i := range n {
		key := d.key()
		stamp, exists, ok := d.entry(field, i)
		if !ok {
			return r, -1
		}
		if key != id {
			continue
		}
		if slot >= 0 || !stamp.Valid() || stamp.Newer(clock) {
			return r, -1
		}
		slot = i
		if stamp.Actor != actor {
			actor = strings.Clone(stamp.Actor)
		}
		stamp.Actor = actor
		r.Exists = exists
		r.Existence = stamp
		r.Advance(field, stamp)
	}
	return r, slot
}

func (d *slotReader) entry(field string, i int) (Stamp, bool, bool) {
	exists := d.number()
	start := *d
	stamp := d.stamp()
	encoded := start[:len(start)-len(*d)]
	if exists > 1 || d.number() != 1 || d.key() != field || !bytes.Equal(d.take(len(encoded)), encoded) {
		return Stamp{}, false, false
	}
	ref := d.take(9)
	if len(ref) != 9 || ref[0] != 8 || int(binary.LittleEndian.Uint32(ref[1:])) != i {
		return Stamp{}, false, false
	}

	return stamp, exists == 1, true
}

// slotReader keeps strings and column data borrowed until the selected
// value is copied. A short read invalidates the remainder.
type slotReader []byte

func (d *slotReader) take(n int) []byte {
	if n < 0 || len(*d) < n {
		*d = nil
		return nil
	}
	b := (*d)[:n]
	*d = (*d)[n:]
	return b
}

func (d *slotReader) number() uint64 {
	v, n := binary.Uvarint(*d)
	if n <= 0 {
		*d = nil
		return math.MaxUint64
	}
	*d = (*d)[n:]
	return v
}

func (d *slotReader) key() string {
	b := d.take(2)
	if b == nil {
		return ""
	}
	return Borrow(d.take(int(binary.LittleEndian.Uint16(b))))
}

func (d *slotReader) stamp() Stamp {
	v, n := binary.Varint(*d)
	if n <= 0 {
		*d = nil
		return Stamp{}
	}
	*d = (*d)[n:]
	logical := d.number()
	if logical > math.MaxUint32 {
		*d = nil
		return Stamp{}
	}
	size := d.number()
	return Stamp{Physical: v, Logical: uint32(logical), Actor: Borrow(d.take(int(size)))}
}

func (d slotReader) value(field string, n, i, width int) []byte {
	// Empty scalar column, one non-nil binary column, one full bitmap word.
	if Borrow(d.take(4)) != "\x00\x00\x00\x01" || d.key() != field || d.number() != 0 || d.number() != 1 || d.number() != uint64(1)<<n-1 {
		return nil
	}
	ends := d.number()
	lo, hi := i*width, (i+1)*width
	total := width * n
	switch {
	case width == 0:
		if ends != uint64(n) {
			return nil
		}
		lo, hi, total = d.bounds(n, i)
	case ends != 0 || uint64(width) > uint64(len(d)/n):
		return nil
	}
	if d.number() != uint64(total) || len(d) != total {
		return nil
	}
	return d[lo:hi]
}

func (d *slotReader) bounds(n, i int) (lo, hi, total int) {
	for j := range n {
		end := d.number()
		if end > math.MaxUint32 || int(end) < total {
			return 0, 0, -1
		}
		if j == i {
			lo, hi = total, int(end)
		}
		total = int(end)
	}
	return lo, hi, total
}
