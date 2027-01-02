package codec

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"math"
	"reflect"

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
	switch {
	case a.Physical != b.Physical:
		return a.Physical > b.Physical
	case a.Logical != b.Logical:
		return a.Logical > b.Logical
	default:
		return a.Actor > b.Actor
	}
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
		var exists uint64
		if record.Exists {
			exists = 1
		}
		e.WriteUvarint(exists)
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
		switch {
		case err != nil:
			return err
		case len(payload) > 0:
			record.Payload = bytes.Clone(payload)
		}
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
