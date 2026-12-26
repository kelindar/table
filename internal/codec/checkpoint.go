package codec

import (
	"bytes"
	"fmt"
	"io"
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
}

// Record owns either a delta payload or an immutable base slot.
// The checkpoint codec writes only Payload. Column blocks have their own envelope.
type Record struct {
	Exists    bool
	Existence Stamp
	Fields    map[string]Stamp
	Payload   []byte
	Base      *column.Ref `binary:"-"`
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
	for id, record := range checkpoint.Records {
		if err := writeCheckpointKey(e, id); err != nil {
			return err
		}
		var exists uint64
		if record.Exists {
			exists = 1
		}
		e.WriteUvarint(exists)
		writeCheckpointStamp(e, record.Existence)
		e.WriteUvarint(uint64(len(record.Fields)))
		for field, marker := range record.Fields {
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
	records, count, err := checkpointMap[Record](d, 8)
	if err != nil {
		return err
	}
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
		var fields int
		if record.Fields, fields, err = checkpointMap[Stamp](d, 5); err != nil {
			return err
		}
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
			record.Fields[field] = marker
		}
		if len(record.Fields) != fields {
			return fmt.Errorf("table: duplicate checkpoint field")
		}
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
func checkpointMap[T any](d *kbinary.Decoder, minBytes int) (map[string]T, int, error) {
	count, err := d.ReadUvarint()
	var capacity int
	switch available := d.Available(); {
	case err != nil:
		return nil, 0, err
	case count > math.MaxInt || available >= 0 && count > uint64(available/minBytes):
		return nil, 0, io.ErrUnexpectedEOF
	case available >= 0:
		capacity = int(count)
	}
	return make(map[string]T, capacity), int(count), nil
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
