package codec

import (
	"bytes"
	"fmt"
	"io"
	"reflect"

	kbinary "github.com/kelindar/binary"
)

// Checkpoint retains durable rows and the segments safe to prune after publication.
type Checkpoint struct {
	SchemaHash uint64
	Coverage   []string // Sorted by validation.
	MaxClock   Stamp
	Records    map[string]Record
}

// Record stores merge metadata beside an immutable compressed JSON payload.
type Record struct {
	Exists    bool
	Existence Stamp
	Fields    map[string]Stamp
	Payload   []byte
}

// Stamp orders concurrent values; Actor breaks equal clocks.
type Stamp struct {
	Physical int64
	Logical  uint32
	Actor    string
}

// Encode record and field maps directly without reflection over their entries.
type checkpointCodec struct{}

func (*Checkpoint) GetBinaryCodec() kbinary.Codec { return checkpointCodec{} }

func (checkpointCodec) EncodeTo(e *kbinary.Encoder, value reflect.Value) error {
	checkpoint := value.Interface().(Checkpoint)
	if err := e.Encode(checkpoint.SchemaHash); err != nil {
		return err
	}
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
	if err := d.Decode(&checkpoint.SchemaHash); err != nil {
		return err
	}
	if err := d.Decode(&checkpoint.Coverage); err != nil {
		return err
	}
	if err := d.Decode(&checkpoint.MaxClock); err != nil {
		return err
	}
	count, err := readCheckpointCount(d, 8)
	if err != nil {
		return err
	}
	capacity := 0
	if d.Available() >= 0 {
		capacity = count
	}
	checkpoint.Records = make(map[string]Record, capacity)

	// Field IDs and actors repeat across rows; own each distinct string once.
	strings := map[string]string{checkpoint.MaxClock.Actor: checkpoint.MaxClock.Actor}
	for range count {
		key, err := readCheckpointKey(d)
		if err != nil {
			return err
		}
		id := string(key)
		var record Record
		if record.Exists, err = d.ReadBool(); err != nil {
			return err
		}
		if record.Existence, err = readCheckpointStamp(d, strings); err != nil {
			return err
		}
		fields, err := readCheckpointCount(d, 5)
		if err != nil {
			return err
		}
		capacity := 0
		if d.Available() >= 0 {
			capacity = fields
		}
		record.Fields = make(map[string]Stamp, capacity)
		for range fields {
			key, err := readCheckpointKey(d)
			if err != nil {
				return err
			}
			field := checkpointString(strings, key)
			marker, err := readCheckpointStamp(d, strings)
			if err != nil {
				return err
			}
			record.Fields[field] = marker
		}
		payload, err := d.ReadSlice()
		if err != nil {
			return err
		}
		if len(payload) > 0 {
			record.Payload = bytes.Clone(payload)
		}
		checkpoint.Records[id] = record
	}
	return nil
}

func readCheckpointCount(d *kbinary.Decoder, minBytes int) (int, error) {
	count, err := d.ReadUvarint()
	switch {
	case err != nil:
		return 0, err
	case count > uint64(^uint(0)>>1) || d.Available() >= 0 && count > uint64(d.Available()/minBytes):
		return 0, io.ErrUnexpectedEOF
	}
	return int(count), nil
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

func readCheckpointStamp(d *kbinary.Decoder, strings map[string]string) (Stamp, error) {
	physical, err := d.ReadVarint()
	if err != nil {
		return Stamp{}, err
	}
	logical, err := d.ReadUvarint()
	if err != nil {
		return Stamp{}, err
	}
	actor, err := d.ReadSlice()
	if err != nil {
		return Stamp{}, err
	}
	return Stamp{Physical: physical, Logical: uint32(logical), Actor: checkpointString(strings, actor)}, nil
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
