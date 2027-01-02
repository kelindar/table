// Package codec handles table object framing, row compression, and JSON and binary row values.
package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	kbinary "github.com/kelindar/binary"
	"github.com/zeebo/xxh3"
)

// Version identifies the persisted KTBL format.
const Version = 9

// MutationKind identifies a local WAL mutation in the KTBL format.
const MutationKind byte = 5

const hashSize = 8
const headerSize = 4 + 1 + 1 + 4 + hashSize

type counter uint64

func (c *counter) Write(data []byte) (int, error) {
	*c += counter(len(data))
	return len(data), nil
}

// Size measures the framed object without retaining its encoded bytes.
func Size(value any) (int64, error) {
	var size counter
	switch err := kbinary.MarshalTo(value, &size); {
	case err != nil:
		return 0, err
	case uint64(size) > uint64(^uint32(0)):
		return 0, errors.New("table: object too large to encode")
	}
	return int64(size) + headerSize, nil
}

// Pack encodes a value into an owned, checksummed KTBL object.
func Pack(kind byte, value any) ([]byte, error) {
	// Match the column packer's initial estimate for framed row checkpoints.
	if c, ok := value.(Checkpoint); ok {
		return PackSized(kind, value, min(len(c.Records), 1<<16)*128)
	}
	return PackSized(kind, value, 64)
}

// PackSized uses an estimated frame size to avoid growing the output buffer.
func PackSized(kind byte, value any, size int) ([]byte, error) {
	buffer := bytes.NewBuffer(make([]byte, headerSize, max(headerSize, size)))
	if err := kbinary.MarshalTo(value, buffer); err != nil {
		return nil, err
	}
	result := buffer.Bytes()
	payload := result[headerSize:]
	if uint64(len(payload)) > uint64(^uint32(0)) {
		return nil, errors.New("table: object too large to encode")
	}
	copy(result, "KTBL")
	result[4] = Version
	result[5] = kind
	binary.BigEndian.PutUint32(result[6:], uint32(len(payload)))
	binary.BigEndian.PutUint64(result[10:], xxh3.Hash(payload))
	return result, nil
}

// Unpack validates the framing and checksum before decoding into dst.
func Unpack(kind byte, data []byte, dst any) error {
	if err := Validate(kind, data); err != nil {
		return err
	}
	return kbinary.Unmarshal(data[headerSize:], dst)
}

// Validate checks a framed object without decoding its payload.
func Validate(kind byte, data []byte) error {
	if len(data) < headerSize || string(data[:4]) != "KTBL" || data[4] != Version || data[5] != kind {
		return errors.New("table: invalid object header")
	}
	n := int(binary.BigEndian.Uint32(data[6:10]))
	if n != len(data)-headerSize {
		return errors.New("table: invalid object length")
	}
	payload := data[headerSize:]
	if xxh3.Hash(payload) != binary.BigEndian.Uint64(data[10:headerSize]) {
		return errors.New("table: object checksum mismatch")
	}
	return nil
}

// Incomplete reports whether data is a valid prefix of an unfinished KTBL frame.
// frameSize comes from the WAL entry and must agree with the inner length.
func Incomplete(kind byte, data []byte, frameSize uint64) bool {
	if frameSize < headerSize || uint64(len(data)) >= frameSize {
		return false
	}
	header := [6]byte{'K', 'T', 'B', 'L', Version, kind}
	if !bytes.Equal(data[:min(len(data), len(header))], header[:min(len(data), len(header))]) {
		return false
	}
	return len(data) < 10 || uint64(headerSize)+uint64(binary.BigEndian.Uint32(data[6:10])) == frameSize
}

// StorageError suggests upgrading only for a recognized, checksum-valid older object.
func StorageError(data []byte, err error, previous ...byte) error {
	for _, tag := range previous {
		if Validate(tag, data) == nil {
			return fmt.Errorf("table: open this table with v0.7.1 to upgrade its storage before using v0.8.0 or later: %w", err)
		}
	}
	return err
}
