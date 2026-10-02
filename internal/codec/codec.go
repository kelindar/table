// Package codec owns table object framing and compressed row bytes.
package codec

import (
	"bytes"
	"encoding/binary"
	"errors"

	kbinary "github.com/kelindar/binary"
	"github.com/zeebo/xxh3"
)

// Version identifies the persisted KTBL format.
const Version = 8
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
	if err := kbinary.MarshalTo(value, &size); err != nil {
		return 0, err
	}
	if uint64(size) > uint64(^uint32(0)) {
		return 0, errors.New("table: object too large to encode")
	}
	return int64(size) + headerSize, nil
}

// Pack encodes a value into an owned, checksummed KTBL object.
func Pack(kind byte, value any) ([]byte, error) {
	var buffer bytes.Buffer
	buffer.Grow(64)
	var header [headerSize]byte
	buffer.Write(header[:])
	if err := kbinary.MarshalTo(value, &buffer); err != nil {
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
	if len(data) < 10+hashSize || string(data[:4]) != "KTBL" || data[4] != Version || data[5] != kind {
		return errors.New("table: invalid object header")
	}
	n := int(binary.BigEndian.Uint32(data[6:10]))
	if n < 0 || n != len(data)-(10+hashSize) {
		return errors.New("table: invalid object length")
	}
	payload := data[10+hashSize:]
	if xxh3.Hash(payload) != binary.BigEndian.Uint64(data[10:10+hashSize]) {
		return errors.New("table: object checksum mismatch")
	}
	return kbinary.Unmarshal(payload, dst)
}
