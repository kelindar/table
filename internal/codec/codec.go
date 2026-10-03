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
	buffer := bytes.NewBuffer(make([]byte, headerSize, 64))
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
	return kbinary.Unmarshal(payload, dst)
}
