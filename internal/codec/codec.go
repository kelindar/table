// Package codec owns table object framing and compressed row bytes.
package codec

import (
	"encoding/binary"
	"errors"

	kbinary "github.com/kelindar/binary"
	"github.com/zeebo/xxh3"
)

// Version identifies the persisted KTBL format.
const Version = 8
const hashSize = 8

// Pack encodes a value into an owned, checksummed KTBL object.
func Pack(kind byte, value any) ([]byte, error) {
	payload, err := kbinary.Marshal(value)
	if err != nil {
		return nil, err
	}
	result := make([]byte, 4+1+1+4+hashSize+len(payload))
	copy(result, []byte("KTBL"))
	result[4] = Version
	result[5] = kind
	binary.BigEndian.PutUint32(result[6:], uint32(len(payload)))
	binary.BigEndian.PutUint64(result[10:], xxh3.Hash(payload))
	copy(result[10+hashSize:], payload)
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
