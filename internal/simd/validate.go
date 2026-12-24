package simd

import "encoding/binary"

// Finite16 reports whether raw contains only complete, finite little-endian binary16 values.
func Finite16(raw string) bool { return len(raw)%2 == 0 && finite16(raw) }

// Finite32 reports whether raw contains only complete, finite little-endian binary32 values.
func Finite32(raw string) bool { return len(raw)%4 == 0 && finite32(raw) }

func scalar16(raw string) bool {
	for len(raw) > 0 {
		if binary.LittleEndian.Uint16([]byte(raw[:2]))&0x7c00 == 0x7c00 {
			return false
		}
		raw = raw[2:]
	}
	return true
}

func scalar32(raw string) bool {
	for len(raw) > 0 {
		if binary.LittleEndian.Uint32([]byte(raw[:4]))&0x7f800000 == 0x7f800000 {
			return false
		}
		raw = raw[4:]
	}
	return true
}
