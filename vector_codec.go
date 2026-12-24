package table

import (
	"encoding/base64"
	"encoding/binary"
	"math"
)

func encodeVector(v []float32) (cell, bool) {
	raw := make([]byte, 4*len(v))
	for i, x := range v {
		if _, ok := finite(float64(x)); !ok {
			return cell{}, false
		}
		binary.LittleEndian.PutUint32(raw[4*i:], math.Float32bits(x))
	}
	return cell{Type: TypeVector, Text: base64.StdEncoding.EncodeToString(raw)}, true
}

func decodeVector(s string) ([]float32, bool) {
	raw, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil || len(raw)%4 != 0 {
		return nil, false
	}
	v := make([]float32, len(raw)/4)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[4*i:]))
		if _, ok := finite(float64(v[i])); !ok {
			return nil, false
		}
	}
	return v, true
}

func validVector(s string, dims int) bool {
	if len(s) != base64.StdEncoding.EncodedLen(4*dims) {
		return false
	}
	v, ok := decodeVector(s)
	return ok && len(v) == dims
}
