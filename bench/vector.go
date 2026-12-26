package main

import (
	"bytes"
	"encoding/base64"
	"math"
	"math/rand/v2"
	"strconv"

	"github.com/kelindar/table/internal/codec"
)

const vectorDims = 1536

// All formats start and finish with identical packed bytes.
// Quantization and normalization happen outside the timed loops.
type vectorSample struct {
	packed  []byte
	payload []byte
}

func vectorSamples(width int) []vectorSample {
	rng := rand.New(rand.NewPCG(17, 42))
	samples := make([]vectorSample, 256)
	for i := range samples {
		var values [vectorDims]float64
		var sum float64
		for j := range values {
			x := rng.NormFloat64()
			sum += x * x
			values[j] = x
		}
		norm := math.Sqrt(sum)
		var v [vectorDims]float32
		for j, x := range values {
			v[j] = float32(x / norm)
		}
		packed, ok := codec.Vector(width).Encode(v[:], vectorDims)
		if !ok {
			panic("invalid sample")
		}
		samples[i].packed = []byte(packed)
	}
	return samples
}

func vectorRow(s vectorSample, format string) []byte {
	switch format {
	case "binary":
		return codec.JoinRow([]byte(`{"embedding":0}`), s.packed)
	case "base64":
		packed := s.packed
		row := make([]byte, 0, 16+base64.StdEncoding.EncodedLen(len(packed)))
		row = append(row, `{"embedding":"`...)
		row = base64.StdEncoding.AppendEncode(row, packed)
		return append(row, '"', '}')
	case "numbers":
		// Represent the packed bytes as JSON integers, including all block scales.
		row := make([]byte, 0, 16+4*len(s.packed))
		row = append(row, `{"embedding":[`...)
		for _, b := range s.packed {
			row = strconv.AppendUint(row, uint64(b), 10)
			row = append(row, ',')
		}
		row[len(row)-1] = ']'
		return append(row, '}')
	}
	panic("invalid format")
}

// Decode the known single-vector layout, without general JSON field lookup.
func unpackVector(s vectorSample, format string) []byte {
	row, err := codec.Decompress(s.payload, 0)
	if err != nil {
		panic(err)
	}
	if format == "binary" || format == "base64" {
		var packed []byte
		if format == "binary" {
			_, packed, _ = codec.SplitRow(row)
		} else {
			packed, err = base64.StdEncoding.DecodeString(string(row[len(`{"embedding":"`) : len(row)-2]))
			if err != nil {
				panic(err)
			}
		}
		return packed
	}
	data := row[len(`{"embedding":[`) : len(row)-2]
	dst := make([]byte, 0, len(s.packed))
	for len(data) > 0 {
		var token []byte
		token, data, _ = bytes.Cut(data, []byte(","))
		n, err := strconv.ParseUint(string(token), 10, 8)
		if err != nil {
			panic(err)
		}
		dst = append(dst, byte(n))
	}
	return dst
}
