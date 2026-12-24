package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"strconv"

	"github.com/kelindar/table/internal/codec"
	"github.com/x448/float16"
)

const vectorDims = 1536

// All formats start and finish with identical little-endian components.
// Quantization and normalization happen outside the timed loops.
type vectorSample struct {
	prefix  []byte
	scale   float32
	packed  []byte
	payload []byte
}

func vectorSamples(width int) []vectorSample {
	rng := rand.New(rand.NewPCG(17, 42))
	samples := make([]vectorSample, 256)
	for i := range samples {
		var values [vectorDims]float64
		var sum, peak float64
		for j := range values {
			x := rng.NormFloat64()
			sum += x * x
			peak = max(peak, math.Abs(x))
			values[j] = x
		}
		norm := math.Sqrt(sum)
		prefix := []byte("{")
		scale := float32(peak / norm / 127)
		if width == 8 {
			prefix = append(prefix, `"scale":`...)
			prefix = strconv.AppendFloat(prefix, float64(scale), 'g', -1, 32)
			prefix = append(prefix, ',')
		}
		prefix = append(prefix, `"embedding":`...)
		packed := make([]byte, 0, vectorDims*width/8)
		for _, x := range values {
			x /= norm
			if width == 8 {
				x = math.Round(x / float64(scale))
			}
			packed = appendComponent(packed, x, width)
		}
		samples[i] = vectorSample{prefix: prefix, packed: packed, scale: scale}
	}
	return samples
}

func appendComponent(dst []byte, x float64, width int) []byte {
	switch width {
	case 8:
		return append(dst, byte(int8(x)))
	case 16:
		return binary.LittleEndian.AppendUint16(dst, float16.Fromfloat32(float32(x)).Bits())
	case 32:
		return binary.LittleEndian.AppendUint32(dst, math.Float32bits(float32(x)))
	case 64:
		return binary.LittleEndian.AppendUint64(dst, math.Float64bits(x))
	}
	panic("invalid width")
}

func packedVector(s vectorSample, width int) []byte {
	if width != 8 {
		return s.packed
	}
	raw := make([]byte, 0, 4+len(s.packed))
	raw = binary.LittleEndian.AppendUint32(raw, math.Float32bits(s.scale))
	return append(raw, s.packed...)
}

func vectorRow(s vectorSample, width int, format string) []byte {
	switch format {
	case "binary":
		return codec.JoinRow([]byte(`{"embedding":0}`), packedVector(s, width))
	case "base64":
		packed := packedVector(s, width)
		row := make([]byte, 0, 16+base64.StdEncoding.EncodedLen(len(packed)))
		row = append(row, `{"embedding":"`...)
		row = base64.StdEncoding.AppendEncode(row, packed)
		return append(row, '"', '}')
	case "numbers":
		row := make([]byte, 0, len(s.prefix)+vectorDims*(4+width/4))
		row = append(row, s.prefix...)
		row = append(row, '[')
		for p := s.packed; len(p) > 0; p = p[width/8:] {
			switch width {
			case 8:
				row = strconv.AppendInt(row, int64(int8(p[0])), 10)
			case 16:
				// Five significant digits suffice to round-trip binary16.
				x := float16.Frombits(binary.LittleEndian.Uint16(p)).Float32()
				row = strconv.AppendFloat(row, float64(x), 'g', 5, 32)
			case 32:
				x := math.Float32frombits(binary.LittleEndian.Uint32(p))
				row = strconv.AppendFloat(row, float64(x), 'g', -1, 32)
			case 64:
				x := math.Float64frombits(binary.LittleEndian.Uint64(p))
				row = strconv.AppendFloat(row, x, 'g', -1, 64)
			}
			row = append(row, ',')
		}
		row[len(row)-1] = ']'
		return append(row, '}')
	}
	panic("invalid format")
}

// Decode the known single-vector layout, without general JSON field lookup.
func unpackVector(s vectorSample, width int, format string) []byte {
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
		if width == 8 {
			if binary.LittleEndian.Uint32(packed) != math.Float32bits(s.scale) {
				panic("invalid scale")
			}
			packed = packed[4:]
		}
		return packed
	}
	data := row[len(s.prefix)+1 : len(row)-2]
	dst := make([]byte, 0, len(s.packed))
	for len(data) > 0 {
		var token []byte
		token, data, _ = bytes.Cut(data, []byte(","))
		if width == 8 {
			n, err := strconv.ParseInt(string(token), 10, 8)
			if err != nil {
				panic(err)
			}
			dst = append(dst, byte(int8(n)))
			continue
		}
		x, err := strconv.ParseFloat(string(token), max(width, 32))
		if err != nil {
			panic(err)
		}
		dst = appendComponent(dst, x, width)
	}
	return dst
}
