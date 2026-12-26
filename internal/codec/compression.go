package codec

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/klauspost/compress/zstd"
)

const rowPayloadVersion byte = 1

// ErrTooLarge reports a decoded row that exceeds its bound.
var ErrTooLarge = zstd.ErrDecoderSizeExceeded

// EncodeAll and DecodeAll support concurrent calls and manage their own workers.
var rowEncoder = func() *zstd.Encoder {
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		panic(err)
	}
	return encoder
}()

var rowDecoder = func() *zstd.Decoder {
	decoder, err := zstd.NewReader(nil, zstd.WithDecodeAllCapLimit(true))
	if err != nil {
		panic(err)
	}
	return decoder
}()

// Compress returns owned compressed bytes with a version prefix. Safe for concurrent use.
func Compress(raw []byte) []byte {
	// Keep large, compressible rows compact while avoiding growth for small rows.
	dst := make([]byte, 1, min(64, rowEncoder.MaxEncodedSize(len(raw))+1))
	dst[0] = rowPayloadVersion
	return rowEncoder.EncodeAll(raw, dst)
}

// Decompress returns owned bytes, bounded before allocation and while decoding.
// A zero bound is reserved for already validated, internally owned rows.
func Decompress(payload []byte, maxBytes int64) ([]byte, error) {
	return DecompressInto(nil, payload, maxBytes)
}

// DecompressInto overwrites dst and may return a slice of its backing array.
// The limit applies even when the supplied buffer is larger than the row.
func DecompressInto(dst, payload []byte, maxBytes int64) ([]byte, error) {
	if len(payload) < 2 || payload[0] != rowPayloadVersion {
		return nil, errors.New("table: unsupported row payload")
	}
	var header zstd.Header
	if err := header.Decode(payload[1:]); err != nil {
		return nil, fmt.Errorf("table: decompress row: %w", err)
	}
	if header.Skippable {
		return nil, errors.New("table: unsupported row payload")
	}
	if maxBytes <= 0 {
		maxBytes = math.MaxInt64
	}
	// EncodeAll omits the content size only for rows below 256 bytes.
	size := min(uint64(255), uint64(maxBytes))
	switch {
	case header.HasFCS:
		size = header.FrameContentSize
		if size > uint64(maxBytes) || size > uint64(math.MaxInt) {
			return nil, ErrTooLarge
		}
	case header.FirstBlock.OK && header.FirstBlock.Last && header.FirstBlock.DecompressedSize > 0:
		size = min(size, uint64(header.FirstBlock.DecompressedSize))
	}
	if uint64(cap(dst)) < size {
		dst = make([]byte, 0, int(size))
	}
	raw, err := rowDecoder.DecodeAll(payload[1:], dst[:0:size])
	if err != nil {
		return nil, fmt.Errorf("table: decompress row: %w", err)
	}
	return dst[:len(raw)], nil
}

// BinaryRowTag distinguishes unpacked binary rows from JSON and zstd frames.
// The unsigned varint gives the JSON length. Field offsets start at data[0].
const BinaryRowTag byte = 2

// JoinRow frames a row for compression. Scalar rows reuse doc unchanged.
func JoinRow(doc, data []byte) []byte {
	if len(data) == 0 {
		return doc
	}
	raw := make([]byte, 1, 1+binary.MaxVarintLen64+len(doc)+len(data))
	raw[0] = BinaryRowTag
	raw = binary.AppendUvarint(raw, uint64(len(doc)))
	raw = append(raw, doc...)
	return append(raw, data...)
}

// SplitRow returns borrowed, disjoint slices of a decompressed row.
// Callers validate the JSON and field offsets against the schema.
func SplitRow(raw []byte) (doc, data []byte, ok bool) {
	if len(raw) > 0 && raw[0] == '{' {
		return raw, nil, true
	}
	if len(raw) == 0 || raw[0] != BinaryRowTag {
		return nil, nil, false
	}
	n, k := binary.Uvarint(raw[1:])
	if k <= 0 || n == 0 || n >= uint64(len(raw)-1-k) || raw[1+k] != '{' {
		return nil, nil, false
	}
	raw = raw[1+k:]
	// Cap the JSON slice so in-place patches cannot overwrite binary bytes.
	return raw[:n:n], raw[n:], true
}
