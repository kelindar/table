package codec

import (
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
	raw, err := rowDecoder.DecodeAll(payload[1:], make([]byte, 0, int(size)))
	if err != nil {
		return nil, fmt.Errorf("table: decompress row: %w", err)
	}
	return raw, nil
}
