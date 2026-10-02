package codec

import (
	"errors"
	"fmt"

	"github.com/klauspost/compress/zstd"
)

const rowPayloadVersion byte = 1

// EncodeAll and DecodeAll support concurrent calls and manage their own workers.
var rowEncoder = func() *zstd.Encoder {
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		panic(err)
	}
	return encoder
}()

var rowDecoder = func() *zstd.Decoder {
	decoder, err := zstd.NewReader(nil)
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

// Decompress returns owned bytes. Safe for concurrent use.
func Decompress(payload []byte) ([]byte, error) {
	if len(payload) < 2 || payload[0] != rowPayloadVersion {
		return nil, errors.New("table: unsupported row payload")
	}
	raw, err := rowDecoder.DecodeAll(payload[1:], nil)
	if err != nil {
		return nil, fmt.Errorf("table: decompress row: %w", err)
	}
	return raw, nil
}
