package main

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/require"
)

func TestVectorStorage(t *testing.T) {
	for _, width := range []int{8, 16, 32, 64} {
		s := vectorSamples(width)[0]
		for _, format := range []string{"binary", "base64", "numbers"} {
			row := vectorRow(s, width, format)
			if format == "binary" {
				doc, _, ok := codec.SplitRow(row)
				require.True(t, ok)
				require.JSONEq(t, `{"embedding":0}`, string(doc))
			} else {
				require.True(t, json.Valid(row))
			}
			s.payload = codec.Compress(row)
			require.Equal(t, s.packed, unpackVector(s, width, format))
		}
	}
}

func BenchmarkVectorStorage(b *testing.B) {
	for _, width := range []int{8, 16, 32, 64} {
		samples := vectorSamples(width)
		for _, format := range []string{"binary", "base64", "numbers"} {
			b.Run(fmt.Sprintf("vector%d/%s", width, format), func(b *testing.B) {
				var before, after int
				for i := range samples {
					s := &samples[i]
					row := vectorRow(*s, width, format)
					s.payload = codec.Compress(row)
					require.Equal(b, s.packed, unpackVector(*s, width, format))
					before += len(row)
					after += len(s.payload)
				}
				b.Run("encode", func(b *testing.B) {
					i := 0
					for b.Loop() {
						codec.Compress(vectorRow(samples[i%len(samples)], width, format))
						i++
					}
					b.ReportMetric(float64(before)/float64(len(samples)), "raw-B/row")
					b.ReportMetric(float64(after)/float64(len(samples)), "zstd-B/row")
				})
				b.Run("decode", func(b *testing.B) {
					i := 0
					for b.Loop() {
						unpackVector(samples[i%len(samples)], width, format)
						i++
					}
				})
			})
		}
	}
}
