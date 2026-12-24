package simd

import "encoding/base64"

// Base64JSON returns an owned, quoted standard base64 string.
func Base64JSON(s string) []byte {
	out := make([]byte, base64.StdEncoding.EncodedLen(len(s))+2)
	out[0] = '"'
	out[len(out)-1] = '"'
	n := base64Prefix(s, out[1:])
	base64.StdEncoding.Encode(out[1+n/3*4:], []byte(s[n:]))
	return out
}
