// Rows can start at any byte offset, so load each half without assuming alignment.
// gocc: unpackHalf(dst []float32, src []byte)
// gocc-omit-cap: dst,src
void halfdecode(float *restrict dst, unsigned long long n, const unsigned char *restrict src, unsigned long long m) {
    for (unsigned long long i = 0; i < n; i++) {
        _Float16 x;
        __builtin_memcpy(&x, src + 2*i, 2);
        dst[i] = x;
    }
}

// gocc: unpackInt8(dst []float32, src []byte, scale float32)
// gocc-omit-cap: dst,src
void bytedecode(float *restrict dst, unsigned long long n, const signed char *restrict src, unsigned long long m, float scale) {
    for (unsigned long long i = 0; i < n; i++) {
        dst[i] = src[i] * scale;
    }
}
