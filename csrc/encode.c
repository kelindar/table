// Compare magnitudes as unsigned bits. NaNs and infinities sort above
// every finite value, even when clang assumes finite floating-point inputs.
static inline unsigned magnitude(float x) {
    unsigned bits;
    __builtin_memcpy(&bits, &x, 4);
    return bits & 0x7fffffff;
}

// gocc: peakSIMD(v []float32) uint32
// gocc-omit-cap: v
unsigned int peak(const float *v, unsigned long long n) {
    unsigned peak = 0;
    for (unsigned long long i = 0; i < n; i++) {
        unsigned u = magnitude(v[i]);
        peak = u > peak ? u : peak;
    }
    return peak;
}

// Go supplies a reciprocal for which rounded values fit in [-127, 127].
// gocc: encode8(v []float32, raw []byte, inv float64)
// gocc-omit-cap: v,raw
void enc8(const float *restrict v, unsigned long long n, signed char *restrict raw, unsigned long long m, double inv) {
    #pragma clang loop vectorize_width(4) interleave_count(2)
    for (unsigned long long i = 0; i < n; i++) {
        raw[i] = (signed char)__builtin_round((double)v[i] * inv);
    }
}

// gocc: encode16(v []float32, raw []byte) uint32
// gocc-omit-cap: v,raw
unsigned int enc16(const float *restrict v, unsigned long long n, unsigned char *restrict raw, unsigned long long m) {
    unsigned peak = 0;
    for (unsigned long long i = 0; i < n; i++) {
        unsigned u = magnitude(v[i]);
        peak = u > peak ? u : peak;
        _Float16 x = v[i];
        __builtin_memcpy(raw + 2*i, &x, 2);
    }
    return peak;
}

// gocc: encode32(v []float32, raw []byte) uint32
// gocc-omit-cap: v,raw
unsigned int enc32(const float *restrict v, unsigned long long n, unsigned char *restrict raw, unsigned long long m) {
    unsigned peak = 0;
    for (unsigned long long i = 0; i < n; i++) {
        unsigned u = magnitude(v[i]);
        peak = u > peak ? u : peak;
        __builtin_memcpy(raw + 4*i, v + i, 4);
    }
    return peak;
}
