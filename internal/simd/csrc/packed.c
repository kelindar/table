// Match the float64 reduction size of fusedSIMD. Four-wide loads also
// let clang widen packed bytes and halves without scalar lane shuffles.
#if defined(__aarch64__)
#define VECTORIZE _Pragma("clang loop vectorize_width(4) interleave_count(2)")
#else
#define VECTORIZE _Pragma("clang loop vectorize_width(4) interleave_count(4)")
#endif

// Round scaled bytes to float32 exactly as the standalone decoder does.
// gocc: packed8(a []float32, b []byte, out []float64, scale float32)
// gocc-omit-cap: a,b,out
void packed8(const float *a, unsigned long long n, const signed char *b, unsigned long long m, double *out, unsigned long long k, float scale) {
    double norm = 0, sum = 0;
    VECTORIZE
    for (unsigned long long i = 0; i < n; i++) {
        double x = b[i] * scale;
        norm += x * x;
        sum += (double)a[i] * x;
    }
    out[0] = norm;
    out[1] = sum;
}

// Packed fields can begin at any byte offset. Use unaligned loads.
// gocc: packed16(a []float32, b []byte, out []float64)
// gocc-omit-cap: a,b,out
void packed16(const float *a, unsigned long long n, const unsigned char *b, unsigned long long m, double *out, unsigned long long k) {
    double norm = 0, sum = 0;
    VECTORIZE
    for (unsigned long long i = 0; i < n; i++) {
        _Float16 h;
        __builtin_memcpy(&h, b + 2*i, 2);
        double x = h;
        norm += x * x;
        sum += (double)a[i] * x;
    }
    out[0] = norm;
    out[1] = sum;
}

// gocc: packed32(a []float32, b []byte, out []float64)
// gocc-omit-cap: a,b,out
void packed32(const float *a, unsigned long long n, const unsigned char *b, unsigned long long m, double *out, unsigned long long k) {
    double norm = 0, sum = 0;
    VECTORIZE
    for (unsigned long long i = 0; i < n; i++) {
        float f;
        __builtin_memcpy(&f, b + 4*i, 4);
        double x = f;
        norm += x * x;
        sum += (double)a[i] * x;
    }
    out[0] = norm;
    out[1] = sum;
}
