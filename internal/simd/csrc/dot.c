// The Go caller checks lengths and validates the resulting norm. Widen before multiplying
// so even the smallest and largest finite float32 inputs work.
// gocc: dotSIMD(a []float32, b []float32) float64
// gocc-omit-cap: a,b
double dot(const float *a, unsigned long long n, const float *b, unsigned long long m) {
    double sum = 0;
    for (unsigned long long i = 0; i < n; i++) {
        sum += (double)a[i] * (double)b[i];
    }
    return sum;
}

// Compute the candidate squared norm and query dot product in one pass.
// gocc: fusedSIMD(a []float32, b []float32, out []float64)
// gocc-omit-cap: a,b,out
void fused(const float *a, unsigned long long n, const float *b, unsigned long long m, double *out, unsigned long long k) {
    double norm = 0, sum = 0;
    for (unsigned long long i = 0; i < n; i++) {
        double x = b[i];
        norm += x * x;
        sum += (double)a[i] * x;
    }
    out[0] = norm;
    out[1] = sum;
}
