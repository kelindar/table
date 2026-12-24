// The Go caller checks lengths and finiteness. Widen before multiplying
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
