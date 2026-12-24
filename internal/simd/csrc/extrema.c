// The SQL scanner supplies a nonempty block of finite doubles. Use two
// independent lanes to avoid a serial dependency across the whole block.
// gocc: extremaSIMD(values []float64, out []float64)
// gocc-omit-cap: values,out
void extrema(const double *values, unsigned long long n, double *out, unsigned long long m) {
    typedef double pair __attribute__((vector_size(16)));
    pair low = {values[0],values[0]}, high = low;
    unsigned long long i = 0;
    for (; i + 1 < n; i += 2) {
        pair v;
        __builtin_memcpy(&v, values+i, sizeof(v));
        low = __builtin_elementwise_min(v, low);
        high = __builtin_elementwise_max(v, high);
    }
    double a = low[0] < low[1] ? low[0] : low[1];
    double b = high[0] > high[1] ? high[0] : high[1];
    if (i < n) {
        a = values[i] < a ? values[i] : a;
        b = values[i] > b ? values[i] : b;
    }
    out[0] = a;
    out[1] = b;
}
