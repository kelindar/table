// After masking off the sign, the largest finite bit pattern is below
// infinity and every NaN. Byte loads allow arbitrary field offsets.
// gocc: invalid16(raw string) uint32
unsigned int invalid16(const unsigned char *raw, unsigned long long n) {
    unsigned short peak = 0;
    for (unsigned long long i = 0; i < n / 2; i++) {
        unsigned short x;
        __builtin_memcpy(&x, raw + 2*i, 2);
        x &= 0x7fff;
        peak = x > peak ? x : peak;
    }
    return peak >= 0x7c00;
}

// gocc: invalid32(raw string) uint32
unsigned int invalid32(const unsigned char *raw, unsigned long long n) {
    unsigned peak = 0;
    for (unsigned long long i = 0; i < n / 4; i++) {
        unsigned x;
        __builtin_memcpy(&x, raw + 4*i, 4);
        x &= 0x7fffffff;
        peak = x > peak ? x : peak;
    }
    return peak >= 0x7f800000;
}
