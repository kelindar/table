typedef unsigned char V __attribute__((vector_size(16)));
typedef unsigned long long U;

// Count starts in full blocks. A negative result requests scalar decoding.
// Go rechecks the last character because it can span the block boundary.
// gocc: countUTF8(s string) int64
long long countblocks(const unsigned char *s, unsigned long long n) {
    V prev = {0}, bad = {0};
    U count = 0;
    for (U i = 0; i + 16 <= n; i += 16) {
        V x;
        __builtin_memcpy(&x, s + i, 16);
        // Each lead byte requires one, two or three following continuations.
        V a = __builtin_shufflevector(prev, x, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30);
        V b = __builtin_shufflevector(prev, x, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29);
        V c = __builtin_shufflevector(prev, x, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28);
        V cont = (V)((x & 192) == 128);
        V need = (V)((a >= 192) | (b >= 224) | (c >= 240));
        bad |= cont ^ need;
        // Reject overlong forms, surrogates and values above U+10FFFF.
        bad |= (V)((x == 192) | (x == 193) | (x > 244));
        bad |= (V)(((a == 224) & (x < 160)) | ((a == 237) & (x >= 160)) | ((a == 240) & (x < 144)) |
                   ((a == 244) & (x >= 144)));
        count += __builtin_reduce_add((~cont) & 1);
        prev = x;
    }
    if (__builtin_reduce_max(bad))
        return -1;
    return count;
}

// Each 16-byte load encodes 12 bytes. Return the consumed prefix and
// let encoding/base64 handle the remaining bytes and padding.
// gocc: encodeBase64(s string, dst *byte) int64
long long baseblocks(const unsigned char *s, unsigned long long n, unsigned char *restrict dst) {
    U i = 0;
    for (; i + 16 <= n; i += 12) {
        V x;
        __builtin_memcpy(&x, s + i, 16);
        // Assemble four 6-bit indices for each group of three input bytes.
        V a = __builtin_shufflevector(x, x, 0, 0, 1, 2, 3, 3, 4, 5, 6, 6, 7, 8, 9, 9, 10, 11);
        V b = __builtin_shufflevector(x, x, 0, 1, 2, 2, 3, 4, 5, 5, 6, 7, 8, 8, 9, 10, 11, 11);
        V l = {0, 4, 2, 0, 0, 4, 2, 0, 0, 4, 2, 0, 0, 4, 2, 0};
        V r = {2, 4, 6, 0, 2, 4, 6, 0, 2, 4, 6, 0, 2, 4, 6, 0};
        V mask = {0, 48, 60, 0, 0, 48, 60, 0, 0, 48, 60, 0, 0, 48, 60, 0};
        V y = ((a << l) & mask) | ((b >> r) & 63);
        // Map the five ranges to A-Z, a-z, 0-9, plus and slash.
        V z = y + 65 + ((V)(y >= 26) & 6) - ((V)(y >= 52) & 75) - ((V)(y == 62) & 15) - ((V)(y == 63) & 12);
        __builtin_memcpy(dst, &z, 16);
        dst += 16;
    }
    return i;
}
