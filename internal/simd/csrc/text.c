// gocc: highBit(s string) uint32
unsigned int highbit(const unsigned char *s, unsigned long long n) {
    unsigned char bits = 0;
    for (unsigned long long i = 0; i < n; i++) {
        bits |= s[i];
    }
    return bits >> 7;
}

enum { QUOTE = 34, ESCAPE = 92, OBJECT = 123, END_OBJECT = 125, ARRAY = 91, COMMA = 44, COLON = 58 };

// Find the closing quote of a string value in an already validated row.
typedef unsigned char chunk __attribute__((vector_size(16)));
static inline unsigned long long endquote(const unsigned char *s, unsigned long long n, unsigned long long i) {
    for (;;) {
        while (n - i >= 16) {
            chunk x;
            __builtin_memcpy(&x, s + i, 16);
            if (__builtin_reduce_max((chunk)((x == QUOTE) | (x == ESCAPE)))) break;
            i += 16;
        }
        while (i < n && s[i] != QUOTE && s[i] != ESCAPE) i++;
        if (i == n || s[i] == QUOTE) return i;
        // Skip the escape pair. Unicode escape digits contain no delimiters.
        if (n - i < 2) return n;
        i += 2;
    }
}

// Only walk compact top-level fields. Zero requests a full parser fallback.
// gocc: fieldSIMD(doc string, key string) int64
long long field(const unsigned char *doc, unsigned long long n, const unsigned char *key, unsigned long long k) {
    if (!n || doc[0] != OBJECT) return 0;
    unsigned long long i = 1;
    while (i < n && doc[i] == QUOTE) {
        unsigned long long start = ++i;
        while (i < n && doc[i] != QUOTE && doc[i] != ESCAPE) i++;
        if (n - i < 3 || doc[i] != QUOTE || doc[i+1] != COLON) return 0;
        if (i - start == k) {
            unsigned long long j = 0;
            while (j < k && doc[start+j] == key[j]) j++;
            if (j == k) return i + 2;
        }
        i += 2;
        if (doc[i] == QUOTE) {
            i = endquote(doc, n, i + 1);
            if (i == n) return 0;
            i++;
        } else {
            // Skip only primitive values. Stop at a nested object or array.
            while (i < n && doc[i] != COMMA) {
                if (doc[i] == OBJECT || doc[i] == ARRAY || doc[i] == END_OBJECT || doc[i] == QUOTE) return 0;
                i++;
            }
        }
        if (i == n || doc[i] != COMMA) return 0;
        i++;
    }
    return 0;
}

// Bit 0 marks uppercase, bit 1 lowercase, and bit 7 non-ASCII.
// gocc: caseFlags(s string) uint32
unsigned int caseflags(const unsigned char *s, unsigned long long n) {
    unsigned char flags = 0;
    for (unsigned long long i = 0; i < n; i++) {
        unsigned char x = s[i];
        flags |= (x & 128) | ((x >= 'A' && x <= 'Z') ? 1 : 0) | ((x >= 'a' && x <= 'z') ? 2 : 0);
    }
    return flags;
}

// Toggle the ASCII case bit only for letters in the source range.
// gocc: convertASCII(s string, dst *byte, start uint32)
void convertascii(const unsigned char *s, unsigned long long n, unsigned char *__restrict dst, unsigned int start) {
    for (unsigned long long i = 0; i < n; i++) {
        unsigned char x = s[i];
        dst[i] = x ^ ((unsigned char)(x - start) < 26 ? 32 : 0);
    }
}

// Match SJSON's unescaped byte range, including DEL.
// gocc: needsEscape(s string) uint32
unsigned int needsescape(const unsigned char *s, unsigned long long n) {
    unsigned char escape = 0;
    for (unsigned long long i = 0; i < n; i++) {
        unsigned char x = s[i];
        escape |= (unsigned char)(x - 32) >= 96 || x == QUOTE || x == ESCAPE;
    }
    return escape;
}
