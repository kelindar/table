// gocc: highBit(s string) uint32
unsigned int highbit(const unsigned char *s, unsigned long long n) {
    unsigned char bits = 0;
    for (unsigned long long i = 0; i < n; i++) {
        bits |= s[i];
    }
    return bits >> 7;
}

enum { QUOTE = 34, ESCAPE = 92, OBJECT = 123, END_OBJECT = 125, ARRAY = 91, COMMA = 44, COLON = 58 };

// Find an unescaped closing quote. Leave escapes to the JSON parser.
typedef unsigned char chunk __attribute__((vector_size(16)));
static inline unsigned long long endquote(const unsigned char *s, unsigned long long n, unsigned long long i) {
    while (n - i >= 16) {
        chunk x;
        __builtin_memcpy(&x, s + i, 16);
        if (__builtin_reduce_max((chunk)((x == QUOTE) | (x == ESCAPE)))) break;
        i += 16;
    }
    while (i < n && s[i] != QUOTE && s[i] != ESCAPE) i++;
    return i;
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
            if (i == n || doc[i] != QUOTE) return 0;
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
