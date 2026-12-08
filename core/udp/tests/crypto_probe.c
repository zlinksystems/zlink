/* SPDX-License-Identifier: MPL-2.0 */
#include <sodium.h>
#include <stdio.h>
#include <string.h>

static int unhex(unsigned char *out, size_t capacity, const char *hex)
{
    int n = 0; unsigned int value;
    while (hex[0] && hex[1]) {
        if ((size_t)n >= capacity) return -1;
        if (sscanf(hex, "%2x", &value) != 1) return -1;
        out[n++] = (unsigned char)value;
        hex += 2;
    }
    return n;
}

static void print_hex(const unsigned char *p, size_t n)
{
    for (size_t i = 0; i < n; ++i) printf("%02x", p[i]);
    putchar('\n');
}

int main(int argc, char **argv)
{
    static const unsigned char key[32] = {
        0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,
        16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31 };
    static const unsigned char nonce[24] = {
        32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,
        48,49,50,51,52,53,54,55 };
    static const unsigned char aad[] = "zlink udp cross-backend";
    static const unsigned char plain[] = "OpenSSL and sodium must share exact wire bytes";
    unsigned char buffer[160];
    unsigned long long length = 0;
    if (argc < 3 || sodium_init() != 0) return 64;
    const int xchacha = strcmp(argv[2], "xchacha") == 0;
    if (strcmp(argv[1], "encrypt") == 0) {
        int rc = xchacha
            ? crypto_aead_xchacha20poly1305_ietf_encrypt(buffer, &length, plain, sizeof plain - 1, aad, sizeof aad - 1, NULL, nonce, key)
            : crypto_aead_chacha20poly1305_ietf_encrypt(buffer, &length, plain, sizeof plain - 1, aad, sizeof aad - 1, NULL, nonce, key);
        if (rc != 0) return 1;
        print_hex(buffer, (size_t)length);
        return 0;
    }
    if (strcmp(argv[1], "decrypt") == 0 && argc == 4) {
        int n = unhex(buffer, sizeof buffer, argv[3]);
        if (n < 0) return 2;
        int rc = xchacha
            ? crypto_aead_xchacha20poly1305_ietf_decrypt(buffer, &length, NULL, buffer, (unsigned)n, aad, sizeof aad - 1, nonce, key)
            : crypto_aead_chacha20poly1305_ietf_decrypt(buffer, &length, NULL, buffer, (unsigned)n, aad, sizeof aad - 1, nonce, key);
        if (rc != 0) return 3;
        print_hex(buffer, (size_t)length);
        return 0;
    }
    return 64;
}
