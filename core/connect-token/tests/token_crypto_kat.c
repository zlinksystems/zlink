/* SPDX-License-Identifier: MPL-2.0 */
/*
 * Known-answer test for the XChaCha20-Poly1305 AEAD in token_crypto.c.
 * Vector: draft-irtf-cfrg-xchacha-03, Appendix A.3.1 (AEAD_XChaCha20_Poly1305).
 */
#include "token_crypto.h"

#include <stdio.h>
#include <string.h>

static const unsigned char kat_pt[] =
    "Ladies and Gentlemen of the class of '99: If I could offer you only one tip "
    "for the future, sunscreen would be it.";
#define KAT_PT_LEN (sizeof kat_pt - 1)

static const unsigned char kat_ct[114] = {
    0xbd, 0x6d, 0x17, 0x9d, 0x3e, 0x83, 0xd4, 0x3b, 0x95, 0x76, 0x57, 0x94,
    0x93, 0xc0, 0xe9, 0x39, 0x57, 0x2a, 0x17, 0x00, 0x25, 0x2b, 0xfa, 0xcc,
    0xbe, 0xd2, 0x90, 0x2c, 0x21, 0x39, 0x6c, 0xbb, 0x73, 0x1c, 0x7f, 0x1b,
    0x0b, 0x4a, 0xa6, 0x44, 0x0b, 0xf3, 0xa8, 0x2f, 0x4e, 0xda, 0x7e, 0x39,
    0xae, 0x64, 0xc6, 0x70, 0x8c, 0x54, 0xc2, 0x16, 0xcb, 0x96, 0xb7, 0x2e,
    0x12, 0x13, 0xb4, 0x52, 0x2f, 0x8c, 0x9b, 0xa4, 0x0d, 0xb5, 0xd9, 0x45,
    0xb1, 0x1b, 0x69, 0xb9, 0x82, 0xc1, 0xbb, 0x9e, 0x3f, 0x3f, 0xac, 0x2b,
    0xc3, 0x69, 0x48, 0x8f, 0x76, 0xb2, 0x38, 0x35, 0x65, 0xd3, 0xff, 0xf9,
    0x21, 0xf9, 0x66, 0x4c, 0x97, 0x63, 0x7d, 0xa9, 0x76, 0x88, 0x12, 0xf6,
    0x15, 0xc6, 0x8b, 0x13, 0xb5, 0x2e,
};
static const unsigned char kat_tag[16] = {
    0xc0, 0x87, 0x59, 0x24, 0xc1, 0xc7, 0x98, 0x79, 0x47, 0xde, 0xaf, 0xd8,
    0x78, 0x0a, 0xcf, 0x49,
};
static const unsigned char kat_ad[12] = {
    0x50, 0x51, 0x52, 0x53, 0xc0, 0xc1, 0xc2, 0xc3, 0xc4, 0xc5, 0xc6, 0xc7,
};

static int failures;

#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            fprintf(stderr, "%s:%d: check failed: %s\n", __FILE__, __LINE__, #cond); \
            ++failures;                                                      \
        }                                                                    \
    } while (0)

int main(void)
{
    unsigned char key[32], iv[24], c[KAT_PT_LEN + 16], m[KAT_PT_LEN];
    unsigned long long clen = 0, mlen = 0;
    unsigned int i;

    for (i = 0; i != sizeof key; ++i) key[i] = (unsigned char)(0x80U + i);
    for (i = 0; i != sizeof iv; ++i) iv[i] = (unsigned char)(0x40U + i);
    CHECK(KAT_PT_LEN == sizeof kat_ct);

    CHECK(zlink_token_encrypt(c, &clen, kat_pt, KAT_PT_LEN, kat_ad, sizeof kat_ad,
                              NULL, iv, key) == 0);
    CHECK(clen == sizeof c);
    CHECK(memcmp(c, kat_ct, sizeof kat_ct) == 0);
    CHECK(memcmp(c + sizeof kat_ct, kat_tag, sizeof kat_tag) == 0);

    /* Repeat on the reused thread-local context; the result must not change. */
    memset(c, 0, sizeof c);
    CHECK(zlink_token_encrypt(c, &clen, kat_pt, KAT_PT_LEN, kat_ad, sizeof kat_ad,
                              NULL, iv, key) == 0);
    CHECK(memcmp(c, kat_ct, sizeof kat_ct) == 0);
    CHECK(memcmp(c + sizeof kat_ct, kat_tag, sizeof kat_tag) == 0);

    memcpy(c, kat_ct, sizeof kat_ct);
    memcpy(c + sizeof kat_ct, kat_tag, sizeof kat_tag);
    CHECK(zlink_token_decrypt(m, &mlen, NULL, c, sizeof c, kat_ad, sizeof kat_ad,
                              iv, key) == 0);
    CHECK(mlen == KAT_PT_LEN);
    CHECK(memcmp(m, kat_pt, KAT_PT_LEN) == 0);

    c[sizeof c - 1] ^= 0x01U; /* tag tamper */
    CHECK(zlink_token_decrypt(m, &mlen, NULL, c, sizeof c, kat_ad, sizeof kat_ad,
                              iv, key) != 0);
    c[sizeof c - 1] ^= 0x01U;
    c[0] ^= 0x01U; /* ciphertext tamper */
    CHECK(zlink_token_decrypt(m, &mlen, NULL, c, sizeof c, kat_ad, sizeof kat_ad,
                              iv, key) != 0);
    c[0] ^= 0x01U;
    CHECK(zlink_token_decrypt(m, &mlen, NULL, c, sizeof c, kat_ad, sizeof kat_ad - 1,
                              iv, key) != 0); /* AAD mismatch */
    CHECK(zlink_token_decrypt(m, &mlen, NULL, c, sizeof c, kat_ad, sizeof kat_ad,
                              iv, key) == 0); /* context still usable after failures */

    if (failures != 0) return 1;
    puts("xchacha20poly1305 known-answer: ok");
    return 0;
}
