/* SPDX-License-Identifier: MPL-2.0 */
#include <sodium.h>
#include <string.h>

int sodium_init(void) { return 0; }
void sodium_memzero(void *p, size_t n) { memset(p, 0, n); }
void randombytes_buf(void *p, size_t n) { memset(p, 0x5a, n); }
int crypto_verify_16(const unsigned char *x, const unsigned char *y) { return memcmp(x, y, 16) ? -1 : 0; }
int crypto_verify_32(const unsigned char *x, const unsigned char *y) { return memcmp(x, y, 32) ? -1 : 0; }
int crypto_verify_64(const unsigned char *x, const unsigned char *y) { return memcmp(x, y, 64) ? -1 : 0; }

int crypto_aead_chacha20poly1305_ietf_encrypt(unsigned char *c, unsigned long long *clen,
    const unsigned char *m, unsigned long long mlen, const unsigned char *ad, unsigned long long adlen,
    const unsigned char *nsec, const unsigned char *nonce, const unsigned char *key)
{ (void)ad; (void)adlen; (void)nsec; (void)nonce; (void)key; if (mlen) memmove(c, m, (size_t)mlen); memset(c + mlen, 0, 16); *clen = mlen + 16; return 0; }
int crypto_aead_chacha20poly1305_ietf_decrypt(unsigned char *m, unsigned long long *mlen,
    unsigned char *nsec, const unsigned char *c, unsigned long long clen, const unsigned char *ad,
    unsigned long long adlen, const unsigned char *nonce, const unsigned char *key)
{ (void)nsec; (void)ad; (void)adlen; (void)nonce; (void)key; if (clen < 16) { *mlen = 0; return -1; } *mlen = clen - 16; if (m && *mlen) memmove(m, c, (size_t)*mlen); return 0; }
int crypto_aead_xchacha20poly1305_ietf_encrypt(unsigned char *c, unsigned long long *clen,
    const unsigned char *m, unsigned long long mlen, const unsigned char *ad, unsigned long long adlen,
    const unsigned char *nsec, const unsigned char *nonce, const unsigned char *key)
{ return crypto_aead_chacha20poly1305_ietf_encrypt(c, clen, m, mlen, ad, adlen, nsec, nonce, key); }
int crypto_aead_xchacha20poly1305_ietf_decrypt(unsigned char *m, unsigned long long *mlen,
    unsigned char *nsec, const unsigned char *c, unsigned long long clen, const unsigned char *ad,
    unsigned long long adlen, const unsigned char *nonce, const unsigned char *key)
{ return crypto_aead_chacha20poly1305_ietf_decrypt(m, mlen, nsec, c, clen, ad, adlen, nonce, key); }
