/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_TOKEN_CRYPTO_H
#define ZLINK_TOKEN_CRYPTO_H

#include <stddef.h>

void zlink_token_random(void *p, size_t n);
int zlink_token_encrypt(unsigned char *c, unsigned long long *clen_p,
                        const unsigned char *m, unsigned long long mlen,
                        const unsigned char *ad, unsigned long long adlen,
                        const unsigned char *nsec, const unsigned char *npub, const unsigned char *key);
int zlink_token_decrypt(unsigned char *m, unsigned long long *mlen_p,
                        unsigned char *nsec, const unsigned char *c, unsigned long long clen,
                        const unsigned char *ad, unsigned long long adlen,
                        const unsigned char *npub, const unsigned char *key);

#endif
