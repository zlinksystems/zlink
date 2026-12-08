/* SPDX-License-Identifier: MPL-2.0 */
#include <sodium.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #x); return 1; } } while (0)

static size_t unhex(unsigned char *out, const char *hex)
{
    size_t n = 0;
    while (hex[0] && hex[1]) {
        unsigned int b;
        if (sscanf(hex, "%2x", &b) != 1) return 0;
        out[n++] = (unsigned char)b;
        hex += 2;
    }
    return n;
}

static int check_ietf_vector(void)
{
    static const char key_hex[] = "808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f";
    static const char nonce_hex[] = "070000004041424344454647";
    static const char aad_hex[] = "50515253c0c1c2c3c4c5c6c7";
    static const char msg_hex[] =
        "4c616469657320616e642047656e746c656d656e206f662074686520636c6173"
        "73206f66202739393a204966204920636f756c64206f6666657220796f75206f"
        "6e6c79206f6e652074697020666f7220746865206675747572652c2073756e73"
        "637265656e20776f756c642062652069742e";
    static const char ct_hex[] =
        "d31a8d34648e60db7b86afbc53ef7ec2a4aded51296e08fea9e2b5a736ee62d6"
        "3dbea45e8ca9671282fafb69da92728b1a71de0a9e060b2905d6a5b67ecd3b36"
        "92ddbd7f2d778b8c9803aee328091b58fab324e4fad675945585808b4831d7bc"
        "3ff4def08e4b7a9de576d26586cec64b6116"
        "1ae10b594f09e26a7e902ecbd0600691";
    unsigned char key[32], nonce[12], aad[12], msg[128], expected[144], c[160], out[160];
    unsigned long long clen = 0, mlen = 99;
    const size_t msglen = unhex(msg, msg_hex), ctlen = unhex(expected, ct_hex);
    CHECK(unhex(key, key_hex) == sizeof key);
    CHECK(unhex(nonce, nonce_hex) == sizeof nonce);
    CHECK(unhex(aad, aad_hex) == sizeof aad);
    CHECK(msglen == 114 && ctlen == msglen + 16);
    CHECK(crypto_aead_chacha20poly1305_ietf_encrypt(c, &clen, msg, msglen, aad, sizeof aad, NULL, nonce, key) == 0);
    CHECK(clen == ctlen && memcmp(c, expected, ctlen) == 0);
    memset(out, 0xa5, sizeof out);
    CHECK(crypto_aead_chacha20poly1305_ietf_decrypt(out, &mlen, NULL, c, clen, aad, sizeof aad, nonce, key) == 0);
    CHECK(mlen == msglen && memcmp(out, msg, msglen) == 0);
    mlen = 0;
    CHECK(crypto_aead_chacha20poly1305_ietf_decrypt(NULL, &mlen, NULL, c, clen, aad, sizeof aad, nonce, key) == 0);
    CHECK(mlen == msglen);
    return 0;
}

static int check_hchacha_vector(void)
{
    unsigned char key[32], nonce[16], out[32];
    CHECK(unhex(key, "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f") == 32);
    CHECK(unhex(nonce, "000000090000004a0000000031415927") == 16);
    CHECK(crypto_core_hchacha20(out, nonce, key, NULL) == 0);
    {
        unsigned char want[32];
        CHECK(unhex(want, "82413b4227b27bfed30e42508a877d73a0f9e4d58a74a853c12ec41326d3ecdc") == 32);
        CHECK(memcmp(out, want, sizeof out) == 0);
    }
    return 0;
}

static int check_xchacha_vector(void)
{
    static const char msg_hex[] =
        "4c616469657320616e642047656e746c656d656e206f662074686520636c6173"
        "73206f66202739393a204966204920636f756c64206f6666657220796f75206f"
        "6e6c79206f6e652074697020666f7220746865206675747572652c2073756e73"
        "637265656e20776f756c642062652069742e";
    static const char expected_hex[] =
        "bd6d179d3e83d43b9576579493c0e939572a1700252bfaccbed2902c21396cbb"
        "731c7f1b0b4aa6440bf3a82f4eda7e39ae64c6708c54c216cb96b72e1213b452"
        "2f8c9ba40db5d945b11b69b982c1bb9e3f3fac2bc369488f76b2383565d3fff9"
        "21f9664c97637da9768812f615c68b13b52e"
        "c0875924c1c7987947deafd8780acf49";
    unsigned char key[32], nonce[24], aad[12], msg[128], expected[160], c[160], out[160];
    unsigned long long clen = 0, mlen = 0;
    const size_t msglen = unhex(msg, msg_hex), ctlen = unhex(expected, expected_hex);
    CHECK(unhex(key, "808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f") == 32);
    CHECK(unhex(nonce, "404142434445464748494a4b4c4d4e4f5051525354555657") == 24);
    CHECK(unhex(aad, "50515253c0c1c2c3c4c5c6c7") == 12);
    CHECK(msglen == 114 && ctlen == msglen + 16);
    CHECK(crypto_aead_xchacha20poly1305_ietf_encrypt(c, &clen, msg, msglen, aad, sizeof aad, NULL, nonce, key) == 0);
    CHECK(clen == ctlen && memcmp(c, expected, ctlen) == 0);
    CHECK(crypto_aead_xchacha20poly1305_ietf_decrypt(out, &mlen, NULL, c, clen, aad, sizeof aad, nonce, key) == 0);
    CHECK(mlen == msglen && memcmp(out, msg, msglen) == 0);
    return 0;
}

typedef int (*decrypt_fn)(unsigned char *, unsigned long long *, unsigned char *, const unsigned char *,
                          unsigned long long, const unsigned char *, unsigned long long,
                          const unsigned char *, const unsigned char *);

static int reject_tamper(decrypt_fn dec, const unsigned char *cipher, size_t clen,
                         const unsigned char *aad, size_t aadlen,
                         const unsigned char *nonce, size_t noncelen, const unsigned char *key)
{
    unsigned char bad[160], bad_aad[32], bad_nonce[24], out[160];
    unsigned long long mlen;
    size_t i;
    for (i = 0; i != 2; ++i) {
        memcpy(bad, cipher, clen); bad[i ? clen - 1 : 0] ^= 1;
        if (i) CHECK(crypto_verify_16(cipher + clen - 16, bad + clen - 16) == -1);
        memset(out, 0x77, sizeof out); mlen = 777;
        CHECK(dec(out, &mlen, NULL, bad, clen, aad, aadlen, nonce, key) == -1);
        CHECK(mlen == 0);
        for (size_t j = 0; j != clen - 16; ++j) CHECK(out[j] == 0);
    }
    memcpy(bad_aad, aad, aadlen); bad_aad[0] ^= 1;
    memset(out, 0x77, sizeof out); mlen = 777;
    CHECK(dec(out, &mlen, NULL, cipher, clen, bad_aad, aadlen, nonce, key) == -1 && mlen == 0);
    for (size_t j = 0; j != clen - 16; ++j) CHECK(out[j] == 0);
    memcpy(bad_nonce, nonce, noncelen); bad_nonce[0] ^= 1;
    memset(out, 0x77, sizeof out); mlen = 777;
    CHECK(dec(out, &mlen, NULL, cipher, clen, aad, aadlen, bad_nonce, key) == -1 && mlen == 0);
    for (size_t j = 0; j != clen - 16; ++j) CHECK(out[j] == 0);
    for (size_t n = 0; n < 16; ++n) {
        memset(out, 0x77, sizeof out); mlen = 777;
        CHECK(dec(out, &mlen, NULL, cipher, n, aad, aadlen, nonce, key) == -1 && mlen == 0);
        CHECK(out[0] == 0x77);
    }
    return 0;
}

static int check_tamper_and_inplace(void)
{
    unsigned char key[32], nonce[24], aad[12], msg[64], c[96], inplace[96];
    unsigned long long clen = 0, mlen = 0;
    const size_t msglen = unhex(msg, "74657374206d657373616765207061796c6f6164");
    CHECK(unhex(key, "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f") == 32);
    CHECK(unhex(nonce, "000102030405060708090a0b0c0d0e0f1011121314151617") == 24);
    CHECK(unhex(aad, "ffeeddccbbaa998877665544") == 12);
    CHECK(crypto_aead_chacha20poly1305_ietf_encrypt(c, &clen, msg, msglen, aad, sizeof aad, NULL, nonce, key) == 0);
    CHECK(reject_tamper(crypto_aead_chacha20poly1305_ietf_decrypt, c, (size_t)clen, aad, sizeof aad, nonce, 12, key) == 0);
    memcpy(inplace, msg, msglen);
    CHECK(crypto_aead_chacha20poly1305_ietf_encrypt(inplace, &clen, inplace, msglen, aad, sizeof aad, NULL, nonce, key) == 0);
    CHECK(clen == msglen + 16 && memcmp(inplace, c, (size_t)clen) == 0);
    CHECK(crypto_aead_chacha20poly1305_ietf_decrypt(inplace, &mlen, NULL, inplace, clen, aad, sizeof aad, nonce, key) == 0);
    CHECK(mlen == msglen && memcmp(inplace, msg, msglen) == 0);
    memcpy(inplace, msg, msglen);
    CHECK(crypto_aead_chacha20poly1305_ietf_encrypt(inplace, &clen, inplace, msglen, aad, sizeof aad, NULL, nonce, key) == 0);
    inplace[clen - 1] ^= 1; mlen = 777;
    CHECK(crypto_aead_chacha20poly1305_ietf_decrypt(inplace, &mlen, NULL, inplace, clen, aad, sizeof aad, nonce, key) == -1);
    CHECK(mlen == 0);
    for (size_t i = 0; i != msglen; ++i) CHECK(inplace[i] == 0);
    CHECK(crypto_aead_xchacha20poly1305_ietf_encrypt(c, &clen, msg, msglen, aad, sizeof aad, NULL, nonce, key) == 0);
    CHECK(reject_tamper(crypto_aead_xchacha20poly1305_ietf_decrypt, c, (size_t)clen, aad, sizeof aad, nonce, 24, key) == 0);
    memcpy(inplace, msg, msglen);
    CHECK(crypto_aead_xchacha20poly1305_ietf_encrypt(inplace, &clen, inplace, msglen, aad, sizeof aad, NULL, nonce, key) == 0);
    CHECK(crypto_aead_xchacha20poly1305_ietf_decrypt(inplace, &mlen, NULL, inplace, clen, aad, sizeof aad, nonce, key) == 0);
    CHECK(mlen == msglen && memcmp(inplace, msg, msglen) == 0);
    memcpy(inplace, msg, msglen);
    CHECK(crypto_aead_xchacha20poly1305_ietf_encrypt(inplace, &clen, inplace, msglen, aad, sizeof aad, NULL, nonce, key) == 0);
    inplace[clen - 1] ^= 1; mlen = 777;
    CHECK(crypto_aead_xchacha20poly1305_ietf_decrypt(inplace, &mlen, NULL, inplace, clen, aad, sizeof aad, nonce, key) == -1);
    CHECK(mlen == 0);
    for (size_t i = 0; i != msglen; ++i) CHECK(inplace[i] == 0);
    CHECK(crypto_aead_chacha20poly1305_ietf_encrypt(c, &clen, NULL, 0, aad, sizeof aad, NULL, nonce, key) == 0);
    CHECK(clen == 16);
    CHECK(crypto_aead_chacha20poly1305_ietf_decrypt(NULL, &mlen, NULL, c, clen, aad, sizeof aad, nonce, key) == 0);
    CHECK(mlen == 0);
    CHECK(crypto_aead_xchacha20poly1305_ietf_encrypt(c, &clen, NULL, 0, aad, sizeof aad, NULL, nonce, key) == 0);
    CHECK(clen == 16);
    CHECK(crypto_aead_xchacha20poly1305_ietf_decrypt(NULL, &mlen, NULL, c, clen, aad, sizeof aad, nonce, key) == 0);
    CHECK(mlen == 0);
    return 0;
}

int main(void)
{
    unsigned char a[64], b[64];
    CHECK(sodium_init() == 0);
    CHECK(check_ietf_vector() == 0);
    CHECK(check_hchacha_vector() == 0);
    CHECK(check_xchacha_vector() == 0);
    CHECK(check_tamper_and_inplace() == 0);
    memset(a, 3, sizeof a); memcpy(b, a, sizeof a);
    CHECK(crypto_verify_16(a, b) == 0 && crypto_verify_32(a, b) == 0 && crypto_verify_64(a, b) == 0);
    b[12] ^= 1;
    CHECK(crypto_verify_16(a, b) == -1 && crypto_verify_32(a, b) == -1 && crypto_verify_64(a, b) == -1);
    puts("all crypto tests passed");
    return 0;
}
