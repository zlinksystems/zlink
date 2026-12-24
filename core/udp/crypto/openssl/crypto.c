/* SPDX-License-Identifier: MPL-2.0 */
#include <sodium.h>

#include <limits.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#ifdef _WIN32
#include <windows.h>
#else
#include <pthread.h>
#endif
#ifdef __APPLE__
#include <dlfcn.h>
#endif

static uint32_t zlink_load32_le(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) |
           ((uint32_t)p[3] << 24);
}

static void zlink_store32_le(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

static uint32_t rotate_left(uint32_t v, unsigned int n)
{
    return (v << n) | (v >> (32U - n));
}

#define QR(a, b, c, d)                    \
    do {                                  \
        a += b; d ^= a; d = rotate_left(d, 16); \
        c += d; b ^= c; b = rotate_left(b, 12); \
        a += b; d ^= a; d = rotate_left(d, 8);  \
        c += d; b ^= c; b = rotate_left(b, 7);  \
    } while (0)

static void hchacha20(uint8_t out[32], const uint8_t key[32], const uint8_t nonce[16],
                      const uint8_t *constant)
{
    static const uint8_t sigma[16] = "expand 32-byte k";
    if (!constant) constant = sigma;
    uint32_t x[16];
    unsigned int i;

    for (i = 0; i != 4; ++i) x[i] = zlink_load32_le(constant + 4U * i);
    for (i = 0; i != 8; ++i) x[4U + i] = zlink_load32_le(key + 4U * i);
    for (i = 0; i != 4; ++i) x[12U + i] = zlink_load32_le(nonce + 4U * i);
    for (i = 0; i != 10; ++i) {
        QR(x[0], x[4], x[8], x[12]);
        QR(x[1], x[5], x[9], x[13]);
        QR(x[2], x[6], x[10], x[14]);
        QR(x[3], x[7], x[11], x[15]);
        QR(x[0], x[5], x[10], x[15]);
        QR(x[1], x[6], x[11], x[12]);
        QR(x[2], x[7], x[8], x[13]);
        QR(x[3], x[4], x[9], x[14]);
    }
    zlink_store32_le(out + 0, x[0]);
    zlink_store32_le(out + 4, x[1]);
    zlink_store32_le(out + 8, x[2]);
    zlink_store32_le(out + 12, x[3]);
    zlink_store32_le(out + 16, x[12]);
    zlink_store32_le(out + 20, x[13]);
    zlink_store32_le(out + 24, x[14]);
    zlink_store32_le(out + 28, x[15]);
    OPENSSL_cleanse(x, sizeof x);
}
#undef QR

int crypto_core_hchacha20(unsigned char *out, const unsigned char *in,
                          const unsigned char *key, const unsigned char *constant)
{
    if (!out || !in || !key) return -1;
    hchacha20(out, key, in, constant);
    return 0;
}

int sodium_init(void)
{
    return 0;
}

void sodium_memzero(void *p, size_t n)
{
    OPENSSL_cleanse(p, n);
}

void randombytes_buf(void *p, size_t n)
{
    uint8_t *out = (uint8_t *)p;
    while (n != 0) {
        const int chunk = n > INT_MAX ? INT_MAX : (int)n;
        if (RAND_bytes(out, chunk) != 1) abort();
        out += (size_t)chunk;
        n -= (size_t)chunk;
    }
}

int crypto_verify_16(const unsigned char *x, const unsigned char *y)
{
    return CRYPTO_memcmp(x, y, 16) == 0 ? 0 : -1;
}
int crypto_verify_32(const unsigned char *x, const unsigned char *y)
{
    return CRYPTO_memcmp(x, y, 32) == 0 ? 0 : -1;
}
int crypto_verify_64(const unsigned char *x, const unsigned char *y)
{
    return CRYPTO_memcmp(x, y, 64) == 0 ? 0 : -1;
}

static int update_chunks(EVP_CIPHER_CTX *ctx, uint8_t *out,
                         const uint8_t *in, unsigned long long len,
                         int aad, unsigned long long *written)
{
    unsigned long long offset = 0;
    *written = 0;
    while (offset < len) {
        const int chunk = len - offset > INT_MAX ? INT_MAX : (int)(len - offset);
        int n = 0;
        const int ok = aad
            ? EVP_CipherUpdate(ctx, NULL, &n, in + offset, chunk)
            : EVP_CipherUpdate(ctx, out + offset, &n, in + offset, chunk);
        if (ok != 1) return -1;
        *written += (unsigned int)n;
        offset += (unsigned int)chunk;
    }
    return 0;
}

/* A thread that used a cipher runs destroy_cipher_ctx when it ends, which may be after the
 * application unloads this library. The library therefore stays loaded until the process ends.
 * ELF libraries are linked with -z nodelete: a dlopen here would wait for the loader lock, which
 * is held while a library constructor runs. Elsewhere creating the key keeps the library loaded. */
#ifdef _WIN32
static DWORD cipher_ctx_key = FLS_OUT_OF_INDEXES;
static INIT_ONCE cipher_ctx_key_once = INIT_ONCE_STATIC_INIT;

static VOID NTAPI destroy_cipher_ctx(PVOID value)
{
    EVP_CIPHER_CTX_free((EVP_CIPHER_CTX *)value);
}

static BOOL CALLBACK create_cipher_ctx_key(PINIT_ONCE once, PVOID param, PVOID *context)
{
    (void)once;
    (void)param;
    (void)context;
    HMODULE library;
    if (!GetModuleHandleExW(GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS | GET_MODULE_HANDLE_EX_FLAG_PIN,
                            (LPCWSTR)&cipher_ctx_key, &library))
        abort();
    cipher_ctx_key = FlsAlloc(destroy_cipher_ctx);
    if (cipher_ctx_key == FLS_OUT_OF_INDEXES) abort();
    return TRUE;
}

static EVP_CIPHER_CTX *thread_cipher_ctx(void)
{
    EVP_CIPHER_CTX *ctx;
    InitOnceExecuteOnce(&cipher_ctx_key_once, create_cipher_ctx_key, NULL, NULL);
    ctx = (EVP_CIPHER_CTX *)FlsGetValue(cipher_ctx_key);
    if (!ctx) {
        ctx = EVP_CIPHER_CTX_new();
        if (!ctx || !FlsSetValue(cipher_ctx_key, ctx)) {
            EVP_CIPHER_CTX_free(ctx);
            return NULL;
        }
    }
    return ctx;
}
#else
static pthread_key_t cipher_ctx_key;
static pthread_once_t cipher_ctx_key_once = PTHREAD_ONCE_INIT;

static void destroy_cipher_ctx(void *value)
{
    EVP_CIPHER_CTX_free((EVP_CIPHER_CTX *)value);
}

static void create_cipher_ctx_key(void)
{
#ifdef __APPLE__
    /* The handle is never closed. RTLD_NODELETE would have no effect together with RTLD_NOLOAD. */
    Dl_info library;
    if (dladdr(&cipher_ctx_key, &library) != 0)
        (void)dlopen(library.dli_fname, RTLD_NOW | RTLD_LOCAL | RTLD_NOLOAD);
#endif
    if (pthread_key_create(&cipher_ctx_key, destroy_cipher_ctx) != 0) abort();
}

static EVP_CIPHER_CTX *thread_cipher_ctx(void)
{
    EVP_CIPHER_CTX *ctx;
    pthread_once(&cipher_ctx_key_once, create_cipher_ctx_key);
    ctx = (EVP_CIPHER_CTX *)pthread_getspecific(cipher_ctx_key);
    if (!ctx) {
        ctx = EVP_CIPHER_CTX_new();
        if (!ctx || pthread_setspecific(cipher_ctx_key, ctx) != 0) {
            EVP_CIPHER_CTX_free(ctx);
            return NULL;
        }
    }
    return ctx;
}
#endif

static int aead_encrypt(unsigned char *c, unsigned long long *clen_p,
                        const unsigned char *m, unsigned long long mlen,
                        const unsigned char *ad, unsigned long long adlen,
                        const unsigned char *npub, const unsigned char *key,
                        int xchacha)
{
    EVP_CIPHER_CTX *ctx = NULL;
    uint8_t subkey[32], nonce[12] = {0};
    const uint8_t *use_key = key;
    const EVP_CIPHER *cipher = EVP_chacha20_poly1305();
    unsigned long long out_len = 0;
    int final_len = 0;
    unsigned long long ignored = 0;
    int result = -1;
    static const uint8_t empty = 0;

    if (clen_p) *clen_p = 0;
    if (mlen > ULLONG_MAX - 16 || (mlen && !m) || (adlen && !ad) || !c || !npub || !key)
        return -1;
    if (xchacha) {
        hchacha20(subkey, key, npub, NULL);
        memcpy(nonce + 4, npub + 16, 8);
        use_key = subkey;
    } else {
        memcpy(nonce, npub, 12);
    }
    ctx = thread_cipher_ctx();
    if (!ctx || EVP_EncryptInit_ex(ctx, cipher, NULL, NULL, NULL) != 1 ||
        EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_AEAD_SET_IVLEN, sizeof nonce, NULL) != 1 ||
        EVP_EncryptInit_ex(ctx, NULL, NULL, use_key, nonce) != 1 ||
        update_chunks(ctx, NULL, ad ? ad : &empty, adlen, 1, &ignored) != 0 ||
        update_chunks(ctx, c, m ? m : &empty, mlen, 0, &out_len) != 0 ||
        EVP_EncryptFinal_ex(ctx, c + out_len, &final_len) != 1 ||
        EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_AEAD_GET_TAG, 16, c + out_len + final_len) != 1)
        goto done;
    if (clen_p) *clen_p = (unsigned long long)out_len + (unsigned long long)final_len + 16;
    result = 0;
done:
    OPENSSL_cleanse(subkey, sizeof subkey);
    OPENSSL_cleanse(nonce, sizeof nonce);
    return result;
}

static int aead_decrypt(unsigned char *m, unsigned long long *mlen_p,
                        const unsigned char *c, unsigned long long clen,
                        const unsigned char *ad, unsigned long long adlen,
                        const unsigned char *npub, const unsigned char *key,
                        int xchacha)
{
    EVP_CIPHER_CTX *ctx = NULL;
    uint8_t subkey[32], nonce[12] = {0};
    const uint8_t *use_key = key;
    const uint64_t mlen = clen >= 16 ? clen - 16 : 0;
    const EVP_CIPHER *cipher = EVP_chacha20_poly1305();
    uint8_t *plaintext = m;
    int allocated_plaintext = 0;
    unsigned long long out_len = 0;
    int final_len = 0, auth_failed = 0;
    unsigned long long ignored = 0;
    int result = -1;
    static const uint8_t empty = 0;

    if (mlen_p) *mlen_p = 0;
    if (clen < 16 || !c || (adlen && !ad) || !npub || !key)
        return -1;
    if (mlen != 0 && mlen > SIZE_MAX) return -1;
    if (!m && mlen != 0) {
        plaintext = (uint8_t *)malloc((size_t)mlen);
        if (!plaintext) return -1;
        allocated_plaintext = 1;
    }
    if (!plaintext) plaintext = (uint8_t *)&empty;
    if (xchacha) {
        hchacha20(subkey, key, npub, NULL);
        memcpy(nonce + 4, npub + 16, 8);
        use_key = subkey;
    } else {
        memcpy(nonce, npub, 12);
    }
    ctx = thread_cipher_ctx();
    if (!ctx || EVP_DecryptInit_ex(ctx, cipher, NULL, NULL, NULL) != 1 ||
        EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_AEAD_SET_IVLEN, sizeof nonce, NULL) != 1 ||
        EVP_DecryptInit_ex(ctx, NULL, NULL, use_key, nonce) != 1 ||
        update_chunks(ctx, NULL, ad ? ad : &empty, adlen, 1, &ignored) != 0 ||
        update_chunks(ctx, plaintext, c, mlen, 0, &out_len) != 0 ||
        EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_AEAD_SET_TAG, 16, (void *)(c + mlen)) != 1)
        goto done;
    if (EVP_DecryptFinal_ex(ctx, plaintext ? plaintext + out_len : (uint8_t *)&empty, &final_len) != 1) {
        auth_failed = 1;
        goto done;
    }
    if (mlen_p) *mlen_p = (unsigned long long)out_len + (unsigned long long)final_len;

    result = 0;
done:
    if (auth_failed && m && mlen != 0) OPENSSL_cleanse(m, (size_t)mlen);
    if (allocated_plaintext) {
        OPENSSL_cleanse(plaintext, (size_t)mlen);
        free(plaintext);
    }
    OPENSSL_cleanse(subkey, sizeof subkey);
    OPENSSL_cleanse(nonce, sizeof nonce);
    return result;
}

int crypto_aead_chacha20poly1305_ietf_encrypt(unsigned char *c,
    unsigned long long *clen_p, const unsigned char *m, unsigned long long mlen,
    const unsigned char *ad, unsigned long long adlen, const unsigned char *nsec,
    const unsigned char *npub, const unsigned char *k)
{
    (void)nsec;
    return aead_encrypt(c, clen_p, m, mlen, ad, adlen, npub, k, 0);
}

int crypto_aead_chacha20poly1305_ietf_decrypt(unsigned char *m,
    unsigned long long *mlen_p, unsigned char *nsec, const unsigned char *c,
    unsigned long long clen, const unsigned char *ad, unsigned long long adlen,
    const unsigned char *npub, const unsigned char *k)
{
    (void)nsec;
    return aead_decrypt(m, mlen_p, c, clen, ad, adlen, npub, k, 0);
}

int crypto_aead_xchacha20poly1305_ietf_encrypt(unsigned char *c,
    unsigned long long *clen_p, const unsigned char *m, unsigned long long mlen,
    const unsigned char *ad, unsigned long long adlen, const unsigned char *nsec,
    const unsigned char *npub, const unsigned char *k)
{
    (void)nsec;
    return aead_encrypt(c, clen_p, m, mlen, ad, adlen, npub, k, 1);
}

int crypto_aead_xchacha20poly1305_ietf_decrypt(unsigned char *m,
    unsigned long long *mlen_p, unsigned char *nsec, const unsigned char *c,
    unsigned long long clen, const unsigned char *ad, unsigned long long adlen,
    const unsigned char *npub, const unsigned char *k)
{
    (void)nsec;
    return aead_decrypt(m, mlen_p, c, clen, ad, adlen, npub, k, 1);
}
