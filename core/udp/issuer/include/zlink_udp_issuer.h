/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_UDP_ISSUER_H
#define ZLINK_UDP_ISSUER_H

#include <stddef.h>
#include <stdint.h>

#if defined(_WIN32) && defined(ZLINK_UDP_ISSUER_SHARED)
#  if defined(ZLINK_UDP_ISSUER_BUILD)
#    define ZLINK_UDP_ISSUER_API __declspec(dllexport)
#  else
#    define ZLINK_UDP_ISSUER_API __declspec(dllimport)
#  endif
#elif defined(__GNUC__) || defined(__clang__)
#  define ZLINK_UDP_ISSUER_API __attribute__((visibility("default")))
#else
#  define ZLINK_UDP_ISSUER_API
#endif

#ifdef __cplusplus
extern "C" {
#endif

#define ZLINK_UDP_ISSUER_ABI_VERSION 1
#define ZLINK_UDP_CONNECT_TOKEN_BYTES 2048
#define ZLINK_UDP_TOKEN_KEY_BYTES 32
#define ZLINK_UDP_TOKEN_USER_DATA_MAX_BYTES 256
#define ZLINK_UDP_TOKEN_SERVERS_MAX 1
/* Fixed maximum token lifetime (docs 02-udp-transport.md:101,112). */
#define ZLINK_UDP_TOKEN_LIFETIME_MAX_SECONDS 60

enum zlink_udp_issue_result_code {
    ZLINK_UDP_ISSUE_OK = 0,
    ZLINK_UDP_ISSUE_INVALID_ARGUMENT = -1,
    ZLINK_UDP_ISSUE_BAD_ADDRESS = -2,
    ZLINK_UDP_ISSUE_KEY_LENGTH = -3,
    ZLINK_UDP_ISSUE_USER_DATA_TOO_LARGE = -4,
    ZLINK_UDP_ISSUE_BUFFER_TOO_SMALL = -5,
    ZLINK_UDP_ISSUE_INTERNAL = -6
};
typedef int32_t zlink_udp_issue_result;

ZLINK_UDP_ISSUER_API uint32_t zlink_udp_issuer_abi_version(void);

/*
 * Supply exactly one numeric IPv4:port or [IPv6]:port Spot address, a
 * 32-byte key. Lifetimes from 1 through 60 seconds are valid; zero and
 * larger lifetimes return INVALID_ARGUMENT. user_data may be NULL when
 * user_data_len is zero. The token pads user_data to 256 bytes with zeros.
 * Keep token_out and token_len separate from each other and from the inputs.
 *
 * Success and BUFFER_TOO_SMALL set *token_len to 2048. Other failures set
 * *token_len to zero when token_len is non-NULL. BUFFER_TOO_SMALL leaves a
 * non-NULL token_out unchanged. Other failures clear min(token_capacity,
 * 2048) bytes when token_out is non-NULL.
 *
 * The connect timeout of 10 seconds is fixed in ABI v1.
 * The function clears its local key and padded user data copies. The
 * caller must clear its own key buffer immediately after the call. The
 * function emits no logs, including logs containing key or user_data.
 */
ZLINK_UDP_ISSUER_API zlink_udp_issue_result zlink_udp_issue_connect_token(
    uint64_t protocol_id, uint64_t client_id,
    const char *const *spot_addresses, size_t spot_address_count,
    const uint8_t *user_data, size_t user_data_len,
    uint32_t lifetime_seconds, const uint8_t *key, size_t key_len,
    uint8_t *token_out, size_t token_capacity, size_t *token_len);

typedef struct zlink_udp_token_claims {
    uint64_t client_id;
    uint64_t create_timestamp;
    uint64_t expire_timestamp;
    char spot_address[256];
    uint8_t user_data[ZLINK_UDP_TOKEN_USER_DATA_MAX_BYTES];
} zlink_udp_token_claims;

#define ZLINK_UDP_OPEN_OK 0
#define ZLINK_UDP_OPEN_INVALID_ARGUMENT (-1)
#define ZLINK_UDP_OPEN_INVALID_TOKEN (-2)
#define ZLINK_UDP_OPEN_KEY_LENGTH (-3)
#define ZLINK_UDP_OPEN_INTERNAL (-4)

/*
 * Open a 2048-byte token using a 32-byte key. The function is stateless
 * and does not consume the token. The caller applies time and reuse
 * policy. Timestamps are in seconds. The public creation timestamp
 * create_timestamp is NOT authenticated: informational only; do not use
 * it for security decisions. expire_timestamp is authenticated by the seal.
 *
 * The Spot address is a NUL-terminated host:port from the sealed data.
 * Netcode returns 256 bytes of zero-padded user data without a length.
 * Keep out_claims separate from both inputs. If non-NULL, out_claims
 * is cleared on entry and remains zero on failure.
 *
 * The function clears its local key copy. The caller must clear its own
 * key buffer immediately after the call.
 */
ZLINK_UDP_ISSUER_API int32_t zlink_udp_open_connect_token(
    uint64_t protocol_id, const uint8_t *token, size_t token_len,
    const uint8_t *key, size_t key_len, zlink_udp_token_claims *out_claims);

#ifdef ZLINK_UDP_TEST_HOOKS
/* Observes the local key after cleanup in the most recent call on this thread. */
unsigned zlink_udp_issuer_test_erased_key_sum(void);
/* Fails token generation after the key copy while enabled on this thread. */
void zlink_udp_issuer_test_fail_after_key_copy(int enable);
unsigned zlink_udp_open_test_erased_key_sum(void);
#endif

#ifdef __cplusplus
}
#endif

#endif
