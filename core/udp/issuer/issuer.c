/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink_udp_issuer.h"
#include "netcode_token.h"
#include "secure_zero.h"
#include "sodium.h"

_Static_assert(ZLINK_UDP_CONNECT_TOKEN_BYTES == NETCODE_CONNECT_TOKEN_BYTES,
               "netcode token size must match issuer ABI");
_Static_assert(ZLINK_UDP_TOKEN_KEY_BYTES == NETCODE_KEY_BYTES,
               "netcode key size must match issuer ABI");
_Static_assert(ZLINK_UDP_TOKEN_USER_DATA_MAX_BYTES == NETCODE_USER_DATA_BYTES,
               "netcode user data size must match issuer ABI");
_Static_assert(sizeof(((zlink_udp_token_claims *)0)->spot_address) ==
                   NETCODE_MAX_ADDRESS_STRING_LENGTH,
               "netcode address size must match issuer ABI");

#ifdef ZLINK_UDP_TEST_HOOKS
static _Thread_local unsigned erased_key_sum;
static _Thread_local int fail_after_key_copy;
static _Thread_local unsigned open_erased_key_sum;

static unsigned key_byte_sum(const volatile uint8_t *key)
{
    unsigned sum = 0;
    for (size_t i = 0; i < ZLINK_UDP_TOKEN_KEY_BYTES; ++i)
        sum += key[i];
    return sum;
}

unsigned zlink_udp_issuer_test_erased_key_sum(void)
{
    return erased_key_sum;
}

void zlink_udp_issuer_test_fail_after_key_copy(int enable)
{
    fail_after_key_copy = enable;
}

unsigned zlink_udp_open_test_erased_key_sum(void)
{
    return open_erased_key_sum;
}
#endif

uint32_t zlink_udp_issuer_abi_version(void)
{
    return ZLINK_UDP_ISSUER_ABI_VERSION;
}

static int valid_spot_address(const char *address,
                              struct netcode_address_t *parsed_address)
{
    const size_t length = strlen(address);
    const char *port;
    if (length >= NETCODE_MAX_ADDRESS_STRING_LENGTH || length == 0)
        return 0;

    if (address[0] == '[') {
        const char *close = strchr(address + 1, ']');
        if (!close || close[1] != ':' || close == address + 1)
            return 0;
        port = close + 2;
    } else {
        const char *colon = strchr(address, ':');
        if (!colon || colon == address || strchr(colon + 1, ':'))
            return 0;
        port = colon + 1;
    }

    if (*port == '\0')
        return 0;
    unsigned port_value = 0;
    for (const char *digit = port; *digit; ++digit) {
        if (*digit < '0' || *digit > '9')
            return 0;
        const unsigned value = (unsigned) (*digit - '0');
        if (port_value > (UINT16_MAX - value) / 10u)
            return 0;
        port_value = port_value * 10u + value;
    }
    if (port_value == 0 || netcode_parse_address(address, parsed_address) != NETCODE_OK ||
        parsed_address->port != port_value)
        return 0;
    return address[0] == '[' ? parsed_address->type == NETCODE_ADDRESS_IPV6
                             : parsed_address->type == NETCODE_ADDRESS_IPV4;
}

zlink_udp_issue_result zlink_udp_issue_connect_token(
    uint64_t protocol_id, uint64_t client_id,
    const char *const *spot_addresses, size_t spot_address_count,
    const uint8_t *user_data, size_t user_data_len,
    uint32_t lifetime_seconds, const uint8_t *key, size_t key_len,
    uint8_t *token_out, size_t token_capacity, size_t *token_len)
{
    uint8_t local_key[ZLINK_UDP_TOKEN_KEY_BYTES] = {0};
    size_t length = 0;
    zlink_udp_issue_result result = ZLINK_UDP_ISSUE_INVALID_ARGUMENT;

    if (!spot_addresses || spot_address_count != ZLINK_UDP_TOKEN_SERVERS_MAX ||
        !spot_addresses[0] || (!user_data && user_data_len != 0) ||
        !key || !token_out || !token_len || lifetime_seconds == 0 ||
        lifetime_seconds > ZLINK_UDP_TOKEN_LIFETIME_MAX_SECONDS)
        goto done;

    if (token_capacity < ZLINK_UDP_CONNECT_TOKEN_BYTES) {
        length = ZLINK_UDP_CONNECT_TOKEN_BYTES;
        result = ZLINK_UDP_ISSUE_BUFFER_TOO_SMALL;
        goto done;
    }
    if (key_len != ZLINK_UDP_TOKEN_KEY_BYTES) {
        result = ZLINK_UDP_ISSUE_KEY_LENGTH;
        goto done;
    }
    if (user_data_len > ZLINK_UDP_TOKEN_USER_DATA_MAX_BYTES) {
        result = ZLINK_UDP_ISSUE_USER_DATA_TOO_LARGE;
        goto done;
    }

    const char *address = spot_addresses[0];
    struct netcode_address_t parsed_address;
    if (!valid_spot_address(address, &parsed_address)) {
        result = ZLINK_UDP_ISSUE_BAD_ADDRESS;
        goto done;
    }

    result = ZLINK_UDP_ISSUE_INTERNAL;
    if (sodium_init() < 0)
        goto done;

    uint8_t padded_user_data[ZLINK_UDP_TOKEN_USER_DATA_MAX_BYTES] = {0};
    if (user_data_len != 0)
        memcpy(padded_user_data, user_data, user_data_len);
    memcpy(local_key, key, sizeof local_key);
#ifdef ZLINK_UDP_TEST_HOOKS
    if (fail_after_key_copy) {
        /* Simulate a generator that modifies the output before it fails. */
        token_out[0] = 0xff;
    } else
#endif
    if (netcode_generate_connect_token(1, &address, &address, (int)lifetime_seconds,
                                       10, client_id, protocol_id, local_key,
                                       padded_user_data, token_out) == NETCODE_OK) {
        length = ZLINK_UDP_CONNECT_TOKEN_BYTES;
        result = ZLINK_UDP_ISSUE_OK;
    }
    zlink_udp_secure_zero(padded_user_data, sizeof padded_user_data);

done:
    zlink_udp_secure_zero(local_key, sizeof local_key);
#ifdef ZLINK_UDP_TEST_HOOKS
    erased_key_sum = key_byte_sum(local_key);
#endif
    if (token_len)
        *token_len = length;
    if (result != ZLINK_UDP_ISSUE_OK &&
        result != ZLINK_UDP_ISSUE_BUFFER_TOO_SMALL && token_out) {
        const size_t clear_bytes = token_capacity < ZLINK_UDP_CONNECT_TOKEN_BYTES
                                       ? token_capacity : ZLINK_UDP_CONNECT_TOKEN_BYTES;
        memset(token_out, 0, clear_bytes);
    }
    return result;
}

int32_t zlink_udp_open_connect_token(
    uint64_t protocol_id, const uint8_t *token, size_t token_len,
    const uint8_t *key, size_t key_len, zlink_udp_token_claims *out_claims)
{
    if (!out_claims)
        return ZLINK_UDP_OPEN_INVALID_ARGUMENT;
    memset(out_claims, 0, sizeof *out_claims);
    if (!token || !key)
        return ZLINK_UDP_OPEN_INVALID_ARGUMENT;
    if (key_len != ZLINK_UDP_TOKEN_KEY_BYTES)
        return ZLINK_UDP_OPEN_KEY_LENGTH;
    if (token_len != ZLINK_UDP_CONNECT_TOKEN_BYTES)
        return ZLINK_UDP_OPEN_INVALID_TOKEN;
    if (sodium_init() < 0)
        return ZLINK_UDP_OPEN_INTERNAL;

    uint8_t local_token[ZLINK_UDP_CONNECT_TOKEN_BYTES];
    uint8_t local_key[ZLINK_UDP_TOKEN_KEY_BYTES];
    struct netcode_connect_token_t public_token;
    struct netcode_connect_token_private_t private_token;
    memcpy(local_token, token, sizeof local_token);
    memcpy(local_key, key, sizeof local_key);

    int32_t result = ZLINK_UDP_OPEN_INVALID_TOKEN;
    if (netcode_read_connect_token(local_token, sizeof local_token, &public_token) != NETCODE_OK ||
        public_token.protocol_id != protocol_id ||
        public_token.num_server_addresses != ZLINK_UDP_TOKEN_SERVERS_MAX ||
        netcode_decrypt_connect_token_private(public_token.private_data,
                                             sizeof public_token.private_data,
                                             public_token.version_info, protocol_id,
                                             public_token.expire_timestamp, public_token.nonce,
                                             local_key) != NETCODE_OK ||
        netcode_read_connect_token_private(public_token.private_data,
                                          sizeof public_token.private_data,
                                          &private_token) != NETCODE_OK ||
        private_token.num_server_addresses != ZLINK_UDP_TOKEN_SERVERS_MAX ||
        private_token.server_addresses[0].port == 0)
        goto done;

    out_claims->client_id = private_token.client_id;
    out_claims->create_timestamp = public_token.create_timestamp;
    out_claims->expire_timestamp = public_token.expire_timestamp;
    netcode_address_to_string(&private_token.server_addresses[0], out_claims->spot_address);
    memcpy(out_claims->user_data, private_token.user_data, sizeof out_claims->user_data);
    result = ZLINK_UDP_OPEN_OK;

done:
    zlink_udp_secure_zero(local_key, sizeof local_key);
#ifdef ZLINK_UDP_TEST_HOOKS
    open_erased_key_sum = key_byte_sum(local_key);
#endif
    zlink_udp_secure_zero(local_token, sizeof local_token);
    zlink_udp_secure_zero(&public_token, sizeof public_token);
    zlink_udp_secure_zero(&private_token, sizeof private_token);
    return result;
}
