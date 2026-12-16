/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink_udp_issuer.h"
#include "netcode_token.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

_Static_assert(_Generic(zlink_udp_issue_connect_token(0, 0, NULL, 0, NULL, 0,
                            0, NULL, 0, NULL, 0, NULL), int32_t: 1, default: 0),
               "issuer result must be int32_t");
_Static_assert(ZLINK_UDP_ISSUE_OK == 0 && ZLINK_UDP_ISSUE_INVALID_ARGUMENT == -1 &&
               ZLINK_UDP_ISSUE_BAD_ADDRESS == -2 && ZLINK_UDP_ISSUE_KEY_LENGTH == -3 &&
               ZLINK_UDP_ISSUE_USER_DATA_TOO_LARGE == -4 &&
               ZLINK_UDP_ISSUE_BUFFER_TOO_SMALL == -5 && ZLINK_UDP_ISSUE_INTERNAL == -6,
               "issuer error values are part of the ABI");
_Static_assert(_Generic(zlink_udp_open_connect_token(0, NULL, 0, NULL, 0, NULL),
                        int32_t: 1, default: 0), "open result must be int32_t");
_Static_assert(ZLINK_UDP_OPEN_OK == 0 && ZLINK_UDP_OPEN_INVALID_ARGUMENT == -1 &&
               ZLINK_UDP_OPEN_INVALID_TOKEN == -2 && ZLINK_UDP_OPEN_KEY_LENGTH == -3 &&
               ZLINK_UDP_OPEN_INTERNAL == -4, "open error values are part of the ABI");

_Static_assert(ZLINK_UDP_TOKEN_LIFETIME_MAX_SECONDS == 60,
               "issuer maximum lifetime is part of the ABI");

static int key_erasure_failed;

static void check(int condition, const char *name, const char *assertion)
{
    if (!condition) {
        fprintf(stderr, "FAIL %s: %s\n", name, assertion);
        exit(EXIT_FAILURE);
    }
}

struct issue_args {
    const char *const *addresses;
    size_t count;
    const uint8_t *data;
    size_t data_len;
    uint32_t lifetime;
    const uint8_t *key;
    size_t key_len;
    uint8_t *out;
    size_t capacity;
    size_t *len;
};

static void run(const char *name, struct issue_args args, zlink_udp_issue_result expected)
{
    uint8_t original_key[ZLINK_UDP_TOKEN_KEY_BYTES];
    if (args.key)
        memcpy(original_key, args.key, sizeof original_key);
    if (args.out)
        memset(args.out, 0xa5, args.capacity + 1);
    if (args.len)
        *args.len = SIZE_MAX;

    zlink_udp_issue_result result = zlink_udp_issue_connect_token(
        UINT64_C(0x11223344556677), UINT64_C(0x1020304050607080),
        args.addresses, args.count, args.data, args.data_len, args.lifetime,
        args.key, args.key_len, args.out, args.capacity, args.len);

    check(result == expected, name, "result");
    if (args.key)
        check(memcmp(original_key, args.key, sizeof original_key) == 0, name, "caller key");
    if (args.len) {
        size_t expected_len = (expected == ZLINK_UDP_ISSUE_OK ||
                               expected == ZLINK_UDP_ISSUE_BUFFER_TOO_SMALL)
                                  ? ZLINK_UDP_CONNECT_TOKEN_BYTES : 0;
        check(*args.len == expected_len, name, "reported length");
    }
    if (args.out) {
        check(args.out[args.capacity] == 0xa5, name, "guard byte after capacity");
        if (expected == ZLINK_UDP_ISSUE_OK) {
            check(memcmp(args.out, "NETCODE", 7) == 0, name, "netcode token prefix");
            for (size_t i = ZLINK_UDP_CONNECT_TOKEN_BYTES; i < args.capacity; ++i)
                check(args.out[i] == 0xa5, name, "unused output capacity on success");
        } else if (expected == ZLINK_UDP_ISSUE_BUFFER_TOO_SMALL) {
            for (size_t i = 0; i < args.capacity; ++i)
                check(args.out[i] == 0xa5, name, "buffer-too-small leaves output unchanged");
        } else {
            for (size_t i = 0; i < args.capacity; ++i)
                check(args.out[i] == (i < ZLINK_UDP_CONNECT_TOKEN_BYTES ? 0 : 0xa5),
                      name, "failure buffer contents");
        }
    }
    if (zlink_udp_issuer_test_erased_key_sum() != 0) {
        fprintf(stderr, "FAIL %s: erased local key byte sum\n", name);
        key_erasure_failed = 1;
        return;
    }
    printf("PASS %s\n", name);
}

static void expect_open_failure(const char *name, uint64_t protocol,
                                const uint8_t *token, size_t token_len,
                                const uint8_t *key, size_t key_len, int32_t expected)
{
    zlink_udp_token_claims claims;
    memset(&claims, 0xa5, sizeof claims);
    check(zlink_udp_open_connect_token(protocol, token, token_len, key, key_len, &claims)
              == expected, name, "result");
    const unsigned char *bytes = (const unsigned char *)&claims;
    for (size_t i = 0; i < sizeof claims; ++i)
        check(bytes[i] == 0, name, "zeroed output");
    check(zlink_udp_open_test_erased_key_sum() == 0, name, "erased local key byte sum");
}

static void test_open(void)
{
    const uint64_t protocol = UINT64_C(0x11223344556677);
    const uint64_t client = UINT64_C(0x1020304050607080);
    const uint32_t lifetime = 30;
    const char *spot_addresses[] = {
        "127.0.0.1:4000",
        "[::1]:4000",
        "[2001:db8::1]:65535"
    };
    uint8_t key[ZLINK_UDP_TOKEN_KEY_BYTES + 1];
    uint8_t wrong_key[ZLINK_UDP_TOKEN_KEY_BYTES];
    uint8_t data[ZLINK_UDP_TOKEN_USER_DATA_MAX_BYTES];
    uint8_t token[ZLINK_UDP_CONNECT_TOKEN_BYTES + 1];
    uint8_t original[ZLINK_UDP_CONNECT_TOKEN_BYTES];
    size_t token_len;
    zlink_udp_token_claims claims;
    memset(key, 0x8c, sizeof key);
    memset(wrong_key, 0x34, sizeof wrong_key);
    for (size_t i = 0; i < sizeof data; ++i)
        data[i] = (uint8_t)(0x80 | (i & 0x7f));

    const size_t data_lengths[] = {0, sizeof data, sizeof data};
    for (size_t i = 0; i < sizeof data_lengths / sizeof data_lengths[0]; ++i) {
        const char *address = spot_addresses[i];
        const size_t data_len = data_lengths[i];
        const uint64_t before = (uint64_t)time(NULL);
        check(zlink_udp_issue_connect_token(protocol, client, &address, 1, data, data_len,
                                           lifetime, key, ZLINK_UDP_TOKEN_KEY_BYTES,
                                           token, sizeof token, &token_len) == ZLINK_UDP_ISSUE_OK,
              "open round trip", "issue");
        const uint64_t after = (uint64_t)time(NULL);
        memcpy(original, token, sizeof original);
        for (int open = 0; open < 2; ++open) {
            memset(&claims, 0xa5, sizeof claims);
            check(zlink_udp_open_connect_token(protocol, token, token_len, key,
                                               ZLINK_UDP_TOKEN_KEY_BYTES, &claims)
                      == ZLINK_UDP_OPEN_OK, "open round trip", "open without consuming token");
            check(claims.client_id == client, "open round trip", "client id");
            check(claims.create_timestamp >= before && claims.create_timestamp <= after,
                  "open round trip", "creation timestamp");
            check(claims.expire_timestamp == claims.create_timestamp + lifetime,
                  "open round trip", "expiry timestamp");
            check(strcmp(claims.spot_address, address) == 0, "open round trip", "Spot address");
            uint8_t expected[sizeof data] = {0};
            memcpy(expected, data, data_len);
            check(memcmp(claims.user_data, expected, sizeof expected) == 0,
                  "open round trip", "user data");
            check(zlink_udp_open_test_erased_key_sum() == 0, "open round trip", "erased key");
            check(memcmp(original, token, sizeof original) == 0, "open round trip", "caller token");
        }
    }

#define OPEN_FAILURE(name, proto, buf, len, secret, secret_len, code) \
    expect_open_failure(name, proto, buf, len, secret, secret_len, ZLINK_UDP_OPEN_##code)
    OPEN_FAILURE("wrong key", protocol, token, token_len, wrong_key, 32, INVALID_TOKEN);
    OPEN_FAILURE("wrong protocol", protocol + 1, token, token_len, key, 32, INVALID_TOKEN);
    OPEN_FAILURE("open key length 31", protocol, token, token_len, key, 31, KEY_LENGTH);
    OPEN_FAILURE("open key length 33", protocol, token, token_len, key, 33, KEY_LENGTH);
    OPEN_FAILURE("open token length 2047", protocol, token, 2047, key, 32, INVALID_TOKEN);
    OPEN_FAILURE("open token length 2049", protocol, token, 2049, key, 32, INVALID_TOKEN);
    OPEN_FAILURE("NULL token", protocol, NULL, token_len, key, 32, INVALID_ARGUMENT);
    OPEN_FAILURE("NULL open key", protocol, token, token_len, NULL, 32, INVALID_ARGUMENT);
    check(zlink_udp_open_connect_token(protocol, token, token_len, key, 32, NULL)
              == ZLINK_UDP_OPEN_INVALID_ARGUMENT, "NULL claims", "result");
    check(zlink_udp_open_test_erased_key_sum() == 0, "NULL claims", "erased key");

    /* The version occupies 13 bytes. Expiry follows protocol and creation time. */
    const size_t expiry_offset = sizeof "NETCODE 1.02" + 2 * sizeof(uint64_t);
    const size_t sealed_offset = expiry_offset + sizeof(uint64_t) + 24;
    const size_t create_offset = sizeof "NETCODE 1.02" + sizeof(uint64_t);
    zlink_udp_token_claims untampered_claims;
    check(zlink_udp_open_connect_token(protocol, token, token_len, key, 32,
                                       &untampered_claims) == ZLINK_UDP_OPEN_OK,
          "tampered public creation", "baseline open");
    token[create_offset] ^= 0x01;
    check(zlink_udp_open_connect_token(protocol, token, token_len, key, 32, &claims) ==
              ZLINK_UDP_OPEN_OK, "tampered public creation", "open succeeds");
    check(claims.create_timestamp != untampered_claims.create_timestamp,
          "tampered public creation", "creation timestamp changes");
    claims.create_timestamp = untampered_claims.create_timestamp;
    check(memcmp(&claims, &untampered_claims, sizeof claims) == 0,
          "tampered public creation", "other claims remain unchanged");
    token[create_offset] ^= 0x01;
    token[expiry_offset] ^= 0x80;
    OPEN_FAILURE("tampered public expiry", protocol, token, token_len, key, 32, INVALID_TOKEN);
    token[expiry_offset] ^= 0x80;
    token[sealed_offset] ^= 1;
    OPEN_FAILURE("tampered seal", protocol, token, token_len, key, 32, INVALID_TOKEN);
    token[sealed_offset] ^= 1;
    token[0] ^= 1;
    OPEN_FAILURE("invalid token version", protocol, token, token_len, key, 32, INVALID_TOKEN);

    const char *addresses[] = {spot_addresses[0], spot_addresses[1]};
    check(zlink_token_generate_connect_token(2, addresses, addresses, (int)lifetime, 10,
                                         client, protocol, key, data, token) == NETCODE_OK,
          "two addresses", "netcode generated token");
    OPEN_FAILURE("two addresses", protocol, token, token_len, key, 32, INVALID_TOKEN);
    /* The unsealed address count follows 1024 sealed bytes and a 4-byte timeout. */
    token[sealed_offset + 1024 + sizeof(uint32_t)] = 1;
    OPEN_FAILURE("two sealed addresses", protocol, token, token_len, key, 32, INVALID_TOKEN);
#undef OPEN_FAILURE
    for (size_t i = 0; i < sizeof key; ++i)
        check(key[i] == 0x8c, "open", "caller key");
}

int main(void)
{
    const char *const ipv4[] = {"127.0.0.1:40100"};
    const char *const ipv6[] = {"[::1]:40100"};
    const char *const null_addr[] = {NULL};
    const char *const empty[] = {""};
    const char *const bad[] = {"not-an-address:40100"};
    const char *const no_port[] = {"127.0.0.1"};
    const char *const zero_port[] = {"127.0.0.1:0"};
    const char *const bad_port[] = {"[::1]:65536"};
    const char *const address_cases[][1] = {
        {"[127.0.0.1]:4000"}, {"127.0.0.1"}, {"127.0.0.1:0"},
        {"127.0.0.1:65536"}, {"127.0.0.1:4x"}, {" 127.0.0.1:4000"},
        {"127.0.0.1:4000 "}, {"127.0.0.1:4000:extra"}, {"::1:4000"},
        {"127.0.0.1:4000"}, {"[::1]:4000"}, {"[2001:db8::1]:65535"}
    };
    const zlink_udp_issue_result address_results[] = {
        ZLINK_UDP_ISSUE_BAD_ADDRESS, ZLINK_UDP_ISSUE_BAD_ADDRESS,
        ZLINK_UDP_ISSUE_BAD_ADDRESS, ZLINK_UDP_ISSUE_BAD_ADDRESS,
        ZLINK_UDP_ISSUE_BAD_ADDRESS, ZLINK_UDP_ISSUE_BAD_ADDRESS,
        ZLINK_UDP_ISSUE_BAD_ADDRESS, ZLINK_UDP_ISSUE_BAD_ADDRESS,
        ZLINK_UDP_ISSUE_BAD_ADDRESS, ZLINK_UDP_ISSUE_OK,
        ZLINK_UDP_ISSUE_OK, ZLINK_UDP_ISSUE_OK
    };
    uint8_t data[ZLINK_UDP_TOKEN_USER_DATA_MAX_BYTES + 1];
    uint8_t key[ZLINK_UDP_TOKEN_KEY_BYTES + 1];
    uint8_t token[ZLINK_UDP_CONNECT_TOKEN_BYTES + 2];
    size_t length;
    memset(data, 0x6b, sizeof data);
    memset(key, 0x8c, sizeof key);

    const struct issue_args valid = {
        ipv4, 1, data, ZLINK_UDP_TOKEN_USER_DATA_MAX_BYTES, 30, key,
        ZLINK_UDP_TOKEN_KEY_BYTES, token, ZLINK_UDP_CONNECT_TOKEN_BYTES, &length
    };
    check(zlink_udp_issuer_abi_version() == 1, "version", "ABI v1");

    for (size_t i = 0; i < sizeof address_results / sizeof address_results[0]; ++i) {
        char name[48];
        snprintf(name, sizeof name, "address format case %zu", i);
        struct issue_args args = valid;
        args.addresses = address_cases[i];
        run(name, args, address_results[i]);
    }

#define CASE(name, field, value, code) do { \
    struct issue_args args = valid; \
    args.field = value; \
    run(name, args, ZLINK_UDP_ISSUE_##code); \
} while (0)
    run("IPv4, user data 256, capacity 2048", valid, ZLINK_UDP_ISSUE_OK);
    CASE("IPv6", addresses, ipv6, OK);
    CASE("user data length 0", data_len, 0, OK);
    CASE("capacity greater than 2048 on success", capacity, sizeof token - 1, OK);
    CASE("NULL addresses", addresses, NULL, INVALID_ARGUMENT);
    CASE("NULL address entry", addresses, null_addr, INVALID_ARGUMENT);
    struct issue_args empty_data = valid;
    empty_data.data = NULL;
    empty_data.data_len = 0;
    run("NULL user data with length 0", empty_data, ZLINK_UDP_ISSUE_OK);
    CASE("NULL user data with nonzero length", data, NULL, INVALID_ARGUMENT);
    CASE("NULL key", key, NULL, INVALID_ARGUMENT);
    CASE("NULL output", out, NULL, INVALID_ARGUMENT);
    CASE("NULL output length", len, NULL, INVALID_ARGUMENT);
    CASE("count 0", count, 0, INVALID_ARGUMENT);
    CASE("count 2", count, 2, INVALID_ARGUMENT);
    CASE("count 32", count, 32, INVALID_ARGUMENT);
    CASE("empty address", addresses, empty, BAD_ADDRESS);
    CASE("invalid address", addresses, bad, BAD_ADDRESS);
    CASE("missing port", addresses, no_port, BAD_ADDRESS);
    CASE("zero port", addresses, zero_port, BAD_ADDRESS);
    CASE("invalid port", addresses, bad_port, BAD_ADDRESS);
    CASE("key length 31", key_len, 31, KEY_LENGTH);
    CASE("key length 33", key_len, 33, KEY_LENGTH);
    CASE("user data length 257", data_len, 257, USER_DATA_TOO_LARGE);
    CASE("lifetime 0", lifetime, 0, INVALID_ARGUMENT);
    CASE("lifetime 1", lifetime, 1, OK);
    CASE("lifetime 60", lifetime, 60, OK);
    CASE("lifetime 61", lifetime, 61, INVALID_ARGUMENT);
    CASE("lifetime UINT32_MAX", lifetime, UINT32_MAX, INVALID_ARGUMENT);
    CASE("capacity 2047", capacity, 2047, BUFFER_TOO_SMALL);
    CASE("capacity 0", capacity, 0, BUFFER_TOO_SMALL);
    zlink_udp_issuer_test_fail_after_key_copy(1);
    CASE("injected failure after copying the key", capacity, sizeof token - 1, INTERNAL);
    zlink_udp_issuer_test_fail_after_key_copy(0);
#undef CASE
    test_open();
    return key_erasure_failed ? EXIT_FAILURE : EXIT_SUCCESS;
}
