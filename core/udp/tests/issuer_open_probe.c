/* SPDX-License-Identifier: MPL-2.0 */
/* "issue" prints a connect token as hex; "open <hex>" prints the opened claims.
 * run_cross.py issues with one crypto backend and opens with both. */
#include "zlink_udp_issuer.h"
#include <stdio.h>
#include <string.h>

static const uint8_t key[ZLINK_UDP_TOKEN_KEY_BYTES] = {
    0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
    16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31 };
#define PROTOCOL_ID 0x5a4c4e4b55445001ull

int main(int argc, char **argv)
{
    static uint8_t token[ZLINK_UDP_CONNECT_TOKEN_BYTES];
    if (argc == 2 && strcmp(argv[1], "issue") == 0) {
        const char *spots[1] = { "203.0.113.7:40000" };
        uint8_t user_data[40];
        size_t token_len = 0;
        for (size_t i = 0; i < sizeof user_data; ++i) user_data[i] = (uint8_t)(i * 7 + 1);
        if (zlink_udp_issue_connect_token(PROTOCOL_ID, 424242, spots, 1, user_data, sizeof user_data,
                ZLINK_UDP_TOKEN_LIFETIME_MAX_SECONDS, key, sizeof key, token, sizeof token, &token_len) != ZLINK_UDP_ISSUE_OK
            || token_len != sizeof token)
            return 2;
        for (size_t i = 0; i < token_len; ++i) printf("%02x", token[i]);
        putchar(0x0a);
        return 0;
    }
    if (argc == 3 && strcmp(argv[1], "open") == 0 && strlen(argv[2]) == 2 * sizeof token) {
        zlink_udp_token_claims claims;
        for (size_t i = 0; i < sizeof token; ++i) {
            unsigned int value;
            if (sscanf(argv[2] + 2 * i, "%2x", &value) != 1) return 3;
            token[i] = (uint8_t)value;
        }
        if (zlink_udp_open_connect_token(PROTOCOL_ID, token, sizeof token, key, sizeof key, &claims)
            != ZLINK_UDP_OPEN_OK)
            return 4;
        printf("client_id=%llu create=%llu expire=%llu spot=%s user_data=",
            (unsigned long long)claims.client_id, (unsigned long long)claims.create_timestamp,
            (unsigned long long)claims.expire_timestamp, claims.spot_address);
        for (size_t i = 0; i < sizeof claims.user_data; ++i) printf("%02x", claims.user_data[i]);
        putchar(0x0a);
        return 0;
    }
    return 1;
}
