/* SPDX-License-Identifier: MPL-2.0 */
#include "netcode_token.h"
#include "secure_zero.h"

#if defined(_WIN32)
__declspec(dllexport)
#elif defined(__GNUC__)
__attribute__((visibility("default")))
#endif
int read_fixture_user_data(uint8_t *bytes, uint8_t *key, uint8_t *user_data)
{
    struct netcode_connect_token_t token;
    struct netcode_connect_token_private_t claims;
    const int read_ok =
        zlink_token_read_connect_token(bytes, NETCODE_CONNECT_TOKEN_BYTES, &token) == NETCODE_OK &&
        zlink_token_decrypt_connect_token_private(token.private_data, sizeof token.private_data,
            token.version_info, token.protocol_id, token.expire_timestamp, token.nonce, key) == NETCODE_OK &&
        zlink_token_read_connect_token_private(token.private_data, sizeof token.private_data, &claims) == NETCODE_OK;
    if (read_ok)
        memcpy(user_data, claims.user_data, sizeof claims.user_data);
    zlink_udp_secure_zero(&claims, sizeof claims);
    zlink_udp_secure_zero(&token, sizeof token);
    return read_ok;
}
