/* SPDX-License-Identifier: MPL-2.0 */
#include "netcode.c"

#if defined(_WIN32)
__declspec(dllexport)
#endif
int read_fixture_user_data(uint8_t *bytes, uint8_t *key, uint8_t *user_data)
{
    struct netcode_connect_token_t token;
    struct netcode_connect_token_private_t claims;
    if (netcode_init() != NETCODE_OK)
        return 0;
    const int read_ok =
        netcode_read_connect_token(bytes, NETCODE_CONNECT_TOKEN_BYTES, &token) == NETCODE_OK &&
        netcode_decrypt_connect_token_private(token.private_data, sizeof token.private_data,
            token.version_info, token.protocol_id, token.expire_timestamp, token.nonce, key) == NETCODE_OK &&
        netcode_read_connect_token_private(token.private_data, sizeof token.private_data, &claims) == NETCODE_OK;
    if (read_ok)
        memcpy(user_data, claims.user_data, sizeof claims.user_data);
    sodium_memzero(&claims, sizeof claims);
    sodium_memzero(&token, sizeof token);
    netcode_term();
    return read_ok;
}
