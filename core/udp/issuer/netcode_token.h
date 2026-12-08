/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_UDP_ISSUER_NETCODE_TOKEN_H
#define ZLINK_UDP_ISSUER_NETCODE_TOKEN_H

#include "netcode.h"

/* Match the token types in the bundled netcode.c. Its token functions
 * have external linkage, but netcode.h omits these declarations. */
#define NETCODE_VERSION_INFO_BYTES 13
#define NETCODE_CONNECT_TOKEN_NONCE_BYTES 24
#define NETCODE_CONNECT_TOKEN_PRIVATE_BYTES 1024

struct netcode_connect_token_t {
    uint8_t version_info[NETCODE_VERSION_INFO_BYTES];
    uint64_t protocol_id;
    uint64_t create_timestamp;
    uint64_t expire_timestamp;
    uint8_t nonce[NETCODE_CONNECT_TOKEN_NONCE_BYTES];
    uint8_t private_data[NETCODE_CONNECT_TOKEN_PRIVATE_BYTES];
    int timeout_seconds;
    int num_server_addresses;
    struct netcode_address_t server_addresses[NETCODE_MAX_SERVERS_PER_CONNECT];
    uint8_t client_to_server_key[NETCODE_KEY_BYTES];
    uint8_t server_to_client_key[NETCODE_KEY_BYTES];
};

struct netcode_connect_token_private_t {
    uint64_t client_id;
    int timeout_seconds;
    int num_server_addresses;
    struct netcode_address_t server_addresses[NETCODE_MAX_SERVERS_PER_CONNECT];
    uint8_t client_to_server_key[NETCODE_KEY_BYTES];
    uint8_t server_to_client_key[NETCODE_KEY_BYTES];
    uint8_t user_data[NETCODE_USER_DATA_BYTES];
};

int netcode_read_connect_token(uint8_t *buffer, int buffer_length,
                               struct netcode_connect_token_t *connect_token);
int netcode_decrypt_connect_token_private(uint8_t *buffer, int buffer_length,
                                          uint8_t *version_info, uint64_t protocol_id,
                                          uint64_t expire_timestamp, uint8_t *nonce, uint8_t *key);
int netcode_read_connect_token_private(uint8_t *buffer, int buffer_length,
                                       struct netcode_connect_token_private_t *connect_token);

#endif
