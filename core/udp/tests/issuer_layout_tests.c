/* SPDX-License-Identifier: MPL-2.0 */

/* Give the issuer's copied tags private names before the upstream definitions
 * enter this translation unit. */
#define netcode_connect_token_t zlink_copy_connect_token_t
#define netcode_connect_token_private_t zlink_copy_connect_token_private_t
#define netcode_read_connect_token zlink_copy_read_connect_token
#define netcode_decrypt_connect_token_private zlink_copy_decrypt_connect_token_private
#define netcode_read_connect_token_private zlink_copy_read_connect_token_private
#include "netcode_token.h"
#undef netcode_connect_token_t
#undef netcode_connect_token_private_t
#undef netcode_read_connect_token
#undef netcode_decrypt_connect_token_private
#undef netcode_read_connect_token_private

/* Keep both definitions in one translation unit so these checks compare the
 * issuer copy directly with the bundled netcode source. */
#include "netcode.c"

#define CHECK_FIELD(copy_type, original_type, field)                         \
    _Static_assert(offsetof(struct copy_type, field) ==                       \
                       offsetof(struct original_type, field),                \
                   #field " offset differs");                               \
    _Static_assert(sizeof(((struct copy_type *) 0)->field) ==                 \
                       sizeof(((struct original_type *) 0)->field),           \
                   #field " size differs")

_Static_assert(sizeof(struct zlink_copy_connect_token_t) ==
                   sizeof(struct netcode_connect_token_t),
               "connect token size differs");
CHECK_FIELD(zlink_copy_connect_token_t, netcode_connect_token_t, version_info);
CHECK_FIELD(zlink_copy_connect_token_t, netcode_connect_token_t, protocol_id);
CHECK_FIELD(zlink_copy_connect_token_t, netcode_connect_token_t, create_timestamp);
CHECK_FIELD(zlink_copy_connect_token_t, netcode_connect_token_t, expire_timestamp);
CHECK_FIELD(zlink_copy_connect_token_t, netcode_connect_token_t, nonce);
CHECK_FIELD(zlink_copy_connect_token_t, netcode_connect_token_t, private_data);
CHECK_FIELD(zlink_copy_connect_token_t, netcode_connect_token_t, timeout_seconds);
CHECK_FIELD(zlink_copy_connect_token_t, netcode_connect_token_t, num_server_addresses);
CHECK_FIELD(zlink_copy_connect_token_t, netcode_connect_token_t, server_addresses);
CHECK_FIELD(zlink_copy_connect_token_t, netcode_connect_token_t, client_to_server_key);
CHECK_FIELD(zlink_copy_connect_token_t, netcode_connect_token_t, server_to_client_key);

_Static_assert(sizeof(struct zlink_copy_connect_token_private_t) ==
                   sizeof(struct netcode_connect_token_private_t),
               "private token size differs");
CHECK_FIELD(zlink_copy_connect_token_private_t, netcode_connect_token_private_t, client_id);
CHECK_FIELD(zlink_copy_connect_token_private_t, netcode_connect_token_private_t, timeout_seconds);
CHECK_FIELD(zlink_copy_connect_token_private_t, netcode_connect_token_private_t, num_server_addresses);
CHECK_FIELD(zlink_copy_connect_token_private_t, netcode_connect_token_private_t, server_addresses);
CHECK_FIELD(zlink_copy_connect_token_private_t, netcode_connect_token_private_t, client_to_server_key);
CHECK_FIELD(zlink_copy_connect_token_private_t, netcode_connect_token_private_t, server_to_client_key);
CHECK_FIELD(zlink_copy_connect_token_private_t, netcode_connect_token_private_t, user_data);

int main(void)
{
    return 0;
}
