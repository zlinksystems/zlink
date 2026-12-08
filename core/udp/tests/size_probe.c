/* SPDX-License-Identifier: MPL-2.0 */
#include "netcode.h"
#include <stdint.h>
#include <string.h>

extern int netcode_encrypt_aead(uint8_t *, uint64_t, uint8_t *, uint64_t,
                                const uint8_t *, const uint8_t *);

int main(void)
{
    const char *public_addresses[1] = { "127.0.0.1:40000" };
    const char *internal_addresses[1] = { "127.0.0.1:40000" };
    uint8_t key[NETCODE_KEY_BYTES] = {0};
    uint8_t user_data[NETCODE_USER_DATA_BYTES] = {0};
    uint8_t token[NETCODE_CONNECT_TOKEN_BYTES] = {0};
    uint8_t packet[1] = {0};
    uint8_t nonce[12] = {0};
    uint8_t additional[1] = {0};
    if (netcode_init() != NETCODE_OK) return 1;
    if (netcode_generate_connect_token(1, public_addresses, internal_addresses,
            60, 10, UINT64_C(1), UINT64_C(2), key, user_data, token) != NETCODE_OK)
        return 2;
    if (netcode_encrypt_aead(packet, 0, additional, 0, nonce, key) != NETCODE_OK)
        return 3;
    netcode_term();
    return token[0] == 0xff ? 4 : 0;
}
