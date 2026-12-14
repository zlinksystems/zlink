// SPDX-License-Identifier: MPL-2.0

#ifndef ZLINK_GO_MESSAGE_BYTES_H
#define ZLINK_GO_MESSAGE_BYTES_H

#include <string.h>
#include "zlink.h"

static inline zlink_config_result_t go_msg_init_bytes(
    zlink_msg_t *msg, const void *data, size_t size) {
    zlink_config_result_t result = zlink_msg_init_size(msg, size);
    if (result == ZLINK_CONFIG_OK && size != 0)
        memcpy(zlink_msg_data(msg), data, size);
    return result;
}

#endif
