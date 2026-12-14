/* SPDX-License-Identifier: Elastic-2.0 */

#include <dlfcn.h>
#include <errno.h>
#include <string.h>
#include "zlink.h"

zlink_bind_result_t zlink_bind (void *socket, const char *endpoint)
{
    zlink_bind_result_t (*bind_socket) (void *, const char *) = dlsym (RTLD_NEXT, "zlink_bind");
    /* Supply a real packet and poller readiness through a TCP loopback listener. */
    if (strcmp (endpoint, "udp://127.0.0.1:0") == 0)
        endpoint = "tcp://127.0.0.1:0";
    return bind_socket (socket, endpoint);
}

zlink_config_result_t zlink_stream_get_udp_message_info (
  const zlink_msg_t *header, zlink_stream_udp_message_info_t *info)
{
    (void) header;
    (void) info;
    errno = EINVAL;
    return ZLINK_CONFIG_INVALID_ARGUMENT;
}
