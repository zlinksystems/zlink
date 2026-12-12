/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_WAKE_STATE_DUMP_HPP_INCLUDED
#define ZLINK_WAKE_STATE_DUMP_HPP_INCLUDED

#include <zlink.h>

#include <cstddef>
#include <cstdint>

namespace wake_probe
{
struct receive_t
{
    uint64_t enter_ns = 0;
    uint64_t return_ns = 0;
    uint32_t client = UINT32_MAX;
    uint32_t sequence = UINT32_MAX;
    int rc = 0;
    int error = 0;
};

typedef int (*recv_fn_t) (void *, void *, size_t, int);

// The caller keeps the handles and buffers alive until sampling joins.
struct dump_request_t
{
    const char *stage;
    void *server;
    void *const *clients;
    const size_t *accepted;
    const size_t *drained;
    const zlink_completion_id_t *tokens;
    size_t count;
    bool retried;
    receive_t last;
    receive_t failure;
    recv_fn_t recv;
    unsigned char *payload;
    size_t payload_size;
    int recv_timeout_ms;
};
}

extern "C" void zlink_probe_wake_set_active (int active_);
extern "C" void zlink_probe_wake_pollout (
  void *handle_, void *poller_, int timeout_ms_, int rc_,
  zlink_config_result_t result_, const zlink_poller_event_t *event_);
extern "C" void zlink_probe_wake_dump (
  const wake_probe::dump_request_t *request_);

#endif
