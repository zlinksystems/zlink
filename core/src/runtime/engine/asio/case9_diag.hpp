/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#ifdef ZLINK_CASE9_DIAG
#include <chrono>
#include <cstdint>

namespace zlink
{
namespace case9_diag
{
using clock_t = std::chrono::steady_clock;
inline int64_t us (clock_t::time_point time_)
{
    return std::chrono::duration_cast<std::chrono::microseconds> (
             time_.time_since_epoch ()).count ();
}

enum class event_t
{
    attach, detach, ws_arm, ws_done, tcp_arm, tcp_recv, tcp_done, kevent_read,
    input_stop, input_restart, input_resumed, poller_turn, fionread,
    long_write, blocked_write, ping_begin, ping_end, pong, fence_read_done,
    count
};

// The test uses the same recorder as libzlink and the inline Asio hooks.
#define CASE9_VISIBLE __attribute__ ((visibility ("default")))
CASE9_VISIBLE void begin (unsigned short port_, int64_t start_us_);
CASE9_VISIBLE void sample ();
CASE9_VISIBLE void dump (const char *reason_);
CASE9_VISIBLE void client_event (event_t event_, uint64_t value_ = 0,
                                 int64_t detail_ = 0, int64_t timestamp_us_ = 0);
CASE9_VISIBLE bool record (int fd_, event_t event_, uint64_t value_ = 0,
                           int64_t detail_ = 0);
CASE9_VISIBLE void registered (const void *owner_, int fd_, uintptr_t registration_);
CASE9_VISIBLE void deregistered (int fd_, uintptr_t registration_);
CASE9_VISIBLE void reactor_read (uintptr_t registration_, unsigned events_);
#undef CASE9_VISIBLE

void poller_turn (const void *owner_);
}
}
#endif
