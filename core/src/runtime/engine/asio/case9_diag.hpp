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
    scheduler_post_private, scheduler_post_global, scheduler_interrupt,
    reactor_task_poll, reactor_task_timed, reactor_task_run,
    reactor_wait, kevent_change, reactor_interrupt, reactor_reset, poller_wait,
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

// Inline Asio hooks in the test also resolve this recorder in libzlink.
CASE9_VISIBLE void record_owner (const void *owner_, event_t event_,
                                 uint64_t value_ = 0, int64_t detail_ = 0);
#undef CASE9_VISIBLE
}
}
#endif
