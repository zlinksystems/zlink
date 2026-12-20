#pragma once

#include "perf_common.hpp"
#include "perf_multi_measurement.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <memory>
#include <optional>
#include <iostream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace perf
{
namespace multi
{

namespace detail
{

inline bool debug_enabled ()
{
    // Read once per process: PERF_DEBUG is a launch-time knob and this guard
    // is evaluated on the per-message path, so a per-call getenv would put
    // harness instrumentation inside the measured path. Same shape as the C
    // reference bench_debug_enabled().
    static const bool enabled = std::getenv ("PERF_DEBUG") != NULL;
    return enabled;
}

inline void debug_relay_error (const char *label, const char *operation, int err = errno)
{
    if (debug_enabled ())
        std::cerr << label << " " << operation << " failed errno=" << err << std::endl;
}

struct routed_reply_state_t
{
    size_t pending = 0;
    int error = 0;
};

inline bool is_stale_route (const zlink::submit_error_t &error)
{
    return error.result () == zlink::submit_result_t::not_connected
           || error.result () == zlink::submit_result_t::not_found;
}

// The binding owns the wait token and the retry for each admitted operation.
inline perf::detached_async_task_t await_reply (
  std::shared_ptr<routed_reply_state_t> state, zlink::send_submission_t submission)
{
    ++state->pending;
    try {
        co_await std::move (submission.admitted);
    }
    catch (const zlink::submit_error_t &error) {
        if (!is_stale_route (error))
            state->error = error.internal_errno () ? error.internal_errno () : EIO;
    }
    catch (const zlink::binding_error_t &error) {
        state->error = error.internal_errno () ? error.internal_errno () : EIO;
    }
    --state->pending;
}

// A backpressure exception (no admission handle) means no reservation was
// available. Keep just that record until the poller releases a reservation.
inline bool submit_reply (zlink::router_socket_t &server,
                          const std::shared_ptr<routed_reply_state_t> &state,
                          zlink::received_t &received)
{
    auto &parts = received.parts ();
    try {
        auto first = parts.front ().copy ();
        auto tail = parts.size () == 2 ? parts[1].copy () : zlink::message_t ();
        auto builder = server.send (*received.routing_id ()).message (first);
        if (parts.size () == 2)
            std::move (builder).message (tail);
        auto submission = std::move (builder).async ();
        if (submission.result == ZLINK_SUBMIT_BACKPRESSURED)
            await_reply (state, std::move (submission));
        else if (submission.result != ZLINK_SUBMIT_OK)
            state->error = EPROTO;
        return true;
    }
    catch (const zlink::submit_error_t &error) {
        if (error.result () == zlink::submit_result_t::backpressured
            && (error.internal_errno () == EAGAIN || error.internal_errno () == EWOULDBLOCK))
            return false;
        if (!is_stale_route (error))
            throw;
        return true;
    }
}

} // namespace detail

inline bool drain_recv_burst (zlink::router_socket_t &server,
                              const std::shared_ptr<detail::routed_reply_state_t> &replies,
                              std::optional<zlink::received_t> &reserved,
                              zlink::received_t &received,
                              std::atomic<bool> &stop_requested,
                              bool *recv_drained)
{
    if (recv_drained)
        *recv_drained = false;
    for (size_t burst = 0;
         burst < perf_multi_measurement::max_burst_per_sender
         && !stop_requested.load (std::memory_order_acquire)
         && !replies->error;
         ++burst) {
        const int rc = server.recv (received, zlink::recv_flags_t::dontwait);
        if (rc != 0) {
            if (rc == static_cast<int> (zlink::recv_result_t::no_data)
                || errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) {
                if (recv_drained)
                    *recv_drained = true;
                return true;
            }
            return false;
        }
        const close_receive_record_t close_record{received};
        if (!received.routing_id () || received.routing_id ()->size () == 0
            || received.reply_token () || !measurement_parts_valid (received.parts ())) {
            replies->error = EPROTO;
            return true;
        }
        if (!detail::submit_reply (server, replies, received)) {
            reserved.emplace (std::exchange (received, zlink::received_t ()));
            return true;
        }
    }
    return true;
}

inline bool run_routed_echo_relay (zlink::router_socket_t &server,
                                   std::atomic<bool> &stop_requested,
                                   const char *debug_label,
                                   std::chrono::milliseconds drain_timeout)
{
    using flags = zlink::poll_event_flag_t;
    using clock = std::chrono::steady_clock;
    auto replies = std::make_shared<detail::routed_reply_state_t> ();
    std::optional<zlink::received_t> reserved;
    zlink::received_t received;
    zlink::poller_t poller;
    const auto active = flags::pollin | flags::pollcompletion;
    auto events = active;
    poller.add (server, events, 0);
    auto deadline = clock::time_point::max ();
    while (!replies->error) {
        const bool stopping = stop_requested.load (std::memory_order_acquire);
        if (stopping) {
            if (!replies->pending && !reserved)
                return true;
            if (deadline == clock::time_point::max ())
                deadline = clock::now () + drain_timeout;
            if (clock::now () >= deadline) {
                replies->error = ETIMEDOUT;
                break;
            }
        }
        const auto wanted = stopping || reserved ? flags::pollcompletion : active;
        if (events != wanted) {
            poller.modify (server, wanted);
            events = wanted;
        }
        zlink::poll_event_t event;
        const size_t pending = replies->pending;
        try {
            const auto wait = stopping
              ? std::min (std::chrono::milliseconds (50), remaining_bounded_timeout (deadline))
              : std::chrono::milliseconds (100);
            const size_t ready = poller.wait (&event, 1, wait);
            if (reserved && replies->pending < pending && !replies->error
                && detail::submit_reply (server, replies, *reserved))
                reserved.reset ();
            if (!ready || stopping || reserved || !perf::poll_event_has (event.revents, flags::pollin))
                continue;
        }
        catch (const zlink::binding_error_t &error) {
            if (error.internal_errno () == EINTR)
                continue;
            throw;
        }
        if (!drain_recv_burst (server, replies, reserved, received, stop_requested, nullptr))
            return false;
    }
    errno = replies->error;
    detail::debug_relay_error (debug_label, "async send", errno);
    return false;
}

} // namespace multi
} // namespace perf
