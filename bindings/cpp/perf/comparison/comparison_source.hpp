/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include "comparison_wire.hpp"
#include "../common/perf_socket_adapter.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace perf::comparison
{
struct source_state_t
{
    std::string mode, run, cell, payload;
    std::vector<uint64_t> sequence;
    std::vector<stream_request_t> requests{};
    application_ready_queue_t queue{};
    int64_t start = 0, end = 0;
    double depth_area = 0, cpu_start = 0;
    std::optional<double> cpu_end{};
    uint64_t submitted = 0, completed = 0;
    int streams_running = 0, in_flight = 0, peak = 0, window_peak = 0;
    std::exception_ptr error{};

    uint64_t failures = 0, timeouts = 0;

    void open_window (int64_t span)
    {
        completed = 0;
        depth_area = 0;
        window_peak = 0;
        start = ticks ();
        end = start + span;
        cpu_end.reset ();
        cpu_start = cpu_seconds ();
    }

    // The CPU window ends with the submission window, before the drain, as the Framework's does.
    void observe (int64_t now)
    {
        if (!cpu_end && now >= end)
            cpu_end = cpu_seconds ();
    }

    void record_failure (std::exception_ptr failure)
    {
        if (!error)
            error = failure;
        ++failures;
        try {
            std::rethrow_exception (failure);
        }
        catch (const zlink::request_error_t &e) {
            if (e.result () == zlink::request_result_t::timed_out)
                ++timeouts;
        }
        catch (...) {
            // The first failure is rethrown after draining all active requests.
        }
    }

    void change_depth (int delta, int64_t now)
    {
        depth_area += delta * static_cast<double> (end - std::clamp (now, start, end));
        in_flight += delta;
        if (now < end)
            window_peak = std::max (window_peak, in_flight);
        peak = std::max (peak, in_flight);
    }
};

template <typename TReply>
inline detached_async_task_t observe_reply (application_ready_queue_t &,
                                            source_state_t &source,
                                            TReply pending,
                                            identity_t id)
{
    ++source.streams_running;
    try {
        const auto parts = co_await std::move (pending);
        if (parts.size () != 1)
            throw std::runtime_error ("expected one reply part");
        const parsed_t reply (body (parts.front ()));
        id.validate (reply, source.payload);
        decimal<int64_t> (reply.text ("receivedTicks"));
        const auto terminal = ticks ();
        if (terminal < source.end)
            ++source.completed;
        source.change_depth (-1, terminal);
    }
    catch (...) {
        source.change_depth (-1, ticks ());
        source.record_failure (std::current_exception ());
    }
    --source.streams_running;
}

template <typename TSubmit>
inline detached_async_task_t
submit_stream (source_state_t &source, int stream, std::string_view phase, TSubmit &submit)
{
    ++source.streams_running;
    bool unobserved_request = false;
    try {
        auto &request = source.requests[static_cast<size_t> (stream)];
        while (true) {
            co_await source.queue.schedule ();
            const auto sent = ticks ();
            if (sent >= source.end || source.error)
                break;
            const identity_t id{source.run, source.cell, phase, stream,
                                ++source.sequence[static_cast<size_t> (stream)]};
            auto message = zlink::message_t::from (request.serialize (id, sent));
            ++source.submitted;
            source.change_depth (1, sent);
            if (source.mode == "request") {
                unobserved_request = true;
                auto pending = submit.request (message);
                observe_reply (source.queue, source, std::move (pending.reply), id);
                unobserved_request = false;
                co_await std::move (pending.admitted);
                continue;
            } else {
                auto pending = submit.send (message);
                co_await std::move (pending.admitted);
            }
            const auto terminal = ticks ();
            if (terminal < source.end)
                ++source.completed;
            source.change_depth (-1, terminal);
        }
    }
    catch (...) {
        if (unobserved_request) {
            source.change_depth (-1, ticks ());
            source.record_failure (std::current_exception ());
        } else if (!source.error) {
            source.error = std::current_exception ();
        }
    }
    --source.streams_running;
}

inline constexpr std::chrono::milliseconds poll_wait{10};

// Runs the streams on this thread. Results reach them only through wait_events, so it is called
// after every submission round (as many messages as there are streams), or to wait when no stream
// is ready. A round has no size limit: ready streams alone would use up any limit of their number
// and leave no turn for the results.
template <typename TWait>
inline void drive (source_state_t &source, TWait &&wait_events, int64_t deadline)
{
    auto polled = source.submitted;
    while (source.streams_running) {
        const bool idle = !source.queue.run_ready_round ();
        if (idle || source.submitted - polled >= source.sequence.size ()) {
            wait_events (idle ? poll_wait : std::chrono::milliseconds (0));
            polled = source.submitted;
        }
        const auto now = ticks ();
        source.observe (now);
        if (source.streams_running && now >= deadline) {
            std::cerr << "comparison drain timed out\n";
            std::_Exit (1);
        }
    }
    if (source.error) {
        if (source.mode == "request")
            std::cerr << "comparison request failures=" << source.failures
                      << " timeouts=" << source.timeouts << " submitted=" << source.submitted
                      << " completed=" << source.completed << " inflight.max=" << source.window_peak
                      << " inflight.mean=" << source.depth_area / (source.end - source.start)
                      << '\n';
        std::rethrow_exception (source.error);
    }
}
} // namespace perf::comparison
