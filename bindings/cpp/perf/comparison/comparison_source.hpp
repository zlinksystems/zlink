/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include "comparison_wire.hpp"
#include "comparison_workers.hpp"
#include "../common/perf_socket_adapter.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <functional>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace perf::comparison
{
// What one thread counted. Only that thread writes it until no operation is in flight.
struct alignas (64) tally_t
{
    double depth_area = 0;
    uint64_t completed = 0, failures = 0, timeouts = 0;
    std::exception_ptr error{};

    // GCC 13 takes the members for uninitialized when an aggregate that holds an aggregate tally
    // fails to initialize a later member.
    tally_t () noexcept {}

    void merge (const tally_t &other)
    {
        depth_area += other.depth_area;
        completed += other.completed;
        failures += other.failures;
        timeouts += other.timeouts;
        if (!error)
            error = other.error;
    }
};

// The threads that continue the coroutines waiting for a reply. The queue needs no limit: it never
// holds more than the requests in flight.
class reply_workers_t
{
  public:
    using continuation_t = std::function<void ()>;

    explicit reply_workers_t (size_t count) : _tallies (count)
    {
        _threads.reserve (count);
        for (auto &tally : _tallies)
            _threads.emplace_back ([this, &tally] {
                _own_tally = &tally;
                while (const auto resume = _replies.pop ())
                    resume ();
            });
    }

    ~reply_workers_t ()
    {
        for (size_t i = 0; i < _threads.size (); ++i)
            _replies.push (nullptr);
        for (auto &thread : _threads)
            thread.join ();
    }

    size_t size () const { return _threads.size (); }
    std::vector<tally_t> &tallies () { return _tallies; }

    // The calling worker's tally, or null on any other thread.
    static tally_t *own_tally () { return _own_tally; }

    std::function<void (continuation_t)> scheduler ()
    {
        return [this] (continuation_t resume) { _replies.push (std::move (resume)); };
    }

  private:
    static inline thread_local tally_t *_own_tally = nullptr;
    std::vector<tally_t> _tallies;
    blocking_queue_t<continuation_t> _replies;
    std::vector<std::thread> _threads;
};

struct source_state_t
{
    std::string mode, run, cell, payload;
    std::vector<uint64_t> sequence;
    size_t reply_workers = 0;
    std::vector<stream_request_t> requests{};
    application_ready_queue_t queue{};
    int64_t start = 0, end = 0;
    double cpu_start = 0;
    std::optional<double> cpu_end{};
    uint64_t submitted = 0;
    int streams_running = 0, peak = 0, window_peak = 0;
    bool stopping = false;
    // The submitting thread's tally, and the sum of all once drive() has returned.
    tally_t total{};
    std::atomic<bool> failed{false};
    alignas (64) std::atomic<int> in_flight{0};
    // Last, so that its threads end before anything they read.
    alignas (64) reply_workers_t workers{reply_workers};

    void open_window (int64_t span)
    {
        total.completed = 0;
        total.depth_area = 0;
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

    // The part of the window that an operation in flight since `now` would fill.
    double rest_of_window (int64_t now) const
    {
        return static_cast<double> (end - std::clamp (now, start, end));
    }

    // Only on the submitting thread.
    void begin_operation (int64_t sent)
    {
        total.depth_area += rest_of_window (sent);
        const int depth = in_flight.fetch_add (1, std::memory_order_relaxed) + 1;
        if (sent < end)
            window_peak = std::max (window_peak, depth);
        peak = std::max (peak, depth);
    }

    // On the thread that saw the operation end, once per operation. Null means success.
    void finish_operation (std::exception_ptr failure = nullptr)
    {
        const auto terminal = ticks ();
        auto &tally = own_tally ();
        tally.depth_area -= rest_of_window (terminal);
        if (failure) {
            ++tally.failures;
            tally.timeouts += timed_out (failure);
            fail (failure);
        } else if (terminal < end) {
            ++tally.completed;
        }
        // Last: drive() reads the tallies when nothing is in flight.
        in_flight.fetch_sub (1, std::memory_order_release);
    }

    // The first failure is rethrown after draining all active requests.
    void fail (std::exception_ptr failure)
    {
        auto &tally = own_tally ();
        if (!tally.error)
            tally.error = failure;
        failed.store (true, std::memory_order_relaxed);
    }

    // Only when nothing is in flight.
    void collect ()
    {
        for (auto &tally : workers.tallies ())
            total.merge (std::exchange (tally, {}));
    }

    std::function<void (std::function<void ()>)> reply_scheduler ()
    {
        return workers.size () ? workers.scheduler () : queue.continuation_scheduler ();
    }

  private:
    tally_t &own_tally ()
    {
        auto *tally = reply_workers_t::own_tally ();
        return tally ? *tally : total;
    }

    static bool timed_out (std::exception_ptr failure)
    {
        try {
            std::rethrow_exception (failure);
        }
        catch (const zlink::request_error_t &error) {
            return error.result () == zlink::request_result_t::timed_out;
        }
        catch (...) {
            return false;
        }
    }
};

// The binding asks the promise where to continue when the poller completes a reply. That is the
// submitting thread's ready queue or, without passing it, a reply worker.
struct reply_task_t
{
    struct promise_type
    {
        source_state_t &source;

        template <typename... TArgs>
        explicit promise_type (source_state_t &source_, TArgs &&...) noexcept : source (source_)
        {
        }

        reply_task_t get_return_object () noexcept { return {}; }
        std::suspend_never initial_suspend () noexcept { return {}; }
        std::suspend_never final_suspend () noexcept { return {}; }
        void return_void () noexcept {}
        void unhandled_exception () noexcept { std::terminate (); }
        auto zlink_continuation_scheduler () { return source.reply_scheduler (); }
    };
};

inline void check_reply (const source_state_t &source,
                         const identity_t &id,
                         const std::vector<zlink::message_t> &parts)
{
    if (parts.size () != 1)
        throw std::runtime_error ("expected one reply part");
    const parsed_t reply (body (parts.front ()));
    id.validate (reply, source.payload);
    decimal<int64_t> (reply.text ("receivedTicks"));
}

template <typename TReply>
inline reply_task_t observe_reply (source_state_t &source, TReply pending, identity_t id)
{
    std::exception_ptr failure;
    try {
        const auto parts = co_await std::move (pending);
        check_reply (source, id, parts);
    }
    catch (...) {
        failure = std::current_exception ();
    }
    source.finish_operation (failure);
}

template <typename TSubmit>
inline detached_async_task_t
submit_stream (source_state_t &source, int stream, std::string_view phase, TSubmit &submit)
{
    ++source.streams_running;
    bool unfinished = false;
    try {
        auto &request = source.requests[static_cast<size_t> (stream)];
        while (true) {
            co_await source.queue.schedule ();
            const auto sent = ticks ();
            if (sent >= source.end || source.stopping)
                break;
            const identity_t id{source.run, source.cell, phase, stream,
                                ++source.sequence[static_cast<size_t> (stream)]};
            auto message = zlink::message_t::from (request.serialize (id, sent));
            ++source.submitted;
            source.begin_operation (sent);
            unfinished = true;
            if (source.mode == "request") {
                auto pending = submit.request (message);
                observe_reply (source, std::move (pending.reply), id);
                unfinished = false; // The observer finishes it.
                co_await std::move (pending.admitted);
            } else {
                auto pending = submit.send (message);
                co_await std::move (pending.admitted);
                unfinished = false;
                source.finish_operation ();
            }
        }
    }
    catch (...) {
        if (unfinished)
            source.finish_operation (std::current_exception ());
        else
            source.fail (std::current_exception ());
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
    const auto running = [&source] {
        return source.streams_running || source.in_flight.load (std::memory_order_acquire);
    };
    auto polled = source.submitted;
    while (running ()) {
        const bool idle = !source.queue.run_ready_round ();
        if (idle || source.submitted - polled >= source.sequence.size ()) {
            wait_events (idle ? poll_wait : std::chrono::milliseconds (0));
            polled = source.submitted;
        }
        const auto now = ticks ();
        source.observe (now);
        source.stopping = source.failed.load (std::memory_order_relaxed);
        if (now >= deadline && running ()) {
            std::cerr << "comparison drain timed out\n";
            std::_Exit (1);
        }
    }
    source.collect ();
    const auto &total = source.total;
    if (total.error) {
        if (source.mode == "request")
            std::cerr << "comparison request failures=" << total.failures
                      << " timeouts=" << total.timeouts << " submitted=" << source.submitted
                      << " completed=" << total.completed << " inflight.max=" << source.window_peak
                      << " inflight.mean=" << total.depth_area / (source.end - source.start)
                      << '\n';
        std::rethrow_exception (total.error);
    }
}
} // namespace perf::comparison
