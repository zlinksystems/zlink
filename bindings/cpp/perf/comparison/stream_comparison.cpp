/* SPDX-License-Identifier: MPL-2.0 */
#include "comparison_wire.hpp"
#include "../common/perf_socket_adapter.hpp"

#include <unistd.h>
#include <utility>

namespace perf::comparison
{
namespace
{
struct source_t
{
    zlink::dealer_socket_t &socket;
    std::chrono::milliseconds timeout;
    std::string mode, run, cell, payload;
    std::vector<uint64_t> sequence;
    std::vector<stream_request_t> requests{};
    application_ready_queue_t queue{};
    int64_t start = 0, end = 0;
    double depth_area = 0;
    uint64_t submitted = 0, completed = 0;
    int streams_running = 0, in_flight = 0, peak = 0, window_peak = 0;
    std::exception_ptr error{};

    uint64_t failures = 0, timeouts = 0;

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

detached_async_task_t observe_reply (application_ready_queue_t &,
                                     source_t &source,
                                     zlink::async_result_t<std::vector<zlink::message_t>> pending,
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

detached_async_task_t submit_stream (source_t &source, int stream, std::string_view phase)
{
    ++source.streams_running;
    bool unobserved_request = false;
    try {
        auto &request = source.requests[stream];
        while (true) {
            co_await source.queue.schedule ();
            const auto sent = ticks ();
            if (sent >= source.end || source.error)
                break;
            const identity_t id{source.run, source.cell, phase, stream, ++source.sequence[stream]};
            auto message = zlink::message_t::from (request.serialize (id, sent));
            ++source.submitted;
            source.change_depth (1, sent);
            if (source.mode == "request") {
                unobserved_request = true;
                auto pending =
                  source.socket.request ().message (message).timeout (source.timeout).async ();
                observe_reply (source.queue, source, std::move (pending.reply), id);
                unobserved_request = false;
                co_await std::move (pending.admitted);
                continue;
            } else {
                auto pending = source.socket.send ().message (message).async ();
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

detached_async_task_t acknowledge (source_t &source, const std::string &command)
{
    ++source.streams_running;
    try {
        auto pending = source.socket.request ()
                         .message (zlink::message_t::from (command))
                         .timeout (source.timeout)
                         .async ();
        co_await std::move (pending.admitted);
        const auto parts = co_await std::move (pending.reply);
        if (parts.size () != 1 || body (parts.front ()) != "OK")
            throw std::runtime_error ("invalid comparison barrier reply");
    }
    catch (...) {
        source.error = std::current_exception ();
    }
    --source.streams_running;
}

constexpr auto poll_wait = std::chrono::milliseconds (10);

void drive (source_t &source, zlink::poller_t &poller, int64_t deadline)
{
    while (source.streams_running) {
        if (ticks () >= deadline) {
            std::cerr << "comparison drain timed out\n";
            std::_Exit (1);
        }
        if (!source.queue.run_ready_round (source.sequence.size ())) {
            zlink::poll_event_t event;
            poller.wait (&event, 1, poll_wait);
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

void run_source (const std::string &mode,
                 int size,
                 int streams,
                 int warmup,
                 int duration,
                 int drain_timeout_ms,
                 const std::string &endpoint,
                 const std::string &run,
                 const std::string &cell)
{
    zlink::context_t context;
    configure_hwm (context);
    zlink::dealer_socket_t socket (context);
    zlink::poller_t poller;
    poller.add (socket, zlink::poll_event_flag_t::pollcompletion, 0);
    socket.connect (endpoint);
    ready ();
    std::string start;
    if (!std::getline (std::cin, start) || start != "START")
        throw std::runtime_error ("comparison start was not authorized");
    source_t source{socket,
                    std::chrono::milliseconds (drain_timeout_ms),
                    mode,
                    run,
                    cell,
                    payload_pattern (size),
                    std::vector<uint64_t> (static_cast<size_t> (streams))};
    source.requests.reserve (streams);
    for (int stream = 0; stream < streams; ++stream)
        source.requests.emplace_back (identity_t{source.run, source.cell, "warmup", stream, 0},
                                      source.payload);
    const auto drain = static_cast<int64_t> (drain_timeout_ms) * 1000000;
    const auto barrier = [&] (const std::string &command) {
        acknowledge (source, command);
        drive (source, poller, ticks () + drain);
    };
    const auto window = [&] (std::string_view phase, int span) {
        source.completed = 0;
        source.depth_area = 0;
        source.window_peak = 0;
        const std::string_view reset = identity_t{source.run, source.cell, phase, 0, 0}.reset ();
        for (auto &request : source.requests)
            request.set_phase (phase, reset);
        source.start = ticks ();
        source.end = source.start + static_cast<int64_t> (span) * 1000000000;
        const auto applied_hwm = context.core_hwm_budget_snapshot ().total_applied_hwm_bytes ();
        for (int stream = 0; stream < streams; ++stream)
            submit_stream (source, stream, phase);
        drive (source, poller, source.end + drain);
        return std::pair{(source.end - source.start) / 1e9, applied_hwm};
    };

    barrier ("!start " + source.run + " " + std::to_string (streams));
    window ("warmup", warmup);
    barrier ("!reset " + std::to_string (source.submitted));
    const auto [measured, applied_hwm] = window ("measured", duration);
    barrier ("!stop " + std::to_string (source.submitted));
    json_t result;
    result.text ("mode", mode);
    result.number ("payloadSize", size);
    result.number ("concurrency", streams);
    result.number ("warmupSeconds", warmup);
    result.number ("durationSeconds", duration);
    result.number ("drainTimeoutMs", drain_timeout_ms);
    result.number ("submitted", source.submitted);
    result.number ("completed", source.completed);
    result.number ("peakInFlight", source.peak);
    result.number ("sendHwmBytes", socket.options ().send_hwm ().bytes ());
    result.number ("appliedHwmBytes", applied_hwm);
    result.number ("errors", 0);
    result.real ("measuredSeconds", measured);
    result.text ("completionBoundary", mode == "request" ? "typed-echo" : "send-admission");
    json_t metrics;
    metrics.text ("load.inflight.max", std::to_string (source.window_peak));
    metrics.real ("load.inflight.mean", source.depth_area / (source.end - source.start));
    yyjson_mut_obj_add_val (result.doc.get (), result.root, "metrics",
                            yyjson_mut_val_mut_copy (result.doc.get (), metrics.root));
    print (result);
}
} // namespace
} // namespace perf::comparison

int main (int argc, char **argv)
{
    using namespace perf::comparison;
    try {
        if ((argc != 5 && argc != 10) || !*argv[argc - 2] || !*argv[argc - 1])
            throw std::runtime_error (
              "expected target or source workload arguments with run and cell IDs");
        if (argc == 5)
            run_peer (argv[1], decimal<int> (argv[2]), argv[3], argv[4]);
        else
            run_source (argv[1], decimal<int> (argv[2]), decimal<int> (argv[3]),
                        decimal<int> (argv[4]), decimal<int> (argv[5]), decimal<int> (argv[6]),
                        argv[7], argv[8], argv[9]);
        return 0;
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 1;
    }
}
