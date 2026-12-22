/* SPDX-License-Identifier: MPL-2.0 */
#include "comparison_source.hpp"

#include <unistd.h>
#include <utility>

namespace perf::comparison
{
namespace
{
struct socket_submit_t
{
    zlink::dealer_socket_t &socket;
    std::chrono::milliseconds timeout;

    zlink::request_submission_t request (zlink::message_t &message)
    {
        return socket.request ().message (message).timeout (timeout).async ();
    }

    zlink::send_submission_t send (zlink::message_t &message)
    {
        return socket.send ().message (message).async ();
    }
};

detached_async_task_t acknowledge (source_state_t &source,
                                   zlink::dealer_socket_t &socket,
                                   std::chrono::milliseconds timeout,
                                   const std::string &command)
{
    ++source.streams_running;
    try {
        auto pending = socket.request ()
                         .message (zlink::message_t::from (command))
                         .timeout (timeout)
                         .async ();
        co_await std::move (pending.admitted);
        const auto parts = co_await std::move (pending.reply);
        if (parts.size () != 1 || body (parts.front ()) != "OK")
            throw std::runtime_error ("invalid comparison barrier reply");
    }
    catch (...) {
        source.fail (std::current_exception ());
    }
    --source.streams_running;
}

void run_source (const std::string &mode,
                 int size,
                 int streams,
                 int warmup,
                 int duration,
                 int drain_timeout_ms,
                 const std::string &endpoint,
                 const std::string &run,
                 const std::string &cell,
                 const std::string &handling)
{
    // A send has no reply to hand over.
    const auto workers = worker_count (handling);
    const auto reply_workers = mode == "request" ? workers : 0;
    // Before the socket, which can still complete requests while it closes after an error.
    source_state_t source{mode,
                          run,
                          cell,
                          payload_pattern (size),
                          std::vector<uint64_t> (static_cast<size_t> (streams)),
                          reply_workers};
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
    const auto timeout = std::chrono::milliseconds (drain_timeout_ms);
    socket_submit_t submitter{socket, timeout};
    source.requests.reserve (streams);
    for (int stream = 0; stream < streams; ++stream)
        source.requests.emplace_back (identity_t{source.run, source.cell, "warmup", stream, 0},
                                      source.payload);
    const auto wait_events = [&poller] (std::chrono::milliseconds wait) {
        zlink::poll_event_t event;
        poller.wait (&event, 1, wait);
    };
    const auto drain = static_cast<int64_t> (drain_timeout_ms) * 1000000;
    const auto barrier = [&] (const std::string &command) {
        acknowledge (source, socket, timeout, command);
        drive (source, wait_events, ticks () + drain);
    };
    const auto window = [&] (std::string_view phase, int span) {
        const std::string_view reset = identity_t{source.run, source.cell, phase, 0, 0}.reset ();
        for (auto &request : source.requests)
            request.set_phase (phase, reset);
        source.open_window (static_cast<int64_t> (span) * 1000000000);
        const auto applied_hwm = context.core_hwm_budget_snapshot ().total_applied_hwm_bytes ();
        for (int stream = 0; stream < streams; ++stream)
            submit_stream (source, stream, phase, submitter);
        drive (source, wait_events, source.end + drain);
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
    result.number ("completed", source.total.completed);
    result.number ("peakInFlight", source.peak);
    result.number ("sendHwmBytes", socket.options ().send_hwm ().bytes ());
    result.number ("appliedHwmBytes", applied_hwm);
    result.number ("errors", 0);
    result.number ("sourceWorkers", reply_workers);
    result.real ("measuredSeconds", measured);
    result.real ("sourceCpuSeconds", source.cpu_end.value () - source.cpu_start);
    result.text ("completionBoundary", mode == "request" ? "typed-echo" : "send-admission");
    json_t metrics;
    metrics.text ("load.inflight.max", std::to_string (source.window_peak));
    metrics.real ("load.inflight.mean", source.total.depth_area / (source.end - source.start));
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
        const bool target = argc == 6;
        if ((!target && argc != 11) || !*argv[target ? 3 : 8] || !*argv[target ? 4 : 9])
            throw std::runtime_error ("expected target or source workload arguments with run and "
                                      "cell IDs, and the handling");
        if (target)
            run_peer (argv[1], decimal<int> (argv[2]), argv[3], argv[4], argv[5]);
        else
            run_source (argv[1], decimal<int> (argv[2]), decimal<int> (argv[3]),
                        decimal<int> (argv[4]), decimal<int> (argv[5]), decimal<int> (argv[6]),
                        argv[7], argv[8], argv[9], argv[10]);
        return 0;
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 1;
    }
}
