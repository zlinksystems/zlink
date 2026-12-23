/* SPDX-License-Identifier: MPL-2.0 */
#include "comparison_source.hpp"

#include <coroutine>
#include <cstdint>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace
{
using namespace perf::comparison;

struct ready_void_t
{
    bool await_ready () const noexcept { return true; }
    void await_suspend (std::coroutine_handle<>) const noexcept {}
    void await_resume () const noexcept {}
};

struct ready_reply_t
{
    std::vector<zlink::message_t> parts;

    bool await_ready () const noexcept { return true; }
    void await_suspend (std::coroutine_handle<>) const noexcept {}
    std::vector<zlink::message_t> await_resume () { return std::move (parts); }
};

struct immediate_send_submission_t
{
    ready_void_t admitted;
};

struct immediate_request_submission_t
{
    ready_void_t admitted;
    ready_reply_t reply;
};

struct immediate_submit_t
{
    std::string run, cell, phase;
    std::vector<uint64_t> counts;

    immediate_send_submission_t send (zlink::message_t &message)
    {
        const parsed_t req (body (message));
        auto *client = yyjson_obj_get (req.root, "clientId");
        if (!yyjson_is_int (client))
            throw std::runtime_error ("missing clientId in send request");
        const auto stream = static_cast<size_t> (yyjson_get_sint (client));
        ++counts.at (stream);
        return {};
    }

    immediate_request_submission_t request (zlink::message_t &message)
    {
        const parsed_t req (body (message));
        auto *client = yyjson_obj_get (req.root, "clientId");
        if (!yyjson_is_int (client))
            throw std::runtime_error ("missing clientId in request");
        const auto stream = static_cast<int> (yyjson_get_sint (client));
        const auto sequence = decimal<uint64_t> (req.text ("sequence"));
        ++counts.at (static_cast<size_t> (stream));
        const identity_t id{run, cell, phase, stream, sequence};
        json_t reply;
        id.encode (reply);
        reply.payload (req.text ("payload"));
        reply.text ("receivedTicks", std::to_string (ticks ()));
        reply.text ("clockDomainId", clock_domain);
        std::vector<zlink::message_t> parts;
        parts.push_back (zlink::message_t::from (reply.serialize ()));
        return {ready_void_t{}, ready_reply_t{std::move (parts)}};
    }
};

// Results complete only when the poller runs, through the ready queue as the binding's do. With
// one_ready, every stream but the first waits for its admission until the window has ended.
struct polled_submit_t
{
    source_state_t &source;
    bool one_ready;
    immediate_submit_t peer;
    std::vector<std::function<void ()>> replies{}, admissions{};
    uint64_t polls = 0, polls_in_window = 0;

    template <typename TPromise>
    static std::function<void ()> resume_by (std::coroutine_handle<TPromise> waiter)
    {
        return [schedule = waiter.promise ().zlink_continuation_scheduler (), waiter] {
            schedule ([waiter] { waiter.resume (); });
        };
    }

    struct admission_t
    {
        std::vector<std::function<void ()>> *held;

        bool await_ready () const noexcept { return !held; }
        template <typename TPromise> void await_suspend (std::coroutine_handle<TPromise> waiter)
        {
            held->push_back (resume_by (waiter));
        }
        void await_resume () const noexcept {}
    };

    struct reply_t
    {
        std::vector<std::function<void ()>> &pending;
        std::vector<zlink::message_t> parts;

        bool await_ready () const noexcept { return false; }
        template <typename TPromise> void await_suspend (std::coroutine_handle<TPromise> waiter)
        {
            pending.push_back (resume_by (waiter));
        }
        std::vector<zlink::message_t> await_resume () { return std::move (parts); }
    };

    struct send_submission_t
    {
        admission_t admitted;
    };

    struct request_submission_t
    {
        admission_t admitted;
        reply_t reply;
    };

    admission_t admit (const zlink::message_t &message)
    {
        const parsed_t request (body (message));
        const auto stream = yyjson_get_sint (yyjson_obj_get (request.root, "clientId"));
        return {one_ready && stream > 0 ? &admissions : nullptr};
    }

    send_submission_t send (zlink::message_t &message) { return {admit (message)}; }

    request_submission_t request (zlink::message_t &message)
    {
        return {admit (message), {replies, std::move (peer.request (message).reply.parts)}};
    }

    void poll ()
    {
        ++polls;
        const bool in_window = ticks () < source.end;
        polls_in_window += in_window;
        for (const auto &complete : std::exchange (replies, {}))
            complete ();
        if (!in_window)
            for (const auto &complete : std::exchange (admissions, {}))
                complete ();
    }
};

void check_polling (const std::string &mode, bool one_ready, size_t workers)
{
    constexpr int streams = 50;
    constexpr int64_t window_ns = 100'000'000;
    constexpr uint64_t extra_polls = 5;
    const std::string phase = "measured";
    source_state_t source{mode,
                          "polling-run",
                          "binding-cpp-polling",
                          payload_pattern (64),
                          std::vector<uint64_t> (streams, 0),
                          workers};
    for (int stream = 0; stream < streams; ++stream)
        source.requests.emplace_back (identity_t{source.run, source.cell, phase, stream, 0},
                                      source.payload);
    polled_submit_t submit{
      source, one_ready, {source.run, source.cell, phase, std::vector<uint64_t> (streams, 0)}};
    source.open_window (window_ns);
    for (int stream = 0; stream < streams; ++stream)
        submit_stream (source, stream, phase, submit);
    drive (source, [&] (std::chrono::milliseconds) { submit.poll (); }, source.end + 5'000'000'000);

    const auto summary = mode + ", " + std::to_string (workers) + " reply workers"
                         + (one_ready ? ", one ready stream" : ", all streams ready")
                         + ": submitted " + std::to_string (source.submitted) + ", completed "
                         + std::to_string (source.total.completed) + " and polled "
                         + std::to_string (submit.polls_in_window) + " times in the window, "
                         + std::to_string (submit.polls) + " in all";
    std::cout << summary << std::endl;
    if (source.total.completed == 0 || submit.polls_in_window == 0)
        throw std::runtime_error ("results waited for the end of the window: " + summary);
    if (submit.polls_in_window > source.submitted / streams + extra_polls)
        throw std::runtime_error ("polled more than once per round of messages: " + summary);
}

// CPU time spent in the drain after the submission window does not count.
void check_cpu_window ()
{
    constexpr int64_t window_ns = 50'000'000;
    constexpr double drain_cpu_seconds = 0.5;
    source_state_t source{"request", "run", "cell", "", std::vector<uint64_t> (1, 0)};
    source.streams_running = 1;
    source.open_window (window_ns);
    std::optional<double> drain_start;
    drive (
      source,
      [&] (std::chrono::milliseconds) {
          if (ticks () < source.end)
              return;
          if (!drain_start)
              drain_start = cpu_seconds ();
          if (cpu_seconds () - *drain_start > drain_cpu_seconds)
              source.streams_running = 0;
      },
      source.end + 60'000'000'000);
    const double spent = source.cpu_end.value () - source.cpu_start;
    if (spent <= 0 || spent > drain_cpu_seconds / 2)
        throw std::runtime_error ("source CPU window is wrong: " + std::to_string (spent) + " s");
}

void check_fairness (const std::string &mode)
{
    constexpr int streams = 1000;
    constexpr int payload_size = 64;
    constexpr int64_t window_ns = 500'000'000;
    constexpr int64_t drain_ns = 5'000'000'000;
    const std::string run = "fairness-run";
    const std::string cell = "binding-cpp-fairness";
    const std::string phase = "measured";

    source_state_t source{mode, run, cell, payload_pattern (payload_size),
                          std::vector<uint64_t> (static_cast<size_t> (streams), 0)};
    source.requests.reserve (static_cast<size_t> (streams));
    for (int stream = 0; stream < streams; ++stream)
        source.requests.emplace_back (identity_t{source.run, source.cell, phase, stream, 0},
                                      source.payload);

    immediate_submit_t submit{run, cell, phase,
                              std::vector<uint64_t> (static_cast<size_t> (streams), 0)};
    source.start = ticks ();
    source.end = source.start + window_ns;
    for (int stream = 0; stream < streams; ++stream)
        submit_stream (source, stream, phase, submit);
    drive (source, [] (std::chrono::milliseconds) {}, source.end + drain_ns);

    int zero_streams = 0;
    for (int stream = 0; stream < streams; ++stream) {
        const auto idx = static_cast<size_t> (stream);
        if (submit.counts[idx] == 0)
            ++zero_streams;
        if (submit.counts[idx] != source.sequence[idx])
            throw std::runtime_error ("binding comparison " + mode
                                      + " submission count mismatch on stream "
                                      + std::to_string (stream));
    }
    if (zero_streams > 0)
        throw std::runtime_error ("binding comparison " + mode + " fairness failed: "
                                  + std::to_string (zero_streams) + " of "
                                  + std::to_string (streams) + " streams submitted 0 times");
    if (source.submitted == 0 || source.total.completed == 0 || source.total.failures != 0)
        throw std::runtime_error ("binding comparison " + mode
                                  + " unexpected accounting summary");
}
} // namespace

int main ()
{
    try {
        check_cpu_window ();
        for (const auto mode : {"request", "send"})
            for (const bool one_ready : {false, true})
                for (const size_t workers : {0, 4})
                    check_polling (mode, one_ready, workers);
        check_fairness ("send");
        check_fairness ("request");
        std::cout << "binding cpp comparison fairness tests passed\n";
        return 0;
    }
    catch (const std::exception &error) {
        std::cerr << "binding cpp comparison fairness tests failed: " << error.what () << '\n';
        return 1;
    }
}
