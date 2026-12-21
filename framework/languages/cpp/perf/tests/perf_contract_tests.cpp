/* SPDX-License-Identifier: Elastic-2.0 */
#include "../channel_server/channel_echo_only_scenario.hpp"
#include "../subscriber_server/fanout_receipts.hpp"
#include <perf/server/fanout_support.hpp>
#include <perf/server/stream_loops.hpp>
#include <perf/send_send_correlation.hpp>
#include "../channel_server/s2s_return_to_spot_handler.hpp"

#include <cstdlib>
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <system_error>
#include <thread>

namespace
{
using namespace perf;
namespace fw = zlink::framework;

void require (bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error (message);
}

void comparison_json_reuse ()
{
    auto serializer = fw::serializer_registry_t ().get<echo_request_t> ();
    echo_request_t request{
      "run", "cell",  "0",          "warmup",     3,     "0", "cell/warmup/3/0",
      "0",   "clock", std::nullopt, std::nullopt, "YWJj"};
    for (const auto phase : {"warmup", "measured"}) {
        const bool warmup = std::string_view (phase) == "warmup";
        const auto reset = warmup ? "0" : "1";
        const std::uint64_t sequence = warmup ? 7 : 8;
        const std::int64_t sent = warmup ? 101 : 202;
        const echo_request_t fresh{"run",
                                   "cell",
                                   reset,
                                   phase,
                                   3,
                                   dec (sequence),
                                   std::string ("cell/") + phase + "/3/" + dec (sequence),
                                   dec (sent),
                                   "clock",
                                   std::nullopt,
                                   std::nullopt,
                                   "YWJj"};
        request.phase = phase;
        request.reset_seq = reset;
        update_comparison_operation (request, sequence, sent);
        require (serializer.serialize (fresh).to_bytes ()
                   == serializer.serialize (request).to_bytes (),
                 "comparison request JSON changed");
    }
}

role_config_t config ()
{
    role_config_t out;
    out.run_id = "test-run";
    out.cell_id = "cpp-perf-contract-test";
    out.role = "client";
    out.source = true;
    out.workload.payload_size = 4;
    out.workload.logical_streams = 1;
    out.workload.warmup_seconds = 0.001;
    out.workload.duration_seconds = 0.040;
    return out;
}

trigger_request_t trigger (const std::string &phase, const std::string &reset_seq);

void test_request_stream_admission_rotation ()
{
    auto cfg = config ();
    cfg.scenario = "channel-echo-only";
    cfg.workload.warmup_seconds = 0.4;
    role_t role (cfg, false);
    auto loops = std::make_shared<loop_group_t> ();
    auto admission = std::make_shared<fw::task_completion_source_t<void>> ();
    auto first_reply = std::make_shared<fw::task_completion_source_t<void>> ();
    auto second_reply = std::make_shared<fw::task_completion_source_t<void>> ();
    std::atomic<int> issued{0};
    require (role.measurement.start (trigger ("warmup", "0"),
                                     [&] (const loops_t &) {
                                         spawn_request_streams (loops, role, [&] (int) -> std::optional<request_iteration_t> {
                                             if (issued.load () == 2)
                                                 return std::nullopt;
                                             const int number = ++issued;
                                             return request_iteration_t{
                                               number == 1 ? admission->task () : fw::task_t<void> (fw::result_t<void>::success ()),
                                               number == 1 ? first_reply->task () : second_reply->task ()};
                                         });
                                     }).accepted,
             "request stream warmup did not start");
    auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (issued.load () == 0 && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    std::this_thread::sleep_for (std::chrono::milliseconds (30));
    const bool waited_for_admission = issued.load () == 1;
    admission->complete (fw::result_t<void>::success ());
    while (issued.load () < 2 && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    const int before_reply = issued.load ();
    first_reply->complete (fw::result_t<void>::success ());
    second_reply->complete (fw::result_t<void>::success ());
    loops->wait_idle ();
    require (waited_for_admission, "second request started before admission");
    require (issued.load () == 2, "stream was not reused after the reply");
    require (before_reply == 2, "second request waited for reply");
}

trigger_request_t trigger (const std::string &phase, const std::string &reset_seq)
{
    trigger_request_t out;
    out.run_id = "test-run";
    out.cell_id = "cpp-perf-contract-test";
    out.phase = phase;
    out.reset_seq = reset_seq;
    return out;
}

json measured_snapshot (measurement_t &measurement)
{
    return measurement.snapshot (json::object ());
}

void test_comparison_stream_boundary_and_validation ()
{
    auto cfg = config ();
    cfg.scenario = "stream-clientserver-comparison";
    cfg.workload.warmup_seconds = 0.5;
    measurement_t measurement (cfg, true);
    auto request = measurement.request (0, 0, true);
    std::uint64_t sequence = 0;
    fw::task_completion_source_t<void> admission, last_admission;
    fw::task_completion_source_t<echo_reply_t> first, invalid, late;
    const auto reply_for = [&] (std::uint64_t number) {
        auto expected = request;
        update_comparison_operation (expected, number, 0);
        return payload_pattern_t::reply (expected, now_ticks ());
    };
    const auto good = reply_for (1);
    auto bad = reply_for (2);
    bad.payload[0] = bad.payload[0] == 'A' ? 'B' : 'A';
    const auto last = reply_for (3);
    // A public request task settles admission when its physical reply succeeds.
    // Separate the stages here to observe the runner waiting on admission itself.
    struct independent_stages_t : fw::task_t<echo_reply_t>
    {
        fw::task_t<void> admission;
        fw::task_t<void> admitted () { return std::move (admission); }
    };
    std::atomic<int> issued{0};
    auto submit = [&] (const echo_request_t &) {
        switch (++issued) {
            case 1:
                return independent_stages_t{first.task (), admission.task ()};
            case 2:
                return independent_stages_t{invalid.task (), admission.task ()};
            default:
                return independent_stages_t{late.task (), last_admission.task ()};
        }
    };
    std::vector<echo_request_t> requests{request};
    std::vector<std::uint64_t> sequences{sequence};
    require (measurement
               .start (trigger ("warmup", "0"),
                       [&] (const loops_t &loops) {
                           start_comparison_streams (loops, measurement, requests, sequences,
                                                     direction_t::request, submit);
                       })
               .accepted,
             "comparison warmup did not start");
    const auto wait_for_issue = [&] (int expected, auto budget) {
        const auto limit = std::chrono::steady_clock::now () + budget;
        while (issued.load () < expected && std::chrono::steady_clock::now () < limit)
            std::this_thread::sleep_for (std::chrono::milliseconds (1));
        return issued.load () >= expected;
    };
    const bool started = wait_for_issue (1, std::chrono::seconds (5));
    std::this_thread::sleep_for (std::chrono::milliseconds (20));
    const bool waited_for_admission =
      issued.load () == 1
      && measured_snapshot (measurement).at ("metrics").at ("messages.completed") == "0";
    admission.complete (fw::result_t<void>::success ());
    const bool advanced_before_reply = wait_for_issue (3, std::chrono::milliseconds (150));
    invalid.complete (fw::result_t<echo_reply_t>::success (bad));
    first.complete (fw::result_t<echo_reply_t>::success (good));
    const bool issued_last = wait_for_issue (3, std::chrono::seconds (5));
    while (now_ticks () <= measurement.end_ticks ())
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    last_admission.complete (fw::result_t<void>::success ());
    const bool waited_to_drain = measurement.phase () != "complete";
    late.complete (fw::result_t<echo_reply_t>::success (last));
    measurement.wait_phase ();

    require (started && waited_for_admission,
             "comparison started a second request before admission");
    require (advanced_before_reply, "comparison waited for reply after admission");
    require (issued_last && waited_to_drain, "comparison finished warmup with an unresolved reply");
    const auto metrics = measured_snapshot (measurement).at ("metrics");
    require (metrics.at ("messages.sent") == "3", "comparison admitted work outside its window");
    require (metrics.at ("messages.completed") == "1", "invalid or late reply counted as success");
    require (metrics.at ("messages.failed") == "1", "corrupt payload did not count as failure");
    require (metrics.at ("errors.harness").at ("PayloadMismatch") == "1",
             "comparison did not report the payload validation error");
    require (metrics.at ("messages.inflightAtEnd") == "1", "late reply lost from end balance");
}

void test_comparison_send_immediate_completion_fairness ()
{
    constexpr int streams = 1000;
    auto cfg = config ();
    cfg.scenario = "stream-clientserver-comparison";
    cfg.mode = "send";
    cfg.workload.logical_streams = streams;
    cfg.workload.warmup_seconds = 0.5;
    std::vector<std::atomic<std::uint64_t>> submissions (static_cast<std::size_t> (streams));
    std::vector<echo_request_t> requests;
    std::vector<std::uint64_t> sequences (static_cast<std::size_t> (streams), 0);
    measurement_t measurement (cfg, true);
    requests.reserve (static_cast<std::size_t> (streams));
    for (int stream = 0; stream < streams; ++stream)
        requests.push_back (measurement.request (stream, 0, true));

    auto submit = [&submissions] (const echo_request_t &dto) {
        submissions[static_cast<std::size_t> (dto.client_id)].fetch_add (
          1, std::memory_order_relaxed);
        return fw::task_t<void> (fw::result_t<void>::success ());
    };

    require (measurement
               .start (trigger ("warmup", "0"),
                       [&] (const loops_t &loops) {
                           start_comparison_streams (loops, measurement, requests, sequences,
                                                     direction_t::send, submit);
                       })
               .accepted,
             "comparison send fairness warmup did not start");
    measurement.wait_phase ();

    int zero_streams = 0;
    for (int stream = 0; stream < streams; ++stream)
        if (submissions[static_cast<std::size_t> (stream)].load (std::memory_order_relaxed) == 0)
            ++zero_streams;
    if (zero_streams > 0)
        throw std::runtime_error ("comparison send fairness failed: "
                                  + std::to_string (zero_streams) + " of "
                                  + std::to_string (streams) + " streams submitted 0 times");
    require (!measurement.has_errors (), "comparison send fairness recorded errors");
}

void test_comparison_request_immediate_completion_fairness ()
{
    constexpr int streams = 1000;
    auto cfg = config ();
    cfg.scenario = "stream-clientserver-comparison";
    cfg.mode = "request";
    cfg.workload.logical_streams = streams;
    cfg.workload.warmup_seconds = 0.5;
    std::vector<std::atomic<std::uint64_t>> submissions (static_cast<std::size_t> (streams));
    std::vector<echo_request_t> requests;
    std::vector<std::uint64_t> sequences (static_cast<std::size_t> (streams), 0);
    measurement_t measurement (cfg, true);
    requests.reserve (static_cast<std::size_t> (streams));
    for (int stream = 0; stream < streams; ++stream)
        requests.push_back (measurement.request (stream, 0, true));

    struct immediate_request_task_t : fw::task_t<echo_reply_t>
    {
        explicit immediate_request_task_t (echo_reply_t reply) :
            fw::task_t<echo_reply_t> (fw::result_t<echo_reply_t>::success (std::move (reply)))
        {
        }
        fw::task_t<void> admitted ()
        {
            return fw::task_t<void> (fw::result_t<void>::success ());
        }
    };

    auto submit = [&submissions] (const echo_request_t &dto) {
        submissions[static_cast<std::size_t> (dto.client_id)].fetch_add (
          1, std::memory_order_relaxed);
        return immediate_request_task_t (payload_pattern_t::reply (dto, now_ticks ()));
    };

    require (measurement
               .start (trigger ("warmup", "0"),
                       [&] (const loops_t &loops) {
                           start_comparison_streams (loops, measurement, requests, sequences,
                                                     direction_t::request, submit);
                       })
               .accepted,
             "comparison request fairness warmup did not start");
    measurement.wait_phase ();

    int zero_streams = 0;
    for (int stream = 0; stream < streams; ++stream)
        if (submissions[static_cast<std::size_t> (stream)].load (std::memory_order_relaxed) == 0)
            ++zero_streams;
    if (zero_streams > 0)
        throw std::runtime_error ("comparison request fairness failed: "
                                  + std::to_string (zero_streams) + " of "
                                  + std::to_string (streams) + " streams submitted 0 times");
    require (!measurement.has_errors (), "comparison request fairness recorded errors");
}

void test_comparison_async_other_thread_completion_fairness (direction_t direction)
{
    constexpr int streams = 1000;
    constexpr int worker_count = 4;
    const std::string mode = direction == direction_t::send ? "send" : "request";
    auto cfg = config ();
    cfg.scenario = "stream-clientserver-comparison";
    cfg.mode = mode;
    cfg.workload.logical_streams = streams;
    cfg.workload.warmup_seconds = 0.5;

    struct async_peer_t
    {
        struct item_t
        {
            std::shared_ptr<fw::task_completion_source_t<void>> admitted;
            std::shared_ptr<fw::task_completion_source_t<echo_reply_t>> reply;
            std::optional<echo_reply_t> reply_dto;
        };

        explicit async_peer_t (int count)
        {
            workers.reserve (static_cast<std::size_t> (count));
            for (int i = 0; i < count; ++i) {
                workers.emplace_back ([this] {
                    while (true) {
                        item_t item;
                        {
                            std::unique_lock lock (mutex);
                            cv.wait (lock, [this] { return stopping || !queue.empty (); });
                            if (queue.empty ())
                                return;
                            item = std::move (queue.front ());
                            queue.pop_front ();
                        }
                        if (item.admitted)
                            item.admitted->complete (fw::result_t<void>::success ());
                        if (item.reply)
                            item.reply->complete (
                              fw::result_t<echo_reply_t>::success (std::move (*item.reply_dto)));
                    }
                });
            }
        }

        ~async_peer_t () { stop (); }

        void enqueue (item_t item)
        {
            {
                std::lock_guard lock (mutex);
                queue.push_back (std::move (item));
            }
            cv.notify_one ();
        }

        void stop ()
        {
            {
                std::lock_guard lock (mutex);
                if (stopping)
                    return;
                stopping = true;
            }
            cv.notify_all ();
            for (auto &worker : workers)
                if (worker.joinable ())
                    worker.join ();
        }

        std::mutex mutex;
        std::condition_variable cv;
        std::deque<item_t> queue;
        bool stopping = false;
        std::vector<std::thread> workers;
    };

    struct async_request_task_t : fw::task_t<echo_reply_t>
    {
        fw::task_t<void> admission;
        async_request_task_t (fw::task_t<echo_reply_t> reply, fw::task_t<void> admitted_task) :
            fw::task_t<echo_reply_t> (std::move (reply)), admission (std::move (admitted_task))
        {
        }
        fw::task_t<void> admitted () { return std::move (admission); }
    };

    async_peer_t peer (worker_count);
    std::vector<std::atomic<std::uint64_t>> submissions (static_cast<std::size_t> (streams));
    std::once_flag first_submit_once;
    std::thread::id first_submit_thread{};
    std::atomic<std::uint64_t> wrong_thread_submits{0};
    std::vector<echo_request_t> requests;
    std::vector<std::uint64_t> sequences (static_cast<std::size_t> (streams), 0);
    const auto record_submit = [&] (const echo_request_t &dto) {
        const auto tid = std::this_thread::get_id ();
        std::call_once (first_submit_once, [&] { first_submit_thread = tid; });
        if (tid != first_submit_thread)
            wrong_thread_submits.fetch_add (1, std::memory_order_relaxed);
        submissions[static_cast<std::size_t> (dto.client_id)].fetch_add (
          1, std::memory_order_relaxed);
    };
    measurement_t measurement (cfg, true);
    requests.reserve (static_cast<std::size_t> (streams));
    for (int stream = 0; stream < streams; ++stream)
        requests.push_back (measurement.request (stream, 0, true));

    const auto started_at = std::chrono::steady_clock::now ();
    if (direction == direction_t::send) {
        auto submit = [&] (const echo_request_t &dto) {
            record_submit (dto);
            auto admitted = std::make_shared<fw::task_completion_source_t<void>> ();
            auto task = admitted->task ();
            peer.enqueue ({std::move (admitted), nullptr, std::nullopt});
            return task;
        };
        require (measurement
                   .start (trigger ("warmup", "0"),
                           [&, submit] (const loops_t &loops) {
                               start_comparison_streams (loops, measurement, requests, sequences,
                                                         direction_t::send, submit);
                           })
                   .accepted,
                 "comparison async send warmup did not start");
    } else {
        auto submit = [&] (const echo_request_t &dto) {
            record_submit (dto);
            auto admitted = std::make_shared<fw::task_completion_source_t<void>> ();
            auto reply = std::make_shared<fw::task_completion_source_t<echo_reply_t>> ();
            auto admitted_task = admitted->task ();
            auto reply_task = reply->task ();
            auto reply_dto = payload_pattern_t::reply (dto, now_ticks ());
            peer.enqueue ({std::move (admitted), std::move (reply), std::move (reply_dto)});
            return async_request_task_t (std::move (reply_task), std::move (admitted_task));
        };
        require (measurement
                   .start (trigger ("warmup", "0"),
                           [&, submit] (const loops_t &loops) {
                               start_comparison_streams (loops, measurement, requests, sequences,
                                                         direction_t::request, submit);
                           })
                   .accepted,
                 "comparison async request warmup did not start");
    }

    measurement.wait_phase ();
    const auto elapsed = std::chrono::steady_clock::now () - started_at;
    peer.stop ();

    int zero_streams = 0;
    int under_two_streams = 0;
    for (int stream = 0; stream < streams; ++stream) {
        const auto count =
          submissions[static_cast<std::size_t> (stream)].load (std::memory_order_relaxed);
        if (count == 0)
            ++zero_streams;
        if (count < 2)
            ++under_two_streams;
    }
    if (zero_streams > 0)
        throw std::runtime_error ("comparison async " + mode + " fairness failed: "
                                  + std::to_string (zero_streams) + " of "
                                  + std::to_string (streams) + " streams submitted 0 times");
    if (under_two_streams > 0)
        throw std::runtime_error ("comparison async " + mode + " fairness failed: "
                                  + std::to_string (under_two_streams) + " of "
                                  + std::to_string (streams)
                                  + " streams submitted fewer than 2 times");
    if (wrong_thread_submits.load (std::memory_order_relaxed) != 0)
        throw std::runtime_error ("comparison async " + mode + " submitted off app thread "
                                  + std::to_string (wrong_thread_submits.load ()) + " times");
    if (elapsed >= std::chrono::seconds (3))
        throw std::runtime_error ("comparison async " + mode + " phase did not finish on time");
    require (!measurement.has_errors (), "comparison async phase recorded errors");
}

void test_comparison_complete_runs_on_app_thread (direction_t direction)
{
    const std::string mode = direction == direction_t::send ? "send" : "request";
    auto cfg = config ();
    cfg.scenario = "stream-clientserver-comparison";
    cfg.mode = mode;
    cfg.workload.logical_streams = 8;
    cfg.workload.warmup_seconds = 0.05;

    struct thread_probe_error_t : std::exception
    {
        std::atomic<std::thread::id> *app_thread;
        std::atomic<std::uint64_t> *observed;
        std::atomic<std::uint64_t> *off_app_thread;
        thread_probe_error_t (std::atomic<std::thread::id> *app,
                              std::atomic<std::uint64_t> *obs,
                              std::atomic<std::uint64_t> *off) noexcept :
            app_thread (app), observed (obs), off_app_thread (off)
        {
        }
        const char *what () const noexcept override
        {
            const auto tid = std::this_thread::get_id ();
            observed->fetch_add (1, std::memory_order_relaxed);
            if (tid != app_thread->load (std::memory_order_acquire))
                off_app_thread->fetch_add (1, std::memory_order_relaxed);
            return "thread-probe";
        }
    };

    struct probe_send_awaitable_t
    {
        fw::task_t<void> task;
        std::atomic<std::thread::id> *app_thread;
        std::atomic<std::uint64_t> *observed;
        std::atomic<std::uint64_t> *off_app_thread;

        bool await_ready () const noexcept { return task.await_ready (); }
        template <typename TPromise>
        void await_suspend (std::coroutine_handle<TPromise> continuation)
        {
            task.await_suspend (continuation);
        }
        void await_resume ()
        {
            task.await_resume ();
            throw thread_probe_error_t (app_thread, observed, off_app_thread);
        }
    };

    struct probe_request_awaitable_t
    {
        fw::task_t<echo_reply_t> reply_task;
        fw::task_t<void> admission;
        std::atomic<std::thread::id> *app_thread;
        std::atomic<std::uint64_t> *observed;
        std::atomic<std::uint64_t> *off_app_thread;

        bool await_ready () const noexcept { return reply_task.await_ready (); }
        template <typename TPromise>
        void await_suspend (std::coroutine_handle<TPromise> continuation)
        {
            reply_task.await_suspend (continuation);
        }
        echo_reply_t await_resume ()
        {
            (void) reply_task.await_resume ();
            throw thread_probe_error_t (app_thread, observed, off_app_thread);
        }
        fw::task_t<void> admitted () { return std::move (admission); }
    };

    struct async_fail_peer_t
    {
        struct item_t
        {
            std::shared_ptr<fw::task_completion_source_t<void>> admitted;
            std::shared_ptr<fw::task_completion_source_t<echo_reply_t>> reply;
            std::optional<echo_reply_t> reply_dto;
        };
        explicit async_fail_peer_t ()
        {
            for (int i = 0; i < 4; ++i) {
                workers.emplace_back ([this] {
                    while (true) {
                        item_t item;
                        {
                            std::unique_lock lock (mutex);
                            cv.wait (lock, [this] { return stopping || !queue.empty (); });
                            if (queue.empty ())
                                return;
                            item = std::move (queue.front ());
                            queue.pop_front ();
                        }
                        if (item.admitted)
                            item.admitted->complete (fw::result_t<void>::success ());
                        if (item.reply)
                            item.reply->complete (
                              fw::result_t<echo_reply_t>::success (std::move (*item.reply_dto)));
                    }
                });
            }
        }
        ~async_fail_peer_t () { stop (); }
        void enqueue (item_t item)
        {
            {
                std::lock_guard lock (mutex);
                queue.push_back (std::move (item));
            }
            cv.notify_one ();
        }
        void stop ()
        {
            {
                std::lock_guard lock (mutex);
                if (stopping)
                    return;
                stopping = true;
            }
            cv.notify_all ();
            for (auto &w : workers)
                if (w.joinable ())
                    w.join ();
        }
        std::mutex mutex;
        std::condition_variable cv;
        std::deque<item_t> queue;
        bool stopping = false;
        std::vector<std::thread> workers;
    };

    std::atomic<std::thread::id> app_thread{};
    std::once_flag app_once;
    std::atomic<std::uint64_t> observed{0};
    std::atomic<std::uint64_t> off_app_thread{0};

    async_fail_peer_t peer;
    measurement_t measurement (cfg, true);
    std::vector<echo_request_t> requests;
    std::vector<std::uint64_t> sequences (static_cast<std::size_t> (*cfg.workload.logical_streams),
                                          0);
    for (int s = 0; s < *cfg.workload.logical_streams; ++s)
        requests.push_back (measurement.request (s, 0, true));

    const auto record_app_thread = [&] {
        std::call_once (app_once,
                        [&] { app_thread.store (std::this_thread::get_id (),
                                                std::memory_order_release); });
    };

    if (direction == direction_t::send) {
        auto submit = [&] (const echo_request_t &) {
            record_app_thread ();
            auto admitted = std::make_shared<fw::task_completion_source_t<void>> ();
            auto task = admitted->task ();
            peer.enqueue ({std::move (admitted), nullptr, std::nullopt});
            return probe_send_awaitable_t{std::move (task), &app_thread, &observed,
                                          &off_app_thread};
        };
        require (measurement
                   .start (trigger ("warmup", "0"),
                           [&, submit] (const loops_t &loops) {
                               start_comparison_streams (loops, measurement, requests, sequences,
                                                         direction_t::send, submit);
                           })
                   .accepted,
                 "comparison completion thread send warmup did not start");
    } else {
        auto submit = [&] (const echo_request_t &dto) {
            record_app_thread ();
            auto admitted = std::make_shared<fw::task_completion_source_t<void>> ();
            auto reply = std::make_shared<fw::task_completion_source_t<echo_reply_t>> ();
            auto admitted_task = admitted->task ();
            auto reply_task = reply->task ();
            auto reply_dto = payload_pattern_t::reply (dto, now_ticks ());
            peer.enqueue ({std::move (admitted), std::move (reply), std::move (reply_dto)});
            return probe_request_awaitable_t{std::move (reply_task), std::move (admitted_task),
                                             &app_thread, &observed, &off_app_thread};
        };
        require (measurement
                   .start (trigger ("warmup", "0"),
                           [&, submit] (const loops_t &loops) {
                               start_comparison_streams (loops, measurement, requests, sequences,
                                                         direction_t::request, submit);
                           })
                   .accepted,
                 "comparison completion thread request warmup did not start");
    }

    measurement.wait_phase ();
    peer.stop ();

    require (observed.load (std::memory_order_relaxed) > 0,
             ("comparison " + mode + " thread probe did not observe complete_operation").c_str ());
    if (off_app_thread.load (std::memory_order_relaxed) != 0)
        throw std::runtime_error ("comparison " + mode
                                  + " called complete_operation off app thread "
                                  + std::to_string (off_app_thread.load ()) + " of "
                                  + std::to_string (observed.load ()) + " times");
}

void test_comparison_request_timeout_uses_phase_deadline_and_issued ()
{
    auto cfg = config ();
    cfg.scenario = "stream-clientserver-comparison";
    cfg.mode = "request";
    cfg.workload.logical_streams = 2;
    cfg.workload.warmup_seconds = 0.05;
    cfg.workload.drain_timeout_ms = 200;
    measurement_t measurement (cfg, true);
    std::vector<echo_request_t> requests;
    std::vector<std::uint64_t> sequences (2, 0);
    for (int s = 0; s < 2; ++s)
        requests.push_back (measurement.request (s, 0, true));

    struct immediate_request_task_t : fw::task_t<echo_reply_t>
    {
        explicit immediate_request_task_t (echo_reply_t reply) :
            fw::task_t<echo_reply_t> (fw::result_t<echo_reply_t>::success (std::move (reply)))
        {
        }
        fw::task_t<void> admitted ()
        {
            return fw::task_t<void> (fw::result_t<void>::success ());
        }
    };

    std::atomic<std::uint64_t> received_issued{0};
    std::atomic<std::uint64_t> missing_issued{0};
    std::atomic<std::uint64_t> issued_mismatch{0};

    auto record_issued = [&] (std::int64_t issued, const echo_request_t &dto) {
        received_issued.fetch_add (1, std::memory_order_relaxed);
        if (issued != parse_i64 (dto.sent_ticks))
            issued_mismatch.fetch_add (1, std::memory_order_relaxed);
    };

    auto submit = [&] (const echo_request_t &dto, auto... extra) {
        if constexpr (sizeof...(extra) == 1)
            (record_issued (extra, dto), ...);
        else
            missing_issued.fetch_add (1, std::memory_order_relaxed);
        return immediate_request_task_t (payload_pattern_t::reply (dto, now_ticks ()));
    };

    require (measurement
               .start (trigger ("warmup", "0"),
                       [&] (const loops_t &loops) {
                           start_comparison_streams (loops, measurement, requests, sequences,
                                                     direction_t::request, submit);
                       })
               .accepted,
             "comparison deadline warmup did not start");
    measurement.wait_phase ();

    require (missing_issued.load () == 0 && received_issued.load () > 0,
             "comparison request submit must receive lane-head issued tick for §5.2 deadline");
    require (issued_mismatch.load () == 0,
             "comparison request issued tick did not match dto.sent_ticks");
    // The scenario computes the §5.2 timeout from this tick (remaining_timeout_from); a constant
    // drain timeout or a second clock read would not need it.
}

void test_concurrent_snapshot_monotonic ()
{
    auto cfg = config ();
    cfg.workload.warmup_seconds = 0.01;
    cfg.workload.duration_seconds = 5.0;
    measurement_t measurement (cfg, true);
    require (measurement.start (trigger ("warmup", "0"), {}).accepted, "warmup did not start");
    measurement.wait_phase ();
    const auto [reset, status] =
      measurement.reset (reset_request_t{"test-run", "cpp-perf-contract-test", "1"}, {});
    require (status == 200 && reset.at ("ok").get<bool> (), "snapshot reset failed");
    require (measurement.start (trigger ("measured", "1"), {}).accepted,
             "snapshot measured failed");

    constexpr int threads = 6;
    constexpr int ops_per_thread = 1000;
    std::atomic<int> finished{0};
    std::vector<std::thread> workers;
    workers.reserve (threads);
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back ([&, t] {
            const auto req = measurement.request (t, 1);
            for (int i = 0; i < ops_per_thread; ++i) {
                std::int64_t started = 0;
                if (!measurement.begin_operation (started, direction_t::request))
                    continue;
                {
                    const handler_scope_t scope (measurement);
                    measurement.record_reply (req);
                }
                const auto completed = std::min (started + static_cast<std::int64_t> (i + 1),
                                                 measurement.end_ticks () - 1);
                (void) measurement.complete_operation (started, nullptr, completed);
            }
            finished.fetch_add (1, std::memory_order_release);
        });
    }

    std::uint64_t prev_sent = 0, prev_completed = 0, prev_reply = 0, prev_hist = 0;
    const auto check_monotonic = [&] {
        const auto snap = measured_snapshot (measurement);
        const auto &m = snap.at ("metrics");
        const auto &h = snap.at ("histograms").at ("latencyMs");
        const auto sent = parse_u64 (m.at ("messages.sent").get<std::string> ());
        const auto completed = parse_u64 (m.at ("messages.completed").get<std::string> ());
        const auto reply = parse_u64 (m.at ("applicationMessages.reply").get<std::string> ());
        const auto hist_count = parse_u64 (h.at ("count").get<std::string> ());
        require (sent >= prev_sent, "snapshot sent went backwards");
        require (completed >= prev_completed, "snapshot completed went backwards");
        require (reply >= prev_reply, "snapshot reply went backwards");
        require (hist_count >= prev_hist, "snapshot histogram count went backwards");
        require (hist_count == completed, "snapshot tore histogram count vs completed");
        require (sent >= completed, "snapshot saw more completed than sent");
        prev_sent = sent;
        prev_completed = completed;
        prev_reply = reply;
        prev_hist = hist_count;
        return snap;
    };

    while (finished.load (std::memory_order_acquire) < threads)
        (void) check_monotonic ();
    for (auto &w : workers)
        w.join ();

    const auto final_snap = check_monotonic ();
    const auto expected = static_cast<std::uint64_t> (threads) * ops_per_thread;
    const auto &m = final_snap.at ("metrics");
    const auto &h = final_snap.at ("histograms").at ("latencyMs");
    require (m.at ("messages.sent") == dec (expected), "snapshot final sent mismatch");
    require (m.at ("messages.completed") == dec (expected), "snapshot final completed mismatch");
    require (m.at ("applicationMessages.reply") == dec (expected), "snapshot final reply mismatch");
    require (m.at ("messages.inflightAtEnd") == "0", "snapshot final inflightAtEnd must be 0");
    require (h.at ("count") == dec (expected), "snapshot final histogram count mismatch");
    std::uint64_t bucket_sum = parse_u64 (h.at ("overflow").get<std::string> ());
    for (const auto &c : h.at ("counts"))
        bucket_sum += parse_u64 (c.get<std::string> ());
    require (bucket_sum == expected, "snapshot final histogram bucket sum mismatch");
}

void test_warmup_waits_for_operations_and_handlers ()
{
    for (const auto [pending_operation, handler_last] :
         {std::pair{false, true}, std::pair{true, true}, std::pair{true, false}}) {
        auto cfg = config ();
        cfg.workload.warmup_seconds = 0.05;
        measurement_t measurement (cfg, true);
        std::promise<void> entered;
        std::int64_t started = 0;
        require (measurement
                   .start (trigger ("warmup", "0"),
                           [&] (const loops_t &) {
                               measurement.handler_enter ();
                               if (pending_operation)
                                   require (measurement.begin_operation (started),
                                            "warmup operation did not start");
                               entered.set_value ();
                           })
                   .accepted,
                 "warmup did not start");
        entered.get_future ().get ();
        std::this_thread::sleep_for (std::chrono::milliseconds (80));
        if (pending_operation) {
            if (handler_last)
                measurement.complete_operation (started);
            else
                measurement.handler_exit ();
        }
        const bool completed = measurement.phase () == "complete";
        const auto [before, status] =
          measurement.reset (reset_request_t{"test-run", "cpp-perf-contract-test", "1"}, {});
        if (pending_operation && !handler_last)
            measurement.complete_operation (started);
        else
            measurement.handler_exit ();
        measurement.wait_phase ();
        require (!completed, "warmup completed with unfinished work and reset rejected it");
        require (status != 200 && !before.at ("ok").get<bool> (), "reset accepted unfinished work");
        require (
          measurement.reset (reset_request_t{"test-run", "cpp-perf-contract-test", "1"}, {}).second
            == 200,
          "drained warmup reset failed");
    }
}

void test_phase_deadlines ()
{
    auto cfg = config ();
    cfg.workload.drain_timeout_ms = 100;
    cfg.workload.setup_timeout_ms = 100;
    measurement_t measurement (cfg, true);
    require (measurement.call_timeout ()
               == std::chrono::milliseconds (cfg.workload.setup_timeout_ms),
             "setup calls must use the setup timeout");
    require (measurement.start (trigger ("warmup", "0"), {}).accepted, "warmup did not start");
    const auto deadline = measurement.call_deadline_ticks ();
    require (deadline == measurement.end_ticks () + 100'000'000,
             "deadline must equal phase end plus drain");
    std::this_thread::sleep_for (std::chrono::milliseconds (2));
    require (measurement.call_deadline_ticks () == deadline,
             "later submissions must share the phase deadline");
    require (measurement.call_timeout (true) - measurement.call_timeout ()
               >= std::chrono::milliseconds (99),
             "the driver must receive an additional drain interval");
    measurement.wait_phase ();
}

void test_echo_handler_reset_epoch ()
{
    measurement_t measurement (config (), false);
    require (measurement.start (trigger ("warmup", "0"), {}).accepted, "warmup did not start");
    measurement.wait_phase ();
    const auto reset_to = [&] (const char *sequence) {
        return measurement.reset (reset_request_t{"test-run", "cpp-perf-contract-test", sequence}, {})
          .second;
    };
    require (reset_to ("1") == 200, "first reset failed");
    auto request = measurement.request (0, 1);
    {
        const handler_scope_t scope (measurement);
        require (reset_to ("2") == 409, "reset changed the epoch of a running handler");
        scope.validate_echo (request);
    }
    require (reset_to ("2") == 200, "reset after handler exit failed");
    const handler_scope_t scope (measurement);
    bool rejected = false;
    try {
        scope.validate_echo (request);
    }
    catch (const validation_error_t &error) {
        rejected = error.kind () == "PhaseMismatch";
    }
    require (rejected, "handler accepted a stale measured resetSeq");
    request.reset_seq = "2";
    scope.validate_echo (request);
}

void test_terminal_window_and_inflight_accounting (const char *scenario)
{
    auto cfg = config ();
    cfg.scenario = scenario;
    measurement_t measurement (cfg, true);
    require (!measured_snapshot (measurement).at ("metrics").contains ("load.inflightPerStream"),
             "the removed load window must not appear in the result schema");
    require (measured_snapshot (measurement).at ("metrics").at ("messages.inflightAtEnd") == "0",
             "inflightAtEnd must be numeric before the measured window");
    require (measurement.start (trigger ("warmup", "0"), {}).accepted, "warmup did not start");
    measurement.wait_phase ();
    const auto [reset, status] =
      measurement.reset (reset_request_t{"test-run", "cpp-perf-contract-test", "1"}, {});
    require (status == 200 && reset.at ("ok").get<bool> (), "reset did not advance to measured");
    require (measurement.start (trigger ("measured", "1"), {}).accepted,
             "measured phase did not start");

    std::int64_t inside = 0, after = 0;
    require (measurement.begin_operation (inside), "inside-window operation was rejected");
    require (measured_snapshot (measurement).at ("metrics").at ("load.inflight.max") == "1",
             "observed outstanding work must be reported without a configured window");
    require (measurement.complete_operation (inside, nullptr, inside + 1),
             "an unsealed success before endTicks must return true");
    require (measurement.begin_operation (after),
             "late-terminal operation was rejected before the end");
    require (!measurement.complete_operation (after, nullptr, measurement.end_ticks ()),
             "a terminal at or after endTicks must return false");
    measurement.wait_phase ();

    const auto snapshot = measured_snapshot (measurement);
    const auto &metrics = snapshot.at ("metrics");
    const auto mean = metrics.at ("load.inflight.mean").get<double> ();
    require (mean > 0 && mean <= 1, "mean in-flight count must include the occupied part of the window");
    require (metrics.at ("messages.sent") == "2", "both started operations must be sent");
    require (metrics.at ("messages.completed") == "1",
             "only terminalTicks < endTicks may complete");
    require (metrics.contains ("messages.inflightAtEnd")
               && metrics.at ("messages.inflightAtEnd") == "1",
             "a terminal after endTicks belongs in inflightAtEnd");
    require (snapshot.at ("histograms").at ("latencyMs").at ("count") == "1",
             "late terminal must not enter the measured latency histogram");
    require (!measurement.complete_operation (after, nullptr, after + 1),
             "a sealed measurement must reject later success");
    require (measured_snapshot (measurement).at ("metrics").at ("messages.inflightAtEnd") == "1",
             "a commit after sealing must leave the end-of-window balance unchanged");
}

std::exception_ptr system_error (std::errc code)
{
    try {
        throw std::system_error (std::make_error_code (code));
    }
    catch (...) {
        return std::current_exception ();
    }
}

void test_driver_latency_uses_result_window ()
{
    measurement_t measurement (config (), true);
    scenario_metrics_t metrics (measurement);
    metrics.latency ("driverLatencyMs", "driver.latency");
    require (measurement.start (trigger ("warmup", "0"), {}).accepted, "warmup did not start");
    measurement.wait_phase ();
    const auto [reset, status] =
      measurement.reset (reset_request_t{"test-run", "cpp-perf-contract-test", "1"}, {});
    require (status == 200, "driver reset failed");
    require (measurement.start (trigger ("measured", "1"), {}).accepted, "measured did not start");
    const auto began = measurement.start_ticks ();
    const auto ended = measurement.end_ticks ();
    metrics.record ("driverLatencyMs", began, began + 1, began - 1);
    metrics.record ("driverLatencyMs", began, began + 1, ended - 1);
    metrics.record ("driverLatencyMs", began, began + 2, ended);
    const auto snapshot = measured_snapshot (measurement);
    require (snapshot.at ("histograms").at ("driverLatencyMs").at ("count") == "1",
             "driver latency is admitted only by the result time window");
}

void test_public_error_classification ()
{
    measurement_t measurement (config (), true);
    require (measurement.start (trigger ("warmup", "0"), {}).accepted, "warmup did not start");
    measurement.wait_phase ();
    const auto [reset, status] =
      measurement.reset (reset_request_t{"test-run", "cpp-perf-contract-test", "1"}, {});
    require (status == 200 && reset.at ("ok").get<bool> (), "reset did not advance to measured");
    require (measurement.start (trigger ("measured", "1"), {}).accepted,
             "measured phase did not start");

    std::int64_t timeout = 0, cancelled = 0, invalid = 0, unrelated = 0;
    require (measurement.begin_operation (timeout), "timeout operation was rejected");
    measurement.complete_operation (timeout, system_error (std::errc::timed_out), timeout + 1);
    require (measurement.begin_operation (cancelled), "cancelled operation was rejected");
    measurement.complete_operation (cancelled, system_error (std::errc::operation_canceled),
                                    cancelled + 1);
    require (measurement.begin_operation (invalid), "invalid-operation case was rejected");
    measurement.complete_operation (
      invalid,
      std::make_exception_ptr (fw::framework_exception_t (
        fw::framework_error_kind_t::invalid_operation, "public invalid operation")),
      invalid + 1);
    require (measurement.begin_operation (unrelated), "unrelated system-error case was rejected");
    measurement.complete_operation (unrelated, system_error (std::errc::operation_not_permitted),
                                    unrelated + 1);
    measurement.wait_phase ();

    const auto snapshot = measured_snapshot (measurement);
    const auto &metrics = snapshot.at ("metrics");
    require (metrics.at ("messages.timeout") == "1", "timed_out must be timeout");
    require (metrics.at ("messages.cancelled") == "1", "operation_canceled must be cancelled");
    require (metrics.at ("messages.failed") == "2",
             "Framework InvalidOperation and unrelated errors must stay failed");
}

void test_multithreaded_accounting_exact_sum ()
{
    auto cfg = config ();
    cfg.workload.warmup_seconds = 0.01;
    cfg.workload.duration_seconds = 5.0;
    measurement_t measurement (cfg, true);
    require (measurement.start (trigger ("warmup", "0"), {}).accepted, "warmup did not start");
    measurement.wait_phase ();
    const auto [reset, status] =
      measurement.reset (reset_request_t{"test-run", "cpp-perf-contract-test", "1"}, {});
    require (status == 200 && reset.at ("ok").get<bool> (), "mt reset failed");
    require (measurement.start (trigger ("measured", "1"), {}).accepted, "mt measured failed");

    constexpr int threads = 8;
    constexpr int ops_per_thread = 2000;
    std::atomic<std::uint64_t> accepted_starts{0};
    std::atomic<std::uint64_t> counted_completes{0};
    std::atomic<std::uint64_t> expected_sum_ns{0};
    std::atomic<std::uint64_t> expected_max_ns{0};
    std::vector<std::thread> workers;
    workers.reserve (threads);
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back ([&, t] {
            std::uint64_t local_sum = 0;
            std::uint64_t local_max = 0;
            const auto req = measurement.request (t, 1);
            for (int i = 0; i < ops_per_thread; ++i) {
                std::int64_t started = 0;
                const auto dir = (i % 2 == 0) ? direction_t::request : direction_t::send;
                if (!measurement.begin_operation (started, dir))
                    continue;
                accepted_starts.fetch_add (1, std::memory_order_relaxed);
                {
                    const handler_scope_t scope (measurement);
                    measurement.record_reply (req);
                }
                const std::uint64_t elapsed = static_cast<std::uint64_t> ((t * 100 + i % 1000) * 100 + 1);
                const std::int64_t completed = std::min (started + static_cast<std::int64_t> (elapsed),
                                                         measurement.end_ticks () - 1);
                if (measurement.complete_operation (started, nullptr, completed)) {
                    counted_completes.fetch_add (1, std::memory_order_relaxed);
                    const auto actual_elapsed = static_cast<std::uint64_t> (completed - started);
                    local_sum += actual_elapsed;
                    local_max = std::max (local_max, actual_elapsed);
                }
            }
            expected_sum_ns.fetch_add (local_sum, std::memory_order_relaxed);
            auto cur = expected_max_ns.load (std::memory_order_relaxed);
            while (local_max > cur
                   && !expected_max_ns.compare_exchange_weak (cur, local_max,
                                                              std::memory_order_relaxed)) {
            }
        });
    }
    for (auto &w : workers)
        w.join ();

    const auto expected = static_cast<std::uint64_t> (threads) * ops_per_thread;
    require (accepted_starts.load () == expected, "mt test window ended too early");
    require (counted_completes.load () == expected, "not all mt operations counted");
    const auto snapshot = measured_snapshot (measurement);
    const auto &metrics = snapshot.at ("metrics");
    const auto &hist = snapshot.at ("histograms").at ("latencyMs");
    require (metrics.at ("messages.sent") == dec (expected), "mt sent mismatch");
    require (metrics.at ("messages.completed") == dec (expected), "mt completed mismatch");
    require (metrics.at ("messages.inflightAtEnd") == "0", "mt inflightAtEnd must be 0");
    require (metrics.at ("applicationMessages.request") == dec (expected / 2),
             "mt request direction mismatch");
    require (metrics.at ("applicationMessages.send") == dec (expected / 2),
             "mt send direction mismatch");
    require (metrics.at ("applicationMessages.reply") == dec (expected),
             "mt reply direction mismatch");
    require (hist.at ("count") == dec (expected), "mt histogram count mismatch");
    require (hist.at ("sumNs") == dec (expected_sum_ns.load ()), "mt histogram sumNs mismatch");
    require (hist.at ("maxNs") == dec (expected_max_ns.load ()), "mt histogram maxNs mismatch");
    const auto peak = parse_u64 (metrics.at ("load.inflight.max").get<std::string> ());
    require (peak >= 1 && peak <= threads, "mt inflight.max out of bounds");
    const auto mean = metrics.at ("load.inflight.mean").get<double> ();
    require (mean > 0 && mean <= threads, "mt inflight.mean out of bounds");
    require (snapshot.at ("runtimeMetrics").at ("activeHandlers").at ("value") == "0",
             "mt activeHandlers must be 0");
}

void test_boundary_completion_not_lost_or_double_counted ()
{
    auto cfg = config ();
    cfg.workload.warmup_seconds = 0.01;
    cfg.workload.duration_seconds = 0.08;
    measurement_t measurement (cfg, true);
    require (measurement.start (trigger ("warmup", "0"), {}).accepted, "warmup did not start");
    measurement.wait_phase ();
    const auto [reset, status] =
      measurement.reset (reset_request_t{"test-run", "cpp-perf-contract-test", "1"}, {});
    require (status == 200, "boundary reset failed");
    require (measurement.start (trigger ("measured", "1"), {}).accepted,
             "boundary measured failed");

    constexpr int threads = 6;
    std::atomic<std::uint64_t> returned_true{0};
    std::vector<std::thread> workers;
    workers.reserve (threads);
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back ([&] {
            while (true) {
                std::int64_t started = 0;
                if (!measurement.begin_operation (started))
                    break;
                std::this_thread::yield ();
                if (measurement.complete_operation (started))
                    returned_true.fetch_add (1, std::memory_order_relaxed);
            }
        });
    }
    measurement.wait_phase ();
    for (auto &w : workers)
        w.join ();

    const auto snapshot = measured_snapshot (measurement);
    const auto &metrics = snapshot.at ("metrics");
    const auto &hist = snapshot.at ("histograms").at ("latencyMs");
    const auto sent = parse_u64 (metrics.at ("messages.sent").get<std::string> ());
    const auto completed = parse_u64 (metrics.at ("messages.completed").get<std::string> ());
    const auto failed = parse_u64 (metrics.at ("messages.failed").get<std::string> ());
    const auto timeout = parse_u64 (metrics.at ("messages.timeout").get<std::string> ());
    const auto cancelled = parse_u64 (metrics.at ("messages.cancelled").get<std::string> ());
    const auto inflight = parse_u64 (metrics.at ("messages.inflightAtEnd").get<std::string> ());
    require (sent > 0, "boundary test must send operations");
    require (completed == returned_true.load (),
             "completed count must exactly match true returns from complete_operation");
    require (sent == completed + failed + timeout + cancelled + inflight,
             "cohort balance broken across phase end");
    require (parse_u64 (hist.at ("count").get<std::string> ()) == completed,
             "histogram count must match completed");
    std::uint64_t bucket_sum = parse_u64 (hist.at ("overflow").get<std::string> ());
    for (const auto &c : hist.at ("counts"))
        bucket_sum += parse_u64 (c.get<std::string> ());
    require (bucket_sum == completed, "histogram bucket sum must equal completed");
}

void test_drain_waiter_always_wakes_on_last_completion ()
{
    for (int round = 0; round < 16; ++round) {
        auto cfg = config ();
        cfg.workload.warmup_seconds = 0.01;
        measurement_t measurement (cfg, true);
        constexpr int threads = 4;
        std::promise<void> started_all;
        std::atomic<int> ready{0};
        std::vector<std::int64_t> starts (threads, 0);
        require (measurement
                   .start (trigger ("warmup", "0"),
                           [&] (const loops_t &) {
                               for (int t = 0; t < threads; ++t) {
                                   measurement.handler_enter ();
                                   require (measurement.begin_operation (starts[t]),
                                            "drain op did not start");
                               }
                               started_all.set_value ();
                           })
                   .accepted,
                 "drain warmup did not start");
        started_all.get_future ().get ();
        std::this_thread::sleep_for (std::chrono::milliseconds (25));
        std::vector<std::thread> finishers;
        for (int t = 0; t < threads; ++t) {
            finishers.emplace_back ([&, t, round] {
                if ((t + round) % 2 == 0) {
                    measurement.complete_operation (starts[t]);
                    std::this_thread::yield ();
                    measurement.handler_exit ();
                } else {
                    measurement.handler_exit ();
                    std::this_thread::yield ();
                    measurement.complete_operation (starts[t]);
                }
                ready.fetch_add (1, std::memory_order_release);
            });
        }
        measurement.wait_phase ();
        for (auto &f : finishers)
            f.join ();
        require (ready.load (std::memory_order_acquire) == threads, "drain woke early");
        require (
          measurement.reset (reset_request_t{"test-run", "cpp-perf-contract-test", "1"}, {}).second
            == 200,
          "reset after drain failed");
        require (measurement.active_handlers () == 0, "active_handlers not zero after drain");
    }
}

void test_histogram_matches_linear_scan_with_boundaries ()
{
    const auto &bounds_ns = histogram_bounds_ns ();
    require (!bounds_ns.empty (), "bounds must not be empty");
    std::vector<std::int64_t> samples{0, 1};
    for (const auto b : bounds_ns) {
        if (b > 0)
            samples.push_back (b - 1);
        samples.push_back (b);
        samples.push_back (b + 1);
    }
    samples.push_back (bounds_ns.back () + 1000);

    std::vector<std::uint64_t> expected_counts (bounds_ns.size (), 0);
    std::uint64_t expected_overflow = 0, expected_count = 0, expected_max = 0;
    unsigned __int128 expected_sum = 0;
    histogram_t actual, part_a, part_b;
    for (std::size_t i = 0; i < samples.size (); ++i) {
        const auto s = samples[i];
        actual.record (s);
        if (i % 2 == 0)
            part_a.record (s);
        else
            part_b.record (s);
        ++expected_count;
        std::size_t bucket = 0;
        while (bucket < bounds_ns.size () && s > bounds_ns[bucket])
            ++bucket;
        if (bucket == bounds_ns.size ())
            ++expected_overflow;
        else
            ++expected_counts[bucket];
        expected_sum += static_cast<unsigned __int128> (s);
        expected_max = std::max (expected_max, static_cast<std::uint64_t> (s));
    }

    part_a.merge (part_b);
    for (const auto &h : {actual.snapshot (), part_a.snapshot ()}) {
        require (h.at ("count") == dec (expected_count), "hist count mismatch");
        require (h.at ("overflow") == dec (expected_overflow), "hist overflow mismatch");
        require (h.at ("sumNs") == dec (expected_sum), "hist sumNs mismatch");
        require (h.at ("maxNs") == dec (expected_max), "hist maxNs mismatch");
        const auto &counts = h.at ("counts");
        require (counts.size () == expected_counts.size (), "hist bucket size mismatch");
        for (std::size_t i = 0; i < expected_counts.size (); ++i)
            require (counts.at (i) == dec (expected_counts[i]), "hist bucket mismatch");
    }
    part_a.clear ();
    require (part_a.count () == 0 && part_a.snapshot ().at ("maxNs").is_null (),
             "hist clear failed");
}

void test_histogram_percentile_cap ()
{
    histogram_t histogram;
    histogram.record (2'250'000);
    json metrics = json::object (), histograms = json::object (), reasons = json::object ();
    histogram.export_to ("latencyMs", "latency", metrics, histograms, reasons);
    require (metrics.at ("latency.p50Ms") == 2.25,
             "nearest-rank percentile must not exceed the exact observed maximum");
    require (histograms.at ("latencyMs").value ("percentileMethod", std::string ())
               == "nearest-rank-bucket-upper-bound-capped-by-max",
             "histogram metadata must describe the capped percentile");
}

void test_removed_unique_delivery_metric ()
{
    measurement_t measurement (config (), true);
    require (!measured_snapshot (measurement).at ("metrics").contains ("fanout.uniqueDelivered"),
             "the removed uniqueDelivered metric must not appear in a baseline snapshot");

    json snapshot{{"metrics", json::object ()},
                  {"histograms", json::object ()},
                  {"nullReasons", json::object ()}};
    fanout_metrics::apply_common (snapshot, true);
    require (!snapshot.at ("metrics").contains ("fanout.uniqueDelivered"),
             "the removed uniqueDelivered metric must not appear in a fanout snapshot");
}

void test_return_spot_address ()
{
    auto cfg = config ();
    cfg.spot_ids = {"spot-0", "spot-1"};
    measurement_t measurement (cfg, false);
    auto request = measurement.request (1, 1, true);
    request.return_spot_id = "spot-0";
    bool rejected = false;
    try {
        measurement.validate_request (request, std::nullopt,
                                      cfg.spot_ids[request.client_id % cfg.spot_ids.size ()]);
    }
    catch (const validation_error_t &) {
        rejected = true;
    }
    require (rejected, "a present but wrong return SpotId must be rejected");
    request.return_spot_id = "spot-1";
    measurement.validate_request (request, std::nullopt,
                                  cfg.spot_ids[request.client_id % cfg.spot_ids.size ()]);

    role_t role (cfg, false);
    fw::route_client_t route;
    s2s_return_to_spot_handler_t handler (role, route);
    request.return_spot_id = "spot-0";
    const auto handled = handler.handle (request).result ();
    require (!handled.has_value (),
             "Channel target must reject a wrong return SpotId before sending");
    const auto errors = role.measurement.error_evidence ();
    require (!errors.empty () && errors.back ().at ("harnessKind") == "IdentityMismatch",
             "Channel target must classify the wrong return SpotId as IdentityMismatch");
}

void test_subscriber_entry_time_survives_snapshot ()
{
    auto cfg = config ();
    cfg.role = "subscriber-server";
    cfg.role_instance = 0;
    cfg.source = false;
    role_t role (cfg, false);
    const auto directory = std::filesystem::temp_directory_path ()
                           / ("cpp-perf-receipts-" + std::to_string (now_ticks ()));
    std::filesystem::create_directory (directory);
    fanout_receipts_t receipts (role, directory.string ());
    require (role.measurement.start (trigger ("warmup", "0"), {}).accepted, "warmup did not start");
    role.measurement.wait_phase ();
    const auto [reset, status] =
      role.measurement.reset (reset_request_t{"test-run", "cpp-perf-contract-test", "1"}, {});
    require (status == 200, "subscriber reset failed");
    require (role.measurement.start (trigger ("measured", "1"), {}).accepted,
             "measured did not start");
    const auto entry = now_ticks ();
    publish_event_t event;
    event.run_id = cfg.run_id;
    event.cell_id = cfg.cell_id;
    event.phase = "measured";
    event.reset_seq = "1";
    event.sequence = "1";
    event.topic = fanout_topic;
    event.clock_domain_id = clock_domain ();
    event.sent_ticks = dec (entry);
    event.payload = role.measurement.pattern ().base64 ();
    role.measurement.wait_phase ();
    role.measurement.set_final_snapshot (true);
    (void) role.measurement.snapshot (json::object ());
    receipts.record (event, entry);
    receipts.record (event, entry);
    receipts.record (event, role.measurement.end_ticks () + 1);
    event.sequence = "2";
    receipts.record (event, role.measurement.end_ticks () + 1);
    role.measurement.set_final_snapshot (false);
    const auto snapshot = role.measurement.snapshot (json::object ());
    require (snapshot.at ("runtimeMetrics").at ("fanoutReceipts").at ("value").at ("uniqueInWindow")
               == "1",
             "a handler entry inside the window must count after snapshot");
    require (snapshot.at ("metrics").at ("fanout.duplicateEvents") == "2",
             "repeated measured events are duplicates even outside the window");
    require (
      snapshot.at ("runtimeMetrics").at ("fanoutReceipts").at ("value").at ("measuredEventsSeen")
        == "2",
      "seen includes first receipt inside and first receipt outside the window");
    require (
      snapshot.at ("runtimeMetrics").at ("fanoutReceipts").at ("value").at ("measuredOutsideWindow")
        == "1",
      "a first-seen event after endTicks is outside the window");
    std::filesystem::remove_all (directory);
}

void test_correlation_releases_request_after_close ()
{
    auto cfg = config ();
    cfg.workload.drain_timeout_ms = 100;
    cfg.workload.setup_timeout_ms = 100;
    measurement_t measurement (cfg, true);
    scenario_metrics_t metrics (measurement);
    send_send_correlation_t correlations (measurement, metrics);
    const auto request = measurement.request (0, 1, true);
    const auto entry = correlations.register_request (request, parse_i64 (request.sent_ticks));
    correlations.reply (payload_pattern_t::reply (request, now_ticks ()));
    const auto [error, completed] = correlations.complete (entry).result ().value ();
    (void) completed;
    require (!error, "valid reply must close correlation successfully");
    require (!entry->request, "closed correlation must release the request DTO");
}

void test_correlation_owner_completes_once ()
{
    auto cfg = config ();
    cfg.workload.drain_timeout_ms = 100;
    cfg.workload.duration_seconds = 0.25;
    measurement_t measurement (cfg, true);
    scenario_metrics_t metrics (measurement);
    send_send_correlation_t correlations (measurement, metrics);
    require (measurement.start (trigger ("warmup", "0"), {}).accepted, "warmup did not start");
    measurement.wait_phase ();
    const auto [reset, status] =
      measurement.reset (reset_request_t{"test-run", "cpp-perf-contract-test", "1"}, {});
    require (status == 200, "correlation reset failed");
    require (measurement.start (trigger ("measured", "1"), {}).accepted, "measured did not start");

    std::int64_t started = 0;
    require (measurement.begin_operation (started, direction_t::send), "correlation did not start");
    auto request = measurement.request (0, 1);
    auto entry = correlations.register_request (request, started);
    correlations.reply (payload_pattern_t::reply (request, now_ticks ()));
    require (measured_snapshot (measurement).at ("metrics").at ("messages.completed") == "0",
             "correlation does not own operation accounting");
    correlations.first_send_ended (entry, nullptr);
    const auto [error, completed] = correlations.complete (entry).result ().value ();
    require (!error && completed == entry->closed_ticks,
             "first valid reply must close with its own time");
    require (entry->started_ticks == started, "correlation must retain the operation start time");
    require (measurement.complete_operation (started, error, completed),
             "owner must count the first success");
    correlations.reply (payload_pattern_t::reply (request, now_ticks ()));
    require (measured_snapshot (measurement).at ("metrics").at ("messages.completed") == "1",
             "duplicate reply must not account a second operation");
    require (measured_snapshot (measurement).at ("metrics").at ("messages.duplicateReply") == "1",
             "duplicate family counter must count");

    std::int64_t raced_started = 0;
    require (measurement.begin_operation (raced_started, direction_t::send),
             "raced correlation did not start");
    auto raced = measurement.request (0, 3);
    auto raced_entry = correlations.register_request (raced, raced_started);
    const auto raced_reply = payload_pattern_t::reply (raced, now_ticks ());
    std::thread first_reply ([&] { correlations.reply (raced_reply); });
    std::thread second_reply ([&] { correlations.reply (raced_reply); });
    first_reply.join ();
    second_reply.join ();
    const auto [raced_error, raced_completed] =
      correlations.complete (raced_entry).result ().value ();
    require (!raced_error
               && measurement.complete_operation (raced_started, raced_error, raced_completed),
             "one raced reply must complete the owner operation");
    require (measured_snapshot (measurement).at ("metrics").at ("messages.completed") == "2",
             "two simultaneous replies must complete one operation once");
    require (measured_snapshot (measurement).at ("metrics").at ("messages.duplicateReply") == "2",
             "the losing simultaneous reply must count as duplicate");

    std::int64_t late_started = 0;
    require (measurement.begin_operation (late_started, direction_t::send),
             "second correlation did not start");
    auto late = measurement.request (0, 2);
    auto late_entry = correlations.register_request (late, late_started);
    require (late_entry->expires_at_ticks == measurement.call_deadline_ticks (),
             "a send/send correlation must expire at the phase call deadline");
    std::this_thread::sleep_for (
      std::chrono::nanoseconds (late_entry->expires_at_ticks - now_ticks ())
      + std::chrono::milliseconds (10));
    correlations.reply (payload_pattern_t::reply (late, now_ticks ()));
    const auto [late_error, late_completed] = correlations.complete (late_entry).result ().value ();
    require (late_error && late_entry->state == send_send_correlation_t::expired,
             "reply at or after deadline must expire");
    require (!measurement.complete_operation (late_started, late_error, late_completed),
             "expiry must not count success");
    correlations.reply (payload_pattern_t::reply (late, now_ticks ()));
    require (measured_snapshot (measurement).at ("metrics").at ("messages.expired") == "1",
             "expiry counter must count");
    require (measured_snapshot (measurement).at ("metrics").at ("messages.lateReply") == "2",
             "both replies after expiry must count as late");
    auto unknown = payload_pattern_t::reply (late, now_ticks ());
    unknown.correlation_id = "unknown";
    correlations.reply (unknown);
    require (measured_snapshot (measurement).at ("metrics").at ("messages.unknownCorrelation")
               == "1",
             "unknown reply counter must count");
    measurement.wait_phase ();
    correlations.reply (payload_pattern_t::reply (request, now_ticks ()));
    correlations.reply (payload_pattern_t::reply (late, now_ticks ()));
    correlations.reply (unknown);
    const auto after_window = measured_snapshot (measurement).at ("metrics");
    require (after_window.at ("messages.duplicateReply") == "3",
             "duplicate counter must continue after window");
    require (after_window.at ("messages.lateReply") == "3",
             "late counter must continue after window");
    require (after_window.at ("messages.unknownCorrelation") == "2",
             "unknown counter must continue after window");
}

void test_readiness_uses_probe_evidence_not_setup_evidence ()
{
    role_t role (config (), true);
    role.objects->set (true, "", json::array ({{{"kind", "actorCreateAndBind"}}}));
    const auto setup_only = role.ready ();
    require (!setup_only.at ("consumersReady").get<bool> (),
             "session actor create/bind evidence alone must not mark consumers ready");
    const bool actor_setup_is_visible =
      std::any_of (setup_only.at ("evidence").begin (), setup_only.at ("evidence").end (),
                   [] (const json &item) {
                       return item.value ("kind", std::string ()) == "actorCreateAndBind";
                   });
    require (
      actor_setup_is_visible,
      "session actor create/bind evidence must remain visible before the relay probe succeeds");
    role.measurement.set_setup_evidence (
      json::array ({{{"kind", "typedProbeRelay"}, {"observedValue", {{"completed", 1}}}}}));
    require (role.ready ().at ("consumersReady").get<bool> (),
             "a successfully completed session relay probe must mark consumers ready");
    role.measurement.set_setup_evidence (json::array ({{{"kind", "warmupMarker"}}}));
    require (role.ready ().at ("consumersReady").get<bool> (),
             "a received subscriber warmup marker must mark consumers ready");
    role.measurement.set_setup_evidence (json::array ({{{"kind", "warmupMarkerPublished"}}}));
    require (role.ready ().at ("consumersReady").get<bool> (),
             "a published fanout warmup marker must preserve publisher readiness");
}

void test_sequence_original_collision ()
{
    const auto path =
      std::filesystem::temp_directory_path ()
      / ("cpp-perf-sequences-"
         + std::to_string (std::chrono::steady_clock::now ().time_since_epoch ().count ())
         + ".json");
    std::error_code ignored;
    std::filesystem::remove (path, ignored);
    write_once (path.string (), json{{"original", 1}});
    bool rejected = false;
    try {
        write_once (path.string (), json{{"original", 2}});
    }
    catch (const std::system_error &) {
        rejected = true;
    }
    std::ifstream file (path);
    const auto original = json::parse (file);
    std::filesystem::remove (path, ignored);
    require (rejected, "a second sequence original must fail instead of replacing the first");
    require (original.at ("original") == 1,
             "a collision must preserve the first sequence original");
}
} // namespace

int main ()
{
    zlink::framework::completion_owner_t completion_owner;
    try {
        comparison_json_reuse ();
        test_terminal_window_and_inflight_accounting ("stream-clientserver-comparison");
        test_terminal_window_and_inflight_accounting ("channel-echo-only");
        test_request_stream_admission_rotation ();
        test_comparison_stream_boundary_and_validation ();
        test_warmup_waits_for_operations_and_handlers ();
        test_phase_deadlines ();
        test_echo_handler_reset_epoch ();
        test_driver_latency_uses_result_window ();
        test_public_error_classification ();
        test_histogram_percentile_cap ();
        test_histogram_matches_linear_scan_with_boundaries ();
        test_multithreaded_accounting_exact_sum ();
        test_concurrent_snapshot_monotonic ();
        test_boundary_completion_not_lost_or_double_counted ();
        test_drain_waiter_always_wakes_on_last_completion ();
        test_removed_unique_delivery_metric ();
        test_return_spot_address ();
        test_subscriber_entry_time_survives_snapshot ();
        test_correlation_releases_request_after_close ();
        test_correlation_owner_completes_once ();
        test_readiness_uses_probe_evidence_not_setup_evidence ();
        test_sequence_original_collision ();
        std::vector<std::string> fairness_failures;
        const auto run_fairness = [&] (const char *name, auto &&fn) {
            try {
                fn ();
            }
            catch (const std::exception &error) {
                fairness_failures.push_back (std::string (name) + ": " + error.what ());
            }
        };
        run_fairness ("test_comparison_send_immediate_completion_fairness",
                      test_comparison_send_immediate_completion_fairness);
        run_fairness ("test_comparison_request_immediate_completion_fairness",
                      test_comparison_request_immediate_completion_fairness);
        run_fairness ("test_comparison_async_other_thread_completion_fairness(send)", [] {
            test_comparison_async_other_thread_completion_fairness (direction_t::send);
        });
        run_fairness ("test_comparison_async_other_thread_completion_fairness(request)", [] {
            test_comparison_async_other_thread_completion_fairness (direction_t::request);
        });
        run_fairness ("test_comparison_complete_runs_on_app_thread(send)", [] {
            test_comparison_complete_runs_on_app_thread (direction_t::send);
        });
        run_fairness ("test_comparison_complete_runs_on_app_thread(request)", [] {
            test_comparison_complete_runs_on_app_thread (direction_t::request);
        });
        run_fairness ("test_comparison_request_timeout_uses_phase_deadline_and_issued",
                      test_comparison_request_timeout_uses_phase_deadline_and_issued);
        if (!fairness_failures.empty ()) {
            std::string combined;
            for (const auto &failure : fairness_failures) {
                if (!combined.empty ())
                    combined += "; ";
                combined += failure;
            }
            throw std::runtime_error (combined);
        }
        std::cout << "cpp perf contract tests passed\n";
        return EXIT_SUCCESS;
    }
    catch (const std::exception &error) {
        std::cerr << "cpp perf contract tests failed: " << error.what () << '\n';
        return EXIT_FAILURE;
    }
}
