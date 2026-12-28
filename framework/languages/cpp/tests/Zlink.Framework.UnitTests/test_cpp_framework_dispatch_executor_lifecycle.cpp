/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/diagnostics/runtime_observation.hpp"
#ifndef ZLINK_FRAMEWORK_CPP_SHARED
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/handlers/handler_registry_runtime.hpp"
#endif

#include <zlink/framework/contracts/channels/call.hpp>
#include <zlink/framework/contracts/configuration/app.hpp>

#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <string_view>
#include <thread>

namespace zlink::framework::detail
{
bool submit_blocking_call (std::function<void ()> work);
}

namespace
{

using namespace std::chrono_literals;

struct shared_work_state_t
{
    shared_work_state_t () :
        call_release_future (call_release.get_future ().share ()),
        observation_release_future (observation_release.get_future ().share ()),
        call_started_future (call_started.get_future ()),
        observation_started_future (observation_started.get_future ()),
        call_completed_future (call_completed.get_future ()),
        observation_completed_future (observation_completed.get_future ())
    {
    }

    std::promise<void> call_release;
    std::shared_future<void> call_release_future;
    std::promise<void> observation_release;
    std::shared_future<void> observation_release_future;
    std::promise<void> call_started;
    std::future<void> call_started_future;
    std::promise<void> observation_started;
    std::future<void> observation_started_future;
    std::promise<void> call_completed;
    std::future<void> call_completed_future;
    std::promise<void> observation_completed;
    std::future<void> observation_completed_future;
    std::atomic<int> completed{0};
};

struct release_gate_t
{
    explicit release_gate_t (std::shared_ptr<shared_work_state_t> state) : state (std::move (state))
    {
    }
    ~release_gate_t () { open (); }

    void open () noexcept
    {
        open_call ();
        open_observation ();
    }

    void open_call () noexcept
    {
        if (state && !call_opened.exchange (true, std::memory_order_acq_rel))
            state->call_release.set_value ();
    }

    void open_observation () noexcept
    {
        if (state && !observation_opened.exchange (true, std::memory_order_acq_rel))
            state->observation_release.set_value ();
    }

    std::shared_ptr<shared_work_state_t> state;
    std::atomic_bool call_opened{false};
    std::atomic_bool observation_opened{false};
};

bool submit_and_wait (const std::shared_ptr<std::atomic<int>> &completed)
{
    auto call_done = std::make_shared<std::promise<void>> ();
    auto call_ready = call_done->get_future ();
    if (!zlink::framework::detail::submit_blocking_call ([completed, call_done] {
            completed->fetch_add (1, std::memory_order_relaxed);
            call_done->set_value ();
        }))
        return false;

    auto observation_done = std::make_shared<std::promise<void>> ();
    auto observation_ready = observation_done->get_future ();
    if (!zlink::framework::observation_detail::schedule_runtime_observation_work (
          [completed, observation_done] {
              completed->fetch_add (1, std::memory_order_relaxed);
              observation_done->set_value ();
          }))
        return false;
    return call_ready.wait_for (5s) == std::future_status::ready
           && observation_ready.wait_for (5s) == std::future_status::ready;
}

bool submit_blocked_work (const std::shared_ptr<shared_work_state_t> &state)
{
    if (!zlink::framework::detail::submit_blocking_call ([state] {
            state->call_started.set_value ();
            state->call_release_future.wait ();
            state->completed.fetch_add (1, std::memory_order_relaxed);
            state->call_completed.set_value ();
        }))
        return false;
    if (!zlink::framework::observation_detail::schedule_runtime_observation_work ([state] {
            state->observation_started.set_value ();
            state->observation_release_future.wait ();
            state->completed.fetch_add (1, std::memory_order_relaxed);
            state->observation_completed.set_value ();
        }))
        return false;
    return true;
}

bool wait_until_ready (zlink::framework::app_t &app)
{
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (std::chrono::steady_clock::now () < deadline) {
        if (app.is_ready ())
            return true;
        if (app.runtime_state () == zlink::framework::framework_runtime_state_t::error)
            return false;
        std::this_thread::sleep_for (1ms);
    }
    return false;
}

struct running_app_t
{
    running_app_t () : result (done.get_future ())
    {
        app.add_zlink_framework ();
        runner = std::thread ([this] {
            try {
                char name[] = "executor-lifecycle";
                char *argv[] = {name, nullptr};
                done.set_value (app.run (1, argv));
            }
            catch (...) {
                done.set_exception (std::current_exception ());
            }
        });
    }

    ~running_app_t ()
    {
        app.request_stop ();
        if (runner.joinable ())
            runner.join ();
    }

    bool wait_started () { return wait_until_ready (app); }

    zlink::framework::app_t app;
    std::promise<int> done;
    std::future<int> result;
    std::thread runner;
};

bool verify_host_lifecycle ()
{
    using namespace zlink::framework;
    running_app_t first;
    running_app_t second;
    if (!first.wait_started () || !second.wait_started ())
        return false;

    auto blocked = std::make_shared<shared_work_state_t> ();
    release_gate_t release_gate (blocked);
    if (!submit_blocked_work (blocked))
        return false;
    if (blocked->call_started_future.wait_for (5s) != std::future_status::ready
        || blocked->observation_started_future.wait_for (5s) != std::future_status::ready)
        return false;

    first.app.request_stop ();
    if (first.result.wait_for (5s) != std::future_status::ready)
        return false;
    first.app.request_stop ();
    first.runner.join ();
    if (first.result.get () != 0)
        return false;

    auto completed = std::make_shared<std::atomic<int>> (0);
    if (!submit_and_wait (completed) || completed->load (std::memory_order_relaxed) != 2)
        return false;

    second.app.request_stop ();
    if (second.result.wait_for (3s) != std::future_status::ready)
        return false;
    second.runner.join ();
    if (second.result.get () != 0 || blocked->completed.load (std::memory_order_relaxed) != 0)
        return false;

    release_gate.open ();
    if (blocked->call_completed_future.wait_for (5s) != std::future_status::ready
        || blocked->observation_completed_future.wait_for (5s) != std::future_status::ready)
        return false;

    return blocked->observation_completed_future.wait_for (0ms) == std::future_status::ready
           && blocked->completed.load (std::memory_order_relaxed) == 2;
}

#ifndef ZLINK_FRAMEWORK_CPP_SHARED
bool verify_rejected_submit_preserves_work ()
{
    using namespace std::chrono_literals;
    zlink::framework::runtime::offload_executor_t stopped (1, 1, 100ms, "stopped-submit");
    stopped.drain ();
    std::atomic<int> runs{0};
    std::function<void ()> work = [&] { runs.fetch_add (1, std::memory_order_relaxed); };
    if (stopped.try_submit (work) || !work)
        return false;

    zlink::framework::runtime::offload_executor_t replacement (1, 1, 100ms, "replacement-submit");
    if (!replacement.try_submit (work) || work)
        return false;
    replacement.drain ();
    return runs.load (std::memory_order_relaxed) == 1;
}
#endif

bool activate_without_host ()
{
    auto completed = std::make_shared<std::atomic<int>> (0);
    bool call_completed = false;
    {
        auto call = zlink::framework::request_call_t<int> (
          "process-exit",
          [completed] (const std::string &, std::chrono::milliseconds,
                       const zlink::framework::request_call_t<int>::metadata_map_t &) {
              auto result = std::make_shared<std::promise<zlink::framework::result_t<int>>> ();
              auto ready = result->get_future ();
              if (!zlink::framework::detail::submit_blocking_call ([completed, result] {
                      completed->fetch_add (1, std::memory_order_relaxed);
                      result->set_value (zlink::framework::result_t<int>::success (1));
                  }))
                  return zlink::framework::request_task_t<int> (
                    zlink::framework::result_t<int>::failure (
                      zlink::framework::framework_error_kind_t::shutting_down,
                      "blocking call executor rejected work"));
              auto observation_done = std::make_shared<std::promise<void>> ();
              auto observation_ready = observation_done->get_future ();
              if (!zlink::framework::observation_detail::schedule_runtime_observation_work (
                    [completed, observation_done] {
                        completed->fetch_add (1, std::memory_order_relaxed);
                        observation_done->set_value ();
                    }))
                  return zlink::framework::request_task_t<int> (
                    zlink::framework::result_t<int>::failure (
                      zlink::framework::framework_error_kind_t::shutting_down,
                      "observation executor rejected work"));
              observation_ready.get ();
              return zlink::framework::request_task_t<int> (ready.get ());
          });
        call_completed = call.submit () == 1;
    }
    return call_completed && completed->load (std::memory_order_relaxed) == 2;
}

bool activate_after_host_shutdown ()
{
    running_app_t host;
    if (!host.wait_started ())
        return false;
    host.app.request_stop ();
    if (host.result.wait_for (5s) != std::future_status::ready)
        return false;
    host.runner.join ();
    if (host.result.get () != 0)
        return false;

    auto completed = std::make_shared<std::atomic<int>> (0);
    return submit_and_wait (completed) && completed->load (std::memory_order_relaxed) == 2;
}

bool verify_call_to_observation_teardown_chain ()
{
    using namespace zlink::framework;
    running_app_t host;
    if (!host.wait_started ())
        return false;

#ifdef ZLINK_FRAMEWORK_CPP_SHARED
    auto observation_done = std::make_shared<std::promise<void>> ();
    auto observation_ready = observation_done->get_future ();
    auto call_done = std::make_shared<std::promise<void>> ();
    auto call_ready = call_done->get_future ();
    if (!detail::submit_blocking_call ([observation_done, call_done] {
            if (observation_detail::schedule_runtime_observation_work (
                  [observation_done] { observation_done->set_value (); }))
                call_done->set_value ();
        }))
        return false;
    host.app.request_stop ();
    if (host.result.wait_for (5s) != std::future_status::ready
        || call_ready.wait_for (0ms) != std::future_status::ready
        || observation_ready.wait_for (0ms) != std::future_status::ready)
        return false;
    host.runner.join ();
    return host.result.get () == 0;
#else
    auto handler_started = std::make_shared<std::promise<void>> ();
    auto handler_started_ready = handler_started->get_future ();
    auto release_handler = std::make_shared<std::promise<void>> ();
    auto release_handler_future = release_handler->get_future ().share ();
    auto observation_done = std::make_shared<std::promise<void>> ();
    auto observation_ready = observation_done->get_future ();
    auto call_done = std::make_shared<std::promise<void>> ();
    auto call_ready = call_done->get_future ();
    std::atomic<bool> chain_accepted{false};
    if (!detail::handler_invocation_executor ()->try_submit (
          [handler_started, release_handler_future, observation_done, call_done, &chain_accepted] {
              handler_started->set_value ();
              release_handler_future.wait ();
              chain_accepted.store (
                detail::submit_blocking_call ([observation_done, call_done] {
                    if (observation_detail::schedule_runtime_observation_work (
                          [observation_done] { observation_done->set_value (); }))
                        call_done->set_value ();
                }),
                std::memory_order_release);
          }))
        return false;
    if (handler_started_ready.wait_for (5s) != std::future_status::ready)
        return false;

    host.app.request_stop ();
    release_handler->set_value ();
    if (host.result.wait_for (5s) != std::future_status::ready
        || call_ready.wait_for (0ms) != std::future_status::ready
        || observation_ready.wait_for (0ms) != std::future_status::ready)
        return false;
    host.runner.join ();
    return host.result.get () == 0 && chain_accepted.load (std::memory_order_acquire);
#endif
}

bool verify_submissions_racing_final_host_detach ()
{
    using namespace zlink::framework;
    constexpr int work_per_executor = 256;
    constexpr int total_work = work_per_executor * 2;
    running_app_t host;
    if (!host.wait_started ())
        return false;

    auto completed = std::make_shared<std::array<std::atomic<int>, total_work>> ();
    auto blocked = std::make_shared<shared_work_state_t> ();
    release_gate_t release_gate (blocked);
    if (!submit_blocked_work (blocked)
        || blocked->call_started_future.wait_for (5s) != std::future_status::ready
        || blocked->observation_started_future.wait_for (5s) != std::future_status::ready)
        return false;
    std::promise<void> initial_submissions;
    auto initial_submissions_ready = initial_submissions.get_future ();
    std::promise<void> detach_completed;
    auto detach_completed_ready = detach_completed.get_future ().share ();
    std::promise<void> submissions_finished;
    auto submissions_finished_ready = submissions_finished.get_future ();
    std::atomic<bool> rejected{false};
    const auto submit_item = [&] (int i) {
        if (!detail::submit_blocking_call (
              [completed, i] { (*completed)[i].fetch_add (1, std::memory_order_relaxed); })) {
            rejected.store (true, std::memory_order_relaxed);
        }
        if (!observation_detail::schedule_runtime_observation_work ([completed, i] {
                (*completed)[work_per_executor + i].fetch_add (1, std::memory_order_relaxed);
            })) {
            rejected.store (true, std::memory_order_relaxed);
        }
    };
    const int before_stop_count = work_per_executor / 4;
    const int during_stop_end = (work_per_executor * 3) / 4;
    std::thread submitter ([submit_item, &initial_submissions, detach_completed_ready,
                            &submissions_finished, before_stop_count, during_stop_end] {
        for (int i = 0; i < before_stop_count; ++i)
            submit_item (i);
        initial_submissions.set_value ();
        // Submit concurrently while host shutdown and executor detach run.
        for (int i = before_stop_count; i < during_stop_end; ++i) {
            submit_item (i);
            std::this_thread::yield ();
        }
        detach_completed_ready.wait ();
        for (int i = during_stop_end; i < work_per_executor; ++i)
            submit_item (i);
        submissions_finished.set_value ();
    });
    if (initial_submissions_ready.wait_for (5s) != std::future_status::ready) {
        detach_completed.set_value ();
        submitter.join ();
        return false;
    }
    host.app.request_stop ();
    if (host.result.wait_for (5s) != std::future_status::ready) {
        detach_completed.set_value ();
        submitter.join ();
        return false;
    }
    host.runner.join ();
    detach_completed.set_value ();
    if (submissions_finished_ready.wait_for (5s) != std::future_status::ready) {
        submitter.join ();
        return false;
    }
    submitter.join ();
    release_gate.open ();
    if (blocked->call_completed_future.wait_for (5s) != std::future_status::ready
        || blocked->observation_completed_future.wait_for (5s) != std::future_status::ready)
        return false;
    if (host.result.get () != 0 || rejected.load (std::memory_order_relaxed))
        return false;
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (std::chrono::steady_clock::now () < deadline) {
        bool all_completed = true;
        for (const auto &count : *completed)
            all_completed = all_completed && count.load (std::memory_order_relaxed) == 1;
        if (all_completed)
            return true;
        std::this_thread::yield ();
    }
    for (const auto &count : *completed)
        if (count.load (std::memory_order_relaxed) != 1)
            return false;
    return true;
}

#ifndef ZLINK_FRAMEWORK_CPP_SHARED
bool verify_detached_worker_outlives_executor_handle ()
{
    using zlink::framework::runtime::offload_executor_t;
    constexpr int work_per_executor = 64;
    constexpr int total_work = work_per_executor * 2;
    auto started = std::make_shared<std::promise<void>> ();
    auto started_ready = started->get_future ();
    auto release = std::make_shared<std::promise<void>> ();
    const auto release_ready = release->get_future ().share ();
    auto replacement_started = std::make_shared<std::promise<void>> ();
    auto replacement_started_ready = replacement_started->get_future ();
    auto completed = std::make_shared<std::array<std::atomic<int>, total_work>> ();
    auto callback_completed = std::make_shared<std::atomic<int>> (0);
    auto executor = std::make_unique<offload_executor_t> (1, "executor-lifecycle");
    if (!executor->try_submit ([started, release_ready, callback_completed] {
            started->set_value ();
            release_ready.wait ();
            callback_completed->fetch_add (1, std::memory_order_relaxed);
        }))
        return false;
    if (started_ready.wait_for (5s) != std::future_status::ready)
        return false;

    for (int i = 0; i < work_per_executor; ++i)
        if (!executor->try_submit (
              [completed, i] { (*completed)[i].fetch_add (1, std::memory_order_relaxed); }))
            return false;

    // The blocked callback forces the bounded destructor path to detach its
    // worker. The worker then returns after the public handle is gone, while
    // later work is accepted by the replacement executor.
    executor.reset ();
    auto replacement = std::make_unique<offload_executor_t> (1, "executor-replacement");
    for (int i = work_per_executor; i < total_work; ++i)
        if (!replacement->try_submit ([completed, replacement_started, release_ready, i] {
                if (i == work_per_executor)
                    replacement_started->set_value ();
                release_ready.wait ();
                (*completed)[i].fetch_add (1, std::memory_order_relaxed);
            }))
            return false;
    if (replacement_started_ready.wait_for (5s) != std::future_status::ready)
        return false;
    release->set_value ();
    if (!replacement->drain_until (std::chrono::steady_clock::now () + 5s))
        return false;
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    const auto all_completed = [&] {
        if (callback_completed->load (std::memory_order_relaxed) != 1)
            return false;
        for (const auto &count : *completed)
            if (count.load (std::memory_order_relaxed) != 1)
                return false;
        return true;
    };
    while (!all_completed () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    return all_completed ();
}
#endif

} // namespace

int main (int argc, char **argv)
{
    if (argc == 2 && std::string_view (argv[1]) == "process-exit")
        return activate_without_host () ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "process-exit-after-host")
        return activate_after_host_shutdown () ? EXIT_SUCCESS : EXIT_FAILURE;
    return (
#ifndef ZLINK_FRAMEWORK_CPP_SHARED
      verify_rejected_submit_preserves_work () &&
#endif
          verify_host_lifecycle () && verify_call_to_observation_teardown_chain ()
          && verify_submissions_racing_final_host_detach ()
#ifndef ZLINK_FRAMEWORK_CPP_SHARED
          && verify_detached_worker_outlives_executor_handle ()
#endif
        ? EXIT_SUCCESS
        : EXIT_FAILURE);
}
