/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/diagnostics/runtime_observation.hpp"

#include <zlink/framework/contracts/channels/call.hpp>
#include <zlink/framework/contracts/configuration/app.hpp>
#include <zlink/framework/contracts/workers/worker.hpp>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string_view>
#include <thread>
#include <vector>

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
    if (second.result.wait_for (0ms) == std::future_status::ready)
        return false;
    if (blocked->completed.load (std::memory_order_relaxed) != 0)
        return false;

    release_gate.open_call ();
    if (blocked->call_completed_future.wait_for (5s) != std::future_status::ready
        || second.result.wait_for (0ms) == std::future_status::ready
        || blocked->observation_completed_future.wait_for (0ms) == std::future_status::ready)
        return false;
    release_gate.open_observation ();
    if (second.result.wait_for (5s) != std::future_status::ready)
        return false;
    second.runner.join ();
    if (second.result.get () != 0)
        return false;

    return blocked->observation_completed_future.wait_for (0ms) == std::future_status::ready
           && blocked->completed.load (std::memory_order_relaxed) == 2;
}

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

bool run_is_rejected_on_executor_worker (bool observation_worker)
{
    using namespace zlink::framework;
    auto completed = std::make_shared<std::promise<int>> ();
    auto completed_future = completed->get_future ();
    auto work = [completed] {
        app_t app;
        app.add_zlink_framework ();
        const auto before = app.runtime_state ();
        char name[] = "executor-worker-host-shutdown";
        char *argv[] = {name, nullptr};
        try {
            const auto result = app.run (1, argv);
            completed->set_value (result == 1 && app.runtime_state () == before ? 1 : 0);
        }
        catch (...) {
            completed->set_exception (std::current_exception ());
        }
    };
    const auto accepted = observation_worker
                            ? observation_detail::schedule_runtime_observation_work (work)
                            : detail::submit_blocking_call (work);
    if (!accepted || completed_future.wait_for (1s) != std::future_status::ready)
        return false;
    return completed_future.get () == 1;
}

bool deadline_stop_callback_rejects_lifecycle ()
{
    using namespace zlink::framework;
    completion_owner_t owner;
    app_t app;
    task_completion_source_t<int> pending;
    std::promise<bool> callback_result;
    auto callback_done = callback_result.get_future ();
    std::optional<std::stop_callback<std::function<void ()>>> on_stop;
    worker_call_t<int> call ([&] (std::stop_token cancellation) {
        on_stop.emplace (cancellation, [&] {
            bool close_rejected = false;
            try {
                owner.close ();
            }
            catch (const framework_exception_t &error) {
                close_rejected = error.kind () == framework_error_kind_t::invalid_operation;
            }
            const auto before = app.runtime_state ();
            const auto exit_code = app.run (0, nullptr);
            callback_result.set_value (close_rejected && exit_code == 1
                                       && app.runtime_state () == before);
        });
        return pending.task ();
    });
    const auto result = call.timeout (20ms).async ().result ();
    if (result || result.error_kind () != framework_error_kind_t::deadline_exceeded
        || callback_done.wait_for (1s) != std::future_status::ready || !callback_done.get ())
        return false;
    owner.close ();
    return true;
}

bool hostless_submissions_survive_host_churn ()
{
    using namespace zlink::framework;
    std::atomic_bool stop{false};
    std::atomic<std::size_t> rejected{0};
    std::atomic<std::size_t> submitted{0};
    std::vector<std::thread> callers;
    for (int index = 0; index < 4; ++index) {
        callers.emplace_back ([&] {
            while (!stop.load (std::memory_order_acquire)) {
                if (detail::submit_blocking_call ([] {}))
                    submitted.fetch_add (1, std::memory_order_relaxed);
                else
                    rejected.fetch_add (1, std::memory_order_relaxed);
                if (observation_detail::schedule_runtime_observation_work ([] {}))
                    submitted.fetch_add (1, std::memory_order_relaxed);
                else
                    rejected.fetch_add (1, std::memory_order_relaxed);
            }
        });
    }

    bool hosts_stopped = true;
    for (int index = 0; index < 12; ++index) {
        running_app_t host;
        if (!host.wait_started ()) {
            hosts_stopped = false;
            break;
        }
        host.app.request_stop ();
        if (host.result.wait_for (5s) != std::future_status::ready) {
            hosts_stopped = false;
            break;
        }
        host.runner.join ();
        if (host.result.get () != 0) {
            hosts_stopped = false;
            break;
        }
    }

    stop.store (true, std::memory_order_release);
    for (auto &caller : callers)
        caller.join ();
    return hosts_stopped && submitted.load (std::memory_order_relaxed) > 1000
           && rejected.load (std::memory_order_relaxed) == 0;
}

} // namespace

int main (int argc, char **argv)
{
    if (argc == 2 && std::string_view (argv[1]) == "process-exit")
        return activate_without_host () ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "process-exit-after-host")
        return activate_after_host_shutdown () ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "call-worker-run-rejected")
        return run_is_rejected_on_executor_worker (false) ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "observation-worker-run-rejected")
        return run_is_rejected_on_executor_worker (true) ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "deadline-worker-run-rejected")
        return deadline_stop_callback_rejects_lifecycle () ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "hostless-submission-race")
        return hostless_submissions_survive_host_churn () ? EXIT_SUCCESS : EXIT_FAILURE;
    return verify_host_lifecycle () ? EXIT_SUCCESS : EXIT_FAILURE;
}
