/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/diagnostics/runtime_observation.hpp"

#include <zlink/framework/contracts/configuration/app.hpp>

#include <atomic>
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
        release_future (release.get_future ().share ()),
        call_started_future (call_started.get_future ()),
        observation_started_future (observation_started.get_future ())
    {
    }

    std::promise<void> release;
    std::shared_future<void> release_future;
    std::promise<void> call_started;
    std::future<void> call_started_future;
    std::promise<void> observation_started;
    std::future<void> observation_started_future;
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
        if (state && !opened.exchange (true, std::memory_order_acq_rel))
            state->release.set_value ();
    }

    std::shared_ptr<shared_work_state_t> state;
    std::atomic_bool opened{false};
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
    return call_ready.wait_for (1s) == std::future_status::ready
           && observation_ready.wait_for (1s) == std::future_status::ready;
}

bool submit_blocked_work (const std::shared_ptr<shared_work_state_t> &state)
{
    if (!zlink::framework::detail::submit_blocking_call ([state] {
            state->call_started.set_value ();
            state->release_future.wait ();
            state->completed.fetch_add (1, std::memory_order_relaxed);
        }))
        return false;
    if (!zlink::framework::observation_detail::schedule_runtime_observation_work ([state] {
            state->observation_started.set_value ();
            state->release_future.wait ();
            state->completed.fetch_add (1, std::memory_order_relaxed);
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

    auto blocked = std::make_shared<shared_work_state_t> ();
    release_gate_t release_gate (blocked);
    if (!submit_blocked_work (blocked))
        return false;
    if (blocked->call_started_future.wait_for (5s) != std::future_status::ready
        || blocked->observation_started_future.wait_for (5s) != std::future_status::ready)
        return false;

    second.app.request_stop ();
    if (second.result.wait_for (100ms) == std::future_status::ready)
        return false;
    if (blocked->completed.load (std::memory_order_relaxed) != 0)
        return false;
    release_gate.open ();
    if (second.result.wait_for (5s) != std::future_status::ready)
        return false;
    second.runner.join ();
    if (second.result.get () != 0)
        return false;

    return blocked->completed.load (std::memory_order_relaxed) == 2;
}

bool activate_without_host ()
{
    auto completed = std::make_shared<std::atomic<int>> (0);
    return submit_and_wait (completed) && completed->load (std::memory_order_relaxed) == 2;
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

} // namespace

int main (int argc, char **argv)
{
    if (argc == 2 && std::string_view (argv[1]) == "process-exit")
        return activate_without_host () ? EXIT_SUCCESS : EXIT_FAILURE;
    if (argc == 2 && std::string_view (argv[1]) == "process-exit-after-host")
        return activate_after_host_shutdown () ? EXIT_SUCCESS : EXIT_FAILURE;
    return verify_host_lifecycle () ? EXIT_SUCCESS : EXIT_FAILURE;
}
