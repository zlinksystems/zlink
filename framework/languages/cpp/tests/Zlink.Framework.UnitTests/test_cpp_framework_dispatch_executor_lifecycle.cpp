/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/diagnostics/runtime_observation.hpp"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <future>
#include <latch>
#include <string_view>

namespace zlink::framework::detail
{
bool submit_blocking_call (std::function<void ()> work);
void acquire_blocking_call_executor_host ();
void release_blocking_call_executor_host () noexcept;
}

namespace zlink::framework::observation_detail
{
void acquire_runtime_observation_executor_host ();
void release_runtime_observation_executor_host () noexcept;
}

namespace
{

bool submit_and_wait (std::atomic<int> &completed)
{
    std::promise<void> call_done;
    auto call_ready = call_done.get_future ();
    if (!zlink::framework::detail::submit_blocking_call ([&] {
            completed.fetch_add (1, std::memory_order_relaxed);
            call_done.set_value ();
        }))
        return false;
    std::promise<void> observation_done;
    auto observation_ready = observation_done.get_future ();
    if (!zlink::framework::observation_detail::schedule_runtime_observation_work ([&] {
            completed.fetch_add (1, std::memory_order_relaxed);
            observation_done.set_value ();
        }))
        return false;
    return call_ready.wait_for (std::chrono::seconds (1)) == std::future_status::ready
           && observation_ready.wait_for (std::chrono::seconds (1)) == std::future_status::ready;
}

bool submit_blocked_work (std::latch &started,
                          const std::shared_future<void> &release,
                          std::atomic<int> &completed)
{
    if (!zlink::framework::detail::submit_blocking_call ([&] {
            started.count_down ();
            release.wait ();
            completed.fetch_add (1, std::memory_order_relaxed);
        }))
        return false;
    return zlink::framework::observation_detail::schedule_runtime_observation_work ([&] {
        started.count_down ();
        release.wait ();
        completed.fetch_add (1, std::memory_order_relaxed);
    });
}

bool verify_host_lifecycle ()
{
    using namespace zlink::framework;
    std::atomic<int> completed{0};
    detail::acquire_blocking_call_executor_host ();
    detail::acquire_blocking_call_executor_host ();
    observation_detail::acquire_runtime_observation_executor_host ();
    observation_detail::acquire_runtime_observation_executor_host ();
    std::promise<void> release_first;
    const auto first_gate = release_first.get_future ().share ();
    std::promise<void> first_started;
    auto first_started_future = first_started.get_future ();
    if (!detail::submit_blocking_call ([&] {
            first_started.set_value ();
            first_gate.wait ();
            completed.fetch_add (1, std::memory_order_relaxed);
        }))
        return false;
    std::promise<void> observation_started;
    auto observation_started_future = observation_started.get_future ();
    if (!observation_detail::schedule_runtime_observation_work ([&] {
            observation_started.set_value ();
            first_gate.wait ();
            completed.fetch_add (1, std::memory_order_relaxed);
        }))
        return false;
    const bool first_work_started =
      first_started_future.wait_for (std::chrono::seconds (1)) == std::future_status::ready
      && observation_started_future.wait_for (std::chrono::seconds (1))
           == std::future_status::ready;
    if (!first_work_started) {
        detail::release_blocking_call_executor_host ();
        observation_detail::release_runtime_observation_executor_host ();
        release_first.set_value ();
        detail::release_blocking_call_executor_host ();
        observation_detail::release_runtime_observation_executor_host ();
        return false;
    }
    detail::release_blocking_call_executor_host ();
    observation_detail::release_runtime_observation_executor_host ();
    release_first.set_value ();
    if (!submit_and_wait (completed))
        return false;

    std::promise<void> release_last;
    const auto last_gate = release_last.get_future ().share ();
    std::latch last_started{2};
    const bool last_work_submitted = submit_blocked_work (last_started, last_gate, completed);
    if (last_work_submitted)
        last_started.wait ();
    std::thread call_drain ([] { detail::release_blocking_call_executor_host (); });
    std::thread observation_drain (
      [] { observation_detail::release_runtime_observation_executor_host (); });
    release_last.set_value ();
    call_drain.join ();
    observation_drain.join ();
    if (!last_work_submitted)
        return false;

    detail::acquire_blocking_call_executor_host ();
    observation_detail::acquire_runtime_observation_executor_host ();
    const bool restarted = submit_and_wait (completed);
    detail::release_blocking_call_executor_host ();
    observation_detail::release_runtime_observation_executor_host ();
    return restarted && completed.load (std::memory_order_relaxed) == 8;
}

bool activate_without_host ()
{
    std::atomic<int> completed{0};
    return submit_and_wait (completed) && completed.load (std::memory_order_relaxed) == 2;
}

bool activate_after_host_shutdown ()
{
    using namespace zlink::framework;
    detail::acquire_blocking_call_executor_host ();
    observation_detail::acquire_runtime_observation_executor_host ();
    std::atomic<int> completed{0};
    const bool accepted = submit_and_wait (completed);
    detail::release_blocking_call_executor_host ();
    observation_detail::release_runtime_observation_executor_host ();
    return accepted && completed.load (std::memory_order_relaxed) == 2;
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
