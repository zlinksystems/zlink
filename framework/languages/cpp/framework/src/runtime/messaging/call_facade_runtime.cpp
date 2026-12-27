/* SPDX-License-Identifier: Elastic-2.0 */

#include "../utils/available_processor_count.hpp"

#include <zlink/framework/contracts/channels/call.hpp>

#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/dispatch/process_lifetime_storage.hpp"
#include "runtime/execution/actor_execution_context.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <algorithm>
#include <chrono>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>

namespace zlink::framework::detail
{
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
thread_local runtime::offload_executor_t *blocking_call_executor_for_tests = nullptr;
#endif

namespace
{

struct blocking_call_executor_state_t
{
    std::mutex mutex;
    std::shared_ptr<runtime::offload_executor_t> executor;
    std::size_t host_owners = 0;
};

blocking_call_executor_state_t &blocking_call_executor_state ()
{
    return runtime::process_lifetime_storage<blocking_call_executor_state_t> ();
}

std::shared_ptr<runtime::offload_executor_t> blocking_call_executor ()
{
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (blocking_call_executor_for_tests)
        return std::shared_ptr<runtime::offload_executor_t> (std::shared_ptr<void>{},
                                                             blocking_call_executor_for_tests);
#endif
    auto &state = blocking_call_executor_state ();
    std::lock_guard lock (state.mutex);
    if (!state.executor) {
        state.executor = std::make_shared<runtime::offload_executor_t> (
          0, ::zlink::framework::runtime::default_channel_handler_worker_count (),
          ::zlink::framework::runtime::default_worker_idle_timeout, "zlink-call",
          ::zlink::framework::runtime::default_channel_handler_worker_count (),
          ::zlink::framework::runtime::default_application_worker_budget ());
    }
    return state.executor;
}

result_t<void> terminal_result (const result_t<void> &result)
{
    if (result)
        return result_t<void>::success ();
    return propagate_failure<void> (result, "one-way submit failed");
}

} // namespace

void check_blocking_submit_context ()
{
    if (application_job_context_t::current () != nullptr || capture_current_serial_turn ()
        || current_callback_context || !runtime::current_actor_execution.actor_key.empty ()
        || !runtime::current_actor_execution.spot_id.empty ()
        || runtime::state_lane_t::current () != nullptr) {
        throw framework_exception_t (
          framework_error_kind_t::invalid_operation,
          "blocking submit is not allowed in a runtime execution context");
    }
}

bool submit_blocking_call (std::function<void ()> work)
{
    if (!work)
        return false;
    try {
        constexpr unsigned maximum_replacements = 8;
        for (unsigned attempt = 0; attempt < maximum_replacements; ++attempt) {
            auto executor = blocking_call_executor ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            if (blocking_call_executor_for_tests)
                return executor->try_submit (work);
#endif
            if (executor->try_submit (work))
                return true;
            auto &state = blocking_call_executor_state ();
            std::lock_guard lock (state.mutex);
            if (state.executor == executor)
                return false;
        }
        return false;
    }
    catch (...) {
        return false;
    }
}

void acquire_blocking_call_executor_host ()
{
    auto &state = blocking_call_executor_state ();
    std::lock_guard lock (state.mutex);
    ++state.host_owners;
}

void release_blocking_call_executor_host (std::chrono::steady_clock::time_point deadline) noexcept
{
    auto &state = blocking_call_executor_state ();
    std::shared_ptr<runtime::offload_executor_t> executor;
    {
        std::lock_guard lock (state.mutex);
        if (state.host_owners == 0 || --state.host_owners != 0)
            return;
        executor = std::move (state.executor);
    }
    runtime::drain_or_retire (std::move (executor), deadline);
}

task_t<void> submit_one_way_task (std::function<result_t<void> ()> submit)
{
    if (!submit) {
        return task_t<void> (
          result_t<void>::failure (framework_error_kind_t::protocol_error,
                                   "one-way call is not bound to a submit operation"));
    }
    try {
        return task_t<void> (terminal_result (submit ()));
    }
    catch (...) {
        return task_t<void> (current_exception_result<void> ());
    }
}

} // namespace zlink::framework::detail
