/* SPDX-License-Identifier: Elastic-2.0 */

#include "../utils/available_processor_count.hpp"

#include "runtime/diagnostics/runtime_observation.hpp"

#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/dispatch/process_lifetime_storage.hpp"

#include <algorithm>
#include <chrono>
#include <thread>
#include <memory>
#include <mutex>

namespace zlink::framework::observation_detail
{

namespace
{

struct runtime_observation_dispatcher_state_t
{
    std::mutex mutex;
    std::shared_ptr<runtime::offload_executor_t> executor;
    std::size_t host_owners = 0;
};

runtime_observation_dispatcher_state_t &runtime_observation_dispatcher_state ()
{
    return runtime::process_lifetime_storage<runtime_observation_dispatcher_state_t> ();
}

std::shared_ptr<runtime::offload_executor_t> runtime_observation_dispatcher ()
{
    constexpr unsigned minimum_worker_count = 2;
    constexpr std::size_t maximum_worker_count = 8;
    const auto processors = std::max<std::size_t> (
      minimum_worker_count, ::zlink::framework::runtime::default_channel_handler_worker_count ());
    const auto maximum = std::min<std::size_t> (maximum_worker_count, processors);
    auto &state = runtime_observation_dispatcher_state ();
    std::lock_guard lock (state.mutex);
    if (!state.executor) {
        state.executor = std::make_shared<runtime::offload_executor_t> (
          minimum_worker_count, maximum, runtime::default_worker_idle_timeout, "zlink-observation",
          maximum);
    }
    return state.executor;
}

} // namespace

bool schedule_runtime_observation_work (std::function<void ()> work) noexcept
{
    try {
        constexpr unsigned maximum_replacements = 8;
        auto &state = runtime_observation_dispatcher_state ();
        for (unsigned attempt = 0; attempt < maximum_replacements; ++attempt) {
            auto executor = runtime_observation_dispatcher ();
            if (executor->try_submit_internal_preserving (work))
                return true;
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

void acquire_runtime_observation_executor_host ()
{
    auto &state = runtime_observation_dispatcher_state ();
    std::lock_guard lock (state.mutex);
    ++state.host_owners;
}

void release_runtime_observation_executor_host (
  std::chrono::steady_clock::time_point deadline) noexcept
{
    auto &state = runtime_observation_dispatcher_state ();
    std::shared_ptr<runtime::offload_executor_t> executor;
    {
        std::lock_guard lock (state.mutex);
        if (state.host_owners == 0 || --state.host_owners != 0)
            return;
        executor = std::move (state.executor);
    }
    runtime::drain_or_retire (std::move (executor), deadline);
}

} // namespace zlink::framework::observation_detail
