/* SPDX-License-Identifier: Elastic-2.0 */

#include "../utils/available_processor_count.hpp"

#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/dispatch/process_lifetime_storage.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/execution/state_lane.hpp"

#include <algorithm>
#include <atomic>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

namespace zlink::framework::runtime
{

namespace
{

struct coroutine_executor_storage_tag_t;
struct coroutine_executor_worker_count_tag_t;
struct coroutine_executor_shutdown_tag_t;
struct coroutine_executor_owner_count_tag_t;

struct coroutine_executor_fast_path_t
{
    std::atomic<coroutine_executor_t *> value{nullptr};
};

// Configuration, creation and shutdown only. Per-message paths read the
// published host state below and take no lock.
std::mutex &executor_mutex ()
{
    return process_lifetime_storage<std::mutex, coroutine_executor_storage_tag_t> ();
}

// What continuation capture, scheduling and dispatcher borrow need. A state is
// immutable once published; null means the host accepts no continuations.
struct host_state_t
{
    coroutine_executor_t *executor;
    std::weak_ptr<detail::completion_dispatcher_borrow_t::element_type> dispatcher;
};

std::atomic<const host_state_t *> &published_state ()
{
    static std::atomic<const host_state_t *> state{nullptr};
    return state;
}

// Readers may still hold a state or executor pointer they loaded before a
// shutdown; both stay allocated (drained, without threads) for the process
// lifetime so LIFO atexit destruction on Windows cannot destroy them before
// callers or static-storage owners finish.
std::vector<std::unique_ptr<host_state_t>> &retired_states ()
{
    static auto *states = new std::vector<std::unique_ptr<host_state_t>> ();
    return *states;
}

std::vector<std::unique_ptr<coroutine_executor_t>> &retired_executors ()
{
    static auto *executors = new std::vector<std::unique_ptr<coroutine_executor_t>> ();
    return *executors;
}

std::unique_ptr<coroutine_executor_t> &executor_instance ()
{
    return process_lifetime_storage<std::unique_ptr<coroutine_executor_t>,
                                    coroutine_executor_storage_tag_t> ();
}

std::atomic<coroutine_executor_t *> &executor_fast_path ()
{
    return process_lifetime_storage<coroutine_executor_fast_path_t> ().value;
}

std::size_t &configured_worker_count ()
{
    return process_lifetime_storage<std::size_t, coroutine_executor_worker_count_tag_t> ();
}

bool &executor_shutdown_requested ()
{
    return process_lifetime_storage<bool, coroutine_executor_shutdown_tag_t> ();
}

std::size_t &executor_owner_count ()
{
    return process_lifetime_storage<std::size_t, coroutine_executor_owner_count_tag_t> ();
}

std::size_t default_worker_count ()
{
    return ::zlink::framework::runtime::default_completion_worker_count ();
}

// Caller holds executor_mutex; capture and late-bound delivery share creation.
coroutine_executor_t &ensure_executor_locked ()
{
    auto &executor = executor_instance ();
    if (!executor) {
        const auto workers =
          configured_worker_count () == 0 ? default_worker_count () : configured_worker_count ();
        executor = std::make_unique<coroutine_executor_t> (workers);
        executor_fast_path ().store (executor.get (), std::memory_order_release);
    }
    return *executor;
}

// Caller holds executor_mutex.
void publish_state_locked ()
{
    const auto &executor = executor_instance ();
    if (executor_shutdown_requested () || executor_owner_count () == 0 || !executor) {
        published_state ().store (nullptr, std::memory_order_release);
        return;
    }
    auto state = std::make_unique<host_state_t> (
      host_state_t{executor.get (), executor->completion_dispatcher ()});
    published_state ().store (state.get (), std::memory_order_release);
    retired_states ().push_back (std::move (state));
}

void retire_executor (std::unique_ptr<coroutine_executor_t> executor) noexcept
{
    if (!executor)
        return;
    (void) executor->drain_until (std::chrono::steady_clock::now ()
                                  + default_offload_executor_drain_grace);
    // Readers borrow through the published weak reference; the retained
    // executor must not keep the host's completion dispatcher alive.
    std::lock_guard lock (executor_mutex ());
    executor->bind_completion_dispatcher ({});
    retired_executors ().push_back (std::move (executor));
}

} // namespace

// One pool of worker_count threads runs asio coroutines, native continuations
// and binding poller roles (§4.4 keeps the execution resource count). A poller
// role hands the next receive to an idle worker of this pool; a rotation's
// continuations stay separately claimable by any worker.
coroutine_executor_t::coroutine_executor_t (std::size_t worker_count) :
    _transport_workers (std::make_shared<offload_executor_t> (
      std::max<std::size_t> (1, worker_count), "zlink-complete"))
{
}

coroutine_executor_t::~coroutine_executor_t () = default;

void coroutine_executor_t::drain ()
{
    (void) drain_until (std::chrono::steady_clock::time_point::max ());
}

bool coroutine_executor_t::drain_until (std::chrono::steady_clock::time_point deadline)
{
    if (_drained.load (std::memory_order_acquire))
        return true;
    // Like the former thread_pool join: spawned asio coroutines finish first.
    {
        std::unique_lock lock (_asio_work_mutex);
        (void) _asio_work_idle.wait_until (
          lock, deadline, [this] { return _asio_work.load (std::memory_order_acquire) == 0; });
    }
    const bool asio_drained = _asio_work.load (std::memory_order_acquire) == 0;
    const bool transport_drained = _transport_workers->drain_until (deadline);
    if (!asio_drained || !transport_drained) {
        _transport_workers->detach ();
        return false;
    }
    _drained.store (true, std::memory_order_release);
    return true;
}

void coroutine_executor_t::release_asio_work () noexcept
{
    if (_asio_work.fetch_sub (1, std::memory_order_acq_rel) == 1) {
        std::lock_guard lock (_asio_work_mutex);
        _asio_work_idle.notify_all ();
    }
}

void coroutine_executor_t::post_asio (std::function<void ()> work)
{
    // A stopped pool drops the handler, as a joined thread_pool never runs it.
    (void) _transport_workers->try_submit_native (std::move (work));
}

void coroutine_executor_t::post_native_continuation (std::function<void ()> work)
{
    if (_drained.load (std::memory_order_acquire)
        || !_transport_workers->try_submit_native (std::move (work))) {
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "handler coroutine executor is drained");
    }
}

void coroutine_executor_t::post_native_continuations (offload_executor_t::turns_t &turns)
{
    if (turns.empty ())
        return;
    if (_drained.load (std::memory_order_acquire)
        || !_transport_workers->try_submit_native_batch (turns)) {
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "handler coroutine executor is drained");
    }
}

bool coroutine_executor_t::is_current () noexcept
{
    return offload_executor_t::current_worker_executor () == _transport_workers.get ();
}

std::shared_ptr<offload_executor_t> transport_workers ()
{
    std::lock_guard lock (executor_mutex ());
    if (const auto &host = executor_instance ())
        return host->transport_workers ();
    // Without a host executor the poller keeps one thread; its rotations go to
    // handler_coroutine_executor () through dispatch_remaining.
    return std::make_shared<offload_executor_t> (0, 1, std::chrono::milliseconds (0),
                                                 "zlink-poller");
}

coroutine_executor_t &handler_coroutine_executor ()
{
    auto *ready = executor_fast_path ().load (std::memory_order_acquire);
    if (ready != nullptr) {
        return *ready;
    }
    std::lock_guard lock (executor_mutex ());
    if (!executor_instance () && executor_shutdown_requested ()) {
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "handler coroutine executor is shut down");
    }
    return ensure_executor_locked ();
}

void configure_handler_coroutine_executor (std::size_t worker_count,
                                           detail::completion_dispatcher_borrow_t dispatcher)
{
    if (!dispatcher)
        dispatcher = detail::borrow_completion_dispatcher ();
    if (worker_count == 0) {
        worker_count = default_worker_count ();
    }
    std::unique_ptr<coroutine_executor_t> stopped_executor;
    {
        std::lock_guard lock (executor_mutex ());
        auto &executor = executor_instance ();
        if (executor_shutdown_requested () && executor) {
            executor_fast_path ().store (nullptr, std::memory_order_release);
            stopped_executor = std::move (executor);
        }
        if (executor) {
            executor->bind_completion_dispatcher (std::move (dispatcher));
        } else {
            executor_shutdown_requested () = false;
            configured_worker_count () = worker_count;
            auto &configured = ensure_executor_locked ();
            configured.bind_completion_dispatcher (std::move (dispatcher));
        }
        ++executor_owner_count ();
        publish_state_locked ();
    }
    retire_executor (std::move (stopped_executor));
}

void shutdown_handler_coroutine_executor () noexcept
{
    std::unique_ptr<coroutine_executor_t> executor;
    {
        std::lock_guard lock (executor_mutex ());
        auto &owners = executor_owner_count ();
        if (owners > 0) {
            --owners;
        }
        if (owners != 0) {
            return;
        }
        executor_shutdown_requested () = true;
        executor_fast_path ().store (nullptr, std::memory_order_release);
        executor = std::move (executor_instance ());
        publish_state_locked ();
    }
    retire_executor (std::move (executor));
}

} // namespace zlink::framework::runtime

namespace zlink::framework::detail
{

task_scheduler_t
capture_host_continuation_scheduler (bool scope_exit_only,
                                     completion_dispatcher_borrow_t *dispatcher = nullptr)
{
    // Execution gate §13: a Store chain awaited by an infrastructure wait
    // resumes on the thread that completes each Store step, not behind
    // application handlers.
    const auto *state = runtime::published_state ().load (std::memory_order_acquire);
    if (state == nullptr)
        return {};
    if (dispatcher != nullptr)
        *dispatcher = state->dispatcher.lock ();
    if (current_infrastructure_wait ())
        return {};
    const auto *caller_job = application_job_context_t::current ();
    // Classify the registered caller for the provider's reuse decision; this
    // snapshot grants no execution authority on the completing thread.
    const bool caller_owned_turn = caller_job != nullptr || current_held_serial_turn () != nullptr;
    return [caller_job, scope_exit_only, caller_owned_turn] (std::function<void ()> &&work) {
        const auto *state = runtime::published_state ().load (std::memory_order_acquire);
        if (state == nullptr) {
            throw framework_exception_t (
              framework_error_kind_t::shutting_down,
              "handler coroutine executor is not accepting continuations");
        }
        if (auto *turns = runtime::transport_completion_scope_t::current;
            turns && !scope_exit_only && !runtime::state_lane_t::current ()) {
            turns->push_back (std::move (work));
            return;
        }
        auto *configured = state->executor;
        const bool completion_turn =
          can_reuse_completion_turn (configured->is_current (), caller_job, caller_owned_turn);
        if (runtime::state_lane_t::current () != nullptr
            || (!scope_exit_only && !completion_turn)) {
            configured->post_native_continuation (std::move (work));
            return;
        }
        if (work)
            work ();
    };
}

void check_blocking_submit_context ();

namespace
{
task_scheduler_t capture_native_scheduler (completion_dispatcher_borrow_t *dispatcher)
{
    return capture_host_continuation_scheduler (false, dispatcher);
}

task_scheduler_t capture_scope_exit_scheduler ()
{
    return capture_host_continuation_scheduler (true);
}

completion_dispatcher_borrow_t borrow_host_dispatcher ()
{
    const auto *state = runtime::published_state ().load (std::memory_order_acquire);
    return state ? state->dispatcher.lock () : completion_dispatcher_borrow_t{};
}

constexpr runtime_execution_hooks_t host_execution_hooks{
  &borrow_host_dispatcher, &capture_native_scheduler, &capture_scope_exit_scheduler,
  &check_blocking_submit_context};
} // namespace

} // namespace zlink::framework::detail

namespace zlink::framework::runtime
{

void install_host_context_hooks () noexcept
{
    detail::set_runtime_execution_hooks (&detail::host_execution_hooks);
    detail::set_ambient_context_hooks (&ambient_flow_hooks ());
}

} // namespace zlink::framework::runtime
