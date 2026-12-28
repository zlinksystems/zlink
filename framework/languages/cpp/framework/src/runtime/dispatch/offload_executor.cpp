/* SPDX-License-Identifier: Elastic-2.0 */

#include "../utils/available_processor_count.hpp"

#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/dispatch/process_lifetime_storage.hpp"
#include "runtime/diagnostics/diagnostic_stderr.hpp"

#include <algorithm>
#include <cstdlib>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <mutex>
#include <vector>

#if defined(__linux__) || defined(__APPLE__)
#include <pthread.h>
#endif

namespace zlink::framework::runtime
{

namespace
{
struct infrastructure_executor_storage_tag_t;

}

thread_local offload_executor_t *offload_executor_t::_publishing_executor = nullptr;

struct offload_executor_t::impl_t : std::enable_shared_from_this<impl_t>
{
    impl_t (std::size_t min_worker_count,
            std::size_t max_worker_count,
            std::chrono::milliseconds idle_timeout,
            std::string thread_name,
            std::size_t max_batch_parallelism,
            std::shared_ptr<shared_worker_budget_t> shared_budget) :
        executor (new offload_executor_t (impl_tag_t{},
                                          min_worker_count,
                                          max_worker_count,
                                          idle_timeout,
                                          std::move (thread_name),
                                          max_batch_parallelism,
                                          std::move (shared_budget)))
    {
    }

    void start () { executor->start_owned_workers (shared_from_this ()); }

    std::atomic<offload_executor_t *> handle{nullptr};
    std::unique_ptr<offload_executor_t> executor;
};

std::shared_ptr<shared_worker_budget_t> default_application_worker_budget ()
{
    static auto budget =
      std::make_shared<shared_worker_budget_t> (default_channel_handler_worker_count ());
    return budget;
}

std::shared_ptr<offload_executor_t> infrastructure_executor ()
{
    auto &mutex = process_lifetime_storage<std::mutex, infrastructure_executor_storage_tag_t> ();
    auto &shared = process_lifetime_storage<std::weak_ptr<offload_executor_t>,
                                            infrastructure_executor_storage_tag_t> ();
    std::lock_guard lock (mutex);
    auto executor = shared.lock ();
    if (!executor) {
        auto workers = std::max (1u, available_processor_count ());
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (const auto *probe = std::getenv ("ZLINK_CPP_TEST_SINGLE_INFRA_WORKER");
            probe && std::string_view (probe) == "1")
            workers = 1;
#endif
        executor = std::make_shared<offload_executor_t> (workers, "zlink-infra");
        shared = executor;
    }
    return executor;
}

void drain_or_retire (std::shared_ptr<offload_executor_t> executor,
                      std::chrono::steady_clock::time_point deadline) noexcept
{
    if (!executor || executor->drain_until (deadline))
        return;
    executor->detach ();
}

thread_local const offload_executor_t *offload_executor_t::_current_worker_executor = nullptr;

const offload_executor_t *offload_executor_t::current_worker_executor () noexcept
{
    if (!_current_worker_executor)
        return nullptr;
    if (auto owner = _current_worker_executor->_worker_owner.lock ())
        return owner->handle.load (std::memory_order_acquire);
    return _current_worker_executor;
}

offload_executor_t *offload_executor_t::worker_identity () noexcept
{
    return _impl ? _impl->executor.get () : this;
}

std::size_t offload_executor_t::max_worker_count () const noexcept
{
    return _impl ? _impl->executor->_max_worker_count : _max_worker_count;
}

std::chrono::milliseconds offload_executor_t::idle_timeout () const noexcept
{
    return _impl ? _impl->executor->_idle_timeout : _idle_timeout;
}

std::size_t offload_executor_t::max_batch_parallelism () const noexcept
{
    return _impl ? _impl->executor->_max_batch_parallelism : _max_batch_parallelism;
}

const std::shared_ptr<shared_worker_budget_t> &offload_executor_t::shared_budget () const noexcept
{
    return _impl ? _impl->executor->_shared_budget : _shared_budget;
}

offload_executor_t::offload_executor_t (std::size_t worker_count,
                                        std::string thread_name,
                                        std::size_t max_batch_parallelism,
                                        std::shared_ptr<shared_worker_budget_t> shared_budget) :
    _impl (std::make_shared<impl_t> (worker_count == 0 ? 1 : worker_count,
                                     worker_count == 0 ? 1 : worker_count,
                                     std::chrono::milliseconds{0},
                                     std::move (thread_name),
                                     max_batch_parallelism,
                                     std::move (shared_budget)))
{
    _impl->start ();
    _impl->handle.store (this, std::memory_order_release);
}

offload_executor_t::offload_executor_t (std::size_t min_worker_count,
                                        std::size_t max_worker_count,
                                        std::chrono::milliseconds idle_timeout,
                                        std::string thread_name,
                                        std::size_t max_batch_parallelism,
                                        std::shared_ptr<shared_worker_budget_t> shared_budget) :
    _impl (std::make_shared<impl_t> (min_worker_count,
                                     max_worker_count,
                                     idle_timeout,
                                     std::move (thread_name),
                                     max_batch_parallelism,
                                     std::move (shared_budget)))
{
    _impl->start ();
    _impl->handle.store (this, std::memory_order_release);
}

offload_executor_t::offload_executor_t (impl_tag_t,
                                        std::size_t min_worker_count,
                                        std::size_t max_worker_count,
                                        std::chrono::milliseconds idle_timeout,
                                        std::string thread_name,
                                        std::size_t max_batch_parallelism,
                                        std::shared_ptr<shared_worker_budget_t> shared_budget) :
    _min_worker_count (min_worker_count),
    _max_worker_count (std::max (min_worker_count, max_worker_count)),
    _max_batch_parallelism (
      max_batch_parallelism == 0
        ? std::max<std::size_t> (1, std::max (min_worker_count, max_worker_count))
        : max_batch_parallelism),
    _shared_budget (std::move (shared_budget)),
    _idle_timeout (idle_timeout),
    _thread_name (std::move (thread_name))
{
    if (_max_worker_count == 0) {
        _max_worker_count = 1;
    }
}

void offload_executor_t::start_owned_workers (const std::shared_ptr<impl_t> &owner)
{
    _worker_owner = owner;
    retired_worker_joiner_t retired;
    std::lock_guard lock (_mutex);
    _workers.reserve (_max_worker_count);
    _active_cancellations.reserve (_max_worker_count);
    for (std::size_t i = 0; i < _min_worker_count; ++i)
        start_worker_locked (retired.workers);
}

offload_executor_t::~offload_executor_t ()
{
    auto owner = std::move (_impl);
    if (!owner)
        return;
    owner->handle.store (nullptr, std::memory_order_release);
    auto &executor = *owner->executor;
    if (_detached.load (std::memory_order_acquire)
        || executor._detached.load (std::memory_order_acquire)
        || executor._drain_join_safe.load (std::memory_order_acquire))
        return;
    if (executor.drain_until (std::chrono::steady_clock::now ()
                              + default_offload_executor_drain_grace))
        return;
    executor.detach_workers ();
}

void offload_executor_t::detach () noexcept
{
    if (_detached.exchange (true, std::memory_order_acq_rel))
        return;
    if (_impl) {
        _impl->handle.store (nullptr, std::memory_order_release);
        _impl->executor->_detached.store (true, std::memory_order_release);
        _impl->executor->detach_workers ();
    } else {
        detach_workers ();
    }
}

void offload_executor_t::detach_workers () noexcept
{
    std::lock_guard lock (_mutex);
    for (auto &worker : _workers)
        if (worker->thread.joinable ())
            worker->thread.detach ();
}

offload_executor_t &offload_executor_t::implementation () noexcept
{
    return _impl ? *_impl->executor : *this;
}

const offload_executor_t &offload_executor_t::implementation () const noexcept
{
    return _impl ? *_impl->executor : *this;
}

void offload_executor_t::submit (std::function<void ()> work)
{
    if (_impl) {
        _impl->executor->submit (std::move (work));
        return;
    }
    if (!try_submit (std::move (work))) {
        throw std::runtime_error ("offload executor is stopped");
    }
}

bool offload_executor_t::try_submit (std::function<void ()> &work)
{
    if (_impl)
        return _impl->executor->try_submit (work);
    {
        retired_worker_joiner_t retired;
        std::lock_guard lock (_mutex);
        if (_stopping)
            return false;
        maybe_start_non_role_worker_locked (retired.workers);
        _queue.push_back (work_item_t{std::move (work), std::stop_source{}});
    }
    dispatch_pending ();
    return true;
}

bool offload_executor_t::try_submit (std::function<void ()> &&work)
{
    if (_impl)
        return _impl->executor->try_submit (std::move (work));
    return try_submit (work);
}

bool offload_executor_t::try_submit_internal_preserving (std::function<void ()> &work)
{
    if (_impl)
        return _impl->executor->try_submit_internal_preserving (work);
    {
        retired_worker_joiner_t retired;
        std::lock_guard lock (_mutex);
        if (_stopping && _active == _role_active && application_queue_empty_locked ())
            return false;
        maybe_start_non_role_worker_locked (retired.workers);
        _queue.push_back (work_item_t{std::move (work), std::nullopt});
    }
    if (!publishing_role ())
        dispatch_pending ();
    return true;
}

bool offload_executor_t::try_submit_internal (std::function<void ()> work)
{
    if (_impl)
        return _impl->executor->try_submit_internal (std::move (work));
    {
        retired_worker_joiner_t retired;
        std::lock_guard lock (_mutex);
        // Already-admitted owner queues keep draining through scheduler
        // continuations. Teardown closes this path only after quiescence;
        // public work submission remains sealed as soon as stopping begins.
        if (_stopping && _active == _role_active && application_queue_empty_locked ()) {
            return false;
        }
        maybe_start_non_role_worker_locked (retired.workers);
        _queue.push_back (work_item_t{std::move (work), std::nullopt});
    }
    if (!publishing_role ())
        dispatch_pending ();
    return true;
}

namespace
{
void run_native_turn (std::function<void ()> &work) noexcept
{
    if (work)
        work ();
}

void run_native_batch (offload_executor_t::turns_t &items,
                       std::atomic<std::size_t> &next,
                       std::size_t index) noexcept
{
    for (; index < items.size (); index = next.fetch_add (1, std::memory_order_relaxed)) {
        auto work = std::move (items[index]);
        run_native_turn (work);
    }
}
} // namespace

offload_executor_t::receive_pause_t::receive_pause_t (offload_executor_t &executor,
                                                      role_t &role) noexcept :
    _executor (executor), _role (role), _entered (executor.pause_receiving (role))
{
}

offload_executor_t::receive_pause_t::~receive_pause_t ()
{
    if (_entered == role_t::receive_state_t::paused)
        return;
    auto &executor = _executor._impl ? *_executor._impl->executor : _executor;
    std::lock_guard lock (executor._mutex);
    *_role._receive_state = role_t::receive_state_t::receiving;
}

offload_executor_t::role_t::receive_state_t offload_executor_t::pause_receiving (role_t &role)
{
    if (_impl)
        return _impl->executor->pause_receiving (role);
    // Only the thread holding the role writes the state.
    const auto entered = *role._receive_state;
    if (entered == role_t::receive_state_t::paused)
        return entered;
    {
        std::lock_guard lock (_mutex);
        *role._receive_state = role_t::receive_state_t::paused;
    }
    if (entered == role_t::receive_state_t::receiving)
        dispatch_pending ();
    return entered;
}

bool offload_executor_t::try_submit_native (std::function<void ()> work)
{
    if (_impl)
        return _impl->executor->try_submit_native (std::move (work));
    {
        retired_worker_joiner_t retired;
        std::lock_guard lock (_mutex);
        if (_stopping && _active == _role_active && application_queue_empty_locked ()) {
            return false;
        }
        maybe_start_non_role_worker_locked (retired.workers);
        _queue.push_back (work_item_t{std::move (work), std::nullopt, true});
    }
    if (!publishing_role ())
        dispatch_pending ();
    return true;
}

bool offload_executor_t::try_submit_native_batch (turns_t &work)
{
    if (_impl)
        return _impl->executor->try_submit_native_batch (work);
    {
        retired_worker_joiner_t retired;
        std::lock_guard lock (_mutex);
        if (_stopping && _active == _role_active && application_queue_empty_locked ()) {
            return false;
        }
        push_batch_locked (work, retired.workers);
    }
    if (!publishing_role ())
        dispatch_pending ();
    return true;
}

void offload_executor_t::push_batch_locked (
  turns_t &work,
  std::vector<std::shared_ptr<worker_t>> &retired_workers,
  std::shared_ptr<const role_t::receive_state_t> receive_state)
{
    maybe_start_non_role_worker_locked (retired_workers);
    _queue.push_back (
      work_item_t{std::make_shared<native_batch_t> (std::move (work), std::move (receive_state)),
                  std::nullopt});
    work.clear ();
}

void offload_executor_t::drop_exhausted_batches_locked () noexcept
{
    // A running callback does not reserve an unclaimed item.
    while (!_queue.empty ()) {
        auto *batch = std::get_if<std::shared_ptr<native_batch_t>> (&_queue.front ().work);
        if (!batch || (*batch)->assigned != 0 || (*batch)->unclaimed () != 0)
            return;
        _queue.pop_front ();
    }
}

offload_executor_t::retained_work_t::retained_work_t (offload_executor_t &executor) noexcept :
    _owner (executor._impl ? executor._impl : executor._worker_owner.lock ()),
    _executor (executor._impl ? executor._impl->executor.get () : &executor)
{
    std::lock_guard lock (_executor->_mutex);
    ++_executor->_active;
}

offload_executor_t::retained_work_t::retained_work_t (retained_work_t &&other) noexcept :
    _owner (std::move (other._owner)), _executor (std::exchange (other._executor, nullptr))
{
}

offload_executor_t::retained_work_t &
offload_executor_t::retained_work_t::operator= (retained_work_t &&other) noexcept
{
    if (this != &other) {
        reset ();
        _owner = std::move (other._owner);
        _executor = std::exchange (other._executor, nullptr);
    }
    return *this;
}

offload_executor_t::retained_work_t::~retained_work_t () noexcept
{
    reset ();
}

void offload_executor_t::retained_work_t::reset () noexcept
{
    if (auto *executor = std::exchange (_executor, nullptr)) {
        std::lock_guard lock (executor->_mutex);
        executor->complete_work_locked ();
    }
    _owner.reset ();
}

offload_executor_t::retained_work_t offload_executor_t::retain_internal_work () noexcept
{
    if (_impl)
        return _impl->executor->retain_internal_work ();
    return retained_work_t (*this);
}

bool offload_executor_t::try_submit_cancellable (std::function<void (std::stop_token)> work)
{
    if (_impl)
        return _impl->executor->try_submit_cancellable (std::move (work));
    return try_submit_application (std::move (work));
}

bool offload_executor_t::try_submit_application (work_t work)
{
    {
        retired_worker_joiner_t retired;
        std::lock_guard lock (_mutex);
        if (_stopping) {
            return false;
        }
        maybe_start_non_role_worker_locked (retired.workers);
        _queue.push_back (work_item_t{std::move (work), std::stop_source{}});
    }
    dispatch_pending ();
    return true;
}

bool offload_executor_t::start_role (std::shared_ptr<role_t> role)
{
    if (_impl)
        return _impl->executor->start_role (std::move (role));
    {
        std::lock_guard lock (_mutex);
        if (_stopping)
            return false;
        const auto application =
          std::find_if (_queue.begin (), _queue.end (), [] (const auto &item) {
              return !std::holds_alternative<std::shared_ptr<role_t>> (item.work);
          });
        _queue.insert (application, work_item_t{std::move (role), std::nullopt});
    }
    dispatch_pending ();
    return true;
}

void offload_executor_t::drain_application (std::chrono::steady_clock::time_point deadline)
{
    if (_impl) {
        _impl->executor->drain_application (deadline);
        return;
    }
    {
        std::lock_guard lock (_mutex);
        _stopping = true;
    }
    request_stop ();
    wake_workers ();
    std::unique_lock lock (_mutex);
    (void) _empty.wait_until (lock, deadline, [this] {
        return application_queue_empty_locked () && _active == _role_active;
    });
}

void offload_executor_t::request_stop () noexcept
{
    if (_impl) {
        _impl->executor->request_stop ();
        return;
    }
    std::vector<std::stop_source> cancellations;
    {
        std::lock_guard lock (_mutex);
        cancellations.reserve (_active_cancellations.size ());
        for (auto *cancellation : _active_cancellations) {
            if (cancellation != nullptr) {
                cancellations.emplace_back (*cancellation);
            }
        }
    }
    for (auto &cancellation : cancellations) {
        cancellation.request_stop ();
    }
}

void offload_executor_t::drain ()
{
    if (_impl) {
        _impl->executor->drain ();
        return;
    }
    (void) drain_until (std::chrono::steady_clock::now () + default_offload_executor_drain_grace);
}

bool offload_executor_t::drain_until (std::chrono::steady_clock::time_point deadline)
{
    if (detached ())
        return false;
    if (_impl)
        return _impl->executor->drain_until (deadline);
    const char *trace_value = std::getenv ("ZLINK_CPP_HOST_STOP_TRACE");
    const bool trace_enabled = trace_value != nullptr && std::string_view (trace_value) != "0"
                               && std::string_view (trace_value) != "";
    if (trace_enabled) {
        const auto workers = owned_thread_count ();
        detail::format_diagnostic_stderr ([&] (std::ostream &line) {
            line << "zlink-cpp-host-stop stage=offload-drain-begin name=" << _thread_name
                 << " workers=" << workers;
        });
    }
    {
        std::unique_lock lock (_mutex);
        _stopping = true;
    }
    request_stop ();
    wake_workers ();
    {
        retired_worker_joiner_t retired;
        std::unique_lock lock (_mutex);
        if (!wait_for_idle_locked_until (lock, deadline)) {
            lock.unlock ();
            if (trace_enabled) {
                detail::format_diagnostic_stderr ([&] (std::ostream &line) {
                    line << "zlink-cpp-host-stop stage=offload-drain-timeout name=" << _thread_name;
                });
            }
            return false;
        }
        // Stopping with no work: every worker returns and none starts again.
        if (!_empty.wait_until (lock, deadline, [this] { return _live_workers == 0; })) {
            lock.unlock ();
            if (trace_enabled) {
                detail::format_diagnostic_stderr ([&] (std::ostream &line) {
                    line << "zlink-cpp-host-stop stage=offload-drain-timeout name=" << _thread_name;
                });
            }
            return false;
        }
        take_retired_workers_locked (retired.workers);
    }
    _drain_join_safe.store (true, std::memory_order_release);
    if (trace_enabled) {
        detail::format_diagnostic_stderr ([&] (std::ostream &line) {
            line << "zlink-cpp-host-stop stage=offload-drain-end name=" << _thread_name;
        });
    }
    return true;
}

bool offload_executor_t::wait_for_application_until (std::chrono::steady_clock::time_point deadline)
{
    if (_impl)
        return _impl->executor->wait_for_application_until (deadline);
    std::unique_lock lock (_mutex);
    return _empty.wait_until (lock, deadline, [this] {
        return application_queue_empty_locked () && _active == _role_active;
    });
}

bool offload_executor_t::wait_for_idle_until (std::chrono::steady_clock::time_point deadline)
{
    if (_impl)
        return _impl->executor->wait_for_idle_until (deadline);
    std::unique_lock lock (_mutex);
    return wait_for_idle_locked_until (lock, deadline);
}

bool offload_executor_t::wait_for_idle_locked_until (std::unique_lock<std::mutex> &lock,
                                                     std::chrono::steady_clock::time_point deadline)
{
    return _empty.wait_until (lock, deadline, [this] { return _queue.empty () && _active == 0; });
}

bool offload_executor_t::drained () const
{
    if (_impl)
        return _impl->executor->drained ();
    std::lock_guard lock (_mutex);
    return _queue.empty () && _active == 0;
}

std::size_t offload_executor_t::live_worker_count () const
{
    if (_impl)
        return _impl->executor->live_worker_count ();
    std::lock_guard lock (_mutex);
    return _live_workers;
}

std::size_t offload_executor_t::owned_thread_count () const
{
    if (_impl)
        return _impl->executor->owned_thread_count ();
    std::lock_guard lock (_mutex);
    return _workers.size ();
}

offload_executor_t::retired_worker_joiner_t::~retired_worker_joiner_t ()
{
    for (auto &worker : workers)
        if (worker->thread.joinable ())
            worker->thread.join ();
}

void offload_executor_t::start_transport (std::shared_ptr<role_t> role)
{
    if (_impl) {
        _impl->executor->start_transport (std::move (role));
        return;
    }
    retired_worker_joiner_t retired;
    std::lock_guard lock (_mutex);
    if (_stopping)
        throw std::runtime_error ("transport executor is stopped");
    _workers.reserve (_live_workers + 1);
    start_worker_locked (retired.workers, false, std::move (role));
    ++_active;
    ++_role_active;
}

void offload_executor_t::start_worker_locked (
  std::vector<std::shared_ptr<worker_t>> &retired_workers,
  bool budget_claimed,
  std::shared_ptr<role_t> role)
{
    take_retired_workers_locked (retired_workers);
    auto worker = std::make_shared<worker_t> ();
    worker->budget_claimed = budget_claimed;
    if (role)
        worker->assignment.emplace (work_item_t{std::move (role), std::nullopt});
    auto owner = _worker_owner.lock ();
    worker->thread =
      std::thread ([owner = std::move (owner), worker] { owner->executor->worker_loop (*worker); });
    _workers.push_back (std::move (worker));
    ++_live_workers;
}

void offload_executor_t::maybe_start_non_role_worker_locked (
  std::vector<std::shared_ptr<worker_t>> &retired_workers)
{
    const auto worker_limit = std::min (_max_worker_count, _role_active + _max_batch_parallelism);
    if (idle_workers_exceed_locked (_queue.size ()) || _live_workers >= worker_limit)
        return;
    bool claimed = false;
    if (_shared_budget) {
        const auto live_non_role =
          _live_workers > _role_active ? _live_workers - _role_active : std::size_t{0};
        if (!_shared_budget->try_acquire (live_non_role, 2))
            return;
        claimed = true;
    }
    try {
        start_worker_locked (retired_workers, claimed);
    }
    catch (...) {
        if (claimed)
            _shared_budget->release ();
        throw;
    }
}

// A returning worker leaves the running range. It no longer needs the mutex,
// so joining it after unlocking waits only for its thread exit.
void offload_executor_t::retire_current_worker_locked (worker_t &worker)
{
    const auto running = _workers.begin () + static_cast<std::ptrdiff_t> (_live_workers);
    const auto self = std::find_if (_workers.begin (), running, [&worker] (const auto &candidate) {
        return candidate.get () == &worker;
    });
    const bool release_budget = _shared_budget && (*self)->budget_claimed;
    (*self)->budget_claimed = false;
    std::iter_swap (self, running - 1);
    --_live_workers;
    if (release_budget)
        _shared_budget->release ();
    _empty.notify_all ();
}

void offload_executor_t::take_retired_workers_locked (std::vector<std::shared_ptr<worker_t>> &out)
{
    const auto retired = _workers.begin () + static_cast<std::ptrdiff_t> (_live_workers);
    out.insert (out.end (), std::make_move_iterator (retired),
                std::make_move_iterator (_workers.end ()));
    _workers.erase (retired, _workers.end ());
}

bool offload_executor_t::application_queue_empty_locked () const noexcept
{
    // Initial roles form the queue prefix; the tail classifies the application
    // queue without retaining a second queue or count.
    return _queue.empty () || std::holds_alternative<std::shared_ptr<role_t>> (_queue.back ().work);
}

void offload_executor_t::complete_work_locked ()
{
    --_active;
    if (application_queue_empty_locked () && _active == _role_active)
        _empty.notify_all ();
}

bool offload_executor_t::publishing_role () const noexcept
{
    // The publication scope identifies the executor deferring its normal wakes.
    return _publishing_executor == this;
}

bool offload_executor_t::idle_workers_exceed_locked (std::size_t count) const noexcept
{
    // Stops at the (count + 1)th idle worker; an empty queue needs only the head.
    for (auto *worker = _idle_head; worker; worker = worker->next_idle)
        if (count-- == 0)
            return true;
    return false;
}

void offload_executor_t::add_idle_locked (worker_t &worker) noexcept
{
    worker.next_idle = _idle_head;
    worker.previous_idle = nullptr;
    if (_idle_head)
        _idle_head->previous_idle = &worker;
    _idle_head = &worker;
}

void offload_executor_t::remove_idle_locked (worker_t &worker) noexcept
{
    if (worker.previous_idle)
        worker.previous_idle->next_idle = worker.next_idle;
    else
        _idle_head = worker.next_idle;
    if (worker.next_idle)
        worker.next_idle->previous_idle = worker.previous_idle;
    worker.previous_idle = worker.next_idle = nullptr;
}

std::deque<offload_executor_t::work_item_t>::iterator
offload_executor_t::next_assignable_locked (bool rotating) noexcept
{
    return std::find_if (_queue.begin (), _queue.end (), [this, rotating] (const auto &item) {
        const auto *batch = std::get_if<std::shared_ptr<native_batch_t>> (&item.work);
        if (!batch)
            return true;
        // The role that handed the batch over ends its rotation or pauses soon
        // and then looks here itself.
        if (rotating && (*batch)->receive_state
            && *(*batch)->receive_state == role_t::receive_state_t::receiving)
            return false;
        // Workers do not return to the idle set of a stopping pool, so each
        // of them takes an item first.
        const auto unclaimed = (*batch)->unclaimed ();
        return (*batch)->assigned < (_stopping ? unclaimed : std::min<std::size_t> (unclaimed, 1));
    });
}

void offload_executor_t::begin_batch_locked (worker_t &worker) noexcept
{
    if (auto *batch = std::get_if<std::shared_ptr<native_batch_t>> (&worker.assignment->work)) {
        // Release the reservation before claiming. The pool mutex keeps the
        // wake decision from seeing the two operations out of order.
        --(*batch)->assigned;
        worker.first_batch_index = (*batch)->next.fetch_add (1, std::memory_order_relaxed);
        drop_exhausted_batches_locked ();
    }
}

std::shared_ptr<offload_executor_t::worker_t>
offload_executor_t::assign_worker_locked (worker_t *current, bool rotation_ended)
{
    drop_exhausted_batches_locked ();
    const auto work = next_assignable_locked (!current && !rotation_ended);
    if (work == _queue.end ())
        return nullptr;
    // An assigned current worker is the receiver returning from publication;
    // an unassigned current worker has just registered its idle membership.
    auto *receiver = current && current->assignment ? current : nullptr;
    if (receiver && (_stopping || std::holds_alternative<std::shared_ptr<role_t>> (work->work)))
        return nullptr;
    const bool next_is_role = std::holds_alternative<std::shared_ptr<role_t>> (work->work);
    if (!next_is_role && !_stopping && !receiver && _running_non_role >= _max_batch_parallelism)
        return nullptr;
    auto *available = current && !receiver ? current : _idle_head;
    if (!available)
        return nullptr;
    auto assigned = available->shared_from_this ();
    remove_idle_locked (*available);
    auto *queue_worker = available;
    if (receiver) {
        available->assignment = std::move (receiver->assignment);
        receiver->assignment.reset ();
        queue_worker = receiver;
    }
    if (auto *batch = std::get_if<std::shared_ptr<native_batch_t>> (&work->work)) {
        ++(*batch)->assigned;
        queue_worker->assignment.emplace (work_item_t{*batch, std::nullopt});
    } else {
        queue_worker->assignment.emplace (std::move (*work));
        if (work == _queue.begin ())
            _queue.pop_front ();
        else
            _queue.erase (work);
    }
    if (receiver)
        begin_batch_locked (*receiver);
    // Moving a role preserves its credit. Only newly assigned work acquires a credit.
    ++_active;
    if (std::holds_alternative<std::shared_ptr<role_t>> (queue_worker->assignment->work))
        ++_role_active;
    else {
        ++_running_non_role;
        if (queue_worker->assignment->cancellation)
            _active_cancellations.push_back (&*queue_worker->assignment->cancellation);
    }
    return assigned;
}

void offload_executor_t::dispatch_pending ()
{
    if (_impl) {
        _impl->executor->dispatch_pending ();
        return;
    }
    std::unique_lock lock (_mutex);
    while (auto worker = assign_worker_locked (nullptr)) {
        lock.unlock ();
        worker->ready.notify_one ();
        lock.lock ();
    }
}

void offload_executor_t::wake_workers ()
{
    std::vector<std::shared_ptr<worker_t>> workers;
    {
        std::lock_guard lock (_mutex);
        workers = _workers;
    }
    for (const auto &worker : workers)
        worker->ready.notify_one ();
}

std::shared_ptr<offload_executor_t::worker_t> offload_executor_t::try_handoff (worker_t &worker)
{
    retired_worker_joiner_t retired;
    std::unique_lock lock (_mutex, std::try_to_lock);
    if (!lock.owns_lock ())
        return nullptr;
    auto &role = std::get<std::shared_ptr<role_t>> (worker.assignment->work);
    if (auto *turns = role ? role->completions () : nullptr) {
        // Only a pool whose other workers run continuations takes the rotation;
        // a pool holding just its receivers leaves it to dispatch_remaining.
        if (turns->empty () || _stopping || _live_workers <= _role_active)
            return nullptr;
        // Publish the whole rotation under this lock. Each continuation stays
        // separately claimable by any worker of the pool (§4.4).
        push_batch_locked (*turns, retired.workers, role->_receive_state);
        // Without an idle worker the receiver keeps its role and busy workers
        // take the queued continuations when their current item returns.
        if (!_idle_head)
            return nullptr;
    }
    return assign_worker_locked (&worker);
}

std::shared_ptr<offload_executor_t::worker_t>
offload_executor_t::assign_after_rotation (const role_t &role)
{
    // Without a handoff no worker joined the batches in this rotation, and the
    // role may not pause for long. One more worker passes a blocked item.
    if (*role._receive_state != role_t::receive_state_t::receiving)
        return nullptr;
    std::lock_guard lock (_mutex);
    return assign_worker_locked (nullptr, true);
}

void offload_executor_t::worker_loop (worker_t &worker)
{
    // Diagnostics read the OS thread name; Linux keeps at most 15 characters.
#if defined(__linux__)
    (void) pthread_setname_np (pthread_self (), _thread_name.substr (0, 15).c_str ());
#elif defined(__APPLE__)
    (void) pthread_setname_np (_thread_name.substr (0, 15).c_str ());
#endif
    const char *trace_value = std::getenv ("ZLINK_CPP_HOST_STOP_TRACE");
    const bool trace_enabled = trace_value != nullptr && std::string_view (trace_value) != "0"
                               && std::string_view (trace_value) != "";
    if (trace_enabled) {
        detail::format_diagnostic_stderr ([this] (std::ostream &line) {
            line << "zlink-cpp-host-stop stage=offload-worker-start name=" << _thread_name
                 << " executor=" << this;
        });
    }
    while (true) {
        if (!worker.assignment) {
            std::unique_lock lock (_mutex);
            add_idle_locked (worker);
            const auto ready = [&] {
                if (worker.assignment || _stopping)
                    return true;
                const auto next = next_assignable_locked ();
                if (next == _queue.end ())
                    return false;
                if (std::holds_alternative<std::shared_ptr<role_t>> (next->work))
                    return true;
                return _running_non_role < _max_batch_parallelism;
            };
            const bool woke = _idle_timeout.count () == 0
                                ? (worker.ready.wait (lock, ready), true)
                                : worker.ready.wait_for (lock, _idle_timeout, ready);
            if (!worker.assignment && !assign_worker_locked (&worker)) {
                remove_idle_locked (worker);
                if (_stopping || (!woke && _live_workers > _min_worker_count)) {
                    retire_current_worker_locked (worker);
                    lock.unlock ();
                    if (trace_enabled) {
                        detail::format_diagnostic_stderr ([this] (std::ostream &line) {
                            line << "zlink-cpp-host-stop stage=offload-worker-exit name="
                                 << _thread_name << " executor=" << this;
                        });
                    }
                    return;
                }
                continue;
            }
            begin_batch_locked (worker);
            // The next worker is on its way before this one can block.
            const auto following =
              std::holds_alternative<std::shared_ptr<native_batch_t>> (worker.assignment->work)
                ? assign_worker_locked (nullptr)
                : nullptr;
            lock.unlock ();
            if (following)
                following->ready.notify_one ();
        }
        auto &item = *worker.assignment;
        if (auto *role = std::get_if<std::shared_ptr<role_t>> (&item.work)) {
            // Neither receive nor publication exceptions enter the application
            // exception boundary. Both stacks return before a handoff.
            if ((*role)->run ()) {
                bool published;
                {
                    struct publication_scope_t
                    {
                        offload_executor_t *previous;
                        ~publication_scope_t () { _publishing_executor = previous; }
                    } publication{std::exchange (_publishing_executor, this)};
                    published = (*role)->publish ();
                }
                auto woken = try_handoff (worker);
                if (!woken) {
                    (*role)->dispatch_remaining ();
                    woken = assign_after_rotation (**role);
                }
                if (woken)
                    woken->ready.notify_one ();
                if (published || woken)
                    dispatch_pending ();
                continue;
            }
            pause_receiving (**role);
        } else {
            // A receiver must never be mistaken for a reusable application
            // worker, including while running management turns before wait.
            const auto previous_executor = std::exchange (_current_worker_executor, this);
            if (auto *batch = std::get_if<std::shared_ptr<native_batch_t>> (&item.work)) {
                run_native_batch ((*batch)->items, (*batch)->next, worker.first_batch_index);
            } else if (item.native) {
                run_native_turn (std::get<std::function<void ()>> (item.work));
            } else {
                run_application_turn ([&] {
                    std::visit (
                      [&] (auto &callback) {
                          using callback_t = std::decay_t<decltype (callback)>;
                          if constexpr (std::is_same_v<callback_t, std::shared_ptr<role_t>>
                                        || std::is_same_v<callback_t,
                                                          std::shared_ptr<native_batch_t>>) {
                              // Receive roles and batches never enter this boundary.
                          } else if (callback) {
                              if constexpr (std::is_invocable_v<decltype (callback),
                                                                std::stop_token>)
                                  callback (item.cancellation ? item.cancellation->get_token ()
                                                              : std::stop_token{});
                              else
                                  callback ();
                          }
                      },
                      item.work);
                });
            }
            _current_worker_executor = previous_executor;
        }
        const bool was_role = std::holds_alternative<std::shared_ptr<role_t>> (item.work);
        item.work = std::function<void ()>{};
        {
            std::lock_guard lock (_mutex);
            drop_exhausted_batches_locked ();
            if (item.cancellation) {
                const auto active = std::find (_active_cancellations.begin (),
                                               _active_cancellations.end (), &*item.cancellation);
                if (active != _active_cancellations.end ())
                    _active_cancellations.erase (active);
            }
            worker.assignment.reset ();
            if (was_role)
                --_role_active;
            else
                --_running_non_role;
            complete_work_locked ();
            if (was_role && _live_workers > _max_worker_count) {
                retire_current_worker_locked (worker);
                return;
            }
        }
    }
}

} // namespace zlink::framework::runtime
