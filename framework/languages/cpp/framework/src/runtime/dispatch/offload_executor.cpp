/* SPDX-License-Identifier: Elastic-2.0 */

#include "../utils/available_processor_count.hpp"

#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/diagnostics/diagnostic_stderr.hpp"

#include <algorithm>
#include <cstdlib>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <mutex>

#if defined(__linux__) || defined(__APPLE__)
#include <pthread.h>
#endif

namespace zlink::framework::runtime
{

thread_local offload_executor_t *offload_executor_t::_publishing_executor = nullptr;

std::shared_ptr<shared_worker_budget_t> default_application_worker_budget ()
{
    static auto budget =
      std::make_shared<shared_worker_budget_t> (default_channel_handler_worker_count ());
    return budget;
}

std::shared_ptr<offload_executor_t> infrastructure_executor ()
{
    static std::mutex mutex;
    static std::weak_ptr<offload_executor_t> shared;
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

#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
thread_local const offload_executor_t *offload_executor_t::_current_worker_executor = nullptr;

const offload_executor_t *offload_executor_t::current_worker_executor () noexcept
{
    return _current_worker_executor;
}

#endif

offload_executor_t::offload_executor_t (std::size_t worker_count,
                                        std::string thread_name,
                                        std::size_t max_batch_parallelism,
                                        std::shared_ptr<shared_worker_budget_t> shared_budget) :
    offload_executor_t (worker_count == 0 ? 1 : worker_count,
                        worker_count == 0 ? 1 : worker_count,
                        std::chrono::milliseconds{0},
                        std::move (thread_name),
                        max_batch_parallelism,
                        std::move (shared_budget))
{
}

offload_executor_t::offload_executor_t (std::size_t min_worker_count,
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
    retired_worker_joiner_t retired;
    std::lock_guard lock (_mutex);
    _workers.reserve (_max_worker_count);
    _active_cancellations.reserve (_max_worker_count);
    for (std::size_t i = 0; i < _min_worker_count; ++i) {
        start_worker_locked (retired.workers);
    }
}

offload_executor_t::~offload_executor_t ()
{
    drain ();
}

void offload_executor_t::submit (std::function<void ()> work)
{
    if (!try_submit (std::move (work))) {
        throw std::runtime_error ("offload executor is stopped");
    }
}

bool offload_executor_t::try_submit (std::function<void ()> work)
{
    return try_submit_application (std::move (work));
}

bool offload_executor_t::try_submit_internal (std::function<void ()> work)
{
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

offload_executor_t::retained_work_t::retained_work_t (offload_executor_t &executor) noexcept :
    _executor (&executor)
{
    std::lock_guard lock (executor._mutex);
    ++executor._active;
}

offload_executor_t::retained_work_t::retained_work_t (retained_work_t &&other) noexcept :
    _executor (std::exchange (other._executor, nullptr))
{
}

offload_executor_t::retained_work_t &
offload_executor_t::retained_work_t::operator= (retained_work_t &&other) noexcept
{
    if (this != &other) {
        reset ();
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
}

offload_executor_t::retained_work_t offload_executor_t::retain_internal_work () noexcept
{
    return retained_work_t (*this);
}

bool offload_executor_t::try_submit_cancellable (std::function<void (std::stop_token)> work)
{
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

void offload_executor_t::drain_application ()
{
    {
        std::lock_guard lock (_mutex);
        _stopping = true;
    }
    request_stop ();
    wake_workers ();
    std::unique_lock lock (_mutex);
    _empty.wait (lock,
                 [this] { return application_queue_empty_locked () && _active == _role_active; });
}

void offload_executor_t::request_stop () noexcept
{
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
    (void) drain_until (std::chrono::steady_clock::time_point::max ());
}

bool offload_executor_t::drain_until (std::chrono::steady_clock::time_point deadline)
{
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
        _empty.wait (lock, [this] { return _live_workers == 0; });
        take_retired_workers_locked (retired.workers);
    }
    if (trace_enabled) {
        detail::format_diagnostic_stderr ([&] (std::ostream &line) {
            line << "zlink-cpp-host-stop stage=offload-drain-end name=" << _thread_name;
        });
    }
    return true;
}

bool offload_executor_t::wait_for_idle_until (std::chrono::steady_clock::time_point deadline)
{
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
    std::lock_guard lock (_mutex);
    return _queue.empty () && _active == 0;
}

std::size_t offload_executor_t::live_worker_count () const
{
    std::lock_guard lock (_mutex);
    return _live_workers;
}

std::size_t offload_executor_t::owned_thread_count () const
{
    std::lock_guard lock (_mutex);
    return _workers.size ();
}

offload_executor_t::retired_worker_joiner_t::~retired_worker_joiner_t ()
{
    for (auto &worker : workers)
        if (worker->thread.joinable ())
            worker->thread.join ();
}

void offload_executor_t::start_worker_locked (
  std::vector<std::shared_ptr<worker_t>> &retired_workers, bool budget_claimed)
{
    take_retired_workers_locked (retired_workers);
    auto worker = std::make_shared<worker_t> ();
    worker->budget_claimed = budget_claimed;
    auto *slot = worker.get ();
    worker->thread = std::thread ([this, slot] { worker_loop (*slot); });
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
void offload_executor_t::retire_current_worker_locked ()
{
    const auto running = _workers.begin () + static_cast<std::ptrdiff_t> (_live_workers);
    const auto self = std::find_if (_workers.begin (), running, [] (const auto &worker) {
        return worker->thread.get_id () == std::this_thread::get_id ();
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

std::shared_ptr<offload_executor_t::worker_t>
offload_executor_t::assign_worker_locked (worker_t *current)
{
    if (_queue.empty ())
        return nullptr;
    // An assigned current worker is the receiver returning from publication;
    // an unassigned current worker has just registered its idle membership.
    auto *receiver = current && current->assignment ? current : nullptr;
    if (receiver
        && (_stopping || std::holds_alternative<std::shared_ptr<role_t>> (_queue.front ().work)))
        return nullptr;
    const bool next_is_role =
      std::holds_alternative<std::shared_ptr<role_t>> (_queue.front ().work);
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
    queue_worker->assignment.emplace (std::move (_queue.front ()));
    _queue.pop_front ();
    // Moving a role preserves its credit. Only the queue head acquires a credit.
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
    std::unique_lock lock (_mutex, std::try_to_lock);
    if (!lock.owns_lock ())
        return nullptr;
    return assign_worker_locked (&worker);
}

void offload_executor_t::worker_loop (worker_t &worker)
{
    // Diagnostics read the OS thread name; Linux keeps at most 15 characters.
#if defined(__linux__)
    (void) pthread_setname_np (pthread_self (), _thread_name.substr (0, 15).c_str ());
#elif defined(__APPLE__)
    (void) pthread_setname_np (_thread_name.substr (0, 15).c_str ());
#endif
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
    const auto previous_executor = std::exchange (_current_worker_executor, this);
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
                if (_queue.empty ())
                    return false;
                if (std::holds_alternative<std::shared_ptr<role_t>> (_queue.front ().work))
                    return true;
                return _running_non_role < _max_batch_parallelism;
            };
            const bool woke = _idle_timeout.count () == 0
                                ? (worker.ready.wait (lock, ready), true)
                                : worker.ready.wait_for (lock, _idle_timeout, ready);
            if (!worker.assignment && !assign_worker_locked (&worker)) {
                remove_idle_locked (worker);
                if (_stopping || (!woke && _live_workers > _min_worker_count)) {
                    retire_current_worker_locked ();
                    lock.unlock ();
                    if (trace_enabled) {
                        detail::format_diagnostic_stderr ([this] (std::ostream &line) {
                            line << "zlink-cpp-host-stop stage=offload-worker-exit name="
                                 << _thread_name << " executor=" << this;
                        });
                    }
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
                    _current_worker_executor = previous_executor;
#endif
                    return;
                }
                continue;
            }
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
                auto successor = try_handoff (worker);
                if (successor)
                    successor->ready.notify_one ();
                if (published || successor)
                    dispatch_pending ();
                continue;
            }
        } else {
            run_application_turn ([&] {
                std::visit (
                  [&] (auto &callback) {
                      if constexpr (std::is_same_v<std::decay_t<decltype (callback)>,
                                                   std::shared_ptr<role_t>>) {
                          // Receive roles never enter this boundary.
                      } else if (callback) {
                          if constexpr (std::is_invocable_v<decltype (callback), std::stop_token>)
                              callback (item.cancellation ? item.cancellation->get_token ()
                                                          : std::stop_token{});
                          else
                              callback ();
                      }
                  },
                  item.work);
            });
        }
        const bool was_role = std::holds_alternative<std::shared_ptr<role_t>> (item.work);
        item.work = std::function<void ()>{};
        {
            std::lock_guard lock (_mutex);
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
        }
    }
}

} // namespace zlink::framework::runtime
