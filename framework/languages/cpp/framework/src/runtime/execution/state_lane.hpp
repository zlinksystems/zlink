/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/dispatch/offload_executor.hpp"
#include <zlink/framework/contracts/dispatch/task.hpp>
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
#include "runtime/execution/infrastructure_wait_guard.hpp"
#endif

#include <atomic>
#include <deque>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace zlink::framework::runtime
{

namespace state_lane_internal
{
template <typename T> struct task_result_t
{
    using value_t = T;
    static constexpr bool asynchronous = false;
};
template <typename T> struct task_result_t<task_t<T>>
{
    using value_t = T;
    static constexpr bool asynchronous = true;
};

#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
template <typename T> class boxed_future_t;
inline bool pending_wait_is_unsafe (std::future_status status,
                                    const offload_executor_t *target_executor) noexcept
{
    return status == std::future_status::timeout
           && offload_executor_t::current_worker_executor () == target_executor;
}

void check_pending_infrastructure_wait (std::future_status status, const char *site) noexcept;
template <typename Future> decltype (auto) get (Future &&future, const char *site);
template <typename Future> void wait (Future &&future, const char *site);
template <typename Future, typename Rep, typename Period>
std::future_status
wait_for (Future &&future, const std::chrono::duration<Rep, Period> &timeout, const char *site);
template <typename Future, typename Clock, typename Duration>
std::future_status wait_until (Future &&future,
                               const std::chrono::time_point<Clock, Duration> &deadline,
                               const char *site);

template <typename Future> class checked_future_t
{
  public:
    explicit checked_future_t (Future future, const offload_executor_t *target_executor) :
        _future (std::move (future)), _target_executor (target_executor)
    {
    }
    checked_future_t (checked_future_t &&) noexcept = default;
    checked_future_t &operator= (checked_future_t &&) noexcept = default;
    checked_future_t (const checked_future_t &) = delete;
    checked_future_t &operator= (const checked_future_t &) = delete;

    bool valid () const noexcept { return _future.valid (); }
    decltype (auto) get ()
    {
        check_wait ("state-lane/get");
        return get_result (_future);
    }
    void wait () const
    {
        check_wait ("state-lane/wait");
        underlying_future (_future).wait ();
    }

    template <typename Rep, typename Period>
    std::future_status wait_for (const std::chrono::duration<Rep, Period> &timeout) const
    {
        if (timeout > timeout.zero ())
            check_wait ("state-lane/wait_for");
        return underlying_future (_future).wait_for (timeout);
    }

    template <typename Clock, typename Duration>
    std::future_status wait_until (const std::chrono::time_point<Clock, Duration> &deadline) const
    {
        if (deadline > Clock::now ())
            check_wait ("state-lane/wait_until");
        return underlying_future (_future).wait_until (deadline);
    }

  private:
    void check_wait (const char *site) const
    {
        if (pending_wait_is_unsafe (underlying_future (_future).wait_for (std::chrono::seconds (0)),
                                    _target_executor))
            ::zlink::framework::detail::fail_infrastructure_wait (site);
    }

    template <typename T> static const T &underlying_future (const T &future) { return future; }
    template <typename T> static const auto &underlying_future (const boxed_future_t<T> &future)
    {
        return future._future;
    }
    template <typename T> static decltype (auto) get_result (T &future) { return future.get (); }
    template <typename T> static T get_result (boxed_future_t<T> &future)
    {
        return std::move (*future._future.get ());
    }

    Future _future;
    const offload_executor_t *_target_executor;
};
#endif
template <typename T> class boxed_future_t
{
  public:
    using stored_t = std::unique_ptr<T>;

    explicit boxed_future_t (std::future<stored_t> future) : _future (std::move (future)) {}

    boxed_future_t (boxed_future_t &&) noexcept = default;
    boxed_future_t &operator= (boxed_future_t &&) noexcept = default;
    boxed_future_t (const boxed_future_t &) = delete;
    boxed_future_t &operator= (const boxed_future_t &) = delete;

    bool valid () const noexcept { return _future.valid (); }
    void wait () const
    {
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
        state_lane_internal::wait (_future, "state-lane/boxed-wait");
#else
        _future.wait ();
#endif
    }

    template <typename Rep, typename Period>
    std::future_status wait_for (const std::chrono::duration<Rep, Period> &timeout) const
    {
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
        return state_lane_internal::wait_for (_future, timeout, "state-lane/boxed-wait_for");
#else
        return _future.wait_for (timeout);
#endif
    }

    template <typename Clock, typename Duration>
    std::future_status wait_until (const std::chrono::time_point<Clock, Duration> &deadline) const
    {
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
        return state_lane_internal::wait_until (_future, deadline, "state-lane/boxed-wait_until");
#else
        return _future.wait_until (deadline);
#endif
    }

    T get ()
    {
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
        auto stored = state_lane_internal::get (_future, "state-lane/boxed-get");
        return std::move (*stored);
#else
        return std::move (*_future.get ());
#endif
    }

  private:
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
    template <typename Future> friend class checked_future_t;
#endif
    std::future<stored_t> _future;
};

#if defined(_MSC_VER)
// MSVC's promise implementation assigns the result into shared state. Box
// only value types that cannot satisfy that implementation detail; all usual
// results retain std::future and the allocation-free path.
template <typename T>
inline constexpr bool requires_boxed_result_v =
  !std::is_void_v<T> && !std::is_reference_v<T> && !std::is_move_assignable_v<T>;
#else
template <typename T> inline constexpr bool requires_boxed_result_v = false;
#endif

template <typename T, bool Boxed = requires_boxed_result_v<T>> struct result_bridge_t
{
    using stored_t = T;
    using future_t = std::future<T>;

    static future_t make_future (std::future<stored_t> future) { return future; }

    template <typename U> static decltype (auto) store (U &&value)
    {
        return std::forward<U> (value);
    }
};

template <typename T> struct result_bridge_t<T, true>
{
    using stored_t = std::unique_ptr<T>;
    using future_t = boxed_future_t<T>;

    static future_t make_future (std::future<stored_t> future)
    {
        return future_t (std::move (future));
    }

    template <typename U> static stored_t store (U &&value)
    {
        return std::make_unique<T> (std::forward<U> (value));
    }
};
} // namespace state_lane_internal

// Single-owner execution lane for one component's mutable state.  This is
// deliberately separate from serial_execution_queue_t: a state owner needs
// FIFO single-turn execution, not handler admission or lifecycle policy.
struct state_lane_test_access_t;

class state_lane_t
{
    friend struct state_lane_test_access_t;

  public:
    state_lane_t ();
    explicit state_lane_t (std::shared_ptr<offload_executor_t> executor);
    explicit state_lane_t (offload_executor_t &executor) noexcept;
    ~state_lane_t ();

    state_lane_t (const state_lane_t &) = delete;
    state_lane_t &operator= (const state_lane_t &) = delete;

    offload_executor_t &executor () const noexcept { return _executor; }

    template <typename Work>
    auto run (Work &&work) -> typename state_lane_internal::result_bridge_t<
                             std::invoke_result_t<std::decay_t<Work> &>>::future_t
    {
        using result_t = std::invoke_result_t<std::decay_t<Work> &>;
        using bridge_t = state_lane_internal::result_bridge_t<result_t>;
        using stored_t = typename bridge_t::stored_t;

        throw_if_reentrant ();
        if (_closed.load (std::memory_order_acquire)) {
            throw std::runtime_error ("state lane is closed");
        }

        std::promise<stored_t> completion;
        auto result = bridge_t::make_future (completion.get_future ());
        auto invoke_work =
          [work = std::forward<Work> (work)] (std::promise<stored_t> &completion) mutable {
              try {
                  if constexpr (std::is_void_v<result_t>) {
                      std::invoke (work);
                      completion.set_value ();
                  } else {
                      completion.set_value (bridge_t::store (std::invoke (work)));
                  }
              }
              catch (...) {
                  completion.set_exception (std::current_exception ());
              }
          };
        if (schedule_drain (true, [&] { invoke_work (completion); }))
            return result;
        auto pending_completion = std::make_shared<std::promise<stored_t>> (std::move (completion));
        if (!enqueue (
              [pending_completion, invoke_work = std::move (invoke_work)] () mutable {
                  invoke_work (*pending_completion);
              },
              [pending_completion] (std::exception_ptr error) {
                  pending_completion->set_exception (std::move (error));
              })) {
            throw std::runtime_error ("state lane is closed");
        }
        schedule_drain (true);
        return result;
    }

    // Keeps the existing caller-grant behavior for synchronous callers whose
    // lane turn is also their caller-thread boundary.
    template <typename Work>
    auto run_sync (Work &&work) -> std::invoke_result_t<std::decay_t<Work> &>
    {
        return run_sync_impl<false> (std::forward<Work> (work));
    }

    // Completes a synchronous source submission on the lane. If the lane is
    // busy, its existing drain executes this turn and the caller observes only
    // its result.
    template <typename Work>
    auto run_sync_result (Work &&work) -> std::invoke_result_t<std::decay_t<Work> &>
    {
        return run_sync_impl<true> (std::forward<Work> (work));
    }

  private:
    template <bool drain_contended, typename Work>
    auto run_sync_impl (Work &&work) -> std::invoke_result_t<std::decay_t<Work> &>
    {
        using value_t = std::invoke_result_t<std::decay_t<Work> &>;
        using stored_t = std::conditional_t<
          std::is_void_v<value_t>, bool,
          std::conditional_t<std::is_reference_v<value_t>,
                             std::add_pointer_t<std::remove_reference_t<value_t>>, value_t>>;
        throw_if_reentrant ();
        struct synchronous_turn_t
        {
            Work &work;
            std::optional<stored_t> result;
            std::exception_ptr error;
        } turn{work};
        const auto invoke_work = [&turn] {
            try {
                if constexpr (std::is_void_v<value_t>) {
                    std::invoke (turn.work);
                } else if constexpr (std::is_reference_v<value_t>) {
                    auto &&value = std::invoke (turn.work);
                    turn.result.emplace (std::addressof (value));
                } else {
                    turn.result.emplace (std::invoke (turn.work));
                }
            }
            catch (...) {
                turn.error = std::current_exception ();
            }
        };
        if (!schedule_drain (true, invoke_work)) {
            if constexpr (drain_contended) {
                // The lane's existing drain runs this turn in FIFO order.
                auto completed = run (std::forward<Work> (work));
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
                if (offload_executor_t::current_worker_executor () == &_executor || current ()) {
                    infrastructure_wait_guard::infrastructure_scope_t scope (this);
                    infrastructure_wait_guard::before_condition_wait (
                      infrastructure_wait_guard::wait_relation_t::dependent_completion,
                      [&] {
                          return completed.wait_for (std::chrono::seconds::zero ())
                                 == std::future_status::ready;
                      },
                      "state-lane/run_sync_result");
                }
#endif
                return completed.get ();
            }
            auto grant = std::make_shared<std::promise<void>> ();
            auto granted = grant->get_future ();
            if (!enqueue ({}, [grant] (std::exception_ptr error) {
                    if (error)
                        grant->set_exception (std::move (error));
                    else
                        grant->set_value ();
                }))
                throw std::runtime_error ("state lane is closed");
            schedule_drain (true);
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
            if (offload_executor_t::current_worker_executor () == &_executor || current ()) {
                infrastructure_wait_guard::infrastructure_scope_t scope (this);
                infrastructure_wait_guard::before_condition_wait (
                  infrastructure_wait_guard::wait_relation_t::dependent_completion,
                  [&] {
                      return granted.wait_for (std::chrono::seconds::zero ())
                             == std::future_status::ready;
                  },
                  "state-lane/run_sync");
            }
#endif
            granted.get ();
            {
                const current_scope_t scope (this);
                invoke_work ();
            }
            drain_loop ();
        }
        // Observe the result after leaving the lane scope and continuing its drain.
        if (turn.error)
            std::rethrow_exception (turn.error);
        if constexpr (std::is_reference_v<value_t>)
            return static_cast<value_t> (**turn.result);
        else if constexpr (!std::is_void_v<value_t>)
            return std::move (*turn.result);
        else
            return;
    }

  public:
    template <typename Work> auto run_checked (Work &&work)
    {
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
        auto result = run (std::forward<Work> (work));
        return state_lane_internal::checked_future_t<decltype (result)> (std::move (result),
                                                                         &_executor);
#else
        return run (std::forward<Work> (work));
#endif
    }

    template <typename Work> auto run_task (Work &&work)
    {
        using work_result_t = std::invoke_result_t<std::decay_t<Work> &>;
        using traits_t = state_lane_internal::task_result_t<work_result_t>;
        using value_t = typename traits_t::value_t;
        using invocation_t =
          std::conditional_t<traits_t::asynchronous, task_t<value_t>, result_t<value_t>>;
        throw_if_reentrant ();
        auto invoke_work = [work = std::forward<Work> (work)] () mutable -> invocation_t {
            const auto failed = [] (result_t<value_t> error) -> invocation_t {
                if constexpr (traits_t::asynchronous)
                    return task_t<value_t> (std::move (error));
                else
                    return error;
            };
            try {
                if constexpr (traits_t::asynchronous) {
                    return std::invoke (work);
                } else if constexpr (std::is_void_v<value_t>) {
                    std::invoke (work);
                    return result_t<void>::success ();
                } else {
                    return result_t<value_t>::success (std::invoke (work));
                }
            }
            catch (const framework_exception_t &) {
                return failed (
                  detail::result_access_t::failure<value_t> (std::current_exception ()));
            }
            catch (const std::invalid_argument &) {
                return failed (detail::current_exception_result<value_t> ());
            }
            catch (const std::exception &error) {
                return failed (result_t<value_t>::failure (framework_error_kind_t::internal_failure,
                                                           error.what ()));
            }
            catch (...) {
                return failed (result_t<value_t>::failure (framework_error_kind_t::internal_failure,
                                                           "unhandled state lane exception"));
            }
        };
        std::optional<invocation_t> inline_result;
        if (schedule_drain (true, [&] { inline_result.emplace (invoke_work ()); })) {
            // The lane scope and drain claim end before the caller observes either result.
            if constexpr (traits_t::asynchronous)
                return std::move (*inline_result);
            else
                return task_t<value_t> (std::move (*inline_result));
        }
        auto completion = std::make_shared<task_completion_source_t<value_t>> ();
        auto task = completion->task ();
        // A dependent may wait for another turn on this lane. Result delivery
        // must therefore leave its executor, as well as its lane-current scope.
        const auto dispatcher = detail::borrow_completion_dispatcher ();
        auto deliver = [dispatcher] (std::shared_ptr<task_completion_source_t<value_t>> completion,
                                     result_t<value_t> result, auto work) {
            const auto *owner = completion.get ();
            detail::dispatch_completion (
              [completion = std::move (completion), result = std::move (result),
               work = std::move (work)] () mutable { completion->complete (std::move (result)); },
              false, owner, dispatcher);
        };
        // Successful turns must not leave a second result owner in abandonment.
        const std::weak_ptr<task_completion_source_t<value_t>> abandoned = completion;
        if (!enqueue (
              [deliver, dispatcher, completion = std::move (completion),
               invoke_work = std::move (invoke_work)] () mutable {
                  auto result = invoke_work ();
                  if constexpr (traits_t::asynchronous) {
                      detail::observe_task_completion (
                        result, [deliver, completion] (result_t<value_t> terminal) mutable {
                            deliver (std::move (completion), std::move (terminal), [] {});
                        });
                      // Release invocation captures outside this drain without
                      // retaining their lane until the inner task completes.
                      const auto *owner = completion.get ();
                      detail::dispatch_completion (
                        [work = std::move (invoke_work), completion = std::move (completion)] {},
                        false, owner, dispatcher);
                  } else {
                      // A queued capture may own this lane. Its final release
                      // must leave the worker together with result delivery.
                      deliver (std::move (completion), std::move (result), std::move (invoke_work));
                  }
              },
              [deliver, abandoned] (std::exception_ptr) {
                  auto error = result_t<value_t>::failure (framework_error_kind_t::shutting_down,
                                                           "state lane is closed");
                  // An abandoned mailbox item still owns its work callback.
                  deliver (abandoned.lock (), std::move (error), [] {});
              }))
            throw std::runtime_error ("state lane is closed");
        schedule_drain (true);
        // Preserve the caller's scope-exit handoff for pending lane results.
        return detail::with_task_resume_scheduler (std::move (task),
                                                   detail::capture_runtime_scope_exit_scheduler ());
    }

    // Queues synchronous state work without waiting for it.  Its exception is
    // intentionally contained so one fire-and-forget callback cannot strand
    // the turns behind it.
    bool try_post (std::function<void ()> work,
                   std::function<void (std::exception_ptr)> abandon = {});

    void throw_if_reentrant () const;
    bool is_on_lane () const noexcept;
    static state_lane_t *current () noexcept;

    // Stops admission and waits for the already accepted FIFO mailbox to
    // finish.  Repeated calls are safe.
    void close ();
    task_t<void> close_async ();
    bool closed () const noexcept { return _closed.load (std::memory_order_acquire); }

  private:
    struct mailbox_item_t
    {
        // An empty work callback represents a synchronous caller's turn grant.
        // Its completion receives null on grant or the abandonment error.
        std::function<void ()> work;
        std::function<void (std::exception_ptr)> completion;
    };

    bool enqueue (std::function<void ()> work, std::function<void (std::exception_ptr)> abandon);
    std::shared_ptr<task_completion_source_t<void>> begin_close ();
    bool schedule_drain (bool inline_drain, const std::function<void ()> &own_work = {});
    void drain_loop ();
    void abandon_pending (std::exception_ptr error) noexcept;

    static thread_local state_lane_t *_current_lane;

    class current_scope_t
    {
      public:
        explicit current_scope_t (state_lane_t *lane) noexcept :
            _previous (std::exchange (_current_lane, lane))
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
            ,
            _previous_infrastructure_owner (
              std::exchange (::zlink::framework::detail::current_infrastructure_wait_owner, lane))
#endif
        {
        }

        ~current_scope_t ()
        {
            _current_lane = _previous;
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
            ::zlink::framework::detail::current_infrastructure_wait_owner =
              _previous_infrastructure_owner;
#endif
        }

        current_scope_t (const current_scope_t &) = delete;
        current_scope_t &operator= (const current_scope_t &) = delete;

      private:
        state_lane_t *_previous;
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
        const void *_previous_infrastructure_owner;
#endif
    };

    std::shared_ptr<offload_executor_t> _executor_owner;
    offload_executor_t &_executor;
    mutable std::mutex _mailbox_mutex;
    std::shared_ptr<task_completion_source_t<void>> _close_completion;
    std::deque<mailbox_item_t> _mailbox;
    std::atomic_bool _scheduled{false};
    std::atomic_bool _closed{false};
};

#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
inline void state_lane_internal::check_pending_infrastructure_wait (std::future_status status,
                                                                    const char *site) noexcept
{
    ::zlink::framework::detail::check_infrastructure_wait (status != std::future_status::timeout,
                                                           site);
}
#endif

namespace state_lane_internal
{
template <typename Future> decltype (auto) get (Future &&future, const char *site)
{
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
    check_pending_infrastructure_wait (future.wait_for (std::chrono::seconds (0)), site);
#else
    (void) site;
#endif
    return std::forward<Future> (future).get ();
}

template <typename Future> void wait (Future &&future, const char *site)
{
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
    check_pending_infrastructure_wait (future.wait_for (std::chrono::seconds (0)), site);
#else
    (void) site;
#endif
    std::forward<Future> (future).wait ();
}

template <typename Future, typename Rep, typename Period>
std::future_status
wait_for (Future &&future, const std::chrono::duration<Rep, Period> &timeout, const char *site)
{
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
    if (timeout > timeout.zero ())
        check_pending_infrastructure_wait (future.wait_for (std::chrono::seconds (0)), site);
#else
    (void) site;
#endif
    return std::forward<Future> (future).wait_for (timeout);
}

template <typename Future, typename Clock, typename Duration>
std::future_status wait_until (Future &&future,
                               const std::chrono::time_point<Clock, Duration> &deadline,
                               const char *site)
{
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
    if (deadline > Clock::now ())
        check_pending_infrastructure_wait (future.wait_for (std::chrono::seconds (0)), site);
#else
    (void) site;
#endif
    return std::forward<Future> (future).wait_until (deadline);
}
} // namespace state_lane_internal

} // namespace zlink::framework::runtime
