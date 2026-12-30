/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/dispatch/task.hpp>
#include <zlink/framework/detail/deadline_scheduler.hpp>
#include <zlink/framework/contracts/errors/result.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <thread>
#include <type_traits>
#include <utility>

namespace zlink::framework
{

class spot_context_t;

class worker_options_t
{
  public:
    std::size_t min_threads () const noexcept { return _min_threads; }

    worker_options_t &min_threads (std::size_t value)
    {
        if (value > _max_threads) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "worker minimum thread count must not exceed the maximum");
        }
        ensure_mutable ();
        _min_threads = value;
        return *this;
    }

    std::size_t max_threads () const noexcept { return _max_threads; }

    worker_options_t &max_threads (std::size_t value)
    {
        if (value == 0 || value < _min_threads) {
            throw framework_exception_t (
              framework_error_kind_t::protocol_error,
              "worker maximum thread count must be positive and cover the minimum");
        }
        ensure_mutable ();
        _max_threads = value;
        return *this;
    }

    std::chrono::milliseconds idle_timeout () const noexcept { return _idle_timeout; }

    worker_options_t &idle_timeout (std::chrono::milliseconds value)
    {
        if (value < std::chrono::milliseconds::zero ()) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "worker idle timeout must not be negative");
        }
        ensure_mutable ();
        _idle_timeout = value;
        return *this;
    }

  private:
    friend class zlink_framework_options_t;

    static std::size_t default_max_threads () noexcept
    {
        const auto hardware = static_cast<std::size_t> (std::thread::hardware_concurrency ());
        if (hardware == 0)
            return 1;
        return hardware > (std::numeric_limits<std::size_t>::max () / 2)
                 ? std::numeric_limits<std::size_t>::max ()
                 : hardware * 2;
    }

    void ensure_mutable () const
    {
        if (_sealed) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "worker options cannot change after host configuration");
        }
    }

    void seal () noexcept { _sealed = true; }

    std::size_t _min_threads = 0;
    std::size_t _max_threads = default_max_threads ();
    std::chrono::milliseconds _idle_timeout{std::chrono::seconds (30)};
    bool _sealed = false;
};

namespace detail
{

template <typename TTask> struct task_result;

template <typename TResult> struct task_result<task_t<TResult>>
{
    using type = TResult;
};

template <typename TTask>
using task_result_t = typename task_result<std::remove_cvref_t<TTask>>::type;

template <typename TWork, bool = std::is_invocable_v<TWork &, std::stop_token>>
struct worker_sync_result;

template <typename TWork> struct worker_sync_result<TWork, false>
{
    using type = std::invoke_result_t<TWork &>;
};

template <typename TWork> struct worker_sync_result<TWork, true>
{
    using type = std::invoke_result_t<TWork &, std::stop_token>;
};

template <typename TWork> using worker_sync_result_t = typename worker_sync_result<TWork>::type;

template <typename TWork, bool = std::is_invocable_v<TWork &, std::stop_token>>
struct worker_async_result;

template <typename TWork> struct worker_async_result<TWork, false>
{
    using task_type = std::invoke_result_t<TWork &>;
};

template <typename TWork> struct worker_async_result<TWork, true>
{
    using task_type = std::invoke_result_t<TWork &, std::stop_token>;
};

template <typename TWork>
using worker_async_task_t = typename worker_async_result<TWork>::task_type;

template <typename TWork>
decltype (auto) invoke_worker_async (TWork &work, std::stop_token cancellation)
{
    if constexpr (std::is_invocable_v<TWork &, std::stop_token>) {
        return work (cancellation);
    } else {
        return work ();
    }
}

class worker_scheduler_t
{
  public:
    virtual ~worker_scheduler_t () = default;

    virtual bool try_schedule (std::function<void (std::stop_token)> work) = 0;
    virtual std::shared_ptr<void> retain_io () { return {}; }
    virtual std::stop_token stop_token () const noexcept { return {}; }

    // The scheduler belongs to one activation, even when its pool is shared.
    void accept_work ()
    {
        std::lock_guard lock (_gate);
        ++_running;
    }

    bool has_running () const
    {
        std::lock_guard lock (_gate);
        return _running != 0;
    }

    void set_on_finish (std::function<void ()> on_finish)
    {
        std::lock_guard lock (_gate);
        _on_finish = std::move (on_finish);
    }

    void finish_work ()
    {
        std::shared_ptr<task_completion_source_t<void>> drained;
        std::function<void ()> on_finish;
        {
            std::lock_guard lock (_gate);
            on_finish = _on_finish;
            if (--_running == 0)
                drained = std::move (_drained);
        }
        if (on_finish)
            on_finish ();
        if (drained)
            drained->complete (result_t<void>::success ());
    }

    task_t<void> drain ()
    {
        std::lock_guard lock (_gate);
        if (_running == 0)
            return task_t<void> (result_t<void>::success ());
        if (!_drained)
            _drained = std::make_shared<task_completion_source_t<void>> ();
        return _drained->task ();
    }

  private:
    mutable std::mutex _gate;
    std::size_t _running = 0;
    std::shared_ptr<task_completion_source_t<void>> _drained;
    std::function<void ()> _on_finish;
};

// The queue and cancellation race for one reservation. Once execution
// claims it, only the physical terminal of the worker releases it.
template <typename TWork> class queued_worker_t
{
  public:
    queued_worker_t (TWork &&body,
                     std::shared_ptr<worker_scheduler_t> scheduler,
                     std::stop_token token) :
        work (std::move (body)), _scheduler (std::move (scheduler))
    {
        _scheduler->accept_work ();
        _cancel.emplace (token, cancel_t{this});
    }

    ~queued_worker_t ()
    {
        _cancel.reset ();
        abandon ();
    }
    bool claim () { return !_claimed.exchange (true); }
    TWork work;

  private:
    void abandon ()
    {
        if (claim ())
            _scheduler->finish_work ();
    }
    struct cancel_t
    {
        queued_worker_t *item;
        void operator() () const noexcept { item->abandon (); }
    };
    std::shared_ptr<worker_scheduler_t> _scheduler;
    std::atomic_bool _claimed{false};
    std::optional<std::stop_callback<cancel_t>> _cancel;
};

template <typename TResult, typename TWork>
result_t<TResult> run_worker_body (TWork &work, std::stop_token cancellation)
{
    try {
        auto invoke = [&] {
            if constexpr (std::is_invocable_v<TWork &, std::stop_token>) {
                return work (cancellation);
            } else {
                return work ();
            }
        };
        if constexpr (std::is_void_v<TResult>) {
            invoke ();
            return result_t<void>::success ();
        } else {
            return result_t<TResult>::success (invoke ());
        }
    }
    catch (const framework_exception_t &) {
        return detail::result_access_t::failure<TResult> (std::current_exception ());
    }
    catch (const std::exception &error) {
        return detail::result_access_t::failure<TResult> (detail::with_cause (
          framework_exception_t (framework_error_kind_t::internal_failure, error.what ())));
    }
    catch (...) {
        return detail::result_access_t::failure<TResult> (
          detail::with_cause (framework_exception_t (framework_error_kind_t::internal_failure,
                                                     "worker task threw an exception")));
    }
}

struct worker_control_t
{
    worker_control_t (std::stop_token host_cancellation,
                      std::optional<std::chrono::milliseconds> timeout) :
        host (host_cancellation),
        _deadline (timeout && *timeout > std::chrono::milliseconds::zero ()
                     ? std::make_shared<deadline_state_t> ()
                     : nullptr)
    {
    }

    ~worker_control_t () { cancel_deadline (); }

    std::stop_source cancellation;
    std::optional<std::stop_callback<std::function<void ()>>> host_callback;
    std::stop_token host;

    template <typename TCallbackFactory>
    void arm_deadline (std::chrono::milliseconds timeout, TCallbackFactory &&make_callback)
    {
        if (_deadline) {
            deadline_scheduler_t::instance ().schedule (
              std::chrono::steady_clock::now () + timeout, _deadline,
              std::forward<TCallbackFactory> (make_callback) ());
        }
    }

    void cancel_deadline () noexcept
    {
        if (!_deadline || _deadline->cancelled.exchange (true, std::memory_order_acq_rel))
            return;
        deadline_scheduler_t::instance ().wake ();
    }

    void arm_host (std::function<void ()> callback)
    {
        if (host.stop_possible ()) {
            host_callback.emplace (host, std::move (callback));
        }
    }

  private:
    const std::shared_ptr<deadline_state_t> _deadline;
};

template <typename TResult>
task_t<TResult> apply_worker_deadline (task_t<TResult> task,
                                       const std::shared_ptr<worker_control_t> &control,
                                       std::optional<std::chrono::milliseconds> timeout)
{
    auto completion = std::make_shared<task_completion_source_t<TResult>> ();
    auto output = completion->task ();
    auto completed = std::make_shared<std::atomic_bool> (false);
    const std::weak_ptr<worker_control_t> weak_control = control;
    auto finish = [completion, completed, weak_control] (result_t<TResult> result) mutable {
        if (completed->exchange (true, std::memory_order_acq_rel)) {
            return;
        }
        if (const auto control = weak_control.lock ()) {
            control->cancel_deadline ();
        }
        completion->complete (std::move (result));
    };

    control->arm_host ([weak_control, finish] () mutable {
        if (const auto control = weak_control.lock ()) {
            control->cancellation.request_stop ();
        }
        finish (result_t<TResult>::failure (framework_error_kind_t::shutting_down,
                                            "worker host is shutting down"));
    });

    detail::observe_task_completion (task,
                                     [control, finish] (const result_t<TResult> &result) mutable {
                                         /* Keep the cancellation source registered until the inner task has
           * reached a terminal state. The callback uses a weak control
           * reference, so this ownership does not form a cycle. */
                                         static_cast<void> (control);
                                         finish (result);
                                     });
    control->arm_deadline (
      timeout.value_or (std::chrono::milliseconds::zero ()), [&weak_control, &finish] {
          return [weak_control, finish] () mutable {
              if (const auto control = weak_control.lock ()) {
                  control->cancellation.request_stop ();
              }
              finish (result_t<TResult>::failure (framework_error_kind_t::deadline_exceeded,
                                                  "worker task timed out"));
          };
      });
    return output;
}

} // namespace detail

template <typename TResult> class worker_call_t
{
  public:
    using executor_t = std::function<task_t<TResult> (std::stop_token)>;

    worker_call_t () = default;
    explicit worker_call_t (executor_t executor) : worker_call_t (std::move (executor), {}) {}

    worker_call_t &timeout (std::chrono::milliseconds value)
    {
        _timeout = value;
        return *this;
    }

    task_t<TResult> async () { return start (); }

    TResult submit ()
    {
        detail::ensure_blocking_submit_allowed ();
        return std::move (async ()).result ().value ();
    }

    task_t<TResult> yield ()
    {
        return detail::yield_call<TResult> ([this] { return start (); });
    }

  private:
    task_t<TResult> start ()
    {
        if (!try_start ()) {
            return task_t<TResult> (result_t<TResult>::failure (
              framework_error_kind_t::protocol_error, "worker call already has a terminator"));
        }
        if (!_executor) {
            return task_t<TResult> (result_t<TResult>::failure (
              framework_error_kind_t::internal_failure, "worker runtime is not configured"));
        }
        if (_host_cancellation.stop_requested ())
            return task_t<TResult> (result_t<TResult>::failure (
              framework_error_kind_t::shutting_down, "worker host is shutting down"));
        auto control = std::make_shared<detail::worker_control_t> (_host_cancellation, _timeout);
        std::optional<task_t<TResult>> task;
        try {
            task.emplace (_executor (control->cancellation.get_token ()));
        }
        catch (const framework_exception_t &) {
            return task_t<TResult> (
              detail::result_access_t::failure<TResult> (std::current_exception ()));
        }
        catch (const std::exception &error) {
            return task_t<TResult> (detail::result_access_t::failure<TResult> (detail::with_cause (
              framework_exception_t (framework_error_kind_t::internal_failure, error.what ()))));
        }
        catch (...) {
            return task_t<TResult> (
              detail::result_access_t::failure<TResult> (detail::with_cause (framework_exception_t (
                framework_error_kind_t::internal_failure, "worker executor failed"))));
        }
        return detail::apply_worker_deadline (std::move (*task), control, _timeout);
    }
    bool try_start ()
    {
        if (_started) {
            return false;
        }
        _started = true;
        return true;
    }

    executor_t _executor;
    std::optional<std::chrono::milliseconds> _timeout;
    std::stop_token _host_cancellation;
    bool _started = false;

    friend class spot_context_t;
    explicit worker_call_t (executor_t executor, std::stop_token host_cancellation) :
        _executor (std::move (executor)), _host_cancellation (host_cancellation)
    {
    }
};

} // namespace zlink::framework
