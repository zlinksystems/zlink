/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/errors/result.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>

#include <atomic>
#include <cstddef>
#include <functional>
#include <mutex>
#include <utility>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/dispatch.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_awaitable.hpp>

namespace zlink::framework::runtime
{

template <typename TResult>
boost::asio::awaitable<result_t<TResult>> await_task_result (task_t<TResult> task)
{
    auto executor = co_await boost::asio::this_coro::executor;
    auto token = boost::asio::use_awaitable;
    co_return co_await boost::asio::async_initiate<decltype (token), void (result_t<TResult>)> (
      [executor, task = std::move (task)] (auto handler) mutable {
          auto shared_handler =
            std::make_shared<std::decay_t<decltype (handler)>> (std::move (handler));
          detail::observe_task_completion (
            task, [executor, shared_handler] (const result_t<TResult> &result) mutable {
                auto result_copy = result;
                boost::asio::dispatch (
                  executor, [shared_handler, result = std::move (result_copy)] () mutable {
                      (*shared_handler) (std::move (result));
                  });
            });
      },
      token);
}

class coroutine_executor_t
{
  public:
    explicit coroutine_executor_t (std::size_t worker_count = 1);
    ~coroutine_executor_t ();

    coroutine_executor_t (const coroutine_executor_t &) = delete;
    coroutine_executor_t &operator= (const coroutine_executor_t &) = delete;

    template <typename TResult>
    task_t<TResult> submit (std::function<boost::asio::awaitable<result_t<TResult>> ()> work)
    {
        submit_guard_t guard (_submit_state);
        if (!guard.acquired ()) {
            return task_t<TResult> (result_t<TResult>::failure (
              framework_error_kind_t::shutting_down, "handler coroutine executor is drained"));
        }
        task_completion_source_t<TResult> completion;
        auto task = completion.task ();
        boost::asio::co_spawn (_pool, execute<TResult> (std::move (work), std::move (completion)),
                               boost::asio::detached);
        return task;
    }

    template <typename TResult>
    result_t<TResult> run (std::function<boost::asio::awaitable<result_t<TResult>> ()> work)
    {
        return submit<TResult> (std::move (work)).result ();
    }

    void drain ();
    void post_native_continuation (std::function<void ()> work);
    bool is_current () noexcept;
    void bind_completion_dispatcher (detail::completion_dispatcher_borrow_t dispatcher)
    {
        _completion_dispatcher = dispatcher;
    }
    detail::completion_dispatcher_borrow_t completion_dispatcher () const
    {
        return _completion_dispatcher;
    }

  private:
    template <typename TResult>
    static boost::asio::awaitable<void>
    execute (std::function<boost::asio::awaitable<result_t<TResult>> ()> work,
             task_completion_source_t<TResult> completion)
    {
        result_t<TResult> result = result_t<TResult>::failure (
          framework_error_kind_t::internal_failure, "coroutine handler failed");
        try {
            result = co_await work ();
        }
        catch (const framework_exception_t &error) {
            result = detail::result_access_t::failure<TResult> (error);
        }
        catch (...) {
            result = result_t<TResult>::failure (framework_error_kind_t::internal_failure,
                                                 "coroutine handler threw an exception");
        }
        work = nullptr;
        completion.complete (std::move (result));
    }

    static constexpr std::size_t drained_bit = std::size_t{1} << (sizeof (std::size_t) * 8 - 1);
    static constexpr std::size_t submit_count_mask = drained_bit - 1;

    struct submit_guard_t
    {
        std::atomic<std::size_t> &state;
        bool active;

        explicit submit_guard_t (std::atomic<std::size_t> &submit_state) noexcept :
            state (submit_state),
            active ((state.fetch_add (1, std::memory_order_acq_rel) & drained_bit) == 0)
        {
            if (!active) {
                release ();
            }
        }

        ~submit_guard_t () noexcept
        {
            if (active) {
                release ();
            }
        }

        bool acquired () const noexcept { return active; }

      private:
        void release () noexcept
        {
            const auto prev = state.fetch_sub (1, std::memory_order_acq_rel);
            if ((prev & drained_bit) != 0 && (prev & submit_count_mask) == 1) {
                state.notify_all ();
            }
        }
    };

    detail::completion_dispatcher_borrow_t _completion_dispatcher{};
    std::atomic<std::size_t> _submit_state{0};
    std::mutex _drain_mutex;
    bool _joined = false;
    boost::asio::thread_pool _pool;
};

coroutine_executor_t &handler_coroutine_executor ();
// Installs the Framework runtime's execution and ambient context hooks. The
// host calls it when its runtime starts; without it Framework tasks behave as
// plain provider tasks (no runtime scheduler, no blocking rejection).
void install_host_context_hooks () noexcept;
void configure_handler_coroutine_executor (std::size_t worker_count,
                                           detail::completion_dispatcher_borrow_t dispatcher = {});
void shutdown_handler_coroutine_executor () noexcept;

} // namespace zlink::framework::runtime
