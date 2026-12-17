/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/dispatch/offload_executor.hpp"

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

// Only binding poller turns collect native continuations. Each registered
// application turn remains separately claimable after the receive role moves.
struct transport_completion_scope_t
{
    explicit transport_completion_scope_t (offload_executor_t::turns_t &turns) :
        previous (std::exchange (current, &turns))
    {
    }
    ~transport_completion_scope_t () { current = previous; }

    inline static thread_local offload_executor_t::turns_t *current = nullptr;
    offload_executor_t::turns_t *previous;
};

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
    // Queues a receive rotation's continuations as separate items under one lock.
    void post_native_continuations (offload_executor_t::turns_t &turns);
    bool is_current () noexcept;
    std::shared_ptr<offload_executor_t> transport_workers () const { return _transport_workers; }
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

    detail::completion_dispatcher_borrow_t _completion_dispatcher{};
    std::atomic<bool> _drained{false};
    // Runs native continuations and binding poller roles (§4.4).
    std::shared_ptr<offload_executor_t> _transport_workers;
    boost::asio::thread_pool _pool;
};

coroutine_executor_t &handler_coroutine_executor ();
std::shared_ptr<offload_executor_t> transport_workers ();
// Installs the Framework runtime's execution and ambient context hooks. The
// host calls it when its runtime starts; without it Framework tasks behave as
// plain provider tasks (no runtime scheduler, no blocking rejection).
void install_host_context_hooks () noexcept;
void configure_handler_coroutine_executor (std::size_t worker_count,
                                           detail::completion_dispatcher_borrow_t dispatcher = {});
void shutdown_handler_coroutine_executor () noexcept;

} // namespace zlink::framework::runtime
