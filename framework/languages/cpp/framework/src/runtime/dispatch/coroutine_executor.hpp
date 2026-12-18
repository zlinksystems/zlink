/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/dispatch/offload_executor.hpp"

#include <zlink/framework/contracts/errors/result.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/dispatch.hpp>
#include <boost/asio/execution.hpp>
#include <boost/asio/execution_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/this_coro.hpp>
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

class coroutine_executor_t;

// Asio executor over the coroutine executor's single worker pool. Asio
// coroutines, native continuations and poller roles share one set of
// worker_count threads (§4.4 keeps the execution resource count).
class pool_asio_executor_t
{
  public:
    explicit pool_asio_executor_t (coroutine_executor_t &owner,
                                   bool possibly = false,
                                   bool tracked = false) noexcept;
    pool_asio_executor_t (const pool_asio_executor_t &other) noexcept :
        pool_asio_executor_t (*other._owner, other._possibly, other._tracked)
    {
    }
    pool_asio_executor_t (pool_asio_executor_t &&other) noexcept :
        _owner (other._owner),
        _lifetime (std::move (other._lifetime)),
        _possibly (other._possibly),
        _tracked (std::exchange (other._tracked, false))
    {
    }
    pool_asio_executor_t &operator= (const pool_asio_executor_t &other) noexcept
    {
        pool_asio_executor_t copy (other);
        swap (copy);
        return *this;
    }
    pool_asio_executor_t &operator= (pool_asio_executor_t &&other) noexcept
    {
        pool_asio_executor_t moved (std::move (other));
        swap (moved);
        return *this;
    }
    ~pool_asio_executor_t ();

    boost::asio::execution_context &query (boost::asio::execution::context_t) const noexcept;
    boost::asio::execution::blocking_t query (boost::asio::execution::blocking_t) const noexcept
    {
        return _possibly
                 ? boost::asio::execution::blocking_t (boost::asio::execution::blocking.possibly)
                 : boost::asio::execution::blocking_t (boost::asio::execution::blocking.never);
    }
    boost::asio::execution::outstanding_work_t
    query (boost::asio::execution::outstanding_work_t) const noexcept
    {
        return _tracked ? boost::asio::execution::outstanding_work_t (
                            boost::asio::execution::outstanding_work.tracked)
                        : boost::asio::execution::outstanding_work_t (
                            boost::asio::execution::outstanding_work.untracked);
    }
    pool_asio_executor_t require (boost::asio::execution::blocking_t::never_t) const noexcept
    {
        return pool_asio_executor_t (*_owner, false, _tracked);
    }
    pool_asio_executor_t require (boost::asio::execution::blocking_t::possibly_t) const noexcept
    {
        return pool_asio_executor_t (*_owner, true, _tracked);
    }
    pool_asio_executor_t
    require (boost::asio::execution::outstanding_work_t::tracked_t) const noexcept
    {
        return pool_asio_executor_t (*_owner, _possibly, true);
    }
    pool_asio_executor_t
    require (boost::asio::execution::outstanding_work_t::untracked_t) const noexcept
    {
        return pool_asio_executor_t (*_owner, _possibly, false);
    }

    template <typename Function> void execute (Function &&function) const;
    bool running_in_this_thread () const noexcept;

    friend bool operator== (const pool_asio_executor_t &left,
                            const pool_asio_executor_t &right) noexcept
    {
        return left._owner == right._owner && left._possibly == right._possibly
               && left._tracked == right._tracked;
    }
    friend bool operator!= (const pool_asio_executor_t &left,
                            const pool_asio_executor_t &right) noexcept
    {
        return !(left == right);
    }

  private:
    void swap (pool_asio_executor_t &other) noexcept
    {
        std::swap (_owner, other._owner);
        _lifetime.swap (other._lifetime);
        std::swap (_possibly, other._possibly);
        std::swap (_tracked, other._tracked);
    }

    coroutine_executor_t *_owner;
    std::shared_ptr<coroutine_executor_t> _lifetime;
    bool _possibly;
    bool _tracked;
};

class coroutine_executor_t : public std::enable_shared_from_this<coroutine_executor_t>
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
        boost::asio::co_spawn (pool_asio_executor_t (*this),
                               execute<TResult> (std::move (work), std::move (completion)),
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
    // Queues a receive rotation's continuations as one batch whose items any
    // worker claims separately.
    void post_native_continuations (offload_executor_t::turns_t &turns);
    // Asio work keeps running while tracked asio work remains during drain.
    void post_asio (std::function<void ()> work);
    void add_asio_work () noexcept { _asio_work.fetch_add (1, std::memory_order_relaxed); }
    void release_asio_work () noexcept;
    boost::asio::execution_context &asio_context () noexcept { return _asio_context; }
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
    // The only worker pool: asio coroutines, native continuations and binding
    // poller roles (§4.4).
    std::shared_ptr<offload_executor_t> _transport_workers;
    boost::asio::execution_context _asio_context;
    std::atomic<std::size_t> _asio_work{0};
    std::mutex _asio_work_mutex;
    std::condition_variable _asio_work_idle;
};

inline pool_asio_executor_t::pool_asio_executor_t (coroutine_executor_t &owner,
                                                   bool possibly,
                                                   bool tracked) noexcept :
    _owner (&owner),
    _lifetime (owner.weak_from_this ().lock ()),
    _possibly (possibly),
    _tracked (tracked)
{
    if (_tracked)
        _owner->add_asio_work ();
}

inline pool_asio_executor_t::~pool_asio_executor_t ()
{
    if (_tracked)
        _owner->release_asio_work ();
}

inline boost::asio::execution_context &
pool_asio_executor_t::query (boost::asio::execution::context_t) const noexcept
{
    return _owner->asio_context ();
}

inline bool pool_asio_executor_t::running_in_this_thread () const noexcept
{
    return _owner->is_current ();
}

template <typename Function> void pool_asio_executor_t::execute (Function &&function) const
{
    if (_possibly && _owner->is_current ()) {
        std::decay_t<Function> local (std::forward<Function> (function));
        local ();
        return;
    }
    auto shared = std::make_shared<std::decay_t<Function>> (std::forward<Function> (function));
    _owner->post_asio ([shared] { (*shared) (); });
}

std::shared_ptr<coroutine_executor_t> handler_coroutine_executor ();
std::shared_ptr<offload_executor_t> transport_workers ();
// Installs the Framework runtime's execution and ambient context hooks. The
// host calls it when its runtime starts; without it Framework tasks behave as
// plain provider tasks (no runtime scheduler, no blocking rejection).
void install_host_context_hooks () noexcept;
void configure_handler_coroutine_executor (std::size_t worker_count,
                                           detail::completion_dispatcher_borrow_t dispatcher = {});
void shutdown_handler_coroutine_executor () noexcept;

} // namespace zlink::framework::runtime
