/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_CPP_PERF_SOCKET_ADAPTER_HPP
#define ZLINK_CPP_PERF_SOCKET_ADAPTER_HPP

#include "perf_socket_options_adapter.hpp"
#include "../multi/common/perf_multi_measurement.hpp"

#include <zlink.hpp>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <cstring>
#include <deque>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace perf
{

using namespace zlink;

inline bool poll_event_has (poll_event_flag_t events_,
                            poll_event_flag_t expected_) noexcept
{
    return (static_cast<short> (events_) & static_cast<short> (expected_)) != 0;
}

// Single application-thread scheduler for multi perf coroutines. Producers may
// enqueue public-async continuations while the public poller drains socket
// completions, but only the application thread drains them. A drain processes
// the queue snapshot it observed at the start, so a coroutine that yields again
// cannot monopolize the same round ahead of the other sockets.
class application_ready_queue_t
{
  private:
    struct remote_state_t
    {
        std::mutex mutex;
        std::condition_variable changed;
        std::deque<std::function<void ()>> pending;
    };

  public:
    application_ready_queue_t () :
        _remote (std::make_shared<remote_state_t> ()),
        _ready ()
    {
    }

    application_ready_queue_t (const application_ready_queue_t &) = delete;
    application_ready_queue_t &operator= (const application_ready_queue_t &) = delete;

    class schedule_awaiter_t
    {
      public:
        explicit schedule_awaiter_t (application_ready_queue_t &queue_, bool keep_turn_) noexcept :
            _queue (queue_), _keep_turn (keep_turn_)
        {
        }

        bool await_ready () const noexcept { return false; }

        template <typename TPromise>
        void await_suspend (std::coroutine_handle<TPromise> continuation_)
        {
            if constexpr (requires (TPromise &promise_) {
                              promise_.zlink_bind_continuation_scheduler (_queue);
                          }) {
                continuation_.promise ().zlink_bind_continuation_scheduler (_queue);
            }
            if (_keep_turn)
                _queue._ready.push_front (continuation_);
            else
                _queue.enqueue (continuation_);
        }

        void await_resume () const noexcept {}

      private:
        application_ready_queue_t &_queue;
        bool _keep_turn;
    };

    schedule_awaiter_t schedule () noexcept { return schedule_awaiter_t (*this, false); }
    schedule_awaiter_t keep_turn () noexcept { return schedule_awaiter_t (*this, true); }

    size_t local_size () const noexcept { return _ready.size (); }

    bool resume_next ()
    {
        if (_ready.empty ())
            return false;
        const auto continuation = _ready.front ();
        _ready.pop_front ();
        continuation.resume ();
        return true;
    }

    std::function<void (std::function<void ()>)> continuation_scheduler ()
    {
        const std::shared_ptr<remote_state_t> remote = _remote;
        return [remote] (std::function<void ()> callback_) noexcept {
            try {
                enqueue_remote (remote, std::move (callback_));
            }
            catch (...) {
                // Falling back to inline continuation execution would violate
                // the application-thread invariant and can race _ready. Queue
                // allocation failure is not recoverable without breaking that
                // ownership contract.
                std::terminate ();
            }
        };
    }

    size_t run_ready_round (
      size_t maximum_ = std::numeric_limits<size_t>::max ())
    {
        const size_t local_round = std::min (maximum_, _ready.size ());
        take_remote_snapshot (maximum_ - local_round);
        for (size_t i = 0; i < local_round; ++i)
            resume_next ();
        return local_round + run_remote_snapshot ();
    }

    void run_remote_round ()
    {
        take_remote_snapshot (std::numeric_limits<size_t>::max ());
        run_remote_snapshot ();
    }

  private:
    void take_remote_snapshot (size_t maximum_)
    {
        _remote_batch.clear ();
        {
            std::lock_guard<std::mutex> lock (_remote->mutex);
            const size_t remote_round = std::min (maximum_, _remote->pending.size ());
            _remote_batch.reserve (remote_round);
            for (size_t i = 0; i < remote_round; ++i) {
                _remote_batch.emplace_back (std::move (_remote->pending.front ()));
                _remote->pending.pop_front ();
            }
        }
    }

  public:
    size_t wait_and_run_ready_round (
      size_t maximum_ = std::numeric_limits<size_t>::max ())
    {
        if (_ready.empty ()) {
            std::unique_lock<std::mutex> lock (_remote->mutex);
            _remote->changed.wait (
              lock, [this] { return !_remote->pending.empty (); });
        }
        return run_ready_round (maximum_);
    }

    template <typename TClock, typename TDuration>
    size_t wait_and_run_ready_round_until (
      const std::chrono::time_point<TClock, TDuration> &deadline_,
      size_t maximum_ = std::numeric_limits<size_t>::max ())
    {
        if (_ready.empty ()) {
            std::unique_lock<std::mutex> lock (_remote->mutex);
            (void) _remote->changed.wait_until (
              lock, deadline_, [this] { return !_remote->pending.empty (); });
        }
        return run_ready_round (maximum_);
    }

  private:
    void enqueue (std::coroutine_handle<> continuation_)
    {
        // schedule() is reached only by the application thread: initially by
        // eager task creation, then after this queue dispatches either an
        // inline-admission yield or an async-result continuation.
        _ready.push_back (continuation_);
    }

    static void enqueue_remote (const std::shared_ptr<remote_state_t> &remote_,
                                std::function<void ()> callback_)
    {
        {
            std::lock_guard<std::mutex> lock (remote_->mutex);
            remote_->pending.emplace_back (std::move (callback_));
        }
        remote_->changed.notify_one ();
    }

    size_t run_remote_snapshot ()
    {
        for (auto &callback : _remote_batch)
            callback ();
        return _remote_batch.size ();
    }

    std::shared_ptr<remote_state_t> _remote;
    std::deque<std::coroutine_handle<>> _ready;
    std::vector<std::function<void ()>> _remote_batch;
};

// Owns the one application ready queue and the poll/dispatch ordering for a
// routed multi-perf phase. Every socket used by async send must include
// POLLCOMPLETION. The C++ async state hands a promise scheduler its
// continuation before poller_wait returns from draining WRITABLE. Thus a
// completion consumed by one wait is already visible in _ready before the next
// round can decide to block; the queue notification never has to wake a poller
// that has already consumed its corresponding completion event.
class application_poller_coordinator_t
{
  public:
    application_poller_coordinator_t (poller_t &poller_, size_t source_count_) :
        _poller (poller_),
        _source_count (source_count_),
        _ready (),
        _events (source_count_)
    {
    }

    application_poller_coordinator_t (const application_poller_coordinator_t &) = delete;
    application_poller_coordinator_t &operator= (
      const application_poller_coordinator_t &) = delete;

    application_ready_queue_t &ready_queue () noexcept { return _ready; }

    void submit_due (const perf_multi_measurement::schedule_t &pace_)
    {
        for (size_t i = 0; i < _source_count && _ready.local_size () != 0; ++i) {
            if (!pace_.due (perf_metric::now_ns ()))
                break;
            _ready.resume_next ();
        }
    }

    template <typename TTask, typename TDispatch>
    bool run_until_senders_drained (const std::chrono::steady_clock::time_point &active_deadline_,
                                    std::chrono::steady_clock::duration drain_timeout_,
                                    const std::vector<TTask> &senders_,
                                    TDispatch &&dispatch_,
                                    perf_multi_measurement::schedule_t *pace_ = NULL,
                                    const std::function<bool ()> &drained_ = {},
                                    std::chrono::steady_clock::time_point drain_limit_ =
                                      std::chrono::steady_clock::time_point::max ())
    {
        const auto all_senders_done = [&senders_] {
            return std::all_of (
              senders_.begin (), senders_.end (),
              [] (const TTask &sender_) { return sender_.done (); });
        };

        using clock_t = std::chrono::steady_clock;
        using perf_multi_measurement::schedule_t;
        const auto ns = [] (clock_t::time_point time_) {
            return std::chrono::duration_cast<std::chrono::nanoseconds> (time_.time_since_epoch ())
              .count ();
        };

        auto drain_deadline = clock_t::time_point::max ();
        for (;;) {
            const auto now = clock_t::now ();
            const bool sending = now < active_deadline_;
            size_t resumed = 0;
            if (!pace_ || !sending)
                resumed = _ready.run_ready_round (_source_count);
            else
                submit_due (*pace_);

            const auto current = clock_t::now ();
            if (current >= active_deadline_) {
                if (drain_deadline == clock_t::time_point::max ())
                    drain_deadline = std::min (current + drain_timeout_, drain_limit_);
                if (current >= drain_limit_)
                    return false;
                if (all_senders_done () && (!drained_ || drained_ ()))
                    return true;
            }
            if (current >= drain_deadline)
                return false;

            if (sending && current >= active_deadline_ && _ready.local_size () != 0)
                continue;
            const auto wake = ns (current < active_deadline_ ? active_deadline_ : drain_deadline);
            auto wait = schedule_t::wait_ms (ns (current), wake);
            if (pace_ && current < active_deadline_ && _ready.local_size () != 0)
                wait = pace_->wait_until_due_ms (ns (current), wake);
            else if (!pace_ && resumed != 0)
                wait = std::chrono::milliseconds::zero ();
            const size_t ready_count =
              _poller.wait (_events.data (), _events.size (), wait);
            if (ready_count != 0
                && !dispatch_ (_events.data (), ready_count))
                return false;
            if (pace_)
                _ready.run_remote_round ();
        }
    }

  private:
    poller_t &_poller;
    const size_t _source_count;
    application_ready_queue_t _ready;
    std::vector<poll_event_t> _events;
};

// Small owning coroutine used by the perf harness. Operations stay awaitable
// all the way through a scenario; get() is reserved for the process runner
// boundary that invokes that scenario.
template <typename T> class async_task_t
{
  public:
    struct promise_type
    {
        using handle_t = std::coroutine_handle<promise_type>;

        async_task_t get_return_object ()
        {
            return async_task_t (handle_t::from_promise (*this));
        }
        std::suspend_never initial_suspend () noexcept { return {}; }
        struct final_awaiter_t
        {
            bool await_ready () const noexcept { return false; }
            std::coroutine_handle<> await_suspend (handle_t handle_) const noexcept
            {
                promise_type &promise = handle_.promise ();
                std::coroutine_handle<> continuation;
                {
                    std::lock_guard<std::mutex> lock (promise.mutex);
                    promise.done = true;
                    continuation = promise.continuation;
                }
                promise.changed.notify_all ();
                return continuation ? continuation : std::noop_coroutine ();
            }
            void await_resume () const noexcept {}
        };
        final_awaiter_t final_suspend () noexcept { return {}; }
        void return_value (T value_) { value.emplace (std::move (value_)); }
        void unhandled_exception () noexcept { failure = std::current_exception (); }

        void zlink_bind_continuation_scheduler (application_ready_queue_t &queue_) noexcept
        {
            ready_queue = &queue_;
        }

        std::function<void (std::function<void ()>)>
        zlink_continuation_scheduler ()
        {
            return ready_queue ? ready_queue->continuation_scheduler ()
                               : std::function<void (std::function<void ()>)> ();
        }

        std::mutex mutex;
        std::condition_variable changed;
        std::optional<T> value;
        std::exception_ptr failure;
        std::coroutine_handle<> continuation;
        application_ready_queue_t *ready_queue = NULL;
        bool done = false;
    };

    async_task_t (async_task_t &&other_) noexcept :
        _handle (std::exchange (other_._handle, {}))
    {
    }
    async_task_t &operator= (async_task_t &&other_) noexcept
    {
        if (this != &other_) {
            reset ();
            _handle = std::exchange (other_._handle, {});
        }
        return *this;
    }
    async_task_t (const async_task_t &) = delete;
    async_task_t &operator= (const async_task_t &) = delete;
    ~async_task_t () { reset (); }

    bool done () const noexcept
    {
        if (!_handle)
            return true;
        std::lock_guard<std::mutex> lock (_handle.promise ().mutex);
        return _handle.promise ().done;
    }

    T get ()
    {
        promise_type &promise = _handle.promise ();
        std::unique_lock<std::mutex> lock (promise.mutex);
        promise.changed.wait (lock, [&] { return promise.done; });
        if (promise.failure)
            std::rethrow_exception (promise.failure);
        return std::move (*promise.value);
    }

    class awaiter_t
    {
      public:
        explicit awaiter_t (typename promise_type::handle_t handle_) : _handle (handle_) {}
        awaiter_t (awaiter_t &&other_) noexcept :
            _handle (std::exchange (other_._handle, {}))
        {
        }
        awaiter_t (const awaiter_t &) = delete;
        ~awaiter_t ()
        {
            if (_handle)
                _handle.destroy ();
        }

        bool await_ready () const noexcept
        {
            std::lock_guard<std::mutex> lock (_handle.promise ().mutex);
            return _handle.promise ().done;
        }
        bool await_suspend (std::coroutine_handle<> continuation_) noexcept
        {
            promise_type &promise = _handle.promise ();
            std::lock_guard<std::mutex> lock (promise.mutex);
            if (promise.done)
                return false;
            promise.continuation = continuation_;
            return true;
        }
        T await_resume ()
        {
            promise_type &promise = _handle.promise ();
            if (promise.failure)
                std::rethrow_exception (promise.failure);
            return std::move (*promise.value);
        }

      private:
        typename promise_type::handle_t _handle;
    };

    awaiter_t operator co_await () && noexcept
    {
        return awaiter_t (std::exchange (_handle, {}));
    }

  private:
    using handle_t = typename promise_type::handle_t;

    explicit async_task_t (handle_t handle_) : _handle (handle_)
    {
    }
    void reset () noexcept
    {
        if (_handle)
            _handle.destroy ();
        _handle = {};
    }

    handle_t _handle;
};

template <> class async_task_t<void>
{
  public:
    struct promise_type
    {
        using handle_t = std::coroutine_handle<promise_type>;

        async_task_t get_return_object ()
        {
            return async_task_t (handle_t::from_promise (*this));
        }
        std::suspend_never initial_suspend () noexcept { return {}; }
        struct final_awaiter_t
        {
            bool await_ready () const noexcept { return false; }
            std::coroutine_handle<> await_suspend (handle_t handle_) const noexcept
            {
                promise_type &promise = handle_.promise ();
                std::coroutine_handle<> continuation;
                {
                    std::lock_guard<std::mutex> lock (promise.mutex);
                    promise.done = true;
                    continuation = promise.continuation;
                }
                promise.changed.notify_all ();
                return continuation ? continuation : std::noop_coroutine ();
            }
            void await_resume () const noexcept {}
        };
        final_awaiter_t final_suspend () noexcept { return {}; }
        void return_void () noexcept {}
        void unhandled_exception () noexcept { failure = std::current_exception (); }

        void zlink_bind_continuation_scheduler (application_ready_queue_t &queue_) noexcept
        {
            ready_queue = &queue_;
        }

        std::function<void (std::function<void ()>)>
        zlink_continuation_scheduler ()
        {
            return ready_queue ? ready_queue->continuation_scheduler ()
                               : std::function<void (std::function<void ()>)> ();
        }

        std::mutex mutex;
        std::condition_variable changed;
        std::exception_ptr failure;
        std::coroutine_handle<> continuation;
        application_ready_queue_t *ready_queue = NULL;
        bool done = false;
    };

    async_task_t (async_task_t &&other_) noexcept :
        _handle (std::exchange (other_._handle, {}))
    {
    }
    async_task_t &operator= (async_task_t &&other_) noexcept
    {
        if (this != &other_) {
            reset ();
            _handle = std::exchange (other_._handle, {});
        }
        return *this;
    }
    async_task_t (const async_task_t &) = delete;
    async_task_t &operator= (const async_task_t &) = delete;
    ~async_task_t () { reset (); }

    bool done () const noexcept
    {
        if (!_handle)
            return true;
        std::lock_guard<std::mutex> lock (_handle.promise ().mutex);
        return _handle.promise ().done;
    }

    void get ()
    {
        promise_type &promise = _handle.promise ();
        std::unique_lock<std::mutex> lock (promise.mutex);
        promise.changed.wait (lock, [&] { return promise.done; });
        if (promise.failure)
            std::rethrow_exception (promise.failure);
    }

    class awaiter_t
    {
      public:
        explicit awaiter_t (typename promise_type::handle_t handle_) : _handle (handle_) {}
        awaiter_t (awaiter_t &&other_) noexcept :
            _handle (std::exchange (other_._handle, {}))
        {
        }
        awaiter_t (const awaiter_t &) = delete;
        ~awaiter_t ()
        {
            if (_handle)
                _handle.destroy ();
        }

        bool await_ready () const noexcept
        {
            std::lock_guard<std::mutex> lock (_handle.promise ().mutex);
            return _handle.promise ().done;
        }
        bool await_suspend (std::coroutine_handle<> continuation_) noexcept
        {
            promise_type &promise = _handle.promise ();
            std::lock_guard<std::mutex> lock (promise.mutex);
            if (promise.done)
                return false;
            promise.continuation = continuation_;
            return true;
        }
        void await_resume ()
        {
            promise_type &promise = _handle.promise ();
            if (promise.failure)
                std::rethrow_exception (promise.failure);
        }

      private:
        typename promise_type::handle_t _handle;
    };

    awaiter_t operator co_await () && noexcept
    {
        return awaiter_t (std::exchange (_handle, {}));
    }

  private:
    using handle_t = typename promise_type::handle_t;

    explicit async_task_t (handle_t handle_) : _handle (handle_)
    {
    }
    void reset () noexcept
    {
        if (_handle)
            _handle.destroy ();
        _handle = {};
    }

    handle_t _handle;
};

class detached_async_task_t
{
  public:
    struct promise_type
    {
        promise_type () = default;
        template <typename... TArgs>
        explicit promise_type (application_ready_queue_t &queue_, TArgs &&...) noexcept :
            ready_queue (&queue_)
        {
        }

        detached_async_task_t get_return_object () noexcept { return {}; }
        std::suspend_never initial_suspend () noexcept { return {}; }
        std::suspend_never final_suspend () noexcept { return {}; }
        void return_void () noexcept {}
        void unhandled_exception () noexcept { std::terminate (); }

        void zlink_bind_continuation_scheduler (
          application_ready_queue_t &queue_) noexcept
        {
            ready_queue = &queue_;
        }

        std::function<void (std::function<void ()>)>
        zlink_continuation_scheduler ()
        {
            return ready_queue ? ready_queue->continuation_scheduler ()
                               : std::function<void (std::function<void ()>)> ();
        }

        application_ready_queue_t *ready_queue = NULL;
    };
};

class socket_t
{
  private:
    using socket_variant_t = std::variant<std::monostate,
                                          pair_socket_t,
                                          dealer_socket_t,
                                          router_socket_t,
                                          pub_socket_t,
                                          sub_socket_t,
                                          xpub_socket_t,
                                          stream_socket_t>;

  public:
    socket_t () noexcept : _socket (), _type (socket_type::pair) {}

    socket_t (context_t &ctx_, socket_type type_) : _socket (), _type (type_)
    {
        switch (type_) {
            case socket_type::pair:
                _socket.emplace<pair_socket_t> (ctx_);
                break;
            case socket_type::dealer:
                _socket.emplace<dealer_socket_t> (ctx_);
                break;
            case socket_type::router:
                _socket.emplace<router_socket_t> (ctx_);
                break;
            case socket_type::pub:
                _socket.emplace<pub_socket_t> (ctx_);
                break;
            case socket_type::sub:
                _socket.emplace<sub_socket_t> (ctx_);
                break;
            case socket_type::xpub:
                _socket.emplace<xpub_socket_t> (ctx_);
                break;
            case socket_type::stream:
                _socket.emplace<stream_socket_t> (ctx_);
                break;
            default:
                errno = EOPNOTSUPP;
                break;
        }
    }

    bool valid () const noexcept
    {
        return visit_const ([] (const auto &socket_) {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, std::monostate>::value)
                return false;
            else
                return socket_.valid ();
        });
    }

    int bind (const std::string &endpoint_)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, std::monostate>::value) {
                errno = ENOTSOCK;
                return -1;
            } else {
                try {
                    socket_.bind (endpoint_);
                    return 0;
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            }
        });
    }

    int connect (const std::string &endpoint_)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, dealer_socket_t>::value
                          || std::is_same<socket_type_t, pair_socket_t>::value
                          || std::is_same<socket_type_t, router_socket_t>::value
                          || std::is_same<socket_type_t, pub_socket_t>::value
                          || std::is_same<socket_type_t, sub_socket_t>::value
                          || std::is_same<socket_type_t, xpub_socket_t>::value) {
                try {
                    socket_.connect (endpoint_);
                    return 0;
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    socket_monitor_t monitor_open (monitor_event events_ = monitor_event::all) const
    {
        return visit_const ([&] (const auto &socket_) -> socket_monitor_t {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, std::monostate>::value) {
                throw config_error_t (config_result_t::invalid_handle, ENOTSOCK);
            } else {
                return socket_.monitor_open (events_);
            }
        });
    }

    void poller_add (poller_t &poller_, poll_event_flag_t events_, std::uintptr_t slot_ = 0)
    {
        visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, std::monostate>::value) {
                throw config_error_t (config_result_t::invalid_handle, ENOTSOCK);
            } else {
                poller_.add (socket_, events_, slot_);
                return 0;
            }
        });
    }

    void poller_modify (poller_t &poller_, poll_event_flag_t events_)
    {
        visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, std::monostate>::value) {
                throw config_error_t (config_result_t::invalid_handle, ENOTSOCK);
            } else {
                poller_.modify (socket_, events_);
                return 0;
            }
        });
    }

    int disconnect (const std::string &endpoint_)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, dealer_socket_t>::value
                          || std::is_same<socket_type_t, pair_socket_t>::value
                          || std::is_same<socket_type_t, router_socket_t>::value
                          || std::is_same<socket_type_t, pub_socket_t>::value
                          || std::is_same<socket_type_t, sub_socket_t>::value
                          || std::is_same<socket_type_t, xpub_socket_t>::value) {
                try {
                    socket_.disconnect (endpoint_);
                    return 0;
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    template <typename T> int set_option (socket_option_key_t<T> key_, const T &value_)
    {
        return invoke_common_set (key_.option, value_);
    }

    int set_option (socket_option_key_t<std::string> key_, const std::string &value_)
    {
        return invoke_common_set (key_.option, value_);
    }

    template <typename T> int set (socket_option_key_t<T> key_, const T &value_)
    {
        return set_option (key_, value_);
    }

    template <typename T> int set (router_option_key_t<T> key_, const T &value_)
    {
        return invoke_router_set (key_.option, value_);
    }

    template <typename T> int set (dealer_option_key_t<T> key_, const T &value_)
    {
        return invoke_dealer_set (key_.option, value_);
    }

    template <typename T> int set (pub_option_key_t<T> key_, const T &value_)
    {
        return invoke_pub_set (key_.option, value_);
    }

    template <typename T> int set (sub_option_key_t<T> key_, const T &value_)
    {
        return invoke_sub_set (key_.option, value_);
    }

    template <typename T> int set (stream_option_key_t<T> key_, const T &value_)
    {
        return invoke_stream_set (key_.option, value_);
    }

    template <typename T> int get_option (socket_option_key_t<T> key_, T *value_) const
    {
        if (!value_) {
            errno = EINVAL;
            return -1;
        }
        return invoke_common_get (key_.option, *value_);
    }

    int get_option (socket_option_key_t<std::string> key_, std::string &value_) const
    {
        return invoke_common_get (key_.option, value_);
    }

    template <typename T> int get (socket_option_key_t<T> key_, T &value_) const
    {
        return get_option (key_, &value_);
    }

    int get (socket_option_key_t<std::string> key_, std::string &value_) const
    {
        return get_option (key_, value_);
    }

    template <typename T> int get (router_option_key_t<T> key_, T &value_) const
    {
        return invoke_router_get (key_.option, value_);
    }

    template <typename T> int get (pub_option_key_t<T> key_, T &value_) const
    {
        return invoke_pub_get (key_.option, value_);
    }

    int set_routing_id (const void *data_, size_t size_)
    {
        try {
            routing_id_t routing_id =
              routing_id_t::from (static_cast<const uint8_t *> (data_), size_);
            return invoke_routing_id_set (routing_id);
        }
        catch (const std::invalid_argument &) {
            errno = size_ > 255u ? EMSGSIZE : EINVAL;
            return -1;
        }
    }

    int set_routing_id (const std::string &routing_id_)
    {
        try {
            routing_id_t routing_id = routing_id_t::from (
              reinterpret_cast<const uint8_t *> (routing_id_.data ()), routing_id_.size ());
            return invoke_routing_id_set (routing_id);
        }
        catch (const std::invalid_argument &) {
            errno = routing_id_.size () > 255u ? EMSGSIZE : EINVAL;
            return -1;
        }
    }

    int set_tls_server (const std::string &cert_,
                        const std::string &key_,
                        bool require_client_cert_ = false)
    {
        return invoke_void (
          [&] (auto &socket_) { socket_.set_tls_server (cert_, key_, require_client_cert_); });
    }

    int set_tls_client (const std::string &ca_cert_,
                        const std::string &hostname_,
                        bool trust_system_ = false)
    {
        return invoke_void (
          [&] (auto &socket_) { socket_.set_tls_client (ca_cert_, hostname_, trust_system_); });
    }

    int send (message_t &part_, int flags_ = 0)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, pair_socket_t>::value) {
                try {
                    (void) flags_;
                    std::move (socket_.send ()).message (part_).submit ();
                    return 0;
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    int send (const routing_id_t &routing_id_, message_t &part_, int flags_ = 0)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, stream_socket_t>::value) {
                try {
                    (void) flags_;
                    std::move (socket_.send (routing_id_)).message (part_).submit ();
                    return 0;
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    // DEALER/ROUTER send is the synchronous public terminal: it wraps the Core
    // send on the caller thread, so the harness measures the same shape the C
    // harness does. Backpressure and SNDTIMEO stay Core-owned.
    void send_routed (message_t &part_)
    {
        visit ([&] (auto &socket_) {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, dealer_socket_t>::value) {
                std::move (socket_.send ()).message (part_).submit ();
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    void send_routed (message_t &first_, message_t &second_)
    {
        visit ([&] (auto &socket_) {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, dealer_socket_t>::value) {
                std::move (socket_.send ().message (first_)).message (second_).submit ();
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    void send_routed (const routing_id_t &routing_id_, message_t &part_)
    {
        visit ([&] (auto &socket_) {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, router_socket_t>::value) {
                std::move (socket_.send (routing_id_)).message (part_).submit ();
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    void send_routed (const routing_id_t &routing_id_, message_t &first_, message_t &second_)
    {
        visit ([&] (auto &socket_) {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, router_socket_t>::value) {
                std::move (socket_.send (routing_id_).message (first_)).message (second_).submit ();
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    // Public asynchronous routed-send terminal for coroutine consumers. The
    // caller must keep POLLCOMPLETION registered until it completes.
    send_submission_t send_routed_async (const routing_id_t &routing_id_,
                                         message_t &part_)
    {
        return visit ([&] (auto &socket_) -> send_submission_t {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, router_socket_t>::value) {
                return std::move (socket_.send (routing_id_)).message (part_).async ();
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    send_submission_t send_routed_async (const routing_id_t &routing_id_,
                                         message_t &first_,
                                         message_t &second_)
    {
        return visit ([&] (auto &socket_) -> send_submission_t {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, router_socket_t>::value) {
                return std::move (socket_.send (routing_id_).message (first_)).message (second_).async ();
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    int publish (const std::string &topic_id_, message_t &part_, int flags_ = 0)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, pub_socket_t>::value
                          || std::is_same<socket_type_t, xpub_socket_t>::value) {
                try {
                    const bool sent = std::move (socket_.publish (topic_id_))
                                        .message (part_)
                                        .flags (flags_)
                                        .submit ();
                    return bool_result_to_errno (sent);
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    int publish (const std::string &topic_id_,
                 message_t &first_,
                 message_t &second_,
                 int flags_ = 0)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, pub_socket_t>::value
                          || std::is_same<socket_type_t, xpub_socket_t>::value) {
                try {
                    const bool sent = std::move (socket_.publish (topic_id_).message (first_))
                                        .message (second_)
                                        .flags (flags_)
                                        .submit ();
                    return bool_result_to_errno (sent);
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    int receive (received_t &received_out_, int flags_ = 0)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, pair_socket_t>::value
                          || std::is_same<socket_type_t, dealer_socket_t>::value
                          || std::is_same<socket_type_t, router_socket_t>::value
                          || std::is_same<socket_type_t, stream_socket_t>::value) {
                return recv_received_impl (socket_, received_out_, flags_);
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    request_submission_t
    request (message_t &part_, std::chrono::milliseconds timeout_)
    {
        return visit ([&] (auto &socket_) -> request_submission_t {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, dealer_socket_t>::value) {
                return std::move (socket_.request ())
                  .message (part_)
                  .timeout (timeout_)
                  .async ();
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    request_submission_t
    request (message_t &first_, message_t &second_, std::chrono::milliseconds timeout_)
    {
        return visit ([&] (auto &socket_) -> request_submission_t {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, dealer_socket_t>::value) {
                return std::move (socket_.request ()).message (first_).message (second_)
                  .timeout (timeout_).async ();
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    request_submission_t
    request (const routing_id_t &target_rid_,
             message_t &part_,
             std::chrono::milliseconds timeout_)
    {
        return visit ([&] (auto &socket_) -> request_submission_t {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, router_socket_t>::value) {
                return std::move (socket_.request (target_rid_))
                  .message (part_)
                  .timeout (timeout_)
                  .async ();
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    bool request_submit (message_t &part_, std::chrono::milliseconds timeout_,
                         std::function<void (request_result_t, std::vector<message_t>)> callback_,
                         int flags_)
    {
        return visit ([&] (auto &socket_) -> bool {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, dealer_socket_t>::value) {
                (void) flags_;
                try {
                    callback_ (request_result_t::ok,
                               std::move (socket_.request ()).message (part_)
                                 .timeout (timeout_).submit ());
                    return true;
                } catch (const request_error_t &error) {
                    callback_ (error.result (), {});
                    return true;
                }
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    bool request_submit (message_t &first_, message_t &second_,
                         std::chrono::milliseconds timeout_,
                         std::function<void (request_result_t, std::vector<message_t>)> callback_,
                         int flags_)
    {
        return visit ([&] (auto &socket_) -> bool {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, dealer_socket_t>::value) {
                (void) flags_;
                try {
                    callback_ (request_result_t::ok,
                               std::move (socket_.request ()).message (first_).message (second_)
                                 .timeout (timeout_).submit ());
                    return true;
                } catch (const request_error_t &error) {
                    callback_ (error.result (), {});
                    return true;
                }
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    bool request_submit (const routing_id_t &target_rid_, message_t &part_,
                         std::chrono::milliseconds timeout_,
                         std::function<void (request_result_t, std::vector<message_t>)> callback_,
                         int flags_)
    {
        return visit ([&] (auto &socket_) -> bool {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, router_socket_t>::value) {
                (void) flags_;
                try {
                    callback_ (request_result_t::ok,
                               std::move (socket_.request (target_rid_)).message (part_)
                                 .timeout (timeout_).submit ());
                    return true;
                } catch (const request_error_t &error) {
                    callback_ (error.result (), {});
                    return true;
                }
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    bool request_submit (const routing_id_t &target_rid_, message_t &first_,
                         message_t &second_, std::chrono::milliseconds timeout_,
                         std::function<void (request_result_t, std::vector<message_t>)> callback_,
                         int flags_)
    {
        return visit ([&] (auto &socket_) -> bool {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, router_socket_t>::value) {
                (void) flags_;
                try {
                    callback_ (request_result_t::ok,
                               std::move (socket_.request (target_rid_)).message (first_)
                                 .message (second_).timeout (timeout_).submit ());
                    return true;
                } catch (const request_error_t &error) {
                    callback_ (error.result (), {});
                    return true;
                }
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    request_submission_t
    request (const routing_id_t &target_rid_,
             message_t &first_,
             message_t &second_,
             std::chrono::milliseconds timeout_)
    {
        return visit ([&] (auto &socket_) -> request_submission_t {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, router_socket_t>::value) {
                return std::move (socket_.request (target_rid_)).message (first_).message (second_)
                  .timeout (timeout_).async ();
            } else {
                throw config_error_t (config_result_t::not_supported, EOPNOTSUPP);
            }
        });
    }

    int
    try_send_result (send_result_t &result_, const routing_id_t &target_rid_, message_t &part_)
    {
        result_ = send_result_t::sent;
        try {
            const int rc =
              send (target_rid_, part_, static_cast<int> (zlink::send_flags_t::dontwait));
            if (rc == 0)
                return 0;
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == ETIMEDOUT) {
                result_ = send_result_t::backpressured;
                return 0;
            }
            return -1;
        }
        catch (const submit_error_t &err) {
            errno = err.internal_errno ();
            if (err.result () == submit_result_t::not_connected
                || err.result () == submit_result_t::not_found) {
                result_ = send_result_t::not_ready;
                return 0;
            }
            if (err.result () == submit_result_t::backpressured) {
                result_ = send_result_t::backpressured;
                return 0;
            }
            return -1;
        }
    }

    int set_subscription (const std::string &filter_)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, sub_socket_t>::value) {
                try {
                    (socket_.*static_cast<void (sub_socket_t::*)(
                      const std::string &)>(&sub_socket_t::set_subscription))(
                      filter_);
                    return 0;
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    int subscribe (topic_message_t &topic_message_out_, int flags_ = 0)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, sub_socket_t>::value) {
                try {
                    const int rc =
                      socket_.subscribe (topic_message_out_, static_cast<recv_flags_t> (flags_));
                    if (rc == static_cast<int> (recv_result_t::ok))
                        return 0;
                    if (rc == static_cast<int> (recv_result_t::no_data)) {
                        errno = EAGAIN;
                        return -1;
                    }
                    errno = EIO;
                    return -1;
                }
                catch (const recv_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    int subscribe_part (std::optional<routing_id_t> &source_rid_out_,
                        std::string &topic_out_,
                        message_t &part_out_,
                        bool &has_more_out_,
                        int flags_ = 0)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, sub_socket_t>::value) {
                try {
                    const int rc =
                      socket_.subscribe_part (source_rid_out_, topic_out_, part_out_, has_more_out_,
                                              static_cast<recv_flags_t> (flags_));
                    if (rc == static_cast<int> (recv_result_t::ok))
                        return 0;
                    if (rc == static_cast<int> (recv_result_t::no_data)) {
                        errno = EAGAIN;
                        return -1;
                    }
                    errno = EIO;
                    return -1;
                }
                catch (const recv_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

  private:
    template <typename Fn>
    auto visit (Fn &&fn) -> decltype (std::visit (std::forward<Fn> (fn),
                                                  std::declval<socket_variant_t &> ()))
    {
        return std::visit (std::forward<Fn> (fn), _socket);
    }

    template <typename Fn>
    auto visit_const (Fn &&fn) const
      -> decltype (std::visit (std::forward<Fn> (fn), std::declval<const socket_variant_t &> ()))
    {
        return std::visit (std::forward<Fn> (fn), _socket);
    }

    template <typename Fn> int invoke_void (Fn fn)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, std::monostate>::value) {
                errno = ENOTSOCK;
                return -1;
            } else {
                try {
                    fn (socket_);
                    return 0;
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            }
        });
    }

    template <typename T> int invoke_common_set (socket_option option_, const T &value_)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, std::monostate>::value) {
                errno = ENOTSOCK;
                return -1;
            } else {
                try {
                    common_socket_options_t options = socket_.options ();
                    switch (option_) {
                        case socket_option::linger:
                            options.linger (std::chrono::milliseconds (static_cast<int> (value_)));
                            return 0;
                        case socket_option::sndbuf:
                            options.send_buffer (static_cast<int> (value_));
                            return 0;
                        case socket_option::rcvbuf:
                            options.recv_buffer (static_cast<int> (value_));
                            return 0;
                        case socket_option::sndhwm:
                            options.send_hwm (byte_count_t::bytes (value_));
                            return 0;
                        case socket_option::rcvhwm:
                            options.recv_hwm (byte_count_t::bytes (value_));
                            return 0;
                        case socket_option::sndtimeo:
                            options.send_timeout (
                              std::chrono::milliseconds (static_cast<int> (value_)));
                            return 0;
                        case socket_option::rcvtimeo:
                            options.recv_timeout (
                              std::chrono::milliseconds (static_cast<int> (value_)));
                            return 0;
                        case socket_option::tcp_nodelay:
                            options.tcp_no_delay (static_cast<int> (value_) != 0);
                            return 0;
                        case socket_option::connect_timeout:
                            options.connect_timeout (
                              std::chrono::milliseconds (static_cast<int> (value_)));
                            return 0;
                        default:
                            errno = EOPNOTSUPP;
                            return -1;
                    }
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            }
        });
    }

    int invoke_common_set (socket_option option_, const std::string &value_)
    {
        (void) option_;
        (void) value_;
        errno = EOPNOTSUPP;
        return -1;
    }

    template <typename T> int invoke_common_get (socket_option option_, T &value_) const
    {
        return visit_const ([&] (const auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, std::monostate>::value) {
                errno = ENOTSOCK;
                return -1;
            } else {
                try {
                    switch (option_) {
                        case socket_option::type:
                            value_ = static_cast<T> (_type);
                            return 0;
                        default:
                            errno = EOPNOTSUPP;
                            return -1;
                    }
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            }
        });
    }

    int invoke_common_get (socket_option option_, std::string &value_) const
    {
        return visit_const ([&] (const auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, std::monostate>::value) {
                errno = ENOTSOCK;
                return -1;
            } else {
                try {
                    switch (option_) {
                        case socket_option::last_endpoint:
                            value_ =
                              const_cast<socket_type_t &> (socket_).options ().last_endpoint ();
                            return 0;
                        default:
                            errno = EOPNOTSUPP;
                            return -1;
                    }
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            }
        });
    }

    template <typename T> int invoke_router_set (router_option option_, const T &value_)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, router_socket_t>::value) {
                try {
                    router_socket_options_t options = socket_.options ();
                    switch (option_) {
                        case router_option::mandatory:
                            options.mandatory (static_cast<int> (value_) != 0);
                            return 0;
                        case router_option::probe:
                            options.probe (static_cast<int> (value_) != 0);
                            return 0;
                        default:
                            errno = EOPNOTSUPP;
                            return -1;
                    }
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    int invoke_router_set (router_option option_, const std::string &value_)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, router_socket_t>::value) {
                try {
                    if (option_ != router_option::connect_routing_id) {
                        errno = EOPNOTSUPP;
                        return -1;
                    }
                    routing_id_t routing_id = routing_id_t::from (
                      reinterpret_cast<const uint8_t *> (value_.data ()), value_.size ());
                    socket_.options ().connect_routing_id (routing_id);
                    return 0;
                }
                catch (const std::invalid_argument &) {
                    errno = value_.size () > 255u ? EMSGSIZE : EINVAL;
                    return -1;
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    template <typename T> int invoke_dealer_set (dealer_option option_, const T &value_)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, dealer_socket_t>::value) {
                try {
                    switch (option_) {
                        case dealer_option::probe:
                            socket_.options ().probe (static_cast<int> (value_) != 0);
                            return 0;
                        default:
                            errno = EOPNOTSUPP;
                            return -1;
                    }
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    template <typename T> int invoke_pub_set (pub_option option_, const T &value_)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, pub_socket_t>::value
                          || std::is_same<socket_type_t, xpub_socket_t>::value) {
                try {
                    switch (option_) {
                        case pub_option::nodrop:
                            socket_.options ().no_drop (static_cast<int> (value_) != 0);
                            return 0;
                        default:
                            errno = EOPNOTSUPP;
                            return -1;
                    }
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    template <typename T> int invoke_sub_set (sub_option option_, const T &value_)
    {
        (void) option_;
        (void) value_;
        errno = EOPNOTSUPP;
        return -1;
    }

    template <typename T> int invoke_stream_set (stream_option option_, const T &value_)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, stream_socket_t>::value) {
                try {
                    switch (option_) {
                        case stream_option::notify:
                            socket_.options ().notify (static_cast<int> (value_) != 0);
                            return 0;
                        default:
                            errno = EOPNOTSUPP;
                            return -1;
                    }
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    template <typename T> int invoke_router_get (router_option option_, T &value_) const
    {
        return visit_const ([&] (const auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, router_socket_t>::value) {
                try {
                    switch (option_) {
                        case router_option::mandatory:
                            value_ = static_cast<T> (
                              const_cast<socket_type_t &> (socket_).options ().mandatory () ? 1
                                                                                            : 0);
                            return 0;
                        default:
                            errno = EOPNOTSUPP;
                            return -1;
                    }
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    template <typename T> int invoke_pub_get (pub_option option_, T &value_) const
    {
        return visit_const ([&] (const auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, pub_socket_t>::value
                          || std::is_same<socket_type_t, xpub_socket_t>::value) {
                try {
                    switch (option_) {
                        case pub_option::nodrop:
                            value_ = static_cast<T> (
                              const_cast<socket_type_t &> (socket_).options ().no_drop () ? 1 : 0);
                            return 0;
                        default:
                            errno = EOPNOTSUPP;
                            return -1;
                    }
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    int invoke_routing_id_set (const routing_id_t &routing_id_)
    {
        return visit ([&] (auto &socket_) -> int {
            using socket_type_t = typename std::decay<decltype (socket_)>::type;
            if constexpr (std::is_same<socket_type_t, dealer_socket_t>::value
                          || std::is_same<socket_type_t, router_socket_t>::value
                          || std::is_same<socket_type_t, stream_socket_t>::value) {
                try {
                    socket_.set_routing_id (routing_id_);
                    return 0;
                }
                catch (const binding_error_t &err) {
                    errno = err.internal_errno ();
                    return -1;
                }
            } else {
                errno = EOPNOTSUPP;
                return -1;
            }
        });
    }

    template <typename SocketLike>
    static int
    recv_received_impl (SocketLike &socket_, received_t &received_out_, recv_flags_t flags_)
    {
        return socket_.recv (received_out_, flags_);
    }

    static int bool_result_to_errno (bool ok_)
    {
        if (ok_)
            return 0;
        errno = EAGAIN;
        return -1;
    }

    socket_variant_t _socket;
    socket_type _type;
};

inline int send_socket (socket_t &socket_, zlink::message_t &part_, int flags_ = 0)
{
    return (socket_.*static_cast<int (socket_t::*) (zlink::message_t &, int)> (&socket_t::send)) (
      part_, flags_);
}

inline int send_socket (socket_t &socket_,
                        const zlink::routing_id_t &routing_id_,
                        zlink::message_t &part_,
                        int flags_ = 0)
{
    return (
      socket_
      .*static_cast<int (socket_t::*) (const zlink::routing_id_t &, zlink::message_t &, int)> (
        &socket_t::send)) (routing_id_, part_, flags_);
}

class socket_guard_t
{
  public:
    socket_guard_t () : _sock () {}

    socket_guard_t (zlink::context_t &ctx_, zlink::socket_type type_) : _sock (ctx_, type_) {}

    socket_t &sock () { return _sock; }
    const socket_t &sock () const { return _sock; }
    bool valid () const { return _sock.valid (); }

  private:
    socket_t _sock;
};

} // namespace perf

#endif
