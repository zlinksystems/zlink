/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_CPP_PERF_APPLICATION_READY_QUEUE_HPP
#define ZLINK_CPP_PERF_APPLICATION_READY_QUEUE_HPP

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <cstddef>
#include <deque>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <stddef.h>
#include <utility>
#include <vector>

namespace perf
{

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

} // namespace perf

#endif
