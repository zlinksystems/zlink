/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/execution/state_lane.hpp"

namespace zlink::framework::runtime
{

namespace
{
void publish_close (std::shared_ptr<task_completion_source_t<void>> completion)
{
    if (completion)
        completion->complete (result_t<void>::success ());
}
} // namespace

thread_local state_lane_t *state_lane_t::_current_lane = nullptr;

state_lane_t::state_lane_t () :
    _executor_owner (infrastructure_executor ()), _executor (*_executor_owner)
{
}

state_lane_t::state_lane_t (std::shared_ptr<offload_executor_t> executor) :
    _executor_owner (executor ? std::move (executor) : infrastructure_executor ()),
    _executor (*_executor_owner)
{
}

state_lane_t::state_lane_t (offload_executor_t &executor) noexcept : _executor (executor)
{
}

state_lane_t::~state_lane_t ()
{
    try {
        close ();
    }
    catch (...) {
        // Destruction cannot report an executor shutdown race.  Any run()
        // caller has already received the terminal exception in that case.
    }
}

bool state_lane_t::try_post (std::function<void ()> work,
                             std::function<void (std::exception_ptr)> abandon)
{
    if (!work) {
        throw std::invalid_argument ("state lane work is empty");
    }
    throw_if_reentrant ();
    if (_closed.load (std::memory_order_acquire)) {
        return false;
    }
    if (!abandon)
        abandon = [] (std::exception_ptr) {};
    if (!enqueue (std::move (work), std::move (abandon)))
        return false;
    schedule_drain (false);
    return true;
}

void state_lane_t::throw_if_reentrant () const
{
    if (is_on_lane ()) {
        throw std::logic_error (
          "code already runs on the state lane it is trying to enter; call the "
          "component's private state method directly instead of re-entering its public surface");
    }
}

bool state_lane_t::is_on_lane () const noexcept
{
    return _current_lane == this;
}

state_lane_t *state_lane_t::current () noexcept
{
    return _current_lane;
}

void state_lane_t::close ()
{
    if (auto completion = begin_close ()) {
        auto task = completion->task ();
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
        if (offload_executor_t::current_worker_executor () == &_executor && !task.await_ready ())
            detail::fail_infrastructure_wait ("state-lane/close");
#endif
        task.result ().value ();
    }
}

task_t<void> state_lane_t::close_async ()
{
    if (auto completion = begin_close ()) {
        // The async owner may destroy the lane and release the last pool lease.
        // Its continuation leaves this worker; a synchronous close needs only
        // the result notification and does not require a completion dispatcher.
        return detail::with_task_resume_scheduler (
          completion->task (), [dispatcher = detail::borrow_completion_dispatcher (),
                                completion] (std::function<void ()> continuation) {
              detail::dispatch_completion (std::move (continuation), false, completion.get (),
                                           dispatcher);
          });
    }
    return task_t<void> (result_t<void>::success ());
}

std::shared_ptr<task_completion_source_t<void>> state_lane_t::begin_close ()
{
    throw_if_reentrant ();
    std::shared_ptr<task_completion_source_t<void>> completion;
    {
        std::lock_guard lock (_mailbox_mutex);
        _closed.store (true, std::memory_order_release);
        if (_mailbox.empty () && !_scheduled.load (std::memory_order_acquire))
            return {};
        if (!_close_completion)
            _close_completion = std::make_shared<task_completion_source_t<void>> ();
        completion = _close_completion;
    }
    schedule_drain (true);
    return completion;
}

bool state_lane_t::enqueue (std::function<void ()> work,
                            std::function<void (std::exception_ptr)> abandon)
{
    {
        std::lock_guard lock (_mailbox_mutex);
        if (_closed.load (std::memory_order_acquire)) {
            return false;
        }
        _mailbox.push_back ({std::move (work), std::move (abandon)});
    }
    return true;
}

bool state_lane_t::schedule_drain (bool inline_drain, const std::function<void ()> &own_work)
{
    std::unique_lock lock (_mailbox_mutex, std::defer_lock);
    if (own_work) {
        lock.lock ();
        // A caller may execute its own turn only when it has no predecessor.
        // Claim admission and that FIFO check under the mailbox's existing lock.
        if (!_mailbox.empty () || _closed.load (std::memory_order_acquire))
            return false;
    }
    bool expected = false;
    if (!_scheduled.compare_exchange_strong (expected, true, std::memory_order_acq_rel,
                                             std::memory_order_acquire))
        return false;
    if (lock.owns_lock ())
        lock.unlock ();
    // Run and Close may execute the FIFO they own. TryPost keeps its existing
    // no-wait contract by transferring that same ownership to the executor.
    if (inline_drain) {
        if (own_work) {
            const current_scope_t scope (this);
            own_work ();
        }
        drain_loop ();
        return true;
    }
    if (_executor.try_submit_internal ([this] { drain_loop (); }))
        return true;

    _closed.store (true, std::memory_order_release);
    abandon_pending (
      std::make_exception_ptr (std::runtime_error ("state lane executor is stopping")));
    return true;
}

void state_lane_t::drain_loop ()
{
    for (;;) {
        mailbox_item_t item;
        std::shared_ptr<task_completion_source_t<void>> closed;
        bool idle = false;
        {
            std::lock_guard lock (_mailbox_mutex);
            if (_mailbox.empty ()) {
                // Publish the idle transition with the empty-queue check so
                // a concurrent enqueue must either join this drain or claim
                // the next one. There is no resubmission queue between turns.
                _scheduled.store (false, std::memory_order_release);
                closed = std::move (_close_completion);
                idle = true;
            } else {
                item = std::move (_mailbox.front ());
                _mailbox.pop_front ();
            }
        }
        if (idle) {
            publish_close (std::move (closed));
            return;
        }
        if (!item.work) {
            // Transfer this scheduled claim outside the lane scope. The caller
            // may close and destroy the lane as soon as its turn has finished.
            item.completion ({});
            return;
        }
        try {
            const current_scope_t scope (this);
            item.work ();
        }
        catch (...) {
            // run() reports through its promise; a failed fire-and-forget
            // post must not strand later accepted turns.
        }
    }
}

void state_lane_t::abandon_pending (std::exception_ptr error) noexcept
{
    std::deque<mailbox_item_t> abandoned;
    {
        std::lock_guard lock (_mailbox_mutex);
        abandoned = std::move (_mailbox);
    }
    for (auto &item : abandoned) {
        try {
            item.completion (error);
        }
        catch (...) {
        }
    }
    abandoned.clear ();
    std::shared_ptr<task_completion_source_t<void>> closed;
    {
        std::lock_guard lock (_mailbox_mutex);
        _scheduled.store (false, std::memory_order_release);
        closed = std::move (_close_completion);
    }
    publish_close (std::move (closed));
}

} // namespace zlink::framework::runtime
