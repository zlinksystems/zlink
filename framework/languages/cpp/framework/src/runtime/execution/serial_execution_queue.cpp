/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/execution/serial_handler_participant.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/dispatch/owned_task.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <limits>
#include <stdexcept>
#include <utility>
#include <memory>
#include <vector>

namespace zlink::framework::runtime
{

namespace
{

thread_local serial_execution_queue_t *current_shared_gate = nullptr;

void invoke_serial_resume (const std::function<void ()> &continuation,
                           std::optional<framework_error_kind_t> failure)
{
    if (failure)
        detail::set_serial_resume_failure (
          *failure, detail::registered_execution_context_shutting_down_message);
    try {
        continuation ();
    }
    catch (...) {
        (void) detail::take_serial_resume_failure ();
        throw;
    }
    (void) detail::take_serial_resume_failure ();
}

std::size_t normalized_byte_cost (const serial_work_options_t &options) noexcept
{
    return options.byte_cost == 0 ? serial_execution_queue_t::fixed_work_byte_cost
                                  : options.byte_cost;
}

} // namespace

// Deferred operations and participants create these actual completion objects.
// An ordinary Yield keeps only its existing continuation chain.
struct serial_turn_completion_t
{
    task_completion_source_t<void> handler_terminal;
    using mailbox_release_t = std::function<void (std::unique_lock<std::mutex>)>;
    using mailbox_continuation_t =
      std::function<void (mailbox_release_t, std::unique_lock<std::mutex>)>;
};

/* One handler across its Yield continuations. Deferred work belongs to the
 * handler, so its terminal -- not a Yield -- settles it. */
struct serial_turn_chain_t
{
    explicit serial_turn_chain_t (serial_execution_queue_t &owner) : queue (owner) {}

    // A Yield keeps the same Actor FIFO; this is an existing queue capability.
    serial_execution_queue_t &queue;

    struct entry_t
    {
        std::shared_ptr<detail::deferred_barrier_t> barrier;
        std::function<task_t<void> ()> activate;
        std::function<void ()> cancel;
        bool runs_after_failure = false;
    };

    std::mutex mutex;
    std::vector<entry_t> deferred;
    std::variant<std::monostate, std::shared_ptr<serial_turn_completion_t>, result_t<void>>
      completion;
    serial_turn_completion_t::mailbox_continuation_t mailbox_continuation;

    task_t<void> terminal ()
    {
        std::lock_guard lock (mutex);
        if (const auto *result = std::get_if<result_t<void>> (&completion))
            return task_t<void> (*result);
        if (std::holds_alternative<std::monostate> (completion))
            completion = std::make_shared<serial_turn_completion_t> ();
        return std::get<std::shared_ptr<serial_turn_completion_t>> (completion)
          ->handler_terminal.task ();
    }

    std::optional<task_t<void>> observed_terminal ()
    {
        std::lock_guard lock (mutex);
        if (const auto *result = std::get_if<result_t<void>> (&completion))
            return task_t<void> (*result);
        if (const auto *pending =
              std::get_if<std::shared_ptr<serial_turn_completion_t>> (&completion))
            return (*pending)->handler_terminal.task ();
        return std::nullopt;
    }

    void finish ()
    {
        std::shared_ptr<serial_turn_completion_t> pending;
        {
            std::lock_guard lock (mutex);
            if (const auto *source =
                  std::get_if<std::shared_ptr<serial_turn_completion_t>> (&completion))
                pending = *source;
            completion = result_t<void>::success ();
        }
        if (pending)
            pending->handler_terminal.complete (result_t<void>::success ());
    }

    std::vector<entry_t> take ()
    {
        std::lock_guard lock (mutex);
        return std::exchange (deferred, {});
    }
};

class serial_handler_observer_t final : public serial_handler_participant_t
{
  public:
    explicit serial_handler_observer_t (std::shared_ptr<task_completion_source_t<void>> handler) :
        _handler (std::move (handler))
    {
    }

    task_t<void> terminal () override { return _release.task (); }
    task_t<void> run () override { return _handler->task (); }

    void cancel () noexcept override
    {
        _handler->complete (result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                     "Actor handler observation was cancelled"));
        _release.complete (result_t<void>::success ());
    }

  private:
    std::shared_ptr<task_completion_source_t<void>> _handler;
    task_completion_source_t<void> _release;
};

class serial_deferred_barrier_t final
    : public detail::deferred_barrier_t,
      public std::enable_shared_from_this<serial_deferred_barrier_t>
{
    using phase_t = std::function<void (result_t<void>)>;
    static constexpr auto cancelled_message = "Lifecycle barrier was cancelled";

  public:
    serial_deferred_barrier_t (std::function<void ()> cancel = {},
                               std::function<void (async_completion_t)> settle = {},
                               std::function<void ()> notify = {}) :
        _cancel (std::move (cancel)), _settle (std::move (settle)), _notify (std::move (notify))
    {
    }

    bool pending ()
    {
        std::lock_guard lock (_mutex);
        return _state == state_t::pending;
    }
    task_t<void> terminal () override { return _terminal.task (); }
    bool prepare_participants (serial_execution_queue_t::async_completion_t complete)
    {
        {
            std::lock_guard lock (_mutex);
            if (_state == state_t::pending) {
                _complete = std::move (complete);
                return true;
            }
        }
        reached (std::move (complete));
        return false;
    }

    void retain_participant (std::shared_ptr<serial_handler_participant_t> participant)
    {
        {
            std::lock_guard lock (_mutex);
            if (_state == state_t::pending) {
                _participants.push_back (std::move (participant));
                return;
            }
        }
        cancel_participants ({std::move (participant)});
    }

    task_t<void> acquire_participants (
      std::function<task_t<std::vector<std::shared_ptr<serial_execution_queue_t>>> ()> collect)
    {
        const auto turn = detail::capture_current_serial_turn ();
        auto queues =
          co_await detail::with_task_resume_scheduler (collect (), turn->resume_scheduler ());
        for (const auto &queue : queues) {
            auto reserved = queue->observe_handler_terminal ();
            if (!reserved)
                throw framework_exception_t (detail::failure_kind (reserved),
                                             "Relocation participant queue is closed");
            retain_participant (std::move (reserved.value ()));
        }
        std::vector<std::shared_ptr<serial_handler_participant_t>> participants;
        {
            std::lock_guard lock (_mutex);
            participants = _participants;
        }
        for (const auto &participant : participants)
            co_await detail::with_task_resume_scheduler (participant->run (),
                                                         turn->resume_scheduler ());
    }

    void acquire (
      std::function<task_t<std::vector<std::shared_ptr<serial_execution_queue_t>>> ()> collect,
      std::function<void (const result_t<void> &)> completion)
    {
        const auto turn = detail::capture_current_serial_turn ();
        auto acquisition = std::make_shared<task_t<void>> (detail::with_task_resume_scheduler (
          acquire_participants (std::move (collect)), turn->resume_scheduler ()));
        {
            std::lock_guard lock (_mutex);
            _acquisition = acquisition;
        }
        detail::observe_task_completion (
          *acquisition, [self = shared_from_this (), acquisition,
                         completion = std::move (completion)] (const result_t<void> &result) {
              if (!result)
                  self->release_participants ();
              completion (result);
          });
    }

    bool cancelled ()
    {
        std::lock_guard lock (_mutex);
        return _state == state_t::cancelled;
    }

    void reached (serial_execution_queue_t::async_completion_t complete)
    {
        phase_t work;
        async_work_t async_work;
        bool pending;
        const auto turn = detail::capture_current_serial_turn ();
        {
            std::lock_guard lock (_mutex);
            if (_reached)
                return;
            _reached = true;
            _turn = turn;
            if (turn)
                _resume = turn->resume_scheduler ();
            if (complete)
                _complete = std::move (complete);
            pending = _state == state_t::pending;
            if (pending) {
                work = std::exchange (_work, {});
            } else {
                work = _state == state_t::activated ? std::move (_work) : phase_t{};
                async_work =
                  _state == state_t::activated ? std::move (_async_work) : async_work_t{};
                complete = std::move (_complete);
            }
        }
        if (pending || !complete) {
            if (work)
                work (turn ? result_t<void>::success ()
                           : result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                      "Lifecycle barrier has no retained turn"));
            return;
        }
        if (!turn) {
            complete (
              [] { throw std::logic_error ("lifecycle barrier reached outside its serial turn"); });
            return;
        }
        finish (std::move (complete), std::move (work), std::move (async_work));
    }

    task_t<void> run (std::function<task_t<void> ()> work) override
    {
        if (!work)
            return task_t<void> (result_t<void>::failure (framework_error_kind_t::not_configured,
                                                          "Lifecycle barrier phase is empty"));
        auto source = std::make_shared<task_completion_source_t<void>> ();
        auto owned_work = std::make_shared<std::function<task_t<void> ()>> (std::move (work));
        const auto weak_self = weak_from_this ();
        const auto settle =
          [weak_self] (const std::shared_ptr<task_completion_source_t<void>> &source,
                       result_t<void> result) {
              if (const auto self = weak_self.lock ()) {
                  std::lock_guard lock (self->_mutex);
                  if (self->_state == state_t::cancelled)
                      result = result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                        cancelled_message);
              }
              source->complete (std::move (result));
          };
        const auto invoke = [self = shared_from_this (), source, settle,
                             owned_work] (result_t<void> admission) {
            if (!admission) {
                settle (source, std::move (admission));
                return;
            }
            std::shared_ptr<task_t<void>> acquisition;
            {
                std::lock_guard lock (self->_mutex);
                if (self->_state == state_t::cancelled)
                    admission = result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                         cancelled_message);
                else
                    acquisition = self->_acquisition;
            }
            if (!admission) {
                settle (source, std::move (admission));
                return;
            }
            if (acquisition) {
                const auto &acquired = detail::task_result_access_t::read (*acquisition);
                if (!acquired) {
                    settle (source, acquired);
                    return;
                }
            }
            if (const auto failure = detail::take_serial_resume_failure ()) {
                settle (source, result_t<void>::failure (failure->kind, failure->message));
                return;
            }
            try {
                start_owned_task<void> (
                  owned_work,
                  [source, settle] (const result_t<void> &result) { settle (source, result); });
            }
            catch (const framework_exception_t &) {
                settle (source, detail::result_access_t::failure<void> (std::current_exception ()));
            }
            catch (const std::exception &error) {
                settle (source, detail::result_access_t::failure<void> (
                                  detail::with_cause (framework_exception_t (
                                    framework_error_kind_t::internal_failure, error.what ()))));
            }
        };
        detail::task_scheduler_t resume;
        std::shared_ptr<detail::serial_turn_t> turn;
        bool reached;
        {
            std::lock_guard lock (_mutex);
            if (_state != state_t::pending || _work)
                return task_t<void> (
                  result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                           "Lifecycle barrier phase is unavailable"));
            reached = _reached;
            if (!reached)
                _work = invoke;
            else {
                resume = _resume;
                turn = _turn;
            }
        }
        auto terminal = _terminal.task ();
        detail::observe_task_terminal (
          terminal,
          [weak_self, weak_source = std::weak_ptr<task_completion_source_t<void>> (source),
           settle] (const result_t<void> &) {
              if (const auto self = weak_self.lock (); self && self->cancelled ())
                  if (const auto source = weak_source.lock ())
                      settle (source, result_t<void>::failure (
                                        framework_error_kind_t::shutting_down, cancelled_message));
          });
        if (!reached)
            return source->task ();
        if (resume)
            resume ([invoke, turn] {
                const auto active = detail::capture_current_serial_turn ();
                invoke (active && active == turn && !active->released ()
                          ? result_t<void>::success ()
                          : result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                     "Lifecycle barrier lost its retained turn"));
            });
        else
            settle (source, result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                     "Lifecycle barrier has no retained turn"));
        return source->task ();
    }

    result_t<void> activate (std::function<void ()> work) override
    {
        if (!work)
            return result_t<void>::failure (framework_error_kind_t::not_configured,
                                            "Deferred Actor join barrier work is empty");
        return activate_async ([work = std::move (work)] (async_completion_t complete) {
            work ();
            complete (result_t<void>::success ());
        });
    }

    result_t<void> activate_async (async_work_t work) override
    {
        if (!work) {
            return result_t<void>::failure (framework_error_kind_t::not_configured,
                                            "Deferred Actor join barrier async work is empty");
        }
        serial_execution_queue_t::async_completion_t complete;
        phase_t cancelled_phase;
        detail::task_scheduler_t resume;
        std::shared_ptr<detail::serial_turn_t> turn;
        {
            std::lock_guard lock (_mutex);
            if (_state != state_t::pending) {
                return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                                "Deferred Actor join barrier is already terminal");
            }
            _state = state_t::activated;
            _async_work = std::move (work);
            if (!_reached) {
                if (_complete) {
                    cancelled_phase = std::exchange (_work, {});
                }
            } else {
                complete = std::move (_complete);
                work = std::move (_async_work);
                resume = _resume;
                turn = _turn;
            }
        }
        if (_notify)
            _notify ();
        if (cancelled_phase)
            cancelled_phase (
              result_t<void>::failure (framework_error_kind_t::shutting_down,
                                       "Relocation readiness acquisition was cancelled"));
        if (!complete) {
            release_participants ();
            return result_t<void>::success ();
        }
        if (resume) {
            resume ([self = shared_from_this (), complete = std::move (complete),
                     work = std::move (work), turn = std::move (turn)] () mutable {
                const auto active = detail::capture_current_serial_turn ();
                const auto failure = detail::take_serial_resume_failure ();
                if (failure || !active || active != turn || active->released ()) {
                    self->finish (
                      std::move (complete),
                      [failure] (result_t<void>) {
                          throw framework_exception_t (
                            failure ? failure->kind : framework_error_kind_t::shutting_down,
                            failure ? failure->message
                                    : "lifecycle barrier lost its retained serial turn");
                      },
                      {});
                    return;
                }
                self->finish (std::move (complete), {}, std::move (work));
            });
        } else {
            finish (std::move (complete),
                    [] (result_t<void>) {
                        throw std::logic_error ("lifecycle barrier has no retained serial turn");
                    },
                    {});
            return result_t<void>::failure (framework_error_kind_t::shutting_down,
                                            "lifecycle barrier has no retained serial turn");
        }
        return result_t<void>::success ();
    }

    void cancel () noexcept override
    {
        serial_execution_queue_t::async_completion_t complete;
        phase_t phase;
        {
            std::lock_guard lock (_mutex);
            if (_state != state_t::pending)
                return;
            _state = state_t::cancelled;
            _settle = {};
            phase = std::move (_work);
            complete = std::exchange (_complete, {});
        }
        if (_cancel)
            _cancel ();
        if (_notify)
            _notify ();
        if (phase)
            phase (
              result_t<void>::failure (framework_error_kind_t::shutting_down, cancelled_message));
        finish (std::move (complete), {}, {});
    }

  private:
    enum class state_t
    {
        pending,
        activated,
        cancelled
    };

    static void cancel_participants (
      std::vector<std::shared_ptr<serial_handler_participant_t>> participants) noexcept
    {
        for (const auto &participant : participants)
            participant->cancel ();
    }

    void release_participants () noexcept
    {
        std::vector<std::shared_ptr<serial_handler_participant_t>> participants;
        {
            std::lock_guard lock (_mutex);
            participants = std::exchange (_participants, {});
        }
        cancel_participants (std::move (participants));
    }

    void finish (serial_execution_queue_t::async_completion_t complete,
                 phase_t work,
                 async_work_t async_work)
    {
        std::shared_ptr<task_t<void>> acquisition;
        {
            std::lock_guard lock (_mutex);
            acquisition = std::exchange (_acquisition, {});
        }
        if (!complete) {
            release_participants ();
            _terminal.complete (
              result_t<void>::failure (framework_error_kind_t::shutting_down, cancelled_message));
            return;
        }
        // The readiness holder owns every acquired Actor boundary through the
        // same terminal as its root barrier, including asynchronous completion.
        auto release = [self = shared_from_this (), acquisition = std::move (acquisition),
                        complete = std::move (complete)] (std::function<void ()> terminal) mutable {
            self->release_participants ();
            acquisition.reset ();
            auto finish = [self, complete = std::move (complete),
                           terminal = std::move (terminal)] (result_t<void> settled) mutable {
                complete ([self, terminal = std::move (terminal), settled] {
                    try {
                        if (terminal)
                            terminal ();
                        settled.value ();
                    }
                    catch (...) {
                        self->_terminal.complete (detail::current_exception_result<void> ());
                        throw;
                    }
                    self->_terminal.complete (result_t<void>::success ());
                });
            };
            std::function<void (async_completion_t)> settle;
            {
                std::lock_guard lock (self->_mutex);
                settle = std::exchange (self->_settle, {});
            }
            if (settle)
                settle (std::move (finish));
            else
                finish (result_t<void>::success ());
        };
        if (async_work) {
            auto completion =
              std::make_shared<serial_execution_queue_t::async_completion_t> (std::move (release));
            try {
                async_work ([completion] (result_t<void> result) mutable {
                    (*completion) ([result = std::move (result)] () mutable { result.value (); });
                });
            }
            catch (...) {
                const auto error = std::current_exception ();
                (*completion) ([error] { std::rethrow_exception (error); });
            }
            return;
        }
        release ([work = std::move (work)] () mutable {
            if (work)
                work (result_t<void>::success ());
        });
    }

    std::function<void ()> _cancel;
    std::function<void (async_completion_t)> _settle;
    std::function<void ()> _notify;
    std::mutex _mutex;
    state_t _state = state_t::pending;
    bool _reached = false;
    serial_execution_queue_t::async_completion_t _complete;
    detail::task_scheduler_t _resume;
    task_completion_source_t<void> _terminal;
    std::shared_ptr<detail::serial_turn_t> _turn;
    phase_t _work;
    async_work_t _async_work;
    std::vector<std::shared_ptr<serial_handler_participant_t>> _participants;
    std::shared_ptr<task_t<void>> _acquisition;
};

class serial_turn_handle_impl_t final
    : public detail::serial_turn_t,
      public std::enable_shared_from_this<serial_turn_handle_impl_t>
{
    friend class serial_execution_queue_t;

  public:
    serial_turn_handle_impl_t (serial_execution_queue_t &queue,
                               std::string name,
                               serial_work_lane_t lane,
                               serial_execution_queue_t::item_origin_t origin,
                               bool holds_application_while_waiting) :
        _queue (queue),
        _queue_owner (queue.weak_from_this ().lock ()),
        _name (std::move (name)),
        _lane (lane),
        _origin (std::move (origin)),
        _holds_application_while_waiting (holds_application_while_waiting)
    {
    }

    bool holds_application_while_waiting () const noexcept
    {
        return _holds_application_while_waiting;
    }

    void settle_transfer (const std::shared_ptr<serial_application_record_t> &record,
                          std::function<void ()> transfer,
                          std::exception_ptr &primary) noexcept
    {
        if (!transfer)
            return;
        _queue.settle_application_owned (_name, primary, std::move (transfer));
        // The waiting turn retains its queue through _queue_owner. A cancelled turn
        // need not survive until the shared gate imports this control.
        const auto waiter = record->transfer.finish ();
        if (!waiter)
            return;
        _queue.settle_application_owned (_name, primary, [&waiter, &record] {
            (void) waiter->_queue.submit_control (
              [weak = waiter->weak_from_this (), record] {
                  const auto self = weak.lock ();
                  if (!self)
                      return;
                  auto &queue = self->_queue;
                  std::unique_lock lock (queue._mutex, std::defer_lock);
                  if (!queue.owns_shared_gate ())
                      lock.lock ();
                  // Keep permit preparation and selection in the same gate turn (§2).
                  if (record->transfer.detach ())
                      (void) queue.schedule_drain_locked ([] {});
              },
              nullptr, [] {});
        });
    }

    void set_holds_application_while_waiting (bool hold) noexcept
    {
        assert (current_shared_gate == &_queue);
        assert (detail::capture_current_serial_turn ().get () == this);
        _holds_application_while_waiting = hold;
    }

    void link_handler (const std::shared_ptr<serial_turn_handle_impl_t> &handler)
    {
        _handler = handler;
    }

    task_t<void> observe_handler ()
    {
        if (auto handler = _handler.lock ())
            return handler->chain ()->terminal ();
        if (_queue.shared_spot_gate ())
            return task_t<void> (result_t<void>::success ());
        return chain ()->terminal ();
    }

    void set_completion (serial_execution_queue_t::async_completion_t complete)
    {
        _complete = std::move (complete);
    }

    /* Yield: the queue turn ends, the handler does not. Its deferred work and,
     * in the lifecycle lane, its lane position pass to the continuation. */
    bool release () override
    {
        if (_lane == serial_work_lane_t::lifecycle && !released ())
            _queue.hold_lifecycle (fifo ());
        const bool released = finish_segment ([] {});
        if (released && _queue._lane_policy.allows_turn_yield () && current_shared_gate == &_queue)
            _queue.release_shared_gate ();
        return released;
    }

    bool released () const override
    {
        std::lock_guard lock (_mutex);
        return _phase == phase_t::released || _phase == phase_t::finished;
    }

    bool handler_finished ()
    {
        if (const auto *resume = std::get_if<serial_execution_queue_t::handler_resume_t> (&_origin))
            return resume->handler->handler_finished ();
        std::lock_guard lock (_mutex);
        return _phase == phase_t::finished;
    }

    bool is_resume () const noexcept
    {
        return std::holds_alternative<serial_execution_queue_t::handler_resume_t> (_origin);
    }

    void reject_resume_wake ()
    {
        std::get<serial_execution_queue_t::handler_resume_t> (_origin).failure =
          framework_error_kind_t::shutting_down;
    }

    void run_resume (const std::function<void ()> &continuation,
                     serial_execution_queue_t::async_completion_t complete)
    {
        const auto &resume = std::get<serial_execution_queue_t::handler_resume_t> (_origin);
        // Closing changes the result of the wait while preserving its turn.
        auto failure = resume.failure;
        if (!failure && _queue.closed ())
            failure = framework_error_kind_t::shutting_down;
        invoke_serial_resume (continuation, failure);
        complete ([] {});
    }

    bool accepted_continuation () const noexcept
    {
        return is_resume ()
               || std::holds_alternative<serial_execution_queue_t::borrowed_callback_t> (_origin);
    }

    bool is_barrier () const noexcept
    {
        if (const auto *resume = std::get_if<serial_execution_queue_t::handler_resume_t> (&_origin))
            return resume->handler->is_barrier ();
        return std::holds_alternative<serial_execution_queue_t::barrier_origin_t> (_origin)
               || std::holds_alternative<serial_execution_queue_t::readiness_barrier_origin_t> (
                 _origin);
    }

    std::shared_ptr<serial_deferred_barrier_t> barrier () const noexcept
    {
        const auto *origin = std::get_if<serial_execution_queue_t::barrier_origin_t> (&_origin);
        return origin ? origin->barrier : nullptr;
    }

    std::shared_ptr<serial_turn_handle_impl_t> handler ()
    {
        if (const auto *resume = std::get_if<serial_execution_queue_t::handler_resume_t> (&_origin))
            return resume->handler;
        return shared_from_this ();
    }

    std::shared_ptr<serial_turn_chain_t> fifo (bool create = true)
    {
        if (const auto *resume = std::get_if<serial_execution_queue_t::handler_resume_t> (&_origin))
            return resume->handler->fifo (create);
        if (const auto *callback =
              std::get_if<serial_execution_queue_t::borrowed_callback_t> (&_origin))
            return callback->fifo;
        return chain (create);
    }

    bool claim_yield () override
    {
        std::lock_guard lock (_mutex);
        if (_phase != phase_t::open || !_queue.allows_yield ())
            return false;
        _phase = phase_t::yield_admitted;
        return true;
    }

    std::stop_token wait_cancellation () const override
    {
        std::lock_guard lock (_mutex);
        if (!_wait_stop.stop_possible ())
            _wait_stop = std::stop_source{};
        return _wait_stop.get_token ();
    }
    void cancel_waits () noexcept override
    {
        try {
            auto owner = [&] {
                std::lock_guard lock (_mutex);
                if (!_wait_stop.stop_possible ())
                    _wait_stop = std::stop_source{};
                return _wait_stop;
            }();
            owner.request_stop ();
        }
        catch (...) {
            _queue.report_deferred_error (_name, std::current_exception ());
        }
    }
    detail::task_scheduler_t resume_scheduler () override
    {
        return [self = shared_from_this ()] (std::function<void ()> work) mutable {
            auto continuation = std::move (work);
            auto resume = [self, continuation] (const result_t<bool> &resumed) mutable {
                if (resumed && resumed.value ())
                    return;
                self->_queue.post_resume (self->_name + "-await-resume", std::move (continuation),
                                          self->handler (), self->_holds_application_while_waiting);
            };
            if (self->_lane == serial_work_lane_t::lifecycle) {
                auto pending = std::make_shared<task_t<bool>> (
                  self->_queue.try_resume_suspended (self, continuation));
                detail::observe_task_terminal (
                  *pending, [pending, resume = std::move (resume)] (
                              const result_t<bool> &result) mutable { resume (result); });
            } else {
                resume (result_t<bool>::success (false));
            }
        };
    }

    bool belongs_to (const void *owner) const noexcept override { return owner == &_queue; }
    bool is_lifecycle () const noexcept { return _lane == serial_work_lane_t::lifecycle; }
    bool is_after_active_phase () const noexcept override
    {
        return std::holds_alternative<serial_execution_queue_t::barrier_origin_t> (_origin);
    }
    bool allows_yield () const noexcept override { return _queue.allows_yield (); }

    result_t<void> defer (std::function<task_t<void> ()> work,
                          std::function<void ()> cancel,
                          std::shared_ptr<detail::deferred_barrier_t> barrier) override
    {
        return register_deferred (_name + "-deferred", std::move (work), std::move (cancel), false,
                                  std::move (barrier));
    }

    /* Registers work at its accepted lifecycle FIFO position now and settles
     * it at this turn's terminal (handler turn and execution gate §5, §7).
     * `runs_after_failure` keeps the work when the turn ends exceptionally;
     * otherwise that terminal discards it and runs `cancel`. */
    result_t<void> register_deferred (std::string name,
                                      std::function<task_t<void> ()> work,
                                      std::function<void ()> cancel,
                                      bool runs_after_failure,
                                      std::shared_ptr<detail::deferred_barrier_t> barrier = {})
    {
        if (!work) {
            return result_t<void>::failure (framework_error_kind_t::not_configured,
                                            "Deferred Actor join work is empty");
        }
        if (released ()) {
            return result_t<void>::failure (
              framework_error_kind_t::not_configured,
              "Actor join defer requires an open Framework handler turn");
        }
        const auto owner = chain ();
        if (!barrier) {
            auto reserved = owner->queue.reserve_deferred_barrier_next (std::move (name));
            if (!reserved)
                return result_t<void>::failure (detail::failure_kind (reserved),
                                                "serial execution queue is closed");
            barrier = std::move (reserved.value ());
        }
        {
            (void) owner->terminal ();
            std::lock_guard lock (owner->mutex);
            owner->deferred.push_back (serial_turn_chain_t::entry_t{
              std::move (barrier), std::move (work), std::move (cancel), runs_after_failure});
        }
        return result_t<void>::success ();
    }

    /* The handler failed after a Yield: its dispatcher reports that terminal
     * here, because a continuation turn only ends a queue turn. */
    void cancel_deferred () noexcept override { end_chain (false); }

    bool complete (std::function<void ()> completion)
    {
        return finish_handler (std::move (completion), true);
    }

    // The resume work returns from one execution segment, not from its task.
    // A regular await keeps this segment; Yield or the task terminal releases it.
    void complete_resume (std::function<void ()> completion)
    {
        if (completion)
            completion ();
        if (handler_finished ())
            (void) finish_segment ([] {});
    }

    void complete_work (std::function<void ()> &&completion)
    {
        if (is_resume ())
            complete_resume (std::move (completion));
        else
            (void) complete (std::move (completion));
    }

    bool finish_handler (std::function<void ()> completion, bool succeeded) override
    {
        std::function<void ()> terminal = [self = handler (), completion = std::move (completion),
                                           succeeded] () mutable {
            self->finish_handler_owned (std::move (completion), succeeded);
        };
        if (!finish_segment (std::move (terminal))) {
            if (_queue.owns_shared_gate ()) {
                _queue.notify_control ("handler-terminal", std::move (terminal));
            } else {
                // Match the completion port's executor order. A result already
                // submitted by complete() precedes a later throwing work body.
                auto pending = std::make_shared<std::function<void ()>> (std::move (terminal));
                auto dispatch = [self = shared_from_this (), pending] () mutable {
                    self->_queue.notify_control ("handler-terminal", std::move (*pending));
                };
                if (!_queue._executor.try_submit_internal (dispatch))
                    dispatch ();
            }
        }
        return true;
    }

    serial_work_lane_t lane () const noexcept { return _lane; }

    template <typename Completion> void after_handler (Completion completion)
    {
        std::shared_ptr<task_t<void>> terminal;
        std::unique_lock claim (_queue._mutex, std::defer_lock);
        if (!_queue.owns_shared_gate ())
            claim.lock ();
        {
            auto handler = _handler.lock ();
            auto &source = handler ? *handler : *this;
            if (auto owner = source.chain (false))
                if (auto pending = owner->observed_terminal ())
                    terminal = std::make_shared<task_t<void>> (std::move (*pending));
        }
        if (!terminal) {
            completion (std::move (claim));
            return;
        }
        if (claim.owns_lock ())
            claim.unlock ();
        detail::observe_task_terminal (
          *terminal,
          [self = shared_from_this (), terminal, completion = std::move (completion)] (
            const result_t<void> &) mutable { self->release_mailbox (std::move (completion)); });
    }

    void retain_until (task_t<void> terminal)
    {
        if (auto handler = _handler.lock ())
            (void) handler->chain ()->terminal ();
        auto owner = chain ();
        (void) owner->terminal ();
        auto pending = std::make_shared<task_t<void>> (std::move (terminal));
        owner->mailbox_continuation = [self = shared_from_this (), owner, pending,
                                       previous = std::move (owner->mailbox_continuation)] (
                                        serial_turn_completion_t::mailbox_release_t finish,
                                        std::unique_lock<std::mutex> claim) mutable {
            owner->mailbox_continuation = std::move (previous);
            if (claim.owns_lock ())
                claim.unlock ();
            detail::observe_task_terminal (*pending, [self, pending, finish = std::move (finish)] (
                                                       const result_t<void> &) mutable {
                self->release_mailbox (std::move (finish));
            });
        };
    }

    void release_mailbox (serial_turn_completion_t::mailbox_release_t finish)
    {
        _queue.notify_control (
          "mailbox-terminal", [self = shared_from_this (), finish = std::move (finish)] () mutable {
              std::unique_lock claim (self->_queue._mutex, std::defer_lock);
              if (!self->_queue.owns_shared_gate ())
                  claim.lock ();
              serial_turn_completion_t::mailbox_continuation_t continuation;
              auto owner = self->chain ();
              continuation = std::exchange (owner->mailbox_continuation, {});
              if (continuation)
                  continuation (std::move (finish), std::move (claim));
              else if (finish)
                  finish (std::move (claim));
          });
    }

  private:
    std::shared_ptr<serial_turn_chain_t> chain (bool create = true)
    {
        std::lock_guard lock (_mutex);
        return chain_locked (create);
    }

    std::shared_ptr<serial_turn_chain_t> chain_locked (bool create)
    {
        return std::visit (
          [this, create] (auto &origin) -> std::shared_ptr<serial_turn_chain_t> {
              using origin_t = std::decay_t<decltype (origin)>;
              if constexpr (std::is_same_v<origin_t, serial_execution_queue_t::handler_resume_t>) {
                  return origin.handler->chain (create);
              } else {
                  if (!origin.handler && create) {
                      const auto peer = _handler.lock ();
                      auto &owner =
                        peer && peer->_queue.shared_spot_gate () ? peer->_queue : _queue;
                      if constexpr (std::is_same_v<origin_t,
                                                   serial_execution_queue_t::borrowed_callback_t>)
                          origin.handler =
                            std::make_shared<serial_turn_chain_t> (origin.fifo->queue);
                      else
                          origin.handler = std::make_shared<serial_turn_chain_t> (owner);
                      if (_phase == phase_t::finished)
                          origin.handler->finish ();
                  }
                  return origin.handler;
              }
          },
          _origin);
    }

    bool finish_segment (std::function<void ()> &&completion)
    {
        serial_execution_queue_t::async_completion_t complete;
        {
            std::lock_guard lock (_mutex);
            if (_phase == phase_t::released || _phase == phase_t::finished)
                return false;
            _phase = phase_t::released;
            complete = std::move (_complete);
        }
        if (!complete)
            return false;
        complete (std::move (completion));
        return true;
    }

    void begin_observation ()
    {
        if (is_resume () || _previous)
            return;
        _started = std::chrono::steady_clock::now ();
        if (!_queue.owns_shared_gate ())
            return;
        _previous = &_queue._running;
        auto *next = _previous->load (std::memory_order_relaxed);
        _next.store (next, std::memory_order_relaxed);
        if (next)
            next->_previous = &_next;
        _previous->store (this, std::memory_order_release);
    }

    void end_observation ()
    {
        if (!_previous)
            return;
        // The execution gate is the sole writer. A reader already holding
        // this pointer must acquire its strong reference before we return.
        auto *next = _next.load (std::memory_order_relaxed);
        if (next)
            next->_previous = _previous;
        _previous->store (next);
        _previous = nullptr;
        if (_queue._sampling.load ()) {
            std::lock_guard lock (_queue._mutex);
        }
    }

    void finish_handler_owned (std::function<void ()> completion, bool succeeded)
    {
        {
            std::lock_guard lock (_mutex);
            if (_phase == phase_t::finished)
                return;
        }
        std::exception_ptr error;
        try {
            if (completion)
                completion ();
        }
        catch (...) {
            succeeded = false;
            error = std::current_exception ();
        }
        auto owner = chain (false);
        if (owner)
            settle_owned (*owner, succeeded);
        {
            std::lock_guard lock (_mutex);
            _phase = phase_t::finished;
            // An observer outside the turn can create the chain while the handler ends.
            if (!owner)
                owner = chain_locked (false);
        }
        end_observation ();
        if (owner)
            owner->finish ();
        // A barrier retains its executing turn while pending. Its origin
        // relinquishes the reverse reference at the same terminal boundary.
        if (auto *barrier = std::get_if<serial_execution_queue_t::barrier_origin_t> (&_origin))
            barrier->barrier.reset ();
        if (auto retained_fifo = fifo (false))
            _queue.release_lifecycle_hold (std::move (retained_fifo));
        std::shared_ptr<serial_turn_handle_impl_t> current;
        {
            std::unique_lock lock (_queue._mutex, std::defer_lock);
            if (!_queue.owns_shared_gate ())
                lock.lock ();
            const auto active = _queue.current_turn_locked ();
            if (active && active->turn->handler ().get () == this)
                current = active->turn;
            if (_queue._suspended_lifecycle
                && _queue._suspended_lifecycle->turn->handler ().get () == this)
                current = _queue._suspended_lifecycle->turn;
            std::erase_if (_queue._handler_turns, [this, active] (const auto &entry) {
                return &entry != active && entry.turn->handler ().get () == this;
            });
        }
        if (current)
            (void) current->finish_segment ([] {});
        if (error)
            std::rethrow_exception (error);
    }

    /* Handler terminal: settle the deferred work, then give up the lifecycle
     * lane position a Yield kept. */
    void end_chain (bool succeeded) noexcept
    {
        _queue.notify_control ("handler-terminal", [self = handler (), succeeded] {
            self->end_chain_owned (succeeded);
        });
    }

    void end_chain_owned (bool succeeded) noexcept { finish_handler_owned ({}, succeeded); }

    void settle_owned (serial_turn_chain_t &owner, bool succeeded) noexcept
    {
        auto entries = owner.take ();
        if (entries.empty ())
            return;
        const bool open = !_queue.closed ();
        for (auto &entry : entries) {
            if (open && (succeeded || entry.runs_after_failure)) {
                auto work =
                  std::make_shared<std::function<task_t<void> ()>> (std::move (entry.activate));
                auto activated = entry.barrier->activate_async (
                  [work] (detail::deferred_barrier_t::async_completion_t complete) {
                      start_owned_task<void> (work, std::move (complete));
                  });
                if (!activated) {
                    entry.barrier->cancel ();
                    if (entry.cancel)
                        entry.cancel ();
                }
            } else {
                entry.barrier->cancel ();
                if (entry.cancel)
                    entry.cancel ();
            }
        }
    }

    std::weak_ptr<serial_turn_handle_impl_t> _handler;
    serial_execution_queue_t &_queue;
    // Completion can outlive removal from the Actor executor snapshot.
    std::shared_ptr<serial_execution_queue_t> _queue_owner;
    std::string _name;
    std::chrono::steady_clock::time_point _started{};
    std::atomic<serial_turn_handle_impl_t *> _next{nullptr};
    std::atomic<serial_turn_handle_impl_t *> *_previous = nullptr;
    serial_work_lane_t _lane = serial_work_lane_t::application;
    mutable std::stop_source _wait_stop{std::nostopstate};
    mutable std::mutex _mutex;
    serial_execution_queue_t::item_origin_t _origin;
    bool _holds_application_while_waiting = false;
    serial_execution_queue_t::async_completion_t _complete;
    enum class phase_t : unsigned char
    {
        open,
        yield_admitted,
        released,
        finished
    };
    phase_t _phase = phase_t::open;
};

void serial_execution_queue_t::begin_lifecycle_callback ()
{
    assert (is_current_lifecycle_turn ());
    auto turn =
      std::static_pointer_cast<serial_turn_handle_impl_t> (detail::capture_current_serial_turn ());
    turn->set_holds_application_while_waiting (true);
}

bool serial_execution_queue_t::is_current_lifecycle_turn () const noexcept
{
    const auto turn =
      std::dynamic_pointer_cast<serial_turn_handle_impl_t> (detail::capture_current_serial_turn ());
    return turn && turn->belongs_to (this) && turn->is_lifecycle ();
}

serial_execution_queue_t::serial_execution_queue_t (offload_executor_t &executor,
                                                    serial_execution_queue_options_t options,
                                                    error_handler_t error_handler,
                                                    serial_lane_policy_t policy) :
    _executor (executor),
    _options (options),
    _lane_policy (std::move (policy)),
    _error_handler (std::move (error_handler))
{
    if (_options.lifecycle_burst_limit == 0
        || _options.owner_time_budget < std::chrono::milliseconds::zero ()) {
        throw std::invalid_argument ("serial execution queue limits are invalid");
    }
    if (_lane_policy.owns_spot_gate ())
        _publication_cursor = _publication_tail = new publication_node_t ();
}

serial_execution_queue_t::serial_execution_queue_t (std::shared_ptr<offload_executor_t> executor,
                                                    serial_execution_queue_options_t options,
                                                    error_handler_t error_handler,
                                                    serial_lane_policy_t policy) :
    serial_execution_queue_t (*executor, options, std::move (error_handler), std::move (policy))
{
    _executor_owner = std::move (executor);
}

serial_execution_queue_t::~serial_execution_queue_t ()
{
    close ();
    drain ();
    while (_publication_cursor) {
        auto *next = _publication_cursor->next.load (std::memory_order_acquire);
        delete _publication_cursor;
        _publication_cursor = next;
    }
}

bool serial_execution_queue_t::owns_shared_gate () const noexcept
{
    return _lane_policy.owns_spot_gate () || shared_spot_gate ();
}

serial_execution_queue_t *serial_execution_queue_t::shared_spot_gate () const noexcept
{
    return _spot_gate && _spot_gate->_lane_policy.allows_turn_yield () ? _spot_gate.get ()
                                                                       : nullptr;
}

void serial_execution_queue_t::set_application_start_policy (application_start_policy_t policy)
{
    notify_control ("application-start-policy", [this, policy = std::move (policy)] () mutable {
        std::unique_lock lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        _application_start_policy = std::move (policy);
        (void) schedule_drain_locked ({});
    });
}

void serial_execution_queue_t::set_execution_policy (std::function<bool ()> policy)
{
    set_execution_policy (
      policy ? execution_admission_t{[policy = std::move (policy)] (const auto &) {
          return policy () ? execution_status_t::allowed : execution_status_t::stopped;
      }}
             : execution_admission_t{});
}

void serial_execution_queue_t::set_execution_policy (execution_admission_t policy)
{
    {
        std::lock_guard lock (_mutex);
        if (_closed.load (std::memory_order_acquire) == execution_status_t::ownership_lost)
            return;
        // A discarded object stays discarded when its queue moves to another owner.
        const auto *current = _execution_policy.load (std::memory_order_acquire);
        if (current && current->admit (*this) == execution_status_t::ownership_lost)
            return;
        install_execution_policy_locked (std::move (policy));
    }
    notify_control ("execution-policy", [this] {
        std::unique_lock lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        (void) schedule_drain_locked ({});
    });
}

void serial_execution_queue_t::install_execution_policy_locked (execution_admission_t policy)
{
    auto entry = policy ? std::make_shared<execution_policy_t> (std::move (policy)) : nullptr;
    if (entry)
        _execution_policies.push_back (entry);
    _execution_policy.store (entry.get (), std::memory_order_release);
}

bool serial_execution_queue_t::fence_execution ()
{
    {
        std::lock_guard lock (_mutex);
        if (execution_status () != execution_status_t::allowed)
            return false;
        auto expected = execution_status_t::allowed;
        if (!_closed.compare_exchange_strong (expected, execution_status_t::ownership_lost,
                                              std::memory_order_acq_rel))
            return false;
        install_execution_policy_locked (
          [] (const auto &queue) { return queue._closed.load (std::memory_order_acquire); });
    }
    notify_control ("execution-fenced", [this] {
        std::unique_lock lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        (void) schedule_drain_locked ({});
    });
    return true;
}

void serial_execution_queue_t::execution_operation_changed ()
{
    if (execution_status () == execution_status_t::ownership_lost) {
        cancel_pending (execution_status_t::ownership_lost);
        return;
    }
    notify_control ("location-recovery", [this] {
        std::unique_lock lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        (void) schedule_drain_locked ({});
    });
}

serial_execution_queue_t::ready_confirmation_t serial_execution_queue_t::ready_confirmation () const
{
    auto *entry = _execution_policy.load (std::memory_order_acquire);
    if (!entry)
        return {};
    auto policy = entry->shared_from_this ();
    std::lock_guard lock (policy->ready_mutex);
    return [policy = std::move (policy),
            incarnation = entry->incarnation] (std::chrono::steady_clock::time_point at) {
        std::lock_guard lock (policy->ready_mutex);
        if (policy->incarnation != incarnation)
            return;
        if (policy->ready_at.load (std::memory_order_acquire) == execution_policy_t::unready)
            policy->ready_at.store (at.time_since_epoch ().count (), std::memory_order_release);
    };
}

void serial_execution_queue_t::confirm_execution_ready (std::chrono::steady_clock::time_point at)
{
    if (auto confirm = ready_confirmation ())
        confirm (at);
}

void serial_execution_queue_t::invalidate_execution_ready ()
{
    auto *policy = _execution_policy.load (std::memory_order_acquire);
    if (!policy || policy->admit (*this) != execution_status_t::allowed)
        return;
    // A late confirmation cannot publish Ready into a later incarnation. The
    // writer mutex orders invalidation with confirmation without turn-path RMWs.
    std::lock_guard lock (policy->ready_mutex);
    policy->incarnation = std::make_shared<const unsigned char> (0);
    policy->ready_at.store (execution_policy_t::unready, std::memory_order_release);
}

std::optional<std::chrono::steady_clock::time_point>
serial_execution_queue_t::execution_ready_at () const
{
    const auto *policy = _execution_policy.load (std::memory_order_acquire);
    if (!policy)
        return std::nullopt;
    const auto at = std::chrono::steady_clock::time_point{
      std::chrono::steady_clock::duration{policy->ready_at.load (std::memory_order_acquire)}};
    return at == std::chrono::steady_clock::time_point::min () ? std::nullopt
                                                               : std::make_optional (at);
}

void serial_execution_queue_t::observe_reopening (
  std::chrono::steady_clock::time_point at) const noexcept
{
    const auto value = at.time_since_epoch ().count ();
    auto previous = _last_opened_at.load (std::memory_order_relaxed);
    while (previous < value
           && !_last_opened_at.compare_exchange_weak (previous, value, std::memory_order_relaxed)) {
    }
}

bool serial_execution_queue_t::expired_at_reopening (
  std::chrono::steady_clock::time_point deadline) const noexcept
{
    return _last_opened_at.load (std::memory_order_relaxed) >= deadline.time_since_epoch ().count ()
           || (_spot_gate && _spot_gate->expired_at_reopening (deadline));
}

serial_execution_queue_t::execution_status_t serial_execution_queue_t::execution_status () const
{
    const auto terminal = _closed.load (std::memory_order_acquire);
    if (terminal != execution_status_t::allowed)
        return terminal;
    const auto *policy = _execution_policy.load (std::memory_order_acquire);
    const auto local = policy ? policy->admit (*this) : execution_status_t::allowed;
    if (local == execution_status_t::ownership_lost)
        return local;
    if (_spot_gate) {
        const auto parent = _spot_gate->execution_status ();
        if (parent != execution_status_t::allowed)
            return parent;
    }
    return local;
}

bool serial_execution_queue_t::execution_paused () const
{
    return _closed.load (std::memory_order_acquire) == execution_status_t::allowed
           && (!_spot_gate
               || _spot_gate->_closed.load (std::memory_order_acquire)
                    == execution_status_t::allowed)
           && execution_status () == execution_status_t::stopped;
}

bool serial_execution_queue_t::execution_allowed () const
{
    const auto *policy = _execution_policy.load (std::memory_order_acquire);
    return !policy || policy->admit (*this) == execution_status_t::allowed;
}

void serial_execution_queue_t::attach_spot_gate (std::shared_ptr<serial_execution_queue_t> gate)
{
    if (!gate)
        throw std::invalid_argument ("Actor mailbox requires its Spot owner");
    std::lock_guard lock (_mutex);
    if (_publication_cursor || _active != 0 || has_queued_locked ())
        throw std::logic_error ("Actor mailbox must be attached before admission");
    if (gate->_lane_policy.allows_turn_yield ())
        _publication_cursor = _publication_tail = new publication_node_t ();
    {
        std::lock_guard parent_lock (gate->_mutex);
        std::erase_if (gate->_execution_children,
                       [] (const auto &child) { return child.expired (); });
        gate->_execution_children.push_back (weak_from_this ());
    }
    _spot_gate = std::move (gate);
}

template <typename Callback>
void serial_execution_queue_t::settle_application_owned (const std::string &name,
                                                         std::exception_ptr &primary,
                                                         Callback callback) noexcept
{
    try {
        callback ();
    }
    catch (...) {
        if (primary)
            report_deferred_error (name, std::current_exception ());
        else
            primary = std::current_exception ();
    }
}

std::pair<runtime::handler_entry_t, std::function<void ()>>
serial_execution_queue_t::accept_application_locked (work_item_t &item, bool tail_blocks) noexcept
{
    runtime::handler_entry_t initial;
    if (item.lane != serial_work_lane_t::application || !item.application_record)
        return {};
    if (item.application_record->saved_work () || tail_blocks)
        item.application_record->admission.take_over (&initial);
    return {std::move (initial), std::exchange (item.application_record->transferred, {})};
}

bool serial_execution_queue_t::application_tail_blocks () const noexcept
{
    return _application_tail.load (std::memory_order_acquire) & 1;
}

void serial_execution_queue_t::refresh_application_tail () noexcept
{
    auto word = _application_tail.load (std::memory_order_acquire);
    for (;;) {
        // A shared Actor's producers own the tail until the gate owner imports their records.
        if (shared_spot_gate () && _publication_cursor->next.load (std::memory_order_acquire))
            return;
        const auto found =
          std::find_if (_application.queue.rbegin (), _application.queue.rend (),
                        [] (const auto &item) { return bool (item.application_record); });
        const bool blocks = found != _application.queue.rend ()
                            && (found->application_record->admission.durable ()
                                || !found->application_record->admission.ready ());
        const auto desired = (word & ~std::uint64_t (1)) | std::uint64_t (blocks);
        if (desired == word
            || _application_tail.compare_exchange_weak (word, desired, std::memory_order_acq_rel))
            return;
    }
}

template <typename Mutation>
void serial_execution_queue_t::mutate_fifo_locked (lane_state_t &lane,
                                                   Mutation &&mutation,
                                                   const work_item_t *removed,
                                                   const work_item_t *appended)
{
    const bool bulk = !removed && !appended;
    const bool tail_changed = (bulk && &lane == &_application)
                              || (removed && removed->application_record)
                              || (appended && appended->application_record);
    const bool barriers_changed =
      bulk || (removed && removed->turn->barrier ()) || (appended && appended->turn->barrier ());
    const auto barriers = [this] {
        return std::size_t (
          std::count_if (_lifecycle.queue.begin (), _lifecycle.queue.end (),
                         [] (const work_item_t &item) { return bool (item.turn->barrier ()); }));
    };
    try {
        std::forward<Mutation> (mutation) ();
    }
    catch (...) {
        // A bulk admission callback may throw after changing the FIFO. Restore
        // its derived indexes before the existing error boundary observes it.
        refresh_application_tail ();
        _application_barriers = barriers ();
        throw;
    }
    if (tail_changed)
        refresh_application_tail ();
    if (barriers_changed)
        _application_barriers = barriers ();
#ifndef NDEBUG
    assert (_application_barriers == barriers ());
#endif
}

std::shared_ptr<application_job_queue_t>
serial_execution_queue_t::prepare_application_head_owned (runtime::handler_entry_t *detached)
{
    const auto [next, ready] = next_application_locked ();
    if (!ready)
        return {};
    // Actor tickets advertise pending payload without a permit. Only the
    // shared gate's idle head selection prepares their payload.
    if (next->actor_mailbox)
        return next->actor_mailbox->prepare_application_head_owned (detached);
    const auto record = next->application_record;
    if (!record || record->admission.ready ())
        return {};
    runtime::handler_entry_t local_initial;
    if (!record->admission.durable ()) {
        // Taking over a waiting head raises the tail decision producers read.
        {
            std::unique_lock producer (_mutex, std::defer_lock);
            if (shared_spot_gate ())
                producer.lock ();
            record->admission.take_over (detached ? detached : &local_initial);
            refresh_application_tail ();
        }
        if (local_initial)
            local_initial ();
        if (record->admission.ready ())
            return {};
    }
    if (record->admission.reacquire (record->payload_bytes ()))
        return record->admission.jobs;
    // The caller can hold the FIFO lock, so the cancellation takes its own owner turn.
    (void) _executor.try_submit_internal ([self = shared_from_this ()] {
        self->notify_control ("application-permit", [self] { self->cancel_pending_owned (); });
    });
    return {};
}

task_t<void>
serial_execution_queue_t::dispatch_application_ready (std::function<task_t<void> ()> ready)
{
    return control_async<void> ([ready = std::move (ready)] {
        auto context = detail::capture_ambient_context ();
        context.wait_owner = {};
        detail::serial_turn_scope_t turn (nullptr);
        const auto ambient = detail::enter_ambient_context (context, false);
        return ready ();
    });
}

task_t<bool> serial_execution_queue_t::accept_application_ready (
  std::function<std::optional<serial_prefix_work_t> ()> take)
{
    return control_async<bool> ([this, take = std::move (take)] {
        if (owns_shared_gate ())
            import_publications ();
        std::unique_lock lock (_mutex, std::defer_lock);
        const auto claim_allowed = [this] {
            constexpr auto allowed = execution_status_t::allowed;
            return _closed.load (std::memory_order_acquire) == allowed
                   && (!_spot_gate
                       || _spot_gate->_closed.load (std::memory_order_acquire) == allowed);
        };
        while (claim_allowed ()) {
            auto item = take ();
            if (!item)
                return true;
            lock.lock ();
            const bool accepted =
              claim_allowed ()
              && enqueue_locked (lock, std::move (item->name), std::move (item->work),
                                 std::move (item->options), 0, item->cancel);
            if (lock.owns_lock ())
                lock.unlock ();
            if (!accepted) {
                if (item->cancel)
                    item->cancel ();
                return false;
            }
            // Actor payload and native settlement already committed in admission.
            // Spot payload retains its existing publication import boundary.
            if (_lane_policy.owns_spot_gate ())
                import_publications ();
        }
        return false;
    });
}

task_t<bool> serial_execution_queue_t::adopt_application_prefix (
  std::function<std::vector<serial_prefix_work_t> ()> take)
{
    return control_async<bool> ([this, take = std::move (take)] () mutable {
        if (owns_shared_gate ())
            import_publications ();
        std::unique_lock lock (_mutex, std::defer_lock);
        if (_closed.load (std::memory_order_acquire) != execution_status_t::allowed)
            return false;
        auto prefix = take ();
        if (prefix.empty ())
            return true;
        std::optional<std::deque<work_item_t>> suffix;
        std::vector<work_item_t> prepared;
        struct release_t
        {
            std::shared_ptr<serial_turn_handle_impl_t> turn;
            std::shared_ptr<serial_application_record_t> record;
            runtime::handler_entry_t initial;
            std::function<void ()> transfer;
            std::function<void ()> owner;
        };
        std::vector<release_t> releases;
        std::exception_ptr primary;
        std::size_t queued = 0;
        std::size_t lifecycle_start = 0;
        bool adopted = false;
        try {
            prepared.reserve (prefix.size ());
            for (auto &work : prefix) {
                auto &item = prepared.emplace_back ();
                item.name = std::move (work.name);
                item.work = std::move (work.work);
                item.cancel = std::exchange (work.cancel, {});
                item.lane = work.options.lane;
                item.byte_cost = normalized_byte_cost (work.options);
                item.retained_message = std::move (work.options.retained_message);
                item.application_record = std::move (work.options.application_record);
                item.turn = create_turn (item.name, item.lane, {},
                                         work.options.holds_application_while_waiting);
                bind_completion (item, std::exchange (work.options.completion, {}));
            }
            if (shared_spot_gate ()) {
                // The suffix takes over every accepted record: no publication may stay
                // behind the boundary while producers decide against the old tail.
                for (;;) {
                    lock.lock ();
                    if (!_publication_cursor->next.load (std::memory_order_acquire))
                        break;
                    lock.unlock ();
                    import_publications ();
                }
            } else if (!owns_shared_gate ()) {
                lock.lock ();
            }
            if ((_closed.load (std::memory_order_acquire) == execution_status_t::allowed)) {
                releases.reserve (_application.queue.size () + prefix.size ());
                lifecycle_start = _lifecycle.queue.size ();
                suffix.emplace ();
                mutate_fifo_locked (_application, [&] {
                    _application.queue.swap (*suffix);
                    for (auto &item : prepared) {
                        auto &lane = lane_locked (item.lane);
                        const auto bytes = item.byte_cost;
                        lane.queue.push_back (std::move (item));
                        ++lane.messages;
                        lane.bytes += bytes;
                        ++queued;
                    }
                    const auto application_prefix_size = _application.queue.size ();
                    // Allocate every suffix slot before moving any accepted work.
                    _application.queue.resize (application_prefix_size + suffix->size ());
                    const auto adopt = [&] (work_item_t &item) -> release_t & {
                        auto &release = releases.emplace_back ();
                        release.turn = item.turn;
                        if (item.application_record) {
                            item.application_record->admission.take_over (&release.initial);
                            release.transfer =
                              std::exchange (item.application_record->transferred, {});
                            if (release.transfer) {
                                release.record = item.application_record;
                                release.record->transfer.begin ();
                            }
                        }
                        return release;
                    };
                    for (auto &item : *suffix)
                        if (item.application_record)
                            adopt (item);
                    std::size_t application_index = 0, lifecycle_index = lifecycle_start;
                    for (auto &work : prefix) {
                        auto &item = work.options.lane == serial_work_lane_t::application
                                       ? _application.queue[application_index++]
                                       : _lifecycle.queue[lifecycle_index++];
                        adopt (item).owner = std::move (work.options.transfer_owner_reservation);
                    }
                    static_assert (std::is_nothrow_move_assignable_v<work_item_t>);
                    for (std::size_t index = 0; index != suffix->size (); ++index)
                        _application.queue[application_prefix_size + index] =
                          std::move ((*suffix)[index]);
                    suffix.reset ();
                });
                adopted = true;
            }
        }
        catch (...) {
            primary = std::current_exception ();
            if (suffix) {
                mutate_fifo_locked (_application, [&] {
                    _application.queue.swap (*suffix);
                    std::size_t application_index = 0, lifecycle_index = lifecycle_start;
                    for (std::size_t index = 0; index != queued; ++index) {
                        auto &lane = lane_locked (prefix[index].options.lane);
                        prepared[index] =
                          prefix[index].options.lane == serial_work_lane_t::application
                            ? std::move ((*suffix)[application_index++])
                            : std::move (_lifecycle.queue[lifecycle_index++]);
                        retire_work_locked (lane, 1, prepared[index].byte_cost);
                    }
                    _lifecycle.queue.erase (_lifecycle.queue.begin () + lifecycle_start,
                                            _lifecycle.queue.end ());
                });
            }
        }
        if (lock.owns_lock ())
            lock.unlock ();
        suffix.reset ();
        for (auto &release : releases) {
            const auto &name = release.turn->_name;
            if (release.initial)
                settle_application_owned (name, primary, std::move (release.initial));
            release.turn->settle_transfer (release.record, std::move (release.transfer), primary);
            if (release.owner)
                settle_application_owned (name, primary, std::move (release.owner));
        }
        if (!adopted) {
            const auto reject = [this, &primary] (work_item_t &item) {
                const auto failure = [&primary] {
                    return primary ? detail::result_access_t::failure<void> (primary)
                                   : result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                              "serial execution queue is closed");
                };
                if (item.completion) {
                    settle_application_owned (item.name, primary,
                                              [complete = std::exchange (item.completion, {}),
                                               &failure] { complete (failure ()); });
                    return;
                }
                settle_application_owned (item.name, primary, [&item] {
                    if (item.application_record)
                        item.application_record->admission.discard ();
                });
                if (item.cancel)
                    settle_application_owned (
                      item.name, primary,
                      [cancel = std::exchange (item.cancel, {})] { cancel (); });
                else if (item.application_record)
                    settle_application_owned (
                      item.name, primary,
                      [retire = std::exchange (item.application_record->retire_invocation, {}),
                       &failure] {
                          if (retire)
                              retire (failure ());
                      });
            };
            for (auto &item : prepared)
                reject (item);
            for (auto &work : prefix) {
                work_item_t item;
                item.name = std::move (work.name);
                item.work = std::move (work.work);
                item.cancel = std::move (work.cancel);
                item.application_record = std::move (work.options.application_record);
                reject (item);
                settle_application_owned (
                  item.name, primary,
                  [complete = std::exchange (work.options.completion, {}), &primary] {
                      if (complete)
                          complete (primary ? detail::result_access_t::failure<void> (primary)
                                            : result_t<void>::failure (
                                                framework_error_kind_t::shutting_down,
                                                "serial execution queue is closed"));
                  });
            }
            if (primary)
                std::rethrow_exception (primary);
            return false;
        }
        const auto &name = releases.back ().turn->_name;
        bool scheduled = true;
        settle_application_owned (name, primary, [this, &lock, &scheduled] {
            if (shared_spot_gate ()) {
                (void) submit_control (
                  [actor = shared_from_this ()] {
                      actor->_spot_gate->disconnect_actor_head (actor);
                      actor->_spot_gate->connect_actor_head (actor);
                  },
                  nullptr, {});
            } else {
                if (!owns_shared_gate ())
                    lock.lock ();
                scheduled = schedule_drain_locked ({});
                if (lock.owns_lock ())
                    lock.unlock ();
                if (!scheduled)
                    cancel_pending_owned ();
            }
        });
        if (primary)
            std::rethrow_exception (primary);
        return scheduled;
    });
}

task_t<std::vector<std::shared_ptr<serial_application_record_t>>>
serial_execution_queue_t::take_application_suffix (
  std::function<void ()> seal,
  producer_cut_t producer_cut,
  std::shared_ptr<stateful::relocation_seal_binding_t> binding)
{
    return control_async<std::vector<std::shared_ptr<serial_application_record_t>>> (
      [this, seal = std::move (seal), producer_cut = std::move (producer_cut),
       binding = std::move (binding)] {
          // Controls of imported publications run here, outside any producer boundary.
          if (owns_shared_gate ())
              import_publications ();
          std::vector<std::shared_ptr<serial_application_record_t>> suffix;
          const auto take = [&] {
              if (shared_spot_gate () && seal)
                  seal ();
              std::unique_lock lock (_mutex, std::defer_lock);
              if (!owns_shared_gate () || shared_spot_gate () || producer_cut)
                  lock.lock ();
              if (binding)
                  _relocation_seal = binding;
              if (!shared_spot_gate () && seal)
                  seal ();
              suffix.reserve (_application.queue.size ());
              mutate_fifo_locked (_application, [&] {
                  for (auto it = _application.queue.begin (); it != _application.queue.end ();) {
                      if (!it->application_record) {
                          ++it;
                          continue;
                      }
                      suffix.push_back (std::move (it->application_record));
                      retire_work_locked (_application, 1, it->byte_cost);
                      it = _application.queue.erase (it);
                  }
              });
              if (!shared_spot_gate () && (!producer_cut || !owns_shared_gate ()))
                  return;
              // Published before the cut but not imported: the node keeps its control and
              // cursor; only its record leaves, so a later import finds nothing to queue.
              for (auto *node = _publication_cursor->next.load (std::memory_order_acquire); node;
                   node = node->next.load (std::memory_order_acquire)) {
                  auto &item = node->item;
                  if (!item || item->lane != serial_work_lane_t::application
                      || !item->application_record)
                      continue;
                  suffix.push_back (std::move (item->application_record));
                  retire_work_locked (_application, 1, item->byte_cost);
                  item.reset ();
              }
              // Every accepted record left, published or imported: no tail remains.
              if (shared_spot_gate ())
                  _application_tail.fetch_and (~std::uint64_t (1), std::memory_order_acq_rel);
          };
          if (producer_cut) {
              if (!producer_cut (take))
                  return suffix;
          } else {
              take ();
          }
          // Ownership changes and callbacks follow the producer boundary.
          for (auto &record : suffix) {
              record->transfer.detach ();
              record->take_over ();
              auto &owned =
                std::get<serial_application_admission_t::durable_t> (record->admission.reservation);
              owned.supply.emplace<serial_application_admission_t::initial_t> ();
              if (auto retire = std::exchange (record->retire_invocation, {}))
                  retire (result_t<void>::success ());
          }
          if (shared_spot_gate ())
              (void) submit_control (
                [actor = shared_from_this ()] { actor->_spot_gate->disconnect_actor_head (actor); },
                nullptr, {});
          return suffix;
      });
}

task_t<std::shared_ptr<stateful::relocation_seal_binding_t>>
serial_execution_queue_t::admit_native_application (std::function<void (bool)> publish)
{
    using seal_t = std::shared_ptr<stateful::relocation_seal_binding_t>;
    // The admission itself, run by the gate's current owner.
    const auto admit = [this] (const std::function<void (bool)> &publish) -> seal_t {
        std::unique_lock lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        if (_relocation_seal && !_relocation_seal->bound.load (std::memory_order_acquire))
            return _relocation_seal;
        const bool sealed = bool (_relocation_seal);
        if (lock.owns_lock ()) {
            (void) schedule_drain_locked ({});
            lock.unlock ();
        }
        if (publish)
            publish (sealed);
        return {};
    };
    // A caller that wins the gate's own idle transition owns the gate for this one
    // admission (execution gate §2: one owner at a time). Publications of other
    // producers stay with the gate executor (execution gate §13): with any pending,
    // or when the gate is not idle, the admission is posted as before.
    if (_lane_policy.owns_spot_gate () && current_shared_gate == nullptr) {
        std::unique_lock producer (_mutex);
        auto idle = gate_state_t::idle;
        if (_gate_state.compare_exchange_strong (idle, gate_state_t::running,
                                                 std::memory_order_acq_rel)) {
            current_shared_gate = this;
            const bool published = _publication_cursor->next.load (std::memory_order_acquire);
            producer.unlock ();
            if (!published) {
                std::optional<result_t<seal_t>> admitted;
                try {
                    admitted.emplace (result_t<seal_t>::success (admit (publish)));
                }
                catch (const framework_exception_t &) {
                    admitted.emplace (
                      detail::result_access_t::failure<seal_t> (std::current_exception ()));
                }
                catch (const std::exception &error) {
                    admitted.emplace (result_t<seal_t>::failure (
                      framework_error_kind_t::internal_failure, error.what ()));
                }
                catch (...) {
                    release_shared_gate ();
                    throw;
                }
                release_shared_gate ();
                return task_t<seal_t> (std::move (*admitted));
            }
            release_shared_gate ();
        }
    }
    return control_async<seal_t> ([this, admit, publish = std::move (publish)] {
        if (owns_shared_gate ())
            import_publications ();
        auto restoring = admit (publish);
        if (owns_shared_gate ())
            import_publications ();
        return restoring;
    });
}

task_t<std::shared_ptr<stateful::relocation_seal_binding_t>>
serial_execution_queue_t::hold_relocation_restore ()
{
    return control_async<std::shared_ptr<stateful::relocation_seal_binding_t>> ([this] {
        std::unique_lock lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        if (!_relocation_seal) {
            _relocation_seal = std::make_shared<stateful::relocation_seal_binding_t> ();
            _relocation_seal->bound.store (true, std::memory_order_release);
        }
        return _relocation_seal;
    });
}

bool serial_execution_queue_t::can_detach_unstarted (const work_item_t &item) const noexcept
{
    // A continuation belongs to its running turn. Actor tickets are settled
    // by the Actor mailbox that owns the actual work.
    return !item.turn->accepted_continuation ()
           && !(_lane_policy.owns_spot_gate () && item.actor_mailbox);
}

std::optional<serial_execution_queue_t::work_item_t>
serial_execution_queue_t::take_relocated_application ()
{
    std::unique_lock producer (_mutex, std::defer_lock);
    if (!owns_shared_gate ())
        producer.lock ();
    auto &fifo = _application.queue;
    const auto next = std::find_if (fifo.begin (), fifo.end (), [this] (const auto &item) {
        return can_detach_unstarted (item);
    });
    if (next != fifo.end ()) {
        std::optional<work_item_t> taken;
        mutate_fifo_locked (
          _application,
          [&] {
              taken.emplace (std::move (*next));
              fifo.erase (next);
          },
          &*next);
        retire_work_locked (_application, 1, taken->byte_cost);
        return taken;
    }
    if (!owns_shared_gate ())
        return std::nullopt;
    // A producer may have passed admission without the gate importing its
    // publication. Take only the item, as at the cut, without growing a FIFO.
    producer.lock ();
    for (auto *node = _publication_cursor->next.load (std::memory_order_acquire); node;
         node = node->next.load (std::memory_order_acquire)) {
        if (!node->item || node->item->lane != serial_work_lane_t::application
            || !can_detach_unstarted (*node->item))
            continue;
        retire_work_locked (_application, 1, node->item->byte_cost);
        return std::exchange (node->item, std::nullopt);
    }
    return std::nullopt;
}

task_t<bool> serial_execution_queue_t::commit_relocation_source (
  std::shared_ptr<stateful::relocation_seal_binding_t> binding)
{
    return control_async<bool> ([this, binding = std::move (binding)] {
        std::vector<std::shared_ptr<serial_execution_queue_t>> members;
        const auto refused = result_t<void>::failure (framework_error_kind_t::not_found,
                                                      "object no longer owns execution");
        {
            std::lock_guard producer (_mutex);
            if (_relocation_seal != binding)
                return false;
            if (_lane_policy.allows_turn_yield ()) {
                members.reserve (_execution_children.size ());
                for (const auto &child : _execution_children)
                    if (auto member = child.lock ())
                        members.push_back (std::move (member));
            }
        }
        // Import the backlog before commit so the publication scan only
        // visits producers that raced this transition. Import can run controls.
        if (owns_shared_gate ())
            import_publications ();
        for (const auto &member : members)
            member->import_publications ();
        {
            std::lock_guard producer (_mutex);
            if (_relocation_seal != binding)
                return false;
            // Keep the native seal for Message Follow. Received messages use
            // their mailbox originals, not the local ownership-lost terminal.
            _relocated.store (true, std::memory_order_release);
        }
        const auto retire = [&refused] (serial_execution_queue_t &queue) {
            while (auto item = queue.take_relocated_application ()) {
                if (!item->completion)
                    continue;
                try {
                    item->completion (refused);
                }
                catch (...) {
                    queue.report_deferred_error (item->name, std::current_exception ());
                }
            }
        };
        retire (*this);
        for (const auto &member : members)
            retire (*member);
        return true;
    });
}

task_t<bool> serial_execution_queue_t::release_relocation_seal (
  std::shared_ptr<stateful::relocation_seal_binding_t> binding)
{
    return control_async<bool> ([this, binding = std::move (binding)] {
        if (owns_shared_gate ())
            import_publications ();
        std::unique_lock lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        if (_relocation_seal != binding)
            return false;
        _relocation_seal.reset ();
        return schedule_drain_locked ({});
    });
}

bool serial_execution_queue_t::try_post (std::string name, std::function<void ()> work)
{
    return try_post (std::move (name), std::move (work), {});
}

bool serial_execution_queue_t::try_post (std::string name,
                                         std::function<void ()> work,
                                         serial_work_options_t options)
{
    if (!work) {
        throw std::invalid_argument ("serial execution queue work is empty");
    }
    return try_post_async (
      std::move (name),
      [work = std::move (work)] (auto complete) mutable {
          try {
              work ();
              complete ([] {});
          }
          catch (...) {
              auto error = std::current_exception ();
              complete ([error] { std::rethrow_exception (error); });
          }
      },
      std::move (options));
}

bool serial_execution_queue_t::try_post_async (std::string name, async_work_t work)
{
    return try_post_async (std::move (name), std::move (work), {});
}

bool serial_execution_queue_t::try_post_async (std::string name,
                                               async_work_t work,
                                               serial_work_options_t options)
{
    if (!work) {
        throw std::invalid_argument ("serial execution queue work is empty");
    }
    const auto transfer_owner_reservation = options.transfer_owner_reservation;
    bool accepted = false;
    {
        std::unique_lock<std::mutex> lock (_mutex);
        if (_closed.load (std::memory_order_acquire) != execution_status_t::allowed) {
            return false;
        }
        accepted = enqueue_locked (lock, std::move (name), std::move (work), std::move (options));
    }
    if (accepted && transfer_owner_reservation) {
        [&] () noexcept { transfer_owner_reservation (); }();
    }
    return accepted;
}

result_t<serial_submission_id_t> serial_execution_queue_t::try_post_cancellable_async (
  std::string name, async_work_t work, std::function<void ()> cancel, serial_work_options_t options)
{
    return try_post_cancellable_async (std::move (name), std::move (work), std::move (cancel),
                                       std::move (options), new_handler_t{});
}

result_t<serial_submission_id_t>
serial_execution_queue_t::try_post_cancellable_async (std::string name,
                                                      async_work_t work,
                                                      std::function<void ()> cancel,
                                                      serial_work_options_t options,
                                                      item_origin_t origin)
{
    if (!work) {
        throw std::invalid_argument ("serial execution queue work is empty");
    }
    if (!cancel) {
        throw std::invalid_argument ("serial execution queue cancellation is empty");
    }

    const auto transfer_owner_reservation = options.transfer_owner_reservation;
    serial_submission_id_t submission_id = 0;
    {
        std::unique_lock<std::mutex> lock (_mutex);
        if (_closed.load (std::memory_order_acquire) != execution_status_t::allowed) {
            return result_t<serial_submission_id_t>::failure (framework_error_kind_t::shutting_down,
                                                              "serial execution queue is closed");
        }
        if (_next_submission_id == 0) {
            return result_t<serial_submission_id_t>::failure (
              framework_error_kind_t::internal_failure,
              "serial execution queue submission identifiers are exhausted");
        }

        submission_id = _next_submission_id;
        if (!enqueue_locked (lock, std::move (name), std::move (work), std::move (options),
                             submission_id, std::move (cancel), std::move (origin))) {
            return result_t<serial_submission_id_t>::failure (
              framework_error_kind_t::shutting_down,
              detail::registered_execution_context_shutting_down_message);
        }
    }
    if (transfer_owner_reservation) {
        [&] () noexcept { transfer_owner_reservation (); }();
    }
    return result_t<serial_submission_id_t>::success (submission_id);
}

task_t<serial_cancel_submission_outcome_t>
serial_execution_queue_t::cancel_submission (serial_submission_id_t submission_id)
{
    auto pending = std::make_shared<task_t<serial_cancel_submission_outcome_t>> (
      control_async<serial_cancel_submission_outcome_t> ([this, submission_id] {
          if (owns_shared_gate ())
              import_publications ();
          return cancel_submission_owned (submission_id);
      }));
    auto completion =
      std::make_shared<task_completion_source_t<serial_cancel_submission_outcome_t>> ();
    auto result = completion->task ();
    detail::observe_task_terminal (
      *pending, [this, retained = weak_from_this ().lock (), pending,
                 completion] (const result_t<serial_cancel_submission_outcome_t> &outcome) {
          if (outcome) {
              completion->complete (outcome);
          } else {
              report_deferred_error ("cancel-submission", outcome.exception ());
              completion->complete (result_t<serial_cancel_submission_outcome_t>::success (
                serial_cancel_submission_outcome_t::already_terminal));
          }
      });
    return result;
}

serial_cancel_submission_outcome_t
serial_execution_queue_t::cancel_submission_owned (serial_submission_id_t submission_id) noexcept
{
    if (submission_id == 0)
        return serial_cancel_submission_outcome_t::already_terminal;
    std::optional<work_item_t> cancelled_item;
    std::function<void ()> active_cancel;
    serial_cancel_submission_outcome_t outcome =
      serial_cancel_submission_outcome_t::already_terminal;
    {
        std::unique_lock<std::mutex> lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        const auto unlink = [&] (lane_state_t &lane) {
            const auto item =
              std::find_if (lane.queue.begin (), lane.queue.end (), [&] (const auto &candidate) {
                  return candidate.submission_id == submission_id;
              });
            if (item == lane.queue.end ())
                return false;
            retire_work_locked (lane, 1, item->byte_cost);
            mutate_fifo_locked (
              lane,
              [&] {
                  cancelled_item.emplace (std::move (*item));
                  lane.queue.erase (item);
              },
              &*item);
            return true;
        };

        if (unlink (_application) || unlink (_lifecycle)) {
            outcome = serial_cancel_submission_outcome_t::queued_cancelled;
            if (!has_queued_locked () && _active == 0 && !_draining && !_drain_scheduled) {
                _empty.notify_all ();
            }
        } else {
            auto found = std::find_if (
              _handler_turns.begin (), _handler_turns.end (),
              [submission_id] (const auto &entry) { return entry.submission_id == submission_id; });
            if (found != _handler_turns.end ()) {
                outcome = serial_cancel_submission_outcome_t::active_cancel_requested;
                if (!found->cancel_requested) {
                    found->cancel_requested = true;
                    active_cancel = std::move (found->cancel);
                }
            }
            if (outcome == serial_cancel_submission_outcome_t::already_terminal
                && _suspended_lifecycle && _suspended_lifecycle->submission_id == submission_id
                && !_suspended_lifecycle->turn->released ()) {
                outcome = serial_cancel_submission_outcome_t::active_cancel_requested;
                if (!_suspended_lifecycle->cancel_requested) {
                    _suspended_lifecycle->cancel_requested = true;
                    active_cancel = std::move (_suspended_lifecycle->cancel);
                }
            }
        }
    }

    if (cancelled_item)
        if (auto complete = std::move (cancelled_item->completion))
            complete (result_t<void>::failure (framework_error_kind_t::shutting_down,
                                               "serial submission was cancelled"));
    if (active_cancel)
        active_cancel ();
    if (shared_spot_gate ())
        (void) submit_control (
          [actor = shared_from_this (), outcome] {
              if (outcome == serial_cancel_submission_outcome_t::queued_cancelled)
                  actor->_spot_gate->disconnect_actor_head (actor);
              actor->_spot_gate->connect_actor_head (actor);
          },
          nullptr, {});
    return outcome;
}

bool serial_execution_queue_t::post_async_wait (std::string name,
                                                async_work_t work,
                                                std::function<bool ()> stop_requested)
{
    return post_async_wait (std::move (name), std::move (work), {}, std::move (stop_requested));
}

bool serial_execution_queue_t::post_async_wait (std::string name,
                                                async_work_t work,
                                                serial_work_options_t options,
                                                std::function<bool ()> stop_requested)
{
    if (!work) {
        throw std::invalid_argument ("serial execution queue work is empty");
    }
    const auto transfer_owner_reservation = options.transfer_owner_reservation;
    bool accepted = false;
    {
        std::unique_lock lock (_mutex);
        if (_closed.load (std::memory_order_acquire) != execution_status_t::allowed
            || (stop_requested && stop_requested ())) {
            return false;
        }
        accepted = enqueue_locked (lock, std::move (name), std::move (work), std::move (options));
    }
    if (accepted && transfer_owner_reservation) {
        [&] () noexcept { transfer_owner_reservation (); }();
    }
    return accepted;
}

bool serial_execution_queue_t::try_post_deferred (std::string name, std::function<void ()> work)
{
    if (!work)
        throw std::invalid_argument ("serial execution queue work is empty");
    return try_post_deferred_task (std::move (name), [work = std::move (work)] () mutable {
        work ();
        return task_t<void> (result_t<void>::success ());
    });
}

bool serial_execution_queue_t::try_post_deferred_task (std::string name,
                                                       std::function<task_t<void> ()> work)
{
    // The caller owns the current turn of this queue; the work keeps its
    // accepted position and runs after that turn ends, whatever its outcome.
    auto *turn =
      dynamic_cast<serial_turn_handle_impl_t *> (detail::capture_current_serial_turn ().get ());
    if (turn == nullptr || !turn->belongs_to (this))
        return false;
    return static_cast<bool> (
      turn->register_deferred (std::move (name), std::move (work), {}, true));
}

task_t<void>
serial_execution_queue_t::run_drained_lifecycle (std::function<task_t<void> ()> callback)
{
    auto turn = std::make_shared<serial_turn_handle_impl_t> (
      *this, "spot-closing", serial_work_lane_t::lifecycle, item_origin_t{}, true);
    turn->set_completion ([] (auto finish) { finish (); });
    auto terminal = std::make_shared<task_completion_source_t<void>> ();
    detail::serial_turn_scope_t scope (turn);
    try {
        auto pending = callback ();
        detail::observe_task_terminal (pending, [turn, terminal, callback = std::move (callback)] (
                                                  const result_t<void> &result) {
            turn->finish_handler ({}, static_cast<bool> (result));
            terminal->complete (result);
        });
    }
    catch (...) {
        turn->finish_handler ({}, false);
        throw;
    }
    return terminal->task ();
}

void serial_execution_queue_t::run_after_turn (const std::shared_ptr<detail::serial_turn_t> &turn,
                                               std::function<void ()> work)
{
    auto terminal = std::static_pointer_cast<serial_turn_handle_impl_t> (turn)->observe_handler ();
    detail::observe_task_terminal (terminal,
                                   [work = std::move (work)] (const result_t<void> &) { work (); });
}

result_t<std::shared_ptr<detail::deferred_barrier_t>>
serial_execution_queue_t::reserve_deferred_barrier_next (
  std::string name,
  std::function<void ()> cancel,
  std::function<void (detail::deferred_barrier_t::async_completion_t)> settle)
{
    auto barrier = std::make_shared<serial_deferred_barrier_t> (
      std::move (cancel), std::move (settle),
      [this, retained = weak_from_this ().lock ()] { schedule_after_settle (); });
    bool accepted;
    {
        std::unique_lock lock (_mutex);
        accepted = (_closed.load (std::memory_order_acquire) == execution_status_t::allowed)
                   && enqueue_locked (
                     lock, std::move (name),
                     [barrier] (auto complete) { barrier->reached (std::move (complete)); },
                     serial_work_options_t{.lane = serial_work_lane_t::lifecycle,
                                           .holds_application_while_waiting = true},
                     0, [barrier] { barrier->cancel (); }, barrier_origin_t{barrier, {}});
    }
    if (!accepted) {
        barrier->cancel ();
        return result_t<std::shared_ptr<detail::deferred_barrier_t>>::failure (
          framework_error_kind_t::shutting_down, "Deferred lifecycle queue is closed");
    }
    return result_t<std::shared_ptr<detail::deferred_barrier_t>>::success (std::move (barrier));
}

bool serial_execution_queue_t::try_post_continuation (
  std::string name,
  async_work_t work,
  const std::shared_ptr<detail::serial_turn_t> &accepted_turn,
  bool holds_application_while_waiting)
{
    const auto turn = std::dynamic_pointer_cast<serial_turn_handle_impl_t> (accepted_turn);
    assert (turn);
    // The accepted operation retains its source FIFO while its callback uses
    // the execution owner selected by the current Spot membership.
    std::unique_lock<std::mutex> lock (_mutex);
    return enqueue_locked (
      lock, std::move (name), std::move (work),
      serial_work_options_t{.lane = turn->lane (),
                            .holds_application_while_waiting = holds_application_while_waiting},
      0, {}, borrowed_callback_t{turn->fifo (), {}});
}

void serial_execution_queue_t::post_resume (
  std::string name,
  std::function<void ()> continuation,
  const std::shared_ptr<serial_turn_handle_impl_t> &handler,
  bool holds_application_while_waiting)
{
    struct pending_resume_t
    {
        explicit pending_resume_t (std::function<void ()> continuation) :
            work (std::move (continuation))
        {
        }

        std::atomic_bool started{false};
        std::function<void ()> work;
    };

    auto resume = [pending = std::make_shared<pending_resume_t> (std::move (continuation))] {
        if (pending->started.exchange (true, std::memory_order_relaxed))
            return;
        auto work = std::exchange (pending->work, {});
        work ();
    };
    {
        std::unique_lock lock (_mutex);
        if (enqueue_locked (lock, std::move (name), {},
                            serial_work_options_t{.lane = handler->lane (),
                                                  .holds_application_while_waiting =
                                                    holds_application_while_waiting},
                            0, {}, handler_resume_t{handler, {}}, resume))
            return;
    }
    handler_coroutine_executor ().post_native_continuation ([resume = std::move (resume), handler] {
        (void) handler; // Keep the registered turn alive through terminal delivery.
        offload_executor_t::run_application_turn (
          [&] { invoke_serial_resume (resume, framework_error_kind_t::shutting_down); });
    });
}

void serial_execution_queue_t::hold_lifecycle (std::shared_ptr<serial_turn_chain_t> chain)
{
    notify_control ("hold-lifecycle", [this, chain = std::move (chain)] () mutable {
        hold_lifecycle_owned (std::move (chain));
    });
}

void serial_execution_queue_t::hold_lifecycle_owned (std::shared_ptr<serial_turn_chain_t> chain)
{
    std::unique_lock lock (_mutex, std::defer_lock);
    if (!owns_shared_gate ())
        lock.lock ();
    _lifecycle_hold = std::move (chain);
    if (shared_spot_gate ())
        _spot_gate->connect_actor_head (shared_from_this ());
}

void serial_execution_queue_t::release_lifecycle_hold (std::shared_ptr<serial_turn_chain_t> chain)
{
    notify_control ("release-lifecycle", [this, chain = std::move (chain)] {
        release_lifecycle_hold_owned (chain.get ());
    });
}

void serial_execution_queue_t::release_lifecycle_hold_owned (const serial_turn_chain_t *chain)
{
    std::unique_lock lock (_mutex, std::defer_lock);
    if (!owns_shared_gate ())
        lock.lock ();
    if (_lifecycle_hold.get () != chain)
        return;
    _lifecycle_hold.reset ();
    (void) schedule_drain_locked ({});
}

void serial_execution_queue_t::schedule_after_settle ()
{
    notify_control ("settle", [this] { schedule_after_settle_owned (); });
}

void serial_execution_queue_t::schedule_after_settle_owned ()
{
    std::unique_lock lock (_mutex, std::defer_lock);
    if (!owns_shared_gate ())
        lock.lock ();
    (void) schedule_drain_locked ({});
}

result_t<std::shared_ptr<detail::deferred_barrier_t>>
serial_execution_queue_t::reserve_barrier_next (
  std::string name,
  bool holds_application_while_waiting,
  std::function<task_t<std::vector<std::shared_ptr<serial_execution_queue_t>>> ()> participants)
{
    auto barrier = std::make_shared<serial_deferred_barrier_t> ();
    serial_work_options_t options{serial_work_lane_t::lifecycle};
    options.holds_application_while_waiting = holds_application_while_waiting && !participants;
    async_work_t work = [barrier, holds_application_while_waiting,
                         participants = std::move (participants)] (auto complete) mutable {
        if (!participants) {
            barrier->reached (std::move (complete));
            return;
        }
        if (!barrier->prepare_participants (std::move (complete)))
            return;
        const auto turn = detail::capture_current_serial_turn ();
        barrier->acquire (
          std::move (participants),
          [barrier, turn, holds_application_while_waiting] (const result_t<void> &result) {
              const auto current = detail::capture_current_serial_turn ();
              if (current != turn || !turn || turn->released ()) {
                  barrier->cancel ();
                  return;
              }
              // The acquisition coroutine resumes this original lifecycle
              // item. Its one hold value follows the turn through suspension.
              std::static_pointer_cast<serial_turn_handle_impl_t> (turn)
                ->set_holds_application_while_waiting (result && holds_application_while_waiting);
              barrier->reached ({});
          });
    };
    const auto submission = try_post_cancellable_async (
      std::move (name), std::move (work), [barrier] { barrier->cancel (); }, options,
      readiness_barrier_origin_t{});
    if (!submission) {
        barrier->cancel ();
        return result_t<std::shared_ptr<detail::deferred_barrier_t>>::failure (
          detail::failure_kind (submission), "Relocation readiness queue is closed");
    }
    return result_t<std::shared_ptr<detail::deferred_barrier_t>>::success (std::move (barrier));
}

result_t<void> serial_execution_queue_t::retain_mailbox_until (task_t<void> terminal,
                                                               std::function<void ()> cancel)
{
    if (closed ())
        return result_t<void>::failure (framework_error_kind_t::shutting_down,
                                        "Actor mailbox is closed");
    auto pending = std::make_shared<task_t<void>> (std::move (terminal));
    if (!submit_control (
          [this, retained = weak_from_this ().lock (), pending,
           cancel = std::move (cancel)] () mutable {
              std::unique_lock lock (_mutex, std::defer_lock);
              if (!owns_shared_gate ())
                  lock.lock ();
              if (_closed.load (std::memory_order_acquire) != execution_status_t::allowed) {
                  if (lock.owns_lock ())
                      lock.unlock ();
                  if (cancel)
                      cancel ();
                  return;
              }
              if (current_turn_locked () && current_turn_locked ()->turn) {
                  current_turn_locked ()->turn->retain_until (std::move (*pending));
                  if (cancel) {
                      auto previous = std::move (current_turn_locked ()->cancel);
                      current_turn_locked ()->cancel = [previous = std::move (previous),
                                                        cancel = std::move (cancel)] {
                          if (previous)
                              previous ();
                          cancel ();
                      };
                  }
                  return;
              }
              auto turn =
                create_turn ("actor-mailbox-terminal", serial_work_lane_t::application, {}, true);
              _handler_turns.emplace_back ();
              ++_active;
              current_turn_locked ()->turn = turn;
              current_turn_locked ()->cancel = std::move (cancel);
              turn->retain_until (std::move (*pending));
              if (shared_spot_gate ())
                  _spot_gate->disconnect_actor_head (shared_from_this ());
              if (lock.owns_lock ())
                  lock.unlock ();
              (void) turn->complete ([] {});
          },
          nullptr, {}))
        return result_t<void>::failure (framework_error_kind_t::shutting_down,
                                        "Actor mailbox executor is stopping");
    return result_t<void>::success ();
}

namespace
{
task_t<void> wait_handler_terminals (std::vector<task_t<void>> terminals)
{
    for (auto &terminal : terminals)
        co_await terminal;
}
} // namespace

task_t<void> serial_execution_queue_t::started_handlers_ended ()
{
    return control_async<void> ([this] {
        std::vector<task_t<void>> terminals;
        std::unique_lock lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        for (const auto &entry : _handler_turns)
            if (!entry.turn->is_barrier ())
                terminals.push_back (entry.turn->observe_handler ());
        if (_suspended_lifecycle && _suspended_lifecycle->turn
            && !_suspended_lifecycle->turn->is_barrier ())
            terminals.push_back (_suspended_lifecycle->turn->observe_handler ());
        if (lock.owns_lock ())
            lock.unlock ();
        return wait_handler_terminals (std::move (terminals));
    });
}

result_t<std::shared_ptr<serial_handler_participant_t>>
serial_execution_queue_t::observe_handler_terminal ()
{
    if (closed ())
        return result_t<std::shared_ptr<serial_handler_participant_t>>::failure (
          framework_error_kind_t::shutting_down, "Actor mailbox is closed");
    auto handler = std::make_shared<task_completion_source_t<void>> ();
    auto observer = std::make_shared<serial_handler_observer_t> (handler);
    if (!_lane_policy.owns_spot_gate ()) {
        auto retained =
          retain_mailbox_until (observer->terminal (), [observer] { observer->cancel (); });
        if (!retained) {
            observer->cancel ();
            return result_t<std::shared_ptr<serial_handler_participant_t>>::failure (
              detail::failure_kind (retained), "Actor mailbox executor is stopping");
        }
    }
    // Actor retention precedes observation of its current handler. A Spot
    // observes all started handlers and leaves accepted Yield continuations
    // free to reacquire the gate until their final terminals.
    const auto accepted = submit_control (
      [this, retained = weak_from_this ().lock (), handler, observer] {
          std::vector<task_t<void>> terminals;
          {
              std::unique_lock lock (_mutex, std::defer_lock);
              if (!owns_shared_gate ())
                  lock.lock ();
              if ((_closed.load (std::memory_order_acquire) == execution_status_t::allowed)) {
                  const auto current = current_turn_locked ();
                  for (const auto &entry : _handler_turns)
                      if (!entry.turn->is_barrier ()
                          && (_lane_policy.owns_spot_gate () || &entry == current))
                          terminals.push_back (entry.turn->observe_handler ());
                  if (_lane_policy.owns_spot_gate () && _suspended_lifecycle
                      && _suspended_lifecycle->turn && !_suspended_lifecycle->turn->is_barrier ())
                      terminals.push_back (_suspended_lifecycle->turn->observe_handler ());
              }
          }
          if (_closed.load (std::memory_order_acquire) != execution_status_t::allowed) {
              observer->cancel ();
          } else {
              auto pending =
                std::make_shared<task_t<void>> (wait_handler_terminals (std::move (terminals)));
              detail::observe_task_terminal (
                *pending,
                [handler, pending] (const result_t<void> &result) { handler->complete (result); });
          }
      },
      nullptr, {});
    if (!accepted) {
        observer->cancel ();
        return result_t<std::shared_ptr<serial_handler_participant_t>>::failure (
          framework_error_kind_t::shutting_down, "Actor mailbox executor is stopping");
    }
    return result_t<std::shared_ptr<serial_handler_participant_t>>::success (std::move (observer));
}

void serial_execution_queue_t::post (std::string name, std::function<void ()> work)
{
    post (std::move (name), std::move (work), {});
}

void serial_execution_queue_t::post (std::string name,
                                     std::function<void ()> work,
                                     serial_work_options_t options)
{
    if (!try_post (std::move (name), std::move (work), std::move (options))) {
        throw std::runtime_error ("serial execution queue is closed or stopping");
    }
}

void serial_execution_queue_t::post_async (std::string name, async_work_t work)
{
    post_async (std::move (name), std::move (work), {});
}

void serial_execution_queue_t::post_async (std::string name,
                                           async_work_t work,
                                           serial_work_options_t options)
{
    if (!try_post_async (std::move (name), std::move (work), std::move (options))) {
        throw std::runtime_error ("serial execution queue is closed or stopping");
    }
}

void serial_execution_queue_t::run (std::string name, std::function<void ()> work)
{
    post (std::move (name), std::move (work));
    drain ();
}

void serial_execution_queue_t::drain ()
{
    if (owns_shared_gate ()) {
        for (;;) {
            const auto applications = _application.messages.load (std::memory_order_acquire);
            const auto lifecycle = _lifecycle.messages.load (std::memory_order_acquire);
            if (applications > 0)
                _application.messages.wait (applications, std::memory_order_acquire);
            else if (lifecycle > 0)
                _lifecycle.messages.wait (lifecycle, std::memory_order_acquire);
            else if (!shared_spot_gate ()) {
                const auto state = _gate_state.load (std::memory_order_acquire);
                if (state != gate_state_t::idle)
                    _gate_state.wait (state, std::memory_order_acquire);
                else {
                    std::lock_guard producer (_mutex);
                    if (_gate_state.load (std::memory_order_acquire) == gate_state_t::idle
                        && _application.messages.load (std::memory_order_acquire) == 0
                        && _lifecycle.messages.load (std::memory_order_acquire) == 0)
                        return;
                }
            } else {
                return;
            }
        }
    }
    std::unique_lock<std::mutex> lock (_mutex);
    _empty.wait (lock, [&] {
        return !has_queued_locked () && _active == 0 && !_draining && !_drain_scheduled;
    });
}

task_t<std::shared_ptr<const void>> serial_execution_queue_t::first_pending_message_or_close ()
{
    return control_async<std::shared_ptr<const void>> (
      [this] { return first_pending_message_or_close_owned (); });
}

std::shared_ptr<const void> serial_execution_queue_t::first_pending_message_or_close_owned ()
{
    if (owns_shared_gate ()) {
        for (;;) {
            publication_node_t *cut;
            {
                std::lock_guard producer (_mutex);
                cut = _publication_tail;
            }
            import_publications_until (cut);
            for (const auto &item : _application.queue)
                if (item.retained_message)
                    return item.retained_message;
            std::lock_guard producer (_mutex);
            if (_publication_tail == cut) {
                close_locked ();
                return {};
            }
        }
    }
    std::lock_guard lock (_mutex);
    for (const auto &item : _application.queue)
        if (item.retained_message)
            return item.retained_message;
    close_locked ();
    return {};
}

task_t<std::vector<std::shared_ptr<const void>>> serial_execution_queue_t::pending_messages () const
{
    return const_cast<serial_execution_queue_t *> (this)
      ->control_async<std::vector<std::shared_ptr<const void>>> (
        [this] { return pending_messages_owned (); });
}

std::vector<std::shared_ptr<const void>> serial_execution_queue_t::pending_messages_owned () const
{
    publication_node_t *cut = nullptr;
    if (owns_shared_gate ()) {
        std::lock_guard producer (_mutex);
        cut = _publication_tail;
    }
    if (owns_shared_gate ())
        const_cast<serial_execution_queue_t *> (this)->import_publications_until (cut);
    std::unique_lock lock (_mutex, std::defer_lock);
    if (!owns_shared_gate ())
        lock.lock ();
    std::vector<std::shared_ptr<const void>> messages;
    for (const auto &item : _application.queue)
        if (item.retained_message)
            messages.push_back (item.retained_message);
    return messages;
}

void serial_execution_queue_t::close ()
{
    close (execution_status_t::stopped);
}

void serial_execution_queue_t::close (execution_status_t status)
{
    std::lock_guard lock (_mutex);
    if (status == execution_status_t::stopped
        && execution_status () == execution_status_t::ownership_lost)
        status = execution_status_t::ownership_lost;
    close_locked (status);
}

void serial_execution_queue_t::close_locked (execution_status_t status)
{
    auto expected = execution_status_t::allowed;
    _closed.compare_exchange_strong (expected, status, std::memory_order_acq_rel);
    if (owns_shared_gate ())
        return;
    if (!has_queued_locked () && _active == 0 && !_draining && !_drain_scheduled) {
        _empty.notify_all ();
    }
}

std::string serial_execution_queue_t::running_application (std::string owner)
{
    auto describe = [owner = std::move (owner)] (const auto &turn) -> std::string {
        if (!turn)
            return {};
        auto root = turn->handler ();
        if (!root || root->_started == std::chrono::steady_clock::time_point{})
            return {};
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
          std::chrono::steady_clock::now () - root->_started);
        return " [" + owner
               + (root->_lane == serial_work_lane_t::lifecycle ? " lifecycle " : " handler ")
               + (root->_name.empty () ? "callback" : root->_name) + " "
               + std::to_string (elapsed.count ()) + "ms]";
    };
    if (owns_shared_gate ()) {
        std::vector<std::shared_ptr<serial_turn_handle_impl_t>> turns;
        {
            std::lock_guard lock (_mutex);
            _sampling.store (true);
            struct sampling_guard_t
            {
                std::atomic_bool &sampling;
                ~sampling_guard_t () { sampling.store (false); }
            } guard{_sampling};
            for (auto *turn = _running.load (); turn; turn = turn->_next.load ())
                turns.push_back (turn->shared_from_this ());
        }
        std::string record;
        for (const auto &turn : turns)
            record += describe (turn);
        return record;
    }
    std::lock_guard lock (_mutex);
    std::string record;
    for (const auto &entry : _handler_turns)
        record += describe (entry.turn);
    if (_suspended_lifecycle)
        record += describe (_suspended_lifecycle->turn);
    return record;
}

void serial_execution_queue_t::cancel_waits () noexcept
{
    notify_control ("cancel-waits", [this] { cancel_waits_owned (); });
}

void serial_execution_queue_t::cancel_waits_owned () noexcept
{
    std::vector<std::shared_ptr<detail::serial_turn_t>> turns;
    {
        std::unique_lock lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        for (const auto &entry : _handler_turns)
            turns.push_back (entry.turn);
        if (_suspended_lifecycle && _suspended_lifecycle->turn
            && !_suspended_lifecycle->turn->released ())
            turns.push_back (_suspended_lifecycle->turn);
    }
    for (const auto &turn : turns)
        turn->cancel_waits ();
}

void serial_execution_queue_t::cancel_pending (execution_status_t status) noexcept
{
    close (status);
    notify_control ("cancel-pending", [this] { cancel_pending_owned (); });
}

task_t<void> serial_execution_queue_t::cancel_pending_async (execution_status_t status)
{
    close (status);
    return control_async<void> ([this] { cancel_pending_owned (); });
}

void serial_execution_queue_t::cancel_pending_owned () noexcept
{
    if (owns_shared_gate ())
        import_publications ();
    std::vector<work_item_t> cancelled_items;
    std::vector<std::function<void ()>> active_cancellations;
    {
        std::unique_lock<std::mutex> lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        close_locked ();
        cancelled_items.reserve (_application.queue.size () + _lifecycle.queue.size ());
        const auto clear_queued = [this, &cancelled_items] (lane_state_t &lane) {
            std::size_t queued_bytes = 0;
            std::size_t removed = 0;
            mutate_fifo_locked (lane, [&] {
                const auto end = std::remove_if (
                  lane.queue.begin (), lane.queue.end (),
                  [this, &cancelled_items, &queued_bytes, &removed] (work_item_t &item) {
                      if (!can_detach_unstarted (item))
                          return false;
                      queued_bytes += item.byte_cost;
                      ++removed;
                      cancelled_items.push_back (std::move (item));
                      return true;
                  });
                lane.queue.erase (end, lane.queue.end ());
            });
            retire_work_locked (lane, removed, queued_bytes);
        };
        clear_queued (_application);
        clear_queued (_lifecycle);
        for (auto &entry : _handler_turns) {
            if (entry.cancel && !entry.cancel_requested) {
                entry.cancel_requested = true;
                active_cancellations.push_back (std::move (entry.cancel));
            }
        }
        if (_suspended_lifecycle && _suspended_lifecycle->submission_id != 0
            && !_suspended_lifecycle->cancel_requested
            && !_suspended_lifecycle->turn->released ()) {
            _suspended_lifecycle->cancel_requested = true;
            if (_suspended_lifecycle->cancel)
                active_cancellations.push_back (std::move (_suspended_lifecycle->cancel));
        }
    }
    cancel_waits ();
    const auto refused = refusal ();
    for (auto &item : cancelled_items)
        if (auto complete = std::move (item.completion))
            complete (refused);
    for (auto &cancel : active_cancellations)
        cancel ();
    if (shared_spot_gate ())
        (void) submit_control (
          [actor = shared_from_this ()] { actor->_spot_gate->disconnect_actor_head (actor); },
          nullptr, {});
}

std::size_t serial_execution_queue_t::pending_count () const
{
    if (owns_shared_gate ())
        return _application.messages.load (std::memory_order_acquire)
               + _lifecycle.messages.load (std::memory_order_acquire);
    std::lock_guard<std::mutex> lock (_mutex);
    return _application.messages + _lifecycle.messages;
}

std::size_t serial_execution_queue_t::pending_count (serial_work_lane_t lane) const
{
    if (owns_shared_gate ())
        return lane_locked (lane).messages.load (std::memory_order_acquire);
    std::lock_guard<std::mutex> lock (_mutex);
    return lane_locked (lane).messages;
}

std::size_t serial_execution_queue_t::pending_bytes () const
{
    if (owns_shared_gate ())
        return _application.bytes.load (std::memory_order_acquire)
               + _lifecycle.bytes.load (std::memory_order_acquire);
    std::lock_guard<std::mutex> lock (_mutex);
    return _application.bytes + _lifecycle.bytes;
}

result_t<void> serial_execution_queue_t::refusal () const
{
    if (_closed.load (std::memory_order_acquire) == execution_status_t::ownership_lost)
        return result_t<void>::failure (framework_error_kind_t::not_found,
                                        "object no longer owns execution");
    return result_t<void>::failure (framework_error_kind_t::shutting_down,
                                    "serial execution queue is stopping");
}

bool serial_execution_queue_t::closed () const
{
    if (owns_shared_gate ())
        return _closed.load (std::memory_order_acquire) != execution_status_t::allowed;
    std::lock_guard<std::mutex> lock (_mutex);
    return _closed.load (std::memory_order_acquire) != execution_status_t::allowed;
}

bool serial_execution_queue_t::schedule_drain_locked (
  const std::function<void ()> &on_wake_rejected)
{
    const auto submit = [this, &on_wake_rejected] (auto drain) {
        if (_executor.try_submit_internal (drain))
            return true;
        if (!on_wake_rejected)
            return false;
        // A published continuation already has a lane position. Transfer its
        // pump to the application executor while retaining the gate claim.
        on_wake_rejected ();
        handler_coroutine_executor ().post_native_continuation (
          [drain = std::move (drain)] { offload_executor_t::run_application_turn (drain); });
        return true;
    };
    if (shared_spot_gate ()) {
        if (current_shared_gate == _spot_gate.get ())
            _spot_gate->connect_actor_head (shared_from_this ());
        return true;
    }
    if (_lane_policy.owns_spot_gate ()) {
        auto idle = gate_state_t::idle;
        if (!_gate_state.compare_exchange_strong (idle, gate_state_t::scheduled,
                                                  std::memory_order_acq_rel))
            return true;
        try {
            if (submit ([this, retained = weak_from_this ().lock ()] { run_shared_gate (); }))
                return true;
        }
        catch (...) {
            _gate_state.store (gate_state_t::idle, std::memory_order_release);
            _gate_state.notify_all ();
            throw;
        }
        _gate_state.store (gate_state_t::idle, std::memory_order_release);
        _gate_state.notify_all ();
        return false;
    }
    if (_drain_scheduled || _draining || !has_ready_locked ()) {
        return true;
    }
    if (!_claim_started_at)
        _claim_started_at = std::chrono::steady_clock::now ();
    _drain_scheduled = true;
    try {
        if (submit ([this] { drain_loop (); }))
            return true;
    }
    catch (...) {
        _drain_scheduled = false;
        _claim_started_at.reset ();
        throw;
    }
    _drain_scheduled = false;
    _claim_started_at.reset ();
    return false;
}

bool serial_execution_queue_t::publish_locked (std::unique_ptr<publication_node_t> node,
                                               std::function<void ()> *continuation,
                                               work_item_t *rejected,
                                               const std::function<void ()> &on_wake_rejected)
{
    auto *previous = _publication_tail;
    auto *published = node.release ();
    previous->next.store (published, std::memory_order_release);
    _publication_tail = published;
    bool scheduled;
    try {
        scheduled = shared_spot_gate () ? submit_control (
                                            [actor = shared_from_this ()] {
                                                actor->import_publications ();
                                                actor->_spot_gate->connect_actor_head (actor);
                                            },
                                            continuation, on_wake_rejected)
                                        : schedule_drain_locked (on_wake_rejected);
    }
    catch (...) {
        previous->next.store (nullptr, std::memory_order_release);
        _publication_tail = previous;
        if (rejected && published->item)
            *rejected = std::move (*published->item);
        delete published;
        throw;
    }
    if (scheduled)
        return true;
    previous->next.store (nullptr, std::memory_order_release);
    _publication_tail = previous;
    if (rejected && published->item)
        *rejected = std::move (*published->item);
    delete published;
    return false;
}

void serial_execution_queue_t::import_publications ()
{
    import_publications_until (nullptr);
}

void serial_execution_queue_t::import_publications_until (publication_node_t *cut)
{
    while (_publication_cursor != cut) {
        // Nothing published: the gate owner reads its own cursor without the producer lock.
        if (!_publication_cursor->next.load (std::memory_order_acquire))
            break;
        std::optional<work_item_t> published;
        std::function<void ()> control;
        {
            // Only the node hand-off shares the producer boundary: a failed publication may
            // still unlink its node. The pending FIFO below belongs to the gate owner alone.
            std::unique_lock producer (_mutex, std::defer_lock);
            if (shared_spot_gate ())
                producer.lock ();
            auto *next = _publication_cursor->next.load (std::memory_order_acquire);
            if (!next)
                break;
            published = std::exchange (next->item, std::nullopt);
            control = std::move (next->control);
            delete _publication_cursor;
            _publication_cursor = next;
        }
        std::pair<runtime::handler_entry_t, std::function<void ()>> released;
        if (published) {
            auto &lane = lane_locked (published->lane);
            // A shared Actor's producer accepted the record at its own boundary.
            const bool decide = !shared_spot_gate () && application_tail_blocks ();
            mutate_fifo_locked (
              lane, [&] { lane.queue.push_back (std::move (*published)); }, nullptr, &*published);
            if (!shared_spot_gate ())
                released = accept_application_locked (lane.queue.back (), decide);
        }
        if (released.first)
            released.first ();
        if (released.second)
            released.second ();
        if (control)
            control ();
        if (_lane_policy.owns_spot_gate () && current_shared_gate != this)
            break;
    }
}

bool serial_execution_queue_t::submit_control (std::function<void ()> control,
                                               std::function<void ()> *continuation,
                                               const std::function<void ()> &on_wake_rejected)
{
    if (!owns_shared_gate ()) {
        control ();
        return true;
    }
    auto *gate = shared_spot_gate () ? _spot_gate.get () : this;
    if (current_shared_gate == gate) {
        if (continuation)
            *continuation = std::move (control);
        else
            control ();
        return true;
    }
    if (shared_spot_gate ())
        return _spot_gate->submit_control (std::move (control), nullptr, on_wake_rejected);
    auto node = std::make_unique<publication_node_t> ();
    node->control = std::move (control);
    std::lock_guard lock (_mutex);
    return publish_locked (std::move (node), nullptr, nullptr, on_wake_rejected);
}

void serial_execution_queue_t::notify_control (std::string name, std::function<void ()> control)
{
    if (!submit_control (
          [this, retained = weak_from_this ().lock (), name, control = std::move (control)] {
              try {
                  control ();
              }
              catch (const std::exception &) {
                  report_deferred_error (name, std::current_exception ());
              }
          },
          nullptr, {}))
        report_deferred_error (
          name, std::make_exception_ptr (framework_exception_t (
                  framework_error_kind_t::shutting_down, "shared Spot gate executor is stopping")));
}

void serial_execution_queue_t::run_shared_gate ()
{
    _gate_state.store (gate_state_t::running, std::memory_order_release);
    auto *previous = std::exchange (current_shared_gate, this);
    for (;;) {
        import_publications ();
        if (current_shared_gate != this)
            break;
        if (_active == 0 && has_ready_locked () && _claim_started_at
            && _options.owner_time_budget.count () != 0
            && std::chrono::steady_clock::now () - *_claim_started_at
                 >= _options.owner_time_budget) {
            _claim_started_at.reset ();
            _gate_state.store (gate_state_t::scheduled, std::memory_order_release);
            if (_executor.try_submit_internal (
                  [this, retained = weak_from_this ().lock ()] { run_shared_gate (); })) {
                current_shared_gate = previous;
                return;
            }
            _gate_state.store (gate_state_t::running, std::memory_order_release);
        }
        const auto counted = _active == 0 ? prepare_application_head_owned () : nullptr;
        if (counted)
            counted->publish_pressure ();
        if (current_shared_gate != this)
            break;
        if (counted)
            continue;
        if (_active == 0 && has_ready_locked ()) {
            if (!_claim_started_at)
                _claim_started_at = std::chrono::steady_clock::now ();
            auto item = take_next_locked ();
            ++_active;
            _active_lane = item.lane;
            _active_bytes = item.byte_cost;
            if (item.actor_mailbox)
                execute_actor_head (std::move (item));
            else
                execute_item (std::move (item));
            if (current_shared_gate != this)
                break;
            continue;
        }
        if (_active == 0)
            _claim_started_at.reset ();
        std::lock_guard producer (_mutex);
        if (_publication_cursor->next.load (std::memory_order_acquire))
            continue;
        _gate_state.store (gate_state_t::idle, std::memory_order_release);
        _gate_state.notify_all ();
        break;
    }
    current_shared_gate = previous;
}

void serial_execution_queue_t::release_shared_gate ()
{
    if (current_shared_gate != this || !_lane_policy.owns_spot_gate ())
        return;
    const bool ready = has_ready_locked ();
    std::lock_guard producer (_mutex);
    current_shared_gate = nullptr;
    _gate_state.store (gate_state_t::idle, std::memory_order_release);
    _gate_state.notify_all ();
    if (ready || _publication_cursor->next.load (std::memory_order_acquire))
        (void) schedule_drain_locked ({});
}

serial_execution_queue_t::lane_state_t &
serial_execution_queue_t::lane_locked (serial_work_lane_t lane) noexcept
{
    return lane == serial_work_lane_t::application ? _application : _lifecycle;
}

const serial_execution_queue_t::lane_state_t &
serial_execution_queue_t::lane_locked (serial_work_lane_t lane) const noexcept
{
    return lane == serial_work_lane_t::application ? _application : _lifecycle;
}

bool serial_execution_queue_t::enqueue_locked (std::unique_lock<std::mutex> &producer,
                                               std::string name,
                                               async_work_t work,
                                               serial_work_options_t options,
                                               serial_submission_id_t submission_id,
                                               std::function<void ()> cancel,
                                               item_origin_t origin,
                                               std::function<void ()> resume)
{
    if (options.lane == serial_work_lane_t::application
        && std::holds_alternative<new_handler_t> (origin)) {
        // PerActor members move independently of the Spot shell (host relocation §10.2).
        const auto *owner = shared_spot_gate ();
        if ((owner ? owner : this)->_relocated.load (std::memory_order_acquire)
            || execution_paused ())
            return false;
    }
    auto &lane = lane_locked (options.lane);
    work_item_t item;
    std::shared_ptr<serial_turn_handle_impl_t> admitted_turn;
    std::shared_ptr<serial_application_record_t> record;
    std::pair<runtime::handler_entry_t, std::function<void ()>> released;
    std::function<void ()> continuation;
    bool accepted;
    try {
        const auto bytes = normalized_byte_cost (options);
        admitted_turn = create_turn (name, options.lane, std::move (origin),
                                     options.holds_application_while_waiting);
        std::function<void ()> on_wake_rejected;
        if (admitted_turn->is_resume ()) {
            work = [turn = admitted_turn.get (), resume = std::move (resume)] (auto complete) {
                turn->run_resume (resume, std::move (complete));
            };
            on_wake_rejected = [turn = admitted_turn.get ()] { turn->reject_resume_wake (); };
        }
        item = work_item_t{std::move (name),
                           std::move (work),
                           options.lane,
                           false,
                           bytes,
                           submission_id,
                           std::move (cancel),
                           admitted_turn,
                           {},
                           std::move (options.retained_message),
                           std::move (options.application_record)};
        bind_completion (item, std::move (options.completion));
        const auto accept_here = (shared_spot_gate () || !owns_shared_gate ())
                                 && item.lane == serial_work_lane_t::application;
        record = accept_here ? item.application_record : nullptr;
        const auto restore = [&] {
            if (!record)
                return;
            if (released.first)
                record->admission.retain_initial (std::move (released.first));
            if (released.second)
                record->transferred = std::move (released.second);
            released.first = runtime::handler_entry_t{};
            released.second = nullptr;
        };
        if (owns_shared_gate ()) {
            // Both lanes cross to the gate owner only as publication nodes.
            assert (!shared_spot_gate () || producer.owns_lock ());
            // Allocate before detaching record callbacks so bad_alloc leaves record intact.
            auto node = std::make_unique<publication_node_t> ();
            // A shared Actor accepts an application record here, against the tail it
            // published last; the gate owner never revisits that decision.
            if (record)
                released = accept_application_locked (item, application_tail_blocks ());
            const bool blocks =
              record && (record->admission.durable () || !record->admission.ready ());
            node->item.emplace (std::move (item));
            ++lane.messages;
            lane.bytes += bytes;
            try {
                accepted =
                  publish_locked (std::move (node), shared_spot_gate () ? &continuation : nullptr,
                                  &item, on_wake_rejected);
            }
            catch (...) {
                retire_work_locked (lane, 1, bytes);
                restore ();
                throw;
            }
            if (!accepted) {
                retire_work_locked (lane, 1, bytes);
                restore ();
            } else if (record) {
                const auto word = _application_tail.load (std::memory_order_relaxed);
                _application_tail.store (((word >> 1) + 1) << 1 | std::uint64_t (blocks),
                                         std::memory_order_release);
            }
        } else {
            const bool tail_blocks = application_tail_blocks ();
            mutate_fifo_locked (
              lane,
              [&] {
                  lane.queue.push_back (std::move (item));
                  ++lane.messages;
                  lane.bytes += bytes;
                  released = accept_application_locked (lane.queue.back (), tail_blocks);
              },
              nullptr, &item);
            const auto rollback = [&] {
                mutate_fifo_locked (
                  lane,
                  [&] {
                      item = std::move (lane.queue.back ());
                      lane.queue.pop_back ();
                  },
                  &lane.queue.back ());
                retire_work_locked (lane, 1, bytes);
                restore ();
            };
            try {
                accepted = schedule_drain_locked (on_wake_rejected);
            }
            catch (...) {
                rollback ();
                throw;
            }
            if (!accepted)
                rollback ();
        }
        if (accepted && submission_id)
            ++_next_submission_id;
        if (released.second)
            record->transfer.begin ();
    }
    catch (...) {
        if (producer.owns_lock ())
            producer.unlock ();
        throw;
    }
    if (producer.owns_lock ())
        producer.unlock ();
    if (released.first || released.second || continuation) {
        std::exception_ptr primary;
        const auto &settlement_name = admitted_turn->_name;
        settle_application_owned (settlement_name, primary,
                                  [release = std::exchange (released.first, {})] () mutable {
                                      if (release)
                                          release ();
                                  });
        admitted_turn->settle_transfer (record, std::move (released.second), primary);
        settle_application_owned (settlement_name, primary,
                                  [this, control = std::exchange (continuation, {})] () mutable {
                                      if (control)
                                          (void) submit_control (std::move (control), nullptr, {});
                                  });
        if (primary)
            std::rethrow_exception (primary);
    }
    return accepted;
}

void serial_execution_queue_t::bind_completion (work_item_t &item,
                                                std::function<void (result_t<void>)> completion)
{
    if (!item.application_record && !item.cancel) {
        item.completion = std::move (completion);
        return;
    }
    item.completion = [record = item.application_record, cancel = item.cancel,
                       complete = std::move (completion)] (result_t<void> terminal) mutable {
        if (record)
            record->admission.discard ();
        if (cancel)
            cancel ();
        else if (record)
            if (auto retire = std::exchange (record->retire_invocation, {}))
                retire (terminal);
        if (complete)
            complete (terminal);
    };
}

void serial_execution_queue_t::retire_work_locked (lane_state_t &lane,
                                                   std::size_t messages,
                                                   std::size_t bytes)
{
    // Retire bytes before publishing quiescence to a shared-gate drain waiter.
    if (owns_shared_gate ()) {
        lane.bytes.fetch_sub (bytes, std::memory_order_acq_rel);
        const auto previous = lane.messages.fetch_sub (messages, std::memory_order_acq_rel);
        assert (previous >= messages);
        if (messages != 0 && previous == messages)
            lane.messages.notify_all ();
    } else {
        lane.bytes = bytes <= lane.bytes ? lane.bytes - bytes : 0;
        lane.messages -= messages;
    }
}

bool serial_execution_queue_t::has_queued_locked () const noexcept
{
    return !_application.queue.empty () || !_lifecycle.queue.empty () || _suspended_lifecycle;
}

std::deque<serial_execution_queue_t::work_item_t>::iterator
serial_execution_queue_t::next_lifecycle_locked () noexcept
{
    auto &queue = _lifecycle.queue;
    if (_lifecycle_hold) {
        return std::find_if (queue.begin (), queue.end (), [this] (const work_item_t &item) {
            return item.turn->fifo () == _lifecycle_hold;
        });
    }
    if (queue.empty ()
        || (queue.front ().turn->barrier () && queue.front ().turn->barrier ()->pending ()))
        return queue.end ();
    return queue.begin ();
}

bool serial_execution_queue_t::has_ready_locked () noexcept
{
    return next_application_locked ().ready
           || (_suspended_lifecycle
               && (bool (_suspended_lifecycle->work)
                   || bool (_suspended_lifecycle->suspended_completion)))
           || (!_suspended_lifecycle && next_lifecycle_locked () != _lifecycle.queue.end ());
}

serial_execution_queue_t::application_selection_t
serial_execution_queue_t::next_application_locked () noexcept
{
    auto next = std::find_if (
      _application.queue.begin (), _application.queue.end (), [this] (const work_item_t &item) {
          if (item.turn->is_resume ())
              return !execution_paused ();
          // The record's mailbox retains its existing Spot owner in both modes.
          const auto *execution = item.actor_mailbox ? item.actor_mailbox.get () : this;
          for (const auto *queue = execution; queue; queue = queue->_spot_gate.get ()) {
              if (!queue->execution_allowed ()) {
                  if (!item.actor_mailbox)
                      return false;
                  const auto member = item.actor_mailbox->next_application_locked ();
                  // A shared ticket can still settle an already-started handler.
                  return member.ready && member.next->turn->is_resume ();
              }
          }
          const auto *owner = shared_spot_gate ();
          if ((owner ? owner : this)->_relocation_seal) {
              if (!item.actor_mailbox)
                  return false;
              return item.actor_mailbox->next_application_locked ().ready;
          }
          return !_application_start_policy || _application_start_policy (item.retained_message);
      });
    if (next != _application.queue.end () && next->application_record
        && !next->application_record->transfer.ready (next->turn))
        next = _application.queue.end ();
    const bool ready =
      next != _application.queue.end ()
      && (!next->application_record || !next->application_record->admission.stopped ())
      && (!_suspended_lifecycle || !_suspended_lifecycle->turn->holds_application_while_waiting ())
      && (_application_barriers == 0
          || (!_spot_gate
              && std::none_of (
                _lifecycle.queue.begin (), _lifecycle.queue.end (), [] (const work_item_t &item) {
                    return item.turn->barrier () && !item.turn->barrier ()->pending ();
                })));
    if (!ready) {
        // A seal/readiness barrier waits for started handlers. Only an H
        // resume can finish that handler; a borrowed callback still starts C.
        const auto resume = std::find_if (
          _application.queue.begin (), _application.queue.end (), [this] (const work_item_t &item) {
              return item.turn->is_resume () && !execution_paused ();
          });
        if (resume != _application.queue.end ())
            return {resume, true};
    }
    return {next, ready};
}

std::shared_ptr<serial_turn_handle_impl_t>
serial_execution_queue_t::create_turn (const std::string &name,
                                       serial_work_lane_t lane,
                                       item_origin_t origin,
                                       bool holds_application_while_waiting)
{
    auto turn = std::make_shared<serial_turn_handle_impl_t> (*this, name, lane, std::move (origin),
                                                             holds_application_while_waiting);
    turn->set_completion ([this, name, identity = std::weak_ptr<serial_turn_handle_impl_t> (turn)] (
                            std::function<void ()> completion) mutable {
        const auto held_turn = identity.lock ();
        if (!held_turn) {
            report_deferred_error (name, std::make_exception_ptr (std::logic_error (
                                           "serial execution queue completion lost its turn")));
            return;
        }
        const bool queue_closed =
          _closed.load (std::memory_order_acquire) != execution_status_t::allowed;
        if (owns_shared_gate ()) {
            auto state = std::make_shared<std::pair<std::string, std::function<void ()>>> (
              std::move (name), std::move (completion));
            if (!submit_control (
                  [this, state, held_turn] () mutable {
                      complete_turn (std::move (state->first), std::move (state->second), held_turn,
                                     true);
                  },
                  nullptr, [] {}))
                report_deferred_error (state->first,
                                       std::make_exception_ptr (std::runtime_error (
                                         "shared Spot gate completion submission failed")));
            return;
        }
        if (queue_closed) {
            complete_turn (std::move (name), std::move (completion), held_turn, false);
            return;
        }
        auto completion_state = std::make_shared<std::pair<std::string, std::function<void ()>>> (
          std::move (name), std::move (completion));
        if (!_executor.try_submit_internal ([this, completion_state, held_turn] () mutable {
                complete_turn (std::move (completion_state->first),
                               std::move (completion_state->second), held_turn, true);
            })) {
            complete_turn (std::move (completion_state->first),
                           std::move (completion_state->second), held_turn, false);
        }
    });
    return turn;
}

serial_execution_queue_t::active_turn_t *serial_execution_queue_t::current_turn_locked () noexcept
{
    return _active > 0 && !_handler_turns.empty () ? &_handler_turns.back () : nullptr;
}

void serial_execution_queue_t::activate_turn_locked (work_item_t &item) noexcept
{
    assert (!current_turn_locked ());
    assert (item.turn);
    if (item.turn->is_resume ()) {
        const auto previous = std::find_if (
          _handler_turns.begin (), _handler_turns.end (),
          [&item] (const auto &entry) { return entry.turn->handler () == item.turn->handler (); });
        if (previous != _handler_turns.end ()) {
            item.submission_id = previous->submission_id;
            item.cancel = std::move (previous->cancel);
            item.cancel_requested = previous->cancel_requested;
            _handler_turns.erase (previous);
        }
    }
    auto &entry = _handler_turns.emplace_back ();
    if (!owns_shared_gate () && !item.turn->is_resume ()
        && item.turn->_started == std::chrono::steady_clock::time_point{})
        item.turn->_started = std::chrono::steady_clock::now ();
    entry.submission_id = item.submission_id;
    entry.turn = item.turn;
    entry.cancel = std::move (item.cancel);
    entry.cancel_requested = item.cancel_requested;
    item.cancel = {};
}

serial_work_lane_t serial_execution_queue_t::select_next_lane_locked () noexcept
{
    const bool application_ready = next_application_locked ().ready;
    const auto lifecycle_next = next_lifecycle_locked ();
    const bool lifecycle_ready =
      _suspended_lifecycle
        ? bool (_suspended_lifecycle->work) || bool (_suspended_lifecycle->suspended_completion)
        : lifecycle_next != _lifecycle.queue.end ();
    serial_work_lane_t selected_lane = serial_work_lane_t::application;
    if (lifecycle_ready && !application_ready) {
        selected_lane = serial_work_lane_t::lifecycle;
    } else if (lifecycle_ready && application_ready) {
        const bool lifecycle_must_yield =
          _lifecycle_debt || _lifecycle_streak >= _options.lifecycle_burst_limit;
        if (!lifecycle_must_yield)
            selected_lane = serial_work_lane_t::lifecycle;
    }

    return selected_lane;
}

serial_execution_queue_t::work_item_t
serial_execution_queue_t::take_next_locked (std::optional<serial_work_lane_t> forced_lane)
{
    const auto selected_lane = forced_lane.value_or (select_next_lane_locked ());
    const bool application_ready = next_application_locked ().ready;
    const auto lifecycle_next = next_lifecycle_locked ();
    work_item_t item;
    if (selected_lane == serial_work_lane_t::lifecycle && _suspended_lifecycle) {
        item = std::move (*_suspended_lifecycle);
        _suspended_lifecycle.reset ();
    } else {
        auto &queue = lane_locked (selected_lane).queue;
        const auto next = selected_lane == serial_work_lane_t::lifecycle
                            ? lifecycle_next
                            : next_application_locked ().next;
        mutate_fifo_locked (
          lane_locked (selected_lane),
          [&] {
              item = std::move (*next);
              queue.erase (next);
          },
          &*next);
    }
    activate_turn_locked (item);
    if (selected_lane == serial_work_lane_t::lifecycle) {
        ++_lifecycle_streak;
        if (application_ready && _lifecycle_streak >= _options.lifecycle_burst_limit)
            _lifecycle_debt = true;
    } else {
        _lifecycle_streak = 0;
        _lifecycle_debt = false;
    }
    return item;
}

void serial_execution_queue_t::connect_actor_head (
  const std::shared_ptr<serial_execution_queue_t> &actor)
{
    assert (current_shared_gate == this);
    actor->import_publications ();
    if (actor->_active != 0
        || (!actor->has_ready_locked ()
            && actor->next_application_locked ().next == actor->_application.queue.end ()))
        return;
    const auto lane = actor->select_next_lane_locked ();
    const auto already_queued = [&actor] (const lane_state_t &ready_lane) {
        return std::find_if (
                 ready_lane.queue.begin (), ready_lane.queue.end (),
                 [&actor] (const work_item_t &item) { return item.actor_mailbox == actor; })
               != ready_lane.queue.end ();
    };
    if (already_queued (lane_locked (lane)))
        return;
    if (already_queued (lane_locked (lane == serial_work_lane_t::application
                                       ? serial_work_lane_t::lifecycle
                                       : serial_work_lane_t::application)))
        disconnect_actor_head (actor);
    const auto bytes = fixed_work_byte_cost;
    work_item_t ready;
    ready.name = "spot-actor-head";
    ready.lane = lane;
    ready.byte_cost = bytes;
    ready.turn = create_turn (ready.name, lane, {});
    ready.actor_mailbox = actor;
    auto &destination = lane_locked (lane);
    mutate_fifo_locked (
      destination, [&] { destination.queue.push_back (std::move (ready)); }, nullptr, &ready);
    ++destination.messages;
    destination.bytes += bytes;
}

void serial_execution_queue_t::disconnect_actor_head (
  const std::shared_ptr<serial_execution_queue_t> &actor)
{
    assert (current_shared_gate == this);
    for (auto *lane : {&_application, &_lifecycle}) {
        const auto found =
          std::find_if (lane->queue.begin (), lane->queue.end (),
                        [&actor] (const work_item_t &item) { return item.actor_mailbox == actor; });
        if (found == lane->queue.end ())
            continue;
        mutate_fifo_locked (*lane, [&] { lane->queue.erase (found); }, &*found);
        retire_work_locked (*lane, 1, fixed_work_byte_cost);
    }
}

static bool request_expired (const serial_execution_queue_t &queue,
                             const serial_turn_handle_impl_t &turn,
                             const std::shared_ptr<serial_application_record_t> &record)
{
    return !turn.is_resume () && record && record->request_deadline
           && queue.expired_at_reopening (*record->request_deadline);
}

static auto deadline_completion (std::function<void (result_t<void>)> complete)
{
    return [complete = std::move (complete)] {
        if (complete)
            complete (result_t<void>::failure (framework_error_kind_t::deadline_exceeded,
                                               "Request deadline elapsed before reopening"));
    };
}

void serial_execution_queue_t::execute_actor_head (work_item_t spot_item)
{
    auto actor = spot_item.actor_mailbox;
    auto spot_turn = spot_item.turn;
    const auto lane = spot_item.lane;
    // Take the Actor claim only after the shared gate confirms execution.
    spot_item.work = [this, actor, spot_turn, lane] (auto spot_complete) mutable {
        actor->import_publications ();
        // The import can put another saved record at the head.
        while (const auto counted = actor->prepare_application_head_owned ())
            counted->publish_pressure ();
        if (!actor->has_ready_locked ()) {
            spot_complete ([] {});
            return;
        }
        if (actor->select_next_lane_locked () != lane) {
            spot_complete ([this, actor] { connect_actor_head (actor); });
            return;
        }
        auto actor_item = std::make_shared<work_item_t> (actor->take_next_locked (lane));
        auto terminal_reply = std::move (actor_item->completion);
        ++actor->_active;
        actor->_active_lane = actor_item->lane;
        actor->_active_bytes = actor_item->byte_cost;
        if (actor_item->suspended_completion) {
            actor->complete_one (actor_item->name, std::move (*actor_item->suspended_completion));
            spot_complete ([] {});
            return;
        }
        auto actor_turn = actor_item->turn;
        actor_turn->begin_observation ();
        if (actor_item->lane == serial_work_lane_t::lifecycle) {
            detail::serial_turn_scope_t scope (actor_turn);
            actor_item->work ([actor_turn] (std::function<void ()> finish) {
                actor_turn->complete_work (std::move (finish));
            });
            if (!actor_turn->released ())
                actor->suspend_lifecycle (std::move (*actor_item));
            spot_complete ([] {});
            return;
        }
        actor_turn->link_handler (spot_turn);
        spot_turn->link_handler (actor_turn);
        auto finish_turn = [spot_complete = std::move (spot_complete),
                            handler = std::weak_ptr<serial_turn_handle_impl_t> (spot_turn),
                            actor_turn] (std::function<void ()> finish) mutable {
            const auto spot_turn = handler.lock ();
            if (!spot_turn) {
                (void) actor_turn->complete (std::move (finish));
                return;
            }
            auto terminal = [actor_turn, spot_turn, finish = std::move (finish)] () mutable {
                std::exception_ptr error;
                try {
                    if (finish)
                        finish ();
                }
                catch (...) {
                    error = std::current_exception ();
                }
                (void) actor_turn->complete ([] {});
                if (error)
                    std::rethrow_exception (error);
            };
            spot_complete (std::move (terminal));
        };
        if (request_expired (*actor, *actor_turn, actor_item->application_record)) {
            finish_turn (deadline_completion (std::move (terminal_reply)));
            return;
        }
        terminal_reply = {};
        actor_item->work (std::move (finish_turn));
        if (actor_item->turn->holds_application_while_waiting () && !actor_turn->released ()
            && !spot_turn->released ())
            (void) spot_turn->release ();
    };
    execute_item (std::move (spot_item));
}

void serial_execution_queue_t::report_deferred_error (
  const std::string &name, const std::exception_ptr &error) const noexcept
{
    if (!_error_handler)
        return;
    _error_handler (name, error);
}

void serial_execution_queue_t::drain_loop ()
{
    work_item_t item;
    std::shared_ptr<application_job_queue_t> counted;
    runtime::handler_entry_t detached;
    bool run_item = false;
    {
        std::lock_guard<std::mutex> lock (_mutex);
        _drain_scheduled = false;
        if (_active != 0) {
            // complete_one owns the next inline claim or clears _draining and schedules it.
            _draining = true;
            return;
        }
        counted = prepare_application_head_owned (&detached);
        if (!has_ready_locked ()) {
            _draining = false;
            _claim_started_at.reset ();
            if (_active == 0)
                _empty.notify_all ();
        } else {
            _draining = true;
            item = take_next_locked ();
            ++_active;
            _active_lane = item.lane;
            _active_bytes = item.byte_cost;
            run_item = true;
        }
    }

    if (detached)
        detached ();
    if (counted)
        counted->publish_pressure ();
    if (run_item)
        execute_item (std::move (item));
}

void serial_execution_queue_t::execute_item (work_item_t item)
{
    const auto *execution = item.actor_mailbox ? item.actor_mailbox.get () : this;
    if (item.lane == serial_work_lane_t::application && execution->execution_paused ()) {
        std::unique_lock lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        if (execution->execution_paused ()) {
            auto &active = _handler_turns.back ();
            const bool cancelled = !item.turn->is_resume () && active.cancel_requested;
            if (item.turn->is_resume ()) {
                // Return only the resume record's claim; the original handler keeps observing its terminal.
                active.turn = item.turn->handler ();
                item.submission_id = 0;
            } else {
                item.cancel = std::move (active.cancel);
                item.cancel_requested = active.cancel_requested;
                _handler_turns.pop_back ();
            }
            if (cancelled)
                retire_work_locked (_application, 1, item.byte_cost);
            else
                mutate_fifo_locked (_application,
                                    [&] { _application.queue.push_front (std::move (item)); });
            _active_lane.reset ();
            _active_bytes = 0;
            --_active;
            _claim_started_at.reset ();
            if (!owns_shared_gate ())
                _draining = false;
            (void) schedule_drain_locked ({});
            if (cancelled && item.application_record) {
                if (lock.owns_lock ())
                    lock.unlock ();
                item.application_record->admission.discard ();
            }
            return;
        }
    }
    auto terminal = std::move (item.completion);
    auto name = item.name;
    auto turn = std::move (item.turn);
    if (item.suspended_completion) {
        complete_one (std::move (name), std::move (*item.suspended_completion), true);
        return;
    }
    if (!turn) {
        report_deferred_error (name, std::make_exception_ptr (std::logic_error (
                                       "serial execution queue turn was not registered")));
        complete_one (std::move (name), [] {}, false);
        return;
    }

    try {
        detail::serial_turn_scope_t scope (turn);
        if (owns_shared_gate () && !item.actor_mailbox)
            turn->begin_observation ();
        if (request_expired (*execution, *turn, item.application_record)) {
            turn->complete_work (deadline_completion (std::move (terminal)));
            return;
        }
        terminal = {};
        item.work ([weak_turn = std::weak_ptr<serial_turn_handle_impl_t> (turn)] (
                     std::function<void ()> completion) mutable {
            if (auto active = weak_turn.lock ())
                active->complete_work (std::move (completion));
        });
        if (item.lane == serial_work_lane_t::lifecycle && !turn->released ()) {
            item.turn = turn;
            suspend_lifecycle (std::move (item));
        }
    }
    catch (...) {
        const auto error = std::current_exception ();
        if (item.actor_mailbox && item.actor_mailbox->current_turn_locked ()
            && item.actor_mailbox->current_turn_locked ()->turn)
            (void) item.actor_mailbox->current_turn_locked ()->turn->finish_handler ({}, false);
        (void) turn->finish_handler ({}, false);
        report_deferred_error (name, error);
    }
}

void serial_execution_queue_t::suspend_lifecycle (work_item_t item)
{
    std::unique_lock lock (_mutex, std::defer_lock);
    if (!owns_shared_gate ())
        lock.lock ();
    if (!item.turn || item.turn->released ())
        return;
    assert (!_suspended_lifecycle && _active_lane == serial_work_lane_t::lifecycle);
    item.work = {};
    if (current_turn_locked ()) {
        item.work = std::move (current_turn_locked ()->ready_continuation);
        item.cancel = std::move (current_turn_locked ()->cancel);
        item.cancel_requested = current_turn_locked ()->cancel_requested;
    }
    _suspended_lifecycle = std::move (item);
    _handler_turns.pop_back ();
    _active_lane.reset ();
    _active_bytes = 0;
    --_active;
    if (!owns_shared_gate ())
        _draining = false;
    (void) schedule_drain_locked ({});
}

task_t<bool> serial_execution_queue_t::try_resume_suspended (
  const std::shared_ptr<serial_turn_handle_impl_t> &turn, std::function<void ()> work)
{
    return control_async<bool> ([this, turn, work = std::move (work)] () mutable {
        return resume_suspended_owned (turn, std::move (work));
    });
}

bool serial_execution_queue_t::resume_suspended_owned (
  const std::shared_ptr<serial_turn_handle_impl_t> &turn, std::function<void ()> work)
{
    std::unique_lock lock (_mutex, std::defer_lock);
    if (!owns_shared_gate ())
        lock.lock ();
    // A released segment already owes its FIFO position to completion. The
    // scheduler posts a fresh resume turn when we decline that position.
    if (turn->released ())
        return false;
    const auto append = [&] (async_work_t &slot) {
        // A retained lifecycle turn can itself be running shutdown. Only
        // post_resume reports rejection of a new turn to the waiting task.
        if (!slot) {
            slot = [next = std::move (work)] (auto) { next (); };
            return;
        }
        slot = [this, earlier = std::move (slot), next = std::move (work)] (auto) {
            try {
                earlier ({});
            }
            catch (...) {
                report_deferred_error ("lifecycle resume", std::current_exception ());
            }
            next ();
        };
    };
    if (_suspended_lifecycle && _suspended_lifecycle->turn == turn) {
        append (_suspended_lifecycle->work);
        (void) schedule_drain_locked ({});
        return true;
    }
    if (_active_lane == serial_work_lane_t::lifecycle && current_turn_locked ()
        && current_turn_locked ()->turn == turn) {
        append (current_turn_locked ()->ready_continuation);
        return true;
    }
    return false;
}

void serial_execution_queue_t::complete_turn (
  std::string name,
  std::function<void ()> completion,
  const std::shared_ptr<serial_turn_handle_impl_t> &turn,
  bool allow_inline_claim)
{
    if (turn->lane () == serial_work_lane_t::lifecycle) {
        std::unique_lock lock (_mutex, std::defer_lock);
        if (!owns_shared_gate ())
            lock.lock ();
        // Work accepted before release still belongs to this segment. Run
        // it outside the queue lock before retiring the segment.
        const auto finish_after = [&] (async_work_t &pending) {
            if (pending)
                completion = [this, turn, work = std::move (pending),
                              finish = std::move (completion)] {
                    try {
                        detail::serial_turn_scope_t scope (turn);
                        work ({});
                    }
                    catch (...) {
                        report_deferred_error ("lifecycle resume", std::current_exception ());
                    }
                    if (finish)
                        finish ();
                };
        };
        if (_suspended_lifecycle && _suspended_lifecycle->turn == turn) {
            finish_after (_suspended_lifecycle->work);
            _suspended_lifecycle->suspended_completion = std::move (completion);
            (void) schedule_drain_locked ({});
            return;
        }
        if (auto *active = current_turn_locked (); active && active->turn == turn)
            finish_after (active->ready_continuation);
    }
    if (_spot_gate) {
        try {
            if (completion)
                completion ();
        }
        catch (...) {
            report_deferred_error (name, std::current_exception ());
        }
        turn->after_handler ([this, retained = weak_from_this ().lock (), turn,
                              name = std::move (name),
                              allow_inline_claim] (std::unique_lock<std::mutex> claim) mutable {
            complete_one (std::move (name), [] {}, allow_inline_claim, std::move (claim));
        });
        return;
    }
    complete_one (std::move (name), std::move (completion), allow_inline_claim);
}

void serial_execution_queue_t::complete_one (std::string name,
                                             std::function<void ()> completion,
                                             bool allow_inline_claim,
                                             std::unique_lock<std::mutex> claim)
{
    try {
        if (completion) {
            completion ();
        }
    }
    catch (...) {
        report_deferred_error (name, std::current_exception ());
    }
    if (owns_shared_gate ()) {
        assert (current_shared_gate == (shared_spot_gate () ? _spot_gate.get () : this));
        if (current_turn_locked () && current_turn_locked ()->turn->handler_finished ())
            _handler_turns.pop_back ();
        if (_active_lane) {
            auto &lane = lane_locked (*_active_lane);
            retire_work_locked (lane, 1, _active_bytes);
        }
        _active_lane.reset ();
        _active_bytes = 0;
        assert (_active > 0);
        --_active;
        if (shared_spot_gate ())
            _spot_gate->connect_actor_head (shared_from_this ());
        return;
    }
    work_item_t next_item;
    bool execute_next = false;
    std::shared_ptr<application_job_queue_t> counted;
    runtime::handler_entry_t detached;
    {
        if (!claim.mutex ())
            claim = std::unique_lock<std::mutex> (_mutex, std::defer_lock);
        if (!claim.owns_lock ())
            claim.lock ();
        if (current_turn_locked () && current_turn_locked ()->turn->handler_finished ()) {
            _handler_turns.pop_back ();
        }
        if (_active_lane) {
            auto &lane = lane_locked (*_active_lane);
            retire_work_locked (lane, 1, _active_bytes);
        }
        _active_lane.reset ();
        _active_bytes = 0;
        --_active;
        counted = prepare_application_head_owned (&detached);
        const bool claim_expired =
          _options.owner_time_budget.count () != 0 && _claim_started_at
          && std::chrono::steady_clock::now () - *_claim_started_at >= _options.owner_time_budget;
        if (has_ready_locked ()) {
            if (allow_inline_claim && !claim_expired) {
                _draining = true;
                next_item = take_next_locked ();
                ++_active;
                _active_lane = next_item.lane;
                _active_bytes = next_item.byte_cost;
                execute_next = true;
            } else {
                _draining = false;
                if (claim_expired)
                    _claim_started_at.reset ();
                schedule_drain_locked ({});
            }
        } else {
            _draining = false;
            _claim_started_at.reset ();
            if (_active == 0)
                _empty.notify_all ();
        }
    }
    if (claim.owns_lock ())
        claim.unlock ();
    if (detached)
        detached ();
    if (counted)
        counted->publish_pressure ();
    if (execute_next)
        execute_item (std::move (next_item));
}

} // namespace zlink::framework::runtime
