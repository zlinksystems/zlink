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
                throw framework_exception_t (reserved.error_kind (),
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
            catch (const framework_exception_t &error) {
                settle (source, detail::result_access_t::failure<void> (error));
            }
            catch (const std::exception &error) {
                settle (source, result_t<void>::failure (framework_error_kind_t::internal_failure,
                                                         error.what ()));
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

    // Set only for work that its owner keeps (serial_work_options_t::withdraw).
    const std::function<void ()> *withdraw () const noexcept
    {
        const auto *handler = std::get_if<serial_execution_queue_t::new_handler_t> (&_origin);
        return handler && handler->withdraw ? &handler->withdraw : nullptr;
    }

    // Set only for work that leaves in its own form (serial_work_options_t::relocatable).
    std::shared_ptr<relocatable_work_t> relocatable () const noexcept
    {
        const auto *handler = std::get_if<serial_execution_queue_t::new_handler_t> (&_origin);
        return handler ? handler->relocatable : nullptr;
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
                return result_t<void>::failure (reserved.error_kind (),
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
        }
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

void serial_execution_queue_t::set_execution_operation (task_t<execution_operation_t> operation)
{
    auto *policy = _execution_policy.load (std::memory_order_acquire);
    if (!policy)
        return;
    auto pending = std::make_shared<task_t<execution_operation_t>> (std::move (operation));
    {
        std::lock_guard lock (policy->ready_mutex);
        if (policy->ready_at.load (std::memory_order_acquire)
            == std::chrono::steady_clock::time_point::min ().time_since_epoch ().count ())
            return;
        policy->operation = pending;
        policy->ready_at.store (execution_policy_t::verifying, std::memory_order_release);
    }
    detail::observe_task_terminal (
      *pending, [weak = weak_from_this (), policy, expected = std::weak_ptr{pending}] (
                  const result_t<execution_operation_t> &result) {
          if (auto queue = weak.lock ()) {
              {
                  std::lock_guard lock (policy->ready_mutex);
                  const auto pending = expected.lock ();
                  if (!pending || policy->operation != pending)
                      return;
                  const auto at =
                    result && result.value ().first == execution_status_t::allowed
                      ? result.value ().second.time_since_epoch ().count ()
                    : result && result.value ().first == execution_status_t::ownership_lost
                      ? execution_policy_t::lost
                      : execution_policy_t::failed;
                  if (result && result.value ().first == execution_status_t::allowed)
                      policy->confirmed_ready_at.store (at, std::memory_order_release);
                  policy->ready_at.store (at, std::memory_order_release);
                  policy->operation.reset ();
              }
              std::vector<std::weak_ptr<serial_execution_queue_t>> children;
              {
                  std::lock_guard lock (queue->_mutex);
                  children = queue->_execution_children;
              }
              queue->execution_operation_changed ();
              for (const auto &weak_child : children)
                  if (auto child = weak_child.lock ())
                      child->execution_operation_changed ();
          }
      });
}

std::optional<task_t<serial_execution_queue_t::execution_operation_t>>
serial_execution_queue_t::pending_execution_operation () const
{
    auto *policy = _execution_policy.load (std::memory_order_acquire);
    if (!policy)
        return std::nullopt;
    std::lock_guard lock (policy->ready_mutex);
    return policy->operation
             ? std::make_optional (detail::project_task_terminal<execution_operation_t> (
                 *policy->operation,
                 [] (const result_t<execution_operation_t> &result) { return result; }))
             : std::nullopt;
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
        auto empty = std::chrono::steady_clock::time_point::min ().time_since_epoch ().count ();
        if (policy->ready_at.load (std::memory_order_acquire) == empty) {
            policy->confirmed_ready_at.store (at.time_since_epoch ().count (),
                                              std::memory_order_release);
            policy->ready_at.store (at.time_since_epoch ().count (), std::memory_order_release);
        }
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
    policy->operation.reset ();
    policy->confirmed_ready_at.store (execution_policy_t::unready, std::memory_order_release);
    policy->ready_at.store (
      std::chrono::steady_clock::time_point::min ().time_since_epoch ().count (),
      std::memory_order_release);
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

std::optional<std::chrono::steady_clock::time_point>
serial_execution_queue_t::confirmed_execution_ready_at () const
{
    const auto *policy = _execution_policy.load (std::memory_order_acquire);
    if (!policy)
        return std::nullopt;
    const auto at = policy->confirmed_ready_at.load (std::memory_order_acquire);
    return at == execution_policy_t::unready
             ? std::nullopt
             : std::make_optional (
                 std::chrono::steady_clock::time_point{std::chrono::steady_clock::duration{at}});
}

serial_execution_queue_t::execution_status_t serial_execution_queue_t::execution_status () const
{
    const auto terminal = _closed.load (std::memory_order_acquire);
    if (terminal != execution_status_t::allowed)
        return terminal;
    const auto *policy = _execution_policy.load (std::memory_order_acquire);
    const auto local = policy ? policy->status (*this) : execution_status_t::allowed;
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
    return !policy || policy->status (*this) == execution_status_t::allowed;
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
        _spot_gate = std::move (gate);
    }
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

bool serial_execution_queue_t::prepare_application_head_owned ()
{
    std::shared_ptr<serial_application_record_t> record;
    {
        const auto next = next_application_locked ().next;
        if (next == _application.queue.end ())
            return false;
        // Actor tickets advertise pending payload without acquiring supply.
        // Only the shared gate's idle head selection prepares their payload.
        if (next->actor_mailbox) {
            return next->actor_mailbox->prepare_application_head_owned ();
        }
        record = next->application_record;
        if (!record || record->admission.ready ())
            return false;
        if (!record->admission.durable ()) {
            // Taking over a waiting head raises the tail decision producers read.
            std::unique_lock producer (_mutex, std::defer_lock);
            if (shared_spot_gate ())
                producer.lock ();
            record->admission.take_over ();
            refresh_application_tail ();
        }
        auto &owned =
          std::get<serial_application_admission_t::durable_t> (record->admission.reservation);
        if (std::holds_alternative<application_job_queue_t::waiter_t> (owned.supply))
            return false;
        owned.supply.emplace<application_job_queue_t::waiter_t> ();
    }
    std::weak_ptr<serial_application_record_t> weak_record = record;
    auto self = shared_from_this ();
    auto registration = record->admission.jobs->register_supply (
      [self, weak_record] (std::optional<application_job_queue_t::permit_t> permit) {
          auto grant =
            std::make_shared<std::optional<application_job_queue_t::permit_t>> (std::move (permit));
          // Returning another record's initial permit can grant this waiter
          // inside an owner turn. Late delivery therefore schedules the owner.
          (void) self->_executor.try_submit_internal ([self, weak_record, grant] {
              self->notify_control ("application-permit", [self, weak_record, grant] {
                  decltype (serial_application_admission_t::durable_t::supply) retired;
                  const auto record = weak_record.lock ();
                  std::unique_lock lock (self->_mutex, std::defer_lock);
                  if (!self->owns_shared_gate ())
                      lock.lock ();
                  if (!record || !record->admission.durable ())
                      return;
                  {
                      const auto next = self->next_application_locked ().next;
                      auto owned = next;
                      if (owned == self->_application.queue.end ()
                          || owned->application_record != record)
                          owned = std::find_if (self->_application.queue.begin (),
                                                self->_application.queue.end (),
                                                [&record] (const work_item_t &item) {
                                                    return item.application_record == record;
                                                });
                      if (owned == self->_application.queue.end ())
                          return;
                      if (*grant) {
                          auto &state = std::get<serial_application_admission_t::durable_t> (
                            record->admission.reservation);
                          retired = std::move (state.supply);
                          if (owned != next) {
                              state.supply.emplace<serial_application_admission_t::initial_t> ();
                          } else {
                              state.supply.emplace<application_job_queue_t::permit_t> (
                                std::move (**grant));
                              std::get<application_job_queue_t::permit_t> (state.supply)
                                .mark_queued ();
                          }
                      }
                  }
                  if (!*grant) {
                      if (lock.owns_lock ())
                          lock.unlock ();
                      self->cancel_pending_owned ();
                      return;
                  }
                  grant->reset ();
                  if (self->shared_spot_gate ())
                      (void) self->submit_control (
                        [self] { (void) self->schedule_drain_locked ({}); }, nullptr, {});
                  else
                      (void) self->schedule_drain_locked ({});
              });
          });
      },
      application_job_queue_t::origin_t::local);
    // A stopped registration owns its callback locally during delivery.
    if (registration.immediate && !*registration.immediate) {
        record->admission.jobs->deliver_immediate (registration, registration.waiter);
        return true;
    }
    // Registration may invoke callbacks. Revalidate membership under admission;
    // no selected iterator or nested reservation reference crosses its boundary.
    decltype (serial_application_admission_t::durable_t::supply) retired;
    {
        const auto next = next_application_locked ().next;
        auto pending = next;
        if (pending == _application.queue.end () || pending->application_record != record)
            pending = std::find_if (
              _application.queue.begin (), _application.queue.end (),
              [&record] (const work_item_t &item) { return item.application_record == record; });
        if (pending != _application.queue.end () && record->admission.durable ()) {
            auto &supply =
              std::get<serial_application_admission_t::durable_t> (record->admission.reservation)
                .supply;
            if (std::holds_alternative<application_job_queue_t::waiter_t> (supply)) {
                retired = std::move (supply);
                if (pending != next) {
                    // A registration callback changed the executable head. The
                    // local registration retains its waiter/permit until unlock.
                    supply.emplace<serial_application_admission_t::initial_t> ();
                } else {
                    supply = std::move (registration.waiter);
                    if (registration.immediate) {
                        retired = std::move (supply);
                        supply.emplace<application_job_queue_t::permit_t> (
                          (**registration.immediate).take ());
                        std::get<application_job_queue_t::permit_t> (supply).mark_queued ();
                    }
                }
            }
        }
    }
    // For a queued registration delivery settles released capacity and does
    // not inspect the moved waiter. Immediate success was consumed above.
    if (!registration.immediate)
        record->admission.jobs->deliver_immediate (registration, registration.waiter);
    return true;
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
        if (!owns_shared_gate ())
            lock.lock ();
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
            if (owns_shared_gate ())
                lock.lock ();
            const bool accepted =
              claim_allowed ()
              && enqueue_locked (lock, std::move (item->name), std::move (item->work),
                                 std::move (item->options), 0, item->cancel);
            if (lock.owns_lock () && owns_shared_gate ())
                lock.unlock ();
            if (!accepted) {
                if (lock.owns_lock ())
                    lock.unlock ();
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
        if (!owns_shared_gate ())
            lock.lock ();
        if (_closed.load (std::memory_order_acquire) != execution_status_t::allowed)
            return false;
        auto prefix = take ();
        if (prefix.empty ())
            return true;
        std::optional<std::deque<work_item_t>> suffix;
        std::vector<work_item_t> prepared;
        std::vector<std::pair<std::shared_ptr<serial_turn_handle_impl_t>, runtime::handler_entry_t>>
          releases;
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
            }
            if ((_closed.load (std::memory_order_acquire) == execution_status_t::allowed)) {
                releases.reserve (2 * _application.queue.size () + 3 * prefix.size ());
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
                    for (auto &item : *suffix) {
                        if (!item.application_record)
                            continue;
                        auto &initial =
                          releases.emplace_back (item.turn, runtime::handler_entry_t{}).second;
                        item.application_record->admission.take_over (&initial);
                        releases.emplace_back (
                          item.turn, std::exchange (item.application_record->transferred, {}));
                    }
                    std::size_t application_index = 0, lifecycle_index = lifecycle_start;
                    for (auto &work : prefix) {
                        auto &item = work.options.lane == serial_work_lane_t::application
                                       ? _application.queue[application_index++]
                                       : _lifecycle.queue[lifecycle_index++];
                        if (item.application_record) {
                            auto &initial =
                              releases.emplace_back (item.turn, runtime::handler_entry_t{}).second;
                            item.application_record->admission.take_over (&initial);
                            releases.emplace_back (
                              item.turn, std::exchange (item.application_record->transferred, {}));
                        }
                        releases.emplace_back (item.turn,
                                               std::move (work.options.transfer_owner_reservation));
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
        for (auto &release : releases)
            settle_application_owned (release.first->_name, primary, [&release] {
                if (auto callback = std::exchange (release.second, {}))
                    callback ();
            });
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
        const auto &name = releases.back ().first->_name;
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

bool serial_execution_queue_t::relocation_sealed () const noexcept
{
    const auto *owner = shared_spot_gate ();
    return static_cast<bool> (std::atomic_load (&(owner ? owner : this)->_relocation_seal));
}

bool serial_execution_queue_t::holds_bound_application_locked () const
{
    // A continuation belongs to a started handler, and an Actor head stands for its own queue.
    const auto stays = [] (const work_item_t &item) {
        return item.lane == serial_work_lane_t::application && !item.application_record
               && !item.turn->withdraw () && !item.turn->relocatable () && !item.actor_mailbox
               && !item.turn->accepted_continuation ();
    };
    const auto queued = [&stays] (const serial_execution_queue_t &queue) {
        if (std::ranges::any_of (queue._application.queue, stays))
            return true;
        if (queue.owns_shared_gate ())
            for (auto *node = queue._publication_cursor->next.load (std::memory_order_acquire);
                 node; node = node->next.load (std::memory_order_acquire))
                if (node->item && stays (*node->item))
                    return true;
        return false;
    };
    return queued (*this)
           || std::ranges::any_of (gate_actors_locked (),
                                   [&queued] (const auto &actor) { return queued (*actor); });
}

std::vector<std::shared_ptr<serial_execution_queue_t>>
serial_execution_queue_t::gate_actors_locked () const
{
    std::vector<std::shared_ptr<serial_execution_queue_t>> actors;
    for (const auto &child : _execution_children)
        if (auto actor = child.lock (); actor && actor->shared_spot_gate () == this)
            actors.push_back (std::move (actor));
    return actors;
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
          std::vector<std::pair<std::shared_ptr<relocatable_work_t>,
                                std::shared_ptr<serial_application_record_t>>>
            leaving;
          std::vector<work_item_t> withdrawn;
          std::vector<std::shared_ptr<serial_execution_queue_t>> actors;
          constexpr auto step_name = "relocation-cut";
          std::exception_ptr failure;
          if (binding && _lane_policy.owns_spot_gate ()) {
              std::lock_guard lock (_mutex);
              actors = gate_actors_locked ();
          }
          const auto visit_publications = [&] (auto visit) {
              if (!shared_spot_gate () && (!producer_cut || !owns_shared_gate ()))
                  return;
              for (auto *node = _publication_cursor->next.load (std::memory_order_acquire); node;
                   node = node->next.load (std::memory_order_acquire))
                  if (node->item && node->item->lane == serial_work_lane_t::application)
                      visit (node->item);
          };
          const auto take = [&] () -> bool {
              if (shared_spot_gate () && seal)
                  seal ();
              // Match the Actor producer's order. Hold its publication boundary until
              // the Spot seal is visible to the next producer.
              std::vector<std::unique_lock<std::mutex>> actor_producers;
              std::unique_lock lock (_mutex, std::defer_lock);
              if (binding && _lane_policy.owns_spot_gate ()) {
                  for (;;) {
                      actor_producers.reserve (actors.size ());
                      for (const auto &actor : actors)
                          actor_producers.emplace_back (actor->_mutex);
                      lock.lock ();
                      auto current = gate_actors_locked ();
                      if (current == actors)
                          break;
                      lock.unlock ();
                      actor_producers.clear ();
                      actors = std::move (current);
                  }
              } else if (!owns_shared_gate () || shared_spot_gate () || producer_cut || binding)
                  lock.lock ();
              if (binding && holds_bound_application_locked ())
                  return false;

              // Prepare records before removing any item or publishing the seal.
              const auto prepare = [&] (const work_item_t &item) {
                  if (failure || !binding || item.application_record)
                      return;
                  if (auto work = item.turn->relocatable ())
                      settle_application_owned (step_name, failure, [&] {
                          auto record = work->leave ();
                          if (!record)
                              throw std::logic_error ("Relocatable work has no record");
                          leaving.emplace_back (std::move (work), std::move (record));
                      });
              };
              for (const auto &item : _application.queue)
                  prepare (item);
              visit_publications ([&] (const auto &item) { prepare (*item); });
              if (failure)
                  return false;

              // Neither list grows once the seal is published.
              auto slots = _application.queue.size ();
              visit_publications ([&slots] (const auto &) { ++slots; });
              suffix.reserve (slots);
              withdrawn.reserve (slots);

              // The gate's seal stops the Actors that share it.
              if (binding && !shared_spot_gate ())
                  std::atomic_store (&_relocation_seal, binding);
              if (!shared_spot_gate () && seal)
                  seal ();
              auto next_leaving = leaving.begin ();
              const auto collect = [&] (work_item_t &item) {
                  const auto bytes = item.byte_cost;
                  if (item.application_record)
                      suffix.push_back (std::move (item.application_record));
                  else if (binding && item.turn->relocatable ())
                      suffix.push_back (std::move ((next_leaving++)->second));
                  else if (binding && item.turn->withdraw ())
                      withdrawn.push_back (std::move (item));
                  else
                      return false;
                  retire_work_locked (_application, 1, bytes);
                  return true;
              };
              mutate_fifo_locked (_application, [&] {
                  for (auto it = _application.queue.begin (); it != _application.queue.end ();)
                      it = collect (*it) ? _application.queue.erase (it) : std::next (it);
              });
              // A publication keeps its control and cursor when its record leaves.
              visit_publications ([&] (auto &item) {
                  if (collect (*item))
                      item.reset ();
              });
              // Every accepted record left, published or imported: no tail remains.
              if (shared_spot_gate ())
                  _application_tail.fetch_and (~std::uint64_t (1), std::memory_order_acq_rel);
              return true;
          };
          const bool taken = producer_cut ? producer_cut (take) : take ();
          if (!taken) {
              if (failure)
                  report_deferred_error (step_name, failure);
              return suffix;
          }
          // Finish ownership changes and callbacks outside the producer boundary.
          for (const auto &item : withdrawn)
              settle_application_owned (step_name, failure, *item.turn->withdraw ());
          withdrawn.clear ();
          for (const auto &work : leaving)
              settle_application_owned (step_name, failure, [&] { work.first->finish_leave (); });
          for (auto &record : suffix) {
              settle_application_owned (step_name, failure, [&] { record->take_over (); });
              auto &owned =
                std::get<serial_application_admission_t::durable_t> (record->admission.reservation);
              owned.supply.emplace<serial_application_admission_t::initial_t> ();
              if (auto retire = std::exchange (record->retire_invocation, {}))
                  settle_application_owned (step_name, failure,
                                            [&] { retire (result_t<void>::success ()); });
          }
          if (failure)
              report_deferred_error (step_name, failure);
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
                catch (const framework_exception_t &error) {
                    admitted.emplace (detail::result_access_t::failure<seal_t> (error));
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
        std::lock_guard lock (_mutex);
        if (!_relocation_seal) {
            auto seal = std::make_shared<stateful::relocation_seal_binding_t> ();
            seal->bound.store (true, std::memory_order_release);
            std::atomic_store (&_relocation_seal, std::move (seal));
        }
        return _relocation_seal;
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
        std::vector<std::shared_ptr<serial_execution_queue_t>> actors;
        {
            std::unique_lock producer (_mutex, std::defer_lock);
            if (!lock.owns_lock ())
                producer.lock ();
            std::atomic_store (&_relocation_seal,
                               std::shared_ptr<stateful::relocation_seal_binding_t>{});
            if (_lane_policy.owns_spot_gate ())
                actors = gate_actors_locked ();
        }
        // A sealed Actor had no start to place in the gate's order.
        for (const auto &actor : actors)
            connect_actor_head (actor);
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
          submission.error_kind (), "Relocation readiness queue is closed");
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
              retained.error_kind (), "Actor mailbox executor is stopping");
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
                      // Actor claims still drain through this gate.
                      // Their closed-Spot rejection or lifecycle
                      // terminal is decided by the Actor mailbox.
                      if (item.turn->accepted_continuation ()
                          || (_lane_policy.owns_spot_gate () && item.actor_mailbox))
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
    const auto status = _closed.load (std::memory_order_acquire);
    for (auto &item : cancelled_items)
        if (auto complete = std::move (item.completion))
            complete (result_t<void>::failure (
              status == execution_status_t::ownership_lost ? framework_error_kind_t::not_found
                                                           : framework_error_kind_t::shutting_down,
              status == execution_status_t::ownership_lost ? "object no longer owns execution"
                                                           : "serial execution queue is stopping"));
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
    if (!owns_shared_gate () && _active == 0)
        (void) prepare_application_head_owned ();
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
                                               const std::function<void ()> &on_wake_rejected,
                                               std::unique_lock<std::mutex> gate_producer)
{
    auto *previous = _publication_tail;
    auto *published = node.release ();
    previous->next.store (published, std::memory_order_release);
    _publication_tail = published;
    bool scheduled;
    try {
        scheduled = shared_spot_gate ()
                      ? submit_control (
                          [actor = shared_from_this ()] {
                              actor->import_publications ();
                              actor->_spot_gate->connect_actor_head (actor);
                          },
                          continuation, on_wake_rejected, std::move (gate_producer))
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
                                               const std::function<void ()> &on_wake_rejected,
                                               std::unique_lock<std::mutex> gate_producer)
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
        return _spot_gate->submit_control (std::move (control), nullptr, on_wake_rejected,
                                           std::move (gate_producer));
    auto node = std::make_unique<publication_node_t> ();
    node->control = std::move (control);
    if (!gate_producer.owns_lock ())
        gate_producer = std::unique_lock (_mutex);
    assert (gate_producer.mutex () == &_mutex);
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
        const bool prepared = _active == 0 && prepare_application_head_owned ();
        if (current_shared_gate != this)
            break;
        if (prepared)
            continue;
        std::optional<work_item_t> item;
        if (_active == 0)
            item = take_next_locked ();
        if (item) {
            if (!_claim_started_at)
                _claim_started_at = std::chrono::steady_clock::now ();
            ++_active;
            _active_lane = item->lane;
            _active_bytes = item->byte_cost;
            if (item->actor_mailbox)
                execute_actor_head (std::move (*item));
            else
                execute_item (std::move (*item));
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
    auto *const starting = std::get_if<new_handler_t> (&origin);
    std::unique_lock<std::mutex> gate_producer;
    if (options.lane == serial_work_lane_t::application && starting) {
        if (execution_paused ())
            return false;
        if (!options.application_record) {
            auto *owner = shared_spot_gate ();
            // Reuse the mutex acquisition for the Actor publication's gate control.
            // Inline publication already owns the gate's execution turn.
            if (owner && current_shared_gate != owner)
                gate_producer = std::unique_lock (owner->_mutex);
            if ((owner ? owner : this)->_relocation_seal)
                return false;
        }
    }
    if (starting) {
        starting->withdraw = std::move (options.withdraw);
        starting->relocatable = std::move (options.relocatable);
    }
    auto &lane = lane_locked (options.lane);
    work_item_t item;
    std::shared_ptr<serial_turn_handle_impl_t> admitted_turn;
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
        if (owns_shared_gate ()) {
            // Both lanes cross to the gate owner only as publication nodes.
            assert (!shared_spot_gate () || producer.owns_lock ());
            // A shared Actor accepts an application record here, against the tail it
            // published last; the gate owner never revisits that decision.
            const auto record = shared_spot_gate () && item.lane == serial_work_lane_t::application
                                  ? item.application_record
                                  : nullptr;
            if (record)
                released = accept_application_locked (item, application_tail_blocks ());
            const bool blocks =
              record && (record->admission.durable () || !record->admission.ready ());
            auto node = std::make_unique<publication_node_t> ();
            node->item.emplace (std::move (item));
            ++lane.messages;
            lane.bytes += bytes;
            const auto restore = [&] {
                if (!record)
                    return;
                if (released.first)
                    record->admission.retain_initial (std::move (released.first));
                record->transferred = std::move (released.second);
                released.first = runtime::handler_entry_t{};
                released.second = nullptr;
            };
            try {
                accepted =
                  publish_locked (std::move (node), shared_spot_gate () ? &continuation : nullptr,
                                  &item, on_wake_rejected, std::move (gate_producer));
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
                  auto settled = accept_application_locked (lane.queue.back (), tail_blocks);
                  if (settled.first)
                      settled.first ();
                  if (settled.second)
                      settled.second ();
              },
              nullptr, &item);
            const auto rollback = [&] {
                mutate_fifo_locked (lane, [&] { lane.queue.pop_back (); }, &lane.queue.back ());
                retire_work_locked (lane, 1, bytes);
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
    }
    catch (...) {
        if (gate_producer.owns_lock ())
            gate_producer.unlock ();
        if (owns_shared_gate () && producer.owns_lock ())
            producer.unlock ();
        throw;
    }
    if (shared_spot_gate ()) {
        producer.unlock ();
        std::exception_ptr primary;
        const auto &settlement_name = admitted_turn->_name;
        settle_application_owned (settlement_name, primary,
                                  [release = std::exchange (released.first, {})] () mutable {
                                      if (release)
                                          release ();
                                  });
        settle_application_owned (settlement_name, primary,
                                  [release = std::exchange (released.second, {})] {
                                      if (release)
                                          release ();
                                  });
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
    const bool ready =
      next != _application.queue.end ()
      && (!next->application_record || next->application_record->admission.ready ())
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
    entry.submission_id = item.submission_id;
    entry.turn = item.turn;
    entry.cancel = std::move (item.cancel);
    entry.cancel_requested = item.cancel_requested;
    item.cancel = {};
}

serial_work_lane_t
serial_execution_queue_t::select_next_lane_locked (bool application_ready) noexcept
{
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

std::optional<serial_execution_queue_t::work_item_t>
serial_execution_queue_t::take_next_locked (std::optional<serial_work_lane_t> forced_lane)
{
    const auto application = next_application_locked ();
    const auto selected_lane = forced_lane.value_or (select_next_lane_locked (application.ready));
    const auto lifecycle_next = next_lifecycle_locked ();
    const bool ready =
      selected_lane == serial_work_lane_t::application ? application.ready
      : _suspended_lifecycle
        ? bool (_suspended_lifecycle->work) || bool (_suspended_lifecycle->suspended_completion)
        : lifecycle_next != _lifecycle.queue.end ();
    if (!ready)
        return std::nullopt;
    work_item_t item;
    if (selected_lane == serial_work_lane_t::lifecycle && _suspended_lifecycle) {
        item = std::move (*_suspended_lifecycle);
        _suspended_lifecycle.reset ();
    } else {
        auto &queue = lane_locked (selected_lane).queue;
        const auto next =
          selected_lane == serial_work_lane_t::lifecycle ? lifecycle_next : application.next;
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
        if (application.ready && _lifecycle_streak >= _options.lifecycle_burst_limit)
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
    const auto lane = actor->select_next_lane_locked (actor->next_application_locked ().ready);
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

void serial_execution_queue_t::execute_actor_head (work_item_t spot_item)
{
    auto actor = spot_item.actor_mailbox;
    auto spot_turn = spot_item.turn;
    const auto lane = spot_item.lane;
    // Take the Actor claim only after the shared gate confirms execution.
    spot_item.work = [this, actor, spot_turn, lane] (auto spot_complete) mutable {
        actor->import_publications ();
        if (!actor->has_ready_locked ()) {
            spot_complete ([] {});
            return;
        }
        auto taken =
          actor->select_next_lane_locked (actor->next_application_locked ().ready) == lane
            ? actor->take_next_locked (lane)
            : std::nullopt;
        if (!taken) {
            spot_complete ([this, actor] { connect_actor_head (actor); });
            return;
        }
        auto actor_item = std::make_shared<work_item_t> (std::move (*taken));
        actor_item->completion = {};
        ++actor->_active;
        actor->_active_lane = actor_item->lane;
        actor->_active_bytes = actor_item->byte_cost;
        if (actor_item->suspended_completion) {
            actor->complete_one (actor_item->name, std::move (*actor_item->suspended_completion));
            spot_complete ([] {});
            return;
        }
        auto actor_turn = actor_item->turn;
        if (actor_item->lane == serial_work_lane_t::lifecycle) {
            detail::serial_turn_scope_t scope (actor_turn);
            actor_item->work ([actor_turn] (std::function<void ()> finish) {
                (void) actor_turn->complete (std::move (finish));
            });
            if (!actor_turn->released ())
                actor->suspend_lifecycle (std::move (*actor_item));
            spot_complete ([] {});
            return;
        }
        actor_turn->link_handler (spot_turn);
        spot_turn->link_handler (actor_turn);
        actor_item->work ([spot_complete = std::move (spot_complete),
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
        });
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
    {
        std::lock_guard<std::mutex> lock (_mutex);
        _drain_scheduled = false;
        if (_active != 0) {
            // complete_one owns the next inline claim or clears _draining and schedules it.
            _draining = true;
            return;
        }
        auto next = take_next_locked ();
        if (!next) {
            _draining = false;
            _claim_started_at.reset ();
            if (_active == 0)
                _empty.notify_all ();
            return;
        }
        _draining = true;
        item = std::move (*next);
        ++_active;
        _active_lane = item.lane;
        _active_bytes = item.byte_cost;
    }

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
    item.completion = {};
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
        item.work ([weak_turn = std::weak_ptr<serial_turn_handle_impl_t> (turn)] (
                     std::function<void ()> completion) mutable {
            if (auto active = weak_turn.lock ()) {
                if (active->is_resume ())
                    active->complete_resume (std::move (completion));
                else
                    (void) active->complete (std::move (completion));
            }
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
    if (_suspended_lifecycle && _suspended_lifecycle->turn == turn) {
        _suspended_lifecycle->work = [work = std::move (work)] (auto) mutable { work (); };
        (void) schedule_drain_locked ({});
        return true;
    }
    if (_active_lane == serial_work_lane_t::lifecycle && current_turn_locked ()
        && current_turn_locked ()->turn == turn && !turn->released ()) {
        current_turn_locked ()->ready_continuation = [work = std::move (work)] (auto) mutable {
            work ();
        };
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
        if (_suspended_lifecycle && _suspended_lifecycle->turn == turn) {
            _suspended_lifecycle->suspended_completion = std::move (completion);
            (void) schedule_drain_locked ({});
            return;
        }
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
        (void) prepare_application_head_owned ();
        const bool claim_expired =
          _options.owner_time_budget.count () != 0 && _claim_started_at
          && std::chrono::steady_clock::now () - *_claim_started_at >= _options.owner_time_budget;
        const bool inline_claim = allow_inline_claim && !claim_expired;
        std::optional<work_item_t> next;
        if (inline_claim)
            next = take_next_locked ();
        if (next) {
            _draining = true;
            next_item = std::move (*next);
            ++_active;
            _active_lane = next_item.lane;
            _active_bytes = next_item.byte_cost;
            execute_next = true;
        } else if (!inline_claim && has_ready_locked ()) {
            _draining = false;
            if (claim_expired)
                _claim_started_at.reset ();
            schedule_drain_locked ({});
        } else {
            _draining = false;
            _claim_started_at.reset ();
            if (_active == 0)
                _empty.notify_all ();
        }
    }
    if (claim.owns_lock ())
        claim.unlock ();
    if (execute_next)
        execute_item (std::move (next_item));
}

} // namespace zlink::framework::runtime
