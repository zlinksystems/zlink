/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/errors/result.hpp>
#include <zlink/framework/detail/runtime/dispatch/application_job_context.hpp>
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
#include <zlink/framework/detail/infrastructure_wait_context.hpp>
#endif

#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
#include <zlink/framework/detail/test_creation_probe.hpp>
#endif

#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>

namespace zlink::framework
{

template <typename T> class task_t;
template <typename T> class request_task_t;
template <typename T> class task_completion_source_t;

class completion_owner_t
{
  public:
    completion_owner_t ();
    completion_owner_t (const completion_owner_t &) = delete;
    completion_owner_t &operator= (const completion_owner_t &) = delete;
    completion_owner_t (completion_owner_t &&) = delete;
    completion_owner_t &operator= (completion_owner_t &&) = delete;
    ~completion_owner_t () noexcept;
    void close ();

  private:
    std::shared_ptr<void> _state;
};

namespace detail
{

// A scheduler can reject without consuming work, allowing its caller to fall back.
using task_scheduler_t = std::function<void (std::function<void ()> &&)>;

inline constexpr char registered_execution_context_shutting_down_message[] =
  "registered execution context is shutting down";

// Returns a late-bound handoff to the host-owned coroutine executor. Pending
// binding operations own no executor lifetime; invocation and post admission
// are serialized with host shutdown.
class completion_dispatcher_t;
using completion_dispatcher_borrow_t = std::shared_ptr<completion_dispatcher_t>;
task_scheduler_t capture_runtime_native_continuation_scheduler (
  completion_dispatcher_borrow_t *dispatcher = nullptr);
task_scheduler_t capture_runtime_scope_exit_scheduler ();
// Identifies the completion delivery scope and its drain owner; reuse is
// checked separately.
const void *current_completion_owner () noexcept;
bool can_reuse_completion_turn (bool known_runtime_worker = false,
                                const void *caller_job = nullptr,
                                bool caller_owned_turn = false) noexcept;
completion_dispatcher_borrow_t borrow_completion_dispatcher ();
void dispatch_completion (std::function<void ()> work,
                          bool inline_allowed = false,
                          const void *owner = nullptr,
                          completion_dispatcher_borrow_t dispatcher = {});
class task_wait_registration_t;
// Names one wait of a registration that later waits reuse.
using wait_number_t = std::uint64_t;
void dispatch_completion (const std::shared_ptr<task_wait_registration_t> &waiter,
                          wait_number_t wait,
                          std::shared_ptr<void> lifetime,
                          bool inline_allowed,
                          completion_dispatcher_borrow_t dispatcher);
inline bool dispatch_shutdown_fallback (std::function<void ()> &work,
                                        const std::stop_token &wait_owner,
                                        bool inline_allowed,
                                        completion_dispatcher_borrow_t dispatcher = {})
{
    if (wait_owner.stop_possible () || !work)
        return false;
    try {
        dispatch_completion (std::move (work), inline_allowed, nullptr, std::move (dispatcher));
        return true;
    }
    catch (const framework_exception_t &error) {
        if (error.kind () != framework_error_kind_t::shutting_down)
            throw;
        return false;
    }
}
void ensure_blocking_submit_allowed ();
std::stop_token current_wait_owner ();
std::stop_token exchange_wait_owner (std::stop_token token);
// True while this thread runs a Location Store chain for an infrastructure
// wait. Its continuations stay off the handler executor (execution gate §13).
bool current_infrastructure_wait () noexcept;
bool exchange_infrastructure_wait (bool value) noexcept;

struct runtime_execution_hooks_t
{
    completion_dispatcher_borrow_t (*borrow_dispatcher) ();
    task_scheduler_t (*capture_scheduler) (completion_dispatcher_borrow_t *);
    task_scheduler_t (*capture_scope_exit_scheduler) ();
    void (*ensure_blocking_allowed) ();
};

void set_runtime_execution_hooks (const runtime_execution_hooks_t *hooks) noexcept;


struct serial_resume_failure_t
{
    framework_error_kind_t kind;
    std::string message;
};

void set_serial_resume_failure (framework_error_kind_t kind, std::string message);
std::optional<serial_resume_failure_t> take_serial_resume_failure ();

class deferred_barrier_t
{
  public:
    using async_completion_t = std::function<void (result_t<void>)>;
    using async_work_t = std::function<void (async_completion_t)>;

    virtual ~deferred_barrier_t () = default;
    virtual result_t<void> activate (std::function<void ()> work) = 0;
    // The barrier owns the serial turn until `complete` is invoked.  This is
    // used by deferred Actor operations whose transport tail is asynchronous.
    virtual result_t<void> activate_async (async_work_t work) = 0;
    // Run a phase of the reserved lifecycle operation without releasing its turn.
    virtual task_t<void> run (std::function<task_t<void> ()> work) = 0;
    virtual task_t<void> terminal () = 0;
    virtual void cancel () noexcept = 0;
};

using deferred_barrier_reserver_t = std::function<result_t<std::shared_ptr<deferred_barrier_t>> ()>;

class serial_turn_t
{
  public:
    virtual ~serial_turn_t () = default;
    virtual bool release () = 0;
    virtual bool released () const = 0;
    virtual std::stop_token wait_cancellation () const { return {}; }
    virtual void cancel_waits () noexcept {}
    virtual task_scheduler_t resume_scheduler () = 0;
    virtual bool belongs_to (const void *owner) const noexcept = 0;
    // True for a turn released from the previous handler's after-active
    // phase. It still owns the serial queue, but it is no longer the handler
    // turn for lifecycle fences such as relocation readiness.
    virtual bool is_after_active_phase () const noexcept = 0;
    virtual bool allows_yield () const noexcept = 0;
    // Execution gate §3: admission belongs to this turn, before submission.
    virtual bool claim_yield () = 0;
    virtual result_t<void> defer (std::function<task_t<void> ()> work,
                                  std::function<void ()> cancel = {},
                                  std::shared_ptr<deferred_barrier_t> barrier = {}) = 0;
    virtual void cancel_deferred () noexcept = 0;
    virtual bool finish_handler (std::function<void ()> completion, bool succeeded) = 0;
};

std::shared_ptr<serial_turn_t> capture_current_serial_turn ();
std::shared_ptr<serial_turn_t> exchange_current_serial_turn (std::shared_ptr<serial_turn_t> turn);

class serial_turn_scope_t
{
  public:
    explicit serial_turn_scope_t (std::shared_ptr<serial_turn_t> turn) :
        _previous (exchange_current_serial_turn (std::move (turn)))
    {
    }

    ~serial_turn_scope_t () { (void) exchange_current_serial_turn (std::move (_previous)); }

    serial_turn_scope_t (const serial_turn_scope_t &) = delete;
    serial_turn_scope_t &operator= (const serial_turn_scope_t &) = delete;

  private:
    std::shared_ptr<serial_turn_t> _previous;
};

inline task_scheduler_t held_serial_turn_scheduler (std::shared_ptr<serial_turn_t> turn)
{
    return [turn = std::move (turn)] (std::function<void ()> work) mutable {
        serial_turn_scope_t scope (turn);
        if (work) {
            work ();
        }
    };
}

inline std::shared_ptr<serial_turn_t> current_held_serial_turn ()
{
    auto turn = capture_current_serial_turn ();
    return turn && !turn->released () ? turn : nullptr;
}

// The handoff that keeps a task await in the current, unreleased turn. The
// wait registration restores the turn it captured, so the handoff only runs
// the continuation where the completion lands.
inline task_scheduler_t held_serial_turn_await_scheduler ()
{
    if (!current_held_serial_turn ())
        return {};
    return [] (std::function<void ()> work) {
        if (work)
            work ();
    };
}

// Execution gate §3·§4: a Yield releases the turn only where the handler
// suspends, and the continuation then always enters a new turn of the same
// queue. A turn that cannot be released is no longer the caller's.
inline task_scheduler_t release_serial_turn_for_resume (serial_turn_t &turn)
{
    return turn.release () ? turn.resume_scheduler () : task_scheduler_t{};
}

inline bool current_serial_turn_allows_yield ()
{
    const auto turn = capture_current_serial_turn ();
    return turn && !turn->released () && turn->allows_yield ();
}

inline result_t<void> defer_current_serial_turn (std::function<task_t<void> ()> work,
                                                 std::function<void ()> cancel = {},
                                                 std::shared_ptr<deferred_barrier_t> barrier = {})
{
    auto turn = capture_current_serial_turn ();
    if (!turn || turn->released ()) {
        return result_t<void>::failure (framework_error_kind_t::not_configured,
                                        "Actor join defer requires an open Framework handler turn");
    }
    return turn->defer (std::move (work), std::move (cancel), std::move (barrier));
}


/* 코루틴 일시 중단 중 실행 문맥 전달(flow-correlation MFLOW-EXT-014).
 * Framework 라이브러리가 hook 쌍을 원자적으로 등록한다. 재개 범위가 끝나면
 * 이전 문맥을 복원하며, hook이 없으면 application job 문맥만 전달한다. */
struct ambient_context_hooks_t
{
    std::shared_ptr<void> (*capture) ();
    std::shared_ptr<void> (*enter) (const std::shared_ptr<void> &);
};

const ambient_context_hooks_t *current_ambient_context_hooks () noexcept;
void set_ambient_context_hooks (const ambient_context_hooks_t *hooks) noexcept;

struct ambient_context_snapshot_t
{
    std::shared_ptr<void> state;
    const void *application_job = nullptr;
    std::stop_token wait_owner;
    bool infrastructure_wait = false;
};

// Extend the existing resume guard with the application job context. The
// pointer is independent of optional tracing and needs no allocation.
class ambient_context_scope_t
{
  public:
    ambient_context_scope_t (std::shared_ptr<void> state,
                             const void *application_job,
                             std::stop_token wait_owner = {},
                             bool inherit_invocation = true,
                             bool infrastructure_wait = false) :
        _state (std::move (state)),
        _previous_application_job (application_job_context_t::current ()),
        _previous_wait_owner (exchange_wait_owner (
          inherit_invocation && !wait_owner.stop_possible () ? current_wait_owner () : wait_owner)),
        _previous_infrastructure_wait (exchange_infrastructure_wait (infrastructure_wait))
    {
        // A callback captured outside a job may run inline inside a handler.
        // An absent captured context must not erase that physical invocation.
        application_job_context_t::exchange (inherit_invocation && application_job == nullptr
                                               ? _previous_application_job
                                               : application_job);
    }

    ~ambient_context_scope_t ()
    {
        application_job_context_t::exchange (_previous_application_job);
        exchange_wait_owner (std::move (_previous_wait_owner));
        exchange_infrastructure_wait (_previous_infrastructure_wait);
    }

    ambient_context_scope_t (const ambient_context_scope_t &) = delete;
    ambient_context_scope_t &operator= (const ambient_context_scope_t &) = delete;

  private:
    std::shared_ptr<void> _state;
    const void *_previous_application_job;
    std::stop_token _previous_wait_owner;
    bool _previous_infrastructure_wait;
};

inline ambient_context_snapshot_t capture_ambient_context ()
{
    const auto *hooks = current_ambient_context_hooks ();
    return {hooks != nullptr ? hooks->capture () : nullptr, application_job_context_t::current (),
            current_wait_owner (), current_infrastructure_wait ()};
}

inline ambient_context_scope_t enter_ambient_context (const ambient_context_snapshot_t &snapshot,
                                                      bool inherit_invocation = true)
{
    const auto *hooks = current_ambient_context_hooks ();
    return {hooks != nullptr && snapshot.state ? hooks->enter (snapshot.state) : nullptr,
            snapshot.application_job, snapshot.wait_owner, inherit_invocation,
            snapshot.infrastructure_wait};
}

// Native binding awaitables can ask the active Framework promise for this
// handoff. It carries only the currently-held serial turn and ambient context;
// admission retry/readiness remains owned by the binding.
inline task_scheduler_t capture_native_continuation_scheduler ()
{
    auto held_turn = current_held_serial_turn ();
    const bool inline_allowed = held_turn != nullptr || current_infrastructure_wait ();
    task_scheduler_t turn_scheduler =
      held_turn ? held_serial_turn_scheduler (std::move (held_turn)) : task_scheduler_t{};
    completion_dispatcher_borrow_t dispatcher{};
    task_scheduler_t runtime_scheduler =
      capture_runtime_native_continuation_scheduler (&dispatcher);
    auto ambient = capture_ambient_context ();
    if (!dispatcher)
        dispatcher = borrow_completion_dispatcher ();
    return [dispatcher = std::move (dispatcher), turn_scheduler = std::move (turn_scheduler),
            runtime_scheduler = std::move (runtime_scheduler), ambient = std::move (ambient),
            inline_allowed] (std::function<void ()> work) mutable {
        auto resume = [ambient, work = std::move (work)] () mutable {
            const auto ambient_guard = enter_ambient_context (ambient);
            if (work)
                work ();
        };
        std::function<void ()> dispatch = [turn_scheduler, resume = std::move (resume)] () mutable {
            if (turn_scheduler) {
                turn_scheduler (std::move (resume));
            } else {
                resume ();
            }
        };
        if (runtime_scheduler) {
            try {
                runtime_scheduler (std::move (dispatch));
                return;
            }
            catch (const framework_exception_t &error) {
                if (error.kind () != framework_error_kind_t::shutting_down
                    || !dispatch_shutdown_fallback (dispatch, ambient.wait_owner, inline_allowed,
                                                    dispatcher))
                    throw;
                return;
            }
        }
        dispatch_completion (std::move (dispatch), inline_allowed, nullptr, dispatcher);
    };
}

// A registration settles only when resumption starts or its execution owner
// cancels it. A queued result delivery therefore cannot revive a stopped turn.
//
// A coroutine reuses one registration for all its waits, so whoever ends a wait
// may hand the registration to the next one at once. Once a wait is listed or
// handed to a delivery, only the side that claims it touches the registration
// outside the owning state's mutex; everyone else names the wait by number.
struct request_task_access_t;
template <typename T> class task_shared_state_t;

class task_wait_registration_t
{
  public:
    task_wait_registration_t () = default;

    task_wait_registration_t (std::coroutine_handle<> handle, task_scheduler_t scheduler) :
        task_wait_registration_t (
          [handle] (bool cancelled, const ambient_context_snapshot_t &ambient) {
              const auto ambient_guard = enter_ambient_context (ambient, false);
              if (cancelled)
                  set_serial_resume_failure (framework_error_kind_t::shutting_down,
                                             registered_execution_context_shutting_down_message);
              handle.resume ();
              if (cancelled)
                  (void) take_serial_resume_failure ();
          },
          std::move (scheduler))
    {
    }

    task_wait_registration_t (std::function<void (bool, const ambient_context_snapshot_t &)> work,
                              task_scheduler_t explicit_scheduler) :
        _work (std::move (work))
    {
        prepare_context (std::move (explicit_scheduler));
    }

    void prepare (std::coroutine_handle<> handle, task_scheduler_t scheduler)
    {
        // Joins an owner stop callback of the previous wait that is still running.
        _cancellation.reset ();
        _wait.store (number_of (_wait.load (std::memory_order_relaxed)) + wait_step,
                     std::memory_order_release);
        _work = [handle] (bool cancelled, const ambient_context_snapshot_t &ambient) {
            const auto ambient_guard = enter_ambient_context (ambient, false);
            if (cancelled)
                set_serial_resume_failure (framework_error_kind_t::shutting_down,
                                           registered_execution_context_shutting_down_message);
            handle.resume ();
            if (cancelled)
                (void) take_serial_resume_failure ();
        };
        prepare_context (std::move (scheduler));
    }

  private:
    void prepare_context (task_scheduler_t explicit_scheduler)
    {
        _scheduler = std::move (explicit_scheduler);
        _turn = capture_current_serial_turn ();
        _ambient = capture_ambient_context ();
        // Completion owners place the caller's turn (hot path E5 and state
        // lane scope exit). Internal task wrappers propagate that result in
        // the same turn. Explicit scope-exit and Yield schedulers own their
        // handoff (execution gate §3·§4).
        const bool turn_released = _turn && _turn->released ();
        if (turn_released)
            _turn.reset ();
        if (_turn)
            _ambient.wait_owner = _turn->wait_cancellation ();
        auto runtime_scheduler =
          capture_runtime_native_continuation_scheduler (&_completion_dispatcher);
        if (!_scheduler && !turn_released)
            _scheduler = std::move (runtime_scheduler);
        if (!_completion_dispatcher)
            _completion_dispatcher = borrow_completion_dispatcher ();
    }

  public:
    bool has_wait_owner () const noexcept { return _ambient.wait_owner.stop_possible (); }

    void bind_owner (const std::shared_ptr<task_wait_registration_t> &self,
                     std::weak_ptr<void> state,
                     bool (*cleanup) (const std::shared_ptr<void> &, task_wait_registration_t *))
    {
        if (_ambient.wait_owner.stop_possible ())
            _cancellation.emplace (_ambient.wait_owner,
                                   cancellation_t{self, std::move (state), cleanup});
    }

    struct delivery_t
    {
        wait_number_t wait;
        task_scheduler_t scheduler;
        completion_dispatcher_borrow_t dispatcher;
        bool inline_allowed;
    };

  private:
    enum phase_t : wait_number_t
    {
        // The registering thread still writes the registration.
        preparing,
        // Listed by the state; every change happens under its mutex.
        waiting,
        // One delivery was taken; a rejected one is listed again until its owner stops.
        delivering,
        // Resumption started; the registration belongs to the resumed side.
        claimed,
        phase_mask = 3
    };
    // While preparing: the registering thread must cancel instead of listing the
    // wait. When claimed: the owner stop claimed it.
    static constexpr wait_number_t stop_requested = 4;
    static constexpr wait_number_t wait_step = 8;

    static constexpr wait_number_t number_of (wait_number_t value) noexcept
    {
        return value & ~(wait_step - 1);
    }

    bool undelivered () const noexcept
    {
        return (_wait.load (std::memory_order_acquire) & phase_mask) == waiting;
    }

    bool change (wait_number_t from, wait_number_t to) noexcept
    {
        return _wait.compare_exchange_strong (from, to, std::memory_order_acq_rel,
                                              std::memory_order_acquire);
    }

    // The registering thread's last write, under the state's mutex. Returns false
    // when the owner already stopped: the wait is then claimed for cancellation.
    bool finish_preparing () noexcept
    {
        const auto wait = number_of (_wait.load (std::memory_order_relaxed));
        if (!_cancellation) {
            _wait.store (wait | waiting, std::memory_order_release);
            return true;
        }
        if (change (wait | preparing, wait | waiting))
            return true;
        _wait.store (wait | claimed | stop_requested, std::memory_order_release);
        return false;
    }

    // The state extracts the only delivery while holding its mutex.
    delivery_t take_delivery () noexcept
    {
        const auto wait = number_of (_wait.load (std::memory_order_relaxed));
        _wait.store (wait | delivering, std::memory_order_release);
        // A scheduler places the work itself and needs the dispatcher only when it rejects.
        auto dispatcher = _scheduler ? completion_dispatcher_borrow_t{} : _completion_dispatcher;
        return {wait, std::move (_scheduler), std::move (dispatcher),
                _ambient.infrastructure_wait || _turn != nullptr};
    }

    // An owner stop that arrives while the wait is prepared is only recorded. It
    // may run inside bind_owner, so it takes no lock.
    bool defer_stop () noexcept
    {
        const auto value = _wait.load (std::memory_order_acquire);
        return (value & phase_mask) == preparing && change (value, value | stop_requested);
    }

    bool claim_for_stop () noexcept
    {
        const auto value = _wait.load (std::memory_order_acquire);
        return (value & phase_mask) != claimed
               && change (value, number_of (value) | claimed | stop_requested);
    }

    void resume (wait_number_t wait, bool cancelled) noexcept
    {
        if (change (wait | delivering, wait | claimed))
            resume_claimed (cancelled);
    }

    void resume_claimed (bool cancelled) noexcept
    {
        if (cancelled)
            _scheduler = {};
        // A registration restores only a turn it still owned when it was made.
        // Otherwise the continuation keeps the turn its delivery runs in, such
        // as the new queue turn a Yield resumes in (execution gate §3·§4).
        auto turn = std::move (_turn);
        std::optional<serial_turn_scope_t> turn_guard;
        if (turn)
            turn_guard.emplace (turn);
        auto work = std::move (_work);
        work (cancelled, _ambient);
    }

    // Wait number, stop flag and phase.
    std::atomic<wait_number_t> _wait{preparing};
    std::function<void (bool, const ambient_context_snapshot_t &)> _work;
    task_scheduler_t _scheduler;
    std::shared_ptr<serial_turn_t> _turn;
    ambient_context_snapshot_t _ambient;
    completion_dispatcher_borrow_t _completion_dispatcher{};
    struct cancellation_t
    {
        std::weak_ptr<task_wait_registration_t> waiter;
        std::weak_ptr<void> state;
        bool (*cleanup) (const std::shared_ptr<void> &, task_wait_registration_t *);
        void operator() () const noexcept
        {
            if (auto self = waiter.lock ()) {
                if (auto owner = state.lock ()) {
                    if (cleanup (owner, self.get ()))
                        self->resume_claimed (true);
                } else if (self->claim_for_stop ())
                    self->resume_claimed (true);
            }
        }
    };
    std::optional<std::stop_callback<cancellation_t>> _cancellation;

    std::shared_ptr<task_wait_registration_t> _next;

    friend void dispatch_completion (const std::shared_ptr<task_wait_registration_t> &,
                                     wait_number_t,
                                     std::shared_ptr<void>,
                                     bool,
                                     completion_dispatcher_borrow_t);
    template <typename> friend class task_shared_state_t;
};

template <typename T>
class task_shared_state_t : public std::enable_shared_from_this<task_shared_state_t<T>>
{
    struct callback_t
    {
        virtual ~callback_t ()
        {
            while (next) {
                auto removed = std::move (next);
                next = std::move (removed->next);
            }
        }
        virtual void invoke (const result_t<T> &) = 0;
        std::unique_ptr<callback_t> next;
    };
    template <typename TCallback> struct terminal_callback_t final : callback_t
    {
        terminal_callback_t (TCallback callback, ambient_context_snapshot_t snapshot) :
            callback (std::move (callback)),
            ambient (std::move (snapshot)),
            owner (capture_current_serial_turn ())
        {
        }
        void invoke (const result_t<T> &result) override
        {
            const auto ambient_guard = enter_ambient_context (ambient);
            callback (result);
        }
        TCallback callback;
        ambient_context_snapshot_t ambient;
        std::shared_ptr<serial_turn_t> owner;
    };

  public:
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
    task_shared_state_t ()
    {
        test_creation_probe::shared_states.fetch_add (1, std::memory_order_relaxed);
    }
#else
    task_shared_state_t () = default;
#endif
    explicit task_shared_state_t (result_t<T> result) :
        _owned_result (std::move (result)), _result (std::addressof (*_owned_result))
    {
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        test_creation_probe::shared_states.fetch_add (1, std::memory_order_relaxed);
#endif
    }

    virtual ~task_shared_state_t () = default;

    // Embedded request stages alias the request allocation. Ordinary tasks keep
    // the shared ownership established by their own allocation.
    virtual std::shared_ptr<task_shared_state_t> shared_from_this ()
    {
        return std::enable_shared_from_this<task_shared_state_t>::shared_from_this ();
    }
    virtual std::weak_ptr<task_shared_state_t> weak_from_this () noexcept
    {
        return std::enable_shared_from_this<task_shared_state_t>::weak_from_this ();
    }

    bool complete (result_t<T> result) { return complete_owned (std::move (result)); }

  protected:
    bool complete_owned (result_t<T> &&result)
    {
        return complete_with (
          [&] { return std::addressof (_owned_result.emplace (std::move (result))); });
    }

    // Embedded request stages may share a terminal result when their common owner
    // outlives every handle to either stage.
    bool complete_borrowed (const result_t<T> &result)
    {
        return complete_with ([&] { return std::addressof (result); });
    }

  private:
    template <typename Store> bool complete_with (Store store)
    {
        std::optional<taken_continuation_t> continuation;
        std::unique_ptr<callback_t> terminal_callbacks;
        auto self = this->shared_from_this ();
        {
            std::lock_guard lock (_mutex);
            if (_result) {
                return false;
            }
            _result = store ();
            continuation = take_continuation_unlocked ();
            terminal_callbacks = std::move (_terminal_callbacks);
            _terminal_callbacks_tail = nullptr;
        }
        _ready.notify_all ();
        // Internal delivery defects terminate; the first result is already fixed.
        [&] () noexcept {
            publish_terminal (*_result);
            for (auto *callback = terminal_callbacks.get (); callback;
                 callback = callback->next.get ()) {
                callback->invoke (*_result);
            }
            // The others stay listed: an owner stop may end them while this one runs.
            while (continuation) {
                deliver (continuation->registration, self, std::move (continuation->delivery));
                const bool more = continuation->more;
                // Released outside the mutex: a stop callback it joins may need the mutex.
                continuation.reset ();
                if (more) {
                    std::lock_guard lock (_mutex);
                    continuation = take_continuation_unlocked ();
                }
            }
        }();
        return true;
    }

  public:
    bool is_ready () const
    {
        std::lock_guard lock (_mutex);
        return _result != nullptr;
    }

    void set_continuation (const std::shared_ptr<task_wait_registration_t> &registration)
    {
        const auto self = this->shared_from_this ();
        if (registration->has_wait_owner ())
            bind_wait_owner (registration, registration, this->weak_from_this ());
        registered_t registered;
        {
            std::lock_guard lock (_mutex);
            registered = register_unlocked (registration);
        }
        settle_registered (registration, self, std::move (registered));
    }

    const result_t<T> &result ()
    {
        std::unique_lock lock (_mutex);
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
        check_infrastructure_wait (_result != nullptr, "task/result");
#endif
        _ready.wait (lock, [&] { return _result != nullptr; });
        return *_result;
    }

    // The caller already owns a state constructed with its terminal result.
    const result_t<T> &ready_result () const noexcept { return *_result; }

    std::optional<result_t<T>> result_for (std::chrono::milliseconds timeout,
                                           std::stop_token cancellation = {})
    {
        std::stop_callback wake_waiter (cancellation, [this] { _ready.notify_all (); });
        std::unique_lock lock (_mutex);
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
        if (timeout > std::chrono::milliseconds::zero ())
            check_infrastructure_wait (_result != nullptr || cancellation.stop_requested (),
                                       "task/result_for");
#endif
        if (!_ready.wait_for (lock, timeout,
                              [&] { return _result != nullptr || cancellation.stop_requested (); })
            || !_result)
            return std::nullopt;
        return *_result;
    }

    template <typename TCallback>
    void on_completed (TCallback callback, task_scheduler_t scheduler = {})
    {
        const auto self = this->shared_from_this ();
        std::shared_ptr<task_wait_registration_t> registration;
        registered_t registered;
        {
            std::lock_guard lock (_mutex);
            if (!_result) {
                struct observer_t
                {
                    observer_t (std::weak_ptr<task_shared_state_t<T>> owner,
                                TCallback callback,
                                task_scheduler_t scheduler) :
                        owner (std::move (owner)),
                        callback (std::move (callback)),
                        registration (
                          [this] (bool cancelled, const ambient_context_snapshot_t &ambient) {
                              auto owner = std::move (this->owner);
                              auto reset_callback = [] (std::optional<TCallback> *callback) {
                                  callback->reset ();
                              };
                              std::unique_ptr<std::optional<TCallback>, decltype (reset_callback)>
                                callback_lifetime (&this->callback, reset_callback);
                              const auto ambient_guard = enter_ambient_context (ambient);
                              assert (this->callback.has_value ());
                              if (cancelled) {
                                  const auto failure = result_t<T>::failure (
                                    framework_error_kind_t::shutting_down,
                                    registered_execution_context_shutting_down_message);
                                  (*this->callback) (failure);
                              } else if (auto self = owner.lock ())
                                  (*this->callback) (*self->_result);
                          },
                          std::move (scheduler))
                    {
                    }
                    observer_t (const observer_t &) = delete;
                    observer_t &operator= (const observer_t &) = delete;
                    observer_t (observer_t &&) = delete;
                    observer_t &operator= (observer_t &&) = delete;
                    std::weak_ptr<task_shared_state_t<T>> owner;
                    std::optional<TCallback> callback;
                    // Destroy the stop registration before its callable captures.
                    task_wait_registration_t registration;
                };
                auto observer =
                  std::make_shared<observer_t> (self, std::move (callback), std::move (scheduler));
                registration =
                  std::shared_ptr<task_wait_registration_t> (observer, &observer->registration);
                if (registration->has_wait_owner ())
                    bind_wait_owner (registration, registration, this->weak_from_this ());
                registered = register_unlocked (registration);
            }
        }
        if (registration) {
            settle_registered (registration, self, std::move (registered));
            return;
        }
        auto invoke = [self, callback = std::move (callback),
                       ambient = capture_ambient_context ()] () mutable noexcept {
            const auto ambient_guard = enter_ambient_context (ambient);
            callback (*self->_result);
        };
        [&] () noexcept {
            if (scheduler)
                scheduler (std::move (invoke));
            else
                invoke ();
        }();
    }

    template <typename TCallback> void on_terminal (TCallback callback)
    {
        auto snapshot = capture_ambient_context ();
        {
            std::lock_guard lock (_mutex);
            if (!_result) {
                auto terminal = std::make_unique<terminal_callback_t<TCallback>> (
                  std::move (callback), std::move (snapshot));
                auto *tail = terminal.get ();
                if (_terminal_callbacks_tail)
                    _terminal_callbacks_tail->next = std::move (terminal);
                else
                    _terminal_callbacks = std::move (terminal);
                _terminal_callbacks_tail = tail;
                return;
            }
        }
        [&] () noexcept {
            const auto ambient_guard = enter_ambient_context (snapshot);
            callback (*_result);
        }();
    }

  private:
    struct registered_t
    {
        bool stopped = false;
        std::optional<task_wait_registration_t::delivery_t> delivery;
    };

    // Ends the registering thread's preparation. The owner stop is bound before,
    // so nothing of this wait is written after it can be claimed.
    registered_t
    register_unlocked (const std::shared_ptr<task_wait_registration_t> &registration) noexcept
    {
        if (!registration->finish_preparing ())
            return {true, {}};
        if (_result)
            return {false, registration->take_delivery ()};
        append_continuation_unlocked (registration);
        return {};
    }

    void settle_registered (const std::shared_ptr<task_wait_registration_t> &registration,
                            const std::shared_ptr<task_shared_state_t<T>> &self,
                            registered_t registered) noexcept
    {
        if (registered.stopped)
            registration->resume_claimed (true);
        else if (registered.delivery)
            deliver (registration, self, std::move (*registered.delivery));
    }

    struct taken_continuation_t
    {
        std::shared_ptr<task_wait_registration_t> registration;
        task_wait_registration_t::delivery_t delivery;
        bool more;
    };

    // Rejected deliveries are listed behind every wait still to be delivered.
    bool has_undelivered_unlocked () const noexcept
    {
        return _continuations_head && _continuations_head->undelivered ();
    }

    std::optional<taken_continuation_t> take_continuation_unlocked () noexcept
    {
        if (!has_undelivered_unlocked ())
            return {};
        auto registration = std::move (_continuations_head);
        _continuations_head = std::move (registration->_next);
        if (!_continuations_head)
            _continuations_tail = nullptr;
        auto delivery = registration->take_delivery ();
        return taken_continuation_t{std::move (registration), std::move (delivery),
                                    has_undelivered_unlocked ()};
    }

    // Runs with the only delivery of one wait. After the hand-off the registration
    // may already serve the next wait, so a rejection is judged under the mutex.
    void deliver (const std::shared_ptr<task_wait_registration_t> &registration,
                  std::shared_ptr<void> lifetime,
                  task_wait_registration_t::delivery_t delivery) noexcept
    {
        const auto wait = delivery.wait;
        std::function<void ()> resume;
        try {
            if (delivery.scheduler) {
                resume = [registration, wait, lifetime = std::move (lifetime)] {
                    registration->resume (wait, false);
                };
                delivery.scheduler (std::move (resume));
            } else {
                dispatch_completion (registration, wait, std::move (lifetime),
                                     delivery.inline_allowed, std::move (delivery.dispatcher));
            }
        }
        catch (const framework_exception_t &error) {
            if (error.kind () != framework_error_kind_t::shutting_down)
                std::terminate ();
            {
                std::lock_guard lock (_mutex);
                const auto value = registration->_wait.load (std::memory_order_acquire);
                // The scheduler ran the work and failed.
                if (value == (wait | task_wait_registration_t::claimed))
                    std::terminate ();
                // This wait already ended, by its owner stop or by running its work.
                if (value != (wait | task_wait_registration_t::delivering))
                    return;
                /* Cancellation §5.1: the owner ends this wait, even when its stop
                 * is already requested and its callback has not run yet. The
                 * registration stays owned until that callback settles it. */
                if (registration->has_wait_owner ()) {
                    append_continuation_unlocked (registration);
                    return;
                }
                delivery.dispatcher = registration->_completion_dispatcher;
            }
            if (!dispatch_shutdown_fallback (resume, {}, delivery.inline_allowed,
                                             std::move (delivery.dispatcher)))
                registration->resume (wait, true);
        }
    }

    void append_continuation_unlocked (
      const std::shared_ptr<task_wait_registration_t> &registration) noexcept
    {
        if (_continuations_tail)
            _continuations_tail->_next = registration;
        else
            _continuations_head = registration;
        _continuations_tail = registration.get ();
    }

  protected:
    virtual void publish_terminal (const result_t<T> &) {}

    virtual void bind_wait_owner (const std::shared_ptr<task_wait_registration_t> &,
                                  const std::shared_ptr<task_wait_registration_t> &,
                                  std::weak_ptr<void>)
    {
    }

    static bool erase_registration (const std::shared_ptr<void> &state,
                                    task_wait_registration_t *registration)
    {
        if (registration->defer_stop ())
            return false;
        auto owner = std::static_pointer_cast<task_shared_state_t<T>> (state);
        std::lock_guard lock (owner->_mutex);
        if (!registration->claim_for_stop ())
            return false;
        auto *previous = static_cast<task_wait_registration_t *> (nullptr);
        auto *link = &owner->_continuations_head;
        while (*link && link->get () != registration) {
            previous = link->get ();
            link = &((*link)->_next);
        }
        if (*link) {
            auto removed = std::move (*link);
            auto *removed_pointer = removed.get ();
            *link = std::move (removed->_next);
            if (owner->_continuations_tail == removed_pointer)
                owner->_continuations_tail = previous;
        }
        return true;
    }

  private:
    mutable std::mutex _mutex;
    std::condition_variable _ready;
    std::optional<result_t<T>> _owned_result;
    const result_t<T> *_result = nullptr;
    std::shared_ptr<task_wait_registration_t> _continuations_head;
    task_wait_registration_t *_continuations_tail = nullptr;
    std::unique_ptr<callback_t> _terminal_callbacks;
    callback_t *_terminal_callbacks_tail = nullptr;
};

template <typename T> class application_task_shared_state_t : public task_shared_state_t<T>
{
  private:
    void bind_wait_owner (const std::shared_ptr<task_wait_registration_t> &registration,
                          const std::shared_ptr<task_wait_registration_t> &self,
                          std::weak_ptr<void> state) override
    {
        registration->bind_owner (self, std::move (state),
                                  &task_shared_state_t<T>::erase_registration);
    }
};

template <typename T> class coroutine_task_shared_state_t final : public task_shared_state_t<T>
{
  public:
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
    coroutine_task_shared_state_t ()
    {
        test_creation_probe::coroutine_states.fetch_add (1, std::memory_order_relaxed);
    }
#endif
    task_wait_registration_t continuation_registration;
};

template <typename T> class task_state_t
{
    using storage_t = std::variant<result_t<T>, std::shared_ptr<task_shared_state_t<T>>>;

    struct referenced_state_t final : task_shared_state_t<T>
    {
        explicit referenced_state_t (const result_t<T> &result) : task_shared_state_t<T> (result) {}

        // The installed pointer owns this reference until a task adopts or releases it.
        std::shared_ptr<task_shared_state_t<T>> owner;
    };

  public:
    explicit task_state_t (result_t<T> result) : _storage (ready_task_state (std::move (result))) {}
    explicit task_state_t (std::shared_ptr<task_shared_state_t<T>> state) :
        _storage (std::in_place_index<1>, std::move (state))
    {
    }
    task_state_t (task_state_t &&source) noexcept : _storage (std::in_place_index<1>)
    {
        move_task_state (source);
    }
    task_state_t &operator= (task_state_t &&source) noexcept
    {
        if (this != &source) {
            (void) take_reference ();
            move_task_state (source);
        }
        return *this;
    }
    ~task_state_t () { (void) take_reference (); }

    const result_t<T> *inline_result () const noexcept
    {
        return std::get_if<result_t<T>> (&_storage);
    }

    const result_t<T> &read_result () const
    {
        if (const auto *ready = inline_result ())
            return *ready;
        return shared_state ()->result ();
    }

    const result_t<T> &result_reference () const
    {
        if constexpr (std::is_copy_constructible_v<result_t<T>>) {
            if (const auto *ready = inline_result ()) {
                auto *installed = _reference.load (std::memory_order_acquire);
                if (!installed) {
                    auto candidate = std::make_shared<referenced_state_t> (*ready);
                    candidate->owner = candidate;
                    auto *expected = static_cast<referenced_state_t *> (nullptr);
                    if (_reference.compare_exchange_strong (expected, candidate.get (),
                                                            std::memory_order_acq_rel,
                                                            std::memory_order_acquire))
                        installed = candidate.get ();
                    else {
                        candidate->owner.reset ();
                        installed = expected;
                    }
                }
                return installed->ready_result ();
            }
        }
        return shared_state ()->result ();
    }

    result_t<T> take_result ()
        requires std::is_copy_constructible_v<result_t<T>>
    {
        if (const auto *installed = _reference.load (std::memory_order_acquire))
            return installed->ready_result ();
        if (auto *ready = std::get_if<result_t<T>> (&_storage))
            return std::move (*ready);
        return shared_state ()->result ();
    }

    const std::shared_ptr<task_shared_state_t<T>> &share_task_state ()
    {
        if (auto installed = take_reference ())
            _storage.template emplace<1> (std::move (installed));
        else if (auto *ready = std::get_if<result_t<T>> (&_storage))
            _storage.template emplace<1> (
              std::make_shared<task_shared_state_t<T>> (std::move (*ready)));
        return shared_state ();
    }

    const std::shared_ptr<task_shared_state_t<T>> &shared_state () const
    {
        return std::get<1> (_storage);
    }

  private:
    static storage_t ready_task_state (result_t<T> result)
    {
        // Throwing moves and non-copyable results require shared storage before task moves or borrows.
        if constexpr (std::is_nothrow_move_constructible_v<result_t<T>>
                      && std::is_copy_constructible_v<result_t<T>>)
            return storage_t (std::in_place_index<0>, std::move (result));
        else
            return storage_t (std::in_place_index<1>,
                              std::make_shared<task_shared_state_t<T>> (std::move (result)));
    }

    std::shared_ptr<task_shared_state_t<T>> take_reference () noexcept
    {
        // Callers mutate the task, so no const reader can race this plain load and store.
        auto *installed = _reference.load (std::memory_order_acquire);
        if (!installed)
            return {};
        _reference.store (nullptr, std::memory_order_relaxed);
        return std::move (installed->owner);
    }

    void move_task_state (task_state_t &source) noexcept
    {
        // Reconstruct so task assignment does not require payload assignment.
        if (auto installed = source.take_reference ())
            _storage.template emplace<1> (std::move (installed));
        else if (auto *ready = std::get_if<result_t<T>> (&source._storage))
            _storage.template emplace<0> (std::move (*ready));
        else
            _storage.template emplace<1> (std::move (std::get<1> (source._storage)));
    }

    storage_t _storage;
    mutable std::atomic<referenced_state_t *> _reference{nullptr};
};

template <typename T> std::shared_ptr<task_completion_source_t<T>> make_task_completion_source ();

} // namespace detail

template <typename T> class task_completion_source_t
{
    static_assert (std::is_void_v<T> || std::is_copy_constructible_v<T>);

  public:
    task_completion_source_t () :
        _state (std::make_shared<detail::application_task_shared_state_t<T>> ())
    {
    }
    task_completion_source_t (task_completion_source_t &&other) noexcept
    {
        *this = std::move (other);
    }
    task_completion_source_t &operator= (task_completion_source_t &&other) noexcept
    {
        if (this != &other) {
            // A combined source borrows its enclosing state. Moving either end
            // would detach that borrow from the allocation that owns it.
            const auto borrowed = [] (const auto &state) {
                return state && state.use_count () == 0;
            };
            if (borrowed (_state) || borrowed (other._state))
                std::terminate ();
            _state = std::move (other._state);
        }
        return *this;
    }
    task_completion_source_t (const task_completion_source_t &) = delete;
    task_completion_source_t &operator= (const task_completion_source_t &) = delete;

    task_t<T> task () const;
    bool complete (result_t<T> result) { return _state->complete (std::move (result)); }

  private:
    template <typename U>
    friend std::shared_ptr<task_completion_source_t<U>> detail::make_task_completion_source ();

    friend struct detail::request_task_access_t;

    // The shared-source allocation owns this wrapper and state. An empty-owner
    // alias avoids an ownership cycle; task() acquires the state's strong owner.
    explicit task_completion_source_t (detail::task_shared_state_t<T> *state) :
        _state (std::shared_ptr<detail::task_shared_state_t<T>>{}, state)
    {
    }
    std::shared_ptr<detail::task_shared_state_t<T>> _state;
};

namespace detail
{
// The source wrapper has no independent lifetime data. Its task handles own
// this same state through shared_from_this, including after the source is gone.
template <typename T> std::shared_ptr<task_completion_source_t<T>> make_task_completion_source ()
{
    struct shared_source_t final : application_task_shared_state_t<T>
    {
        shared_source_t () : source (this) {}
        shared_source_t (const shared_source_t &) = delete;
        shared_source_t &operator= (const shared_source_t &) = delete;
        shared_source_t (shared_source_t &&) = delete;
        shared_source_t &operator= (shared_source_t &&) = delete;
        task_completion_source_t<T> source;
    };
    auto storage = std::make_shared<shared_source_t> ();
    return std::shared_ptr<task_completion_source_t<T>> (storage, &storage->source);
}


struct task_result_access_t;

template <typename T, typename TCallback>
void observe_task_completion (task_t<T> &task, TCallback &&callback);

// Explicit terminal owners may need to release a held serial turn at the
// physical task terminal. Unlike ordinary continuations, this observer does
// not schedule back through that same turn.
template <typename T, typename TCallback>
void observe_task_terminal (task_t<T> &task, TCallback &&callback);

// Project a physical terminal in the observer's existing execution context.
// The output state itself owns delivery; no shared completion-source wrapper
// is needed around that already-shared state.
template <typename TOutput, typename TInput, typename TProject>
task_t<TOutput> project_task_terminal (task_t<TInput> &task, TProject &&project);

template <typename T>
std::optional<result_t<T>> observe_task_result_for (const task_t<T> &task,
                                                    std::chrono::milliseconds timeout,
                                                    std::stop_token cancellation);

template <typename T>
task_t<T> with_task_resume_scheduler (task_t<T> task, task_scheduler_t scheduler);
// Claim the calling turn before starting work. Suspension retains the existing
// handoff to a new turn; an already-ready result stays in the current turn.
template <typename T, typename TStart> task_t<T> yield_call (TStart &&start);

inline task_scheduler_t task_suspend_scheduler (const std::unique_ptr<task_scheduler_t> &resume,
                                                bool release_turn)
{
    if (const auto turn = release_turn ? capture_current_serial_turn () : nullptr) {
        if (auto scheduler = release_serial_turn_for_resume (*turn))
            return scheduler;
    }
    return resume ? *resume : task_scheduler_t{};
}

// The one conversion of the exception being handled into a task failure.
// Call only inside a catch handler.
template <typename T> result_t<T> current_exception_result ()
{
    return result_access_t::failure<T> (std::current_exception ());
}

template <typename T> class coroutine_promise_t
{
  public:
    using completion_state_t = coroutine_task_shared_state_t<T>;

    std::shared_ptr<task_wait_registration_t> continuation_registration () noexcept
    {
        return {completion, &completion->continuation_registration};
    }

    task_scheduler_t zlink_continuation_scheduler ()
    {
        return capture_native_continuation_scheduler ();
    }

    std::suspend_never initial_suspend () noexcept { return {}; }
    std::suspend_never final_suspend () noexcept
    {
        completion->complete (std::move (*_return_result));
        return {};
    }
    void unhandled_exception () { store_return (current_exception_result<T> ()); }

  protected:
    void store_return (result_t<T> result) { _return_result.emplace (std::move (result)); }

    std::shared_ptr<coroutine_task_shared_state_t<T>> completion =
      std::make_shared<coroutine_task_shared_state_t<T>> ();

  private:
    std::optional<result_t<T>> _return_result;
};

} // namespace detail

template <typename T> class task_t
{
  public:
    struct promise_type : detail::coroutine_promise_t<T>
    {
        task_t get_return_object () { return task_t<T> (this->completion); }

        void return_value (result_t<T> result) { this->store_return (std::move (result)); }

        template <typename U>
            requires (!std::is_same_v<std::remove_cvref_t<U>, result_t<T>>)
        void return_value (U &&value)
        {
            if constexpr (!std::is_constructible_v<T, U &&> && std::is_constructible_v<T, U &>)
                this->store_return (result_t<T>::success (T (value)));
            else
                this->store_return (result_t<T>::success (T (std::forward<U> (value))));
        }
    };

    explicit task_t (result_t<T> result) : _state (std::move (result)) {}

    task_t (task_t &&) noexcept = default;
    task_t &operator= (task_t &&other) noexcept
    {
        if (this != &other) {
            _state = std::move (other._state);
            _resume_scheduler = std::move (other._resume_scheduler);
            _release_turn_on_suspend = other._release_turn_on_suspend;
        }
        return *this;
    }
    task_t (const task_t &) = delete;
    task_t &operator= (const task_t &) = delete;
    ~task_t () = default;

    bool await_ready () const noexcept
    {
        return _state.inline_result () || _state.shared_state ()->is_ready ();
    }
    template <typename TPromise> void await_suspend (std::coroutine_handle<TPromise> continuation)
    {
        auto scheduler =
          detail::task_suspend_scheduler (_resume_scheduler, _release_turn_on_suspend);
        if constexpr (requires (TPromise &promise) { promise.continuation_registration (); }) {
            auto registration = continuation.promise ().continuation_registration ();
            registration->prepare (continuation, std::move (scheduler));
            shared_state ()->set_continuation (registration);
        } else {
            std::coroutine_handle<> erased = continuation;
            shared_state ()->set_continuation (
              std::make_shared<detail::task_wait_registration_t> (erased, std::move (scheduler)));
        }
    }
    T await_resume ()
    {
        if (const auto failure = detail::take_serial_resume_failure ())
            throw framework_exception_t (failure->kind, failure->message);
        return _state.read_result ().value ();
    }

    const result_t<T> &result () const & { return _state.result_reference (); }

    result_t<T> result () &&
        requires std::is_copy_constructible_v<result_t<T>>
    {
        return _state.take_result ();
    }

    // Submit/completion §1: rejected in a runtime execution context.
    std::optional<result_t<T>> result_for (std::chrono::milliseconds timeout) const
    {
        detail::ensure_blocking_submit_allowed ();
        return detail::observe_task_result_for (*this, timeout, {});
    }

  private:
    explicit task_t (std::shared_ptr<detail::task_shared_state_t<T>> state) :
        _state (std::move (state))
    {
    }

    const std::shared_ptr<detail::task_shared_state_t<T>> &shared_state ()
    {
        return _state.share_task_state ();
    }

    const std::shared_ptr<detail::task_shared_state_t<T>> &shared_state () const
    {
        return _state.shared_state ();
    }

    detail::task_state_t<T> _state;

    std::unique_ptr<detail::task_scheduler_t> _resume_scheduler;
    bool _release_turn_on_suspend = false;

    template <typename U>
    friend task_t<U> detail::with_task_resume_scheduler (task_t<U>, detail::task_scheduler_t);
    template <typename U, typename TStart> friend task_t<U> detail::yield_call (TStart &&);
    friend struct detail::task_result_access_t;
    friend struct detail::request_task_access_t;
    friend class task_completion_source_t<T>;
    template <typename U> friend class request_task_t;
    template <typename U>
    friend std::optional<result_t<U>>
    detail::observe_task_result_for (const task_t<U> &, std::chrono::milliseconds, std::stop_token);
    template <typename TObserved, typename TCallback>
    friend void detail::observe_task_completion (task_t<TObserved> &, TCallback &&);
    template <typename TObserved, typename TCallback>
    friend void detail::observe_task_terminal (task_t<TObserved> &, TCallback &&);
    template <typename TOutput, typename TInput, typename TProject>
    friend task_t<TOutput> detail::project_task_terminal (task_t<TInput> &, TProject &&);
};

template <> class task_t<void>
{
  public:
    struct promise_type : detail::coroutine_promise_t<void>
    {
        task_t get_return_object () { return task_t<void> (this->completion); }
        void return_void () noexcept { this->store_return (result_t<void>::success ()); }
    };

    explicit task_t (result_t<void> result) : _state (std::move (result)) {}

    task_t (task_t &&) noexcept = default;
    task_t &operator= (task_t &&other) noexcept
    {
        if (this != &other) {
            _state = std::move (other._state);
            _resume_scheduler = std::move (other._resume_scheduler);
            _release_turn_on_suspend = other._release_turn_on_suspend;
        }
        return *this;
    }
    task_t (const task_t &) = delete;
    task_t &operator= (const task_t &) = delete;
    ~task_t () = default;

    bool await_ready () const noexcept
    {
        return _state.inline_result () || _state.shared_state ()->is_ready ();
    }
    template <typename TPromise> void await_suspend (std::coroutine_handle<TPromise> continuation)
    {
        auto scheduler =
          detail::task_suspend_scheduler (_resume_scheduler, _release_turn_on_suspend);
        if constexpr (requires (TPromise &promise) { promise.continuation_registration (); }) {
            auto registration = continuation.promise ().continuation_registration ();
            registration->prepare (continuation, std::move (scheduler));
            shared_state ()->set_continuation (registration);
        } else {
            std::coroutine_handle<> erased = continuation;
            shared_state ()->set_continuation (
              std::make_shared<detail::task_wait_registration_t> (erased, std::move (scheduler)));
        }
    }
    void await_resume ()
    {
        if (const auto failure = detail::take_serial_resume_failure ())
            throw framework_exception_t (failure->kind, failure->message);
        _state.read_result ().value ();
    }

    const result_t<void> &result () const & { return _state.result_reference (); }

    result_t<void> result () && { return _state.take_result (); }

    // Submit/completion §1: rejected in a runtime execution context.
    std::optional<result_t<void>> result_for (std::chrono::milliseconds timeout) const
    {
        detail::ensure_blocking_submit_allowed ();
        return detail::observe_task_result_for (*this, timeout, {});
    }

  private:
    explicit task_t (std::shared_ptr<detail::task_shared_state_t<void>> state) :
        _state (std::move (state))
    {
    }

    const std::shared_ptr<detail::task_shared_state_t<void>> &shared_state ()
    {
        return _state.share_task_state ();
    }

    const std::shared_ptr<detail::task_shared_state_t<void>> &shared_state () const
    {
        return _state.shared_state ();
    }

    detail::task_state_t<void> _state;

    std::unique_ptr<detail::task_scheduler_t> _resume_scheduler;
    bool _release_turn_on_suspend = false;

    template <typename U>
    friend task_t<U> detail::with_task_resume_scheduler (task_t<U>, detail::task_scheduler_t);
    template <typename U, typename TStart> friend task_t<U> detail::yield_call (TStart &&);
    friend struct detail::task_result_access_t;
    friend struct detail::request_task_access_t;
    friend class task_completion_source_t<void>;
    template <typename U> friend class request_task_t;
    template <typename U>
    friend std::optional<result_t<U>>
    detail::observe_task_result_for (const task_t<U> &, std::chrono::milliseconds, std::stop_token);
    template <typename TObserved, typename TCallback>
    friend void detail::observe_task_completion (task_t<TObserved> &, TCallback &&);
    template <typename TObserved, typename TCallback>
    friend void detail::observe_task_terminal (task_t<TObserved> &, TCallback &&);
    template <typename TOutput, typename TInput, typename TProject>
    friend task_t<TOutput> detail::project_task_terminal (task_t<TInput> &, TProject &&);
};

template <typename T> task_t<T> task_completion_source_t<T>::task () const
{
    return task_t<T> (_state->shared_from_this ());
}

namespace detail
{

// Internal borrows end before the task moves or registers an observer. Public
// result() alone publishes storage that can outlive those operations.
struct task_result_access_t
{
    template <typename T> static const result_t<T> &read (const task_t<T> &task)
    {
        return task._state.read_result ();
    }

    template <typename T>
    static task_t<T>
    from_application_state (std::shared_ptr<application_task_shared_state_t<T>> state)
    {
        return task_t<T> (std::move (state));
    }
};

template <typename T, typename TCallback>
void observe_task_completion (task_t<T> &task, TCallback &&callback)
{
    task.shared_state ()->on_completed (std::forward<TCallback> (callback),
                                        task._resume_scheduler ? *task._resume_scheduler
                                                               : task_scheduler_t{});
}

template <typename T, typename TCallback>
void observe_task_terminal (task_t<T> &task, TCallback &&callback)
{
    if (const auto *ready = task._state.inline_result ()) {
        auto invoke = std::forward<TCallback> (callback);
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        if (auto fault = test_creation_probe::task_terminal_context_fault.exchange (nullptr))
            fault ();
#endif
        const auto ambient = capture_ambient_context ();
        [&] () noexcept {
            const auto ambient_guard = enter_ambient_context (ambient);
            invoke (*ready);
        }();
    } else {
        task._state.shared_state ()->on_terminal (std::forward<TCallback> (callback));
    }
}

template <typename TOutput, typename TInput, typename TProject>
task_t<TOutput> project_task_terminal (task_t<TInput> &task, TProject &&project)
{
    auto settle = [project = std::forward<TProject> (project)] (const result_t<TInput> &result,
                                                                auto &&complete) mutable {
        try {
            complete (project (result));
        }
        catch (...) {
            complete (current_exception_result<TOutput> ());
        }
    };
    if (task.await_ready ()) {
        std::optional<result_t<TOutput>> projected;
        observe_task_terminal (task, [&] (const result_t<TInput> &result) {
            settle (result,
                    [&] (result_t<TOutput> value) { projected.emplace (std::move (value)); });
        });
        return task_t<TOutput> (std::move (*projected));
    }
    auto state = std::make_shared<application_task_shared_state_t<TOutput>> ();
    observe_task_terminal (
      task, [state, settle = std::move (settle)] (const result_t<TInput> &result) mutable {
          settle (result, [&] (result_t<TOutput> value) { state->complete (std::move (value)); });
      });
    return task_t<TOutput> (std::move (state));
}

template <typename T>
std::optional<result_t<T>> observe_task_result_for (const task_t<T> &task,
                                                    std::chrono::milliseconds timeout,
                                                    std::stop_token cancellation)
{
    if (const auto *ready = task._state.inline_result ())
        return *ready;
    return task._state.shared_state ()->result_for (timeout, cancellation);
}

template <typename T>
task_t<T> with_task_resume_scheduler (task_t<T> task, task_scheduler_t scheduler)
{
    task._resume_scheduler =
      scheduler ? std::make_unique<task_scheduler_t> (std::move (scheduler)) : nullptr;
    return task;
}

template <typename T, typename TStart> task_t<T> yield_call (TStart &&start)
{
    const auto turn = capture_current_serial_turn ();
    if (!turn || !turn->claim_yield ()) {
        return task_t<T> (
          result_t<T>::failure (framework_error_kind_t::invalid_operation,
                                "yield requires an open SpotWide User Spot or Instance Spot turn "
                                "without a previous Yield call"));
    }
    task_t<T> task = std::forward<TStart> (start) ();
    task._release_turn_on_suspend = true;
    return task;
}


} // namespace detail

} // namespace zlink::framework
