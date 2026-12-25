/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/backend/raw_route_port.hpp"
#include "runtime/backend/received_activity.hpp"
#include "runtime/foundation/operation_registry.hpp"

#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>

#include <atomic>
#include <coroutine>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace zlink::framework::detail::backend
{

struct binding_completion_observer_t
{
    struct promise_type
    {
        binding_completion_observer_t get_return_object () noexcept { return {}; }
        std::suspend_never initial_suspend () noexcept { return {}; }
        std::suspend_never final_suspend () noexcept { return {}; }
        void return_void () noexcept {}
        void unhandled_exception () noexcept { std::terminate (); }

        zlink::framework::detail::task_scheduler_t zlink_continuation_scheduler () const
        {
            // Binding completion already arrives on its owning completion
            // resource. Raw transport classification runs there and hands the
            // terminal directly to the reserved Framework dispatcher item.
            return {};
        }
    };
};

// Ends a request that still waits for admission. Only arm() makes an observer
// available, so before it, and after the wake, there is nothing to withdraw.
// Callers invoke withdraw() only after observe_request_completion has returned,
// so an armed observer is already suspended. The binding wake and the withdrawal
// compete for one state, so exactly one of them owns the suspended observer.
// A withdrawal destroys it, which drops both binding results: the binding then
// releases the retained parts and never submits the request again.
class request_withdrawal_t final
{
  public:
    request_withdrawal_t () = default;
    request_withdrawal_t (const request_withdrawal_t &) = delete;
    request_withdrawal_t &operator= (const request_withdrawal_t &) = delete;

    // The observer reports this failure as its physical terminal. Without a
    // waiting observer the call does nothing.
    void withdraw (std::exception_ptr failure) noexcept
    {
        auto state = state_t::waiting;
        if (!_state.compare_exchange_strong (state, state_t::withdrawn))
            return;
        _failure = std::move (failure);
        _observer.destroy ();
    }

    bool claim_wake () noexcept
    {
        auto state = state_t::waiting;
        return _state.compare_exchange_strong (state, state_t::idle);
    }

    void arm (std::coroutine_handle<> observer) noexcept
    {
        _observer = observer;
        _state.store (state_t::waiting);
    }

    // The observer did not suspend after arm().
    void disarm () noexcept { _state.store (state_t::idle); }

    bool withdrawn () const noexcept { return _state.load () == state_t::withdrawn; }
    const std::exception_ptr &failure () const noexcept { return _failure; }

  private:
    enum class state_t
    {
        idle,
        waiting,
        withdrawn
    };
    std::atomic<state_t> _state{state_t::idle};
    std::coroutine_handle<> _observer{};
    std::exception_ptr _failure;
};

struct withdrawable_completion_observer_t
{
    struct promise_type : binding_completion_observer_t::promise_type
    {
        withdrawable_completion_observer_t get_return_object () noexcept { return {}; }

        // Only the admission wait sets this; the reply wait resumes directly.
        std::shared_ptr<request_withdrawal_t> withdrawal;

        zlink::detail::async_continuation_scheduler_t zlink_continuation_scheduler ()
        {
            if (!withdrawal)
                return {};
            return [withdrawal = std::exchange (withdrawal, {})] (std::function<void ()> resume) {
                if (withdrawal->claim_wake ())
                    resume ();
            };
        }
    };
};

// What a request that did not enter Core immediately carries while it waits.
struct ignore_admission_t
{
    void operator() () const noexcept {}
};

template <typename TOnAdmitted = ignore_admission_t> struct request_waiting_t
{
    explicit request_waiting_t (std::shared_ptr<request_withdrawal_t> withdrawal,
                                TOnAdmitted on_admitted = {}) :
        withdrawal (std::move (withdrawal)), on_admitted (std::move (on_admitted))
    {
    }

    std::shared_ptr<request_withdrawal_t> withdrawal;
    TOnAdmitted on_admitted;
};

template <typename TAwaiter, typename TFinish> struct withdrawable_admission_t
{
    struct terminal_t
    {
        const TFinish &finish;
        std::shared_ptr<request_withdrawal_t> withdrawal;
        zlink::async_result_t<std::vector<zlink::message_t>> &reply;

        ~terminal_t ()
        {
            if (withdrawal->withdrawn ()) {
                // Drop the reply handle after admission's awaiter has detached so the
                // binding abandons the entry and releases retained parts before finish().
                {
                    auto dropped = std::move (reply);
                    (void) dropped;
                }
                finish (detail::result_access_t::failure<raw_request_completion_t> (
                  withdrawal->failure ()));
            }
        }
    };

    // Destroyed after the binding wait, so the request is withdrawn before its
    // terminal is reported.
    terminal_t terminal;
    TAwaiter admission;

    bool await_ready () noexcept { return admission.await_ready (); }

    template <typename TPromise> bool await_suspend (std::coroutine_handle<TPromise> observer)
    {
        // The wake can destroy the observer before suspension returns.
        const auto withdrawal = terminal.withdrawal;
        withdrawal->arm (observer);
        observer.promise ().withdrawal = withdrawal;
        try {
            if (admission.await_suspend (observer))
                return true;
        }
        catch (...) {
            observer.promise ().withdrawal.reset ();
            withdrawal->disarm ();
            throw;
        }
        withdrawal->disarm ();
        return false;
    }

    void await_resume () { admission.await_resume (); }
};

template <typename TFinish>
auto withdrawable_admission (zlink::async_result_t<void> &&admission,
                             std::shared_ptr<request_withdrawal_t> withdrawal,
                             const TFinish &finish,
                             zlink::async_result_t<std::vector<zlink::message_t>> &reply)
{
    using awaiter_t = decltype (std::move (admission).operator co_await());
    return withdrawable_admission_t<awaiter_t, TFinish>{{finish, std::move (withdrawal), reply},
                                                        std::move (admission).operator co_await()};
}

template <typename TSubmission>
std::optional<zlink::async_result_t<void>> take_submission_admission (TSubmission &submission)
{
    if (submission.result == ZLINK_SUBMIT_BACKPRESSURED)
        return std::move (submission.admitted);
    if (submission.result != ZLINK_SUBMIT_OK)
        throw std::logic_error ("binding async operation returned an invalid result snapshot");
    return std::nullopt;
}

struct request_submission_stages_t
{
    std::optional<zlink::async_result_t<void>> admission;
    zlink::async_result_t<std::vector<zlink::message_t>> reply;
};

template <typename TSubmit> request_submission_stages_t submit_request_once (TSubmit &&submit)
{
    auto submission = std::forward<TSubmit> (submit) ();
    auto admission = take_submission_admission (submission);
    return {std::move (admission), std::move (submission.reply)};
}

inline result_t<raw_request_completion_t> raw_request_failure_result (
  const std::exception &error,
  raw_request_failure_phase_t phase = raw_request_failure_phase_t::completion_terminal)
{
    if (const auto *request = dynamic_cast<const zlink::request_error_t *> (&error))
        return result_t<raw_request_completion_t>::success (raw_request_completion_t{
          request->result (),
          {},
          raw_request_failure_t{phase, std::nullopt, request->internal_errno ()}});
    if (const auto *submit = dynamic_cast<const zlink::submit_error_t *> (&error))
        return result_t<raw_request_completion_t>::success (raw_request_completion_t{
          runtime::messaging::map_submit_error_request_result (
            *submit, phase == raw_request_failure_phase_t::completion_terminal),
          {},
          raw_request_failure_t{phase, submit->result (), submit->internal_errno ()}});
    if (detail::is_cancellation_exception (error))
        return detail::result_access_t::failure<raw_request_completion_t> (
          std::current_exception ());
    return result_t<raw_request_completion_t>::failure (framework_error_kind_t::internal_failure,
                                                        error.what ());
}

inline result_t<void>
raw_request_admission_failure (const result_t<raw_request_completion_t> &result)
{
    return result ? detail::result_access_t::failure<void> (
                      runtime::messaging::map_request_result_exception (result.value ().terminal,
                                                                        "request admission"))
                  : detail::result_access_t::failure<void> (result.exception ());
}

inline void observe_raw_request_admission_failure (
  task_t<raw_request_completion_t> &reply,
  const std::shared_ptr<task_completion_source_t<void>> &admitted)
{
    if (!admitted)
        return;
    detail::observe_task_terminal (reply, [admitted] (const auto &result) {
        if (!result)
            admitted->complete (raw_request_admission_failure (result));
        else if (result.value ().terminal != zlink::request_result_t::ok)
            admitted->complete (raw_request_admission_failure (result));
    });
}

// A successful binding receive owns native parts until close(). This guard
// pairs that terminal release with the receive even when ownership transfer or
// metadata validation throws.
template <typename TReceived> class binding_received_release_t final
{
  public:
    explicit binding_received_release_t (TReceived &received) noexcept : _received (&received) {}

    binding_received_release_t (const binding_received_release_t &) = delete;
    binding_received_release_t &operator= (const binding_received_release_t &) = delete;

    ~binding_received_release_t () noexcept
    {
        try {
            _received->close ();
        }
        catch (...) {
        }
    }

  private:
    TReceived *_received;
};

// The C++ binding receive API retains its native message storage. This is the
// single binding-facing ownership boundary: it copies each part once into the
// Framework-owned representation before the binding receive envelope closes.
inline raw_message_t copy_binding_parts (const std::vector<zlink::message_t> &parts)
{
    raw_message_t result;
    result.reserve (parts.size ());
    for (const auto &part : parts) {
        result.push_back (part.to_bytes ());
    }
    return result;
}

template <typename TCompletion, typename TWaiting = std::nullptr_t>
inline std::conditional_t<std::is_same_v<TWaiting, std::nullptr_t>,
                          binding_completion_observer_t,
                          withdrawable_completion_observer_t>
observe_request_completion (
  request_submission_stages_t stages,
  TCompletion completion,
  runtime::mesh::service_liveness_registry_t::connection_t admission = {},
  std::shared_ptr<task_completion_source_t<void>> admitted = {},
  std::shared_ptr<runtime::foundation::operation_registry_t> requests = {},
  runtime::call_id_t id = {},
  TWaiting waiting = nullptr)
{
    constexpr bool withdrawable = !std::is_same_v<TWaiting, std::nullptr_t>;
    const auto finish = [&] (result_t<raw_request_completion_t> result) {
        if (requests) {
            if (requests->unregister (id))
                completion (std::move (result));
        } else {
            completion (std::move (result));
        }
    };
    try {
        std::exception_ptr admission_error;
        if (stages.admission) {
            try {
                if constexpr (withdrawable) {
                    auto wait = withdrawable_admission (std::move (*stages.admission),
                                                        waiting.withdrawal, finish, stages.reply);
                    co_await wait;
                } else {
                    co_await std::move (*stages.admission);
                }
            }
            catch (const std::exception &) {
                admission_error = std::current_exception ();
            }
            if constexpr (withdrawable) {
                if (!admission_error)
                    waiting.on_admitted ();
            }
        }
        if (admitted) {
            if (admission_error) {
                try {
                    std::rethrow_exception (admission_error);
                }
                catch (const std::exception &error) {
                    admitted->complete (
                      raw_request_admission_failure (raw_request_failure_result (error)));
                }
            } else {
                admitted->complete (result_t<void>::success ());
            }
        }
        auto reply = co_await std::move (stages.reply);
        if (admission)
            received_activity_t::record (admission);
        if (admission_error)
            std::rethrow_exception (admission_error);
        finish (result_t<raw_request_completion_t>::success (
          raw_request_completion_t{zlink::request_result_t::ok, std::move (reply)}));
    }
    catch (const std::exception &error) {
        finish (raw_request_failure_result (error));
    }
}

inline std::vector<zlink::message_t>
copy_binding_messages (const std::vector<zlink::message_t> &parts)
{
    std::vector<zlink::message_t> result;
    result.reserve (parts.size ());
    for (const auto &part : parts) {
        result.push_back (part);
    }
    return result;
}

inline zlink::message_t materialize_binding_part (raw_bytes_t bytes)
{
    auto storage = std::make_unique<raw_bytes_t> (std::move (bytes));
    auto message = zlink::advanced::external_message_t::from (
      std::span<std::uint8_t> (*storage),
      [] (void *, void *hint) { delete static_cast<raw_bytes_t *> (hint); }, storage.get ());
    if (!message.valid ())
        throw std::bad_alloc ();
    storage.release ();
    return message;
}

inline zlink::message_t materialize_binding_part (zlink::message_t message)
{
    return message;
}

inline std::vector<zlink::message_t> materialize_binding_parts (raw_message_t parts)
{
    std::vector<zlink::message_t> result;
    result.reserve (parts.size ());
    for (auto &part : parts) {
        result.push_back (materialize_binding_part (std::move (part)));
    }
    return result;
}

} // namespace zlink::framework::detail::backend
