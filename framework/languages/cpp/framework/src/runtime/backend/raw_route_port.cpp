/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/backend/raw_route_port.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/disconnect_rid.hpp"

#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Messaging/received.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>

#include <algorithm>
#include <cerrno>
#include <exception>
#include <stdexcept>
#include <string>
#include <utility>

namespace zlink::framework::detail::backend
{
namespace
{
zlink::poll_event_flag_t poll_interest_events (zlink::poll_event_flag_t receive_events,
                                               bool pollin_enabled,
                                               bool pollout_enabled) noexcept
{
    const auto completion_events =
      pollout_enabled ? zlink::poll_event_flag_t::pollout | zlink::poll_event_flag_t::pollcompletion
                      : zlink::poll_event_flag_t::pollcompletion;
    // Without a supply permit only ordinary receive (pollin) is withheld;
    // route observation and completion progress stay armed.
    const auto events = pollin_enabled
                          ? receive_events
                          : static_cast<zlink::poll_event_flag_t> (
                              static_cast<short> (receive_events)
                              & ~static_cast<short> (zlink::poll_event_flag_t::pollin));
    return events | completion_events;
}

raw_reply_outcome_t reply_outcome (const zlink::submit_error_t &error) noexcept
{
    if (runtime::messaging::is_submit_message_too_large (error))
        return raw_reply_outcome_t::message_too_large;
    switch (error.result ()) {
        case zlink::submit_result_t::backpressured:
            return raw_reply_outcome_t::no_room;
        case zlink::submit_result_t::not_connected:
        case zlink::submit_result_t::not_found:
            return raw_reply_outcome_t::target_gone;
        case zlink::submit_result_t::terminated:
            return raw_reply_outcome_t::terminated;
        default:
            return raw_reply_outcome_t::failed;
    }
}

const char *submit_result_name (zlink::submit_result_t result) noexcept
{
    switch (result) {
        case zlink::submit_result_t::ok:
            return "ok";
        case zlink::submit_result_t::backpressured:
            return "backpressured";
        case zlink::submit_result_t::not_connected:
            return "not_connected";
        case zlink::submit_result_t::not_found:
            return "not_found";
        case zlink::submit_result_t::terminated:
            return "terminated";
        case zlink::submit_result_t::invalid_handle:
            return "invalid_handle";
        case zlink::submit_result_t::invalid_argument:
            return "invalid_argument";
        case zlink::submit_result_t::not_supported:
            return "not_supported";
        case zlink::submit_result_t::invalid_state:
            return "invalid_state";
        case zlink::submit_result_t::thread_violation:
            return "thread_violation";
        case zlink::submit_result_t::out_of_memory:
            return "out_of_memory";
        case zlink::submit_result_t::seq_exhausted:
            return "seq_exhausted";
        case zlink::submit_result_t::internal_error:
            return "internal_error";
        case zlink::submit_result_t::not_admitted:
            return "not_admitted";
    }
    return "unknown";
}

binding_completion_observer_t
observe_send_completion (zlink::async_result_t<void> pending,
                         raw_send_stage_trace_t trace,
                         std::shared_ptr<task_completion_source_t<zlink::submit_result_t>> source,
                         std::shared_ptr<raw_send_receipt_t> receipt)
{
    try {
        co_await std::move (pending);
        if (receipt)
            receipt->accept ();
        if (trace) {
            try {
                trace ("router_admission_submit", "admitted");
                trace ("router_admission_complete", "ok");
            }
            catch (const std::exception &error) {
                source->complete (result_t<zlink::submit_result_t>::failure (
                  framework_error_kind_t::internal_failure,
                  std::string ("raw route send completion trace failed: ") + error.what ()));
                co_return;
            }
            catch (...) {
                source->complete (result_t<zlink::submit_result_t>::failure (
                  framework_error_kind_t::internal_failure,
                  "raw route send completion trace failed"));
                co_return;
            }
        }
        source->complete (result_t<zlink::submit_result_t>::success (zlink::submit_result_t::ok));
    }
    catch (const zlink::submit_error_t &error) {
        if (trace) {
            try {
                trace ("router_admission_submit", submit_result_name (error.result ()));
                trace ("router_admission_complete", submit_result_name (error.result ()));
            }
            catch (const std::exception &trace_error) {
                source->complete (result_t<zlink::submit_result_t>::failure (
                  framework_error_kind_t::internal_failure,
                  std::string ("raw route send completion trace failed: ") + trace_error.what ()));
                co_return;
            }
            catch (...) {
                source->complete (result_t<zlink::submit_result_t>::failure (
                  framework_error_kind_t::internal_failure,
                  "raw route send completion trace failed"));
                co_return;
            }
        }
        source->complete (result_t<zlink::submit_result_t>::success (
          runtime::messaging::map_submit_completion_result (error.result ())));
    }
    catch (const std::exception &error) {
        source->complete (result_t<zlink::submit_result_t>::failure (
          framework_error_kind_t::internal_failure, error.what ()));
    }
    catch (...) {
        source->complete (result_t<zlink::submit_result_t>::failure (
          framework_error_kind_t::internal_failure, "raw route send completion failed"));
    }
}

}

raw_route_port_t::raw_route_port_t (zlink::router_socket_t &socket,
                                    std::shared_ptr<std::mutex> shared_socket_mutex,
                                    zlink::poll_event_flag_t receive_events,
                                    zlink::poller_t *shared_poller,
                                    std::uintptr_t poller_slot) :
    _owned_poller (shared_poller == nullptr ? std::make_unique<zlink::poller_t> () : nullptr),
    _poller (shared_poller != nullptr ? shared_poller : _owned_poller.get ()),
    _poller_slot (poller_slot == 0 ? 1 : poller_slot),
    _socket (&socket),
    _socket_mutex (shared_socket_mutex ? std::move (shared_socket_mutex)
                                       : std::make_shared<std::mutex> ()),
    _receive_events (receive_events)
{
    _poller->add (socket,
                  _receive_events | zlink::poll_event_flag_t::pollout
                    | zlink::poll_event_flag_t::pollcompletion,
                  _poller_slot);
    _wake_timer.attach (*_poller);
}

raw_send_submission_t
raw_route_port_t::submit_send (std::span<const std::uint8_t> target_routing_id,
                               raw_message_t parts,
                               raw_send_stage_trace_t trace)
{
    return submit_send_impl (target_routing_id, std::move (parts), std::move (trace));
}

raw_send_submission_t
raw_route_port_t::submit_send (std::span<const std::uint8_t> target_routing_id,
                               std::vector<zlink::message_t> parts,
                               raw_send_stage_trace_t trace)
{
    return submit_send (target_routing_id, std::span<zlink::message_t> (parts), std::move (trace));
}

raw_send_submission_t
raw_route_port_t::submit_send (std::span<const std::uint8_t> target_routing_id,
                               std::span<zlink::message_t> parts,
                               raw_send_stage_trace_t trace,
                               std::shared_ptr<raw_send_receipt_t> receipt)
{
    return submit_send_impl (target_routing_id, parts, std::move (trace), std::move (receipt));
}

template <typename Parts>
raw_send_submission_t
raw_route_port_t::submit_send_impl (std::span<const std::uint8_t> target_routing_id,
                                    Parts parts,
                                    raw_send_stage_trace_t trace,
                                    std::shared_ptr<raw_send_receipt_t> receipt)
{
    // The binding owns DONTWAIT backpressure retry and its payload snapshot.
    // Submit under the socket lock. Its terminal observer deliberately has no
    // handler-executor scheduler, so completion classification stays on the
    // binding completion resource.
    try {
        if (target_routing_id.empty () || parts.empty ())
            throw std::invalid_argument ("raw route send requires a target and message parts");
        if (trace) {
            try {
                trace ("router_admission_submit", "begin");
            }
            catch (const std::exception &error) {
                return {raw_send_submission_state_t::immediate,
                        result_t<zlink::submit_result_t>::failure (
                          framework_error_kind_t::internal_failure,
                          std::string ("raw route send submission trace failed: ") + error.what ()),
                        {}};
            }
            catch (...) {
                return {raw_send_submission_state_t::immediate,
                        result_t<zlink::submit_result_t>::failure (
                          framework_error_kind_t::internal_failure,
                          "raw route send submission trace failed"),
                        {}};
            }
        }
        std::optional<zlink::async_result_t<void>> pending;
        {
            std::lock_guard lock (*_socket_mutex);
            if (_socket == nullptr) {
                if (trace)
                    trace ("router_admission_submit", "terminated");
                return {
                  raw_send_submission_state_t::immediate,
                  result_t<zlink::submit_result_t>::success (zlink::submit_result_t::terminated),
                  {}};
            }
            const auto take_part = [] (auto &part) -> decltype (auto) {
                if constexpr (std::is_same_v<std::decay_t<decltype (part)>, zlink::message_t>)
                    return std::move (part);
                else
                    return materialize_binding_part (std::move (part));
            };
            auto operation = std::move (_socket->send (zlink::routing_id_t::from (
                                          target_routing_id.data (), target_routing_id.size ())))
                               .message (take_part (parts[0]));
            for (std::size_t index = 1; index < parts.size (); ++index) {
                std::move (operation).message (take_part (parts[index]));
            }
            auto submission = std::move (operation).async ();
            pending = take_submission_admission (submission);
            if (!pending && receipt)
                receipt->accept ();
        }
        if (!pending) {
            if (trace) {
                try {
                    trace ("router_admission_submit", "admitted");
                    trace ("router_admission_complete", "ok");
                }
                catch (const std::exception &error) {
                    return {
                      raw_send_submission_state_t::immediate,
                      result_t<zlink::submit_result_t>::failure (
                        framework_error_kind_t::internal_failure,
                        std::string ("raw route send completion trace failed: ") + error.what ()),
                      {}};
                }
                catch (...) {
                    return {raw_send_submission_state_t::immediate,
                            result_t<zlink::submit_result_t>::failure (
                              framework_error_kind_t::internal_failure,
                              "raw route send completion trace failed"),
                            {}};
                }
            }
            return {raw_send_submission_state_t::immediate,
                    result_t<zlink::submit_result_t>::success (zlink::submit_result_t::ok),
                    {}};
        }
        auto source = std::make_shared<task_completion_source_t<zlink::submit_result_t>> ();
        auto result = std::make_shared<task_t<zlink::submit_result_t>> (source->task ());
        observe_send_completion (std::move (*pending), std::move (trace), source,
                                 std::move (receipt));
        return {raw_send_submission_state_t::pending_backpressure, std::nullopt,
                std::move (result)};
    }
    catch (const zlink::submit_error_t &error) {
        if (trace) {
            try {
                trace ("router_admission_submit", submit_result_name (error.result ()));
                trace ("router_admission_complete", submit_result_name (error.result ()));
            }
            catch (const std::exception &trace_error) {
                return {
                  raw_send_submission_state_t::immediate,
                  result_t<zlink::submit_result_t>::failure (
                    framework_error_kind_t::internal_failure,
                    std::string ("raw route send submission trace failed: ") + trace_error.what ()),
                  {}};
            }
            catch (...) {
                return {raw_send_submission_state_t::immediate,
                        result_t<zlink::submit_result_t>::failure (
                          framework_error_kind_t::internal_failure,
                          "raw route send submission trace failed"),
                        {}};
            }
        }
        return {raw_send_submission_state_t::immediate,
                result_t<zlink::submit_result_t>::success (error.result ()),
                {}};
    }
    catch (const std::exception &error) {
        if (trace) {
            try {
                trace ("router_admission_submit", "exception");
            }
            catch (const std::exception &trace_error) {
                return {
                  raw_send_submission_state_t::immediate,
                  result_t<zlink::submit_result_t>::failure (
                    framework_error_kind_t::internal_failure,
                    std::string ("raw route send submission trace failed: ") + trace_error.what ()),
                  {}};
            }
            catch (...) {
                return {raw_send_submission_state_t::immediate,
                        result_t<zlink::submit_result_t>::failure (
                          framework_error_kind_t::internal_failure,
                          "raw route send submission trace failed"),
                        {}};
            }
        }
        return {raw_send_submission_state_t::immediate,
                result_t<zlink::submit_result_t>::failure (framework_error_kind_t::internal_failure,
                                                           error.what ()),
                {}};
    }
    catch (...) {
        return {raw_send_submission_state_t::immediate,
                result_t<zlink::submit_result_t>::failure (framework_error_kind_t::internal_failure,
                                                           "raw route send submission failed"),
                {}};
    }
}

task_t<zlink::submit_result_t> raw_route_port_t::send_result (const raw_bytes_t &target_routing_id,
                                                              raw_message_t parts,
                                                              raw_send_stage_trace_t trace)
{
    auto submission = submit_send (target_routing_id, std::move (parts), std::move (trace));
    if (submission.state == raw_send_submission_state_t::immediate)
        co_return std::move (*submission.immediate_result);
    co_return co_await *submission.pending_completion;
}

task_t<bool> raw_route_port_t::send (const raw_bytes_t &target_routing_id, raw_message_t parts)
{
    co_return co_await send_result (target_routing_id, std::move (parts))
      == zlink::submit_result_t::ok;
}

task_t<raw_request_completion_t>
raw_route_port_t::request (const raw_bytes_t &target_routing_id,
                           raw_message_t parts,
                           std::chrono::milliseconds timeout,
                           runtime::mesh::service_liveness_registry_t::connection_t admission,
                           std::shared_ptr<task_completion_source_t<void>> admitted)
{
    auto source = std::make_shared<task_completion_source_t<raw_request_completion_t>> ();
    auto result = source->task ();
    request (
      target_routing_id, std::move (parts), timeout,
      [source] (result_t<raw_request_completion_t> completion) {
          source->complete (std::move (completion));
      },
      std::move (admission), std::move (admitted));
    return result;
}

raw_route_port_t::waiting_request_t
raw_route_port_t::request (std::span<const std::uint8_t> target_routing_id,
                           raw_message_t &&parts,
                           std::chrono::milliseconds timeout,
                           raw_request_callback_t completion,
                           runtime::mesh::service_liveness_registry_t::connection_t admission,
                           std::shared_ptr<task_completion_source_t<void>> admitted)
{
    return request_impl (target_routing_id, std::move (parts), timeout, std::move (completion),
                         std::move (admission), std::move (admitted));
}

raw_route_port_t::waiting_request_t
raw_route_port_t::request (std::span<const std::uint8_t> target_routing_id,
                           std::vector<zlink::message_t> &&parts,
                           std::chrono::milliseconds timeout,
                           raw_request_callback_t completion,
                           runtime::mesh::service_liveness_registry_t::connection_t admission,
                           std::shared_ptr<task_completion_source_t<void>> admitted)
{
    return request_impl (target_routing_id, std::move (parts), timeout, std::move (completion),
                         std::move (admission), std::move (admitted));
}

namespace
{
class waiting_route_request_t final : public runtime::foundation::waiting_submission_t
{
  public:
    explicit waiting_route_request_t (std::shared_ptr<request_withdrawal_t> withdrawal) noexcept :
        _withdrawal (std::move (withdrawal))
    {
    }
    void withdraw (std::exception_ptr failure) noexcept override
    {
        _withdrawal->withdraw (std::move (failure));
    }

  private:
    std::shared_ptr<request_withdrawal_t> _withdrawal;
};
} // namespace

template <typename Parts>
raw_route_port_t::waiting_request_t
raw_route_port_t::request_impl (std::span<const std::uint8_t> target_routing_id,
                                Parts &&parts,
                                std::chrono::milliseconds timeout,
                                raw_request_callback_t completion,
                                runtime::mesh::service_liveness_registry_t::connection_t admission,
                                std::shared_ptr<task_completion_source_t<void>> admitted)
{
    auto finish = [completion = std::move (completion),
                   admitted] (result_t<raw_request_completion_t> result) mutable {
        if (admitted && (!result || result.value ().terminal != zlink::request_result_t::ok))
            admitted->complete (raw_request_admission_failure (result));
        completion (std::move (result));
    };
    // Route selection happens synchronously inside .async(). Keep that initial
    // admission boundary separate from the pending terminal: the same errno
    // has different meaning after Core has issued a WRITABLE wait token.
    try {
        if (target_routing_id.empty () || parts.empty ()
            || timeout <= std::chrono::milliseconds::zero ()) {
            throw std::invalid_argument ("raw route request requires target, parts and timeout");
        }
        std::optional<request_submission_stages_t> stages;
        {
            std::lock_guard lock (*_socket_mutex);
            if (_socket == nullptr) {
                finish (result_t<raw_request_completion_t>::success (
                  raw_request_completion_t{zlink::request_result_t::terminated, {}}));
                return {};
            }
            if (!admission && _request_receive_source)
                admission = _request_receive_source (target_routing_id);
            auto operation = std::move (_socket->request (zlink::routing_id_t::from (
                                          target_routing_id.data (), target_routing_id.size ())))
                               .message (materialize_binding_part (std::move (parts[0])));
            for (std::size_t index = 1; index < parts.size (); ++index) {
                operation = std::move (operation).message (
                  materialize_binding_part (std::move (parts[index])));
            }
            stages.emplace (submit_request_once (
              [&] { return std::move (operation).timeout (timeout).async (); }));
        }
        // Allocate the withdrawal before finish moves into the observer, so that a failure
        // here still reaches it.
        std::shared_ptr<request_withdrawal_t> withdrawal;
        waiting_request_t waiting;
        if (stages->admission) {
            withdrawal = std::make_shared<request_withdrawal_t> ();
            waiting = std::make_unique<waiting_route_request_t> (withdrawal);
        }
        auto observe =
          [finish = std::move (finish)] (result_t<raw_request_completion_t> completion) mutable {
              finish (std::move (completion));
          };
        if (waiting)
            observe_request_completion (std::move (*stages), std::move (observe),
                                        std::move (admission), admitted, {}, {},
                                        request_waiting_t{std::move (withdrawal)});
        else
            observe_request_completion (std::move (*stages), std::move (observe),
                                        std::move (admission), admitted);
        return waiting;
    }
    catch (const std::exception &error) {
        finish (raw_request_failure_result (error, raw_request_failure_phase_t::initial_admission));
    }
    catch (...) {
        finish (result_t<raw_request_completion_t>::failure (
          framework_error_kind_t::internal_failure, "raw route request submission failed"));
    }
    return {};
}

void raw_route_port_t::set_pollin_enabled_locked (bool enabled)
{
    if (_pollin_enabled == enabled)
        return;
    _poller->modify (*_socket, poll_interest_events (_receive_events, enabled, _pollout_enabled));
    _pollin_enabled = enabled;
}

std::optional<zlink::poll_event_flag_t> raw_route_port_t::poll (std::chrono::milliseconds timeout,
                                                                bool accept_application_receive)
{
    std::lock_guard lock (_poller_mutex);
    if (_socket == nullptr)
        return std::nullopt;
    zlink::poll_event_t events[3];
    set_pollin_enabled_locked (accept_application_receive);
    const auto count = _poller->wait (events, 3, timeout);
    auto readiness = zlink::poll_event_flag_t::none;
    bool wake = false;
    for (int index = 0; index < count; ++index) {
        if (_wake_timer.is_event (events[index])) {
            _wake_timer.consume ();
            wake = true;
        } else if (events[index].slot == _poller_slot) {
            readiness = static_cast<zlink::poll_event_flag_t> (
              static_cast<short> (readiness)
              | (static_cast<short> (events[index].revents)
                 & static_cast<short> (_receive_events
                                       | zlink::poll_event_flag_t::pollcompletion)));
        } else {
            // Other shared-poller sources wake management;
            // their owner drains them without claiming ordinary records.
            wake = true;
        }
    }
    if (readiness != zlink::poll_event_flag_t::none || wake || count != 0)
        return readiness;
    return std::nullopt;
}

bool raw_route_port_t::pollin_differs (bool enabled)
{
    std::lock_guard lock (_poller_mutex);
    return _socket != nullptr && _pollin_enabled != enabled;
}

void raw_route_port_t::set_pollin_enabled (bool enabled)
{
    std::lock_guard lock (_poller_mutex);
    if (_socket != nullptr)
        set_pollin_enabled_locked (enabled);
}

bool raw_route_port_t::set_pollout_enabled (bool enabled) noexcept
{
    std::lock_guard lock (_poller_mutex);
    if (_socket == nullptr || _poller == nullptr || _pollout_enabled == enabled)
        return true;
    try {
        _poller->modify (*_socket,
                         poll_interest_events (_receive_events, _pollin_enabled, enabled));
        _pollout_enabled = enabled;
        return true;
    }
    catch (...) {
        return false;
    }
}

void raw_route_port_t::signal_activity () noexcept
{
    _wake_timer.signal ();
}

bool raw_route_port_t::receive_if_ready (zlink::received_t &record,
                                         zlink::poll_event_flag_t revents,
                                         std::uint64_t *read)
{
    std::lock_guard lock (*_socket_mutex);
    if (_socket == nullptr
        || (static_cast<short> (revents) & static_cast<short> (zlink::poll_event_flag_t::pollin))
             == 0) {
        return false;
    }
    const int result = _socket->recv (record, zlink::recv_flags_t::dontwait);
    if (result == static_cast<int> (zlink::recv_result_t::no_data)) {
        return false;
    }
    if (result == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        return false;
    }
    if (result != 0) {
        throw std::runtime_error ("raw route receive failed with result " + std::to_string (result)
                                  + " and errno " + std::to_string (errno));
    }
    if (read) {
        // The socket gate serializes readers and immediate submissions.
        *read = _reads->load (std::memory_order_relaxed) + 1;
        _reads->store (*read, std::memory_order_release);
    }
    if (!record.routing_id ()) {
        throw std::runtime_error ("raw ROUTER receive omitted source routing id");
    }
    return true;
}

std::optional<raw_received_t> raw_route_port_t::receive_if_ready (zlink::poll_event_flag_t revents)
{
    zlink::received_t record;
    if (!receive_if_ready (record, revents))
        return std::nullopt;
    return record;
}

std::optional<raw_received_t> raw_route_port_t::try_receive ()
{
    return receive_if_ready (
      poll (std::chrono::milliseconds::zero ()).value_or (zlink::poll_event_flag_t::none));
}

bool raw_route_port_t::reply (const raw_received_t &request, raw_message_t parts)
{
    return reply (request, materialize_binding_parts (std::move (parts)));
}

bool raw_route_port_t::reply (const raw_received_t &request, std::vector<zlink::message_t> messages)
{
    if (!request.routing_id () || !request.reply_token ())
        throw std::invalid_argument ("raw route reply requires request context and message parts");
    return reply (*request.routing_id (), *request.reply_token (), std::move (messages));
}

bool raw_route_port_t::reply (const zlink::routing_id_t &source,
                              const zlink::reply_token_t &token,
                              raw_message_t parts)
{
    return reply (source, token, materialize_binding_parts (std::move (parts)));
}

bool raw_route_port_t::reply (const zlink::routing_id_t &source,
                              const zlink::reply_token_t &token,
                              std::vector<zlink::message_t> messages)
{
    return reply_with_outcome (source, token, std::move (messages))
           == raw_reply_outcome_t::delivered;
}

raw_reply_outcome_t raw_route_port_t::reply_with_outcome (const zlink::routing_id_t &source,
                                                          const zlink::reply_token_t &token,
                                                          std::vector<zlink::message_t> messages)
{
    if (messages.empty ())
        throw std::invalid_argument ("raw route reply requires request context and message parts");
    std::lock_guard lock (*_socket_mutex);
    if (_socket == nullptr)
        return raw_reply_outcome_t::terminated;
    auto operation = std::move (_socket->reply (source, token)).message (messages[0]);
    for (std::size_t index = 1; index < messages.size (); ++index)
        operation = std::move (operation).message (messages[index]);
    try {
        std::move (operation).submit ();
        return raw_reply_outcome_t::delivered;
    }
    catch (const zlink::submit_error_t &error) {
        return reply_outcome (error);
    }
}

raw_reply_outcome_t raw_route_port_t::reply_with_outcome (const zlink::routing_id_t &source,
                                                          const zlink::reply_token_t &token,
                                                          zlink::message_t &message,
                                                          std::exception_ptr &error)
{
    std::lock_guard lock (*_socket_mutex);
    if (_socket == nullptr)
        return raw_reply_outcome_t::terminated;
    try {
        // The binding gives the message back when the submit fails.
        _socket->reply (source, token).message (message).submit ();
        return raw_reply_outcome_t::delivered;
    }
    catch (const zlink::submit_error_t &submit_error) {
        error = std::current_exception ();
        return reply_outcome (submit_error);
    }
}

bool raw_route_port_t::disconnect_route (const zlink::routing_id_t &peer,
                                         std::uint64_t route_generation)
{
    // close() takes this mutex too, so the socket stays open without the socket mutex below.
    std::lock_guard lock (_poller_mutex);
    if (_socket == nullptr)
        return false;
    const auto routes = [&] {
        std::lock_guard socket_lock (*_socket_mutex);
        return _socket->routes_snapshot ();
    }();
    const bool selected = std::any_of (routes.begin (), routes.end (), [&] (const auto &route) {
        return route.route_generation == route_generation && route.routing_id == peer;
    });
    if (!selected)
        return false;
    runtime::disconnect_rid_if_present ([&] { _socket->disconnect_rid (peer); });
    return true;
}

void raw_route_port_t::close ()
{
    _wake_timer.signal ();
    std::scoped_lock lock (_poller_mutex, *_socket_mutex);
    _wake_timer.detach ();
    auto *socket = _socket;
    if (_owned_poller) {
        _owned_poller->close ();
    } else if (socket != nullptr) {
        _poller->remove (*socket);
    }
    _socket = nullptr;
}

} // namespace zlink::framework::detail::backend
