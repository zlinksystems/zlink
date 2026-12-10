/* SPDX-License-Identifier: Elastic-2.0 */

#include "actor_gateway_runtime.hpp"
#include "actor_ref_access.hpp"

#include "runtime/streams/connect_token_verification.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/streams/stream_header_codec.hpp"

#include "runtime/messaging/failure_origin_wire.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include <nlohmann/json.hpp>
#include <algorithm>
#include <atomic>
#include <cassert>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace zlink::framework
{

using detail::stream_header_flags_t;
using detail::stream_header_t;
using detail::stream_message_kind_t;

namespace detail
{

void restore_session_stream_on_lane (const std::shared_ptr<actor_gateway_state_t> &state,
                                     const std::string &actor_id,
                                     const std::string &session_id,
                                     std::uint64_t binding_token,
                                     actor_session_binding_snapshot_t snapshot);

class bound_session_delivery_fence_t
{
  public:
    explicit bound_session_delivery_fence_t (std::shared_ptr<actor_gateway_state_t> state) :
        _state (std::move (state))
    {
    }

    bool try_add ()
    {
        std::lock_guard lock (_mutex);
        if (_sealed)
            return false;
        ++_pending;
        return true;
    }

    void complete (result_t<void> result)
    {
        std::function<void (result_t<void>)> settled;
        std::optional<result_t<void>> terminal;
        {
            std::lock_guard lock (_mutex);
            if (!result && !_failure)
                _failure.emplace (std::move (result));
            if (_pending != 0)
                --_pending;
            take_terminal_unlocked (settled, terminal);
        }
        if (settled) {
            invoke_settled (settled, std::move (*terminal));
        }
    }

    void seal (result_t<void> result, std::function<void (result_t<void>)> settled)
    {
        std::function<void (result_t<void>)> ready;
        std::optional<result_t<void>> terminal;
        {
            std::lock_guard lock (_mutex);
            if (!result && !_failure)
                _failure.emplace (std::move (result));
            _sealed = true;
            _settled = std::move (settled);
            take_terminal_unlocked (ready, terminal);
        }
        if (ready) {
            invoke_settled (ready, std::move (*terminal));
        }
    }

  private:
    void invoke_settled (const std::function<void (result_t<void>)> &settled,
                         result_t<void> terminal) noexcept
    {
        try {
            settled (std::move (terminal));
        }
        catch (...) {
            dispatch_error_reporter_t (_state->dispatch).report_lazy ([&] {
                return message_dispatch_error_event_t{
                  .surface = dispatch_error_surface_t::spot_actor,
                  .message_kind = dispatch_message_kind_t::control,
                  .reason = dispatch_error_reason_t::handler_exception,
                  .action = dispatch_error_action_t::drop,
                  .exception = std::current_exception ()};
            });
        }
    }

    void take_terminal_unlocked (std::function<void (result_t<void>)> &settled,
                                 std::optional<result_t<void>> &terminal)
    {
        if (!_sealed || _pending != 0 || !_settled)
            return;
        settled = std::move (_settled);
        terminal.emplace (_failure ? std::move (*_failure) : result_t<void>::success ());
    }

    std::shared_ptr<actor_gateway_state_t> _state;
    std::mutex _mutex;
    std::size_t _pending = 0;
    bool _sealed = false;
    std::optional<result_t<void>> _failure;
    std::function<void (result_t<void>)> _settled;
};

} // namespace detail

namespace
{
constexpr std::uint16_t actor_binding_generation = 1;

void require_valid_raw_message (const zlink::message_t &message)
{
    if (!message.valid ())
        throw std::invalid_argument ("raw Message must be valid");
}

std::string join_completion_delivery_key (const actor_ref_t &actor_ref)
{
    return std::string (detail::actor_ref_access_t::actor_type (actor_ref)) + ":"
           + std::string (actor_ref.actor_id ().value ()) + ":"
           + std::to_string (actor_ref.object_generation ());
}

actor_ref_t merge_actor_type (const actor_ref_t &candidate, const actor_ref_t &current)
{
    const auto candidate_type = detail::actor_ref_access_t::actor_type (candidate);
    const auto current_type = detail::actor_ref_access_t::actor_type (current);
    if (candidate_type.empty () && !current_type.empty ()) {
        return detail::actor_ref_access_t::with_actor_type (candidate, std::string (current_type));
    }
    return candidate;
}

bool actor_types_compatible (const actor_ref_t &left, const actor_ref_t &right) noexcept
{
    const auto left_type = detail::actor_ref_access_t::actor_type (left);
    const auto right_type = detail::actor_ref_access_t::actor_type (right);
    return left_type.empty () || right_type.empty () || left_type == right_type;
}

//  `reason` is what a reader has to go on: message-flow tracing §3 fixes the value set, and
//  `stage`/`result` are emitted only at `detailed`. Reporting an unavailable delivery executor as
//  `target_closed` therefore read as "the client's session went away" in every errors-mode log,
//  which is a different defect with a different fix. Observability §3 keeps `backpressure` for a
//  send path or queue that is momentarily short of capacity, so let the caller pick.
void trace_detached_bound_session_send_failure (
  const std::shared_ptr<detail::actor_gateway_state_t> &state,
  const std::string &actor_id,
  std::string_view result,
  message_flow_reason_t reason,
  const zlink::routing_id_t *session_rid,
  const std::string *session_rid_hex)
{
    detail::message_flow_tracer_t (state->dispatch).trace (message_flow_outcome_t::dropped, [&] {
        auto event = message_flow_event_t{
          message_flow_outcome_t::dropped, dispatch_error_surface_t::stream_session,
          dispatch_message_kind_t::send, std::string ("bound_session_push")};
        event.actor_id = actor_id;
        if (session_rid)
            event.stream_session_id = session_rid->to_hex ();
        else if (session_rid_hex)
            event.stream_session_id = *session_rid_hex;
        event.detail_stage = "detached_delivery";
        event.detail_result = std::string (result);
        event.reason = reason;
        return event;
    });
}

void observe_bound_session_write (
  const std::shared_ptr<detail::actor_gateway_state_t> &state,
  std::string actor_id,
  task_t<void> task,
  std::shared_ptr<detail::bound_session_delivery_fence_t> fence = {})
{
    auto running = std::make_shared<task_t<void>> (std::move (task));
    detail::observe_task_terminal (
      *running, [running, state, actor_id = std::move (actor_id),
                 fence = std::move (fence)] (const result_t<void> &terminal) {
          if (fence)
              fence->complete (terminal);
          if (!terminal)
              trace_detached_bound_session_send_failure (
                state, actor_id, "accepted=true detached=true",
                message_flow_reason_t::target_closed, nullptr, nullptr);
      });
}

std::string failure_text (const result_t<void> &terminal)
{
    return terminal.error () ? terminal.error ()->what () : "unknown failure";
}

//  The client must learn the Actor slot (`$zlink.actor.bound`) and its generation
//  (`$zlink.actor.generation`) before the binding is usable. When either write fails the binding
//  ends through the one disconnect path a closed Session uses: the owner's disconnect dispatch
//  runs once, then the binding is unbound and `$zlink.actor.unbound` is sent. Ending it with the
//  unbind alone would mark the Actor disconnected and the later Session close would find nothing
//  to dispatch.
void observe_binding_notification (const std::shared_ptr<detail::actor_gateway_state_t> &state,
                                   std::string actor_id,
                                   std::function<task_t<void> ()> disconnect,
                                   task_t<void> task)
{
    auto running = std::make_shared<task_t<void>> (std::move (task));
    detail::observe_task_terminal (
      *running, [running, state, actor_id = std::move (actor_id),
                 disconnect = std::move (disconnect)] (const result_t<void> &terminal) {
          if (terminal)
              return;
          trace_detached_bound_session_send_failure (
            state, actor_id, "binding_notification_failed=" + failure_text (terminal),
            message_flow_reason_t::target_closed, nullptr, nullptr);
          auto disconnecting = std::make_shared<task_t<void>> (disconnect ());
          detail::observe_task_terminal (*disconnecting, [disconnecting, state, actor_id] (
                                                           const result_t<void> &disconnected) {
              if (!disconnected)
                  trace_detached_bound_session_send_failure (
                    state, actor_id, "binding_notification_disconnect_failed=" + failure_text (disconnected),
                    message_flow_reason_t::target_closed, nullptr, nullptr);
          });
      });
}

bool drain_bound_session_sends (
  const std::shared_ptr<detail::actor_gateway_state_t> &state,
  const detail::actor_gateway_state_t::bound_session_send_queue_key_t &queue_key)
{
    using pending_t = detail::actor_gateway_state_t::pending_bound_session_send_t;
    using work_t = std::function<task_t<result_t<void>> ()>;
    using selection_t = std::pair<std::shared_ptr<pending_t>, std::shared_ptr<work_t>>;
    auto [pending, work] = state->sync ([&] () -> selection_t {
        const auto found = state->pending_bound_session_sends.find (queue_key);
        if (found == state->pending_bound_session_sends.end ())
            return {};
        for (const auto &entry : found->second) {
            if (!entry->dispatch) {
                // A sink invocation must return before the next invocation starts.
                if (entry->barrier || !entry->running)
                    return {};
                continue;
            }
            if (entry->barrier && entry != found->second.front ())
                return {};
            return {entry, std::make_shared<work_t> (std::move (entry->dispatch))};
        }
        return {};
    });
    if (!pending)
        return true;
    auto complete = [state, queue_key, pending] (result_t<void> terminal) {
        state->sync ([&] {
            const auto found = state->pending_bound_session_sends.find (queue_key);
            if (found != state->pending_bound_session_sends.end ()) {
                std::erase (found->second, pending);
                if (found->second.empty ())
                    state->pending_bound_session_sends.erase (found);
            }
        });
        if (pending->completion)
            pending->completion (std::move (terminal));
        (void) drain_bound_session_sends (state, queue_key);
    };
    auto invoke = [state, queue_key, pending, work, complete] () mutable {
        try {
            auto running = std::make_shared<task_t<result_t<void>>> ((*work) ());
            state->sync ([&] { pending->running = running; });
            detail::observe_task_terminal (
              *running, [running, work, complete] (const result_t<result_t<void>> &terminal) {
                  complete (terminal
                              ? terminal.value ()
                              : detail::result_access_t::failure<void> (terminal.exception ()));
              });
            (void) drain_bound_session_sends (state, queue_key);
        }
        catch (...) {
            complete (detail::current_exception_result<void> ());
        }
    };
    if (!pending->barrier) {
        invoke ();
        return true;
    }
    if (detail::submit_blocking_call (std::move (invoke)))
        return true;
    complete (result_t<void>::failure (framework_error_kind_t::shutting_down,
                                       "bound Session egress executor is stopping"));
    return false;
}

result_t<void> enqueue_bound_session_send (
  const std::shared_ptr<detail::actor_gateway_state_t> &state,
  const detail::actor_gateway_state_t::bound_session_send_queue_key_t &queue_key,
  const std::string &actor_id,
  detail::actor_gateway_state_t::pending_bound_session_send_t pending,
  std::optional<std::uint64_t> stream_binding_token,
  const std::shared_ptr<detail::bound_session_sink_t> &expected_sink = {})
{
    const auto admission = state->sync ([&] () -> result_t<void> {
        if (stream_binding_token || expected_sink) {
            const auto current = state->actors_by_id.find (actor_id);
            const auto current_sink = state->bound_session_sinks.find (actor_id);
            if (current == state->actors_by_id.end () || !current->second.bound
                || (stream_binding_token && current->second.binding_token != *stream_binding_token)
                || (expected_sink
                    && (current_sink == state->bound_session_sinks.end ()
                        || current_sink->second != expected_sink)))
                return detail::boundary_failure<void> (detail::boundary_error_t::disconnected,
                                                       "actor session is disconnected");
        }
        state->pending_bound_session_sends[queue_key].push_back (
          std::make_shared<detail::actor_gateway_state_t::pending_bound_session_send_t> (
            std::move (pending)));
        return result_t<void>::success ();
    });
    if (!admission) {
        auto failure = detail::result_access_t::failure<void> (admission.exception ());
        if (pending.completion)
            pending.completion (failure);
        return failure;
    }
    if (drain_bound_session_sends (state, queue_key))
        return result_t<void>::success ();
    return detail::boundary_failure<void> (
      detail::boundary_error_t::timed_out,
      "bound Session detached send queue did not accept the push");
}

detail::actor_gateway_state_t::bound_session_send_queue_key_t
bound_session_send_queue_key (const std::string &actor_id,
                              const detail::actor_bound_session_route_t &route)
{
    return {actor_id,
            route.node_rid.to_hex (),
            route.session_rid ? std::optional<std::string> (route.session_rid->to_hex ())
                              : std::nullopt,
            route.binding_generation,
            route.binding_token,
            false};
}

detail::actor_gateway_state_t::bound_session_send_queue_key_t
bound_session_send_queue_key (const std::string &actor_id, const detail::actor_record_t &record)
{
    if (record.bound_session_route)
        return bound_session_send_queue_key (actor_id, *record.bound_session_route);
    return {actor_id,
            {},
            record.source_session_rid
              ? std::optional<std::string> (record.source_session_rid->to_hex ())
              : std::nullopt,
            record.source_binding_generation,
            0,
            true};
}

void drain_session_relay (const std::shared_ptr<detail::actor_gateway_state_t> &state,
                          const std::string &actor_id)
{
    /* Trampoline: a dispatch that settles synchronously continues the FIFO
     * inside this loop instead of recursing, so a burst of immediate
     * completions cannot grow the stack with the queue length. Only a
     * completion that fires after this frame returned re-enters the drain. */
    for (;;) {
        const auto pending = state->sync (
          [&] () -> std::optional<detail::actor_gateway_state_t::pending_session_relay_t> {
              const auto found = state->pending_session_relays.find (actor_id);
              if (found == state->pending_session_relays.end () || found->second.empty ()) {
                  state->pending_session_relays.erase (actor_id);
                  state->active_session_relays.erase (actor_id);
                  return std::nullopt;
              }
              auto pending = std::move (found->second.front ());
              found->second.pop_front ();
              return pending;
          });
        if (!pending)
            return;

        /* Frame-owned copies: the catch blocks must not read through the
         * pending object after it moved into the completion observer. */
        const auto completion = pending->completion;
        const auto packet_name = pending->packet_name;
        try {
            /* The running coroutine frame references the closure inside
             * pending.dispatch; the observer below keeps `pending` (and that
             * closure's heap storage) alive until completion — do not shrink
             * the dispatch closure below SBO size. */
            auto dispatch =
              std::make_shared<std::function<task_t<void> ()>> (std::move (pending->dispatch));
            auto dispatched = std::make_shared<task_t<void>> ((*dispatch) ());
            /* Whoever loses the exchange race hands the next turn to the
             * winner: a synchronous completion lets this loop continue, an
             * asynchronous one re-enters the drain from its own frame. */
            auto continue_gate = std::make_shared<std::atomic<bool>> (false);
            detail::observe_task_completion (
              *dispatched, [state, actor_id, pending = std::move (*pending), dispatch, dispatched,
                            continue_gate] (const result_t<void> &result) mutable {
                  if (!result) {
                      detail::dispatch_error_reporter_t (state->dispatch).report_lazy ([&] {
                          return message_dispatch_error_event_t{
                            .surface = dispatch_error_surface_t::spot_actor,
                            .message_kind = dispatch_message_kind_t::actor_send,
                            .reason = detail::dispatch_reason_from_error (result.error ()),
                            .action = dispatch_error_action_t::drop,
                            .packet_name = pending.packet_name,
                            .actor_id = actor_id,
                            .exception = result.error ()
                                           ? std::make_exception_ptr (*result.error ())
                                           : std::exception_ptr{}};
                      });
                  }
                  pending.completion->complete (result);
                  if (continue_gate->exchange (true))
                      drain_session_relay (state, actor_id);
              });
            if (!continue_gate->exchange (true)) {
                /* Still dispatching: the completion observer owns the next
                 * drain turn. */
                return;
            }
            continue;
        }
        catch (const framework_exception_t &error) {
            detail::dispatch_error_reporter_t (state->dispatch).report_lazy ([&] {
                return message_dispatch_error_event_t{
                  .surface = dispatch_error_surface_t::spot_actor,
                  .message_kind = dispatch_message_kind_t::actor_send,
                  .reason = detail::dispatch_reason_from_error (&error),
                  .action = dispatch_error_action_t::drop,
                  .packet_name = packet_name,
                  .actor_id = actor_id,
                  .exception = std::make_exception_ptr (error)};
            });
            completion->complete (detail::result_access_t::failure<void> (error));
        }
        catch (const std::exception &error) {
            const framework_exception_t failure (framework_error_kind_t::internal_failure,
                                                 error.what ());
            detail::dispatch_error_reporter_t (state->dispatch).report_lazy ([&] {
                return message_dispatch_error_event_t{
                  .surface = dispatch_error_surface_t::spot_actor,
                  .message_kind = dispatch_message_kind_t::actor_send,
                  .reason = dispatch_error_reason_t::handler_exception,
                  .action = dispatch_error_action_t::drop,
                  .packet_name = packet_name,
                  .actor_id = actor_id,
                  .exception = std::make_exception_ptr (failure)};
            });
            completion->complete (
              result_t<void>::failure (framework_error_kind_t::internal_failure, error.what ()));
        }
        catch (...) {
            const auto exception = std::current_exception ();
            detail::dispatch_error_reporter_t (state->dispatch).report_lazy ([&] {
                return message_dispatch_error_event_t{
                  .surface = dispatch_error_surface_t::spot_actor,
                  .message_kind = dispatch_message_kind_t::actor_send,
                  .reason = dispatch_error_reason_t::handler_exception,
                  .action = dispatch_error_action_t::drop,
                  .packet_name = packet_name,
                  .actor_id = actor_id,
                  .exception = exception};
            });
            completion->complete (
              result_t<void>::failure (framework_error_kind_t::internal_failure,
                                       "actor session relay threw a non-standard exception"));
        }
    }
}

task_t<void> enqueue_session_relay (const std::shared_ptr<detail::actor_gateway_state_t> &state,
                                    std::string actor_id,
                                    std::string packet_name,
                                    std::function<task_t<void> ()> dispatch)
{
    auto completion = std::make_shared<task_completion_source_t<void>> ();
    auto task = completion->task ();
    const auto start_drain = state->sync ([&] {
        auto &queue = state->pending_session_relays[actor_id];
        queue.push_back ({std::move (dispatch), completion, std::move (packet_name)});
        return state->active_session_relays.insert (actor_id).second;
    });
    if (start_drain)
        drain_session_relay (state, actor_id);
    return task;
}

template <typename TProjectReply>
request_task_t<message_t> complete_session_actor_relay_request (
  std::shared_ptr<detail::actor_gateway_state_t> state,
  detail::actor_gateway_state_t::relay_dispatcher_t submit,
  actor_ref_t actor,
  actor_context_t actor_context,
  detail::stream_header_t relay_header,
  zlink::message_t payload,
  std::optional<detail::bound_session_relay_source_t> relay_source,
  std::chrono::milliseconds timeout,
  TProjectReply project_reply,
  std::shared_ptr<task_completion_source_t<void>> admitted = {})
{
    if (admitted) {
        auto source = co_await detail::request_admission_source_t{};
        auto stage = source->task ();
        detail::observe_task_terminal (
          stage, [admitted] (const auto &result) { admitted->complete (result); });
    }
    // This dispatcher submits this relay operation. Its explicit connection
    // excludes any infrastructure request awaited inside the submission.
    auto dispatcher = [submit = std::move (submit)] (auto &&...args) mutable {
        return detail::request_submission (submit (std::forward<decltype (args)> (args)...));
    };
    const auto dispatched = co_await dispatcher (actor, std::move (actor_context), relay_header,
                                                 payload, std::move (relay_source), timeout);
    if (!dispatched) {
        const framework_exception_t missing_reply (framework_error_kind_t::protocol_error,
                                                   "actor relay request has no reply");
        detail::dispatch_error_reporter_t (state->dispatch).report_lazy ([&] {
            return message_dispatch_error_event_t{dispatch_error_surface_t::spot_actor,
                                                  dispatch_message_kind_t::actor_request,
                                                  dispatch_error_reason_t::reply_path_missing,
                                                  dispatch_error_action_t::fail_caller,
                                                  {},
                                                  std::nullopt,
                                                  std::nullopt,
                                                  std::nullopt,
                                                  std::string (actor.actor_id ().value ()),
                                                  std::nullopt,
                                                  std::nullopt,
                                                  std::make_exception_ptr (missing_reply)};
        });
        throw missing_reply;
    }
    co_return project_reply (std::move (*dispatched));
}

std::shared_ptr<task_completion_source_t<void>>
actor_disconnect_terminal (const std::shared_ptr<task_completion_source_t<void>> &current = {})
{
    if (current)
        return current;
    static const auto completion = [] {
        auto ready = std::make_shared<task_completion_source_t<void>> ();
        ready->complete (result_t<void>::success ());
        return ready;
    }();
    return completion;
}

bool admit_actor_disconnect (detail::actor_record_t &record)
{
    if (record.disconnected)
        return false;
    record.disconnected = std::make_shared<task_completion_source_t<void>> ();
    record.bound = false;
    return true;
}

task_t<void> complete_session_actor_disconnect_notification (
  std::shared_ptr<detail::actor_gateway_state_t> state,
  detail::actor_gateway_state_t::disconnect_dispatcher_t dispatcher,
  actor_ref_t actor,
  std::string session_id,
  std::uint64_t binding_token,
  std::optional<runtime::stateful::stream_binding_t> binding = std::nullopt,
  std::function<task_t<void> (runtime::stateful::stream_binding_t)> cleanup = {})
{
    std::exception_ptr failure;
    try {
        if (dispatcher)
            co_await dispatcher (actor, binding);
    }
    catch (...) {
        failure = std::current_exception ();
    }
    try {
        if (binding && cleanup)
            co_await cleanup (*binding);
    }
    catch (...) {
        if (!failure)
            failure = std::current_exception ();
    }
    if (binding_token != 0) {
        detail::actor_gateway_runtime_t (state).unbind_session_stream (
          std::string (actor.actor_id ().value ()), std::move (session_id), binding_token);
    }
    if (failure) {
        detail::dispatch_error_reporter_t (state->dispatch).report_lazy ([&] {
            return message_dispatch_error_event_t{
              .surface = dispatch_error_surface_t::spot_actor,
              .message_kind = dispatch_message_kind_t::actor_request,
              .reason = dispatch_error_reason_t::handler_exception,
              .action = dispatch_error_action_t::drop,
              .packet_name = runtime::protocol::session_disconnected_packet_name,
              .actor_id = std::string (actor.actor_id ().value ()),
              .exception = failure};
        });
        std::rethrow_exception (failure);
    }
    co_return;
}

} // namespace

namespace detail
{

namespace
{
// Service command correlation owns Actor replies; STREAM requires a nonzero sequence.
constexpr std::uint64_t actor_wire_request_sequence = 1;

struct stream_relay_dispatch_state_t
{
    stream_header_t header;
    std::shared_ptr<stream_reply_submission_t> reply_submission;
};

thread_local std::vector<stream_relay_dispatch_state_t> stream_relay_headers;

stream_header_t actor_relay_header (stream_message_kind_t kind, std::string packet_name)
{
    return stream_header_t (kind, stream_codec_t::json, stream_header_flags_t::none, std::nullopt,
                            std::move (packet_name));
}

}

runtime::messaging::message_parts_t
encode_actor_packet (const runtime::messaging::envelope_header_t &header, zlink::message_t body)
{
    using runtime::messaging::message_kind_t;
    stream_header_view_t wire{
      {header.kind == message_kind_t::command ? stream_message_kind_t::send
                                              : stream_message_kind_t::request,
       stream_codec_from_content_type (header.content_type),
       stream_header_flags_t::none,
       header.kind == message_kind_t::command ? std::nullopt
                                              : std::make_optional (actor_wire_request_sequence),
       header.message_name,
       header.correlation_id.empty ()
         ? std::nullopt
         : std::make_optional (std::string_view (header.correlation_id)),
       std::nullopt,
       std::nullopt,
       std::nullopt},
      header.metadata.values ()};
    // Match the owning header's empty-id and incomplete-pair semantics.
    if (header.flow_id && header.flow_origin) {
        if (!header.flow_id->empty ())
            wire.flow_id = *header.flow_id;
        wire.flow_origin = header.flow_origin;
    }
    propagate_stream_header_flow (wire);
    auto encoded = encode_stream_header_message (wire);
    return {std::move (encoded.value ()), std::move (body)};
}

namespace
{
result_t<runtime::messaging::envelope_header_t> decode_actor_packet_header (
  std::span<const std::byte> bytes, stream_message_kind_t expected_kind, bool capture_flow)
{
    using runtime::messaging::envelope_header_t;
    using runtime::messaging::header_text_t;
    using runtime::messaging::message_kind_t;
    envelope_header_t header{.content_type = {}};
    auto add_metadata = [&] (std::string_view key, std::string_view value) {
        header.metadata.insert_or_assign (std::string (key), std::string (value));
    };
    const auto decoded = decode_stream_header_view (bytes, capture_flow, std::ref (add_metadata));
    if (!decoded)
        return result_access_t::failure<envelope_header_t> (decoded.exception ());
    const auto &wire = decoded.value ();
    if (wire.kind != expected_kind)
        return result_t<envelope_header_t>::failure (
          framework_error_kind_t::protocol_error,
          "Actor STREAM kind does not match its service command");
    header.kind = wire.kind == stream_message_kind_t::send ? message_kind_t::command
                                                           : message_kind_t::request;
    header.channel_name = header_text_t::view (actor_message_channel_name);
    header.content_type = header_text_t::view (stream_content_type (wire.codec));
    header.message_name = wire.packet_name;
    if (wire.correlation_id)
        header.correlation_id = *wire.correlation_id;
    if (wire.flow_id)
        header.flow_id.emplace (*wire.flow_id);
    header.flow_origin = wire.flow_origin;
    return result_t<envelope_header_t>::success (std::move (header));
}
} // namespace

result_t<runtime::messaging::envelope_header_t>
decode_actor_packet_header (const runtime::messaging::message_parts_t &parts,
                            stream_message_kind_t expected_kind,
                            bool capture_flow)
{
    if (parts.size () != 2)
        return result_t<runtime::messaging::envelope_header_t>::failure (
          framework_error_kind_t::protocol_error, "Actor typed message requires two parts");
    return decode_actor_packet_header (parts.part_bytes (0), expected_kind, capture_flow);
}

result_t<runtime::messaging::envelope_header_t> decode_actor_packet_header (
  const zlink::message_t &header_part, stream_message_kind_t expected_kind, bool capture_flow)
{
    return decode_actor_packet_header (header_part.bytes (), expected_kind, capture_flow);
}

runtime::messaging::message_parts_t
encode_actor_reply (const runtime::messaging::envelope_header_t &header, zlink::message_t body)
{
    const bool error = header.kind == runtime::messaging::message_kind_t::error;
    stream_header_t wire (error ? stream_message_kind_t::error : stream_message_kind_t::response,
                          error ? stream_codec_t::json
                                : stream_codec_from_content_type (header.content_type),
                          stream_header_flags_t::none, actor_wire_request_sequence, "",
                          stream_metadata_t (header.metadata.values ()));
    if (error) {
        body = stream_error_payload (
          header.error_code.value_or (stream_error_code (framework_error_kind_t::internal_failure)),
          header.error_message.value_or ("Actor handler failed"));
    }
    stream_runtime_t::propagate_flow (wire);
    auto encoded = stream_runtime_t (nullptr).encode_frame (wire, body);
    return runtime::messaging::message_parts_t (
      std::vector<zlink::message_t>{zlink::message_t::from (std::move (encoded.value ()))});
}

result_t<std::optional<zlink::message_t>>
decode_actor_reply (const runtime::messaging::message_parts_t &parts)
{
    try {
        auto [header, body] = stream_runtime_t::decode_frame (parts.items (), false);
        if (!header.packet_name ().empty ()
            || (header.kind () != stream_message_kind_t::response
                && header.kind () != stream_message_kind_t::error))
            return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::protocol_error,
              "Actor reply requires an unnamed Response or Error");
        if (header.kind () == stream_message_kind_t::error) {
            const auto payload = nlohmann::json::parse (body.to_string ());
            const auto code = payload.at ("code").get<std::string> ();
            const auto message = payload.at ("message").get<std::string> ();
            auto error = runtime::messaging::request_failure_mapper_t{}.error_header_exception (
              code, message, "Actor request");
            if (code != stream_error_code (error.kind ()))
                return result_t<std::optional<zlink::message_t>>::failure (
                  framework_error_kind_t::protocol_error,
                  "Actor Error reply uses an unknown error code");
            runtime::messaging::envelope_header_t context;
            context.metadata = header.metadata ().values ();
            return detail::result_access_t::failure<std::optional<zlink::message_t>> (
              runtime::messaging::restore_failure_origin (
                context, detail_with_message (std::move (error), message)));
        }
        return result_t<std::optional<zlink::message_t>>::success (std::move (body));
    }
    catch (const framework_exception_t &error) {
        return detail::result_access_t::failure<std::optional<zlink::message_t>> (error);
    }
    catch (const nlohmann::json::exception &error) {
        return result_t<std::optional<zlink::message_t>>::failure (
          framework_error_kind_t::protocol_error, error.what ());
    }
}

stream_relay_dispatch_scope_t::stream_relay_dispatch_scope_t (
  stream_header_t header, std::shared_ptr<stream_reply_submission_t> reply_submission)
{
    stream_relay_headers.push_back (
      stream_relay_dispatch_state_t{std::move (header), std::move (reply_submission)});
}

stream_relay_dispatch_scope_t::~stream_relay_dispatch_scope_t () noexcept
{
    if (!stream_relay_headers.empty ()) {
        stream_relay_headers.pop_back ();
    }
}

std::optional<stream_header_t> current_stream_relay_dispatch ()
{
    return stream_relay_headers.empty () ? std::nullopt
                                         : std::make_optional (stream_relay_headers.back ().header);
}

std::shared_ptr<stream_reply_submission_t> current_stream_reply_submission ()
{
    return stream_relay_headers.empty () ? nullptr : stream_relay_headers.back ().reply_submission;
}

} // namespace detail

actor_ref_t::actor_ref_t (actor_id_t actor_id,
                          std::uint64_t object_generation,
                          std::string mesh_name,
                          node_rid_t node_rid) :
    _actor_id (std::move (actor_id)),
    _object_generation (object_generation),
    _mesh_name (std::move (mesh_name)),
    _node_rid (std::move (node_rid))
{
    if (object_generation == 0
        || object_generation
             > static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ())) {
        throw std::invalid_argument ("ActorRef ObjectGeneration must be from 1 through INT64_MAX");
    }
}

const node_rid_t &actor_ref_t::node_rid () const noexcept
{
    return _node_rid;
}

const actor_id_t &actor_ref_t::actor_id () const noexcept
{
    return _actor_id;
}

std::uint64_t actor_ref_t::object_generation () const noexcept
{
    return _object_generation;
}

std::string_view actor_ref_t::mesh_name () const noexcept
{
    return _mesh_name;
}

bound_session_t::bound_session_t () : _state (std::make_shared<detail::actor_gateway_state_t> ())
{
}

bound_session_t::bound_session_t (std::shared_ptr<detail::actor_gateway_state_t> state,
                                  actor_ref_t actor_ref,
                                  std::uint64_t expected_binding_generation) :
    _state (std::move (state)),
    _actor_ref (std::make_shared<actor_ref_t> (std::move (actor_ref))),
    _expected_binding_generation (expected_binding_generation)
{
}

bound_session_t::~bound_session_t () = default;
bound_session_t::bound_session_t (bound_session_t &&) noexcept = default;
bound_session_t &bound_session_t::operator= (bound_session_t &&) noexcept = default;

bound_session_send_call_t bound_session_t::send (const message_t &payload)
{
    if (!_state) {
        return bound_session_send_call_t (send_call_t (
          result_t<void>::failure (framework_error_kind_t::protocol_error,
                                   "bound session send requires actor gateway state")));
    }
    if (!_state->serializers) {
        return bound_session_send_call_t (send_call_t (
          result_t<void>::failure (framework_error_kind_t::protocol_error,
                                   "bound session send requires a serializer registry")));
    }
    try {
        const auto codec = detail::stream_codec_from_content_type (
          _state->serializers->content_type (payload._type));
        return send_erased ("actor.push", codec,
                            detail::message_to_raw (payload, *_state->serializers));
    }
    catch (const framework_exception_t &error) {
        return bound_session_send_call_t (
          send_call_t (detail::result_access_t::failure<void> (error)));
    }
}

bound_session_send_call_t bound_session_t::send_typed (
  std::string packet_name,
  std::type_index,
  std::function<serialized_payload_t (serializer_registry_t &)> encode_payload)
{
    if (!_state || !_state->serializers) {
        return bound_session_send_call_t (send_call_t (
          result_t<void>::failure (framework_error_kind_t::protocol_error,
                                   "bound session send requires a serializer registry")));
    }
    try {
        auto serialized = encode_payload (*_state->serializers);
        auto payload = detail::encoded_payload_to_raw (serialized.payload);
        const auto codec = detail::stream_codec_from_content_type (serialized.content_type);
        return send_erased (std::move (packet_name), codec, payload);
    }
    catch (const framework_exception_t &error) {
        return bound_session_send_call_t (
          send_call_t (detail::result_access_t::failure<void> (error)));
    }
}

bound_session_send_call_t bound_session_t::send_typed (std::string packet_name,
                                                       std::type_index message_type,
                                                       const void *message)
{
    if (!_state || !_state->serializers) {
        return bound_session_send_call_t (send_call_t (
          result_t<void>::failure (framework_error_kind_t::protocol_error,
                                   "bound session send requires a serializer registry")));
    }
    try {
        auto payload =
          detail::encoded_payload_to_raw (_state->serializers->serialize (message_type, message));
        const auto codec =
          detail::stream_codec_from_content_type (_state->serializers->content_type (message_type));
        return send_erased (std::move (packet_name), codec, payload);
    }
    catch (const framework_exception_t &error) {
        return bound_session_send_call_t (
          send_call_t (detail::result_access_t::failure<void> (error)));
    }
}

task_t<void> bound_session_t::disconnect ()
{
    if (!_state || !_actor_ref) {
        return task_t<void> (result_t<void>::failure (framework_error_kind_t::not_configured,
                                                      "bound session does not reference an actor"));
    }
    std::optional<detail::actor_bound_session_route_t> route;
    detail::actor_gateway_state_t::bound_session_closer_t close;
    detail::actor_gateway_state_t::bound_session_send_queue_key_t queue_key;
    _state->sync ([&] {
        const auto found =
          _state->actors_by_id.find (std::string (_actor_ref->actor_id ().value ()));
        if (found != _state->actors_by_id.end () && found->second.bound
            && found->second.ref.object_generation () == _actor_ref->object_generation ()) {
            route = found->second.bound_session_route;
            queue_key = bound_session_send_queue_key (
              std::string (_actor_ref->actor_id ().value ()), found->second);
        }
        close = _state->bound_session_closer;
    });
    if (!route || !route->session_rid)
        return task_t<void> (result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                                      "Actor has no current session binding"));
    if (!close)
        return task_t<void> (result_t<void>::failure (framework_error_kind_t::unavailable,
                                                      "Session close transport is unavailable"));
    return close (*_actor_ref, std::move (*route),
                  [state = _state, queue_key] (std::function<task_t<bool> ()> submit,
                                               std::function<void (result_t<void>)> complete) {
                      const auto accepted = enqueue_bound_session_send (
                        state, queue_key, queue_key.actor_id,
                        {[submit = std::move (submit)] () mutable -> task_t<result_t<void>> {
                             if (co_await submit ())
                                 co_return result_t<void>::success ();
                             co_return result_t<void>::failure (framework_error_kind_t::unavailable,
                                                                "Session close was not submitted");
                         },
                         std::move (complete)},
                        std::nullopt);
                      return static_cast<bool> (accepted);
                  });
}

bound_session_send_call_t bound_session_t::send_erased (std::string packet_name,
                                                        stream_codec_t codec,
                                                        const zlink::message_t &payload)
{
    if (!_state || !_actor_ref) {
        return bound_session_send_call_t (send_call_t (result_t<void>::failure (
          framework_error_kind_t::not_configured, "bound session does not reference an actor")));
    }
    std::shared_ptr<detail::bound_session_sink_t> sink;
    std::optional<std::uint64_t> stream_binding_token;
    bool local_submission = false;
    bool udp_submission = false;
    std::shared_ptr<detail::bound_session_delivery_fence_t> completion_fence;
    detail::actor_gateway_state_t::bound_session_sender_t remote_sender;
    stream_header_t header;
    const auto actor_id = std::string (_actor_ref->actor_id ().value ());
    detail::actor_gateway_state_t::bound_session_send_queue_key_t queue_key;
    const auto admission = _state->sync ([&] () -> std::optional<result_t<void>> {
        const auto found = _state->actors_by_id.find (actor_id);
        if (const auto fence = _state->join_completion_delivery_fences.find (
              join_completion_delivery_key (*_actor_ref));
            fence != _state->join_completion_delivery_fences.end ()) {
            completion_fence = fence->second.lock ();
        }
        remote_sender = _state->bound_session_sender;
        if (found != _state->actors_by_id.end () && found->second.disconnected) {
            return detail::boundary_failure<void> (detail::boundary_error_t::disconnected,
                                                   "actor session is disconnected");
        }
        if (found == _state->actors_by_id.end () || !found->second.bound) {
            /* No record means no binding anywhere: a local bind and a remote
             * bound-session route both create one before a send can reach here
             * (record_bound_session_route_transition). Relaying such a send
             * completed the call and dropped the frame, while the other four
             * languages failed. Spec 04-actor-model §8.1 makes an operation
             * needing a bound session with no valid binding InvalidOperation. */
            if (!remote_sender) {
                return result_t<void>::failure (framework_error_kind_t::not_configured,
                                                "actor session is not bound");
            }
            return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                            "actor has no bound session");
        } else if (!actor_types_compatible (found->second.ref, *_actor_ref)) {
            return result_t<void>::failure (framework_error_kind_t::type_mismatch,
                                            "actor id is already bound to another type");
        } else if (found->second.ref.object_generation () != _actor_ref->object_generation ()) {
            return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                            "actor generation is stale");
        } else {
            /* A bound Session send consumes the route selected by its owner;
             * it must not publish a location carried by the caller's Actor
             * context. Route relocation is committed together with the
             * Session fence by command 44. */
            found->second.ref = merge_actor_type (found->second.ref, *_actor_ref);
            header = stream_header_t (stream_message_kind_t::send, codec,
                                      stream_header_flags_t::none, std::nullopt, packet_name);
            _state->bound_session_pushes.push_back (
              detail::relayed_frame_t{found->second.ref, header, payload});
            const auto found_sink = _state->bound_session_sinks.find (actor_id);
            if (found_sink != _state->bound_session_sinks.end ())
                sink = found_sink->second;
            local_submission =
              found->second.bound_session_stream_sink || !found->second.bound_session_route;
            queue_key = bound_session_send_queue_key (actor_id, found->second);
            if (found->second.bound_session_stream_sink) {
                stream_binding_token = found->second.binding_token;
                udp_submission = found->second.bound_stream && found->second.bound_stream->_state->udp;
            }
        }
        return std::nullopt;
    });
    if (admission)
        return bound_session_send_call_t (send_call_t (std::move (*admission)));
    if (!sink && !remote_sender) {
        return bound_session_send_call_t (send_call_t (result_t<void>::failure (
          framework_error_kind_t::not_configured, "actor bound session has no send sink")));
    }
    if (queue_key.actor_id.empty ()) {
        queue_key = {actor_id, {}, std::nullopt, _expected_binding_generation, 0, true};
    }
    return bound_session_send_call_t (send_call_t (
      std::move (packet_name),
      [state = _state, queue_key = std::move (queue_key), actor_id, sink = std::move (sink),
       remote_sender = std::move (remote_sender), actor_ref = *_actor_ref,
       expected_binding_generation = _expected_binding_generation, header = std::move (header),
       payload, codec, stream_binding_token, local_submission, udp_submission,
       completion_fence = std::move (completion_fence)] (
        const std::string &name, const send_call_t::metadata_map_t &,
        std::optional<std::uint8_t> channel) mutable -> task_t<void> {
          if (completion_fence && !completion_fence->try_add ())
              completion_fence.reset ();
          std::function<void (result_t<void>)> complete;
          if (completion_fence)
              complete = [completion_fence] (result_t<void> terminal) {
                  completion_fence->complete (std::move (terminal));
              };
          if (detail::message_flow_tracer_t (state->dispatch).capture_enabled ()) {
              complete = [state, actor_id, session_rid = queue_key.session_rid,
                          after = std::move (complete)] (result_t<void> terminal) {
                  if (detail::message_flow_tracer_t (state->dispatch)
                        .enabled (message_flow_log_mode_t::detailed)) {
                      detail::trace_detached_bound_session_send_stage (
                        state, actor_id, "detached_delivery_complete",
                        [&] { return terminal ? "ok" : "failed"; }, nullptr,
                        session_rid ? &*session_rid : nullptr);
                  }
                  if (!terminal)
                      trace_detached_bound_session_send_failure (
                        state, actor_id, "delivery_failed", message_flow_reason_t::target_closed,
                        nullptr, session_rid ? &*session_rid : nullptr);
                  if (after)
                      after (std::move (terminal));
              };
          }
          std::function<void ()> before_dispatch;
          if (detail::message_flow_tracer_t (state->dispatch)
                .enabled (message_flow_log_mode_t::detailed)) {
              before_dispatch = [state, actor_id, session_rid = queue_key.session_rid] {
                  if (detail::message_flow_tracer_t (state->dispatch)
                        .enabled (message_flow_log_mode_t::detailed)) {
                      detail::trace_detached_bound_session_send_stage (
                        state, actor_id, "send_bound_session_enter", [] { return "entered"; },
                        nullptr, session_rid ? &*session_rid : nullptr);
                  }
              };
          }
          std::optional<task_t<void>> udp_accepted;
          if (udp_submission && channel) {
              auto accepted = std::make_shared<task_completion_source_t<void>> ();
              udp_accepted.emplace (accepted->task ());
              complete = [accepted = std::move (accepted), after = std::move (complete)] (
                           result_t<void> terminal) mutable {
                  accepted->complete (terminal);
                  if (after)
                      after (std::move (terminal));
              };
          }
          const auto submitted = enqueue_bound_session_send (
            state, queue_key, actor_id,
            {[before_dispatch = std::move (before_dispatch), sink, remote_sender, actor_ref,
              expected_binding_generation, header, payload, codec,
              name, channel] () mutable -> task_t<result_t<void>> {
                 if (before_dispatch)
                     before_dispatch ();
                 try {
                     if (sink) {
                         co_await (*sink) (name, codec, payload, channel);
                         co_return result_t<void>::success ();
                     }
                     co_return co_await remote_sender (actor_ref, expected_binding_generation,
                                                       header, payload);
                 }
                 catch (const framework_exception_t &) {
                     // Keep the thrown object: a Core submit failure rides on it as the nested cause.
                     co_return detail::result_access_t::failure<void> (std::current_exception ());
                 }
                 catch (const std::exception &error) {
                     co_return result_t<void>::failure (framework_error_kind_t::internal_failure,
                                                        error.what ());
                 }
             },
             std::move (complete), !local_submission},
            stream_binding_token, sink);
          if (!submitted)
              return task_t<void> (submitted);
          if (detail::message_flow_tracer_t (state->dispatch)
                .enabled (message_flow_log_mode_t::detailed)) {
              detail::trace_detached_bound_session_send_stage (
                state, actor_id, "fifo_accepted", [] { return "accepted"; }, nullptr,
                queue_key.session_rid ? &*queue_key.session_rid : nullptr);
          }
          if (udp_accepted)
              return std::move (*udp_accepted);
          return task_t<void> (result_t<void>::success ());
      }));
}

actor_context_t::actor_context_t () : _state (std::make_shared<detail::actor_gateway_state_t> ())
{
}

actor_context_t::actor_context_t (std::shared_ptr<detail::actor_gateway_state_t> state,
                                  actor_ref_t actor_ref,
                                  std::uint64_t source_binding_generation,
                                  std::string mesh_name) :
    _state (std::move (state)),
    _actor_ref (std::make_shared<actor_ref_t> (std::move (actor_ref))),
    _source_binding_generation (source_binding_generation),
    _mesh_name (std::move (mesh_name))
{
}

actor_context_t::~actor_context_t () = default;
actor_context_t::actor_context_t (actor_context_t &&) noexcept = default;

const actor_ref_t &actor_context_t::actor_ref () const noexcept
{
    return *_actor_ref;
}

const actor_id_t &actor_context_t::actor_id () const noexcept
{
    return _actor_ref->actor_id ();
}

std::uint64_t actor_context_t::object_generation () const noexcept
{
    return _actor_ref ? _actor_ref->object_generation () : 0;
}

std::string_view actor_context_t::mesh_name () const noexcept
{
    return _mesh_name;
}

bool actor_context_t::has_same_source_fence (const actor_context_t &other) const noexcept
{
    return _state == other._state && _actor_ref && other._actor_ref
           && _actor_ref->node_rid ().value () == other._actor_ref->node_rid ().value ()
           && actor_types_compatible (*_actor_ref, *other._actor_ref)
           && _actor_ref->actor_id () == other._actor_ref->actor_id ()
           && _actor_ref->object_generation () == other._actor_ref->object_generation ()
           && _mesh_name == other._mesh_name;
}

std::optional<spot_id_t> actor_context_t::spot_id () const
{
    detail::actor_gateway_state_t::membership_query_t query;
    query = _state->sync ([this] { return _state->membership_query; });
    if (!query || !_actor_ref
        || ::zlink::framework::detail::actor_ref_access_t::empty (*_actor_ref)) {
        return std::nullopt;
    }
    return query (*_actor_ref);
}

serializer_registry_t *actor_context_t::serializer_registry () const noexcept
{
    return _state->serializers;
}

std::optional<zlink::message_t> actor_context_t::create_payload () const
{
    return _state->sync ([this] () -> std::optional<zlink::message_t> {
        if (!_actor_ref)
            return std::nullopt;
        const auto found =
          _state->actors_by_id.find (std::string (_actor_ref->actor_id ().value ()));
        if (found == _state->actors_by_id.end ())
            return std::nullopt;
        return found->second.create_payload;
    });
}

bound_session_t actor_context_t::bound_session () const
{
    if (!_actor_ref) {
        return bound_session_t ();
    }
    return bound_session_t (_state, *_actor_ref, _source_binding_generation);
}

namespace
{
task_t<detail::actor_join_reply_t>
complete_actor_join (std::shared_ptr<detail::actor_gateway_state_t> state,
                     std::shared_ptr<actor_ref_t> actor_ref,
                     detail::actor_join_reply_t joined)
{
    if (joined.result_code == detail::actor_join_reply_t::relayed) {
        auto cleanup = std::exchange (joined.source_cleanup, {});
        const auto settled = co_await runtime::await_result (cleanup ());
        if (!settled)
            co_return joined;
        joined.result_code = detail::actor_join_reply_t::accepted;
    }
    if (joined.result_code == detail::actor_join_reply_t::accepted) {
        state->sync ([&] {
            *actor_ref = joined.actor;
            auto found = state->actors_by_id.find (std::string (actor_ref->actor_id ().value ()));
            if (found != state->actors_by_id.end ()) {
                found->second.ref = *actor_ref;
            }
        });
    }
    co_return joined;
}
} // namespace

task_t<detail::actor_join_reply_t>
actor_context_t::join_spot_erased (spot_id_t spot_id,
                                   const zlink::message_t &request,
                                   std::string packet_name,
                                   std::string content_type,
                                   std::chrono::milliseconds timeout)
{
    /* Coroutine on a caller-owned context: copy the shared state and actor
     * ref into the frame so resumes after the owner unwinds never touch
     * `this` (session-reconnect-and-coroutine-lifetime doc). */
    const auto state = _state;
    const auto actor_ref = _actor_ref;
    detail::actor_gateway_state_t::join_spot_dispatcher_t dispatcher;
    std::optional<result_t<detail::actor_join_reply_t>> rejected;
    state->sync ([&] {
        if (!actor_ref || ::zlink::framework::detail::actor_ref_access_t::empty (*actor_ref)) {
            rejected = result_t<detail::actor_join_reply_t>::failure (
              framework_error_kind_t::not_found, "actor ref is empty");
        } else if (spot_id.empty ()) {
            rejected = result_t<detail::actor_join_reply_t>::failure (
              framework_error_kind_t::not_found, "spot id is empty");
        } else if (!state->join_spot_dispatcher) {
            rejected = result_t<detail::actor_join_reply_t>::failure (
              framework_error_kind_t::not_found, "actor join spot dispatcher is not configured");
        } else {
            dispatcher = state->join_spot_dispatcher;
        }
    });
    if (rejected)
        co_return std::move (*rejected);
    if (detail::message_flow_tracer_t (state->dispatch)
          .enabled_for (message_flow_outcome_t::sent)) {
        detail::message_flow_tracer_t (state->dispatch).trace (message_flow_outcome_t::sent, [&] {
            return message_flow_event_t{message_flow_outcome_t::sent,
                                        dispatch_error_surface_t::spot_actor,
                                        dispatch_message_kind_t::actor_request,
                                        std::nullopt,
                                        std::nullopt,
                                        std::nullopt,
                                        std::nullopt,
                                        std::nullopt,
                                        std::string (spot_id),
                                        std::string (actor_ref->actor_id ().value ()),
                                        std::nullopt};
        });
    }
    /* The request reference must not cross the suspension: hand the
     * dispatcher a frame-owned copy (message payloads share their buffer). */
    const zlink::message_t request_frame = request;
    auto joined = co_await dispatcher (*actor_ref, spot_id, request_frame, std::move (packet_name),
                                       std::move (content_type), timeout);
    if (detail::message_flow_tracer_t (state->dispatch)
          .enabled_for (message_flow_outcome_t::reply_received)) {
        detail::message_flow_tracer_t (state->dispatch)
          .trace (message_flow_outcome_t::reply_received, [&] {
              return message_flow_event_t{message_flow_outcome_t::reply_received,
                                          dispatch_error_surface_t::spot_actor,
                                          dispatch_message_kind_t::actor_request,
                                          std::nullopt,
                                          std::nullopt,
                                          std::nullopt,
                                          std::nullopt,
                                          std::nullopt,
                                          std::string (spot_id),
                                          std::string (actor_ref->actor_id ().value ()),
                                          std::nullopt};
          });
    }

    co_return co_await complete_actor_join (state, actor_ref, std::move (joined));
}

result_t<std::shared_ptr<detail::deferred_barrier_t>> actor_context_t::reserve_join_barrier () const
{
    detail::actor_gateway_state_t::join_barrier_reserver_t reserver;
    std::optional<actor_ref_t> actor;
    const auto reserved = _state->sync (
      [&] () -> result_t<
               std::pair<actor_ref_t, detail::actor_gateway_state_t::join_barrier_reserver_t>> {
          if (!_actor_ref || ::zlink::framework::detail::actor_ref_access_t::empty (*_actor_ref)) {
              return result_t<
                std::pair<actor_ref_t, detail::actor_gateway_state_t::join_barrier_reserver_t>>::
                failure (framework_error_kind_t::not_found, "Actor join barrier source is empty");
          }
          if (!_state->join_barrier_reserver) {
              return result_t<
                std::pair<actor_ref_t, detail::actor_gateway_state_t::join_barrier_reserver_t>>::
                failure (framework_error_kind_t::not_configured,
                         "Actor join barrier runtime is not configured");
          }
          return result_t<
            std::pair<actor_ref_t, detail::actor_gateway_state_t::join_barrier_reserver_t>>::
            success ({*_actor_ref, _state->join_barrier_reserver});
      });
    if (!reserved)
        return result_t<std::shared_ptr<detail::deferred_barrier_t>>::failure (
          reserved.error_kind (),
          reserved.error () ? reserved.error ()->what () : "Actor join barrier failed");
    actor = std::move (reserved.value ().first);
    reserver = std::move (reserved.value ().second);
    return reserver (*actor);
}

actor_join_call_t actor_context_t::join_entry_spot_payload (const zlink::message_t &request)
{
    auto context = std::shared_ptr<actor_context_t> (
      new actor_context_t (_state, *_actor_ref, _source_binding_generation, _mesh_name));
    context->_actor_ref = _actor_ref;
    // The deferred join completes when the entry Spot join operation does; the
    // barrier turn continues from that completion instead of waiting for it.
    return actor_join_call_t (
      actor_join_call_t::async_deferred_fn_t{
        [context, request] (std::chrono::milliseconds timeout) mutable -> task_t<void> {
            auto completed = std::make_shared<task_completion_source_t<void>> ();
            auto result = completed->task ();
            auto joining = join_entry_spot_erased (context, request, timeout);
            detail::observe_task_completion (
              joining, [completed] (const result_t<detail::actor_join_reply_t> &joined) mutable {
                  if (!joined) {
                      const auto *error = joined.error ();
                      completed->complete (result_t<void>::failure (
                        joined.error_kind (),
                        error != nullptr ? error->what () : "actor join entry spot failed"));
                      return;
                  }
                  completed->complete (result_t<void>::success ());
              });
            return result;
        }},
      [context] { return context->reserve_join_barrier (); });
}

task_t<detail::actor_join_reply_t>
actor_context_t::join_entry_spot_erased (std::shared_ptr<actor_context_t> context,
                                         zlink::message_t request,
                                         std::chrono::milliseconds timeout)
{
    detail::actor_gateway_state_t::join_entry_spot_dispatcher_t dispatcher;
    context->_state->sync ([&] {
        if (!context->_actor_ref
            || ::zlink::framework::detail::actor_ref_access_t::empty (*context->_actor_ref)) {
            throw framework_exception_t (framework_error_kind_t::not_found, "actor ref is empty");
        }
        if (!context->_state->join_entry_spot_dispatcher) {
            throw framework_exception_t (framework_error_kind_t::not_found,
                                         "actor join entry spot dispatcher is not configured");
        }
        dispatcher = context->_state->join_entry_spot_dispatcher;
        if (request.is_empty ()) {
            const auto found = context->_state->actors_by_id.find (
              std::string (context->_actor_ref->actor_id ().value ()));
            if (found != context->_state->actors_by_id.end () && found->second.create_payload) {
                request = *found->second.create_payload;
            }
        }
    });
    auto joined = co_await dispatcher (*context->_actor_ref, request, timeout);
    co_return co_await complete_actor_join (context->_state, context->_actor_ref,
                                            std::move (joined));
}

session_actor_t::session_actor_t (
  std::shared_ptr<detail::actor_gateway_state_t> state,
  actor_ref_t ref,
  std::uint64_t binding_token,
  std::shared_ptr<detail::session_actor_binding_context_t> binding_context) :
    _state (std::move (state)),
    _ref (std::move (ref)),
    _binding_token (binding_token),
    _binding_context (std::move (binding_context))
{
}

session_actor_t::~session_actor_t () = default;
session_actor_t::session_actor_t (session_actor_t &&) noexcept = default;
session_actor_t &session_actor_t::operator= (session_actor_t &&) noexcept = default;

const actor_ref_t &session_actor_t::ref () const noexcept
{
    return _ref;
}

std::string_view session_actor_t::actor_id () const noexcept
{
    return _ref.actor_id ().value ();
}

actor_context_t session_actor_t::context () const
{
    return actor_context_t (_state, _ref);
}

bound_session_t session_actor_t::bound_session () const
{
    return bound_session_t (_state, _ref);
}

result_t<std::uint64_t> session_actor_t::reserve_relay_sequence ()
{
    return _state->sync ([this] {
        const auto found = _state->actors_by_id.find (std::string (_ref.actor_id ().value ()));
        if (found == _state->actors_by_id.end ()) {
            return result_t<std::uint64_t>::failure (framework_error_kind_t::not_found,
                                                     "actor route is not found");
        }
        if (found->second.next_session_relay_sequence
            == std::numeric_limits<std::uint64_t>::max ()) {
            return result_t<std::uint64_t>::failure (framework_error_kind_t::internal_failure,
                                                     "actor session relay sequence is exhausted");
        }
        return result_t<std::uint64_t>::success (found->second.next_session_relay_sequence++);
    });
}

task_t<void> session_actor_t::relay_internal (
  detail::stream_header_t header,
  std::uint64_t relay_sequence,
  std::shared_ptr<detail::stream_reply_submission_t> reply_submission,
  const message_t &message)
{
    if (!_state->serializers) {
        return task_t<void> (result_t<void>::failure (
          framework_error_kind_t::protocol_error, "actor relay requires a serializer registry"));
    }
    zlink::message_t payload;
    try {
        payload = detail::message_to_raw (message, *_state->serializers);
    }
    catch (const framework_exception_t &error) {
        return task_t<void> (detail::result_access_t::failure<void> (error));
    }

    detail::actor_gateway_state_t::relay_dispatcher_t dispatcher;
    detail::stream_header_t relay_header;
    std::optional<detail::bound_session_relay_source_t> relay_source;
    std::optional<result_t<void>> rejected;
    _state->sync ([&] {
        if (::zlink::framework::detail::actor_ref_access_t::empty (_ref)) {
            rejected = result_t<void>::failure (framework_error_kind_t::not_found,
                                                "session actor is not bound");
            return;
        }
        const auto found = _state->actors_by_id.find (std::string (_ref.actor_id ().value ()));
        if (found != _state->actors_by_id.end () && found->second.disconnected) {
            rejected = detail::boundary_failure<void> (detail::boundary_error_t::disconnected,
                                                       "actor session is disconnected");
            return;
        }
        if (found == _state->actors_by_id.end ()) {
            rejected = result_t<void>::failure (framework_error_kind_t::not_found,
                                                "actor route is not found");
            return;
        }
        if (!found->second.bound) {
            rejected = result_t<void>::failure (framework_error_kind_t::not_configured,
                                                "actor session is not bound");
            return;
        }
        if (_binding_token != 0 && found->second.binding_token != _binding_token) {
            rejected = result_t<void>::failure (framework_error_kind_t::not_configured,
                                                "actor session binding is stale");
            return;
        }
        if (found->second.ref.object_generation () != _ref.object_generation ()) {
            rejected = result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                                "actor generation is stale");
            return;
        }
        _ref = found->second.ref;
        if (!_state->relay_dispatcher) {
            _state->relayed_frames.push_back (detail::relayed_frame_t{_ref, header, payload});
            rejected = result_t<void>::success ();
            return;
        }
        dispatcher = _state->relay_dispatcher;
        if (found->second.source_session_rid && found->second.source_binding_generation != 0) {
            relay_source = detail::bound_session_relay_source_t{
              *found->second.source_session_rid, found->second.source_binding_generation,
              relay_sequence, reply_submission};
        }
        auto metadata = header.metadata ().values ();
        metadata.insert_or_assign (std::string (detail::bound_session_relay_binding_key),
                                   std::to_string (found->second.binding_token));
        metadata.insert_or_assign (std::string (detail::bound_session_relay_sequence_key),
                                   std::to_string (relay_sequence));
        relay_header = detail::stream_header_t (
          header.kind (), header.codec (), header.flags (), header.request_seq (),
          std::string (header.packet_name ()), detail::stream_metadata_t (std::move (metadata)));
        if (const auto correlation = header.correlation_id ())
            relay_header.with_correlation_id (std::string (*correlation));
        /* flow-correlation §5: an intermediate runtime forwards the flow pair
         * only while tracing is on; at Off the inbound pair is not copied. */
        if (detail::message_flow_tracer_t (_state->dispatch).flow_tracing ()) {
            if (const auto flow_id = header.flow_id ())
                relay_header.with_flow (std::string (*flow_id), *header.flow_origin ());
        }
    });
    if (rejected)
        return task_t<void> (std::move (*rejected));

    const auto actor_id = std::string (_ref.actor_id ().value ());
    const auto packet_name = std::string (relay_header.packet_name ());
    auto actor_context = std::make_shared<actor_context_t> (context ());
    return enqueue_session_relay (
      _state, actor_id, packet_name,
      [state = _state, dispatcher = std::move (dispatcher), actor = _ref,
       actor_context = std::move (actor_context), relay_header = std::move (relay_header), payload,
       relay_source = std::move (relay_source)] () mutable -> task_t<void> {
          bool offload_session_relay = false;
          offload_session_relay = state->sync ([&] { return state->offload_session_relay; });
          if (!offload_session_relay) {
              const auto dispatched =
                co_await dispatcher (actor, std::move (*actor_context), relay_header, payload,
                                     std::move (relay_source), std::chrono::milliseconds::zero ());
              (void) dispatched;
              co_return;
          }
          /* task_t coroutines start eagerly. Submit the relay before
           * constructing that coroutine so a STREAM callback cannot enter an
           * Actor delivery turn inline; the Actor runtime then selects its
           * PerActor or SpotWide execution gate as usual. */
          auto offloaded = runtime::handler_coroutine_executor ().submit<void> (
            [dispatcher = std::move (dispatcher), actor = std::move (actor),
             actor_context = std::move (actor_context), relay_header = std::move (relay_header),
             payload,
             relay_source =
               std::move (relay_source)] () mutable -> boost::asio::awaitable<result_t<void>> {
                const auto dispatched = co_await runtime::await_task_result (
                  dispatcher (actor, std::move (*actor_context), relay_header, payload,
                              std::move (relay_source), std::chrono::milliseconds::zero ()));
                if (!dispatched) {
                    co_return result_t<void>::failure (dispatched.error_kind (),
                                                       dispatched.error () != nullptr
                                                         ? dispatched.error ()->what ()
                                                         : "actor session relay failed");
                }
                co_return result_t<void>::success ();
            });
          co_return co_await offloaded;
      });
}

task_t<void> session_actor_t::relay (const message_t &payload)
{
    const auto header = detail::current_stream_relay_dispatch ();
    if (!header) {
        return task_t<void> (
          result_t<void>::failure (framework_error_kind_t::protocol_error,
                                   "actor relay requires current stream dispatch state"));
    }
    const auto sequence = reserve_relay_sequence ();
    if (!sequence) {
        return task_t<void> (
          detail::propagate_failure<void> (sequence, "actor relay sequence failed"));
    }
    return relay_internal (*header, sequence.value (), detail::current_stream_reply_submission (),
                           payload);
}

task_t<void> session_actor_t::relay (std::string packet_name, const message_t &payload)
{
    auto header = detail::actor_relay_header (stream_message_kind_t::send, std::move (packet_name));
    auto reply_submission = detail::current_stream_reply_submission ();
    const auto sequence = reserve_relay_sequence ();
    if (!sequence) {
        return task_t<void> (
          detail::propagate_failure<void> (sequence, "actor relay sequence failed"));
    }
    return relay_internal (std::move (header), sequence.value (), std::move (reply_submission),
                           payload);
}

relay_request_call_t session_actor_t::relay_request (const message_t &payload)
{
    const auto header = detail::current_stream_relay_dispatch ();
    if (!header) {
        return relay_request_call_t (result_t<message_t>::failure (
          framework_error_kind_t::protocol_error,
          "actor relay request requires current stream dispatch state"));
    }
    auto reply_submission = detail::current_stream_reply_submission ();
    return relay_request_call_t (
      std::string (header->packet_name ()),
      [actor = *this, header = *header, payload, reply_submission = std::move (reply_submission)] (
        const std::string &, std::chrono::milliseconds timeout,
        const request_call_t<message_t>::metadata_map_t &) mutable -> request_task_t<message_t> {
          const auto relay_sequence = actor.reserve_relay_sequence ();
          if (!relay_sequence) {
              return request_task_t<message_t> (detail::propagate_failure<message_t> (
                relay_sequence, "actor relay request sequence failed"));
          }
          if (!actor._state->serializers) {
              return request_task_t<message_t> (result_t<message_t>::failure (
                framework_error_kind_t::protocol_error,
                "actor relay request requires a serializer registry"));
          }
          return actor.relay_request_internal (
            header, relay_sequence.value (), reply_submission,
            detail::message_to_raw (payload, *actor._state->serializers), timeout);
      });
}

request_task_t<message_t> session_actor_t::relay_request_internal (
  detail::stream_header_t header,
  std::uint64_t relay_sequence,
  std::shared_ptr<detail::stream_reply_submission_t> reply_submission,
  zlink::message_t payload,
  std::chrono::milliseconds timeout)
{
    detail::actor_gateway_state_t::relay_dispatcher_t dispatcher;
    detail::stream_header_t relay_header;
    std::optional<detail::bound_session_relay_source_t> relay_source;
    bool offload_session_relay = false;
    std::optional<result_t<message_t>> rejected;
    _state->sync ([&] {
        if (::zlink::framework::detail::actor_ref_access_t::empty (_ref)) {
            rejected = result_t<message_t>::failure (framework_error_kind_t::not_found,
                                                     "session actor is not bound");
            return;
        }
        const auto found = _state->actors_by_id.find (std::string (_ref.actor_id ().value ()));
        if (found != _state->actors_by_id.end () && found->second.disconnected) {
            rejected = detail::boundary_failure<message_t> (detail::boundary_error_t::disconnected,
                                                            "actor session is disconnected");
            return;
        }
        if (found == _state->actors_by_id.end ()) {
            rejected = result_t<message_t>::failure (framework_error_kind_t::not_found,
                                                     "actor route is not found");
            return;
        }
        if (!found->second.bound) {
            rejected = result_t<message_t>::failure (framework_error_kind_t::not_configured,
                                                     "actor session is not bound");
            return;
        }
        if (_binding_token != 0 && found->second.binding_token != _binding_token) {
            rejected = result_t<message_t>::failure (framework_error_kind_t::not_configured,
                                                     "actor session binding is stale");
            return;
        }
        if (found->second.ref.object_generation () != _ref.object_generation ()) {
            rejected = result_t<message_t>::failure (framework_error_kind_t::invalid_operation,
                                                     "actor generation is stale");
            return;
        }
        _ref = found->second.ref;
        if (!_state->relay_dispatcher) {
            _state->relayed_frames.push_back (detail::relayed_frame_t{_ref, header, payload});
            rejected = result_t<message_t>::failure (framework_error_kind_t::not_found,
                                                     "actor relay dispatcher is not configured");
            return;
        }
        dispatcher = _state->relay_dispatcher;
        offload_session_relay = _state->offload_session_relay;
        if (found->second.source_session_rid && found->second.source_binding_generation != 0) {
            relay_source = detail::bound_session_relay_source_t{
              *found->second.source_session_rid, found->second.source_binding_generation,
              relay_sequence, reply_submission};
        }
        auto metadata = header.metadata ().values ();
        metadata.insert_or_assign (std::string (detail::bound_session_relay_binding_key),
                                   std::to_string (found->second.binding_token));
        metadata.insert_or_assign (std::string (detail::bound_session_relay_sequence_key),
                                   std::to_string (relay_sequence));
        relay_header = detail::stream_header_t (
          header.kind (), header.codec (), header.flags (), header.request_seq (),
          std::string (header.packet_name ()), detail::stream_metadata_t (std::move (metadata)));
        if (const auto correlation = header.correlation_id ())
            relay_header.with_correlation_id (std::string (*correlation));
        /* flow-correlation §5: an intermediate runtime forwards the flow pair
         * only while tracing is on; at Off the inbound pair is not copied. */
        if (detail::message_flow_tracer_t (_state->dispatch).flow_tracing ()) {
            if (const auto flow_id = header.flow_id ())
                relay_header.with_flow (std::string (*flow_id), *header.flow_origin ());
        }
    });
    if (rejected)
        return request_task_t<message_t> (std::move (*rejected));
    const auto project_reply = [serializers = _state->serializers] (zlink::message_t reply) {
        return message_t::from_raw (std::move (reply), serializers);
    };
    auto admitted = std::make_shared<task_completion_source_t<void>> ();
    if (!offload_session_relay) {
        return request_task_t<message_t> (
          complete_session_actor_relay_request (
            _state, std::move (dispatcher), _ref, context (), std::move (relay_header), payload,
            std::move (relay_source), timeout, project_reply, admitted),
          admitted);
    }
    auto actor_context = std::make_shared<actor_context_t> (context ());
    return request_task_t<message_t> (
      runtime::handler_coroutine_executor ().submit<message_t> (
        [state = _state, dispatcher = std::move (dispatcher), actor = _ref,
         actor_context = std::move (actor_context), relay_header = std::move (relay_header),
         payload, relay_source = std::move (relay_source), timeout, admitted,
         project_reply] () mutable -> boost::asio::awaitable<result_t<message_t>> {
            co_return co_await runtime::await_task_result (complete_session_actor_relay_request (
              std::move (state), std::move (dispatcher), std::move (actor),
              std::move (*actor_context), std::move (relay_header), payload,
              std::move (relay_source), timeout, project_reply, admitted));
        }),
      admitted);
}

relay_request_call_t session_actor_t::relay_request (std::string packet_name,
                                                     const message_t &payload)
{
    auto reply_submission = detail::current_stream_reply_submission ();
    const detail::stream_relay_dispatch_scope_t relay_scope (
      detail::actor_relay_header (stream_message_kind_t::request, std::move (packet_name)),
      std::move (reply_submission));
    return relay_request (payload);
}

task_t<void> session_actor_t::notify_disconnected ()
{
    detail::actor_gateway_state_t::disconnect_dispatcher_t dispatcher;
    std::string session_id;
    std::uint64_t binding_token = 0;
    std::optional<runtime::stateful::stream_binding_t> snapshot;
    std::function<task_t<void> (runtime::stateful::stream_binding_t)> cleanup;
    std::shared_ptr<task_completion_source_t<void>> terminal;
    bool notify = false;
    if (_binding_context) {
        std::function<std::optional<runtime::stateful::stream_binding_t> (const actor_ref_t &,
                                                                          std::uint64_t)>
          capture;
        _state->sync ([&] {
            capture = _binding_context->disconnect_snapshot;
            cleanup = _binding_context->disconnect_cleanup;
        });
        if (capture)
            snapshot = capture (_ref, _binding_token);
    }
    const auto disconnected = _state->sync ([&] () -> result_t<void> {
        const auto found = _state->actors_by_id.find (std::string (_ref.actor_id ().value ()));
        if (found == _state->actors_by_id.end ()) {
            return result_t<void>::success ();
        }
        if (_binding_token != 0 && found->second.binding_token != _binding_token) {
            return result_t<void>::failure (framework_error_kind_t::not_configured,
                                            "actor session binding is stale");
        }
        if (found->second.ref.object_generation () != _ref.object_generation ()) {
            return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                            "actor generation is stale");
        }
        notify = admit_actor_disconnect (found->second);
        terminal = found->second.disconnected;
        _ref = found->second.ref;
        session_id = found->second.binding_session_id;
        binding_token = found->second.binding_token;
        dispatcher = _state->disconnect_dispatcher;
        return result_t<void>::success ();
    });
    if (!disconnected)
        return task_t<void> (std::move (disconnected));
    if (!terminal)
        return task_t<void> (result_t<void>::success ());
    if (notify) {
        auto pending =
          std::make_shared<task_t<void>> (complete_session_actor_disconnect_notification (
            _state, std::move (dispatcher), _ref, std::move (session_id), binding_token,
            std::move (snapshot), std::move (cleanup)));
        detail::observe_task_completion (
          *pending,
          [terminal, pending] (const result_t<void> &result) { terminal->complete (result); });
    }
    return terminal->task ();
}

session_actor_manager_t::session_actor_manager_t () :
    _state (std::make_shared<detail::actor_gateway_state_t> ()),
    _binding_context (std::make_shared<detail::session_actor_binding_context_t> ())
{
}

session_actor_manager_t::session_actor_manager_t (
  std::shared_ptr<detail::actor_gateway_state_t> state) :
    _state (std::move (state)),
    _binding_context (std::make_shared<detail::session_actor_binding_context_t> ())
{
}

session_actor_manager_t::~session_actor_manager_t () = default;
session_actor_manager_t::session_actor_manager_t (session_actor_manager_t &&) noexcept = default;
session_actor_manager_t &
session_actor_manager_t::operator= (session_actor_manager_t &&) noexcept = default;

result_t<session_actor_t> session_actor_manager_t::create (std::string actor_type,
                                                           std::string actor_id)
{
    return create_erased (std::move (actor_type), std::move (actor_id), std::nullopt);
}

result_t<session_actor_t> session_actor_manager_t::create (std::string actor_type,
                                                           std::string actor_id,
                                                           const zlink::message_t &request)
{
    require_valid_raw_message (request);
    return create_erased (std::move (actor_type), std::move (actor_id), request);
}

result_t<session_actor_t> session_actor_manager_t::create (std::string actor_type,
                                                           std::string actor_id,
                                                           const message_t &request)
{
    if (!_state || !_state->serializers) {
        return result_t<session_actor_t>::failure (framework_error_kind_t::protocol_error,
                                                   "actor create requires a serializer registry");
    }
    try {
        return create_erased (std::move (actor_type), std::move (actor_id),
                              detail::message_to_raw (request, *_state->serializers));
    }
    catch (const framework_exception_t &error) {
        return detail::result_access_t::failure<session_actor_t> (error);
    }
}

result_t<session_actor_t> session_actor_manager_t::create_erased (
  std::string actor_type, std::string actor_id, std::optional<zlink::message_t> request)
{
    if (actor_type.empty () || actor_id.empty ()) {
        return result_t<session_actor_t>::failure (framework_error_kind_t::protocol_error,
                                                   "actor type and id are required");
    }
    detail::actor_gateway_state_t::create_dispatcher_t dispatcher;
    const auto existing = _state->sync ([&] () -> std::optional<result_t<session_actor_t>> {
        if (_state->actors_by_id.find (actor_id) != _state->actors_by_id.end ()) {
            return result_t<session_actor_t>::failure (framework_error_kind_t::already_exists,
                                                       "actor already exists");
        }
        dispatcher = _state->create_dispatcher;
        return std::nullopt;
    });
    if (existing)
        return std::move (*existing);
    std::optional<actor_ref_t> ref;
    if (dispatcher) {
        auto created = dispatcher (actor_type, actor_id, request);
        if (!created) {
            return result_t<session_actor_t>::failure (created.error_kind (),
                                                       created.error () ? created.error ()->what ()
                                                                        : "Actor creation failed");
        }
        ref = created.value ();
    } else {
        ref = ::zlink::framework::detail::actor_ref_access_t::make (
          node_rid_t::from_string (std::string (detail::local_actor_node_placeholder)), actor_type,
          actor_id, 1);
    }
    detail::actor_record_t record{*ref, false, {}};
    record.create_payload = std::move (request);
    const auto inserted = _state->sync ([&] {
        const auto [_, inserted] = _state->actors_by_id.emplace (actor_id, std::move (record));
        return inserted;
    });
    if (!inserted) {
        return result_t<session_actor_t>::failure (framework_error_kind_t::already_exists,
                                                   "actor already exists");
    }
    return result_t<session_actor_t>::success (session_actor_t (_state, *ref));
}

std::vector<session_actor_t> session_actor_manager_t::bound () const
{
    if (!_binding_context)
        return {};
    std::vector<std::pair<std::uint16_t, session_actor_t>> bindings;
    {
        bindings = _state->sync ([&] {
            std::vector<std::pair<std::uint16_t, session_actor_t>> current;
            current.reserve (_binding_context->actor_tokens.size ());
            for (const auto &[actor_id, token] : _binding_context->actor_tokens) {
                if (!_binding_context->ready_actors.contains (actor_id))
                    continue;
                const auto found = _state->actors_by_id.find (actor_id);
                if (found == _state->actors_by_id.end () || !found->second.bound
                    || found->second.disconnected
                    || found->second.binding_session_id != _binding_context->session_id
                    || found->second.binding_token != token)
                    continue;
                current.emplace_back (
                  found->second.actor_slot,
                  session_actor_t (_state, found->second.ref, token, _binding_context));
            }
            return current;
        });
    }
    std::sort (bindings.begin (), bindings.end (),
               [] (const auto &left, const auto &right) { return left.first < right.first; });
    std::vector<session_actor_t> result;
    result.reserve (bindings.size ());
    for (auto &binding : bindings)
        result.push_back (std::move (binding.second));
    return result;
}

std::optional<session_actor_t> session_actor_manager_t::find (std::string actor_id) const
{
    std::uint64_t session_binding_token = 0;
    std::string session_id;
    return _state->sync ([&] () -> std::optional<session_actor_t> {
        if (_binding_context) {
            const auto binding = _binding_context->actor_tokens.find (actor_id);
            if (binding == _binding_context->actor_tokens.end ()
                || !_binding_context->ready_actors.contains (actor_id))
                return std::nullopt;
            session_binding_token = binding->second;
            session_id = _binding_context->session_id;
        }
        const auto found = _state->actors_by_id.find (actor_id);
        if (found == _state->actors_by_id.end () || !found->second.bound
            || found->second.disconnected
            || (session_binding_token != 0
                && (found->second.binding_token != session_binding_token
                    || found->second.binding_session_id != session_id))) {
            return std::nullopt;
        }
        return session_actor_t (_state, found->second.ref,
                                session_binding_token != 0 ? session_binding_token
                                                           : found->second.binding_token,
                                _binding_context);
    });
}

result_t<session_actor_t> session_actor_manager_t::get_or_create (std::string actor_type,
                                                                  std::string actor_id)
{
    return get_or_create_erased (std::move (actor_type), std::move (actor_id), std::nullopt);
}

result_t<session_actor_t> session_actor_manager_t::get_or_create (std::string actor_type,
                                                                  std::string actor_id,
                                                                  const zlink::message_t &request)
{
    require_valid_raw_message (request);
    return get_or_create_erased (std::move (actor_type), std::move (actor_id), request);
}

result_t<session_actor_t> session_actor_manager_t::get_or_create (std::string actor_type,
                                                                  std::string actor_id,
                                                                  const message_t &request)
{
    if (!_state || !_state->serializers) {
        return result_t<session_actor_t>::failure (
          framework_error_kind_t::protocol_error,
          "actor get or create requires a serializer registry");
    }
    try {
        return get_or_create_erased (std::move (actor_type), std::move (actor_id),
                                     detail::message_to_raw (request, *_state->serializers));
    }
    catch (const framework_exception_t &error) {
        return detail::result_access_t::failure<session_actor_t> (error);
    }
}

result_t<session_actor_t> session_actor_manager_t::get_or_create_erased (
  std::string actor_type, std::string actor_id, std::optional<zlink::message_t> request)
{
    std::string current_session_id;
    const auto existing = _state->sync ([&] () -> std::optional<result_t<session_actor_t>> {
        if (_binding_context)
            current_session_id = _binding_context->session_id;
        const auto found = _state->actors_by_id.find (actor_id);
        if (found != _state->actors_by_id.end ()) {
            const bool bound_to_other_session =
              found->second.bound && !found->second.binding_session_id.empty ()
              && !current_session_id.empty ()
              && found->second.binding_session_id != current_session_id;
            const auto stored_type =
              ::zlink::framework::detail::actor_ref_access_t::actor_type (found->second.ref);
            if (!stored_type.empty () && stored_type != actor_type) {
                return result_t<session_actor_t>::failure (
                  framework_error_kind_t::type_mismatch,
                  "actor id is already bound to another type");
            }
            if (stored_type.empty ()) {
                found->second.ref =
                  ::zlink::framework::detail::actor_ref_access_t::with_actor_type (
                    found->second.ref, actor_type);
            }
            if (!found->second.disconnected && !bound_to_other_session) {
                return result_t<session_actor_t>::success (session_actor_t (
                  _state, found->second.ref, found->second.binding_token, _binding_context));
            }

            /* A record owned by another session, or a disconnected record,
             * must not supply the new session with an old route snapshot.
             * Re-resolve the Actor through the create dispatcher so the
             * Location Store remains the authority for the current ref. */
            _state->bound_session_sinks.erase (actor_id);
            found->second.bound_session_stream_sink = false;
            found->second.bound_session_route.reset ();
            found->second.binding_session_id.clear ();
            found->second.binding_token = 0;
            _state->actors_by_id.erase (found);
        }
        return std::nullopt;
    });
    if (existing)
        return std::move (*existing);
    return create_erased (std::move (actor_type), std::move (actor_id), std::move (request));
}

zlink::message_t session_actor_manager_t::serialize_request (std::type_index request_type,
                                                             const void *request) const
{
    if (!_state || !_state->serializers) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "actor create requires a serializer registry");
    }
    return detail::encoded_payload_to_raw (_state->serializers->serialize (request_type, request));
}

request_call_t<session_actor_t> session_actor_manager_t::bind (actor_ref_t actor_ref)
{
    const auto validation = _state->sync ([&] () -> std::optional<result_t<session_actor_t>> {
        if (::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)) {
            return result_t<session_actor_t>::failure (framework_error_kind_t::not_found,
                                                       "actor ref is empty");
        }
        auto found = _state->actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
        if (found != _state->actors_by_id.end ()) {
            if (!actor_types_compatible (found->second.ref, actor_ref)) {
                return result_t<session_actor_t>::failure (
                  framework_error_kind_t::type_mismatch,
                  "actor id is already bound to another type");
            }
            if (found->second.ref.object_generation () != actor_ref.object_generation ()) {
                return result_t<session_actor_t>::failure (
                  framework_error_kind_t::invalid_operation, "actor generation is stale");
            }
            actor_ref = merge_actor_type (actor_ref, found->second.ref);
        }
        return std::nullopt;
    });
    if (validation)
        return request_call_t<session_actor_t> (std::move (*validation));
    return request_call_t<session_actor_t> (
      "BindSessionActor",
      [manager = *this, actor_ref] (const std::string &, std::chrono::milliseconds,
                                    const request_call_t<session_actor_t>::metadata_map_t &) mutable
      -> request_task_t<session_actor_t> {
          return manager.bind_current_session (actor_ref, false);
      });
}

request_call_t<session_actor_t> session_actor_manager_t::bind_or_get (actor_ref_t actor_ref)
{
    const auto validation = _state->sync ([&] () -> std::optional<result_t<session_actor_t>> {
        if (::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)) {
            return result_t<session_actor_t>::failure (framework_error_kind_t::not_found,
                                                       "actor ref is empty");
        }
        auto found = _state->actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
        if (found != _state->actors_by_id.end ()) {
            if (!actor_types_compatible (found->second.ref, actor_ref)) {
                return result_t<session_actor_t>::failure (
                  framework_error_kind_t::type_mismatch,
                  "actor id is already bound to another type");
            }
            actor_ref = merge_actor_type (actor_ref, found->second.ref);
            if (found->second.ref.object_generation () > actor_ref.object_generation ()) {
                actor_ref = found->second.ref;
            }
        }
        return std::nullopt;
    });
    if (validation)
        return request_call_t<session_actor_t> (std::move (*validation));
    return request_call_t<session_actor_t> (
      "BindOrGetSessionActor",
      [manager = *this, actor_ref] (const std::string &, std::chrono::milliseconds,
                                    const request_call_t<session_actor_t>::metadata_map_t &) mutable
      -> request_task_t<session_actor_t> {
          return manager.bind_current_session (actor_ref, true);
      });
}
request_task_t<session_actor_t>
session_actor_manager_t::bind_current_session (actor_ref_t actor_ref, bool reuse_current)
{
    const auto state = _state;
    const auto binding_context = _binding_context;
    const auto actor_id = std::string (actor_ref.actor_id ().value ());
    bool without_stream = false;
    bool reused = false;
    std::shared_ptr<detail::session_connect_tokens_t> connect_tokens;
    detail::session_connect_tokens_t::reservation_t reservation;
    std::uint64_t token = 0;
    std::uint16_t actor_slot = 0;
    std::optional<stream_t> stream;
    std::string session_id;
    std::function<request_task_t<void> (actor_ref_t, std::uint64_t, std::uint16_t,
                                        std::function<void ()>)>
      native_binder;
    stream_codec_t codec = stream_codec_t::message_pack;
    std::optional<std::uint64_t> previous_context_token;
    bool previous_ready = false;
    bool had_previous_stream = false;
    std::weak_ptr<detail::stream_state_t> previous_stream;
    struct publication_t
    {
        std::optional<detail::actor_session_binding_snapshot_t> previous;
        std::optional<task_t<void>> submitted;
        std::optional<task_t<void>> generation_submitted;
    };
    auto publication = std::make_shared<publication_t> ();
    state->sync ([&] {
        without_stream = !binding_context || !binding_context->stream;
        if (without_stream) {
            auto found = state->actors_by_id.find (actor_id);
            if (found == state->actors_by_id.end ()) {
                state->actors_by_id.emplace (actor_id, detail::actor_record_t{actor_ref, true, {}});
                return;
            }
            if (!actor_types_compatible (found->second.ref, actor_ref))
                throw framework_exception_t (framework_error_kind_t::type_mismatch,
                                             "actor id is already bound to another type");
            if (found->second.ref.object_generation () != actor_ref.object_generation ())
                throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                             "actor generation changed during Session binding");
            found->second.ref = merge_actor_type (actor_ref, found->second.ref);
            found->second.bound = true;
            found->second.disconnected.reset ();
            return;
        }
        connect_tokens = binding_context->stream_state->connect_tokens;
        if (connect_tokens) {
            auto authorization = connect_tokens->authorize_bind ();
            if (!authorization)
                throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                             "Authentication failed.");
            reservation = std::move (*authorization);
        }
        session_id = binding_context->session_id;
        const auto current = binding_context->actor_tokens.find (actor_id);
        const auto bound_stream = binding_context->actor_streams.find (actor_id);
        const auto record = state->actors_by_id.find (actor_id);
        if (current != binding_context->actor_tokens.end ()
            && binding_context->ready_actors.contains (actor_id)
            && bound_stream != binding_context->actor_streams.end ()
            && bound_stream->second.lock () == binding_context->stream_state
            && record != state->actors_by_id.end () && record->second.bound
            && !record->second.disconnected && record->second.binding_session_id == session_id
            && record->second.binding_token == current->second
            && record->second.ref.object_generation () == actor_ref.object_generation ()) {
            token = current->second;
            reused = true;
            return;
        }
        (void) reuse_current;

        if (state->next_binding_token == 0
            || state->next_binding_token == std::numeric_limits<std::uint64_t>::max ())
            throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                         "Session binding generation is exhausted");
        constexpr auto max_slot = std::numeric_limits<std::uint16_t>::max ();
        if (binding_context->next_actor_slot > max_slot)
            throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                         "Session Actor slots are exhausted");
        actor_slot = static_cast<std::uint16_t> (binding_context->next_actor_slot++);
        token = state->next_binding_token++;
        if (current != binding_context->actor_tokens.end ())
            previous_context_token = current->second;
        previous_ready = binding_context->ready_actors.contains (actor_id);
        had_previous_stream = bound_stream != binding_context->actor_streams.end ();
        if (had_previous_stream)
            previous_stream = bound_stream->second;
        stream = binding_context->stream;
        native_binder = binding_context->native_binder;
        codec = binding_context->codec;
        binding_context->actor_tokens[actor_id] = token;
        binding_context->ready_actors.erase (actor_id);
        binding_context->actor_streams[actor_id] = binding_context->stream_state;
    });
    const auto bound_actor = [&] {
        if (connect_tokens)
            connect_tokens->bound (reservation);
        return session_actor_t (state, actor_ref, token,
                                without_stream ? nullptr : binding_context);
    };
    if (without_stream || reused) {
        co_await detail::request_admitted_t{};
        co_return bound_actor ();
    }
    try {
        auto publish_stream = [state, actor_ref, actor_slot, token, actor_id,
                               publication,
                               stream = *stream, codec, session_id] {
            publication->previous = detail::actor_gateway_runtime_t::bind_session_stream_owned (
              state, actor_id, stream, codec, session_id, token, actor_ref, actor_slot,
              [stream, actor_slot, actor_id, publication] () mutable {
                  const auto payload =
                    detail::stream_runtime_t::encode_actor_bound_payload (actor_slot, actor_id);
                  stream_header_t header (stream_message_kind_t::control, stream_codec_t::raw,
                                          stream_header_flags_t::none, std::nullopt,
                                          "$zlink.actor.bound", {});
                  publication->submitted.emplace (
                    stream
                      .write_packet_with_header (
                        std::move (header),
                        zlink::message_t::from (std::string (payload.begin (), payload.end ())))
                      .async ());
                  const auto generation = detail::stream_runtime_t::encode_actor_generation_payload (
                    actor_slot, actor_binding_generation);
                  stream_header_t generation_header (
                    stream_message_kind_t::control, stream_codec_t::raw, stream_header_flags_t::none,
                    std::nullopt, "$zlink.actor.generation", {});
                  publication->generation_submitted.emplace (
                    stream.write_packet_with_header (
                      std::move (generation_header), zlink::message_t::from (generation)).async ());
              });
        };
        if (native_binder)
            co_await detail::request_submission (
              native_binder (actor_ref, token, actor_slot, std::move (publish_stream)));
        else
            state->sync (publish_stream);
        const auto disconnect_binding = [state, actor_ref, token, binding_context] {
            return session_actor_t (state, actor_ref, token, binding_context).notify_disconnected ();
        };
        if (publication->submitted)
            observe_binding_notification (state, actor_id, disconnect_binding,
                                          std::move (*publication->submitted));
        if (publication->generation_submitted)
            observe_binding_notification (state, actor_id, disconnect_binding,
                                          std::move (*publication->generation_submitted));
        const auto registrar = state->sync ([&] { return state->bound_session_registrar; });
        if (registrar)
            registrar (actor_ref).value ();
        co_await detail::request_admitted_t{};
        state->sync ([&] {
            const auto current = binding_context->actor_tokens.find (actor_id);
            if (current != binding_context->actor_tokens.end () && current->second == token)
                binding_context->ready_actors.insert (actor_id);
        });
    }
    catch (...) {
        state->sync ([&] {
            const auto current = binding_context->actor_tokens.find (actor_id);
            if (current == binding_context->actor_tokens.end () || current->second != token)
                return;
            if (previous_context_token)
                current->second = *previous_context_token;
            else
                binding_context->actor_tokens.erase (current);
            if (previous_ready)
                binding_context->ready_actors.insert (actor_id);
            else
                binding_context->ready_actors.erase (actor_id);
            if (had_previous_stream)
                binding_context->actor_streams[actor_id] = previous_stream;
            else
                binding_context->actor_streams.erase (actor_id);
            if (publication->previous)
                detail::restore_session_stream_on_lane (state, actor_id, session_id, token,
                                                        std::move (*publication->previous));
        });
        throw;
    }
    co_return bound_actor ();
}

void detail::session_actor_manager_access_t::attach (session_actor_manager_t &manager,
                                                     stream_t stream)
{
    manager._state->sync ([&] {
        stream._state->actors.store (&manager, std::memory_order_release);
        manager._binding_context->session_id = stream.session_id ();
        manager._binding_context->stream_state = stream._state;
        manager._binding_context->stream = std::move (stream);
    });
}

void detail::session_actor_manager_access_t::set_codec (session_actor_manager_t &manager,
                                                        stream_codec_t codec)
{
    manager._state->sync ([&] { manager._binding_context->codec = codec; });
}

void detail::session_actor_manager_access_t::bind_native (
  session_actor_manager_t &manager,
  std::function<request_task_t<void> (actor_ref_t, std::uint64_t, std::uint16_t)> binder)
{
    struct publish_native_binding_t
    {
        static request_task_t<void> run (std::decay_t<decltype (manager._state)> state,
                                         std::shared_ptr<std::decay_t<decltype (binder)>> binder,
                                         actor_ref_t actor,
                                         std::uint64_t generation,
                                         std::uint16_t slot,
                                         std::function<void ()> publish)
        {
            co_await detail::request_submission ((*binder) (std::move (actor), generation, slot));
            state->sync (publish);
        }
    };
    bind_native (
      manager,
      [state = manager._state, binder = std::make_shared<decltype (binder)> (std::move (binder))] (
        actor_ref_t actor, std::uint64_t generation, std::uint16_t slot,
        std::function<void ()> publish) mutable -> request_task_t<void> {
          return publish_native_binding_t::run (state, binder, std::move (actor), generation, slot,
                                                std::move (publish));
      });
}

void detail::session_actor_manager_access_t::bind_native (
  session_actor_manager_t &manager,
  std::function<request_task_t<void> (
    actor_ref_t, std::uint64_t, std::uint16_t, std::function<void ()>)> binder)
{
    manager._state->sync ([&] { manager._binding_context->native_binder = std::move (binder); });
}

void detail::session_actor_manager_access_t::bind_native (
  session_actor_manager_t &manager, std::function<task_t<void> (actor_ref_t, std::uint64_t)> binder)
{
    struct publish_task_binding_t
    {
        static request_task_t<void> run (std::decay_t<decltype (manager._state)> state,
                                         std::shared_ptr<std::decay_t<decltype (binder)>> binder,
                                         actor_ref_t actor,
                                         std::uint64_t generation,
                                         std::function<void ()> publish)
        {
            auto pending = (*binder) (std::move (actor), generation);
            co_await detail::request_admitted_t{};
            co_await pending;
            state->sync (publish);
        }
    };
    bind_native (
      manager,
      [state = manager._state, binder = std::make_shared<decltype (binder)> (std::move (binder))] (
        actor_ref_t actor, std::uint64_t generation, std::uint16_t,
        std::function<void ()> publish) mutable -> request_task_t<void> {
          return publish_task_binding_t::run (state, binder, std::move (actor), generation,
                                              std::move (publish));
      });
}

std::optional<session_actor_t>
detail::session_actor_manager_access_t::find_slot (session_actor_manager_t &manager,
                                                   std::uint16_t actor_slot,
                                                   std::optional<std::uint16_t> generation)
{
    if (actor_slot == 0 || !manager._binding_context)
        return std::nullopt;
    return manager._state->sync ([&] () -> std::optional<session_actor_t> {
        if (generation
            && (!manager._binding_context->stream_state->udp
                || *generation != actor_binding_generation))
            return std::nullopt;
        return find_slot_on_lane (manager, actor_slot);
    });
}

std::optional<session_actor_t>
detail::session_actor_manager_access_t::find_slot_on_lane (session_actor_manager_t &manager,
                                                           std::uint16_t actor_slot)
{
    const auto &session_id = manager._binding_context->session_id;
    const auto &ready_actors = manager._binding_context->ready_actors;
    for (const auto &[_, actor] : manager._state->actors_by_id) {
        if (ready_actors.contains (std::string (actor.ref.actor_id ().value ())) && actor.bound
            && !actor.disconnected && actor.binding_session_id == session_id
            && actor.actor_slot == actor_slot) {
            return session_actor_t (manager._state, actor.ref, actor.binding_token,
                                    manager._binding_context);
        }
    }
    return std::nullopt;
}

task_t<void> detail::session_actor_manager_access_t::submit_terminal (
  const stream_t &stream,
  const stream_header_t &header,
  const zlink::message_t &payload,
  const std::function<task_t<void> (const stream_header_t &, const zlink::message_t &)> &submit)
{
    const auto slot = header.actor_slot ();
    if (!slot
        || (header.kind () != stream_message_kind_t::response
            && header.kind () != stream_message_kind_t::error))
        return submit (header, payload);
    const auto submit_on_lane = [&] (session_actor_manager_t *manager) {
        if (manager && manager->_binding_context && find_slot_on_lane (*manager, *slot))
            return submit (header, payload);
        auto flags = static_cast<stream_header_flags_t> (
          static_cast<std::uint8_t> (header.flags ())
          & ~static_cast<std::uint8_t> (stream_header_flags_t::has_actor_slot));
        stream_header_t session_header (header.kind (), header.codec (), flags,
                                        header.request_seq (), std::string (header.packet_name ()),
                                        header.metadata ());
        if (auto correlation = header.correlation_id ())
            session_header.with_correlation_id (std::string (*correlation));
        if (auto flow = header.flow_id ())
            session_header.with_flow (std::string (*flow), *header.flow_origin ());
        return submit (session_header, payload);
    };
    auto *manager = stream._state->actors.load (std::memory_order_acquire);
    if (!manager)
        return submit_on_lane (nullptr);
    return manager->_state->sync ([&] { return submit_on_lane (manager); });
}

void detail::session_actor_manager_access_t::bind_disconnect (
  session_actor_manager_t &manager,
  std::function<std::optional<runtime::stateful::stream_binding_t> (const actor_ref_t &,
                                                                    std::uint64_t)> snapshot,
  std::function<task_t<void> (runtime::stateful::stream_binding_t)> cleanup)
{
    manager._state->sync ([&] {
        manager._binding_context->disconnect_snapshot = std::move (snapshot);
        manager._binding_context->disconnect_cleanup = std::move (cleanup);
    });
}

void detail::session_actor_manager_access_t::disconnect (session_actor_manager_t &manager) noexcept
{
    try {
        auto pending = std::make_shared<task_t<void>> (disconnect_async (manager));
        detail::observe_task_completion (*pending, [pending] (const result_t<void> &) {});
    }
    catch (const std::exception &) {
    }
}

task_t<void> detail::session_actor_manager_access_t::disconnect_async (
  session_actor_manager_t &manager,
  std::function<std::vector<runtime::stateful::stream_binding_t> ()> close)
{
    const auto state = manager._state;
    const auto binding_context = manager._binding_context;
    if (!binding_context) {
        co_return;
    }
    std::map<std::string, std::uint64_t> bindings;
    std::string session_id;
    struct issued_disconnect_t
    {
        std::uint16_t slot;
        std::string actor_id;
        std::uint64_t token;
        actor_ref_t actor;
        actor_gateway_state_t::disconnect_dispatcher_t dispatcher;
        std::shared_ptr<task_completion_source_t<void>> terminal;
        bool notify;
    };
    std::vector<issued_disconnect_t> issued;
    issued.reserve (bindings.size ());
    state->sync ([&] {
        bindings = binding_context->actor_tokens;
        binding_context->actor_tokens.clear ();
        binding_context->ready_actors.clear ();
        binding_context->actor_streams.clear ();
        session_id = binding_context->session_id;
        if (binding_context->stream) {
            binding_context->stream->_state->actors.store (nullptr, std::memory_order_release);
        }
        binding_context->stream.reset ();
        binding_context->stream_state.reset ();
        binding_context->native_binder = {};
        binding_context->disconnect_snapshot = {};
        binding_context->disconnect_cleanup = {};

        for (const auto &[actor_id, token] : bindings) {
            const auto found = state->actors_by_id.find (actor_id);
            if (found == state->actors_by_id.end ()
                || found->second.binding_session_id != session_id
                || found->second.binding_token != token)
                continue;
            const bool notify = admit_actor_disconnect (found->second);
            issued.push_back ({found->second.actor_slot, actor_id, token, found->second.ref,
                               state->disconnect_dispatcher, found->second.disconnected, notify});
        }
    });
    std::sort (issued.begin (), issued.end (), [] (const auto &left, const auto &right) {
        return std::tie (left.slot, left.actor_id, left.token)
               < std::tie (right.slot, right.actor_id, right.token);
    });
    // Source admission precedes canonical removal; a concurrent logical call
    // joins this identity's terminal even after close has removed its binding.
    const auto snapshots = close ? close () : std::vector<runtime::stateful::stream_binding_t>{};
    for (auto &notification : issued) {
        auto &[slot, actor_id, token, actor, dispatcher, terminal, notify] = notification;
        if (!notify)
            continue;
        std::optional<runtime::stateful::stream_binding_t> snapshot;
        const auto canonical =
          std::find_if (snapshots.begin (), snapshots.end (), [&] (const auto &binding) {
              return binding.actor.key == actor_id && binding.binding_generation == token;
          });
        if (canonical != snapshots.end ())
            snapshot = *canonical;
        auto pending =
          std::make_shared<task_t<void>> (complete_session_actor_disconnect_notification (
            state, std::move (dispatcher), std::move (actor), {}, 0, std::move (snapshot)));
        detail::observe_task_completion (
          *pending,
          [terminal, pending] (const result_t<void> &result) { terminal->complete (result); });
    }
    for (const auto &notification : issued) {
        (void) co_await runtime::await_result (notification.terminal->task ());
        detail::actor_gateway_runtime_t (state).unbind_session_stream (
          notification.actor_id, session_id, notification.token);
    }
}

} // namespace zlink::framework

namespace zlink::framework::detail
{
namespace
{

bool same_bound_session_binding_identity (const actor_bound_session_route_t &left,
                                          const actor_bound_session_route_t &right) noexcept
{
    return left.session_rid == right.session_rid
           && left.binding_generation == right.binding_generation
           && left.binding_token == right.binding_token;
}

bool same_physical_bound_session (const actor_bound_session_route_t &left,
                                  const actor_bound_session_route_t &right)
{
    // Actor authority changes on relocation while the physical Session and
    // its binding generation remain current. Only a physical identity change
    // retires the existing stream binding.
    return left.is_same_physical_session (right)
           && left.object_generation == right.object_generation
           && left.binding_generation == right.binding_generation
           && left.binding_token == right.binding_token;
}

actor_bound_session_route_t
merge_bound_session_route_fence (const actor_bound_session_route_t &current,
                                 actor_bound_session_route_t next)
{
    if (next.binding_token == 0)
        next.binding_token = current.binding_token;
    // An authority update preserves a known physical Session baseline. A new
    // target without a carried high-water learns it from its first exact relay.
    if (!next.session_sequence_baseline_unknown
        || (current.authority_owner_generation == next.authority_owner_generation
            && current.owner_lease_generation == next.owner_lease_generation)) {
        next.session_sequence = std::max (current.session_sequence, next.session_sequence);
        next.session_sequence_baseline_unknown =
          next.session_sequence_baseline_unknown && current.session_sequence_baseline_unknown;
    }
    return next;
}

std::shared_ptr<bound_session_sink_t>
make_session_owner_sink (std::weak_ptr<actor_gateway_state_t> weak_state,
                         actor_ref_t staged_actor,
                         actor_bound_session_route_t staged_route)
{
    const auto actor_id = std::string (staged_actor.actor_id ().value ());
    return std::make_shared<bound_session_sink_t> (
      [weak_state = std::move (weak_state), staged_actor = std::move (staged_actor),
       staged_route = std::move (staged_route), actor_id] (
        std::string packet_name, stream_codec_t codec, const zlink::message_t &payload,
        std::optional<std::uint8_t>) mutable {
          const auto state = weak_state.lock ();
          if (!state) {
              return task_t<void> (result_t<void>::failure (
                framework_error_kind_t::shutting_down, "bound Session route owner was released"));
          }
          actor_gateway_state_t::bound_session_sender_t sender;
          auto current_actor = staged_actor;
          std::uint64_t binding_generation = 0;
          const auto sender_snapshot = state->sync ([&] {
              const auto found = state->actors_by_id.find (actor_id);
              if (found == state->actors_by_id.end () || !found->second.bound
                  || found->second.disconnected || !found->second.bound_session_route
                  || !same_bound_session_binding_identity (*found->second.bound_session_route,
                                                           staged_route)) {
                  //  spec 26 Detailed diagnostics: name the exact reason a
                  //  bound-session push was refused so a silent drop at the
                  //  application layer stays attributable.
                  const auto describe = [] (const actor_bound_session_route_t &fence) {
                      return fence.node_rid.to_hex ()
                             + "/bg=" + std::to_string (fence.binding_generation)
                             + "/bt=" + std::to_string (fence.binding_token)
                             + "/og=" + std::to_string (fence.object_generation)
                             + "/ng=" + std::to_string (fence.node_generation)
                             + "/ag=" + std::to_string (fence.authority_owner_generation)
                             + "/lg=" + std::to_string (fence.owner_lease_generation);
                  };
                  detail::message_flow_tracer_t (state->dispatch)
                    .trace (message_flow_log_mode_t::detailed, message_flow_outcome_t::dropped,
                            [&] {
                                auto event =
                                  message_flow_event_t{message_flow_outcome_t::dropped,
                                                       dispatch_error_surface_t::stream_session,
                                                       dispatch_message_kind_t::send,
                                                       std::string ("bound_session_push")};
                                event.detail_stage = "route_fence";
                                event.detail_result =
                                  found == state->actors_by_id.end ()
                                    ? std::string ("reason=actor-missing")
                                  : !found->second.bound       ? std::string ("reason=not-bound")
                                  : found->second.disconnected ? std::string ("reason=disconnected")
                                  : !found->second.bound_session_route
                                    ? std::string ("reason=no-route")
                                    : "live=" + describe (*found->second.bound_session_route)
                                        + " staged=" + describe (staged_route);
                                event.actor_id = actor_id;
                                if (staged_route.session_rid)
                                    event.stream_session_id = staged_route.session_rid->to_hex ();
                                event.reason = message_flow_reason_t::stale_target;
                                return event;
                            });
                  return false;
              }
              /* The staged route proves only the binding identity. Owner and
               * Actor lifecycle fields can advance while that binding remains
               * current, so transmission consumes the live registry record. */
              sender = state->bound_session_sender;
              current_actor = found->second.ref;
              binding_generation = found->second.bound_session_route->binding_generation;
              return true;
          });
          if (!sender_snapshot) {
              return task_t<void> (
                result_t<void>::failure (framework_error_kind_t::not_configured,
                                         "bound Session route fence changed before send"));
          }
          if (!sender) {
              return task_t<void> (
                result_t<void>::failure (framework_error_kind_t::not_configured,
                                         "bound Session route sender is not configured"));
          }
          try {
              const stream_header_t header (stream_message_kind_t::send, codec,
                                            stream_header_flags_t::none, std::nullopt,
                                            std::move (packet_name));
              auto sent = sender (current_actor, binding_generation, header, payload);
              return [] (task_t<result_t<void>> pending) -> task_t<void> {
                  const auto result = co_await pending;
                  if (!result) {
                      throw result.error ()
                        ? *result.error ()
                        : framework_exception_t (framework_error_kind_t::internal_failure,
                                                 "bound Session route send failed");
                  }
              }(std::move (sent));
          }
          catch (const framework_exception_t &error) {
              return task_t<void> (result_access_t::failure<void> (error));
          }
          catch (const std::exception &error) {
              return task_t<void> (
                result_t<void>::failure (framework_error_kind_t::internal_failure, error.what ()));
          }
      });
}

result_t<actor_bound_session_route_t *>
exact_session_relay_route (actor_gateway_state_t &state,
                           const actor_ref_t &actor_ref,
                           const zlink::routing_id_t &source_node_rid,
                           const zlink::routing_id_t &session_rid,
                           std::uint64_t binding_generation,
                           const runtime::protocol::actor_route_fence_t *target_route = nullptr)
{
    const auto found = state.actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
    if (found == state.actors_by_id.end () || !found->second.bound_session_route) {
        return result_t<actor_bound_session_route_t *>::failure (
          framework_error_kind_t::not_configured, "bound Session relay route is not registered");
    }
    auto &route = *found->second.bound_session_route;
    if (found->second.ref.object_generation () != actor_ref.object_generation ()
        || route.node_rid.to_hex () != source_node_rid.to_hex () || !route.session_rid
        || route.session_rid->to_hex () != session_rid.to_hex ()
        || route.binding_generation != binding_generation) {
        return result_t<actor_bound_session_route_t *>::failure (
          framework_error_kind_t::invalid_operation, "bound Session relay source fence is stale");
    }
    (void) target_route;
    return result_t<actor_bound_session_route_t *>::success (&route);
}

result_t<void>
admit_session_relay_unlocked (actor_gateway_state_t &state,
                              const actor_ref_t &actor_ref,
                              const zlink::routing_id_t &source_node_rid,
                              const zlink::routing_id_t &session_rid,
                              std::uint64_t binding_generation,
                              std::uint64_t session_sequence,
                              const runtime::protocol::actor_route_fence_t *target_route)
{
    const auto exact = exact_session_relay_route (state, actor_ref, source_node_rid, session_rid,
                                                  binding_generation, target_route);
    if (!exact)
        return detail::propagate_failure<void> (exact, "bound Session relay admission failed");
    auto &route = *exact.value ();
    if (route.session_sequence_baseline_unknown) {
        // Relocation-target routes learn the source's relay high-water from
        // the first sequence admitted on the exact route (spec 20 keeps
        // command 43/44 free of numeric high-water); afterwards each admitted
        // sequence must increase.
        route.session_sequence = session_sequence;
        route.session_sequence_baseline_unknown = false;
        return result_t<void>::success ();
    }
    if (session_sequence <= route.session_sequence) {
        return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                        "bound Session relay sequence does not increase");
    }
    route.session_sequence = session_sequence;
    return result_t<void>::success ();
}

result_t<void> admit_bound_session_registration (const actor_bound_session_route_t &current,
                                                 actor_bound_session_route_t &candidate)
{
    if (current.node_rid != candidate.node_rid
        || current.node_generation != candidate.node_generation)
        return result_t<void>::success ();
    if (current.session_rid == candidate.session_rid
        && current.binding_generation == candidate.binding_generation) {
        candidate.binding_token = current.binding_token;
        candidate.session_owner_id = current.session_owner_id;
        candidate.session_owner_lease_generation = current.session_owner_lease_generation;
        return result_t<void>::success ();
    }
    if (candidate.binding_generation <= current.binding_generation)
        return result_t<void>::failure (framework_error_kind_t::unavailable,
                                        "bound Session registration is stale");
    return result_t<void>::success ();
}

result_t<void> bind_session_components (
  const std::shared_ptr<actor_gateway_state_t> &state,
  actor_ref_t actor_ref,
  bound_session_reliable_sink_t sink,
  stream_codec_t codec,
  bool replace_existing,
  std::optional<actor_bound_session_route_t> route,
  actor_bound_session_transition_t *transition = nullptr,
  const std::function<bool (const actor_bound_session_route_t &)> &before_publish = {})
{
    const auto reliable_sink = [&] {
        return std::make_shared<bound_session_sink_t> (
          [sink = std::move (sink)] (std::string name, stream_codec_t codec,
                                   const zlink::message_t &payload, std::optional<std::uint8_t>) {
              return sink (std::move (name), codec, payload);
          });
    };
    const auto actor_id = std::string (actor_ref.actor_id ().value ());
    return state->sync ([&] {
        auto found = state->actors_by_id.find (actor_id);
        bool keep_existing_sink = false;
        if (found == state->actors_by_id.end ()) {
            if (before_publish && !before_publish (*route)) {
                return result_t<void>::failure (framework_error_kind_t::internal_failure,
                                                "bound Session terminal reply was not submitted");
            }
            actor_record_t record{actor_ref, true, {}, codec};
            if (route) {
                route->object_generation = actor_ref.object_generation ();
                record.bound_session_route = route;
                if (transition != nullptr) {
                    transition->current = *route;
                    transition->changed = true;
                }
            }
            state->actors_by_id.emplace (actor_id, std::move (record));
        } else {
            if (!actor_types_compatible (found->second.ref, actor_ref)) {
                return result_t<void>::failure (framework_error_kind_t::type_mismatch,
                                                "actor id is already bound to another type");
            }
            if (found->second.ref.object_generation () != actor_ref.object_generation ()) {
                return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                                "actor generation is stale");
            }
            const auto existing_sink = state->bound_session_sinks.find (actor_id);
            if (route && !replace_existing && found->second.bound && !found->second.disconnected
                && existing_sink != state->bound_session_sinks.end ()) {
                /* A non-replacing route bind must preserve the complete existing
             * sink/fence pair. Updating only the route would make later sends
             * advance a new fence through the old sink. */
                return result_t<void>::success ();
            }
            if (route && route->binding_generation == 0)
                route->binding_generation = found->second.source_binding_generation;
            if (route && found->second.bound_session_route) {
                const auto admitted =
                  admit_bound_session_registration (*found->second.bound_session_route, *route);
                if (!admitted)
                    return admitted;
            }
            if (before_publish && !before_publish (*route)) {
                return result_t<void>::failure (framework_error_kind_t::internal_failure,
                                                "bound Session terminal reply was not submitted");
            }
            /* A replacing bind owns the route and its delivery capability as one
         * atomic value.  Preserving a direct STREAM sink while publishing a
         * different physical route leaves Actor pushes targeting the retired
         * connection even though the route fence reports the successor. */
            keep_existing_sink = !replace_existing && found->second.bound
                                 && !found->second.disconnected
                                 && existing_sink != state->bound_session_sinks.end ();
            actor_ref = merge_actor_type (actor_ref, found->second.ref);
            found->second.ref = actor_ref;
            found->second.bound = true;
            found->second.disconnected.reset ();
            found->second.bound_session_codec = codec;
            if (route) {
                if (route->binding_token == 0) {
                    route->binding_token =
                      found->second.bound_session_stream_sink && found->second.binding_token != 0
                        ? found->second.binding_token
                      : found->second.bound_session_route
                        ? found->second.bound_session_route->binding_token
                        : 0;
                }
                route->object_generation = actor_ref.object_generation ();
                if (found->second.bound_session_route
                    && same_physical_bound_session (*found->second.bound_session_route, *route)) {
                    /* Relocation can refresh authority for the same physical
                     * Session. Its already-attached direct writer remains the
                     * delivery capability; remote sinks follow the new authority. */
                    keep_existing_sink = found->second.bound_session_stream_sink
                                         && existing_sink != state->bound_session_sinks.end ();
                    *route = merge_bound_session_route_fence (*found->second.bound_session_route,
                                                              std::move (*route));
                    found->second.bound_session_route = *route;
                    if (!keep_existing_sink) {
                        found->second.bound_session_stream_sink = false;
                        state->bound_session_sinks[actor_id] =
                          reliable_sink ();
                    }
                    if (transition != nullptr) {
                        transition->current = *route;
                        transition->changed = false;
                    }
                    return result_t<void>::success ();
                }
                if (transition != nullptr) {
                    transition->previous = found->second.bound_session_route;
                    transition->current = *route;
                    transition->changed = true;
                }
                found->second.bound_session_route = route;
            }
        }
        if (!keep_existing_sink) {
            const auto current = state->actors_by_id.find (actor_id);
            if (current != state->actors_by_id.end ())
                current->second.bound_session_stream_sink = false;
            state->bound_session_sinks[actor_id] =
              reliable_sink ();
        }
        return result_t<void>::success ();
    });
}

} // namespace

actor_gateway_runtime_t::actor_gateway_runtime_t () :
    _state (std::make_shared<actor_gateway_state_t> ())
{
}

actor_gateway_runtime_t::actor_gateway_runtime_t (std::shared_ptr<actor_gateway_state_t> state) :
    _state (std::move (state))
{
}

session_actor_manager_t actor_gateway_runtime_t::manager () const
{
    return session_actor_manager_t (_state);
}

std::vector<relayed_frame_t> actor_gateway_runtime_t::relayed_frames () const
{
    return _state->sync ([this] { return _state->relayed_frames; });
}

std::vector<relayed_frame_t> actor_gateway_runtime_t::bound_session_pushes () const
{
    return _state->sync ([this] { return _state->bound_session_pushes; });
}

task_t<std::optional<actor_bound_session_route_t>>
actor_gateway_runtime_t::bound_session_route_async (actor_ref_t actor_ref) const
{
    return _state->lane.run_task ([state = _state, actor_ref = std::move (actor_ref)] ()
                                    -> std::optional<actor_bound_session_route_t> {
        const auto found = state->actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
        if (found == state->actors_by_id.end () || !found->second.bound
            || !actor_types_compatible (found->second.ref, actor_ref)
            || found->second.ref.object_generation () != actor_ref.object_generation ()
            || (found->second.bound_session_route
                && found->second.bound_session_route->object_generation
                     != actor_ref.object_generation ())) {
            return std::nullopt;
        }
        return found->second.bound_session_route;
    });
}

std::optional<actor_bound_session_route_t>
actor_gateway_runtime_t::resolve_bound_session_push_route (
  const actor_ref_t &actor_ref, const actor_bound_session_route_t &staged_route) const
{
    const auto actor_id = std::string (actor_ref.actor_id ().value ());
    std::optional<actor_bound_session_route_t> current;
    _state->sync ([&] {
        const auto found = _state->actors_by_id.find (actor_id);
        if (found != _state->actors_by_id.end () && found->second.bound
            && !found->second.disconnected && actor_types_compatible (found->second.ref, actor_ref)
            && found->second.ref.object_generation () == actor_ref.object_generation ()
            && found->second.bound_session_route
            && found->second.bound_session_route->object_generation
                 == actor_ref.object_generation ()) {
            current = *found->second.bound_session_route;
        }
    });

    if (trace_bound_session_send_stage_enabled ()) {
        trace_bound_session_send_stage (
          actor_id, "actor_owner_push_target",
          [&] {
              const auto describe = [] (const std::optional<actor_bound_session_route_t> &route) {
                  if (!route)
                      return std::string ("none");
                  return "session_rid="
                         + (route->session_rid ? route->session_rid->to_hex ()
                                               : std::string ("none"))
                         + "/bg=" + std::to_string (route->binding_generation);
              };
              return "current=" + describe (current) + " staged=" + describe (staged_route);
          },
          staged_route.session_rid ? &*staged_route.session_rid : nullptr);
    }
    return current;
}

bool actor_gateway_runtime_t::actor_bound (std::string actor_id) const
{
    return _state->sync ([&] {
        const auto found = _state->actors_by_id.find (actor_id);
        return found != _state->actors_by_id.end () && found->second.bound;
    });
}

bool actor_gateway_runtime_t::actor_disconnected (std::string actor_id) const
{
    return _state->sync ([&] {
        const auto found = _state->actors_by_id.find (actor_id);
        return found != _state->actors_by_id.end () && found->second.disconnected;
    });
}

actor_context_t
actor_gateway_runtime_t::actor_context (const actor_ref_t &actor_ref,
                                        std::uint64_t source_binding_generation) const
{
    return _state->sync ([this, &actor_ref, source_binding_generation] {
        const auto found = _state->actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
        if (found == _state->actors_by_id.end ())
            return actor_context_t (_state, actor_ref, source_binding_generation);
        if (source_binding_generation != 0)
            found->second.source_binding_generation = source_binding_generation;
        return actor_context_t (_state, actor_ref, found->second.source_binding_generation);
    });
}

bool actor_gateway_runtime_t::same_context_source_fence (
  const actor_context_t &left, const actor_context_t &right) const noexcept
{
    return left.has_same_source_fence (right);
}

result_t<void> actor_gateway_runtime_t::update_actor_ref (const actor_ref_t &actor_ref)
{
    return _state->sync ([this, &actor_ref] {
        if (::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)) {
            return result_t<void>::failure (framework_error_kind_t::not_found,
                                            "actor ref is empty");
        }
        const auto found = _state->actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
        if (found == _state->actors_by_id.end ()) {
            return result_t<void>::success ();
        }
        if (!actor_types_compatible (found->second.ref, actor_ref)) {
            return result_t<void>::failure (framework_error_kind_t::type_mismatch,
                                            "actor id is already bound to another type");
        }
        if (found->second.ref.object_generation () != actor_ref.object_generation ()) {
            return result_t<void>::failure (
              framework_error_kind_t::invalid_operation,
              "actor generation is stale. actor=" + std::string (actor_ref.actor_id ().value ())
                + ", current=" + std::to_string (found->second.ref.object_generation ())
                + ", received=" + std::to_string (actor_ref.object_generation ()));
        }
        if (found->second.bound && !found->second.disconnected
            && found->second.ref.node_rid ().value () != actor_ref.node_rid ().value ()) {
            /* The Session route transaction publishes the ActorRef and its
         * authority fence together. A target materialization callback can
         * arrive before command 44 reaches the Session owner; retaining the
         * previous ref here prevents that callback from exposing a mixed
         * old-Session/new-Actor route. */
            return result_t<void>::success ();
        }
        found->second.ref = merge_actor_type (actor_ref, found->second.ref);
        return result_t<void>::success ();
    });
}

result_t<void> actor_gateway_runtime_t::destroy_actor (const actor_ref_t &actor_ref)
{
    return _state->sync ([&] { return destroy_actor_on_lane (actor_ref); });
}

task_t<result_t<void>> actor_gateway_runtime_t::destroy_actor_async (actor_ref_t actor_ref)
{
    co_return co_await _state->lane.run_task (
      [this, actor_ref] { return destroy_actor_on_lane (actor_ref); });
}

result_t<void> actor_gateway_runtime_t::destroy_actor_on_lane (const actor_ref_t &actor_ref)
{
    if (::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)) {
        return result_t<void>::failure (framework_error_kind_t::not_found, "actor ref is empty");
    }
    const auto found = _state->actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
    if (found == _state->actors_by_id.end ()) {
        return result_t<void>::success ();
    }
    if (!actor_types_compatible (found->second.ref, actor_ref)) {
        return result_t<void>::failure (framework_error_kind_t::type_mismatch,
                                        "actor id is already bound to another type");
    }
    if (found->second.ref.object_generation () != actor_ref.object_generation ()) {
        return result_t<void>::success ();
    }
    _state->bound_session_sinks.erase (std::string (actor_ref.actor_id ().value ()));
    _state->actors_by_id.erase (found);
    return result_t<void>::success ();
}

prepared_session_stream_t actor_gateway_runtime_t::prepare_session_stream_on_lane (
  const std::shared_ptr<actor_gateway_state_t> &state,
  const std::string &actor_id,
  stream_t stream,
  stream_codec_t codec,
  const std::string &session_id,
  std::uint64_t binding_token,
  const std::optional<actor_ref_t> &actor_ref,
  std::uint16_t actor_slot)
{
    prepared_session_stream_t prepared;
    prepared.previous =
      bind_session_stream_owned (state, actor_id, std::move (stream), codec, session_id,
                                 binding_token, actor_ref, actor_slot, {});
    prepared.actor = state->actors_by_id.at (actor_id).ref;
    prepared.registrar = state->bound_session_registrar;
    return prepared;
}

actor_session_binding_snapshot_t actor_gateway_runtime_t::bind_session_stream_owned (
  const std::shared_ptr<actor_gateway_state_t> &state,
  const std::string &actor_id,
  stream_t stream,
  stream_codec_t codec,
  const std::string &session_id,
  std::uint64_t binding_token,
  const std::optional<actor_ref_t> &actor_ref,
  std::uint16_t actor_slot,
  const std::function<void ()> &publish)
{
    assert (state->lane.is_on_lane ());
    actor_session_binding_snapshot_t previous;

    auto found = state->actors_by_id.find (actor_id);
    if (found != state->actors_by_id.end ()) {
        previous.record = found->second;
    }
    if (const auto sink = state->bound_session_sinks.find (actor_id);
        sink != state->bound_session_sinks.end ()) {
        previous.sink = sink->second;
    }
    if (found == state->actors_by_id.end ()) {
        if (!actor_ref || ::zlink::framework::detail::actor_ref_access_t::empty (*actor_ref)) {
            throw framework_exception_t (framework_error_kind_t::not_found,
                                         "actor record is missing during Session binding");
        }
        found = state->actors_by_id
                  .emplace (actor_id, actor_record_t{.ref = *actor_ref,
                                                     .bound = false,
                                                     .disconnected = actor_disconnect_terminal ()})
                  .first;
    } else if (actor_ref) {
        if (!actor_types_compatible (found->second.ref, *actor_ref)) {
            throw framework_exception_t (framework_error_kind_t::type_mismatch,
                                         "actor id is already bound to another type");
        }
        if (found->second.ref.object_generation () != actor_ref->object_generation ()) {
            throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                         "actor generation changed during Session binding");
        }
        found->second.ref = merge_actor_type (*actor_ref, found->second.ref);
    }
    if (found->second.bound_session_route)
        found->second.bound_session_route->binding_token = binding_token;

    try {
        if (publish)
            publish ();
    }
    catch (...) {
        if (previous.record)
            found->second = *previous.record;
        else
            state->actors_by_id.erase (found);
        throw;
    }
    found->second.bound = true;
    found->second.disconnected.reset ();
    found->second.bound_session_codec = codec;
    found->second.bound_session_stream_sink = true;
    found->second.binding_session_id = session_id;
    found->second.binding_token = binding_token;
    found->second.next_session_relay_sequence = 1;
    found->second.actor_slot = actor_slot;
    found->second.bound_stream = stream;
    state->bound_session_sinks[actor_id] = std::make_shared<detail::bound_session_sink_t> (
      [stream = std::move (stream), actor_slot] (
        std::string packet_name, stream_codec_t payload_codec, const zlink::message_t &payload,
        std::optional<std::uint8_t> channel) mutable {
          stream_header_t header (stream_message_kind_t::send, payload_codec,
                                  stream_header_flags_t::none, std::nullopt,
                                  std::move (packet_name));
          if (actor_slot != 0)
              header.with_actor_slot (actor_slot);
          if (channel) {
              const std::uint16_t generation =
                actor_slot != 0 ? actor_binding_generation : detail::no_actor_binding_generation;
              header.unreliable = stream_unreliable_t{*channel, generation};
          }
          return stream.write_packet_with_header (std::move (header), payload).async ();
      });

    return previous;
}

actor_session_binding_snapshot_t
actor_gateway_runtime_t::bind_session_stream (std::string actor_id,
                                              stream_t stream,
                                              stream_codec_t codec,
                                              std::string session_id,
                                              std::uint64_t binding_token,
                                              std::optional<actor_ref_t> actor_ref,
                                              std::uint16_t actor_slot)
{
    auto prepared = _state->sync ([&] {
        return prepare_session_stream_on_lane (_state, actor_id, std::move (stream), codec,
                                               session_id, binding_token, actor_ref, actor_slot);
    });
    if (prepared.registrar && prepared.actor && !actor_ref_access_t::empty (*prepared.actor)) {
        auto registered = prepared.registrar (*prepared.actor);
        if (!registered) {
            restore_session_stream (actor_id, session_id, binding_token,
                                    std::move (prepared.previous));
            throw framework_exception_t (registered.error_kind (),
                                         registered.error ()
                                           ? registered.error ()->what ()
                                           : "bound session route registration failed");
        }
    }
    return std::move (prepared.previous);
}

result_t<void> actor_gateway_runtime_t::bind_session_route (
  actor_ref_t actor_ref,
  std::shared_ptr<runtime::host::public_host_runtime_t> node,
  serializer_registry_t &serializers,
  std::string route_channel_name,
  zlink::routing_id_t target_node_rid,
  stream_codec_t codec,
  bool replace_existing,
  std::optional<zlink::routing_id_t> session_rid)
{
    const auto actor_id = std::string (actor_ref.actor_id ().value ());
    actor_bound_session_route_t route{target_node_rid, std::move (session_rid),
                                      actor_ref.object_generation ()};
    return bind_session_components (
      _state, std::move (actor_ref),
      [weak_state = std::weak_ptr (_state), actor_id, weak_node = std::weak_ptr (node),
       serializers = &serializers, route_channel_name = std::move (route_channel_name),
       target_node_rid =
         std::move (target_node_rid)] (std::string packet_name, stream_codec_t payload_codec,
                                       const zlink::message_t &payload) -> task_t<void> {
          // Both dispatch paths retain the registry until this sink reaches its terminal.
          const auto state = weak_state.lock ();
          const auto current_actor_ref = state->sync ([&] () -> std::optional<actor_ref_t> {
              const auto found = state->actors_by_id.find (actor_id);
              if (found == state->actors_by_id.end () || !found->second.bound) {
                  return std::nullopt;
              }
              return found->second.ref;
          });
          if (!current_actor_ref) {
              throw framework_exception_t (framework_error_kind_t::not_configured,
                                           "actor session is not bound");
          }
          const auto node = weak_node.lock ();
          if (!node)
              throw framework_exception_t (framework_error_kind_t::not_configured,
                                           "actor session transport is not configured");
          const message_flow_tracer_t flow (state->dispatch);
          auto submit_flow = runtime::flow_context_t::enter_current_or_create (
            flow_origin_t::application, flow.mode ());
          runtime::messaging::client_call_codec_t codec;
          auto parts = codec.encode_node_send_parts (
            route_channel_name, actor_bound_session_route_request_t::packet_name, target_node_rid,
            {}, state->dispatch, *serializers, [&] (serializer_registry_t &registry) {
                return registry.get<actor_bound_session_route_request_t> ()
                  .serialize_with_content_type (make_actor_bound_session_route_request (
                    *current_actor_ref, packet_name, payload_codec, payload));
            });
          const auto sent =
            co_await node->send_to_node (target_node_rid, std::move (parts).take_items ());
          if (sent != zlink::submit_result_t::ok)
              throw framework_exception_t (runtime::messaging::map_submit_result_error_kind (sent),
                                           "actor session send failed");
          co_return;
      },
      codec, replace_existing, std::move (route));
}

result_t<void> actor_gateway_runtime_t::bind_session_sink (
  actor_ref_t actor_ref,
  std::function<task_t<void> (std::string, stream_codec_t, const zlink::message_t &)> sink,
  stream_codec_t codec,
  bool replace_existing)
{
    return bind_session_components (_state, std::move (actor_ref), std::move (sink), codec,
                                    replace_existing, std::nullopt);
}

result_t<void> actor_gateway_runtime_t::bind_session_route (
  actor_ref_t actor_ref,
  std::function<task_t<void> (std::string, stream_codec_t, const zlink::message_t &)> sink,
  actor_bound_session_route_t route,
  stream_codec_t codec,
  bool replace_existing)
{
    return bind_session_components (_state, std::move (actor_ref), std::move (sink), codec,
                                    replace_existing, std::move (route));
}

result_t<actor_bound_session_transition_t> actor_gateway_runtime_t::replace_session_route (
  actor_ref_t actor_ref,
  bound_session_reliable_sink_t sink,
  actor_bound_session_route_t route,
  stream_codec_t codec,
  std::function<bool (const actor_bound_session_route_t &)> before_publish)
{
    actor_bound_session_transition_t transition;
    const auto bound =
      bind_session_components (_state, std::move (actor_ref), std::move (sink), codec, true,
                               std::move (route), &transition, before_publish);
    if (!bound) {
        return result_t<actor_bound_session_transition_t>::failure (
          bound.error_kind (),
          bound.error () ? bound.error ()->what () : "bound Session route replacement failed");
    }
    return result_t<actor_bound_session_transition_t>::success (std::move (transition));
}

result_t<void>
actor_gateway_runtime_t::record_bound_session_route (const actor_ref_t &actor_ref,
                                                     zlink::routing_id_t node_rid,
                                                     std::optional<zlink::routing_id_t> session_rid,
                                                     std::uint64_t node_generation,
                                                     std::uint64_t authority_owner_generation,
                                                     std::uint64_t owner_lease_generation,
                                                     std::uint64_t binding_generation,
                                                     std::uint64_t binding_token,
                                                     std::uint64_t session_sequence,
                                                     bool session_sequence_baseline_unknown,
                                                     std::string session_owner_id,
                                                     std::uint64_t session_owner_lease_generation)
{
    auto transition = record_bound_session_route_transition (
      actor_ref,
      actor_bound_session_route_t{
        std::move (node_rid), std::move (session_rid), actor_ref.object_generation (),
        node_generation, authority_owner_generation, owner_lease_generation, binding_generation,
        binding_token, session_sequence, session_sequence_baseline_unknown,
        std::move (session_owner_id), session_owner_lease_generation});
    if (!transition) {
        return result_t<void>::failure (transition.error_kind (),
                                        transition.error ()
                                          ? transition.error ()->what ()
                                          : "bound Session route registration failed");
    }
    return result_t<void>::success ();
}

namespace
{
result_t<actor_bound_session_transition_t>
record_bound_session_route_on_lane (const std::shared_ptr<actor_gateway_state_t> &state,
                                    const actor_ref_t &actor_ref,
                                    actor_bound_session_route_t route,
                                    std::function<void ()> publish)
{
    const auto actor_id = std::string (actor_ref.actor_id ().value ());
    auto found = state->actors_by_id.find (actor_id);
    if (found != state->actors_by_id.end ()) {
        if (!publish && !actor_types_compatible (found->second.ref, actor_ref))
            return result_t<actor_bound_session_transition_t>::failure (
              framework_error_kind_t::type_mismatch, "actor id is already bound to another type");
        if (!publish && found->second.ref.object_generation () != actor_ref.object_generation ())
            return result_t<actor_bound_session_transition_t>::failure (
              framework_error_kind_t::invalid_operation, "actor generation is stale");
        if (route.binding_generation == 0)
            route.binding_generation = found->second.source_binding_generation;
        if (found->second.bound_session_route) {
            const auto admitted =
              admit_bound_session_registration (*found->second.bound_session_route, route);
            if (!admitted)
                return result_t<actor_bound_session_transition_t>::failure (
                  admitted.error_kind (), admitted.error ()->what ());
        }
    }
    if (publish && (!route.session_rid || route.binding_generation == 0))
        return result_t<actor_bound_session_transition_t>::failure (
          framework_error_kind_t::invalid_operation, "bound Session publication fence is invalid");
    auto current_ref = found != state->actors_by_id.end ()
                         ? merge_actor_type (actor_ref, found->second.ref)
                         : actor_ref;
    if (found != state->actors_by_id.end () && route.binding_token == 0)
        route.binding_token =
          found->second.bound_session_stream_sink && found->second.binding_token != 0
            ? found->second.binding_token
          : found->second.bound_session_route ? found->second.bound_session_route->binding_token
                                              : 0;
    route.object_generation = actor_ref.object_generation ();
    actor_bound_session_transition_t transition;
    if (found != state->actors_by_id.end () && found->second.bound_session_route
        && same_physical_bound_session (*found->second.bound_session_route, route)) {
        if (!publish)
            route = merge_bound_session_route_fence (*found->second.bound_session_route,
                                                     std::move (route));
    } else {
        if (found != state->actors_by_id.end ())
            transition.previous = found->second.bound_session_route;
        transition.changed = true;
    }
    auto relay_source = route.session_rid;
    auto sink =
      state->bound_session_sender
          && (found == state->actors_by_id.end () || !found->second.bound_session_stream_sink)
        ? make_session_owner_sink (state, actor_ref, route)
        : std::shared_ptr<bound_session_sink_t>{};
    const auto existing = found;
    if (found == state->actors_by_id.end ())
        found = state->actors_by_id.emplace (actor_id, actor_record_t{.ref = actor_ref}).first;
    const auto previous_sink = state->bound_session_sinks.find (actor_id);
    if (sink && previous_sink == state->bound_session_sinks.end ())
        state->bound_session_sinks.emplace (actor_id, nullptr);
    try {
        if (publish)
            publish ();
    }
    catch (...) {
        if (existing == state->actors_by_id.end ())
            state->actors_by_id.erase (found);
        if (sink && previous_sink == state->bound_session_sinks.end ())
            state->bound_session_sinks.erase (actor_id);
        throw;
    }
    found->second.ref = std::move (current_ref);
    found->second.bound = true;
    found->second.disconnected.reset ();
    found->second.bound_session_route = std::move (route);
    if (sink && !found->second.bound_session_stream_sink)
        state->bound_session_sinks.at (actor_id) = std::move (sink);
    if (found->second.bound_session_stream_sink)
        found->second.bound_session_route->binding_token = found->second.binding_token;
    transition.current = *found->second.bound_session_route;
    if (publish) {
        found->second.source_session_rid = std::move (relay_source);
        found->second.source_binding_generation =
          found->second.bound_session_route->binding_generation;
        found->second.next_session_relay_sequence = 1;
    }
    return result_t<actor_bound_session_transition_t>::success (std::move (transition));
}
} // namespace

result_t<actor_bound_session_transition_t>
actor_gateway_runtime_t::record_bound_session_route_transition (const actor_ref_t &actor_ref,
                                                                actor_bound_session_route_t route,
                                                                std::function<void ()> publish)
{
    return _state->sync (
      [this, &actor_ref, route = std::move (route), publish = std::move (publish)] () mutable {
          return record_bound_session_route_on_lane (_state, actor_ref, std::move (route),
                                                     std::move (publish));
      });
}

result_t<void> actor_gateway_runtime_t::record_session_relay_source (
  const actor_ref_t &actor_ref, zlink::routing_id_t session_rid, std::uint64_t binding_generation)
{
    if (binding_generation == 0 || session_rid.to_bytes ().empty ()) {
        return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                        "bound Session relay source fence is invalid");
    }
    return _state->sync ([this, &actor_ref, session_rid = std::move (session_rid),
                          binding_generation] () mutable {
        const auto found = _state->actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
        if (found == _state->actors_by_id.end ()
            || found->second.ref.object_generation () != actor_ref.object_generation ()) {
            return result_t<void>::failure (framework_error_kind_t::not_found,
                                            "bound Session relay actor is not current");
        }
        found->second.source_session_rid = std::move (session_rid);
        found->second.source_binding_generation = binding_generation;
        found->second.next_session_relay_sequence = 1;
        return result_t<void>::success ();
    });
}

result_t<void> actor_gateway_runtime_t::admit_session_relay (
  const actor_ref_t &actor_ref,
  const zlink::routing_id_t &source_node_rid,
  const zlink::routing_id_t &session_rid,
  std::uint64_t binding_generation,
  std::uint64_t session_sequence,
  const runtime::protocol::actor_route_fence_t *target_route)
{
    if (binding_generation == 0 || session_sequence == 0) {
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "bound Session relay sequence fence is invalid");
    }
    return _state->sync ([this, &actor_ref, &source_node_rid, &session_rid, binding_generation,
                          session_sequence, target_route] {
        return admit_session_relay_unlocked (*_state, actor_ref, source_node_rid, session_rid,
                                             binding_generation, session_sequence, target_route);
    });
}

result_t<actor_context_t> actor_gateway_runtime_t::admit_session_relay_context (
  const actor_ref_t &actor_ref,
  const zlink::routing_id_t &source_node_rid,
  const zlink::routing_id_t &session_rid,
  std::uint64_t binding_generation,
  std::uint64_t session_sequence,
  const runtime::protocol::actor_route_fence_t *target_route)
{
    if (binding_generation == 0 || session_sequence == 0) {
        return result_t<actor_context_t>::failure (framework_error_kind_t::protocol_error,
                                                   "bound Session relay sequence fence is invalid");
    }
    return _state->sync ([this, &actor_ref, &source_node_rid, &session_rid, binding_generation,
                          session_sequence, target_route] {
        const auto admitted =
          admit_session_relay_unlocked (*_state, actor_ref, source_node_rid, session_rid,
                                        binding_generation, session_sequence, target_route);
        if (!admitted) {
            return detail::propagate_failure<actor_context_t> (
              admitted, "bound Session relay admission failed");
        }
        const auto found = _state->actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
        if (found == _state->actors_by_id.end ()) {
            return result_t<actor_context_t>::failure (framework_error_kind_t::not_found,
                                                       "bound Session relay actor is not current");
        }
        found->second.source_binding_generation = binding_generation;
        return result_t<actor_context_t>::success (
          actor_context_t (_state, actor_ref, found->second.source_binding_generation));
    });
}

result_t<void>
actor_gateway_runtime_t::retire_bound_session_route (const actor_ref_t &actor_ref,
                                                     const zlink::routing_id_t &session_owner_node,
                                                     const zlink::routing_id_t &session_rid,
                                                     std::uint64_t retired_binding_generation)
{
    const auto actor_id = std::string (actor_ref.actor_id ().value ());
    return _state->sync ([&] {
        const auto found = _state->actors_by_id.find (actor_id);
        if (found == _state->actors_by_id.end ()
            || found->second.ref.object_generation () != actor_ref.object_generation ()
            || !found->second.bound_session_route) {
            return result_t<void>::failure (framework_error_kind_t::not_found,
                                            "bound Session route is not current");
        }
        const auto &route = *found->second.bound_session_route;
        if (route.node_rid.to_hex () != session_owner_node.to_hex () || !route.session_rid
            || route.session_rid->to_hex () != session_rid.to_hex ()
            || route.binding_generation != retired_binding_generation) {
            return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                            "bound Session route fence is stale");
        }
        found->second.bound_session_route.reset ();
        found->second.bound = false;
        found->second.disconnected = actor_disconnect_terminal (found->second.disconnected);
        _state->bound_session_sinks.erase (actor_id);
        return result_t<void>::success ();
    });
}

bool actor_gateway_runtime_t::commit_session_relocation_route (
  const runtime::protocol::session_relocation_route_t &route,
  const runtime::stateful::stream_binding_t &previous,
  const runtime::stateful::stream_binding_t &target)
{
    // Project the Session owner's accepted binding; target CAS owns Actor authority (§8).
    if (route.route.action != runtime::protocol::session_relocation_route_action_t::commit
        || previous.connection != target.connection
        || previous.binding_generation != target.binding_generation
        || previous.binding_generation != route.binding_generation
        || previous.actor.kind != runtime::stateful::object_kind_t::actor
        || target.actor.kind != runtime::stateful::object_kind_t::actor
        || previous.actor.key != route.actor.actor_id || target.actor.key != route.actor.actor_id
        || previous.actor.object_generation != route.actor.object_generation
        || target.actor.object_generation != route.actor.object_generation)
        return false;

    const auto actor_id = route.actor.actor_id;
    return _state->sync ([&] {
        const auto found = _state->actors_by_id.find (actor_id);
        if (found == _state->actors_by_id.end () || !found->second.bound
            || found->second.disconnected
            || found->second.ref.object_generation () != route.actor.object_generation
            || !found->second.bound_session_route)
            return false;
        auto &gateway_route = *found->second.bound_session_route;
        const auto session_rid = zlink::routing_id_t::from (route.session_routing_id);
        if (!gateway_route.session_rid
            || gateway_route.session_rid->to_bytes () != session_rid.to_bytes ()
            || gateway_route.node_rid.to_bytes () != route.session_owner_node_routing_id
            || gateway_route.node_generation != route.session_owner_node_generation
            || gateway_route.object_generation != route.actor.object_generation
            || gateway_route.binding_generation != route.binding_generation)
            return false;

        found->second.ref = actor_ref_access_t::make (
          node_rid_t::from_string (target.actor.node_id),
          std::string (actor_ref_access_t::actor_type (found->second.ref)), actor_id,
          route.actor.object_generation);
        gateway_route.authority_owner_generation = target.actor.authority_owner_generation;
        gateway_route.owner_lease_generation = target.owner_lease_generation;
        return true;
    });
}

bool actor_gateway_runtime_t::prepare_session_relocation_target_route (
  const runtime::protocol::session_relocation_route_t &route,
  std::uint64_t target_owner_lease_generation)
{
    if (route.route.action != runtime::protocol::session_relocation_route_action_t::commit
        || route.sender_role != runtime::protocol::relocation_role_t::target
        || !is_valid_actor_id (route.actor.actor_id) || route.actor.object_generation == 0
        || route.session_owner_node_routing_id.empty () || route.session_routing_id.empty ()
        || route.session_owner_node_routing_id.size () > runtime::protocol::ridBytes
        || route.session_routing_id.size () > runtime::protocol::ridBytes
        || route.route.target_node_routing_id.size () > runtime::protocol::ridBytes
        || route.session_owner_node_generation == 0 || route.binding_generation == 0
        || route.route.previous_authority_owner_generation == 0
        || route.route.target_authority_owner_generation
             <= route.route.previous_authority_owner_generation
        || route.route.target_node_routing_id.empty () || route.route.target_node_generation == 0
        || target_owner_lease_generation == 0) {
        return false;
    }

    const auto target_node = zlink::routing_id_t::from (route.route.target_node_routing_id);
    const auto session_owner = zlink::routing_id_t::from (route.session_owner_node_routing_id);
    const auto session_rid = zlink::routing_id_t::from (route.session_routing_id);
    return _state->sync ([&] {
        const auto found = _state->actors_by_id.find (route.actor.actor_id);
        if (found != _state->actors_by_id.end ()) {
            if (found->second.ref.object_generation () != route.actor.object_generation)
                return false;
            if (found->second.bound_session_route) {
                const auto &current = *found->second.bound_session_route;
                const bool already_prepared =
                  found->second.ref.node_rid ().value () == target_node.to_string ()
                  && current.authority_owner_generation
                       == route.route.target_authority_owner_generation
                  && current.owner_lease_generation == target_owner_lease_generation;
                // The Store-confirmed Actor tenure fences this cache update.
                // Binding replacement belongs to the common installation path.
                if (!already_prepared
                    && current.authority_owner_generation
                         > route.route.previous_authority_owner_generation)
                    return false;
            }
        }
        const auto target_actor = actor_ref_access_t::make (
          node_rid_t::from_string (target_node.to_string ()),
          found != _state->actors_by_id.end ()
            ? std::string (actor_ref_access_t::actor_type (found->second.ref))
            : std::string{},
          route.actor.actor_id, route.actor.object_generation);
        return static_cast<bool> (record_bound_session_route_on_lane (
          _state, target_actor,
          actor_bound_session_route_t{
            session_owner, session_rid, route.actor.object_generation,
            route.session_owner_node_generation, route.route.target_authority_owner_generation,
            target_owner_lease_generation, route.binding_generation, 0, 0, true,
            route.session_owner_id, route.session_owner_lease_generation},
          {}));
    });
}

void actor_gateway_runtime_t::unbind_session_stream (
  std::string actor_id,
  std::string session_id,
  std::uint64_t binding_token)
{
    std::optional<stream_t> stream;
    std::uint16_t actor_slot = 0;
    std::optional<task_t<void>> submitted;
    _state->sync ([&] {
        auto found = _state->actors_by_id.find (actor_id);
        if (found != _state->actors_by_id.end ()) {
            if (binding_token != 0
                && (found->second.binding_token != binding_token
                    || (!session_id.empty () && found->second.binding_session_id != session_id))) {
                return;
            }
            stream = found->second.bound_stream;
            actor_slot = found->second.actor_slot;
            found->second.bound_session_stream_sink = false;
            found->second.bound_session_route.reset ();
            found->second.binding_session_id.clear ();
            found->second.binding_token = 0;
            found->second.actor_slot = 0;
            found->second.bound_stream.reset ();
            found->second.bound = false;
            found->second.disconnected = actor_disconnect_terminal (found->second.disconnected);
        }
        _state->bound_session_sinks.erase (actor_id);
        if (stream && actor_slot != 0 && !stream->_state->closed.stop_requested ()) {
            const auto payload = stream_runtime_t::encode_actor_unbound_payload (actor_slot);
            stream_header_t header (stream_message_kind_t::control, stream_codec_t::raw,
                                    stream_header_flags_t::none, std::nullopt,
                                    "$zlink.actor.unbound", {});
            submitted.emplace (stream
                                 ->write_packet_with_header (std::move (header),
                                                             zlink::message_t::from (std::string (
                                                               payload.begin (), payload.end ())))
                                 .async ());
        }
    });
    if (submitted)
        observe_bound_session_write (_state, actor_id, std::move (*submitted));
}

void restore_session_stream_on_lane (const std::shared_ptr<actor_gateway_state_t> &state,
                                     const std::string &actor_id,
                                     const std::string &session_id,
                                     std::uint64_t binding_token,
                                     actor_session_binding_snapshot_t snapshot)
{
    const auto current = state->actors_by_id.find (actor_id);
    if (current == state->actors_by_id.end () || current->second.binding_token != binding_token
        || current->second.binding_session_id != session_id)
        return;
    if (snapshot.record)
        current->second = std::move (*snapshot.record);
    else
        state->actors_by_id.erase (current);
    if (snapshot.sink)
        state->bound_session_sinks[actor_id] = std::move (snapshot.sink);
    else
        state->bound_session_sinks.erase (actor_id);
}

void actor_gateway_runtime_t::restore_session_stream (std::string actor_id,
                                                      const std::string &session_id,
                                                      std::uint64_t binding_token,
                                                      actor_session_binding_snapshot_t snapshot)
{
    _state->sync ([&] {
        restore_session_stream_on_lane (_state, actor_id, session_id, binding_token,
                                        std::move (snapshot));
    });
}

result_t<void>
actor_gateway_runtime_t::dispatch_bound_session_send (const actor_ref_t &actor_ref,
                                                      std::string packet_name,
                                                      stream_codec_t codec,
                                                      const zlink::message_t &payload) const
{
    std::shared_ptr<detail::bound_session_sink_t> sink;
    std::optional<task_t<void>> submitted;
    const auto admitted = _state->sync ([&] () -> result_t<void> {
        const auto actor_id = std::string (actor_ref.actor_id ().value ());
        const auto found = _state->actors_by_id.find (actor_id);
        if (found == _state->actors_by_id.end () || !found->second.bound) {
            return result_t<void>::failure (framework_error_kind_t::not_configured,
                                            "actor session is not bound");
        }
        if (!actor_types_compatible (found->second.ref, actor_ref)) {
            return result_t<void>::failure (framework_error_kind_t::type_mismatch,
                                            "actor id is already bound to another type");
        }
        if (found->second.ref.object_generation () != actor_ref.object_generation ()) {
            return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                            "actor generation is stale");
        }
        if (found->second.bound_session_route) {
            auto &route = *found->second.bound_session_route;
            if (route.object_generation != actor_ref.object_generation ()
                || (route.binding_generation != 0 && found->second.source_binding_generation != 0
                    && route.binding_generation != found->second.source_binding_generation)
                || (route.binding_token != 0 && found->second.binding_token != 0
                    && route.binding_token != found->second.binding_token)) {
                return result_t<void>::failure (framework_error_kind_t::not_configured,
                                                "actor bound session route fence is stale");
            }
        }
        const auto found_sink = _state->bound_session_sinks.find (actor_id);
        if (found_sink == _state->bound_session_sinks.end ()) {
            return result_t<void>::failure (framework_error_kind_t::not_configured,
                                            "actor session stream is not bound");
        }
        sink = found_sink->second;
        if (found->second.bound_session_stream_sink || !found->second.bound_session_route)
            submitted.emplace ((*sink) (std::move (packet_name), codec, payload, std::nullopt));
        return result_t<void>::success ();
    });
    if (!admitted)
        return admitted;
    if (!submitted)
        submitted.emplace ((*sink) (std::move (packet_name), codec, payload, std::nullopt));
    auto sent = detail::task_result_access_t::read (*submitted);
    if (!sent) {
        return result_t<void>::failure (sent.error_kind (),
                                        sent.error () ? sent.error ()->what ()
                                                      : "actor bound session dispatch failed");
    }
    return result_t<void>::success ();
}

std::optional<actor_gateway_runtime_t::admitted_bound_session_delivery_t>
actor_gateway_runtime_t::admit_bound_session_delivery (const actor_ref_t &actor_ref,
                                                       std::uint64_t binding_generation) const
{
    std::shared_ptr<detail::bound_session_sink_t> sink;
    const auto actor_id = std::string (actor_ref.actor_id ().value ());
    /* The resolution string exists only for tracing. Build it exclusively
     * while tracing can emit (spec 26 §4: off pays no allocation), and never
     * pay the concatenations under the lock on the silent hot path. */
    const bool trace_resolution =
      detail::message_flow_tracer_t (_state->dispatch).capture_enabled ();
    std::string resolution;
    std::optional<zlink::routing_id_t> traced_session_rid;
    std::optional<zlink::routing_id_t> admitted_session_rid;
    std::uint64_t binding_token = 0;
    _state->sync ([&] {
        const auto found_sink = _state->bound_session_sinks.find (actor_id);
        if (found_sink != _state->bound_session_sinks.end ())
            sink = found_sink->second;
        const auto actor = _state->actors_by_id.find (actor_id);
        if (actor != _state->actors_by_id.end () && actor->second.bound_session_route) {
            admitted_session_rid = actor->second.bound_session_route->session_rid;
            if (trace_resolution)
                traced_session_rid = admitted_session_rid;
        }
        if (sink && actor != _state->actors_by_id.end ()) {
            binding_token = actor->second.binding_token;
        }
        if (trace_resolution)
            resolution = "owner_admitted=true expected_binding_generation="
                         + std::to_string (binding_generation)
                         + " sink_present=" + (sink ? "true" : "false");
    });
    if (trace_bound_session_send_stage_enabled ()) {
        trace_bound_session_send_stage (
          actor_id, "session_node_binding_resolve", [&] { return resolution; },
          traced_session_rid ? &*traced_session_rid : nullptr);
    }
    if (!sink) {
        if (trace_resolution) {
            trace_detached_bound_session_send_failure (
              _state, actor_id, "session_node_binding_resolve " + resolution,
              message_flow_reason_t::target_closed,
              traced_session_rid ? &*traced_session_rid : nullptr, nullptr);
        }
        return std::nullopt;
    }
    return admitted_bound_session_delivery_t{[actor_gateway = *this, state = _state, actor_id,
                                              sink = std::move (sink),
                                              admitted_session_rid =
                                                std::move (admitted_session_rid),
                                              binding_token] (
                                               std::string packet_name, stream_codec_t codec,
                                               const zlink::message_t &payload) -> task_t<void> {
        std::optional<task_t<void>> submitted;
        const auto admitted = state->sync ([&] () -> result_t<void> {
            const auto current = state->actors_by_id.find (actor_id);
            if (current == state->actors_by_id.end () || !current->second.bound
                || current->second.binding_token != binding_token)
                return detail::boundary_failure<void> (detail::boundary_error_t::disconnected,
                                                       "actor session is disconnected");
            if (actor_gateway.trace_bound_session_send_stage_enabled ()) {
                actor_gateway.trace_bound_session_send_stage (
                  actor_id, "session_node_stream_write_submit", [] { return "begin"; },
                  admitted_session_rid ? &*admitted_session_rid : nullptr);
            }
            if (current->second.bound_session_stream_sink || !current->second.bound_session_route)
                submitted.emplace ((*sink) (std::move (packet_name), codec, payload, std::nullopt));
            return result_t<void>::success ();
        });
        if (!admitted)
            return task_t<void> (admitted);
        if (!submitted)
            submitted.emplace ((*sink) (std::move (packet_name), codec, payload, std::nullopt));
        std::function<void (const result_t<void> &)> observe;
        if (detail::message_flow_tracer_t (state->dispatch).capture_enabled ()) {
            observe = [actor_gateway, state, actor_id,
                       admitted_session_rid] (const result_t<void> &terminal) {
                const auto *session_rid = admitted_session_rid ? &*admitted_session_rid : nullptr;
                if (actor_gateway.trace_bound_session_send_stage_enabled ()) {
                    actor_gateway.trace_bound_session_send_stage (
                      actor_id, "session_node_stream_write_terminal",
                      [&] () -> std::string {
                          //  The error kind alone does not name a site: `unavailable` is returned from several
                          //  places in the STREAM host. Carry the message so a trace identifies which one.
                          if (terminal)
                              return "ok";
                          return "failed error_kind="
                                 + std::to_string (static_cast<int> (terminal.error_kind ()))
                                 + " error="
                                 + (terminal.error () ? terminal.error ()->what () : "none");
                      },
                      session_rid);
                }
                if (!terminal)
                    trace_detached_bound_session_send_failure (
                      state, actor_id, "session_node_stream_write_terminal failed",
                      message_flow_reason_t::target_closed, session_rid, nullptr);
            };
        }
        // The task owns the invoked callable until its admission terminal.
        return detail::project_task_terminal<void> (
          *submitted, [sink, observe = std::move (observe)] (const result_t<void> &terminal) {
              if (observe)
                  observe (terminal);
              return terminal;
          });
    }};
}

std::shared_ptr<bound_session_replacement_handler_t>
actor_gateway_runtime_t::register_bound_session_replacement_handler (
  const zlink::routing_id_t &session_rid, bound_session_replacement_handler_t handler)
{
    if (!handler)
        throw std::invalid_argument ("bound Session replacement handler is empty");
    auto registered = std::make_shared<bound_session_replacement_handler_t> (std::move (handler));
    _state->sync ([&] {
        _state->bound_session_replacement_handlers[session_rid.to_hex ()].push_back (registered);
    });
    return registered;
}

void actor_gateway_runtime_t::unregister_bound_session_replacement_handler (
  const zlink::routing_id_t &session_rid,
  const std::shared_ptr<bound_session_replacement_handler_t> &handler)
{
    _state->sync ([&] {
        const auto found = _state->bound_session_replacement_handlers.find (session_rid.to_hex ());
        if (found != _state->bound_session_replacement_handlers.end ()) {
            std::erase (found->second, handler);
            if (found->second.empty ())
                _state->bound_session_replacement_handlers.erase (found);
        }
    });
}

bool actor_gateway_runtime_t::dispatch_bound_session_replaced (
  const runtime::protocol::bound_session_replaced_t &replacement) const
{
    std::vector<std::shared_ptr<bound_session_replacement_handler_t>> handlers;
    const auto found_handlers = _state->sync ([&] {
        const auto session_rid =
          zlink::routing_id_t::from (replacement.retired_session.session_routing_id);
        const auto found = _state->bound_session_replacement_handlers.find (session_rid.to_hex ());
        if (found == _state->bound_session_replacement_handlers.end ())
            return std::vector<std::shared_ptr<bound_session_replacement_handler_t>>{};
        return found->second;
    });
    if (found_handlers.empty ())
        return false;
    handlers = found_handlers;
    for (const auto &handler : handlers) {
        if ((*handler) (replacement))
            return true;
    }
    return false;
}

void actor_gateway_runtime_t::on_join_spot (
  actor_gateway_state_t::join_spot_dispatcher_t dispatcher)
{
    _state->sync ([this, dispatcher = std::move (dispatcher)] () mutable {
        _state->join_spot_dispatcher = std::move (dispatcher);
    });
}

void actor_gateway_runtime_t::on_create (actor_gateway_state_t::create_dispatcher_t dispatcher)
{
    _state->sync ([this, dispatcher = std::move (dispatcher)] () mutable {
        _state->create_dispatcher = std::move (dispatcher);
    });
}

void actor_gateway_runtime_t::on_join_entry_spot (
  actor_gateway_state_t::join_entry_spot_dispatcher_t dispatcher)
{
    _state->sync ([this, dispatcher = std::move (dispatcher)] () mutable {
        _state->join_entry_spot_dispatcher = std::move (dispatcher);
    });
}

void actor_gateway_runtime_t::on_relay (actor_gateway_state_t::relay_dispatcher_t dispatcher)
{
    _state->sync ([this, dispatcher = std::move (dispatcher)] () mutable {
        _state->relay_dispatcher = std::move (dispatcher);
    });
}

void actor_gateway_runtime_t::offload_session_relay (bool enabled)
{
    _state->sync ([this, enabled] { _state->offload_session_relay = enabled; });
}

void actor_gateway_runtime_t::on_disconnect (
  actor_gateway_state_t::disconnect_dispatcher_t dispatcher)
{
    _state->sync ([this, dispatcher = std::move (dispatcher)] () mutable {
        _state->disconnect_dispatcher = std::move (dispatcher);
    });
}

void actor_gateway_runtime_t::on_bound_session (
  actor_gateway_state_t::bound_session_registrar_t registrar)
{
    _state->sync ([this, registrar = std::move (registrar)] () mutable {
        _state->bound_session_registrar = std::move (registrar);
    });
}

void actor_gateway_runtime_t::on_bound_session_close (
  actor_gateway_state_t::bound_session_closer_t close)
{
    _state->sync ([this, close = std::move (close)] () mutable {
        _state->bound_session_closer = std::move (close);
    });
}

void actor_gateway_runtime_t::on_bound_session_send (
  actor_gateway_state_t::bound_session_sender_t sender)
{
    _state->sync ([this, sender = std::move (sender)] () mutable {
        _state->bound_session_sender = std::move (sender);
    });
}

std::shared_ptr<detail::bound_session_delivery_fence_t>
actor_gateway_runtime_t::begin_join_completion_delivery_fence (const actor_ref_t &actor_ref)
{
    auto fence = std::make_shared<detail::bound_session_delivery_fence_t> (_state);
    _state->sync ([&] {
        _state->join_completion_delivery_fences.insert_or_assign (
          join_completion_delivery_key (actor_ref), fence);
    });
    return fence;
}

void actor_gateway_runtime_t::settle_join_completion_delivery_fence (
  const actor_ref_t &actor_ref,
  const std::shared_ptr<detail::bound_session_delivery_fence_t> &fence,
  result_t<void> callback_result,
  std::function<void (result_t<void>)> settled)
{
    _state->sync ([&] {
        const auto key = join_completion_delivery_key (actor_ref);
        const auto found = _state->join_completion_delivery_fences.find (key);
        if (found != _state->join_completion_delivery_fences.end ()
            && found->second.lock () == fence) {
            _state->join_completion_delivery_fences.erase (found);
        }
    });
    fence->seal (std::move (callback_result), std::move (settled));
}

void actor_gateway_runtime_t::on_membership (actor_gateway_state_t::membership_query_t query)
{
    _state->sync ([this, query = std::move (query)] () mutable {
        _state->membership_query = std::move (query);
    });
}

void actor_gateway_runtime_t::on_join_barrier (
  actor_gateway_state_t::join_barrier_reserver_t reserver)
{
    _state->sync ([this, reserver = std::move (reserver)] () mutable {
        _state->join_barrier_reserver = std::move (reserver);
    });
}

void actor_gateway_runtime_t::bind_serializers (serializer_registry_t &serializers)
{
    _state->sync ([this, &serializers] { _state->serializers = &serializers; });
}

bool actor_gateway_runtime_t::trace_bound_session_send_stage_enabled () const
{
    return message_flow_tracer_t (_state->dispatch).enabled (message_flow_log_mode_t::detailed);
}

void actor_gateway_runtime_t::set_dispatch (dispatch_options_t options)
{
    _state->sync (
      [this, options = std::move (options)] () mutable { _state->dispatch = std::move (options); });
}

} // namespace zlink::framework::detail
