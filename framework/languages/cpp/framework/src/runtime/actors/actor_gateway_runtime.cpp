/* SPDX-License-Identifier: Elastic-2.0 */

#include "actor_gateway_routes_internal.hpp"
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
#include "runtime/messaging/application_failure.hpp"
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

using namespace actor_gateway_detail;

namespace
{

result_t<void> drain_bound_session_sends (
  const std::shared_ptr<detail::actor_gateway_state_t> &state,
  const detail::actor_gateway_state_t::bound_session_send_queue_key_t &queue_key)
{
    using pending_t = detail::actor_gateway_state_t::pending_bound_session_send_t;
    using mode_t = pending_t::dispatch_mode_t;
    using work_t = pending_t::dispatch_t;
    using selection_t = std::pair<std::shared_ptr<pending_t>, std::shared_ptr<work_t>>;
    // Own the drain through inline completions, including callbacks that submit
    // to this FIFO. A retiring binding can remove the queue while work runs.
    const char turn{};
    bool owns_queue = false;
    auto admission = result_t<void>::success ();
    const auto release = [&] (auto found) {
        found->second.drainer = nullptr;
        if (found->second.entries.empty ())
            state->pending_bound_session_sends.erase (found);
    };
    try {
        for (;;) {
            const bool first = !owns_queue;
            auto [pending, work] = state->sync ([&] () -> selection_t {
                const auto found = state->pending_bound_session_sends.find (queue_key);
                if (found == state->pending_bound_session_sends.end ())
                    return {};
                auto &queue = found->second;
                if (queue.drainer != (first ? nullptr : &turn))
                    return {};
                if (queue.suspended_by == 0) {
                    for (const auto &entry : queue.entries) {
                        if (!entry->dispatch) {
                            // A sink invocation must return before the next invocation
                            // starts.
                            if (entry->mode != mode_t::pipelined || !entry->running)
                                break;
                            continue;
                        }
                        if (entry->mode != mode_t::pipelined && entry != queue.entries.front ())
                            break;
                        auto work = std::make_shared<work_t> ();
                        work->swap (entry->dispatch);
                        queue.drainer = &turn;
                        owns_queue = true;
                        return {entry, std::move (work)};
                    }
                }
                release (found);
                return {};
            });
            if (!pending)
                return admission;

            auto complete = [state, queue_key, pending] (result_t<void> terminal) {
                const bool resume = state->sync ([&] {
                    const auto found = state->pending_bound_session_sends.find (queue_key);
                    if (found == state->pending_bound_session_sends.end ())
                        return false;
                    auto &queue = found->second;
                    const bool removed = std::erase (queue.entries, pending) != 0;
                    if (queue.drainer)
                        return false;
                    if (queue.entries.empty ()) {
                        state->pending_bound_session_sends.erase (found);
                        return false;
                    }
                    return removed;
                });
                if (pending->completion)
                    pending->completion (std::move (terminal));
                if (resume)
                    (void) drain_bound_session_sends (state, queue_key);
            };
            auto invoke = [state, pending, work, complete] () mutable {
                try {
                    // The observer retains the work until its coroutine settles.
                    auto running = std::make_shared<task_t<result_t<void>>> ((*work) (state));
                    state->sync ([&] { pending->running = running; });
                    detail::observe_task_terminal (
                      *running,
                      [running, work, complete] (const result_t<result_t<void>> &terminal) {
                          complete (terminal ? terminal.value ()
                                             : detail::result_access_t::failure<void> (
                                                 terminal.exception ()));
                      });
                }
                catch (...) {
                    complete (detail::current_exception_result<void> ());
                }
            };
            if (pending->mode != mode_t::blocking) {
                invoke ();
            } else if (!detail::submit_blocking_call (std::move (invoke))) {
                auto terminal =
                  result_t<void>::failure (framework_error_kind_t::shutting_down,
                                           "bound Session egress executor is stopping");
                if (first)
                    admission = terminal;
                complete (std::move (terminal));
            }
        }
    }
    catch (...) {
        if (owns_queue) {
            state->sync ([&] {
                const auto found = state->pending_bound_session_sends.find (queue_key);
                if (found != state->pending_bound_session_sends.end ()
                    && found->second.drainer == &turn)
                    release (found);
            });
        }
        throw;
    }
}

result_t<void> enqueue_bound_session_send (
  const std::shared_ptr<detail::actor_gateway_state_t> &state,
  const detail::actor_gateway_state_t::bound_session_send_queue_key_t &queue_key,
  const std::string &actor_id,
  detail::actor_gateway_state_t::pending_bound_session_send_t pending,
  std::optional<std::uint64_t> stream_binding_token,
  const std::shared_ptr<detail::bound_session_sink_t> &expected_sink = {},
  const detail::actor_bound_session_route_t *expected_route = nullptr)
{
    const auto admission = state->sync ([&] () -> result_t<void> {
        if (state->bound_session_sends_stopped)
            return result_t<void>::failure (framework_error_kind_t::shutting_down,
                                            "bound Session egress is stopping");
        if (const auto existing = state->pending_bound_session_sends.find (queue_key);
            existing != state->pending_bound_session_sends.end () && existing->second.ended)
            return detail::boundary_failure<void> (detail::boundary_error_t::disconnected,
                                                   "bound Session already ended");
        if (stream_binding_token || expected_sink || expected_route) {
            const auto current = state->actors_by_id.find (actor_id);
            const auto current_sink = state->bound_session_sinks.find (actor_id);
            if (current != state->actors_by_id.end ()) {
                if (auto owner = current->second.binding_context.lock ();
                    owner && owner->transport_closed)
                    return detail::boundary_failure<void> (detail::boundary_error_t::disconnected,
                                                           "bound Session transport is closed");
            }
            if (current == state->actors_by_id.end () || !current->second.bound
                || current->second.disconnected
                || (expected_route
                    && (!current->second.bound_session_route
                        || !current->second.bound_session_route->is_same_session_binding (
                          *expected_route)))
                || (stream_binding_token && current->second.binding_token != *stream_binding_token)
                || (expected_sink
                    && (current_sink == state->bound_session_sinks.end ()
                        || current_sink->second != expected_sink)))
                return detail::boundary_failure<void> (detail::boundary_error_t::disconnected,
                                                       "actor session is disconnected");
        }
        state->pending_bound_session_sends[queue_key].entries.push_back (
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
    return drain_bound_session_sends (state, queue_key);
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
            record.binding_token,
            true};
}

} // namespace

result_t<void> detail::actor_gateway_state_t::drain_bound_session_sends (
  const std::shared_ptr<actor_gateway_state_t> &state,
  const bound_session_send_queue_key_t &queue_key)
{
    return ::zlink::framework::drain_bound_session_sends (state, queue_key);
}

detail::actor_gateway_state_t::bound_session_send_queue_key_t
detail::actor_gateway_state_t::bound_session_send_queue_key (const std::string &actor_id,
                                                             const actor_record_t &record)
{
    return ::zlink::framework::bound_session_send_queue_key (actor_id, record);
}

namespace
{

enum class bound_session_push_path_t
{
    reliable_only,
    unreliable,
    route_not_ready
};

bound_session_push_path_t bound_session_push_path (const detail::actor_record_t &record,
                                                   const detail::bound_session_sink_t *sink)
{
    using path_t = bound_session_push_path_t;
    if (record.bound_session_stream_sink)
        return path_t::unreliable;
    if (sink && !sink->is_native ())
        return path_t::reliable_only;
    const auto &route = record.bound_session_route;
    if (route && (!route->session_rid || route->binding_generation == 0))
        return path_t::route_not_ready;
    return sink || route ? path_t::unreliable : path_t::reliable_only;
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
            const auto failure = std::current_exception ();
            detail::dispatch_error_reporter_t (state->dispatch).report_lazy ([&] {
                return message_dispatch_error_event_t{
                  .surface = dispatch_error_surface_t::spot_actor,
                  .message_kind = dispatch_message_kind_t::actor_send,
                  .reason = detail::dispatch_reason_from_error (&error),
                  .action = dispatch_error_action_t::drop,
                  .packet_name = packet_name,
                  .actor_id = actor_id,
                  .exception = failure};
            });
            completion->complete (detail::result_access_t::failure<void> (
              runtime::messaging::handler_failure (failure)));
        }
        catch (const std::exception &) {
            const framework_exception_t failure =
              runtime::messaging::application_failure_from_current_exception ();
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
            completion->complete (detail::result_access_t::failure<void> (failure));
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
            completion->complete (detail::result_access_t::failure<void> (
              runtime::messaging::application_failure_from_current_exception ()));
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

} // namespace

namespace actor_gateway_detail
{
std::string join_completion_delivery_key (const actor_ref_t &actor_ref)
{
    return std::string (detail::actor_ref_access_t::actor_type (actor_ref)) + ":"
           + std::string (actor_ref.actor_id ().value ()) + ":"
           + std::to_string (actor_ref.object_generation ());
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
        auto event = message_flow_event_t{message_flow_outcome_t::dropped,
                                          dispatch_error_surface_t::stream_session,
                                          dispatch_message_kind_t::send};
        event.actor_id = actor_id;
        event.error_action = dispatch_error_action_t::drop;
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

std::shared_ptr<task_completion_source_t<void>>
actor_disconnect_terminal (const std::shared_ptr<task_completion_source_t<void>> &current)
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

void require_valid_raw_message (const zlink::message_t &message)
{
    if (!message.valid ())
        throw std::invalid_argument ("raw Message must be valid");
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

void observe_bound_session_write (const std::shared_ptr<detail::actor_gateway_state_t> &state,
                                  std::string actor_id,
                                  task_t<void> task,
                                  std::shared_ptr<detail::bound_session_delivery_fence_t> fence)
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
  std::optional<runtime::stateful::stream_binding_t> binding,
  std::function<task_t<void> (runtime::stateful::stream_binding_t)> cleanup)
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

} // namespace actor_gateway_detail

namespace detail
{

std::function<bool ()>
actor_gateway_runtime_t::reserve_relocation_reply (const std::string &actor_id,
                                                   std::uint64_t object_generation,
                                                   const zlink::routing_id_t &session_rid,
                                                   std::uint64_t binding_generation,
                                                   std::function<void ()> on_admission) const
{
    return reserve_bound_session_reply (actor_id, object_generation, session_rid,
                                        binding_generation, std::move (on_admission));
}

std::function<bool ()>
actor_gateway_runtime_t::reserve_bound_session_reply (const std::string &actor_id,
                                                      std::uint64_t object_generation,
                                                      const zlink::routing_id_t &session_rid,
                                                      std::uint64_t binding_generation,
                                                      std::function<void ()> on_admission) const
{
    using key_t = actor_gateway_state_t::bound_session_send_queue_key_t;
    const auto key = _state->sync ([&] () -> std::optional<key_t> {
        const auto found = _state->actors_by_id.find (actor_id);
        if (found == _state->actors_by_id.end () || !found->second.bound
            || found->second.ref.object_generation () != object_generation)
            return std::nullopt;
        auto current = bound_session_send_queue_key (actor_id, found->second);
        if (current.binding_generation != binding_generation
            || current.session_rid != session_rid.to_hex ())
            return std::nullopt;
        return current;
    });
    if (!key)
        return {};

    // The terminal registration owns this barrier until first submission or
    // retirement.
    struct reservation_t
    {
        std::atomic_bool admitted{false};
        std::function<void ()> notify;

        void admit ()
        {
            if (!admitted.exchange (true, std::memory_order_acq_rel) && notify)
                notify ();
        }

        task_completion_source_t<result_t<void>> released;
        ~reservation_t ()
        {
            released.complete (result_t<result_t<void>>::success (result_t<void>::success ()));
        }
    };
    auto reservation = std::make_shared<reservation_t> ();
    reservation->notify = std::move (on_admission);
    const auto accepted = enqueue_bound_session_send (
      _state, *key, actor_id,
      {[weak = std::weak_ptr (reservation)] (auto) -> task_t<result_t<void>> {
           auto owner = weak.lock ();
           if (!owner)
               return task_t<result_t<void>> (
                 result_t<result_t<void>>::success (result_t<void>::success ()));
           auto task = owner->released.task ();
           owner->admit ();
           return task;
       },
       [weak = std::weak_ptr (reservation)] (result_t<void> result) {
           // A retired queue no longer has a predecessor to wait for.
           if (!result) {
               if (auto owner = weak.lock ())
                   owner->admit ();
           }
       },
       actor_gateway_state_t::pending_bound_session_send_t::dispatch_mode_t::barrier,
       {}},
      key->binding_token);
    if (!accepted)
        return {};
    return [reservation] { return reservation->admitted.load (std::memory_order_acquire); };
}

bool actor_gateway_runtime_t::enqueue_bound_session_reply (
  const std::string &actor_id,
  const std::vector<std::uint8_t> &session_owner_rid,
  const zlink::routing_id_t &session_rid,
  std::uint64_t binding_generation,
  std::uint64_t binding_token,
  std::function<task_t<result_t<void>> (std::vector<std::uint8_t>)> send_reply,
  std::function<void (result_t<void>)> on_complete) const
{
    using key_t = actor_gateway_state_t::bound_session_send_queue_key_t;
    if (session_owner_rid.empty ()) {
        if (on_complete)
            on_complete (result_t<void>::failure (framework_error_kind_t::unavailable,
                                                  "bound Session reply owner route is missing"));
        return false;
    }
    const key_t key{actor_id,
                    zlink::routing_id_t::from (session_owner_rid).to_hex (),
                    std::optional<std::string> (session_rid.to_hex ()),
                    binding_generation,
                    binding_token,
                    false};
    // Session-Actor binding §5: reply targets the Session owner confirmed at
    // Request admission even if the Actor later rebound, disconnected, or was
    // destroyed during handler execution.
    const auto admitted = enqueue_bound_session_send (
      _state, key, actor_id,
      {[send_reply = std::move (send_reply),
        session_owner_rid] (auto) mutable -> task_t<result_t<void>> {
           try {
               co_return co_await send_reply (std::move (session_owner_rid));
           }
           catch (const framework_exception_t &) {
               co_return detail::current_exception_result<void> ();
           }
           catch (const std::exception &error) {
               co_return detail::result_access_t::failure<void> (detail::with_cause (
                 framework_exception_t (framework_error_kind_t::internal_failure, error.what ())));
           }
       },
       std::move (on_complete),
       actor_gateway_state_t::pending_bound_session_send_t::dispatch_mode_t::blocking,
       {},
       /*preserve_on_binding_change=*/true},
      std::nullopt, {}, nullptr);
    return static_cast<bool> (admitted);
}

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

stream_header_t actor_relay_header (stream_message_kind_t kind,
                                    std::string packet_name,
                                    std::string_view content_type)
{
    stream_header_t header (kind, stream_codec_from_content_type (content_type),
                            stream_header_flags_t::none, std::nullopt, std::move (packet_name));
    stream_runtime_t::propagate_flow (header);
    return header;
}

} // namespace

runtime::messaging::message_parts_t
encode_actor_packet (const runtime::messaging::envelope_header_t &header, zlink::message_t body)
{
    using runtime::messaging::message_kind_t;
    stream_header_view_t wire{
      {header.kind == message_kind_t::command ? stream_message_kind_t::send
                                              : stream_message_kind_t::request,
       stream_codec_from_content_type (header.content_type), stream_header_flags_t::none,
       header.kind == message_kind_t::command ? std::nullopt
                                              : std::make_optional (actor_wire_request_sequence),
       header.message_name,
       header.correlation_id.empty ()
         ? std::nullopt
         : std::make_optional (std::string_view (header.correlation_id)),
       std::nullopt, std::nullopt, std::nullopt},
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
    header.kind =
      wire.kind == stream_message_kind_t::send ? message_kind_t::command : message_kind_t::request;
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
    catch (const framework_exception_t &) {
        return detail::result_access_t::failure<std::optional<zlink::message_t>> (
          std::current_exception ());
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
        const auto codec =
          detail::stream_codec_from_content_type (payload.content_type (*_state->serializers));
        std::string packet_name = "actor.push";
        auto raw_payload = detail::message_to_raw (payload, *_state->serializers, packet_name);
        return send_erased (std::move (packet_name), codec, raw_payload);
    }
    catch (const framework_exception_t &) {
        return bound_session_send_call_t (
          send_call_t (detail::result_access_t::failure<void> (std::current_exception ())));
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
    catch (const framework_exception_t &) {
        return bound_session_send_call_t (
          send_call_t (detail::result_access_t::failure<void> (std::current_exception ())));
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
    catch (const framework_exception_t &) {
        return bound_session_send_call_t (
          send_call_t (detail::result_access_t::failure<void> (std::current_exception ())));
    }
}

namespace
{
result_t<void>
missing_bound_session (const detail::actor_gateway_state_t::bound_session_cleanup_query_t &query,
                       const actor_ref_t &actor)
{
    // The Spot lane owns cleanup state. Read it after leaving the gateway lane.
    if (query) {
        if (auto failure = query (actor))
            return std::move (*failure);
    }
    return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                    "Actor has no current session binding");
}
} // namespace

task_t<void> bound_session_t::disconnect ()
{
    if (!_state || !_actor_ref) {
        return task_t<void> (result_t<void>::failure (framework_error_kind_t::not_configured,
                                                      "bound session does not reference an actor"));
    }
    std::optional<detail::actor_bound_session_route_t> route;
    detail::actor_gateway_state_t::bound_session_closer_t close;
    detail::actor_gateway_state_t::bound_session_cleanup_query_t cleanup_query;
    detail::actor_gateway_state_t::bound_session_send_queue_key_t queue_key;
    _state->sync ([&] {
        const auto found =
          _state->actors_by_id.find (std::string (_actor_ref->actor_id ().value ()));
        if (found == _state->actors_by_id.end () || !found->second.bound) {
            cleanup_query = _state->bound_session_cleanup_query;
        } else if (found->second.ref.object_generation () == _actor_ref->object_generation ()) {
            route = found->second.bound_session_route;
            queue_key = bound_session_send_queue_key (
              std::string (_actor_ref->actor_id ().value ()), found->second);
        }
        close = _state->bound_session_closer;
    });
    if (!route || !route->session_rid)
        return task_t<void> (missing_bound_session (cleanup_query, *_actor_ref));
    if (!close)
        return task_t<void> (result_t<void>::failure (framework_error_kind_t::unavailable,
                                                      "Session close transport is unavailable"));
    return close (*_actor_ref, std::move (*route),
                  [state = _state, queue_key] (std::function<task_t<bool> ()> submit,
                                               std::function<void (result_t<void>)> complete) {
                      const auto accepted = enqueue_bound_session_send (
                        state, queue_key, queue_key.actor_id,
                        {[submit = std::move (submit)] (auto) mutable -> task_t<result_t<void>> {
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

void detail::actor_gateway_state_t::settle_bound_session_replacement (
  const std::shared_ptr<actor_gateway_state_t> &state,
  session_actor_binding_context_t &context,
  const std::string &actor_id,
  const std::string &session_id,
  std::uint64_t binding_token,
  bool committed)
{
    bound_session_send_queues_t cancelled;
    std::vector<bound_session_send_queue_key_t> resumed;
    state->sync ([&] {
        auto &bindings = state->provisional_session_bindings;
        const auto attempt = bindings.find (binding_token);
        if (attempt == bindings.end ())
            return;
        auto &binding = attempt->second;
        const bool context_live =
          context.settle_binding_on_lane (*state, actor_id, binding_token, binding, committed);
        const auto predecessor = [&] (const provisional_session_binding_t &entry) {
            return entry.previous && entry.previous->record
                     ? bindings.find (entry.previous->record->binding_token)
                     : bindings.end ();
        };
        const auto previous = predecessor (binding);
        const auto next = bindings.find (binding.successor);
        bool restored = false;
        std::uint64_t transfer_to = 0;
        std::vector<std::uint64_t> superseded;
        if (committed) {
            // Committing this binding also makes every older provisional fallback obsolete.
            auto child = binding_token;
            for (auto parent = previous;
                 parent != bindings.end () && parent->second.successor == child;
                 parent = predecessor (parent->second)) {
                child = parent->first;
                superseded.push_back (child);
            }
        } else if (next != bindings.end ()) {
            // The successor can still roll back. Pass it both the snapshot and its FIFO.
            next->second.previous = std::move (binding.previous);
            transfer_to = next->first;
        } else if (context_live && binding.previous) {
            restored = restore_session_stream_on_lane (state, actor_id, session_id, binding_token,
                                                       std::move (*binding.previous));
        }
        if (previous != bindings.end () && previous->second.successor == binding_token)
            previous->second.successor = transfer_to;
        bindings.erase (attempt);

        auto &pending = state->pending_bound_session_sends;
        const auto extract_cancellable = [&] (auto queue) {
            auto &entries = queue->second.entries;
            auto &cancelled_entries = cancelled[queue->first].entries;
            std::deque<std::shared_ptr<actor_gateway_state_t::pending_bound_session_send_t>> kept;
            for (auto &entry : entries) {
                if (entry->preserve_on_binding_change)
                    kept.push_back (std::move (entry));
                else
                    cancelled_entries.push_back (std::move (entry));
            }
            if (cancelled_entries.empty ())
                cancelled.erase (queue->first);
            if (kept.empty ()) {
                pending.erase (queue);
            } else {
                entries = std::move (kept);
                queue->second.suspended_by = 0;
                resumed.push_back (queue->first);
            }
        };
        auto it = pending.lower_bound ({actor_id, {}, {}});
        while (it != pending.end () && it->first.actor_id == actor_id) {
            auto queue = it++;
            auto &owner = queue->second.suspended_by;
            if (!committed && queue->first.binding_token == binding_token) {
                extract_cancellable (queue);
            } else if (owner == binding_token) {
                if (transfer_to != 0) {
                    owner = transfer_to;
                } else if (restored) {
                    resumed.push_back (queue->first);
                    owner = 0;
                } else {
                    extract_cancellable (queue);
                }
            } else if (std::find (superseded.begin (), superseded.end (), owner)
                       != superseded.end ()) {
                extract_cancellable (queue);
            }
        }
    });
    finish_bound_session_sends (cancelled);
    for (const auto &key : resumed)
        (void) drain_bound_session_sends (state, key);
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
    std::shared_ptr<runtime::stateful::stream_session_registry_t> session_registry;
    std::optional<std::uint64_t> stream_binding_token;
    bool local_submission = false;
    bool supports_unreliable = false;
    std::shared_ptr<detail::bound_session_delivery_fence_t> completion_fence;
    detail::actor_gateway_state_t::bound_session_sender_t remote_sender;
    std::optional<detail::actor_bound_session_route_t> remote_route;
    stream_header_t header;
    auto actor_id = std::string (_actor_ref->actor_id ().value ());
    detail::actor_gateway_state_t::bound_session_send_queue_key_t queue_key;
    std::optional<detail::actor_gateway_state_t::bound_session_cleanup_query_t> cleanup_query;
    const auto admission = _state->sync ([&] () -> std::optional<result_t<void>> {
        const auto found = _state->actors_by_id.find (actor_id);
        if (const auto fence = _state->join_completion_delivery_fences.find (
              join_completion_delivery_key (*_actor_ref));
            fence != _state->join_completion_delivery_fences.end ()) {
            completion_fence = fence->second.lock ();
        }
        remote_sender = _state->bound_session_sender;
        // The gateway lane removes the current binding when it marks the Actor
        // disconnected. The retained disconnect terminal is for callbacks (§12).
        if (found == _state->actors_by_id.end () || !found->second.bound) {
            cleanup_query = _state->bound_session_cleanup_query;
            return std::nullopt;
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
            const auto found_sink = _state->bound_session_sinks.find (actor_id);
            if (found_sink != _state->bound_session_sinks.end ())
                sink = found_sink->second;
            if (!sink && remote_sender)
                remote_route = found->second.bound_session_route;
            const auto path = bound_session_push_path (found->second, sink.get ());
            if (path == bound_session_push_path_t::route_not_ready) {
                return result_t<void>::failure (framework_error_kind_t::unavailable,
                                                "actor bound Session route is not ready");
            }
            local_submission =
              found->second.bound_session_stream_sink || !found->second.bound_session_route;
            queue_key = bound_session_send_queue_key (actor_id, found->second);
            supports_unreliable = path == bound_session_push_path_t::unreliable;
            if (found->second.bound_session_stream_sink) {
                stream_binding_token = found->second.binding_token;
                if (found->second.bound_session_route)
                    session_registry = found->second.bound_session_route->session_registry.lock ();
            }
        }
        return std::nullopt;
    });
    if (cleanup_query)
        return bound_session_send_call_t (
          send_call_t (missing_bound_session (*cleanup_query, *_actor_ref)));
    if (admission)
        return bound_session_send_call_t (send_call_t (std::move (*admission)));
    if (queue_key.actor_id.empty ()) {
        queue_key = {actor_id, {}, std::nullopt, _expected_binding_generation, 0, true};
    }
    return bound_session_send_call_t (send_call_t (
      std::move (packet_name),
      [state = _state, queue_key = std::move (queue_key), actor_id = std::move (actor_id),
       sink = std::move (sink), session_registry = std::move (session_registry),
       remote_sender = std::move (remote_sender), remote_route = std::move (remote_route),
       actor_ref = *_actor_ref, expected_binding_generation = _expected_binding_generation,
       header = std::move (header), payload, codec, stream_binding_token, local_submission,
       supports_unreliable, completion_fence = std::move (completion_fence)] (
        const std::string &name, const send_call_t::metadata_map_t &,
        std::optional<std::uint8_t> channel) mutable -> task_t<void> {
          if ((!sink && !remote_sender) || (channel && !supports_unreliable)) {
              // Session–Actor binding §5 refuses a missing unreliable route at submit.
              return task_t<void> (result_t<void>::failure (
                channel ? framework_error_kind_t::invalid_operation
                        : framework_error_kind_t::not_configured,
                channel ? "actor bound Session has no unreliable push route"
                        : "actor bound session has no send sink"));
          }
          if (!sink
              && (!remote_route
                  || (expected_binding_generation != 0
                      && expected_binding_generation != remote_route->binding_generation))) {
              return task_t<void> (result_t<void>::failure (framework_error_kind_t::unavailable,
                                                            "actor bound Session route is stale"));
          }
          if (completion_fence && !completion_fence->try_add ())
              completion_fence.reset ();
          std::function<void (result_t<void>)> complete;
          if (completion_fence)
              complete = [completion_fence] (result_t<void> terminal) {
                  completion_fence->complete (std::move (terminal));
              };
          const bool native_session = static_cast<bool> (session_registry);
          const detail::message_flow_tracer_t tracer (state->dispatch);
          if (native_session ? tracer.enabled (message_flow_log_mode_t::detailed)
                             : tracer.capture_enabled ()) {
              complete = [weak_state = std::weak_ptr (state), actor_id,
                          session_rid = queue_key.session_rid, native_session, channel,
                          after = std::move (complete)] (result_t<void> terminal) {
                  const auto state = weak_state.lock ();
                  if (state && (terminal || !native_session || channel)
                      && detail::message_flow_tracer_t (state->dispatch)
                           .enabled (message_flow_log_mode_t::detailed)) {
                      detail::trace_detached_bound_session_send_stage (
                        state, actor_id, "detached_delivery_complete",
                        [&] { return terminal ? "ok" : "failed"; }, nullptr,
                        session_rid ? &*session_rid : nullptr);
                  }
                  if (state && !terminal && !native_session && !channel)
                      trace_detached_bound_session_send_failure (
                        state, actor_id, "delivery_failed", message_flow_reason_t::target_closed,
                        nullptr, session_rid ? &*session_rid : nullptr);
                  if (after)
                      after (std::move (terminal));
              };
          }
          std::function<void (const std::shared_ptr<detail::actor_gateway_state_t> &)>
            before_dispatch;
          if (detail::message_flow_tracer_t (state->dispatch)
                .enabled (message_flow_log_mode_t::detailed)) {
              before_dispatch = [actor_id,
                                 session_rid = queue_key.session_rid] (const auto &state) {
                  if (detail::message_flow_tracer_t (state->dispatch)
                        .enabled (message_flow_log_mode_t::detailed)) {
                      detail::trace_detached_bound_session_send_stage (
                        state, actor_id, "send_bound_session_enter", [] { return "entered"; },
                        nullptr, session_rid ? &*session_rid : nullptr);
                  }
              };
          }
          auto completion = std::make_shared<task_completion_source_t<void>> ();
          auto admitted = completion->task ();
          complete = [completion = std::move (completion),
                      after = std::move (complete)] (result_t<void> terminal) {
              completion->complete (terminal);
              if (after)
                  after (std::move (terminal));
          };
          using mode_t =
            detail::actor_gateway_state_t::pending_bound_session_send_t::dispatch_mode_t;
          const auto legacy_sink = native_session ? nullptr : sink;
          // Only reliable sends share the reply barrier. Each unreliable channel
          // retains its own submission order within the same binding.
          queue_key.channel = channel;
          const auto submitted = enqueue_bound_session_send (
            state, queue_key, queue_key.actor_id,
            {[before_dispatch = std::move (before_dispatch), sink = std::move (sink),
              remote_sender = std::move (remote_sender), actor_ref = std::move (actor_ref),
              session_registry = std::move (session_registry), actor_id = std::move (actor_id),
              binding_generation = expected_binding_generation != 0 ? expected_binding_generation
                                                                    : queue_key.binding_generation,
              remote_route, header = std::move (header), payload = std::move (payload), codec, name,
              channel] (auto gateway_state) mutable -> task_t<result_t<void>> {
                 if (before_dispatch)
                     before_dispatch (gateway_state);
                 try {
                     if (session_registry) {
                         co_return co_await session_registry->submit_outbound (
                           actor_id, actor_ref.object_generation (), binding_generation,
                           gateway_state->dispatch,
                           [&] (const runtime::stateful::stream_binding_t &binding, auto *reason) {
                               return detail::actor_gateway_runtime_t (gateway_state)
                                 .submit_session_owner_push (binding, std::move (name), codec,
                                                             payload, channel, reason);
                           },
                           {}, !channel, !channel);
                     }
                     if (sink) {
                         co_await (*sink) (name, codec, payload, channel, nullptr);
                         co_return result_t<void>::success ();
                     }
                     co_return co_await remote_sender (actor_ref, *remote_route, header, payload,
                                                       channel);
                 }
                 catch (const framework_exception_t &) {
                     co_return detail::current_exception_result<void> ();
                 }
                 catch (const std::exception &error) {
                     co_return detail::result_access_t::failure<void> (
                       detail::with_cause (framework_exception_t (
                         framework_error_kind_t::internal_failure, error.what ())));
                 }
             },
             std::move (complete), local_submission ? mode_t::pipelined : mode_t::blocking},
            stream_binding_token, legacy_sink, remote_route ? &*remote_route : nullptr);
          if (submitted
              && detail::message_flow_tracer_t (state->dispatch)
                   .enabled (message_flow_log_mode_t::detailed)) {
              detail::trace_detached_bound_session_send_stage (
                state, queue_key.actor_id, "fifo_accepted", [] { return "accepted"; }, nullptr,
                queue_key.session_rid ? &*queue_key.session_rid : nullptr);
          }
          if (!submitted)
              return task_t<void> (submitted);
          return admitted;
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
                                   std::string content_type,
                                   std::chrono::steady_clock::time_point deadline)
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
    auto joined =
      co_await dispatcher (*actor_ref, spot_id, request_frame, std::move (content_type), deadline);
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
          detail::failure_kind (reserved),
          reserved.error () ? reserved.error ()->what () : "Actor join barrier failed");
    actor = std::move (reserved.value ().first);
    reserver = std::move (reserved.value ().second);
    return reserver (*actor);
}

actor_join_call_t actor_context_t::join_entry_spot_payload (const zlink::message_t &request,
                                                            std::string content_type)
{
    auto context = std::shared_ptr<actor_context_t> (
      new actor_context_t (_state, *_actor_ref, _source_binding_generation, _mesh_name));
    context->_actor_ref = _actor_ref;
    // The deferred join completes when the entry Spot join operation does; the
    // barrier turn continues from that completion instead of waiting for it.
    return actor_join_call_t (
      actor_join_call_t::activation_fn_t{
        [context, request, content_type = std::move (content_type)] (
          std::chrono::steady_clock::time_point deadline) mutable -> task_t<void> {
            auto completed = std::make_shared<task_completion_source_t<void>> ();
            auto result = completed->task ();
            auto joining =
              join_entry_spot_erased (context, request, std::move (content_type), deadline, true);
            detail::observe_task_completion (
              joining, [completed] (const result_t<detail::actor_join_reply_t> &joined) mutable {
                  if (!joined) {
                      completed->complete (
                        detail::propagate_failure<void> (joined, "actor join entry spot failed"));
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
                                         std::string content_type,
                                         std::chrono::steady_clock::time_point deadline,
                                         bool completion_requested)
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
    });
    auto joined = co_await dispatcher (*context->_actor_ref, request, std::move (content_type),
                                       deadline, completion_requested);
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

static void
trace_elapsed_session_relay (const std::shared_ptr<detail::actor_gateway_state_t> &state,
                             const actor_ref_t &actor,
                             const detail::stream_header_t &header)
{
    detail::message_flow_tracer_t (state->dispatch).trace (message_flow_outcome_t::dropped, [&] {
        auto event =
          message_flow_event_t{.outcome = message_flow_outcome_t::dropped,
                               .surface = dispatch_error_surface_t::stream_session,
                               .message_kind = header.kind () == stream_message_kind_t::request
                                                 ? dispatch_message_kind_t::request
                                                 : dispatch_message_kind_t::send,
                               .packet_name = std::string (header.packet_name ())};
        if (const auto correlation = header.correlation_id ())
            event.correlation_id = std::string (*correlation);
        if (const auto id = header.flow_id (); id && header.flow_origin ()) {
            event.flow_id = std::string (*id);
            event.flow_origin = header.flow_origin ();
        }
        event.actor_id = std::string (actor.actor_id ().value ());
        event.detail_stage = "session_relay";
        event.detail_result = "deadline_elapsed";
        event.reason = message_flow_reason_t::stale_target;
        event.error_action = dispatch_error_action_t::drop;
        return event;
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
    catch (const framework_exception_t &) {
        return task_t<void> (detail::result_access_t::failure<void> (std::current_exception ()));
    }

    detail::actor_gateway_state_t::relay_dispatcher_t dispatcher;
    detail::stream_header_t relay_header;
    std::optional<detail::bound_session_relay_source_t> relay_source;
    std::optional<result_t<void>> rejected;
    bool expired = false;
    _state->sync ([&] {
        if (_binding_context && _binding_context->relay_deadline_elapsed) {
            expired = true;
            rejected = result_t<void>::failure (framework_error_kind_t::unavailable,
                                                "Session relay deadline elapsed");
            return;
        }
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
              relay_sequence, reply_submission,
              found->second.bound_session_route
                ? found->second.bound_session_route->mesh_node.lock ()
                : nullptr};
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
    if (expired)
        trace_elapsed_session_relay (_state, _ref, header);
    if (rejected)
        return task_t<void> (std::move (*rejected));

    const auto actor_id = std::string (_ref.actor_id ().value ());
    auto relay_guard = reply_submission ? reply_submission->begin_relay ()
                                        : detail::stream_reply_submission_t::relay_guard_t{};
    if (reply_submission && relay_source) {
        const auto object_generation = _ref.object_generation ();
        const auto session_rid = relay_source->session_rid;
        const auto binding_generation = relay_source->binding_generation;
        reply_submission->reply_reservation (
          [weak_state = std::weak_ptr (_state), actor_id, object_generation, session_rid,
           binding_generation] (std::function<void ()> on_admission) -> std::shared_ptr<void> {
              const auto state = weak_state.lock ();
              if (!state)
                  return {};
              auto reservation =
                detail::actor_gateway_runtime_t (state).reserve_bound_session_reply (
                  actor_id, object_generation, session_rid, binding_generation,
                  std::move (on_admission));
              if (!reservation)
                  return {};
              return std::make_shared<std::function<bool ()>> (std::move (reservation));
          });
    }

    const auto packet_name = std::string (relay_header.packet_name ());
    auto actor_context = std::make_shared<actor_context_t> (context ());
    auto relay_guard_owner =
      std::make_shared<detail::stream_reply_submission_t::relay_guard_t> (std::move (relay_guard));
    return enqueue_session_relay (
      _state, actor_id, packet_name,
      [state = _state, dispatcher = std::move (dispatcher), actor = _ref,
       actor_context = std::move (actor_context), relay_header = std::move (relay_header), payload,
       relay_source = std::move (relay_source), relay_guard_owner] () mutable -> task_t<void> {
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
             payload, relay_guard_owner,
             relay_source =
               std::move (relay_source)] () mutable -> boost::asio::awaitable<result_t<void>> {
                const auto dispatched = co_await runtime::await_task_result (
                  dispatcher (actor, std::move (*actor_context), relay_header, payload,
                              std::move (relay_source), std::chrono::milliseconds::zero ()));
                if (!dispatched) {
                    co_return detail::propagate_failure<void> (dispatched,
                                                               "actor session relay failed");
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
    if (!_state->serializers) {
        return task_t<void> (result_t<void>::failure (
          framework_error_kind_t::protocol_error, "actor relay requires a serializer registry"));
    }
    auto header = detail::actor_relay_header (stream_message_kind_t::send, std::move (packet_name),
                                              payload.content_type (*_state->serializers));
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
    bool expired = false;
    _state->sync ([&] {
        if (_binding_context && _binding_context->relay_deadline_elapsed) {
            expired = true;
            rejected = result_t<message_t>::failure (framework_error_kind_t::unavailable,
                                                     "Session relay deadline elapsed");
            return;
        }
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
              relay_sequence, reply_submission,
              found->second.bound_session_route
                ? found->second.bound_session_route->mesh_node.lock ()
                : nullptr};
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
    if (expired)
        trace_elapsed_session_relay (_state, _ref, header);
    if (rejected)
        return request_task_t<message_t> (std::move (*rejected));

    const auto actor_id = std::string (_ref.actor_id ().value ());
    auto relay_guard = reply_submission ? reply_submission->begin_relay ()
                                        : detail::stream_reply_submission_t::relay_guard_t{};
    if (reply_submission && relay_source) {
        const auto object_generation = _ref.object_generation ();
        const auto session_rid = relay_source->session_rid;
        const auto binding_generation = relay_source->binding_generation;
        reply_submission->reply_reservation (
          [weak_state = std::weak_ptr (_state), actor_id, object_generation, session_rid,
           binding_generation] (std::function<void ()> on_admission) -> std::shared_ptr<void> {
              const auto state = weak_state.lock ();
              if (!state)
                  return {};
              auto reservation =
                detail::actor_gateway_runtime_t (state).reserve_bound_session_reply (
                  actor_id, object_generation, session_rid, binding_generation,
                  std::move (on_admission));
              if (!reservation)
                  return {};
              return std::make_shared<std::function<bool ()>> (std::move (reservation));
          });
    }
    const auto project_reply = [serializers = _state->serializers] (zlink::message_t reply) {
        return message_t::from_raw (std::move (reply), serializers);
    };
    auto admitted = std::make_shared<task_completion_source_t<void>> ();
    if (!offload_session_relay) {
        auto relay_task = complete_session_actor_relay_request (
          _state, std::move (dispatcher), _ref, context (), std::move (relay_header), payload,
          std::move (relay_source), timeout, project_reply, admitted);
        auto relay_guard_owner =
          std::make_shared<detail::stream_reply_submission_t::relay_guard_t> (
            std::move (relay_guard));
        detail::observe_task_terminal (
          relay_task,
          [relay_guard_owner] (const result_t<message_t> &) { (void) relay_guard_owner; });
        return request_task_t<message_t> (std::move (relay_task), admitted);
    }
    auto actor_context = std::make_shared<actor_context_t> (context ());
    return request_task_t<message_t> (
      runtime::handler_coroutine_executor ().submit<message_t> (
        [state = _state, dispatcher = std::move (dispatcher), actor = _ref,
         actor_context = std::move (actor_context), relay_header = std::move (relay_header),
         payload, relay_source = std::move (relay_source), timeout, admitted,
         relay_guard = std::make_shared<detail::stream_reply_submission_t::relay_guard_t> (
           std::move (relay_guard)),
         project_reply] () mutable -> boost::asio::awaitable<result_t<message_t>> {
            (void) relay_guard;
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
    if (!_state->serializers) {
        return relay_request_call_t (
          result_t<message_t>::failure (framework_error_kind_t::protocol_error,
                                        "actor relay request requires a serializer registry"));
    }
    auto reply_submission = detail::current_stream_reply_submission ();
    const detail::stream_relay_dispatch_scope_t relay_scope (
      detail::actor_relay_header (stream_message_kind_t::request, std::move (packet_name),
                                  payload.content_type (*_state->serializers)),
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

} // namespace zlink::framework
