/* SPDX-License-Identifier: Elastic-2.0 */

#include "service_wire_validator.generated.hpp"
#include "actor_gateway_routes_internal.hpp"
#include "actor_ref_access.hpp"

#include "runtime/streams/connect_token_verification.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/execution/serial_application_record.hpp"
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

namespace zlink::framework::detail
{

using namespace actor_gateway_detail;

namespace
{

bool same_bound_session_binding_identity (const actor_bound_session_route_t &left,
                                          const actor_bound_session_route_t &right) noexcept
{
    return left.is_same_session_binding (right) && left.binding_token == right.binding_token;
}

void clear_binding_context_entry (const std::weak_ptr<session_actor_binding_context_t> &context,
                                  const std::string &actor_id,
                                  std::uint64_t binding_token)
{
    if (const auto ctx = context.lock ()) {
        if (const auto tok = ctx->actor_tokens.find (actor_id);
            tok != ctx->actor_tokens.end () && tok->second == binding_token) {
            ctx->actor_tokens.erase (tok);
            ctx->ready_actors.erase (actor_id);
            ctx->actor_streams.erase (actor_id);
        }
    }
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
       staged_route = std::move (staged_route),
       actor_id] (std::string packet_name, stream_codec_t codec, const zlink::message_t &payload,
                  std::optional<std::uint8_t> channel,
                  runtime::stateful::stream_push_diagnostics_t *) mutable {
          const auto state = weak_state.lock ();
          if (!state) {
              return task_t<void> (result_t<void>::failure (
                framework_error_kind_t::shutting_down, "bound Session route owner was released"));
          }
          actor_gateway_state_t::bound_session_sender_t sender;
          auto current_actor = staged_actor;
          std::optional<actor_bound_session_route_t> current_route;
          const auto sender_snapshot = state->sync ([&] {
              const auto found = state->actors_by_id.find (actor_id);
              if (found == state->actors_by_id.end () || !found->second.bound
                  || found->second.disconnected || !found->second.bound_session_route
                  || !same_bound_session_binding_identity (*found->second.bound_session_route,
                                                           staged_route)) {
                  if (channel)
                      return false;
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
              current_route = found->second.bound_session_route;
              return true;
          });
          // A route lost after submit admission and before Core admission ends the push
          // Unavailable, reliable or not (01-execution/01-submit-and-completion.ko.md §7 table).
          if (!sender_snapshot) {
              return task_t<void> (
                result_t<void>::failure (framework_error_kind_t::unavailable,
                                         "bound Session route fence changed before send"));
          }
          if (!sender) {
              return task_t<void> (
                result_t<void>::failure (framework_error_kind_t::unavailable,
                                         "bound Session route sender is not configured"));
          }
          try {
              const stream_header_t header (stream_message_kind_t::send, codec,
                                            stream_header_flags_t::none, std::nullopt,
                                            std::move (packet_name));
              auto sent = sender (current_actor, *current_route, header, payload, channel);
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
          catch (const framework_exception_t &) {
              return task_t<void> (result_access_t::failure<void> (std::current_exception ()));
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
                           const zlink::routing_id_t *direct_source_node_rid,
                           const zlink::routing_id_t &session_rid,
                           std::uint64_t binding_generation)
{
    const auto found = state.actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
    if (found == state.actors_by_id.end () || !found->second.bound_session_route) {
        return result_t<actor_bound_session_route_t *>::failure (
          framework_error_kind_t::not_configured, "bound Session relay route is not registered");
    }
    auto &route = *found->second.bound_session_route;
    if (found->second.ref.object_generation () != actor_ref.object_generation ()
        || (direct_source_node_rid && route.node_rid != *direct_source_node_rid)
        || !route.session_rid || *route.session_rid != session_rid
        || route.binding_generation != binding_generation) {
        return result_t<actor_bound_session_route_t *>::failure (
          framework_error_kind_t::unavailable, "bound Session relay source fence is stale");
    }
    return result_t<actor_bound_session_route_t *>::success (&route);
}

result_t<void>
admit_session_relay_unlocked (actor_gateway_state_t &state,
                              const actor_ref_t &actor_ref,
                              const zlink::routing_id_t *direct_source_node_rid,
                              const zlink::routing_id_t &session_rid,
                              std::uint64_t binding_generation,
                              std::uint64_t session_sequence,
                              const runtime::protocol::actor_route_fence_t *target = nullptr)
{
    const auto exact = exact_session_relay_route (state, actor_ref, direct_source_node_rid,
                                                  session_rid, binding_generation);
    if (!exact)
        return detail::propagate_failure<void> (exact, "bound Session relay admission failed");
    auto &route = *exact.value ();
    if (target
        && (target->authority_owner_generation != route.authority_owner_generation
            || target->owner_lease_generation != route.owner_lease_generation)) {
        return result_t<void>::failure (framework_error_kind_t::unavailable,
                                        "Bound Session relay target owner fence is stale");
    }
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
  bound_session_sink_t sink,
  stream_codec_t codec,
  bool replace_existing,
  std::optional<actor_bound_session_route_t> route,
  actor_bound_session_transition_t *transition = nullptr,
  const std::function<bool (const actor_bound_session_route_t &)> &before_publish = {})
{
    const auto actor_id = std::string (actor_ref.actor_id ().value ());
    actor_gateway_state_t::bound_session_send_queues_t cancelled;
    const auto result = state->sync ([&] {
        auto found = state->actors_by_id.find (actor_id);
        const auto install_sink = [&] {
            state->bound_session_sinks[actor_id] =
              std::make_shared<bound_session_sink_t> (std::move (sink));
            found->second.bound_session_stream_sink = false;
        };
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
            found = state->actors_by_id.emplace (actor_id, std::move (record)).first;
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
                    if (!keep_existing_sink)
                        install_sink ();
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
            install_sink ();
            state->take_bound_session_sends_on_lane (actor_id, cancelled);
        }
        return result_t<void>::success ();
    });
    actor_gateway_state_t::finish_bound_session_sends (cancelled);
    return result;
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

std::optional<runtime::protocol::request_source_fence_t>
actor_gateway_runtime_t::match_bound_session_send_source (
  const std::string &actor_id,
  std::uint64_t actor_object_generation,
  const std::vector<std::uint8_t> &source_node_routing_id,
  std::uint64_t source_node_generation,
  const std::vector<std::uint8_t> &source_session_routing_id,
  std::uint64_t source_binding_generation) const
{
    if (actor_id.empty () || actor_object_generation == 0 || source_node_routing_id.empty ()
        || source_node_generation == 0 || source_session_routing_id.empty ()
        || source_binding_generation == 0)
        return std::nullopt;
    std::optional<actor_bound_session_route_t> snapshot;
    _state->sync ([&] {
        const auto found = _state->actors_by_id.find (actor_id);
        if (found != _state->actors_by_id.end () && found->second.bound
            && !found->second.disconnected
            && found->second.ref.object_generation () == actor_object_generation
            && found->second.bound_session_route) {
            snapshot = *found->second.bound_session_route;
        }
    });
    if (!snapshot || snapshot->object_generation != actor_object_generation
        || snapshot->node_rid.to_bytes () != source_node_routing_id
        || snapshot->node_generation != source_node_generation || !snapshot->session_rid
        || snapshot->session_rid->to_bytes () != source_session_routing_id
        || snapshot->binding_generation != source_binding_generation
        || snapshot->session_owner_id.empty () || snapshot->session_owner_lease_generation == 0)
        return std::nullopt;
    return runtime::protocol::request_source_fence_t{
      snapshot->session_owner_id, snapshot->session_owner_lease_generation,
      snapshot->node_rid.to_bytes (), snapshot->node_generation};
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
    if (!current || !current->is_same_session_binding (staged_route))
        return std::nullopt;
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
    actor_gateway_state_t::bound_session_send_queues_t cancelled;
    std::optional<actor_gateway_state_t::bound_session_send_queue_key_t> drain_queue;
    const auto result = _state->sync ([&] {
        return destroy_actor_on_lane (actor_ref, cancelled, drain_queue, std::nullopt, true);
    });
    actor_gateway_state_t::finish_bound_session_sends (cancelled);
    if (drain_queue)
        (void) actor_gateway_state_t::drain_bound_session_sends (_state, *drain_queue);
    return result;
}

task_t<result_t<void>> actor_gateway_runtime_t::destroy_actor_async (
  actor_ref_t actor_ref, std::optional<std::uint64_t> owner, bool emit_bound_session_unbound)
{
    actor_gateway_state_t::bound_session_send_queues_t cancelled;
    std::optional<actor_gateway_state_t::bound_session_send_queue_key_t> drain_queue;
    const auto result = co_await _state->lane.run_task (
      [this, actor_ref, owner, emit_bound_session_unbound, &cancelled, &drain_queue] {
          return destroy_actor_on_lane (actor_ref, cancelled, drain_queue, owner,
                                        emit_bound_session_unbound);
      });
    actor_gateway_state_t::finish_bound_session_sends (cancelled);
    if (drain_queue)
        (void) actor_gateway_state_t::drain_bound_session_sends (_state, *drain_queue);
    co_return result;
}

result_t<void> actor_gateway_runtime_t::destroy_actor_on_lane (
  const actor_ref_t &actor_ref,
  actor_gateway_state_t::bound_session_send_queues_t &cancelled,
  std::optional<actor_gateway_state_t::bound_session_send_queue_key_t> &drain_queue,
  std::optional<std::uint64_t> owner,
  bool emit_bound_session_unbound)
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
    if (found->second.ref.object_generation () != actor_ref.object_generation ()
        || (owner && found->second.bound_session_route
            && found->second.bound_session_route->authority_owner_generation > *owner)) {
        return result_t<void>::success ();
    }
    bool queued_unbound = false;
    if (emit_bound_session_unbound && found->second.bound && !found->second.disconnected
        && !_state->bound_session_sends_stopped) {
        const auto queue_key =
          actor_gateway_state_t::bound_session_send_queue_key (found->first, found->second);
        if (found->second.bound_session_route && found->second.bound_session_route->session_rid
            && _state->bound_session_unbinder) {
            auto unbinder = _state->bound_session_unbinder;
            auto route = *found->second.bound_session_route;
            auto ref = found->second.ref;
            actor_gateway_state_t::pending_bound_session_send_t pending;
            pending.preserve_on_binding_change = true;
            pending.dispatch =
              [unbinder = std::move (unbinder), ref = std::move (ref), route = std::move (route)] (
                std::shared_ptr<actor_gateway_state_t>) mutable -> task_t<result_t<void>> {
                (void) co_await runtime::await_result (unbinder (ref, route));
                co_return result_t<void>::success ();
            };
            auto &queue = _state->pending_bound_session_sends[queue_key];
            queue.entries.push_back (
              std::make_shared<actor_gateway_state_t::pending_bound_session_send_t> (
                std::move (pending)));
            queue.ended = true;
            drain_queue = queue_key;
            queued_unbound = true;
        } else if (!found->second.bound_session_route && found->second.bound_stream
                   && found->second.actor_slot != 0) {
            auto stream = *found->second.bound_stream;
            const auto actor_slot = found->second.actor_slot;
            clear_binding_context_entry (found->second.binding_context, found->first,
                                         found->second.binding_token);
            actor_gateway_state_t::pending_bound_session_send_t pending;
            pending.preserve_on_binding_change = true;
            pending.dispatch =
              [stream = std::move (stream), actor_slot] (
                std::shared_ptr<actor_gateway_state_t>) mutable -> task_t<result_t<void>> {
                if (!stream._state->closed.stop_requested ()) {
                    (void) co_await runtime::await_result (
                      submit_actor_unbound_packet (stream, actor_slot));
                }
                co_return result_t<void>::success ();
            };
            auto &queue = _state->pending_bound_session_sends[queue_key];
            queue.entries.push_back (
              std::make_shared<actor_gateway_state_t::pending_bound_session_send_t> (
                std::move (pending)));
            queue.ended = true;
            drain_queue = queue_key;
            queued_unbound = true;
        }
    }
    if (!queued_unbound)
        _state->take_bound_session_sends_on_lane (found->first, cancelled);
    _state->bound_session_sinks.erase (found->first);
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
  std::uint16_t actor_slot,
  actor_gateway_state_t::bound_session_send_queues_t &cancelled)
{
    prepared_session_stream_t prepared;
    prepared.previous =
      bind_session_stream_owned (state, actor_id, std::move (stream), codec, session_id,
                                 binding_token, actor_ref, actor_slot, {}, &cancelled);
    prepared.actor = state->actors_by_id.at (actor_id).ref;
    prepared.registrar = state->bound_session_registrar;
    return prepared;
}

task_t<void> actor_gateway_runtime_t::submit_actor_unbound_packet (stream_t stream,
                                                                   std::uint16_t actor_slot)
{
    const auto payload = stream_runtime_t::encode_actor_unbound_payload (actor_slot);
    stream_header_t header (stream_message_kind_t::control, stream_codec_t::raw,
                            stream_header_flags_t::none, std::nullopt, "$zlink.actor.unbound", {});
    return stream
      .write_packet_with_header (
        std::move (header), zlink::message_t::from (std::string (payload.begin (), payload.end ())))
      .async ();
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
  const std::function<void ()> &publish,
  actor_gateway_state_t::bound_session_send_queues_t *cancelled,
  std::weak_ptr<session_actor_binding_context_t> binding_context)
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
        if (actor_ref->object_generation () < found->second.ref.object_generation ()) {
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
    found->second.binding_context = std::move (binding_context);
    state->bound_session_sinks[actor_id] = std::make_shared<detail::bound_session_sink_t> (
      [stream = std::move (stream),
       actor_slot] (std::string packet_name, stream_codec_t payload_codec,
                    const zlink::message_t &payload, std::optional<std::uint8_t> channel,
                    runtime::stateful::stream_push_diagnostics_t *push_diagnostics) mutable {
          stream_header_t header (stream_message_kind_t::send, payload_codec,
                                  stream_header_flags_t::none, std::nullopt,
                                  std::move (packet_name));
          if (actor_slot != 0)
              header.with_actor_slot (actor_slot);
          if (channel) {
              if (actor_slot == 0)
                  return task_t<void> (detail::boundary_failure<void> (
                    detail::boundary_error_t::disconnected, "bound STREAM actor slot is missing"));
              header.unreliable = stream_unreliable_t{*channel, actor_binding_generation};
          }
          return stream_runtime_t::submit_bound_session_push (stream, std::move (header), payload,
                                                              push_diagnostics);
      });

    if (previous.record && previous.record->bound
        && (!previous.record->bound_session_stream_sink
            || previous.record->binding_session_id != session_id
            || previous.record->binding_token != binding_token)) {
        if (cancelled)
            state->take_bound_session_sends_on_lane (actor_id, *cancelled);
        else
            state->suspend_bound_session_sends_on_lane (actor_id, binding_token);
    }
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
    actor_gateway_state_t::bound_session_send_queues_t cancelled;
    auto prepared = _state->sync ([&] {
        return prepare_session_stream_on_lane (_state, actor_id, std::move (stream), codec,
                                               session_id, binding_token, actor_ref, actor_slot,
                                               cancelled);
    });
    actor_gateway_state_t::finish_bound_session_sends (cancelled);
    if (prepared.registrar && prepared.actor && !actor_ref_access_t::empty (*prepared.actor)) {
        auto registered = prepared.registrar (*prepared.actor);
        if (!registered) {
            restore_session_stream (actor_id, session_id, binding_token,
                                    std::move (prepared.previous));
            throw framework_exception_t (detail::failure_kind (registered),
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
    bound_session_reliable_sink_t sink =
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
          route_channel_name, actor_bound_session_route_request_t::packet_name, target_node_rid, {},
          state->dispatch, *serializers, [&] (serializer_registry_t &registry) {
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
    };
    return bind_session_components (_state, std::move (actor_ref),
                                    bound_session_sink_t (std::move (sink)), codec,
                                    replace_existing, std::move (route));
}

result_t<void> actor_gateway_runtime_t::bind_session_sink (
  actor_ref_t actor_ref,
  std::function<task_t<void> (std::string, stream_codec_t, const zlink::message_t &)> sink,
  stream_codec_t codec,
  bool replace_existing)
{
    return bind_session_components (_state, std::move (actor_ref),
                                    bound_session_sink_t (std::move (sink)), codec,
                                    replace_existing, std::nullopt);
}

result_t<void> actor_gateway_runtime_t::bind_session_route (
  actor_ref_t actor_ref,
  std::function<task_t<void> (std::string, stream_codec_t, const zlink::message_t &)> sink,
  actor_bound_session_route_t route,
  stream_codec_t codec,
  bool replace_existing)
{
    return bind_session_components (_state, std::move (actor_ref),
                                    bound_session_sink_t (std::move (sink)), codec,
                                    replace_existing, std::move (route));
}

namespace
{
result_t<actor_bound_session_transition_t> replace_bound_session_route (
  const std::shared_ptr<actor_gateway_state_t> &state,
  actor_ref_t actor_ref,
  bound_session_sink_t sink,
  actor_bound_session_route_t route,
  stream_codec_t codec,
  const std::function<bool (const actor_bound_session_route_t &)> &before_publish)
{
    actor_bound_session_transition_t transition;
    const auto bound =
      bind_session_components (state, std::move (actor_ref), std::move (sink), codec, true,
                               std::move (route), &transition, before_publish);
    if (!bound) {
        return result_t<actor_bound_session_transition_t>::failure (
          detail::failure_kind (bound),
          bound.error () ? bound.error ()->what () : "bound Session route replacement failed");
    }
    return result_t<actor_bound_session_transition_t>::success (std::move (transition));
}

} // namespace

result_t<actor_bound_session_transition_t> actor_gateway_runtime_t::replace_session_route (
  actor_ref_t actor_ref,
  bound_session_reliable_sink_t sink,
  actor_bound_session_route_t route,
  stream_codec_t codec,
  std::function<bool (const actor_bound_session_route_t &)> before_publish)
{
    return replace_bound_session_route (_state, std::move (actor_ref),
                                        bound_session_sink_t (std::move (sink)), std::move (route),
                                        codec, before_publish);
}

result_t<actor_bound_session_transition_t> actor_gateway_runtime_t::replace_session_route (
  actor_ref_t actor_ref,
  bound_session_native_sink_t sink,
  actor_bound_session_route_t route,
  stream_codec_t codec,
  std::function<bool (const actor_bound_session_route_t &)> before_publish)
{
    return replace_bound_session_route (_state, std::move (actor_ref),
                                        bound_session_sink_t (std::move (sink)), std::move (route),
                                        codec, before_publish);
}

result_t<void> actor_gateway_runtime_t::record_bound_session_route (
  const actor_ref_t &actor_ref,
  zlink::routing_id_t node_rid,
  std::weak_ptr<runtime::stateful::stream_session_registry_t> session_registry,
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
    actor_bound_session_route_t route{std::move (node_rid),
                                      std::move (session_rid),
                                      actor_ref.object_generation (),
                                      node_generation,
                                      authority_owner_generation,
                                      owner_lease_generation,
                                      binding_generation,
                                      binding_token,
                                      session_sequence,
                                      session_sequence_baseline_unknown,
                                      std::move (session_owner_id),
                                      session_owner_lease_generation};
    route.session_registry = std::move (session_registry);
    auto transition = record_bound_session_route_transition (actor_ref, std::move (route));
    if (!transition) {
        return result_t<void>::failure (detail::failure_kind (transition),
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
                                    std::function<void ()> publish,
                                    actor_gateway_state_t::bound_session_send_queues_t &cancelled)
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
                  detail::failure_kind (admitted), admitted.error ()->what ());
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
    // publish () can install the direct STREAM sink, which owns delivery for this Actor.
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
    // Provisional publication leaves suspended FIFOs to their bind attempts.
    if (transition.previous)
        state->take_bound_session_sends_on_lane (actor_id, cancelled, static_cast<bool> (publish));
    return result_t<actor_bound_session_transition_t>::success (std::move (transition));
}
} // namespace

result_t<actor_bound_session_transition_t>
actor_gateway_runtime_t::record_bound_session_route_transition (const actor_ref_t &actor_ref,
                                                                actor_bound_session_route_t route,
                                                                std::function<void ()> publish)
{
    actor_gateway_state_t::bound_session_send_queues_t cancelled;
    auto result = _state->sync ([&] {
        return record_bound_session_route_on_lane (_state, actor_ref, std::move (route),
                                                   std::move (publish), cancelled);
    });
    actor_gateway_state_t::finish_bound_session_sends (cancelled);
    return result;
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

result_t<void>
actor_gateway_runtime_t::admit_session_relay (const actor_ref_t &actor_ref,
                                              const zlink::routing_id_t *direct_source_node_rid,
                                              const zlink::routing_id_t &session_rid,
                                              std::uint64_t binding_generation,
                                              std::uint64_t session_sequence)
{
    if (binding_generation == 0 || session_sequence == 0) {
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "bound Session relay sequence fence is invalid");
    }
    return _state->sync ([this, &actor_ref, direct_source_node_rid, &session_rid,
                          binding_generation, session_sequence] {
        return admit_session_relay_unlocked (*_state, actor_ref, direct_source_node_rid,
                                             session_rid, binding_generation, session_sequence);
    });
}

result_t<actor_context_t> actor_gateway_runtime_t::admit_session_relay_context (
  const actor_ref_t &actor_ref,
  const zlink::routing_id_t *direct_source_node_rid,
  const zlink::routing_id_t &session_rid,
  std::uint64_t binding_generation,
  std::uint64_t session_sequence,
  const runtime::protocol::actor_route_fence_t *target,
  runtime::admitted_bound_session_reply_target_t *reply_target)
{
    if (binding_generation == 0 || session_sequence == 0) {
        return result_t<actor_context_t>::failure (framework_error_kind_t::protocol_error,
                                                   "bound Session relay sequence fence is invalid");
    }
    return _state->sync ([this, &actor_ref, direct_source_node_rid, &session_rid,
                          binding_generation, session_sequence, target, reply_target] {
        const auto admitted =
          admit_session_relay_unlocked (*_state, actor_ref, direct_source_node_rid, session_rid,
                                        binding_generation, session_sequence, target);
        if (!admitted) {
            return detail::propagate_failure<actor_context_t> (
              admitted, "bound Session relay admission failed");
        }
        const auto found = _state->actors_by_id.find (std::string (actor_ref.actor_id ().value ()));
        if (found == _state->actors_by_id.end ()) {
            return result_t<actor_context_t>::failure (framework_error_kind_t::not_found,
                                                       "bound Session relay actor is not current");
        }
        if (reply_target && found->second.bound_session_route) {
            reply_target->session_owner_rid = found->second.bound_session_route->node_rid;
            reply_target->binding_token = found->second.bound_session_route->binding_token;
        }
        found->second.source_binding_generation = binding_generation;
        return result_t<actor_context_t>::success (
          actor_context_t (_state, actor_ref, found->second.source_binding_generation));
    });
}

result_t<void>
actor_gateway_runtime_t::retire_bound_session_route (const actor_ref_t &actor_ref,
                                                     const zlink::routing_id_t &session_owner_node,
                                                     std::uint64_t session_owner_generation,
                                                     const zlink::routing_id_t &session_rid,
                                                     std::uint64_t retired_binding_generation)
{
    const auto actor_id = std::string (actor_ref.actor_id ().value ());
    actor_gateway_state_t::bound_session_send_queues_t cancelled;
    const auto result = _state->sync ([&] {
        const auto found = _state->actors_by_id.find (actor_id);
        if (found == _state->actors_by_id.end ()
            || found->second.ref.object_generation () != actor_ref.object_generation ()
            || !found->second.bound_session_route) {
            return result_t<void>::failure (framework_error_kind_t::not_found,
                                            "bound Session route is not current");
        }
        const auto &route = *found->second.bound_session_route;
        if (route.node_generation != session_owner_generation
            || route.node_rid.to_hex () != session_owner_node.to_hex () || !route.session_rid
            || route.session_rid->to_hex () != session_rid.to_hex ()
            || route.binding_generation != retired_binding_generation) {
            return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                            "bound Session route fence is stale");
        }
        found->second.bound_session_route.reset ();
        found->second.bound = false;
        found->second.disconnected = actor_disconnect_terminal (found->second.disconnected);
        _state->bound_session_sinks.erase (actor_id);
        _state->take_bound_session_sends_on_lane (actor_id, cancelled);
        return result_t<void>::success ();
    });
    actor_gateway_state_t::finish_bound_session_sends (cancelled);
    return result;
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
          route.actor.object_generation,
          !target.actor.mesh_name.empty () ? target.actor.mesh_name
                                           : std::string (found->second.ref.mesh_name ()));
        gateway_route.authority_owner_generation = target.actor.authority_owner_generation;
        gateway_route.owner_lease_generation = target.owner_lease_generation;
        return true;
    });
}

bool actor_gateway_runtime_t::prepare_session_relocation_target_route (
  const runtime::protocol::session_relocation_route_t &route,
  std::uint64_t target_owner_lease_generation,
  std::string mesh_name,
  std::weak_ptr<mesh_node_runtime_t> mesh_node)
{
    if (route.route.action != runtime::protocol::session_relocation_route_action_t::commit
        || route.sender_role != runtime::protocol::pb::RELOCATION_ROLE_TARGET
        || !is_valid_actor_id (route.actor.actor_id) || route.actor.object_generation == 0
        || route.session_owner_node_routing_id.empty () || route.session_routing_id.empty ()
        || route.session_owner_node_routing_id.size ()
             > runtime::protocol::service_wire::BOUNDS.ridBytes
        || route.session_routing_id.size () > runtime::protocol::service_wire::BOUNDS.ridBytes
        || route.route.target_node_routing_id.size ()
             > runtime::protocol::service_wire::BOUNDS.ridBytes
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
    actor_gateway_state_t::bound_session_send_queues_t cancelled;
    const bool prepared = _state->sync ([&] {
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
          route.actor.actor_id, route.actor.object_generation, mesh_name);
        return static_cast<bool> (record_bound_session_route_on_lane (
          _state, target_actor,
          actor_bound_session_route_t{session_owner,
                                      session_rid,
                                      route.actor.object_generation,
                                      route.session_owner_node_generation,
                                      route.route.target_authority_owner_generation,
                                      target_owner_lease_generation,
                                      route.binding_generation,
                                      0,
                                      0,
                                      true,
                                      route.session_owner_id,
                                      route.session_owner_lease_generation,
                                      std::move (mesh_name),
                                      std::move (mesh_node),
                                      {}},
          {}, cancelled));
    });
    actor_gateway_state_t::finish_bound_session_sends (cancelled);
    return prepared;
}

actor_gateway_state_t::~actor_gateway_state_t ()
{
    finish_bound_session_sends (pending_bound_session_sends, bound_session_stop_reason_t::shutdown);
}

void actor_gateway_state_t::take_bound_session_sends_on_lane (
  const std::string &actor_id, bound_session_send_queues_t &cancelled, bool keep_suspended)
{
    auto it = pending_bound_session_sends.lower_bound ({actor_id, {}, {}});
    while (it != pending_bound_session_sends.end () && it->first.actor_id == actor_id) {
        auto queue = it++;
        if (keep_suspended && queue->second.suspended_by != 0)
            continue;
        auto &entries = queue->second.entries;
        const bool has_preserved =
          std::any_of (entries.begin (), entries.end (), [] (const auto &entry) {
              return entry && entry->preserve_on_binding_change;
          });
        if (!has_preserved) {
            cancelled.insert (pending_bound_session_sends.extract (queue));
            continue;
        }
        auto &cancelled_entries = cancelled[queue->first].entries;
        std::deque<std::shared_ptr<pending_bound_session_send_t>> kept;
        for (auto &entry : entries) {
            if (entry && entry->preserve_on_binding_change)
                kept.push_back (std::move (entry));
            else
                cancelled_entries.push_back (std::move (entry));
        }
        if (cancelled_entries.empty ())
            cancelled.erase (queue->first);
        entries = std::move (kept);
    }
}

void actor_gateway_state_t::suspend_bound_session_sends_on_lane (const std::string &actor_id,
                                                                 std::uint64_t binding_token)
{
    auto it = pending_bound_session_sends.lower_bound ({actor_id, {}, {}});
    for (; it != pending_bound_session_sends.end () && it->first.actor_id == actor_id; ++it) {
        if (it->second.suspended_by == 0)
            it->second.suspended_by = binding_token;
    }
}

void actor_gateway_state_t::finish_bound_session_sends (const bound_session_send_queues_t &queues,
                                                        bound_session_stop_reason_t reason)
{
    const bool shutdown = reason == bound_session_stop_reason_t::shutdown;
    const auto kind =
      shutdown ? framework_error_kind_t::shutting_down : framework_error_kind_t::unavailable;
    const char *message =
      shutdown ? "bound Session egress was stopped" : "bound Session binding is no longer current";
    for (const auto &[key, queue] : queues) {
        for (const auto &entry : queue.entries) {
            // The dispatch claim moves work out under the lane. Once claimed,
            // its observer still owns the terminal even if cleanup takes the queue.
            if (entry->dispatch && entry->completion)
                entry->completion (result_t<void>::failure (kind, message));
        }
    }
}

void actor_gateway_runtime_t::stop_bound_session_sends ()
{
    const auto cancelled = _state->sync ([&] {
        _state->bound_session_sends_stopped = true;
        return std::exchange (_state->pending_bound_session_sends, {});
    });
    actor_gateway_state_t::finish_bound_session_sends (cancelled,
                                                       bound_session_stop_reason_t::shutdown);
}

void actor_gateway_runtime_t::unbind_session_stream (std::string actor_id,
                                                     std::string session_id,
                                                     std::uint64_t binding_token,
                                                     bound_session_stop_reason_t reason)
{
    std::optional<stream_t> stream;
    std::uint16_t actor_slot = 0;
    std::optional<task_t<void>> submitted;
    actor_gateway_state_t::bound_session_send_queues_t cancelled;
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
            found->second.binding_context.reset ();
            found->second.bound = false;
            found->second.disconnected = actor_disconnect_terminal (found->second.disconnected);
        }
        _state->bound_session_sinks.erase (actor_id);
        _state->take_bound_session_sends_on_lane (actor_id, cancelled);
        if (stream && actor_slot != 0 && !stream->_state->closed.stop_requested ()) {
            submitted.emplace (submit_actor_unbound_packet (*stream, actor_slot));
        }
    });
    actor_gateway_state_t::finish_bound_session_sends (cancelled, reason);
    if (submitted)
        observe_bound_session_write (_state, actor_id, std::move (*submitted));
}

bool restore_session_stream_on_lane (const std::shared_ptr<actor_gateway_state_t> &state,
                                     const std::string &actor_id,
                                     const std::string &session_id,
                                     std::uint64_t binding_token,
                                     actor_session_binding_snapshot_t snapshot)
{
    const auto current = state->actors_by_id.find (actor_id);
    if (current == state->actors_by_id.end () || current->second.binding_token != binding_token
        || current->second.binding_session_id != session_id)
        return false;
    if (snapshot.record)
        current->second = std::move (*snapshot.record);
    else
        state->actors_by_id.erase (current);
    if (snapshot.sink)
        state->bound_session_sinks[actor_id] = std::move (snapshot.sink);
    else
        state->bound_session_sinks.erase (actor_id);
    return true;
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
                                                      const zlink::message_t &payload,
                                                      std::optional<std::uint8_t> channel) const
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
            submitted.emplace ((*sink) (std::move (packet_name), codec, payload, channel, nullptr));
        return result_t<void>::success ();
    });
    if (!admitted)
        return admitted;
    if (!submitted)
        submitted.emplace ((*sink) (std::move (packet_name), codec, payload, channel, nullptr));
    auto sent = detail::task_result_access_t::read (*submitted);
    if (!sent) {
        return result_t<void>::failure (detail::failure_kind (sent),
                                        sent.error () ? sent.error ()->what ()
                                                      : "actor bound session dispatch failed");
    }
    return result_t<void>::success ();
}

task_t<void> actor_gateway_runtime_t::submit_session_owner_push (
  const runtime::stateful::stream_binding_t &binding,
  std::string packet_name,
  stream_codec_t codec,
  const zlink::message_t &payload,
  std::optional<std::uint8_t> channel,
  runtime::stateful::stream_push_diagnostics_t *push_diagnostics) const
{
    // Binding publication installs this projection with the registry's binding
    // generation as its token. Hold the registry turn through submission, but
    // release the gateway lane before entering the physical writer.
    auto sink = _state->sync ([&] () -> std::shared_ptr<bound_session_sink_t> {
        const auto actor = _state->actors_by_id.find (binding.actor.key);
        const auto found = _state->bound_session_sinks.find (binding.actor.key);
        if (actor == _state->actors_by_id.end () || !actor->second.bound_session_stream_sink
            || actor->second.binding_token != binding.binding_generation
            || found == _state->bound_session_sinks.end ())
            return {};
        return found->second;
    });
    if (!sink)
        return task_t<void> (detail::boundary_failure<void> (detail::boundary_error_t::disconnected,
                                                             "actor session stream is not bound"));
    return (*sink) (std::move (packet_name), codec, payload, channel, push_diagnostics);
}

task_t<void> actor_gateway_runtime_t::submit_session_owner_unbound (
  const runtime::stateful::stream_binding_t &binding) const
{
    std::optional<stream_t> stream;
    std::uint16_t actor_slot = 0;
    _state->sync ([&] {
        const auto actor = _state->actors_by_id.find (binding.actor.key);
        if (actor != _state->actors_by_id.end () && actor->second.bound_session_stream_sink
            && actor->second.binding_token == binding.binding_generation
            && actor->second.ref.object_generation () == binding.actor.object_generation) {
            stream = actor->second.bound_stream;
            actor_slot = actor->second.actor_slot;
            clear_binding_context_entry (actor->second.binding_context, binding.actor.key,
                                         binding.binding_generation);
            actor->second.bound_session_stream_sink = false;
            actor->second.bound_session_route.reset ();
            actor->second.binding_session_id.clear ();
            actor->second.binding_token = 0;
            actor->second.actor_slot = 0;
            actor->second.bound_stream.reset ();
            actor->second.binding_context.reset ();
            actor->second.bound = false;
            actor->second.disconnected = actor_disconnect_terminal (actor->second.disconnected);
            _state->bound_session_sinks.erase (binding.actor.key);
        }
    });
    if (stream && actor_slot != 0 && !stream->_state->closed.stop_requested ())
        co_await submit_actor_unbound_packet (*stream, actor_slot);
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
  const runtime::protocol::bound_session_replaced_t &replacement,
  std::string_view receiving_mesh_name) const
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
        if ((*handler) (replacement, receiving_mesh_name))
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

void actor_gateway_runtime_t::on_bound_session_unbound (
  actor_gateway_state_t::bound_session_unbinder_t unbind)
{
    _state->sync ([this, unbind = std::move (unbind)] () mutable {
        _state->bound_session_unbinder = std::move (unbind);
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

void actor_gateway_runtime_t::bind_bound_session_cleanup_query (
  actor_gateway_state_t::bound_session_cleanup_query_t query)
{
    _state->sync ([this, query = std::move (query)] () mutable {
        _state->bound_session_cleanup_query = std::move (query);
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
