/* SPDX-License-Identifier: Elastic-2.0 */

#include "spot_runtime_internal.hpp"

#include <zlink/framework/contracts/configuration/zlink_builder.hpp>

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/channels/channel_runtime_manager.hpp"
#include "runtime/channels/route_channel_runtime.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/actor_execution_context.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/configuration/request_defaults.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/spots/spot_route_internal_dispatcher.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include "runtime/timers/core_timer_drain_loop.hpp"
#include "runtime/utils/uuid.hpp"

#include <zlink/framework/contracts/channels/call.hpp>

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/timers.hpp>
#include <zlink/Contracts/Errors/errors.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/received.hpp>
#include <zlink/Contracts/Messaging/topic_message.hpp>
#include <zlink/Contracts/Sockets/results.hpp>

#include <algorithm>
#include <charconv>
#include <cassert>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <sstream>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

namespace zlink::framework
{

namespace
{
using detail::actor_request_dedup_prefix;
using detail::deactivate_actor_location;
using detail::decrement_actor_count_unlocked;
using detail::erase_actor_route_unlocked;
using detail::release_actor_location_async;
using detail::report_spot_dispatch_trace;
using detail::spot_generation;

using detail::owner_node_generation;
std::uint64_t actor_generation_from_location (const actor_location_t &location)
{
    return location.actor_ref ? location.actor_ref->object_generation () : 0;
}

std::uint64_t actor_membership_epoch (const actor_ref_t &actor,
                                      const detail::spot_context_state_t &context)
{
    if (!context.node) {
        return 0;
    }
    const auto found =
      context.node->core_actor_membership_epochs.find (std::string (actor.actor_id ().value ()));
    return found == context.node->core_actor_membership_epochs.end () ? 0 : found->second;
}

actor_location_t make_actor_location (const actor_ref_t &actor,
                                      const detail::spot_context_state_t &context)
{
    return actor_location_t{
      .mesh_name = context.node->snapshot.name,
      .actor_id = std::string (actor.actor_id ().value ()),
      .actor_type =
        std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor)),
      .actor_ref = actor,
      .owner_node_rid = zlink::routing_id_t::from (std::string (actor.node_rid ().value ())),
      .owner_node_generation = owner_node_generation (context),
      .spot_id = context.spot_id,
      .spot_generation = spot_generation (context),
      .spot_kind = zlink::spot_kind::user,
      .membership_epoch = actor_membership_epoch (actor, context)};
}

actor_location_t make_entry_actor_location (const actor_ref_t &actor,
                                            const detail::spot_context_state_t &context)
{
    return actor_location_t{
      .mesh_name = context.node->snapshot.name,
      .actor_id = std::string (actor.actor_id ().value ()),
      .actor_type =
        std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor)),
      .actor_ref = actor,
      .owner_node_rid = zlink::routing_id_t::from (std::string (context.node_rid.value ())),
      .owner_node_generation = owner_node_generation (context),
      .spot_id = context.spot_id,
      .spot_generation = spot_generation (context),
      .spot_kind = zlink::spot_kind::entry,
      .membership_epoch = actor_membership_epoch (actor, context)};
}

task_t<void>
deactivate_actor_location_async (std::weak_ptr<detail::spot_node_builder_state_t> weak_state,
                                 actor_location_t location)
{
    auto state = weak_state.lock ();
    if (!state) {
        co_return;
    }

    std::shared_ptr<runtime::host::mesh_node_t> native;
    std::optional<service_provider_t> services;
    if (!location.actor_ref) {
        co_return;
    }
    const auto &actor = *location.actor_ref;
    const auto key =
      std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor)) + ":"
      + std::string (actor.actor_id ().value ());
    const auto blocked = co_await state->actor_transfer_coordinator->blocks_dispatch_async (key);
    const auto deactivated = co_await state->lane.run_task ([&] {
        // A lost claim races with a completed transfer: after this node hands the
        // actor to another node it records the newer generation and Message
        // Message Follow route. A loss notification for an older generation is stale
        // and must not erase that newer record.
        const auto recorded = state->actor_generations.find (key);
        if (recorded != state->actor_generations.end ()
            && recorded->second > actor.object_generation ()) {
            return false;
        }
        // ObjectGeneration alone cannot distinguish a returning incarnation
        // (A→B→A keeps the generation while the owner fences advance). While
        // a transfer for this Actor is in flight on this node, a location
        // loss can only refer to the superseded claim: the transfer commit
        // owns the record lifecycle, so the stale loss must not erase the
        // admission being established.
        if (blocked) {
            return false;
        }
        erase_actor_route_unlocked (*state, key);
        state->actor_created_keys.erase (key);
        state->actor_cleanups.insert_or_assign (
          key, detail::spot_node_builder_state_t::actor_cleanup_t{
                 actor.object_generation (), framework_error_kind_t::unavailable});
        state->erase_actor_instance (key);
        (void) state->dispatched_request_replies.erase_if ([&] (const auto &request_key) {
            return request_key.starts_with (actor_request_dedup_prefix (key));
        });
        native = state->native_node.lock ();
        services = state->root_services;
        return true;
    });
    if (deactivated) {
        const auto cleaned = co_await detail::cleanup_local_actor_resources (
          std::move (native), std::move (services), actor);
        cleaned.value ();
    }
}

struct actor_location_plan_t
{
    runtime::location_lifecycle_t *lifecycle = nullptr;
    std::shared_ptr<runtime::host::mesh_node_t> native_node;
    std::shared_ptr<runtime::host::spot_t> native_spot;
    std::string mesh_name;
    node_rid_t context_node_rid;
    spot_id_t spot_id;
    std::uint64_t membership_epoch = 0;
    bool attached = false;
};

actor_location_plan_t
capture_actor_location_plan (const std::shared_ptr<detail::spot_node_builder_state_t> &state,
                             const actor_ref_t &actor,
                             const detail::spot_context_state_t &context)
{
    return state->lane
      .run ([&] {
          actor_location_plan_t result;
          result.lifecycle = state->location_lifecycle;
          result.attached = context.node.get () == state.get ();
          if (!result.attached)
              return result;
          result.native_node = state->native_node.lock ();
          result.native_spot = context.native_spot.lock ();
          result.mesh_name = state->snapshot.name;
          result.context_node_rid = context.node_rid;
          result.spot_id = context.spot_id;
          const auto epoch =
            state->core_actor_membership_epochs.find (std::string (actor.actor_id ().value ()));
          if (epoch != state->core_actor_membership_epochs.end ())
              result.membership_epoch = epoch->second;
          return result;
      })
      .get ();
}

actor_location_t
materialize_actor_location (const actor_ref_t &actor, const actor_location_plan_t &plan, bool entry)
{
    return actor_location_t{
      .mesh_name = plan.mesh_name,
      .actor_id = std::string (actor.actor_id ().value ()),
      .actor_type =
        std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor)),
      .actor_ref = actor,
      .owner_node_rid = entry
                          ? zlink::routing_id_t::from (std::string (plan.context_node_rid.value ()))
                          : zlink::routing_id_t::from (std::string (actor.node_rid ().value ())),
      .owner_node_generation =
        plan.native_node ? plan.native_node->status ().lifecycle_generation () : 0,
      .spot_id = plan.spot_id,
      .spot_generation = plan.native_spot ? plan.native_spot->status ().lifecycle_generation () : 0,
      .spot_kind = entry ? zlink::spot_kind::entry : zlink::spot_kind::user,
      .membership_epoch = plan.membership_epoch};
}

result_t<void> claim_actor_location_before_activation (
  const std::shared_ptr<detail::spot_node_builder_state_t> &state,
  const actor_ref_t &committed,
  const detail::spot_context_state_t &context,
  bool &claimed,
  bool takeover = false)
{
    claimed = false;
    const auto plan = capture_actor_location_plan (state, committed, context);
    if (!plan.lifecycle) {
        return result_t<void>::success ();
    }
    if (!plan.attached) {
        return result_t<void>::failure (framework_error_kind_t::unavailable,
                                        "actor location claim raced Spot context teardown");
    }
    if (plan.lifecycle->owns_actor (
          actor_location_key_t{plan.mesh_name, std::string (committed.actor_id ().value ())})) {
        return result_t<void>::success ();
    }

    auto location = materialize_actor_location (committed, plan, false);
    const auto claim_result = plan.lifecycle->claim_actor (
      location,
      [weak_state = std::weak_ptr<detail::spot_node_builder_state_t> (state)] (
        const actor_location_t &lost) { deactivate_actor_location (weak_state, lost); },
      takeover);
    if (claim_result.status != location_write_status_t::stored) {
        return result_t<void>::failure (claim_result.status
                                            == location_write_status_t::rejected_conflict
                                          ? framework_error_kind_t::already_exists
                                          : framework_error_kind_t::internal_failure,
                                        "actor location claim failed");
    }
    claimed = true;
    return result_t<void>::success ();
}
} // namespace

namespace detail
{

std::uint64_t owner_node_generation (const detail::spot_context_state_t &context)
{
    if (context.node) {
        if (const auto native = context.node->native_node.lock ()) {
            return native->status ().lifecycle_generation ();
        }
    }
    return 0;
}

std::string actor_request_dedup_prefix (std::string_view actor_key)
{
    return std::to_string (actor_key.size ()) + ":" + std::string (actor_key);
}

framework_exception_t spot_application_failure (const result_t<zlink::message_t> &result)
{
    const auto application_error = [] (framework_error_kind_t kind, std::string message) {
        return detail::with_error_origin (framework_exception_t (kind, std::move (message)),
                                          detail::error_origin_t::application);
    };
    if (const auto *error = result.error ())
        return application_error (error->kind (), error->what ());
    try {
        std::rethrow_exception (result.exception ());
    }
    catch (const std::exception &error) {
        return application_error (framework_error_kind_t::internal_failure, error.what ());
    }
    catch (...) {
        return application_error (framework_error_kind_t::internal_failure,
                                  "Spot handler threw a non-standard exception");
    }
}

void report_spot_handler_completed (const std::shared_ptr<detail::spot_node_builder_state_t> &state,
                                    dispatch_message_kind_t message_kind,
                                    std::string_view packet_name,
                                    std::string_view spot_id,
                                    std::string_view correlation_id)
{
    const bool request = message_kind == dispatch_message_kind_t::request;
    report_spot_dispatch_trace (
      state, request ? message_flow_outcome_t::replied : message_flow_outcome_t::completed,
      dispatch_error_surface_t::spot_route,
      request ? dispatch_message_kind_t::response : message_kind, packet_name, {}, spot_id, {},
      correlation_id);
}

void report_actor_leave_failure (const std::shared_ptr<detail::spot_node_builder_state_t> &state,
                                 const result_t<void> &result,
                                 std::string_view spot_id,
                                 std::string_view actor_id,
                                 std::string_view transfer_id)
{
    if (result || !state
        || !detail::message_flow_tracer_t (state->dispatch)
              .enabled (message_flow_log_mode_t::errors))
        return;
    report_spot_dispatch_trace (
      state, message_flow_outcome_t::completed, dispatch_error_surface_t::spot_actor,
      dispatch_message_kind_t::control, "spot_actor_leave", {}, spot_id, actor_id, transfer_id,
      message_flow_result_t::failed, std::nullopt, "leave_failed", result.exception ());
}

void decrement_actor_count_unlocked (detail::spot_context_state_t &state)
{
    if (state.actor_count > 0) {
        state.actor_count--;
    }
}

void erase_actor_route_unlocked (detail::spot_node_builder_state_t &state, const std::string &key)
{
    state.actor_spot_ids.erase (key);
    state.actor_routes.erase (key);
    state.actor_generations.erase (key);
    state.actor_authority_fences.erase (key);
    state.native_actors.erase (key);
    auto coordinator = state.actor_transfer_coordinator;
    auto retirement = coordinator->retire_remote_join_seal_async (key);
    // The coordinator's FIFO owns seal retirement. Keep that owner alive
    // while unrelated work on this Spot lane continues.
    detail::observe_task_terminal (
      retirement, [coordinator = std::move (coordinator),
                   monitoring = state.monitoring] (const result_t<void> &terminal) {
          (void) coordinator;
          if (!terminal && monitoring && monitoring->runtime_failures)
              monitoring->runtime_failures->report_diagnostic (terminal.exception ());
      });
}

void deactivate_actor_location (std::weak_ptr<detail::spot_node_builder_state_t> weak_state,
                                const actor_location_t &location)
{
    auto pending = deactivate_actor_location_async (weak_state, location);
    detail::observe_task_completion (pending, [weak_state,
                                               location] (const result_t<void> &terminal) {
        report_actor_control_terminal (
          weak_state.lock (), terminal, {},
          location.actor_ref ? std::optional<std::string> (location.actor_ref->actor_id ().value ())
                             : std::nullopt);
    });
}

result_t<void> claim_pending_actor_location_before_activation (
  const std::shared_ptr<detail::spot_node_builder_state_t> &state,
  const actor_ref_t &source_actor,
  const spot_id_t &source_spot_id,
  const actor_ref_t &committed,
  const detail::spot_context_state_t &target,
  bool &claimed)
{
    claimed = false;
    const auto plan = capture_actor_location_plan (state, committed, target);
    if (!plan.lifecycle) {
        return result_t<void>::success ();
    }
    if (!plan.attached) {
        return result_t<void>::failure (framework_error_kind_t::unavailable,
                                        "pending actor location claim raced Spot context teardown");
    }
    const bool source_is_local =
      !source_actor.node_rid ().empty ()
      && source_actor.node_rid ().value () == plan.context_node_rid.value ();
    if (source_is_local
        && plan.lifecycle->owns_actor (
          actor_location_key_t{plan.mesh_name, std::string (committed.actor_id ().value ())})) {
        return result_t<void>::success ();
    }
    auto location = materialize_actor_location (committed, plan, false);
    location.actor_ref = source_actor;
    location.owner_node_rid =
      zlink::routing_id_t::from (std::string (source_actor.node_rid ().value ()));
    location.spot_id =
      source_spot_id.empty () ? std::string (source_actor.node_rid ().value ()) : source_spot_id;
    location.spot_kind = source_spot_id.empty () ? zlink::spot_kind::entry : zlink::spot_kind::user;
    const auto result = plan.lifecycle->claim_actor (
      std::move (location),
      [weak_state = std::weak_ptr<detail::spot_node_builder_state_t> (state)] (
        const actor_location_t &lost) { deactivate_actor_location (weak_state, lost); },
      true);
    if (result.status != location_write_status_t::stored) {
        return result_t<void>::failure (result.status == location_write_status_t::rejected_conflict
                                          ? framework_error_kind_t::already_exists
                                          : framework_error_kind_t::internal_failure,
                                        "pending actor location claim failed");
    }
    claimed = true;
    return result_t<void>::success ();
}

task_t<void> release_actor_location_async (std::shared_ptr<detail::spot_node_builder_state_t> state,
                                           actor_ref_t actor)
{
    if (!state || ::zlink::framework::detail::actor_ref_access_t::empty (actor)) {
        co_return;
    }
    auto [lifecycle, mesh_name] = co_await state->lane.run_task (
      [state] { return std::make_pair (state->location_lifecycle, state->snapshot.name); });
    if (!lifecycle)
        co_return;
    (void) co_await lifecycle->release_actor_async (
      actor_location_key_t{std::move (mesh_name), std::string (actor.actor_id ().value ())});
}

void release_actor_location (const std::shared_ptr<detail::spot_node_builder_state_t> &state,
                             const actor_ref_t &actor)
{
    release_actor_location_async (state, actor).result ().value ();
}

void report_actor_join_failure (const std::shared_ptr<spot_node_builder_state_t> &node,
                                const actor_ref_t &actor,
                                const spot_id_t &target_spot_id,
                                const std::string &transfer_id,
                                const result_t<void> &failure) noexcept
{
    detail::dispatch_error_reporter_t (node->dispatch).report_lazy ([&] {
        return message_dispatch_error_event_t{.surface = dispatch_error_surface_t::spot_actor,
                                              .message_kind =
                                                dispatch_message_kind_t::actor_request,
                                              .reason = dispatch_error_reason_t::handler_exception,
                                              .action = dispatch_error_action_t::drop,
                                              .packet_name = "JoinSpot",
                                              .spot_id = std::string (target_spot_id),
                                              .actor_id = std::string (actor.actor_id ().value ()),
                                              .correlation_id = transfer_id,
                                              .exception = failure.exception ()};
    });
}

task_t<bool> await_joined_callback (std::shared_ptr<spot_node_builder_state_t> node,
                                    actor_ref_t actor,
                                    spot_id_t target_spot_id,
                                    std::string transfer_id,
                                    task_t<void> joined)
{
    if (!co_await runtime::await_end (joined))
        co_return false;
    if (const auto &ended = detail::task_result_access_t::read (joined); !ended)
        report_actor_join_failure (node, actor, target_spot_id, transfer_id, ended);
    co_return true;
}

result_t<void>
update_actor_location_after_move (const std::shared_ptr<detail::spot_node_builder_state_t> &state,
                                  const actor_ref_t &actor,
                                  const detail::spot_context_state_t &context,
                                  bool entry)
{
    if (::zlink::framework::detail::actor_ref_access_t::empty (actor)) {
        return result_t<void>::success ();
    }
    //  Spot context teardown can detach `node` while a membership commit is
    //  still completing on another boundary. Building the location would
    //  dereference the detached pointer; report a typed lifecycle failure
    //  instead (spec 15 §3 — membership/lifecycle stay ordered on the Spot
    //  turn boundary; a detached context means that boundary has ended).
    const auto plan = capture_actor_location_plan (state, actor, context);
    if (!plan.lifecycle)
        return result_t<void>::success ();
    if (!plan.attached) {
        return result_t<void>::failure (
          framework_error_kind_t::unavailable,
          "actor committed location update raced Spot context teardown");
    }
    auto location = materialize_actor_location (actor, plan, entry);
    const auto tracked = plan.lifecycle->owns_actor (
      actor_location_key_t{plan.mesh_name, std::string (actor.actor_id ().value ())});
    const auto updated = plan.lifecycle->update_actor_location (std::move (location));
    if (updated.status != location_write_status_t::stored) {
        return result_t<void>::failure (framework_error_kind_t::internal_failure,
                                        "actor committed location update failed: status="
                                          + std::to_string (static_cast<int> (updated.status))
                                          + " tracked=" + (tracked ? "true" : "false"));
    }
    return result_t<void>::success ();
}

bool spot_node_runtime_t::stage_session_relocation_route (
  const std::string &transfer_id,
  std::vector<std::uint8_t> route,
  std::string actor_type,
  std::uint64_t target_owner_lease_generation)
{
    return _state->actor_transfer_coordinator->stage_session_relocation_route (
      transfer_id, std::move (route), std::move (actor_type), target_owner_lease_generation);
}

bool spot_node_runtime_t::commit_session_relocation_route_authority (
  const std::string &transfer_id,
  std::uint64_t previous_authority_owner_generation,
  std::uint64_t target_authority_owner_generation)
{
    return _state->actor_transfer_coordinator->commit_session_relocation_route_authority (
      transfer_id, previous_authority_owner_generation, target_authority_owner_generation);
}

bool spot_node_runtime_t::adopt_committed_actor_relocation_authority (
  const runtime::stateful::object_ref_t &target,
  std::uint64_t target_node_generation,
  std::uint64_t target_owner_lease_generation)
{
    if (target.kind != runtime::stateful::object_kind_t::actor || target.key.empty ()
        || target.object_generation == 0 || target.authority_owner_generation == 0
        || target.node_id.empty () || target_node_generation == 0
        || target_owner_lease_generation == 0)
        return false;

    return _state->lane
      .run ([&] {
          const auto type = _state->actor_types_by_id.find (target.key);
          if (type == _state->actor_types_by_id.end ())
              return false;
          const auto fence = _state->actor_authority_fences.find (type->second + ":" + target.key);
          if (fence == _state->actor_authority_fences.end ())
              return false;
          const auto target_node = zlink::routing_id_t::from (target.node_id).to_bytes ();
          auto &current = fence->second;
          if (current.actor_id != target.key
              || current.object_generation != target.object_generation
              || current.target_node_routing_id != target_node
              || current.target_node_generation != target_node_generation
              || current.authority_owner_generation > target.authority_owner_generation
              || (current.authority_owner_generation == target.authority_owner_generation
                  && current.owner_lease_generation != 0
                  && current.owner_lease_generation != target_owner_lease_generation)) {
              return false;
          }
          current.authority_owner_generation = target.authority_owner_generation;
          current.owner_lease_generation = target_owner_lease_generation;
          return true;
      })
      .get ();
}

task_t<bool> spot_node_runtime_t::activate_session_relocation_route (const std::string &transfer_id)
{
    const auto admission =
      _state->actor_transfer_coordinator->session_relocation_admission (transfer_id);
    if (!admission || admission->session_relocation_route.empty ())
        co_return false;
    runtime::protocol::session_relocation_route_t route;
    try {
        route =
          runtime::protocol::decode_session_relocation_route (admission->session_relocation_route);
    }
    catch (...) {
        co_return false;
    }
    if (route.route.action != runtime::protocol::session_relocation_route_action_t::commit
        || admission->session_relocation_committed_previous_authority_owner_generation == 0
        || admission->session_relocation_committed_target_authority_owner_generation
             <= admission->session_relocation_committed_previous_authority_owner_generation) {
        co_return false;
    }
    route.route.previous_authority_owner_generation =
      admission->session_relocation_committed_previous_authority_owner_generation;
    route.route.target_authority_owner_generation =
      admission->session_relocation_committed_target_authority_owner_generation;
    route.route.target_owner_lease_generation =
      admission->session_relocation_target_owner_lease_generation;
    const auto native = co_await native_node_async ();
    if (!native)
        co_return false;
    co_return co_await native->route_session_remote (
      zlink::routing_id_t::from (route.session_owner_node_routing_id), std::move (route));
}

std::optional<std::string> spot_node_runtime_t::resolve_actor_type (std::string_view actor_id) const
{
    return _state->lane
      .run ([&] () -> std::optional<std::string> {
          const auto found = _state->actor_types_by_id.find (std::string (actor_id));
          if (found == _state->actor_types_by_id.end ())
              return std::nullopt;
          return found->second;
      })
      .get ();
}

task_t<std::optional<std::uint64_t>>
spot_node_runtime_t::resolve_actor_membership_epoch (std::string actor_id) const
{
    return _state->lane.run_task (
      [state = _state, actor_id = std::move (actor_id)] () -> std::optional<std::uint64_t> {
          const auto found = state->core_actor_membership_epochs.find (actor_id);
          if (found == state->core_actor_membership_epochs.end ())
              return std::nullopt;
          return found->second;
      });
}

actor_context_t spot_node_runtime_t::default_actor_context ()
{
    return actor_context_t{};
}

void spot_node_runtime_t::set_message_follow_duration (std::chrono::milliseconds duration)
{
    _state->lane.run ([&] { _state->message_follow_duration = duration; }).get ();
}

void spot_node_runtime_t::bind_relocation_store (
  std::shared_ptr<runtime::stateful::relocation_store_port_t> store)
{
    _state->lane.run ([&] { _state->relocation_store = std::move (store); }).get ();
}

void spot_node_runtime_t::bind_relocation_authority (
  std::shared_ptr<runtime::stateful::authority_relocation_port_t> authority)
{
    _state->lane.run ([&] { _state->relocation_authority = std::move (authority); }).get ();
}

void spot_node_runtime_t::record_actor_spot (const actor_ref_t &actor_ref, spot_id_t spot_id)
{
    _state->lane
      .run ([&] {
          const auto key = actor_key (actor_ref);
          auto name = spot_name_for_unlocked (spot_id).value_or ("");
          detail::record_actor_route_unlocked (
            *_state, key,
            spot_route_t{
              node_rid_t::from_string (detail::effective_spot_node_rid (_state->snapshot)),
              std::move (spot_id), std::move (name)},
            actor_ref.object_generation ());
      })
      .get ();
}

std::optional<spot_route_t> spot_node_runtime_t::actor_route (const actor_ref_t &actor_ref) const
{
    return _state->lane.run_sync ([&] () -> std::optional<spot_route_t> {
        const auto found = _state->actor_routes.find (actor_key (actor_ref));
        if (found == _state->actor_routes.end ()) {
            return std::nullopt;
        }
        return found->second;
    });
}

void spot_node_runtime_t::record_actor_route (const actor_ref_t &actor_ref, spot_route_t route)
{
    _state->lane
      .run ([&] {
          const auto key = actor_key (actor_ref);
          detail::record_actor_route_unlocked (*_state, key, std::move (route),
                                               actor_ref.object_generation ());
      })
      .get ();
}

std::optional<actor_ref_t>
spot_node_runtime_t::current_actor_ref (const actor_ref_t &actor_ref) const
{
    return _state->lane.run_sync ([&] () -> std::optional<actor_ref_t> {
        const auto key = actor_key (actor_ref);
        const auto found = _state->actor_generations.find (key);
        if (found == _state->actor_generations.end ()) {
            return std::nullopt;
        }
        // The recorded location can be this node's own local spot, or (after a
        // relocation this node followed away, e.g. a Message Follow route) a
        // route naming the remote current owner; report whichever this node
        // actually knows rather than always claiming local ownership.
        auto node_rid_value = detail::effective_spot_node_rid (_state->snapshot);
        if (const auto routed = _state->actor_routes.find (key);
            routed != _state->actor_routes.end ()) {
            node_rid_value = std::string (routed->second.node_rid.value ());
        }
        return ::zlink::framework::detail::actor_ref_access_t::make (
          node_rid_t::from_string (node_rid_value),
          std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)),
          std::string (actor_ref.actor_id ().value ()), found->second);
    });
}

task_t<bool> spot_node_runtime_t::prepare_store_ready (runtime::stateful::object_ref_t object)
{
    const auto state = _state;
    auto target = co_await state->lane.run_task ([state, &object] {
        return std::make_pair (spot_node_runtime_t (state).execution_queue_on_lane (object),
                               state->native_node.lock ());
    });
    if (!target.first)
        co_return false;
    if (target.second)
        co_await target.second->objects ().bind_execution_gate (object, target.first);
    co_return true;
}

task_t<void>
spot_node_runtime_t::move_actor_execution (actor_ref_t actor,
                                           std::shared_ptr<spot_context_state_t> source,
                                           std::shared_ptr<spot_context_state_t> target)
{
    struct move_t
    {
        std::shared_ptr<runtime::host::mesh_node_t> native;
        std::shared_ptr<runtime::serial_execution_queue_t> source;
        std::shared_ptr<runtime::serial_execution_queue_t> target;
    };
    const auto state = _state;
    auto move = co_await state->lane.run_task ([&] {
        move_t result;
        if (!state->location_lifecycle || !source->spot_serial_executor)
            return result;
        const auto key = actor_key (actor);
        const auto current = source->spot_serial_executor->find_actor_executor (key);
        const auto next = target->ensure_spot_serial_executor ();
        if (!current || !next)
            return result;
        result.native = state->native_node.lock ();
        result.source = current->queue ();
        result.target = next->actor_executor (key)->queue ();
        return result;
    });
    if (!move.native || move.source == move.target)
        co_return;
    co_await move.native->objects ().move_execution_gate (
      {runtime::stateful::object_kind_t::actor, std::string (actor.actor_id ().value ()),
       actor.object_generation (), 0, target->mesh_name, std::string (target->node_rid.value ())},
      std::move (move.source), std::move (move.target));
}

std::shared_ptr<runtime::serial_execution_queue_t>
spot_node_runtime_t::execution_queue_on_lane (const runtime::stateful::object_ref_t &object)
{
    assert (_state->lane.is_on_lane ());
    const bool actor = object.kind == runtime::stateful::object_kind_t::actor;
    auto context = _state->spot_contexts_by_id.end ();
    std::string key;
    if (actor) {
        const auto type = _state->actor_types_by_id.find (object.key);
        if (type == _state->actor_types_by_id.end ())
            return {};
        key = actor_key (type->second, object.key);
        const auto member = _state->actor_spot_ids.find (key);
        const auto generation = _state->actor_generations.find (key);
        if (member == _state->actor_spot_ids.end ()
            || generation == _state->actor_generations.end ()
            || generation->second != object.object_generation)
            return {};
        context = _state->spot_contexts_by_id.find (std::string (member->second));
    } else {
        context = _state->spot_contexts_by_id.find (object.key);
    }
    if (context == _state->spot_contexts_by_id.end () || !context->second._state)
        return {};
    const auto spot = context->second._state;
    if (!actor
        && (spot->object_generation != object.object_generation
            || spot->authority_owner_generation != object.authority_owner_generation))
        return {};
    if (spot->mesh_name != object.mesh_name || spot->node_rid.value () != object.node_id)
        return {};
    // A Spot or Actor in transition keeps its queue; the queue itself knows about the transition.
    if (spot->closed)
        return {};
    if (actor) {
        const auto fence = _state->actor_authority_fences.find (key);
        if (fence != _state->actor_authority_fences.end ()
            && fence->second.authority_owner_generation != object.authority_owner_generation)
            return {};
    }
    const auto executor = spot->ensure_spot_serial_executor ();
    return executor ? (actor ? executor->actor_executor (key)->queue () : executor->spot_queue ())
                    : std::shared_ptr<runtime::serial_execution_queue_t>{};
}

void spot_node_runtime_t::bind_location_lifecycle (runtime::location_lifecycle_t &lifecycle)
{
    _state->lane
      .run ([&] {
          _state->location_lifecycle = &lifecycle;
          _state->discarded_authority_cleanup =
            lifecycle.execution_runtime ().discarded_authority_cleanup ();
      })
      .get ();
}

void spot_node_runtime_t::discard_lost_executions ()
{
    const auto state = _state;
    // Callers run on an object or node lane, which the discard enters itself.
    const auto submitted = state->worker_executor->try_submit_internal ([state] {
        spot_node_runtime_t (state).request_location_execution_discard ([] (const auto &queue) {
            using status_t = runtime::serial_execution_queue_t::execution_status_t;
            return queue.execution_status () == status_t::ownership_lost ? status_t::ownership_lost
                                                                         : status_t::allowed;
        });
    });
    if (!submitted)
        report_spot_close_diagnostic (
          state, {}, "location_discard_rejected",
          std::make_exception_ptr (detail::make_framework_origin_exception (
            framework_error_kind_t::shutting_down, "Local discard executor is closed")));
}

void spot_node_runtime_t::observe_location_authority (authority_key_t key,
                                                      authority_snapshot_t snapshot,
                                                      std::string expected_owner)
{
    const auto state = _state;
    state->lane.try_post ([state, key = std::move (key), snapshot = std::move (snapshot),
                           expected_owner = std::move (expected_owner)] {
        const auto identity = runtime::authority_key_codec_detail::decode_authority_key (key.value);
        const auto native = state->native_node.lock ();
        if (!identity || !native)
            return;
        runtime::stateful::object_ref_t observed{
          identity->kind == 'a' ? runtime::stateful::object_kind_t::actor
          : snapshot.allocation.object_kind == placement_object_kind_t::instance_spot
            ? runtime::stateful::object_kind_t::instance_spot
            : runtime::stateful::object_kind_t::user_spot,
          identity->object_id,
          snapshot.object_generation,
          snapshot.authority_owner_generation,
          snapshot.allocation.target.mesh_name,
          std::string (snapshot.allocation.target.node_rid.value ())};
        auto fenced = native->objects ().fence_location_authority (
          std::move (observed), snapshot.owner.owner_id == expected_owner);
        detail::observe_task_terminal (fenced, [state, native] (const result_t<bool> &result) {
            if (!result) {
                report_spot_close_diagnostic (state, {}, "location_fence_failed",
                                              result.exception ());
                return;
            }
            if (result.value ())
                spot_node_runtime_t (state).discard_lost_executions ();
        });
    });
}

void spot_node_runtime_t::resume_location_execution ()
{
    const auto state = _state;
    state->lane.try_post ([state] {
        for (const auto &[_, context] : state->spot_contexts_by_id) {
            const auto spot = context._state;
            if (!spot || !spot->spot_serial_executor)
                continue;
            spot->spot_serial_executor->execution_operation_changed ();
            for (const auto &timer : spot->timers) {
                bool pending;
                {
                    std::lock_guard lock (timer->mutex);
                    pending = !timer->disposed && !timer->pending_fire && !timer->running
                              && timer->pending_fire_count != 0;
                }
                if (pending)
                    timer_runtime_t::post_fire_count (spot, timer, timer->serial_queue, 0);
            }
        }
    });
}

} // namespace detail

} // namespace zlink::framework
