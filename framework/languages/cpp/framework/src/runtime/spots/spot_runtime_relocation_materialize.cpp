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

namespace service = runtime::host;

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
} // namespace

namespace detail
{

namespace
{
std::optional<runtime::stateful::actor_relocation_spot_t>
actor_relocation_target_spot_on_lane (const spot_node_builder_state_t &state,
                                      const spot_id_t *admitted_spot,
                                      std::uint64_t admitted_generation)
{
    std::string spot_id;
    if (admitted_spot) {
        spot_id = *admitted_spot;
    } else {
        if (!state.snapshot.entry_spot_name)
            return std::nullopt;
        const auto entry = state.spot_ids_by_name.find (*state.snapshot.entry_spot_name);
        if (entry == state.spot_ids_by_name.end ())
            return std::nullopt;
        spot_id = entry->second;
    }
    const auto found = state.spot_contexts_by_id.find (spot_id);
    if (found == state.spot_contexts_by_id.end ())
        return std::nullopt;
    const auto context = spot_context_access_t::state (found->second);
    if (!context || !context->spot_instance)
        return std::nullopt;
    const auto &spot = *context;
    const auto kind = spot.is_entry_spot () ? runtime::actor_authority_spot_kind_t::entry
                                            : runtime::actor_authority_spot_kind_t::user;
    if (admitted_spot)
        return runtime::stateful::actor_relocation_spot_t{std::move (spot_id), admitted_generation,
                                                          kind};

    // Entry Spot authority uses the MeshNode lifecycle generation.
    const auto native_node = state.native_node.lock ();
    return runtime::stateful::actor_relocation_spot_t{
      std::move (spot_id),
      native_node ? native_node->status ().lifecycle_generation () : spot.object_generation, kind};
}
} // namespace

std::optional<runtime::stateful::actor_relocation_spot_t>
spot_node_runtime_t::actor_relocation_target_spot (
  const runtime::stateful::object_ref_t &target,
  const runtime::protocol::relocation_prepare_t &prepare) const
{
    if (target.kind != runtime::stateful::object_kind_t::actor)
        return std::nullopt;
    const auto pending = _state->actor_transfer_coordinator->admission (
      runtime::protocol::actor_join_handoff_id (prepare.relocation));
    return _state->lane
      .run ([&] {
          return pending && pending->canonical_application_join
                   ? actor_relocation_target_spot_on_lane (*_state, &pending->target_spot_id,
                                                           pending->target_spot_generation)
                   : actor_relocation_target_spot_on_lane (*_state, nullptr, 0);
      })
      .get ();
}

task_t<bool> spot_node_runtime_t::materialize_relocation_state (
  const runtime::stateful::frozen_object_state_t &frozen,
  const runtime::stateful::object_ref_t &target,
  const std::optional<runtime::stateful::object_ref_t> &target_spot,
  std::stop_token cancellation)
{
    return materialize_relocation_state_in (spot_node_runtime_t (_state), frozen, target,
                                            target_spot, std::move (cancellation));
}

task_t<bool> spot_node_runtime_t::materialize_relocation_state_in (
  spot_node_runtime_t self,
  runtime::stateful::frozen_object_state_t frozen,
  runtime::stateful::object_ref_t target,
  std::optional<runtime::stateful::object_ref_t> target_spot,
  std::stop_token cancellation)
{
    if (target.kind != runtime::stateful::object_kind_t::actor)
        co_return co_await self.restore_spot_relocation_state (frozen, target, cancellation);

    // MeshNode §5.1: a standalone Actor Restore holds one activation admission until the
    // target commit or abort. An Actor restored into a Spot whose own Restore holds an
    // admission belongs to that Spot's Restore.
    auto &admission = *self._state->activation_admission;
    if (target_spot && admission.holds (activation_admission_t::spot_key (target_spot->key)))
        co_return co_await self.materialize_actor_relocation_state (
          std::move (frozen), std::move (target), std::move (target_spot), cancellation);
    const auto admission_key = activation_admission_t::actor_key (target.key);
    if (!admission.try_enter (admission_key))
        co_return false;
    bool materialized = false;
    try {
        materialized = co_await self.materialize_actor_relocation_state (
          std::move (frozen), std::move (target), std::move (target_spot), cancellation);
    }
    catch (...) {
        admission.leave (admission_key);
        throw;
    }
    if (!materialized)
        admission.leave (admission_key);
    co_return materialized;
}

task_t<bool> spot_node_runtime_t::materialize_actor_relocation_state (
  runtime::stateful::frozen_object_state_t frozen,
  runtime::stateful::object_ref_t target,
  std::optional<runtime::stateful::object_ref_t> target_spot,
  std::stop_token cancellation)
{
    detail::spot_node_builder_state_t::actor_factory_registration_t factory;
    std::shared_ptr<spot_context_state_t> context;
    actor_gateway_runtime_t *actor_gateway = nullptr;
    std::optional<std::string> join_recovery_identity;
    runtime::stateful::object_ref_t resolved_target_spot;
    std::optional<service_provider_t> root_services;
    const auto preparation_result = co_await _state->lane.run_task ([&] () -> std::optional<bool> {
        // A single-Actor relocation unit (e.g. an Entry Spot Actor moving
        // alone) never carries a Spot on the wire (spec 28: the Entry Spot
        // is already present on the target node). Resolve this node's own
        // local Entry Spot as the target Spot in that case, the same way
        // the join path does.
        const auto actor_key_value = frozen.stable_type + ":" + target.key;
        const auto join_recovery = _state->actor_join_relocation_recoveries.find (actor_key_value);
        if (join_recovery != _state->actor_join_relocation_recoveries.end ())
            join_recovery_identity = join_recovery->second.handoff_id;
        if (target_spot) {
            if (target_spot->kind != runtime::stateful::object_kind_t::user_spot)
                return false;
            resolved_target_spot = *target_spot;
        } else {
            const auto membership = join_recovery_identity
                                      ? actor_relocation_target_spot_on_lane (
                                          *_state, &join_recovery->second.target_spot_id,
                                          join_recovery->second.target_spot_generation)
                                      : actor_relocation_target_spot_on_lane (*_state, nullptr, 0);
            if (!membership) {
                return std::make_optional (
                  !join_recovery_identity && !_state->snapshot.entry_spot_name
                  && !_state->actor_factories.contains (frozen.stable_type));
            }
            resolved_target_spot =
              runtime::stateful::object_ref_t{runtime::stateful::object_kind_t::user_spot,
                                              membership->id,
                                              membership->generation,
                                              0,
                                              target.mesh_name,
                                              target.node_id};
        }
        if (join_recovery_identity) {
            if (resolved_target_spot.key != std::string (join_recovery->second.target_spot_id)
                || resolved_target_spot.object_generation
                     != join_recovery->second.target_spot_generation) {
                return false;
            }
        }
        return std::nullopt;
    });
    if (preparation_result)
        co_return *preparation_result;
    const auto prepared = co_await _state->lane.run_task ([&] {
        if (join_recovery_identity) {
            const auto current =
              _state->actor_join_relocation_recoveries.find (frozen.stable_type + ":" + target.key);
            if (current == _state->actor_join_relocation_recoveries.end ()
                || current->second.handoff_id != *join_recovery_identity)
                return false;
        }
        const auto configured = _state->actor_factories.find (frozen.stable_type);
        const auto found_context = _state->spot_contexts_by_id.find (resolved_target_spot.key);
        if (configured == _state->actor_factories.end ()
            || found_context == _state->spot_contexts_by_id.end () || !found_context->second._state
            || !found_context->second._state->spot_instance)
            return false;
        factory = configured->second;
        context = found_context->second._state;
        root_services = _state->root_services;
        return true;
    });
    if (!prepared || cancellation.stop_requested ())
        co_return false;
    if (root_services)
        actor_gateway = &root_services->get_required<actor_gateway_runtime_t> ();

    if (frozen.application_state.size () > max_spot_relocation_state_bytes)
        co_return false;
    if (factory.relocation.kind == detail::factory_relocation_kind_t::disabled
        || factory.relocation.kind == detail::factory_relocation_kind_t::unspecified)
        co_return false;
    if (factory.relocation.kind == detail::factory_relocation_kind_t::recreate
        && !frozen.application_state.empty ())
        co_return false;
    if (factory.relocation.kind == detail::factory_relocation_kind_t::preserve_state
        && !factory.restore)
        co_return false;

    const auto committed = ::zlink::framework::detail::actor_ref_access_t::make (
      node_rid_t::from_string (target.node_id), frozen.stable_type, target.key,
      target.object_generation);
    actor_gateway_runtime_t local_actor_gateway;
    auto actor_context = actor_gateway != nullptr ? actor_gateway->actor_context (committed)
                                                  : local_actor_gateway.actor_context (committed);
    std::shared_ptr<void> actor;
    try {
        actor = factory.create_context_instance
                  ? factory.create_context_instance (std::move (actor_context))
                  : factory.create_instance (target.key);
        if (actor && !factory.create_context_instance && factory.configure_instance)
            factory.configure_instance (actor.get (), committed, &actor_context);
        if (!actor)
            co_return false;
        if (factory.relocation.kind == detail::factory_relocation_kind_t::preserve_state) {
            std::vector<std::byte> payload;
            payload.reserve (frozen.application_state.size ());
            for (const auto value : frozen.application_state)
                payload.push_back (static_cast<std::byte> (value));
            // A failed restore throws here and ends the materialization below.
            co_await factory.restore (actor.get (), std::move (payload), cancellation);
        }
    }
    catch (...) {
        co_return false;
    }

    std::function<result_t<void> (const actor_ref_t &)> update_registry;
    const auto key = actor_key (committed);
    const auto target_native_node = _state->lane
                                      .run ([&] {
                                          return context->node
                                                   ? context->node->native_node.lock ()
                                                   : std::shared_ptr<service::mesh_node_t>{};
                                      })
                                      .get ();
    const auto target_node_generation =
      target_native_node ? target_native_node->status ().lifecycle_generation () : 0;
    const auto installed =
      _state->lane
        .run ([&] {
            const auto found_context = _state->spot_contexts_by_id.find (resolved_target_spot.key);
            const auto existing_actor = _state->actor_instances.find (key);
            if (existing_actor != _state->actor_instances.end ()
                || _state->actor_spot_ids.contains (key)) {
                const auto generation = _state->actor_generations.find (key);
                if (_state->actor_authority_fences.contains (key)
                    || generation == _state->actor_generations.end ()
                    || generation->second != frozen.owner.object_generation)
                    return false;
                // Message Follow caches the next hop, which can differ from the current source.
                if (existing_actor != _state->actor_instances.end ()) {
                    const auto route = _state->actor_routes.find (key);
                    if (route == _state->actor_routes.end ()
                        || route->second.node_rid.value () != frozen.owner.node_id)
                        return false;
                    detail::erase_actor_instance_index_unlocked (*_state, frozen.stable_type,
                                                                 target.key);
                    _state->actor_instances.erase (existing_actor);
                }
                erase_actor_route_unlocked (*_state, key);
            }
            if (found_context == _state->spot_contexts_by_id.end ()
                || found_context->second._state.get () != context.get ()
                || _state->actor_instances.contains (key)
                || _state->actor_spot_ids.contains (key)) {
                return false;
            }
            const auto found_admission = context->actor_admissions.find (factory.actor_type);
            if (found_admission == context->actor_admissions.end ())
                return false;
            detail::record_actor_instance_index_unlocked (*_state, committed, actor.get ());
            _state->actor_instances.emplace (key, actor);
            _state->actor_types_by_id.insert_or_assign (target.key, frozen.stable_type);
            _state->destroyed_actor_keys.erase (key);
            detail::record_actor_context_route_unlocked (*_state, key, target.node_id, *context,
                                                         committed.object_generation ());
            const auto staged_fence = runtime::protocol::actor_route_fence_t{
              target.key,
              target.object_generation,
              zlink::routing_id_t::from (target.node_id).to_bytes (),
              target_node_generation,
              target.authority_owner_generation,
              0};
            const auto current_fence = _state->actor_authority_fences.find (key);
            const bool current_is_newer_same_target =
              current_fence != _state->actor_authority_fences.end ()
              && current_fence->second.actor_id == staged_fence.actor_id
              && current_fence->second.object_generation == staged_fence.object_generation
              && current_fence->second.target_node_routing_id == staged_fence.target_node_routing_id
              && current_fence->second.target_node_generation == staged_fence.target_node_generation
              && (current_fence->second.authority_owner_generation
                    > staged_fence.authority_owner_generation
                  || (current_fence->second.authority_owner_generation
                        == staged_fence.authority_owner_generation
                      && current_fence->second.owner_lease_generation != 0));
            if (!current_is_newer_same_target)
                _state->actor_authority_fences.insert_or_assign (key, staged_fence);
            if (const auto coordinator = context->ensure_spot_serial_executor ())
                (void) coordinator->ensure_actor_queue (key);
            update_registry = _state->update_actor_registry_ref;
            return true;
        })
        .get ();
    if (!installed)
        co_return false;

    auto updated = result_t<void>::success ();
    try {
        if (update_registry)
            updated = update_registry (committed);
    }
    catch (...) {
        updated = detail::current_exception_result<void> ();
    }
    if (!updated) {
        std::vector<runtime::stateful::object_ref_t> aborted_targets{target};
        co_await abort_relocation_materialization_async (std::move (aborted_targets));
        co_return false;
    }
    co_return true;
}

} // namespace detail

} // namespace zlink::framework
