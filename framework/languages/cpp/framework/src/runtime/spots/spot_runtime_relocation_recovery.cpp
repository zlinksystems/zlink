/* SPDX-License-Identifier: Elastic-2.0 */

#include "spot_runtime_internal.hpp"
#include "runtime/host/host_relocation_test_probe.hpp"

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
#include "runtime/protocol/actor_join_recovery_record.hpp"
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
} // namespace

namespace detail
{

task_t<std::optional<result_t<void>>> spot_node_runtime_t::validate_actor_join_relocation_prepare (
  const runtime::protocol::relocation_prepare_t &prepare,
  std::chrono::steady_clock::time_point received_at,
  std::chrono::steady_clock::time_point deadline,
  std::shared_ptr<task_completion_source_t<void>> ready) const
{
    const auto state = _state;
    if (prepare.object.kind != runtime::protocol::relocation_object_kind_t::actor)
        co_return std::nullopt;
    const auto handoff_id = runtime::protocol::actor_join_handoff_id (prepare.relocation);
    const auto coordinator = state->actor_transfer_coordinator;
    const auto admission = co_await coordinator->admission_async (handoff_id);
    if (!admission || !admission->canonical_application_join)
        co_return std::nullopt;
    struct validation_projection_t
    {
        std::shared_ptr<runtime::host::mesh_node_t> native_node;
        bool matches = false;
    };
    const auto projection = co_await state->lane.run_task ([&] {
        validation_projection_t result;
        const auto target_context =
          state->spot_contexts_by_id.find (std::string (admission->target_spot_id));
        if (target_context == state->spot_contexts_by_id.end () || !target_context->second._state)
            return result;
        const auto &target = *target_context->second._state;
        if (target.node)
            result.native_node = target.node->native_node.lock ();
        const auto source_node =
          zlink::routing_id_t::from (std::string (admission->source_actor.node_rid ().value ()))
            .to_bytes ();
        const auto local_node = state->snapshot.routing_id ? state->snapshot.routing_id->to_bytes ()
                                                           : std::vector<std::uint8_t>{};
        result.matches =
          !local_node.empty () && !target.is_instance_spot ()
          && (target.is_entry_spot () ? prepare.target.target_node_generation
                                      : target.object_generation)
               == admission->target_spot_generation
          && prepare.object.object_id == admission->source_actor.actor_id ().value ()
          && prepare.object.object_generation == admission->source_actor.object_generation ()
          && prepare.object.expected_authority_owner_generation
               == admission->source_actor_authority_owner_generation
          && prepare.source_node_routing_id == source_node
          && prepare.source_node_generation == admission->source_node_generation
          && prepare.coordinator.node_routing_id == source_node
          && prepare.coordinator.node_generation == admission->source_node_generation
          && prepare.coordinator.lease_generation == admission->source_owner_lease_generation
          && prepare.target.target_node_routing_id == local_node;
        return result;
    });
    const auto target_node_generation =
      projection.native_node ? projection.native_node->status ().lifecycle_generation () : 0;
    if (!projection.matches || prepare.target.target_node_generation != target_node_generation)
        co_return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                           "Actor Join Restore does not match its preparation");

    if (ready) {
        auto taken = co_await coordinator->take_join_preparation_async (
          handoff_id, admission->reservation_token, received_at, deadline);
        if (!taken)
            co_return taken;

        // Failed assembly also releases a preparation that never installed recovery.
        auto completion = ready->task ();
        detail::observe_task_terminal (completion, [weak = std::weak_ptr (state),
                                                    handoff_id] (const result_t<void> &result) {
            if (result)
                return;
            if (const auto node = weak.lock ()) {
                const auto discard = [] (std::shared_ptr<spot_node_builder_state_t> node,
                                         std::string handoff) -> task_t<void> {
                    auto discarded =
                      co_await node->actor_transfer_coordinator->fail_commit_async (handoff, false);
                    if (discarded)
                        co_await fail_handoff_backlog (node, std::move (*discarded));
                };
                auto cleanup = discard (node, handoff_id);
                detail::observe_task_terminal (cleanup, [node] (const result_t<void> &done) {
                    if (!done)
                        node->runtime_failures ()->report (done.exception ());
                });
            }
        });
    }
    co_return result_t<void>::success ();
}

task_t<bool> spot_node_runtime_t::consume_actor_join_recovery_async (
  runtime::stateful::frozen_object_state_t &frozen,
  runtime::stateful::object_ref_t target,
  runtime::protocol::relocation_prepare_t prepare,
  std::chrono::steady_clock::time_point deadline,
  std::stop_token cancellation)
{
    const auto consume =
      [] (spot_node_runtime_t self, runtime::stateful::frozen_object_state_t &frozen,
          runtime::stateful::object_ref_t target, runtime::protocol::relocation_prepare_t prepare,
          std::chrono::steady_clock::time_point deadline,
          std::stop_token cancellation) -> task_t<bool> {
        const auto rejected = [] (framework_error_kind_t kind =
                                    framework_error_kind_t::protocol_error) {
            return framework_exception_t (kind,
                                          "Actor Join relocation preparation is stale or invalid");
        };
        std::shared_ptr<const runtime::protocol::actor_join_recovery_record_t> recovery;
        auto recovery_record = frozen.pending_application.end ();
        try {
            for (auto current = frozen.pending_application.begin ();
                 current != frozen.pending_application.end (); ++current) {
                if (current->frozen_record
                      ? !current->frozen_record->record.body ().has_join_relocation_saved_work ()
                      : current->payload.empty ())
                    continue;
                const auto canonical =
                  current->frozen_record
                    ? runtime::protocol::project_saved_record (*current->frozen_record)
                    : runtime::protocol::decode_frozen_record (current->payload);
                auto decoded = runtime::protocol::decode_actor_join_recovery_saved_work (canonical);
                if (!decoded)
                    continue;
                if (recovery)
                    throw rejected ();
                recovery = std::move (decoded);
                recovery_record = current;
            }
        }
        catch (...) {
            throw rejected ();
        }
        const auto key = frozen.stable_type + ":" + target.key;
        const auto handoff = runtime::protocol::actor_join_handoff_id (prepare.relocation);
        const auto state = self._state;
        const auto coordinator = state->actor_transfer_coordinator;
        std::optional<pending_actor_admission_t> admission;
        if (!recovery) {
            // A canonical Join must carry the durable recovery record.
            const auto join_prepare =
              co_await self.validate_actor_join_relocation_prepare (prepare);
            if (join_prepare)
                throw rejected ();
        } else {
            admission = co_await coordinator->admission_async (handoff);
            if (!admission)
                throw rejected (framework_error_kind_t::unavailable);
        }
        bool valid = true;
        if (recovery)
            valid = co_await state->lane.run_task ([&] {
                const auto &metadata = recovery->payload.metadata ();
                const auto &body = recovery->header.body ().join_relocation_saved_work ();
                const auto &wire_coordinator = metadata.coordinator ();
                const auto local_node = self._state->snapshot.routing_id
                                          ? self._state->snapshot.routing_id->to_bytes ()
                                          : std::vector<std::uint8_t>{};
                const auto valid =
                  admission && !local_node.empty ()
                  && runtime::protocol::relocation_id_t{body.relocation ().high (),
                                                        body.relocation ().low ()}
                       == prepare.relocation
                  && wire_coordinator.coordinator_owner_id () == prepare.coordinator.owner_id
                  && wire_coordinator.coordinator_lease_generation ()
                       == prepare.coordinator.lease_generation
                  && wire_coordinator.coordinator_node_generation ()
                       == prepare.coordinator.node_generation
                  && wire_coordinator.coordinator_node_rid ()
                       == std::string (prepare.coordinator.node_routing_id.begin (),
                                       prepare.coordinator.node_routing_id.end ())
                  && wire_coordinator.expected_authority_store_version ()
                       == prepare.coordinator.expected_authority_store_version
                  && runtime::protocol::actor_join_handoff_id (
                       {body.handoff_id ().high (), body.handoff_id ().low ()})
                       == handoff
                  && metadata.actor_id () == frozen.owner.key
                  && metadata.actor_type () == frozen.stable_type
                  && metadata.actor_generation () == frozen.owner.object_generation
                  && metadata.actor_authority_owner_generation ()
                       == frozen.owner.authority_owner_generation
                  && metadata.target_authority_owner_generation ()
                       == metadata.actor_authority_owner_generation ()
                  && target.key == metadata.actor_id ()
                  && target.object_generation == metadata.actor_generation ()
                  && target.authority_owner_generation == frozen.owner.authority_owner_generation
                  && metadata.target_node_rid ()
                       == std::string (local_node.begin (), local_node.end ())
                  && metadata.target_node_generation () == prepare.target.target_node_generation
                  && metadata.target_spot_id () == std::string (admission->target_spot_id)
                  && metadata.target_spot_generation () == admission->target_spot_generation
                  && metadata.target_spot_authority_owner_generation ()
                       == admission->target_spot_authority_owner_generation
                  && metadata.reservation_token () == admission->reservation_token
                  && metadata.reserved_payload_bytes () == admission->reserved_payload_bytes
                  && metadata.actor_node_generation () == admission->source_node_generation
                  && metadata.expected_owner_lease_generation ()
                       == admission->source_owner_lease_generation;
                return valid;
            });
        if (!valid)
            throw rejected ();

        auto completed = co_await runtime::observe_until (
          coordinator->wait_for_source_completion (
            key,
            [state, key, owner = frozen.owner] {
                return state->lane.run_task ([state, key, owner] {
                    const auto &cleanups = state->pending_remote_source_cleanups;
                    // Earlier entries may hold a completed waiter until they submit OnLeave.
                    const auto cleanup =
                      std::find_if (cleanups.rbegin (), cleanups.rend (), [&] (const auto &entry) {
                          return entry.close_completion && actor_key (entry.source_actor) == key
                                 && entry.source_fence.object_generation == owner.object_generation
                                 && entry.source_fence.authority_owner_generation
                                      < owner.authority_owner_generation;
                      });
                    return cleanup == cleanups.rend () ? std::shared_ptr<lane_completion_waiter_t>{}
                                                       : cleanup->close_completion;
                });
            }),
          deadline, cancellation);
        completed.value ();
        if (!recovery)
            co_return false;

        const auto verify_target = [&] {
            const auto selected =
              self.find_active_remote_actor_join_target_on_lane (admission->target_spot_id);
            const auto &spot = *selected.value ();
            if (!spot.is_entry_spot ()
                && spot.object_generation != admission->target_spot_generation) {
                throw framework_exception_t (
                  framework_error_kind_t::unavailable,
                  "Actor Join target Spot generation changed before Restore");
            }
        };
        co_await state->lane.run_task (verify_target);

        const auto &metadata = recovery->payload.metadata ();
        const auto &body = recovery->header.body ().join_relocation_saved_work ();
        const auto &source = recovery->header.source ().case_1 ();
        std::uint64_t prior_spot_generation = 0;
        std::exception_ptr source_leave_resolution_failure;
        try {
            const auto resolved = co_await self.resolve_spot_version (
              zlink::routing_id_t::from (source.source_node_rid ()),
              spot_id_t (metadata.source_spot_id ()));
            if (resolved)
                prior_spot_generation = resolved->object_generation;
        }
        catch (...) {
            source_leave_resolution_failure = std::current_exception ();
        }
        // The content type tells a reply of 0 bytes from no reply. Older
        // records without content type still treat non-empty bytes as a reply.
        std::optional<std::vector<std::uint8_t>> admission_reply;
        if (const auto &reply = recovery->payload.reply ();
            recovery->payload.has_reply_content_type () || !reply.empty ())
            admission_reply.emplace (reply.begin (), reply.end ());
        spot_node_builder_state_t::actor_join_relocation_recovery_t prepared{
          handoff,
          spot_id_t (metadata.source_spot_id ()),
          admission->target_spot_id,
          metadata.target_node_generation (),
          metadata.target_spot_generation (),
          admission->source_actor,
          body.operation ().high (),
          body.operation ().low (),
          body.has_completion (),
          std::move (admission_reply),
          prior_spot_generation,
          deadline};
        frozen.pending_application.erase (recovery_record);
        if (!co_await coordinator->begin_commit_async (
              handoff, admission->source_actor, admission->target_spot_id, deadline, cancellation))
            throw rejected ();

        std::exception_ptr install_error;
        try {
            const auto installed = co_await state->lane.run_task ([&] {
                if (cancellation.stop_requested () || !coordinator->is_current (key, handoff))
                    return false;
                verify_target ();
                return state->actor_join_relocation_recoveries.emplace (key, std::move (prepared))
                  .second;
            });
            if (installed) {
                if (prior_spot_generation == 0) {
                    if (!source_leave_resolution_failure)
                        source_leave_resolution_failure =
                          std::make_exception_ptr (framework_exception_t (
                            framework_error_kind_t::unavailable,
                            "Actor Join could not resolve the previous Spot generation"));
                    // ActorLeft requires the previous membership generation.
                    state->runtime_failures ()->report_diagnostic (source_leave_resolution_failure);
                    report_spot_dispatch_trace (
                      state, message_flow_outcome_t::completed,
                      dispatch_error_surface_t::spot_actor, dispatch_message_kind_t::control,
                      "spot_actor_leave", {}, metadata.source_spot_id (), metadata.actor_id (),
                      handoff, message_flow_result_t::failed, std::nullopt,
                      "source_spot_generation_unavailable", source_leave_resolution_failure);
                }
                co_return true;
            }
        }
        catch (...) {
            install_error = std::current_exception ();
        }
        if (install_error)
            std::rethrow_exception (install_error);
        throw rejected ();
    };
    return consume (spot_node_runtime_t (_state), frozen, std::move (target), std::move (prepare),
                    deadline, cancellation);
}

namespace
{
task_t<actor_transfer_coordinator_t::backlog_result_t>
discard_actor_join_recovery_on_node_async (std::shared_ptr<spot_node_builder_state_t> node,
                                           std::string key,
                                           std::function<void ()> discard_materialization = {},
                                           std::optional<std::string> expected_handoff = {})
{
    const auto handoff = co_await node->lane.run_task ([&] () -> std::optional<std::string> {
        const auto found = node->actor_join_relocation_recoveries.find (key);
        if (found == node->actor_join_relocation_recoveries.end ()
            || (expected_handoff && found->second.handoff_id != *expected_handoff))
            return std::nullopt;
        return found->second.handoff_id;
    });
    actor_transfer_coordinator_t::backlog_result_t discarded;
    if (handoff)
        discarded = co_await node->actor_transfer_coordinator->fail_commit_async (*handoff, false);
    else if (!discard_materialization)
        co_return discarded;
    co_await node->lane.run_task ([&] {
        const auto found = node->actor_join_relocation_recoveries.find (key);
        if (found != node->actor_join_relocation_recoveries.end () && handoff
            && found->second.handoff_id == *handoff)
            node->actor_join_relocation_recoveries.erase (found);
        if (discard_materialization)
            discard_materialization ();
    });
    co_return discarded;
}
} // namespace

task_t<void> spot_node_runtime_t::discard_actor_join_recovery_async (
  std::string stable_type, runtime::stateful::object_ref_t target, std::string handoff_id)
{
    const auto discard = [] (std::shared_ptr<spot_node_builder_state_t> node,
                             std::string stable_type, runtime::stateful::object_ref_t target,
                             std::string handoff_id) -> task_t<void> {
        if (target.kind != runtime::stateful::object_kind_t::actor || stable_type.empty ()
            || target.key.empty ())
            co_return;
        const auto discarded = co_await discard_actor_join_recovery_on_node_async (
          node, stable_type + ":" + target.key, {}, std::move (handoff_id));
        if (discarded) {
            const auto actor =
              actor_ref_access_t::make (node_rid_t::from_string (target.node_id), stable_type,
                                        target.key, target.object_generation, target.mesh_name);
            auto terminal = fail_handoff_backlog (node, std::move (*discarded), &actor);
            detail::observe_task_completion (terminal, [] (const result_t<void> &) {});
        }
    };
    return discard (_state, std::move (stable_type), std::move (target), std::move (handoff_id));
}

task_t<void> spot_node_runtime_t::retire_relocation_source (
  const std::vector<runtime::stateful::object_ref_t> &sources)
{
    return retire_relocation_source_in (spot_node_runtime_t (_state), sources);
}

task_t<void> spot_node_runtime_t::retire_relocation_source_in (
  spot_node_runtime_t self, std::vector<runtime::stateful::object_ref_t> sources)
{
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (runtime::source_retirement_probe)
        runtime::source_retirement_probe ();
#endif
    // Relocation §10: retire application ownership once, retaining native Follow routes.
    // Members leave the local registry before their source Spot scope is closed.
    const auto report_failure = [&self] (const runtime::stateful::object_ref_t &source) {
        // Target commit remains successful; Host diagnostics retain cleanup errors even at Off.
        self._state->runtime_failures ()->report (std::current_exception ());
        const bool actor = source.kind == runtime::stateful::object_kind_t::actor;
        report_spot_dispatch_trace (
          self._state, message_flow_outcome_t::completed,
          dispatch_error_surface_t::actor_relocation, dispatch_message_kind_t::control,
          "relocation_cleanup", {}, actor ? std::string_view{} : source.key,
          actor ? source.key : std::string_view{}, {}, message_flow_result_t::failed, std::nullopt,
          "source_cleanup_failed", std::current_exception ());
    };
    for (const auto &source : sources) {
        if (source.kind != runtime::stateful::object_kind_t::actor)
            continue;
        auto actor =
          actor_ref_access_t::make (node_rid_t::from_string (source.node_id), {}, source.key,
                                    source.object_generation, source.mesh_name);
        try {
            const auto released = co_await self._state->lane.run_task ([&self, &actor, source] {
                const auto type = self._state->actor_types_by_id.find (source.key);
                if (type == self._state->actor_types_by_id.end ())
                    return result_t<bool>::success (false);
                actor =
                  actor_ref_access_t::make (node_rid_t::from_string (source.node_id), type->second,
                                            source.key, source.object_generation, source.mesh_name);
                return self.release_local_actor_on_lane (actor,
                                                         framework_error_kind_t::unavailable);
            });
            if (!released)
                throw *released.error ();
        }
        catch (...) {
            report_failure (source);
        }
        try {
            if (self._state->root_services) {
                const auto removed =
                  co_await self._state->root_services->get_required<actor_gateway_runtime_t> ()
                    .destroy_actor_async (actor, std::nullopt, false);
                if (!removed)
                    throw *removed.error ();
            }
        }
        catch (...) {
            report_failure (source);
        }
    }
    for (const auto &source : sources) {
        if (source.kind == runtime::stateful::object_kind_t::actor)
            continue;
        std::shared_ptr<spot_context_state_t> context;
        try {
            context = co_await self._state->lane.run_task ([&self, source] {
                const auto found = self._state->spot_contexts_by_id.find (source.key);
                if (found == self._state->spot_contexts_by_id.end ())
                    return std::shared_ptr<spot_context_state_t>{};
                found->second._state->relocated_out = true;
                return found->second._state;
            });
        }
        catch (...) {
            report_failure (source);
        }
        if (!context)
            continue;
        try {
            // The target owner reports Relocated (Host relocation §10.5). The readiness
            // item ends first, so Close takes the next lifecycle position.
            context->end_relocation_ready ();
        }
        catch (...) {
            report_failure (source);
        }
        auto closed = std::make_shared<task_completion_source_t<bool>> ();
        std::uint64_t cleanup_id = 0;
        const auto release_detached = [state = self._state, closed] (std::uint64_t id) {
            {
                std::lock_guard lock (state->detached_relocation_mutex);
                state->detached_relocation_cleanups.erase (id);
            }
            closed->complete (result_t<bool>::success (true));
        };
        try {
            auto close_task = closed->task ();
            {
                std::lock_guard lock (self._state->detached_relocation_mutex);
                cleanup_id = ++self._state->next_detached_relocation_id;
                self._state->detached_relocation_cleanups.emplace (
                  cleanup_id, std::make_pair (source.key, std::move (close_task)));
            }
            context->request_close (
              spot_context_state_t::local_close_step (),
              [self, source, cleanup_id, release_detached] (result_t<bool> result) mutable {
                  if (!result) {
                      try {
                          std::rethrow_exception (result.exception ());
                      }
                      catch (...) {
                          self._state->runtime_failures ()->report (std::current_exception ());
                          report_spot_dispatch_trace (
                            self._state, message_flow_outcome_t::completed,
                            dispatch_error_surface_t::actor_relocation,
                            dispatch_message_kind_t::control, "relocation_cleanup", {}, source.key,
                            {}, {}, message_flow_result_t::failed, std::nullopt,
                            "source_cleanup_failed", std::current_exception ());
                      }
                  }
                  release_detached (cleanup_id);
              },
              spot_close_reason_t::relocation_out);
        }
        catch (...) {
            release_detached (cleanup_id);
            report_failure (source);
        }
    }
}

task_t<void> spot_node_runtime_t::abort_relocation_materialization_async (
  std::vector<runtime::stateful::object_ref_t> targets)
{
    const auto abort = [] (spot_node_runtime_t self,
                           std::vector<runtime::stateful::object_ref_t> targets) -> task_t<void> {
        std::exception_ptr failure;
        const auto remember_failure = [&] {
            if (!failure)
                failure = std::current_exception ();
        };
        std::vector<std::shared_ptr<spot_context_state_t>> spots;
        std::vector<detail::handoff_packet_t> discarded_backlog;
        for (const auto &target : targets) {
            try {
                if (target.kind != runtime::stateful::object_kind_t::actor)
                    continue;
                const auto stable_type =
                  co_await self._state->lane.run_task ([&] () -> std::optional<std::string> {
                      const auto type = self._state->actor_types_by_id.find (target.key);
                      return type == self._state->actor_types_by_id.end ()
                               ? std::nullopt
                               : std::make_optional (type->second);
                  });
                if (!stable_type)
                    continue;
                auto discarded = co_await discard_actor_join_recovery_on_node_async (
                  self._state, *stable_type + ":" + target.key, [&] {
                      const auto type = self._state->actor_types_by_id.find (target.key);
                      if (type == self._state->actor_types_by_id.end ()
                          || type->second != *stable_type)
                          return;
                      const auto key = *stable_type + ":" + target.key;
                      if (const auto spot = self._state->actor_spot_ids.find (key);
                          spot != self._state->actor_spot_ids.end ()) {
                          const auto context =
                            self._state->spot_contexts_by_id.find (std::string (spot->second));
                          if (context != self._state->spot_contexts_by_id.end ()
                              && context->second._state)
                              decrement_actor_count_unlocked (*context->second._state);
                      }
                      const auto location = self._state->actor_spot_ids.find (key);
                      if (location != self._state->actor_spot_ids.end ()) {
                          const auto context =
                            self._state->spot_contexts_by_id.find (std::string (location->second));
                          if (context != self._state->spot_contexts_by_id.end ()
                              && context->second._state
                              && context->second._state->spot_serial_executor) {
                              context->second._state->spot_serial_executor->erase_actor_queue (key);
                          }
                      }
                      erase_actor_route_unlocked (*self._state, key);
                      self._state->erase_actor_instance (key);
                      self._state->actor_types_by_id.erase (type);
                      self._state->actor_cleanups.insert_or_assign (
                        key, spot_node_builder_state_t::actor_cleanup_t{target.object_generation,
                                                                        std::nullopt});
                  });
                if (discarded)
                    discarded_backlog.insert (discarded_backlog.end (),
                                              std::make_move_iterator (discarded->begin ()),
                                              std::make_move_iterator (discarded->end ()));
            }
            catch (...) {
                remember_failure ();
            }
        }
        try {
            co_await self._state->lane.run_task ([&] {
                for (const auto &target : targets) {
                    if (target.kind != runtime::stateful::object_kind_t::user_spot
                        && target.kind != runtime::stateful::object_kind_t::instance_spot)
                        continue;
                    const auto context = self._state->spot_contexts_by_id.find (target.key);
                    if (context != self._state->spot_contexts_by_id.end ()
                        && context->second._state)
                        spots.push_back (context->second._state);
                }
            });
            fail_handoff_backlog (self._state, std::move (discarded_backlog));
        }
        catch (...) {
            remember_failure ();
        }
        // Start all local discards before observing any of them. Preparation
        // owns the queue and scope until its terminal. A staged Spot has no
        // Ready activation to close.
        std::vector<task_t<void>> discards;
        for (const auto &spot : spots) {
            try {
                discards.push_back (spot->complete_preparation (false));
            }
            catch (...) {
                remember_failure ();
            }
        }
        for (auto &discard : discards) {
            try {
                co_await discard;
            }
            catch (...) {
                remember_failure ();
            }
        }
        self.end_relocation_activation_admissions (targets);
        if (failure) {
            self._state->runtime_failures ()->report (failure);
            std::rethrow_exception (failure);
        }
    };
    return abort (spot_node_runtime_t (_state), std::move (targets));
}

void spot_node_runtime_t::end_relocation_activation_admissions (
  const std::vector<runtime::stateful::object_ref_t> &targets) noexcept
{
    for (const auto &target : targets)
        _state->activation_admission->leave (target.kind == runtime::stateful::object_kind_t::actor
                                               ? activation_admission_t::actor_key (target.key)
                                               : activation_admission_t::spot_key (target.key));
}

} // namespace detail

} // namespace zlink::framework
