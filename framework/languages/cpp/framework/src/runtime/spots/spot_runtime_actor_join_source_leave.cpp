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
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/actor_execution_context.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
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
#include <exception>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <span>
#include <sstream>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "spot_runtime_actor_join_internal.hpp"

namespace zlink::framework::detail
{

using namespace spot_actor_join_detail;

task_t<void>
spot_node_runtime_t::receive_actor_left (runtime::protocol::actor_left_command_t command,
                                         std::vector<std::uint8_t> sender,
                                         std::uint64_t sender_generation)
{
    return [] (spot_node_runtime_t self, runtime::protocol::actor_left_command_t command,
               std::vector<std::uint8_t> sender, std::uint64_t sender_generation) -> task_t<void> {
        const auto arrived_at = std::chrono::steady_clock::now ();
        auto state = self._state;
        using pending_t = spot_node_builder_state_t::pending_remote_actor_leave_t;
        using match_t = spot_node_builder_state_t::source_leave_match_t;
        const actor_left_key_t notice{command.actor_id,
                                      command.object_generation,
                                      command.previous_spot_id,
                                      command.previous_spot_generation,
                                      sender,
                                      sender_generation};
        const auto match_cleanup = [&] () -> std::optional<pending_t> {
            const auto found =
              std::ranges::find_if (state->pending_remote_source_cleanups, [&] (const auto &entry) {
                  return entry.leave_match == match_t::open && !entry.leave_submitted
                         && !entry.settled_leave && actor_left_key (entry) == notice
                         && owner_generation_advanced (
                           entry.source_fence.authority_owner_generation,
                           command.current_authority_owner_generation);
              });
            if (found == state->pending_remote_source_cleanups.end ())
                return std::nullopt;
            pending_t pending{
              .transfer_id = found->transfer_id,
              .source_actor = found->source_actor,
              .source_spot_id = found->source_spot_id,
              .target_spot_id = found->target_spot_id,
              .target_fence = {command.actor_id, command.object_generation, sender,
                               sender_generation, command.current_authority_owner_generation,
                               found->target_identity.target_owner_lease_generation}};
            found->leave_match = match_t::matched;
            return pending;
        };
        const auto report_unmatched = [&] {
            report_spot_dispatch_trace (
              state, message_flow_outcome_t::completed, dispatch_error_surface_t::spot_actor,
              dispatch_message_kind_t::control, "spot_actor_leave", {}, command.previous_spot_id,
              command.actor_id, {}, message_flow_result_t::failed, std::nullopt,
              "source_leave_unmatched");
        };
        if (sender_generation == 0 || command.previous_spot_generation == 0
            || command.current_authority_owner_generation == 0) {
            report_unmatched ();
            co_return;
        }
        auto pending = co_await state->lane.run_task (match_cleanup);
        if (!pending) {
            const auto actor = co_await state->lane.run_task ([&] () -> std::optional<actor_ref_t> {
                const auto type = state->actor_types_by_id.find (command.actor_id);
                if (type == state->actor_types_by_id.end ())
                    return std::nullopt;
                return detail::actor_ref_access_t::make (
                  node_rid_t::from_string (detail::effective_spot_node_rid (state->snapshot)),
                  type->second, command.actor_id, command.object_generation, state->snapshot.name);
            });
            if (!actor) {
                report_unmatched ();
                co_return;
            }
            const auto key = actor_key (*actor);
            const auto transfer =
              co_await state->actor_transfer_coordinator->remote_source_transfer_async (key);
            const auto same_leave = [&] (const pending_t &entry) {
                return entry.transfer_id == transfer->transfer_id && entry.target_spot_id.empty ()
                       && actor_left_key (entry) == notice;
            };
            const auto cleanup_published = [&] {
                return std::ranges::any_of (
                  state->pending_remote_source_cleanups,
                  [&] (const auto &entry) { return entry.transfer_id == transfer->transfer_id; });
            };
            bool parked = false;
            pending = co_await state->lane.run_task ([&] () -> std::optional<pending_t> {
                if (auto committed = match_cleanup ())
                    return committed;
                if (!transfer
                    || !owner_generation_advanced (transfer->previous_owner_generation,
                                                   command.current_authority_owner_generation)
                    || cleanup_published ())
                    return std::nullopt;
                const auto spot = state->actor_spot_ids.find (key);
                if (spot == state->actor_spot_ids.end () || spot->second != command.previous_spot_id
                    || std::ranges::any_of (state->pending_remote_actor_leaves, same_leave))
                    return std::nullopt;
                state->pending_remote_actor_leaves.push_back (
                  {.transfer_id = transfer->transfer_id,
                   .source_actor = *actor,
                   .source_spot_id = spot->second,
                   .source_spot_generation = command.previous_spot_generation,
                   .target_fence = {command.actor_id, command.object_generation, sender,
                                    sender_generation, command.current_authority_owner_generation,
                                    0},
                   .arrived_at = arrived_at});
                state->management_next_due.store (spot_node_builder_state_t::management_due_now,
                                                  std::memory_order_release);
                parked = true;
                return std::nullopt;
            });
            if (parked) {
                if (co_await state->actor_transfer_coordinator
                      ->matches_remote_source_transfer_async (key, transfer->transfer_id))
                    co_return;
                const auto committed = co_await state->lane.run_task ([&] {
                    if (cleanup_published ())
                        return true;
                    std::erase_if (state->pending_remote_actor_leaves, same_leave);
                    return false;
                });
                if (committed)
                    co_return;
            }
        }
        if (pending) {
            const auto submitted = co_await self.submit_remote_actor_leave_async (
              pending->transfer_id, pending->source_actor, pending->source_spot_id,
              command.previous_spot_generation, pending->target_spot_id, pending->target_fence);
            if (submitted.value ())
                co_return;
        }
        report_unmatched ();
    }(*this, std::move (command), std::move (sender), sender_generation);
}

task_t<std::optional<std::chrono::steady_clock::time_point>>
spot_node_runtime_t::observe_target_actor_leave (const actor_ref_t &actor,
                                                 std::string transfer_id,
                                                 spot_id_t source_spot_id,
                                                 std::uint64_t source_spot_generation,
                                                 std::uint64_t previous_owner_generation,
                                                 std::vector<std::uint8_t> target_node_routing_id,
                                                 std::uint64_t target_node_generation,
                                                 std::uint64_t source_node_generation) const
{
    if (transfer_id.empty () || source_spot_id.empty () || source_spot_generation == 0
        || target_node_routing_id.empty () || target_node_generation == 0)
        co_return std::nullopt;
    co_return co_await _state->lane.run_task (
      [&] () -> std::optional<std::chrono::steady_clock::time_point> {
          auto expected_spot_generation = source_spot_generation;
          if (const auto context = _state->spot_contexts_by_id.find (std::string (source_spot_id));
              context != _state->spot_contexts_by_id.end () && context->second._state) {
              expected_spot_generation =
                context->second._state->is_entry_spot ()
                  ? (source_node_generation != 0 ? source_node_generation : source_spot_generation)
                  : context->second._state->object_generation;
          }
          const actor_left_key_t expected{
            actor.actor_id ().value (), actor.object_generation (), source_spot_id,
            expected_spot_generation,   target_node_routing_id,     target_node_generation};
          std::optional<std::chrono::steady_clock::time_point> earliest;
          for (const auto &entry : _state->pending_remote_actor_leaves) {
              if (entry.transfer_id != transfer_id || actor_left_key (entry) != expected
                  || !owner_generation_advanced (previous_owner_generation,
                                                 entry.target_fence.authority_owner_generation))
                  continue;
              if (!earliest || entry.arrived_at < *earliest)
                  earliest = entry.arrived_at;
          }
          return earliest;
      });
}

task_t<result_t<bool>> spot_node_runtime_t::submit_remote_actor_leave_async (
  std::string transfer_id,
  actor_ref_t source_actor,
  spot_id_t source_spot_id,
  std::uint64_t source_spot_generation,
  spot_id_t target_spot_id,
  runtime::protocol::actor_route_fence_t target_fence)
{
    return [] (spot_node_runtime_t self, std::string transfer_id, actor_ref_t source_actor,
               spot_id_t source_spot_id, std::uint64_t source_spot_generation,
               spot_id_t target_spot_id,
               runtime::protocol::actor_route_fence_t target_fence) -> task_t<result_t<bool>> {
        if (transfer_id.empty () || source_spot_id.empty () || target_spot_id.empty ()
            || target_fence.actor_id != source_actor.actor_id ().value ()
            || target_fence.object_generation != source_actor.object_generation ()
            || target_fence.target_node_routing_id.empty ()
            || target_fence.target_node_generation == 0
            || target_fence.authority_owner_generation == 0
            || target_fence.owner_lease_generation == 0) {
            co_return result_t<bool>::failure (framework_error_kind_t::protocol_error,
                                               "remote Actor leave command fence is invalid");
        }
        std::shared_ptr<spot_context_state_t> source_state;
        std::shared_ptr<void> actor_instance;
        std::shared_ptr<void> source_spot_instance;
        std::function<task_t<void> (void *, void *)> leave_callback;
        const auto key = actor_key (source_actor);
        const auto requested_source_spot_generation = source_spot_generation;
        const auto matches_target = [&] (const auto &cleanup) {
            const auto &target = cleanup.target_identity;
            return (!cleanup.settled_leave || *cleanup.settled_leave == target_fence)
                   && target.target_node_routing_id == target_fence.target_node_routing_id
                   && target.target_node_generation == target_fence.target_node_generation
                   && target.target_owner_lease_generation == target_fence.owner_lease_generation
                   && owner_generation_advanced (cleanup.source_fence.authority_owner_generation,
                                                 target_fence.authority_owner_generation);
        };
        const auto matches_cleanup = [&] (const auto &candidate) {
            return candidate.transfer_id == transfer_id
                   && candidate.source_actor.actor_id () == source_actor.actor_id ()
                   && ::zlink::framework::detail::actor_ref_access_t::actor_type (
                        candidate.source_actor)
                        == ::zlink::framework::detail::actor_ref_access_t::actor_type (source_actor)
                   && candidate.source_actor.object_generation ()
                        == source_actor.object_generation ()
                   && candidate.source_actor.node_rid ().value ()
                        == source_actor.node_rid ().value ()
                   && candidate.target_spot_id == target_spot_id;
        };
        const auto matches_pending_leave = [&] (const auto &candidate) {
            return candidate.transfer_id == transfer_id
                   && candidate.source_actor.actor_id () == source_actor.actor_id ()
                   && ::zlink::framework::detail::actor_ref_access_t::actor_type (
                        candidate.source_actor)
                        == ::zlink::framework::detail::actor_ref_access_t::actor_type (source_actor)
                   && candidate.source_actor.object_generation ()
                        == source_actor.object_generation ()
                   && candidate.source_actor.node_rid ().value ()
                        == source_actor.node_rid ().value ()
                   && candidate.source_spot_id == source_spot_id
                   && candidate.target_spot_id == target_spot_id
                   && candidate.target_fence == target_fence;
        };
        const auto matches_pending_owner = [&] (const auto &candidate) {
            return candidate.transfer_id == transfer_id
                   && actor_key (candidate.source_actor) == key;
        };
        struct source_leave_projection_t
        {
            std::shared_ptr<spot_context_state_t> state;
            std::shared_ptr<runtime::host::spot_t> native_spot;
            std::uint64_t source_spot_generation = 0;
            std::shared_ptr<lane_completion_waiter_t> source_cleanup;
        };
        struct source_leave_projection_result_t
        {
            std::optional<source_leave_projection_t> projection;
            bool deferred = false;
        };

        const auto project = [&] (std::optional<bool> matches_transfer)
          -> std::optional<source_leave_projection_result_t> {
            const auto cleanup =
              std::find_if (self._state->pending_remote_source_cleanups.begin (),
                            self._state->pending_remote_source_cleanups.end (), matches_cleanup);
            auto resolved_generation = requested_source_spot_generation;
            if (cleanup != self._state->pending_remote_source_cleanups.end ()) {
                if (!matches_target (*cleanup) || cleanup->source_spot_id != source_spot_id
                    || cleanup->source_spot_generation == 0
                    || (requested_source_spot_generation != 0
                        && requested_source_spot_generation != cleanup->source_spot_generation)) {
                    return source_leave_projection_result_t{};
                }
                resolved_generation = cleanup->source_spot_generation;
            } else {
                if (!matches_transfer)
                    return std::nullopt;
                if (!*matches_transfer) {
                    return source_leave_projection_result_t{};
                }
                const auto pending = std::find_if (
                  self._state->pending_remote_actor_leaves.begin (),
                  self._state->pending_remote_actor_leaves.end (), matches_pending_owner);
                if (pending == self._state->pending_remote_actor_leaves.end ()) {
                    self._state->management_next_due.store (
                      spot_node_builder_state_t::management_due_now, std::memory_order_release);
                    self._state->pending_remote_actor_leaves.push_back (
                      spot_node_builder_state_t::pending_remote_actor_leave_t{
                        .transfer_id = transfer_id,
                        .source_actor = source_actor,
                        .source_spot_id = source_spot_id,
                        .target_spot_id = target_spot_id,
                        .target_fence = target_fence});
                } else if (!matches_pending_leave (*pending)) {
                    // The internal submission does not add another deferred candidate.
                    // Wire ingress deduplicates by command and sender identity.
                    return source_leave_projection_result_t{};
                }
                return source_leave_projection_result_t{.deferred = true};
            }
            auto state = cleanup->source_context;
            if (!state || !cleanup->source_instance || cleanup->leave_submitted)
                return source_leave_projection_result_t{};
            auto native_spot = state->native_spot.lock ();
            if (!native_spot)
                return source_leave_projection_result_t{};
            return source_leave_projection_result_t{
              .projection =
                source_leave_projection_t{std::move (state), std::move (native_spot),
                                          resolved_generation, cleanup->close_completion}};
        };
        auto projection_result =
          co_await self._state->lane.run_task ([&] { return project (std::nullopt); });
        if (!projection_result) {
            const auto matches_transfer =
              co_await self._state->actor_transfer_coordinator
                ->matches_remote_source_transfer_async (key, transfer_id);
            projection_result =
              co_await self._state->lane.run_task ([&] { return project (matches_transfer); });
        }
        if (projection_result->deferred) {
            co_return result_t<bool>::success (true);
        }
        const auto &projection = projection_result->projection;
        if (!projection) {
            co_return result_t<bool>::success (false);
        }
        if (projection->source_cleanup)
            co_await projection->source_cleanup->task ();

        const auto committed_leave = co_await self._state->lane.run_task ([&] {
            auto cleanup =
              std::find_if (self._state->pending_remote_source_cleanups.begin (),
                            self._state->pending_remote_source_cleanups.end (), matches_cleanup);
            auto resolved_generation = requested_source_spot_generation;
            if (cleanup != self._state->pending_remote_source_cleanups.end ()) {
                if (!matches_target (*cleanup) || cleanup->source_spot_id != source_spot_id
                    || cleanup->source_spot_generation == 0
                    || (requested_source_spot_generation != 0
                        && requested_source_spot_generation != cleanup->source_spot_generation)) {
                    return false;
                }
                resolved_generation = cleanup->source_spot_generation;
            } else {
                return false;
            }
            const auto factory = self._state->actor_factories.find (std::string (
              ::zlink::framework::detail::actor_ref_access_t::actor_type (source_actor)));
            if (cleanup->leave_submitted
                || resolved_generation != projection->source_spot_generation
                || cleanup->source_context != projection->state
                || !cleanup->source_context->spot_instance
                || cleanup->source_context->native_spot.lock () != projection->native_spot
                || !cleanup->source_instance || factory == self._state->actor_factories.end ()) {
                return false;
            }
            source_state = std::move (cleanup->source_context);
            source_spot_instance = source_state->spot_instance;
            actor_instance = std::move (cleanup->source_instance);
            const auto admission = source_state->actor_admissions.find (factory->second.actor_type);
            if (admission != source_state->actor_admissions.end ())
                leave_callback = admission->second.on_leave_actor;

            cleanup->settled_leave.reset ();
            cleanup->leave_submitted = true;
            cleanup->leave_completed = !leave_callback;
            if (const auto host = self._state->native_node.lock ())
                host->signal_dispatch_activity ();

            std::erase_if (self._state->pending_remote_actor_leaves, matches_pending_owner);
            return true;
        });
        if (!committed_leave)
            co_return result_t<bool>::success (false);

        if (leave_callback) {
            auto state = self._state;
            source_state->run_serial_task_async (
              "spot-actor-remote-leave",
              [source_spot_instance, actor_instance,
               leave_callback = std::move (leave_callback)] () mutable {
                  return leave_callback (source_spot_instance.get (), actor_instance.get ());
              },
              [state = std::move (state), transfer_id] (result_t<void> left) {
                  state->lane
                    .run ([&] {
                        const auto found =
                          std::find_if (state->pending_remote_source_cleanups.begin (),
                                        state->pending_remote_source_cleanups.end (),
                                        [&] (const auto &candidate) {
                                            return candidate.transfer_id == transfer_id;
                                        });
                        if (found != state->pending_remote_source_cleanups.end ()) {
                            found->leave_completed = true;
                            if (const auto host = state->native_node.lock ())
                                host->signal_dispatch_activity ();
                            report_actor_leave_failure (state, left, found->source_spot_id,
                                                        found->source_actor.actor_id ().value (),
                                                        transfer_id);
                        } else {
                            report_actor_leave_failure (state, left, {}, {}, transfer_id);
                        }
                    })
                    .get ();
              });
        }
        co_return result_t<bool>::success (true);
    }(*this, std::move (transfer_id), std::move (source_actor), std::move (source_spot_id),
                                                                    source_spot_generation,
                                                                    std::move (target_spot_id),
                                                                    std::move (target_fence));
}

} // namespace zlink::framework::detail
