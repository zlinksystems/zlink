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

namespace zlink::framework
{

namespace service = runtime::host;

namespace detail
{

using namespace spot_actor_join_detail;

task_t<void> spot_node_runtime_t::complete_remote_actor_transfer (
  const actor_ref_t &source_actor,
  const actor_ref_t &target_actor,
  spot_route_t target_route,
  runtime::protocol::actor_route_fence_t source_fence,
  runtime::protocol::relocation_target_fence_t target_identity,
  std::optional<std::uint64_t> follow_authority_generation,
  std::string transfer_id)
{
    std::function<task_t<std::optional<zlink::message_t>> (
      const actor_ref_t &, const runtime::messaging::envelope_header_t &, const zlink::message_t &,
      std::chrono::milliseconds, const zlink::routing_id_t &,
      const runtime::protocol::actor_route_fence_t &, std::uint8_t,
      const runtime::protocol::wire_operation_id_t &, std::uint64_t)>
      late_handoff_relay;
    const auto key = actor_key (source_actor);
    if (transfer_id.empty ()) {
        transfer_id = key;
    }
    const auto late_transfer_id = transfer_id;
    auto close_completion =
      _state->actor_transfer_coordinator->source_cleanup_completion (key, late_transfer_id);
    if (!close_completion)
        close_completion = std::make_shared<lane_completion_waiter_t> ();
    struct source_cleanup_terminal_t
    {
        std::shared_ptr<lane_completion_waiter_t> waiter;
        ~source_cleanup_terminal_t ()
        {
            if (waiter)
                waiter->complete (result_t<void>::failure (
                  framework_error_kind_t::unavailable, "previous Actor source retirement failed"));
        }
        void complete () { std::exchange (waiter, {})->complete (); }
    } cleanup_terminal{close_completion};
    const auto target_spot_id = target_route.spot_id;
    struct source_spot_projection_t
    {
        spot_id_t spot_id;
        std::shared_ptr<spot_context_state_t> context;
    };
    auto source =
      _state->lane
        .run ([&] {
            source_spot_projection_t result;
            if (const auto spot = _state->actor_spot_ids.find (key);
                spot != _state->actor_spot_ids.end ()) {
                result.spot_id = spot->second;
                const auto context =
                  _state->spot_contexts_by_id.find (std::string (result.spot_id));
                if (context != _state->spot_contexts_by_id.end () && context->second._state) {
                    result.context = context->second._state;
                }
            }
            return result;
        })
        .get ();
    const auto source_spot_generation = !source.context ? 0
                                        : source.context->is_entry_spot ()
                                          ? source_fence.target_node_generation
                                          : source.context->object_generation;
    const auto source_spot_id = source.spot_id;
    const auto now = std::chrono::steady_clock::now ();
    std::vector<std::exception_ptr> cleanup_failures;
    try {
        // Keep the old-generation Message Follow route independent from the actor's
        // newer local target. The coordinator owns this route; source cleanup owns the leave claim;
        // complete its turns before entering the node lane.
        if (follow_authority_generation) {
            const runtime::protocol::actor_route_fence_t target_fence{
              std::string (source_actor.actor_id ().value ()),
              source_actor.object_generation (),
              target_identity.target_node_routing_id,
              target_identity.target_node_generation,
              *follow_authority_generation,
              target_identity.target_owner_lease_generation};
            _state->actor_transfer_coordinator->activate_message_follow (
              key, source_fence, target_actor, target_route, target_fence,
              now + _state->message_follow_duration, transfer_id);
        }
    }
    catch (...) {
        cleanup_failures.push_back (std::current_exception ());
        follow_authority_generation.reset ();
    }
    try {
        _state->lane
          .run_checked ([&] {
              // Confirmed target ownership ends local membership even if Follow setup failed.
              _state->management_next_due.store (spot_node_builder_state_t::management_due_now,
                                                 std::memory_order_release);
              const auto source_instance = _state->actor_instances.find (key);
              _state->pending_remote_source_cleanups.push_back (
                spot_node_builder_state_t::pending_remote_source_cleanup_t{
                  .source_actor = source_actor,
                  .source_fence = source_fence,
                  .transfer_id = std::move (transfer_id),
                  .source_spot_id = std::move (source.spot_id),
                  .source_spot_generation = source_spot_generation,
                  .target_spot_id = target_spot_id,
                  .target_identity = target_identity,
                  .not_before = now,
                  .leave_submitted = false,
                  .leave_completed = false,
                  // OnLeave can arrive after settlement even when Message Follow is disabled.
                  .leave_deadline =
                    now
                    + std::max (_state->message_follow_duration, std::chrono::milliseconds (1000)),
                  .close_completion = close_completion,
                  .source_instance = source_instance == _state->actor_instances.end ()
                                       ? nullptr
                                       : source_instance->second,
                  .source_context = std::move (source.context)});
              if (const auto host = _state->native_node.lock ())
                  host->signal_dispatch_activity ();
              auto &cleanup = _state->pending_remote_source_cleanups.back ();
              if (cleanup.source_context)
                  decrement_actor_count_unlocked (*cleanup.source_context);
              if (const auto current = _state->actor_authority_fences.find (key);
                  current != _state->actor_authority_fences.end ()
                  && current->second == source_fence) {
                  _state->actor_authority_fences.erase (current);
              }
              if (follow_authority_generation)
                  detail::record_actor_route_unlocked (*_state, key, std::move (target_route),
                                                       target_actor.object_generation ());
              else if (!_state->actor_authority_fences.contains (key))
                  erase_actor_route_unlocked (*_state, key);
              const auto pending_leave = std::ranges::find_if (
                _state->pending_remote_actor_leaves, [&] (const auto &candidate) {
                    if (candidate.transfer_id != late_transfer_id
                        || actor_key (candidate.source_actor) != key)
                        return false;
                    const auto &fence = candidate.target_fence;
                    if (!owner_generation_advanced (source_fence.authority_owner_generation,
                                                    fence.authority_owner_generation))
                        return false;
                    if (candidate.target_spot_id.empty ())
                        return actor_left_key (cleanup) == actor_left_key (candidate);
                    return candidate.source_actor.object_generation ()
                             == source_actor.object_generation ()
                           && candidate.source_actor.node_rid ().value ()
                                == source_actor.node_rid ().value ()
                           && candidate.source_spot_id == source_spot_id
                           && candidate.target_spot_id == target_spot_id
                           && fence.target_node_routing_id == target_identity.target_node_routing_id
                           && fence.target_node_generation == target_identity.target_node_generation
                           && fence.owner_lease_generation
                                == target_identity.target_owner_lease_generation;
                });
              if (pending_leave != _state->pending_remote_actor_leaves.end ()) {
                  cleanup.settled_leave = pending_leave->target_fence;
                  cleanup.settled_leave->owner_lease_generation =
                    target_identity.target_owner_lease_generation;
              }
              std::erase_if (_state->pending_remote_actor_leaves, [&] (const auto &entry) {
                  return entry.transfer_id == late_transfer_id
                         && actor_key (entry.source_actor) == key;
              });
              // Publish the Message Follow route before removing the moving state. A
              // packet that already selected the source route can still reach the
              // coordinator while this transition runs; finish_move_replay() removes the
              // moving state only after an atomic empty-backlog observation.
              if (follow_authority_generation)
                  late_handoff_relay = _state->actor_message_follow_relay;
          })
          .get ();
        for (;;) {
            auto replay = _state->actor_transfer_coordinator->finish_move_replay (
              key, {}, {}, close_completion.get ());
            order_bound_session_handoff (replay.backlog);
            for (auto &packet : replay.backlog) {
                if (!late_handoff_relay) {
                    if (actor_transfer_marker_enabled (message_flow_result_t::failed)) {
                        emit_actor_transfer_marker (
                          "handoff_late_relay_unavailable", source_actor, late_transfer_id,
                          std::nullopt, std::nullopt,
                          std::make_exception_ptr (
                            framework_exception_t (framework_error_kind_t::unavailable,
                                                   "Actor handoff replay owner is unavailable")));
                    }
                    std::vector<handoff_packet_t> discarded;
                    discarded.push_back (std::move (packet));
                    fail_handoff_backlog (_state, std::move (discarded));
                    continue;
                }
                const auto handoff_source =
                  handoff_routing_id (packet.metadata, actor_handoff_source_node_key);
                const auto handoff_route = handoff_actor_route (packet.metadata);
                const auto handoff_hop = handoff_u64 (packet.metadata, actor_handoff_hop_count_key);
                const auto handoff_operation_high =
                  handoff_u64 (packet.metadata, actor_handoff_operation_high_key);
                const auto handoff_operation_low =
                  handoff_u64 (packet.metadata, actor_handoff_operation_low_key);
                const auto handoff_reply_route =
                  handoff_u64 (packet.metadata, actor_handoff_reply_route_key);
                const bool preserves_terminal_route = handoff_source && handoff_operation_high
                                                      && handoff_operation_low
                                                      && handoff_reply_route;
                const bool preserves_stale_route =
                  handoff_route && handoff_hop && *handoff_hop <= 8;
                runtime::messaging::envelope_header_t header;
                header.kind = packet.is_request ? runtime::messaging::message_kind_t::request
                                                : runtime::messaging::message_kind_t::command;
                header.channel_name = "actor";
                header.message_name = std::move (packet.packet_name);
                header.content_type = std::move (packet.content_type);
                header.metadata = std::move (packet.metadata);
                if (const auto deadline =
                      header.metadata.find (std::string (actor_handoff_deadline_key));
                    deadline != header.metadata.end ())
                    header.deadline = deadline->second;
                header.metadata.insert_or_assign ("__zlink.actorHandoffLateReplay", "1");
                // Route through the just-published Message Follow target. The
                // target Actor owner does not admit application records until its
                // completion opens, while that completion waits for this source
                // backlog to drain. The exact target Spot route can stage the
                // packet and acknowledge admission without creating that cycle.
                bool relayed = false;
                std::optional<result_t<zlink::message_t>> terminal;
                try {
                    const auto reply = co_await late_handoff_relay (
                      source_actor, header, zlink::message_t::from (std::move (packet.payload)),
                      std::chrono::seconds (30),
                      preserves_terminal_route ? *handoff_source
                                               : zlink::routing_id_t::from (std::uint32_t{0}),
                      preserves_stale_route ? *handoff_route
                                            : runtime::protocol::actor_route_fence_t{},
                      preserves_stale_route ? static_cast<std::uint8_t> (*handoff_hop) : 0,
                      preserves_terminal_route
                        ? runtime::protocol::wire_operation_id_t{*handoff_operation_high,
                                                                 *handoff_operation_low}
                        : runtime::protocol::wire_operation_id_t{},
                      preserves_terminal_route ? *handoff_reply_route : 0);
                    relayed = true;
                    if (packet.is_request && reply)
                        terminal = result_t<zlink::message_t>::success (*reply);
                }
                catch (const framework_exception_t &error) {
                    terminal = result_t<zlink::message_t>::failure (error.kind (), error.what ());
                }
                catch (const std::exception &error) {
                    terminal = result_t<zlink::message_t>::failure (
                      framework_error_kind_t::internal_failure, error.what ());
                }
                if (!relayed && actor_transfer_marker_enabled (message_flow_result_t::failed)) {
                    emit_actor_transfer_marker ("handoff_late_relay_failed", source_actor, key,
                                                std::nullopt, std::nullopt, terminal->exception ());
                }
                if (packet.is_request && terminal) {
                    (void) co_await send_handoff_terminal (
                      _state, handoff_terminal_route (header.metadata.values ()), *terminal);
                }
            }
            if (replay.completed) {
                break;
            }
        }
    }
    catch (...) {
        cleanup_failures.push_back (std::current_exception ());
        try {
            auto abandoned =
              _state->actor_transfer_coordinator->cancel_move (key, {}, close_completion.get ());
            fail_handoff_backlog (_state, std::move (abandoned));
        }
        catch (...) {
            cleanup_failures.push_back (std::current_exception ());
        }
    }
    const auto released = co_await _state->lane.run_task ([&] {
        const auto current = _state->actor_authority_fences.find (key);
        if (current != _state->actor_authority_fences.end ()) {
            if (current->second != source_fence)
                return false;
            // Setup may have failed before publishing the committed route.
            _state->actor_authority_fences.erase (current);
            erase_actor_route_unlocked (*_state, key);
        }
        _state->actor_instances.erase (key);
        detail::erase_actor_instance_index_unlocked (
          *_state, ::zlink::framework::detail::actor_ref_access_t::actor_type (source_actor),
          source_actor.actor_id ().value ());
        return true;
    });
    if (released) {
        try {
            co_await release_actor_location_async (_state, source_actor);
        }
        catch (...) {
            cleanup_failures.push_back (std::current_exception ());
        }
    }
    if (!cleanup_failures.empty ())
        _state->runtime_failures ()->report_diagnostics (std::move (cleanup_failures));
    cleanup_terminal.complete ();
    std::exception_ptr leave_failure;
    try {
        if (actor_transfer_marker_enabled ())
            emit_actor_transfer_marker ("source_cleanup", source_actor, late_transfer_id,
                                        target_spot_id);
        const auto pending_leave_fence = co_await _state->lane.run_task ([&] {
            const auto pending = std::ranges::find (
              _state->pending_remote_source_cleanups, close_completion,
              &spot_node_builder_state_t::pending_remote_source_cleanup_t::close_completion);
            return pending == _state->pending_remote_source_cleanups.end ()
                     ? std::nullopt
                     : pending->settled_leave;
        });
        if (pending_leave_fence) {
            const auto submitted = co_await submit_remote_actor_leave_async (
              late_transfer_id, source_actor, source_spot_id, source_spot_generation,
              target_spot_id, *pending_leave_fence);
            if (!submitted)
                leave_failure = submitted.exception ();
        }
    }
    catch (...) {
        leave_failure = std::current_exception ();
    }
    co_await _state->lane.run_task ([&] {
        const auto pending = std::ranges::find (
          _state->pending_remote_source_cleanups, close_completion,
          &spot_node_builder_state_t::pending_remote_source_cleanup_t::close_completion);
        if (pending != _state->pending_remote_source_cleanups.end ()) {
            pending->settled_leave.reset ();
            pending->close_completion.reset ();
        }
        if (const auto host = _state->native_node.lock ())
            host->signal_dispatch_activity ();
    });
    if (leave_failure)
        _state->runtime_failures ()->report_diagnostic (std::move (leave_failure));
    co_return;
}

bool spot_node_runtime_t::actor_transfer_marker_enabled (
  message_flow_result_t result) const noexcept
{
    return message_flow_tracer_t (_state->dispatch)
      .enabled_for (message_flow_outcome_t::dispatched, result);
}

void spot_node_runtime_t::emit_actor_transfer_marker (std::string marker,
                                                      const actor_ref_t &actor_ref,
                                                      std::string transfer_id,
                                                      std::optional<spot_id_t> spot_id,
                                                      std::optional<node_rid_t> target_node_rid,
                                                      std::exception_ptr exception) const
{
    auto build_event = [&] {
        return message_flow_event_t{
          .outcome = message_flow_outcome_t::dispatched,
          .surface = dispatch_error_surface_t::spot_actor,
          .message_kind = dispatch_message_kind_t::actor_request,
          .packet_name = marker,
          .channel_name = target_node_rid
                            ? std::make_optional (std::string (target_node_rid->value ()))
                            : std::nullopt,
          .correlation_id = transfer_id,
          .source_rid = std::string (_state->node_rid.value ()),
          .spot_id = spot_id,
          .actor_id = std::string (actor_ref.actor_id ().value ()),
          .exception = exception,
          .flow_id = transfer_id,
          .flow_origin = flow_origin_t::lifecycle};
    };
    const auto tracer = message_flow_tracer_t (_state->dispatch);
    if (exception)
        tracer.trace (message_flow_outcome_t::dispatched, message_flow_result_t::failed,
                      build_event);
    else
        tracer.trace (message_flow_outcome_t::dispatched, transfer_id, build_event);
}

} // namespace detail

} // namespace zlink::framework
