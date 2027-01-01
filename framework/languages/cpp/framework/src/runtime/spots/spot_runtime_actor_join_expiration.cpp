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

namespace zlink::framework
{

namespace
{
void erase_retired_actor_route_on_lane (detail::spot_node_builder_state_t &state,
                                        const detail::removed_actor_message_follow_t &entry,
                                        bool retained_follow_route)
{
    assert (state.lane.is_on_lane ());
    const auto &key = entry.actor_key;
    const auto current_route = state.actor_routes.find (key);
    const bool same_route =
      current_route == state.actor_routes.end ()
      || (current_route->second.node_rid.value () == entry.target_route.node_rid.value ()
          && current_route->second.spot_id == entry.target_route.spot_id
          && current_route->second.spot_name == entry.target_route.spot_name);
    const auto current_generation = state.actor_generations.find (key);
    if (!state.actor_authority_fences.contains (key) && !retained_follow_route && same_route
        && (current_generation == state.actor_generations.end ()
            || current_generation->second == entry.target_generation)) {
        if (const auto spot = state.actor_spot_ids.find (key);
            spot != state.actor_spot_ids.end () && spot->second == entry.target_route.spot_id) {
            state.actor_spot_ids.erase (spot);
            state.actor_membership_epochs.erase (key);
        }
        state.actor_routes.erase (key);
        state.native_actors.erase (key);
    }
}
} // namespace

namespace detail
{

static std::chrono::steady_clock::time_point
source_cleanup_due_at (const spot_node_builder_state_t::pending_remote_source_cleanup_t &cleanup)
{
    if (cleanup.close_completion) {
        const auto close = cleanup.close_completion->task ();
        if (!close.await_ready () || (cleanup.settled_leave && close.result ()))
            return std::chrono::steady_clock::time_point::max ();
    }
    if (cleanup.leave_completed)
        return cleanup.not_before;
    if (cleanup.leave_submitted)
        return std::chrono::steady_clock::time_point::max ();
    return std::max (cleanup.not_before, cleanup.leave_deadline);
}

task_t<std::optional<std::chrono::steady_clock::time_point>>
spot_node_runtime_t::next_management_activity_on_lane_async (
  std::shared_ptr<spot_node_builder_state_t> state,
  std::optional<std::chrono::steady_clock::time_point> next)
{
    co_return co_await state->lane.run_task ([state, next] () mutable {
        for (const auto &entry : state->pending_handoff_requests) {
            if (!next || entry.second.deadline < *next)
                next = entry.second.deadline;
        }
        for (const auto &cleanup : state->pending_remote_source_cleanups) {
            const auto deadline = source_cleanup_due_at (cleanup);
            if (deadline != std::chrono::steady_clock::time_point::max ()
                && (!next || deadline < *next))
                next = deadline;
        }
        return next;
    });
}

task_t<std::optional<std::chrono::steady_clock::time_point>>
spot_node_runtime_t::next_management_activity_async () const
{
    std::optional<std::chrono::steady_clock::time_point> next;
    try {
        next = _state->actor_transfer_coordinator->next_activity ();
        // The owner already published an exact bound unless pending cleanup
        // requires its lane. Keep that decision before creating an awaitable frame.
        if (const auto own = _state->management_next_due.load (std::memory_order_acquire);
            own != spot_node_builder_state_t::management_due_now) {
            if (own != spot_node_builder_state_t::management_never_due) {
                const auto deadline =
                  std::chrono::steady_clock::time_point (std::chrono::steady_clock::duration (own));
                if (!next || deadline < *next)
                    next = deadline;
            }
            return task_t<std::optional<std::chrono::steady_clock::time_point>> (
              result_t<std::optional<std::chrono::steady_clock::time_point>>::success (next));
        }
    }
    catch (...) {
        return task_t<std::optional<std::chrono::steady_clock::time_point>> (
          result_access_t::failure<std::optional<std::chrono::steady_clock::time_point>> (
            std::current_exception ()));
    }
    return next_management_activity_on_lane_async (_state, next);
}

// Runs on the spot state lane after the management sweep.
static void publish_management_next_due_on_lane (spot_node_builder_state_t &state)
{
    auto next = spot_node_builder_state_t::management_never_due;
    if (!state.pending_remote_actor_leaves.empty ()
        || !state.pending_remote_source_cleanups.empty ())
        next = spot_node_builder_state_t::management_due_now;
    else
        for (const auto &entry : state.pending_handoff_requests)
            next = std::min (next, entry.second.deadline.time_since_epoch ().count ());
    state.management_next_due.store (next, std::memory_order_release);
}

static bool spot_management_due (const spot_node_builder_state_t &state,
                                 std::chrono::steady_clock::time_point now) noexcept
{
    return now.time_since_epoch ().count ()
           >= state.management_next_due.load (std::memory_order_acquire);
}

static task_t<std::optional<std::chrono::steady_clock::time_point>>
advance_due_spot_management_async (std::shared_ptr<spot_node_builder_state_t> state,
                                   std::chrono::steady_clock::time_point now,
                                   bool include_next_activity)
{
    spot_node_runtime_t owner (std::move (state));
    co_await owner.cleanup_expired_actor_admissions_at_async (now);
    if (!include_next_activity)
        co_return std::nullopt;
    co_return co_await owner.next_management_activity_async ();
}

static task_t<std::optional<std::chrono::steady_clock::time_point>>
advance_spot_management_async (std::shared_ptr<spot_node_builder_state_t> state,
                               bool include_next_activity)
{
    const auto now = std::chrono::steady_clock::now ();
    // Spec 08 section 4.2: the existing published bounds decide whether a
    // sweep is due. A known result does not need another coroutine owner.
    if (!spot_management_due (*state, now) && !state->actor_transfer_coordinator->due (now)) {
        try {
            if (!include_next_activity)
                return task_t<std::optional<std::chrono::steady_clock::time_point>> (
                  result_t<std::optional<std::chrono::steady_clock::time_point>>::success (
                    std::nullopt));
            return spot_node_runtime_t (std::move (state)).next_management_activity_async ();
        }
        catch (...) {
            return task_t<std::optional<std::chrono::steady_clock::time_point>> (
              result_access_t::failure<std::optional<std::chrono::steady_clock::time_point>> (
                std::current_exception ()));
        }
    }
    return advance_due_spot_management_async (std::move (state), now, include_next_activity);
}

task_t<std::optional<std::chrono::steady_clock::time_point>>
spot_node_runtime_t::advance_management_async (bool include_next_activity)
{
    return advance_spot_management_async (_state, include_next_activity);
}

std::size_t spot_node_runtime_t::cleanup_expired_actor_admissions_at (
  std::chrono::steady_clock::time_point now, std::function<void ()> after_coordinator_snapshot)
{
    return cleanup_expired_actor_admissions_at_async (now, std::move (after_coordinator_snapshot))
      .result ()
      .value ();
}

task_t<void> spot_node_runtime_t::discard_unclaimed_actor_admissions_async ()
{
    const auto state = _state;
    auto discarded =
      co_await state->actor_transfer_coordinator->discard_unclaimed_admissions_async ();
    for (auto &entry : discarded)
        co_await fail_handoff_backlog (state, std::move (entry.discarded_backlog));
}

task_t<std::size_t> spot_node_runtime_t::cleanup_expired_actor_admissions_at_async (
  std::chrono::steady_clock::time_point now, std::function<void ()> after_coordinator_snapshot)
{
    const auto state = _state;
    const auto native = co_await native_node_async ();
    const auto has_pending_restore = [&] (const std::string &transfer_id,
                                          const pending_actor_admission_t &admission) {
        if (!native)
            return false;
        const auto source =
          zlink::routing_id_t::from (std::string (admission.source_actor.node_rid ().value ()))
            .to_bytes ();
        return native->transport ().mailbox ().any_pending_infrastructure (
          [&] (const runtime::mesh::service_mailbox_record_t &record) {
              const auto *received_at =
                std::get_if<std::chrono::steady_clock::time_point> (&record.received_at);
              if (!received_at || *received_at >= admission.deadline || !record.reply_token ()
                  || record.source_routing_id != source
                  || record.source_node_generation != admission.source_node_generation)
                  return false;
              namespace protocol = runtime::protocol;
              try {
                  if (record.service_header ().kind
                      != protocol::service_command_t::kRelocationPrepare)
                      return false;
                  const auto *prepare =
                    std::get_if<protocol::relocation_prepare_t> (record.relocation_control.get ());
                  return prepare
                         && prepare->object.kind == protocol::relocation_object_kind_t::actor
                         && prepare->object.object_id == admission.source_actor.actor_id ().value ()
                         && protocol::actor_join_handoff_id (prepare->relocation) == transfer_id
                         && runtime::messaging::request_deadline_from_unix_ms (
                              prepare->deadline_unix_ms)
                              > now;
              }
              catch (const protocol::service_wire_error_t &) {
                  return false;
              }
          });
    };
    auto snapshot = co_await state->actor_transfer_coordinator->cleanup_expired_async (
      now, {}, has_pending_restore);
    const auto abandoned_leaves =
      co_await sweep_abandoned_actor_leaves_async (std::move (after_coordinator_snapshot));
    for (auto &entry : snapshot.expired_admissions) {
        if (actor_transfer_marker_enabled ())
            emit_actor_transfer_marker ("pending_admission_expired", entry.admission.source_actor,
                                        entry.transfer_id, entry.admission.target_spot_id);
        auto terminal = fail_handoff_backlog (state, std::move (entry.discarded_backlog));
        detail::observe_task_completion (terminal, [] (const result_t<void> &) {});
    }
    std::size_t removed = snapshot.expired_admissions.size () + abandoned_leaves;
    auto expired_requests = co_await state->lane.run_task ([&] {
        std::vector<spot_node_builder_state_t::pending_handoff_request_t> expired;
        for (auto pending = state->pending_handoff_requests.begin ();
             pending != state->pending_handoff_requests.end ();) {
            if (pending->second.deadline <= now) {
                expired.push_back (std::move (pending->second));
                pending = state->pending_handoff_requests.erase (pending);
            } else {
                ++pending;
            }
        }
        removed += std::erase_if (state->pending_remote_source_cleanups, [&] (const auto &entry) {
            return source_cleanup_due_at (entry) <= now;
        });
        publish_management_next_due_on_lane (*state);
        return expired;
    });
    removed += expired_requests.size ();
    for (auto &pending : expired_requests)
        settle_pending_handoff_request (std::move (pending), result_t<zlink::message_t>::failure (
                                                               framework_error_kind_t::unavailable,
                                                               "Actor handoff request expired"));
    const auto removed_message_follow_routes =
      _state->actor_transfer_coordinator->remove_expired_message_follow (now);
    std::vector<std::pair<actor_ref_t, std::string>> removed_route_markers;
    if (!removed_message_follow_routes.empty ()) {
        std::vector<bool> retained_follow_routes;
        retained_follow_routes.reserve (removed_message_follow_routes.size ());
        for (const auto &entry : removed_message_follow_routes)
            retained_follow_routes.push_back (
              _state->actor_transfer_coordinator->has_message_follow_route (entry.actor_key));
        co_await _state->lane.run_task ([&] {
            const auto local_node_rid =
              node_rid_t::from_string (detail::effective_spot_node_rid (_state->snapshot));
            for (std::size_t index = 0; index < removed_message_follow_routes.size (); ++index) {
                const auto &entry = removed_message_follow_routes[index];
                const auto &key = entry.actor_key;
                // Message Follow ended (§10.4-3): remove the retained route. The
                // current local authority and any other retained source fences
                // remain independent from this expired source route.
                erase_retired_actor_route_on_lane (*_state, entry, retained_follow_routes[index]);
                const auto separator = key.find (':');
                if (separator != std::string::npos) {
                    removed_route_markers.emplace_back (
                      ::zlink::framework::detail::actor_ref_access_t::make (
                        local_node_rid, key.substr (0, separator), key.substr (separator + 1),
                        entry.source_fence.object_generation, _state->snapshot.name),
                      entry.transfer_id.empty () ? key : entry.transfer_id);
                }
                ++removed;
            }
            return true;
        });
    }
    if (actor_transfer_marker_enabled ()) {
        for (const auto &[actor_ref, transfer_id] : removed_route_markers)
            emit_actor_transfer_marker ("message_follow_route_removed", actor_ref, transfer_id);
    }
    // After relay-ready is accepted, an unknown cutover outcome cannot reopen
    // source dispatch (04-relocation-flow §9). At the reconciliation deadline,
    // adopt a visible target commit or fail the parked requests Unavailable.
    // A source-owner snapshot cannot authorize replay: the target may still
    // commit within its Restore validity.
    const auto expired_reconciles = _state->actor_transfer_coordinator->take_due_reconciles (now);
    for (const auto &expired : expired_reconciles) {
        const auto &key = expired.actor_key;
        const auto separator = key.find (':');
        if (separator == std::string::npos)
            continue;
        const auto [generation, local_node_rid] = co_await _state->lane.run_task ([&] {
            std::uint64_t value = 0;
            if (const auto found = _state->actor_generations.find (key);
                found != _state->actor_generations.end ()) {
                value = found->second;
            }
            return std::make_pair (
              value, node_rid_t::from_string (detail::effective_spot_node_rid (_state->snapshot)));
        });
        const auto actor_ref = ::zlink::framework::detail::actor_ref_access_t::make (
          local_node_rid, key.substr (0, separator), key.substr (separator + 1), generation,
          mesh_name ());

        if (!expired.context) {
            // No target identity was captured for this reconcile (a call
            // site outside spec 28's relay-ready-ambiguous FINALIZE case,
            // e.g. a target-local post-authority-commit failure): unchanged
            // prior behavior, not the Location-Store-reconciled outcomes
            // below, which require the captured identity to compare against.
            co_await replay_actor_handoff_until_move_closed_async (actor_ref);
            ++removed;
            continue;
        }

        bool target_committed = false;
        {
            const auto relocation_authority =
              co_await _state->lane.run_task ([&] { return _state->relocation_authority; });
            if (relocation_authority) {
                try {
                    const auto current = relocation_authority->read (
                      runtime::stateful::object_kind_t::actor, key.substr (separator + 1));
                    target_committed =
                      current && current->target.key == expired.context->target_fence.actor_id
                      && current->target.object_generation
                           == expired.context->target_fence.object_generation
                      && current->target.node_id
                           == expired.context->target_actor.node_rid ().value ()
                      && current->target.authority_owner_generation
                           == expired.context->target_fence.authority_owner_generation;
                }
                catch (...) {
                    target_committed = false;
                }
            }
        }
        if (actor_transfer_marker_enabled ()) {
            emit_actor_transfer_marker (target_committed ? "reconcile_deadline_adopted_target"
                                                         : "reconcile_deadline_fast_failed",
                                        actor_ref, key);
        }
        if (target_committed) {
            const auto state = _state;
            const auto ctx = *expired.context;
            const auto transfer_id = ctx.transfer_id.empty () ? key : ctx.transfer_id;
            bool submitted = false;
            const auto worker = co_await _state->lane.run_task ([&] {
                return _state->root_services ? framework_worker_executor_core (_state)
                                             : std::shared_ptr<runtime::offload_executor_t>{};
            });
            if (worker) {
                submitted = worker->try_submit_internal ([state, actor_ref, ctx, transfer_id] {
                    auto owner = std::make_shared<spot_node_runtime_t> (state);
                    auto task = owner->complete_remote_actor_transfer (
                      actor_ref, ctx.target_actor, ctx.target_route, ctx.source_fence,
                      {ctx.target_fence.target_node_routing_id,
                       ctx.target_fence.target_node_generation,
                       {},
                       ctx.target_fence.owner_lease_generation},
                      ctx.target_fence.authority_owner_generation, transfer_id);
                    detail::observe_task_completion (task, [owner] (const result_t<void> &) {});
                });
            }
            if (!submitted) {
                // Executor unavailable: cannot safely adopt the target route
                // without a place to drain the backlog through, so fall back
                // to the same fast-fail as the indeterminate case.
                auto task = fast_fail_reconcile_backlog (actor_ref, key);
                detail::observe_task_completion (task, [] (const result_t<void> &) {});
            }
        } else {
            auto task = fast_fail_reconcile_backlog (actor_ref, key);
            detail::observe_task_completion (task, [] (const result_t<void> &) {});
        }
        ++removed;
    }
    co_return removed;
}

std::vector<handoff_packet_t>
spot_node_runtime_t::take_actor_handoff_backlog (const actor_ref_t &actor_ref)
{
    return _state->actor_transfer_coordinator->take_backlog (actor_key (actor_ref));
}

bool spot_node_runtime_t::actor_transfer_in_progress (const actor_ref_t &actor_ref) const
{
    return !::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)
           && _state->actor_transfer_coordinator->blocks_dispatch (actor_key (actor_ref));
}

std::optional<spot_id_t> spot_node_runtime_t::resolve_entry_spot_id () const
{
    const auto node = native_node ();
    if (!node)
        return std::nullopt;
    return spot_id_t (node->entry_spot ().spot_id ());
}

task_t<bool> spot_node_runtime_t::entry_accepts_actor (std::string stable_type) const
{
    return _state->lane.run_task ([state = _state, stable_type = std::move (stable_type)] {
        const auto factory = state->actor_factories.find (stable_type);
        if (factory == state->actor_factories.end () || !state->snapshot.entry_spot_name)
            return false;
        const auto entry_id = state->spot_ids_by_name.find (*state->snapshot.entry_spot_name);
        if (entry_id == state->spot_ids_by_name.end ())
            return false;
        const auto entry = state->spot_contexts_by_id.find (std::string (entry_id->second));
        return entry != state->spot_contexts_by_id.end () && entry->second._state
               && entry->second._state->actor_admissions.contains (factory->second.actor_type);
    });
}

} // namespace detail

} // namespace zlink::framework
