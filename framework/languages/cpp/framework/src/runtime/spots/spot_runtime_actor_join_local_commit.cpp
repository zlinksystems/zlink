/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/messaging/application_failure.hpp"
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

namespace detail
{

void order_bound_session_handoff (std::vector<detail::handoff_packet_t> &backlog)
{
    std::map<std::uint64_t, std::vector<std::size_t>> positions_by_binding;
    for (std::size_t index = 0; index < backlog.size (); ++index) {
        const auto binding =
          handoff_u64 (backlog[index].metadata, detail::bound_session_relay_binding_key);
        const auto sequence =
          handoff_u64 (backlog[index].metadata, detail::bound_session_relay_sequence_key);
        if (sequence && *sequence != 0)
            positions_by_binding[binding.value_or (0)].push_back (index);
    }
    for (const auto &[binding, positions] : positions_by_binding) {
        (void) binding;
        if (positions.size () < 2)
            continue;
        std::vector<std::pair<std::uint64_t, detail::handoff_packet_t>> ordered;
        ordered.reserve (positions.size ());
        for (const auto position : positions) {
            const auto sequence =
              handoff_u64 (backlog[position].metadata, detail::bound_session_relay_sequence_key);
            ordered.emplace_back (*sequence, std::move (backlog[position]));
        }
        std::stable_sort (
          ordered.begin (), ordered.end (),
          [] (const auto &left, const auto &right) { return left.first < right.first; });
        for (std::size_t index = 0; index < positions.size (); ++index)
            backlog[positions[index]] = std::move (ordered[index].second);
    }
}

namespace
{

// Entry messages and destroy use the Actor mailbox, not the Spot lifecycle
// queue. Keep its head until the joined callback finishes, including failure.
struct entry_joined_hold_t
{
    task_completion_source_t<void> terminal;
    ~entry_joined_hold_t () { terminal.complete (result_t<void>::success ()); }
};

// Stores the creation callback's result where the Spot turn and the commit share it. A
// failed callback ends the turn normally; the commit reports the failure.
task_t<void>
store_create_result (task_t<actor_create_response_t> pending,
                     std::shared_ptr<std::optional<result_t<actor_create_response_t>>> outcome)
{
    outcome->emplace (co_await runtime::await_result (std::move (pending)));
}

} // namespace

task_t<std::function<void (std::function<void (result_t<void>)>)>>
spot_node_runtime_t::commit_accepted_actor_join (
  const std::string &key,
  spot_context_t &context,
  const actor_ref_t &committed,
  std::type_index actor_type,
  void *actor,
  const spot_actor_admission_callbacks_t &admission,
  bool create_entry_actor,
  const zlink::message_t &create_request,
  std::string operation_id,
  bool &authority_committed,
  std::optional<std::chrono::steady_clock::time_point> deadline,
  std::optional<spot_id_t> source,
  std::optional<std::uint64_t> expected_source_membership_epoch,
  std::string_view create_content_type,
  spot_actor_join_result_t *entry_response,
  std::function<void ()> on_leave_commit)
{
    authority_committed = false;
    struct commit_plan_t
    {
        std::optional<spot_context_t> previous_context;
        std::shared_ptr<runtime::host::mesh_node_t> native_node;
        std::shared_ptr<void> target_spot_instance;
        serializer_registry_t *serializers = nullptr;
        std::string node_rid;
        spot_id_t target_spot_id;
        std::uint64_t source_membership_epoch = 0;
        bool create_entry_actor = false;
        bool create_native_actor = false;
        bool valid = false;
    };
    auto &target_state = *context._state;
    const auto plan =
      _state->lane
        .run ([&] {
            commit_plan_t result;
            const auto target = find_context_core (context.spot_id ());
            if (!target || target->_state.get () != context._state.get ()
                || !target_state.accepts_membership_core (*_state)) {
                return result;
            }
            if (const auto previous = _state->actor_spot_ids.find (key);
                previous != _state->actor_spot_ids.end ()) {
                auto previous_context = find_context_core (previous->second);
                if (previous_context)
                    result.previous_context.emplace (std::move (*previous_context));
            }
            if (expected_source_membership_epoch)
                result.source_membership_epoch = *expected_source_membership_epoch;
            else if (const auto epoch = _state->actor_membership_epochs.find (key);
                     epoch != _state->actor_membership_epochs.end ())
                result.source_membership_epoch = epoch->second;
            result.native_node = _state->native_node.lock ();
            result.target_spot_instance = target_state.spot_instance;
            result.serializers =
              target_state.channel_runtime ? target_state.channel_runtime->serializers : nullptr;
            result.node_rid = detail::effective_spot_node_rid (_state->snapshot);
            result.target_spot_id = target_state.spot_id;
            result.create_entry_actor = create_entry_actor && target_state.is_entry_spot ()
                                        && !_state->actor_created_keys.contains (key)
                                        && admission.on_create_actor;
            result.create_native_actor = result.native_node && !_state->native_actors.contains (key)
                                         && !_state->mesh_runtime_owned_native_actor_ids.contains (
                                           std::string (committed.actor_id ().value ()));
            result.valid = true;
            return result;
        })
        .get ();
    if (!plan.valid) {
        throw framework_exception_t (framework_error_kind_t::not_found,
                                     "target spot is not registered");
    }
    const auto caller_owns_source_turn =
      plan.previous_context && plan.previous_context->_state->owns_current_serial_turn ();
    bool created_entry_actor = false;
    if (plan.create_entry_actor) {
        if (!plan.serializers) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "spot create actor requires a serializer registry");
        }
        const auto create_result =
          std::make_shared<std::optional<result_t<actor_create_response_t>>> ();
        const auto create_actor = [&] {
            return store_create_result (
              admission.on_create_actor (plan.target_spot_instance.get (), actor, create_request,
                                         *plan.serializers, create_content_type),
              create_result);
        };
        const bool caller_owns_target_turn =
          caller_owns_source_turn && plan.previous_context->_state.get () == context._state.get ();
        if (caller_owns_target_turn)
            co_await create_actor ();
        else
            co_await target_state.run_serial_task ("spot-actor-create", create_actor);
        const auto &response = create_result->value ().value ();
        if (entry_response)
            *entry_response = {response.accepted, response.reply};
        if (!response.accepted) {
            if (!entry_response)
                throw framework_exception_t (framework_error_kind_t::rejected,
                                             "Entry Spot rejected Actor creation");
            co_return std::function<void (std::function<void (result_t<void>)>)>{};
        }
        created_entry_actor =
          _state->lane
            .run ([&] {
                const auto target = find_context_core (plan.target_spot_id);
                const auto generation = _state->actor_generations.find (key);
                if (!target || target->_state.get () != context._state.get ()
                    || !target_state.accepts_membership_core (*_state)
                    || target_state.spot_instance.get () != plan.target_spot_instance.get ()
                    || _state->actor_disposed (key)
                    || (generation != _state->actor_generations.end ()
                        && generation->second != committed.object_generation ())) {
                    return false;
                }
                _state->actor_created_keys.insert (key);
                return true;
            })
            .get ();
        if (!created_entry_actor) {
            throw framework_exception_t (framework_error_kind_t::not_found,
                                         "target spot is not registered");
        }
    }
    // Lane only. Another leave or a later rejoin of the same source advances the epoch.
    const auto left_source = [&] {
        const auto current = _state->actor_spot_ids.find (key);
        if (current == _state->actor_spot_ids.end () || current->second != *source)
            return true;
        const auto epoch = _state->actor_membership_epochs.find (key);
        const auto current_epoch =
          epoch == _state->actor_membership_epochs.end () ? std::uint64_t{0} : epoch->second;
        return current_epoch != plan.source_membership_epoch;
    };
    /*
     * Publish membership before lifecycle callbacks. Application callbacks
     * observe the committed target Context, and a callback failure must not
     * roll authority back to the previous owner.
     */
    auto services = _state->lane.run ([&] { return _state->root_services; }).get ();
    if (services && _state->location_lifecycle) {
        auto &repository = services->get_required<location_repository_t> ();
        const auto authority_key = runtime::actor_authority_key (committed.actor_id ().value ());
        auto current = co_await repository.read_authority (authority_key);
        std::optional<framework_error_kind_t> commit_failure;
        for (;;) {
            const auto *snapshot = std::get_if<authority_snapshot_t> (&current);
            auto member = snapshot
                            ? runtime::decode_direct_actor_authority_payload (snapshot->payload)
                            : std::nullopt;
            if (snapshot && snapshot->object_generation != committed.object_generation ())
                throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                             "Actor generation does not match current authority");
            if (!member)
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "Actor membership authority is unavailable");
            if (member->has_relocation_state
                || (snapshot->aggregate && snapshot->aggregate->relocation)
                || member->state == runtime::actor_authority_state_t::closing)
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "Actor membership is sealed");
            if (plan.previous_context
                && snapshot->allocation.target.node_rid.value () != plan.node_rid)
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "Actor is owned by another MeshNode");
            if (source && member->current_spot_id != std::string (*source)) {
                if (member->current_spot_id != std::string (target_state.spot_id))
                    throw framework_exception_t (framework_error_kind_t::not_found,
                                                 "Actor already left the source Spot");
                // An earlier leave can have failed after its Store commit. This one publishes the
                // route that the Store already names, as a repeated Join does.
                if (_state->lane.run (left_source).get ())
                    co_return std::function<void (std::function<void (result_t<void>)>)>{};
            }
            if (source && _state->lane.run (left_source).get ())
                throw framework_exception_t (framework_error_kind_t::not_found,
                                             "Actor already left the source Spot");
            if (commit_failure)
                throw framework_exception_t (*commit_failure, "Actor membership commit conflicted");
            const auto kind = target_state.is_entry_spot ()
                                ? runtime::actor_authority_spot_kind_t::entry
                                : runtime::actor_authority_spot_kind_t::user;
            const auto generation =
              target_state.is_entry_spot ()
                ? (plan.native_node ? plan.native_node->status ().lifecycle_generation ()
                                    : target_state.object_generation)
                : target_state.object_generation;
            if (member->current_spot_id != std::string (target_state.spot_id)
                || member->current_spot_generation != generation
                || member->current_spot_kind != kind) {
                member->current_spot_id = std::string (target_state.spot_id);
                member->current_spot_generation = generation;
                member->current_spot_kind = kind;
                std::function<task_t<void> (std::optional<authority_snapshot_t>)> confirm;
                if (plan.native_node)
                    confirm = co_await plan.native_node->prepare_store_ready (
                      {runtime::stateful::object_kind_t::actor,
                       std::string (committed.actor_id ().value ()), snapshot->object_generation,
                       snapshot->authority_owner_generation, snapshot->allocation.target.mesh_name,
                       std::string (snapshot->allocation.target.node_rid.value ())});
                const auto stored = co_await repository.compare_exchange_authority (
                  authority_key, snapshot->store_version,
                  authority_put_t{runtime::encode_actor_authority_payload (*member), deadline});
                if (std::holds_alternative<authority_generation_exhausted_t> (stored))
                    throw framework_exception_t (framework_error_kind_t::internal_failure,
                                                 "Actor authority generation is exhausted");
                if (const auto *conflict = std::get_if<authority_conflict_t> (&stored)) {
                    current = conflict->current;
                    commit_failure =
                      conflict->membership_failure.value_or (framework_error_kind_t::unavailable);
                    continue;
                }
                if (const auto *ready = std::get_if<authority_stored_t> (&stored); ready && confirm)
                    co_await confirm (ready->snapshot);
            }
            break;
        }
    }
    authority_committed = true;
    const auto location_updated =
      update_actor_location_after_move (_state, committed, target_state, false);
    if (!location_updated) {
        throw framework_exception_t (detail::failure_kind (location_updated),
                                     location_updated.error ()
                                       ? location_updated.error ()->what ()
                                       : "actor committed location update failed");
    }
    std::unique_ptr<runtime::host::actor_t> native_actor;
    if (plan.create_native_actor) {
        native_actor = std::make_unique<runtime::host::actor_t> (plan.native_node->create_actor (
          std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (committed)),
          std::string (committed.actor_id ().value ())));
    }
    std::function<result_t<void> (const actor_ref_t &)> update_actor_registry_ref;
    struct leave_projection_t
    {
        std::shared_ptr<spot_context_state_t> context;
        std::shared_ptr<void> spot_instance;
        std::function<task_t<void> (void *, void *)> callback;
        std::shared_ptr<void> actor_instance;
    } leave;
    // Host stop waits for this claim, so a committed leave still reaches its Spot.
    std::shared_ptr<void> claim;
    std::optional<entry_joined_hold_t> entry_joined;
    std::optional<task_t<void>> source_handler;
    std::uint64_t committed_membership_epoch = 0;
    bool superseded = false;
    const auto route_committed =
      _state->lane
        .run ([&] {
            const auto target = find_context_core (plan.target_spot_id);
            if (!target || target->_state.get () != context._state.get ()
                || !target_state.accepts_membership_core (*_state)
                || target_state.spot_instance.get () != plan.target_spot_instance.get ()) {
                return false;
            }
            if (source && left_source ()) {
                superseded = true;
                return false;
            }
            std::optional<spot_context_t> previous_context;
            if (const auto previous = _state->actor_spot_ids.find (key);
                previous != _state->actor_spot_ids.end ()) {
                auto selected = find_context_core (previous->second);
                if (selected)
                    previous_context.emplace (std::move (*selected));
            }
            if (on_leave_commit && target_state.spot_serial_executor) {
                auto mailbox = target_state.spot_serial_executor->actor_executor (key);
                if (mailbox) {
                    auto held = mailbox->queue ()->retain_mailbox_until (
                      entry_joined.emplace ().terminal.task ());
                    if (!held)
                        report_actor_join_failure (_state, committed, plan.target_spot_id,
                                                   operation_id, held);
                }
            }
            if (previous_context)
                decrement_actor_count_unlocked (*previous_context->_state);
            // Replace the native projection without discarding the committed owner fence.
            _state->native_actors.erase (key);
            _state->actor_cleanups.erase (key);
            if (native_actor && !_state->native_actors.contains (key)
                && !_state->mesh_runtime_owned_native_actor_ids.contains (
                  std::string (committed.actor_id ().value ()))) {
                _state->native_actors.emplace (key, std::move (native_actor));
            }
            detail::retire_lost_entry_queue (target_state, key);
            detail::record_actor_context_route_unlocked (*_state, key, plan.node_rid, target_state,
                                                         committed.object_generation ());
            committed_membership_epoch = _state->actor_membership_epochs[key];
            update_actor_registry_ref = _state->update_actor_registry_ref;
            if (previous_context) {
                const auto previous_admission =
                  previous_context->_state->actor_admissions.find (actor_type);
                if (previous_admission != previous_context->_state->actor_admissions.end ()
                    && previous_admission->second.on_leave_actor
                    && previous_context->_state->spot_instance) {
                    leave.context = previous_context->_state;
                    if (on_leave_commit
                        && leave.context->execution_mode == user_spot_execution_mode_t::per_actor
                        && leave.context->spot_serial_executor) {
                        auto mailbox =
                          leave.context->spot_serial_executor->find_actor_executor (key);
                        if (mailbox)
                            source_handler.emplace (mailbox->queue ()->started_handlers_ended ());
                    }
                    if (leave.context->admit (true))
                        claim = std::shared_ptr<void> (
                          leave.context.get (),
                          [owner = leave.context] (void *) { owner->leave_callback (); });
                    leave.spot_instance = previous_context->_state->spot_instance;
                    leave.callback = previous_admission->second.on_leave_actor;
                    if (const auto instance = _state->actor_instances.find (key);
                        instance != _state->actor_instances.end ())
                        leave.actor_instance = instance->second;
                }
            }
            return true;
        })
        .get ();
    if (superseded)
        co_return std::function<void (std::function<void (result_t<void>)>)>{};
    if (!route_committed) {
        throw framework_exception_t (framework_error_kind_t::not_found,
                                     "target spot is not registered");
    }
    if (update_actor_registry_ref) {
        const auto updated = update_actor_registry_ref (committed);
        if (!updated) {
            throw framework_exception_t (detail::failure_kind (updated),
                                         updated.error () ? updated.error ()->what ()
                                                          : "actor ref update failed");
        }
    }
    if (actor_transfer_marker_enabled ()) {
        emit_actor_transfer_marker ("location_committed", committed,
                                    operation_id.empty () ? key : operation_id, context.spot_id (),
                                    _state->node_rid);
    }

    if (source && plan.native_node) {
        const auto still_current = [&] {
            const auto current = _state->actor_spot_ids.find (key);
            if (current == _state->actor_spot_ids.end () || current->second != target_state.spot_id)
                return false;
            const auto epoch = _state->actor_membership_epochs.find (key);
            return epoch != _state->actor_membership_epochs.end ()
                   && epoch->second == committed_membership_epoch;
        };
        std::optional<result_t<void>> native_failure;
        const auto object =
          co_await runtime::await_result (plan.native_node->resolve_actor_async (committed));
        if (!object) {
            native_failure.emplace (
              detail::propagate_failure<void> (object, "native Actor resolution failed"));
        } else if (object.value ()) {
            const auto recorded =
              co_await runtime::await_result (plan.native_node->objects ().record_membership_async (
                *object.value (), std::string (target_state.spot_id), std::string (*source)));
            if (!recorded) {
                native_failure.emplace (
                  detail::propagate_failure<void> (recorded, "native Actor membership failed"));
            } else {
                const auto error = recorded.value ();
                if (error != runtime::stateful::stateful_error_t::none
                    && error != runtime::stateful::stateful_error_t::not_found
                    && error != runtime::stateful::stateful_error_t::generation_stale) {
                    const auto kind = error == runtime::stateful::stateful_error_t::invalid
                                        ? framework_error_kind_t::internal_failure
                                        : framework_error_kind_t::unavailable;
                    const auto message =
                      error == runtime::stateful::stateful_error_t::conflict
                        ? "native Actor membership conflicted after leave commit"
                      : error == runtime::stateful::stateful_error_t::moving
                        ? "native Actor membership is moving after leave commit"
                        : "native Actor membership update rejected after leave commit";
                    native_failure.emplace (result_t<void>::failure (kind, message));
                }
            }
        }
        // The Store and route commit already stand; a superseded leave leaves native membership to
        // its successor, while a failure on the current epoch is reported instead of dropped.
        if (native_failure && _state->lane.run (still_current).get ())
            report_actor_control_terminal (_state, *native_failure,
                                           std::string (target_state.spot_id),
                                           std::string (committed.actor_id ().value ()));
    }
    // Reserve the departure before exposing a successful LeaveActor to a caller
    // that can immediately close the now-empty source. An ordinary Join still
    // returns its source callback to the Join completion owner.
    std::shared_ptr<deferred_barrier_t> departure;
    if (on_leave_commit && leave.callback && leave.context->serial_queue) {
        auto reserved = leave.context->serial_queue->reserve_barrier_next ("spot-actor-leave");
        if (reserved)
            departure = reserved.value ();
    }
    std::shared_ptr<serial_turn_t> joined_turn;
    if (!created_entry_actor && (admission.on_actor_joined || leave.callback)) {
        auto notification = target_state.run_serial_task ("spot-actor-joined", [&] {
            joined_turn = detail::capture_current_serial_turn ();
            return admission.on_actor_joined
                     ? admission.on_actor_joined (plan.target_spot_instance.get (), actor)
                     : task_t<void> (result_t<void>::success ());
        });
        if (on_leave_commit)
            on_leave_commit ();
        const auto joined = co_await runtime::await_result (std::move (notification));
        // The membership is committed: a callback failure is reported and the source still leaves.
        if (!joined)
            report_actor_join_failure (_state, committed, plan.target_spot_id, operation_id,
                                       joined);
    }
    entry_joined.reset ();
    // PerActor handlers do not share the Spot gate. A departing Actor may
    // still be finishing the handler that awaited this membership commit.
    if (source_handler)
        (void) co_await runtime::await_result (std::move (*source_handler));
    if (!leave.callback)
        co_return std::function<void (std::function<void (result_t<void>)>)>{};
    co_return [leave = std::move (leave), actor, state = _state, claim = std::move (claim),
               departure = std::move (departure), joined_turn = std::move (joined_turn)] (
                std::function<void (result_t<void>)> completed) mutable {
        auto notify = [leave, actor] {
            return leave.callback (leave.spot_instance.get (),
                                   leave.actor_instance ? leave.actor_instance.get () : actor);
        };
        auto settle = [state, spot_id = leave.context->spot_id, completed = std::move (completed),
                       claim = std::move (claim)] (result_t<void> left) mutable {
            report_actor_leave_failure (state, left, spot_id);
            if (completed)
                completed (std::move (left));
        };
        if (departure) {
            auto pending = departure->terminal ();
            const auto started = departure->activate_async (
              [queue = leave.context->serial_queue, notify = std::move (notify)] (auto complete) {
                  queue->begin_lifecycle_callback ();
                  auto callback = notify ();
                  detail::observe_task_terminal (
                    callback, [notify, complete = std::move (complete)] (
                                const result_t<void> &left) { complete (left); });
              });
            if (started)
                detail::observe_task_terminal (pending, std::move (settle));
            else
                settle (started);
        } else {
            leave.context->continue_serial_task_async ("spot-actor-leave", std::move (notify),
                                                       std::move (settle), std::move (joined_turn));
        }
    };
}

task_t<void> spot_node_runtime_t::replay_actor_handoff_batch (actor_ref_t actor_ref,
                                                              std::vector<handoff_packet_t> backlog,
                                                              service_provider_t services,
                                                              std::string transfer_id,
                                                              bool reuse_active_actor_queue,
                                                              std::function<bool ()> stop_requested)
{
    if (backlog.empty ())
        co_return;
    order_bound_session_handoff (backlog);
    const auto key = actor_key (actor_ref);
    std::optional<spot_id_t> location;
    std::shared_ptr<spot_context_state_t> context_state;
    std::shared_ptr<void> actor_instance;
    std::type_index actor_type{typeid (void)};
    co_await _state->lane.run_task ([&] {
        if (const auto local = _state->actor_spot_ids.find (key);
            local != _state->actor_spot_ids.end ()) {
            location = local->second;
        } else if (const auto routed = _state->actor_routes.find (key);
                   routed != _state->actor_routes.end ()) {
            location = routed->second.spot_id;
        }
        const auto factory = _state->actor_factories.find (
          std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)));
        const auto actor = _state->actor_instances.find (key);
        if (location && factory != _state->actor_factories.end ()
            && actor != _state->actor_instances.end () && actor->second) {
            const auto context = find_context_core (*location);
            if (context && context->_state->spot_instance) {
                context_state = context->_state;
                if (const auto coordinator = context_state->ensure_spot_serial_executor ();
                    coordinator && !reuse_active_actor_queue)
                    (void) coordinator->ensure_actor_queue (key);
                actor_instance = actor->second;
                actor_type = factory->second.actor_type;
            }
        }
    });

    struct fail_handoff_packet_t
    {
        static task_t<void> run (std::decay_t<decltype (_state)> node,
                                 std::decay_t<decltype (actor_ref)> actor_ref,
                                 std::decay_t<decltype (transfer_id)> transfer_id,
                                 handoff_packet_t packet,
                                 framework_error_kind_t kind,
                                 std::string message)
        {
            const auto terminal_route =
              packet.is_request ? handoff_terminal_route (packet.identity, packet.metadata)
                                : std::nullopt;
            const auto failure = result_t<zlink::message_t>::failure (kind, std::move (message));
            if (spot_node_runtime_t (node).actor_transfer_marker_enabled (
                  message_flow_result_t::failed)) {
                spot_node_runtime_t (node).emit_actor_transfer_marker (
                  "handoff_replay_failed", actor_ref, transfer_id, std::nullopt, std::nullopt,
                  failure.exception ());
            }
            const auto sent = co_await runtime::await_result (settle_handoff_packet (
              node, packet.application_record, packet.is_request, terminal_route, failure));
            if ((!sent || !sent.value ())
                && spot_node_runtime_t (node).actor_transfer_marker_enabled (
                  message_flow_result_t::failed)) {
                spot_node_runtime_t (node).emit_actor_transfer_marker (
                  "handoff_terminal_send_failed", actor_ref, transfer_id, std::nullopt,
                  std::nullopt,
                  !sent ? sent.exception ()
                        : std::make_exception_ptr (framework_exception_t (
                            framework_error_kind_t::unavailable,
                            "Actor handoff terminal send was not accepted")));
            }
        }
    };
    auto terminal_failure = [node = _state, actor_ref,
                             transfer_id] (handoff_packet_t &packet, framework_error_kind_t kind,
                                           std::string message) -> task_t<void> {
        return fail_handoff_packet_t::run (node, actor_ref, transfer_id, std::move (packet), kind,
                                           std::move (message));
    };
    if (!context_state || !location || !context_state->channel_runtime
        || !context_state->channel_runtime->serializers) {
        for (auto &packet : backlog) {
            if (!packet.is_request) {
                detail::dispatch_error_reporter_t (_state->dispatch).report_lazy ([&] {
                    auto event = message_dispatch_error_event_t{
                      .surface = dispatch_error_surface_t::spot_actor,
                      .message_kind = dispatch_message_kind_t::actor_send,
                      .reason = dispatch_error_reason_t::stale_target,
                      .action = dispatch_error_action_t::drop,
                      .packet_name = packet.packet_name,
                      .actor_id = std::string (actor_ref.actor_id ().value ()),
                      .mesh_name = _state->snapshot.name};
                    if (runtime::flow_context_t::tracing (
                          detail::message_flow_tracer_t (_state->dispatch).mode ())
                        && packet.application_record) {
                        const auto decoded = detail::decode_actor_packet_header (
                          packet.application_record->application_header (),
                          stream_message_kind_t::send, true);
                        const auto &header = decoded.value ();
                        event.flow_id = header.flow_id;
                        event.flow_origin = header.flow_origin;
                    }
                    return event;
                });
                runtime::runtime_metrics_t metrics (_state->monitoring);
                if (metrics.enabled ())
                    metrics.counter ("zlink.mesh_node.messages.dropped", "{message}", 1,
                                     {{"mesh_name", _state->snapshot.name},
                                      {"surface", "actor"},
                                      {"message_kind", "send"},
                                      {"reason", "stale_target"}});
            }
            co_await terminal_failure (packet, framework_error_kind_t::unavailable,
                                       "target Actor handoff replay owner is unavailable");
        }
        co_return;
    }
    for (auto &packet : backlog) {
        if (stop_requested && stop_requested ()) {
            co_await terminal_failure (packet, framework_error_kind_t::shutting_down,
                                       "target Actor handoff replay was cancelled during shutdown");
            continue;
        }
        if (spot_node_runtime_t (_state).actor_transfer_marker_enabled ()) {
            emit_actor_transfer_marker ("handoff_replay_enqueued", actor_ref, transfer_id,
                                        *location);
        }
        auto *invocation =
          packet.application_record ? packet.application_record->invocation () : nullptr;
        spot_inbound_message_t metadata =
          invocation ? std::move (invocation->second)
                     : spot_inbound_message_t{.content_type = std::move (packet.content_type),
                                              .values = std::move (packet.metadata)};
        const auto terminal_route = packet.is_request
                                      ? handoff_terminal_route (packet.identity, metadata.values)
                                      : std::nullopt;
        const auto replay_operation =
          terminal_route ? std::make_optional (terminal_route->operation) : std::nullopt;
        if (replay_operation) {
            const auto claim = _state->dispatched_request_replies.claim (
              actor_request_dedup_key (key, *replay_operation));
            if (claim.state != runtime::exactly_once_claim_state::claimed)
                continue;
        }
        const auto kind =
          packet.is_request ? spot_handler_kind_t::actor_request : spot_handler_kind_t::actor_send;
        result_t<zlink::message_t> result = result_t<zlink::message_t>::failure (
          framework_error_kind_t::internal_failure, "Actor handoff replay did not complete");
        std::exception_ptr replay_exception;
        std::optional<runtime::flow_context_t::scope_t> flow_scope;
        try {
            const auto mode = detail::message_flow_tracer_t (_state->dispatch).mode ();
            if (runtime::flow_context_t::tracing (mode) && packet.application_record) {
                const auto decoded = detail::decode_actor_packet_header (
                  packet.application_record->application_header (),
                  packet.is_request ? stream_message_kind_t::request : stream_message_kind_t::send,
                  true);
                const auto &header = decoded.value ();
                flow_scope.emplace (runtime::flow_context_t::enter (
                  header.flow_id, header.flow_origin, mode, flow_origin_t::inbound, std::nullopt));
            }
            if (packet.application_record && !packet.application_record->invocation ()) {
                runtime::stateful::with_accepted_application (
                  *packet.application_record->payload (), [&] (auto, const auto &application) {
                      std::array<std::span<const std::byte>, 2> descriptors;
                      auto parts =
                        application.parts ()
                          ? runtime::messaging::message_parts_t::borrow (*application.parts ())
                          : runtime::messaging::message_parts_t::borrow (
                              std::span<const std::span<const std::byte>> (descriptors)
                                .first (runtime::protocol::decode_application_part_views (
                                  application, descriptors)));
                      auto body = runtime::messaging::envelope_codec_t{}.decode_body (parts);
                      if (!body)
                          std::rethrow_exception (body.exception ());
                      packet.application_record->set_invocation (std::move (body.value ()),
                                                                 std::move (metadata));
                  });
                metadata = std::move (packet.application_record->invocation ()->second);
            }
            result = result_t<zlink::message_t>::success (
              co_await spot_handler_registry_t (context_state)
                .invoke_erased (
                  {}, kind, packet.packet_name, {}, actor_type, context_state->spot_instance.get (),
                  actor_instance.get (), services, *context_state->channel_runtime->serializers,
                  packet.application_record && packet.application_record->invocation ()
                    ? packet.application_record->invocation ()->first
                    : zlink::message_t::from (std::move (packet.payload)),
                  std::move (metadata), true, key, std::string (*location), {},
                  reuse_active_actor_queue
                    ? spot_handler_registry_t::actor_queue_dispatch_t::current_turn
                    : spot_handler_registry_t::actor_queue_dispatch_t::acquire,
                  {}, {}, 0, {}, {}, {}, packet.application_record, {},
                  actor_ref.actor_id ().value ()));
        }
        catch (const framework_exception_t &) {
            replay_exception = std::current_exception ();
            result = detail::result_access_t::failure<zlink::message_t> (
              runtime::messaging::handler_failure (replay_exception));
        }
        catch (...) {
            replay_exception = std::current_exception ();
            result = detail::result_access_t::failure<zlink::message_t> (
              runtime::messaging::application_failure_from_current_exception ());
        }
        if (replay_operation) {
            const auto dedup_key = actor_request_dedup_key (key, *replay_operation);
            if (result)
                (void) _state->dispatched_request_replies.complete (dedup_key, result.value ());
            else
                (void) _state->dispatched_request_replies.erase (dedup_key);
        }
        if (!result
            && spot_node_runtime_t (_state).actor_transfer_marker_enabled (
              message_flow_result_t::failed)) {
            emit_actor_transfer_marker ("handoff_replay_failed", actor_ref, transfer_id,
                                        std::nullopt, std::nullopt,
                                        replay_exception ? replay_exception : result.exception ());
        }
        const auto sent = co_await runtime::await_result (settle_handoff_packet (
          _state, packet.application_record, packet.is_request, terminal_route, result));
        if ((!sent || !sent.value ())
            && spot_node_runtime_t (_state).actor_transfer_marker_enabled (
              message_flow_result_t::failed)) {
            emit_actor_transfer_marker ("handoff_terminal_send_failed", actor_ref, transfer_id,
                                        std::nullopt, std::nullopt,
                                        !sent ? sent.exception ()
                                              : std::make_exception_ptr (framework_exception_t (
                                                  framework_error_kind_t::unavailable,
                                                  "Actor handoff terminal send was not accepted")));
        }
    }
}

void spot_node_runtime_t::replay_actor_handoff_until_move_closed (const actor_ref_t &actor_ref)
{
    replay_actor_handoff_core (actor_ref).result ().value ();
}

task_t<void>
spot_node_runtime_t::replay_actor_handoff_until_move_closed_async (actor_ref_t actor_ref)
{
    co_await replay_actor_handoff_core (actor_ref);
}

task_t<std::size_t> spot_node_runtime_t::sweep_abandoned_actor_leaves_async (
  std::function<void ()> after_coordinator_snapshot)
{
    struct pending_leave_identity_t
    {
        std::string key;
        std::string transfer_id;
        std::uint64_t source_generation;
        std::string source_spot_id;
        std::string target_spot_id;
        runtime::protocol::actor_route_fence_t target_fence;
    };
    const auto state = _state;
    auto identities = co_await state->lane.run_task ([state] {
        std::vector<pending_leave_identity_t> result;
        result.reserve (state->pending_remote_actor_leaves.size ());
        for (const auto &pending : state->pending_remote_actor_leaves)
            result.push_back ({actor_key (pending.source_actor), pending.transfer_id,
                               pending.source_actor.object_generation (), pending.source_spot_id,
                               pending.target_spot_id, pending.target_fence});
        return result;
    });
    std::erase_if (identities, [state] (const auto &identity) {
        return state->actor_transfer_coordinator->matches_remote_source_transfer (
          identity.key, identity.transfer_id);
    });
    const auto identity_key = [] (const auto &identity) {
        return std::pair<std::string_view, std::string_view>{identity.key, identity.transfer_id};
    };
    std::ranges::sort (identities, {}, identity_key);
    if (after_coordinator_snapshot)
        after_coordinator_snapshot ();
    co_return co_await state->lane.run_task ([state, &identities, identity_key] {
        return std::erase_if (state->pending_remote_actor_leaves, [&] (const auto &entry) {
            const auto key = actor_key (entry.source_actor);
            const auto candidates = std::ranges::equal_range (
              identities, std::pair<std::string_view, std::string_view>{key, entry.transfer_id}, {},
              identity_key);
            return std::ranges::any_of (candidates, [&] (const auto &identity) {
                return identity.source_generation == entry.source_actor.object_generation ()
                       && identity.source_spot_id == entry.source_spot_id
                       && identity.target_spot_id == entry.target_spot_id
                       && identity.target_fence == entry.target_fence;
            });
        });
    });
}

task_t<void> spot_node_runtime_t::discard_source_actor_leaves (actor_ref_t actor_ref)
{
    const auto state = _state;
    const auto key = actor_key (actor_ref);
    co_await state->lane.run_task ([state, &key] {
        std::erase_if (state->pending_remote_actor_leaves,
                       [&] (const auto &entry) { return actor_key (entry.source_actor) == key; });
    });
}

task_t<void> spot_node_runtime_t::replay_actor_handoff_core (const actor_ref_t &actor_ref)
{
    auto owner = std::make_shared<spot_node_runtime_t> (_state);
    auto opened = owner->open_local_actor_handoff (actor_ref);
    detail::observe_task_completion (opened, [owner] (const result_t<result_t<void>> &terminal) {
        if (!terminal || !terminal.value ())
            owner->_state->runtime_failures ()->report (terminal ? terminal.value ().exception ()
                                                                 : terminal.exception ());
    });
    return task_t<void> (result_t<void>::success ());
}

} // namespace detail

} // namespace zlink::framework
