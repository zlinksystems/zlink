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
} // namespace

namespace detail
{

void spot_node_runtime_t::on_destroy_actor (
  spot_node_builder_state_t::actor_close_authority_t close,
  spot_node_builder_state_t::actor_delete_authority_t remove)
{
    _state->lane.run_sync ([&] {
        _state->close_actor_authority = std::move (close);
        _state->delete_actor_authority = std::move (remove);
    });
}

void spot_node_runtime_t::on_actor_ref_updated (
  std::function<result_t<void> (const actor_ref_t &)> update_actor)
{
    _state->lane.run ([&] { _state->update_actor_registry_ref = std::move (update_actor); }).get ();
}

template <typename Work> auto spot_node_runtime_t::read_on_lane (Work work) const
{
    // run_sync rejects re-entry to the current state lane (state_lane.cpp:57-64).
    return _state->lane.is_on_lane () ? work () : _state->lane.run_sync (work);
}

std::optional<spot_id_t> spot_node_runtime_t::actor_spot (const actor_ref_t &actor_ref) const
{
    return read_on_lane ([&] () -> std::optional<spot_id_t> {
        const auto found = _state->actor_spot_ids.find (actor_key (actor_ref));
        if (found == _state->actor_spot_ids.end ()) {
            return std::nullopt;
        }
        return found->second;
    });
}

std::optional<result_t<void>>
spot_node_runtime_t::bound_session_cleanup_failure (const actor_ref_t &actor_ref) const
{
    return read_on_lane ([&] () -> std::optional<result_t<void>> {
        if (actor_ref.node_rid ().value () != detail::effective_spot_node_rid (_state->snapshot))
            return std::nullopt;
        const auto key = actor_key (actor_ref);
        const auto cleanup = _state->actor_cleanups.find (key);
        if (cleanup == _state->actor_cleanups.end ()
            || cleanup->second.generation != actor_ref.object_generation ()
            || _state->destroying_actors.contains (key))
            return std::nullopt;

        // disposal is the kind a push reports; a cleanup without one never installed authority.
        const auto kind = cleanup->second.disposal.value_or (framework_error_kind_t::not_found);
        return result_t<void>::failure (kind, kind == framework_error_kind_t::unavailable
                                                ? "Actor is no longer owned by this node"
                                                : "Actor is not current on this node");
    });
}

result_t<bool>
spot_node_runtime_t::validate_local_actor_release_on_lane (const actor_ref_t &actor_ref) const
{
    if (::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)) {
        return result_t<bool>::failure (framework_error_kind_t::invalid_operation,
                                        "ActorRef must identify an actor to destroy");
    }

    const auto local_node_rid = detail::effective_spot_node_rid (_state->snapshot);
    if (actor_ref.node_rid ().empty () || actor_ref.node_rid ().value () != local_node_rid) {
        return result_t<bool>::failure (framework_error_kind_t::invalid_operation,
                                        "ActorRef does not identify an actor on this node");
    }

    const auto key = actor_key (actor_ref);
    const auto generation = _state->actor_generations.find (key);
    if (generation == _state->actor_generations.end ()) {
        return result_t<bool>::success (false);
    }
    if (generation->second != actor_ref.object_generation ()) {
        return result_t<bool>::failure (framework_error_kind_t::invalid_operation,
                                        "ActorRef generation does not match the current actor");
    }
    if (const auto pending = _state->destroying_actors.find (key);
        pending != _state->destroying_actors.end ()
        && pending->second->generation == actor_ref.object_generation ()) {
        return result_t<bool>::success (false);
    }

    return result_t<bool>::success (true);
}

result_t<bool> spot_node_runtime_t::release_local_actor_on_lane (const actor_ref_t &actor_ref,
                                                                 framework_error_kind_t disposal)
{
    const auto selected = validate_local_actor_release_on_lane (actor_ref);
    if (!selected || !selected.value ())
        return selected;
    erase_local_actor_on_lane (actor_ref, disposal);
    return result_t<bool>::success (true);
}

void spot_node_runtime_t::erase_local_actor_on_lane (const actor_ref_t &actor_ref,
                                                     framework_error_kind_t disposal)
{
    const auto key = actor_key (actor_ref);
    const auto location = _state->actor_spot_ids.find (key);
    if (location != _state->actor_spot_ids.end ()) {
        const auto context = _state->spot_contexts_by_id.find (std::string (location->second));
        if (context != _state->spot_contexts_by_id.end () && context->second._state) {
            decrement_actor_count_unlocked (*context->second._state);
            if (context->second._state->spot_serial_executor)
                context->second._state->spot_serial_executor->erase_actor_queue (key);
        }
    }
    erase_actor_route_unlocked (*_state, key);
    _state->actor_created_keys.erase (key);
    _state->actor_cleanups.insert_or_assign (
      key, spot_node_builder_state_t::actor_cleanup_t{actor_ref.object_generation (), disposal});
    _state->erase_actor_instance (key);
    _state->actor_types_by_id.erase (std::string (actor_ref.actor_id ().value ()));
    _state->mesh_runtime_owned_native_actor_ids.erase (
      std::string (actor_ref.actor_id ().value ()));
    _state->core_actor_membership_epochs.erase (std::string (actor_ref.actor_id ().value ()));
    (void) _state->dispatched_request_replies.erase_if ([&] (const auto &request_key) {
        return request_key.starts_with (actor_request_dedup_prefix (key));
    });
}

task_t<result_t<void>>
cleanup_local_actor_resources (std::shared_ptr<runtime::host::mesh_node_t> native,
                               std::optional<service_provider_t> services,
                               actor_ref_t actor)
{
    if (services) {
        if (auto gateway = services->get<actor_gateway_runtime_t> ()) {
            const auto cleaned = co_await gateway->get ().destroy_actor_async (actor);
            if (!cleaned)
                co_return cleaned;
        }
    }
    if (native) {
        const auto cleaned = co_await native->destroy_application_actor_async (
          std::string (actor.actor_id ().value ()), actor.object_generation ());
        if (cleaned != runtime::stateful::stateful_error_t::none
            && cleaned != runtime::stateful::stateful_error_t::not_found)
            co_return result_t<void>::failure (framework_error_kind_t::internal_failure,
                                               "Local Actor native cleanup failed");
    }
    co_return result_t<void>::success ();
}

task_t<result_t<bool>> spot_node_runtime_t::discard_local_actor_async (
  actor_ref_t actor,
  runtime::serial_execution_queue_t::execution_status_t status,
  framework_error_kind_t disposal)
{
    const auto state = _state;
    auto [selected, queue] = co_await state->lane.run_task ([state, actor] {
        const auto selected =
          spot_node_runtime_t (state).validate_local_actor_release_on_lane (actor);
        std::shared_ptr<runtime::serial_execution_queue_t> queue;
        if (selected && selected.value ()) {
            const auto key = actor_key (actor);
            const auto member = state->actor_spot_ids.find (key);
            if (member != state->actor_spot_ids.end ()) {
                const auto context = state->spot_contexts_by_id.find (std::string (member->second));
                if (context != state->spot_contexts_by_id.end () && context->second._state) {
                    const auto executor = context->second._state->spot_serial_executor;
                    if (executor) {
                        if (const auto mailbox = executor->find_actor_executor (key))
                            queue = mailbox->queue ();
                    }
                }
            }
        }
        return std::pair{selected, std::move (queue)};
    });
    if (!selected || !selected.value ())
        co_return selected;
    if (queue)
        co_await queue->cancel_pending_async (status);
    auto [released, native, services] = co_await state->lane.run_task ([state, actor, disposal] {
        auto released = spot_node_runtime_t (state).release_local_actor_on_lane (actor, disposal);
        return std::tuple{std::move (released), state->native_node.lock (), state->root_services};
    });
    if (!released || !released.value ())
        co_return released;
    const auto cleaned =
      co_await cleanup_local_actor_resources (std::move (native), std::move (services), actor);
    if (!cleaned)
        co_return detail::propagate_failure<bool> (cleaned, "Local Actor cleanup failed");
    co_return result_t<bool>::success (true);
}

namespace
{
void erase_actor_destroy_unlocked (
  spot_node_builder_state_t &state,
  const std::string &key,
  const std::shared_ptr<spot_node_builder_state_t::actor_destroy_t> &operation)
{
    const auto found = state.destroying_actors.find (key);
    if (found != state.destroying_actors.end () && found->second == operation)
        state.destroying_actors.erase (found);
}
} // namespace

task_t<void> spot_node_runtime_t::finish_actor_destroy (
  actor_ref_t actor, std::shared_ptr<spot_node_builder_state_t::actor_destroy_t> operation)
{
    const auto state = _state;
    auto [native, services, remove_authority] = co_await state->lane.run_task ([state] {
        return std::tuple{state->native_node.lock (), state->root_services,
                          state->delete_actor_authority};
    });
    const auto cleaned =
      co_await cleanup_local_actor_resources (std::move (native), std::move (services), actor);
    cleaned.value ();
    co_await release_actor_location_async (state, actor);
    co_await state->lane.run_task ([state, &actor] {
        spot_node_runtime_t (state).erase_local_actor_on_lane (actor,
                                                               framework_error_kind_t::not_found);
    });
    if (remove_authority)
        co_await remove_authority (actor);
    // Keep the registration on failure of steps 2-4 (including the initial lane read above):
    // spec 04-actor-model §6.8 requires a Closing incarnation to reject new work until a newer
    // generation replaces it. Only step 1 CAS failure (accept_actor_destroy) or full completion
    // here erases destroying_actors.
    co_await state->lane.run_task ([state, &actor, &operation] {
        erase_actor_destroy_unlocked (*state, actor_key (actor), operation);
    });
}

bool spot_node_builder_state_t::actor_destroy_t::join (const std::shared_ptr<serial_turn_t> &turn)
{
    if (!turn || turn->released ())
        return false;
    const auto runs_in = [&turn] (const queue_ref_t &reference) {
        const auto queue = reference.lock ();
        return queue && turn->belongs_to (queue.get ());
    };
    if (!runs_in (spot_queue) && !runs_in (actor_queue))
        return false;
    std::erase_if (accepted_turns, [] (const auto &accepted) {
        const auto joined = accepted.lock ();
        return !joined || joined->released ();
    });
    if (!joined_by (turn))
        accepted_turns.push_back (turn);
    return true;
}

bool spot_node_builder_state_t::actor_destroy_t::joined_by (
  const std::shared_ptr<serial_turn_t> &turn) const
{
    return std::any_of (accepted_turns.begin (), accepted_turns.end (),
                        [&turn] (const auto &accepted) { return accepted.lock () == turn; });
}

task_t<bool> spot_node_runtime_t::destroy_accepted_in_current_turn (std::string stable_type,
                                                                    actor_id_t actor_id) const
{
    const auto state = _state;
    const auto turn = detail::current_held_serial_turn ();
    if (!turn)
        co_return false;
    const auto key = actor_key (stable_type, actor_id.value ());
    using operation_t = spot_node_builder_state_t::actor_destroy_t;
    const auto operation =
      co_await state->lane.run_task ([state, turn, &key] () -> std::shared_ptr<operation_t> {
          const auto found = state->destroying_actors.find (key);
          if (found == state->destroying_actors.end () || !found->second->joined_by (turn)
              || found->second->terminal.task ().await_ready ())
              return nullptr;
          return found->second;
      });
    if (!operation)
        co_return false;
    const auto accepted = co_await runtime::await_result (operation->accepted.task ());
    co_return static_cast<bool> (accepted);
}

task_t<void> spot_node_runtime_t::publish_actor_closing (actor_ref_t actor,
                                                         std::string expected_store_version)
{
    const auto state = _state;
    const auto close_authority =
      co_await state->lane.run_task ([state] { return state->close_actor_authority; });
    if (close_authority)
        co_await close_authority (std::move (actor), std::move (expected_store_version));
}

task_t<void> spot_node_runtime_t::accept_actor_destroy (
  actor_ref_t actor,
  std::shared_ptr<spot_node_builder_state_t::actor_destroy_t> operation,
  std::string expected_store_version)
{
    const auto state = _state;
    const auto closed = co_await runtime::await_result (
      publish_actor_closing (actor, std::move (expected_store_version)));
    if (closed)
        co_return;
    co_await state->lane.run_task ([state, &actor, &operation] {
        erase_actor_destroy_unlocked (*state, actor_key (actor), operation);
    });
    closed.value ();
}

task_t<result_t<std::shared_ptr<spot_node_builder_state_t::actor_destroy_t>>>
spot_node_runtime_t::open_actor_destroy (actor_ref_t actor,
                                         std::shared_ptr<serial_turn_t> turn,
                                         std::optional<std::string> entry_spot,
                                         std::string expected_store_version,
                                         bool authority_closing)
{
    const auto state = _state;
    const auto key = actor_key (actor);
    using operation_t = spot_node_builder_state_t::actor_destroy_t;
    struct selection_t
    {
        std::shared_ptr<operation_t> operation;
        // The call runs in a turn of the Actor or of its Entry Spot.
        bool in_turn = false;
        // Set only when this call starts the destroy.
        std::shared_ptr<spot_serial_executor_t> executor;
        spot_serial_executor_t::actor_executor_ptr_t mailbox;
    };
    const auto blocked = co_await state->actor_transfer_coordinator->blocks_dispatch_async (key);
    const auto selected = co_await state->lane.run_task ([&] () -> result_t<selection_t> {
        const auto pending = state->destroying_actors.find (key);
        if (pending != state->destroying_actors.end ()
            && pending->second->generation == actor.object_generation ())
            return result_t<selection_t>::success (
              {pending->second, pending->second->join (turn), {}, {}});
        const auto local = spot_node_runtime_t (state).validate_local_actor_release_on_lane (actor);
        // A closing incarnation that this node no longer holds has ended, whatever replaced it.
        if (!local && !authority_closing)
            return detail::propagate_failure<selection_t> (local, "Actor destroy was rejected");
        if (!local || !local.value ())
            return result_t<selection_t>::success ({});
        if (blocked)
            return result_t<selection_t>::failure (framework_error_kind_t::unavailable,
                                                   "Actor transfer is in progress");
        const auto member = state->actor_spot_ids.find (key);
        std::shared_ptr<spot_serial_executor_t> executor;
        if (member != state->actor_spot_ids.end ()) {
            const auto context = state->spot_contexts_by_id.find (std::string (member->second));
            if (context != state->spot_contexts_by_id.end () && context->second._state
                && context->second._state->is_entry_spot ()
                && (!entry_spot || *entry_spot == member->second))
                executor = context->second._state->spot_serial_executor;
        }
        if (!executor)
            return result_t<selection_t>::failure (
              framework_error_kind_t::invalid_operation,
              "Actor must be in its Entry Spot before destroy");
        auto mailbox = executor->actor_executor (key);
        auto operation =
          std::make_shared<operation_t> (actor.object_generation (), executor->spot_queue (),
                                         mailbox ? mailbox->queue () : nullptr);
        const bool in_turn = operation->join (turn);
        state->destroying_actors.insert_or_assign (key, operation);
        return result_t<selection_t>::success (
          {std::move (operation), in_turn, std::move (executor), std::move (mailbox)});
    });
    if (!selected)
        co_return detail::propagate_failure<std::shared_ptr<operation_t>> (
          selected, "Actor destroy was rejected");
    const auto &selection = selected.value ();
    if (selection.executor) {
        const auto end = [state, actor,
                          operation = selection.operation] (const result_t<void> &result) {
            if (operation->terminal.complete (result))
                report_actor_control_terminal (state, result, {},
                                               std::string (actor.actor_id ().value ()));
        };
        // The destroy is accepted before a step starts, so a failed start only ends the steps.
        const auto start = [end] (const auto &step) {
            try {
                step ();
            }
            catch (...) {
                end (detail::current_exception_result<void> ());
            }
        };
        std::function<void ()> proceed = [state, actor, operation = selection.operation,
                                          executor = selection.executor,
                                          mailbox = selection.mailbox, start, end] {
            start ([&] {
                executor->execute_actor_lifecycle (
                  mailbox, "actor-destroy",
                  [state, actor, operation, end] (auto complete) {
                      auto pending =
                        spot_node_runtime_t (state).finish_actor_destroy (actor, operation);
                      detail::observe_task_completion (
                        pending, [end, complete] (const result_t<void> &result) {
                            complete ([end, result] { end (result); });
                        });
                  },
                  end);
            });
        };
        if (selection.in_turn)
            proceed = [turn, start, remaining = std::move (proceed)] {
                start (
                  [&] { runtime::serial_execution_queue_t::run_after_turn (turn, remaining); });
            };
        // An abandoned caller leaves no runtime object behind this coroutine.
        auto accepting = spot_node_runtime_t (state).accept_actor_destroy (
          std::move (actor), selection.operation, std::move (expected_store_version));
        detail::observe_task_terminal (
          accepting, [operation = selection.operation,
                      proceed = std::move (proceed)] (const result_t<void> &result) {
              // The steps join the calling turn before the result lets that turn end.
              if (result)
                  proceed ();
              operation->accepted.complete (
                result ? result_t<bool>::success (true)
                       : detail::propagate_failure<bool> (result, "Actor Closing CAS failed"));
          });
    }
    co_return result_t<std::shared_ptr<operation_t>>::success (selection.operation);
}

task_t<result_t<bool>> spot_node_runtime_t::destroy_actor (actor_ref_t actor,
                                                           std::optional<std::string> entry_spot,
                                                           std::string expected_store_version,
                                                           bool authority_closing)
{
    auto opening = [&] {
        // The owner carries the destroy even after the calling turn and its
        // cancellable waits have ended.
        auto turn = detail::capture_current_serial_turn ();
        auto context = detail::capture_ambient_context ();
        context.wait_owner = {};
        detail::serial_turn_scope_t owner_turn (nullptr);
        const auto ambient = detail::enter_ambient_context (context, false);
        return open_actor_destroy (std::move (actor), std::move (turn), std::move (entry_spot),
                                   std::move (expected_store_version), authority_closing);
    }();
    const auto opened = co_await opening;
    if (!opened)
        co_return detail::propagate_failure<bool> (opened, "Actor destroy was rejected");
    const auto &operation = opened.value ();
    if (!operation)
        co_return result_t<bool>::success (authority_closing);
    co_return co_await runtime::await_result (operation->accepted.task ());
}

} // namespace detail

namespace
{
thread_local bool g_leave_actor_already_admitted = false;

struct leave_actor_scope_t
{
    std::shared_ptr<detail::spot_node_builder_state_t> node;
    explicit leave_actor_scope_t (std::shared_ptr<detail::spot_node_builder_state_t> owner) :
        node (std::move (owner))
    {
    }
    ~leave_actor_scope_t ()
    {
        if (!node)
            return;
        auto finish = [owner = node] {
            if (owner->active_leave_actors > 0)
                --owner->active_leave_actors;
            if (owner->active_leave_actors != 0)
                return;
            auto waiters = std::exchange (owner->leave_actor_drain_waiters, {});
            for (auto &waiter : waiters)
                waiter->complete (result_t<void>::success ());
        };
        if (node->lane.is_on_lane ()) {
            finish ();
            return;
        }
        const auto lane = node;
        (void) lane->lane.try_post (std::move (finish));
    }
};
} // namespace

task_t<actor_ref_t> spot_context_t::leave_actor_erased (
  std::shared_ptr<detail::spot_context_state_t> state,
  actor_ref_t actor_ref,
  actor_context_t &actor_context,
  std::type_index actor_type,
  void *actor,
  std::function<void (void *, const actor_ref_t &)> update_actor_ref)
{
    const bool already_admitted = std::exchange (g_leave_actor_already_admitted, false);
    std::shared_ptr<leave_actor_scope_t> admitted_scope;
    report_spot_dispatch_trace (state ? state->node : nullptr, message_flow_outcome_t::received,
                                dispatch_error_surface_t::spot_actor,
                                dispatch_message_kind_t::actor_request, "actor_leave", {},
                                state ? state->spot_id : std::string_view{},
                                ::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)
                                  ? std::string_view{}
                                  : actor_ref.actor_id ().value ());
    spot_context_t (state).ensure_submission_open ();
    if (!state || !state->node
        || ::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)) {
        co_return result_t<actor_ref_t>::failure (framework_error_kind_t::not_found,
                                                  "actor ref is empty");
    }
    if (!already_admitted) {
        const auto rejected = co_await state->node->lane.run_task ([node = state->node] {
            if (const auto reason = node->host_relocation_admission_rejection ())
                return reason;
            ++node->active_leave_actors;
            return std::optional<framework_error_kind_t>{};
        });
        if (rejected) {
            co_return result_t<actor_ref_t>::failure (
              *rejected, *rejected == framework_error_kind_t::shutting_down
                           ? "spot node is draining and rejects actor leave"
                           : "spot node is relocating and rejects actor leave");
        }
        admitted_scope = std::make_shared<leave_actor_scope_t> (state->node);
    }
    if (state->is_current_callback_thread ()) {
        report_spot_dispatch_trace (state->node, message_flow_outcome_t::dispatched,
                                    dispatch_error_surface_t::spot_actor,
                                    dispatch_message_kind_t::actor_request, "actor_leave_deferred",
                                    {}, state->spot_id, actor_ref.actor_id ().value ());
        const auto deferred_ref = actor_ref;
        const auto posted = state->try_post_serial_after_current_turn (
          "spot-actor-leave-after-handler",
          [state, deferred_ref, actor_type, actor, &actor_context,
           update_actor_ref = std::move (update_actor_ref),
           admitted_scope = std::move (admitted_scope)] () mutable {
              report_spot_dispatch_trace (state->node, message_flow_outcome_t::dispatched,
                                          dispatch_error_surface_t::spot_actor,
                                          dispatch_message_kind_t::actor_request,
                                          "actor_leave_deferred_execute", {}, state->spot_id,
                                          deferred_ref.actor_id ().value ());
              /* Start the leave operation outside the source handler turn.
               * Observe its terminal without retaining a call-executor worker
               * while the remote membership commit is pending. */
              const auto submitted = detail::submit_blocking_call (
                [state, deferred_ref, actor_type, actor, &actor_context,
                 update_actor_ref = std::move (update_actor_ref),
                 admitted_scope = std::move (admitted_scope)] () mutable {
                    try {
                        g_leave_actor_already_admitted = true;
                        auto leaving =
                          leave_actor_erased (state, deferred_ref, actor_context, actor_type, actor,
                                              std::move (update_actor_ref));
                        g_leave_actor_already_admitted = false;
                        detail::observe_task_completion (
                          leaving,
                          [state, deferred_ref, admitted_scope = std::move (admitted_scope)] (
                            const result_t<actor_ref_t> &completed) {
                              report_spot_dispatch_trace (
                                state->node, message_flow_outcome_t::completed,
                                dispatch_error_surface_t::spot_actor,
                                dispatch_message_kind_t::actor_request,
                                completed ? "actor_leave_deferred_complete"
                                          : "actor_leave_deferred_failed",
                                {}, state->spot_id, deferred_ref.actor_id ().value (), {},
                                completed ? message_flow_result_t::succeeded
                                          : message_flow_result_t::failed,
                                std::nullopt, {}, completed.exception ());
                          });
                    }
                    catch (...) {
                        g_leave_actor_already_admitted = false;
                        report_spot_dispatch_trace (
                          state->node, message_flow_outcome_t::completed,
                          dispatch_error_surface_t::spot_actor,
                          dispatch_message_kind_t::actor_request, "actor_leave_deferred_exception",
                          {}, state->spot_id, deferred_ref.actor_id ().value (), {},
                          message_flow_result_t::failed, std::nullopt, {},
                          std::current_exception ());
                    }
                });
              if (!submitted) {
                  report_spot_dispatch_trace (
                    state->node, message_flow_outcome_t::backpressured,
                    dispatch_error_surface_t::spot_actor, dispatch_message_kind_t::actor_request,
                    "actor_leave_deferred_rejected", {}, state->spot_id,
                    deferred_ref.actor_id ().value (), {}, message_flow_result_t::backpressured,
                    message_flow_reason_t::backpressure);
              }
          },
          runtime::serial_work_options_t{runtime::serial_work_lane_t::lifecycle});
        if (!posted) {
            co_return result_t<actor_ref_t>::failure (framework_error_kind_t::shutting_down,
                                                      "Actor leave queue is closed");
        }
        co_return result_t<actor_ref_t>::success (actor_ref);
    }
    /* Lifecycle callbacks may close the source Spot. Keep both the node and
     * each selected callback target alive after its state-lane turn ends. */
    auto node = state->node;
    const auto stable_actor_type =
      std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref));
    const auto key = stable_actor_type + ":" + std::string (actor_ref.actor_id ().value ());

    struct leave_plan_t
    {
        enum class destination_t
        {
            no_op,
            remote_entry,
            local_entry
        };

        destination_t destination = destination_t::no_op;
        std::shared_ptr<detail::spot_context_state_t> source_state;
        std::shared_ptr<detail::spot_context_state_t> entry_state;
        std::shared_ptr<void> source_spot_instance;
        std::shared_ptr<void> actor_instance;
        std::function<task_t<void> (void *, void *)> source_leave;
    };

    auto planned =
      node->lane
        .run ([&] () -> result_t<leave_plan_t> {
            const auto found_location = node->actor_spot_ids.find (key);
            if (found_location == node->actor_spot_ids.end ())
                return result_t<leave_plan_t>::success (leave_plan_t{});
            if (found_location->second != state->spot_id) {
                return result_t<leave_plan_t>::failure (framework_error_kind_t::not_found,
                                                        "actor is not joined to this SPOT");
            }

            const auto found_generation = node->actor_generations.find (key);
            if (found_generation != node->actor_generations.end ()
                && found_generation->second != actor_ref.object_generation ()) {
                return detail::boundary_failure<leave_plan_t> (
                  detail::boundary_error_t::stale_generation, "actor generation is stale");
            }

            leave_plan_t plan;
            plan.source_state = state;
            const bool remote_entry = state->node_rid.empty ()
                                      || actor_ref.node_rid ().value () != state->node_rid.value ();
            if (remote_entry) {
                plan.destination = leave_plan_t::destination_t::remote_entry;
            } else {
                if (!node->snapshot.entry_spot_name) {
                    return result_t<leave_plan_t>::failure (framework_error_kind_t::not_found,
                                                            "entry spot is not registered");
                }
                const auto entry_id = node->spot_ids_by_name.find (*node->snapshot.entry_spot_name);
                if (entry_id == node->spot_ids_by_name.end ()) {
                    return result_t<leave_plan_t>::failure (framework_error_kind_t::not_found,
                                                            "entry spot is not created");
                }
                const auto entry_context = node->spot_contexts_by_id.find (entry_id->second);
                if (entry_context == node->spot_contexts_by_id.end ()
                    || !entry_context->second._state
                    || !entry_context->second._state->spot_instance) {
                    return result_t<leave_plan_t>::failure (framework_error_kind_t::not_found,
                                                            "entry spot context is not registered");
                }
                plan.destination = leave_plan_t::destination_t::local_entry;
                plan.entry_state = entry_context->second._state;
            }

            auto &source_state = *state;
            const auto source_admission = source_state.actor_admissions.find (actor_type);
            if (source_admission != source_state.actor_admissions.end ()
                && source_admission->second.on_leave_actor && source_state.spot_instance) {
                plan.source_leave = source_admission->second.on_leave_actor;
                plan.source_spot_instance = source_state.spot_instance;
            } else {
                const auto source_left = source_state.on_leave_actor_callbacks.find (actor_type);
                if (source_left != source_state.on_leave_actor_callbacks.end ()
                    && source_state.spot_instance) {
                    plan.source_leave = source_left->second;
                    plan.source_spot_instance = source_state.spot_instance;
                }
            }
            if (plan.source_leave) {
                const auto actor_instance = node->actor_instances.find (key);
                if (actor_instance != node->actor_instances.end ())
                    plan.actor_instance = actor_instance->second;
            }
            return result_t<leave_plan_t>::success (std::move (plan));
        })
        .get ();
    if (!planned) {
        co_return detail::propagate_failure<actor_ref_t> (planned,
                                                          "actor leave state admission failed");
    }
    auto plan = std::move (planned.value ());
    if (plan.destination == leave_plan_t::destination_t::no_op) {
        report_spot_dispatch_trace (node, message_flow_outcome_t::replied,
                                    dispatch_error_surface_t::spot_actor,
                                    dispatch_message_kind_t::actor_request, "actor_leave_noop", {},
                                    state->spot_id, actor_ref.actor_id ().value ());
        co_return result_t<actor_ref_t>::success (actor_ref);
    }

    const auto commit_source_departure = [&] {
        node->lane
          .run ([&] {
              decrement_actor_count_unlocked (*plan.source_state);
              erase_actor_route_unlocked (*node, key);
          })
          .get ();
    };
    const auto submit_source_leave = [&] {
        if (!plan.source_leave)
            return;
        auto callback_scope = admitted_scope;
        if (!callback_scope) {
            node->lane.run ([node] { ++node->active_leave_actors; }).get ();
            callback_scope = std::make_shared<leave_actor_scope_t> (node);
        }
        plan.source_state->run_serial_task_async (
          "spot-lifecycle-leave",
          [callback = plan.source_leave, spot = plan.source_spot_instance,
           actor_instance = plan.actor_instance, actor] {
              return callback (spot.get (), actor_instance ? actor_instance.get () : actor);
          },
          [node, spot_id = plan.source_state->spot_id, callback_scope] (result_t<void> left) {
              if (!left) {
                  report_spot_dispatch_trace (
                    node, message_flow_outcome_t::completed, dispatch_error_surface_t::spot_actor,
                    dispatch_message_kind_t::control, "spot_actor_leave", {}, spot_id, {}, {},
                    message_flow_result_t::failed, std::nullopt, "leave_failed", left.exception ());
              }
          });
    };

    if (plan.destination == leave_plan_t::destination_t::remote_entry) {
        try {
            auto context = std::shared_ptr<actor_context_t> (new actor_context_t (
              actor_context._state, actor_ref, actor_context._source_binding_generation,
              actor_context._mesh_name));
            context->_actor_ref = actor_context._actor_ref;
            auto joined = co_await actor_context_t::join_entry_spot_erased (
              std::move (context), zlink::message_t{}, actor_join_call_t::default_timeout, false,
              true);
            if (joined.result_code != detail::actor_join_reply_t::accepted) {
                co_return result_t<actor_ref_t>::failure (framework_error_kind_t::rejected,
                                                          "remote entry spot join was rejected");
            }
            if (update_actor_ref)
                update_actor_ref (actor, joined.actor);
            commit_source_departure ();
            submit_source_leave ();
            co_return result_t<actor_ref_t>::success (joined.actor);
        }
        catch (const framework_exception_t &error) {
            co_return detail::result_access_t::failure<actor_ref_t> (error);
        }
        catch (const std::exception &error) {
            co_return result_t<actor_ref_t>::failure (framework_error_kind_t::internal_failure,
                                                      error.what ());
        }
    }

    commit_source_departure ();
    try {
        struct location_update_plan_t
        {
            actor_ref_t committed;
            runtime::location_lifecycle_t *lifecycle = nullptr;
            std::shared_ptr<runtime::host::mesh_node_t> native_node;
            std::shared_ptr<runtime::host::spot_t> native_spot;
            std::string mesh_name;
            node_rid_t node_rid;
            spot_id_t spot_id;
            std::uint64_t membership_epoch = 0;
            bool context_attached = false;
        };
        auto location_plan =
          node->lane
            .run ([&] {
                location_update_plan_t selected{
                  .committed = ::zlink::framework::detail::actor_ref_access_t::make (
                    node_rid_t::from_string (std::string (state->node_rid.value ())),
                    stable_actor_type, std::string (actor_ref.actor_id ().value ()),
                    actor_ref.object_generation ())};
                selected.lifecycle = node->location_lifecycle;
                selected.context_attached = plan.entry_state->node != nullptr;
                if (selected.lifecycle && selected.context_attached) {
                    selected.native_node = node->native_node.lock ();
                    selected.native_spot = plan.entry_state->native_spot.lock ();
                    selected.mesh_name = node->snapshot.name;
                    selected.node_rid = plan.entry_state->node_rid;
                    selected.spot_id = plan.entry_state->spot_id;
                    const auto membership = node->core_actor_membership_epochs.find (
                      std::string (actor_ref.actor_id ().value ()));
                    if (membership != node->core_actor_membership_epochs.end ())
                        selected.membership_epoch = membership->second;
                }
                return selected;
            })
            .get ();

        if (location_plan.lifecycle && location_plan.context_attached) {
            const auto owner_generation =
              location_plan.native_node
                ? location_plan.native_node->status ().lifecycle_generation ()
                : 0;
            const auto spot_generation_value =
              location_plan.native_spot
                ? location_plan.native_spot->status ().lifecycle_generation ()
                : 0;
            auto location = actor_location_t{
              .mesh_name = location_plan.mesh_name,
              .actor_id = std::string (location_plan.committed.actor_id ().value ()),
              .actor_type = stable_actor_type,
              .actor_ref = location_plan.committed,
              .owner_node_rid =
                zlink::routing_id_t::from (std::string (location_plan.node_rid.value ())),
              .owner_node_generation = owner_generation,
              .spot_id = location_plan.spot_id,
              .spot_generation = spot_generation_value,
              .spot_kind = zlink::spot_kind::entry,
              .membership_epoch = location_plan.membership_epoch};
            (void) location_plan.lifecycle->owns_actor (actor_location_key_t{
              location.mesh_name, std::string (location_plan.committed.actor_id ().value ())});
            (void) location_plan.lifecycle->update_actor_location (std::move (location));
        }

        auto update_registry =
          node->lane
            .run ([&] {
                detail::record_actor_context_route_unlocked (
                  *node, key, std::string (state->node_rid.value ()), *plan.entry_state,
                  location_plan.committed.object_generation ());
                return node->update_actor_registry_ref;
            })
            .get ();
        actor_context._state->sync ([&] { *actor_context._actor_ref = location_plan.committed; });
        if (update_actor_ref)
            update_actor_ref (actor, location_plan.committed);
        if (update_registry) {
            auto updated = update_registry (location_plan.committed);
            if (!updated) {
                const auto *error = updated.error ();
                co_return result_t<actor_ref_t>::failure (
                  detail::failure_kind (updated),
                  error != nullptr ? error->what () : "actor registry ref update failed");
            }
        }

        struct joined_callback_plan_t
        {
            std::function<task_t<void> (void *, void *)> callback;
            std::shared_ptr<void> spot_instance;
        };
        const auto joined_plan =
          node->lane
            .run ([&] {
                joined_callback_plan_t selected;
                const auto entry_admission = plan.entry_state->actor_admissions.find (actor_type);
                if (entry_admission != plan.entry_state->actor_admissions.end ()
                    && entry_admission->second.on_actor_joined && plan.entry_state->spot_instance) {
                    selected.callback = entry_admission->second.on_actor_joined;
                    selected.spot_instance = plan.entry_state->spot_instance;
                } else {
                    const auto entry_joined =
                      plan.entry_state->on_actor_joined_callbacks.find (actor_type);
                    if (entry_joined != plan.entry_state->on_actor_joined_callbacks.end ()
                        && plan.entry_state->spot_instance) {
                        selected.callback = entry_joined->second;
                        selected.spot_instance = plan.entry_state->spot_instance;
                    }
                }
                return selected;
            })
            .get ();
        auto result = result_t<actor_ref_t>::success (location_plan.committed);
        if (joined_plan.callback) {
            try {
                co_await plan.entry_state->run_serial_task ("spot-lifecycle-join", [&] {
                    return joined_plan.callback (joined_plan.spot_instance.get (), actor);
                });
            }
            catch (...) {
                result = detail::result_access_t::failure<actor_ref_t> (std::current_exception ());
            }
        }
        submit_source_leave ();
        co_return std::move (result);
    }
    catch (const framework_exception_t &error) {
        co_return detail::result_access_t::failure<actor_ref_t> (error);
    }
    catch (const std::exception &error) {
        co_return result_t<actor_ref_t>::failure (framework_error_kind_t::internal_failure,
                                                  error.what ());
    }
}

task_t<void> entry_spot_context_t::destroy_actor_instance_erased (const void *instance)
{
    if (!_state || !_state->node || instance == nullptr) {
        return task_t<void> (result_t<void>::failure (framework_error_kind_t::not_found,
                                                      "actor instance is not registered"));
    }
    /* Resolve one immutable ref in a state turn, then enter the public destroy
     * surface after the turn has ended. */
    const auto actor =
      _state->node->lane
        .run ([&] () -> std::optional<actor_ref_t> {
            const auto found = _state->node->actor_instance_index.find (instance);
            if (found == _state->node->actor_instance_index.end ()) {
                return std::nullopt;
            }
            const auto key = found->second.first + ":" + found->second.second;
            const auto found_generation = _state->node->actor_generations.find (key);
            return ::zlink::framework::detail::actor_ref_access_t::make (
              _state->node_rid, found->second.first, found->second.second,
              found_generation != _state->node->actor_generations.end () ? found_generation->second
                                                                         : 1);
        })
        .get ();
    if (!actor) {
        /* Instance not registered on this node: already destroyed or
         * superseded — duplicate destroy is a successful no-op. */
        return task_t<void> (result_t<void>::success ());
    }
    return destroy_actor_erased (*actor);
}

task_t<void> entry_spot_context_t::destroy_actor_erased (const actor_ref_t &actor)
{
    const auto state = _state;
    if (!state || !state->node)
        throw framework_exception_t (framework_error_kind_t::not_found,
                                     "Entry Spot is unavailable");
    const auto result =
      co_await detail::spot_node_runtime_t (state->node).destroy_actor (actor, state->spot_id);
    (void) result.value ();
}

} // namespace zlink::framework
