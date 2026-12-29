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

namespace detail
{

using namespace spot_actor_join_detail;

task_t<result_t<std::string>>
spot_node_runtime_t::transfer_actor_out (const actor_ref_t &actor_ref,
                                         std::string transfer_id,
                                         std::uint64_t previous_owner_generation,
                                         const spot_id_t &source_spot_id,
                                         std::uint64_t source_spot_generation,
                                         const zlink::routing_id_t &target_node,
                                         std::uint64_t target_node_generation)
{
    const auto key = actor_key (actor_ref);
    const auto sender = target_node.to_bytes ();
    const actor_left_key_t membership{actor_ref.actor_id ().value (),
                                      actor_ref.object_generation (),
                                      std::string_view (source_spot_id),
                                      source_spot_generation,
                                      sender,
                                      target_node_generation};
    auto content_type =
      _state->lane
        .run ([&] () -> result_t<std::string> {
            const auto actor = _state->actor_instances.find (key);
            if (actor == _state->actor_instances.end () || !actor->second
                || !_state->actor_spot_ids.contains (key)) {
                return result_t<std::string>::failure (
                  framework_error_kind_t::not_found, "source actor is not joined to a local spot");
            }
            const auto factory = _state->actor_factories.find (
              std::string (detail::actor_ref_access_t::actor_type (actor_ref)));
            if (factory == _state->actor_factories.end ()) {
                return result_t<std::string>::failure (framework_error_kind_t::not_found,
                                                       "source actor factory is not registered");
            }
            const auto type =
              factory->second.relocation.kind == detail::factory_relocation_kind_t::preserve_state
                ? runtime::protocol::actor_join_snapshot_content_type
                : runtime::protocol::actor_join_recreate_content_type;
            return result_t<std::string>::success (std::string (type));
        })
        .get ();
    if (!content_type)
        co_return content_type;

    try {
        co_await seal_actor_application_suffix (
          actor_ref, [state = _state, key, transfer_id, previous_owner_generation] {
              state->actor_transfer_coordinator
                ->try_begin_source_remote (key, transfer_id, previous_owner_generation)
                .value ();
          });
        co_await _state->lane.run_task ([&] {
            using match_t = spot_node_builder_state_t::source_leave_match_t;
            auto &cleanups = _state->pending_remote_source_cleanups;
            for (auto &entry : cleanups) {
                if (entry.leave_match == match_t::open && actor_left_key (entry) == membership
                    && owner_generation_advanced (entry.source_fence.authority_owner_generation,
                                                  previous_owner_generation))
                    entry.leave_match = match_t::closed;
            }
            // A retired entry can still own physical cleanup or an accepted OnLeave.
            std::erase_if (cleanups, [] (const auto &entry) {
                return entry.leave_match == match_t::closed && !entry.leave_submitted
                       && !entry.settled_leave && !entry.close_completion;
            });
        });
    }
    catch (const framework_exception_t &) {
        replay_actor_handoff_until_move_closed (actor_ref);
        co_return detail::result_access_t::failure<std::string> (std::current_exception ());
    }
    co_return content_type;
}

std::string spot_node_runtime_t::next_actor_transfer_id ()
{
    const auto local_node_rid =
      _state->lane.run ([&] { return detail::effective_spot_node_rid (_state->snapshot); }).get ();
    return _state->actor_transfer_coordinator->next_transfer_id (local_node_rid);
}

std::optional<std::string>
spot_node_runtime_t::reserved_actor_transfer_id (const actor_ref_t &actor_ref) const
{
    return _state->actor_transfer_coordinator->reserved_source_transfer_id (actor_key (actor_ref));
}

std::pair<std::uint64_t, std::uint64_t>
spot_node_runtime_t::actor_join_operation_id (std::string_view transfer_id) const
{
    /*
     * Actor Join completion replay needs an ID that is independent from the
     * relocation ID. Derive two 64-bit words with independent FNV-1a domains
     * from the source-generated transfer ID. The transfer ID already includes
     * the source node identity and a monotonically increasing sequence.
     */
    constexpr std::uint64_t fnv_prime = 1099511628211ULL;
    auto hash = [] (std::string_view value, std::uint64_t seed) {
        constexpr std::uint64_t prime = 1099511628211ULL;
        auto result = seed;
        for (const auto byte : value) {
            result ^= static_cast<unsigned char> (byte);
            result *= prime;
        }
        return result;
    };
    auto high = hash (transfer_id, 14695981039346656037ULL);
    auto low = hash (transfer_id, 1099511628211ULL);
    low ^= static_cast<std::uint64_t> (transfer_id.size ());
    low *= fnv_prime;
    if (high == 0 && low == 0)
        low = 1;
    return {high, low};
}

result_t<std::shared_ptr<deferred_barrier_t>>
spot_node_runtime_t::reserve_actor_join_barrier (const actor_ref_t &actor_ref,
                                                 bool pending_relocation_request)
{
    if (::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)) {
        return result_t<std::shared_ptr<deferred_barrier_t>>::failure (
          framework_error_kind_t::not_found, "Actor join barrier source is empty");
    }

    const auto key = actor_key (actor_ref);
    const auto reservation_id = next_actor_transfer_id ();
    // Host drain tracks the barrier until its release has returned to the Actor
    // queue. Reuse its join-delivery work item so the drain owns the wait once.
    const auto operation = actor_join_operation_id (reservation_id);
    auto work = std::make_shared<spot_node_builder_state_t::join_delivery_work_t> (operation);
    work->actor_key = key;
    work->waiting.store ("actor_join_barrier", std::memory_order_relaxed);
    struct preflight_t
    {
        std::optional<framework_error_kind_t> rejected;
        std::shared_ptr<detail::spot_serial_executor_t> coordinator;
        spot_serial_executor_t::actor_executor_ptr_t executor;
    };
    std::shared_ptr<spot_context_state_t> source_context;
    const auto preflight =
      _state->lane
        .run ([&] () -> preflight_t {
            if (const auto rejected = _state->host_relocation_admission_rejection ())
                return {rejected, {}, {}};
            const auto location = _state->actor_spot_ids.find (key);
            if (location == _state->actor_spot_ids.end ())
                return {};
            const auto context = _state->spot_contexts_by_id.find (std::string (location->second));
            if (context == _state->spot_contexts_by_id.end () || !context->second._state)
                return {};
            auto coordinator = context->second._state->ensure_spot_serial_executor ();
            if (!coordinator)
                return {};
            auto executor = coordinator->actor_executor (key);
            if (!executor)
                return {std::nullopt, std::move (coordinator), {}};
            // Actor model §3.1. The barrier owns the source membership until commit.
            if (const auto epoch = _state->actor_membership_epochs.find (key);
                epoch != _state->actor_membership_epochs.end ())
                work->source_membership_epoch = epoch->second;
            _state->pending_join_delivery_work.insert (work);
            // The accepted Join owns a future application callback even while
            // settlement has not decided which completion to deliver.
            source_context = context->second._state;
            source_context->enter_callback ();
            return {std::nullopt, std::move (coordinator), std::move (executor)};
        })
        .get ();
    if (preflight.rejected) {
        return result_t<std::shared_ptr<deferred_barrier_t>>::failure (
          *preflight.rejected, *preflight.rejected == framework_error_kind_t::shutting_down
                                 ? "spot node is draining and rejects new actor joins"
                                 : "spot node is relocating and rejects new actor joins");
    }
    if (!preflight.coordinator) {
        return result_t<std::shared_ptr<deferred_barrier_t>>::failure (
          framework_error_kind_t::not_found, "Actor join barrier target is unavailable");
    }
    if (!preflight.executor) {
        return result_t<std::shared_ptr<deferred_barrier_t>>::failure (
          framework_error_kind_t::shutting_down, "Deferred Actor join mailbox is unavailable");
    }

    auto retire_work = [state = _state, work, source_context,
                        retired_once = std::make_shared<std::atomic_bool> (false)] {
        if (retired_once->exchange (true, std::memory_order_acq_rel))
            return;
        auto retired = state->lane.run_task ([state, work, source_context] {
            state->pending_join_delivery_work.erase (work);
            source_context->leave_callback ();
        });
        detail::observe_task_terminal (
          retired, [work] (const result_t<void> &terminal) { work->terminal.complete (terminal); });
    };
    const auto claimed = _state->actor_transfer_coordinator->try_reserve_source (
      key, reservation_id, pending_relocation_request,
      [state = _state] { return state->host_relocation_admission_rejection (); });
    if (!claimed) {
        retire_work ();
        return detail::propagate_failure<std::shared_ptr<deferred_barrier_t>> (
          claimed, "Actor join reservation failed");
    }

    auto cancel_reservation = [state = _state, key, reservation_id, retire_work] {
        fail_handoff_backlog (state,
                              state->actor_transfer_coordinator->cancel_move (key, reservation_id));
        retire_work ();
    };
    auto settle_reservation = [state = _state, actor_ref, reservation_id,
                               retire_work] (deferred_barrier_t::async_completion_t release) {
        auto owner = std::make_shared<spot_node_runtime_t> (state);
        auto opened = owner->open_local_actor_handoff (actor_ref, reservation_id);
        detail::observe_task_completion (
          opened, [owner, release = std::move (release),
                   retire_work] (const result_t<result_t<void>> &terminal) {
              release (terminal ? terminal.value ()
                                : detail::result_access_t::failure<void> (*terminal.error ()));
              retire_work ();
          });
    };
    auto reserved = preflight.executor->queue ()->reserve_deferred_barrier_next (
      "actor-join", std::move (cancel_reservation), std::move (settle_reservation));
    if (!reserved) {
        fail_handoff_backlog (
          _state, _state->actor_transfer_coordinator->cancel_move (key, reservation_id));
        retire_work ();
    }
    return reserved;
}

bool spot_node_runtime_t::reserved_with_pending_relocation_request (
  const actor_ref_t &actor_ref) const
{
    return _state->actor_transfer_coordinator->reserved_with_pending_relocation_request (
      actor_key (actor_ref));
}

void spot_node_runtime_t::cancel_local_actor_handoff (const actor_ref_t &actor_ref)
{
    fail_handoff_backlog (_state,
                          _state->actor_transfer_coordinator->cancel_move (actor_key (actor_ref)));
}

task_t<void> spot_node_runtime_t::seal_actor_application_suffix (const actor_ref_t &actor_ref,
                                                                 std::function<void ()> seal)
{
    auto suffix = co_await take_actor_application_suffix (actor_ref, std::move (seal));
    std::vector<handoff_packet_t> preserved;
    preserved.reserve (suffix.size ());
    for (auto &record : suffix) {
        handoff_packet_t packet;
        std::optional<spot_inbound_message_t> invocation_metadata;
        if (auto *invocation = record->invocation ())
            invocation_metadata = std::move (invocation->second);
        runtime::stateful::with_accepted_application (
          *record->payload (), [&] (auto kind, const auto &application) {
              const runtime::messaging::message_parts_t parts (
                runtime::protocol::decode_application_parts (application));
              const auto header = detail::decode_actor_packet_header (
                parts,
                kind == runtime::protocol::frozen_record_kind_t::actor_request
                  ? detail::stream_message_kind_t::request
                  : detail::stream_message_kind_t::send,
                false);
              if (!header)
                  std::rethrow_exception (header.exception ());
              packet.packet_name = header.value ().message_name;
              packet.content_type = invocation_metadata
                                      ? std::move (invocation_metadata->content_type)
                                      : std::string (header.value ().content_type);
              packet.metadata = invocation_metadata ? std::move (invocation_metadata->values)
                                                    : header.value ().metadata.values ();
              packet.is_request = kind == runtime::protocol::frozen_record_kind_t::actor_request;
          });
        packet.identity = record->actor_handoff_identity ? *record->actor_handoff_identity
                                                         : read_handoff_identity (packet.metadata);
        packet.application_record = std::move (record);
        preserved.push_back (std::move (packet));
    }
    _state->actor_transfer_coordinator->prepend_source_suffix (actor_key (actor_ref),
                                                               std::move (preserved));
}

task_t<std::shared_ptr<runtime::serial_execution_queue_t>>
spot_node_runtime_t::actor_application_queue (std::string_view actor_id) const
{
    return _state->lane.run_task ([state = _state, actor_id = std::string (actor_id)] {
        const auto type = state->actor_types_by_id.find (actor_id);
        if (type == state->actor_types_by_id.end ())
            return std::shared_ptr<runtime::serial_execution_queue_t>{};
        const auto key = type->second + ":" + actor_id;
        const auto location = state->actor_spot_ids.find (key);
        if (location == state->actor_spot_ids.end ())
            return std::shared_ptr<runtime::serial_execution_queue_t>{};
        const auto context = state->spot_contexts_by_id.find (std::string (location->second));
        if (context == state->spot_contexts_by_id.end () || !context->second._state)
            return std::shared_ptr<runtime::serial_execution_queue_t>{};
        const auto executor =
          context->second._state->ensure_spot_serial_executor ()->actor_executor (key);
        return executor ? executor->queue () : std::shared_ptr<runtime::serial_execution_queue_t>{};
    });
}

task_t<bool> spot_node_runtime_t::notify_actor_application_ready (
  std::string actor_id, std::function<std::optional<runtime::serial_prefix_work_t> ()> take)
{
    spot_node_runtime_t owner (_state);
    auto queue = co_await owner.actor_application_queue (actor_id);
    if (!queue)
        co_return false;
    try {
        auto ready = queue->dispatch_application_ready (
          [owner, actor_id = std::move (actor_id), queue, take = std::move (take)] () mutable {
              return accept_actor_application_ready (std::move (owner), std::move (actor_id),
                                                     std::move (queue), std::move (take));
          });
        co_await ready;
    }
    catch (const framework_exception_t &error) {
        if (error.kind () != framework_error_kind_t::shutting_down)
            owner._state->runtime_failures ()->report (std::current_exception ());
    }
    catch (...) {
        owner._state->runtime_failures ()->report (std::current_exception ());
    }
    // Once routed, the gate owns rejection too. The native caller may claim
    // directly only when no Actor queue was found.
    co_return true;
}

task_t<void> spot_node_runtime_t::accept_actor_application_ready (
  spot_node_runtime_t owner,
  std::string actor_id,
  std::shared_ptr<runtime::serial_execution_queue_t> queue,
  std::function<std::optional<runtime::serial_prefix_work_t> ()> take)
{
    // Resolve membership again before obtaining the native claim: a move may
    // have replaced the private mailbox after notification publication.
    if (co_await owner.actor_application_queue (actor_id) != queue) {
        (void) co_await owner.notify_actor_application_ready (std::move (actor_id),
                                                              std::move (take));
        co_return;
    }
    (void) co_await queue->accept_application_ready (std::move (take));
}

task_t<std::vector<std::shared_ptr<runtime::serial_application_record_t>>>
spot_node_runtime_t::take_actor_application_suffix (const actor_ref_t &actor_ref,
                                                    std::function<void ()> seal) const
{
    auto queue = co_await actor_application_queue (actor_ref.actor_id ().value ());
    if (!queue) {
        if (seal)
            seal ();
        co_return std::vector<std::shared_ptr<runtime::serial_application_record_t>>{};
    }
    co_return co_await queue->take_application_suffix (std::move (seal));
}

std::vector<runtime::serial_prefix_work_t>
spot_node_runtime_t::actor_handoff_prefix (const actor_ref_t &actor_ref,
                                           std::vector<handoff_packet_t> backlog,
                                           service_provider_t services,
                                           const std::string &transfer_id)
{
    auto owner = std::make_shared<spot_node_runtime_t> (_state);
    order_bound_session_handoff (backlog);
    std::vector<runtime::serial_prefix_work_t> prefix;
    prefix.reserve (backlog.size ());
    for (auto &packet : backlog) {
        runtime::serial_prefix_work_t item;
        item.name = "actor-handoff-prefix";
        item.options.application_record = packet.application_record;
        item.cancel = [owner, packet] () mutable {
            if (packet.application_record && packet.application_record->invocation ()) {
                packet.content_type =
                  std::move (packet.application_record->invocation ()->second.content_type);
                packet.metadata =
                  std::move (packet.application_record->invocation ()->second.values);
            }
            std::vector<handoff_packet_t> rejected;
            rejected.push_back (std::move (packet));
            fail_handoff_backlog (owner->_state, std::move (rejected));
        };
        item.work = [owner, actor_ref, services, transfer_id,
                     packet = std::move (packet)] (auto complete) mutable {
            std::vector<handoff_packet_t> single;
            single.push_back (std::move (packet));
            auto replay = owner->replay_actor_handoff_batch (actor_ref, std::move (single),
                                                             services, transfer_id, true, {});
            detail::serial_turn_scope_t mailbox_scope ({});
            detail::observe_task_completion (replay, [owner, complete = std::move (complete)] (
                                                       const result_t<void> &result) mutable {
                complete ([result] {
                    if (!result)
                        std::rethrow_exception (result.exception ());
                });
            });
        };
        prefix.push_back (std::move (item));
    }
    return prefix;
}

task_t<result_t<void>>
spot_node_runtime_t::open_local_actor_handoff (actor_ref_t actor_ref,
                                               std::string expected_source_transfer)
{
    const auto state = _state;
    const auto key = actor_key (actor_ref);
    // Retain lane inputs across cancellation and settle before releasing the Join turn.
    auto [context, executor, services] = co_await state->lane.run_task ([state, key] {
        std::shared_ptr<spot_context_state_t> context;
        spot_serial_executor_t::actor_executor_ptr_t executor;
        const auto location = state->actor_spot_ids.find (key);
        if (location != state->actor_spot_ids.end ()) {
            const auto target = spot_node_runtime_t (state).find_context_core (location->second);
            if (target && target->_state) {
                context = target->_state;
                executor = context->ensure_spot_serial_executor ()->actor_executor (key);
            }
        }
        return std::tuple{std::move (context), std::move (executor), state->root_services};
    });
    if (!state->actor_transfer_coordinator->phase (key))
        co_return result_t<void>::success ();
    const auto fail_before_prefix = [&] (framework_error_kind_t kind, const char *message) {
        fail_handoff_backlog (
          state, state->actor_transfer_coordinator->cancel_move (key, expected_source_transfer));
        return result_t<void>::failure (kind, message);
    };
    if (!context)
        co_return fail_before_prefix (framework_error_kind_t::unavailable,
                                      "local Actor handoff target is unavailable");
    if (!executor)
        co_return fail_before_prefix (framework_error_kind_t::shutting_down,
                                      "local Actor handoff target queue is unavailable");
    if (!services)
        co_return fail_before_prefix (framework_error_kind_t::unavailable,
                                      "local Actor handoff services are unavailable");
    auto owner = std::make_shared<spot_node_runtime_t> (state);
    const auto accepted = co_await executor->queue ()->adopt_application_prefix (
      [owner, actor_ref, key, services = std::move (*services),
       expected_source_transfer] () mutable {
          // The target FIFO owns this turn. Removing the previous move and
          // installing all record positions therefore precedes handler entry.
          const auto transfer_id =
            owner->_state->actor_transfer_coordinator->transfer_id (key).value_or (key);
          std::vector<runtime::serial_prefix_work_t> prefix;
          owner->_state->actor_transfer_coordinator->finish_move_replay (
            key,
            [&] (std::vector<handoff_packet_t> backlog) {
                prefix = owner->actor_handoff_prefix (actor_ref, std::move (backlog), services,
                                                      transfer_id);
            },
            expected_source_transfer);
          return prefix;
      });
    co_return accepted ? result_t<void>::success ()
                       : fail_before_prefix (framework_error_kind_t::shutting_down,
                                             "local Actor handoff prefix was refused");
}

bool spot_node_runtime_t::actor_uses_spot_execution_gate (const actor_ref_t &actor_ref) const
{
    const auto key = actor_key (actor_ref);
    return _state->lane
      .run ([&] {
          const auto membership = _state->actor_spot_ids.find (key);
          if (membership == _state->actor_spot_ids.end ())
              return false;
          const auto context = _state->spot_contexts_by_id.find (std::string (membership->second));
          if (context == _state->spot_contexts_by_id.end () || !context->second._state)
              return false;
          const auto executor = context->second._state->ensure_spot_serial_executor ();
          return executor && executor->uses_spot_execution_gate ();
      })
      .get ();
}

task_t<result_t<void>>
spot_node_runtime_t::deliver_actor_join_completion (const actor_ref_t &actor_ref,
                                                    const actor_join_completion_t &completion,
                                                    const char *stop_deadline_message)
{
    try {
        auto settled = std::make_shared<task_completion_source_t<result_t<void>>> ();
        deliver_actor_join_completion_async (
          actor_ref, completion,
          [settled] (result_t<void> value) {
              settled->complete (result_t<result_t<void>>::success (std::move (value)));
          },
          {}, stop_deadline_message);
        return settled->task ();
    }
    catch (...) {
        return task_t<result_t<void>> (detail::current_exception_result<result_t<void>> ());
    }
}

void spot_node_runtime_t::fail_remote_actor_transfer (
  const actor_ref_t &actor_ref,
  bool reconcile,
  std::optional<reconcile_target_context_t> reconcile_context)
{
    const auto key = actor_key (actor_ref);
    if (reconcile) {
        // Genuinely ambiguous outcome (e.g. the cutover submission itself
        // failed, so whether the target received it is unknown): retain the
        // reconcile phase, but only up to message_follow_duration -- see
        // move_state_t::reconcile_deadline. The captured target identity
        // lets the deadline handler reconcile against Location Store
        // authority truth instead of blindly replaying locally (spec 28
        // relay-ready irreversibility).
        const auto message_follow_duration =
          _state->lane.run ([&] { return _state->message_follow_duration; }).get ();
        _state->actor_transfer_coordinator->mark_reconcile (key, message_follow_duration,
                                                            std::move (reconcile_context));
    } else {
        replay_actor_handoff_until_move_closed (actor_ref);
    }
}

task_t<void> spot_node_runtime_t::fast_fail_reconcile_backlog (
  actor_ref_t actor_ref,
  std::string key,
  std::optional<runtime::protocol::actor_route_fence_t> source_fence)
{
    return fast_fail_reconcile_backlog_core (_state, std::move (actor_ref), std::move (key),
                                             std::move (source_fence));
}

task_t<void> spot_node_runtime_t::fast_fail_reconcile_backlog_core (
  std::shared_ptr<spot_node_builder_state_t> state,
  actor_ref_t actor_ref,
  std::string key,
  std::optional<runtime::protocol::actor_route_fence_t> source_fence)
{
    // The management coroutine can finish before this detached terminal task.
    // Keep its runtime wrapper in the coroutine frame across lane suspension.
    spot_node_runtime_t owner (state);
    if (source_fence) {
        co_await state->lane.run_task ([&] {
            const auto current = state->actor_authority_fences.find (key);
            if (current == state->actor_authority_fences.end () || current->second == *source_fence)
                erase_actor_route_unlocked (*state, key);
        });
    }
    for (;;) {
        auto completion =
          source_fence
            ? state->actor_transfer_coordinator->finish_move_replay (key)
            : actor_move_completion_t{std::nullopt,
                                      state->actor_transfer_coordinator->take_backlog (key), true};
        auto backlog = std::move (completion.backlog);
        for (auto &packet : backlog) {
            if (!packet.is_request)
                continue;
            const auto terminal_route = handoff_terminal_route (packet.identity, packet.metadata);
            if (!terminal_route)
                continue;
            const auto failure = result_t<zlink::message_t>::failure (
              framework_error_kind_t::unavailable,
              "actor relocation outcome could not be reconciled against the Location "
              "Store; actor remains unavailable");
            const auto sent = co_await runtime::await_result (
              send_handoff_terminal (state, terminal_route, failure));
            const bool delivered = sent && sent.value ();
            if (delivered ? owner.actor_transfer_marker_enabled ()
                          : owner.actor_transfer_marker_enabled (message_flow_result_t::failed)) {
                owner.emit_actor_transfer_marker (
                  "reconcile_deadline_fast_failed", actor_ref, key, std::nullopt, std::nullopt,
                  delivered ? nullptr
                  : !sent   ? sent.exception ()
                            : std::make_exception_ptr (framework_exception_t (
                              framework_error_kind_t::unavailable,
                              "Actor handoff terminal send was not accepted")));
            }
        }
        if (completion.completed)
            break;
    }
    (void) co_await owner.sweep_abandoned_actor_leaves_async ();
}

} // namespace detail

} // namespace zlink::framework
