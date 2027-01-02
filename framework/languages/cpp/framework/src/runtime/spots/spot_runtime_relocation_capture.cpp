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

namespace
{

// Parameters live in the coroutine frame, unlike lambda captures, which live in the
// closure object the caller destroys when it returns.
task_t<void> capture_relocation_payload (
  std::shared_ptr<std::vector<std::byte>> payload,
  std::function<task_t<std::vector<std::byte>> (void *, std::stop_token)> capture,
  std::shared_ptr<spot_context_state_t> context,
  std::stop_token cancellation)
{
    *payload = co_await capture (context->spot_instance.get (), cancellation);
}

task_t<std::vector<std::uint8_t>>
capture_spot_relocation_state_async (std::shared_ptr<spot_node_builder_state_t> state,
                                     runtime::stateful::object_ref_t spot,
                                     std::string stable_type,
                                     std::stop_token cancellation)
{
    if (spot.kind == runtime::stateful::object_kind_t::actor) {
        detail::spot_node_builder_state_t::actor_factory_registration_t factory;
        std::shared_ptr<void> instance;
        co_await state->lane.run_task ([&] {
            const auto configured = state->actor_factories.find (stable_type);
            const auto materialized = state->actor_instances.find (stable_type + ":" + spot.key);
            if (configured == state->actor_factories.end ()
                || materialized == state->actor_instances.end () || !materialized->second) {
                throw framework_exception_t (framework_error_kind_t::not_found,
                                             "Relocation source Actor is not materialized");
            }
            factory = configured->second;
            instance = materialized->second;
        });
        if (factory.relocation.kind != detail::factory_relocation_kind_t::preserve_state)
            co_return std::vector<std::uint8_t>{};
        const auto capture = factory.relocation.capture;
        if (!capture) {
            throw framework_exception_t (
              framework_error_kind_t::not_configured,
              "State-preserving Actor relocation has no capture callback");
        }
        const auto captured = co_await capture (instance.get (), cancellation);
        if (captured.size () > max_spot_relocation_state_bytes) {
            throw framework_exception_t (framework_error_kind_t::rejected,
                                         "Actor relocation state exceeds the 64 MiB limit");
        }
        std::vector<std::uint8_t> output;
        output.reserve (captured.size ());
        for (const auto value : captured)
            output.push_back (std::to_integer<std::uint8_t> (value));
        co_return output;
    }

    std::shared_ptr<spot_context_state_t> context;
    detail::factory_relocation_configuration_t relocation;
    co_await state->lane.run_task ([&] {
        const auto found = state->spot_contexts_by_id.find (spot.key);
        const auto configured = state->spot_factory_relocations.find (stable_type);
        const auto candidate = found == state->spot_contexts_by_id.end ()
                                 ? nullptr
                                 : spot_context_access_t::state (found->second);
        if (!candidate || candidate->spot_name != stable_type
            || configured == state->spot_factory_relocations.end ()
            || !candidate->allows_relocation ()) {
            throw framework_exception_t (framework_error_kind_t::not_found,
                                         "Relocation source Spot is not materialized");
        }
        context = candidate;
        relocation = configured->second;
    });
    if (relocation.kind != detail::factory_relocation_kind_t::preserve_state)
        co_return std::vector<std::uint8_t>{};
    const auto capture = relocation.capture;
    if (!capture || !context->spot_instance) {
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "State-preserving Spot relocation has no capture callback");
    }
    // Barrier cancellation can settle the caller while the capture still runs, so the
    // coroutine frame owns everything it touches; the caller reads payload only on success.
    auto payload = std::make_shared<std::vector<std::byte>> ();
    // The barrier may keep these callables after the phase, so they hold weak references;
    // only the running frame extends the payload and the Spot context.
    const auto work = [weak_payload = std::weak_ptr (payload), capture,
                       weak_context = std::weak_ptr (context), cancellation] {
        auto owned_payload = weak_payload.lock ();
        auto owned_context = weak_context.lock ();
        if (!owned_payload || !owned_context)
            return task_t<void> (
              result_t<void>::failure (framework_error_kind_t::shutting_down,
                                       "Spot relocation capture caller has returned"));
        return capture_relocation_payload (std::move (owned_payload), capture,
                                           std::move (owned_context), cancellation);
    };
    // The lane value decides: only a source registration carries the barrier. Any other
    // state of an application-signaled Spot aborts the attempt through the capture failure
    // path, which restores the source and ends in Continued; it never captures without one.
    const auto ready = co_await state->lane.run_task ([&] { return context->relocation_ready; });
    if (context->uses_application_readiness ()
        && ready.phase != relocation_ready_phase_t::source_registered) {
        throw framework_exception_t (
          framework_error_kind_t::invalid_operation,
          "Spot relocation readiness is not registered for this attempt");
    }
    const auto barrier = ready.barrier;
    const auto capture_task = [work, weak_context = std::weak_ptr (context)] {
        const auto owned_context = weak_context.lock ();
        if (!owned_context)
            return task_t<void> (
              result_t<void>::failure (framework_error_kind_t::shutting_down,
                                       "Spot relocation capture caller has returned"));
        return owned_context->run_serial_task ("spot-relocation-capture", work);
    };
    co_await (barrier ? barrier->run (capture_task) : capture_task ());
    std::vector<std::uint8_t> output;
    if (payload->size () > max_spot_relocation_state_bytes) {
        throw framework_exception_t (framework_error_kind_t::rejected,
                                     "Spot relocation state exceeds the 64 MiB limit");
    }
    output.reserve (payload->size ());
    for (const auto value : *payload)
        output.push_back (std::to_integer<std::uint8_t> (value));
    co_return output;
}

task_t<runtime::stateful::frozen_object_state_t>
capture_relocation_state_async (std::shared_ptr<spot_node_builder_state_t> state,
                                runtime::stateful::object_ref_t object,
                                std::string stable_type,
                                std::stop_token cancellation)
{
    runtime::stateful::frozen_object_state_t captured;
    captured.owner = object;
    captured.stable_type = stable_type;
    captured.application_state =
      co_await capture_spot_relocation_state_async (state, object, stable_type, cancellation);
    if (object.kind != runtime::stateful::object_kind_t::actor)
        co_return captured;
    auto backlog = state->actor_transfer_coordinator->take_backlog (stable_type + ":" + object.key);
    std::vector<handoff_packet_t> legacy;
    captured.pending_application.reserve (backlog.size ());
    for (auto &packet : backlog) {
        if (!packet.application_record || !packet.application_record->payload ()) {
            legacy.push_back (std::move (packet));
            continue;
        }
        auto &record = packet.application_record;
        captured.pending_application.push_back (std::move (*record->payload ()));
        record->payload ().reset ();
        captured.pending_application.back ().accepted_owner = std::move (record);
    }
    state->actor_transfer_coordinator->prepend_source_suffix (stable_type + ":" + object.key,
                                                              std::move (legacy));
    co_return captured;
}

} // namespace

task_t<runtime::stateful::frozen_object_state_t>
spot_node_runtime_t::capture_relocation_state (const runtime::stateful::object_ref_t &object,
                                               const std::string &stable_type,
                                               std::stop_token cancellation) const
{
    return capture_relocation_state_async (_state, object, stable_type, cancellation);
}

task_t<bool>
spot_node_runtime_t::restore_spot_relocation_state (runtime::stateful::frozen_object_state_t frozen,
                                                    runtime::stateful::object_ref_t target,
                                                    std::stop_token cancellation)
{
    const auto state = _state;
    spot_node_runtime_t owner (state);
    // MeshNode §5.1: a relocation target's Restore holds one activation admission until the
    // target commit or asynchronous materialization abort, or its failure here.
    const auto admission_key = activation_admission_t::spot_key (target.key);
    if (!state->activation_admission->try_enter (admission_key))
        co_return false;
    std::uint64_t reservation = 0;
    std::shared_ptr<task_completion_source_t<void>> completion;
    std::exception_ptr failure;
    std::optional<framework_error_kind_t> admission_rejected;
    try {
        detail::factory_relocation_configuration_t relocation;
        const auto admitted = co_await state->lane.run_task ([&] {
            if (const auto rejected = state->host_relocation_admission_rejection ()) {
                admission_rejected = rejected;
                throw framework_exception_t (
                  *rejected, *rejected == framework_error_kind_t::shutting_down
                               ? "spot node is draining and rejects spot relocation restore"
                               : "spot node is relocating and rejects spot relocation restore");
            }
            const auto configured = state->spot_factory_relocations.find (frozen.stable_type);
            if (configured == state->spot_factory_relocations.end ())
                return false;
            if (state->spot_contexts_by_id.contains (target.key)
                || state->pending_spot_creations_by_id.contains (target.key)
                || state->next_pending_spot_creation_reservation == 0)
                return false;
            reservation = state->next_pending_spot_creation_reservation++;
            completion = std::make_shared<task_completion_source_t<void>> ();
            const auto inserted = state->pending_spot_creations_by_id.emplace (
              target.key, detail::spot_node_builder_state_t::pending_spot_creation_t{
                            frozen.stable_type, completion, reservation, target.object_generation});
            if (!inserted.second)
                return false;
            relocation = configured->second;
            return true;
        });
        if (!admitted) {
            state->activation_admission->leave (admission_key);
            co_return false;
        }
        if (frozen.application_state.size () > max_spot_relocation_state_bytes)
            throw std::length_error ("Spot relocation state exceeds 64 MiB");
        std::function<task_t<void> (void *)> staged_restore;
        if (relocation.kind == detail::factory_relocation_kind_t::preserve_state) {
            if (!relocation.restore)
                throw std::logic_error ("Spot relocation restore callback is missing");
            std::vector<std::byte> payload;
            payload.reserve (frozen.application_state.size ());
            for (const auto value : frozen.application_state)
                payload.push_back (static_cast<std::byte> (value));
            staged_restore = [relocation = std::move (relocation), payload = std::move (payload),
                              cancellation] (void *instance) mutable {
                return relocation.restore (instance, std::move (payload), cancellation);
            };
        } else if (relocation.kind == detail::factory_relocation_kind_t::recreate) {
            if (!frozen.application_state.empty ())
                throw std::logic_error ("Recreated Spot has application state");
            staged_restore = [] (void *) -> task_t<void> { co_return; };
        } else {
            throw std::logic_error ("Spot relocation policy does not permit restore");
        }
        const auto owned = co_await state->lane.run_task ([&] {
            const auto found = state->pending_spot_creations_by_id.find (target.key);
            return found != state->pending_spot_creations_by_id.end ()
                   && found->second.reservation == reservation;
        });
        if (!owned)
            throw std::logic_error ("Relocation Spot reservation ownership was lost");
        auto materialization = co_await owner.create_spot_context (
          frozen.stable_type, spot_id_t (target.key), zlink::message_t{}, target.object_generation,
          target.mesh_name, std::move (staged_restore), target.authority_owner_generation, {},
          nullptr, {}, {}, spot_creation_reservation_t{reservation});
        auto materialized = std::move (*materialization);
        const auto created = materialized.state == spot_create_state_t::created;
        if (created && materialized.context._state
            && materialized.context._state->execution_mode == user_spot_execution_mode_t::spot_wide
            && materialized.context._state->relocation_coordination_mode
                 == spot_relocation_coordination_mode_t::application_signaled) {
            co_await state->lane.run_task ([state = materialized.context._state] {
                if (state->serial_queue)
                    state->serial_queue->invalidate_execution_ready ();
                state->relocation_boundary_active = true;
                state->relocation_ready.phase = relocation_ready_phase_t::target_pending;
            });
        }
        const auto completed_reservation = co_await state->lane.run_task ([&] {
            const auto current = state->pending_spot_creations_by_id.find (target.key);
            if (current == state->pending_spot_creations_by_id.end ()
                || current->second.reservation != reservation) {
                return false;
            }
            state->pending_spot_creations_by_id.erase (current);
            state->notify_creation_drain_waiters_on_lane ();
            return true;
        });
        if (completed_reservation) {
            if (created)
                completion->complete (result_t<void>::success ());
            else
                completion->complete (
                  result_t<void>::failure (framework_error_kind_t::internal_failure,
                                           "Relocation Spot activation was rejected"));
        }
        if (!created)
            state->activation_admission->leave (admission_key);
        co_return created;
    }
    catch (...) {
        failure = std::current_exception ();
    }
    {
        state->activation_admission->leave (admission_key);
        if (reservation != 0) {
            const auto error = failure;
            const auto owned = co_await state->lane.run_task ([&] {
                const auto current = state->pending_spot_creations_by_id.find (target.key);
                if (current == state->pending_spot_creations_by_id.end ()
                    || current->second.reservation != reservation) {
                    return false;
                }
                state->pending_spot_creations_by_id.erase (current);
                state->notify_creation_drain_waiters_on_lane ();
                return true;
            });
            if (owned)
                completion->complete (detail::result_access_t::failure<void> (error));
        }
    }
    if (admission_rejected)
        std::rethrow_exception (failure);
    co_return false;
}

} // namespace detail

} // namespace zlink::framework
