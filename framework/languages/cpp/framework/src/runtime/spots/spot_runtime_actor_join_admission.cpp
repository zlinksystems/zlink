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
struct actor_join_authority_fence_t
{
    std::uint64_t object_generation = 0;
    std::uint64_t node_generation = 0;
    std::uint64_t authority_owner_generation = 0;
    std::uint64_t owner_lease_generation = 0;
};

result_t<std::string> actor_type_from_authority (runtime::live_location_reader_t &store,
                                                 const actor_ref_t &wire_actor,
                                                 const actor_join_authority_fence_t &fence,
                                                 bool actor_type_from_authority_only)
{
    const auto actor_id = wire_actor.actor_id ().value ();
    // Object/authority-owner/owner-lease generations are bounded counters;
    // the MeshNode lifecycle generation is an opaque full-range token.
    if (actor_id.empty () || fence.object_generation == 0 || fence.node_generation == 0
        || fence.authority_owner_generation == 0 || fence.owner_lease_generation == 0) {
        return result_t<std::string>::failure (framework_error_kind_t::protocol_error,
                                               "remote Actor Join authority fence is incomplete");
    }
    try {
        const auto read = runtime::infrastructure_result (
          [&] { return store.read_authority (runtime::actor_authority_key (actor_id)); });
        if (!read) {
            if (detail::failure_kind (read) == framework_error_kind_t::data_lost)
                return detail::propagate_failure<std::string> (
                  read, "remote Actor Join Actor Authority record is unreadable");
            return result_t<std::string>::failure (
              framework_error_kind_t::unavailable,
              "remote Actor Join could not read its Authority row");
        }
        const auto *snapshot = std::get_if<authority_snapshot_t> (&read.value ());
        if (snapshot == nullptr) {
            return result_t<std::string>::failure (
              framework_error_kind_t::not_found,
              "remote Actor Join Actor Authority row is missing");
        }
        if (snapshot->allocation.state != placement_allocation_state_t::active
            || snapshot->allocation.object_kind != placement_object_kind_t::actor
            || snapshot->allocation.stable_type.empty ()
            || snapshot->object_generation != fence.object_generation
            || snapshot->allocation.target.node_rid.value () != wire_actor.node_rid ().value ()
            || snapshot->allocation.target.node_lifecycle_generation != fence.node_generation
            || snapshot->authority_owner_generation != fence.authority_owner_generation
            || snapshot->owner.lease_generation <= 0
            || static_cast<std::uint64_t> (snapshot->owner.lease_generation)
                 != fence.owner_lease_generation) {
            return result_t<std::string>::failure (
              framework_error_kind_t::protocol_error,
              "remote Actor Join Authority row does not exactly match its route fence");
        }
        const auto projection = runtime::decode_actor_authority_payload (
          snapshot->payload, snapshot->object_generation, actor_id);
        if (!projection) {
            return result_t<std::string>::failure (
              framework_error_kind_t::protocol_error,
              "remote Actor Join Actor Authority row is incomplete");
        }
        const auto stable_type = snapshot->allocation.stable_type;
        // Canonical actorJoin(28) intentionally has no wire stable type.
        // The legacy/JSON path still supplies one and remains protected by
        // this forgery cross-check; the canonical path obtains its type only
        // from the Authority row above.
        const auto wire_type =
          ::zlink::framework::detail::actor_ref_access_t::actor_type (wire_actor);
        if ((!actor_type_from_authority_only || !wire_type.empty ()) && wire_type != stable_type) {
            return result_t<std::string>::failure (
              framework_error_kind_t::type_mismatch,
              "remote Actor Join wire type does not match its Authority row");
        }
        return result_t<std::string>::success (stable_type);
    }
    catch (const framework_exception_t &error) {
        if (error.kind () == framework_error_kind_t::data_lost)
            return detail::result_access_t::failure<std::string> (std::current_exception ());
        return result_t<std::string>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor Join could not read its Authority row");
    }
    catch (const std::exception &) {
        return result_t<std::string>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor Join could not read its Authority row");
    }
    catch (...) {
        return result_t<std::string>::failure (
          framework_error_kind_t::unavailable,
          "remote Actor Join could not read its Authority row");
    }
}

} // namespace

namespace detail
{

void spot_node_runtime_t::dispatch_wire_actor_join_admission (
  const spot_id_t &target_spot_id,
  std::string_view,
  std::function<task_t<void> ()> admission,
  std::function<void (result_t<void>)> rejected,
  std::function<void ()> completed)
{
    const auto selected = find_active_remote_actor_join_target (target_spot_id);
    if (!selected) {
        rejected (detail::propagate_failure<void> (selected, "Actor Join target admission failed"));
        return;
    }
    const auto target = selected.value ();
    auto finished = [rejected = std::move (rejected),
                     completed = std::move (completed)] (result_t<void> outcome) {
        if (!outcome)
            rejected (outcome);
        if (completed)
            completed ();
    };
    target->run_serial_task_async ("spot-actor-admission", std::move (admission),
                                   std::move (finished));
}

result_t<std::shared_ptr<spot_context_state_t>>
spot_node_runtime_t::find_active_remote_actor_join_target (const spot_id_t &target_spot_id) const
{
    return _state->lane
      .run ([&] { return find_active_remote_actor_join_target_on_lane (target_spot_id); })
      .get ();
}

result_t<std::shared_ptr<spot_context_state_t>>
spot_node_runtime_t::find_active_remote_actor_join_target_on_lane (
  const spot_id_t &target_spot_id) const
{
    const auto found = _state->spot_contexts_by_id.find (std::string (target_spot_id));
    if (found == _state->spot_contexts_by_id.end ())
        return result_t<std::shared_ptr<spot_context_state_t>>::failure (
          framework_error_kind_t::unavailable, "target spot is not registered");
    if (found->second._state) {
        const auto context = found->second._state;
        if (context->accepts_membership_core (*_state))
            return result_t<std::shared_ptr<spot_context_state_t>>::success (context);
        if (context->closed)
            return detail::result_access_t::failure<std::shared_ptr<spot_context_state_t>> (
              context->admission_error ());
    }
    return result_t<std::shared_ptr<spot_context_state_t>>::failure (
      framework_error_kind_t::unavailable, "target spot is not active locally");
}

task_t<spot_actor_join_result_t> spot_node_runtime_t::admit_remote_actor_to_spot (
  std::string transfer_id,
  const actor_ref_t &actor_ref,
  spot_id_t source_spot_id,
  spot_id_t target_spot_id,
  const zlink::message_t &request,
  std::uint64_t completion_operation_id_high,
  std::uint64_t completion_operation_id_low,
  std::uint64_t actor_authority_owner_generation,
  std::uint64_t actor_node_generation,
  std::uint64_t expected_owner_lease_generation,
  bool actor_type_from_authority_only,
  std::uint64_t target_spot_generation,
  std::uint64_t target_spot_authority_owner_generation)
{
    const auto admit =
      [] (
        spot_node_runtime_t self, std::string transfer_id, actor_ref_t actor_ref,
        spot_id_t source_spot_id, spot_id_t target_spot_id, zlink::message_t request,
        std::uint64_t completion_operation_id_high, std::uint64_t completion_operation_id_low,
        std::uint64_t actor_authority_owner_generation, std::uint64_t actor_node_generation,
        std::uint64_t expected_owner_lease_generation, bool actor_type_from_authority_only,
        std::uint64_t target_spot_generation,
        std::uint64_t target_spot_authority_owner_generation) -> task_t<spot_actor_join_result_t> {
        auto state = self._state;
        auto [host_state, seal_state] = co_await state->lane.run_task ([&] {
            return std::pair{
              std::pair{state->host_relocation_admission_rejection (), state->root_services},
              std::tuple{state->native_node, state->drain_flag, state->host_lifecycle}};
        });
        auto [rejected, services] = std::move (host_state);
        auto [native_node, bound_seal, host_lifecycle] = std::move (seal_state);
        const auto native = native_node.lock ();
        const auto admission_seal =
          native ? native->_options.mesh.shutdown_admission_seal : bound_seal;
        if (!rejected && admission_seal && admission_seal->load (std::memory_order_acquire))
            rejected = framework_error_kind_t::shutting_down;
        if (rejected)
            co_return result_t<spot_actor_join_result_t>::failure (
              *rejected, *rejected == framework_error_kind_t::shutting_down
                           ? "spot node is draining and rejects new actor admission"
                           : "spot node is relocating and rejects new actor admission");
        if (transfer_id.empty () || actor_ref_access_t::empty (actor_ref))
            co_return result_t<spot_actor_join_result_t>::failure (
              framework_error_kind_t::protocol_error,
              "remote actor admission requires transfer and actor identity");
        if (!services)
            co_return result_t<spot_actor_join_result_t>::failure (
              framework_error_kind_t::unavailable,
              "remote Actor Join Location Store is unavailable");

        runtime::live_location_reader_t *store = nullptr;
        try {
            store = &services->get_required<runtime::live_location_reader_t> ();
        }
        catch (const std::exception &) {
            co_return result_t<spot_actor_join_result_t>::failure (
              framework_error_kind_t::unavailable,
              "remote Actor Join Location Store is unavailable");
        }
        const auto stable_type = actor_type_from_authority (
          *store, actor_ref,
          actor_join_authority_fence_t{actor_ref.object_generation (), actor_node_generation,
                                       actor_authority_owner_generation,
                                       expected_owner_lease_generation},
          actor_type_from_authority_only);
        if (!stable_type)
            co_return detail::propagate_failure<spot_actor_join_result_t> (
              stable_type, "remote Actor Join authority resolution failed");

        const auto store_actor = actor_ref_access_t::make (
          node_rid_t::from_string (std::string (actor_ref.node_rid ().value ())),
          stable_type.value (), std::string (actor_ref.actor_id ().value ()),
          actor_ref.object_generation (), std::string (actor_ref.mesh_name ()));
        const auto selected = co_await state->lane.run_task (
          [&] { return self.find_active_remote_actor_join_target_on_lane (target_spot_id); });
        if (!selected)
            co_return detail::propagate_failure<spot_actor_join_result_t> (
              selected, "Actor Join target admission failed");
        const auto target = selected.value ();

        std::optional<spot_node_builder_state_t::actor_factory_registration_t> actor_factory;
        std::optional<spot_actor_admission_callbacks_t> admission;
        std::chrono::milliseconds admission_timeout{};
        co_await state->lane.run_task ([&] {
            const auto factory = state->actor_factories.find (stable_type.value ());
            if (factory == state->actor_factories.end ())
                return;
            actor_factory = factory->second;
            const auto callbacks = target->actor_admissions.find (factory->second.actor_type);
            if (callbacks != target->actor_admissions.end ()
                && (target->is_entry_spot () || callbacks->second.join))
                admission = callbacks->second;
            admission_timeout = target->channel_runtime
                                  ? target->channel_runtime->default_request_timeout
                                  : runtime::configuration::default_request_timeout;
        });
        if (!actor_factory)
            co_return result_t<spot_actor_join_result_t>::failure (
              framework_error_kind_t::rejected,
              "remote Actor Join Authority stable type is not registered locally");
        if (!admission) {
            report_spot_dispatch_error (
              state, dispatch_error_surface_t::spot_actor, dispatch_message_kind_t::actor_request,
              dispatch_error_reason_t::handler_missing, dispatch_error_action_t::reply_error,
              "actor.join", std::nullopt, std::string (target_spot_id),
              std::string (store_actor.actor_id ().value ()));
            co_return result_t<spot_actor_join_result_t>::failure (
              framework_error_kind_t::not_found, "spot actor join callback is not registered");
        }

        const auto coordinator = state->actor_transfer_coordinator;
        // A resend uses the existing preparation and reply.
        if (const auto existing = co_await coordinator->admission_async (transfer_id)) {
            if (!existing->matches_prepare (store_actor, source_spot_id, target_spot_id,
                                            completion_operation_id_high,
                                            completion_operation_id_low))
                co_return result_t<spot_actor_join_result_t>::failure (
                  framework_error_kind_t::protocol_error,
                  "remote actor admission conflicts with the pending prepare");
            co_return spot_actor_join_result_t{true, existing->admission_reply};
        }

        auto outcome = result_t<spot_actor_join_result_t>::success ({});
        struct admit_on_lifecycle_t
        {
            using state_ptr_t = std::shared_ptr<spot_node_builder_state_t>;
            using target_ptr_t = std::shared_ptr<spot_context_state_t>;
            using admission_t = std::optional<spot_actor_admission_callbacks_t>;
            using factory_t =
              std::optional<spot_node_builder_state_t::actor_factory_registration_t>;
            using coordinator_t = std::shared_ptr<detail::actor_transfer_coordinator_t>;

            static task_t<void> run (state_ptr_t state,
                                     target_ptr_t target,
                                     admission_t admission,
                                     factory_t actor_factory,
                                     actor_ref_t actor_ref,
                                     zlink::message_t request,
                                     actor_ref_t store_actor,
                                     std::string transfer_id,
                                     spot_id_t source_spot_id,
                                     spot_id_t target_spot_id,
                                     bool actor_type_from_authority_only,
                                     std::uint64_t completion_operation_id_high,
                                     std::uint64_t completion_operation_id_low,
                                     std::uint64_t actor_authority_owner_generation,
                                     std::uint64_t actor_node_generation,
                                     std::uint64_t expected_owner_lease_generation,
                                     std::uint64_t target_spot_generation,
                                     std::uint64_t target_spot_authority_owner_generation,
                                     std::chrono::milliseconds admission_timeout,
                                     coordinator_t coordinator,
                                     std::shared_ptr<std::atomic_bool> admission_seal,
                                     std::shared_ptr<std::atomic_bool> bound_seal,
                                     std::function<host_lifecycle_snapshot_t ()> host_lifecycle,
                                     result_t<spot_actor_join_result_t> &outcome)
            {
                return target->run_serial_task ("spot-actor-admission", [=, &outcome] () mutable {
                    auto response = target->is_entry_spot ()
                                      ? spot_actor_join_result_t{true, {}}
                                      : admission->join (target->spot_instance.get (),
                                                         actor_ref.actor_id ().value (), request,
                                                         *target->channel_runtime->serializers);
                    return execute (
                      std::move (state), std::move (target), std::move (response), request.size (),
                      std::move (actor_factory), std::move (store_actor), std::move (transfer_id),
                      std::move (source_spot_id), std::move (target_spot_id),
                      actor_type_from_authority_only, completion_operation_id_high,
                      completion_operation_id_low, actor_authority_owner_generation,
                      actor_node_generation, expected_owner_lease_generation,
                      target_spot_generation, target_spot_authority_owner_generation,
                      admission_timeout, std::move (coordinator), std::move (admission_seal),
                      std::move (bound_seal), std::move (host_lifecycle), outcome);
                });
            }

            static task_t<void> execute (state_ptr_t state,
                                         target_ptr_t target,
                                         spot_actor_join_result_t response,
                                         std::size_t request_bytes,
                                         factory_t actor_factory,
                                         actor_ref_t store_actor,
                                         std::string transfer_id,
                                         spot_id_t source_spot_id,
                                         spot_id_t target_spot_id,
                                         bool actor_type_from_authority_only,
                                         std::uint64_t completion_operation_id_high,
                                         std::uint64_t completion_operation_id_low,
                                         std::uint64_t actor_authority_owner_generation,
                                         std::uint64_t actor_node_generation,
                                         std::uint64_t expected_owner_lease_generation,
                                         std::uint64_t target_spot_generation,
                                         std::uint64_t target_spot_authority_owner_generation,
                                         std::chrono::milliseconds admission_timeout,
                                         coordinator_t coordinator,
                                         std::shared_ptr<std::atomic_bool> admission_seal,
                                         std::shared_ptr<std::atomic_bool> bound_seal,
                                         std::function<host_lifecycle_snapshot_t ()> host_lifecycle,
                                         result_t<spot_actor_join_result_t> &outcome)
            {
                if (!response.accepted) {
                    outcome = result_t<spot_actor_join_result_t>::success (std::move (response));
                    co_return;
                }
                std::string displaced;
                std::vector<handoff_packet_t> discarded;
                pending_actor_admission_t approval{
                  .actor_key = actor_key (store_actor),
                  .source_actor = store_actor,
                  .source_spot_id = source_spot_id,
                  .target_spot_id = target_spot_id,
                  .canonical_application_join =
                    (actor_type_from_authority_only
                     || (target_spot_generation != 0
                         && target_spot_authority_owner_generation != 0))
                    && !target->is_instance_spot (),
                  .deadline = std::chrono::steady_clock::now () + admission_timeout,
                  .completion_operation_id_high = completion_operation_id_high,
                  .completion_operation_id_low = completion_operation_id_low,
                  .reservation_token = transfer_id,
                  .reserved_payload_bytes = runtime::protocol::actor_join_reserved_payload_bytes (
                    request_bytes, actor_factory->relocation.kind
                                       == detail::factory_relocation_kind_t::preserve_state
                                     ? runtime::protocol::actor_join_snapshot_content_type
                                     : runtime::protocol::actor_join_recreate_content_type),
                  .target_spot_generation = target_spot_generation,
                  .target_spot_authority_owner_generation = target_spot_authority_owner_generation,
                  .source_actor_authority_owner_generation = actor_authority_owner_generation,
                  .source_node_generation = actor_node_generation,
                  .source_owner_lease_generation = expected_owner_lease_generation,
                  .admission_reply = response.reply};
                auto relocation_rejection =
                  [state, bound_seal = std::move (bound_seal),
                   host_lifecycle =
                     std::move (host_lifecycle)] () -> std::optional<framework_error_kind_t> {
                    if ((bound_seal && bound_seal->load (std::memory_order_acquire))
                        || state->stopping.load (std::memory_order_acquire))
                        return framework_error_kind_t::shutting_down;
                    if (host_lifecycle) {
                        const auto phase = host_lifecycle ().phase;
                        if (phase == framework_runtime_state_t::draining)
                            return framework_error_kind_t::shutting_down;
                        if (phase == framework_runtime_state_t::relocating
                            || phase == framework_runtime_state_t::relocated)
                            return framework_error_kind_t::unavailable;
                    }
                    if (state->relocation_admission_sealed.load (std::memory_order_acquire))
                        return framework_error_kind_t::unavailable;
                    return std::nullopt;
                };
                const auto accepted = co_await coordinator->try_add_admission_async (
                  transfer_id, std::move (approval), displaced, discarded, admission_seal.get (),
                  std::move (relocation_rejection));
                if (!accepted) {
                    outcome = detail::propagate_failure<spot_actor_join_result_t> (
                      accepted, "remote actor reservation failed");
                    co_return;
                }
                if (!displaced.empty ()) {
                    const auto host = co_await state->lane.run_task ([&] {
                        const auto recovery =
                          state->actor_join_relocation_recoveries.find (actor_key (store_actor));
                        if (recovery != state->actor_join_relocation_recoveries.end ()
                            && recovery->second.handoff_id == displaced)
                            state->actor_join_relocation_recoveries.erase (recovery);
                        return state->native_node.lock ();
                    });
                    if (host)
                        host->cancel_actor_join_relocation (std::move (displaced));
                }
                fail_handoff_backlog (state, std::move (discarded));
                if ((completion_operation_id_high == 0 && completion_operation_id_low == 0)
                    || actor_authority_owner_generation == 0
                    || actor_authority_owner_generation
                         == std::numeric_limits<std::uint64_t>::max ()) {
                    auto failed = co_await coordinator->fail_commit_async (transfer_id, false);
                    if (failed)
                        fail_handoff_backlog (state, std::move (*failed));
                    outcome = result_t<spot_actor_join_result_t>::failure (
                      framework_error_kind_t::protocol_error,
                      "remote Actor Join completion identity is invalid");
                    co_return;
                }
                outcome = result_t<spot_actor_join_result_t>::success (std::move (response));
            }
        };
        auto ran = co_await runtime::await_result (admit_on_lifecycle_t::run (
          state, target, admission, actor_factory, actor_ref, request, store_actor, transfer_id,
          source_spot_id, target_spot_id, actor_type_from_authority_only,
          completion_operation_id_high, completion_operation_id_low,
          actor_authority_owner_generation, actor_node_generation, expected_owner_lease_generation,
          target_spot_generation, target_spot_authority_owner_generation, admission_timeout,
          coordinator, admission_seal, bound_seal, host_lifecycle, outcome));
        if (!ran)
            co_return detail::propagate_failure<spot_actor_join_result_t> (
              ran, "remote actor admission failed");
        co_return std::move (outcome);
    };
    return admit (spot_node_runtime_t (_state), std::move (transfer_id), actor_ref,
                  std::move (source_spot_id), std::move (target_spot_id), request,
                  completion_operation_id_high, completion_operation_id_low,
                  actor_authority_owner_generation, actor_node_generation,
                  expected_owner_lease_generation, actor_type_from_authority_only,
                  target_spot_generation, target_spot_authority_owner_generation);
}

} // namespace detail

} // namespace zlink::framework
