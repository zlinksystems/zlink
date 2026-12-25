/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/stateful/public_host_runtime_internal.hpp"
#include "runtime/stateful/public_host_runtime_authority_shared.hpp"

#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/session_binding_diagnostics.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/dispatch/receive_batch_budget.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/mesh/service_channel_membership.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"

#include <algorithm>
#include <exception>
#include <functional>
#include <iomanip>
#include <limits>
#include <runtime/locations/location_repository.hpp>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <zlink/framework/contracts/detail/handler_invocation.hpp>

namespace zlink::framework::runtime::host
{

using public_host_runtime_detail::session_relocation_key;
using public_host_runtime_detail::stateful_failure_pair;
using public_host_runtime_detail::trace_mesh_host_enabled;
using ::zlink::framework::detail::mesh_trace_enabled;

namespace
{
constexpr std::chrono::hours instance_activation_recovery_retention{24};
}

namespace
{
// Empty when stop ended the wait; the preparation then goes on without an observer.
task_t<std::optional<bool>> prepare_instance_activation (
  std::shared_ptr<const instance_spot_activation_materializer_t> materializer,
  protocol::instance_spot_activation_header_t request,
  authority_snapshot_t creating,
  std::shared_ptr<activation_terminal_t> terminal,
  std::stop_token stop)
{
    struct preparation_t
    {
        static task_t<bool> run (decltype (materializer) materializer,
                                 decltype (request) request,
                                 decltype (creating) creating,
                                 decltype (terminal) terminal)
        {
            // Everything that the application call refers to lives as long as the call.
            co_return co_await materializer->prepare (request, creating, terminal->preparation);
        }
    };
    using outcome_t = std::optional<bool>;
    auto ended = std::make_shared<task_completion_source_t<outcome_t>> ();
    auto preparing = std::make_shared<task_t<bool>> (preparation_t::run (
      std::move (materializer), std::move (request), std::move (creating), std::move (terminal)));
    detail::observe_task_terminal (*preparing, [ended, preparing] (const result_t<bool> &result) {
        ended->complete (result ? result_t<outcome_t>::success (result.value ())
                                : detail::propagate_failure<outcome_t> (
                                    result, "Instance Spot activation failed"));
    });
    const std::stop_callback stopped (
      // The continuation ends this frame, and this callback with it.
      stop, [ended] {
          const auto source = ended;
          source->complete (result_t<outcome_t>::success (std::nullopt));
      });
    co_return co_await ended->task ();
}

// Fails the request of a discarded activation. Nothing waits for the application.
task_t<void> discard_instance_activation (object_creation_t attempt,
                                          object_creation_key_t key,
                                          object_reservation_fence_t fence,
                                          std::shared_ptr<activation_terminal_t> terminal)
{
    co_await end_preparation (*terminal, attempt);
    co_await attempt.clean_up (key, fence);
    throw detail::make_framework_origin_exception (framework_error_kind_t::unavailable,
                                                   "Instance Spot activation was discarded");
}
} // namespace

task_t<void> public_host_runtime_t::dispatch_instance_spot_activation_core (
  std::shared_ptr<protocol::instance_activation_recovery_t> owned_command,
  std::shared_ptr<const mesh::service_mailbox_reply_target_t> mailbox_record,
  std::function<void (instance_spot_activation_result_t)> reply_terminal,
  std::shared_ptr<task_completion_source_t<instance_activation_admission_t>> admission,
  std::shared_ptr<task_completion_source_t<instance_activation_admission_t>> previous_admission,
  std::optional<mesh::service_mailbox_t::claim_handle_t> slot,
  std::function<void ()> arm_activation_deadline)
{
    auto lifetime = shared_from_this ();
    auto &request = owned_command->activation;
    std::shared_ptr<location_repository_t> store;
    std::shared_ptr<stateful::relocation_store_port_t> instance_relocations;
    std::shared_ptr<const instance_spot_activation_materializer_t> instance_materializer;
    std::function<std::optional<location_owner_token_t> ()> instance_owner_resolver;
    co_await _lifecycle_configuration_lane.run_task ([&] {
        store = _user_spot_store;
        instance_relocations = _instance_spot_relocations;
        instance_materializer = _instance_spot_materializer;
        instance_owner_resolver = _instance_spot_owner;
    });
    const auto registered_metric = _instance_admission_metrics.find (request.target.stable_type);
    const auto instance_metric =
      registered_metric == _instance_admission_metrics.end () ? nullptr : registered_metric->second;
    const auto accepted_activation = [admission] {
        if (!admission)
            return true;
        const auto completed = admission->task ();
        return completed.await_ready () && detail::task_result_access_t::read (completed)
               && std::holds_alternative<instance_activation_ready_t> (
                 detail::task_result_access_t::read (completed).value ());
    };
    const auto accept_activation =
      [admission, owned_command] (const authority_snapshot_t &ready) -> std::function<void ()> {
        if (!admission)
            return [] {};
        return [admission, owned_command, ready] {
            if (admission->complete (result_t<instance_activation_admission_t>::success (
                  instance_activation_ready_t{ready, owned_command})))
                return;
            const auto terminal = detail::task_result_access_t::read (admission->task ());
            terminal.value ();
            if (const auto *failure =
                  std::get_if<instance_spot_activation_result_t> (&terminal.value ())) {
                if (failure->exception)
                    std::rethrow_exception (failure->exception);
                throw messaging::request_failure_mapper_t{}.reply_header_exception (
                  failure->terminal_result, failure->failure_code, "Instance Spot activation");
            }
        };
    };
    const auto attempt = _begin_creation ? _begin_creation () : object_creation_t{};
    const auto instance_owner = instance_owner_resolver ? instance_owner_resolver () : std::nullopt;
    if (instance_owner_resolver && !instance_owner)
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "Instance Spot activation is closed on this host");
    if (!store || !instance_relocations || !instance_materializer || !instance_owner) {
        reply_terminal (
          {protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
           static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED),
           std::nullopt});
        co_return;
    }
    const auto authority_key = spot_authority_key (request.target.spot_id);
    const auto reject_activation =
      [reply_terminal] (std::optional<instance_spot_activation_result_t> result = std::nullopt) {
          if (result) {
              reply_terminal (std::move (*result));
              return;
          }
          const auto failure = messaging::request_failure_mapper_t{}.target_failure_reply (
            framework_error_kind_t::unavailable);
          reply_terminal ({failure->terminal_result, failure->failure_code, std::nullopt});
      };
    const auto resume_missing = [weak = weak_from_this (), command = owned_command,
                                 mailbox_record] (std::function<void ()> &terminal_sink) {
        auto completion = std::make_shared<task_completion_source_t<zlink::message_t>> ();
        auto output = completion->task ();
        const auto host = weak.lock ();
        if (!host) {
            completion->complete (result_t<zlink::message_t>::failure (
              framework_error_kind_t::shutting_down, "Instance Spot owner stopped"));
            return output;
        }
        auto running = std::make_shared<task_t<void>> (host->dispatch_instance_spot_activation (
          *command, mailbox_record,
          [completion, &terminal_sink] (instance_spot_activation_result_t reply) {
              if (reply.accepted_turn_terminal) {
                  terminal_sink = [outer = std::move (terminal_sink),
                                   inner = std::move (reply.accepted_turn_terminal)] () mutable {
                      auto inner_terminal = std::exchange (inner, {});
                      auto outer_terminal = std::exchange (outer, {});
                      std::exception_ptr failure;
                      try {
                          if (inner_terminal)
                              inner_terminal ();
                      }
                      catch (...) {
                          failure = std::current_exception ();
                      }
                      try {
                          if (outer_terminal)
                              outer_terminal ();
                      }
                      catch (...) {
                          if (!failure)
                              throw;
                          trace_mesh_host ("instance-activation-terminal",
                                           "outer accepted terminal cleanup failed");
                      }
                      if (failure)
                          std::rethrow_exception (failure);
                  };
              }
              if (reply.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK) {
                  completion->complete (result_t<zlink::message_t>::success (
                    reply.application_reply
                      ? zlink::message_t::from (reply.application_reply->payload_bytes ())
                      : zlink::message_t{}));
                  return;
              }
              const auto error =
                runtime::messaging::request_failure_mapper_t{}.reply_header_exception (
                  reply.terminal_result, reply.failure_code, "Instance Spot Missing placement");
              completion->complete (detail::result_access_t::failure<zlink::message_t> (error));
          }));
        detail::observe_task_terminal (
          *running, [host, running, completion] (const result_t<void> &result) {
              if (!result)
                  completion->complete (result_t<zlink::message_t>::failure (
                    result.error_kind (), result.error ()
                                            ? result.error ()->what ()
                                            : "Instance Spot Missing placement failed"));
          });
        return output;
    };
    const auto decode_current_authority =
      [&request, &authority_key] (
        const authority_read_result_t &read) -> std::optional<instance_spot_authority_payload_t> {
        const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
        if (!snapshot || snapshot->allocation.object_kind != placement_object_kind_t::instance_spot)
            return std::nullopt;
        auto decoded = decode_instance_spot_authority_payload (snapshot->payload);
        const bool reserved = snapshot->allocation.state == placement_allocation_state_t::reserved;
        if (!decoded
            || reserved != (decoded->state == instance_spot_authority_state_t::cold_activating)
            || decoded->stable_type != snapshot->allocation.stable_type
            || decoded->spot_id != request.target.spot_id)
            throw framework_exception_t (framework_error_kind_t::data_lost,
                                         "Unreadable Instance Spot authority "
                                           + request.target.spot_id + " at Location Store key "
                                           + authority_key.value);
        return decoded;
    };
    const auto validate_retransmission =
      [&] (const protocol::instance_activation_recovery_t &stored) {
          const auto &prior = stored.activation;
          if (request.operation != protocol::wire_operation_id_t{}
              && prior.operation == request.operation
              && (prior.target.mesh_name != request.target.mesh_name
                  || prior.target.stable_type != request.target.stable_type
                  || prior.target.descriptor_version != request.target.descriptor_version
                  || prior.target.deadline_unix_ms != request.target.deadline_unix_ms
                  || prior.has_metadata != request.has_metadata
                  || stored.metadata != owned_command->metadata
                  || !protocol::same_application_body (stored.application_payload,
                                                       owned_command->application_payload)))
              throw framework_exception_t (framework_error_kind_t::protocol_error,
                                           "Instance route does not match the stored activation");
      };
    struct join_existing_instance_t
    {
        static task_t<void>
        dispatch_materialized (object_creation_t attempt,
                               std::decay_t<decltype (instance_materializer)> instance_materializer,
                               std::decay_t<decltype (owned_command)> owned_command,
                               authority_snapshot_t snapshot,
                               bool closing,
                               std::decay_t<decltype (resume_missing)> resume_missing,
                               std::function<void ()> accept_activation,
                               std::decay_t<decltype (accepted_activation)> accepted_activation,
                               std::decay_t<decltype (reply_terminal)> reply_terminal)
        {
            auto activation_terminal = std::make_shared<activation_terminal_t> ();
            bool prepared = false;
            std::exception_ptr preparation_error;
            try {
                prepared = closing;
                if (!prepared) {
                    const auto outcome = co_await prepare_instance_activation (
                      instance_materializer, owned_command->activation, snapshot,
                      activation_terminal, attempt.stop ());
                    prepared = outcome.value_or (false);
                    // The unfinished preparation keeps its own terminal.
                    if (!outcome)
                        activation_terminal = std::make_shared<activation_terminal_t> ();
                }
            }
            catch (...) {
                preparation_error = std::current_exception ();
            }
            if (!closing && attempt.discarded ())
                co_await discard_instance_activation (
                  attempt,
                  {placement_object_kind_t::instance_spot,
                   owned_command->activation.target.spot_id},
                  {.object_generation = snapshot.object_generation,
                   .authority_owner_generation = snapshot.authority_owner_generation,
                   .target = snapshot.allocation.target},
                  activation_terminal);
            if (!prepared) {
                co_await activation_terminal->finish (false);
                if (preparation_error)
                    std::rethrow_exception (preparation_error);
                reply_terminal ({protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                 static_cast<std::uint32_t> (
                                   protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED),
                                 std::nullopt});
                co_return;
            }
            auto running = std::make_shared<task_t<instance_spot_activation_result_t>> (
              instance_materializer->dispatch (owned_command, resume_missing,
                                               std::move (accept_activation)));
            detail::observe_task_terminal (
              *running, [running, reply_terminal, activation_terminal, accepted_activation] (
                          const result_t<instance_spot_activation_result_t> &result) {
                  if (result) {
                      auto terminal = result.value ();
                      activation_terminal->accepted = std::move (terminal.accepted_turn_terminal);
                      terminal.accepted_turn_terminal = [activation_terminal, accepted_activation] {
                          activation_terminal->finish (accepted_activation ());
                      };
                      reply_terminal (std::move (terminal));
                  } else {
                      auto cleanup =
                        std::make_shared<task_t<void>> (activation_terminal->finish (false));
                      detail::observe_task_terminal (
                        *cleanup, [cleanup, reply_terminal] (const result_t<void> &cleaned) {
                            if (!cleaned)
                                trace_mesh_host ("instance-activation-terminal",
                                                 cleaned.error ()->what ());
                            reply_terminal ({protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                             static_cast<std::uint32_t> (
                                               protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED),
                                             std::nullopt});
                        });
                  }
              });
        }

        static task_t<bool>
        run (std::decay_t<decltype (lifetime)> self,
             object_creation_t attempt,
             std::decay_t<decltype (owned_command)> owned_command,
             std::decay_t<decltype (instance_metric)> instance_metric,
             std::decay_t<decltype (reply_terminal)> reply_terminal,
             std::decay_t<decltype (instance_materializer)> instance_materializer,
             std::decay_t<decltype (resume_missing)> resume_missing,
             std::decay_t<decltype (accept_activation)> accept_activation,
             std::decay_t<decltype (accepted_activation)> accepted_activation,
             std::decay_t<decltype (reject_activation)> reject_activation,
             std::decay_t<decltype (slot)> slot,
             std::decay_t<decltype (mailbox_record)> mailbox_record,
             authority_read_result_t current,
             std::optional<instance_spot_authority_payload_t> ready_state)
        {
            auto &request = owned_command->activation;

            const auto *snapshot = std::get_if<authority_snapshot_t> (&current);
            if (request.target.authority_owner_generation != 0) {
                // Authority generations identify owner changes within one incarnation.
                const bool followed = request.message_follow_hop_count != 0;
                if (snapshot && snapshot->allocation.state == placement_allocation_state_t::active
                    && snapshot->object_generation < request.target.object_generation) {
                    const auto failure =
                      messaging::request_failure_mapper_t{}.target_failure_reply (
                        framework_error_kind_t::invalid_operation,
                        static_cast<std::uint32_t> (
                          protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE));
                    reply_terminal (
                      {failure->terminal_result, failure->failure_code, std::nullopt});
                    co_return true;
                }
                if (!snapshot || snapshot->allocation.state != placement_allocation_state_t::active
                    || (followed && snapshot->object_generation != request.target.object_generation)
                    || (snapshot->object_generation == request.target.object_generation
                        && snapshot->authority_owner_generation
                             != request.target.authority_owner_generation)
                    || (!followed && snapshot->owner.owner_id != request.target.owner_id)
                    || static_cast<std::uint64_t> (snapshot->owner.lease_generation)
                         != request.target.owner_lease_generation
                    || snapshot->allocation.target.node_lifecycle_generation
                         != request.target.target_node_generation
                    || snapshot->allocation.target.node_rid.value ()
                         != zlink::routing_id_t::from (request.target.target_node_routing_id)
                              .to_string ()) {
                    if (instance_metric)
                        instance_metric->conflict (
                          runtime::instance_spot_admission_metrics_t::conflict_reason_t::authority);
                    // Refused before admission: spotMoving tells the caller that no
                    // message was accepted (Spot address messaging §9, failover §4.4).
                    const auto failure =
                      messaging::request_failure_mapper_t{}.target_failure_reply (
                        framework_error_kind_t::unavailable,
                        static_cast<std::uint32_t> (
                          protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
                    reply_terminal (
                      {failure->terminal_result, failure->failure_code, std::nullopt});
                    co_return true;
                }
                if (followed)
                    request.target.owner_id = snapshot->owner.owner_id;
                request.target.stable_type = snapshot->allocation.stable_type;
                request.target.mesh_name = snapshot->allocation.target.mesh_name;
            }
            if (!snapshot)
                co_return false;
            if (snapshot->allocation.object_kind != placement_object_kind_t::instance_spot
                || snapshot->allocation.stable_type != request.target.stable_type) {
                if (instance_metric)
                    instance_metric->conflict (
                      snapshot->allocation.object_kind != placement_object_kind_t::instance_spot
                        ? runtime::instance_spot_admission_metrics_t::conflict_reason_t::spot_kind
                        : runtime::instance_spot_admission_metrics_t::conflict_reason_t::spot_type);
                reply_terminal ({protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT,
                                 static_cast<std::uint32_t> (
                                   protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH),
                                 std::nullopt});
                co_return true;
            }
            if (snapshot->allocation.state == placement_allocation_state_t::active) {
                if (ready_state->state == instance_spot_authority_state_t::closing
                    && request.target.authority_owner_generation != 0
                    && !request.target.instance_intent) {
                    if (instance_metric)
                        instance_metric->conflict (
                          runtime::instance_spot_admission_metrics_t::conflict_reason_t::closing);
                    const auto failure =
                      messaging::request_failure_mapper_t{}.target_failure_reply (
                        framework_error_kind_t::not_found);
                    reply_terminal (
                      {failure->terminal_result, failure->failure_code, std::nullopt});
                    co_return true;
                }
                const auto local = self->status ();
                const auto current_rid = zlink::routing_id_t::from (
                  std::string (snapshot->allocation.target.node_rid.value ()));
                if (current_rid.to_bytes () != local.routing_id ().to_bytes ()) {
                    reject_activation ();
                    co_return true;
                }
                // The Ready authority may already name a successor while its initializer
                // is running. The existing lifecycle preparation owns that application's FIFO.
                if (slot && self->_stateful_dispatch && self->_relocation_gate
                    && self->_relocation_resume
                    && ready_state->state == instance_spot_authority_state_t::ready
                    && instance_materializer->matches_local
                    && instance_materializer->matches_local (request, *snapshot)) {
                    const auto admitted = co_await self->dispatch_ready_instance_spot (
                      *owned_command, *slot, std::move (mailbox_record));
                    if (admitted == stateful::stateful_error_t::none) {
                        accept_activation (*snapshot) ();
                    } else {
                        const auto [terminal, failure] = stateful_failure_pair (admitted);
                        reply_terminal ({terminal, failure, std::nullopt});
                    }
                    co_return true;
                }
                const auto materialize = [&] {
                    return dispatch_materialized (
                      attempt, instance_materializer, owned_command, *snapshot,
                      ready_state->state == instance_spot_authority_state_t::closing,
                      resume_missing, accept_activation (*snapshot), accepted_activation,
                      reply_terminal);
                };
                if (slot) {
                    // Preparation can wait for an initializer. Transfer the input before
                    // starting preparation so the pump can visit the remaining claim slots.
                    (void) self->_transport->mailbox ().take (*slot);
                    auto pending = materialize ();
                    detail::observe_task_terminal (
                      pending, [reply_terminal] (const result_t<void> &result) {
                          if (!result) {
                              const auto failure =
                                messaging::request_failure_mapper_t{}.target_failure_reply (
                                  result.exception ());
                              reply_terminal ({failure->terminal_result,
                                               failure->failure_code,
                                               std::nullopt,
                                               {},
                                               result.exception ()});
                          }
                      });
                } else {
                    co_await materialize ();
                }
                co_return true;
            }
            // Local Creating work joins through the admission owner. Reserve
            // decides whether a stored reservation from another attempt can be released.
            co_return false;
        }
    };
    const auto join_existing =
      [&] (const authority_read_result_t &current,
           std::optional<instance_spot_authority_payload_t> ready_state) -> task_t<bool> {
        return join_existing_instance_t::run (
          lifetime, attempt, owned_command, instance_metric, reply_terminal, instance_materializer,
          resume_missing, accept_activation, accepted_activation, reject_activation, slot,
          mailbox_record, current, std::move (ready_state));
    };
    authority_read_result_t current;
    if (previous_admission) {
        const auto admitted = co_await previous_admission->task ();
        if (const auto *failure = std::get_if<instance_spot_activation_result_t> (&admitted)) {
            reject_activation (*failure);
            co_return;
        }
        const auto &ready = std::get<instance_activation_ready_t> (admitted);
        validate_retransmission (*ready.command);
        current = ready.snapshot;
        if (!(co_await join_existing (current, decode_current_authority (current))))
            reject_activation ();
        co_return;
    }
    current = co_await run_blocking_step<authority_read_result_t> (
      [store, authority_key] { return store->read_authority (authority_key); });
    const auto activation_creation_target = [&] {
        return object_creation_target_t{
          request.target.mesh_name,
          node_rid_t::from_string (
            zlink::routing_id_t::from (request.target.target_node_routing_id).to_string ()),
          request.target.target_node_generation, *instance_owner};
    };
    auto current_ready = decode_current_authority (current);
    if (request.target.authority_owner_generation == 0) {
        if (const auto *snapshot = std::get_if<authority_snapshot_t> (&current)) {
            const auto &ready = current_ready;
            const auto local = status ();
            if (snapshot->allocation.target.node_rid.value () == local.routing_id ().to_string ()
                && snapshot->allocation.target.node_lifecycle_generation
                     == local.lifecycle_generation ()) {
                if (snapshot->allocation.state == placement_allocation_state_t::active
                    && snapshot->allocation.object_kind == placement_object_kind_t::instance_spot
                    && ready && ready->state == instance_spot_authority_state_t::ready
                    && instance_materializer->matches_local
                    && instance_materializer->matches_local (request, *snapshot)) {
                    (void) co_await join_existing (current, std::move (current_ready));
                    co_return;
                }
                const auto reference =
                  snapshot->pending_creation ? snapshot->pending_creation->request_content_reference
                  : ready && ready->activation_recovery ? ready->activation_recovery->reference
                                                        : std::string{};
                if (!reference.empty ()) {
                    const auto bytes =
                      co_await run_blocking_step<std::optional<std::vector<std::uint8_t>>> (
                        [instance_relocations, reference] {
                            return task_t<std::optional<std::vector<std::uint8_t>>> (
                              result_t<std::optional<std::vector<std::uint8_t>>>::success (
                                instance_relocations->get (reference)));
                        });
                    const auto size = snapshot->pending_creation
                                        ? snapshot->pending_creation->request_encoded_size
                                        : ready->activation_recovery->encoded_size;
                    const auto &hash = snapshot->pending_creation
                                         ? snapshot->pending_creation->request_sha256
                                         : ready->activation_recovery->sha256;
                    const auto stored = read_stored_instance_activation (
                      bytes, size, hash, request.target.spot_id, authority_key);
                    validate_retransmission (stored);
                }
            }
            if (snapshot->allocation.state == placement_allocation_state_t::active && ready
                && ready->state == instance_spot_authority_state_t::ready) {
                object_reserve_request_t release;
                release.key = {placement_object_kind_t::instance_spot, request.target.spot_id};
                release.intent.stable_type = request.target.stable_type;
                release.target = activation_creation_target ();
                const auto released = co_await store->release_ended_reservation (
                  authority_key, snapshot->store_version, {}, std::move (release));
                if (released)
                    current = authority_missing_t{};
                else
                    current = co_await store->read_authority (authority_key);
                current_ready = decode_current_authority (current);
            }
        }
    }
    if (co_await join_existing (current, std::move (current_ready))) {
        co_return;
    }
    if (arm_activation_deadline) {
        arm_activation_deadline ();
        if (admission && admission->task ().await_ready ())
            co_return;
    }
    if (std::holds_alternative<authority_missing_t> (current)
        && instance_materializer->select_target) {
        const auto selected = co_await instance_materializer->select_target (request);
        if (!selected) {
            const auto failure =
              messaging::request_failure_mapper_t{}.target_failure_reply (*selected.error ());
            if (!failure)
                throw *selected.error ();
            reply_terminal ({failure->terminal_result, failure->failure_code, std::nullopt});
            co_return;
        }
        request = selected.value ();
        const auto local = status ();
        const auto target = zlink::routing_id_t::from (request.target.target_node_routing_id);
        if (target.to_bytes () != local.routing_id ().to_bytes ()) {
            reject_activation ();
            co_return;
        }
    }
    const auto recovery_bytes = protocol::encode_instance_activation_recovery (*owned_command);
    std::vector<std::byte> recovery_public;
    recovery_public.reserve (recovery_bytes.size ());
    for (const auto value : recovery_bytes)
        recovery_public.push_back (static_cast<std::byte> (value));
    if (recovery_public.size () > actor_authority_detail::actor_authority_maximum_bytes) {
        reply_terminal (
          {protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
           static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED),
           std::nullopt});
        co_return;
    }
    const auto request_sha256 = runtime::sha256 (recovery_public);
    const auto recovery_checksum = stateful::maintenance_runtime_t::crc32c (recovery_bytes);
    const auto recovery_root =
      instance_relocations->put (recovery_bytes, instance_activation_recovery_retention,
                                 std::chrono::steady_clock::now ()
                                   + (std::chrono::system_clock::time_point (
                                        std::chrono::milliseconds (request.target.deadline_unix_ms))
                                      - std::chrono::system_clock::now ()));
    if (recovery_root.reference.empty () || recovery_root.checksum_crc32c != recovery_checksum) {
        reply_terminal (
          {protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
           static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED),
           std::nullopt});
        co_return;
    }
    object_reserve_request_t reserve;
    reserve.operation_deadline = std::chrono::system_clock::time_point (
      std::chrono::milliseconds (request.target.deadline_unix_ms));
    reserve.key = {placement_object_kind_t::instance_spot, request.target.spot_id};
    reserve.intent.stable_type = request.target.stable_type;
    reserve.intent.request_content_reference = recovery_root.reference;
    reserve.intent.request_sha256 = request_sha256;
    reserve.intent.request_encoded_size = recovery_public.size ();
    reserve.target = activation_creation_target ();
    reserve.creating_payload = encode_instance_spot_authority_payload (
      {.state = instance_spot_authority_state_t::cold_activating,
       .stable_type = request.target.stable_type,
       .spot_id = request.target.spot_id,
       .owner_id = reserve.target.owner.owner_id,
       .owner_lease_generation = static_cast<std::uint64_t> (reserve.target.owner.lease_generation),
       .mesh_name = reserve.target.mesh_name,
       .node_rid = reserve.target.node_rid,
       .node_generation = reserve.target.node_lifecycle_generation,
       .activation_recovery = std::nullopt});
    reserve.capacity_bundle = {0, 1,
                               spot_type_capacity_delta_t{placement_object_kind_t::instance_spot,
                                                          request.target.stable_type, 1}};
    object_reserve_result_t reserved;
    try {
        reserved = co_await store->reserve (reserve);
    }
    catch (...) {
        instance_relocations->remove (recovery_root.reference);
        throw;
    }
    const auto *reservation = std::get_if<object_reserved_t> (&reserved);
    if (!reservation) {
        instance_relocations->remove (recovery_root.reference);
        if (std::holds_alternative<object_type_mismatch_t> (reserved)) {
            reject_activation (instance_spot_activation_result_t{
              static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT),
              static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH),
              std::nullopt});
            co_return;
        }
        if (std::holds_alternative<object_placement_capacity_exhausted_t> (reserved)) {
            reject_activation (instance_spot_activation_result_t{
              static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_BUSY), 0,
              std::nullopt});
            co_return;
        }
        reject_activation ();
        co_return;
    }
    auto activation_terminal = std::make_shared<activation_terminal_t> ();
    bool prepared = false;
    std::exception_ptr preparation_error;
    // The Store may hold the Ready record already, so the stored request that it names stays until
    // its retention ends.
    const auto fail_discarded_creation = [&] {
        return discard_instance_activation (attempt, reserve.key, reservation->fence,
                                            activation_terminal);
    };
    try {
        const auto outcome = co_await prepare_instance_activation (
          instance_materializer, request, reservation->creating, activation_terminal,
          attempt.stop ());
        prepared = outcome.value_or (false);
        // The unfinished preparation keeps its own terminal and discards what it still creates.
        if (!outcome)
            activation_terminal = std::make_shared<activation_terminal_t> ();
    }
    catch (...) {
        preparation_error = std::current_exception ();
    }
    if (attempt.discarded ())
        co_await fail_discarded_creation ();
    if (!prepared) {
        co_await activation_terminal->finish (false);
        (void) co_await store->abort ({reserve.key, reservation->fence});
        instance_relocations->remove (recovery_root.reference);
        if (preparation_error)
            std::rethrow_exception (preparation_error);
        reply_terminal (
          {protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
           static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED),
           std::nullopt});
        co_return;
    }
    instance_spot_authority_payload_t ready_state{
      .state = instance_spot_authority_state_t::ready,
      .stable_type = request.target.stable_type,
      .spot_id = request.target.spot_id,
      .owner_id = instance_owner->owner_id,
      .owner_lease_generation = static_cast<std::uint64_t> (instance_owner->lease_generation),
      .mesh_name = request.target.mesh_name,
      .node_rid = node_rid_t::from_string (
        zlink::routing_id_t::from (request.target.target_node_routing_id).to_string ()),
      .node_generation = request.target.target_node_generation,
      .activation_recovery = activation_recovery_pointer_t{
        .reference = recovery_root.reference,
        .sha256 = request_sha256,
        .encoded_size = static_cast<std::uint32_t> (recovery_public.size ()),
        .inbox_sequence = 1,
        .replay_cursor = 0}};
    const auto commit_result = co_await await_result (store->commit (
      {reserve.key, reservation->fence, encode_instance_spot_authority_payload (ready_state)}, {},
      reserve.operation_deadline));
    if (attempt.discarded ())
        co_await fail_discarded_creation ();
    if (!commit_result) {
        co_await activation_terminal->finish (false);
        (void) co_await store->abort ({reserve.key, reservation->fence});
        instance_relocations->remove (recovery_root.reference);
        commit_result.value ();
    }
    const auto &committed = commit_result.value ();
    const auto *created = std::get_if<object_committed_t> (&committed);
    const auto *already = std::get_if<object_already_committed_t> (&committed);
    if (already) {
        co_await activation_terminal->finish (false);
        const authority_read_result_t ready = already->ready;
        if (!(co_await join_existing (ready, decode_current_authority (ready))))
            reply_terminal (
              {protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
               static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED),
               std::nullopt});
        co_return;
    }
    if (!created) {
        co_await activation_terminal->finish (false);
        reply_terminal (
          {protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT,
           static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING),
           std::nullopt});
        co_return;
    }
    const auto &ready_snapshot = created->ready;
    auto dispatched = instance_materializer->dispatch (owned_command, resume_missing,
                                                       accept_activation (ready_snapshot));
    const auto dispatch_result = co_await await_result (std::move (dispatched));
    // Until the activation is confirmed, the cleanup of discarded objects does not know its record.
    if (attempt.discarded ()) {
        if (!accepted_activation ())
            co_await fail_discarded_creation ();
        co_await attempt.clean_up (reserve.key, reservation->fence);
    }
    if (!accepted_activation ()) {
        if (dispatch_result)
            activation_terminal->accepted = dispatch_result.value ().accepted_turn_terminal;
        struct release_failed_activation_t
        {
            static task_t<void>
            run (std::decay_t<decltype (activation_terminal)> activation_terminal,
                 std::decay_t<decltype (store)> store,
                 std::decay_t<decltype (authority_key)> authority_key,
                 std::decay_t<decltype (ready_snapshot)> ready_snapshot,
                 std::decay_t<decltype (instance_relocations)> instance_relocations,
                 std::decay_t<decltype (recovery_root)> recovery_root)
            {
                co_await activation_terminal->finish (false);
                (void) co_await release_authority_async (store, authority_key,
                                                         ready_snapshot.store_version, {});
                instance_relocations->remove (recovery_root.reference);
            }
        };
        const auto release_failed_activation = [&] () -> task_t<void> {
            return release_failed_activation_t::run (activation_terminal, store, authority_key,
                                                     ready_snapshot, instance_relocations,
                                                     recovery_root);
        };
        const auto cleanup = co_await await_result (release_failed_activation ());
        if (!cleanup) {
            _options.mesh.runtime_failures->capture ([&] { cleanup.value (); });
            cleanup.value ();
        }
        if (!dispatch_result)
            dispatch_result.value ();
        auto terminal = dispatch_result.value ();
        terminal.accepted_turn_terminal = {};
        reply_terminal (std::move (terminal));
        co_return;
    }
    if (!dispatch_result) {
        co_await activation_terminal->finish (false);
        dispatch_result.value ();
    }
    auto result = dispatch_result.value ();
    activation_terminal->accepted = std::move (result.accepted_turn_terminal);
    result.accepted_turn_terminal = [activation_terminal] { activation_terminal->finish (); };
    std::optional<task_t<void>> preparation_cleanup;
    const auto fail_preparation = [&] {
        preparation_cleanup = activation_terminal->finish (false);
    };
    try {
        ready_state.activation_recovery->replay_cursor =
          ready_state.activation_recovery->inbox_sequence;
        const auto stored_terminal =
          co_await run_blocking_step<authority_compare_exchange_result_t> (
            [store, authority_key, version = ready_snapshot.store_version,
             payload = encode_instance_spot_authority_payload (ready_state)] {
                return store->compare_exchange_authority (authority_key, version,
                                                          authority_put_t{payload});
            });
        const auto *terminal_snapshot = std::get_if<authority_stored_t> (&stored_terminal);
        if (!terminal_snapshot) {
            fail_preparation ();
            result.terminal_result = protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR;
            result.failure_code =
              static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED);
            result.application_reply.reset ();
        } else {
            ready_state.activation_recovery.reset ();
            auto confirm = co_await prepare_store_ready (
              {stateful::object_kind_t::instance_spot, request.target.spot_id,
               ready_snapshot.object_generation, ready_snapshot.authority_owner_generation,
               ready_snapshot.allocation.target.mesh_name,
               std::string (ready_snapshot.allocation.target.node_rid.value ())});
            const auto cleared = co_await run_blocking_step<authority_compare_exchange_result_t> (
              [store, authority_key, version = terminal_snapshot->snapshot.store_version,
               payload = encode_instance_spot_authority_payload (ready_state)] {
                  return store->compare_exchange_authority (authority_key, version,
                                                            authority_put_t{payload});
              });
            if (std::holds_alternative<authority_stored_t> (cleared)) {
                if (confirm)
                    co_await confirm (std::get<authority_stored_t> (cleared).snapshot);
                instance_relocations->remove (recovery_root.reference);
            } else {
                fail_preparation ();
                result.terminal_result = protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR;
                result.failure_code =
                  static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED);
                result.application_reply.reset ();
            }
        }
    }
    catch (const framework_exception_t &error) {
        fail_preparation ();
        const auto failure = messaging::request_failure_mapper_t{}.target_failure_reply (error);
        result.terminal_result =
          failure ? failure->terminal_result : protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR;
        result.failure_code =
          failure ? failure->failure_code
                  : static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED);
        result.application_reply.reset ();
    }
    catch (...) {
        fail_preparation ();
        result.terminal_result = protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR;
        result.failure_code =
          static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED);
        result.application_reply.reset ();
    }
    if (attempt.discarded ()) {
        co_await attempt.clean_up (reserve.key, reservation->fence);
        if (preparation_cleanup) {
            // The application callbacks of the discarded Spot hold up nothing.
            preparation_cleanup.reset ();
            const auto failure = messaging::request_failure_mapper_t{}.target_failure_reply (
              framework_error_kind_t::unavailable);
            result.terminal_result = failure->terminal_result;
            result.failure_code = failure->failure_code;
        }
    }
    if (preparation_cleanup) {
        const auto cleanup = co_await await_result (std::move (*preparation_cleanup));
        if (!cleanup) {
            const auto failure =
              messaging::request_failure_mapper_t{}.target_failure_reply (*cleanup.error ());
            result.terminal_result = failure ? failure->terminal_result
                                             : protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR;
            result.failure_code =
              failure
                ? failure->failure_code
                : static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED);
        }
    }
    reply_terminal (std::move (result));
    co_return;
}

} // namespace zlink::framework::runtime::host
