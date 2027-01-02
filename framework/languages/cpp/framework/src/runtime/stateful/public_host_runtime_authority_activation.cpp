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
#include "runtime/locations/target_reservation.hpp"
#include "runtime/mesh/service_channel_membership.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/activation_admission.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/utils/uuid.hpp"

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
// Ends an activation that has no Ready record: the local Spot is discarded before its
// reservation, and a failed cleanup does not keep the reservation.
task_t<void>
discard_reservation (std::shared_ptr<activation_terminal_t> activation_terminal,
                     std::shared_ptr<location_repository_t> store,
                     std::shared_ptr<const instance_spot_activation_materializer_t> materializer,
                     discarded_reservation_t reservation,
                     object_reservation_fence_t fence)
{
    const auto discarded = co_await await_result (activation_terminal->finish (false));
    const auto aborted = co_await await_result (store->abort ({reservation.key, fence}));
    const bool unconfirmed =
      !aborted || std::holds_alternative<object_abort_conflict_t> (aborted.value ());
    if (unconfirmed && materializer->cleanup_reservation)
        co_await materializer->cleanup_reservation (std::move (reservation));
    (void) aborted.value ();
    discarded.value ();
}
} // namespace

namespace
{
instance_spot_activation_result_t
activation_application_failure (const protocol::instance_activation_message_t &command,
                                const std::exception_ptr &failure)
{
    // One-way failures retain the original local diagnostic and have no reply envelope.
    if (!command.activation.request && failure)
        std::rethrow_exception (failure);
    if (command.activation.request && failure) {
        const auto request = messaging::decode_instance_spot_application (
          command.application_payload, messaging::message_kind_t::request);
        if (request) {
            const auto error = detail::framework_error (failure);
            return {protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                    protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
                    messaging::instance_spot_error_reply (request.value ().header, error.get ()),
                    {},
                    failure};
        }
    }
    return {protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
            protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED,
            std::nullopt,
            {},
            failure};
}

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
  std::shared_ptr<protocol::instance_activation_message_t> owned_command,
  std::shared_ptr<const mesh::service_mailbox_reply_target_t> mailbox_record,
  std::function<void (instance_spot_activation_result_t)> reply_terminal,
  std::shared_ptr<instance_activation_operation_t> operation,
  std::shared_ptr<instance_activation_operation_t> creator,
  std::shared_ptr<instance_activation_operation_t> predecessor,
  std::optional<mesh::service_mailbox_record_t> input,
  std::optional<std::chrono::steady_clock::time_point> request_deadline,
  std::string operation_key,
  std::function<void ()> arm_activation_deadline,
  std::shared_ptr<std::atomic_bool> deadline_settled)
{
    auto lifetime = shared_from_this ();
    auto &request = owned_command->activation;
    auto admission = std::shared_ptr<task_completion_source_t<instance_activation_admission_t>> (
      operation, &operation->admission);
    const auto settled = [admission, request_deadline] {
        if (request_deadline && std::chrono::steady_clock::now () >= *request_deadline)
            admission->complete (result_t<instance_activation_admission_t>::failure (
              framework_error_kind_t::deadline_exceeded, "Instance Spot request deadline expired"));
        return admission->task ().await_ready ();
    };
    const auto claim_admission = [request_deadline, deadline_settled, settled] {
        if (request_deadline && deadline_settled->exchange (true, std::memory_order_acq_rel))
            return false;
        return !settled ();
    };
    std::shared_ptr<location_repository_t> store;
    std::shared_ptr<const instance_spot_activation_materializer_t> instance_materializer;
    std::function<std::optional<location_owner_token_t> ()> instance_owner_resolver;
    std::function<bool ()> configured_owns_live;
    on_owner_lease_ended_fn configured_lease_ended;
    co_await _lifecycle_configuration_lane.run_task ([&] {
        store = _user_spot_store;
        instance_materializer = _instance_spot_materializer;
        instance_owner_resolver = _instance_spot_owner;
        configured_owns_live = _target_owns_live;
        configured_lease_ended = _target_on_owner_lease_ended;
    });
    const auto registered_metric = _instance_admission_metrics.find (request.target.stable_type);
    const auto instance_metric =
      registered_metric == _instance_admission_metrics.end () ? nullptr : registered_metric->second;
    const auto accepted_activation = [admission] {
        const auto completed = admission->task ();
        return completed.await_ready () && detail::task_result_access_t::read (completed)
               && std::holds_alternative<instance_activation_ready_t> (
                 detail::task_result_access_t::read (completed).value ());
    };
    const auto accept_activation =
      [admission] (const authority_snapshot_t &ready) -> std::function<void ()> {
        return [admission, ready] {
            if (admission->complete (result_t<instance_activation_admission_t>::success (
                  instance_activation_ready_t{ready})))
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
    const bool cold_request = request.request && request.target.authority_owner_generation == 0;
    const bool owner_closed = instance_owner_resolver && !instance_owner;
    if (owner_closed && !cold_request)
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "Instance Spot activation is closed on this host");
    if (!store || !instance_materializer || !instance_owner_resolver) {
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
          },
          std::nullopt, true));
        detail::observe_task_terminal (
          *running, [host, running, completion] (const result_t<void> &result) {
              if (!result)
                  completion->complete (detail::propagate_failure<zlink::message_t> (
                    result, "Instance Spot Missing placement failed"));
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
    struct join_existing_instance_t
    {
        static task_t<void>
        dispatch_ready (public_host_runtime_t &host,
                        const std::shared_ptr<instance_activation_operation_t> &predecessor,
                        const protocol::instance_activation_message_t &command,
                        mesh::service_mailbox_record_t original,
                        std::decay_t<decltype (mailbox_record)> reply,
                        const std::decay_t<decltype (claim_admission)> &claim,
                        std::function<void ()> accept,
                        const std::decay_t<decltype (reply_terminal)> &reject)
        {
            if (predecessor)
                co_await predecessor->ordered.task ();
            // Spot address messaging §5. Only the queue taking the original can end the wait.
            bool expired = false;
            const auto admitted = co_await host.dispatch_ready_instance_spot (
              command, std::move (original), std::move (reply), [&] {
                  expired = !claim ();
                  return !expired;
              });
            if (expired)
                co_return;
            if (admitted == stateful::stateful_error_t::none) {
                accept ();
            } else {
                const auto [terminal, failure] = stateful_failure_pair (admitted);
                reject ({terminal, failure, std::nullopt});
            }
        }

        static task_t<void>
        dispatch_materialized (object_creation_t attempt,
                               std::shared_ptr<instance_activation_operation_t> predecessor,
                               std::decay_t<decltype (claim_admission)> claim_admission,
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
                reply_terminal (activation_application_failure (*owned_command, preparation_error));
                co_return;
            }
            if (predecessor)
                co_await predecessor->ordered.task ();
            if (!claim_admission ()) {
                co_await activation_terminal->finish (false);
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
             std::shared_ptr<instance_activation_operation_t> predecessor,
             std::decay_t<decltype (owned_command)> owned_command,
             std::decay_t<decltype (instance_metric)> instance_metric,
             std::decay_t<decltype (reply_terminal)> reply_terminal,
             std::decay_t<decltype (instance_materializer)> instance_materializer,
             std::decay_t<decltype (resume_missing)> resume_missing,
             std::decay_t<decltype (accept_activation)> accept_activation,
             std::decay_t<decltype (accepted_activation)> accepted_activation,
             std::decay_t<decltype (reject_activation)> reject_activation,
             std::decay_t<decltype (claim_admission)> claim_admission,
             std::optional<mesh::service_mailbox_record_t> &input,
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
                if (input && self->_stateful_dispatch && self->_relocation_gate
                    && self->_relocation_resume
                    && ready_state->state == instance_spot_authority_state_t::ready
                    && instance_materializer->matches_local
                    && instance_materializer->matches_local (request, *snapshot)) {
                    co_await dispatch_ready (*self, predecessor, *owned_command, std::move (*input),
                                             std::move (mailbox_record), claim_admission,
                                             accept_activation (*snapshot), reply_terminal);
                    co_return true;
                }
                co_await dispatch_materialized (
                  attempt, predecessor, claim_admission, instance_materializer, owned_command,
                  *snapshot, ready_state->state == instance_spot_authority_state_t::closing,
                  resume_missing, accept_activation (*snapshot), accepted_activation,
                  reply_terminal);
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
          lifetime, attempt, predecessor, owned_command, instance_metric, reply_terminal,
          instance_materializer, resume_missing, accept_activation, accepted_activation,
          reject_activation, claim_admission, input, mailbox_record, current,
          std::move (ready_state));
    };
    authority_read_result_t current;
    if (predecessor && (creator || request.target.authority_owner_generation == 0)) {
        co_await predecessor->ordered.task ();
        predecessor.reset ();
    }
    if (settled ())
        co_return;
    if (creator) {
        const auto admitted = co_await creator->admission.task ();
        if (const auto *failure = std::get_if<instance_spot_activation_result_t> (&admitted)) {
            reject_activation (*failure);
            co_return;
        }
        const auto &ready = std::get<instance_activation_ready_t> (admitted);
        current = ready.snapshot;
        if (!(co_await join_existing (current, decode_current_authority (current))))
            reject_activation ();
        co_return;
    }
    // Location runtime §5: messages for an already ready local Instance Spot do not read the Store.
    if (request.target.authority_owner_generation != 0 && request.target.object_generation != 0
        && request.message_follow_hop_count == 0 && input && _stateful_dispatch && _relocation_gate
        && _relocation_resume && instance_materializer->matches_local
        && request.target.owner_id == instance_owner->owner_id
        && request.target.owner_lease_generation
             == static_cast<std::uint64_t> (instance_owner->lease_generation)) {
        const auto local = status ();
        if (request.target.target_node_generation == local.lifecycle_generation ()
            && request.target.target_node_routing_id == local.routing_id ().to_bytes ()) {
            const auto object = co_await _objects.find_async (
              stateful::object_kind_t::instance_spot, request.target.spot_id,
              stateful::object_state_t::ready);
            if (object && object->object_generation == request.target.object_generation
                && object->authority_owner_generation == request.target.authority_owner_generation
                && object->mesh_name == request.target.mesh_name
                && object->node_id == local.routing_id ().to_string ()) {
                authority_snapshot_t local_snapshot;
                local_snapshot.object_generation = object->object_generation;
                local_snapshot.authority_owner_generation = object->authority_owner_generation;
                local_snapshot.owner = *instance_owner;
                local_snapshot.allocation.state = placement_allocation_state_t::active;
                local_snapshot.allocation.object_kind = placement_object_kind_t::instance_spot;
                local_snapshot.allocation.stable_type = request.target.stable_type;
                local_snapshot.allocation.target = {object->mesh_name,
                                                    node_rid_t::from_string (object->node_id),
                                                    local.lifecycle_generation (), *instance_owner};
                if (instance_materializer->matches_local (request, local_snapshot)) {
                    co_await join_existing_instance_t::dispatch_ready (
                      *this, predecessor, *owned_command, std::move (*input),
                      std::move (mailbox_record), claim_admission,
                      accept_activation (local_snapshot), reply_terminal);
                    co_return;
                }
            }
        }
    }
    // A Store failure cannot prove that a stopping host left this request unreserved.
    const auto check_shutdown_read = [&] (const auto &result) {
        if (!result && cold_request && result.error_kind () == framework_error_kind_t::unavailable
            && _options.mesh.shutdown_admission_seal->load (std::memory_order_acquire))
            throw framework_exception_t (framework_error_kind_t::shutting_down,
                                         "Cannot confirm a missing reservation during shutdown");
    };
    // Location runtime §7.1: an unreadable initial authority record ends with a channel error reply.
    const auto fail_cold_read = [&] (const auto &result) {
        check_shutdown_read (result);
        if (!result && cold_request
            && result.error_kind () == framework_error_kind_t::unavailable) {
            reply_terminal (activation_application_failure (*owned_command, result.exception ()));
            return true;
        }
        return false;
    };
    const auto read_deadline = request_deadline.value_or (std::chrono::steady_clock::now ()
                                                          + _options.default_request_timeout);
    auto reading = run_blocking_step<authority_read_result_t> (
      [store, authority_key] { return store->read_authority (authority_key); });
    if (request.target.authority_owner_generation != 0) {
        const auto result =
          co_await observe_until (std::move (reading), read_deadline, attempt.stop ());
        current = result.value ();
    } else {
        const auto result = co_await runtime::await_result (std::move (reading));
        if (fail_cold_read (result))
            co_return;
        current = result.value ();
    }
    if (settled ())
        co_return;
    // Only the lifecycle lane reads started/closing. The seal is visible across lanes.
    const auto require_creation_open = [&] (bool stopped) {
        const bool stopping =
          stopped || _options.mesh.shutdown_admission_seal->load (std::memory_order_acquire);
        if (!stopping) {
            if (owner_closed)
                throw framework_exception_t (framework_error_kind_t::shutting_down,
                                             "Instance Spot owner admission was closed at arrival");
            return;
        }
        if (const auto *snapshot = std::get_if<authority_snapshot_t> (&current)) {
            if (snapshot->allocation.object_kind != placement_object_kind_t::instance_spot
                || snapshot->allocation.stable_type != request.target.stable_type)
                throw framework_exception_t (framework_error_kind_t::type_mismatch,
                                             "Instance Spot type does not match");
            if (!instance_owner || snapshot->owner.owner_id != instance_owner->owner_id
                || snapshot->owner.lease_generation != instance_owner->lease_generation)
                throw messaging::request_failure_mapper_t{}.reply_header_exception (
                  protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT,
                  protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING, "Instance Spot activation");
        }
        if (cold_request && std::holds_alternative<authority_missing_t> (current))
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "Instance Spot creation admission is closed");
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "Instance Spot activation target stopped");
    };
    auto current_ready = decode_current_authority (current);
    if (request.target.authority_owner_generation == 0) {
        require_creation_open (false);
        if (const auto *snapshot = std::get_if<authority_snapshot_t> (&current)) {
            const auto &ready = current_ready;
            const auto local = status ();
            const bool steady = snapshot->allocation.state == placement_allocation_state_t::active
                                && ready && ready->state == instance_spot_authority_state_t::ready;
            if (steady
                && snapshot->allocation.target.node_rid.value () == local.routing_id ().to_string ()
                && snapshot->allocation.target.node_lifecycle_generation
                     == local.lifecycle_generation ()
                && instance_materializer->matches_local
                && instance_materializer->matches_local (request, *snapshot)) {
                (void) co_await join_existing (current, std::move (current_ready));
                co_return;
            }
            if (steady) {
                object_reserve_request_t release;
                release.key = {placement_object_kind_t::instance_spot, request.target.spot_id};
                release.intent.stable_type = request.target.stable_type;
                const auto released =
                  co_await runtime::await_result (store->release_ended_reservation (
                    authority_key, snapshot->store_version, {}, std::move (release)));
                if (fail_cold_read (released))
                    co_return;
                if (released.value ())
                    current = authority_missing_t{};
                else {
                    const auto refreshed =
                      co_await runtime::await_result (store->read_authority (authority_key));
                    if (fail_cold_read (refreshed))
                        co_return;
                    current = refreshed.value ();
                }
                current_ready = decode_current_authority (current);
                require_creation_open (false);
            }
        }
    }
    if (co_await join_existing (current, std::move (current_ready))) {
        co_return;
    }
    if (!request.request)
        arm_activation_deadline ();
    if (settled ())
        co_return;
    // Recheck the selected run against the current descriptors before reserving.
    // Only the caller can choose another run after a confirmed refusal.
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
    object_reserve_request_t reserve;
    reserve.operation_deadline = std::chrono::system_clock::time_point (
      std::chrono::milliseconds (request.target.deadline_unix_ms));
    reserve.key = {placement_object_kind_t::instance_spot, request.target.spot_id};
    reserve.intent.stable_type = request.target.stable_type;
    reserve.target = {
      request.target.mesh_name,
      node_rid_t::from_string (
        zlink::routing_id_t::from (request.target.target_node_routing_id).to_string ()),
      request.target.target_node_generation, *instance_owner};
    reserve.creating_payload = encode_instance_spot_authority_payload (
      {.state = instance_spot_authority_state_t::cold_activating,
       .stable_type = request.target.stable_type,
       .spot_id = request.target.spot_id,
       .owner_id = reserve.target.owner.owner_id,
       .owner_lease_generation = static_cast<std::uint64_t> (reserve.target.owner.lease_generation),
       .mesh_name = reserve.target.mesh_name,
       .node_rid = reserve.target.node_rid,
       .node_generation = reserve.target.node_lifecycle_generation});
    reserve.capacity_bundle = {0, 1,
                               spot_type_capacity_delta_t{placement_object_kind_t::instance_spot,
                                                          request.target.stable_type, 1}};
    reserve.attempt = std::make_shared<object_reservation_attempt_t> ();
    reserve.attempt->reservation_id = detail::new_uuid_v4 ();
    discarded_reservation_t own_reservation;
    own_reservation.key = reserve.key;
    own_reservation.authority_key = authority_key;
    own_reservation.reservation_id = reserve.attempt->reservation_id;
    own_reservation.owner = reserve.target.owner;
    // Spot address messaging §4.2. Reserve starts the activation that arrivals may join.
    co_await _lifecycle_configuration_lane.run_task ([&] {
        const auto tail = _instance_spot_activation_admissions.find (request.target.spot_id);
        if (tail != _instance_spot_activation_admissions.end () && !settled ()) {
            require_creation_open (!_started || _closing);
            auto &received = *operation->received;
            if (!operation_key.empty ())
                received.insert_or_assign (operation_key, operation);
            tail->second->creator = operation;
        }
    });
    if (settled ())
        co_return;
    // Location runtime §7.1: a Reserve without an answer is submitted again with the same
    // reservation. Reserve reads the authority first, so it continues the one that landed.
    std::optional<result_t<object_reserve_result_t>> reserve_result;
    bool can_land = false;
    for (bool again = true; again;) {
        reserve.attempt->unanswered = false;
        auto answer = co_await await_result (store->reserve (reserve));
        reserve_result.emplace (std::move (answer));
        can_land = can_land || reserve.attempt->unanswered;
        if (*reserve_result) {
            const auto *conflict =
              std::get_if<object_reserve_conflict_t> (&reserve_result->value ());
            again = can_land && conflict
                    && std::holds_alternative<authority_missing_t> (conflict->current);
        } else {
            again = reserve.attempt->unanswered
                    && detail::is_transient_error (reserve_result->error_kind ());
        }
        again =
          again && !settled () && std::chrono::system_clock::now () < reserve.operation_deadline;
    }
    const bool holds_reservation =
      *reserve_result && std::holds_alternative<object_reserved_t> (reserve_result->value ());
    if (can_land && !holds_reservation && instance_materializer->cleanup_reservation)
        co_await instance_materializer->cleanup_reservation (own_reservation);
    // A capacity refusal on resubmission cannot settle an earlier unanswered write.
    if (can_land && *reserve_result
        && std::holds_alternative<object_placement_capacity_exhausted_t> (
          reserve_result->value ())) {
        reject_activation (instance_spot_activation_result_t{
          protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
          protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED, std::nullopt});
        co_return;
    }
    const auto &reserved = reserve_result->value ();
    const auto *reservation = std::get_if<object_reserved_t> (&reserved);
    if (!reservation) {
        if (std::holds_alternative<object_type_mismatch_t> (reserved)) {
            reject_activation (instance_spot_activation_result_t{
              static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT),
              static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH),
              std::nullopt});
            co_return;
        }
        if (request.request
            && (std::holds_alternative<object_reserve_conflict_t> (reserved)
                || std::holds_alternative<object_already_exists_t> (reserved))) {
            reject_activation (instance_spot_activation_result_t{
              protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT,
              protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING, std::nullopt});
            co_return;
        }
        reject_activation ();
        co_return;
    }
    auto activation_terminal = std::make_shared<activation_terminal_t> ();
    own_reservation.stored = true;
    const auto discard = [&] {
        return discard_reservation (activation_terminal, store, instance_materializer,
                                    own_reservation, reservation->fence);
    };
    if (settled ()) {
        co_await discard ();
        co_return;
    }
    bool prepared = false;
    bool admission_refused = false;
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
    catch (const detail::activation_admission_t::full_t &) {
        admission_refused = true;
    }
    catch (...) {
        preparation_error = std::current_exception ();
    }
    if (attempt.discarded ()) {
        // The factory may have entered. A lost lease here cannot prove refusal.
        const auto ended = co_await await_result (fail_discarded_creation ());
        reply_terminal (activation_application_failure (*owned_command, ended.exception ()));
        co_return;
    }
    if (!prepared) {
        const auto discarded = co_await await_result (discard ());
        discarded.value ();
        // Only the admission gate can prove that no factory began. The reservation
        // has been released above before the source can exclude this run.
        if (admission_refused) {
            reject_activation ();
            co_return;
        }
        reply_terminal (activation_application_failure (*owned_command, preparation_error));
        co_return;
    }
    const auto &creating = reservation->creating;
    std::function<task_t<void> (std::optional<authority_snapshot_t>)> confirm;
    std::vector<std::byte> ready_payload;
    std::exception_ptr ready_preparation_error;
    try {
        confirm = co_await prepare_store_ready (
          {stateful::object_kind_t::instance_spot, request.target.spot_id,
           creating.object_generation, creating.authority_owner_generation,
           creating.allocation.target.mesh_name,
           std::string (creating.allocation.target.node_rid.value ())});
        const auto &owned = creating.allocation.target;
        ready_payload = encode_instance_spot_authority_payload (
          {.state = instance_spot_authority_state_t::ready,
           .stable_type = request.target.stable_type,
           .spot_id = request.target.spot_id,
           .owner_id = owned.owner.owner_id,
           .owner_lease_generation = static_cast<std::uint64_t> (owned.owner.lease_generation),
           .mesh_name = owned.mesh_name,
           .node_rid = owned.node_rid,
           .node_generation = owned.node_lifecycle_generation});
    }
    catch (...) {
        ready_preparation_error = std::current_exception ();
    }
    if (ready_preparation_error) {
        const auto discarded = co_await await_result (discard ());
        if (!discarded)
            _options.mesh.runtime_failures->capture ([&] { discarded.value (); });
        std::rethrow_exception (ready_preparation_error);
    }
    // The deadline and the Ready submission settle this activation once. After the
    // submission the deadline can no longer end it, because Ready may already be stored.
    if ((deadline_settled && deadline_settled->exchange (true, std::memory_order_acq_rel))
        || settled ()) {
        const auto discarded = co_await await_result (discard ());
        if (!discarded)
            _options.mesh.runtime_failures->capture ([&] { discarded.value (); });
        co_return;
    }
    const auto shutdown_stop = relocation_stop_token ();
    const auto reserved_owner = reserve.target.owner;
    const auto owns_live = [shutdown_stop, attempt, configured_owns_live, instance_owner_resolver,
                            reserved_owner] {
        if (shutdown_stop.stop_requested () || attempt.discarded ()
            || (configured_owns_live && !configured_owns_live ()))
            return false;
        if (!instance_owner_resolver)
            return true;
        const auto current = instance_owner_resolver ();
        return current && current->owner_id == reserved_owner.owner_id
               && current->lease_generation == reserved_owner.lease_generation;
    };
    const auto on_owner_lease_ended =
      [shutdown_stop, attempt_stop = attempt.stop (),
       configured_lease_ended] (owner_lease_ended_listener_t listener) -> std::function<void ()> {
        struct subscription_t
        {
            std::atomic_bool active{true};
            owner_lease_ended_listener_t listener;
            std::function<void ()> lease_unsubscribe;
            std::optional<std::stop_callback<std::function<void ()>>> shutdown_cb;
            std::optional<std::stop_callback<std::function<void ()>>> attempt_cb;
        };
        auto sub = std::make_shared<subscription_t> ();
        sub->listener = std::move (listener);
        const auto notify = [sub] {
            if (sub->active.exchange (false, std::memory_order_acq_rel) && sub->listener)
                sub->listener ();
        };
        if (configured_lease_ended)
            sub->lease_unsubscribe = configured_lease_ended (notify);
        if (shutdown_stop.stop_possible ())
            sub->shutdown_cb.emplace (shutdown_stop, notify);
        if (attempt_stop.stop_possible ())
            sub->attempt_cb.emplace (attempt_stop, notify);
        return [sub] {
            sub->active.store (false, std::memory_order_release);
            if (sub->lease_unsubscribe)
                sub->lease_unsubscribe ();
            sub->shutdown_cb.reset ();
            sub->attempt_cb.reset ();
        };
    };
    target_reservation_ops_t settle_ops;
    settle_ops.read_authority = [store] (const authority_key_t &key) {
        return store->read_authority (key);
    };
    settle_ops.owns_live = owns_live;
    settle_ops.on_owner_lease_ended = on_owner_lease_ended;
    auto committed_ready = std::make_shared<std::optional<authority_snapshot_t>> ();
    const auto observe_ready = [creating, committed_ready] (const authority_read_result_t &read) {
        const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
        if (snapshot && snapshot->allocation.state == placement_allocation_state_t::active
            && creating.same_incarnation (*snapshot))
            *committed_ready = *snapshot;
    };
    // Location runtime §7, §7.1, §10: once the local Instance Spot is prepared, Ready settlement
    // runs without the caller deadline until confirmed, superseded, or owner lease/shutdown ends.
    const auto settled_commit = co_await await_result (settle_target_creation (
      {std::move (settle_ops), authority_key, creating, reserve.attempt->reservation_id,
       std::nullopt,
       [store, key = reserve.key, base_fence = reservation->fence, ready_payload, shutdown_stop,
        committed_ready, observe_ready] (const authority_snapshot_t &refreshed) -> task_t<bool> {
           auto fence = base_fence;
           fence.expected_store_version = refreshed.store_version;
           const auto committed =
             co_await store->commit ({key, fence, ready_payload}, shutdown_stop);
           if (const auto *created = std::get_if<object_committed_t> (&committed)) {
               *committed_ready = created->ready;
               co_return true;
           }
           if (const auto *already = std::get_if<object_already_committed_t> (&committed)) {
               observe_ready (already->ready);
               co_return committed_ready->has_value ();
           }
           if (const auto *conflict = std::get_if<object_commit_conflict_t> (&committed)) {
               observe_ready (conflict->current);
               co_return committed_ready->has_value ();
           }
           co_return false;
       }}));
    if (!settled_commit) {
        const auto discarded = co_await await_result (discard ());
        if (!discarded)
            _options.mesh.runtime_failures->capture ([&] { discarded.value (); });
        settled_commit.value ();
    }
    if (settled_commit.value ().outcome == settle_outcome_t::lease_ended) {
        const auto ended = co_await await_result (end_preparation (*activation_terminal, attempt));
        if (!ended)
            _options.mesh.runtime_failures->capture ([&] { ended.value (); });
        const auto cleaned =
          co_await await_result (attempt.clean_up (reserve.key, reservation->fence));
        if (!cleaned)
            _options.mesh.runtime_failures->capture ([&] { cleaned.value (); });
        if (instance_materializer->cleanup_reservation) {
            const auto tracked =
              co_await await_result (instance_materializer->cleanup_reservation (own_reservation));
            if (!tracked)
                _options.mesh.runtime_failures->capture ([&] { tracked.value (); });
        }
        throw detail::make_framework_origin_exception (
          shutdown_stop.stop_requested () ? framework_error_kind_t::shutting_down
                                          : framework_error_kind_t::unavailable,
          "Instance Spot Ready settlement stopped because owner lease or shutdown ended");
    }
    std::optional<authority_snapshot_t> ready;
    if (settled_commit.value ().outcome == settle_outcome_t::applied) {
        ready = *committed_ready;
    } else if (settled_commit.value ().outcome == settle_outcome_t::reservation_ended
               && settled_commit.value ().authority) {
        observe_ready (*settled_commit.value ().authority);
        ready = *committed_ready;
    }
    if (!ready) {
        const auto discarded = co_await await_result (discard ());
        if (!discarded)
            _options.mesh.runtime_failures->capture ([&] { discarded.value (); });
        reply_terminal (
          {protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT,
           static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING),
           std::nullopt});
        co_return;
    }
    const auto &ready_snapshot = *ready;
    if (confirm)
        co_await confirm (ready_snapshot);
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
                 std::decay_t<decltype (ready_snapshot)> ready_snapshot)
            {
                co_await activation_terminal->finish (false);
                (void) co_await release_authority_async (store, authority_key,
                                                         ready_snapshot.store_version, {});
            }
        };
        const auto release_failed_activation = [&] () -> task_t<void> {
            return release_failed_activation_t::run (activation_terminal, store, authority_key,
                                                     ready_snapshot);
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
    reply_terminal (std::move (result));
    co_return;
}

} // namespace zlink::framework::runtime::host
