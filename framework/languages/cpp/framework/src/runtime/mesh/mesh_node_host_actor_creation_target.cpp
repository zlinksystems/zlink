/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/mesh_node_host_actor_creation_internal.hpp"
#include "service-wire-v1.pb.h"

#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/target_reservation.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/activation_admission.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <utility>

namespace zlink::framework::runtime
{

namespace mesh_node_host_service_detail
{
bool actor_abort_allows_refusal (const object_abort_result_t *outcome)
{
    if (!outcome)
        return false;
    const auto *conflict = std::get_if<object_abort_conflict_t> (outcome);
    return !(conflict && std::holds_alternative<authority_snapshot_t> (conflict->current))
           && !std::holds_alternative<authority_generation_exhausted_t> (*outcome);
}

namespace
{
using terminal = service::v1::RequestTerminalResult;
using code = service::v1::FrameworkErrorCode;

host::actor_create_operation_result_t
actor_create_failure (std::uint64_t correlation,
                      terminal result_code,
                      code failure_code = code::FRAMEWORK_ERROR_CODE_UNSPECIFIED)
{
    host::actor_create_operation_result_t result;
    result.reply.header = {correlation, static_cast<std::uint32_t> (result_code),
                           static_cast<std::uint32_t> (failure_code)};
    return result;
}

host::actor_create_operation_result_t
actor_create_failure (std::uint64_t correlation, const messaging::request_wire_failure_t &failure)
{
    host::actor_create_operation_result_t result;
    result.reply.header = {correlation, failure.terminal_result, failure.failure_code};
    return result;
}

host::actor_create_operation_result_t actor_create_suppressed ()
{
    host::actor_create_operation_result_t result;
    result.suppress_reply = true;
    return result;
}

task_t<void>
run_actor_create_target (std::shared_ptr<detail::mesh_node_runtime_t> node,
                         std::shared_ptr<location_repository_t> store,
                         std::shared_ptr<detail::mesh_node_builder_state_t> registration,
                         protocol::actor_create_header_t request,
                         std::vector<std::uint8_t> creation_payload,
                         std::shared_ptr<unconfirmed_reservation_tracker_t> tracker,
                         std::function<std::optional<location_owner_token_t> ()> current_owner,
                         std::function<bool ()> owns_live,
                         on_owner_lease_ended_fn on_owner_lease_ended,
                         cleanup_discarded_reservation_fn cleanup_reservation,
                         host::actor_create_operation_target_completion_t completion)
{
    const auto status = node->status ();
    const auto live_check = [&] { return !owns_live || owns_live (); };
    // Pre-reserve validation: no reservation exists in Store, so routeNotConnected is valid (§7).
    if (!store || request.target_node_routing_id != status.routing_id ().to_bytes ()
        || request.target_node_generation != status.lifecycle_generation () || !live_check ()) {
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                          code::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED));
        co_return;
    }
    if (request.payload_descriptor.packet_name != protocol::kCreationRequestPacketName
        || creation_payload.size () > protocol::kMaxCreationRequestPayloadBytes) {
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR,
                                          code::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR));
        co_return;
    }
    const auto deadline_sys =
      messaging::request_deadline_utc_from_unix_ms (request.deadline_unix_ms);
    const auto deadline_steady =
      messaging::request_deadline_from_unix_ms (request.deadline_unix_ms);
    if (const auto interrupted = creation_interruption (deadline_sys)) {
        completion (actor_create_failure (
          request.correlation,
          messaging::request_failure_mapper_t{}.target_failure_reply (*interrupted).value ()));
        co_return;
    }
    const creation_operation_identity_t operation{
      node_rid_t::from_string (
        zlink::routing_id_t::from (request.source_node_routing_id).to_string ()),
      request.source_node_generation,
      {request.operation.high, request.operation.low}};
    if (const auto retained = co_await store->read_creation_terminal (operation)) {
        if (auto replay =
              decode_actor_creation_terminal_reply (retained->terminal_envelope, request)) {
            completion (std::move (*replay));
            co_return;
        }
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                          code::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED));
        co_return;
    }

    // §7: Verify Entry Spot accepts this stable type BEFORE reserving.
    const auto accepting =
      co_await await_result (detail::spot_node_runtime_t (registration->spot_state)
                               .entry_accepts_actor (request.stable_type));
    if (const auto interrupted = creation_interruption (deadline_sys, accepting.exception ())) {
        completion (actor_create_failure (
          request.correlation,
          messaging::request_failure_mapper_t{}.target_failure_reply (*interrupted).value ()));
        co_return;
    }
    if (!accepting || !accepting.value ()) {
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                          code::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED));
        co_return;
    }

    const auto owner_observation =
      current_owner ? current_owner () : std::optional<location_owner_token_t>{};
    if (!owner_observation) {
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                          code::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED));
        co_return;
    }
    mesh_node_descriptor_t target;
    target.mesh_name = node->mesh_name ();
    target.rid = status.routing_id ();
    target.lifecycle_generation = status.lifecycle_generation ();
    target.entry_spot_id = node->native_node ().entry_spot ().spot_id ();
    target.owner_id = owner_observation->owner_id;
    target.lease_generation = owner_observation->lease_generation;
    const object_creation_key_t key{placement_object_kind_t::actor, request.actor_id};
    object_reserve_request_t reserve_request{
      .key = key,
      .intent = {.stable_type = request.stable_type},
      .target = {target.mesh_name,
                 node_rid_t::from_string (status.routing_id ().to_string ()),
                 target.lifecycle_generation,
                 {target.owner_id, target.lease_generation}},
      .creating_payload =
        target_actor_authority_payload (actor_authority_state_t::creating, request.stable_type,
                                        actor_id_t (request.actor_id), target),
      .capacity_bundle = {.actor_slots = 1},
      .operation_deadline = deadline_sys};

    const auto reserved_owner = *owner_observation;
    const auto reserved_owns_live = [owns_live, current_owner, reserved_owner] () -> bool {
        if (owns_live && !owns_live ())
            return false;
        if (!current_owner)
            return true;
        const auto current = current_owner ();
        return current && current->owner_id == reserved_owner.owner_id
               && current->lease_generation == reserved_owner.lease_generation;
    };
    const auto ops = make_target_reservation_ops (
      store, reserved_owns_live, std::move (on_owner_lease_ended), std::move (cleanup_reservation));
    const auto reserved_outcome = co_await await_result (reserve_target_creation (
      {ops, std::move (tracker), std::move (reserve_request), operation, deadline_steady, {}}));
    if (!reserved_outcome) {
        try {
            std::rethrow_exception (reserved_outcome.exception ());
        }
        catch (const target_outcome_unconfirmed_exception_t &) {
            completion (actor_create_suppressed ());
            co_return;
        }
        catch (...) {
            const auto wire_failure = messaging::request_failure_mapper_t{}
                                        .target_failure_reply (reserved_outcome.exception ())
                                        .value ();
            completion (actor_create_failure (request.correlation, wire_failure));
            co_return;
        }
    }

    const auto &reserve_result = reserved_outcome.value ().result;
    auto tracked = reserved_outcome.value ().tracked;
    if (const auto *completed = std::get_if<target_reserve_already_completed_t> (&reserve_result)) {
        if (auto replay = decode_actor_creation_terminal_reply (
              completed->terminal.terminal_envelope, request)) {
            completion (std::move (*replay));
            co_return;
        }
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                          code::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED));
        co_return;
    }
    if (std::holds_alternative<object_placement_capacity_exhausted_t> (reserve_result)) {
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                          code::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED));
        co_return;
    }
    if (const auto *conflict = std::get_if<object_reserve_conflict_t> (&reserve_result)) {
        if (std::holds_alternative<authority_missing_t> (conflict->current)) {
            completion (actor_create_failure (request.correlation,
                                              terminal::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                              code::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED));
            co_return;
        }
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_CONFLICT,
                                          code::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE));
        co_return;
    }
    if (std::holds_alternative<object_already_exists_t> (reserve_result)) {
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_CONFLICT,
                                          code::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE));
        co_return;
    }
    if (std::holds_alternative<object_type_mismatch_t> (reserve_result)) {
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_CONFLICT,
                                          code::FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH));
        co_return;
    }
    const auto *winner = std::get_if<object_reserved_t> (&reserve_result);
    if (!winner) {
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                          code::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED));
        co_return;
    }
    const auto fence = winner->fence;
    const auto creating_snapshot = winner->creating;

    std::optional<actor_ref_t> actor;
    std::shared_ptr<void> admission;
    const auto finish = [&] (host::actor_create_operation_result_t result, bool ready = false) {
        admission.reset ();
        if (actor && !ready)
            node->settle_application_actor_creation (*actor, false);
        completion (std::move (result));
        if (actor && ready)
            node->settle_application_actor_creation (*actor, true);
    };
    const messaging::request_failure_mapper_t failure_mapper;
    // Pre-callback errors & cancellation abort only — never write a Failed terminal (Pitfall #3).
    const auto abort_only = [&] (auto failure) {
        return
          [] (target_reservation_ops_t ops, unconfirmed_reservation_tracker_t::handle_t tracked,
              const object_creation_key_t &key, const object_reservation_fence_t &fence,
              const auto &finish, std::uint64_t correlation,
              messaging::request_wire_failure_t wire_failure)
            -> task_t<void> {
              const bool confirmed =
                co_await abort_reservation_without_terminal (ops, tracked, key, fence);
              if (!confirmed && ops.owns_live && !ops.owns_live ()) {
                  finish (actor_create_suppressed ());
                  co_return;
              }
              finish (confirmed ? actor_create_failure (correlation, wire_failure)
                                : actor_create_failure (
                                    correlation, terminal::REQUEST_TERMINAL_RESULT_CONFLICT,
                                    code::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE));
          }(ops, tracked, key, fence, finish, request.correlation,
            failure_mapper.target_failure_reply (failure).value ());
    };

    const auto settle_failure = [&] () -> task_t<void> {
        return [] (target_reservation_ops_t ops, std::shared_ptr<location_repository_t> store,
                   object_creation_key_t key, authority_snapshot_t creating_snapshot,
                   object_reservation_fence_t fence, creation_operation_identity_t operation,
                   std::chrono::system_clock::time_point deadline_sys,
                   unconfirmed_reservation_tracker_t::handle_t tracked, const auto &finish,
                   std::uint64_t correlation) -> task_t<void> {
            const creation_terminal_publication_t publication{
              operation, creation_failed_envelope (key.kind), deadline_sys};
            const auto settled = co_await settle_target_creation (
              {ops, actor_authority_key (key.global_id), creating_snapshot, fence.reservation_id,
               operation,
               [store, key, fence,
                publication] (const authority_snapshot_t &refreshed) -> task_t<bool> {
                   auto current_fence = fence;
                   current_fence.expected_store_version = refreshed.store_version;
                   const auto published = co_await store->complete_creation (
                     {key, current_fence, object_creation_failed_t{publication}});
                   co_return std::holds_alternative<object_creation_completed_result_t> (published)
                     || std::holds_alternative<object_creation_already_completed_result_t> (
                       published);
               }});
            if (settled.outcome == settle_outcome_t::lease_ended) {
                finish (actor_create_suppressed ());
                co_return;
            }
            tracked.mark_creation_finished ();
            finish (actor_create_failure (correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                          code::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED));
        }(ops, store, key, creating_snapshot, fence, operation, deadline_sys, tracked, finish,
                                              request.correlation);
    };

    if (const auto interrupted = creation_interruption (deadline_sys)) {
        co_await abort_only (*interrupted);
        co_return;
    }

    std::exception_ptr admission_failure;
    try {
        admission = node->activation_admission ().enter_scoped (
          detail::activation_admission_t::actor_key (request.actor_id));
    }
    catch (const framework_exception_t &) {
        admission_failure = std::current_exception ();
    }
    if (const auto interrupted = creation_interruption (deadline_sys, admission_failure)) {
        co_await abort_only (*interrupted);
        co_return;
    }
    if (admission_failure) {
        co_await abort_only (admission_failure);
        co_return;
    }

    auto created = co_await await_result (node->create_application_actor_async (
      request.stable_type, request.actor_id, fence.object_generation,
      fence.authority_owner_generation));
    if (created)
        actor.emplace (created.value ());
    if (const auto interrupted = creation_interruption (deadline_sys, created.exception ())) {
        co_await abort_only (*interrupted);
        co_return;
    }
    if (!created) {
        co_await abort_only (created.exception ());
        co_return;
    }

    auto joining = std::make_shared<task_completion_source_t<detail::actor_join_reply_t>> ();
    host::pending_operation_t join_operation;
    const auto timeout = std::max (std::chrono::milliseconds::zero (),
                                   std::chrono::ceil<std::chrono::milliseconds> (
                                     deadline_sys - std::chrono::system_clock::now ()));
    const auto submitted = co_await await_result (node->submit_application_actor_entry_spot_join (
      *actor, fence.target.node_rid, zlink::message_t::from (creation_payload), timeout,
      join_operation,
      [joining] (result_t<detail::actor_join_reply_t> result) {
          joining->complete (std::move (result));
      },
      request.payload_descriptor.content_type));
    if (!submitted || !submitted.value ()) {
        const auto error = submitted ? submitted.value ().exception () : submitted.exception ();
        if (const auto interrupted = creation_interruption (deadline_sys, error))
            co_await abort_only (*interrupted);
        else
            co_await abort_only (error);
        co_return;
    }

    const auto joined = co_await observe_until (joining->task (), deadline_steady);
    if (const auto interrupted = creation_interruption (deadline_sys, joined.exception ())) {
        co_await abort_only (*interrupted);
        co_return;
    }
    if (!joined) {
        if (joined.error ()
            && detail::error_origin (*joined.error ()) == detail::error_origin_t::framework)
            co_await abort_only (joined.exception ());
        else
            co_await settle_failure ();
        co_return;
    }

    const bool accepted = joined.value ().result_code == 0;
    const auto result_kind = accepted ? protocol::actor_create_result_t::created
                                      : protocol::actor_create_result_t::rejected;
    std::optional<protocol::application_payload_t> application_reply;
    prepared_creation_terminal_t prepared_terminal;
    try {
        if (!joined.value ().reply.is_empty ())
            application_reply.emplace (request.stable_type, "application/octet-stream",
                                       joined.value ().reply.to_bytes ());
        // 01-location-runtime §7: check reply encoding AND serialized terminal result <=
        // 1,048,576 bytes before submitting. Either failure (approval OR rejection) is treated
        // like a callback exception: delete Creating, return capacity, record typed Failed once,
        // discard object, and finish with InternalFailure.
        prepared_terminal =
          prepare_creation_terminal_envelope (key.kind, terminal::REQUEST_TERMINAL_RESULT_OK,
                                              std::nullopt, result_kind, actor, application_reply);
    }
    catch (...) {
        prepared_terminal = {creation_failed_envelope (key.kind), false, true};
    }
    if (prepared_terminal.failed ()) {
        co_await settle_failure ();
        co_return;
    }
    const creation_terminal_publication_t publication{
      operation, std::move (prepared_terminal.envelope), deadline_sys};
    const auto settled = co_await settle_target_creation (
      {ops, actor_authority_key (request.actor_id), creating_snapshot, fence.reservation_id,
       operation,
       [native = node->native_node ().shared_from_this (), store, key, fence, accepted,
        stable_type = request.stable_type, actor_id = request.actor_id, target,
        publication] (const authority_snapshot_t &refreshed) -> task_t<bool> {
           auto current_fence = fence;
           current_fence.expected_store_version = refreshed.store_version;
           object_creation_completion_t creation = object_creation_rejected_t{publication};
           if (accepted)
               creation = object_creation_completed_t{
                 target_actor_authority_payload (actor_authority_state_t::ready, stable_type,
                                                 actor_id_t (actor_id), target),
                 publication};
           const auto published = co_await complete_actor_creation (
             native, store, {key, current_fence, std::move (creation)}, stable_type);
           co_return std::holds_alternative<object_creation_completed_result_t> (published)
             || std::holds_alternative<object_creation_already_completed_result_t> (published);
       }});

    // Pitfalls #5, #6, #7: owner lease ended before confirmation -> send NO wire reply!
    if (settled.outcome == settle_outcome_t::lease_ended) {
        finish (actor_create_suppressed ());
        co_return;
    }
    if (settled.outcome == settle_outcome_t::terminal_found && settled.terminal) {
        tracked.mark_creation_finished ();
        if (auto replay =
              decode_actor_creation_terminal_reply (settled.terminal->terminal_envelope, request)) {
            const bool is_own_created_ready =
              accepted && replay->reply.result == protocol::actor_create_result_t::created
              && replay->reply.actor_id == request.actor_id
              && replay->reply.object_generation == fence.object_generation
              && matches_own_ready_authority (settled.authority, key.kind, fence);
            if (is_own_created_ready) {
                auto confirm = co_await node->native_node ().prepare_store_ready (
                  {stateful::object_kind_t::actor, key.global_id, fence.object_generation,
                   fence.authority_owner_generation, fence.target.mesh_name,
                   std::string (fence.target.node_rid.value ())});
                if (confirm)
                    co_await confirm (std::get<authority_snapshot_t> (*settled.authority));
            }
            finish (std::move (*replay), is_own_created_ready);
            co_return;
        }
        finish (actor_create_failure (request.correlation,
                                      terminal::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                      code::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED));
        co_return;
    }
    if (settled.outcome != settle_outcome_t::applied) {
        tracked.finish_processing ();
        finish (actor_create_failure (request.correlation,
                                      terminal::REQUEST_TERMINAL_RESULT_CONFLICT,
                                      code::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE));
        co_return;
    }

    // Confirmed Ready or Rejected: never schedule renewal cleanup (Pitfall #4).
    tracked.mark_creation_finished ();
    host::actor_create_operation_result_t result;
    result.reply.header = {request.correlation, terminal::REQUEST_TERMINAL_RESULT_OK, 0u};
    result.reply.result = result_kind;
    result.reply.node_routing_id =
      zlink::routing_id_t::from (std::string (actor->node_rid ().value ())).to_bytes ();
    result.reply.actor_id = std::string (actor->actor_id ().value ());
    result.reply.object_generation = actor->object_generation ();
    result.application_reply = std::move (application_reply);
    finish (std::move (result), accepted);
}
} // namespace

void execute_actor_create_operation_target (
  std::shared_ptr<detail::mesh_node_runtime_t> node,
  std::shared_ptr<location_repository_t> store,
  std::shared_ptr<detail::mesh_node_builder_state_t> registration,
  const protocol::actor_create_header_t &request,
  std::vector<std::uint8_t> creation_payload,
  std::shared_ptr<unconfirmed_reservation_tracker_t> tracker,
  std::function<std::optional<location_owner_token_t> ()> current_owner,
  std::function<bool ()> owns_live,
  on_owner_lease_ended_fn on_owner_lease_ended,
  cleanup_discarded_reservation_fn cleanup_reservation,
  host::actor_create_operation_target_completion_t completion)
{
    auto answered = std::make_shared<std::atomic<bool>> (false);
    host::actor_create_operation_target_completion_t once =
      [answered,
       completion = std::move (completion)] (host::actor_create_operation_result_t result) {
          if (!answered->exchange (true))
              completion (std::move (result));
      };
    auto target = run_actor_create_target (
      std::move (node), std::move (store), std::move (registration), request,
      std::move (creation_payload), std::move (tracker), std::move (current_owner),
      std::move (owns_live), std::move (on_owner_lease_ended), std::move (cleanup_reservation),
      once);
    detail::observe_task_completion (
      target, [once, correlation = request.correlation] (const result_t<void> &result) {
          if (!result)
              once (actor_create_failure (correlation, messaging::request_failure_mapper_t{}
                                                         .target_failure_reply (result.exception ())
                                                         .value ()));
      });
}
} // namespace mesh_node_host_service_detail
} // namespace zlink::framework::runtime
