/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/mesh_node_host_actor_creation_internal.hpp"
#include "service-wire-v1.pb.h"

#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/spots/activation_admission.hpp"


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

task_t<void>
run_actor_create_target (std::shared_ptr<detail::mesh_node_runtime_t> node,
                         std::shared_ptr<location_repository_t> store,
                         std::shared_ptr<detail::mesh_node_builder_state_t> registration,
                         object_creation_t attempt,
                         protocol::actor_create_header_t request,
                         host::actor_create_operation_target_completion_t completion)
{
    const auto status = node->status ();
    if (!store || request.reservation.target_node_routing_id != status.routing_id ().to_bytes ()
        || request.reservation.target_node_generation != status.lifecycle_generation ()) {
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_CONFLICT,
                                          code::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE));
        co_return;
    }
    const creation_operation_identity_t operation{
      node_rid_t::from_string (
        zlink::routing_id_t::from (request.source_node_routing_id).to_string ()),
      request.source_node_generation,
      {request.operation.high, request.operation.low}};
    if (const auto retained = co_await store->read_creation_terminal_for_new_work (operation)) {
        if (auto replay =
              decode_actor_creation_terminal_reply (retained->terminal_envelope, request)) {
            completion (std::move (*replay));
            co_return;
        }
    }
    mesh_node_descriptor_t target;
    target.mesh_name = node->mesh_name ();
    target.rid = status.routing_id ();
    target.lifecycle_generation = status.lifecycle_generation ();
    target.owner_id = request.reservation.target_owner_id;
    target.lease_generation =
      static_cast<std::int64_t> (request.reservation.target_owner_lease_generation);
    const object_reservation_fence_t fence{
      request.reservation.reservation_id,
      request.reservation.expected_store_version,
      request.reservation.object_generation,
      request.reservation.authority_owner_generation,
      {target.mesh_name,
       node_rid_t::from_string (status.routing_id ().to_string ()),
       target.lifecycle_generation,
       {target.owner_id, target.lease_generation}},
      {.actor_slots = request.reservation.pending_capacity_delta}};
    const object_creation_key_t key{placement_object_kind_t::actor, request.actor_id};
    const auto deadline = messaging::request_deadline_utc_from_unix_ms (request.deadline_unix_ms);

    std::optional<actor_ref_t> actor;
    std::shared_ptr<void> admission;
    bool owns_creation = false;
    std::shared_ptr<task_completion_source_t<detail::actor_join_reply_t>> joining;
    const auto finish = [&] (host::actor_create_operation_result_t result, bool ready = false) {
        ready = ready && !attempt.discarded ();
        admission.reset ();
        if (actor && !ready) {
            auto discard = [node, actor = *actor, owns_creation] (const auto &) {
                node->settle_application_actor_creation (actor, false);
                if (owns_creation)
                    node->complete_local_actor_creation (std::string (actor.actor_id ().value ()),
                                                         actor.object_generation ());
            };
            if (joining) {
                auto terminal_join = joining->task ();
                detail::observe_task_completion (terminal_join, std::move (discard));
            } else
                discard (false);
        } else if (!actor && owns_creation)
            node->complete_local_actor_creation (request.actor_id, fence.object_generation);
        completion (std::move (result));
        if (actor && ready) {
            node->settle_application_actor_creation (*actor, true);
            if (owns_creation)
                node->complete_local_actor_creation (request.actor_id, fence.object_generation);
        }
    };
    const messaging::request_failure_mapper_t failure_mapper;
    const auto abort = [&] (auto failure) {
        return [] (location_repository_t &store, const object_creation_t &attempt,
                   const object_creation_key_t &key, const object_reservation_fence_t &fence,
                   const auto &finish, std::uint64_t correlation,
                   messaging::request_wire_failure_t wire_failure)
                 -> task_t<void> {
            if (attempt.discarded ()) {
                co_await attempt.clean_up (key, fence);
                // The general Unavailable reply lets the source create the Actor on another host
                // (Actor model §6.3), but the factory may have run here.
                finish (actor_create_failure (correlation,
                                              terminal::REQUEST_TERMINAL_RESULT_CONFLICT,
                                              code::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE));
                co_return;
            }
            const auto aborted = co_await await_result (store.abort ({key, fence}));
            finish (actor_abort_allows_refusal (aborted ? &aborted.value () : nullptr)
                      ? actor_create_failure (correlation, wire_failure)
                      : actor_create_failure (correlation,
                                              terminal::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                              code::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED));
        }(*store, attempt, key, fence, finish, request.correlation,
                 failure_mapper.target_failure_reply (failure).value ());
    };
    const auto reservation =
      co_await await_result (read_actor_creation_reservation (*store, request));
    if (!reservation) {
        co_await abort (reservation.exception ());
        co_return;
    }
    const auto &pending = reservation.value ();
    if (!pending) {
        completion (actor_create_failure (request.correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_CONFLICT,
                                          code::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE));
        co_return;
    }
    const auto fail_creation = [&] {
        return [] (location_repository_t &store, const object_creation_t &attempt,
                   const object_creation_key_t &key, const object_reservation_fence_t &fence,
                   const creation_operation_identity_t &operation,
                   std::chrono::system_clock::time_point deadline, std::uint64_t correlation,
                   const auto &abort, const auto &finish) -> task_t<void> {
            const auto interrupted = creation_interruption (attempt, deadline);
            if (interrupted) {
                co_await abort (*interrupted);
                co_return;
            }
            const creation_terminal_publication_t publication{
              operation, creation_failed_envelope (key.kind), deadline};
            const auto published = co_await await_result (
              store.complete_creation ({key, fence, object_creation_failed_t{publication}}));
            if (const auto interrupted =
                  creation_interruption (attempt, deadline, published.exception ());
                !published && interrupted) {
                co_await abort (*interrupted);
                co_return;
            }
            finish (actor_create_failure (correlation,
                                          terminal::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                          code::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED));
        }(*store, attempt, key, fence, operation, deadline, request.correlation, abort, finish);
    };

    if (const auto interrupted = creation_interruption (attempt, deadline)) {
        co_await abort (*interrupted);
        co_return;
    }
    auto accepting = co_await await_result (detail::spot_node_runtime_t (registration->spot_state)
                                              .entry_accepts_actor (request.stable_type));
    if (const auto interrupted =
          creation_interruption (attempt, deadline, accepting.exception ())) {
        co_await abort (*interrupted);
        co_return;
    }
    if (!accepting) {
        co_await abort (accepting.exception ());
        co_return;
    }
    if (!accepting.value ()) {
        co_await abort (framework_error_kind_t::unavailable);
        co_return;
    }
    auto reading = co_await await_result (store->read_creation_request (*pending));
    if (const auto interrupted = creation_interruption (attempt, deadline, reading.exception ())) {
        co_await abort (*interrupted);
        co_return;
    }
    if (!reading) {
        co_await abort (reading.exception ());
        co_return;
    }
    const auto &stored = reading.value ();
    const auto creation_intent = stored ? decode_creation_intent (*stored) : std::nullopt;
    if (!creation_intent) {
        co_await fail_creation ();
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
    if (const auto interrupted = creation_interruption (attempt, deadline, admission_failure)) {
        co_await abort (*interrupted);
        co_return;
    }
    if (admission_failure) {
        co_await abort (admission_failure);
        co_return;
    }
    auto creation_admission = co_await node->admit_local_object_creation (
      "actor:" + request.actor_id, fence.object_generation,
      messaging::request_deadline_from_unix_ms (request.deadline_unix_ms));
    if (!creation_admission) {
        co_await abort (creation_admission.exception ());
        co_return;
    }
    owns_creation = creation_admission.value ().owns;
    if (creation_admission.value ().waited) {
        if (const auto interrupted = creation_interruption (attempt, deadline)) {
            co_await abort (*interrupted);
            co_return;
        }
    }
    auto created = co_await await_result (node->create_application_actor_async (
      request.stable_type, request.actor_id, fence.object_generation,
      fence.authority_owner_generation));
    if (created)
        actor.emplace (created.value ());
    if (const auto interrupted = creation_interruption (attempt, deadline, created.exception ())) {
        co_await abort (*interrupted);
        co_return;
    }
    if (!created) {
        co_await abort (created.exception ());
        co_return;
    }

    joining = std::make_shared<task_completion_source_t<detail::actor_join_reply_t>> ();
    host::pending_operation_t join_operation;
    const auto join_deadline = messaging::request_deadline_from_unix_ms (request.deadline_unix_ms);
    const auto submitted = co_await await_result (node->submit_application_actor_entry_spot_join (
      *actor, fence.target.node_rid, zlink::message_t::from (creation_intent->body), join_deadline,
      join_operation,
      [joining] (result_t<detail::actor_join_reply_t> result) {
          joining->complete (std::move (result));
      },
      creation_intent->content_type));
    if (!submitted || !submitted.value ()) {
        joining.reset ();
        const auto error = submitted ? submitted.value ().exception () : submitted.exception ();
        if (const auto interrupted = creation_interruption (attempt, deadline, error))
            co_await abort (*interrupted);
        else
            co_await abort (error);
        co_return;
    }
    const auto joined = co_await observe_until (joining->task (), join_deadline, attempt.stop ());
    if (const auto interrupted = creation_interruption (attempt, deadline, joined.exception ())) {
        co_await abort (*interrupted);
        co_return;
    }
    if (!joined) {
        if (joined.error ()
            && detail::error_origin (*joined.error ()) == detail::error_origin_t::framework)
            co_await abort (joined.exception ());
        else
            co_await fail_creation ();
        co_return;
    }

    const bool accepted = joined.value ().result_code == 0;
    const auto result_kind = accepted ? protocol::actor_create_result_t::created
                                      : protocol::actor_create_result_t::rejected;
    std::optional<protocol::application_payload_t> application_reply;
    if (!joined.value ().reply.is_empty ())
        application_reply.emplace (request.stable_type, "application/octet-stream",
                                   joined.value ().reply.to_bytes ());
    const creation_terminal_publication_t publication{
      operation,
      actor_terminal_envelope (terminal::REQUEST_TERMINAL_RESULT_OK, std::nullopt, result_kind,
                               accepted ? actor : std::nullopt, application_reply),
      deadline};
    object_creation_completion_t creation = object_creation_rejected_t{publication};
    if (accepted)
        creation = object_creation_completed_t{
          target_actor_authority_payload (actor_authority_state_t::ready, request.stable_type,
                                          actor_id_t (request.actor_id), target),
          publication};
    const auto published = co_await await_result (
      complete_actor_creation (node->native_node ().shared_from_this (), store, attempt,
                               {key, fence, std::move (creation)}, request.stable_type));
    if (const auto interrupted = creation_interruption (attempt, deadline, published.exception ());
        !published && interrupted) {
        co_await abort (*interrupted);
        co_return;
    }
    // The Store already holds the result, so the operation keeps it. The object never opens.
    if (attempt.discarded ())
        co_await attempt.clean_up (key, fence);
    if (published) {
        if (const auto *already =
              std::get_if<object_creation_already_completed_result_t> (&published.value ())) {
            if (auto replay = decode_actor_creation_terminal_reply (
                  already->terminal.terminal_envelope, request)) {
                const bool ready =
                  already->ready
                  && replay->reply.result == protocol::actor_create_result_t::created;
                finish (std::move (*replay), ready);
                co_return;
            }
        }
    }
    if (!published
        || !std::holds_alternative<object_creation_completed_result_t> (published.value ())) {
        finish (actor_create_failure (request.correlation,
                                      terminal::REQUEST_TERMINAL_RESULT_CONFLICT,
                                      code::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE));
        co_return;
    }
    host::actor_create_operation_result_t result;
    result.reply.header = {request.correlation, terminal::REQUEST_TERMINAL_RESULT_OK, 0u};
    result.reply.result = accepted ? protocol::actor_create_result_t::created
                                   : protocol::actor_create_result_t::rejected;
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
  object_creation_t attempt,
  const protocol::actor_create_header_t &request,
  host::actor_create_operation_target_completion_t completion)
{
    // One reply per operation: a failure after the coroutine answered (for example while it
    // settles the Actor) must not answer a second time.
    auto answered = std::make_shared<std::atomic<bool>> (false);
    host::actor_create_operation_target_completion_t once =
      [answered,
       completion = std::move (completion)] (host::actor_create_operation_result_t result) {
          if (!answered->exchange (true))
              completion (std::move (result));
      };
    auto target =
      run_actor_create_target (std::move (node), std::move (store), std::move (registration),
                               std::move (attempt), request, once);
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
