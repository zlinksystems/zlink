/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_runtime_internal.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <chrono>
#include <utility>

namespace wire_pb = ::zlink::framework::service::v1;

namespace zlink::framework::detail
{
task_t<void> mesh_node_runtime_t::await_actor_relocation_publication (
  const actor_ref_t &actor, std::chrono::steady_clock::time_point deadline)
{
    if (_node && _user_spot_store)
        co_await detail::await_actor_relocation_publication (*_user_spot_store, *_node, actor,
                                                             deadline);
    if (std::chrono::steady_clock::now () >= deadline)
        throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                     "Actor Join deadline expired");
}

task_t<actor_join_reply_t> mesh_node_runtime_t::fail_actor_join_start (
  actor_ref_t actor, std::chrono::steady_clock::time_point deadline, std::exception_ptr error)
{
    const auto failure =
      std::chrono::steady_clock::now () >= deadline
        ? result_t<actor_join_reply_t>::failure (framework_error_kind_t::deadline_exceeded,
                                                 "Actor Join deadline expired")
        : detail::result_access_t::failure<actor_join_reply_t> (std::move (error));
    spot_node_runtime_t spots (_state->spot_state);
    const auto reserved = spots.reserved_actor_transfer_id (actor);
    if (!reserved)
        co_return failure;
    const auto [high, low] = spots.actor_join_operation_id (*reserved);
    const auto delivered = co_await deliver_actor_join (actor, high, low, failure, std::nullopt);
    if (!delivered)
        co_return detail::propagate_failure<actor_join_reply_t> (
          delivered, "Actor Join completion callback failed");
    co_return failure;
}

task_t<actor_join_reply_t> mesh_node_runtime_t::join_application_actor_to_entry_spot (
  actor_ref_t actor,
  mesh_node_descriptor_t target,
  zlink::message_t request,
  std::string content_type,
  std::chrono::steady_clock::time_point deadline,
  bool completion_requested,
  std::optional<zlink::routing_id_t> bound_session_node_rid,
  std::optional<zlink::routing_id_t> bound_session_rid)
{
    spot_node_runtime_t spots (_state->spot_state);
    const bool pre_admitted = spots.reserved_actor_transfer_id (actor).has_value ();
    if (!pre_admitted) {
        if (const auto rejected = co_await _state->spot_state->lane.run_task (
              [&] { return _state->spot_state->host_relocation_admission_rejection (); })) {
            co_return result_t<actor_join_reply_t>::failure (
              *rejected, *rejected == framework_error_kind_t::shutting_down
                           ? "spot node is draining and rejects new actor joins"
                           : "spot node is relocating and rejects new actor joins");
        }
    }
    const auto source = spots.actor_spot (actor);
    const auto remaining = runtime::messaging::remaining_request_timeout (deadline);
    if (remaining <= std::chrono::milliseconds::zero ())
        co_return co_await fail_actor_join_start (actor, deadline, {});
    if (target.rid != _node->status ().routing_id ()) {
        if (!target.entry_spot_id || target.lifecycle_generation == 0
            || target.lease_generation <= 0)
            co_return co_await fail_actor_join_start (
              actor, deadline,
              std::make_exception_ptr (framework_exception_t (
                framework_error_kind_t::unavailable, "Entry Spot descriptor is unavailable")));
        runtime::spot_address_t address{.mesh_name = target.mesh_name,
                                        .node_rid = target.rid,
                                        .spot_id = *target.entry_spot_id,
                                        .spot_generation = target.lifecycle_generation,
                                        .store_version =
                                          std::to_string (target.descriptor_revision),
                                        .object_generation = target.lifecycle_generation,
                                        .authority_owner_generation = target.lifecycle_generation,
                                        .owner = {target.owner_id, target.lease_generation},
                                        .node_generation = target.lifecycle_generation};
        auto state = std::make_shared<remote_actor_join_state_t> (remote_actor_join_state_t{
          actor, std::move (address), request, remaining, std::move (bound_session_node_rid),
          std::move (bound_session_rid), std::move (content_type)});
        state->deadline = deadline;
        state->deadline_unix_ms = runtime::messaging::request_deadline_unix_ms (deadline);
        state->source_spot = source;
        state->target_entry = true;
        state->completion_requested = completion_requested;
        state->admission_already_reserved = pre_admitted;
        co_return co_await join_remote_application_actor_to_spot (
          std::move (state),
          observed_spot_authority_t{target.lifecycle_generation, target.lifecycle_generation,
                                    static_cast<std::uint64_t> (target.lease_generation)});
    }
    auto joined = std::make_shared<task_completion_source_t<result_t<actor_join_reply_t>>> ();
    host::pending_operation_t operation;
    std::exception_ptr failure;
    try {
        co_await await_actor_relocation_publication (actor, deadline);
        const auto submitted = co_await submit_application_actor_entry_spot_join (
          actor, node_rid_t::from_string (target.rid.to_string ()), request, deadline, operation,
          [joined] (result_t<actor_join_reply_t> reply) mutable {
              joined->complete (
                result_t<result_t<actor_join_reply_t>>::success (std::move (reply)));
          });
        failure = submitted.exception ();
    }
    catch (...) {
        failure = std::current_exception ();
    }
    if (failure)
        co_return co_await fail_actor_join_start (actor, deadline, std::move (failure));
    auto reply = co_await joined->task ();
    if (completion_requested) {
        // An Entry Spot has no Join admission callback, so it never replies.
        const auto delivered = co_await deliver_actor_join (actor, operation.id.high,
                                                            operation.id.low, reply, std::nullopt);
        if (!delivered)
            co_return detail::propagate_failure<actor_join_reply_t> (
              delivered, "Entry Actor Join completion callback failed");
    }
    if (reply && reply.value ().result_code == 0) {
        const auto opened = co_await spots.open_local_actor_handoff (reply.value ().actor);
        if (!opened)
            co_return detail::propagate_failure<actor_join_reply_t> (
              opened, "Entry Actor handoff prefix could not be opened");
    }
    co_return reply;
}

void mesh_node_runtime_t::settle_application_actor_creation (const actor_ref_t &actor, bool ready)
{
    spot_node_runtime_t spots (_state->spot_state);
    if (!ready) {
        // The discard is asynchronous. Keep a higher generation behind the local
        // cleanup that the discard is about to start.
        spots.begin_local_object_cleanup ("actor:" + std::string (actor.actor_id ().value ()),
                                          actor.object_generation ());
        spots.cancel_local_actor_handoff (actor);
        auto discarded = spots.discard_local_actor_async (
          actor, runtime::serial_execution_queue_t::execution_status_t::stopped,
          framework_error_kind_t::not_found);
        detail::observe_task_completion (
          discarded,
          [state = _state->spot_state, key = "actor:" + std::string (actor.actor_id ().value ()),
           generation = actor.object_generation ()] (const result_t<result_t<bool>> &completion) {
              if (auto failure =
                    completion ? completion.value ().exception () : completion.exception ()) {
                  state->runtime_failures ()->report_diagnostic (std::move (failure));
                  spot_node_runtime_t (state).complete_local_object_cleanup (key, generation);
              }
          });
        return;
    }
    auto opened = spots.open_local_actor_handoff (actor);
    detail::observe_task_completion (opened, [state = _state->spot_state] (
                                               const result_t<result_t<void>> &completion) {
        const auto result =
          completion ? completion.value ()
                     : detail::propagate_failure<void> (completion, "Actor handoff opening failed");
        if (!result)
            state->runtime_failures ()->report (result.exception ());
    });
}

task_t<result_t<local_object_creation_admission_t>>
mesh_node_runtime_t::admit_local_object_creation (std::string actor_id,
                                                  std::uint64_t object_generation,
                                                  std::chrono::steady_clock::time_point deadline)
{
    co_return co_await spot_node_runtime_t (_state->spot_state)
      .admit_local_object_creation (std::move (actor_id), object_generation, deadline);
}

void mesh_node_runtime_t::complete_local_actor_creation (std::string actor_id,
                                                         std::uint64_t object_generation) noexcept
{
    spot_node_runtime_t (_state->spot_state)
      .complete_local_object_creation ("actor:" + std::move (actor_id), object_generation);
}

void mesh_node_runtime_t::begin_local_actor_cleanup (std::string actor_id,
                                                     std::uint64_t object_generation) noexcept
{
    spot_node_runtime_t (_state->spot_state)
      .begin_local_object_cleanup ("actor:" + std::move (actor_id), object_generation);
}

void mesh_node_runtime_t::complete_local_object_cleanup (std::string actor_id,
                                                         std::uint64_t object_generation) noexcept
{
    spot_node_runtime_t (_state->spot_state)
      .complete_local_object_cleanup (std::move (actor_id), object_generation);
}

task_t<result_t<void>> mesh_node_runtime_t::submit_application_actor_entry_spot_join (
  actor_ref_t actor,
  node_rid_t target_node,
  zlink::message_t request,
  std::chrono::steady_clock::time_point deadline,
  host::pending_operation_t &operation,
  actor_join_completion_t completion,
  std::string content_type)
{
    if (!completion)
        co_return result_t<void>::failure (framework_error_kind_t::internal_failure,
                                           "Actor entry Spot join completion is required");
    std::optional<runtime::stateful::object_ref_t> current;
    if (_node)
        current = co_await _node->resolve_actor_async (actor);
    if (!current)
        co_return result_t<void>::failure (framework_error_kind_t::not_found,
                                           "local Actor handle was not found");

    host::actor_handle_t handle (_node, actor, *current);
    auto pending = operation.completion->task ();
    detail::observe_task_completion (
      pending, [actor, state = _state, completion = std::move (completion)] (
                 const result_t<operation_completion_t> &result) mutable {
          if (!result) {
              completion (detail::propagate_failure<actor_join_reply_t> (
                result, "Actor entry Spot join completion failed"));
              return;
          }
          completion (actor_join_reply_from_completion (result.value ().record,
                                                        result.value ().parts, actor, state));
      });
    const std::vector<zlink::message_t> parts{request};
    const auto submitted = co_await handle.join_entry_spot (
      zlink::routing_id_t::from (std::string (target_node.value ())), parts, operation, deadline,
      std::move (content_type));
    if (submitted != zlink::submit_result_t::ok)
        co_return result_t<void>::failure (framework_error_kind_t::internal_failure,
                                           "Actor entry Spot join was not submitted");
    co_return result_t<void>::success ();
}

task_t<runtime::messaging::message_parts_t>
mesh_node_runtime_t::request_actor_join_spot_route (const runtime::spot_address_t &target,
                                                    runtime::messaging::message_parts_t encoded,
                                                    std::chrono::milliseconds timeout)
{
    const auto origin_rid = co_await routing_id_async ();
    const auto origin_spot_id = "__zlink-route-origin-" + origin_rid->to_hex ();
    host::pending_operation_t operation;
    const auto submitted = co_await _node->request_to_spot_from (
      origin_spot_id, target.node_rid, target.spot_id, target.object_generation, encoded.items (),
      operation, zlink::send_flags_t::none, timeout);
    if (submitted != zlink::submit_result_t::ok) {
        co_return result_t<runtime::messaging::message_parts_t>::failure (
          submitted == zlink::submit_result_t::terminated
            ? framework_error_kind_t::shutting_down
            : framework_error_kind_t::internal_failure,
          "Actor transfer route request was not submitted");
    }
    auto completed = co_await await_completion (operation);
    if (completed.record.terminal_result != wire_pb::REQUEST_TERMINAL_RESULT_OK) {
        //  Classify the remote reply terminal + fine failure code rather than
        //  collapsing every non-OK completion to InternalFailure (spec 32 §5).
        const runtime::messaging::request_failure_mapper_t failure_mapper;
        const auto failure = failure_mapper.reply_header_exception (
          completed.record.terminal_result, completed.record.failure_errno,
          "Actor transfer route request");
        co_return result_t<runtime::messaging::message_parts_t>::failure (failure.kind (),
                                                                          failure.what ());
    }
    co_return runtime::messaging::message_parts_t (std::move (completed.parts));
}

task_t<actor_join_reply_t> mesh_node_runtime_t::join_application_actor_to_spot (
  actor_ref_t actor,
  spot_id_t target_spot,
  std::shared_ptr<runtime::spot_address_resolver_t> resolver,
  const zlink::message_t &request,
  std::chrono::steady_clock::time_point deadline,
  std::optional<zlink::routing_id_t> bound_session_node_rid,
  std::optional<zlink::routing_id_t> bound_session_rid,
  std::string application_content_type)
{
    spot_node_runtime_t spot_runtime (_state->spot_state);
    const auto completion_source_spot = spot_runtime.actor_spot (actor);
    if (std::chrono::steady_clock::now () >= deadline)
        co_return co_await fail_actor_join_start (actor, deadline, {});
    std::optional<runtime::spot_address_t> located;
    std::optional<host::pending_operation_t> local;
    std::exception_ptr failure;
    try {
        auto resolved = co_await runtime::observe_until (
          resolver->resolve_spot_address ({}, target_spot), deadline);
        located = std::move (resolved.value ());
        if (!located || located->object_generation == 0
            || located->authority_state == runtime::user_spot_authority_state_t::closing)
            throw spot_context_state_t::target_not_found ("target Spot location was not found");
        const auto &target = *located;
        if (target.owner.lease_generation > 0)
            observe_spot_authority (target.node_rid, target.spot_id, target.object_generation,
                                    target.node_generation, target.authority_owner_generation,
                                    static_cast<std::uint64_t> (target.owner.lease_generation));
        const auto local_routing_id = co_await routing_id_async ();
        if (!local_routing_id || local_routing_id->to_hex () == target.node_rid.to_hex ()) {
            co_await await_actor_relocation_publication (actor, deadline);
            // A previous remote Join can have materialized this Actor on the local host.
            std::optional<runtime::stateful::object_ref_t> current;
            if (_node)
                current = co_await _node->resolve_actor_async (actor);
            if (!current) {
                throw framework_exception_t (framework_error_kind_t::not_found,
                                             "current local Actor was not found");
            }
            host::actor_handle_t handle (_node, actor, *current);
            auto &operation = local.emplace ();
            const std::vector<zlink::message_t> parts{request};
            const auto submitted =
              co_await handle.join_spot (target.node_rid, spot_id_t (target.spot_id),
                                         target.object_generation, parts, operation, deadline);
            if (submitted != zlink::submit_result_t::ok) {
                throw framework_exception_t (submitted == zlink::submit_result_t::terminated
                                               ? framework_error_kind_t::shutting_down
                                               : framework_error_kind_t::internal_failure,
                                             "Actor Spot join was not submitted");
            }
        }
    }
    catch (...) {
        failure = std::current_exception ();
    }
    if (failure)
        co_return co_await fail_actor_join_start (actor, deadline, std::move (failure));
    if (local) {
        auto &operation = *local;
        auto completed = co_await await_completion (operation);
        auto joined =
          actor_join_reply_from_completion (completed.record, completed.parts, actor, _state);
        runtime::invalidate_stale_spot_route (*resolver, target_spot, joined.error ());
        const auto delivered = co_await deliver_actor_join (
          actor, operation.id.high, operation.id.low, joined,
          completed.parts.empty () ? std::nullopt : std::make_optional (completed.parts.front ()));
        if (!delivered)
            co_return detail::propagate_failure<actor_join_reply_t> (
              delivered, "local Actor Join completion callback failed");
        if (joined && joined.value ().result_code == 0) {
            const auto opened =
              co_await spot_runtime.open_local_actor_handoff (joined.value ().actor);
            if (!opened)
                co_return detail::propagate_failure<actor_join_reply_t> (
                  opened, "local Actor Join backlog prefix could not be opened");
        }
        co_return joined;
    }
    const auto &target = *located;
    const auto timeout = runtime::messaging::remaining_request_timeout (deadline);
    if (timeout <= std::chrono::milliseconds::zero ())
        co_return co_await fail_actor_join_start (actor, deadline, {});
    auto state = std::make_shared<remote_actor_join_state_t> (remote_actor_join_state_t{
      std::move (actor), target, request, timeout, std::move (bound_session_node_rid),
      std::move (bound_session_rid), std::move (application_content_type)});
    state->deadline = deadline;
    state->deadline_unix_ms = runtime::messaging::request_deadline_unix_ms (deadline);
    state->source_spot = completion_source_spot;
    state->route_resolver = std::move (resolver);
    state->admission_already_reserved =
      spot_runtime.reserved_actor_transfer_id (state->actor).has_value ();
    // actorJoin(28) fence-gate: wire only when this node has explicitly
    // observed the target Spot's authority fence AND the target peer is
    // admitted at exactly that observed lifecycle generation. A non-empty
    // application request also needs its real content type; otherwise the
    // unchanged JSON path remains the safe fallback.
    if (const auto observed =
          observed_spot_authority (target.node_rid, target.spot_id, target.object_generation);
        observed && observed->target_node_generation == target.node_generation
        && observed->authority_owner_generation == target.authority_owner_generation
        && observed->owner_lease_generation
             == static_cast<std::uint64_t> (target.owner.lease_generation)
        // The content type, not byte count, owns payload presence. The raw-byte
        // check only keeps an untyped non-empty request on the JSON fallback.
        && (!state->application_content_type.empty () || request.is_empty ())
        && has_admitted_peer (target.node_rid, observed->target_node_generation)) {
        co_return co_await join_remote_application_actor_to_spot (std::move (state), observed);
    }
    co_return co_await join_remote_application_actor_to_spot (std::move (state), std::nullopt);
}

task_t<result_t<void>>
mesh_node_runtime_t::deliver_actor_join (actor_ref_t actor,
                                         std::uint64_t operation_high,
                                         std::uint64_t operation_low,
                                         const result_t<actor_join_reply_t> &r,
                                         std::optional<zlink::message_t> reply)
{
    spot_node_runtime_t spot (_state->spot_state);
    if (!r)
        co_return co_await spot.deliver_actor_join_completion (
          actor, actor_join_failed_t{operation_high, operation_low,
                                     r.error () ? r.error ()->kind ()
                                                : framework_error_kind_t::internal_failure});
    const auto application_reply =
      reply ? std::make_optional (message_t::from_raw (std::move (*reply), _serializers))
            : std::nullopt;
    if (r.value ().result_code == 0)
        co_return co_await spot.deliver_actor_join_completion (
          actor, actor_join_accepted_t{operation_high, operation_low, r.value ().actor,
                                       application_reply});
    co_return co_await spot.deliver_actor_join_completion (
      actor, actor_join_rejected_t{operation_high, operation_low, application_reply});
}
} // namespace zlink::framework::detail
