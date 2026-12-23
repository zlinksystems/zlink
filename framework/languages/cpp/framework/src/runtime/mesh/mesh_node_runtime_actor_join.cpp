/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_runtime_internal.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/spot_route_packets.hpp"

#include <chrono>
#include <utility>

namespace wire_pb = ::zlink::framework::service::v1;

namespace zlink::framework::detail
{
namespace
{
// A Join that ended before it was registered still needs a non-zero completion ID.
std::pair<std::uint64_t, std::uint64_t> join_completion_id (spot_node_runtime_t &spots,
                                                            const actor_ref_t &actor,
                                                            const host::pending_operation_t &joined)
{
    if (joined.id != host::call_id_t{})
        return {joined.id.high, joined.id.low};
    const auto reserved = spots.reserved_actor_transfer_id (actor);
    return spots.actor_join_operation_id (reserved ? *reserved : spots.next_actor_transfer_id ());
}
} // namespace

task_t<std::chrono::milliseconds> mesh_node_runtime_t::await_actor_relocation_publication (
  const actor_ref_t &actor, std::chrono::steady_clock::time_point deadline)
{
    if (_node && _user_spot_store) {
        const auto read = co_await runtime::observe_until (
          _user_spot_store->read_authority (
            runtime::actor_authority_key (actor.actor_id ().value ())),
          deadline);
        const auto *current = std::get_if<authority_snapshot_t> (&read.value ());
        if (current && current->object_generation == actor.object_generation ()
            && current->allocation.target.node_rid.value () == actor.node_rid ().value ())
            co_await _node->await_relocation_publication (*current, deadline);
    }
    const auto remaining = deadline - std::chrono::steady_clock::now ();
    if (remaining <= std::chrono::steady_clock::duration::zero ())
        throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                     "Actor Join deadline expired");
    co_return std::chrono::ceil<std::chrono::milliseconds> (remaining);
}

task_t<actor_join_reply_t>
mesh_node_runtime_t::join_local_entry_spot (actor_ref_t actor,
                                            result_t<mesh_node_descriptor_t> target,
                                            zlink::message_t request,
                                            std::chrono::steady_clock::time_point deadline,
                                            host::pending_operation_t &operation)
{
    if (!target)
        co_return detail::propagate_failure<actor_join_reply_t> (
          target, "Entry Spot target selection failed");
    const auto timeout = co_await await_actor_relocation_publication (actor, deadline);
    auto joined = std::make_shared<task_completion_source_t<result_t<actor_join_reply_t>>> ();
    const auto submitted = co_await submit_application_actor_entry_spot_join (
      actor, node_rid_t::from_string (target.value ().rid.to_string ()), std::move (request),
      timeout, operation, [joined] (result_t<actor_join_reply_t> reply) mutable {
          joined->complete (result_t<result_t<actor_join_reply_t>>::success (std::move (reply)));
      });
    if (!submitted)
        co_return detail::propagate_failure<actor_join_reply_t> (submitted,
                                                                 "Actor entry Spot join failed");
    co_return co_await joined->task ();
}

task_t<actor_join_reply_t>
mesh_node_runtime_t::join_local_spot (actor_ref_t actor,
                                      runtime::spot_address_t target,
                                      std::vector<zlink::message_t> parts,
                                      std::chrono::steady_clock::time_point deadline,
                                      host::pending_operation_t &operation)
{
    const auto timeout = co_await await_actor_relocation_publication (actor, deadline);
    /* A canonical remote Join materializes the Actor in the target public
     * host. Rebind a handle to its current object so a later same-node
     * User-Spot Join uses the ordinary local membership lane. */
    std::optional<runtime::stateful::object_ref_t> current;
    if (_node)
        current = co_await _node->resolve_actor_async (actor);
    if (!current) {
        co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                         "current local Actor was not found");
    }
    host::actor_handle_t handle (_node, actor, *current);
    const auto submitted =
      co_await handle.join_spot (target.node_rid, spot_id_t (target.spot_id),
                                 target.object_generation, parts, operation, timeout);
    if (submitted != zlink::submit_result_t::ok) {
        co_return result_t<actor_join_reply_t>::failure (framework_error_kind_t::internal_failure,
                                                         "Actor Spot join was not submitted");
    }
    auto completed = co_await await_completion (operation);
    co_return actor_join_reply_from_completion (completed.record, completed.parts, actor, _state);
}

task_t<actor_join_reply_t> mesh_node_runtime_t::join_application_actor_to_entry_spot (
  actor_ref_t actor,
  result_t<mesh_node_descriptor_t> target,
  zlink::message_t request,
  std::chrono::milliseconds timeout,
  bool completion_requested,
  std::optional<zlink::routing_id_t> bound_session_node_rid,
  std::optional<zlink::routing_id_t> bound_session_rid)
{
    spot_node_runtime_t spots (_state->spot_state);
    const auto source = spots.actor_spot (actor);
    if (target && target.value ().rid != _node->status ().routing_id ()) {
        const auto &remote = target.value ();
        if (!remote.entry_spot_id || remote.lifecycle_generation == 0
            || remote.lease_generation <= 0)
            co_return result_t<actor_join_reply_t>::failure (
              framework_error_kind_t::unavailable, "Entry Spot descriptor is unavailable");
        runtime::spot_address_t address{.mesh_name = remote.mesh_name,
                                        .node_rid = remote.rid,
                                        .spot_id = *remote.entry_spot_id,
                                        .spot_generation = remote.lifecycle_generation,
                                        .store_version =
                                          std::to_string (remote.descriptor_revision),
                                        .object_generation = remote.lifecycle_generation,
                                        .authority_owner_generation = remote.lifecycle_generation,
                                        .owner = {remote.owner_id, remote.lease_generation},
                                        .node_generation = remote.lifecycle_generation};
        auto state = std::make_shared<remote_actor_join_state_t> (remote_actor_join_state_t{
          actor, std::move (address), request, timeout, std::move (bound_session_node_rid),
          std::move (bound_session_rid), "ZLinkFrameworkActorJoinRequest", "application/json"});
        state->source_spot = source;
        state->target_entry = true;
        state->completion_requested = completion_requested;
        co_return co_await join_remote_application_actor_to_spot (
          std::move (state),
          observed_spot_authority_t{remote.lifecycle_generation, remote.lifecycle_generation,
                                    static_cast<std::uint64_t> (remote.lease_generation)});
    }
    host::pending_operation_t operation;
    const auto reply = co_await runtime::await_result (
      join_local_entry_spot (actor, std::move (target), std::move (request),
                             std::chrono::steady_clock::now () + timeout, operation));
    if (completion_requested) {
        const auto operation_id = join_completion_id (spots, actor, operation);
        const auto delivered =
          co_await deliver_actor_join (actor, operation_id.first, operation_id.second, reply);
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
        spots.cancel_local_actor_handoff (actor);
        auto discarded = spots.discard_local_actor_async (
          actor, runtime::serial_execution_queue_t::execution_status_t::stopped,
          framework_error_kind_t::not_found);
        detail::observe_task_completion (
          discarded, [state = _state->spot_state] (const result_t<result_t<bool>> &completion) {
              if (auto failure =
                    completion ? completion.value ().exception () : completion.exception ())
                  state->runtime_failures ()->report_diagnostic (std::move (failure));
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

task_t<result_t<void>>
mesh_node_runtime_t::submit_application_actor_entry_spot_join (actor_ref_t actor,
                                                               node_rid_t target_node,
                                                               zlink::message_t request,
                                                               std::chrono::milliseconds timeout,
                                                               host::pending_operation_t &operation,
                                                               actor_join_completion_t completion)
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
      zlink::routing_id_t::from (std::string (target_node.value ())), parts, operation, timeout);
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
          framework_error_kind_t::internal_failure,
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
  std::chrono::milliseconds timeout,
  std::optional<zlink::routing_id_t> bound_session_node_rid,
  std::optional<zlink::routing_id_t> bound_session_rid,
  std::string application_packet_name,
  std::string application_content_type)
{
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    spot_node_runtime_t spot_runtime (_state->spot_state);
    const auto completion_source_spot = spot_runtime.actor_spot (actor);
    // An already expired Join ends here: it is neither registered nor sent.
    const auto resolve_target = [&] () -> task_t<std::optional<runtime::spot_address_t>> {
        if (std::chrono::steady_clock::now () >= deadline)
            co_return result_t<std::optional<runtime::spot_address_t>>::failure (
              framework_error_kind_t::deadline_exceeded, "Actor Join deadline expired");
        co_return co_await resolver->resolve_spot_address ({}, target_spot);
    };
    const auto resolved = co_await runtime::await_result (resolve_target ());
    const auto located = resolved ? resolved.value () : std::optional<runtime::spot_address_t>{};
    if (!located || located->object_generation == 0
        || located->authority_state == runtime::user_spot_authority_state_t::closing) {
        const auto operation = join_completion_id (spot_runtime, actor, {});
        const auto failure =
          resolved
            ? detail::result_access_t::failure<actor_join_reply_t> (
                spot_context_state_t::target_not_found ("target Spot location was not found"))
            : detail::propagate_failure<actor_join_reply_t> (resolved,
                                                             "Actor Join target resolution failed");
        const auto delivered =
          co_await deliver_actor_join (actor, operation.first, operation.second, failure);
        if (!delivered)
            co_return detail::propagate_failure<actor_join_reply_t> (
              delivered, "Actor Join resolution failure callback failed");
        co_return failure;
    }
    const auto &target = *located;
    if (target.owner.lease_generation > 0)
        observe_spot_authority (target.node_rid, target.spot_id, target.object_generation,
                                target.node_generation, target.authority_owner_generation,
                                static_cast<std::uint64_t> (target.owner.lease_generation));
    const auto local_routing_id = co_await routing_id_async ();
    const bool remote =
      local_routing_id && local_routing_id->to_hex () != target.node_rid.to_hex ();
    if (remote == false) {
        host::pending_operation_t operation;
        std::vector<zlink::message_t> parts{request};
        const auto joined = co_await runtime::await_result (
          join_local_spot (actor, target, std::move (parts), deadline, operation));
        runtime::invalidate_stale_spot_route (*resolver, target_spot, joined.error ());
        const auto operation_id = join_completion_id (spot_runtime, actor, operation);
        const auto delivered =
          co_await deliver_actor_join (actor, operation_id.first, operation_id.second, joined);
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
    auto state = std::make_shared<remote_actor_join_state_t> (remote_actor_join_state_t{
      std::move (actor), target, request, timeout, std::move (bound_session_node_rid),
      std::move (bound_session_rid), std::move (application_packet_name),
      std::move (application_content_type)});
    state->deadline = deadline;
    state->deadline_unix_ms = runtime::messaging::request_deadline_unix_ms (deadline);
    state->source_spot = completion_source_spot;
    state->route_resolver = std::move (resolver);
    // actorJoin(28) fence-gate: wire only when this node has explicitly
    // observed the target Spot's authority fence AND the target peer is
    // admitted at exactly that observed lifecycle generation. A non-empty
    // application request also needs its real packet name and content type;
    // otherwise the unchanged JSON path remains the safe fallback.
    if (const auto observed =
          observed_spot_authority (target.node_rid, target.spot_id, target.object_generation);
        observed && observed->target_node_generation == target.node_generation
        && observed->authority_owner_generation == target.authority_owner_generation
        && observed->owner_lease_generation
             == static_cast<std::uint64_t> (target.owner.lease_generation)
        // Typed metadata, not byte count, owns payload presence. The raw-byte
        // check only keeps an untyped non-empty request on the JSON fallback.
        && !state->has_incomplete_typed_application_payload ()
        && (state->has_typed_application_payload () || request.is_empty ())
        && has_admitted_peer (target.node_rid, observed->target_node_generation)) {
        co_return co_await join_remote_application_actor_to_spot (std::move (state), observed);
    }
    co_return co_await join_remote_application_actor_to_spot (std::move (state), std::nullopt);
}

task_t<result_t<void>>
mesh_node_runtime_t::deliver_actor_join (actor_ref_t actor,
                                         std::uint64_t operation_high,
                                         std::uint64_t operation_low,
                                         const result_t<actor_join_reply_t> &r)
{
    spot_node_runtime_t spot (_state->spot_state);
    if (!r)
        co_return co_await spot.deliver_actor_join_completion (
          actor, actor_join_failed_t{operation_high, operation_low,
                                     r.error () ? r.error ()->kind ()
                                                : framework_error_kind_t::internal_failure});
    const auto reply =
      r.value ().reply.is_empty ()
        ? std::optional<message_t>{}
        : std::make_optional (message_t::from_raw (r.value ().reply, _serializers));
    if (r.value ().result_code == 0)
        co_return co_await spot.deliver_actor_join_completion (
          actor, actor_join_accepted_t{operation_high, operation_low, r.value ().actor, reply});
    co_return co_await spot.deliver_actor_join_completion (
      actor, actor_join_rejected_t{operation_high, operation_low, reply});
}
} // namespace zlink::framework::detail
