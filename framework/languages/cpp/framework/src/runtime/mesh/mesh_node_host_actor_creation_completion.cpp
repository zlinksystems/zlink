/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/mesh_node_host_actor_creation_internal.hpp"
#include "service-wire-v1.pb.h"

#include "runtime/execution/task_result.hpp"
#include "runtime/dispatch/owned_task.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"

#include <chrono>
#include <functional>
#include <utility>

namespace zlink::framework::runtime
{

using mesh_node_host_service_detail::actor_result_from_terminal;
using mesh_node_host_service_detail::actor_terminal_envelope;
using mesh_node_host_service_detail::complete_actor_creation;
using mesh_node_host_service_detail::creation_failed_envelope;
using mesh_node_host_service_detail::target_actor_authority_payload;

namespace
{

/* The reservation's immutable creation intent is an Application payload
 * envelope (packet name + content type + serialized body), not the bare
 * serialized request.  .NET, Java and Node all write and read it that way, and
 * Node fences the packet name on read, so a bare body is refused by every
 * decoding target (#549). */
constexpr std::string_view framework_creation_packet_name = "ZLinkFrameworkCreationRequest";

} // namespace

namespace mesh_node_host_service_detail
{
std::optional<decoded_creation_intent_t>
decode_creation_intent (const std::vector<std::byte> &stored)
{
    try {
        std::vector<std::uint8_t> bytes;
        bytes.reserve (stored.size ());
        for (const auto value : stored)
            bytes.push_back (std::to_integer<std::uint8_t> (value));
        const auto application = protocol::decode_application_payload (bytes);
        if (application.packet_name () != framework_creation_packet_name)
            return std::nullopt;
        const auto body = application.payload_bytes ();
        std::vector<std::byte> result;
        result.reserve (body.size ());
        for (const auto value : body)
            result.push_back (static_cast<std::byte> (value));
        const auto content_type = application.content_type ();
        return decoded_creation_intent_t{
          content_type.empty () ? std::string (messaging::envelope_codec_t::default_content_type)
                                : std::string (content_type),
          std::move (result)};
    }
    catch (...) {
        return std::nullopt;
    }
}

std::vector<std::byte> encode_creation_intent (const std::string &content_type,
                                               std::vector<std::uint8_t> body)
{
    const auto encoded = protocol::encode_application_payload (protocol::application_payload_t{
      std::string (framework_creation_packet_name),
      content_type.empty () ? std::string (messaging::envelope_codec_t::default_content_type)
                            : content_type,
      std::move (body)});
    std::vector<std::byte> result;
    result.reserve (encoded.size ());
    for (const auto value : encoded)
        result.push_back (static_cast<std::byte> (value));
    return result;
}

task_t<std::optional<pending_object_creation_t>>
read_actor_creation_reservation (location_repository_t &store,
                                 const protocol::actor_create_header_t &request)
{
    const auto read = co_await store.read_authority (actor_authority_key (request.actor_id));
    const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
    if (!snapshot || snapshot->allocation.object_kind != placement_object_kind_t::actor
        || snapshot->allocation.state != placement_allocation_state_t::reserved
        || snapshot->store_version != request.reservation.expected_store_version
        || snapshot->allocation.stable_type != request.stable_type
        || snapshot->object_generation != request.reservation.object_generation
        || snapshot->authority_owner_generation != request.reservation.authority_owner_generation
        || snapshot->allocation.target.node_lifecycle_generation
             != request.reservation.target_node_generation
        || snapshot->allocation.target.owner.owner_id != request.reservation.target_owner_id
        || snapshot->allocation.target.owner.lease_generation
             != request.reservation.target_owner_lease_generation
        || snapshot->allocation.capacity_bundle.actor_slots
             != request.reservation.pending_capacity_delta
        || snapshot->allocation.capacity_bundle.spot_slots != 0 || !snapshot->pending_creation
        || snapshot->pending_creation->reservation_id != request.reservation.reservation_id)
        co_return std::nullopt;
    const auto target_rid = zlink::routing_id_t::from (request.reservation.target_node_routing_id);
    if (snapshot->allocation.target.node_rid.value () != target_rid.to_string ())
        co_return std::nullopt;
    co_return snapshot->pending_creation;
}

std::optional<framework_error_kind_t>
creation_interruption (std::chrono::system_clock::time_point deadline, std::exception_ptr failure)
{
    if (std::chrono::system_clock::now () >= deadline)
        return framework_error_kind_t::deadline_exceeded;
    if (!failure)
        return std::nullopt;
    try {
        std::rethrow_exception (failure);
    }
    catch (const framework_exception_t &error) {
        if (error.kind () == framework_error_kind_t::deadline_exceeded)
            return framework_error_kind_t::deadline_exceeded;
        if (error.kind () == framework_error_kind_t::shutting_down)
            return framework_error_kind_t::shutting_down;
    }
    catch (const std::exception &error) {
        if (detail::is_cancellation_exception (error))
            return framework_error_kind_t::shutting_down;
    }
    catch (...) {
        // An application exception of another type is handled by creation completion.
    }
    return std::nullopt;
}

std::optional<framework_error_kind_t>
creation_interruption (const object_creation_t &attempt,
                       std::chrono::system_clock::time_point deadline,
                       std::exception_ptr failure)
{
    if (attempt.discarded ())
        return framework_error_kind_t::unavailable;
    return creation_interruption (deadline, std::move (failure));
}

/* The Location Store reservation record keeps the Application's creation
 * intent (requestContentReference/requestSha256/requestEncodedSize) and the
 * Framework's Actor authority payload in two separate slots.  Both the
 * Creating reservation and the Ready completion write the same canonical
 * authority body for the chosen placement target; only the state differs.
 * The target decodes this slot before it materializes the Actor, so the
 * Application request must never be written here (#549). */
task_t<object_complete_creation_result_t>
complete_actor_creation (std::shared_ptr<host::public_host_runtime_t> node,
                         std::shared_ptr<location_repository_t> store,
                         object_creation_t attempt,
                         object_complete_creation_request_t request,
                         std::string stable_type)
{
    const auto fence = request.fence;
    const auto key = request.key;
    std::function<task_t<void> (std::optional<authority_snapshot_t>)> confirm;
    if (node && std::holds_alternative<object_creation_completed_t> (request.completion))
        confirm = co_await node->prepare_store_ready (
          {stateful::object_kind_t::actor, key.global_id, fence.object_generation,
           fence.authority_owner_generation, fence.target.mesh_name,
           std::string (fence.target.node_rid.value ())});
    if (attempt.discarded ())
        throw detail::make_framework_origin_exception (framework_error_kind_t::unavailable,
                                                       "Actor creation was discarded");
    auto result = co_await store->complete_creation (std::move (request));
    bool ready = false;
    if (const auto *completed = std::get_if<object_creation_completed_result_t> (&result))
        ready = completed->ready.has_value ();
    else if (const auto *already =
               std::get_if<object_creation_already_completed_result_t> (&result)) {
        const auto terminal =
          actor_result_from_terminal (already->terminal, fence.target.node_rid,
                                      fence.target.mesh_name, stable_type,
                                      [] (zlink::message_t) { return message_t{}; });
        const auto *created = std::get_if<actor_create_created_t> (&terminal);
        ready = created && created->actor.object_generation () == fence.object_generation
                && already->ready.has_value ();
    }
    if (ready && confirm)
        co_await confirm (std::get_if<object_creation_completed_result_t> (&result)
                            ? std::get<object_creation_completed_result_t> (result).ready
                            : std::get<object_creation_already_completed_result_t> (result).ready);
    co_return result;
}

std::vector<std::byte> target_actor_authority_payload (actor_authority_state_t state,
                                                       const std::string &stable_type,
                                                       const actor_id_t &actor_id,
                                                       const mesh_node_descriptor_t &target)
{
    return encode_actor_authority_payload (actor_authority_payload_t{
      .state = state,
      .stable_type = stable_type,
      .actor_id = std::string (actor_id.value ()),
      .current_spot_id = target.entry_spot_id.value_or (target.rid.to_string ()),
      .current_spot_generation = target.lifecycle_generation,
      .current_spot_kind = actor_authority_spot_kind_t::entry,
      .owner_id = target.owner_id,
      .owner_lease_generation = static_cast<std::uint64_t> (target.lease_generation),
      .mesh_name = target.mesh_name,
      .node_rid = actor_authority_node_rid (target.rid),
      .node_generation = target.lifecycle_generation});
}
} // namespace mesh_node_host_service_detail

task_t<std::optional<actor_create_result_t>>
mesh_node_host_service_t::complete_remote_actor_creation (
  std::shared_ptr<detail::mesh_node_runtime_t> source,
  mesh_node_descriptor_t target,
  std::chrono::steady_clock::time_point deadline,
  std::chrono::system_clock::time_point operation_deadline,
  actor_id_t actor_id,
  std::string stable_type,
  object_creation_key_t reserve_key,
  object_reservation_fence_t fence,
  creation_operation_identity_t operation)
{
    const auto source_status = source->native_node ().status ();
    protocol::actor_create_header_t command;
    command.operation = {operation.operation_id.high, operation.operation_id.low};
    command.source_node_routing_id = source_status.routing_id ().to_bytes ();
    command.source_node_generation = source_status.lifecycle_generation ();
    command.actor_id = std::string (actor_id.value ());
    command.stable_type = stable_type;
    command.reservation = {fence.reservation_id,
                           fence.expected_store_version,
                           fence.object_generation,
                           fence.authority_owner_generation,
                           target.rid.to_bytes (),
                           target.lifecycle_generation,
                           fence.target.owner.owner_id,
                           static_cast<std::uint64_t> (fence.target.owner.lease_generation),
                           static_cast<std::uint32_t> (fence.capacity_bundle.actor_slots)};
    command.deadline_unix_ms = static_cast<std::uint64_t> (
      std::chrono::duration_cast<std::chrono::milliseconds> (operation_deadline.time_since_epoch ())
        .count ());
    using remote_result_t = result_t<std::optional<actor_create_result_t>>;
    const auto now = std::chrono::steady_clock::now ();
    if (now >= deadline) {
        auto store = _location_store;
        auto aborted = store->abort ({reserve_key, fence});
        auto failures = _runtime_failures;
        detail::observe_task_terminal (
          aborted,
          [store = std::move (store), reserve_key = std::move (reserve_key),
           fence = std::move (fence), failures = std::move (failures)] (const auto &result) {
              failures->capture ([&] { result.value (); });
              (void) store;
              (void) reserve_key;
              (void) fence;
          });
        co_return remote_result_t::failure (framework_error_kind_t::deadline_exceeded,
                                            "Actor creation timed out");
    }
    const auto remaining = deadline - now;
    struct remote_actor_create_completion_t
    {
        foundation::operation_terminal_t terminal =
          foundation::operation_terminal_t::transport_failed;
        protocol::actor_create_reply_t reply;
        std::optional<protocol::application_payload_t> application_reply;
    };
    auto remote = std::make_shared<task_completion_source_t<remote_actor_create_completion_t>> ();
    std::optional<result_t<actor_create_result_t>> incomplete_result;
    try {
        const auto accepted = co_await source->native_node ().create_actor_remote (
          target.rid, std::move (command), std::chrono::ceil<std::chrono::milliseconds> (remaining),
          [remote] (foundation::operation_terminal_t terminal, protocol::actor_create_reply_t reply,
                    std::optional<protocol::application_payload_t> application_reply) mutable {
              remote->complete (result_t<remote_actor_create_completion_t>::success (
                {terminal, std::move (reply), std::move (application_reply)}));
          });
        if (!accepted) {
            (void) co_await await_result (_location_store->abort ({reserve_key, fence}));
            incomplete_result = result_t<actor_create_result_t>::failure (
              framework_error_kind_t::rejected, "Actor creation operation was not admitted");
        } else {
            const auto completed_remote = co_await remote->task ();
            //  Spec 32-framework-error-model:87-120 — classify the remote creation
            //  outcome instead of collapsing every failure to InternalFailure.
            if (completed_remote.terminal != foundation::operation_terminal_t::completed) {
                //  Non-completed local operation terminals classify exactly like
                //  the sibling User Spot lifecycle path (timed_out ->
                //  DeadlineExceeded, transport_failed -> Unavailable, cancelled ->
                //  InvalidOperation, shutdown -> ShuttingDown).
                incomplete_result = result_t<actor_create_result_t>::failure (
                  user_spot_terminal::map_user_spot_operation_failure (completed_remote.terminal,
                                                                       {}, true),
                  "Remote Actor creation transport did not complete");
            } else if (completed_remote.reply.header.terminal_result
                         != protocol::pb::REQUEST_TERMINAL_RESULT_OK
                       && completed_remote.reply.header.failure_code
                            == static_cast<std::uint32_t> (
                              protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED)) {
                //  Actor model §6.3: the target has no Entry Spot accepting the type; it ended
                //  the creation before the factory and cancelled the reservation.
                co_return remote_result_t::success (std::nullopt);
            } else if (completed_remote.reply.header.terminal_result
                       != protocol::pb::REQUEST_TERMINAL_RESULT_OK) {
                //  A carried wire terminal + fine failure code classifies via the
                //  shared ownership-aware remote-reply mapper (spec 32:83-118,
                //  99-108) — e.g. Busy+None -> Unavailable and workerTimedOut ->
                //  DeadlineExceeded.
                incomplete_result = result_t<actor_create_result_t>::failure (
                  messaging::request_failure_mapper_t{}
                    .reply_header_exception (completed_remote.reply.header.terminal_result,
                                             completed_remote.reply.header.failure_code,
                                             "Remote Actor creation")
                    .kind (),
                  "Remote Actor creation target rejected the operation");
            } else if (completed_remote.reply.result == protocol::actor_create_result_t::rejected) {
                std::optional<message_t> rejected_reply;
                if (completed_remote.application_reply)
                    rejected_reply = message_t::from_raw (
                      protocol::encode_service_payload_frame (*completed_remote.application_reply),
                      _serializers);
                co_return remote_result_t::success (
                  actor_create_rejected_t{std::move (rejected_reply)});
            } else if (completed_remote.reply.result == protocol::actor_create_result_t::existing) {
                if (completed_remote.reply.actor_id == actor_id.value ()
                    && completed_remote.reply.node_routing_id == target.rid.to_bytes ()) {
                    co_return remote_result_t::success (
                      actor_create_existing_t{::zlink::framework::detail::actor_ref_access_t::make (
                        node_rid_t::from_string (target.rid.to_string ()), stable_type,
                        completed_remote.reply.actor_id,
                        completed_remote.reply.object_generation, target.mesh_name)});
                }
                incomplete_result = result_t<actor_create_result_t>::failure (
                  framework_error_kind_t::protocol_error,
                  "Remote Actor creation returned a malformed existing reply");
            } else if (completed_remote.reply.result != protocol::actor_create_result_t::created
                       || completed_remote.reply.actor_id != actor_id.value ()
                       || completed_remote.reply.node_routing_id != target.rid.to_bytes ()
                       || completed_remote.reply.object_generation != fence.object_generation) {
                //  Spec 32:91-92 — a reply that cannot be processed (unknown
                //  result discriminator or fields disagreeing with the request)
                //  is a ProtocolError, not InternalFailure.
                incomplete_result = result_t<actor_create_result_t>::failure (
                  framework_error_kind_t::protocol_error,
                  "Remote Actor creation returned a malformed reply");
            } else {
                const auto created = ::zlink::framework::detail::actor_ref_access_t::make (
                  node_rid_t::from_string (target.rid.to_string ()), stable_type,
                  completed_remote.reply.actor_id, completed_remote.reply.object_generation,
                  target.mesh_name);
                std::optional<message_t> reply;
                if (completed_remote.application_reply)
                    reply = message_t::from_raw (
                      protocol::encode_service_payload_frame (*completed_remote.application_reply),
                      _serializers);
                co_return remote_result_t::success (
                  actor_create_created_t{created, std::move (reply)});
            }
        }
    }
    catch (const framework_exception_t &) {
        incomplete_result =
          detail::result_access_t::failure<actor_create_result_t> (std::current_exception ());
    }
    catch (const std::exception &error) {
        incomplete_result = result_t<actor_create_result_t>::failure (
          framework_error_kind_t::internal_failure, error.what ());
    }
    if (const auto terminal = co_await _location_store->read_creation_terminal (operation))
        co_return remote_result_t::success (actor_result_from_terminal (
          *terminal, node_rid_t::from_string (target.rid.to_string ()), target.mesh_name,
          stable_type, [this] (zlink::message_t raw) {
              return message_t::from_raw (std::move (raw), _serializers);
          }));
    if (!incomplete_result)
        co_return remote_result_t::failure (
          framework_error_kind_t::internal_failure,
          "Remote Actor creation did not produce a completed result");
    co_return detail::propagate_failure<std::optional<actor_create_result_t>> (
      *incomplete_result, "Remote Actor creation failed");
}

/* The local Actor's entry Spot join completes through its operation
 * completion; the creation terminal is published from there, not from a
 * caller that waits for the join. */
task_t<actor_create_result_t> mesh_node_host_service_t::complete_local_actor_creation (
  task_t<zlink::framework::detail::actor_join_reply_t> joining,
  mesh_node_descriptor_t target,
  actor_ref_t created,
  actor_id_t actor_id,
  std::string stable_type,
  object_creation_key_t reserve_key,
  object_reservation_fence_t fence,
  creation_operation_identity_t operation,
  std::chrono::system_clock::time_point operation_deadline,
  object_creation_t attempt)
{
    const auto deadline =
      std::chrono::steady_clock::now () + (operation_deadline - std::chrono::system_clock::now ());
    const auto joined = co_await observe_until (std::move (joining), deadline, attempt.stop ());
    if (const auto interrupted = mesh_node_host_service_detail::creation_interruption (
          attempt, operation_deadline, joined.exception ())) {
        co_await attempt.release (_location_store, reserve_key, fence);
        co_return result_t<actor_create_result_t>::failure (*interrupted,
                                                            "Actor creation was interrupted");
    }
    if (!joined) {
        if (joined.error ()
            && detail::error_origin (*joined.error ()) == detail::error_origin_t::framework) {
            co_await attempt.release (_location_store, reserve_key, fence);
            co_return detail::propagate_failure<actor_create_result_t> (
              joined, "Actor creation could not reach Entry Spot completion");
        }
        const auto failed_envelope = creation_failed_envelope (placement_object_kind_t::actor);
        const creation_terminal_publication_t failed_publication{operation, failed_envelope,
                                                                 operation_deadline};
        const auto published = co_await await_result (_location_store->complete_creation (
          {reserve_key, fence, object_creation_failed_t{failed_publication}}));
        if (const auto interrupted = mesh_node_host_service_detail::creation_interruption (
              attempt, operation_deadline, published.exception ());
            !published && interrupted) {
            co_await attempt.release (_location_store, reserve_key, fence);
            co_return detail::propagate_failure<actor_create_result_t> (
              published, "Actor failure publication was interrupted");
        }
        co_return detail::propagate_failure<actor_create_result_t> (
          joined, "Actor creation callback failed");
    }
    const bool accepted = joined.value ().result_code == 0;
    std::optional<message_t> reply;
    if (!joined.value ().reply.is_empty ())
        reply = message_t::from_raw (joined.value ().reply, _serializers);
    std::optional<protocol::application_payload_t> terminal_reply;
    if (!joined.value ().reply.is_empty ())
        terminal_reply = protocol::application_payload_t{stable_type, "application/octet-stream",
                                                         joined.value ().reply.to_bytes ()};
    const auto envelope = actor_terminal_envelope (
      service::v1::REQUEST_TERMINAL_RESULT_OK, std::nullopt,
      accepted ? protocol::actor_create_result_t::created
               : protocol::actor_create_result_t::rejected,
      accepted ? std::make_optional (created) : std::nullopt, terminal_reply);
    const creation_terminal_publication_t publication{operation, envelope, operation_deadline};
    object_creation_completion_t completion;
    if (accepted)
        completion = object_creation_completed_t{
          target_actor_authority_payload (actor_authority_state_t::ready, stable_type, actor_id,
                                          target),
          publication};
    else
        completion = object_creation_rejected_t{publication};
    std::shared_ptr<host::public_host_runtime_t> owner;
    if (const auto local = find_mesh_node (target.mesh_name);
        local && target.rid == local->native_node ().status ().routing_id ())
        owner = local->native_node ().shared_from_this ();
    const auto completed = co_await await_result (
      complete_actor_creation (std::move (owner), _location_store, attempt,
                               {reserve_key, fence, std::move (completion)}, stable_type));
    if (!completed) {
        const auto interrupted = mesh_node_host_service_detail::creation_interruption (
          attempt, operation_deadline, completed.exception ());
        if (interrupted)
            co_await attempt.release (_location_store, reserve_key, fence);
        if (interrupted == framework_error_kind_t::unavailable)
            co_return result_t<actor_create_result_t>::failure (*interrupted,
                                                                "Actor creation was discarded");
        co_return detail::propagate_failure<actor_create_result_t> (
          completed, "Actor creation completion failed");
    }
    // The Store already holds the result, so the operation keeps it. The object never opens.
    if (attempt.discarded ())
        co_await attempt.clean_up (reserve_key, fence);
    if (const auto *done = std::get_if<object_creation_completed_result_t> (&completed.value ())) {
        if (accepted
            && (!done->ready
                || done->ready->allocation.state != placement_allocation_state_t::active))
            co_return (result_t<actor_create_result_t>::failure (
              framework_error_kind_t::unavailable, "Actor creation did not reach active state"));
    } else if (const auto *already =
                 std::get_if<object_creation_already_completed_result_t> (&completed.value ())) {
        co_return (result_t<actor_create_result_t>::success (actor_result_from_terminal (
          already->terminal, node_rid_t::from_string (target.rid.to_string ()), target.mesh_name,
          stable_type, [this] (zlink::message_t raw) {
              return message_t::from_raw (std::move (raw), _serializers);
          })));
    } else {
        co_return (result_t<actor_create_result_t>::failure (
          framework_error_kind_t::unavailable, "Actor creation completion was fenced"));
    }
    if (accepted)
        co_return (result_t<actor_create_result_t>::success (
          actor_create_created_t{created, std::move (reply)}));
    co_return (
      result_t<actor_create_result_t>::success (actor_create_rejected_t{std::move (reply)}));
}

} // namespace zlink::framework::runtime
