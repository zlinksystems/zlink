/* SPDX-License-Identifier: Elastic-2.0 */

#include "service_wire_validator.generated.hpp"

#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_repository.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/streams/stream_runtime.hpp"

#include <algorithm>
#include <chrono>
#include <limits>
#include <set>
#include <string_view>
#include <utility>

namespace wire_pb = ::zlink::framework::service::v1;

namespace zlink::framework::detail
{
namespace
{

std::size_t message_follow_payload_bytes (const runtime::messaging::envelope_header_t &header,
                                          const zlink::message_t &payload)
{
    auto total =
      payload.bytes ().size () + header.message_name.size () + header.content_type.size ();
    for (const auto &[key, value] : header.metadata)
        total += key.size () + value.size ();
    return total;
}

inline constexpr std::string_view message_follow_path_key = "__zlink.messageFollowVisitedNodes";
inline constexpr std::size_t message_follow_authority_path_bytes = 21;

struct message_follow_path_t
{
    std::string encoded;
    std::set<std::string> visited;
};

result_t<message_follow_path_t>
advance_message_follow_path (const std::map<std::string, std::string> &metadata,
                             std::string local_node,
                             std::uint64_t local_authority_owner_generation)
{
    if (local_node.empty () || local_authority_owner_generation == 0) {
        return result_t<message_follow_path_t>::failure (
          framework_error_kind_t::protocol_error,
          "Actor Message Follow source fence is incomplete");
    }
    local_node.push_back ('@');
    local_node += std::to_string (local_authority_owner_generation);
    message_follow_path_t path;
    if (const auto found = metadata.find (std::string (message_follow_path_key));
        found != metadata.end ()) {
        path.encoded = found->second;
        if (path.encoded.empty ()) {
            return result_t<message_follow_path_t>::failure (
              framework_error_kind_t::protocol_error,
              "Actor Message Follow visited-fence path is empty");
        }
        std::size_t offset = 0;
        while (offset < path.encoded.size ()) {
            const auto separator = path.encoded.find (',', offset);
            const auto token = path.encoded.substr (
              offset, separator == std::string::npos ? std::string::npos : separator - offset);
            if (token.empty () || token.size () > 128) {
                return result_t<message_follow_path_t>::failure (
                  framework_error_kind_t::protocol_error,
                  "Actor Message Follow visited-fence path is malformed");
            }
            if (!path.visited.insert (token).second) {
                return result_t<message_follow_path_t>::failure (
                  framework_error_kind_t::unavailable,
                  "Actor Message Follow route contains a repeated authority fence");
            }
            if (separator == std::string::npos)
                break;
            offset = separator + 1;
            if (offset == path.encoded.size ()) {
                return result_t<message_follow_path_t>::failure (
                  framework_error_kind_t::protocol_error,
                  "Actor Message Follow visited-fence path has an empty entry");
            }
        }
    }
    if (path.visited.size () >= runtime::protocol::service_wire::BOUNDS.messageFollowHopCount
        || path.visited.contains (local_node)) {
        return result_t<message_follow_path_t>::failure (
          framework_error_kind_t::unavailable,
          "Actor Message Follow returned to a visited authority fence");
    }
    path.visited.insert (local_node);
    if (!path.encoded.empty ())
        path.encoded.push_back (',');
    path.encoded += local_node;
    return result_t<message_follow_path_t>::success (std::move (path));
}

class actor_message_follow_lease_t
{
  public:
    actor_message_follow_lease_t (spot_node_runtime_t runtime,
                                  actor_ref_t actor,
                                  runtime::protocol::actor_route_fence_t source_fence,
                                  std::size_t payload_bytes) :
        _runtime (std::move (runtime)),
        _actor (std::move (actor)),
        _source_fence (std::move (source_fence)),
        _payload_bytes (payload_bytes)
    {
    }

    ~actor_message_follow_lease_t ()
    {
        _runtime.release_actor_message_follow (_actor, _source_fence, _payload_bytes);
    }

  private:
    spot_node_runtime_t _runtime;
    actor_ref_t _actor;
    runtime::protocol::actor_route_fence_t _source_fence;
    std::size_t _payload_bytes;
};

template <typename T>
task_t<void> await_accepted_or_terminal (std::shared_ptr<task_completion_source_t<void>> admitted,
                                         task_t<T> terminal)
{
    if (!admitted) {
        (void) co_await terminal;
        co_return;
    }
    auto settled = std::make_shared<task_completion_source_t<void>> ();
    auto wait = settled->task ();
    auto admitted_task = admitted->task ();
    detail::observe_task_terminal (
      admitted_task, [settled] (const result_t<void> &result) { settled->complete (result); });
    detail::observe_task_terminal (terminal, [settled] (const result_t<T> &result) {
        settled->complete (result ? result_t<void>::success ()
                                  : detail::result_access_t::failure<void> (result.exception ()));
    });
    co_await wait;
    co_return;
}

} // namespace

request_task_t<std::optional<zlink::message_t>> mesh_node_runtime_t::relay_application_actor (
  const actor_ref_t &actor,
  const stream_header_t &header,
  const zlink::message_t &payload,
  std::chrono::milliseconds timeout,
  bool await_remote_admission,
  std::optional<bound_session_relay_source_t> bound_session_source,
  runtime::protocol::actor_route_fence_t stale_route,
  runtime::foundation::operation_scope_t scope)
{
    runtime::messaging::client_call_codec_t codec;
    const auto kind = header.kind () == stream_message_kind_t::send
                        ? runtime::messaging::message_kind_t::command
                        : runtime::messaging::message_kind_t::request;
    auto envelope = codec.create_envelope (kind, actor_message_channel_name,
                                           std::string (header.packet_name ()), timeout);
    envelope.content_type = std::string (stream_content_type (header.codec ()));
    envelope.metadata = header.metadata ().values ();
    if (const auto correlation = header.correlation_id ())
        envelope.correlation_id = std::string (*correlation);
    if (const auto flow = header.flow_id ())
        envelope.flow_id = std::string (*flow);
    envelope.flow_origin = header.flow_origin ();
    co_return co_await detail::request_submission (relay_application_actor (
      actor, envelope, payload, timeout, zlink::routing_id_t::from (std::uint32_t{0}),
      std::move (stale_route), 0, runtime::protocol::wire_operation_id_t{}, 0,
      await_remote_admission, std::move (bound_session_source), scope));
}

request_task_t<std::optional<zlink::message_t>>
mesh_node_runtime_t::relay_application_actor (const actor_ref_t &actor,
                                              const runtime::messaging::envelope_header_t &header,
                                              const zlink::message_t &payload,
                                              std::chrono::milliseconds timeout)
{
    co_return co_await detail::request_submission (relay_application_actor (
      actor, header, payload, timeout, zlink::routing_id_t::from (std::uint32_t{0}),
      runtime::protocol::actor_route_fence_t{}, 0, runtime::protocol::wire_operation_id_t{}, 0));
}

request_task_t<std::optional<zlink::message_t>> mesh_node_runtime_t::relay_application_actor (
  actor_ref_t actor,
  runtime::messaging::envelope_header_t header,
  zlink::message_t payload,
  std::chrono::milliseconds timeout,
  zlink::routing_id_t source_node,
  runtime::protocol::actor_route_fence_t stale_route,
  std::uint8_t incoming_hop_count,
  runtime::protocol::wire_operation_id_t original_operation,
  std::uint64_t original_reply_route_id,
  bool await_remote_admission,
  std::optional<bound_session_relay_source_t> bound_session_source,
  runtime::foundation::operation_scope_t scope)
{
    const auto received_at = std::chrono::system_clock::now ();
    try {
        spot_node_runtime_t spot_runtime (_state->spot_state);
        const auto local_routing_id = co_await routing_id_async ();
        if (!local_routing_id) {
            co_return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::internal_failure,
              "Actor Message Follow requires a local routing identity");
        }
        const auto local_node = local_routing_id->to_hex ();
        auto payload_bytes = message_follow_payload_bytes (header, payload);
        payload_bytes += local_node.size () + message_follow_authority_path_bytes
                         + (header.metadata.contains (std::string (message_follow_path_key))
                              ? 1
                              : message_follow_path_key.size ());
        const bool has_exact_stale_route = stale_route.owner_lease_generation != 0;
        const bool exact_route_targets_local_source =
          has_exact_stale_route
          && stale_route.target_node_routing_id == local_routing_id->to_bytes ();
        auto acquired_follow =
          !exact_route_targets_local_source
            ? result_t<std::optional<detail::actor_message_follow_target_t>>::success (std::nullopt)
            : spot_runtime.try_acquire_actor_message_follow (actor, payload_bytes,
                                                             incoming_hop_count, stale_route);
        if (!acquired_follow) {
            co_return detail::propagate_failure<std::optional<zlink::message_t>> (
              acquired_follow, "Actor Message Follow admission failed");
        }
        if (acquired_follow.value ()) {
            const auto follow_target = std::move (*acquired_follow.value ());
            actor_message_follow_lease_t lease (spot_runtime, actor, follow_target.source_fence,
                                                payload_bytes);
            auto follow_path =
              advance_message_follow_path (header.metadata.values (), local_node,
                                           follow_target.source_fence.authority_owner_generation);
            if (!follow_path) {
                co_return detail::propagate_failure<std::optional<zlink::message_t>> (
                  follow_path, "Actor Message Follow loop detection failed");
            }
            const auto target_node =
              zlink::routing_id_t::from (std::string (follow_target.route.node_rid.value ()));
            auto target_identity = target_node.to_hex ();
            target_identity.push_back ('@');
            target_identity +=
              std::to_string (follow_target.target_fence.authority_owner_generation);
            if (follow_path.value ().visited.contains (target_identity)) {
                co_return result_t<std::optional<zlink::message_t>>::failure (
                  framework_error_kind_t::unavailable,
                  "Actor Message Follow target authority fence was already visited");
            }
            if (spot_runtime.actor_transfer_marker_enabled ()) {
                spot_runtime.emit_actor_transfer_marker (
                  "message_follow_relay", actor,
                  header.correlation_id.empty () ? std::string (actor.actor_id ().value ())
                                                 : std::string (header.correlation_id),
                  follow_target.route.spot_id, follow_target.route.node_rid);
            }
            spot_inbound_message_t metadata{.received_at = received_at};
            metadata.content_type = header.content_type;
            metadata.values = header.metadata.values ();
            if (header.kind == runtime::messaging::message_kind_t::request
                && !header.correlation_id.empty ()) {
                metadata.values.insert_or_assign ("__zlink.actorRequestId", header.correlation_id);
            }
            std::optional<handoff_identity_t> outgoing_identity;
            if (header.kind == runtime::messaging::message_kind_t::request
                && (original_operation.high != 0 || original_operation.low != 0)) {
                outgoing_identity = handoff_identity_t{
                  source_node, *local_routing_id,
                  handoff_identity_t::request_t{original_operation, original_reply_route_id}, true};
            }
            metadata.values[std::string (message_follow_path_key)] =
              std::move (follow_path.value ().encoded);
            metadata.values["__zlink.messageFollowHopCount"] =
              std::to_string (static_cast<unsigned int> (incoming_hop_count + 1));
            if (header.kind == runtime::messaging::message_kind_t::command)
                metadata.values["__zlink.actorRelayKind"] = "send";
            runtime::messaging::client_call_codec_t codec;
            auto request_header =
              codec.create_envelope (runtime::messaging::message_kind_t::request, "spot",
                                     spot_actor_packet_route_request_t::packet_name, timeout);
            // Message Follow owns a local relay window, but the next hop must
            // receive the original client-managed absolute deadline unchanged.
            request_header.deadline = header.deadline;
            auto request = make_spot_actor_packet_route_request (
              follow_target.actor, follow_target.route.spot_id, header.message_name, payload,
              metadata, follow_target.target_fence,
              outgoing_identity ? &*outgoing_identity : nullptr);
            auto request_parts =
              codec.encode_envelope_parts (request_header, request, *_serializers);
            const auto target_generation = co_await spot_runtime.resolve_spot_generation (
              target_node, follow_target.route.spot_id);
            if (!target_generation) {
                co_return result_t<std::optional<zlink::message_t>>::failure (
                  framework_error_kind_t::not_found,
                  "Actor message follow target Spot generation is unavailable");
            }
            const auto origin_spot_id = "__zlink-route-origin-" + local_routing_id->to_hex ();
            host::pending_operation_t operation;
            auto submission = _node->request_to_spot_from (
              origin_spot_id, target_node, follow_target.route.spot_id, *target_generation,
              request_parts.items (), operation, zlink::send_flags_t::none, timeout);
            auto admitted = co_await detail::request_admission_source_t{};
            observe_request_failure (operation, admitted, "Actor message follow route request");
            const auto submitted = co_await submission;
            if (submitted != zlink::submit_result_t::ok) {
                co_return result_t<std::optional<zlink::message_t>>::failure (
                  framework_error_kind_t::internal_failure,
                  "Actor message follow route request was not submitted");
            }
            co_await detail::request_admitted_t{};
            auto completed =
              co_await await_request_reply (operation, "Actor message follow route request");
            if (!completed)
                co_return detail::result_access_t::failure<std::optional<zlink::message_t>> (
                  completed.exception ());
            runtime::messaging::message_parts_t reply_parts (std::move (completed.value ()));
            auto decoded = codec.decode_envelope_reply<spot_actor_packet_route_reply_t> (
              reply_parts, *_serializers, "Actor message follow reply is empty",
              "Actor message follow reply decode failed", header.message_name);
            if (!decoded)
                co_return detail::propagate_failure<std::optional<zlink::message_t>> (
                  decoded, "Actor message follow relay failed");
            if ((original_operation.high != 0 || original_operation.low != 0)
                && !source_node.to_bytes ().empty () && stale_route.owner_lease_generation != 0
                && spot_runtime.try_begin_actor_message_follow_notification (
                  actor, follow_target.source_fence, follow_target.target_fence)) {
                const auto accepted = co_await _node->send_message_follow (
                  source_node.to_bytes (),
                  runtime::protocol::message_follow_notice_t{
                    follow_target.source_fence, follow_target.target_fence,
                    static_cast<std::uint8_t> (incoming_hop_count + 1), 1,
                    static_cast<std::uint32_t> (std::min<std::size_t> (
                      payload_bytes, std::numeric_limits<std::uint32_t>::max ())),
                    original_operation, original_reply_route_id});
                (void) spot_runtime.complete_actor_message_follow_notification (
                  actor, follow_target.source_fence, follow_target.target_fence, accepted);
            }
            co_return result_t<std::optional<zlink::message_t>>::success (
              decoded.value ().has_reply
                ? std::make_optional (zlink::message_t::from (decoded.value ().payload))
                : std::nullopt);
        }
        const bool targets_local_node =
          !actor.node_rid ().empty ()
          && actor.node_rid ().value () == local_routing_id->to_string ();
        const auto &target_actor = actor;
        auto target_node_rid =
          zlink::routing_id_t::from (std::string (target_actor.node_rid ().value ()));
        if (has_exact_stale_route
            && (stale_route.actor_id != target_actor.actor_id ().value ()
                || stale_route.object_generation != target_actor.object_generation ()
                || stale_route.target_node_routing_id != target_node_rid.to_bytes ()
                || stale_route.authority_owner_generation == 0)) {
            co_return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::invalid_operation,
              "bound Session Actor route fence is inconsistent");
        }
        std::uint64_t authority_owner_generation = 0;
        std::uint64_t owner_lease_generation = 0;
        std::uint64_t node_generation = 0;
        if (targets_local_node && !spot_runtime.actor_route (target_actor)) {
            if (spot_runtime.actor_transfer_marker_enabled ()) {
                spot_runtime.emit_actor_transfer_marker ("message_follow_expired", target_actor, {},
                                                         std::nullopt, std::nullopt);
            }
            co_return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::unavailable, "Actor Message Follow route has expired");
        }
        if (has_exact_stale_route) {
            /* A committed Session binding is already an exact route snapshot.
             * Use its authority and owner fence together instead of combining
             * its target node with a Location cache entry from the previous
             * owner. Before command 44, the same rule sends the old exact
             * route to its source, where Message Follow can relay it. The
             * route names the target node (checked above), so this holds for
             * a binding to this node too: an Actor that just relocated here
             * may still have the previous owner's fence in the Location cache. */
            node_generation = stale_route.target_node_generation;
            authority_owner_generation = stale_route.authority_owner_generation;
            owner_lease_generation = stale_route.owner_lease_generation;
        } else if (_actor_route_resolver) {
            const auto resolved = co_await _actor_route_resolver (target_actor);
            if (!resolved || resolved->authority_owner_generation == 0
                || resolved->owner.lease_generation <= 0) {
                co_return result_t<std::optional<zlink::message_t>>::failure (
                  framework_error_kind_t::not_found, "Actor route fence is unavailable");
            }
            // A bound Session keeps the exact ActorRef established by bind.
            // The old owner either preserves the packet in its handoff backlog
            // or relays it through Message Follow. Replacing that route from a
            // location lookup here can split one Session's serial stream across
            // the old and new owners and let a later packet overtake backlog.
            if (!await_remote_admission)
                target_node_rid = resolved->node_rid;
            node_generation = resolved->node_generation;
            authority_owner_generation = resolved->authority_owner_generation;
            owner_lease_generation = static_cast<std::uint64_t> (resolved->owner.lease_generation);
        } else if (_user_spot_store) {
            const auto authority = co_await _user_spot_store->read_authority (
              runtime::actor_authority_key (target_actor.actor_id ().value ()));
            if (const auto *snapshot = std::get_if<authority_snapshot_t> (&authority)) {
                authority_owner_generation = snapshot->authority_owner_generation;
                node_generation = snapshot->allocation.target.node_lifecycle_generation;
            }
        }
        const auto kind = header.kind;
        auto encoded = encode_actor_packet (header, payload);
        const auto native_actor = host::mesh_node_t::remote_actor_ref (
          target_node_rid, std::string (target_actor.actor_id ().value ()),
          target_actor.object_generation ());
        const auto wire_bound_session_source = [&] {
            if (!bound_session_source)
                return std::optional<
                  runtime::protocol::actor_message_header_t::bound_session_source_t>{};
            return std::make_optional (
              runtime::protocol::actor_message_header_t::bound_session_source_t{
                bound_session_source->session_rid.to_bytes (),
                bound_session_source->binding_generation, bound_session_source->session_sequence});
        }();
        if (kind == runtime::messaging::message_kind_t::command) {
            const auto submitted = co_await send_to_actor (
              native_actor, encoded.items (), {}, authority_owner_generation,
              owner_lease_generation, wire_bound_session_source, node_generation);
            if (submitted != zlink::submit_result_t::ok) {
                co_return result_t<std::optional<zlink::message_t>>::failure (
                  runtime::messaging::map_submit_result_error_kind (submitted),
                  "Actor relay send was not accepted");
            }
            co_await detail::request_admitted_t{};
            co_return result_t<std::optional<zlink::message_t>>::success (std::nullopt);
        }

        host::pending_operation_t operation;
        auto submission = request_to_actor (
          native_actor, encoded.items (), operation, timeout, {}, authority_owner_generation,
          owner_lease_generation, wire_bound_session_source, node_generation, scope,
          bound_session_source ? bound_session_source->reply_submission : nullptr);
        auto admitted = co_await detail::request_admission_source_t{};
        observe_request_failure (operation, admitted, "Actor relay request");
        const auto submitted = co_await submission;
        if (submitted != zlink::submit_result_t::ok) {
            co_return result_t<std::optional<zlink::message_t>>::failure (
              runtime::messaging::map_submit_result_error_kind (submitted),
              "Actor relay request was not accepted");
        }
        co_await detail::request_admitted_t{};
        auto completed = co_await await_request_reply (operation, "Actor relay request");
        if (!completed)
            co_return detail::result_access_t::failure<std::optional<zlink::message_t>> (
              completed.exception ());
        co_return decode_actor_reply (
          runtime::messaging::message_parts_t (std::move (completed.value ())));
    }
    catch (const framework_exception_t &) {
        co_return detail::result_access_t::failure<std::optional<zlink::message_t>> (
          std::current_exception ());
    }
    catch (const std::exception &error) {
        co_return result_t<std::optional<zlink::message_t>>::failure (
          framework_error_kind_t::internal_failure, error.what ());
    }
}

request_task_t<runtime::protocol::stream_bind_reply_tail_t>
mesh_node_runtime_t::bind_application_actor_session (const actor_ref_t &actor,
                                                     const zlink::routing_id_t &session_rid,
                                                     std::uint64_t binding_generation,
                                                     const runtime::spot_address_t &actor_route,
                                                     std::chrono::milliseconds timeout)
{
    try {
        if (binding_generation == 0 || actor_route.node_generation == 0
            || actor_route.authority_owner_generation == 0
            || actor_route.owner.lease_generation <= 0
            || actor_route.object_generation != actor.object_generation ()) {
            co_return result_t<runtime::protocol::stream_bind_reply_tail_t>::failure (
              framework_error_kind_t::invalid_operation,
              "Remote Actor session binding fence is invalid");
        }
        const auto actor_fence = runtime::protocol::actor_route_fence_t{
          std::string (actor.actor_id ().value ()),
          actor.object_generation (),
          actor_route.node_rid.to_bytes (),
          actor_route.node_generation,
          actor_route.authority_owner_generation,
          static_cast<std::uint64_t> (actor_route.owner.lease_generation)};
        auto completion =
          std::make_shared<task_completion_source_t<runtime::protocol::stream_bind_reply_t>> ();
        auto output = completion->task ();
        auto admitted = co_await detail::request_admission_source_t{};
        detail::observe_request_failure (output, admitted);
        const runtime::protocol::bound_session_bind_t bind{
          0,
          actor_fence,
          session_rid.to_bytes (),
          {runtime::protocol::bound_session_binding_state_t::active, binding_generation}};
        const auto local = _node->status ();
        if (actor_fence.target_node_routing_id == local.routing_id ().to_bytes ()) {
            const auto owner = session_route_owner ();
            const auto current_actor = co_await _node->objects ().find_async (
              runtime::stateful::object_kind_t::actor, actor_fence.actor_id);
            if (!owner || !_bound_session_operations
                || !runtime::host::bound_session_bind_actor_matches (
                  actor_fence, current_actor, local.routing_id (), local.lifecycle_generation ())) {
                co_return result_t<runtime::protocol::stream_bind_reply_tail_t>::failure (
                  framework_error_kind_t::unavailable,
                  "Actor session binding authority is unavailable");
            }
            std::optional<runtime::protocol::stream_bind_reply_t> terminal_reply;
            auto operation = _bound_session_operations->bind (
              bind, local.routing_id (), local.lifecycle_generation (), *owner,
              [&terminal_reply] (std::uint32_t terminal, std::uint32_t code,
                                 std::optional<runtime::protocol::stream_bind_reply_tail_t> tail) {
                  terminal_reply =
                    runtime::protocol::stream_bind_reply_t{{0, terminal, code}, std::move (tail)};
                  return true;
              });
            admitted->complete (result_t<void>::success ());
            const auto accepted = co_await operation;
            if (!terminal_reply) {
                terminal_reply = runtime::protocol::stream_bind_reply_t{
                  {0,
                   accepted.terminal_result.value_or (static_cast<std::uint32_t> (
                     runtime::protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR)),
                   accepted.failure_code},
                  accepted.reply_tail};
            }
            completion->complete (result_t<runtime::protocol::stream_bind_reply_t>::success (
              std::move (*terminal_reply)));
            if (accepted.replacement) {
                (void) co_await _node->transport ().send_bound_session_replaced (
                  accepted.replacement->retired_session.session_owner_node_routing_id,
                  *accepted.replacement);
            }
        } else {
            const auto submitted = co_await _node->transport ().request_bound_session_bind (
              actor_fence.target_node_routing_id, bind, timeout,
              runtime::foundation::completion_sink_t::with_reply (
                [completion] (runtime::foundation::operation_terminal_t terminal,
                              runtime::foundation::completion_payload_t payload) {
                    using terminal_t = runtime::foundation::operation_terminal_t;
                    if (terminal != terminal_t::completed) {
                        const auto kind = terminal == terminal_t::protocol_error
                                            ? framework_error_kind_t::protocol_error
                                          : terminal == terminal_t::timed_out
                                            ? framework_error_kind_t::deadline_exceeded
                                          : terminal == terminal_t::shutdown
                                            ? framework_error_kind_t::shutting_down
                                            : framework_error_kind_t::unavailable;
                        completion->complete (
                          result_t<runtime::protocol::stream_bind_reply_t>::failure (
                            kind, "Remote Actor session binding did not complete successfully"));
                        return;
                    }
                    completion->complete (
                      result_t<runtime::protocol::stream_bind_reply_t>::success (
                        payload.take_typed_reply<runtime::protocol::stream_bind_reply_t> ()));
                }),
              admitted);
            if (!submitted) {
                co_return result_t<runtime::protocol::stream_bind_reply_tail_t>::failure (
                  framework_error_kind_t::not_configured,
                  "Remote Actor session binding was not accepted");
            }
        }
        const auto reply = co_await output;
        if (reply.header.terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK) {
            co_return result_t<runtime::protocol::stream_bind_reply_tail_t>::success (
              *reply.binding);
        }
        if (reply.header.terminal_result
            == static_cast<std::uint32_t> (
              runtime::protocol::pb::REQUEST_TERMINAL_RESULT_REJECTED)) {
            co_return result_t<runtime::protocol::stream_bind_reply_tail_t>::failure (
              framework_error_kind_t::rejected, reply.binding && reply.binding->rejection_message
                                                  ? *reply.binding->rejection_message
                                                  : "Remote Actor rejected the Session binding");
        }
        if (reply.header.terminal_result
            == static_cast<std::uint32_t> (
              runtime::protocol::pb::REQUEST_TERMINAL_RESULT_TIMED_OUT)) {
            co_return result_t<runtime::protocol::stream_bind_reply_tail_t>::failure (
              framework_error_kind_t::deadline_exceeded,
              "Remote Actor duplicate-bind callback timed out");
        }
        const auto stale_route =
          reply.header.terminal_result
            == static_cast<std::uint32_t> (runtime::protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT)
          && reply.header.failure_code
               == static_cast<std::uint32_t> (
                 runtime::protocol::pb::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE);
        if (stale_route) {
            if (_actor_route_invalidator)
                _actor_route_invalidator (actor_fence);
        }
        co_return result_t<runtime::protocol::stream_bind_reply_tail_t>::failure (
          framework_error_kind_t::unavailable, "Remote Actor session binding was rejected");
    }
    catch (const framework_exception_t &error) {
        co_return detail::result_access_t::failure<runtime::protocol::stream_bind_reply_tail_t> (
          error);
    }
    catch (const std::exception &error) {
        co_return result_t<runtime::protocol::stream_bind_reply_tail_t>::failure (
          framework_error_kind_t::internal_failure, error.what ());
    }
    catch (...) {
        co_return result_t<runtime::protocol::stream_bind_reply_tail_t>::failure (
          framework_error_kind_t::internal_failure, "Actor session binding failed");
    }
}

task_t<void>
mesh_node_runtime_t::retire_application_actor_session (runtime::stateful::stream_binding_t binding,
                                                       zlink::routing_id_t session_rid,
                                                       std::chrono::milliseconds timeout,
                                                       bool accept_only)
{
    if (binding.binding_generation == 0
        || binding.actor.kind != runtime::stateful::object_kind_t::actor
        || binding.actor.key.empty () || binding.actor.object_generation == 0
        || binding.actor.authority_owner_generation == 0 || binding.actor.node_id.empty ()
        || binding.target_node_generation == 0 || binding.owner_lease_generation == 0
        || session_rid.to_bytes ().empty ()) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "retired Actor session binding fence is invalid");
    }
    auto completion =
      std::make_shared<task_completion_source_t<runtime::protocol::reply_header_t>> ();
    auto output = completion->task ();
    std::shared_ptr<task_completion_source_t<void>> admitted;
    if (accept_only)
        admitted = std::make_shared<task_completion_source_t<void>> ();
    const auto actor_owner = zlink::routing_id_t::from (binding.actor.node_id);
    const auto submitted = co_await _node->transport ().request_bound_session_bind (
      actor_owner.to_bytes (),
      runtime::protocol::bound_session_bind_t{
        0,
        runtime::protocol::actor_route_fence_t{
          binding.actor.key, binding.actor.object_generation, actor_owner.to_bytes (),
          binding.target_node_generation, binding.actor.authority_owner_generation,
          binding.owner_lease_generation},
        session_rid.to_bytes (),
        {runtime::protocol::bound_session_binding_state_t::tombstone, binding.binding_generation}},
      timeout,
      runtime::foundation::completion_sink_t::with_reply (
        [completion] (runtime::foundation::operation_terminal_t terminal,
                      runtime::foundation::completion_payload_t payload) {
            using terminal_t = runtime::foundation::operation_terminal_t;
            if (terminal != terminal_t::completed) {
                const auto kind =
                  terminal == terminal_t::protocol_error ? framework_error_kind_t::protocol_error
                  : terminal == terminal_t::timed_out    ? framework_error_kind_t::deadline_exceeded
                  : terminal == terminal_t::shutdown     ? framework_error_kind_t::shutting_down
                                                         : framework_error_kind_t::unavailable;
                completion->complete (result_t<runtime::protocol::reply_header_t>::failure (
                  kind, "retired Actor session binding did not complete"));
                return;
            }
            completion->complete (
              result_t<runtime::protocol::reply_header_t>::success (*payload.reply_status ()));
        }),
      admitted, runtime::foundation::operation_scope_t::session_cleanup);
    if (!submitted) {
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "retired Actor session binding was not accepted");
    }
    if (accept_only) {
        // During host shutdown (§10), wait only for Core admission so an
        // unresponsive Actor host cannot force the Session host past deadline.
        co_await await_accepted_or_terminal (std::move (admitted), std::move (output));
        co_return;
    }
    const auto reply = co_await output;
    if (reply.terminal_result != wire_pb::REQUEST_TERMINAL_RESULT_OK) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "retired Actor session binding was rejected");
    }
    co_return;
}

task_t<void> mesh_node_runtime_t::notify_application_actor_disconnected (
  const actor_ref_t &actor,
  runtime::stateful::stream_binding_t binding,
  std::chrono::milliseconds timeout,
  bool accept_only)
{
    if (!binding.connection.owner_node_rid || binding.connection.owner_node_generation == 0)
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "Actor disconnect source identity is unavailable");
    const auto target =
      actor_ref_access_t::make (node_rid_t::from_string (binding.actor.node_id),
                                std::string (actor_ref_access_t::actor_type (actor)),
                                binding.actor.key, binding.actor.object_generation);
    const stream_header_t header (stream_message_kind_t::request, stream_codec_t::raw,
                                  stream_header_flags_t::none, std::nullopt,
                                  runtime::protocol::session_disconnected_packet_name);
    const auto payload = zlink::message_t::from (runtime::protocol::encode_session_disconnected (
      {binding.connection.owner_node_rid->to_bytes (), binding.connection.owner_node_generation,
       binding.binding_generation}));
    runtime::protocol::actor_route_fence_t route{
      binding.actor.key,
      binding.actor.object_generation,
      zlink::routing_id_t::from (binding.actor.node_id).to_bytes (),
      binding.target_node_generation,
      binding.actor.authority_owner_generation,
      binding.owner_lease_generation};
    auto request = relay_application_actor (
      target, header, payload, timeout, false, std::nullopt, std::move (route),
      accept_only ? runtime::foundation::operation_scope_t::session_cleanup
                  : runtime::foundation::operation_scope_t::request);
    if (accept_only) {
        // During host shutdown (§10), remote disconnect notifications keep the
        // Request wire shape and wait only for Core acceptance.
        auto admitted = detail::request_task_access_t::admission_source (request);
        auto reply = detail::request_task_access_t::physical_reply (request);
        co_await await_accepted_or_terminal (std::move (admitted), std::move (reply));
        co_return;
    }
    co_await detail::request_task_access_t::physical_reply (request);
    co_return;
}
} // namespace zlink::framework::detail
