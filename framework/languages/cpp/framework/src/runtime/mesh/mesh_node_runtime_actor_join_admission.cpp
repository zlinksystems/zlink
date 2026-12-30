/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_runtime_internal.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include <algorithm>
#include <limits>
#include <string_view>
#include <utility>

namespace zlink::framework::detail
{

std::string canonical_actor_join_handoff_id (const std::vector<std::uint8_t> &source_actor_node_rid,
                                             std::string_view actor_id,
                                             std::uint64_t actor_generation,
                                             std::uint64_t source_actor_node_generation,
                                             std::uint64_t correlation)
{
    std::vector<std::byte> material;
    material.reserve (source_actor_node_rid.size () + sizeof (std::uint16_t) + actor_id.size ()
                      + sizeof (std::uint64_t) * 3);
    for (const auto byte : source_actor_node_rid)
        material.push_back (static_cast<std::byte> (byte));
    material.push_back (static_cast<std::byte> ((actor_id.size () >> 8u) & 0xffu));
    material.push_back (static_cast<std::byte> (actor_id.size () & 0xffu));
    for (const auto byte : actor_id)
        material.push_back (static_cast<std::byte> (static_cast<unsigned char> (byte)));
    const auto append_u64 = [&material] (std::uint64_t value) {
        for (int shift = 56; shift >= 0; shift -= 8)
            material.push_back (static_cast<std::byte> ((value >> shift) & 0xffu));
    };
    append_u64 (actor_generation);
    append_u64 (source_actor_node_generation);
    append_u64 (correlation);

    const auto hash = runtime::sha256 (material);
    static constexpr std::array<std::size_t, 16> guid_text_order{3, 2, 1,  0,  5,  4,  7,  6,
                                                                 8, 9, 10, 11, 12, 13, 14, 15};
    static constexpr char hex_digits[] = "0123456789abcdef";
    std::string handoff_id;
    handoff_id.reserve (32);
    for (const auto index : guid_text_order) {
        const auto byte = std::to_integer<std::uint8_t> (hash[index]);
        handoff_id += hex_digits[(byte >> 4u) & 0x0fu];
        handoff_id += hex_digits[byte & 0x0fu];
    }
    return handoff_id;
}

std::optional<runtime::protocol::application_payload_t>
canonical_actor_join_application_payload (const std::string &content_type,
                                          const zlink::message_t &request)
{
    if (content_type.empty () && request.is_empty ())
        return std::nullopt;
    // Only an Entry Join gets here without knowing the codec. It has no other path to fall back to,
    // and a request sent without a content type would lose its bytes silently, so it goes as JSON.
    return runtime::protocol::application_payload_t{
      "ZLinkFrameworkActorJoinRequest", content_type.empty () ? "application/json" : content_type,
      request.to_bytes ()};
}

namespace
{

result_t<std::optional<runtime::protocol::application_payload_t>>
canonical_actor_join_application_reply (const std::optional<message_t> &reply,
                                        serializer_registry_t *serializers)
{
    if (!reply)
        return result_t<std::optional<runtime::protocol::application_payload_t>>::success (
          std::nullopt);
    if (serializers == nullptr) {
        return result_t<std::optional<runtime::protocol::application_payload_t>>::failure (
          framework_error_kind_t::protocol_error, "MeshNode serializers are not configured");
    }
    const auto raw = detail::message_to_raw (*reply, *serializers);
    const auto bytes = raw.to_bytes ();
    if (bytes.size () > std::numeric_limits<std::uint32_t>::max () - sizeof (std::uint32_t) * 2)
        throw std::length_error ("Actor join application reply is too large");
    std::vector<std::uint8_t> multipart;
    multipart.reserve (sizeof (std::uint32_t) * 2 + bytes.size ());
    const auto append_u32 = [&multipart] (std::uint32_t value) {
        multipart.push_back (static_cast<std::uint8_t> ((value >> 24u) & 0xffu));
        multipart.push_back (static_cast<std::uint8_t> ((value >> 16u) & 0xffu));
        multipart.push_back (static_cast<std::uint8_t> ((value >> 8u) & 0xffu));
        multipart.push_back (static_cast<std::uint8_t> (value & 0xffu));
    };
    append_u32 (1);
    append_u32 (static_cast<std::uint32_t> (bytes.size ()));
    multipart.insert (multipart.end (), bytes.begin (), bytes.end ());
    return result_t<std::optional<runtime::protocol::application_payload_t>>::success (
      runtime::protocol::application_payload_t{
        std::string (runtime::protocol::framework_multipart_packet_name_text ()),
        std::string (runtime::protocol::framework_multipart_content_type_text ()),
        std::move (multipart)});
}

std::vector<std::uint8_t> unwrap_canonical_actor_join_application_reply_impl (
  const runtime::protocol::application_payload_t &payload)
{
    if (payload.packet_name () != runtime::protocol::framework_multipart_packet_name_text ()
        || payload.content_type () != runtime::protocol::framework_multipart_content_type_text ())
        return payload.payload_bytes ();

    const auto &encoded = payload.payload_bytes ();
    std::size_t offset = 0;
    const auto read_u32 = [&] {
        if (encoded.size () - offset < sizeof (std::uint32_t))
            throw runtime::protocol::service_wire_error_t (
              "Actor join application reply multipart payload is truncated");
        const auto value = (static_cast<std::uint32_t> (encoded[offset]) << 24u)
                           | (static_cast<std::uint32_t> (encoded[offset + 1]) << 16u)
                           | (static_cast<std::uint32_t> (encoded[offset + 2]) << 8u)
                           | static_cast<std::uint32_t> (encoded[offset + 3]);
        offset += sizeof (std::uint32_t);
        return value;
    };
    const auto count = read_u32 ();
    if (count == 0 || count > (encoded.size () - offset) / sizeof (std::uint32_t))
        throw runtime::protocol::service_wire_error_t (
          "Actor join application reply multipart part count is invalid");

    std::vector<std::uint8_t> first;
    for (std::uint32_t index = 0; index < count; ++index) {
        const auto size = read_u32 ();
        if (size > encoded.size () - offset)
            throw runtime::protocol::service_wire_error_t (
              "Actor join application reply multipart part is truncated");
        if (index == 0) {
            first.assign (encoded.begin () + static_cast<std::ptrdiff_t> (offset),
                          encoded.begin () + static_cast<std::ptrdiff_t> (offset + size));
        }
        offset += size;
    }
    if (offset != encoded.size ())
        throw runtime::protocol::service_wire_error_t (
          "Actor join application reply multipart payload has trailing bytes");
    return first;
}

} // namespace

std::vector<std::uint8_t> unwrap_canonical_actor_join_application_reply (
  const runtime::protocol::application_payload_t &payload)
{
    return unwrap_canonical_actor_join_application_reply_impl (payload);
}

host::actor_join_operation_result_t actor_join_typed_terminal (framework_error_kind_t kind,
                                                               std::uint32_t cause_code)
{
    host::actor_join_operation_result_t result;
    const auto failure =
      runtime::messaging::request_failure_mapper_t{}.target_failure_reply (kind, cause_code);
    result.terminal_result = failure->terminal_result;
    result.failure_code = failure->failure_code;
    return result;
}

task_t<host::actor_join_operation_result_t>
admit_wire_actor_join (std::shared_ptr<spot_node_builder_state_t> spot_state,
                       zlink::routing_id_t local_node_rid,
                       runtime::protocol::actor_join_request_t request,
                       std::optional<runtime::protocol::application_payload_t> payload,
                       serializer_registry_t *serializers)
{
    host::actor_join_operation_result_t rejected;

    try {
        spot_node_runtime_t spot (spot_state);
        const auto valid_identifier = [] (std::string_view value) {
            return !value.empty () && value.find ('\0') == std::string_view::npos
                   && std::any_of (value.begin (), value.end (),
                                   [] (unsigned char ch) { return !std::isspace (ch); });
        };
        // Keep malformed canonical records out of the Store and return a
        // command-20 typed terminal. actor_id_t additionally verifies UTF-8.
        if (!detail::is_valid_actor_id (request.actor.actor_id)
            || !valid_identifier (request.actor.actor_id)
            || !valid_identifier (request.target_spot.spot_id)) {
            co_return actor_join_typed_terminal (framework_error_kind_t::protocol_error);
        }
        const auto target =
          co_await spot.resolve_wire_actor_join_target_async (request.target_spot, request.entry);
        if (request.target_spot.target_node_routing_id != local_node_rid.to_bytes ())
            co_return actor_join_typed_terminal (framework_error_kind_t::protocol_error);
        // The actor fence's node coordinates name the CURRENT owner — the
        // source node originating this proposal.
        // actorJoin(28) supplies no type; the empty marker is intentional.
        // admit_remote_actor_to_spot performs the one authoritative Store
        // fence/type resolution and rebuilds this ActorRef with the stable
        // type from the Authority row before it can mutate admission state.
        const auto actor_ref = ::zlink::framework::detail::actor_ref_access_t::make (
          node_rid_t::from_string (
            zlink::routing_id_t::from (request.actor.target_node_routing_id).to_string ()),
          {}, request.actor.actor_id, request.actor.object_generation, spot.mesh_name ());
        const auto payload_message =
          payload ? zlink::message_t::from (payload->payload_bytes ()) : zlink::message_t{};
        const auto target_spot_id = spot_id_t (request.target_spot.spot_id);
        std::optional<runtime::protocol::application_payload_t> result_application_reply;
        {
            // Approval-only admission (spec 15 §478-527): run the
            // application admission callback and register the relocation
            // temporary queue (identity-keyed pending admission) with the
            // prepared factory — nothing else. Spec 51 §9: a transfer id
            // never travels on this wire body; the runtime derives one
            // locally from the exact attempt identity (source node RID,
            // Actor ID/generation, source node generation, and correlation),
            // so a duplicate resend of the same attempt parks against the
            // existing preparation while a NEWER attempt (fresh correlation)
            // gets a distinct id and evicts the parked older attempt
            // (later-attempt-wins, try_add_admission).
            auto transfer_id = canonical_actor_join_handoff_id (
              request.actor.target_node_routing_id, request.actor.actor_id,
              request.actor.object_generation, request.actor.target_node_generation,
              request.correlation);
            // This runs in the target Spot's admission lifecycle item
            // (dispatch_wire_actor_join_admission), so the admission is inline.
            const auto admitted = co_await spot.admit_remote_actor_to_spot (
              std::move (transfer_id), actor_ref, spot_id_t{}, target_spot_id, payload_message,
              request.actor.target_node_generation, request.correlation,
              request.actor.authority_owner_generation, request.actor.target_node_generation,
              request.actor.owner_lease_generation, true, request.target_spot.object_generation,
              request.target_spot.authority_owner_generation);
            auto application_reply =
              canonical_actor_join_application_reply (admitted.reply, serializers);
            if (!admitted.accepted) {
                rejected.application_reply = std::move (application_reply.value ());
                co_return rejected;
            }
            result_application_reply = std::move (application_reply.value ());
        }
        host::actor_join_operation_result_t result;
        result.join_result = runtime::protocol::actor_join_result_t::accepted;
        result.spot = runtime::protocol::actor_join_reply_spot_ref_t{target_spot_id, target};
        // Approval-only: membership has not moved yet, so the accepted
        // reply carries the PROPOSED membership epoch (current + 1 — the
        // analog of java's admission-reply coreMembershipEpoch + 1). The
        // target CAS later in the transfer sequence is what actually
        // advances membership.
        result.membership_epoch =
          (co_await spot.resolve_actor_membership_epoch (request.actor.actor_id)).value_or (0) + 1;
        result.receive_chunk_limit_bytes =
          static_cast<std::uint32_t> (detail::spot_actor_join_advertised_receive_chunk_limit_bytes);
        result.application_reply = std::move (result_application_reply);
        co_return result;
    }
    catch (const framework_exception_t &error) {
        co_return actor_join_typed_terminal (error.kind (), detail::failure_code (error));
    }
    catch (...) {
        co_return actor_join_typed_terminal (framework_error_kind_t::internal_failure);
    }
}

} // namespace zlink::framework::detail
