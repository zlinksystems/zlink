/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/actor_join_recovery_record.hpp"

#include <zlink/framework/detail/binary_text_codec.hpp>

#include <algorithm>
#include <array>
#include <cctype>
#include <limits>
#include <utility>

namespace zlink::framework::runtime::protocol
{

const std::string_view actor_join_recreate_content_type =
  service_wire::CONSTANTS.joinRelocationRecreateContentType;
const std::string_view actor_join_snapshot_content_type =
  service_wire::CONSTANTS.joinRelocationSnapshotContentType;

namespace
{
std::string relocation_text (const relocation_id_t &value)
{
    std::array<std::uint8_t, 16> bytes{};
    for (std::size_t index = 0; index != 8; ++index) {
        bytes[index] =
          static_cast<std::uint8_t> (value.high >> (56u - static_cast<unsigned> (index) * 8u));
        bytes[index + 8] =
          static_cast<std::uint8_t> (value.low >> (56u - static_cast<unsigned> (index) * 8u));
    }
    return zlink::framework::detail::encode_uuid (bytes);
}

std::string compact_uuid (std::string_view value)
{
    std::string result;
    result.reserve (zlink::framework::detail::uuid_hex_length);
    for (const auto ch : value) {
        if (ch == '-')
            continue;
        if (!std::isxdigit (static_cast<unsigned char> (ch)))
            throw service_wire_error_t ("Actor Join recovery UUID is invalid");
        result.push_back (static_cast<char> (std::tolower (static_cast<unsigned char> (ch))));
    }
    if (result.size () != zlink::framework::detail::uuid_hex_length
        || std::all_of (result.begin (), result.end (), [] (char ch) { return ch == '0'; }))
        throw service_wire_error_t ("Actor Join recovery UUID is invalid");
    return result;
}
} // namespace

relocation_id_t actor_join_relocation_id (std::string_view handoff_id)
{
    const auto compact = compact_uuid (handoff_id);
    const auto parse = [&compact] (std::size_t begin) {
        std::uint64_t value = 0;
        for (std::size_t index = begin; index != begin + 16; ++index) {
            const auto ch = compact[index];
            value =
              (value << 4u)
              | static_cast<std::uint64_t> (ch >= '0' && ch <= '9' ? ch - '0' : ch - 'a' + 10);
        }
        return value;
    };
    return {parse (0), parse (16)};
}

std::string actor_join_handoff_id (const relocation_id_t &relocation)
{
    return compact_uuid (
      relocation_text (relocation));
}

std::uint64_t actor_join_reserved_payload_bytes (std::size_t request_bytes,
                                                 std::string_view relocation_content_type)
{
    const auto snapshot = relocation_content_type == actor_join_snapshot_content_type;
    if (!snapshot && relocation_content_type != actor_join_recreate_content_type)
        throw service_wire_error_t ("Actor Join relocation content type is invalid");
    const auto base = actor_join_framework_metadata_reservation_bytes
                      + actor_join_accepted_journal_reservation_bytes;
    if (request_bytes > std::numeric_limits<std::uint64_t>::max () - base
        || (snapshot
            && request_bytes + base > std::numeric_limits<std::uint64_t>::max ()
                                        - actor_join_snapshot_state_reservation_bytes))
        throw service_wire_error_t ("Actor Join reservation size overflow");
    return base + request_bytes + (snapshot ? actor_join_snapshot_state_reservation_bytes : 0);
}

frozen_record_t encode_actor_join_recovery_saved_work (actor_join_recovery_t value)
{
    frozen_record_t record;
    record.kind = frozen_record_kind_t::join_relocation_saved_work;
    record.join_relocation.recovery = std::make_shared<actor_join_recovery_t> (std::move (value));
    return record;
}

std::shared_ptr<const actor_join_recovery_t>
decode_actor_join_recovery_saved_work (const frozen_record_t &record)
{
    return record.join_relocation.recovery;
}

bool write_join_relocation_record (const frozen_record_t &record,
                                   service_wire::pb::FrozenRecord &header,
                                   service_wire::pb::JoinRelocationSavedWorkPayload &payload)
{
    if (record.kind != frozen_record_kind_t::join_relocation_saved_work)
        return false;
    if (!record.join_relocation.recovery)
        throw service_wire_error_t ("Actor Join saved work is missing recovery state");
    const auto &value = *record.join_relocation.recovery;
    auto &source = *header.mutable_source ()->mutable_case_1 ();
    source.set_source_node_rid (value.source_node_routing_id.data (),
                                value.source_node_routing_id.size ());
    source.set_source_node_generation (value.actor_node_generation);
    source.set_source_owner_id (value.coordinator.owner_id);
    source.set_source_owner_lease_generation (value.coordinator.lease_generation);

    auto &body = *header.mutable_body ()->mutable_join_relocation_saved_work ();
    body.mutable_relocation ()->set_high (value.relocation.high);
    body.mutable_relocation ()->set_low (value.relocation.low);
    const auto handoff = actor_join_relocation_id (value.handoff_id);
    body.mutable_handoff_id ()->set_high (handoff.high);
    body.mutable_handoff_id ()->set_low (handoff.low);
    body.mutable_operation ()->set_high (value.operation.high);
    body.mutable_operation ()->set_low (value.operation.low);
    if (value.completion_requested)
        (void) body.mutable_completion ();
    auto &descriptor = *body.mutable_payload_descriptor ();
    descriptor.set_packet_name (service_wire::CONSTANTS.joinRecoveryPacketName);
    descriptor.set_content_type (service_wire::CONSTANTS.joinRecoveryContentType);

    auto &metadata = *payload.mutable_metadata ();
    metadata.set_actor_id (value.actor_id);
    metadata.set_actor_type (value.actor_type);
    metadata.set_source_spot_id (value.source_spot_id);
    metadata.set_actor_generation (value.actor_generation);
    metadata.set_actor_authority_owner_generation (value.actor_authority_owner_generation);
    metadata.set_expected_owner_lease_generation (value.expected_owner_lease_generation);
    metadata.set_relocation_content_type (value.relocation_content_type);
    metadata.set_request_content_type (value.request_content_type);
    metadata.set_reservation_token (value.reservation_token);
    metadata.set_reserved_payload_bytes (value.reserved_payload_bytes);
    metadata.set_target_spot_id (value.target_spot_id);
    metadata.set_target_node_rid (value.target_node_routing_id.data (),
                                  value.target_node_routing_id.size ());
    metadata.set_target_node_generation (value.target_node_generation);
    metadata.set_target_spot_generation (value.target_spot_generation);
    metadata.set_target_authority_owner_generation (value.target_authority_owner_generation);
    metadata.set_target_spot_authority_owner_generation (
      value.target_spot_authority_owner_generation);
    metadata.set_actor_node_generation (value.actor_node_generation);
    auto &coordinator = *metadata.mutable_coordinator ();
    coordinator.set_coordinator_owner_id (value.coordinator.owner_id);
    coordinator.set_coordinator_lease_generation (value.coordinator.lease_generation);
    coordinator.set_coordinator_node_rid (value.coordinator.node_routing_id.data (),
                                           value.coordinator.node_routing_id.size ());
    coordinator.set_coordinator_node_generation (value.coordinator.node_generation);
    coordinator.set_expected_authority_store_version (
      value.coordinator.expected_authority_store_version);
    payload.mutable_request ()->assign (value.request.begin (), value.request.end ());
    if (!value.reply_content_type.empty ())
        payload.set_reply_content_type (value.reply_content_type);
    if (!value.reply.empty ())
        payload.set_reply (value.reply.data (), value.reply.size ());
    return true;
}

void read_join_relocation_record (frozen_record_t &record,
                                  const service_wire::pb::FrozenRecord &header,
                                  const service_wire::pb::JoinRelocationSavedWorkPayload &payload)
{
    const auto &source = header.source ().case_1 ();
    const auto &body = header.body ().join_relocation_saved_work ();
    const auto &metadata = payload.metadata ();
    const auto &coordinator = metadata.coordinator ();
    record.kind = frozen_record_kind_t::join_relocation_saved_work;
    record.join_relocation.recovery = std::make_shared<actor_join_recovery_t> (actor_join_recovery_t{
      .actor_id = metadata.actor_id (),
      .actor_type = metadata.actor_type (),
      .handoff_id = actor_join_handoff_id ({body.handoff_id ().high (), body.handoff_id ().low ()}),
      .source_spot_id = metadata.source_spot_id (),
      .source_node_routing_id = {source.source_node_rid ().begin (),
                                 source.source_node_rid ().end ()},
      .actor_generation = metadata.actor_generation (),
      .actor_authority_owner_generation = metadata.actor_authority_owner_generation (),
      .actor_node_generation = metadata.actor_node_generation (),
      .expected_owner_lease_generation = metadata.expected_owner_lease_generation (),
      .relocation = {body.relocation ().high (), body.relocation ().low ()},
      .relocation_content_type = metadata.relocation_content_type (),
      .request_content_type = metadata.request_content_type (),
      .request = {payload.request ().begin (), payload.request ().end ()},
      .reservation_token = metadata.reservation_token (),
      .reserved_payload_bytes = metadata.reserved_payload_bytes (),
      .target_spot_id = metadata.target_spot_id (),
      .target_node_routing_id = {metadata.target_node_rid ().begin (),
                                 metadata.target_node_rid ().end ()},
      .target_node_generation = metadata.target_node_generation (),
      .target_spot_generation = metadata.target_spot_generation (),
      .target_authority_owner_generation = metadata.target_authority_owner_generation (),
      .target_spot_authority_owner_generation = metadata.target_spot_authority_owner_generation (),
      .coordinator = {coordinator.coordinator_owner_id (),
                      coordinator.coordinator_lease_generation (),
                      {coordinator.coordinator_node_rid ().begin (),
                       coordinator.coordinator_node_rid ().end ()},
                      coordinator.coordinator_node_generation (),
                      coordinator.expected_authority_store_version ()},
      .operation = {body.operation ().high (), body.operation ().low ()},
      .completion_requested = body.has_completion (),
      .reply_content_type = payload.reply_content_type (),
      .reply = {payload.reply ().begin (), payload.reply ().end ()}});
}

} // namespace zlink::framework::runtime::protocol
