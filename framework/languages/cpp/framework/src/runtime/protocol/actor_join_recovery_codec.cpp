/* SPDX-License-Identifier: Elastic-2.0 */

#include <google/protobuf/util/message_differencer.h>

#include "runtime/protocol/actor_join_recovery_record.hpp"
#include "service_wire_validator.generated.hpp"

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
    return compact_uuid (relocation_text (relocation));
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

bool operator== (const actor_join_recovery_record_t &left,
                 const actor_join_recovery_record_t &right)
{
    using google::protobuf::util::MessageDifferencer;
    return MessageDifferencer::Equals (left.header, right.header)
           && MessageDifferencer::Equals (left.payload, right.payload);
}

bool operator== (const join_relocation_saved_work_t &left,
                 const join_relocation_saved_work_t &right)
{
    return left.recovery == right.recovery
           || (left.recovery && right.recovery && *left.recovery == *right.recovery);
}

actor_join_recovery_record_t
make_actor_join_recovery_record (const relocation_id_t &relocation,
                                 const relocation_id_t &handoff,
                                 const wire_operation_id_t &operation,
                                 bool completion_requested,
                                 const request_source_fence_t &source,
                                 const relocation_coordinator_fence_t &coordinator)
{
    actor_join_recovery_record_t record;
    auto &origin = *record.header.mutable_source ()->mutable_case_1 ();
    origin.set_source_node_rid (source.node_routing_id.data (), source.node_routing_id.size ());
    origin.set_source_node_generation (source.node_generation);
    origin.set_source_owner_id (source.owner_id);
    origin.set_source_owner_lease_generation (source.lease_generation);
    auto &body = *record.header.mutable_body ()->mutable_join_relocation_saved_work ();
    body.mutable_relocation ()->set_high (relocation.high);
    body.mutable_relocation ()->set_low (relocation.low);
    body.mutable_handoff_id ()->set_high (handoff.high);
    body.mutable_handoff_id ()->set_low (handoff.low);
    body.mutable_operation ()->set_high (operation.high);
    body.mutable_operation ()->set_low (operation.low);
    if (completion_requested)
        (void) body.mutable_completion ();
    auto &descriptor = *body.mutable_payload_descriptor ();
    descriptor.set_packet_name (service_wire::CONSTANTS.joinRecoveryPacketName);
    descriptor.set_content_type (service_wire::CONSTANTS.joinRecoveryContentType);

    auto &target = *record.payload.mutable_metadata ()->mutable_coordinator ();
    target.set_coordinator_owner_id (coordinator.owner_id);
    target.set_coordinator_lease_generation (coordinator.lease_generation);
    target.set_coordinator_node_rid (coordinator.node_routing_id.data (),
                                     coordinator.node_routing_id.size ());
    target.set_coordinator_node_generation (coordinator.node_generation);
    target.set_expected_authority_store_version (coordinator.expected_authority_store_version);
    return record;
}

frozen_record_t encode_actor_join_recovery_saved_work (actor_join_recovery_record_t value)
{
    frozen_record_t record;
    record.kind = frozen_record_kind_t::join_relocation_saved_work;
    record.join_relocation.recovery =
      std::make_shared<actor_join_recovery_record_t> (std::move (value));
    return record;
}

std::shared_ptr<const actor_join_recovery_record_t>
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
    header.CopyFrom (value.header);
    payload.CopyFrom (value.payload);
    return true;
}

void read_join_relocation_record (frozen_record_t &record,
                                  const service_wire::pb::FrozenRecord &header,
                                  const service_wire::pb::JoinRelocationSavedWorkPayload &payload)
{
    record = encode_actor_join_recovery_saved_work ({header, payload});
}

} // namespace zlink::framework::runtime::protocol
