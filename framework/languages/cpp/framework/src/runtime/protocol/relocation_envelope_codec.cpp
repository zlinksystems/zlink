/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/service_enum_mapping.hpp"
#include "runtime/protocol/relocation_envelope_codec.hpp"

#include "runtime/protocol/actor_join_recovery_record.hpp"
#include "runtime/protocol/instance_spot_service_record.hpp"
#include "runtime/protocol/relocation_stream_record.hpp"

#include <zlink/framework/detail/crc32c.hpp>

#include <algorithm>
#include <google/protobuf/util/message_differencer.h>
#include <google/protobuf/io/coded_stream.h>
#include <charconv>
#include <set>
#include <string_view>
#include <utility>

namespace zlink::framework::runtime::protocol
{
namespace pb = service_wire::pb;

void write_relocation_object (const relocation_object_t &object, pb::RelocationObjectIdentity &wire)
{
    switch (object.kind) {
        case relocation_object_kind_t::actor: {
            auto &value = *wire.mutable_case_1 ();
            value.set_actor_id (object.object_id);
            value.set_actor_object_generation (object.object_generation);
            value.set_expected_authority_owner_generation (object.expected_authority_owner_generation);
            break;
        }
        case relocation_object_kind_t::user_spot: {
            auto &value = *wire.mutable_case_2 ();
            value.set_spot_id (object.object_id);
            value.set_spot_object_generation (object.object_generation);
            value.set_expected_authority_owner_generation (object.expected_authority_owner_generation);
            break;
        }
        case relocation_object_kind_t::instance_spot: {
            auto &value = *wire.mutable_case_3 ();
            value.set_instance_type (object.stable_type);
            value.set_spot_id (object.object_id);
            value.set_object_generation (object.object_generation);
            break;
        }
    }
}

bool operator== (const frozen_control_body_t &left, const frozen_control_body_t &right)
{
    return left.record == right.record
           || (left.record && right.record
               && google::protobuf::util::MessageDifferencer::Equals (*left.record, *right.record));
}

relocation_object_t read_relocation_object (const pb::RelocationObjectIdentity &wire)
{
    switch (wire.selected_case_case ()) {
        case pb::RelocationObjectIdentity::kCase1: {
            const auto &value = wire.case_1 ();
            return {relocation_object_kind_t::actor, {}, value.actor_id (),
                    value.actor_object_generation (), value.expected_authority_owner_generation ()};
        }
        case pb::RelocationObjectIdentity::kCase2: {
            const auto &value = wire.case_2 ();
            return {relocation_object_kind_t::user_spot, {}, value.spot_id (),
                    value.spot_object_generation (), value.expected_authority_owner_generation ()};
        }
        case pb::RelocationObjectIdentity::kCase3: {
            const auto &value = wire.case_3 ();
            return {relocation_object_kind_t::instance_spot, value.instance_type (), value.spot_id (),
                    value.object_generation (), {}};
        }
        default:
            throw service_wire_error_t ("missing relocation object");
    }
}

namespace
{
template <typename Source>
void write_source_fence (const request_source_fence_t &source, Source &wire)
{
    wire.set_source_node_rid (source.node_routing_id.data (), source.node_routing_id.size ());
    wire.set_source_node_generation (source.node_generation);
    wire.set_source_owner_id (source.owner_id);
    wire.set_source_owner_lease_generation (source.lease_generation);
}

template <typename Source>
request_source_fence_t read_source_fence (const Source &source)
{
    return {source.source_owner_id (), source.source_owner_lease_generation (),
            {source.source_node_rid ().begin (), source.source_node_rid ().end ()},
            source.source_node_generation ()};
}

void write_source (const frozen_record_t &record, pb::FrozenSourceIdentity &wire)
{
    switch (record.source_kind) {
        case frozen_source_kind_t::node:
            write_source_fence (record.source, *wire.mutable_case_1 ());
            break;
        case frozen_source_kind_t::spot: {
            auto &source = *wire.mutable_case_2 ();
            write_source_fence (record.source, source);
            source.set_source_spot_id (record.source_spot_id.value ());
            break;
        }
        case frozen_source_kind_t::actor: {
            auto &source = *wire.mutable_case_3 ();
            write_source_fence (record.source, source);
            source.set_source_actor_id (record.source_actor.value ().first);
            source.set_source_actor_object_generation (record.source_actor->second);
            break;
        }
        case frozen_source_kind_t::bound_session: {
            auto &source = *wire.mutable_case_4 ();
            write_source_fence (record.source, source);
            source.set_source_actor_id (record.source_actor.value ().first);
            source.set_source_actor_object_generation (record.source_actor->second);
            const auto &session = record.source_session_routing_id.value ();
            source.set_source_session_rid (session.data (), session.size ());
            source.set_source_binding_generation (record.source_binding_generation);
            source.set_source_session_sequence (record.source_session_sequence);
            break;
        }
    }
}

void read_source (const pb::FrozenSourceIdentity &wire, frozen_record_t &record)
{
    switch (wire.selected_case_case ()) {
        case pb::FrozenSourceIdentity::kCase1:
            record.source_kind = frozen_source_kind_t::node;
            record.source = read_source_fence (wire.case_1 ());
            break;
        case pb::FrozenSourceIdentity::kCase2:
            record.source_kind = frozen_source_kind_t::spot;
            record.source = read_source_fence (wire.case_2 ());
            record.source_spot_id = wire.case_2 ().source_spot_id ();
            break;
        case pb::FrozenSourceIdentity::kCase3: {
            const auto &source = wire.case_3 ();
            record.source_kind = frozen_source_kind_t::actor;
            record.source = read_source_fence (source);
            record.source_actor.emplace (source.source_actor_id (),
                                         source.source_actor_object_generation ());
            break;
        }
        case pb::FrozenSourceIdentity::kCase4: {
            const auto &source = wire.case_4 ();
            record.source_kind = frozen_source_kind_t::bound_session;
            record.source = read_source_fence (source);
            record.source_actor.emplace (source.source_actor_id (),
                                         source.source_actor_object_generation ());
            record.source_session_routing_id.emplace (source.source_session_rid ().begin (),
                                                      source.source_session_rid ().end ());
            record.source_binding_generation = source.source_binding_generation ();
            record.source_session_sequence = source.source_session_sequence ();
            break;
        }
        default:
            throw service_wire_error_t ("missing frozen source");
    }
}

template <typename Target>
void write_target_fence (const frozen_target_identity_t &target, Target &wire)
{
    wire.set_target_node_rid (target.target_node_routing_id.data (),
                              target.target_node_routing_id.size ());
    wire.set_target_node_generation (target.target_node_generation);
    wire.set_expected_authority_owner_generation (target.authority_owner_generation);
    wire.set_expected_owner_lease_generation (target.owner_lease_generation);
}

template <typename Target>
frozen_target_identity_t read_target_fence (relocation_object_kind_t kind, std::string id,
                                           std::uint64_t generation, const Target &wire)
{
    return {kind, std::move (id), generation,
            {wire.target_node_rid ().begin (), wire.target_node_rid ().end ()},
            wire.target_node_generation (), wire.expected_authority_owner_generation (),
            wire.expected_owner_lease_generation ()};
}

void write_metadata (const frozen_record_t &record, pb::FrozenRecord &wire)
{
    auto add = [&] (std::string_view key, const std::string &value) {
        auto &entry = *wire.mutable_metadata ()->add_items ();
        entry.set_key (key.data (), key.size ());
        entry.set_value (value);
    };
    for (const auto &entry : record.instance_metadata)
        add (entry.key, entry.value);
    if (record.message_follow_hop_count != 0)
        add (message_follow_hop_count_metadata_key, std::to_string (record.message_follow_hop_count));
    if (wire.has_metadata ()) {
        auto *items = wire.mutable_metadata ()->mutable_items ();
        std::sort (items->begin (), items->end (), [] (const auto &left, const auto &right) {
            return left.key () < right.key ();
        });
    }
}

void read_metadata (const pb::MetadataFrame &wire, frozen_record_t &record)
{
    record.has_metadata = !wire.items ().empty ();
    for (const auto &entry : wire.items ()) {
        if (entry.key () == message_follow_hop_count_metadata_key) {
            unsigned int hop = 0;
            const auto value = std::string_view (entry.value ());
            const auto end = value.data () + value.size ();
            const auto parsed = std::from_chars (value.data (), end, hop);
            if (parsed.ec != std::errc{} || parsed.ptr != end
                || hop > service_wire::BOUNDS.messageFollowHopCount)
                throw service_wire_error_t ("invalid frozen Message Follow hop count");
            record.message_follow_hop_count = static_cast<std::uint8_t> (hop);
        } else {
            record.instance_metadata.push_back ({entry.key (), entry.value ()});
        }
    }
}

void write_reply_route (const frozen_record_t &record, pb::FrozenReplyRoute &wire)
{
    const auto id = *record.reply_route_id;
    switch (record.operation_kind) {
        case pb::MESH_OPERATION_KIND_NODE_REQUEST:
            wire.mutable_case_1 ()->set_reply_route_id (id);
            break;
        case pb::MESH_OPERATION_KIND_CHANNEL_REQUEST:
            wire.mutable_case_2 ()->set_reply_route_id (id);
            break;
        case pb::MESH_OPERATION_KIND_SPOT_REQUEST:
            wire.mutable_case_3 ()->set_reply_route_id (id);
            break;
        case pb::MESH_OPERATION_KIND_ACTOR_REQUEST:
            wire.mutable_case_4 ()->set_reply_route_id (id);
            break;
        case pb::MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST:
            wire.mutable_case_5 ()->set_reply_route_id (id);
            break;
        default:
            throw service_wire_error_t ("frozen reply route has no request kind");
    }
}

std::optional<std::uint64_t> read_reply_route (const pb::FrozenReplyRoute &wire)
{
    switch (wire.selected_case_case ()) {
        case pb::FrozenReplyRoute::kCase1:
            return wire.case_1 ().reply_route_id ();
        case pb::FrozenReplyRoute::kCase2:
            return wire.case_2 ().reply_route_id ();
        case pb::FrozenReplyRoute::kCase3:
            return wire.case_3 ().reply_route_id ();
        case pb::FrozenReplyRoute::kCase4:
            return wire.case_4 ().reply_route_id ();
        case pb::FrozenReplyRoute::kCase5:
            return wire.case_5 ().reply_route_id ();
        default:
            return std::nullopt;
    }
}

frozen_record_kind_t frozen_kind (pb::FrozenRecordBody::SelectedCaseCase selected)
{
    switch (selected) {
        case pb::FrozenRecordBody::kCase1:
            return frozen_record_kind_t::node_send;
        case pb::FrozenRecordBody::kCase2:
            return frozen_record_kind_t::node_request;
        case pb::FrozenRecordBody::kCase3:
            return frozen_record_kind_t::channel_send;
        case pb::FrozenRecordBody::kCase4:
            return frozen_record_kind_t::channel_request;
        case pb::FrozenRecordBody::kCase5:
            return frozen_record_kind_t::spot_send;
        case pb::FrozenRecordBody::kCase6:
            return frozen_record_kind_t::spot_request;
        case pb::FrozenRecordBody::kCase7:
            return frozen_record_kind_t::spot_multicast;
        case pb::FrozenRecordBody::kCase8:
            return frozen_record_kind_t::spot_control;
        case pb::FrozenRecordBody::kCase9:
            return frozen_record_kind_t::actor_send;
        case pb::FrozenRecordBody::kCase10:
            return frozen_record_kind_t::actor_request;
        case pb::FrozenRecordBody::kCase11:
            return frozen_record_kind_t::completion;
        case pb::FrozenRecordBody::kCase12:
            return frozen_record_kind_t::send_ready;
        case pb::FrozenRecordBody::kCase13:
            return frozen_record_kind_t::relocation_control;
        case pb::FrozenRecordBody::kCase14:
            return frozen_record_kind_t::instance_spot_activation;
        case pb::FrozenRecordBody::kJoinRelocationSavedWork:
            return frozen_record_kind_t::join_relocation_saved_work;
        default:
            throw service_wire_error_t ("missing frozen record body");
    }
}

pb::PayloadDescriptor *write_saved_body (const frozen_record_t &record, pb::FrozenRecordBody &wire)
{
    const auto write_spot = [&] (auto &body) -> pb::PayloadDescriptor * {
        const auto &target = record.target.value ();
        auto &spot = *body.mutable_target_spot ();
        write_target_fence (target, spot);
        spot.set_spot_id (target.object_id);
        spot.set_spot_object_generation (target.object_generation);
        return body.mutable_payload_descriptor ();
    };
    const auto write_actor = [&] (auto &body) -> pb::PayloadDescriptor * {
        const auto &target = record.target.value ();
        auto &actor = *body.mutable_target_actor ();
        write_target_fence (target, actor);
        actor.set_actor_id (target.object_id);
        actor.set_actor_object_generation (target.object_generation);
        return body.mutable_payload_descriptor ();
    };
    switch (record.kind) {
        case frozen_record_kind_t::node_send:
            return wire.mutable_case_1 ()->mutable_payload_descriptor ();
        case frozen_record_kind_t::node_request:
            return wire.mutable_case_2 ()->mutable_payload_descriptor ();
        case frozen_record_kind_t::channel_send: {
            auto &body = *wire.mutable_case_3 ();
            body.set_channel_name (record.channel_name);
            return body.mutable_payload_descriptor ();
        }
        case frozen_record_kind_t::channel_request: {
            auto &body = *wire.mutable_case_4 ();
            body.set_channel_name (record.channel_name);
            return body.mutable_payload_descriptor ();
        }
        case frozen_record_kind_t::spot_multicast: {
            auto &body = *wire.mutable_case_7 ();
            body.set_channel_name (record.channel_name);
            body.set_topic (record.topic);
            return body.mutable_payload_descriptor ();
        }
        case frozen_record_kind_t::completion: {
            auto &body = *wire.mutable_case_11 ();
            body.set_terminal_result (wire_enum::encode (static_cast<request_terminal_result> (record.terminal_result), wire_enum::terminal_results));
            if (record.failure_code != 0)
                body.set_failure_code (wire_enum::encode (static_cast<framework_error_code> (record.failure_code), wire_enum::failure_codes));
            return record.application ? body.mutable_payload_descriptor () : nullptr;
        }
        case frozen_record_kind_t::spot_control:
        case frozen_record_kind_t::send_ready:
        case frozen_record_kind_t::relocation_control:
            if (!record.control_body.record
                || frozen_kind (record.control_body.record->selected_case_case ()) != record.kind)
                throw service_wire_error_t ("invalid frozen infrastructure body");
            wire.CopyFrom (*record.control_body.record);
            return nullptr;
        case frozen_record_kind_t::spot_send:
            return write_spot (*wire.mutable_case_5 ());
        case frozen_record_kind_t::spot_request:
            return write_spot (*wire.mutable_case_6 ());
        case frozen_record_kind_t::actor_send:
            return write_actor (*wire.mutable_case_9 ());
        case frozen_record_kind_t::actor_request:
            return write_actor (*wire.mutable_case_10 ());
        case frozen_record_kind_t::instance_spot_activation: {
            auto &body = *wire.mutable_case_14 ();
            const auto &route = record.instance_route.value ();
            instance_spot_wire::write_instance_route (route.target, *body.mutable_route ());
            body.set_source_node_generation (route.source_node_generation);
            body.set_operation_kind (record.operation_kind == pb::MESH_OPERATION_KIND_UNSPECIFIED ? pb::INSTANCE_OPERATION_KIND_SEND
                                                                 : pb::INSTANCE_OPERATION_KIND_REQUEST);
            return body.mutable_payload_descriptor ();
        }
        default:
            throw service_wire_error_t ("unsupported frozen application record");
    }
}

const pb::PayloadDescriptor *read_saved_body (const pb::FrozenRecordBody &wire, frozen_record_t &record)
{
    const auto read_spot = [&] (const auto &body) -> const pb::PayloadDescriptor * {
        const auto &spot = body.target_spot ();
        record.target = read_target_fence (relocation_object_kind_t::user_spot, spot.spot_id (),
                                           spot.spot_object_generation (), spot);
        return &body.payload_descriptor ();
    };
    const auto read_actor = [&] (const auto &body) -> const pb::PayloadDescriptor * {
        const auto &actor = body.target_actor ();
        record.target = read_target_fence (relocation_object_kind_t::actor, actor.actor_id (),
                                           actor.actor_object_generation (), actor);
        return &body.payload_descriptor ();
    };
    switch (wire.selected_case_case ()) {
        case pb::FrozenRecordBody::kCase1:
            return &wire.case_1 ().payload_descriptor ();
        case pb::FrozenRecordBody::kCase2:
            return &wire.case_2 ().payload_descriptor ();
        case pb::FrozenRecordBody::kCase3:
            record.channel_name = wire.case_3 ().channel_name ();
            return &wire.case_3 ().payload_descriptor ();
        case pb::FrozenRecordBody::kCase4:
            record.channel_name = wire.case_4 ().channel_name ();
            return &wire.case_4 ().payload_descriptor ();
        case pb::FrozenRecordBody::kCase7:
            record.channel_name = wire.case_7 ().channel_name ();
            record.topic = wire.case_7 ().topic ();
            return &wire.case_7 ().payload_descriptor ();
        case pb::FrozenRecordBody::kCase11: {
            const auto &body = wire.case_11 ();
            record.terminal_result = static_cast<std::uint32_t> (wire_enum::decode (body.terminal_result (), wire_enum::terminal_results));
            if (body.has_failure_code ())
                record.failure_code = static_cast<std::uint32_t> (wire_enum::decode (body.failure_code (), wire_enum::failure_codes));
            return body.has_payload_descriptor () ? &body.payload_descriptor () : nullptr;
        }
        case pb::FrozenRecordBody::kCase8:
        case pb::FrozenRecordBody::kCase12:
        case pb::FrozenRecordBody::kCase13:
            record.control_body.record = std::make_shared<const pb::FrozenRecordBody> (wire);
            return nullptr;
        case pb::FrozenRecordBody::kCase5:
            return read_spot (wire.case_5 ());
        case pb::FrozenRecordBody::kCase6:
            return read_spot (wire.case_6 ());
        case pb::FrozenRecordBody::kCase9:
            return read_actor (wire.case_9 ());
        case pb::FrozenRecordBody::kCase10:
            return read_actor (wire.case_10 ());
        case pb::FrozenRecordBody::kCase14: {
            const auto &body = wire.case_14 ();
            record.instance_route = frozen_instance_spot_route_t{
              instance_spot_wire::read_instance_route (body.route ()), body.source_node_generation ()};
            const auto &target = record.instance_route->target;
            if (target.authority_owner_generation != 0)
                record.target = frozen_target_identity_t{
                  relocation_object_kind_t::instance_spot, target.spot_id, target.object_generation,
                  target.target_node_routing_id, target.target_node_generation,
                  target.authority_owner_generation, target.owner_lease_generation};
            return &body.payload_descriptor ();
        }
        default:
            throw service_wire_error_t ("unsupported frozen application record");
    }
}

bool write_frozen_header (const frozen_record_t &record, pb::FrozenRecord &wire,
                          pb::JoinRelocationSavedWorkPayload &attachment)
{
    if (write_join_relocation_record (record, wire, attachment))
        return true;

    write_source (record, *wire.mutable_source ());
    write_metadata (record, wire);
    if (record.operation_kind != pb::MESH_OPERATION_KIND_UNSPECIFIED)
        wire.set_operation_kind (record.operation_kind);
    if (record.operation.high != 0 || record.operation.low != 0) {
        auto &operation = *wire.mutable_operation_id ();
        operation.set_high (record.operation.high);
        operation.set_low (record.operation.low);
    }
    if (record.reply_route_id)
        write_reply_route (record, *wire.mutable_reply_route ());
    if (auto *descriptor = write_saved_body (record, *wire.mutable_body ())) {
        const auto &payload = record.application.value ();
        descriptor->set_packet_name (payload.packet_name ());
        descriptor->set_content_type (payload.content_type ());
    }
    return false;
}

void require_valid (const service_wire::ValidationResult &error)
{
    if (error)
        throw service_wire_error_t (std::string (error->rule) + ": "
                                    + std::string (error->field.view ()));
}

void validate_references (const relocation_envelope_t &envelope)
{
    const auto has_participant = [&] (std::uint64_t id) {
        return std::ranges::binary_search (
          envelope.application_states, id, {},
          &relocation_envelope_application_state_t::participant_id);
    };
    std::set<std::pair<std::uint64_t, std::string_view>> timers;
    for (const auto &registration : envelope.timer_registrations) {
        if (!has_participant (registration.participant_id))
            throw service_wire_error_t ("Relocation timer refers to an unknown participant");
        timers.emplace (registration.participant_id, registration.name);
    }
    for (const auto &tick : envelope.pending_timer_ticks)
        if (!timers.contains ({tick.participant_id, tick.timer_name}))
            throw service_wire_error_t ("Relocation tick refers to an unknown timer");
    for (const auto &work : envelope.saved_work)
        if (!has_participant (work.participant_id))
            throw service_wire_error_t ("Relocation saved work refers to an unknown participant");
    for (const auto &binding : envelope.session_bindings)
        if (!has_participant (binding.participant_id))
            throw service_wire_error_t ("Relocation binding refers to an unknown participant");
}

constexpr std::pair<std::uint8_t, pb::TimerOverrunPolicyKind> timer_overrun_policies[]{
  {1, pb::TIMER_OVERRUN_POLICY_KIND_SKIP_LATE_TICKS},
  {2, pb::TIMER_OVERRUN_POLICY_KIND_CATCH_UP_BOUNDED},
  {3, pb::TIMER_OVERRUN_POLICY_KIND_DELAY_NEXT_TICK}
};

std::span<const std::uint8_t>
append_record (std::vector<std::uint8_t> &stream, pb::RelocationRecordHeader &header,
               std::span<const std::uint8_t> payload = {})
{
    using google::protobuf::io::CodedOutputStream;
    header.set_payload_length (payload.size ());
    require_valid (service_wire::validate (header));
    // The generated validator validates the typed header. The stream bounds apply
    // to the serialized header and cumulative frame extent.
    const auto serialized_size = header.ByteSizeLong ();
    if (serialized_size > service_wire::BOUNDS.relocationRecordHeaderBytes)
        throw service_wire_error_t ("Relocation header exceeds the wire bound");
    const auto header_size = static_cast<std::uint32_t> (serialized_size);
    const auto prefix_size = CodedOutputStream::VarintSize32 (header_size);
    const auto next_size = stream.size () + prefix_size + header_size + payload.size ();
    if (next_size > service_wire::BOUNDS.relocationEnvelopeBytes)
        throw service_wire_error_t ("Relocation stream exceeds the wire bound");
    const auto offset = stream.size ();
    stream.resize (offset + prefix_size + header_size);
    auto *wire = CodedOutputStream::WriteVarint32ToArray (header_size, stream.data () + offset);
    if (!header.SerializeToArray (wire, static_cast<int> (header_size)))
        throw service_wire_error_t ("cannot serialize relocation stream header");
    stream.insert (stream.end (), payload.begin (), payload.end ());
    return std::span<const std::uint8_t> (stream).subspan (offset);
}

} // namespace

std::vector<std::uint8_t>
write_frozen_service_record (const frozen_record_t &record, pb::FrozenRecord &wire)
{
    pb::JoinRelocationSavedWorkPayload attachment;
    if (!write_frozen_header (record, wire, attachment))
        return record.application ? encode_raw_application_payload (*record.application)
                                  : std::vector<std::uint8_t>{};
    std::vector<std::uint8_t> payload (attachment.ByteSizeLong ());
    if (!attachment.SerializeToArray (payload.data (), static_cast<int> (payload.size ())))
        throw service_wire_error_t ("cannot serialize saved Join relocation attachment");
    return payload;
}

frozen_record_t read_frozen_service_record (const pb::FrozenRecord &wire,
                                            std::span<const std::uint8_t> payload,
                                            const pb::JoinRelocationSavedWorkPayload *attachment,
                                            const zlink::message_t *payload_frame)
{
    frozen_record_t record;
    if (wire.body ().has_join_relocation_saved_work ()) {
        if (!attachment)
            throw service_wire_error_t ("saved Join relocation attachment is missing");
        read_join_relocation_record (record, wire, *attachment);
        return record;
    }
    record.kind = frozen_kind (wire.body ().selected_case_case ());
    read_source (wire.source (), record);
    read_metadata (wire.metadata (), record);
    if (wire.has_operation_kind ())
        record.operation_kind = wire.operation_kind ();
    record.operation = {wire.operation_id ().high (), wire.operation_id ().low ()};
    record.reply_route_id = read_reply_route (wire.reply_route ());
    if (const auto *descriptor = read_saved_body (wire.body (), record)) {
        if (payload_frame)
            record.application = application_payload_t::from_service_frame (
              descriptor->packet_name (), descriptor->content_type (), payload_frame->copy ());
        else
            record.application.emplace (descriptor->packet_name (), descriptor->content_type (),
                                        std::vector<std::uint8_t> (payload.begin (), payload.end ()));
    }
    return record;
}

bool operator== (const stored_frozen_record_t &left, const stored_frozen_record_t &right)
{
    return left.payload == right.payload
           && google::protobuf::util::MessageDifferencer::Equals (left.record, right.record);
}

stored_frozen_record_t freeze_saved_record (const frozen_record_t &record)
{
    stored_frozen_record_t saved;
    pb::JoinRelocationSavedWorkPayload attachment;
    if (write_frozen_header (record, saved.record, attachment)) {
        require_valid (service_wire::validate (attachment));
        if (attachment.metadata ().ByteSizeLong () > service_wire::BOUNDS.joinRelocationMetadataBytes)
            throw service_wire_error_t ("Join relocation metadata exceeds the wire bound");
        const auto bytes = attachment.SerializeAsString ();
        saved.payload.assign (bytes.begin (), bytes.end ());
        saved.join_attachment.emplace (std::move (attachment));
    } else if (record.application) {
        saved.payload = encode_raw_application_payload (*record.application);
    }
    return saved;
}

frozen_record_t project_saved_record (const stored_frozen_record_t &saved)
{
    return read_frozen_service_record (saved.record, saved.payload,
                                      saved.join_attachment ? &*saved.join_attachment : nullptr);
}

namespace
{
template <typename Consumer>
auto read_saved_record (std::span<const std::uint8_t> bytes, Consumer &&consume)
{
    if (bytes.size () > service_wire::BOUNDS.relocationEnvelopeBytes)
        throw service_wire_error_t ("Saved turn exceeds the relocation wire bound");
    google::protobuf::io::CodedInputStream input (bytes.data (), static_cast<int> (bytes.size ()));
    int size = 0;
    // This saved-turn representation carries one frame. The generated stream
    // validator requires a Root first.
    if (!input.ReadVarintSizeAsInt (&size)
        || static_cast<std::uint64_t> (size) > service_wire::BOUNDS.relocationRecordHeaderBytes)
        throw service_wire_error_t ("invalid saved turn header length");
    bytes = bytes.subspan (input.CurrentPosition ());
    pb::RelocationRecordHeader header;
    if (static_cast<std::size_t> (size) > bytes.size ()
        || !header.ParseFromArray (bytes.data (), size) || !header.has_saved_work ())
        throw service_wire_error_t ("expected saved turn header");
    const auto payload = bytes.subspan (size);
    service_wire::RelocationAttachment attachment;
    require_valid (service_wire::validate_relocation_record_payload (
      header, std::as_bytes (payload), attachment));
    return std::forward<Consumer> (consume) (
      *header.mutable_saved_work ()->mutable_record (), payload,
      std::get_if<pb::JoinRelocationSavedWorkPayload> (&attachment));
}
} // namespace

stored_frozen_record_t decode_saved_record (std::span<const std::uint8_t> bytes)
{
    return read_saved_record (bytes, [] (pb::FrozenRecord &record, auto payload, auto *join) {
        stored_frozen_record_t saved{std::move (record), {payload.begin (), payload.end ()},
                                    std::nullopt};
        if (join)
            saved.join_attachment.emplace (std::move (*join));
        return saved;
    });
}

frozen_record_t decode_frozen_record (std::span<const std::uint8_t> bytes)
{
    auto record = read_saved_record (bytes, [] (const pb::FrozenRecord &wire, auto payload,
                                                const auto *join) {
        return read_frozen_service_record (wire, payload, join);
    });
    record.canonical_bytes.assign (bytes.begin (), bytes.end ());
    return record;
}

std::vector<std::uint8_t> encode_relocation_envelope (const relocation_envelope_t &envelope,
                                                      std::uint32_t *checksum)
{
    validate_references (envelope);
    std::vector<std::uint8_t> stream;
    zlink::framework::detail::crc32c_accumulator_t crc;
    const auto accumulate = [&] (std::span<const std::uint8_t> record_bytes) {
        if (checksum)
            crc.update (record_bytes);
    };
    pb::RelocationRecordHeader header;
    auto &root = *header.mutable_root ();
    root.mutable_relocation ()->set_high (envelope.relocation.high);
    root.mutable_relocation ()->set_low (envelope.relocation.low);
    write_relocation_object (envelope.object, *root.mutable_object ());
    root.set_application_version (envelope.application_version);
    accumulate (append_record (stream, header));

    for (const auto &state : envelope.application_states) {
        header.Clear ();
        auto &value = *header.mutable_application_state ();
        value.set_participant_id (state.participant_id);
        if (state.has_state)
            (void) value.mutable_application_state ();
        accumulate (append_record (stream, header, state.state));
    }
    for (const auto &work : envelope.saved_work) {
        header.Clear ();
        auto &value = *header.mutable_saved_work ();
        value.set_participant_id (work.participant_id);
        value.set_order (work.order);
        value.mutable_record ()->CopyFrom (work.record.record);
        accumulate (append_record (stream, header, work.record.payload));
    }
    for (const auto &timer : envelope.timer_registrations) {
        header.Clear ();
        auto &value = *header.mutable_timer_registration ();
        value.set_participant_id (timer.participant_id);
        value.set_name (timer.name);
        value.set_handler_type (timer.handler_type);
        value.set_period_milliseconds (timer.period_milliseconds);
        value.set_overrun_policy (wire_enum::encode (timer.overrun_policy, timer_overrun_policies));
        value.set_max_catch_up_ticks (timer.max_catch_up_ticks);
        value.set_stop_on_unhandled_exception (timer.stop_on_unhandled_exception);
        value.set_last_completed_delivery_index (timer.last_completed_delivery_index);
        value.set_last_completed_scheduled_index (timer.last_completed_scheduled_index);
        value.set_next_scheduled_at_unix_milliseconds (timer.next_scheduled_at_unix_milliseconds);
        accumulate (append_record (stream, header));
    }
    for (const auto &tick : envelope.pending_timer_ticks) {
        header.Clear ();
        auto &value = *header.mutable_pending_timer_tick ();
        value.set_participant_id (tick.participant_id);
        value.set_order (tick.order);
        value.set_timer_name (tick.timer_name);
        value.set_delivery_index (tick.delivery_index);
        value.set_scheduled_index (tick.scheduled_index);
        value.set_scheduled_at_unix_milliseconds (tick.scheduled_at_unix_milliseconds);
        value.set_skipped_ticks (tick.skipped_ticks);
        accumulate (append_record (stream, header));
    }
    for (const auto &binding : envelope.session_bindings) {
        header.Clear ();
        auto &value = *header.mutable_session_binding ();
        value.set_participant_id (binding.participant_id);
        value.set_session_owner_node_rid (binding.session_owner_node_rid.data (),
                                          binding.session_owner_node_rid.size ());
        value.set_session_owner_node_generation (binding.session_owner_node_generation);
        value.set_session_owner_id (binding.session_owner_id);
        value.set_session_owner_lease_generation (binding.session_owner_lease_generation);
        value.set_session_rid (binding.session_rid.data (), binding.session_rid.size ());
        value.set_binding_generation (binding.binding_generation);
        accumulate (append_record (stream, header));
    }

    if (checksum)
        *checksum = crc.value ();
    return stream;
}

struct relocation_stream_reader_t::state_t
{
    state_t (std::size_t length, std::uint32_t crc) :
        validator ({.declaredBytes = length, .expectedCrc32c = crc,
                    .onRecord = consume, .userData = this})
    {
    }

    static void consume (void *context, const pb::RelocationRecordHeader &header,
                         service_wire::ByteView payload, const service_wire::RelocationAttachment &attachment)
    {
        auto &envelope = static_cast<state_t *> (context)->envelope;
        const std::span bytes{reinterpret_cast<const std::uint8_t *> (payload.data ()), payload.size ()};
        switch (header.record_case ()) {
            case pb::RelocationRecordHeader::kRoot: {
                const auto &value = header.root ();
                envelope.relocation = {value.relocation ().high (), value.relocation ().low ()};
                envelope.object = read_relocation_object (value.object ());
                envelope.application_version = value.application_version ();
                break;
            }
            case pb::RelocationRecordHeader::kApplicationState: {
                const auto &value = header.application_state ();
                envelope.application_states.push_back (
                  {value.participant_id (), value.has_application_state (), {bytes.begin (), bytes.end ()}});
                break;
            }
            case pb::RelocationRecordHeader::kSavedWork: {
                const auto &value = header.saved_work ();
                stored_frozen_record_t saved{value.record (), {bytes.begin (), bytes.end ()},
                                            std::nullopt};
                if (const auto *join = std::get_if<pb::JoinRelocationSavedWorkPayload> (&attachment))
                    saved.join_attachment.emplace (*join);
                envelope.saved_work.push_back (
                  {value.participant_id (), value.order (), std::move (saved)});
                break;
            }
            case pb::RelocationRecordHeader::kTimerRegistration: {
                const auto &value = header.timer_registration ();
                envelope.timer_registrations.push_back (
                  {value.participant_id (), value.name (), value.handler_type (), value.period_milliseconds (),
                   wire_enum::decode (value.overrun_policy (), timer_overrun_policies), value.max_catch_up_ticks (),
                   value.stop_on_unhandled_exception (), value.last_completed_delivery_index (),
                   value.last_completed_scheduled_index (), value.next_scheduled_at_unix_milliseconds ()});
                break;
            }
            case pb::RelocationRecordHeader::kPendingTimerTick: {
                const auto &value = header.pending_timer_tick ();
                envelope.pending_timer_ticks.push_back (
                  {value.participant_id (), value.order (), value.timer_name (), value.delivery_index (),
                   value.scheduled_index (), value.scheduled_at_unix_milliseconds (), value.skipped_ticks ()});
                break;
            }
            case pb::RelocationRecordHeader::kSessionBinding: {
                const auto &value = header.session_binding ();
                envelope.session_bindings.push_back (
                  {value.participant_id (),
                   {value.session_owner_node_rid ().begin (), value.session_owner_node_rid ().end ()},
                   value.session_owner_node_generation (), value.session_owner_id (),
                   value.session_owner_lease_generation (),
                   {value.session_rid ().begin (), value.session_rid ().end ()}, value.binding_generation ()});
                break;
            }
            default:
                throw service_wire_error_t ("missing relocation stream record");
        }
    }

    relocation_envelope_t envelope;
    service_wire::RelocationStreamValidator validator;
};

relocation_stream_reader_t::relocation_stream_reader_t (std::uint64_t length, std::uint32_t crc) :
    _state (std::make_unique<state_t> (length, crc))
{
}

relocation_stream_reader_t::relocation_stream_reader_t (relocation_stream_reader_t &&) noexcept = default;

relocation_stream_reader_t &relocation_stream_reader_t::operator= (
  relocation_stream_reader_t &&) noexcept = default;

relocation_stream_reader_t::~relocation_stream_reader_t () = default;

void relocation_stream_reader_t::push (std::span<const std::uint8_t> bytes)
{
    require_valid (_state->validator.push (std::as_bytes (bytes)));
}

relocation_envelope_t relocation_stream_reader_t::finish ()
{
    require_valid (_state->validator.finish ());
    validate_references (_state->envelope);
    return std::move (_state->envelope);
}

} // namespace zlink::framework::runtime::protocol
