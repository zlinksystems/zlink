/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/frozen_record_fixture.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/protocol/actor_join_recovery_record.hpp"
#include "runtime/protocol/instance_spot_service_record.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "channel-header-v1.pb.h"

#include <service_wire_pilot_codec.hpp>
#include <service_wire_codec.hpp>

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <fstream>
#include <nlohmann/json.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#ifdef NDEBUG
#error "Service wire characterization requires active assertions"
#endif

namespace protocol = zlink::framework::runtime::protocol;
namespace mesh = zlink::framework::runtime::mesh;
namespace messaging = zlink::framework::runtime::messaging;

namespace zlink::framework::runtime::protocol
{
bool native_wire_writer_bounds_test_access ();
}

static_assert (
  !std::is_same_v<zlink::framework::runtime::call_id_t, protocol::wire_operation_id_t>);
static_assert (
  !std::is_convertible_v<zlink::framework::runtime::call_id_t, protocol::wire_operation_id_t>);

namespace
{
std::vector<std::uint8_t> from_hex (std::string_view value)
{
    assert (value.size () % 2 == 0);
    const auto digit = [] (char value) -> std::uint8_t {
        if (value >= '0' && value <= '9')
            return static_cast<std::uint8_t> (value - '0');
        if (value >= 'a' && value <= 'f')
            return static_cast<std::uint8_t> (value - 'a' + 10);
        assert (false);
        return 0;
    };
    std::vector<std::uint8_t> result;
    result.reserve (value.size () / 2);
    for (std::size_t index = 0; index < value.size (); index += 2) {
        result.push_back (
          static_cast<std::uint8_t> ((digit (value[index]) << 4) | digit (value[index + 1])));
    }
    return result;
}

void put_u16 (std::vector<std::uint8_t> &out, std::uint16_t value)
{
    out.push_back (static_cast<std::uint8_t> (value >> 8));
    out.push_back (static_cast<std::uint8_t> (value));
}

void put_u32 (std::vector<std::uint8_t> &out, std::uint32_t value)
{
    for (int shift = 24; shift >= 0; shift -= 8)
        out.push_back (static_cast<std::uint8_t> (value >> shift));
}

void put_u64 (std::vector<std::uint8_t> &out, std::uint64_t value)
{
    for (int shift = 56; shift >= 0; shift -= 8)
        out.push_back (static_cast<std::uint8_t> (value >> shift));
}

void put_text8 (std::vector<std::uint8_t> &out, std::string_view value)
{
    out.push_back (static_cast<std::uint8_t> (value.size ()));
    out.insert (out.end (), value.begin (), value.end ());
}

void put_text16 (std::vector<std::uint8_t> &out, std::string_view value)
{
    put_u16 (out, static_cast<std::uint16_t> (value.size ()));
    out.insert (out.end (), value.begin (), value.end ());
}

namespace fixture = zlink::framework::tests;
namespace frozen_pb = fixture::frozen_pb;

constexpr std::array<std::uint8_t, 2> frozen_payload{1, 2};

frozen_pb::PayloadDescriptor frozen_descriptor ()
{
    frozen_pb::PayloadDescriptor value;
    value.set_packet_name ("Packet");
    value.set_content_type ("application/json");
    return value;
}

frozen_pb::FrozenRecord frozen_source (unsigned kind)
{
    frozen_pb::FrozenRecord record;
    auto &source = *record.mutable_source ();
    const auto fill = [] (auto &node) {
        node.set_source_node_rid ("node-s");
        node.set_source_node_generation (8);
        node.set_source_owner_id ("owner-s");
        node.set_source_owner_lease_generation (9);
    };
    switch (kind) {
        case 1:
            fill (*source.mutable_case_1 ());
            break;
        case 2:
            fill (*source.mutable_case_2 ());
            source.mutable_case_2 ()->set_source_spot_id ("spot-s");
            break;
        case 3:
            fill (*source.mutable_case_3 ());
            source.mutable_case_3 ()->set_source_actor_id ("actor-s");
            source.mutable_case_3 ()->set_source_actor_object_generation (3);
            break;
        case 4:
            fill (*source.mutable_case_4 ());
            source.mutable_case_4 ()->set_source_actor_id ("actor-s");
            source.mutable_case_4 ()->set_source_actor_object_generation (3);
            source.mutable_case_4 ()->set_source_session_rid ("session-s");
            source.mutable_case_4 ()->set_source_binding_generation (10);
            source.mutable_case_4 ()->set_source_session_sequence (11);
            break;
    }
    return record;
}

void set_frozen_operation (frozen_pb::FrozenRecord &record,
                           frozen_pb::MeshOperationKind operation,
                           std::uint64_t id)
{
    if (operation != frozen_pb::MESH_OPERATION_KIND_UNSPECIFIED)
        record.set_operation_kind (operation);
    if (id != 0) {
        record.mutable_operation_id ()->set_high (0);
        record.mutable_operation_id ()->set_low (id);
    }
}

void add_frozen_metadata (frozen_pb::FrozenRecord &record)
{
    auto &item = *record.mutable_metadata ()->add_items ();
    item.set_key ("trace");
    item.set_value ("abc");
}

void fill_frozen_target (auto &target)
{
    target.set_target_node_rid ("node-t");
    target.set_target_node_generation (5);
    target.set_expected_authority_owner_generation (6);
    target.set_expected_owner_lease_generation (7);
}

frozen_pb::SpotRouteFence frozen_spot ()
{
    frozen_pb::SpotRouteFence target;
    fill_frozen_target (target);
    target.set_spot_id ("spot");
    target.set_spot_object_generation (4);
    return target;
}

frozen_pb::ActorRouteFence frozen_actor ()
{
    frozen_pb::ActorRouteFence target;
    fill_frozen_target (target);
    target.set_actor_id ("actor");
    target.set_actor_object_generation (3);
    return target;
}

frozen_pb::ActorMembershipSnapshot frozen_membership ()
{
    frozen_pb::ActorMembershipSnapshot value;
    value.set_actor_id ("actor");
    value.set_actor_object_generation (3);
    value.set_membership_spot_id ("spot");
    value.set_membership_spot_object_generation (4);
    return value;
}

nlohmann::json load_fixture (const char *path)
{
    std::ifstream input (path);
    assert (input.good ());
    return nlohmann::json::parse (input);
}

void verify_service_control_goldens (std::optional<protocol::command> only = std::nullopt)
{
    const auto load = [] (const char *name) {
        return load_fixture ((std::string (ZLINK_SERVICE_CONTROL_V2_GOLDEN_DIR) + '/' + name).c_str ());
    };
    for (const auto *name : {"bound-session-replaced-v2.json", "bound-session-close-v2.json",
                             "session-relocation-barrier-v2.json", "reply-relay-v2.json",
                             "relocation-control-v2.json",
                             "actor-create-v2.json", "user-spot-create-v2.json",
                             "user-spot-close-v2.json"}) {
        const auto fixture = load (name);
        for (const auto &test : fixture.at ("canonical")) {
            if (test.at ("message") != "ServiceRecord")
                continue;
            std::vector<std::vector<std::uint8_t>> frames;
            for (const auto &frame : test.at ("framesHex"))
                frames.push_back (from_hex (frame.get<std::string> ()));
            const auto &bytes = frames.front ();
            using record_t = zlink::framework::service::v1::ServiceRecord;
            record_t parsed;
            assert (protocol::parse_service_record_head (bytes, parsed));
            if (only && static_cast<protocol::command> (parsed.command_case ()) != *only)
                continue;
            auto payload = frames.size () == 2
                             ? std::optional{zlink::message_t::from (frames[1])} : std::nullopt;
            protocol::validate_service_record (
              parsed, frames.size (), payload ? std::optional{payload->size ()} : std::nullopt);
            switch (parsed.command_case ()) {
                case record_t::kRelocationReady:
                case record_t::kRelocationData:
                case record_t::kRelocationCutover:
                case record_t::kRelocationPrepare:
                case record_t::kRelocationState:
                case record_t::kRelocationFailed:
                    assert (protocol::encode_relocation_service_frames (
                              protocol::relocation_service_record (parsed, payload ? &*payload : nullptr))
                            == frames);
                    break;
                case record_t::kBoundSessionReplaced:
                    assert (protocol::encode_bound_session_replaced (
                              protocol::read_bound_session_replaced (parsed.bound_session_replaced ()))
                            == bytes);
                    break;
                case record_t::kBoundSessionClose:
                    assert (protocol::encode_bound_session_close (
                              protocol::read_bound_session_close (parsed.bound_session_close ()))
                            == bytes);
                    break;
                case record_t::kSessionRelocationSeal:
                    assert (protocol::encode_session_relocation_seal (
                              protocol::read_session_relocation_seal (parsed.session_relocation_seal ()))
                            == bytes);
                    break;
                case record_t::kSessionRelocationSealed:
                    assert (protocol::encode_session_relocation_sealed (
                              protocol::read_session_relocation_sealed (parsed.session_relocation_sealed ()))
                            == bytes);
                    break;
                case record_t::kSessionRelocationRoute:
                    assert (protocol::encode_session_relocation_route (
                              protocol::read_session_relocation_route (parsed.session_relocation_route ()))
                            == bytes);
                    break;
                case record_t::kReplyRelay:
                    assert (protocol::encode_reply_relay_service_record (
                              protocol::read_reply_relay (parsed.reply_relay ()), nullptr).front ()
                            == bytes);
                    break;
                case record_t::kReplyRelayAck:
                    assert (protocol::encode_reply_relay_ack (
                              protocol::read_reply_relay_ack (parsed.reply_relay_ack ()))
                            == bytes);
                    break;
                case record_t::kActorCreate:
                    assert (protocol::encode_actor_create_header (
                              protocol::read_actor_create (parsed.actor_create ())) == bytes);
                    break;
                case record_t::kUserSpotCreate:
                    assert (protocol::encode_user_spot_create_header (
                              protocol::read_user_spot_create (parsed.user_spot_create ())) == bytes);
                    break;
                case record_t::kUserSpotClose:
                    assert (protocol::encode_user_spot_close_header (
                              protocol::read_user_spot_close (parsed.user_spot_close ())) == bytes);
                    break;
                default:
                    assert (false);
            }
        }
    }

    namespace wire = protocol::service_wire;
    const auto zljr = load_fixture (ZLINK_ZLJR_GOLDEN_PATH);
    for (const auto &fixture : zljr.at ("canonical")) {
        const auto head = from_hex (fixture.at ("framesHex").at (0).get<std::string> ());
        const auto payload = from_hex (fixture.at ("framesHex").at (1).get<std::string> ());
        wire::pb::RelocationRecordHeader header;
        assert (header.ParseFromArray (head.data (), static_cast<int> (head.size ())));
        wire::RelocationAttachment attachment;
        auto payload_bytes = std::as_bytes (std::span (payload));
        assert (!wire::validate_relocation_record_payload (header, payload_bytes, attachment));

        protocol::frozen_record_t frozen;
        protocol::read_join_relocation_record (
          frozen, header.saved_work ().record (),
          std::get<wire::pb::JoinRelocationSavedWorkPayload> (attachment));
        const auto recovery = protocol::decode_actor_join_recovery_saved_work (frozen);
        assert (recovery && recovery->operation.high == 31 && recovery->operation.low == 37);
        assert (recovery->completion_requested
                == header.saved_work ().record ().body ().join_relocation_saved_work ()
                     .has_completion ());
        assert (recovery->request == (std::vector<std::uint8_t>{'{', '}'}));
        assert (recovery->reply == (std::vector<std::uint8_t>{'[', ']'}));
        const auto reencode = [&] (const protocol::actor_join_recovery_t &value) {
            auto rebuilt = header;
            auto &record = *rebuilt.mutable_saved_work ()->mutable_record ();
            record.Clear ();
            wire::pb::JoinRelocationSavedWorkPayload data;
            assert (protocol::write_join_relocation_record (
              protocol::encode_actor_join_recovery_saved_work (value), record, data));
            rebuilt.set_payload_length (data.ByteSizeLong ());
            return std::pair{std::move (rebuilt), data.SerializeAsString ()};
        };
        const auto [rebuilt, rebuilt_payload] = reencode (*recovery);
        const auto rebuilt_head = rebuilt.SerializeAsString ();
        assert (std::ranges::equal (std::as_bytes (std::span (rebuilt_head)),
                                    std::as_bytes (std::span (head))));
        assert (std::ranges::equal (std::as_bytes (std::span (rebuilt_payload)), payload_bytes));

        auto large = *recovery;
        large.request.assign (1024u * 1024u + 1u, 0x5a);
        large.reply.assign (1024u * 1024u + 1u, 0xa5);
        large.operation = {std::uint64_t{1} << 63, 0};
        const auto [large_header, large_payload] = reencode (large);
        wire::RelocationAttachment large_attachment;
        assert (!wire::validate_relocation_record_payload (
          large_header, std::as_bytes (std::span (large_payload)), large_attachment));
        protocol::frozen_record_t large_record;
        protocol::read_join_relocation_record (
          large_record, large_header.saved_work ().record (),
          std::get<wire::pb::JoinRelocationSavedWorkPayload> (large_attachment));
        assert (*protocol::decode_actor_join_recovery_saved_work (large_record) == large);

        const auto rejected = [] (const wire::pb::RelocationRecordHeader &header,
                                   std::span<const std::byte> bytes, std::string_view rule) {
            wire::RelocationAttachment invalid;
            const auto error = wire::validate_relocation_record_payload (header, bytes, invalid);
            assert (error && error->rule == rule);
            assert (std::holds_alternative<std::monostate> (invalid));
        };
        auto wrong_descriptor = header;
        auto *case15 =
          wrong_descriptor.mutable_saved_work ()->mutable_record ()->mutable_body ()
            ->mutable_join_relocation_saved_work ();
        case15->mutable_payload_descriptor ()->set_content_type ("application/octet-stream");
        rejected (wrong_descriptor, payload_bytes, "join-relocation-saved-work");
        auto missing_operation = header;
        missing_operation.mutable_saved_work ()->mutable_record ()->mutable_body ()
          ->mutable_join_relocation_saved_work ()->clear_operation ();
        rejected (missing_operation, payload_bytes, "required");
        rejected (header, payload_bytes.first (10), "relocation-saved-work-payload-length-matches-descriptor");
        auto truncated_header = header;
        truncated_header.set_payload_length (payload_bytes.size () - 1);
        rejected (truncated_header, payload_bytes.first (payload_bytes.size () - 1),
                  "join-relocation-attachment");
        auto trailing_payload = payload;
        trailing_payload.push_back (0);
        auto trailing_header = header;
        trailing_header.set_payload_length (trailing_payload.size ());
        rejected (trailing_header, std::as_bytes (std::span (trailing_payload)),
                  "join-relocation-attachment");
    }
}

void verify_actor_create_reply_canonical_union ()
{
    // Source: service-wire-v1.schema.json:3081 and the .NET reference
    // codec's EncodeActorCreateReply at ZLinkServiceWireCodec.cs:598.
    // The shared actor-create-v1 golden contains a request, not a reply.
    const auto golden = from_hex ("5a4d0114000000000000000001000000000000000002"
                                  "001403737263076163746f722d610000000000000005");
    const auto decoded = protocol::decode_actor_create_reply (golden);
    assert (decoded.header.correlation == 1);
    assert (decoded.header.terminal_result == 0);
    assert (decoded.header.failure_code == 0);
    assert (decoded.result == protocol::actor_create_result_t::created);
    const std::vector<std::uint8_t> expected_node_routing_id{'s', 'r', 'c'};
    assert (decoded.node_routing_id == expected_node_routing_id);
    assert (decoded.actor_id == "actor-a");
    assert (decoded.object_generation == 5);
    assert (protocol::encode_actor_create_reply (
              decoded.header.correlation, decoded.header.terminal_result,
              decoded.header.failure_code, decoded.result, decoded.node_routing_id,
              decoded.actor_id, decoded.object_generation)
            == golden);
}
}

// Frozen pre-Issue-49 encoder: the final wire, including multipart lengths,
// is the compatibility boundary rather than an encode/decode round trip.
static void test_application_payload_wire_bytes ()
{
    for (const auto size : {0u, 1u, 1024u, 4096u}) {
        for (const bool multipart : {false, true}) {
            for (const bool traced : {false, true}) {
                std::vector<std::uint8_t> bytes (size);
                for (std::size_t i = 0; i < bytes.size (); ++i)
                    bytes[i] = static_cast<std::uint8_t> (i);
                if (multipart) {
                    std::vector<std::uint8_t> parts;
                    put_u32 (parts, 3);
                    put_u32 (parts, 3);
                    parts.insert (parts.end (), {'h', 0, 255});
                    put_u32 (parts, 0);
                    put_u32 (parts, size);
                    parts.insert (parts.end (), bytes.begin (), bytes.end ());
                    bytes = std::move (parts);
                }
                protocol::application_payload_t payload{
                  multipart ? protocol::framework_multipart_packet_name : "Packet",
                  multipart ? protocol::framework_multipart_content_type : "application/x-protobuf",
                  bytes};
                if (traced) {
                    payload.flow_id = "019fc5b9-9df3-786b-bb69-d55358f6d48b";
                    payload.flow_origin = zlink::framework::flow_origin_t::application;
                }
                std::vector<std::uint8_t> body;
                put_text8 (body, payload.packet_name ());
                put_text8 (body, payload.content_type ());
                put_u32 (body, static_cast<std::uint32_t> (bytes.size ()));
                body.insert (body.end (), bytes.begin (), bytes.end ());
                if (traced) {
                    put_text8 (body, *payload.flow_id);
                    body.push_back (static_cast<std::uint8_t> (*payload.flow_origin));
                }
                std::vector<std::uint8_t> expected{static_cast<std::uint8_t> (traced ? 2 : 1)};
                put_u32 (expected, static_cast<std::uint32_t> (body.size ()));
                expected.insert (expected.end (), body.begin (), body.end ());
                assert (protocol::encode_application_payload (payload) == expected);
                if (multipart) {
                    auto native = [&] {
                        std::vector<zlink::message_t> parts;
                        parts.push_back (
                          zlink::message_t::from (std::vector<std::uint8_t>{'h', 0, 255}));
                        parts.push_back (zlink::message_t::allocate (0));
                        auto body = zlink::message_t::allocate (size);
                        for (std::size_t i = 0; i < size; ++i)
                            body.data ()[i] = static_cast<std::byte> (i);
                        const auto *body_storage = body.data ();
                        parts.push_back (std::move (body));
                        auto retained = protocol::application_payload_t::from_parts (parts);
                        if (size >= 1024)
                            assert (retained.parts ()->back ().data () == body_storage);
                        return retained;
                    }();
                    native.flow_id = payload.flow_id;
                    native.flow_origin = payload.flow_origin;
                    assert (protocol::encode_application_payload (native) == expected);
                    assert (protocol::application_payload_hwm_bytes (native) == size);
                    auto owned_parts = std::vector<zlink::message_t>{
                      zlink::message_t::from (std::vector<std::uint8_t>{'o', 'w', 'n'})};
                    const auto *owned_storage = owned_parts.front ().data ();
                    auto moved_parts =
                      protocol::application_payload_t::from_parts (std::move (owned_parts));
                    assert (owned_parts.empty ());
                    assert (moved_parts.parts ()->front ().data () == owned_storage);
                    const auto retained_copy = native;
                    assert (retained_copy.parts () != native.parts ());
                    if (size >= 1024)
                        assert (retained_copy.parts ()->back ().data ()
                                == native.parts ()->back ().data ());
                    assert (native == retained_copy);
                    assert (native == payload && payload == native);
                    auto separate_parts =
                      protocol::application_payload_t::from_parts (*native.parts ());
                    separate_parts.flow_id = native.flow_id;
                    separate_parts.flow_origin = native.flow_origin;
                    assert (separate_parts.parts () != native.parts ());
                    assert (native == separate_parts);
                    auto mismatched_parts =
                      protocol::application_payload_t::from_parts (std::vector<zlink::message_t>{
                        zlink::message_t::from (std::string ("different"))});
                    mismatched_parts.flow_id = native.flow_id;
                    mismatched_parts.flow_origin = native.flow_origin;
                    assert (!(native == mismatched_parts));
                    auto changed_metadata = protocol::application_payload_t{
                      native.packet_name () + "!", native.content_type (), payload.payload_bytes (),
                      native.flow_id, native.flow_origin};
                    assert (!(native == changed_metadata));
                    for (const auto length : {std::size_t{0}, std::size_t{3}, std::size_t{7},
                                              payload.payload_bytes ().size () - 1}) {
                        auto truncated = payload;
                        truncated.payload_bytes ().resize (length);
                        assert (!(native == truncated) && !(truncated == native));
                    }
                    auto trailing = payload;
                    trailing.payload_bytes ().push_back (0);
                    assert (!(native == trailing) && !(trailing == native));
                    for (const auto offset : {std::size_t{0}, std::size_t{4}, std::size_t{8}}) {
                        auto corrupted = payload;
                        corrupted.payload_bytes ()[offset] ^= 1;
                        assert (!(native == corrupted) && !(corrupted == native));
                    }
                    auto changed_parts = *native.parts ();
                    changed_parts[0] =
                      zlink::message_t::from (std::vector<std::uint8_t>{'x', 0, 255});
                    auto different = protocol::application_payload_t::from_parts (changed_parts);
                    different.flow_id = native.flow_id;
                    different.flow_origin = native.flow_origin;
                    assert (!(native == different));
                }
            }
        }
    }
}

template <typename Command, typename Route>
static void set_route_fixture_fields (Command &command,
                                      const Route &route,
                                      const protocol::application_payload_t &payload)
{
    command.mutable_operation ()->set_high (route.operation.high);
    command.mutable_operation ()->set_low (route.operation.low);
    command.set_message_follow_hop_count (route.message_follow_hop_count);
    command.mutable_payload_descriptor ()->set_packet_name (payload.packet_name ());
    command.mutable_payload_descriptor ()->set_content_type (payload.content_type ());
}

static std::string actor_route_bytes (const protocol::actor_message_header_t &route,
                                      const protocol::application_payload_t &payload)
{
    zlink::framework::service::v1::ServiceRecord record;
    const auto fields = [&] (auto &command) {
        set_route_fixture_fields (command, route, payload);
        auto &actor = *command.mutable_target_actor ();
        actor.set_actor_id (route.target.actor_id);
        actor.set_actor_object_generation (route.target.object_generation);
        actor.set_target_node_rid (route.target.target_node_routing_id.data (),
                                   route.target.target_node_routing_id.size ());
        actor.set_target_node_generation (route.target.target_node_generation);
        actor.set_expected_authority_owner_generation (route.target.authority_owner_generation);
        actor.set_expected_owner_lease_generation (route.target.owner_lease_generation);
        if (route.source_actor) {
            command.mutable_source_actor ()->set_actor_id (route.source_actor->first);
            command.mutable_source_actor ()->set_generation (route.source_actor->second);
        }
        if (route.bound_session_source) {
            auto &tail = *command.mutable_bound_session_tail ();
            const auto &session = *route.bound_session_source;
            tail.set_source_session_rid (session.session_routing_id.data (),
                                         session.session_routing_id.size ());
            tail.set_source_binding_generation (session.binding_generation);
            tail.set_source_session_sequence (session.session_sequence);
        }
    };
    if (route.correlation) {
        auto &request = *record.mutable_actor_request ();
        request.set_correlation (*route.correlation);
        fields (request);
    } else {
        fields (*record.mutable_actor_send ());
    }
    return record.SerializeAsString ();
}

static std::string spot_route_bytes (const protocol::spot_message_header_t &route,
                                     const protocol::application_payload_t &payload)
{
    zlink::framework::service::v1::ServiceRecord record;
    const auto fields = [&] (auto &command) {
        set_route_fixture_fields (command, route, payload);
        command.set_source_spot_id (route.source_spot_id);
        auto &spot = *command.mutable_target_spot ();
        spot.set_spot_id (route.target.spot_id);
        spot.set_spot_object_generation (route.target.object_generation);
        spot.set_target_node_rid (route.target.target_node_routing_id.data (),
                                  route.target.target_node_routing_id.size ());
        spot.set_target_node_generation (route.target.target_node_generation);
        spot.set_expected_authority_owner_generation (route.target.authority_owner_generation);
        spot.set_expected_owner_lease_generation (route.target.owner_lease_generation);
    };
    if (route.correlation) {
        auto &request = *record.mutable_spot_request ();
        request.set_correlation (*route.correlation);
        fields (request);
    } else {
        fields (*record.mutable_spot_send ());
    }
    return record.SerializeAsString ();
}

static std::string bound_session_send_bytes (const protocol::bound_session_send_t &send,
                                             const protocol::application_payload_t &payload)
{
    zlink::framework::service::v1::ServiceRecord record;
    auto &command = *record.mutable_bound_session_send ();
    command.set_expected_binding_generation (send.expected_binding_generation);
    auto &actor = *command.mutable_actor ();
    actor.set_actor_id (send.actor.actor_id);
    actor.set_actor_object_generation (send.actor.object_generation);
    actor.set_target_node_rid (send.actor.target_node_routing_id.data (),
                               send.actor.target_node_routing_id.size ());
    actor.set_target_node_generation (send.actor.target_node_generation);
    actor.set_expected_authority_owner_generation (send.actor.authority_owner_generation);
    actor.set_expected_owner_lease_generation (send.actor.owner_lease_generation);
    command.mutable_payload_descriptor ()->set_packet_name (payload.packet_name ());
    command.mutable_payload_descriptor ()->set_content_type (payload.content_type ());
    return record.SerializeAsString ();
}

static void test_native_service_headers ()
{
    const protocol::application_payload_t inline_payload{"p", "c", {}};
    const auto inline_wire = from_hex ("01000000080170016300000000");
    assert (protocol::encode_application_payload (inline_payload) == inline_wire);
    assert (protocol::encode_application_payload_message (inline_payload).to_bytes ()
            == inline_wire);

    for (const auto correlation : {std::uint64_t{1}, UINT64_MAX}) {
        assert (protocol::encode_channel_request_header_message (correlation, "alpha").to_bytes ()
                == protocol::encode_channel_request_header (correlation, "alpha"));
        assert (protocol::encode_channel_send_header_message ("alpha").to_bytes ()
                == protocol::encode_channel_send_header ("alpha"));
        const protocol::spot_route_fence_t spot{"spot", 3, {'n'}, 5, 7, 8};
        const protocol::actor_route_fence_t actor{"actor", 3, {'n'}, 5, 7, 8};
        for (const bool request : {false, true}) {
            const std::optional<std::uint64_t> reply_route =
              request ? std::make_optional (std::min (correlation, std::uint64_t{INT64_MAX}))
                      : std::nullopt;
            const protocol::spot_message_header_t spot_route{
              {9, 10}, 0, reply_route, "source", spot};
            assert (protocol::encode_route_mesh_spot (spot_route, inline_payload, 0).to_string ()
                    == spot_route_bytes (spot_route, inline_payload));
            for (const bool has_source : {false, true}) {
                const std::optional<std::pair<std::string, std::uint64_t>> source =
                  has_source
                    ? std::make_optional (std::pair<std::string, std::uint64_t>{"source", 1})
                    : std::nullopt;
                for (const bool bound : {false, true}) {
                    const std::optional<protocol::actor_message_header_t::bound_session_source_t>
                      session =
                        bound
                          ? std::make_optional (
                              protocol::actor_message_header_t::bound_session_source_t{{'s'}, 2, 3})
                          : std::nullopt;
                    const protocol::actor_message_header_t actor_route{{9, 10}, 0,     reply_route,
                                                                       source,  actor, session};
                    assert (protocol::encode_route_mesh_actor (actor_route, inline_payload, 0)
                              .to_string ()
                            == actor_route_bytes (actor_route, inline_payload));
                }
            }
        }
        assert (
          protocol::encode_bound_session_service_send ({actor, 1}, inline_payload, 0).to_string ()
          == bound_session_send_bytes ({actor, 1}, inline_payload));
    }
    bool rejected = false;
    try {
        (void) protocol::encode_node_request_header_message (0);
    }
    catch (const protocol::service_wire_error_t &) {
        rejected = true;
    }
    assert (rejected);
}

static void test_native_service_wire_length_boundaries_and_goldens ()
{
    using protocol::command;
    const auto assert_native_and_vector = [] (zlink::message_t native,
                                              const std::vector<std::uint8_t> &vector,
                                              const std::vector<std::uint8_t> &expected) {
        assert (native.to_bytes () == expected);
        assert (vector == expected);
    };
    const auto assert_rejected = [] (auto &&encode) {
        bool rejected = false;
        try {
            (void) encode ();
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    };
    const auto prefix = [] (std::vector<std::uint8_t> &out, std::uint8_t kind,
                            std::uint8_t flags = 0) {
        out.insert (out.end (), {0x5a, 0x4d, 0x01, kind, flags});
    };
    const auto repeated = [] (std::size_t size, char value) { return std::string (size, value); };

    // Channel name, source/target SpotId and source/target Actor ID are text8.
    const auto name255 = repeated (255, 'c');
    {
        std::vector<std::uint8_t> request;
        prefix (request, static_cast<std::uint8_t> (command::channelRequest));
        put_u64 (request, 9);
        put_text8 (request, name255);
        assert_native_and_vector (protocol::encode_channel_request_header_message (9, name255),
                                  protocol::encode_channel_request_header (9, name255), request);
        std::vector<std::uint8_t> send;
        prefix (send, static_cast<std::uint8_t> (command::channelSend));
        put_text8 (send, name255);
        assert_native_and_vector (protocol::encode_channel_send_header_message (name255),
                                  protocol::encode_channel_send_header (name255), send);
        const auto name256 = repeated (256, 'c');
        assert_rejected (
          [&] { return protocol::encode_channel_request_header_message (9, name256); });
        assert_rejected ([&] { return protocol::encode_channel_send_header_message (name256); });
    }

    const protocol::wire_operation_id_t operation{1, 2};
    const auto rid = std::vector<std::uint8_t>{'r'};
    const auto spot_target = [&] (std::string id, std::vector<std::uint8_t> target_rid) {
        return protocol::spot_route_fence_t{std::move (id), 3, std::move (target_rid), 4, 5, 6};
    };
    const auto actor_target = [&] (std::string id, std::vector<std::uint8_t> target_rid) {
        return protocol::actor_route_fence_t{std::move (id), 3, std::move (target_rid), 4, 5, 6};
    };
    const protocol::application_payload_t route_payload{"p", "c", {0x11, 0x22}};
    const std::vector<std::uint8_t> rid255 (255, 0x71);
    const auto check_spot = [&] (const protocol::spot_message_header_t &route) {
        assert (protocol::encode_route_mesh_spot (route, route_payload, 2).to_string ()
                == spot_route_bytes (route, route_payload));
    };
    const auto check_actor = [&] (const protocol::actor_message_header_t &route) {
        assert (protocol::encode_route_mesh_actor (route, route_payload, 2).to_string ()
                == actor_route_bytes (route, route_payload));
    };
    for (const auto correlation :
         {std::optional<std::uint64_t>{}, std::optional<std::uint64_t>{7}}) {
        auto spot = protocol::spot_message_header_t{operation, 0, correlation, name255,
                                                    spot_target ("target", rid)};
        check_spot (spot);
        spot.source_spot_id.push_back ('s');
        assert_rejected ([&] { return protocol::encode_route_mesh_spot (spot, route_payload, 2); });
        spot.source_spot_id = "source";
        spot.target.spot_id = name255;
        check_spot (spot);
        spot.target.spot_id.push_back ('s');
        assert_rejected ([&] { return protocol::encode_route_mesh_spot (spot, route_payload, 2); });
        spot.target = spot_target ("target", rid255);
        check_spot (spot);
        spot.target.target_node_routing_id.push_back (0x71);
        assert_rejected ([&] { return protocol::encode_route_mesh_spot (spot, route_payload, 2); });

        auto actor = protocol::actor_message_header_t{
          operation, 0, correlation, std::pair{name255, 8ULL}, actor_target ("target", rid)};
        check_actor (actor);
        actor.source_actor->first.push_back ('a');
        assert_rejected (
          [&] { return protocol::encode_route_mesh_actor (actor, route_payload, 2); });
        actor.source_actor = std::pair{std::string ("source"), 8ULL};
        actor.target.actor_id = name255;
        check_actor (actor);
        actor.target.actor_id.push_back ('a');
        assert_rejected (
          [&] { return protocol::encode_route_mesh_actor (actor, route_payload, 2); });
        actor.source_actor.reset ();
        actor.target = actor_target ("target", rid255);
        check_actor (actor);
        actor.target.target_node_routing_id.push_back (0x71);
        assert_rejected (
          [&] { return protocol::encode_route_mesh_actor (actor, route_payload, 2); });
    }
    const auto session_rid_limit = std::min<std::size_t> (255, protocol::ridBytes);
    auto bound_actor = protocol::actor_message_header_t{
      operation,
      0,
      {},
      {},
      actor_target ("target", rid),
      protocol::actor_message_header_t::bound_session_source_t{
        std::vector<std::uint8_t> (session_rid_limit, 0x72), 9, 10}};
    check_actor (bound_actor);
    bound_actor.bound_session_source->session_routing_id.push_back (0x72);
    assert_rejected (
      [&] { return protocol::encode_route_mesh_actor (bound_actor, route_payload, 2); });

    auto owner_route = actor_target ("target", rid255);
    const protocol::application_payload_t bound_payload{"p", "c", {0x11, 0x22}};
    assert (
      protocol::encode_bound_session_service_send ({owner_route, 9}, bound_payload, 2).to_string ()
      == bound_session_send_bytes ({owner_route, 9}, bound_payload));
    owner_route.target_node_routing_id.push_back (0x71);
    assert_rejected ([&] {
        return protocol::encode_bound_session_service_send ({owner_route, 9}, bound_payload, 2);
    });

    // The send helper has no unit-test seam. Mirror its header/[metadata]/application part
    // assembly using the native part constructors and assert the exact part order and bytes.
    const protocol::application_payload_t send_payload{"p", "c", {0x11, 0x22}};
    const auto application_expected = from_hex ("010000000a01700163000000021122");
    std::vector<std::uint8_t> send_header_expected;
    prefix (send_header_expected, static_cast<std::uint8_t> (command::channelSend));
    put_text8 (send_header_expected, "c");
    for (const auto metadata_size :
         {std::size_t{1}, std::size_t{255}, std::size_t{256}, std::size_t{4096}}) {
        std::vector<std::uint8_t> metadata (metadata_size);
        for (std::size_t index = 0; index < metadata.size (); ++index)
            metadata[index] = static_cast<std::uint8_t> (index);
        const auto expected_metadata = metadata;
        const auto native_header = protocol::encode_channel_send_header_message ("c");
        const auto vector_header = protocol::encode_channel_send_header ("c");
        const auto native_application = protocol::encode_application_payload_message (send_payload);
        const auto vector_application = protocol::encode_application_payload (send_payload);
        assert (native_header.to_bytes () == send_header_expected
                && vector_header == send_header_expected);
        assert (native_application.to_bytes () == application_expected
                && vector_application == application_expected);
        std::vector<zlink::message_t> native_parts;
        native_parts.push_back (native_header);
        native_parts.push_back (
          zlink::framework::detail::backend::materialize_binding_part (std::move (metadata)));
        native_parts.push_back (native_application);
        assert (native_parts.size () == 3);
        assert (native_parts[0].to_bytes () == send_header_expected);
        assert (native_parts[1].to_bytes () == expected_metadata);
        assert (native_parts[2].to_bytes () == application_expected);
    }
    {
        const auto native_header = protocol::encode_channel_send_header_message ("c");
        const auto native_application = protocol::encode_application_payload_message (send_payload);
        std::vector<zlink::message_t> without_metadata{native_header, native_application};
        std::vector<zlink::message_t> with_empty_metadata{
          native_header,
          zlink::framework::detail::backend::materialize_binding_part (std::vector<std::uint8_t>{}),
          native_application};
        assert (without_metadata.size () == 2 && with_empty_metadata.size () == 3);
        assert (without_metadata[0].to_bytes () == send_header_expected
                && without_metadata[1].to_bytes () == application_expected);
        assert (with_empty_metadata[0].to_bytes () == send_header_expected
                && with_empty_metadata[1].to_bytes ().empty ()
                && with_empty_metadata[2].to_bytes () == application_expected);
    }

    // Flow version 2 inline and multipart envelopes have test-authored golden bytes.
    const std::string flow_id = "019fc5b9-9df3-786b-bb69-d55358f6d48b";
    const auto traced_inline = protocol::application_payload_t{
      "p", "c", {0xaa}, flow_id, zlink::framework::flow_origin_t::application};
    std::vector<std::uint8_t> inline_golden{2};
    put_u32 (inline_golden, 2 + 2 + 4 + 1 + 1 + flow_id.size () + 1);
    put_text8 (inline_golden, "p");
    put_text8 (inline_golden, "c");
    put_u32 (inline_golden, 1);
    inline_golden.push_back (0xaa);
    put_text8 (inline_golden, flow_id);
    inline_golden.push_back (3);
    assert_native_and_vector (protocol::encode_application_payload_message (traced_inline),
                              protocol::encode_application_payload (traced_inline), inline_golden);

    protocol::application_payload_t::multipart_t payload_parts;
    payload_parts.push_back (zlink::message_t::from (std::vector<std::uint8_t>{0x10, 0x20}));
    payload_parts.push_back (zlink::message_t::from (std::vector<std::uint8_t>{0x30}));
    const auto traced_multipart = protocol::application_payload_t::from_parts (payload_parts);
    auto traced_multipart_with_flow = protocol::application_payload_t{
      "p", "c",
      protocol::decode_application_payload (protocol::encode_application_payload (traced_multipart))
        .payload_bytes ()};
    traced_multipart_with_flow.flow_id = flow_id;
    traced_multipart_with_flow.flow_origin = zlink::framework::flow_origin_t::application;
    std::vector<std::uint8_t> multipart_golden{2};
    put_u32 (multipart_golden, 2 + 2 + 4 + 15 + 1 + flow_id.size () + 1);
    put_text8 (multipart_golden, "p");
    put_text8 (multipart_golden, "c");
    put_u32 (multipart_golden, 15);
    put_u32 (multipart_golden, 2);
    put_u32 (multipart_golden, 2);
    multipart_golden.insert (multipart_golden.end (), {0x10, 0x20});
    put_u32 (multipart_golden, 1);
    multipart_golden.push_back (0x30);
    put_text8 (multipart_golden, flow_id);
    multipart_golden.push_back (3);
    assert_native_and_vector (
      protocol::encode_application_payload_message (traced_multipart_with_flow),
      protocol::encode_application_payload (traced_multipart_with_flow), multipart_golden);
}

static void test_instance_spot_application_envelope ()
{
    using messaging::message_kind_t;
    const std::string name = "$zlink.admission-queue.enqueue";
    const std::string flow = "018f0ca4-7e70-7c01-bba2-d41c203c1654";
    const std::vector<std::uint8_t> json{'{', '}'};
    const auto frame = messaging::encode_instance_spot_application (
      {.kind = message_kind_t::request,
       .channel_name = "unrelated-channel",
       .message_name = name,
       .content_type = "application/json",
       .flow_id = messaging::header_text_t (flow),
       .flow_origin = zlink::framework::flow_origin_t::application},
      zlink::message_t::from (json));
    assert (frame.packet_name () == protocol::framework_multipart_packet_name);
    const auto bytes = protocol::encode_application_payload (frame);
    assert (bytes.front () == 1);
    const auto request = messaging::decode_instance_spot_application (
      protocol::decode_application_payload (bytes), message_kind_t::request, true);
    assert (request);
    assert (request.value ().header.message_name == name);
    assert (request.value ().header.channel_name == "unrelated-channel");
    assert (request.value ().header.content_type == "application/json");
    assert (request.value ().header.flow_id && *request.value ().header.flow_id == flow);
    assert (request.value ().header.flow_origin == zlink::framework::flow_origin_t::application);
    assert (request.value ().body.to_bytes () == json);

    const zlink::framework::detail::channel_reply_writer_t replies;
    const auto reply = messaging::encode_instance_spot_application (
      replies.create_reply_header (message_kind_t::response, {}, request.value ().header),
      zlink::message_t::from (json));
    const auto decoded_reply = messaging::decode_instance_spot_application (
      protocol::decode_application_payload (protocol::encode_application_payload (reply)),
      message_kind_t::response);
    assert (decoded_reply && decoded_reply.value ().header.message_name == name + ".reply");
    assert (decoded_reply.value ().body.to_bytes () == json);
    assert (!messaging::decode_instance_spot_application (reply, message_kind_t::request));

    protocol::application_payload_t::multipart_t missing_body;
    missing_body.push_back (messaging::envelope_codec_t{}.encode_header (request.value ().header));
    assert (!messaging::decode_instance_spot_application (
      protocol::application_payload_t::from_parts (std::move (missing_body)),
      message_kind_t::request));
    const auto recovered = messaging::decode_instance_spot_application (
      {name, "application/json", json}, message_kind_t::request);
    assert (recovered && recovered.value ().header.message_name == name);
    assert (recovered.value ().body.to_bytes () == json);
}

// Existing codec accessors expose both container and native payload identity.
static void test_moved_multipart_ownership ()
{
    protocol::application_payload_t::multipart_t parts;
    parts.push_back (zlink::message_t::from (std::vector<std::uint8_t> (1024, 0xa5)));
    parts.push_back (zlink::message_t::from (std::vector<std::uint8_t> (2048, 0x5a)));
    const auto *items = parts.data ();
    const auto *first = parts[0].data ();
    const auto *second = parts[1].data ();
    const auto first_refs = parts[0].ref_count ();
    auto payload = protocol::application_payload_t::from_parts (std::move (parts));
    assert (parts.empty ());
    assert (payload.parts ()->data () == items);
    assert ((*payload.parts ())[0].data () == first);
    assert ((*payload.parts ())[1].data () == second);
    assert ((*payload.parts ())[0].ref_count () == first_refs);
    // A retained payload has its own list and shares only the binding storage.
    // A shared multipart wrapper fails this assertion.
    auto retained = payload;
    assert (retained.parts () != payload.parts ());
    assert (retained.parts ()->data () != items);
    assert ((*retained.parts ())[0].data () == first);
    payload = {};
    assert ((*retained.parts ())[0].to_bytes () == std::vector<std::uint8_t> (1024, 0xa5));
}

// Round 3 baseline: retain an in-flight multipart payload after its source
// messages have gone away, and compare every byte with the original wire
// layout. Include empty parts and both small-message and heap storage sizes.
static void test_retained_multipart_wire_bytes ()
{
    for (const auto count : {1u, 2u, 7u}) {
        for (const auto size : {0u, 1u, 32u, 1024u, 4096u}) {
            std::vector<std::uint8_t> frozen_parts;
            put_u32 (frozen_parts, count);
            auto retained = [&] {
                std::vector<zlink::message_t> parts;
                for (std::size_t part = 0; part < count; ++part) {
                    const auto length = part % 2 == 0 ? size : 0;
                    std::vector<std::uint8_t> bytes (length);
                    for (std::size_t i = 0; i < length; ++i)
                        bytes[i] = static_cast<std::uint8_t> (i + 17 * part);
                    put_u32 (frozen_parts, length);
                    frozen_parts.insert (frozen_parts.end (), bytes.begin (), bytes.end ());
                    parts.push_back (zlink::message_t::from (bytes));
                }
                return protocol::application_payload_t::from_parts (parts);
            }();
            std::vector<std::uint8_t> frozen_body;
            put_text8 (frozen_body, "ZLinkFrameworkMultipart");
            put_text8 (frozen_body, "application/x-zlink-multipart");
            put_u32 (frozen_body, frozen_parts.size ());
            frozen_body.insert (frozen_body.end (), frozen_parts.begin (), frozen_parts.end ());
            std::vector<std::uint8_t> expected{1};
            put_u32 (expected, frozen_body.size ());
            expected.insert (expected.end (), frozen_body.begin (), frozen_body.end ());
            const auto request = protocol::encode_node_request_header (0x0102030405060708);
            const auto reply = protocol::encode_reply_header (0x0102030405060708, 0, 0);
            const auto send = protocol::encode_node_send_header ();
            assert (request == from_hex ("5a4d0111000102030405060708"));
            assert (reply == from_hex ("5a4d01140001020304050607080000000000000000"));
            assert (send == from_hex ("5a4d011000"));
            assert (protocol::encode_node_request_header_message (0x0102030405060708).to_bytes ()
                    == request);
            assert (protocol::encode_reply_header_message (0x0102030405060708, 0, 0).to_bytes ()
                    == reply);
            assert (protocol::encode_node_send_header_message ().to_bytes () == send);
            const auto native_payload = protocol::encode_application_payload_message (retained);
            assert (native_payload.to_bytes () == expected);
            for (const auto &head : {request, reply, send}) {
                const std::vector<std::vector<std::uint8_t>> expected_wire{head, expected};
                std::vector<std::vector<std::uint8_t>> actual_wire{head,
                                                                   native_payload.to_bytes ()};
                assert (actual_wire == expected_wire);
                actual_wire[1].back () ^= 1;
                assert (actual_wire != expected_wire);
            }
            const auto in_flight = retained;
            assert (protocol::encode_application_payload (retained) == expected);
            assert (protocol::encode_application_payload (in_flight) == expected);
        }
    }
}

/* Session-Actor binding §4: every runtime encodes the stored Session owner
 * identity unchanged in commands 51 and 54, and the receiving Session owner
 * accepts only an exact match with its current values. The same bytes are
 * checked by the .NET, Java and Node.js suites. */
void verify_session_owner_identity_contract ()
{
    const auto fixture = load_fixture (ZLINK_SESSION_OWNER_IDENTITY_FIXTURE_PATH);
    const auto text = [] (const nlohmann::json &value) { return value.get<std::string> (); };
    const auto number = [] (const nlohmann::json &value) {
        return static_cast<std::uint64_t> (std::stoull (value.get<std::string> ()));
    };
    const auto &owner = fixture.at ("sessionOwner");
    const auto &session = fixture.at ("session");
    const auto &actor = fixture.at ("actor");
    const protocol::retired_bound_session_route_fence_t local{
      from_hex (text (owner.at ("nodeRidHex"))),
      number (owner.at ("nodeGeneration")),
      text (owner.at ("ownerId")),
      number (owner.at ("leaseGeneration")),
      from_hex (text (session.at ("sessionRidHex"))),
      number (session.at ("bindingGeneration"))};
    const protocol::bound_session_replaced_t replaced{
      protocol::actor_route_fence_t{
        text (actor.at ("actorId")), number (actor.at ("objectGeneration")),
        from_hex (text (actor.at ("ownerNodeRidHex"))), number (actor.at ("ownerNodeGeneration")),
        number (actor.at ("authorityOwnerGeneration")), number (actor.at ("ownerLeaseGeneration"))},
      local};
    const protocol::bound_session_close_t close{number (fixture.at ("correlation")),
                                                text (actor.at ("actorId")),
                                                number (actor.at ("objectGeneration")), local};
    const auto identifies = [&] (const protocol::retired_bound_session_route_fence_t &identity) {
        auto replacement = replaced;
        replacement.retired_session = identity;
        auto closed = close;
        closed.session = identity;
        return std::pair{
          protocol::same_session_owner_identity (
            protocol::decode_bound_session_replaced (
              protocol::encode_bound_session_replaced (replacement)).retired_session, local),
          protocol::same_session_owner_identity (
            protocol::decode_bound_session_close (
              protocol::encode_bound_session_close (closed)).session, local)};
    };
    assert ((identifies (local) == std::pair{true, true}));
    auto wrong_owner = local;
    wrong_owner.session_owner_id += "-other";
    assert ((identifies (wrong_owner) == std::pair{false, false}));
    auto wrong_lease = local;
    wrong_lease.session_owner_lease_generation = wrong_lease.session_owner_node_generation;
    assert ((identifies (wrong_lease) == std::pair{false, false}));

    // Without the Session owner descriptor the operation is Unavailable; a rejected request
    // carries the Unavailable representative on the wire.
    const auto &unavailable = fixture.at ("descriptorUnavailable");
    assert (text (unavailable.at ("errorKind")) == "Unavailable");
    const auto terminal = static_cast<std::uint32_t> (number (unavailable.at ("terminalResult")));
    const auto code = static_cast<std::uint32_t> (number (unavailable.at ("failureCode")));
    const messaging::request_failure_mapper_t mapper;
    const auto wire =
      mapper.target_failure_reply (zlink::framework::framework_error_kind_t::unavailable);
    assert (wire && wire->terminal_result == terminal && wire->failure_code == code);
    assert (mapper.reply_header_exception (terminal, code, "bind").kind ()
            == zlink::framework::framework_error_kind_t::unavailable);
}

int main (int argc, char **argv)
{
    assert (protocol::native_wire_writer_bounds_test_access ());
    const auto command_golden = [] (const char *path, std::uint8_t command) {
        const auto fixture = load_fixture (path);
        const auto &canonical = fixture.at ("canonical");
        const auto found =
          std::find_if (canonical.begin (), canonical.end (), [&] (const auto &item) {
              return item.at ("command").template get<std::uint8_t> () == command;
          });
        assert (found != canonical.end ());
        return found->at ("hex").template get<std::string> ();
    };
    if (argc == 2 && std::string_view (argv[1]) == "--command40-deadline") {
        verify_service_control_goldens (protocol::command::relocationPrepare);
        return 0;
    }
    if (argc == 2 && std::string_view (argv[1]) == "--command42-target") {
        verify_service_control_goldens (protocol::command::sessionRelocationSeal);
        return 0;
    }
    {
        std::ifstream input (ZLINK_SESSION_DISCONNECTED_GOLDEN_PATH);
        assert (input);
        nlohmann::json fixture;
        input >> fixture;
        for (const auto &vector : fixture.at ("canonical")) {
            const protocol::session_disconnected_identity_t expected{
              from_hex (vector.at ("sessionOwnerNodeRidHex").get<std::string> ()),
              std::stoull (vector.at ("sessionOwnerNodeGeneration").get<std::string> ()),
              std::stoull (vector.at ("bindingGeneration").get<std::string> ())};
            const auto bytes = from_hex (vector.at ("hex").get<std::string> ());
            assert (protocol::encode_session_disconnected (expected) == bytes);
            const auto actual = protocol::decode_session_disconnected (bytes);
            assert (actual.session_owner_node_rid == expected.session_owner_node_rid);
            assert (actual.session_owner_node_generation == expected.session_owner_node_generation);
            assert (actual.binding_generation == expected.binding_generation);
        }
        for (const auto &vector : fixture.at ("rejected")) {
            bool rejected = false;
            try {
                (void) protocol::decode_session_disconnected (
                  from_hex (vector.at ("hex").get<std::string> ()));
            }
            catch (const protocol::service_wire_error_t &) {
                rejected = true;
            }
            assert (rejected);
        }
        const auto rid = zlink::routing_id_t::from ("owner").to_bytes ();
        for (const auto &identity :
             {protocol::session_disconnected_identity_t{{}, 1, 1},
              protocol::session_disconnected_identity_t{std::vector<std::uint8_t> (256, 1), 1, 1},
              protocol::session_disconnected_identity_t{rid, 0, 1},
              protocol::session_disconnected_identity_t{rid, 1, 0}}) {
            bool rejected = false;
            try {
                (void) protocol::encode_session_disconnected (identity);
            }
            catch (const protocol::service_wire_error_t &) {
                rejected = true;
            }
            assert (rejected);
        }
        const auto full_range = protocol::decode_session_disconnected (
          protocol::encode_session_disconnected ({rid, UINT64_MAX, UINT64_MAX}));
        assert (full_range.session_owner_node_generation == UINT64_MAX);
        assert (full_range.binding_generation == UINT64_MAX);
    }

    test_application_payload_wire_bytes ();
    test_instance_spot_application_envelope ();
    test_retained_multipart_wire_bytes ();
    test_moved_multipart_ownership ();
    test_native_service_headers ();
    test_native_service_wire_length_boundaries_and_goldens ();

    {
        zlink::framework::detail::backend::raw_message_t wire;
        wire.emplace_back (4096, 0x5a);
        const auto *storage = wire.front ().data ();
        auto messages =
          zlink::framework::detail::backend::materialize_binding_parts (std::move (wire));
        assert (reinterpret_cast<const std::uint8_t *> (messages.front ().data ()) == storage);
        auto retained = messages.front ().copy ();
        messages.clear ();
        assert (retained.size () == 4096 && retained.bytes ().back () == std::byte{0x5a});
    }
    verify_service_control_goldens ();
    verify_session_owner_identity_contract ();
    verify_actor_create_reply_canonical_union ();
    const protocol::actor_route_fence_t bound_actor{
      .actor_id = "actor-a",
      .object_generation = 1,
      .target_node_routing_id = {'a', 'c', 't', 'o', 'r', '-', 'o', 'w', 'n', 'e', 'r'},
      .target_node_generation = 2,
      .authority_owner_generation = 3,
      .owner_lease_generation = 4};
    const protocol::bound_session_send_t bound_send{.actor = bound_actor,
                                                    .expected_binding_generation = 7};
    const protocol::application_payload_t bound_application{"Probe", "application/json", {1}};
    const auto encoded_bound_send =
      protocol::encode_bound_session_service_send (bound_send, bound_application, 1);
    protocol::route_mesh_ingress_t bound_ingress;
    protocol::read_route_mesh_ingress (protocol::message_bytes (encoded_bound_send), 2, 1, false,
                                       bound_ingress);
    assert (bound_ingress.record.has_bound_session_send ());
    assert (protocol::read_bound_session_send (bound_ingress.record.bound_session_send ())
            == bound_send);

    for (const auto state : {protocol::bound_session_binding_state_t::active,
                             protocol::bound_session_binding_state_t::tombstone}) {
        const protocol::bound_session_bind_t bound_bind{
          .correlation = 9,
          .actor = bound_actor,
          .session_routing_id = {'s', 'e', 's', 's', 'i', 'o', 'n', '-', 'a'},
          .binding = {.state = state, .generation = 7}};
        const auto encoded = protocol::encode_bound_session_bind (bound_bind);
        assert (protocol::decode_bound_session_bind (encoded) == bound_bind);
    }

    {
        auto malformed = bound_ingress.record;
        malformed.mutable_bound_session_send ()->clear_expected_binding_generation ();
        const auto bytes = zlink::message_t::from (malformed.SerializeAsString ());
        bool rejected = false;
        try {
            protocol::route_mesh_ingress_t decoded;
            protocol::read_route_mesh_ingress (protocol::message_bytes (bytes), 2, 1, false,
                                               decoded);
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }
    {
        const auto encoded = protocol::encode_bound_session_bind (
          {.correlation = 9,
           .actor = bound_actor,
           .session_routing_id = {'s'},
           .binding = {.state = protocol::bound_session_binding_state_t::active,
                       .generation = 7}});
        zlink::framework::service::v1::ServiceRecord record;
        assert (record.ParseFromArray (encoded.data (), static_cast<int> (encoded.size ())));
        record.mutable_bound_session_bind ()->mutable_binding ()->clear_case_1 ();
        const auto malformed = record.SerializeAsString ();
        bool rejected = false;
        try {
            static_cast<void> (protocol::decode_bound_session_bind ({
              reinterpret_cast<const std::uint8_t *> (malformed.data ()), malformed.size ()}));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }

    const protocol::application_payload_t application{"Probe", "application/json", {1, 2, 3}};
    const auto node_send =
      protocol::encode_route_mesh_send (std::nullopt, application, 3).to_bytes ();
    protocol::route_mesh_ingress_t decoded_node_send;
    protocol::read_route_mesh_ingress (node_send, 2, 3, false, decoded_node_send);
    assert (decoded_node_send.record.has_node_send ());
    assert (!decoded_node_send.reply && !decoded_node_send.record.node_send ().has_metadata ());
    auto channel_send = protocol::encode_route_mesh_send ("alpha", application, 3);
    protocol::route_mesh_ingress_t decoded_channel_send;
    protocol::read_route_mesh_ingress (protocol::message_bytes (channel_send), 2, 3, false,
                                       decoded_channel_send);
    assert (decoded_channel_send.record.has_channel_send ());
    assert (decoded_channel_send.record.channel_send ().channel_name () == "alpha");
    const auto application_wire = protocol::encode_application_payload (application);
    const std::vector<std::uint8_t> expected_application_wire{
      1,   0,   0,   0,   30,  5,   'P', 'r', 'o', 'b', 'e', 16, 'a', 'p', 'p', 'l', 'i', 'c',
      'a', 't', 'i', 'o', 'n', '/', 'j', 's', 'o', 'n', 0,   0,  0,   3,   1,   2,   3};
    assert (application_wire == expected_application_wire);
    assert (protocol::decode_application_payload (application_wire) == application);
    assert (protocol::application_payload_hwm_bytes (application) == 3);
    assert (protocol::application_payload_hwm_bytes (application_wire) == 3);
    const protocol::application_payload_t multipart_application{
      protocol::framework_multipart_packet_name,
      protocol::framework_multipart_content_type,
      {0, 0, 0, 2, 0, 0, 0, 3, 1, 2, 3, 0, 0, 0, 4, 4, 5, 6, 7}};
    assert (protocol::application_payload_hwm_bytes (multipart_application) == 4);
    const auto multipart_wire = protocol::encode_application_payload (multipart_application);
    assert (protocol::application_payload_hwm_bytes (multipart_wire) == 4);
    auto truncated_multipart = multipart_application;
    truncated_multipart.payload_bytes ().pop_back ();
    bool truncated_multipart_rejected = false;
    try {
        (void) protocol::application_payload_hwm_bytes (truncated_multipart);
    }
    catch (const protocol::service_wire_error_t &) {
        truncated_multipart_rejected = true;
    }
    assert (truncated_multipart_rejected);
    auto truncated_multipart_wire = multipart_wire;
    truncated_multipart_wire.pop_back ();
    bool truncated_multipart_wire_rejected = false;
    try {
        (void) protocol::application_payload_hwm_bytes (truncated_multipart_wire);
    }
    catch (const protocol::service_wire_error_t &) {
        truncated_multipart_wire_rejected = true;
    }
    assert (truncated_multipart_wire_rejected);
    const protocol::application_payload_t traced_application{
      "Probe",
      "application/json",
      {4, 5, 6},
      "019fc5b9-9df3-786b-bb69-d55358f6d48b",
      zlink::framework::flow_origin_t::application};
    const auto traced_application_wire = protocol::encode_application_payload (traced_application);
    assert (traced_application_wire.front () == 2);
    assert (protocol::decode_application_payload (traced_application_wire) == traced_application);
    assert (protocol::encode_application_payload_message (traced_application).to_bytes ()
            == traced_application_wire);
    /* spec 27 §4: capture_flow=false skips the observation-only flow pair
     * structurally — no validation, no materialization — so malformed flow
     * fields cannot reject a frame at Off or at frame-integrity guards. */
    {
        const auto stripped = protocol::decode_application_payload (traced_application_wire, false);
        assert (!stripped.flow_id && !stripped.flow_origin);
        assert (stripped.packet_name () == traced_application.packet_name ()
                && stripped.payload_bytes () == traced_application.payload_bytes ());
        auto corrupted_wire = traced_application_wire;
        /* Corrupt the first flow-id byte (after the 1-byte text8 length). */
        const auto flow_position = corrupted_wire.size () - 37;
        corrupted_wire[flow_position] = static_cast<std::uint8_t> ('Z');
        bool corrupted_rejected = false;
        try {
            (void) protocol::decode_application_payload (corrupted_wire);
        }
        catch (const protocol::service_wire_error_t &) {
            corrupted_rejected = true;
        }
        assert (corrupted_rejected);
        const auto corrupted_stripped =
          protocol::decode_application_payload (corrupted_wire, false);
        assert (!corrupted_stripped.flow_id
                && corrupted_stripped.payload_bytes () == traced_application.payload_bytes ());
        /* HWM accounting stays mode-independent and structural. */
        assert (
          protocol::application_payload_hwm_bytes (std::span<const std::uint8_t> (corrupted_wire))
          == traced_application.payload_bytes ().size ());
    }
    auto admission_descriptor =
      mesh::service_node_descriptor_t{"codec-mesh",
                                      std::vector<std::uint8_t>{'n', 'o', 'd', 'e'},
                                      1,
                                      7,
                                      "tcp://127.0.0.1:7000",
                                      {{"alpha", 100}},
                                      mesh::service_node_state_t::serving};
    admission_descriptor.security_identity = "test";
    admission_descriptor.application_version = 42;
    for (const auto kind :
         {protocol::command::hello, protocol::command::admit, protocol::command::update}) {
        const auto encoded = protocol::encode_route_mesh_admission (kind, admission_descriptor);
        assert (protocol::decode_route_mesh_admission (encoded, kind,
                                                       admission_descriptor.node_routing_id)
                == admission_descriptor);
    }
    assert (protocol::decode_reject (protocol::encode_reject (7)) == 7);
    const protocol::client_server_client_admission_t client_admission{"alpha", "security-a",
                                                                      1024 * 1024};
    assert (protocol::decode_client_server_client_admission (
              protocol::encode_client_server_client_admission (protocol::command::hello,
                                                               client_admission),
              protocol::command::hello)
            == client_admission);
    const protocol::client_server_server_admission_t server_admission{
      "alpha",
      {'s', 'e', 'r', 'v', 'e', 'r'},
      3,
      7,
      100,
      mesh::service_node_state_t::serving,
      "security-a",
      1024 * 1024,
      "tcp://127.0.0.1:7002"};
    assert (protocol::decode_client_server_server_admission (
              protocol::encode_client_server_server_admission (protocol::command::admit,
                                                               server_admission),
              protocol::command::admit)
            == server_admission);
    constexpr std::uint64_t correlation = 0x0102030405060708ULL;
    const auto node_request =
      protocol::encode_route_mesh_send (std::nullopt, application, 3, correlation);
    protocol::route_mesh_ingress_t decoded_node_request;
    protocol::read_route_mesh_ingress (protocol::message_bytes (node_request), 2, 3, true,
                                       decoded_node_request);
    assert (decoded_node_request.record.has_node_request ());
    assert (decoded_node_request.record.node_request ().correlation () == correlation);
    const auto channel_request =
      protocol::encode_route_mesh_send ("alpha", application, 3, correlation);
    protocol::route_mesh_ingress_t decoded_channel_request;
    protocol::read_route_mesh_ingress (protocol::message_bytes (channel_request), 2, 3, true,
                                       decoded_channel_request);
    assert (decoded_channel_request.record.has_channel_request ());
    assert (decoded_channel_request.record.channel_request ().correlation () == correlation);
    assert (decoded_channel_request.record.channel_request ().channel_name () == "alpha");
    const auto reply =
      protocol::decode_reply_header (protocol::encode_reply_header (correlation, 0, 0));
    assert (reply.correlation == correlation);
    assert (reply.terminal_result == 0);
    assert (reply.failure_code == 0);

    // GOLDEN - service-wire-v1.schema.json reply(20) byte layout.
    // `request-specific-tail` is a conditional-union WITHOUT `bodyLengthType`,
    // so the tail is written inline: prefix(5) + u64 correlation +
    // u32 terminalResult + u32 failureCode + tail. An empty tail therefore
    // yields exactly 21 bytes with no u16 tail-length field. These vectors are
    // byte-identical across C++/Java/Node/.NET.
    const std::vector<std::uint8_t> golden_empty_tail_reply{
      0x5a, 0x4d, 0x01, 0x14, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x00, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
    assert (protocol::encode_reply_header (7, 0, 0) == golden_empty_tail_reply);
    assert (golden_empty_tail_reply.size () == 21);
    const std::vector<std::uint8_t> golden_failure_reply{0x5a, 0x4d, 0x01, 0x14, 0x00, 0x00, 0x00,
                                                         0x00, 0x00, 0x00, 0x00, 0x00, 0x08, 0x00,
                                                         0x00, 0x00, 0x66, 0x00, 0x00, 0x00, 0x0e};
    assert (protocol::encode_reply_header (8, 102, 14) == golden_failure_reply);

    // Every ClientServer framework error mapping must be a canonical reply
    // header pair accepted by every language's service-wire decoder.
    const std::vector<std::pair<protocol::request_terminal_result, protocol::framework_error_code>>
      client_server_failure_pairs{{protocol::request_terminal_result::notFound,
                                   protocol::framework_error_code::handlerNotFound},
                                  {protocol::request_terminal_result::protocolError,
                                   protocol::framework_error_code::payloadDecodeFailed},
                                  {protocol::request_terminal_result::internalError,
                                   protocol::framework_error_code::routeNotConnected},
                                  {protocol::request_terminal_result::notFound,
                                   protocol::framework_error_code::requestTargetNotFound},
                                  {protocol::request_terminal_result::rejected,
                                   protocol::framework_error_code::requestRejected},
                                  {protocol::request_terminal_result::protocolError,
                                   protocol::framework_error_code::requestProtocolError},
                                  {protocol::request_terminal_result::internalError,
                                   protocol::framework_error_code::requestFailed}};
    for (const auto &[terminal_result, failure_code] : client_server_failure_pairs) {
        const auto mapped = protocol::decode_reply_header (
          protocol::encode_reply_header (correlation, static_cast<std::uint32_t> (terminal_result),
                                         static_cast<std::uint32_t> (failure_code)));
        assert (mapped.terminal_result == static_cast<std::uint32_t> (terminal_result));
        assert (mapped.failure_code == static_cast<std::uint32_t> (failure_code));
    }

    const std::vector<std::pair<protocol::request_terminal_result, protocol::framework_error_code>>
      mismatched_reply_pairs{{protocol::request_terminal_result::notFound,
                              protocol::framework_error_code::requestRejected},
                             {protocol::request_terminal_result::rejected,
                              protocol::framework_error_code::handlerNotFound}};
    for (const auto &[terminal_result, failure_code] : mismatched_reply_pairs) {
        bool encode_rejected = false;
        try {
            static_cast<void> (protocol::encode_reply_header (
              correlation, static_cast<std::uint32_t> (terminal_result),
              static_cast<std::uint32_t> (failure_code)));
        }
        catch (const protocol::service_wire_error_t &) {
            encode_rejected = true;
        }
        assert (encode_rejected);
    }

    const auto overwrite_u32 = [] (std::vector<std::uint8_t> &bytes, std::size_t offset,
                                   std::uint32_t value) {
        for (int shift = 24; shift >= 0; shift -= 8)
            bytes[offset++] = static_cast<std::uint8_t> (value >> shift);
    };
    for (const auto &[terminal_result, failure_code] : mismatched_reply_pairs) {
        auto malformed = protocol::encode_reply_header (
          correlation, 106,
          static_cast<std::uint32_t> (protocol::framework_error_code::requestRejected));
        overwrite_u32 (malformed, malformed.size () - 8,
                       static_cast<std::uint32_t> (terminal_result));
        overwrite_u32 (malformed, malformed.size () - 4, static_cast<std::uint32_t> (failure_code));
        bool decode_rejected = false;
        try {
            static_cast<void> (protocol::decode_reply_header (malformed));
        }
        catch (const protocol::service_wire_error_t &) {
            decode_rejected = true;
        }
        assert (decode_rejected);
    }

    // The channel-header contract does not require or restrict errorCode on decode.
    const messaging::envelope_codec_t envelope_codec;
    const auto invalid_error_header = [&] (std::optional<std::string> error_code) {
        zlink::framework::channel::v1::ChannelHeader wire;
        // channel-header-v1.proto: ERROR = 5. Windows headers define ERROR as a macro,
        // so name the value the way envelope_codec.cpp does (cast from the number).
        wire.set_kind (static_cast<zlink::framework::channel::v1::ChannelKind> (5));
        wire.set_channel_name ("test");
        wire.set_message_name ("reply");
        wire.set_content_type ("application/json");
        wire.set_correlation_id ("request-1");
        wire.set_error_message ("failed");
        if (error_code)
            wire.set_error_code (*error_code);
        return envelope_codec.decode_header (zlink::message_t::from (wire.SerializeAsString ()));
    };
    const auto missing_error_code = invalid_error_header (std::nullopt);
    assert (missing_error_code);
    const auto unknown_error_code = invalid_error_header ("invented_error");
    assert (unknown_error_code);
    const protocol::spot_route_fence_t spot_fence{
      {'s', 'p', 'o', 't'}, 3, {'n', 'o', 'd', 'e'}, 5, 7, 8};
    const auto spot_frame = protocol::encode_route_mesh_spot (
      {{9, correlation}, 0, correlation, "source", spot_fence}, application, 3);
    protocol::route_mesh_ingress_t spot_ingress;
    protocol::read_route_mesh_ingress (protocol::message_bytes (spot_frame), 2, 3, true,
                                       spot_ingress);
    assert (spot_ingress.record.has_spot_request ());
    const auto spot_request = protocol::read_route_mesh_spot (spot_ingress.record);
    assert (spot_request.correlation == correlation);
    assert ((spot_request.operation == protocol::wire_operation_id_t{9, correlation}));
    assert (spot_request.message_follow_hop_count == 0);
    assert (spot_request.target == spot_fence);
    const protocol::actor_route_fence_t actor_fence{"actor-1", 11, {'n', 'o', 'd', 'e'}, 5, 9, 10};
    const std::optional<std::pair<std::string, std::uint64_t>> source_actor{
      std::pair{"actor-0", 4}};
    const auto actor_frame = protocol::encode_route_mesh_actor (
      {{9, correlation}, 0, std::nullopt, source_actor, actor_fence}, application, 3);
    protocol::route_mesh_ingress_t actor_ingress;
    protocol::read_route_mesh_ingress (protocol::message_bytes (actor_frame), 2, 3, false,
                                       actor_ingress);
    assert (actor_ingress.record.has_actor_send ());
    const auto actor_send = protocol::read_route_mesh_actor (actor_ingress.record);
    assert (!actor_send.correlation);
    assert ((actor_send.operation == protocol::wire_operation_id_t{9, correlation}));
    assert (actor_send.message_follow_hop_count == 0);
    assert (actor_send.source_actor == source_actor);
    assert (actor_send.target == actor_fence);
    const protocol::actor_message_header_t::bound_session_source_t bound_session_source{
      {'s', 'e', 's', 's'}, 17, 23};
    const auto bound_actor_frame = protocol::encode_route_mesh_actor (
      {{9, correlation}, 0, std::nullopt, source_actor, actor_fence, bound_session_source},
      application, 3);
    protocol::route_mesh_ingress_t bound_actor_ingress;
    protocol::read_route_mesh_ingress (protocol::message_bytes (bound_actor_frame), 2, 3, false,
                                       bound_actor_ingress);
    assert (bound_actor_ingress.record.has_actor_send ());
    const auto bound_actor_send = protocol::read_route_mesh_actor (bound_actor_ingress.record);
    assert (bound_actor_send.bound_session_source == bound_session_source);

    auto incomplete_bound_session = bound_actor_ingress.record;
    incomplete_bound_session.mutable_actor_send ()
      ->mutable_bound_session_tail ()
      ->clear_source_session_rid ();
    const auto incomplete_frame =
      zlink::message_t::from (incomplete_bound_session.SerializeAsString ());
    bool incomplete_bound_session_rejected = false;
    try {
        protocol::route_mesh_ingress_t decoded;
        protocol::read_route_mesh_ingress (protocol::message_bytes (incomplete_frame), 2, 3, false,
                                           decoded);
    }
    catch (const protocol::service_wire_error_t &) {
        incomplete_bound_session_rejected = true;
    }
    assert (incomplete_bound_session_rejected);

    bool zero_bound_session_sequence_rejected = false;
    try {
        static_cast<void> (protocol::encode_route_mesh_actor (
          {{9, correlation},
           0,
           std::nullopt,
           source_actor,
           actor_fence,
           protocol::actor_message_header_t::bound_session_source_t{{'s', 'e', 's', 's'}, 17, 0}},
          application, 3));
    }
    catch (const protocol::service_wire_error_t &) {
        zero_bound_session_sequence_rejected = true;
    }
    assert (zero_bound_session_sequence_rejected);
    const protocol::actor_route_fence_t follow_target{"actor-1", 11, {'t', 'a', 'r', 'g', 'e', 't'},
                                                      6,         12, 13};
    const protocol::message_follow_notice_t follow_notice{actor_fence, follow_target,    1, 1,
                                                          4096,        {9, correlation}, 77};
    assert (protocol::decode_message_follow (protocol::encode_message_follow (follow_notice))
            == follow_notice);
    const protocol::message_follow_notice_t one_way_follow_notice{
      actor_fence, follow_target, 1, 1, 4096, {9, correlation}, 0};
    assert (
      protocol::decode_message_follow (protocol::encode_message_follow (one_way_follow_notice))
      == one_way_follow_notice);
    const protocol::user_spot_create_header_t user_spot_create{
      correlation,
      {4, 5},
      {'s', 'o', 'u', 'r', 'c', 'e'},
      7,
      {'s', 'p', 'o', 't'},
      "room",
      {"reservation-1", "store-1", 9, 11, {'t', 'a', 'r', 'g', 'e', 't'}, 13, "owner-1", 15, 1},
      1700000000000ULL};
    assert (protocol::decode_user_spot_create_header (
              protocol::encode_user_spot_create_header (user_spot_create))
            == user_spot_create);
    const protocol::instance_spot_activation_header_t instance_activation{
      {{'t', 'a', 'r', 'g', 'e', 't'},
       7,
       "spot-1",
       "main",
       "quest",
       "descriptor-9",
       1700000000000ULL},
      3,
      {'s', 'o', 'u', 'r', 'c', 'e'},
      std::string ("entry"),
      true,
      {0, 9},
      11,
      true};
    const auto instance_metadata = from_hex ("01010574726163650003616263");
    const auto encode_instance = [&] (const auto &record) {
        return protocol::encode_instance_spot_service_record (
          record, instance_metadata, application.packet_name (), application.content_type (), 3);
    };
    const auto encoded_instance_activation = encode_instance (instance_activation);
    protocol::route_mesh_ingress_t instance_ingress;
    protocol::read_route_mesh_ingress (encoded_instance_activation, 2, 3, true, instance_ingress);
    assert (instance_ingress.record.has_instance_spot ());
    assert (protocol::read_instance_spot_service_record (instance_ingress.record).activation
            == instance_activation);
    auto trailing_instance_activation = encoded_instance_activation;
    trailing_instance_activation.push_back (0);
    bool rejected_instance_activation = false;
    try {
        protocol::route_mesh_ingress_t decoded;
        protocol::read_route_mesh_ingress (trailing_instance_activation, 2, 3, true, decoded);
    }
    catch (const protocol::service_wire_error_t &) {
        rejected_instance_activation = true;
    }
    assert (rejected_instance_activation);
    auto ready_instance = instance_activation;
    ready_instance.target.mesh_name.clear ();
    ready_instance.target.stable_type.clear ();
    ready_instance.target.descriptor_version.clear ();
    ready_instance.target.deadline_unix_ms = 0;
    ready_instance.target.object_generation = 13;
    ready_instance.target.authority_owner_generation = 17;
    ready_instance.target.owner_id = "owner-1";
    ready_instance.target.owner_lease_generation = 19;
    ready_instance.target.store_version = "store-23";
    for (const bool intent : {false, true}) {
        ready_instance.target.instance_intent = intent;
        const auto encoded_ready = encode_instance (ready_instance);
        protocol::route_mesh_ingress_t ready_ingress;
        protocol::read_route_mesh_ingress (encoded_ready, 2, 3, true, ready_ingress);
        assert (ready_ingress.record.instance_spot ().route ().has_case_1 ());
        assert (protocol::read_instance_spot_service_record (ready_ingress.record).activation
                == ready_instance);
        ready_ingress.record.mutable_instance_spot ()->mutable_route ()->mutable_case_1 ()
          ->clear_instance_intent ();
        const auto invalid_intent = zlink::message_t::from (ready_ingress.record.SerializeAsString ());
        bool rejected_intent = false;
        try {
            protocol::route_mesh_ingress_t decoded;
            protocol::read_route_mesh_ingress (protocol::message_bytes (invalid_intent), 2, 3,
                                               true, decoded);
        }
        catch (const protocol::service_wire_error_t &) {
            rejected_intent = true;
        }
        assert (rejected_intent);
    }
    const protocol::instance_activation_recovery_t instance_recovery{
      instance_activation,
      from_hex ("01010574726163650003616263"),
      {"quest.start", "application/json", {'{', '"', 'x', '"', ':', '1', '}'}}};
    const auto recovery_fixture = nlohmann::json::parse (
      std::ifstream (ZLINK_INSTANCE_ACTIVATION_RECOVERY_GOLDEN_PATH));
    const auto golden_instance_recovery =
      from_hex (recovery_fixture.at ("canonical").at (0).at ("hex").get<std::string> ());
    assert (protocol::encode_instance_activation_recovery (instance_recovery)
            == golden_instance_recovery);
    assert (protocol::decode_instance_activation_recovery (golden_instance_recovery)
            == instance_recovery);
    auto without_metadata = instance_recovery;
    without_metadata.metadata.reset ();
    without_metadata.activation.has_metadata = false;
    auto with_empty_metadata = without_metadata;
    with_empty_metadata.metadata.emplace ();
    const auto normalized_instance_recovery =
      protocol::encode_instance_activation_recovery (with_empty_metadata);
    assert (normalized_instance_recovery
            == protocol::encode_instance_activation_recovery (without_metadata));
    assert (protocol::decode_instance_activation_recovery (normalized_instance_recovery)
            == without_metadata);
    auto corrupt_instance_recovery = golden_instance_recovery;
    corrupt_instance_recovery.back () ^= 1;
    bool rejected_instance_recovery = false;
    try {
        (void) protocol::decode_instance_activation_recovery (corrupt_instance_recovery);
    }
    catch (const protocol::service_wire_error_t &) {
        rejected_instance_recovery = true;
    }
    assert (rejected_instance_recovery);
    const protocol::user_spot_close_header_t user_spot_close{
      correlation,
      {6, 7},
      {'s', 'o', 'u', 'r', 'c', 'e'},
      7,
      {{'s', 'p', 'o', 't'}, 9, {'t', 'a', 'r', 'g', 'e', 't'}, 13, 11, "store-2"},
      1700000001000ULL};
    assert (protocol::decode_user_spot_close_header (
              protocol::encode_user_spot_close_header (user_spot_close))
            == user_spot_close);
    const auto create_reply =
      protocol::decode_user_spot_create_reply (protocol::encode_user_spot_create_reply (
        correlation, 0, 0, protocol::user_spot_create_result_t::created, {'s', 'p', 'o', 't'}, 9));
    assert (create_reply.header.correlation == correlation);
    assert (create_reply.result == protocol::user_spot_create_result_t::created);
    assert (create_reply.object_generation == 9);
    const auto close_reply = protocol::decode_user_spot_close_reply (
      protocol::encode_user_spot_close_reply (correlation, 0, 0, true));
    assert (close_reply.closed);
    const auto stale_create_reply =
      protocol::decode_user_spot_create_reply (protocol::encode_user_spot_create_reply (
        correlation, 107,
        static_cast<std::uint32_t> (protocol::framework_error_code::spotGenerationStale),
        protocol::user_spot_create_result_t::rejected, {}, 0));
    assert (stale_create_reply.header.failure_code == 33);
    const auto type_mismatch_create_reply =
      protocol::decode_user_spot_create_reply (protocol::encode_user_spot_create_reply (
        correlation, 107,
        static_cast<std::uint32_t> (protocol::framework_error_code::spotTypeMismatch),
        protocol::user_spot_create_result_t::rejected, {}, 0));
    assert (type_mismatch_create_reply.header.failure_code
            == static_cast<std::uint32_t> (protocol::framework_error_code::spotTypeMismatch));
    const auto moving_close_reply =
      protocol::decode_user_spot_close_reply (protocol::encode_user_spot_close_reply (
        correlation, 107, static_cast<std::uint32_t> (protocol::framework_error_code::spotMoving),
        false));
    assert (moving_close_reply.header.failure_code
            == static_cast<std::uint32_t> (protocol::framework_error_code::spotMoving));
    const auto deadline_create_reply =
      protocol::decode_user_spot_create_reply (protocol::encode_user_spot_create_reply (
        correlation, 101, 0, protocol::user_spot_create_result_t::rejected, {}, 0));
    assert (deadline_create_reply.header.terminal_result == 101);
    const auto busy_create_reply =
      protocol::decode_user_spot_create_reply (protocol::encode_user_spot_create_reply (
        correlation, 108, 0, protocol::user_spot_create_result_t::rejected, {}, 0));
    assert (busy_create_reply.header.terminal_result == 108);
    auto trailing_user_spot_create = protocol::encode_user_spot_create_header (user_spot_create);
    trailing_user_spot_create.push_back (0);
    bool rejected_user_spot_create = false;
    try {
        (void) protocol::decode_user_spot_create_header (trailing_user_spot_create);
    }
    catch (const protocol::service_wire_error_t &) {
        rejected_user_spot_create = true;
    }
    assert (rejected_user_spot_create);
    for (auto malformed_payload :
         std::vector<std::vector<std::uint8_t>>{[&] {
                                                    auto value = application_wire;
                                                    value[0] = 2;
                                                    return value;
                                                }(),
                                                [&] {
                                                    auto value = application_wire;
                                                    value[4] += 1;
                                                    return value;
                                                }(),
                                                [&] {
                                                    auto value = application_wire;
                                                    value.push_back (0);
                                                    return value;
                                                }(),
                                                [&] {
                                                    auto value = application_wire;
                                                    value[6] = 0xc0;
                                                    return value;
                                                }()}) {
        bool rejected = false;
        try {
            static_cast<void> (protocol::decode_application_payload (malformed_payload));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }

    const protocol::session_relocation_seal_t session_seal{{1, 2},
                                                           {"coord", 3, {0xc1}, 4, "v5"},
                                                           protocol::relocation_role_t::source,
                                                           {"actor", 6, {0xe1}, 14, 10, 15},
                                                           {0xa1},
                                                           7,
                                                           "owner",
                                                           8,
                                                           {0xb1},
                                                           9,
                                                           {0xd1},
                                                           12};

    const protocol::reply_relay_t reply_relay{
      {1, 2},
      3,
      {4, 5},
      6,
      {"coordinator", 7, {'n', 'o', 'd', 'e', '-', 'a'}, 11, "store-3"},
      8,
      9,
      101,
      protocol::framework_error_code::none};
    const auto encoded_reply_relay = protocol::encode_reply_relay (reply_relay);
    assert (encoded_reply_relay
            == from_hex ("5a4d012100000000000000000100000000000000020000000000000003020054"
                         "0000000000000004000000000000000500000000000000060b636f6f7264696e"
                         "61746f720000000000000007066e6f64652d61000000000000000b000773746f"
                         "72652d33000000000000000800000000000000090000006500000000"));
    assert (protocol::decode_reply_relay (encoded_reply_relay) == reply_relay);

    const protocol::reply_relay_ack_t reply_relay_ack{
      {4, 5},
      reply_relay.coordinator,
      {1, 2},
      3,
      {"source", 13, {'n', 'o', 'd', 'e', '-', 's'}, 17},
      protocol::reply_relay_ack_status_t::already_terminal};
    const auto encoded_reply_relay_ack = protocol::encode_reply_relay_ack (reply_relay_ack);
    assert (protocol::decode_reply_relay_ack (encoded_reply_relay_ack) == reply_relay_ack);
    const auto reject_trailing_byte = [] (auto bytes, const auto &decode) {
        bytes.push_back (0);
        bool rejected = false;
        try {
            (void) decode (bytes);
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    };
    reject_trailing_byte (encoded_reply_relay, protocol::decode_reply_relay);
    reject_trailing_byte (encoded_reply_relay_ack, protocol::decode_reply_relay_ack);
    {
        auto invalid = reply_relay;
        invalid.terminal_result = 102;
        bool rejected = false;
        try {
            static_cast<void> (protocol::encode_reply_relay (invalid));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }
    {
        zlink::framework::service::v1::ServiceRecord record;
        assert (protocol::parse_service_record_head (encoded_reply_relay_ack, record));
        record.mutable_reply_relay_ack ()->clear_status ();
        auto invalid_string = record.SerializeAsString ();
        const std::vector<std::uint8_t> invalid (invalid_string.begin (), invalid_string.end ());
        bool rejected = false;
        try {
            static_cast<void> (protocol::decode_reply_relay_ack (invalid));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }
    {
        auto invalid = reply_relay_ack;
        invalid.reply_route_id = 0;
        bool rejected = false;
        try {
            static_cast<void> (protocol::encode_reply_relay_ack (invalid));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }

    const auto encoded_session_seal = protocol::encode_session_relocation_seal (session_seal);
    assert (protocol::decode_session_relocation_seal (encoded_session_seal) == session_seal);
    const protocol::session_relocation_sealed_t session_sealed{
      session_seal.relocation,
      session_seal.coordinator,
      session_seal.actor,
      session_seal.session_owner_node_routing_id,
      session_seal.session_owner_node_generation,
      session_seal.session_owner_id,
      session_seal.session_owner_lease_generation,
      session_seal.session_routing_id,
      session_seal.binding_generation};
    assert (protocol::decode_session_relocation_sealed (
              protocol::encode_session_relocation_sealed (session_sealed))
            == session_sealed);

    const protocol::session_relocation_route_t session_route{
      {1, 2},
      {"coord", 3, {0xc1}, 4, "v5"},
      protocol::relocation_role_t::target,
      {"actor", 6},
      {0xa1},
      7,
      "owner",
      8,
      {0xb1},
      9,
      {protocol::session_relocation_route_action_t::commit, 10, 11, {0xd1}, 12, 0, 13}};
    const auto encoded_session_route = protocol::encode_session_relocation_route (session_route);
    assert (protocol::decode_session_relocation_route (encoded_session_route) == session_route);
    auto abort_session_route = session_route;
    abort_session_route.sender_role = protocol::relocation_role_t::source;
    abort_session_route.route = {
      protocol::session_relocation_route_action_t::abort, 0, 0, {}, 0, 10};
    assert (protocol::decode_session_relocation_route (
              protocol::encode_session_relocation_route (abort_session_route))
            == abort_session_route);

    {
        auto malformed = encoded_session_route;
        malformed.push_back (0);
        bool rejected = false;
        try {
            static_cast<void> (protocol::decode_session_relocation_route (malformed));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }

    auto data_record = frozen_source (1);
    auto &data_source = *data_record.mutable_source ()->mutable_case_1 ();
    data_source.set_source_node_rid ("n");
    data_source.set_source_node_generation (1);
    data_source.set_source_owner_id ("request-source");
    data_source.set_source_owner_lease_generation (6);
    set_frozen_operation (data_record, frozen_pb::MESH_OPERATION_KIND_SPOT_REQUEST, 42);
    data_record.mutable_reply_route ()->mutable_case_3 ()->set_reply_route_id (99);
    auto &data_body = *data_record.mutable_body ()->mutable_case_6 ();
    auto &data_target = *data_body.mutable_target_spot ();
    data_target.set_spot_id ("room");
    data_target.set_spot_object_generation (1);
    data_target.set_target_node_rid ("m");
    data_target.set_target_node_generation (2);
    data_target.set_expected_authority_owner_generation (7);
    data_target.set_expected_owner_lease_generation (1);
    data_body.mutable_payload_descriptor ()->set_packet_name ("ChatRequest");
    data_body.mutable_payload_descriptor ()->set_content_type ("application/json");
    const std::string_view data_payload = "{\"id\":1}";
    const auto frozen_data = fixture::frame_saved_turn (
      data_record, {reinterpret_cast<const std::uint8_t *> (data_payload.data ()),
                    data_payload.size ()});
    std::string relocation_data_hex =
      "5a4d011f000000000000000004000000000000000500000000000000060b636f6f7264696e61746f720000000000"
      "000007066e6f64652d61000000000000000b000773746f72652d33010200170673706f742d310000000000000009"
      "000000000000000a";
    for (const auto byte : frozen_data) {
        relocation_data_hex.push_back ("0123456789abcdef"[byte >> 4]);
        relocation_data_hex.push_back ("0123456789abcdef"[byte & 15]);
    }
    const std::vector<std::string> relocation_control_golden{
      "5a4d011e000000000000000004000000000000000500000000000000060b636f6f7264696e61746f720000000000"
      "000007066e6f64652d61000000000000000b000773746f72652d33066e6f64652d62000000000000000c0c746172"
      "6765742d6f776e657200000000000000080200170673706f742d310000000000000009000000000000000a02",
      relocation_data_hex,
      "5a4d0122000000000000000004000000000000000500000000000000060b636f6f7264696e61746f720000000000"
      "000007066e6f64652d61000000000000000b000773746f72652d33010200170673706f742d310000000000000009"
      "000000000000000a0000000000000003e3069283",
      command_golden (ZLINK_RELOCATION_CONTROL_GOLDEN_PATH, 40),
      /* relocationStateChunk (golden): no payloadStage byte; chunkOrdinal
       * follows object directly. */
      "5a4d0134000000000000000004000000000000000500000000000000060b636f6f7264696e61746f720000000000"
      "000007066e6f64652d61000000000000000b000773746f72652d33010200170673706f742d310000000000000009"
      "000000000000000a0000000000000010000102030405060708090a0b0c0d0e0f",
      "5a4d0134000000000000000004000000000000000500000000000000060b636f6f7264696e61746f720000000000"
      "000007066e6f64652d61000000000000000b000773746f72652d33010200170673706f742d310000000000000009"
      "000000000000000a00000001000000081011121314151617"};
    std::vector<protocol::relocation_control_t> decoded_controls;
    for (const auto fixture : relocation_control_golden) {
        const auto bytes = from_hex (fixture);
        const auto decoded = protocol::decode_relocation_control (bytes);
        assert (protocol::encode_relocation_control (decoded) == bytes);
        decoded_controls.push_back (decoded);
        auto truncated = bytes;
        truncated.pop_back ();
        bool rejected = false;
        try {
            static_cast<void> (protocol::decode_relocation_control (truncated));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }
    assert (std::holds_alternative<protocol::relocation_ready_t> (decoded_controls[0]));
    assert (std::holds_alternative<protocol::relocation_data_t> (decoded_controls[1]));
    assert (std::holds_alternative<protocol::relocation_cutover_t> (decoded_controls[2]));
    assert (std::holds_alternative<protocol::relocation_prepare_t> (decoded_controls[3]));
    assert (std::holds_alternative<protocol::relocation_state_t> (decoded_controls[4]));
    assert (std::holds_alternative<protocol::relocation_state_t> (decoded_controls[5]));
    const auto &ready = std::get<protocol::relocation_ready_t> (decoded_controls[0]);
    const auto &data = std::get<protocol::relocation_data_t> (decoded_controls[1]);
    const auto &cutover = std::get<protocol::relocation_cutover_t> (decoded_controls[2]);
    const auto &prepare = std::get<protocol::relocation_prepare_t> (decoded_controls[3]);
    const auto &state_chunk = std::get<protocol::relocation_state_t> (decoded_controls[4]);
    const auto &state_final_chunk = std::get<protocol::relocation_state_t> (decoded_controls[5]);
    assert (ready.sender_role == protocol::relocation_role_t::target);
    {
        const protocol::relocation_failed_t failure{
          ready.relocation,
          ready.target_attempt_generation,
          ready.coordinator,
          ready.target,
          ready.object,
          protocol::relocation_role_t::target,
          static_cast<std::uint32_t> (protocol::framework_error_code::relocationDataLost)};
        const auto encoded = protocol::encode_relocation_control (failure);
        assert (encoded[3] == static_cast<std::uint8_t> (protocol::command::relocationFailed));
        const auto decoded = protocol::decode_relocation_control (encoded);
        assert (std::get<protocol::relocation_failed_t> (decoded) == failure);
    }
    assert (data.sender_role == protocol::relocation_role_t::source);
    assert (data.record.kind == protocol::frozen_record_kind_t::spot_request);
    assert (cutover.sender_role == protocol::relocation_role_t::source);
    assert (cutover.boundary_record_count == 3);
    assert (cutover.boundary_checksum_crc32c == 0xe3069283u);
    assert (prepare.initiator_role == protocol::relocation_role_t::source);
    assert (prepare.deadline_unix_ms != 0);
    {
        for (const auto deadline : {std::uint64_t{0}, std::numeric_limits<std::uint64_t>::max ()}) {
            auto invalid = prepare;
            invalid.deadline_unix_ms = deadline;
            bool rejected = false;
            try {
                (void) protocol::encode_relocation_control (invalid);
            }
            catch (const protocol::service_wire_error_t &) {
                rejected = true;
            }
            assert (rejected);
        }
        namespace messaging = zlink::framework::runtime::messaging;
        const auto zero_deadline = messaging::request_deadline_from_unix_ms (0);
        const auto expired_deadline = messaging::request_deadline_from_unix_ms (1);
        const auto observed_now = std::chrono::steady_clock::now ();
        assert (zero_deadline <= observed_now);
        assert (expired_deadline <= observed_now);
        assert (
          messaging::request_deadline_from_unix_ms (std::numeric_limits<std::uint64_t>::max ())
          == std::chrono::steady_clock::time_point::max ());
        assert (messaging::request_deadline_unix_ms (std::chrono::steady_clock::time_point::min ())
                == 1);
    }
    assert (prepare.payload_total_length == 24);
    assert (prepare.payload_chunk_count == 2);
    assert (prepare.payload_checksum_crc32c == 0x29bc8795u);
    assert (state_chunk.sender_role == protocol::relocation_role_t::source);
    assert (state_chunk.chunk_ordinal == 0);
    assert (state_chunk.chunk_data.size () == 16);
    assert (state_final_chunk.chunk_ordinal == 1);
    assert (state_final_chunk.chunk_data.size () == 8);
    {
        /* prepare manifest checksum matches the CRC-32C convention over the
         * 24-byte payload split into the two relocationState chunks. */
        std::vector<std::uint8_t> payload = state_chunk.chunk_data;
        payload.insert (payload.end (), state_final_chunk.chunk_data.begin (),
                        state_final_chunk.chunk_data.end ());
        assert (payload.size () == prepare.payload_total_length);
        assert (protocol::relocation_checksum_crc32c (payload) == prepare.payload_checksum_crc32c);
        const std::string_view check_input{"123456789"};
        assert (
          protocol::relocation_checksum_crc32c (std::span<const std::uint8_t>{
            reinterpret_cast<const std::uint8_t *> (check_input.data ()), check_input.size ()})
          == 0xe3069283u);
    }
    {
        /* golden malformed: zero target attempt generation, truncated chunk
         * data, and a trailing byte are all rejected. */
        const std::vector<std::string_view> malformed{
          "5a4d0134000000000000000004000000000000000500000000000000000b636f6f7264696e61746f72000000"
          "0000000007066e6f64652d61000000000000000b000773746f72652d33010200170673706f742d3100000000"
          "00000009000000000000000a0000000000000010000102030405060708090a0b0c0d0e0f",
          "5a4d0134000000000000000004000000000000000500000000000000060b636f6f7264696e61746f72000000"
          "0000000007066e6f64652d61000000000000000b000773746f72652d33010200170673706f742d3100000000"
          "00000009000000000000000a0000000000000010000102030405060708090a0b0c0d0e",
          "5a4d0134000000000000000004000000000000000500000000000000060b636f6f7264696e61746f72000000"
          "0000000007066e6f64652d61000000000000000b000773746f72652d33010200170673706f742d3100000000"
          "00000009000000000000000a0000000000000010000102030405060708090a0b0c0d0e0f00"};
        for (const auto fixture : malformed) {
            bool rejected = false;
            try {
                static_cast<void> (protocol::decode_relocation_control (from_hex (fixture)));
            }
            catch (const protocol::service_wire_error_t &) {
                rejected = true;
            }
            assert (rejected);
        }
    }

    std::vector<std::vector<std::uint8_t>> frozen_records;
    auto add = [&] (frozen_pb::FrozenRecord record, bool application = true) {
        if (application && !record.body ().has_case_11 ())
            add_frozen_metadata (record);
        frozen_records.push_back (fixture::frame_saved_turn (
          record, application ? std::span<const std::uint8_t> (frozen_payload)
                              : std::span<const std::uint8_t>{}));
    };
    auto saved_node_send = frozen_source (1);
    *saved_node_send.mutable_body ()->mutable_case_1 ()->mutable_payload_descriptor () =
      frozen_descriptor ();
    add (saved_node_send);
    auto saved_node_request = frozen_source (4);
    set_frozen_operation (saved_node_request, frozen_pb::MESH_OPERATION_KIND_NODE_REQUEST, 1);
    saved_node_request.mutable_reply_route ()->mutable_case_1 ()->set_reply_route_id (12);
    *saved_node_request.mutable_body ()->mutable_case_2 ()->mutable_payload_descriptor () =
      frozen_descriptor ();
    add (saved_node_request);
    auto saved_channel_send = frozen_source (2);
    auto &channel_send_body = *saved_channel_send.mutable_body ()->mutable_case_3 ();
    channel_send_body.set_channel_name ("channel");
    *channel_send_body.mutable_payload_descriptor () = frozen_descriptor ();
    add (saved_channel_send);
    auto saved_channel_request = frozen_source (3);
    set_frozen_operation (saved_channel_request, frozen_pb::MESH_OPERATION_KIND_CHANNEL_REQUEST, 2);
    saved_channel_request.mutable_reply_route ()->mutable_case_2 ()->set_reply_route_id (13);
    auto &channel_request_body = *saved_channel_request.mutable_body ()->mutable_case_4 ();
    channel_request_body.set_channel_name ("channel");
    *channel_request_body.mutable_payload_descriptor () = frozen_descriptor ();
    add (saved_channel_request);
    auto saved_spot_send = frozen_source (1);
    set_frozen_operation (saved_spot_send, frozen_pb::MESH_OPERATION_KIND_UNSPECIFIED, 3);
    auto &spot_send_body = *saved_spot_send.mutable_body ()->mutable_case_5 ();
    *spot_send_body.mutable_target_spot () = frozen_spot ();
    *spot_send_body.mutable_payload_descriptor () = frozen_descriptor ();
    add (saved_spot_send);
    auto saved_spot_request = frozen_source (4);
    set_frozen_operation (saved_spot_request, frozen_pb::MESH_OPERATION_KIND_SPOT_REQUEST, 4);
    saved_spot_request.mutable_reply_route ()->mutable_case_3 ()->set_reply_route_id (14);
    auto &spot_request_body = *saved_spot_request.mutable_body ()->mutable_case_6 ();
    *spot_request_body.mutable_target_spot () = frozen_spot ();
    *spot_request_body.mutable_payload_descriptor () = frozen_descriptor ();
    add (saved_spot_request);
    auto saved_multicast = frozen_source (2);
    auto &multicast_body = *saved_multicast.mutable_body ()->mutable_case_7 ();
    multicast_body.set_channel_name ("channel");
    multicast_body.set_topic ("topic");
    *multicast_body.mutable_payload_descriptor () = frozen_descriptor ();
    add (saved_multicast);
    auto saved_spot_control = frozen_source (1);
    set_frozen_operation (saved_spot_control, static_cast<frozen_pb::MeshOperationKind> (8), 5);
    *saved_spot_control.mutable_body ()->mutable_case_8 ()->mutable_control ()
       ->mutable_case_1 ()->mutable_current () = frozen_membership ();
    add (saved_spot_control, false);
    auto saved_actor_send = frozen_source (3);
    set_frozen_operation (saved_actor_send, frozen_pb::MESH_OPERATION_KIND_UNSPECIFIED, 6);
    auto &actor_send_body = *saved_actor_send.mutable_body ()->mutable_case_9 ();
    *actor_send_body.mutable_target_actor () = frozen_actor ();
    *actor_send_body.mutable_payload_descriptor () = frozen_descriptor ();
    add (saved_actor_send);
    auto saved_actor_request = frozen_source (4);
    set_frozen_operation (saved_actor_request, frozen_pb::MESH_OPERATION_KIND_ACTOR_REQUEST, 7);
    saved_actor_request.mutable_reply_route ()->mutable_case_4 ()->set_reply_route_id (15);
    auto &actor_request_body = *saved_actor_request.mutable_body ()->mutable_case_10 ();
    *actor_request_body.mutable_target_actor () = frozen_actor ();
    *actor_request_body.mutable_payload_descriptor () = frozen_descriptor ();
    add (saved_actor_request);
    auto saved_completion = frozen_source (1);
    set_frozen_operation (saved_completion, frozen_pb::MESH_OPERATION_KIND_ACTOR_REQUEST, 8);
    saved_completion.mutable_reply_route ()->mutable_case_4 ()->set_reply_route_id (16);
    auto &completion_body = *saved_completion.mutable_body ()->mutable_case_11 ();
    completion_body.set_terminal_result (frozen_pb::REQUEST_TERMINAL_RESULT_OK);
    *completion_body.mutable_payload_descriptor () = frozen_descriptor ();
    add (saved_completion);
    auto saved_send_ready = frozen_source (1);
    saved_send_ready.mutable_body ()->mutable_case_12 ()->mutable_destination ()
      ->mutable_case_1 ()->set_target_node_rid ("node-t");
    add (saved_send_ready, false);
    auto saved_relocation_control = frozen_source (1);
    auto &control = *saved_relocation_control.mutable_body ()->mutable_case_13 ()->mutable_control ();
    control.set_phase (frozen_pb::RELOCATION_PHASE_COMMITTED);
    control.set_role (frozen_pb::RELOCATION_ROLE_SOURCE);
    control.mutable_relocation ()->set_high (4);
    control.mutable_relocation ()->set_low (5);
    auto &object = *control.mutable_object ()->mutable_case_2 ();
    object.set_spot_id ("spot-1");
    object.set_spot_object_generation (9);
    object.set_expected_authority_owner_generation (10);
    control.set_terminal_result (frozen_pb::REQUEST_TERMINAL_RESULT_OK);
    add (saved_relocation_control, false);
    auto saved_instance_request = frozen_source (2);
    set_frozen_operation (saved_instance_request, frozen_pb::MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST,
                          9);
    saved_instance_request.mutable_reply_route ()->mutable_case_5 ()->set_reply_route_id (17);
    auto &instance_body = *saved_instance_request.mutable_body ()->mutable_case_14 ();
    auto &cold = *instance_body.mutable_route ()->mutable_case_2 ();
    cold.set_target_node_rid ("node-t");
    cold.set_target_node_generation (5);
    cold.set_target_spot_id ("spot-1");
    cold.set_target_mesh_name ("mesh");
    cold.set_stable_type ("instance-type");
    cold.set_target_descriptor_version ("descriptor-v1");
    cold.set_deadline_unix_ms (1000);
    instance_body.set_source_node_generation (8);
    instance_body.set_operation_kind (frozen_pb::INSTANCE_OPERATION_KIND_REQUEST);
    *instance_body.mutable_payload_descriptor () = frozen_descriptor ();
    add (saved_instance_request);
    assert (frozen_records.size () == 14);
    for (std::size_t index = 0; index < frozen_records.size (); ++index) {
        const auto decoded = protocol::decode_frozen_record (frozen_records[index]);
        assert (static_cast<std::uint8_t> (decoded.kind) == index + 1);
        assert (protocol::encode_frozen_record (decoded) == frozen_records[index]);
        auto truncated = frozen_records[index];
        truncated.pop_back ();
        bool rejected = false;
        try {
            static_cast<void> (protocol::decode_frozen_record (truncated));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }
    {
        protocol::frozen_application_record_t typed;
        typed.source_kind = protocol::frozen_source_kind_t::actor;
        typed.source = {.owner_id = "source-owner",
                        .lease_generation = 7,
                        .node_routing_id = {0x31},
                        .node_generation = 9};
        typed.source_actor = std::pair{std::string{"source-actor"}, 3u};
        typed.metadata = {{"trace", "capture"}};
        typed.operation = {11, 12};
        typed.body = protocol::frozen_spot_application_body_t{
          .target = {.spot_id = "target-spot",
                     .object_generation = 4,
                     .target_node_routing_id = {0x41},
                     .target_node_generation = 5,
                     .authority_owner_generation = 6},
          .expected_owner_lease_generation = 7,
          .application = {"Packet", "application/json", {0x7b, 0x7d}}};
        for (const auto &[kind, operation_kind] :
             std::array{std::pair{protocol::frozen_record_kind_t::spot_send, 0u},
                        std::pair{protocol::frozen_record_kind_t::spot_request, 3u}}) {
            typed.kind = kind;
            typed.operation_kind = operation_kind;
            typed.reply_route_id =
              operation_kind == 3 ? std::make_optional<std::uint64_t> (44) : std::nullopt;
            const auto encoded = protocol::encode_frozen_application_record (typed);
            assert (encoded.kind == kind);
            assert (encoded.canonical_bytes == protocol::encode_frozen_record (encoded));
            const auto summary = protocol::summarize_frozen_application_record (typed);
            auto expected_summary = encoded;
            expected_summary.canonical_bytes.clear ();
            assert (summary.canonical_bytes.empty ());
            assert (summary == expected_summary);
        }

        typed.body = protocol::frozen_actor_application_body_t{
          .target = {.actor_id = "target-actor",
                     .object_generation = 4,
                     .target_node_routing_id = {0x41},
                     .target_node_generation = 5,
                     .authority_owner_generation = 6,
                     .owner_lease_generation = 7},
          .application = {"Packet", "application/json", {0x7b, 0x7d}}};
        for (const auto &[kind, operation_kind] :
             std::array{std::pair{protocol::frozen_record_kind_t::actor_send, 0u},
                        std::pair{protocol::frozen_record_kind_t::actor_request, 4u}}) {
            typed.kind = kind;
            typed.operation_kind = operation_kind;
            typed.reply_route_id =
              operation_kind == 4 ? std::make_optional<std::uint64_t> (45) : std::nullopt;
            const auto encoded = protocol::encode_frozen_application_record (typed);
            assert (encoded.kind == kind);
            assert (protocol::decode_frozen_record (encoded.canonical_bytes) == encoded);
            const auto summary = protocol::summarize_frozen_application_record (typed);
            auto expected_summary = encoded;
            expected_summary.canonical_bytes.clear ();
            assert (summary.canonical_bytes.empty ());
            assert (summary == expected_summary);
        }

        typed.kind = protocol::frozen_record_kind_t::actor_request;
        typed.operation_kind = 4;
        typed.reply_route_id.reset ();
        bool missing_reply_rejected = false;
        try {
            static_cast<void> (protocol::encode_frozen_application_record (typed));
        }
        catch (const protocol::service_wire_error_t &) {
            missing_reply_rejected = true;
        }
        assert (missing_reply_rejected);
    }
    {
        const auto bound_request = protocol::decode_frozen_record (frozen_records[1]);
        assert (bound_request.source_kind == protocol::frozen_source_kind_t::bound_session);
        const std::optional<std::pair<std::string, std::uint64_t>> expected_actor{
          std::pair{std::string{"actor-s"}, std::uint64_t{3}}};
        assert (bound_request.source_actor == expected_actor);
        assert (bound_request.source_binding_generation == 10);
        assert (bound_request.source_session_sequence == 11);
        assert (bound_request.reply_route_id == 12);
    }
    {
        auto mismatched = protocol::decode_frozen_record (frozen_records[1]);
        mismatched.operation_kind = 2;
        bool rejected = false;
        try {
            static_cast<void> (protocol::encode_frozen_record (mismatched));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }
    const auto require_frozen_rejection = [] (const auto &invalid) {
        bool rejected = false;
        try {
            static_cast<void> (protocol::decode_frozen_record (invalid));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    };
    {
        const auto decoded = protocol::decode_frozen_record (frozen_records[10]);
        assert (decoded.kind == protocol::frozen_record_kind_t::completion);
        auto invalid = saved_completion;
        invalid.mutable_body ()->mutable_case_11 ()->clear_payload_descriptor ();
        require_frozen_rejection (fixture::frame_saved_turn (invalid, frozen_payload));
    }
    {
        const auto snapshot = frozen_membership ();
        const auto round_trip = [&] (const frozen_pb::ActorControlData &control_case) {
            auto record = frozen_source (1);
            *record.mutable_body ()->mutable_case_8 ()->mutable_control () = control_case;
            const auto bytes = fixture::frame_saved_turn (record);
            assert (protocol::encode_frozen_record (protocol::decode_frozen_record (bytes))
                    == bytes);
        };
        frozen_pb::ActorControlData lifecycle;
        *lifecycle.mutable_case_1 ()->mutable_current () = snapshot;
        round_trip (lifecycle);
        *lifecycle.mutable_case_2 ()->mutable_current () = snapshot;
        round_trip (lifecycle);
        *lifecycle.mutable_case_3 ()->mutable_previous () = snapshot;
        *lifecycle.mutable_case_3 ()->mutable_current () = snapshot;
        round_trip (lifecycle);
        *lifecycle.mutable_case_4 ()->mutable_current () = snapshot;
        round_trip (lifecycle);
        *lifecycle.mutable_case_5 ()->mutable_previous () = snapshot;
        round_trip (lifecycle);
    }
    {
        const auto round_trip = [&] (const frozen_pb::SendReadyDestination &destination) {
            auto record = frozen_source (1);
            *record.mutable_body ()->mutable_case_12 ()->mutable_destination () = destination;
            const auto bytes = fixture::frame_saved_turn (record);
            assert (protocol::encode_frozen_record (protocol::decode_frozen_record (bytes))
                    == bytes);
        };
        frozen_pb::SendReadyDestination destination;
        destination.mutable_case_1 ()->set_target_node_rid ("node-t");
        round_trip (destination);
        destination.mutable_case_2 ()->set_channel_name ("channel");
        round_trip (destination);
        *destination.mutable_case_3 ()->mutable_target_spot () = frozen_spot ();
        round_trip (destination);
        *destination.mutable_case_4 ()->mutable_target_actor () = frozen_actor ();
        round_trip (destination);
        *destination.mutable_case_5 ()->mutable_target_actor () = frozen_actor ();
        destination.mutable_case_5 ()->set_binding_generation (12);
        round_trip (destination);
    }
    {
        auto record = frozen_source (3);
        add_frozen_metadata (record);
        auto &body = *record.mutable_body ()->mutable_case_14 ();
        auto &ready = *body.mutable_route ()->mutable_case_1 ();
        ready.set_target_node_rid ("node-t");
        ready.set_target_node_generation (5);
        ready.set_target_spot_id ("spot-1");
        ready.set_instance_intent (true);
        ready.mutable_authority ()->set_object_generation (9);
        ready.mutable_authority ()->set_owner_id ("owner-t");
        ready.mutable_authority ()->set_authority_owner_generation (10);
        ready.mutable_authority ()->set_lease_generation (11);
        ready.mutable_authority ()->set_store_version ("store-1");
        body.set_source_node_generation (8);
        body.set_operation_kind (frozen_pb::INSTANCE_OPERATION_KIND_SEND);
        *body.mutable_payload_descriptor () = frozen_descriptor ();
        const auto bytes = fixture::frame_saved_turn (record, frozen_payload);
        assert (protocol::encode_frozen_record (protocol::decode_frozen_record (bytes)) == bytes);
    }
    {
        auto data = std::get<protocol::relocation_data_t> (decoded_controls[1]);
        auto frozen = protocol::decode_frozen_record (frozen_records[1]);
        data.record = frozen;
        const auto encoded = protocol::encode_relocation_control (data);
        const auto decoded =
          std::get<protocol::relocation_data_t> (protocol::decode_relocation_control (encoded));
        assert (decoded.record == data.record);
    }
    {
        auto invalid = saved_node_send;
        auto *body = invalid.mutable_body ();
        body->clear_selected_case ();
        body->GetReflection ()->MutableUnknownFields (body)->AddLengthDelimited (16, "");
        require_frozen_rejection (fixture::frame_saved_turn (invalid, frozen_payload));
        invalid = saved_node_send;
        auto *source = invalid.mutable_source ();
        source->clear_selected_case ();
        source->GetReflection ()->MutableUnknownFields (source)->AddLengthDelimited (5, "");
        require_frozen_rejection (fixture::frame_saved_turn (invalid, frozen_payload));
        invalid = saved_node_send;
        set_frozen_operation (invalid, frozen_pb::MESH_OPERATION_KIND_UNSPECIFIED, 1);
        require_frozen_rejection (fixture::frame_saved_turn (invalid, frozen_payload));
        invalid = saved_node_request;
        invalid.clear_reply_route ();
        require_frozen_rejection (fixture::frame_saved_turn (invalid, frozen_payload));
        invalid = saved_completion;
        invalid.mutable_body ()->mutable_case_11 ()->set_terminal_result (
          frozen_pb::REQUEST_TERMINAL_RESULT_TIMED_OUT);
        require_frozen_rejection (fixture::frame_saved_turn (invalid, frozen_payload));
        invalid = saved_spot_control;
        add_frozen_metadata (invalid);
        require_frozen_rejection (fixture::frame_saved_turn (invalid));
        invalid = saved_node_send;
        add_frozen_metadata (invalid);
        assert (invalid.metadata ().items_size () == 1);
        const auto duplicate = invalid.metadata ().items (0);
        *invalid.mutable_metadata ()->add_items () = duplicate;
        require_frozen_rejection (fixture::frame_saved_turn (invalid, frozen_payload));
    }

    {
        const std::vector<std::uint8_t> bytes (4096, 0x46);
        auto body = zlink::message_t::from (bytes);
        const auto *address = body.data ();
        auto application = protocol::application_payload_t::from_service_frame (
          "Probe", "application/octet-stream", std::move (body));
        const protocol::actor_create_reply_t creation{
          {11, 0, 0}, protocol::actor_create_result_t::created, {1}, "actor", 2};
        const auto encoded = protocol::encode_service_infrastructure_reply (creation, &application);
        auto reply = protocol::complete_service_infrastructure_reply (
          protocol::command::actorCreate, 11,
          {zlink::message_t::from (encoded.front ()), application.service_frame ()->copy ()},
          creation.node_routing_id);
        const auto decoded = protocol::decode_actor_create_reply (protocol::message_bytes (reply.head));
        assert (decoded.header.correlation == creation.header.correlation);
        assert (decoded.header.terminal_result == creation.header.terminal_result);
        assert (decoded.result == creation.result);
        assert (decoded.node_routing_id == creation.node_routing_id);
        assert (decoded.actor_id == creation.actor_id);
        assert (decoded.object_generation == creation.object_generation);
        assert (reply.application && reply.application->service_frame ());
        assert (reply.application->service_frame ()->data () == address);
        assert (*reply.application == application);
    }

    constexpr std::uint64_t probe_id = 0x0102030405060708ULL;
    const auto probe = protocol::encode_liveness (protocol::command::livenessProbe, probe_id);
    const auto decoded_probe = protocol::decode_liveness (probe);
    assert (decoded_probe.kind == protocol::command::livenessProbe);
    assert (decoded_probe.probe_id == probe_id);

    const auto ack =
      protocol::encode_liveness (protocol::command::livenessAck, decoded_probe.probe_id);
    const auto decoded_ack = protocol::decode_liveness (ack);
    assert (decoded_ack.kind == protocol::command::livenessAck);
    assert (decoded_ack.probe_id == probe_id);

    for (const auto &malformed : std::vector<std::vector<std::uint8_t>>{
           std::vector<std::uint8_t> (probe.begin (), probe.end () - 1),
           [&] {
               auto value = probe;
               value.push_back (0);
               return value;
           }(),
           {0},
           {0x2a, 0x02, 0x08, 0x00}}) {
        bool rejected = false;
        try {
            static_cast<void> (protocol::decode_liveness (malformed));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }

    for (auto malformed_header : std::vector<std::vector<std::uint8_t>>{
           std::vector<std::uint8_t> (node_send.begin (), node_send.end () - 1),
           [&] {
               auto value = node_send;
               value[0] = 0;
               return value;
           }(),
           [&] {
               auto wrong_command =
                 protocol::encode_route_mesh_send (std::nullopt, application, 3, correlation);
               return wrong_command.to_bytes ();
           }()}) {
        bool rejected = false;
        try {
            protocol::route_mesh_ingress_t decoded;
            protocol::read_route_mesh_ingress (malformed_header, 2, 3, false, decoded);
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }
    {
        // A zero tag cannot follow the protobuf command.
        auto trailing = node_request.to_bytes ();
        trailing.push_back (0);
        bool rejected = false;
        try {
            protocol::route_mesh_ingress_t decoded;
            protocol::read_route_mesh_ingress (trailing, 2, 3, true, decoded);
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }

    // GOLDEN - reply(20).tail is an inline `request-specific-tail`
    // conditional-union with no bodyLengthType (service-wire-v1.schema.json).
    // decode_reply_header cannot know the original operation kind, so it
    // MUST accept trailing tail bytes rather than rejecting them; the
    // operation-specific decoder is responsible for validating the tail's
    // structure. This mirrors Node's decodeReplyHeader (`frame.byteLength <
    // 21` bound, no exact-length check) and .NET's equivalent.
    {
        auto no_tail = protocol::encode_reply_header (correlation, 0, 0);
        const auto decoded_no_tail = protocol::decode_reply_header (no_tail);
        assert (decoded_no_tail.correlation == correlation);
        assert (decoded_no_tail.terminal_result == 0);
        assert (decoded_no_tail.failure_code == 0);

        auto with_tail = protocol::encode_reply_header (correlation, 0, 0);
        // Simulate an inline actorLookup-ok tail (arbitrary extra bytes);
        // decode_reply_header must not throw merely because a tail follows.
        with_tail.insert (with_tail.end (), {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08});
        const auto decoded_with_tail = protocol::decode_reply_header (with_tail);
        assert (decoded_with_tail.correlation == correlation);
        assert (decoded_with_tail.terminal_result == 0);
        assert (decoded_with_tail.failure_code == 0);

        // A frame truncated below the fixed 16-byte body is still rejected.
        auto truncated = no_tail;
        truncated.pop_back ();
        bool rejected = false;
        try {
            static_cast<void> (protocol::decode_reply_header (truncated));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }

    for (const bool reply : {false, true}) {
        const auto fixture = load_fixture ((std::string (ZLINK_SERVICE_CONTROL_V2_GOLDEN_DIR)
                                            + (reply ? "/actor-join-reply-v2.json"
                                                     : "/actor-join-request-v2.json")).c_str ());
        const auto decode_frames = [] (const auto &test) {
            std::vector<zlink::message_t> frames;
            for (const auto &hex : test.at ("framesHex"))
                frames.push_back (zlink::framework::detail::backend::materialize_binding_part (
                  from_hex (hex.template get<std::string> ())));
            return frames;
        };
        const auto read_request = [] (const auto &frames) {
            protocol::route_mesh_ingress_t ingress;
            if (frames.empty ())
                throw protocol::service_wire_error_t ("Actor Join fixture is missing its head");
            protocol::read_route_mesh_ingress (
              protocol::message_bytes (frames.front ()), frames.size (),
              frames.size () == 2 ? std::optional{frames[1].size ()} : std::nullopt, true, ingress);
            return protocol::read_actor_join_service_record (
              ingress.record.actor_join (), frames.size () == 2 ? &frames[1] : nullptr);
        };
        for (const auto &row : fixture.at ("canonical")) {
            auto frames = decode_frames (row);
            const auto head = frames.front ().to_bytes ();
            if (reply) {
                zlink::framework::service::v1::ServiceRecord wire;
                assert (protocol::parse_service_record_head (head, wire));
                auto [result, payload] = protocol::decode_actor_join_service_reply (
                  wire.reply ().correlation (), std::move (frames));
                assert (!payload);
                assert (protocol::encode_actor_join_service_reply (result, nullptr, std::nullopt)
                          .to_bytes () == head);
            } else {
                const auto join = read_request (frames);
                assert (join.payload.has_value () == (frames.size () == 2));
                if (join.payload)
                    assert (join.payload->payload_view ().data ()
                            == protocol::message_bytes (frames[1]).data ());
                assert (protocol::encode_actor_join_service_record (
                          join.request, join.payload ? &*join.payload : nullptr,
                          join.payload ? std::optional{frames[1].size ()} : std::nullopt)
                          .to_bytes () == head);
            }
        }
        for (const auto &row : fixture.at ("reject")) {
            auto frames = decode_frames (row);
            bool rejected = false;
            try {
                if (reply) {
                    zlink::framework::service::v1::ServiceRecord wire;
                    if (frames.empty () || !protocol::parse_service_record_head (
                                             protocol::message_bytes (frames.front ()), wire))
                        throw protocol::service_wire_error_t ("Actor Join reply fixture cannot be parsed");
                    (void) protocol::decode_actor_join_service_reply (
                      wire.reply ().correlation (), std::move (frames));
                } else {
                    (void) read_request (frames);
                }
            }
            catch (const protocol::service_wire_error_t &) {
                rejected = true;
            }
            assert (rejected);
        }
    }
    return 0;
}
