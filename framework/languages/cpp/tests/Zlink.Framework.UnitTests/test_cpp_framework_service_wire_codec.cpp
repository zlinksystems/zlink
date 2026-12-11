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
#include "runtime/stateful/relocation_transfer.hpp"
#include "channel-header-v1.pb.h"

#include <service_wire_pilot_codec.hpp>
#include <service_wire_codec.hpp>

#include <algorithm>
#include <array>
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

nlohmann::json load_service_golden (std::string_view name)
{
    return load_fixture (
      (std::string (ZLINK_SERVICE_CONTROL_V2_GOLDEN_DIR) + '/' + std::string (name)).c_str ());
}

std::vector<std::vector<std::uint8_t>> golden_frames (const nlohmann::json &row)
{
    std::vector<std::vector<std::uint8_t>> frames;
    for (const auto &frame : row.at ("framesHex"))
        frames.push_back (from_hex (frame.get<std::string> ()));
    return frames;
}

std::vector<std::uint8_t> canonical_head (std::string_view file, std::string_view name)
{
    const auto fixture = load_service_golden (file);
    const auto &rows = fixture.at ("canonical");
    const auto row =
      std::ranges::find_if (rows, [name] (const auto &value) { return value.at ("name") == name; });
    assert (row != rows.end ());
    return golden_frames (*row).front ();
}

template <class Function>
void expect_wire_rejection (Function &&decode, std::string_view expected = {})
{
    try {
        (void) decode ();
    }
    catch (const protocol::service_wire_error_t &error) {
        assert (std::string_view (error.what ()).find (expected) != std::string_view::npos);
        return;
    }
    assert (false && "expected service wire rejection");
}

frozen_pb::ServiceRecord read_ingress_head (std::span<const std::uint8_t> head,
                                            std::size_t frames,
                                            bool has_reply_token,
                                            std::optional<std::size_t> payload_bytes = std::nullopt)
{
    protocol::route_mesh_ingress_t ingress;
    protocol::read_route_mesh_ingress (head, frames, payload_bytes, has_reply_token, ingress);
    return std::move (ingress.record);
}

bool control_has_reply_token (frozen_pb::ServiceRecord::CommandCase kind)
{
    using record_t = frozen_pb::ServiceRecord;
    return kind == record_t::kRelocationPrepare || kind == record_t::kBoundSessionClose
           || kind == record_t::kActorCreate || kind == record_t::kUserSpotCreate
           || kind == record_t::kUserSpotClose;
}

void verify_service_control_goldens (std::optional<protocol::command> only = std::nullopt)
{
    std::size_t canonical_count = 0;
    std::size_t reject_count = 0;
    for (const auto *name : {"bound-session-replaced-v2.json", "bound-session-close-v2.json",
                             "session-relocation-barrier-v2.json", "reply-relay-v2.json",
                             "relocation-control-v2.json",
                             "actor-create-v2.json", "user-spot-create-v2.json",
                             "user-spot-close-v2.json"}) {
        const auto fixture = load_service_golden (name);
        for (const auto &test : fixture.at ("canonical")) {
            assert (test.at ("message") == "ServiceRecord");
            const auto frames = golden_frames (test);
            const auto &bytes = frames.front ();
            using record_t = zlink::framework::service::v1::ServiceRecord;
            record_t parsed;
            assert (protocol::parse_service_record_head (bytes, parsed));
            if (only && static_cast<protocol::command> (parsed.command_case ()) != *only)
                continue;
            ++canonical_count;
            auto payload = frames.size () == 2
                             ? std::optional{zlink::message_t::from (frames[1])} : std::nullopt;
            parsed = read_ingress_head (bytes, frames.size (),
                                        control_has_reply_token (parsed.command_case ()),
                                        payload ? std::optional{payload->size ()} : std::nullopt);
            if (only == protocol::command::relocationPrepare) {
                const auto prepare = std::get<protocol::relocation_prepare_t> (
                  protocol::relocation_service_record (parsed, bytes));
                assert (prepare.deadline_unix_ms == 1700000000000ULL);
                for (const auto invalid : {std::uint64_t{0}, std::uint64_t{UINT64_MAX}}) {
                    auto malformed = parsed;
                    malformed.mutable_relocation_prepare ()->set_deadline_unix_ms (invalid);
                    expect_wire_rejection (
                      [&] {
                          const auto head = zlink::message_t::from (malformed.SerializeAsString ());
                          return read_ingress_head (protocol::message_bytes (head), 1, true);
                      },
                      "deadlineUnixMs");
                }
            }
            if (only == protocol::command::sessionRelocationSeal) {
                const auto seal =
                  protocol::read_session_relocation_seal (parsed.session_relocation_seal ());
                assert (seal.target_node_routing_id
                        == (std::vector<std::uint8_t>{'t', 'a', 'r', 'g', 'e', 't'}));
                assert (seal.target_node_generation == 4);
                auto malformed = parsed;
                malformed.mutable_session_relocation_seal ()->clear_target_node_generation ();
                expect_wire_rejection (
                  [&] {
                      const auto head = zlink::message_t::from (malformed.SerializeAsString ());
                      return read_ingress_head (protocol::message_bytes (head), 1, false);
                  },
                  "targetNodeGeneration");
            }
            switch (parsed.command_case ()) {
                case record_t::kRelocationReady:
                case record_t::kRelocationData:
                case record_t::kRelocationCutover:
                case record_t::kRelocationPrepare:
                case record_t::kRelocationState:
                case record_t::kRelocationFailed:
                    assert (protocol::encode_relocation_service_frames (
                              protocol::relocation_service_record (parsed, bytes,
                                                                   payload ? &*payload : nullptr))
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
        if (only)
            continue;
        for (const auto &row : fixture.at ("reject")) {
            assert (row.at ("message") == "ServiceRecord");
            const auto frames = golden_frames (row);
            frozen_pb::ServiceRecord parsed;
            const bool valid_proto = protocol::parse_service_record_head (frames.front (), parsed);
            const bool parse_reject = row.at ("layer") == "parse";
            assert (valid_proto != parse_reject);
            const auto reason = parse_reject ? std::string ("expected RouteMesh ServiceRecord")
                                             : row.at ("rule").get<std::string> ();
            expect_wire_rejection (
              [&] {
                  return read_ingress_head (frames.front (), frames.size (),
                                            control_has_reply_token (parsed.command_case ()),
                                            frames.size () == 2 ? std::optional{frames[1].size ()}
                                                                : std::nullopt);
              },
              reason);
            ++reject_count;
        }
    }
    if (only) {
        assert (canonical_count == 1);
        return;
    }
    assert (canonical_count == 22);
    assert (reject_count == 26);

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

protocol::operation_reply_t project_reply (protocol::command request,
                                           std::uint64_t correlation,
                                           const std::vector<std::uint8_t> &head,
                                           std::span<const std::uint8_t> actor_node = {})
{
    std::vector<zlink::message_t> frames;
    frames.push_back (zlink::message_t::from (head));
    return protocol::complete_service_infrastructure_reply (request, correlation,
                                                            std::move (frames), actor_node);
}

void verify_actor_create_reply_canonical_union ()
{
    const auto golden = from_hex ("a201170801100122113a0f0a0d120b0a076163746f722d611005");
    const std::vector<std::uint8_t> expected_node_routing_id{'s', 'r', 'c'};
    const auto decoded = std::get<protocol::actor_create_reply_t> (
      project_reply (protocol::command::actorCreate, 1, golden, expected_node_routing_id).value);
    assert (decoded.header.correlation == 1);
    assert (decoded.header.terminal_result == 0);
    assert (decoded.header.failure_code == 0);
    assert (decoded.result == protocol::actor_create_result_t::created);
    assert (decoded.actor_id == "actor-a");
    assert (decoded.object_generation == 5);
    const protocol::actor_create_reply_t expected{
      {1, 0, 0}, protocol::actor_create_result_t::created, {'o', 't', 'h', 'e', 'r'}, "actor-a", 5};
    const auto encoded = protocol::encode_service_infrastructure_reply (expected, nullptr);
    assert (encoded.size () == 1 && encoded.front () == golden);
    assert (protocol::encode_service_infrastructure_reply (decoded, nullptr) == encoded);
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

    for (const auto &[legacy_correlation, correlation] :
         {std::pair{std::uint64_t{1}, std::uint64_t{1}},
          std::pair{std::uint64_t{UINT64_MAX}, std::uint64_t{INT64_MAX}}}) {
        assert (
          protocol::encode_channel_request_header_message (legacy_correlation, "alpha").to_bytes ()
          == protocol::encode_channel_request_header (legacy_correlation, "alpha"));
        assert (protocol::encode_channel_send_header_message ("alpha").to_bytes ()
                == protocol::encode_channel_send_header ("alpha"));
        const protocol::spot_route_fence_t spot{"spot", 3, {'n'}, 5, 7, 8};
        const protocol::actor_route_fence_t actor{"actor", 3, {'n'}, 5, 7, 8};
        for (const bool request : {false, true}) {
            const std::optional<std::uint64_t> reply_route =
              request ? std::make_optional (correlation) : std::nullopt;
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
    const protocol::spot_route_fence_t spot{"spot", 3, {'n'}, 5, 7, 8};
    const protocol::actor_route_fence_t actor{"actor", 3, {'n'}, 5, 7, 8};
    for (const auto invalid : {std::uint64_t{INT64_MAX} + 1, std::uint64_t{UINT64_MAX}}) {
        const protocol::spot_message_header_t spot_request{{9, 10}, 0, invalid, "source", spot};
        const protocol::actor_message_header_t actor_request{{9, 10},      0,     invalid,
                                                             std::nullopt, actor, std::nullopt};
        expect_wire_rejection (
          [&] { return protocol::encode_route_mesh_spot (spot_request, inline_payload, 0); },
          "nonzero-u64");
        expect_wire_rejection (
          [&] { return protocol::encode_route_mesh_actor (actor_request, inline_payload, 0); },
          "nonzero-u64");
        expect_wire_rejection (
          [&] {
              const auto head =
                zlink::message_t::from (spot_route_bytes (spot_request, inline_payload));
              return read_ingress_head (protocol::message_bytes (head), 2, true, 0);
          },
          "nonzero-u64");
        expect_wire_rejection (
          [&] {
              const auto head =
                zlink::message_t::from (actor_route_bytes (actor_request, inline_payload));
              return read_ingress_head (protocol::message_bytes (head), 2, true, 0);
          },
          "nonzero-u64");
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
            const auto reply = protocol::encode_route_mesh_reply (
              protocol::command::boundSessionClose, {0x0102030405060708, 0, 0});
            const auto send = protocol::encode_node_send_header ();
            assert (request == from_hex ("5a4d0111000102030405060708"));
            assert (reply == from_hex ("a2011008888e98a8c0e0808101100122024200"));
            assert (zlink::framework::detail::backend::materialize_binding_part (reply).to_bytes ()
                    == reply);
            assert (send == from_hex ("5a4d011000"));
            assert (protocol::encode_node_request_header_message (0x0102030405060708).to_bytes ()
                    == request);
            const auto projected = std::get<protocol::reply_header_t> (
              project_reply (protocol::command::boundSessionClose, 0x0102030405060708, reply)
                .value);
            assert (projected.correlation == 0x0102030405060708);
            assert (projected.terminal_result == 0);
            assert (projected.failure_code == 0);
            assert (
              protocol::encode_route_mesh_reply (protocol::command::boundSessionClose, projected)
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
            protocol::read_bound_session_replaced (
              read_ingress_head (protocol::encode_bound_session_replaced (replacement), 1, false)
                .bound_session_replaced ())
              .retired_session,
            local),
          protocol::same_session_owner_identity (
            protocol::decode_bound_session_close (protocol::encode_bound_session_close (closed))
              .session,
            local)};
    };
    assert ((identifies (local) == std::pair{true, true}));
    const auto &rejected = fixture.at ("rejected");
    assert (rejected.size () == 2);
    for (const auto &row : rejected) {
        auto identity = local;
        if (row.at ("name") == "owner-id-differs")
            identity.session_owner_id = "session-host-other";
        else {
            assert (row.at ("name") == "lease-generation-is-node-generation");
            identity.session_owner_lease_generation = local.session_owner_node_generation;
        }
        assert ((identifies (identity) == std::pair{false, false}));
    }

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

    const protocol::bound_session_replaced_t replaced_golden{
      {"actor-a", 1, {'a', 'c', 't', 'o', 'r', '-', 'o', 'w', 'n', 'e', 'r'}, 2, 3, 4},
      {{'s', 'e', 's', 's', 'i', 'o', 'n', '-', 'o', 'w', 'n', 'e', 'r'},
       5,
       "session-runtime",
       6,
       {'s', 'e', 's', 's', 'i', 'o', 'n', '-', 'a'},
       7}};
    const auto replaced_head =
      canonical_head ("bound-session-replaced-v2.json", "boundSessionReplaced");
    assert (protocol::read_bound_session_replaced (
              read_ingress_head (replaced_head, 1, false).bound_session_replaced ())
            == replaced_golden);
    assert (protocol::encode_bound_session_replaced (replaced_golden) == replaced_head);
    const auto close_head = canonical_head ("bound-session-close-v2.json", "boundSessionClose");
    assert (read_ingress_head (close_head, 1, true).has_bound_session_close ());
    expect_wire_rejection ([&] { return read_ingress_head (close_head, 2, true, 0); },
                           "payload-descriptor-frame");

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
    // Text fixtures encoded by protoc with the pinned zlink-wire schema.
    const std::array admission_golden{
      std::pair{protocol::command::hello, std::string_view{
                  "0a79080212750a730a710a0a636f6465632d6d65736812047465737419010000000000000020072a14"
                  "7463703a2f2f3132372e302e302e313a37303030320b0a090a05616c70686110643a2f080210541a00"
                  "220032170a156672616d65776f726b2d736572766963652d7631353801406448904e50800158006000"}},
      std::pair{protocol::command::admit, std::string_view{
                  "12770a750a730a710a0a636f6465632d6d65736812047465737419010000000000000020072a147463"
                  "703a2f2f3132372e302e302e313a37303030320b0a090a05616c70686110643a2f080210541a002200"
                  "32170a156672616d65776f726b2d736572766963652d7631353801406448904e50800158006000"}},
      std::pair{protocol::command::update, std::string_view{
                  "22770a750a730a710a0a636f6465632d6d65736812047465737419010000000000000020072a147463"
                  "703a2f2f3132372e302e302e313a37303030320b0a090a05616c70686110643a2f080210541a002200"
                  "32170a156672616d65776f726b2d736572766963652d7631353801406448904e50800158006000"}}};
    for (const auto &[kind, golden] : admission_golden) {
        const auto encoded = protocol::encode_route_mesh_admission (kind, admission_descriptor);
        assert (encoded == from_hex (golden));
        assert (protocol::decode_route_mesh_admission (encoded, kind,
                                                       admission_descriptor.node_routing_id)
                == admission_descriptor);
    }
    constexpr auto reject_reason = frozen_pb::REJECT_REASON_DESCRIPTOR_REVISION_STALE;
    const auto rejected_admission = protocol::encode_service_reject (reject_reason);
    const auto rejected_record = read_ingress_head (rejected_admission, 1, false);
    assert (rejected_record.has_reject () && rejected_record.reject ().reason () == reject_reason);
    auto wrong_major = read_ingress_head (
      protocol::encode_route_mesh_admission (protocol::command::hello, admission_descriptor), 1,
      false);
    wrong_major.mutable_hello ()->set_wire_major (1);
    expect_wire_rejection (
      [&] {
          const auto head = zlink::message_t::from (wrong_major.SerializeAsString ());
          return read_ingress_head (protocol::message_bytes (head), 1, false);
      },
      "wire-major");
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
    const auto command = protocol::command::boundSessionClose;
    const auto reply = std::get<protocol::reply_header_t> (
      project_reply (command, correlation,
                     protocol::encode_route_mesh_reply (command, {correlation, 0, 0}))
        .value);
    assert (reply.correlation == correlation);
    assert (reply.terminal_result == 0);
    assert (reply.failure_code == 0);

    {
        const auto request = protocol::command::nodeRequest;
        const auto reply_head =
          protocol::encode_route_mesh_reply (request, {correlation, 0, 0}, &application, 3);
        std::pair<std::string, std::string> descriptor;
        const auto decoded =
          protocol::decode_route_mesh_reply (request, correlation, reply_head, 2, 3, &descriptor);
        assert (decoded.correlation == correlation);
        assert (decoded.terminal_result == 0 && decoded.failure_code == 0);
        assert (descriptor.first == application.packet_name ());
        assert (descriptor.second == application.content_type ());
        expect_wire_rejection (
          [&] {
              return protocol::decode_route_mesh_reply (request, correlation, reply_head, 1,
                                                        std::nullopt);
          },
          "payload-descriptor-frame");
    }

    const auto golden_empty_tail_reply = from_hex ("a201080807100122024200");
    assert (protocol::encode_route_mesh_reply (command, {7, 0, 0}) == golden_empty_tail_reply);
    assert (golden_empty_tail_reply.size () == 11);
    const auto golden_failure_reply = from_hex ("a2010a08081067180f22024200");
    assert (protocol::encode_route_mesh_reply (command, {8, 102, 14}) == golden_failure_reply);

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
        const auto mapped = std::get<protocol::reply_header_t> (
          project_reply (command, correlation,
                         protocol::encode_route_mesh_reply (
                           command, {correlation, static_cast<std::uint32_t> (terminal_result),
                                     static_cast<std::uint32_t> (failure_code)}))
            .value);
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
            static_cast<void> (protocol::encode_route_mesh_reply (
              command, {correlation, static_cast<std::uint32_t> (terminal_result),
                        static_cast<std::uint32_t> (failure_code)}));
        }
        catch (const protocol::service_wire_error_t &) {
            encode_rejected = true;
        }
        assert (encode_rejected);
    }

    for (const auto &[terminal_result, failure_code] : mismatched_reply_pairs) {
        zlink::framework::service::v1::ServiceRecord record;
        auto &malformed = *record.mutable_reply ();
        malformed.set_correlation (correlation);
        malformed.set_terminal_result (
          static_cast<zlink::framework::service::v1::RequestTerminalResult> (
            static_cast<std::uint32_t> (terminal_result) + 1));
        malformed.set_failure_code (static_cast<zlink::framework::service::v1::FrameworkErrorCode> (
          static_cast<std::uint32_t> (failure_code) + 1));
        (void) malformed.mutable_tail ()->mutable_otherwise_case ();
        const auto frame = record.SerializeAsString ();
        bool decode_rejected = false;
        try {
            static_cast<void> (
              project_reply (command, correlation, {frame.begin (), frame.end ()}));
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
    assert (
      protocol::read_user_spot_create (
        read_ingress_head (protocol::encode_user_spot_create_header (user_spot_create), 1, true)
          .user_spot_create ())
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
        auto *route =
          ready_ingress.record.mutable_instance_spot ()->mutable_route ()->mutable_case_1 ();
        route->clear_instance_intent ();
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
        const auto *intent = route->GetDescriptor ()->FindFieldByName ("instance_intent");
        assert (intent);
        route->GetReflection ()->MutableUnknownFields (route)->AddLengthDelimited (
          intent->number (), "1");
        expect_wire_rejection (
          [&] {
              const auto head = zlink::message_t::from (ready_ingress.record.SerializeAsString ());
              return read_ingress_head (protocol::message_bytes (head), 2, true, 3);
          },
          "instanceIntent");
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
    assert (protocol::decode_instance_activation_recovery (
              protocol::encode_instance_activation_recovery (without_metadata))
            == without_metadata);
    auto empty_metadata = instance_ingress.record;
    empty_metadata.mutable_instance_spot ()->mutable_metadata ()->clear_items ();
    expect_wire_rejection (
      [&] {
          auto head = zlink::message_t::from (empty_metadata.SerializeAsString ());
          return read_ingress_head (protocol::message_bytes (head), 2, true, 3);
      },
      "metadata-entry-total");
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
    assert (protocol::read_user_spot_close (
              read_ingress_head (protocol::encode_user_spot_close_header (user_spot_close), 1, true)
                .user_spot_close ())
            == user_spot_close);
    const auto create = [correlation] (protocol::user_spot_create_reply_t value) {
        const auto frames = protocol::encode_service_infrastructure_reply (value, nullptr);
        return std::get<protocol::user_spot_create_reply_t> (
          project_reply (protocol::command::userSpotCreate, correlation, frames.front ()).value);
    };
    const auto close = [correlation] (protocol::user_spot_close_reply_t value) {
        return std::get<protocol::user_spot_close_reply_t> (
          project_reply (protocol::command::userSpotClose, correlation,
                         protocol::encode_service_infrastructure_reply (value))
            .value);
    };
    const auto create_reply =
      create ({{correlation, 0, 0}, protocol::user_spot_create_result_t::created, "spot", 9});
    assert (create_reply.header.correlation == correlation);
    assert (create_reply.result == protocol::user_spot_create_result_t::created);
    assert (create_reply.object_generation == 9);
    const auto close_reply = close ({{correlation, 0, 0}, true});
    assert (close_reply.closed);
    const auto stale_create_reply =
      create ({{correlation, 107,
                static_cast<std::uint32_t> (protocol::framework_error_code::spotGenerationStale)}});
    assert (stale_create_reply.header.failure_code == 33);
    const auto type_mismatch_create_reply =
      create ({{correlation, 107,
                static_cast<std::uint32_t> (protocol::framework_error_code::spotTypeMismatch)}});
    assert (type_mismatch_create_reply.header.failure_code
            == static_cast<std::uint32_t> (protocol::framework_error_code::spotTypeMismatch));
    const auto moving_close_reply = close (
      {{correlation, 107, static_cast<std::uint32_t> (protocol::framework_error_code::spotMoving)},
       false});
    assert (moving_close_reply.header.failure_code
            == static_cast<std::uint32_t> (protocol::framework_error_code::spotMoving));
    const auto deadline_create_reply = create ({{correlation, 101, 0}});
    assert (deadline_create_reply.header.terminal_result == 101);
    const auto busy_create_reply = create ({{correlation, 108, 0}});
    assert (busy_create_reply.header.terminal_result == 108);
    auto trailing_user_spot_create = protocol::encode_user_spot_create_header (user_spot_create);
    trailing_user_spot_create.push_back (0);
    bool rejected_user_spot_create = false;
    try {
        (void) read_ingress_head (trailing_user_spot_create, 1, true);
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
    const auto relay_frames = protocol::encode_reply_relay_service_record (reply_relay, nullptr);
    assert (relay_frames.size () == 1);
    const auto &encoded_reply_relay = relay_frames.front ();
    const auto decode_relay = [] (std::span<const std::uint8_t> head) {
        return protocol::read_reply_relay (read_ingress_head (head, 1, false).reply_relay ());
    };
    assert (encoded_reply_relay == canonical_head ("reply-relay-v2.json", "maintenanceReplyRelay"));
    assert (decode_relay (encoded_reply_relay) == reply_relay);
    assert (protocol::reply_relay_wire_size (reply_relay, nullptr) == encoded_reply_relay.size ());
    {
        auto success = reply_relay;
        success.terminal_result = 0;
        const auto raw = from_hex ("007fff");
        const std::optional<protocol::application_payload_t> reply_application{
          std::in_place, "Saved", "application/octet-stream", raw};
        const auto stored =
          protocol::encode_relocation_completion_reply (success, reply_application);
        const auto [decoded_relay, decoded_payload] =
          protocol::decode_relocation_completion_reply (stored);
        assert (decoded_relay == success);
        assert (decoded_payload == reply_application);

        frozen_pb::ServiceRecord head;
        assert (protocol::parse_service_record_head (encoded_reply_relay, head));
        auto &wire_reply = *head.mutable_reply_relay ();
        wire_reply.set_terminal_result (frozen_pb::REQUEST_TERMINAL_RESULT_OK);
        wire_reply.mutable_payload_descriptor ()->set_packet_name ("Saved");
        wire_reply.mutable_payload_descriptor ()->set_content_type ("application/octet-stream");
        const auto expected_head = head.SerializeAsString ();
        std::vector<std::uint8_t> expected;
        put_u32 (expected, 2);
        put_u32 (expected, static_cast<std::uint32_t> (expected_head.size ()));
        expected.insert (expected.end (), expected_head.begin (), expected_head.end ());
        put_u32 (expected, static_cast<std::uint32_t> (raw.size ()));
        expected.insert (expected.end (), raw.begin (), raw.end ());
        assert (std::ranges::equal (stored, std::as_bytes (std::span (expected))));

        const auto legacy = load_service_golden ("reply-relay-v1.json");
        const auto &legacy_vector = legacy.at ("canonical").at (0);
        assert (legacy_vector.at ("name") == "maintenanceReplyRelay");
        const auto legacy_head = from_hex (legacy_vector.at ("hex").get<std::string> ());
        std::vector<std::uint8_t> legacy_stored;
        put_u32 (legacy_stored, 1);
        put_u32 (legacy_stored, static_cast<std::uint32_t> (legacy_head.size ()));
        legacy_stored.insert (legacy_stored.end (), legacy_head.begin (), legacy_head.end ());
        expect_wire_rejection (
          [&] {
              return protocol::decode_relocation_completion_reply (
                std::as_bytes (std::span (legacy_stored)));
          },
          "Expected a relocation completion ReplyRelay record");
    }


    const protocol::reply_relay_ack_t reply_relay_ack{
      {4, 5},
      reply_relay.coordinator,
      {1, 2},
      3,
      {"source", 13, {'n', 'o', 'd', 'e', '-', 's'}, 17},
      protocol::reply_relay_ack_status_t::already_terminal};
    const auto encoded_reply_relay_ack = protocol::encode_reply_relay_ack (reply_relay_ack);
    assert (encoded_reply_relay_ack
            == canonical_head ("reply-relay-v2.json", "replyRelayAlreadyTerminalAck"));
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
    reject_trailing_byte (encoded_reply_relay, decode_relay);
    reject_trailing_byte (encoded_reply_relay_ack, protocol::decode_reply_relay_ack);
    {
        auto invalid = reply_relay;
        invalid.terminal_result = 102;
        bool rejected = false;
        try {
            static_cast<void> (protocol::encode_reply_relay_service_record (invalid, nullptr));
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
    assert (protocol::read_session_relocation_seal (
              read_ingress_head (encoded_session_seal, 1, false).session_relocation_seal ())
            == session_seal);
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

    const auto rid = [] (std::string_view text) {
        return std::vector<std::uint8_t> (text.begin (), text.end ());
    };
    const protocol::session_relocation_seal_t golden_seal{
      {7, 9},
      {"coordinator", 3, rid ("source"), 2, "store-v17"},
      protocol::relocation_role_t::source,
      {"actor-1", 5, rid ("source"), 2, 11, 13},
      rid ("source"),
      2,
      "session-owner",
      8,
      rid ("session"),
      6,
      rid ("target"),
      4};
    const auto seal_head =
      canonical_head ("session-relocation-barrier-v2.json", "sessionRelocationSeal");
    assert (protocol::read_session_relocation_seal (
              read_ingress_head (seal_head, 1, false).session_relocation_seal ())
            == golden_seal);
    assert (protocol::encode_session_relocation_seal (golden_seal) == seal_head);
    for (const auto &[name, result] :
         {std::pair{"sessionRelocationSealed", protocol::session_relocation_seal_result_t::sealed},
          std::pair{"sessionRelocationBindingAbsent",
                    protocol::session_relocation_seal_result_t::binding_absent}}) {
        const protocol::session_relocation_sealed_t golden_sealed{
          golden_seal.relocation,
          golden_seal.coordinator,
          golden_seal.actor,
          golden_seal.session_owner_node_routing_id,
          golden_seal.session_owner_node_generation,
          golden_seal.session_owner_id,
          golden_seal.session_owner_lease_generation,
          golden_seal.session_routing_id,
          golden_seal.binding_generation,
          result};
        const auto sealed_head = canonical_head ("session-relocation-barrier-v2.json", name);
        assert (protocol::decode_session_relocation_sealed (sealed_head) == golden_sealed);
        assert (protocol::encode_session_relocation_sealed (golden_sealed) == sealed_head);
    }
    const auto barrier = load_service_golden ("session-relocation-barrier-v2.json");
    assert (barrier.at ("canonical").size () == 5);
    auto golden_route = protocol::session_relocation_route_t{
      golden_seal.relocation,
      golden_seal.coordinator,
      protocol::relocation_role_t::target,
      {"actor-1", 5},
      rid ("source"),
      2,
      "session-owner",
      8,
      rid ("session"),
      6,
      {protocol::session_relocation_route_action_t::commit, 11, 12, rid ("target"), 4, 0, 5}};
    const auto commit_head =
      canonical_head ("session-relocation-barrier-v2.json", "sessionRelocationRouteCommit");
    assert (protocol::decode_session_relocation_route (commit_head) == golden_route);
    assert (protocol::encode_session_relocation_route (golden_route) == commit_head);
    golden_route.sender_role = protocol::relocation_role_t::source;
    golden_route.route = {protocol::session_relocation_route_action_t::abort, 0, 0, {}, 0, 11};
    const auto abort_head =
      canonical_head ("session-relocation-barrier-v2.json", "sessionRelocationRouteAbort");
    assert (protocol::decode_session_relocation_route (abort_head) == golden_route);
    assert (protocol::encode_session_relocation_route (golden_route) == abort_head);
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

    const auto control_fixture = load_service_golden ("relocation-control-v2.json");
    const auto decode_control = [] (const auto &frames) {
        frozen_pb::ServiceRecord record;
        if (frames.empty () || !protocol::parse_service_record_head (frames.front (), record))
            throw protocol::service_wire_error_t ("missing relocation control head");
        std::optional<zlink::message_t> body;
        if (frames.size () == 2)
            body = zlink::message_t::from (frames[1]);
        protocol::validate_service_record (
          record, frames.size (), body ? std::optional{body->size ()} : std::nullopt);
        return protocol::relocation_service_record (record, frames.front (), body ? &*body : nullptr);
    };
    std::vector<protocol::relocation_control_t> decoded_controls;
    for (const auto *name : {"relocationReady", "relocationDataPostCaptureIngress",
                             "relocationCutover", "relocationPrepareRestore", "relocationStateChunk",
                             "relocationStateFinalChunk"}) {
        const auto &entries = control_fixture.at ("canonical");
        const auto entry = std::find_if (entries.begin (), entries.end (),
                                         [name] (const auto &value) { return value.at ("name") == name; });
        assert (entry != entries.end ());
        auto frames = golden_frames (*entry);
        const auto decoded = decode_control (frames);
        assert (protocol::encode_relocation_service_frames (decoded) == frames);
        decoded_controls.push_back (decoded);
        frames.front ().pop_back ();
        bool rejected = false;
        try {
            static_cast<void> (decode_control (frames));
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
    const auto regressions = load_service_golden ("canonical-wire-regressions-v2.json");
    const auto &canonical_regressions = regressions.at ("canonical");
    {
        // The pinned v2 B rows retain a v1 durable record. Keep its legacy
        // codec round trip with the other legacy format checks in this test.
        namespace stored = protocol::generated::detail;
        const auto original = load_service_golden ("canonical-wire-regressions-v1.json");
        const auto expected_crc =
          original.at ("B").at ("expected").at ("relocationChecksumCrc32c").get<std::uint32_t> ();
        std::size_t authority_rows = 0;
        for (const auto &row : canonical_regressions) {
            if (!row.at ("legacy").get<std::string> ().starts_with ("B.records["))
                continue;
            const auto &value = row.at ("value");
            const auto bytes = from_hex (value.at ("payloadHex").get<std::string> ());
            const auto state = stored::decode_authority_relocation_state (bytes);
            using state_t = stored::authority_relocation_state_t;
            assert (state && state.value.tag == state_t::tag_t::case_1);
            const auto &phase = value.at ("phase");
            assert (phase == "preparing" || phase == "captured");
            const auto expected_phase = phase == "preparing" ? stored::relocation_phase_t::preparing
                                                               : stored::relocation_phase_t::captured;
            const auto &decoded = std::get<state_t::case_1_t> (state.value.value);
            assert (decoded.phase == expected_phase);
            assert (decoded.relocationChecksumCrc32c.value == expected_crc);
            const auto encoded = stored::encode_authority_relocation_state (state.value);
            assert (encoded && std::ranges::equal (encoded.value, bytes));
            ++authority_rows;
        }
        assert (authority_rows == 2);
    }
    const auto boundary = std::ranges::find_if (canonical_regressions, [] (const auto &row) {
        return row.at ("name") == "H.boundaryChecksum";
    });
    assert (boundary != canonical_regressions.end ());
    assert (cutover.boundary_record_count
            == boundary->at ("boundaryRecordCount").get<std::size_t> ());
    assert (cutover.boundary_checksum_crc32c
            == boundary->at ("expectedCrc32c").get<std::uint32_t> ());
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
        const auto encoded = protocol::encode_relocation_service_frames (failure);
        frozen_pb::ServiceRecord wire;
        assert (protocol::parse_service_record_head (encoded.front (), wire));
        assert (wire.has_relocation_failed ());
        const auto decoded = decode_control (encoded);
        assert (std::get<protocol::relocation_failed_t> (decoded) == failure);
    }
    assert (data.sender_role == protocol::relocation_role_t::source);
    assert (data.record.kind == protocol::frozen_record_kind_t::spot_request);
    assert (cutover.sender_role == protocol::relocation_role_t::source);
    assert (prepare.initiator_role == protocol::relocation_role_t::source);
    assert (prepare.deadline_unix_ms != 0);
    {
        for (const auto deadline : {std::uint64_t{0}, std::numeric_limits<std::uint64_t>::max ()}) {
            auto invalid = prepare;
            invalid.deadline_unix_ms = deadline;
            bool rejected = false;
            try {
                (void) protocol::encode_relocation_service_frames (invalid);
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
        assert (::zlink::framework::tests::reference_boundary_crc32c (
                  ::zlink::framework::tests::fixture_byte_view (payload))
                == prepare.payload_checksum_crc32c);
        assert (::zlink::framework::tests::reference_boundary_crc32c ("123456789") == 0xe3069283u);
    }
    for (const auto *name : {"relocationStateZeroTargetAttemptGeneration",
                             "relocationStateTruncatedChunkData",
                             "relocationStateTrailingByte"}) {
        const auto &entries = control_fixture.at ("reject");
        const auto entry = std::find_if (entries.begin (), entries.end (),
                                         [name] (const auto &value) { return value.at ("name") == name; });
        assert (entry != entries.end ());
        bool rejected = false;
        try {
            static_cast<void> (decode_control (golden_frames (*entry)));
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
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
    set_frozen_operation (saved_spot_control, frozen_pb::MESH_OPERATION_KIND_ACTOR_JOIN, 5);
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
        assert (::zlink::framework::tests::encode_saved_turn_fixture (decoded) == frozen_records[index]);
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
            const auto encoded = ::zlink::framework::tests::make_saved_application_fixture (typed);
            assert (encoded.kind == kind);
            assert (encoded.canonical_bytes == ::zlink::framework::tests::encode_saved_turn_fixture (encoded));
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
            const auto encoded = ::zlink::framework::tests::make_saved_application_fixture (typed);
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
            static_cast<void> (::zlink::framework::tests::make_saved_application_fixture (typed));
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
            static_cast<void> (::zlink::framework::tests::encode_saved_turn_fixture (mismatched));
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
        auto *completion = invalid.mutable_body ()->mutable_case_11 ();
        completion->clear_payload_descriptor ();
        require_frozen_rejection (fixture::frame_saved_turn (invalid, frozen_payload));
        // A scalar in the descriptor slot cannot advertise the following body.
        const auto *descriptor =
          completion->GetDescriptor ()->FindFieldByName ("payload_descriptor");
        assert (descriptor);
        completion->GetReflection ()
          ->MutableUnknownFields (completion)
          ->AddVarint (descriptor->number (), 2);
        require_frozen_rejection (fixture::frame_saved_turn (invalid, frozen_payload));
    }
    {
        const auto snapshot = frozen_membership ();
        const auto round_trip = [&] (const frozen_pb::ActorControlData &control_case) {
            auto record = frozen_source (1);
            *record.mutable_body ()->mutable_case_8 ()->mutable_control () = control_case;
            const auto bytes = fixture::frame_saved_turn (record);
            assert (::zlink::framework::tests::encode_saved_turn_fixture (protocol::decode_frozen_record (bytes))
                    == bytes);
        };
        frozen_pb::ActorControlData lifecycle;
        *lifecycle.mutable_case_1 ()->mutable_current () = snapshot;
        round_trip (lifecycle);
        *lifecycle.mutable_case_2 ()->mutable_current () = snapshot;
        round_trip (lifecycle);
        *lifecycle.mutable_case_2 ()->mutable_previous () = snapshot;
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
            assert (::zlink::framework::tests::encode_saved_turn_fixture (protocol::decode_frozen_record (bytes))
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
        assert (::zlink::framework::tests::encode_saved_turn_fixture (protocol::decode_frozen_record (bytes)) == bytes);
    }
    {
        auto data = std::get<protocol::relocation_data_t> (decoded_controls[1]);
        auto frozen = protocol::decode_frozen_record (frozen_records[1]);
        frozen.canonical_bytes.clear ();
        data.record = std::move (frozen);
        const auto encoded = protocol::encode_relocation_service_frames (data);
        const auto decoded = std::get<protocol::relocation_data_t> (decode_control (encoded));
        assert (decoded.record == data.record);
        assert (fixture::encode_saved_turn_fixture (decoded.record) == frozen_records[1]);

        // Protobuf merges repeated scalar fields. The CRC still covers both wire occurrences.
        frozen_pb::ServiceRecord duplicate_field;
        assert (protocol::parse_service_record_head (encoded.front (), duplicate_field));
        auto *frozen_wire = duplicate_field.mutable_relocation_data ()->mutable_record ();
        frozen_wire->GetReflection ()->MutableUnknownFields (frozen_wire)->AddVarint (
          frozen_pb::FrozenRecord::kOperationKindFieldNumber, frozen_wire->operation_kind ());
        const auto noncanonical = zlink::message_t::from (duplicate_field.SerializeAsString ());
        const auto head = protocol::message_bytes (noncanonical);
        const auto parsed = read_ingress_head (head, encoded.size (), false, encoded.at (1).size ());
        const auto payload = zlink::message_t::from (encoded.at (1));
        const auto received = std::get<protocol::relocation_data_t> (
          protocol::relocation_service_record (parsed, head, &payload));
        assert (received.record == data.record);
        const auto received_bytes = fixture::fixture_byte_view (received.received_frozen_bytes);
        assert (received_bytes == fixture::received_frozen_record (head));
        zlink::framework::runtime::stateful::relocation_boundary_checksum_t crc;
        crc.add (received.received_frozen_bytes);
        assert (crc.value () == fixture::reference_boundary_crc32c (received_bytes));
        assert (crc.value () != fixture::reference_boundary_crc32c (
                                  fixture::received_frozen_record (encoded.front ())));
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
        const auto decoded = std::get<protocol::actor_create_reply_t> (reply.value);
        assert (decoded.header.correlation == creation.header.correlation);
        assert (decoded.header.terminal_result == creation.header.terminal_result);
        assert (decoded.result == creation.result);
        assert (decoded.actor_id == creation.actor_id);
        assert (decoded.object_generation == creation.object_generation);
        assert (reply.application && reply.application->service_frame ());
        assert (reply.application->service_frame ()->data () == address);
        assert (*reply.application == application);
    }

    constexpr std::uint64_t probe_id = 0x0102030405060708ULL;
    const auto liveness = load_service_golden ("service-decoder-fixtures-v2.json");
    const auto probe = canonical_head ("service-decoder-fixtures-v2.json", "livenessProbe");
    const auto ack = canonical_head ("service-decoder-fixtures-v2.json", "livenessAck");
    const auto decoded_probe = protocol::service_liveness (read_ingress_head (probe, 1, false));
    const auto decoded_ack = protocol::service_liveness (read_ingress_head (ack, 1, false));
    assert (decoded_probe.kind == protocol::command::livenessProbe);
    assert (decoded_probe.probe_id == probe_id);
    assert (decoded_ack.kind == protocol::command::livenessAck);
    assert (decoded_ack.probe_id == decoded_probe.probe_id);
    std::size_t liveness_rejects = 0;
    for (const auto &row : liveness.at ("reject")) {
        if (row.at ("name") != "zeroProbeId" && row.at ("name") != "truncatedProbeId"
            && row.at ("name") != "trailingByte")
            continue;
        const auto head = golden_frames (row).front ();
        const auto reason = row.at ("layer") == "parse"
                              ? std::string ("expected RouteMesh ServiceRecord")
                              : row.at ("rule").get<std::string> ();
        expect_wire_rejection ([&] { return read_ingress_head (head, 1, false); }, reason);
        ++liveness_rejects;
    }
    assert (liveness_rejects == 3);
    // Wrong magic and forbidden flags are legacy header errors. Old heads
    // carrying either error must still fail at the v2 ingress boundary.
    const auto legacy_liveness = load_service_golden ("service-decoder-fixtures-v1.json");
    std::size_t obsolete_header_rejects = 0;
    for (const auto &row : legacy_liveness.at ("malformed")) {
        if (row.at ("name") != "wrongMagic" && row.at ("name") != "forbiddenFlag")
            continue;
        const auto head = row.at ("bytes").get<std::vector<std::uint8_t>> ();
        expect_wire_rejection ([&] { return read_ingress_head (head, 1, false); });
        ++obsolete_header_rejects;
    }
    assert (obsolete_header_rejects == 2);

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

    {
        const auto close = protocol::command::boundSessionClose;
        const auto bind = protocol::command::boundSessionBind;
        const auto no_tail = protocol::encode_route_mesh_reply (close, {correlation, 0, 0});
        const auto decoded_no_tail =
          std::get<protocol::reply_header_t> (project_reply (close, correlation, no_tail).value);
        assert (decoded_no_tail.correlation == correlation);
        assert (decoded_no_tail.terminal_result == 0);
        assert (decoded_no_tail.failure_code == 0);

        const protocol::stream_bind_reply_tail_t binding{19, 11};
        const auto with_tail =
          protocol::encode_service_binding_reply ({correlation, 0, 0}, binding, true);
        const auto decoded_with_tail = std::get<protocol::stream_bind_reply_t> (
          project_reply (bind, correlation, with_tail).value);
        assert (decoded_with_tail.header.correlation == correlation);
        assert (decoded_with_tail.header.terminal_result == 0);
        assert (decoded_with_tail.header.failure_code == 0);
        assert (decoded_with_tail.binding == binding);

        const auto expect_rejected = [correlation] (auto request, const auto &bytes) {
            bool rejected = false;
            try {
                static_cast<void> (project_reply (request, correlation, bytes));
            }
            catch (const protocol::service_wire_error_t &) {
                rejected = true;
            }
            assert (rejected);
        };
        auto truncated = no_tail;
        truncated.pop_back ();
        expect_rejected (close, truncated);
        expect_rejected (close, with_tail);
        expect_rejected (bind, no_tail);
        frozen_pb::ServiceRecord failed_bind;
        assert (protocol::parse_service_record_head (with_tail, failed_bind));
        failed_bind.mutable_reply ()->set_terminal_result (
          frozen_pb::REQUEST_TERMINAL_RESULT_NOT_FOUND);
        failed_bind.mutable_reply ()->set_failure_code (
          frozen_pb::FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND);
        const auto bad_head = failed_bind.SerializeAsString ();
        const std::vector<std::uint8_t> bad_binding_reply (bad_head.begin (), bad_head.end ());
        expect_wire_rejection ([&] { return project_reply (bind, correlation, bad_binding_reply); },
                               "request-specific-tail");
        const auto plain_failure =
          protocol::encode_service_binding_reply ({correlation, 102, 14}, std::nullopt, true);
        const auto decoded_failure = std::get<protocol::stream_bind_reply_t> (
          project_reply (bind, correlation, plain_failure).value);
        assert (decoded_failure.header.terminal_result == 102);
        assert (decoded_failure.header.failure_code == 14);
        assert (!decoded_failure.binding);
    }

    for (const bool reply : {false, true}) {
        const auto fixture =
          load_service_golden (reply ? "actor-join-reply-v2.json" : "actor-join-request-v2.json");
        assert (fixture.at ("canonical").size () == (reply ? 4 : 3));
        assert (fixture.at ("reject").size () == (reply ? 6 : 3));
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
                const auto name = row.at ("name").get<std::string> ();
                using result_t = protocol::actor_join_result_t;
                using spot_t = protocol::actor_join_reply_spot_ref_t;
                const std::array expected_replies{
                  std::pair{"actorJoinAcceptedTypical",
                            protocol::actor_join_reply_tail_t{
                              {42, 0, 0}, result_t::accepted, spot_t{"spot-1", 3}, 5, 32768}},
                  std::pair{"actorJoinAcceptedAtRelocationChunkLimitBound",
                            protocol::actor_join_reply_tail_t{{INT64_MAX, 0, 0},
                                                              result_t::accepted,
                                                              spot_t{"spot-max", INT64_MAX},
                                                              INT64_MAX,
                                                              67108864}},
                  std::pair{"actorJoinRejectedWithSpot",
                            protocol::actor_join_reply_tail_t{
                              {8, 0, 0}, result_t::rejected, spot_t{"spot-2", 7}}},
                  std::pair{"actorJoinRejectedWithoutSpot",
                            protocol::actor_join_reply_tail_t{
                              {9, 0, 0}, result_t::rejected, std::nullopt}}};
                const auto match = std::ranges::find_if (
                  expected_replies, [&] (const auto &entry) { return entry.first == name; });
                assert (match != expected_replies.end ());
                const auto &expected = match->second;
                auto [result, payload] = protocol::decode_actor_join_service_reply (
                  expected.header.correlation, std::move (frames));
                assert (!payload);
                assert (result.header.correlation == expected.header.correlation);
                assert (result.header.terminal_result == expected.header.terminal_result);
                assert (result.header.failure_code == expected.header.failure_code);
                assert (result.join_result == expected.join_result);
                assert (result.spot == expected.spot);
                assert (result.membership_epoch == expected.membership_epoch);
                assert (result.receive_chunk_limit_bytes == expected.receive_chunk_limit_bytes);
                assert (protocol::encode_actor_join_service_reply (result, nullptr, std::nullopt)
                          .to_bytes () == head);
            } else {
                const auto join = read_request (frames);
                const protocol::actor_join_request_t expected_request{
                  1, {"actor", 2, {1, 2}, 3, 4, 5}, true, {"spot", 6, {7, 8}, 9, 10, 11}};
                assert (join.request == expected_request);
                const auto name = row.at ("name").get<std::string> ();
                assert (name == "no-payload" || name == "json-payload"
                        || name == "non-json-payload");
                assert (join.payload.has_value () == (name != "no-payload"));
                assert (join.payload.has_value () == (frames.size () == 2));
                if (join.payload) {
                    const bool json = name == "json-payload";
                    assert (join.payload->packet_name () == (json ? "actor.join" : "join.bin"));
                    assert (join.payload->content_type ()
                            == (json ? "application/json" : "application/x-zlink-test"));
                    assert (join.payload->payload_bytes ()
                            == from_hex (json ? "7b226e616d65223a22416461227d" : "00ff10"));
                    assert (join.payload->payload_view ().data ()
                            == protocol::message_bytes (frames[1]).data ());
                }
                assert (protocol::encode_actor_join_service_record (
                          join.request, join.payload ? &*join.payload : nullptr,
                          join.payload ? std::optional{frames[1].size ()} : std::nullopt)
                          .to_bytes () == head);
            }
        }
        for (const auto &row : fixture.at ("reject")) {
            auto frames = decode_frames (row);
            const auto reason = row.at ("layer") == "parse"
                                  ? std::string (reply ? "expected Actor Join reply"
                                                       : "expected RouteMesh ServiceRecord")
                                  : row.at ("rule").get<std::string> ();
            expect_wire_rejection (
              [&] {
                  if (reply)
                      (void) protocol::decode_actor_join_service_reply (0, std::move (frames));
                  else
                      (void) read_request (frames);
              },
              reason);
        }
    }
    return 0;
}
