/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/service_record_codec.hpp"
#include "../support/cpp_source_root.hpp"
#include "../support/reply_failure_fixture.hpp"
#include "../support/frozen_record_fixture.hpp"
#include "../support/service_control_fixture.hpp"

#include "../support/service_wire_codec_test_support.hpp"

#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/protocol/actor_join_recovery_record.hpp"
#include "service_wire_validator.generated.hpp"

namespace wire_pb = ::zlink::framework::service::v1;


namespace service_wire_codec_tests
{
namespace messaging = zlink::framework::runtime::messaging;

void verify_service_control_goldens (std::optional<protocol::service_command_t> only)
{
    std::size_t canonical_count = 0;
    std::size_t reject_count = 0;
    std::size_t empty_payload_count = 0;
    for (const auto *name :
         {"bound-session-replaced-v2.json", "bound-session-close-v2.json",
          "session-relocation-barrier-v2.json", "reply-relay-v2.json", "relocation-control-v2.json",
          "actor-create-v2.json", "user-spot-create-v2.json", "user-spot-close-v2.json"}) {
        const auto fixture = load_service_golden (name);
        for (const auto &test : fixture.at ("canonical")) {
            assert (test.at ("message") == "ServiceRecord");
            auto frames = golden_frames (test);
            frames.reserve (2);
            const auto &bytes = frames.front ();
            using record_t = zlink::framework::service::v1::ServiceRecord;
            record_t parsed;
            assert (protocol::parse_service_record_head (bytes, parsed));
            if (only && parsed.command_case () != *only)
                continue;
            ++canonical_count;
            auto payload = frames.size () == 2 ? std::optional{zlink::message_t::from (frames[1])}
                                               : std::nullopt;
            parsed = read_ingress_head (bytes, control_has_reply_token (parsed.command_case ()),
                                        payload ? std::optional{payload->size ()} : std::nullopt);
            if (test.at ("name") == "relocationDataDescriptorWithZeroTrailingBytes") {
                const auto encoded = protocol::service_wire_parts (frames);
                const auto view =
                  protocol::decode_record (encoded, protocol::record_kind_t::service);
                assert (view.payload.empty ());
                assert (protocol::service_record_has_payload (parsed));
                payload.emplace ();
                frames.emplace_back ();
                ++empty_payload_count;
            }
            if (only == protocol::service_command_t::kRelocationPrepare) {
                const auto prepare = std::get<protocol::relocation_prepare_t> (
                  protocol::relocation_service_record (parsed, bytes));
                assert (prepare.deadline_unix_ms == 1700000000000ULL);
                for (const auto invalid : {std::uint64_t{0}, std::uint64_t{UINT64_MAX}}) {
                    auto malformed = parsed;
                    malformed.mutable_relocation_prepare ()->set_deadline_unix_ms (invalid);
                    expect_wire_rejection (
                      [&] {
                          const auto head = zlink::message_t::from (malformed.SerializeAsString ());
                          return read_ingress_head (protocol::message_bytes (head), true);
                      },
                      "deadlineUnixMs");
                }
            }
            if (only == protocol::service_command_t::kSessionRelocationSeal) {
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
                      return read_ingress_head (protocol::message_bytes (head), false);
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
                    assert (zlink::framework::tests::relocation_frame_bytes (
                              protocol::relocation_service_record (parsed, bytes,
                                                                   payload ? &*payload : nullptr))
                            == frames);
                    break;
                case record_t::kBoundSessionReplaced:
                    assert (
                      protocol::encode_bound_session_replaced (
                        protocol::read_bound_session_replaced (parsed.bound_session_replaced ()))
                      == bytes);
                    break;
                case record_t::kBoundSessionClose:
                    assert (protocol::encode_bound_session_close (
                              protocol::read_bound_session_close (parsed.bound_session_close ()))
                            == bytes);
                    break;
                case record_t::kSessionRelocationSeal:
                    assert (
                      protocol::encode_session_relocation_seal (
                        protocol::read_session_relocation_seal (parsed.session_relocation_seal ()))
                      == bytes);
                    break;
                case record_t::kSessionRelocationSealed:
                    assert (protocol::encode_session_relocation_sealed (
                              protocol::read_session_relocation_sealed (
                                parsed.session_relocation_sealed ()))
                            == bytes);
                    break;
                case record_t::kSessionRelocationRoute:
                    assert (protocol::encode_session_relocation_route (
                              protocol::read_session_relocation_route (
                                parsed.session_relocation_route ()))
                            == bytes);
                    break;
                case record_t::kReplyRelay:
                    assert (protocol::encode_reply_relay_service_record (
                              protocol::read_reply_relay (parsed.reply_relay ()), nullptr)
                              .front ()
                            == bytes);
                    break;
                case record_t::kReplyRelayAck:
                    assert (protocol::encode_reply_relay_ack (
                              protocol::read_reply_relay_ack (parsed.reply_relay_ack ()))
                            == bytes);
                    break;
                case record_t::kActorCreate:
                    assert (protocol::encode_actor_create_header (
                              protocol::read_actor_create (parsed.actor_create ()))
                            == bytes);
                    break;
                case record_t::kUserSpotCreate:
                    assert (protocol::encode_user_spot_create_header (
                              protocol::read_user_spot_create (parsed.user_spot_create ()))
                            == bytes);
                    break;
                case record_t::kUserSpotClose:
                    assert (protocol::encode_user_spot_close_header (
                              protocol::read_user_spot_close (parsed.user_spot_close ()))
                            == bytes);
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
                  return read_ingress_head (
                    frames.front (), control_has_reply_token (parsed.command_case ()),
                    frames.size () == 2 ? std::optional{frames[1].size ()} : std::nullopt);
              },
              reason);
            ++reject_count;
        }
    }
    if (only) {
        assert (canonical_count == 1);
        return;
    }
    assert (canonical_count == 25);
    assert (reject_count == 31);
    assert (empty_payload_count == 1);

    namespace wire = protocol::service_wire;
    const auto zljr = load_fixture (zlink::framework::test::wire_golden ("zljr-v2.json"));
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
        assert (recovery);
        const auto &body = recovery->header.body ().join_relocation_saved_work ();
        assert (body.operation ().high () == 31 && body.operation ().low () == 37);
        assert (body.has_completion () == (fixture.at ("name") == "nodeFrozenActorJoinRecovery"));
        assert (recovery->payload.request () == "{}");
        assert (recovery->payload.reply () == "[]");
        const auto reencode = [&] (const protocol::actor_join_recovery_record_t &value) {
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
        large.payload.mutable_request ()->assign (1024u * 1024u + 1u, 0x5a);
        large.payload.mutable_reply ()->assign (1024u * 1024u + 1u, static_cast<char> (0xa5));
        auto &operation = *large.header.mutable_body ()
                             ->mutable_join_relocation_saved_work ()
                             ->mutable_operation ();
        operation.set_high (std::uint64_t{1} << 63);
        operation.set_low (0);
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
        auto *case15 = wrong_descriptor.mutable_saved_work ()
                         ->mutable_record ()
                         ->mutable_body ()
                         ->mutable_join_relocation_saved_work ();
        case15->mutable_payload_descriptor ()->set_content_type ("application/octet-stream");
        rejected (wrong_descriptor, payload_bytes, "join-relocation-saved-work");
        auto missing_operation = header;
        missing_operation.mutable_saved_work ()
          ->mutable_record ()
          ->mutable_body ()
          ->mutable_join_relocation_saved_work ()
          ->clear_operation ();
        rejected (missing_operation, payload_bytes, "required");
        rejected (header, payload_bytes.first (10),
                  "relocation-saved-work-payload-length-matches-descriptor");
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
    const auto golden = from_hex ("a201170801100122113a0f0a0d120b0a076163746f722d611005");
    const std::vector<std::uint8_t> expected_node_routing_id{'s', 'r', 'c'};
    const auto decoded = std::get<protocol::actor_create_reply_t> (
      project_reply (protocol::service_command_t::kActorCreate, 1, golden, expected_node_routing_id)
        .value);
    assert (decoded.header.correlation == 1);
    assert (decoded.header.terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    assert (decoded.header.failure_code == wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED);
    assert (decoded.result == protocol::actor_create_result_t::created);
    assert (decoded.actor_id == "actor-a");
    assert (decoded.object_generation == 5);
    const protocol::actor_create_reply_t expected{
      {1, wire_pb::REQUEST_TERMINAL_RESULT_OK, wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
      protocol::actor_create_result_t::created,
      {'o', 't', 'h', 'e', 'r'},
      "actor-a",
      5};
    const auto encoded = protocol::encode_service_infrastructure_reply (expected, nullptr);
    assert (encoded.size () == 1 && encoded.front () == golden);
    assert (protocol::encode_service_infrastructure_reply (decoded, nullptr) == encoded);
}

/* Session-Actor binding §4: every runtime encodes the stored Session owner
 * identity unchanged in commands 51 and 54, and the receiving Session owner
 * accepts only an exact match with its current values. The same bytes are
 * checked by the .NET, Java and Node.js suites. */
void verify_session_owner_identity_contract ()
{
    const auto fixture = load_fixture (
      zlink::framework::test::runtime_fixture ("protocol/fixtures/session-owner-identity-v1.json"));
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
              read_ingress_head (protocol::encode_bound_session_replaced (replacement), false)
                .bound_session_replaced ())
              .retired_session,
            local),
          protocol::same_session_owner_identity (
            ::zlink::framework::test::decode_bound_session_close (
              protocol::encode_bound_session_close (closed))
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
    const auto terminal = zlink::framework::test::conformance_terminal_result (
      static_cast<std::uint32_t> (number (unavailable.at ("terminalResult"))));
    const auto code = zlink::framework::test::conformance_failure_code (
      static_cast<std::uint32_t> (number (unavailable.at ("failureCode"))));
    const messaging::request_failure_mapper_t mapper;
    const auto wire =
      mapper.target_failure_reply (zlink::framework::framework_error_kind_t::unavailable);
    assert (wire && wire->terminal_result == terminal && wire->failure_code == code);
    assert (mapper.reply_header_exception (terminal, code, "bind").kind ()
            == zlink::framework::framework_error_kind_t::unavailable);
}
} // namespace service_wire_codec_tests
