/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/frozen_record_fixture.hpp"
#include "../support/service_control_fixture.hpp"

#include "../support/service_wire_codec_test_support.hpp"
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
#include "service_wire_validator.generated.hpp"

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
#include <utility>
#include <vector>

using namespace service_wire_codec_tests;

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

void verify_service_record_transfer_catalog ()
{
    using transfer = protocol::service_wire::command_transfer;
    constexpr std::array<std::string_view, 11> requests{
      "node_request",     "channel_request",    "spot_request",        "actor_request",
      "actor_join",       "bound_session_bind", "bound_session_close", "relocation_prepare",
      "user_spot_create", "user_spot_close",    "actor_create"};
    constexpr std::array<std::string_view, 3> replies{"reply", "relocation_ready",
                                                      "relocation_failed"};
    const auto *command = frozen_pb::ServiceRecord::descriptor ()->FindOneofByName ("command");
    assert (static_cast<std::size_t> (command->field_count ())
            == protocol::service_wire::COMMANDS.size ());
    for (int i = 0; i < command->field_count (); ++i) {
        const auto *field = command->field (i);
        frozen_pb::ServiceRecord record;
        record.GetReflection ()->MutableMessage (&record, field);
        const auto &info = protocol::service_record_command (record);
        assert (info.field == field->name ());
        assert (info.id == field->number ());
        if (record.has_instance_spot ()) {
            assert (info.transfer == transfer::operation_kind);
            record.mutable_instance_spot ()->set_operation_kind (
              frozen_pb::INSTANCE_OPERATION_KIND_SEND);
            assert (protocol::service_record_transfer (record, info) == transfer::send);
            record.mutable_instance_spot ()->set_operation_kind (
              frozen_pb::INSTANCE_OPERATION_KIND_REQUEST);
            assert (protocol::service_record_transfer (record, info) == transfer::request);
            continue;
        }
        const auto expected =
          std::ranges::find (requests, info.field) != requests.end () ? transfer::request
          : std::ranges::find (replies, info.field) != replies.end () ? transfer::reply
                                                                      : transfer::send;
        assert (protocol::service_record_transfer (record, info) == expected);
    }
}

int main (int argc, char **argv)
{
    assert (protocol::native_wire_writer_bounds_test_access ());
    if (argc == 2 && std::string_view (argv[1]) == "--command40-deadline") {
        verify_service_control_goldens (protocol::service_command_t::kRelocationPrepare);
        return 0;
    }
    if (argc == 2 && std::string_view (argv[1]) == "--command42-target") {
        verify_service_control_goldens (protocol::service_command_t::kSessionRelocationSeal);
        return 0;
    }
    {
        std::ifstream input (zlink::framework::test::wire_golden ("session-disconnected-v1.json"));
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
    verify_service_record_transfer_catalog ();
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
    protocol::read_route_mesh_ingress (protocol::message_bytes (encoded_bound_send), 1, false,
                                       bound_ingress);
    assert (bound_ingress.record.has_bound_session_send ());
    assert (protocol::read_bound_session_send (bound_ingress.record.bound_session_send ())
            == bound_send);

    for (const std::uint8_t channel : {std::uint8_t{0}, std::uint8_t{255}}) {
        auto unreliable = bound_ingress.record;
        unreliable.mutable_bound_session_send ()->set_channel (channel);
        const auto bytes = unreliable.SerializeAsString ();
        const auto decoded = read_ingress_head (
          {reinterpret_cast<const std::uint8_t *> (bytes.data ()), bytes.size ()}, false, 1);
        const auto send = protocol::read_bound_session_send (decoded.bound_session_send ());
        assert (send.actor == bound_actor);
        assert (send.expected_binding_generation == 7);
        assert (send.channel == channel);
    }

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
              read_ingress_head (replaced_head, false).bound_session_replaced ())
            == replaced_golden);
    assert (protocol::encode_bound_session_replaced (replaced_golden) == replaced_head);
    const auto close_head = canonical_head ("bound-session-close-v2.json", "boundSessionClose");
    assert (read_ingress_head (close_head, true).has_bound_session_close ());
    expect_wire_rejection ([&] { return read_ingress_head (close_head, true, 1); },
                           "payload-descriptor-frame");

    for (const auto state : {protocol::bound_session_binding_state_t::active,
                             protocol::bound_session_binding_state_t::tombstone}) {
        const protocol::bound_session_bind_t bound_bind{
          .correlation = 9,
          .actor = bound_actor,
          .session_routing_id = {'s', 'e', 's', 's', 'i', 'o', 'n', '-', 'a'},
          .binding = {.state = state, .generation = 7}};
        const auto encoded = protocol::encode_bound_session_bind (bound_bind);
        assert (::zlink::framework::test::decode_bound_session_bind (encoded) == bound_bind);
    }

    {
        auto malformed = bound_ingress.record;
        malformed.mutable_bound_session_send ()->clear_expected_binding_generation ();
        const auto bytes = zlink::message_t::from (malformed.SerializeAsString ());
        bool rejected = false;
        try {
            protocol::route_mesh_ingress_t decoded;
            protocol::read_route_mesh_ingress (protocol::message_bytes (bytes), 1, false, decoded);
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
           .binding = {.state = protocol::bound_session_binding_state_t::active, .generation = 7}});
        zlink::framework::service::v1::ServiceRecord record;
        assert (record.ParseFromArray (encoded.data (), static_cast<int> (encoded.size ())));
        record.mutable_bound_session_bind ()->mutable_binding ()->clear_case_1 ();
        const auto malformed = record.SerializeAsString ();
        bool rejected = false;
        try {
            static_cast<void> (::zlink::framework::test::decode_bound_session_bind (
              {reinterpret_cast<const std::uint8_t *> (malformed.data ()), malformed.size ()}));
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
    protocol::read_route_mesh_ingress (node_send, 3, false, decoded_node_send);
    assert (decoded_node_send.record.has_node_send ());
    assert (!decoded_node_send.reply && !decoded_node_send.record.node_send ().has_metadata ());
    auto channel_send = protocol::encode_route_mesh_send ("alpha", application, 3);
    protocol::route_mesh_ingress_t decoded_channel_send;
    protocol::read_route_mesh_ingress (protocol::message_bytes (channel_send), 3, false,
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
      protocol::framework_multipart_packet_name_text (),
      protocol::framework_multipart_content_type_text (),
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
    assert (protocol::encode_service_payload_frame (traced_application).to_bytes ()
            == std::vector<std::uint8_t> ({4, 5, 6}));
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
      std::pair{
        protocol::service_command_t::kHello,
        std::string_view{
          "0a79080212750a730a710a0a636f6465632d6d65736812047465737419010000000000000020072a14"
          "7463703a2f2f3132372e302e302e313a37303030320b0a090a05616c70686110643a2f080210541a00"
          "220032170a156672616d65776f726b2d736572766963652d7631353801406448904e50800158006000"}},
      std::pair{
        protocol::service_command_t::kAdmit,
        std::string_view{
          "12770a750a730a710a0a636f6465632d6d65736812047465737419010000000000000020072a147463"
          "703a2f2f3132372e302e302e313a37303030320b0a090a05616c70686110643a2f080210541a002200"
          "32170a156672616d65776f726b2d736572766963652d7631353801406448904e50800158006000"}},
      std::pair{
        protocol::service_command_t::kUpdate,
        std::string_view{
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
    const auto rejected_record = read_ingress_head (rejected_admission, false);
    assert (rejected_record.has_reject () && rejected_record.reject ().reason () == reject_reason);
    auto wrong_major =
      read_ingress_head (protocol::encode_route_mesh_admission (protocol::service_command_t::kHello,
                                                                admission_descriptor),
                         false);
    wrong_major.mutable_hello ()->set_wire_major (1);
    expect_wire_rejection (
      [&] {
          const auto head = zlink::message_t::from (wrong_major.SerializeAsString ());
          return read_ingress_head (protocol::message_bytes (head), false);
      },
      "wire-major");
    const protocol::client_server_client_admission_t client_admission{"alpha", "security-a",
                                                                      1024 * 1024};
    assert (protocol::decode_client_server_client_admission (
              protocol::encode_client_server_client_admission (protocol::service_command_t::kHello,
                                                               client_admission),
              protocol::service_command_t::kHello)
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
              protocol::encode_client_server_server_admission (protocol::service_command_t::kAdmit,
                                                               server_admission),
              protocol::service_command_t::kAdmit)
            == server_admission);
    constexpr std::uint64_t correlation = 0x0102030405060708ULL;
    const auto node_request =
      protocol::encode_route_mesh_send (std::nullopt, application, 3, correlation);
    protocol::route_mesh_ingress_t decoded_node_request;
    protocol::read_route_mesh_ingress (protocol::message_bytes (node_request), 3, true,
                                       decoded_node_request);
    assert (decoded_node_request.record.has_node_request ());
    assert (decoded_node_request.record.node_request ().correlation () == correlation);
    const auto channel_request =
      protocol::encode_route_mesh_send ("alpha", application, 3, correlation);
    protocol::route_mesh_ingress_t decoded_channel_request;
    protocol::read_route_mesh_ingress (protocol::message_bytes (channel_request), 3, true,
                                       decoded_channel_request);
    assert (decoded_channel_request.record.has_channel_request ());
    assert (decoded_channel_request.record.channel_request ().correlation () == correlation);
    assert (decoded_channel_request.record.channel_request ().channel_name () == "alpha");
    const auto command = protocol::service_command_t::kBoundSessionClose;
    const auto reply = std::get<protocol::reply_header_t> (
      project_reply (command, correlation,
                     protocol::encode_route_mesh_reply (
                       command, {correlation, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                                 protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED}))
        .value);
    assert (reply.correlation == correlation);
    assert (reply.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK);
    assert (reply.failure_code == protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED);

    {
        const auto request = protocol::service_command_t::kNodeRequest;
        const auto reply_head =
          protocol::encode_route_mesh_reply (request,
                                             {correlation, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                                              protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                                             &application, 3);
        std::pair<std::string, std::string> descriptor;
        const auto decoded =
          protocol::decode_route_mesh_reply (request, correlation, reply_head, 3, &descriptor);
        assert (decoded.correlation == correlation);
        assert (decoded.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK
                && decoded.failure_code == protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED);
        assert (descriptor.first == application.packet_name ());
        assert (descriptor.second == application.content_type ());
        const auto empty_payload =
          protocol::decode_route_mesh_reply (request, correlation, reply_head, 0, &descriptor);
        assert (empty_payload.correlation == correlation);
        assert (descriptor.first == application.packet_name ());
        assert (descriptor.second == application.content_type ());
    }

    const auto golden_empty_tail_reply = from_hex ("a201080807100122024200");
    assert (
      protocol::encode_route_mesh_reply (command, {7, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                                                   protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED})
      == golden_empty_tail_reply);
    assert (golden_empty_tail_reply.size () == 11);
    // zlink-wire golden/protobuf-operation-boundaries-v2.json, boundary-runtime-predicate-accept.
    const auto golden_reply_without_payload = from_hex ("a201080801100122024200");
    for (const auto request : {protocol::service_command_t::kNodeRequest,
                               protocol::service_command_t::kChannelRequest}) {
        std::pair<std::string, std::string> descriptor;
        const auto decoded = protocol::decode_route_mesh_reply (
          request, 1, golden_reply_without_payload, std::nullopt, &descriptor);
        assert (decoded.correlation == 1);
        assert (decoded.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK
                && decoded.failure_code == protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED);
        assert (descriptor.first.empty () && descriptor.second.empty ());
    }
    const auto golden_failure_reply = from_hex ("a2010a08081067180f22024200");
    assert (protocol::encode_route_mesh_reply (
              command, {8, protocol::pb::REQUEST_TERMINAL_RESULT_NOT_FOUND,
                        protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND})
            == golden_failure_reply);

    // Every ClientServer framework error mapping must be a canonical reply
    // header pair accepted by every language's service-wire decoder.
    const std::vector<
      std::pair<protocol::pb::RequestTerminalResult, protocol::pb::FrameworkErrorCode>>
      client_server_failure_pairs{{protocol::pb::REQUEST_TERMINAL_RESULT_NOT_FOUND,
                                   protocol::pb::FRAMEWORK_ERROR_CODE_HANDLER_NOT_FOUND},
                                  {protocol::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR,
                                   protocol::pb::FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED},
                                  {protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                   protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED},
                                  {protocol::pb::REQUEST_TERMINAL_RESULT_NOT_FOUND,
                                   protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND},
                                  {protocol::pb::REQUEST_TERMINAL_RESULT_REJECTED,
                                   protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED},
                                  {protocol::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR,
                                   protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR},
                                  {protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                   protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED}};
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

    const std::vector<
      std::pair<protocol::pb::RequestTerminalResult, protocol::pb::FrameworkErrorCode>>
      mismatched_reply_pairs{{protocol::pb::REQUEST_TERMINAL_RESULT_NOT_FOUND,
                              protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED},
                             {protocol::pb::REQUEST_TERMINAL_RESULT_REJECTED,
                              protocol::pb::FRAMEWORK_ERROR_CODE_HANDLER_NOT_FOUND}};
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
        malformed.set_terminal_result (terminal_result);
        malformed.set_failure_code (failure_code);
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
    protocol::read_route_mesh_ingress (protocol::message_bytes (spot_frame), 3, true, spot_ingress);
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
    protocol::read_route_mesh_ingress (protocol::message_bytes (actor_frame), 3, false,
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
    protocol::read_route_mesh_ingress (protocol::message_bytes (bound_actor_frame), 3, false,
                                       bound_actor_ingress);
    assert (bound_actor_ingress.record.has_actor_send ());
    const auto bound_actor_send = protocol::read_route_mesh_actor (bound_actor_ingress.record);
    assert (bound_actor_send.bound_session_source == bound_session_source);

    const std::uint64_t wire_deadline_ms = 1780000000123ULL;
    const auto actor_req_with_deadline = protocol::encode_route_mesh_actor (
      {{9, correlation}, 0, correlation, source_actor, actor_fence, std::nullopt, wire_deadline_ms},
      application, 3);
    protocol::route_mesh_ingress_t actor_req_ingress;
    protocol::read_route_mesh_ingress (protocol::message_bytes (actor_req_with_deadline), 3, true,
                                       actor_req_ingress);
    assert (actor_req_ingress.record.has_actor_request ());
    assert (actor_req_ingress.record.actor_request ().has_deadline_unix_ms ());
    assert (actor_req_ingress.record.actor_request ().deadline_unix_ms () == wire_deadline_ms);
    const auto decoded_actor_req = protocol::read_route_mesh_actor (actor_req_ingress.record);
    assert (decoded_actor_req.deadline_unix_ms == wire_deadline_ms);

    const auto actor_req_without_deadline = protocol::encode_route_mesh_actor (
      {{9, correlation}, 0, correlation, source_actor, actor_fence, std::nullopt, std::nullopt},
      application, 3);
    protocol::route_mesh_ingress_t actor_req_no_deadline_ingress;
    protocol::read_route_mesh_ingress (protocol::message_bytes (actor_req_without_deadline), 3,
                                       true, actor_req_no_deadline_ingress);
    assert (actor_req_no_deadline_ingress.record.has_actor_request ());
    assert (!actor_req_no_deadline_ingress.record.actor_request ().has_deadline_unix_ms ());
    const auto decoded_actor_req_no_deadline =
      protocol::read_route_mesh_actor (actor_req_no_deadline_ingress.record);
    assert (!decoded_actor_req_no_deadline.deadline_unix_ms.has_value ());

    auto zero_deadline_record = actor_req_ingress.record;
    zero_deadline_record.mutable_actor_request ()->set_deadline_unix_ms (0);
    const auto zero_deadline_frame =
      zlink::message_t::from (zero_deadline_record.SerializeAsString ());
    bool zero_deadline_rejected = false;
    try {
        protocol::route_mesh_ingress_t decoded;
        protocol::read_route_mesh_ingress (protocol::message_bytes (zero_deadline_frame), 3, true,
                                           decoded);
    }
    catch (const protocol::service_wire_error_t &) {
        zero_deadline_rejected = true;
    }
    assert (zero_deadline_rejected);

    auto incomplete_bound_session = bound_actor_ingress.record;
    incomplete_bound_session.mutable_actor_send ()
      ->mutable_bound_session_tail ()
      ->clear_source_session_rid ();
    const auto incomplete_frame =
      zlink::message_t::from (incomplete_bound_session.SerializeAsString ());
    bool incomplete_bound_session_rejected = false;
    try {
        protocol::route_mesh_ingress_t decoded;
        protocol::read_route_mesh_ingress (protocol::message_bytes (incomplete_frame), 3, false,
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
      1700000000000ULL,
      {'t', 'a', 'r', 'g', 'e', 't'},
      13,
      {std::string (protocol::kCreationRequestPacketName), "application/octet-stream"}};
    assert (protocol::read_user_spot_create (
              read_ingress_head (protocol::encode_user_spot_create_header (user_spot_create), true)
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
    const std::map<std::string, std::string> instance_metadata{{"trace", "abc"}};
    const auto encode_instance = [&] (const auto &record) {
        return protocol::encode_instance_spot_service_record (
          record, instance_metadata, application.packet_name (), application.content_type (), 3);
    };
    const auto encoded_instance_activation = encode_instance (instance_activation);
    protocol::route_mesh_ingress_t instance_ingress;
    protocol::read_route_mesh_ingress (encoded_instance_activation, 3, true, instance_ingress);
    assert (instance_ingress.record.has_instance_spot ());
    assert (protocol::read_instance_spot_service_record (instance_ingress.record).activation
            == instance_activation);
    auto trailing_instance_activation = encoded_instance_activation;
    trailing_instance_activation.push_back (0);
    bool rejected_instance_activation = false;
    try {
        protocol::route_mesh_ingress_t decoded;
        protocol::read_route_mesh_ingress (trailing_instance_activation, 3, true, decoded);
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
        protocol::read_route_mesh_ingress (encoded_ready, 3, true, ready_ingress);
        assert (ready_ingress.record.instance_spot ().route ().has_case_1 ());
        assert (protocol::read_instance_spot_service_record (ready_ingress.record).activation
                == ready_instance);
        auto *route =
          ready_ingress.record.mutable_instance_spot ()->mutable_route ()->mutable_case_1 ();
        route->clear_instance_intent ();
        const auto invalid_intent =
          zlink::message_t::from (ready_ingress.record.SerializeAsString ());
        bool rejected_intent = false;
        try {
            protocol::route_mesh_ingress_t decoded;
            protocol::read_route_mesh_ingress (protocol::message_bytes (invalid_intent), 3, true,
                                               decoded);
        }
        catch (const protocol::service_wire_error_t &) {
            rejected_intent = true;
        }
        assert (rejected_intent);
        const auto *intent_field = route->GetDescriptor ()->FindFieldByName ("instance_intent");
        assert (intent_field);
        route->GetReflection ()->MutableUnknownFields (route)->AddLengthDelimited (
          intent_field->number (), "1");
        expect_wire_rejection (
          [&] {
              const auto head = zlink::message_t::from (ready_ingress.record.SerializeAsString ());
              return read_ingress_head (protocol::message_bytes (head), true, 3);
          },
          "instanceIntent");
    }
    auto empty_metadata = instance_ingress.record;
    empty_metadata.mutable_instance_spot ()->mutable_metadata ()->clear_items ();
    expect_wire_rejection (
      [&] {
          auto head = zlink::message_t::from (empty_metadata.SerializeAsString ());
          return read_ingress_head (protocol::message_bytes (head), true, 3);
      },
      "metadata-entry-total");
    const protocol::user_spot_close_header_t user_spot_close{
      correlation,
      {6, 7},
      {'s', 'o', 'u', 'r', 'c', 'e'},
      7,
      {{'s', 'p', 'o', 't'}, 9, {'t', 'a', 'r', 'g', 'e', 't'}, 13, 11, "store-2"},
      1700000001000ULL};
    assert (protocol::read_user_spot_close (
              read_ingress_head (protocol::encode_user_spot_close_header (user_spot_close), true)
                .user_spot_close ())
            == user_spot_close);
    const auto create = [correlation] (protocol::user_spot_create_reply_t value) {
        const auto frames = protocol::encode_service_infrastructure_reply (value, nullptr);
        return std::get<protocol::user_spot_create_reply_t> (
          project_reply (protocol::service_command_t::kUserSpotCreate, correlation, frames.front ())
            .value);
    };
    const auto close = [correlation] (protocol::user_spot_close_reply_t value) {
        return std::get<protocol::user_spot_close_reply_t> (
          project_reply (protocol::service_command_t::kUserSpotClose, correlation,
                         protocol::encode_service_infrastructure_reply (value))
            .value);
    };
    const auto create_reply = create ({{correlation, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                                        protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                                       protocol::pb::USER_SPOT_CREATE_RESULT_CREATED,
                                       "spot",
                                       9});
    assert (create_reply.header.correlation == correlation);
    assert (create_reply.result == protocol::pb::USER_SPOT_CREATE_RESULT_CREATED);
    assert (create_reply.object_generation == 9);
    const auto close_reply = close ({{correlation, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                                      protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                                     true});
    assert (close_reply.closed);
    const auto stale_create_reply = create (
      {{correlation, protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT,
        static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE)}});
    assert (stale_create_reply.header.failure_code
            == protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE);
    const auto type_mismatch_create_reply = create (
      {{correlation, protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT,
        static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH)}});
    assert (type_mismatch_create_reply.header.failure_code
            == static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH));
    const auto moving_close_reply =
      close ({{correlation, protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT,
               static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING)},
              false});
    assert (moving_close_reply.header.failure_code
            == static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
    const auto deadline_create_reply =
      create ({{correlation, protocol::pb::REQUEST_TERMINAL_RESULT_TIMED_OUT,
                protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED}});
    assert (deadline_create_reply.header.terminal_result
            == protocol::pb::REQUEST_TERMINAL_RESULT_TIMED_OUT);
    const auto busy_create_reply =
      create ({{correlation, protocol::pb::REQUEST_TERMINAL_RESULT_BUSY,
                protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED}});
    assert (busy_create_reply.header.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_BUSY);
    auto trailing_user_spot_create = protocol::encode_user_spot_create_header (user_spot_create);
    trailing_user_spot_create.push_back (0);
    bool rejected_user_spot_create = false;
    try {
        (void) read_ingress_head (trailing_user_spot_create, true);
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
                                                           protocol::pb::RELOCATION_ROLE_SOURCE,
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
      protocol::pb::REQUEST_TERMINAL_RESULT_TIMED_OUT,
      protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
    const auto relay_frames = protocol::encode_reply_relay_service_record (reply_relay, nullptr);
    assert (relay_frames.size () == 1);
    const auto &encoded_reply_relay = relay_frames.front ();
    const auto decode_relay = [] (std::span<const std::uint8_t> head) {
        return protocol::read_reply_relay (read_ingress_head (head, false).reply_relay ());
    };
    assert (encoded_reply_relay == canonical_head ("reply-relay-v2.json", "maintenanceReplyRelay"));
    assert (decode_relay (encoded_reply_relay) == reply_relay);
    assert (protocol::reply_relay_wire_size (reply_relay, nullptr) == encoded_reply_relay.size ());
    {
        auto success = reply_relay;
        success.terminal_result = protocol::pb::REQUEST_TERMINAL_RESULT_OK;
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
      ::zlink::framework::service::v1::REPLY_RELAY_ACK_STATUS_ALREADY_TERMINAL};
    const auto encoded_reply_relay_ack = protocol::encode_reply_relay_ack (reply_relay_ack);
    assert (encoded_reply_relay_ack
            == canonical_head ("reply-relay-v2.json", "replyRelayAlreadyTerminalAck"));
    assert (::zlink::framework::test::decode_reply_relay_ack (encoded_reply_relay_ack)
            == reply_relay_ack);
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
    reject_trailing_byte (encoded_reply_relay_ack,
                          ::zlink::framework::test::decode_reply_relay_ack);
    {
        auto invalid = reply_relay;
        invalid.terminal_result = protocol::pb::REQUEST_TERMINAL_RESULT_NOT_FOUND;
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
            static_cast<void> (::zlink::framework::test::decode_reply_relay_ack (invalid));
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
              read_ingress_head (encoded_session_seal, false).session_relocation_seal ())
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
    assert (::zlink::framework::test::decode_session_relocation_sealed (
              protocol::encode_session_relocation_sealed (session_sealed))
            == session_sealed);

    auto unknown_seal_result = session_sealed;
    unknown_seal_result.seal_result = static_cast<protocol::pb::SessionSealResult> (4);
    expect_wire_rejection (
      [&] { return protocol::encode_session_relocation_sealed (unknown_seal_result); });

    const protocol::session_relocation_route_t session_route{
      {1, 2},
      {"coord", 3, {0xc1}, 4, "v5"},
      protocol::pb::RELOCATION_ROLE_TARGET,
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
      protocol::pb::RELOCATION_ROLE_SOURCE,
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
              read_ingress_head (seal_head, false).session_relocation_seal ())
            == golden_seal);
    assert (protocol::encode_session_relocation_seal (golden_seal) == seal_head);
    for (const auto &[name, result] :
         {std::pair{"sessionRelocationSealed", protocol::pb::SESSION_SEAL_RESULT_SEALED},
          std::pair{"sessionRelocationBindingAbsent",
                    protocol::pb::SESSION_SEAL_RESULT_BINDING_ABSENT}}) {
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
        assert (::zlink::framework::test::decode_session_relocation_sealed (sealed_head)
                == golden_sealed);
        assert (protocol::encode_session_relocation_sealed (golden_sealed) == sealed_head);
    }
    const auto barrier = load_service_golden ("session-relocation-barrier-v2.json");
    assert (barrier.at ("canonical").size () == 5);
    auto golden_route = protocol::session_relocation_route_t{
      golden_seal.relocation,
      golden_seal.coordinator,
      protocol::pb::RELOCATION_ROLE_TARGET,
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
    golden_route.sender_role = protocol::pb::RELOCATION_ROLE_SOURCE;
    golden_route.route = {protocol::session_relocation_route_action_t::abort, 0, 0, {}, 0, 11};
    const auto abort_head =
      canonical_head ("session-relocation-barrier-v2.json", "sessionRelocationRouteAbort");
    assert (protocol::decode_session_relocation_route (abort_head) == golden_route);
    assert (protocol::encode_session_relocation_route (golden_route) == abort_head);
    auto abort_session_route = session_route;
    abort_session_route.sender_role = protocol::pb::RELOCATION_ROLE_SOURCE;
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
        protocol::validate_service_record (record,
                                           body ? std::optional{body->size ()} : std::nullopt);
        return protocol::relocation_service_record (record, frames.front (),
                                                    body ? &*body : nullptr);
    };
    std::vector<protocol::relocation_control_t> decoded_controls;
    for (const auto *name :
         {"relocationReady", "relocationDataPostCaptureIngress", "relocationCutover",
          "relocationPrepareRestore", "relocationStateChunk", "relocationStateFinalChunk"}) {
        const auto &entries = control_fixture.at ("canonical");
        const auto entry =
          std::find_if (entries.begin (), entries.end (),
                        [name] (const auto &value) { return value.at ("name") == name; });
        assert (entry != entries.end ());
        auto frames = golden_frames (*entry);
        const auto decoded = decode_control (frames);
        assert (zlink::framework::tests::relocation_frame_bytes (decoded) == frames);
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
    assert (ready.sender_role == protocol::pb::RELOCATION_ROLE_TARGET);
    {
        const protocol::relocation_failed_t failure{
          ready.relocation,
          ready.target_attempt_generation,
          ready.coordinator,
          ready.target,
          ready.object,
          protocol::pb::RELOCATION_ROLE_TARGET,
          static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST)};
        const auto encoded = zlink::framework::tests::relocation_frame_bytes (failure);
        frozen_pb::ServiceRecord wire;
        assert (protocol::parse_service_record_head (encoded.front (), wire));
        assert (wire.has_relocation_failed ());
        const auto decoded = decode_control (encoded);
        assert (std::get<protocol::relocation_failed_t> (decoded) == failure);
    }
    assert (data.sender_role == protocol::pb::RELOCATION_ROLE_SOURCE);
    assert (data.record.record.body ().selected_case_case ()
            == frozen_pb::FrozenRecordBody::kCase6);
    assert (cutover.sender_role == protocol::pb::RELOCATION_ROLE_SOURCE);
    assert (prepare.initiator_role == protocol::pb::RELOCATION_ROLE_SOURCE);
    assert (prepare.deadline_unix_ms != 0);
    {
        for (const auto deadline : {std::uint64_t{0}, std::numeric_limits<std::uint64_t>::max ()}) {
            auto invalid = prepare;
            invalid.deadline_unix_ms = deadline;
            bool rejected = false;
            try {
                (void) zlink::framework::tests::relocation_frame_bytes (invalid);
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
    assert (state_chunk.sender_role == protocol::pb::RELOCATION_ROLE_SOURCE);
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
                             "relocationStateTruncatedChunkData", "relocationStateTrailingByte"}) {
        const auto &entries = control_fixture.at ("reject");
        const auto entry =
          std::find_if (entries.begin (), entries.end (),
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
    auto add = [&] (frozen_pb::FrozenRecord record, bool application = true,
                    std::span<const std::uint8_t> payload = {}) {
        if (application && !record.body ().has_case_11 ())
            add_frozen_metadata (record);
        frozen_records.push_back (fixture::frame_saved_turn (
          record, application
                    ? (payload.empty () ? std::span<const std::uint8_t> (frozen_payload) : payload)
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
    multicast_body.mutable_payload_descriptor ()->set_packet_name (
      protocol::framework_multipart_packet_name_text ());
    multicast_body.mutable_payload_descriptor ()->set_content_type (
      protocol::framework_multipart_content_type_text ());
    namespace messaging = zlink::framework::runtime::messaging;
    messaging::envelope_header_t publish_header;
    publish_header.kind = messaging::message_kind_t::publish;
    publish_header.channel_name = "channel";
    publish_header.message_name = "Packet";
    publish_header.content_type = messaging::envelope_codec_t::default_content_type;
    publish_header.topic = "topic";
    publish_header.source = "channel";
    const auto multicast_payload =
      protocol::encode_service_payload_frame (protocol::application_payload_t::from_parts (
        {messaging::envelope_codec_t{}.encode_header (publish_header),
         zlink::message_t::from (std::string ("multicast-body"))}));
    add (saved_multicast, true, protocol::message_bytes (multicast_payload));
    auto saved_spot_control = frozen_source (1);
    set_frozen_operation (saved_spot_control, frozen_pb::MESH_OPERATION_KIND_ACTOR_JOIN, 5);
    *saved_spot_control.mutable_body ()
       ->mutable_case_8 ()
       ->mutable_control ()
       ->mutable_case_1 ()
       ->mutable_current () = frozen_membership ();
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
    saved_send_ready.mutable_body ()
      ->mutable_case_12 ()
      ->mutable_destination ()
      ->mutable_case_1 ()
      ->set_target_node_rid ("node-t");
    add (saved_send_ready, false);
    auto saved_relocation_control = frozen_source (1);
    auto &control =
      *saved_relocation_control.mutable_body ()->mutable_case_13 ()->mutable_control ();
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
    set_frozen_operation (saved_instance_request,
                          frozen_pb::MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST, 9);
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
    constexpr std::array expected_kinds{
      frozen_pb::FrozenRecordBody::kCase1,  frozen_pb::FrozenRecordBody::kCase2,
      frozen_pb::FrozenRecordBody::kCase3,  frozen_pb::FrozenRecordBody::kCase4,
      frozen_pb::FrozenRecordBody::kCase5,  frozen_pb::FrozenRecordBody::kCase6,
      frozen_pb::FrozenRecordBody::kCase7,  frozen_pb::FrozenRecordBody::kCase8,
      frozen_pb::FrozenRecordBody::kCase9,  frozen_pb::FrozenRecordBody::kCase10,
      frozen_pb::FrozenRecordBody::kCase11, frozen_pb::FrozenRecordBody::kCase12,
      frozen_pb::FrozenRecordBody::kCase13, frozen_pb::FrozenRecordBody::kCase14};
    assert (frozen_records.size () == 14);
    const auto saved_multicast_record = protocol::decode_frozen_record (frozen_records[6]);
    assert (saved_multicast_record.kind == protocol::frozen_record_kind_t::spot_multicast);
    assert (saved_multicast_record.application);
    const auto saved_multicast_parts =
      protocol::decode_application_parts (*saved_multicast_record.application);
    assert (saved_multicast_parts.size () == 2);
    const auto saved_multicast_header =
      messaging::envelope_codec_t{}.decode_header (saved_multicast_parts.front ());
    assert (saved_multicast_header);
    assert (saved_multicast_header.value ().kind == messaging::message_kind_t::publish);
    assert (saved_multicast_header.value ().channel_name == "channel");
    assert (saved_multicast_header.value ().topic == "topic");
    assert (saved_multicast_parts[1].to_bytes ()
            == std::vector<std::uint8_t> (
              {'m', 'u', 'l', 't', 'i', 'c', 'a', 's', 't', '-', 'b', 'o', 'd', 'y'}));
    for (std::size_t index = 0; index < frozen_records.size (); ++index) {
        const auto decoded = protocol::decode_frozen_record (frozen_records[index]);
        assert (static_cast<int> (decoded.kind) == expected_kinds[index]);
        assert (::zlink::framework::tests::encode_saved_turn_fixture (decoded)
                == frozen_records[index]);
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
        const auto expected_header = [] (frozen_pb::MeshOperationKind operation,
                                         std::uint64_t route) {
            frozen_pb::FrozenRecord wire;
            auto &source = *wire.mutable_source ()->mutable_case_3 ();
            source.set_source_owner_id ("source-owner");
            source.set_source_owner_lease_generation (7);
            source.set_source_node_rid ("1");
            source.set_source_node_generation (9);
            source.set_source_actor_id ("source-actor");
            source.set_source_actor_object_generation (3);
            wire.mutable_operation_id ()->set_high (11);
            wire.mutable_operation_id ()->set_low (12);
            if (operation != frozen_pb::MESH_OPERATION_KIND_UNSPECIFIED)
                wire.set_operation_kind (operation);
            if (operation == frozen_pb::MESH_OPERATION_KIND_SPOT_REQUEST)
                wire.mutable_reply_route ()->mutable_case_3 ()->set_reply_route_id (route);
            if (operation == frozen_pb::MESH_OPERATION_KIND_ACTOR_REQUEST)
                wire.mutable_reply_route ()->mutable_case_4 ()->set_reply_route_id (route);
            auto &entry = *wire.mutable_metadata ()->add_items ();
            entry.set_key ("trace");
            entry.set_value ("capture");
            return wire;
        };
        const auto expected_body = [] (auto &body, auto &target) {
            body.mutable_payload_descriptor ()->set_packet_name ("Packet");
            body.mutable_payload_descriptor ()->set_content_type ("application/json");
            target.set_target_node_rid ("A");
            target.set_target_node_generation (5);
            target.set_expected_authority_owner_generation (6);
            target.set_expected_owner_lease_generation (7);
        };
        const std::array<std::uint8_t, 2> expected_payload{0x7b, 0x7d};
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
             std::array{std::pair{protocol::frozen_record_kind_t::spot_send,
                                  frozen_pb::MESH_OPERATION_KIND_UNSPECIFIED},
                        std::pair{protocol::frozen_record_kind_t::spot_request,
                                  frozen_pb::MESH_OPERATION_KIND_SPOT_REQUEST}}) {
            typed.kind = kind;
            typed.operation_kind = operation_kind;
            typed.reply_route_id = operation_kind == frozen_pb::MESH_OPERATION_KIND_SPOT_REQUEST
                                     ? std::make_optional<std::uint64_t> (44)
                                     : std::nullopt;
            auto wire = expected_header (operation_kind, 44);
            const auto write_body = [&] (auto &body) {
                auto &target = *body.mutable_target_spot ();
                target.set_spot_id ("target-spot");
                target.set_spot_object_generation (4);
                expected_body (body, target);
            };
            if (kind == protocol::frozen_record_kind_t::spot_send)
                write_body (*wire.mutable_body ()->mutable_case_5 ());
            else
                write_body (*wire.mutable_body ()->mutable_case_6 ());
            const auto bytes = fixture::frame_saved_turn (wire, expected_payload);
            const auto encoded = fixture::encode_saved_turn_fixture (typed);
            const auto expected = protocol::decode_frozen_record (bytes);
            assert (expected.kind == kind);
            assert (encoded == bytes);
            assert (protocol::summarize_frozen_application_record (typed) == expected);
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
             std::array{std::pair{protocol::frozen_record_kind_t::actor_send,
                                  frozen_pb::MESH_OPERATION_KIND_UNSPECIFIED},
                        std::pair{protocol::frozen_record_kind_t::actor_request,
                                  frozen_pb::MESH_OPERATION_KIND_ACTOR_REQUEST}}) {
            typed.kind = kind;
            typed.operation_kind = operation_kind;
            typed.reply_route_id = operation_kind == frozen_pb::MESH_OPERATION_KIND_ACTOR_REQUEST
                                     ? std::make_optional<std::uint64_t> (45)
                                     : std::nullopt;
            auto wire = expected_header (operation_kind, 45);
            const auto write_body = [&] (auto &body) {
                auto &target = *body.mutable_target_actor ();
                target.set_actor_id ("target-actor");
                target.set_actor_object_generation (4);
                expected_body (body, target);
            };
            if (kind == protocol::frozen_record_kind_t::actor_send)
                write_body (*wire.mutable_body ()->mutable_case_9 ());
            else
                write_body (*wire.mutable_body ()->mutable_case_10 ());
            const auto bytes = fixture::frame_saved_turn (wire, expected_payload);
            const auto encoded = fixture::encode_saved_turn_fixture (typed);
            const auto expected = protocol::decode_frozen_record (bytes);
            assert (expected.kind == kind);
            assert (encoded == bytes);
            assert (protocol::decode_frozen_record (encoded) == expected);
            assert (protocol::summarize_frozen_application_record (typed) == expected);
        }

        typed.kind = protocol::frozen_record_kind_t::actor_request;
        typed.operation_kind = frozen_pb::MESH_OPERATION_KIND_ACTOR_REQUEST;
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
        mismatched.operation_kind = frozen_pb::MESH_OPERATION_KIND_CHANNEL_REQUEST;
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
            assert (::zlink::framework::tests::encode_saved_turn_fixture (
                      protocol::decode_frozen_record (bytes))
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
            assert (::zlink::framework::tests::encode_saved_turn_fixture (
                      protocol::decode_frozen_record (bytes))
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
        assert (::zlink::framework::tests::encode_saved_turn_fixture (
                  protocol::decode_frozen_record (bytes))
                == bytes);
    }
    {
        auto data = std::get<protocol::relocation_data_t> (decoded_controls[1]);
        auto frozen = protocol::decode_saved_record (frozen_records[1]);
        data.record = std::move (frozen);
        const auto encoded = zlink::framework::tests::relocation_frame_bytes (data);
        const auto decoded = std::get<protocol::relocation_data_t> (decode_control (encoded));
        assert (decoded.record == data.record);
        assert (fixture::encode_saved_turn_fixture (decoded.record) == frozen_records[1]);

        auto large = data;
        large.record.payload = zlink::message_t (4096);
        const auto native_parts = protocol::encode_relocation_data_parts (large);
        assert (native_parts.size () == 2
                && native_parts[1].size () == large.record.payload.size ());
        assert (native_parts[1].data () == std::as_const (large.record.payload).data ());

        // Protobuf merges repeated scalar fields. The CRC still covers both wire occurrences.
        frozen_pb::ServiceRecord duplicate_field;
        assert (protocol::parse_service_record_head (encoded.front (), duplicate_field));
        auto *frozen_wire = duplicate_field.mutable_relocation_data ()->mutable_record ();
        frozen_wire->GetReflection ()
          ->MutableUnknownFields (frozen_wire)
          ->AddVarint (frozen_pb::FrozenRecord::kOperationKindFieldNumber,
                       frozen_wire->operation_kind ());
        const auto noncanonical = zlink::message_t::from (duplicate_field.SerializeAsString ());
        const auto head = protocol::message_bytes (noncanonical);
        const auto parsed = read_ingress_head (head, false, encoded.at (1).size ());
        const auto payload = zlink::message_t::from (encoded.at (1));
        const auto received = std::get<protocol::relocation_data_t> (
          protocol::relocation_service_record (parsed, head, &payload));
        assert (received.record == data.record);
        const auto received_bytes = fixture::fixture_byte_view (received.frozen_wire_bytes);
        assert (received_bytes == fixture::received_frozen_record (head));
        zlink::framework::runtime::stateful::relocation_boundary_checksum_t crc;
        crc.add (received.frozen_wire_bytes);
        assert (crc.value () == fixture::reference_boundary_crc32c (received_bytes));
        assert (crc.value ()
                != fixture::reference_boundary_crc32c (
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
          {11, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
           protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
          protocol::actor_create_result_t::created,
          {1},
          "actor",
          2};
        const auto encoded = protocol::encode_service_infrastructure_reply (creation, &application);
        auto reply = protocol::complete_service_infrastructure_reply (
          protocol::service_command_t::kActorCreate, 11,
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
    const auto decoded_probe = protocol::service_liveness (read_ingress_head (probe, false));
    const auto decoded_ack = protocol::service_liveness (read_ingress_head (ack, false));
    assert (decoded_probe.kind == protocol::service_command_t::kLivenessProbe);
    assert (decoded_probe.probe_id == probe_id);
    assert (decoded_ack.kind == protocol::service_command_t::kLivenessAck);
    assert (decoded_ack.probe_id == decoded_probe.probe_id);
    assert (!decoded_ack.store_time);
    {
        using namespace std::chrono_literals;
        namespace framework = zlink::framework;
        framework::store_id_t store_id;
        for (std::size_t index = 0; index < store_id.bytes.size (); ++index)
            store_id.bytes[index] = static_cast<std::byte> (0xf0 + index);
        const std::chrono::system_clock::time_point epoch{};
        const auto roundtrip = [] (std::span<const std::uint8_t> head) {
            return protocol::service_liveness (read_ingress_head (head, false)).store_time;
        };
        const auto head = protocol::encode_liveness_ack (
          1, framework::runtime::store_time_t{store_id, epoch + 300ms});
        // LivenessAck{probe_id = 1, store_time = {store_id = f0..ff, store_time_ms = 300}}
        assert (head == (std::vector<std::uint8_t>{0x32, 0x19, 0x08, 0x01, 0x12, 0x15, 0x0a,
                                                   0x10, 0xf0, 0xf1, 0xf2, 0xf3, 0xf4, 0xf5,
                                                   0xf6, 0xf7, 0xf8, 0xf9, 0xfa, 0xfb, 0xfc,
                                                   0xfd, 0xfe, 0xff, 0x10, 0xac, 0x02}));
        assert (roundtrip (head) == (framework::runtime::store_time_t{store_id, epoch + 300ms}));
        // The wire carries milliseconds, and a time is never reported before it is reached.
        assert (roundtrip (protocol::encode_liveness_ack (
                  1, framework::runtime::store_time_t{store_id, epoch + 300ms + 999us}))
                == (framework::runtime::store_time_t{store_id, epoch + 300ms}));
        for (const auto absent : {0us, 999us, -1us})
            assert (!roundtrip (protocol::encode_liveness_ack (
              1, framework::runtime::store_time_t{store_id, epoch + absent})));
        assert (protocol::encode_liveness_ack (probe_id, std::nullopt) == ack);

        // Presence is all or none, the ID has 16 bytes and the time is not 0.
        const auto malformed = [] (std::string id, std::uint64_t milliseconds) {
            zlink::framework::service::v1::ServiceRecord record;
            auto &value = *record.mutable_liveness_ack ();
            value.set_probe_id (1);
            value.mutable_store_time ()->set_store_id (std::move (id));
            value.mutable_store_time ()->set_store_time_ms (milliseconds);
            const auto bytes = record.SerializeAsString ();
            return std::vector<std::uint8_t> (bytes.begin (), bytes.end ());
        };
        assert (roundtrip (malformed (std::string (16, 'i'), 1)));
        for (const auto length : {0, 15, 17})
            expect_wire_rejection (
              [&] { return roundtrip (malformed (std::string (length, 'i'), 1)); }, "store-id");
        expect_wire_rejection ([&] { return roundtrip (malformed (std::string (16, 'i'), 0)); },
                               "nonzero-u64");
        // system_clock cannot hold it, so it cannot be compared with a lease.
        expect_wire_rejection (
          [&] { return roundtrip (malformed (std::string (16, 'i'), std::uint64_t{INT64_MAX})); });
    }
    std::size_t liveness_rejects = 0;
    for (const auto &row : liveness.at ("reject")) {
        if (row.at ("name") != "zeroProbeId" && row.at ("name") != "truncatedProbeId"
            && row.at ("name") != "trailingByte")
            continue;
        const auto head = golden_frames (row).front ();
        const auto reason = row.at ("layer") == "parse"
                              ? std::string ("expected RouteMesh ServiceRecord")
                              : row.at ("rule").get<std::string> ();
        expect_wire_rejection ([&] { return read_ingress_head (head, false); }, reason);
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
        expect_wire_rejection ([&] { return read_ingress_head (head, false); });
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
            protocol::read_route_mesh_ingress (malformed_header, 3, false, decoded);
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
            protocol::read_route_mesh_ingress (trailing, 3, true, decoded);
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    }

    {
        const auto close = protocol::service_command_t::kBoundSessionClose;
        const auto bind = protocol::service_command_t::kBoundSessionBind;
        const auto no_tail = protocol::encode_route_mesh_reply (
          close, {correlation, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                  protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED});
        const auto decoded_no_tail =
          std::get<protocol::reply_header_t> (project_reply (close, correlation, no_tail).value);
        assert (decoded_no_tail.correlation == correlation);
        assert (decoded_no_tail.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK);
        assert (decoded_no_tail.failure_code == protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED);

        const protocol::stream_bind_reply_tail_t binding{19, 11};
        const auto with_tail = protocol::encode_service_binding_reply (
          {correlation, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
           protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
          binding, true);
        const auto decoded_with_tail = std::get<protocol::stream_bind_reply_t> (
          project_reply (bind, correlation, with_tail).value);
        assert (decoded_with_tail.header.correlation == correlation);
        assert (decoded_with_tail.header.terminal_result
                == protocol::pb::REQUEST_TERMINAL_RESULT_OK);
        assert (decoded_with_tail.header.failure_code
                == protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED);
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
        const auto plain_failure = protocol::encode_service_binding_reply (
          {correlation, protocol::pb::REQUEST_TERMINAL_RESULT_NOT_FOUND,
           protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND},
          std::nullopt, true);
        const auto decoded_failure = std::get<protocol::stream_bind_reply_t> (
          project_reply (bind, correlation, plain_failure).value);
        assert (decoded_failure.header.terminal_result
                == protocol::pb::REQUEST_TERMINAL_RESULT_NOT_FOUND);
        assert (decoded_failure.header.failure_code
                == protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND);
        assert (!decoded_failure.binding);
    }

    for (const bool reply : {false, true}) {
        const auto fixture =
          load_service_golden (reply ? "actor-join-reply-v2.json" : "actor-join-request-v2.json");
        assert (fixture.at ("canonical").size () == 4);
        assert (fixture.at ("reject").size () == (reply ? 6 : 2));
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
              protocol::message_bytes (frames.front ()),
              frames.size () == 2 ? std::optional{frames[1].size ()} : std::nullopt, true, ingress);
            return protocol::read_actor_join_service_record (
              ingress.record.actor_join (), frames.size () == 2 ? &frames[1] : nullptr);
        };
        for (const auto &row : fixture.at ("canonical")) {
            std::vector<std::uint8_t> backing;
            zlink::message_t original;
            auto frames = decode_frames (row);
            const auto head = frames.front ().to_bytes ();
            if (!reply && row.at ("name") == "descriptorWithZeroTrailingBytes") {
                auto wire = protocol::service_wire_parts (frames);
                const auto record =
                  protocol::decode_record (wire, protocol::record_kind_t::service);
                assert (record.payload.empty ());
                protocol::retain_record_fields (wire, record, true);
                const auto join = read_request (wire);
                assert (join.payload && join.payload->payload_view ().empty ());
                continue;
            }
            // Keep the external backing alive through both native message handles.
            if (!reply && frames.size () == 2) {
                backing = frames[1].to_bytes ();
                original = zlink::advanced::external_message_t::from (
                  std::span (backing), [] (void *, void *) {}, nullptr);
                frames[1] = original.copy ();
            }
            if (reply) {
                const auto name = row.at ("name").get<std::string> ();
                using result_t = protocol::actor_join_result_t;
                using spot_t = protocol::actor_join_reply_spot_ref_t;
                const std::array expected_replies{
                  std::pair{"actorJoinAcceptedTypical",
                            protocol::actor_join_reply_tail_t{
                              {42, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                               protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                              result_t::accepted,
                              spot_t{"spot-1", 3},
                              5,
                              32768}},
                  std::pair{"actorJoinAcceptedAtRelocationChunkLimitBound",
                            protocol::actor_join_reply_tail_t{
                              {INT64_MAX, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                               protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                              result_t::accepted,
                              spot_t{"spot-max", INT64_MAX},
                              INT64_MAX,
                              67108864}},
                  std::pair{"actorJoinRejectedWithSpot",
                            protocol::actor_join_reply_tail_t{
                              {8, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                               protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                              result_t::rejected,
                              spot_t{"spot-2", 7}}},
                  std::pair{"actorJoinRejectedWithoutSpot",
                            protocol::actor_join_reply_tail_t{
                              {9, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                               protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                              result_t::rejected,
                              std::nullopt}}};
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
                          .to_bytes ()
                        == head);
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
                    const auto *native = join.payload->service_frame ();
                    assert (native);
                    const auto view = join.payload->payload_view ();
                    assert (view.data () == protocol::message_bytes (original).data ());
                    assert (view.data () == backing.data ());
                    assert (std::ranges::equal (
                      view, from_hex (json ? "7b226e616d65223a22416461227d" : "00ff10")));
                    assert (join.payload->service_frame () == native);
                }
                assert (protocol::encode_actor_join_service_record (
                          join.request, join.payload ? &*join.payload : nullptr,
                          join.payload ? std::optional{frames[1].size ()} : std::nullopt)
                          .to_bytes ()
                        == head);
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
