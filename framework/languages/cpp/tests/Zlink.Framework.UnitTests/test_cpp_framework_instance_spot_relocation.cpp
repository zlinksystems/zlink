/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/spot_authority_fixture.hpp"
#include "../support/frozen_record_fixture.hpp"
#include "../support/actor_authority_fixture.hpp"
#include "../support/m6c_task.hpp"
#include "../support/raw_relocation_replay_test_support.hpp"
#include "../support/manual_internal_scheduler.hpp"
#include "../support/scope_exit.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/provider_relocation_repository.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/spots/spot_runtime_internal.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/stateful/relocation_transfer.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace
{
using namespace std::chrono_literals;
constexpr auto relocation_wait_budget = 5s;

namespace fw = zlink::framework;
namespace mesh = fw::runtime::mesh;
namespace wire = fw::runtime::protocol;
namespace stateful = fw::runtime::stateful;
using replay_result = stateful::raw_relocation_replay_result_t;
using m6c_test::await_task;

struct test_context_t
{
    std::atomic_int failures{0};

    void require (bool condition, const char *message)
    {
        if (!condition) {
            ++failures;
            std::cerr << message << '\n';
        }
    }
};

// The Java Ready route fixture encoded independently with the v2 schema's field tags.
constexpr std::array<std::string_view, 2> saved_turn_hex{
  "c201080322bd01080110011ab6010a30122e0a06736f757263651107000000000000001a0c736f757263"
  "652d6f776e6572200b2a0b736f757263652d726f6f6d12080a060a016b120176327872760a400a3e0a06"
  "746172676574110d000000000000001a04726f6f6d22230811120c7461726765742d6f776e6572181320"
  "172a0d73746f72652d76657273696f6e2801110700000000000000180222270a0b726f6f6d2d7061636b"
  "657412186170706c69636174696f6e2f6f637465742d73747265616d030508",
  "d701080322d201080110011acb010a30122e0a06736f757263651107000000000000001a0c736f757263"
  "652d6f776e6572200b2a0b736f757263652d726f6f6d12080a060a016b1201761a0b0900000000000000"
  "801025200d2a042a020829327872760a400a3e0a06746172676574110d000000000000001a04726f6f6d"
  "22230811120c7461726765742d6f776e6572181320172a0d73746f72652d76657273696f6e2801110700"
  "000000000000180322270a0b726f6f6d2d7061636b657412186170706c69636174696f6e2f6f63746574"
  "2d73747265616d030508"};

constexpr std::array<std::string_view, 2> relay_head_hex{
  "fa0190020a1209010000000000000011020000000000000010011a2b0a0c736f757263652d6f776e6572"
  "100b1a01732107000000000000002a0d73746f72652d76657273696f6e20022a101a0e0a04526f6f6d12"
  "04726f6f6d181132b6010a30122e0a06736f757263651107000000000000001a0c736f757263652d6f77"
  "6e6572200b2a0b736f757263652d726f6f6d12080a060a016b120176327872760a400a3e0a0674617267"
  "6574110d000000000000001a04726f6f6d22230811120c7461726765742d6f776e6572181320172a0d73"
  "746f72652d76657273696f6e2801110700000000000000180222270a0b726f6f6d2d7061636b65741218"
  "6170706c69636174696f6e2f6f637465742d73747265616d",
  "fa01a5020a1209010000000000000011020000000000000010011a2b0a0c736f757263652d6f776e6572"
  "100b1a01732107000000000000002a0d73746f72652d76657273696f6e20022a101a0e0a04526f6f6d12"
  "04726f6f6d181132cb010a30122e0a06736f757263651107000000000000001a0c736f757263652d6f77"
  "6e6572200b2a0b736f757263652d726f6f6d12080a060a016b1201761a0b090000000000000080102520"
  "0d2a042a020829327872760a400a3e0a06746172676574110d000000000000001a04726f6f6d22230811"
  "120c7461726765742d6f776e6572181320172a0d73746f72652d76657273696f6e280111070000000000"
  "0000180322270a0b726f6f6d2d7061636b657412186170706c69636174696f6e2f6f637465742d737472"
  "65616d"};

constexpr std::array<std::uint8_t, 3> instance_payload{3, 5, 8};

std::vector<std::uint8_t> bytes_from_hex (std::string_view value)
{
    const auto bytes = fw::tests::from_hex (value);
    std::vector<std::uint8_t> result;
    result.reserve (bytes.size ());
    for (auto byte : bytes)
        result.push_back (std::to_integer<std::uint8_t> (byte));
    return result;
}

std::vector<std::uint8_t> instance_saved_turn (bool request)
{
    return bytes_from_hex (saved_turn_hex[request]);
}

void check_codec (test_context_t &test, bool request)
{
    const auto bytes = instance_saved_turn (request);
    const auto decoded = wire::decode_frozen_record (bytes);
    const wire::wire_operation_id_t operation =
      request ? wire::wire_operation_id_t{0x8000000000000000ULL, 37} : wire::wire_operation_id_t{};
    test.require (
      decoded.operation == operation
        && decoded.operation_kind
             == (request
                   ? ::zlink::framework::service::v1::MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST
                   : ::zlink::framework::service::v1::MESH_OPERATION_KIND_UNSPECIFIED)
        && decoded.reply_route_id == (request ? std::optional<std::uint64_t>{41} : std::nullopt),
      "kind 14 codec must retain the Java operation and reply route");
    test.require (
      decoded.target && decoded.target->kind == wire::relocation_object_kind_t::instance_spot
        && decoded.target->object_id == "room" && decoded.target->object_generation == 17
        && decoded.target->target_node_generation == 13
        && decoded.target->authority_owner_generation == 19
        && decoded.target->owner_lease_generation == 23,
      "kind 14 codec must project the exact Ready route");
    test.require (decoded.application && decoded.application->packet_name () == "room-packet"
                    && decoded.application->payload_bytes () == std::vector<std::uint8_t>{3, 5, 8},
                  "kind 14 codec must project the Java application envelope");
    test.require (::zlink::framework::tests::encode_saved_turn_fixture (decoded) == bytes,
                  "kind 14 canonical encode must preserve the protobuf fixture bytes");
    test.require (decoded.instance_route && decoded.instance_route->source_node_generation == 7
                    && decoded.instance_route->target.target_node_routing_id
                         == std::vector<std::uint8_t>{'t', 'a', 'r', 'g', 'e', 't'}
                    && decoded.instance_route->target.owner_id == "target-owner"
                    && decoded.instance_route->target.store_version == "store-version"
                    && decoded.instance_route->target.instance_intent
                    && decoded.instance_metadata
                         == std::vector<wire::frozen_metadata_entry_t>{{"k", "v"}},
                  "kind 14 codec must retain the route, source generation and metadata");
    if (decoded.instance_route && decoded.application) {
        wire::frozen_application_record_t typed;
        typed.kind = decoded.kind;
        typed.source_kind = decoded.source_kind;
        typed.source = decoded.source;
        typed.source_spot_id = decoded.source_spot_id;
        typed.metadata = decoded.instance_metadata;
        typed.operation = operation;
        typed.operation_kind =
          request ? ::zlink::framework::service::v1::MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST
                  : ::zlink::framework::service::v1::MESH_OPERATION_KIND_UNSPECIFIED;
        typed.reply_route_id = decoded.reply_route_id;
        typed.body = wire::frozen_instance_spot_application_body_t{*decoded.instance_route, request,
                                                                   *decoded.application};
        test.require (::zlink::framework::tests::encode_saved_turn_fixture (typed) == bytes,
                      "typed kind 14 writer must reproduce the Java saved-work frame");
        test.require (wire::summarize_frozen_application_record (typed) == decoded,
                      "typed kind 14 execution fields must match the Java fixture");

        const auto require_writer_rejected = [&] (auto invalid, const char *description) {
            try {
                (void) ::zlink::framework::tests::make_saved_application_fixture (
                  std::move (invalid));
                test.require (false, description);
            }
            catch (const wire::service_wire_error_t &) {
            }
        };
        auto wrong_id = typed;
        wrong_id.operation =
          request ? wire::wire_operation_id_t{} : wire::wire_operation_id_t{0, 1};
        require_writer_rejected (std::move (wrong_id),
                                 "typed kind 14 writer must reject the reversed operation ID");
        if (request) {
            auto wrong_kind = typed;
            wrong_kind.operation_kind =
              ::zlink::framework::service::v1::MESH_OPERATION_KIND_UNSPECIFIED;
            require_writer_rejected (
              std::move (wrong_kind),
              "typed kind 14 writer must reject request with none operation");
            auto no_route = typed;
            no_route.reply_route_id.reset ();
            require_writer_rejected (
              std::move (no_route), "typed kind 14 writer must reject request without reply route");
        }
        auto empty_store_version = typed;
        std::get<wire::frozen_instance_spot_application_body_t> (empty_store_version.body)
          .route.target.store_version.clear ();
        require_writer_rejected (std::move (empty_store_version),
                                 "typed ready Instance route must reject empty StoreVersion");
    }
    const auto require_rejected = [&] (const auto &invalid, const char *description) {
        try {
            (void) wire::decode_frozen_record (invalid);
            test.require (false, description);
        }
        catch (const wire::service_wire_error_t &) {
        }
    };
    const auto header = fw::tests::saved_turn_header (bytes);
    constexpr std::array<std::uint8_t, 3> payload{3, 5, 8};
    auto invalid = header;
    if (request)
        invalid.clear_operation_id ();
    else
        invalid.mutable_operation_id ()->set_low (1);
    require_rejected (fw::tests::frame_saved_turn (invalid, payload),
                      "kind 14 codec must reject the reversed operation ID");
    if (request) {
        invalid = header;
        invalid.clear_operation_kind ();
        require_rejected (fw::tests::frame_saved_turn (invalid, payload),
                          "kind 14 request must reject none operation with nonzero ID");
        invalid = header;
        invalid.clear_reply_route ();
        require_rejected (fw::tests::frame_saved_turn (invalid, payload),
                          "kind 14 request must reject missing reply route");
    }
    constexpr std::string_view store_version{"store-version"};
    test.require (header.body ().case_14 ().route ().case_1 ().authority ().store_version ()
                    == store_version,
                  "encoded kind 14 record must contain the StoreVersion field");
    invalid = header;
    invalid.mutable_body ()
      ->mutable_case_14 ()
      ->mutable_route ()
      ->mutable_case_1 ()
      ->mutable_authority ()
      ->clear_store_version ();
    require_rejected (fw::tests::frame_saved_turn (invalid, payload),
                      "kind 14 decoder must reject empty authority StoreVersion");
    invalid = header;
    invalid.mutable_body ()
      ->mutable_case_14 ()
      ->mutable_route ()
      ->mutable_case_1 ()
      ->clear_instance_intent ();
    require_rejected (fw::tests::frame_saved_turn (invalid, payload),
                      "kind 14 decoder must reject a missing Instance intent");
    invalid = header;
    invalid.mutable_body ()->clear_selected_case ();
    invalid.mutable_body ()
      ->GetReflection ()
      ->MutableUnknownFields (invalid.mutable_body ())
      ->AddLengthDelimited (16, "");
    require_rejected (fw::tests::frame_saved_turn (invalid, payload),
                      "kind 14 decoder must reject an unknown tag in place of the body");
    auto truncated = bytes;
    truncated.pop_back ();
    require_rejected (truncated, "kind 14 decoder must reject a truncated saved payload");
    std::uint32_t expected_checksum = 0;
    const auto envelope = wire::encode_relocation_envelope (
      {{1, 2},
       {wire::relocation_object_kind_t::instance_spot, "Room", "room", 17, 0},
       1,
       {{1, false, {}}},
       {{1, 1, wire::decode_saved_record (bytes)}},
       {},
       {},
       {}},
      &expected_checksum);
    auto invalid_intent = envelope;
    const auto intent_field = std::search (invalid_intent.begin (), invalid_intent.end (),
                                           store_version.begin (), store_version.end ());
    test.require (intent_field != invalid_intent.end (),
                  "relocation envelope must contain saved kind 14 work");
    if (intent_field != invalid_intent.end ()) {
        const auto intent_offset =
          static_cast<std::size_t> (intent_field - invalid_intent.begin ()) + store_version.size ();
        test.require (intent_offset + 1 < invalid_intent.size ()
                        && invalid_intent[intent_offset] == 0x28,
                      "Ready route must encode the instance_intent field after authority");
        invalid_intent.at (intent_offset + 1) = 0x80;
        try {
            wire::relocation_stream_reader_t reader (envelope.size (), expected_checksum);
            reader.push (invalid_intent);
            (void) reader.finish ();
            test.require (false,
                          "relocation decoder must reject a truncated Instance intent varint");
        }
        catch (const wire::service_wire_error_t &) {
        }
    }
}

void check_boundary_values (test_context_t &test)
{
    const auto relay_head = bytes_from_hex (relay_head_hex[0]);
    const auto relay =
      fw::tests::fixture_message_field (fw::tests::fixture_byte_view (relay_head),
                                        fw::service::v1::ServiceRecord::kRelocationDataFieldNumber);
    const auto frozen =
      fw::tests::fixture_message_field (relay, fw::service::v1::RelocationData::kRecordFieldNumber);
    stateful::relocation_boundary_checksum_t boundary_checksum;
    boundary_checksum.add (
      {reinterpret_cast<const std::uint8_t *> (frozen.data ()), frozen.size ()});
    const auto expected = fw::tests::reference_boundary_crc32c (
      fw::tests::saved_turn_record_bytes (instance_saved_turn (false)));
    test.require (boundary_checksum.value () == expected,
                  "cutover checksum must cover only the frozen record bytes");
    test.require (stateful::first_target_attempt_generation == 1,
                  "the first target attempt must use generation one");
}

void test_instance_spot_relocation (test_context_t &test)
{
    check_codec (test, false);
    check_codec (test, true);

    check_boundary_values (test);

    const std::vector<std::uint8_t> sender{'s'};
    mesh::raw_mesh_node_owner_t transport (mesh::raw_mesh_node_options_t{
      .descriptor =
        {"mesh", {'t'}, 1, 1, "tcp://127.0.0.1:0", {}, mesh::service_node_state_t::preparing},
      .runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ()});
    stateful::raw_relocation_replay_coordinator_t coordinator (transport, 1ms);
    stateful::stateful_object_runtime_t objects;
    auto dispatch = stateful::raw_stateful_dispatch_t (
      objects, transport,
      [] (stateful::accepted_record_authority_query_t)
        -> fw::task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return std::nullopt;
      });
    const stateful::object_ref_t source{
      stateful::object_kind_t::instance_spot, "room", 17, 19, "mesh", "source"};
    auto target = source;
    target.node_id = "target";
    const stateful::relocation_restore_identity_t identity{"instance-spot-relocation"};
    const stateful::frozen_object_state_t transfer{source, "Room", {}, {}, {}};
    test.require (await_task (objects.restore_relocation (transfer, target, identity, {}))
                    == stateful::stateful_error_t::none,
                  "kernel must stage the exact Instance Spot");
    const wire::relocation_object_t object{wire::relocation_object_kind_t::instance_spot, "Room",
                                           "room", 17, 0};
    const wire::relocation_id_t relocation{1, 2};
    const wire::relocation_coordinator_fence_t fence{"source-owner", 11, sender, 7,
                                                     "store-version"};
    std::vector<wire::stored_frozen_record_t> staged;
    auto participant = object;
    participant.expected_authority_owner_generation = target.authority_owner_generation;
    test.require (coordinator.register_target ({relocation,
                                                1,
                                                fence,
                                                sender,
                                                7,
                                                participant,
                                                [&] (const wire::relocation_data_t &data) {
                                                    staged.push_back (data.record);
                                                    return true;
                                                },
                                                {}}),
                  "Command 31 must register the Instance Spot participant");
    const auto receive = [&] (const wire::relocation_data_t &data, std::uint64_t generation = 7) {
        auto frames = fw::tests::relocation_frame_bytes (data);
        fw::service::v1::ServiceRecord header;
        if (!wire::parse_service_record_head (frames.front (), header))
            throw std::runtime_error ("cannot parse Instance Spot relay");
        wire::validate_service_record (header, frames.size (), frames.at (1).size ());
        auto mailbox = mesh::service_mailbox_record_t::from_parts (
          "target", mesh::service_mailbox_domain_t::infrastructure,
          fw::detail::backend::materialize_binding_parts (std::move (frames)), sender, std::nullopt,
          generation);
        auto control = wire::relocation_service_record (
          header, wire::message_bytes (mailbox.parts ().front ()), &mailbox.parts ().at (1));
        const auto &data_record = std::get<wire::relocation_data_t> (control);
        test.require (data_record.object.expected_authority_owner_generation == 0,
                      "wire Instance identity leaves authority generation to the Store");
        test.require (wire::message_bytes (data_record.record.payload).data ()
                        == wire::message_bytes (mailbox.parts ().at (1)).data (),
                      "Command 31 must retain the received payload frame");
        mailbox.classify ({wire::service_command_t::kRelocationData, 0});
        mailbox.relocation_control =
          std::make_unique<wire::relocation_control_t> (std::move (control));
        return await_task (coordinator.process (mailbox));
    };
    const auto send = wire::decode_saved_record (instance_saved_turn (false));
    const auto request = wire::decode_saved_record (instance_saved_turn (true));
    auto data =
      wire::relocation_data_t{relocation, 1, fence, wire::pb::RELOCATION_ROLE_SOURCE, object, send};
    const auto send_frames = fw::tests::relocation_frame_bytes (data);
    const std::vector<std::uint8_t> expected_payload (instance_payload.begin (),
                                                      instance_payload.end ());
    test.require (send_frames == std::vector{bytes_from_hex (relay_head_hex[0]), expected_payload},
                  "Command 31 send must match the v2 fixture and separate raw payload");
    test.require (receive (data) == replay_result::applied,
                  "Command 31 must accept the zero-ID Instance Spot send");
    data.record = request;
    const auto request_frames = fw::tests::relocation_frame_bytes (data);
    test.require (request_frames
                    == std::vector{bytes_from_hex (relay_head_hex[1]), expected_payload},
                  "Command 31 request must match the v2 fixture and separate raw payload");
    test.require (receive (data) == replay_result::applied,
                  "Command 31 must accept the nonzero Instance Spot request");
    test.require (receive (data, 8) == replay_result::stale_fence,
                  "Command 31 must reject a different sender incarnation");
    fw::tests::frozen_pb::ServiceRecord target_sender;
    const auto request_head = bytes_from_hex (relay_head_hex[1]);
    test.require (
      target_sender.ParseFromArray (request_head.data (), static_cast<int> (request_head.size ())),
      "Command 31 sender-role fixture must parse");
    target_sender.mutable_relocation_data ()->set_sender_role (
      fw::tests::frozen_pb::RELOCATION_ROLE_TARGET);
    bool rejected_target_sender = false;
    try {
        wire::validate_service_record (target_sender, 2, expected_payload.size ());
    }
    catch (const wire::service_wire_validation_error_t &error) {
        rejected_target_sender = error.rule == "relocation-source-sender";
    }
    test.require (rejected_target_sender, "Command 31 must reject the target sender role");
    ++data.target_attempt_generation;
    test.require (receive (data) == replay_result::not_registered,
                  "Command 31 must reject a different target attempt");
    --data.target_attempt_generation;
    auto other_generation = fw::tests::saved_turn_header (instance_saved_turn (true));
    other_generation.mutable_body ()
      ->mutable_case_14 ()
      ->mutable_route ()
      ->mutable_case_1 ()
      ->mutable_authority ()
      ->set_object_generation (18);
    data.record =
      wire::decode_saved_record (fw::tests::frame_saved_turn (other_generation, instance_payload));
    const auto projected = wire::project_saved_record_header (data.record.record);
    test.require (projected.target && projected.target->object_generation == 18,
                  "the mismatched record must target a different Spot generation");
    test.require (receive (data) == replay_result::stale_fence,
                  "Command 31 must reject a different Spot incarnation");
    test.require (staged.size () == 2
                    && ::zlink::framework::tests::encode_saved_turn_fixture (staged[0])
                         == instance_saved_turn (false)
                    && ::zlink::framework::tests::encode_saved_turn_fixture (staged[1])
                         == instance_saved_turn (true),
                  "only the ordered pair of matching records may enter the boundary batch");

    auto fixture = wire::project_saved_record (send);
    wire::frozen_application_record_t follow;
    follow.kind = wire::frozen_record_kind_t::instance_spot_activation;
    follow.source_kind = fixture.source_kind;
    follow.source = fixture.source;
    follow.source_spot_id = fixture.source_spot_id;
    follow.body = wire::frozen_instance_spot_application_body_t{*fixture.instance_route, false,
                                                                *fixture.application};
    auto invalid_follow = follow;
    invalid_follow.source.owner_id.clear ();
    test.require (await_task (dispatch.stage_relocated (
                    target, {.application_record = std::move (invalid_follow)}, {}, &identity))
                    == stateful::stateful_error_t::invalid,
                  "live Instance Spot Follow with an invalid source must stay out of staging");

    unsigned replies = 0;
    const wire::application_payload_t reply{"room-reply", "application/octet-stream", {9}};
    for (const auto &record : {send, request}) {
        test.require (await_task (dispatch.stage_relocated (
                        target, {.frozen_record = record},
                        [&] (const auto &response) {
                            if (response) {
                                ++replies;
                                test.require (response == reply,
                                              "target must preserve the application reply");
                            }
                            return true;
                        }))
                        == stateful::stateful_error_t::none,
                      "Instance Spot replay must stage each accepted application payload");
    }
    test.require (await_task (dispatch.stage_relocated (
                    target, {.application_record = std::move (follow)}, {}, &identity))
                    == stateful::stateful_error_t::none,
                  "a valid live Instance Spot Follow must enter staging");
    test.require (objects.try_claim (target, stateful::turn_domain_t::application).first
                    == stateful::stateful_error_t::moving,
                  "Instance Spot replay must wait for publication");
    test.require (objects.commit_relocation_restore (target, identity)
                    == stateful::stateful_error_t::none,
                  "Instance Spot publication must open the replay queue");
    for (const auto &record : {send, request}) {
        const auto projection = wire::project_saved_record (record);
        const auto claimed = await_task (dispatch.try_claim_async (target));
        test.require (claimed.delivery
                        && claimed.delivery->frozen.operation == projection.operation,
                      "Instance Spot replay must claim the accepted records in order");
        if (claimed.delivery)
            test.require (
              await_task (dispatch.complete_async (
                *claimed.delivery, projection.reply_route_id ? std::optional{reply} : std::nullopt))
                == stateful::stateful_error_t::none,
              "Instance Spot replay must settle each claim");
    }
    const auto live = await_task (dispatch.try_claim_async (target));
    test.require (live.delivery && !live.delivery->frozen.reply_route_id,
                  "publication must expose the live Instance Spot Follow");
    if (live.delivery)
        test.require (await_task (dispatch.complete_async (*live.delivery, std::nullopt))
                        == stateful::stateful_error_t::none,
                      "the live Instance Spot Follow must settle once");
    test.require (replies == 1 && !await_task (dispatch.try_claim_async (target)).delivery,
                  "Instance Spot replay must execute one turn per acceptance and reply once");
}

void test_handoff_native_reply (test_context_t &test)
{
    auto saved_header = fw::tests::saved_turn_header (instance_saved_turn (true));
    saved_header.mutable_source ()->mutable_case_2 ()->set_source_node_rid ("client");
    const auto canonical = fw::tests::frame_saved_turn (saved_header, instance_payload);
    stateful::turn_record_t turn;
    turn.frozen_record = wire::decode_saved_record (canonical);
    auto record = std::make_shared<fw::runtime::serial_application_record_t> ();
    // Supply the Actor STREAM header expected by the handoff terminal consumer.
    const auto actor_parts =
      fw::detail::encode_actor_packet ({.kind = fw::runtime::messaging::message_kind_t::request,
                                        .message_name = "room-packet",
                                        .content_type = "application/json",
                                        .correlation_id = "handoff"},
                                       zlink::message_t::from ("{}"));
    record->set_frozen_invocation (std::move (turn), actor_parts[0].copy (),
                                   {actor_parts[1].copy (), {}});
    unsigned terminals = 0;
    std::optional<wire::application_payload_t> reply;
    record->native_reply = [&] (std::optional<wire::application_payload_t> application) {
        ++terminals;
        reply = std::move (application);
        return true;
    };
    fw::detail::handoff_packet_t packet;
    packet.is_request = true;
    packet.application_record = record;
    fw::detail::fail_handoff_backlog (
      std::make_shared<fw::detail::spot_node_builder_state_t> ("mesh"), {std::move (packet)});
    test.require (
      terminals == 1 && reply.has_value (),
      "kind 14 handoff request must deliver an application reply to its native terminal");
    if (reply) {
        const auto decoded = fw::detail::decode_actor_reply (
          fw::runtime::messaging::message_parts_t (wire::decode_application_parts (*reply)));
        test.require (!decoded && decoded.error_kind () == fw::framework_error_kind_t::unavailable,
                      "native handoff reply must contain the backlog failure");
    }
    const auto &restored = record->payload ();
    test.require (
      restored && restored->frozen_record
        && ::zlink::framework::tests::encode_saved_turn_fixture (*restored->frozen_record)
             == canonical,
      "preparing a dispatch invocation must preserve the accepted wire record");
}

void test_host_replay (test_context_t &test, bool use_spot_ingress, bool replace_attempt = false)
{
    using namespace std::chrono_literals;
    namespace host = fw::runtime::host;
    namespace runtime = fw::runtime;
    auto worker = std::make_shared<fw::test::manual_internal_scheduler_t> ();
    auto gate = std::make_shared<runtime::serial_execution_queue_t> (
      *worker, runtime::serial_execution_queue_options_t{},
      runtime::serial_execution_queue_t::error_handler_t{},
      runtime::serial_lane_policy_t::spot_wide ());
    std::vector<host::record_kind_t> handlers;
    const auto options = [] (std::string_view rid, std::uint64_t generation) {
        return mesh::raw_mesh_node_options_t{
          .descriptor = {"mesh",
                         {rid.begin (), rid.end ()},
                         generation,
                         1,
                         "tcp://127.0.0.1:0",
                         {},
                         mesh::service_node_state_t::preparing},
          .application_jobs = std::make_shared<runtime::application_job_queue_t> (
            runtime::application_job_queue_configuration_t{}),
          .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()};
    };
    constexpr auto spot_kind = fw::placement_object_kind_t::instance_spot;
    runtime::in_memory_location_store_t store;
    runtime::provider_location_repository_t locations (store);
    runtime::live_location_reader_t reader (locations);
    runtime::in_memory_relocation_store_t blob_store;
    runtime::provider_relocation_repository_t blobs (blob_store);
    locations.ensure_store_format ({}).result ().value ();
    const auto claim = [&] (std::string owner) {
        return std::get<fw::owner_lease_claimed_t> (
                 await_task (locations.claim_owner_lease (std::move (owner), 30s)))
          .token;
    };
    mesh::raw_mesh_node_owner_t source (options ("source", 7));
    mesh::raw_mesh_node_owner_t requester (options ("client", 7));
    auto target =
      std::make_shared<host::public_host_runtime_t> (host::host_options_t{options ("target", 13)});
    auto authority = std::make_shared<stateful::public_authority_store_adapter_t> (locations);
    target->configure_relocation (
      authority, std::make_shared<stateful::public_relocation_store_adapter_t> (blobs));
    const auto source_lease = claim ("source-owner");
    const auto target_lease = claim ("target-owner");
    const auto requester_lease =
      std::make_shared<const fw::location_owner_token_t> (claim ("client-owner"));
    requester.configure_request_sources (&reader, [requester_lease] { return requester_lease; });
    target->configure_stateful_dispatch (
      [] (stateful::accepted_record_authority_query_t)
        -> fw::task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return std::nullopt;
      });
    target->configure_session_route_owner ([target_lease] { return std::optional{target_lease}; });
    const auto application = [&] (const host::ready_record_t &owner,
                                  const host::receive_record_t &record, auto parts, auto) {
        runtime::serial_work_options_t submission;
        submission.application_record = record.application_record;
        const bool accepted = gate->try_post (
          "relocated-room",
          [&, owner, record, message = std::make_shared<decltype (parts)> (std::move (parts))] {
              handlers.push_back (record.kind);
              test.require (owner.spot_id == "room" && message->size () == 2,
                            "host must dispatch the saved application to the staged Instance Spot");
              if (message->size () != 2)
                  return;
              const auto header =
                runtime::messaging::envelope_codec_t{}.decode_header (message->front (), false);
              test.require (header && header.value ().message_name == "room-packet"
                              && header.value ().metadata.contains ("k")
                              && header.value ().metadata.at ("k") == "v"
                              && message->back ().to_string () == std::string ("\x03\x05\x08", 3),
                            "the Spot gate must receive the application packet and metadata");
              if (record.kind == host::record_kind_t::spot_request) {
                  auto reply = runtime::messaging::envelope_codec_t{}.encode_raw_body_parts (
                    {.kind = runtime::messaging::message_kind_t::response,
                     .message_name = "room-reply",
                     .content_type = "application/octet-stream"},
                    zlink::message_t::from ("one reply"));
                  test.require (target->reply (record.reply_token, std::move (reply).take_items ()),
                                "host replay must install the original request terminal");
              } else if (record.complete_stateful_dispatch) {
                  record.complete_stateful_dispatch ();
              }
          },
          std::move (submission));
        if (!accepted)
            throw std::runtime_error ("test Spot gate rejected saved application");
    };
    unsigned ingress_handlers = 0;
    mesh::service_mailbox_t::application_dispatch_t dispatch = application;
    if (use_spot_ingress) {
        auto serializers = std::make_shared<fw::serializer_registry_t> ();
        fw::service_collection_t services;
        services.add_singleton<fw::detail::actor_gateway_runtime_t> ();
        auto provider = services.build_provider ();
        auto spot_node = std::make_shared<fw::detail::spot_node_builder_state_t> ("mesh");
        fw::detail::spot_node_runtime_t spot_runtime (spot_node);
        spot_runtime.set_route_client (fw::route_client_t{});
        auto spot = std::make_shared<fw::detail::spot_context_state_t> ();
        spot->lane_owner = spot_node;
        spot->spot_id = "room";
        spot->spot_name = "room";
        spot->spot_instance = std::make_shared<int> (0);
        spot->execution_mode = fw::user_spot_execution_mode_t::spot_wide;
        spot->lifecycle_domain = fw::detail::spot_lifecycle_domain_t::instance ();
        spot->serial_executor = worker;
        spot->serial_queue = gate;
        spot_node->spot_contexts_by_id.emplace (spot->spot_id,
                                                fw::detail::spot_context_access_t::create (spot));
        spot->handlers.push_back ({.kind = fw::spot_handler_kind_t::packet,
                                   .packet_name = "room-packet",
                                   .handler_type = typeid (int),
                                   .payload_type = typeid (zlink::message_t),
                                   .actor_type = typeid (void),
                                   .reply_type = typeid (zlink::message_t)});
        spot->handler_invokers.push_back (
          [&] (void *, void *, fw::service_provider_t &, fw::serializer_registry_t &,
               const zlink::message_t &body,
               const fw::spot_inbound_message_t &metadata) -> fw::task_t<zlink::message_t> {
              ++ingress_handlers;
              test.require (
                metadata.find ("k") == std::optional<std::string_view>{"v"}
                  && body.to_string () == std::string ("\x03\x05\x08", 3),
                "Instance Spot ingress handler must receive the frozen body and metadata");
              co_return zlink::message_t::from ("one reply");
          });
        dispatch = [&, spot_runtime = std::move (spot_runtime), provider = std::move (provider),
                    serializers = std::move (serializers)] (
                     const host::ready_record_t &owner, const host::receive_record_t &record,
                     std::vector<zlink::message_t> parts, auto) mutable {
            test.require (owner.spot_id == "room" && parts.size () == 2,
                          "host must dispatch the saved application to the staged Instance Spot");
            if (parts.size () != 2)
                return;
            const auto *identity =
              record.application_record ? record.application_record->identity () : nullptr;
            test.require (
              record.kind == host::record_kind_t::spot_request && identity
                && identity->frozen_record && identity->frozen_record->record.body ().has_case_14 ()
                && record.application_record->native_reply,
              "Spot ingress must receive the accepted kind 14 request and its terminal");
            auto header = runtime::decode_mesh_record_header (record, parts, false);
            test.require (header && header.value (),
                          "relocated Spot must have a valid ingress header");
            if (!header || !header.value ())
                return;
            test.require (
              spot_runtime.dispatch_mesh_record (
                owner, record, parts, header.value (), provider, *serializers, {}, nullptr,
                runtime::handler_entry_t ([&, kind = record.kind] { handlers.push_back (kind); })),
              "the Instance Spot must accept the relocated application at ingress");
        };
    }
    target->configure_relocation_gate (
      [gate] (const stateful::object_ref_t &owner)
        -> fw::task_t<std::shared_ptr<runtime::serial_execution_queue_t>> {
          co_return owner.kind == stateful::object_kind_t::instance_spot &&owner.key == "room"
            ? gate
            : nullptr;
      },
      {}, dispatch);
    source.start ();
    requester.start ();
    target->start ();
    const auto from = source.topology ().local_descriptor ();
    const auto to = target->transport ().topology ().local_descriptor ();
    const auto publish_host = [&] (const auto &peer, const fw::location_owner_token_t &lease) {
        fw::mesh_node_descriptor_t descriptor;
        descriptor.mesh_name = peer.mesh_name;
        descriptor.rid = zlink::routing_id_t::from (peer.node_routing_id);
        descriptor.lifecycle_generation = peer.lifecycle_generation;
        descriptor.descriptor_revision = 1;
        descriptor.endpoint = peer.advertised_endpoint;
        descriptor.application_version = 1;
        descriptor.object_role = fw::object_role_t::server;
        descriptor.object_capabilities = {
          {spot_kind, "Room", fw::maintenance_policy_kind_t::recreate, false, 1}};
        descriptor.capacity.spots.limit = 1;
        descriptor.capacity.spot_types = {{spot_kind, "Room", {0, 0, 1}}};
        descriptor.state = fw::framework_runtime_state_t::serving;
        descriptor.security_identity = peer.security_identity;
        descriptor.owner_id = lease.owner_id;
        descriptor.lease_generation = lease.lease_generation;
        test.require (await_task (locations.update_mesh_node (
                                    descriptor, fw::location_write_intent_t::new_claim))
                          .status
                        == fw::location_write_status_t::stored,
                      "replay peers must publish their current owner lease");
    };
    publish_host (from, source_lease);
    publish_host (to, target_lease);
    (void) await_task (reader.poll_mesh_sources (to.mesh_name));
    (void) source.connect_peer (to.advertised_endpoint, to);
    (void) requester.connect_peer (to.advertised_endpoint, to);

    stateful::raw_relocation_replay_coordinator_t original_requester (requester);
    std::optional<fw::task_t<replay_result>> requester_turn;
    std::atomic_uint replies{0};
    const auto pump = [&] {
        (void) await_task (source.pump_one (std::chrono::steady_clock::now ()));
        const auto requester_result =
          await_task (requester.pump_one (std::chrono::steady_clock::now ()));
        auto target_turn = target->dispatch_hosted_ready (dispatch);
        worker->run_until (target_turn);
        (void) await_task (std::move (target_turn));
        worker->run_all ();
        if (!requester_turn
            && (requester_result == mesh::raw_mesh_pump_result_t::infrastructure
                || requester.mailbox ().pending_messages (
                  mesh::service_mailbox_domain_t::infrastructure))) {
            requester_turn.emplace (
              fw::tests::process_one_relocation_replay (requester, original_requester));
        }
        // A pending ACK send can complete on the requester's next transport poll.
        if (requester_turn && requester_turn->await_ready ()) {
            test.require (std::move (*requester_turn).result ().has_value (),
                          "requester must accept the replay ACK");
            requester_turn.reset ();
        }
    };
    const auto until = [&] (const auto &done) {
        return m6c_test::wait_until_bounded (
          [&] {
              if (done ())
                  return true;
              pump ();
              return done ();
          },
          relocation_wait_budget);
    };
    const fw::test::scope_exit_t close_target ([&] {
        auto shutdown = target->seal_relocation_targets ();
        const bool settled = until ([&] { return shutdown.await_ready (); });
        test.require (settled && shutdown.result (),
                      "target shutdown must settle the relocation within the test wait budget");
        target->close ();
    });
    const auto connected = until ([&] {
        return source.peer_route (to.node_routing_id).second
               && requester.peer_route (to.node_routing_id).second
               && target->transport ().peer_route (from.node_routing_id).second
               && target->transport ()
                    .peer_route (requester.topology ().local_descriptor ().node_routing_id)
                    .second;
    });
    test.require (connected, "host replay peers must be ready");
    if (!connected)
        return;

    const auto source_rid = zlink::routing_id_t::from (from.node_routing_id).to_string ();
    fw::object_reserve_request_t creation;
    creation.key = {spot_kind, "room"};
    creation.intent.stable_type = "Room";
    creation.target = {from.mesh_name, fw::node_rid_t::from_string (source_rid),
                       from.lifecycle_generation, source_lease};
    creation.creating_payload = zlink::framework::test::spot_authority_fixture (creation, true);
    creation.capacity_bundle = {0, 1, fw::spot_type_capacity_delta_t{spot_kind, "Room", 1}};
    const auto reserved =
      std::get<fw::object_reserved_t> (await_task (locations.reserve (creation)));
    const auto ready_payload = runtime::encode_instance_spot_authority_payload (
      {.state = runtime::instance_spot_authority_state_t::ready,
       .stable_type = "Room",
       .spot_id = "room",
       .owner_id = source_lease.owner_id,
       .owner_lease_generation = static_cast<std::uint64_t> (source_lease.lease_generation),
       .mesh_name = from.mesh_name,
       .node_rid = creation.target.node_rid,
       .node_generation = from.lifecycle_generation});
    const auto original = std::get<fw::object_committed_t> (
      await_task (locations.commit ({creation.key, reserved.fence, ready_payload})));
    const stateful::object_ref_t source_spot{
      stateful::object_kind_t::instance_spot,    "room",         original.ready.object_generation,
      original.ready.authority_owner_generation, from.mesh_name, source_rid};
    const wire::relocation_id_t relocation{1, 2};
    const wire::relocation_object_t object{wire::relocation_object_kind_t::instance_spot, "Room",
                                           "room", source_spot.object_generation, 0};
    const wire::relocation_coordinator_fence_t coordinator{
      source_lease.owner_id, static_cast<std::uint64_t> (source_lease.lease_generation),
      from.node_routing_id, from.lifecycle_generation, original.ready.store_version};
    const auto client = requester.topology ().local_descriptor ();
    const wire::request_source_fence_t request_source{
      requester_lease->owner_id, static_cast<std::uint64_t> (requester_lease->lease_generation),
      client.node_routing_id, client.lifecycle_generation};
    const wire::request_source_fence_t send_source{coordinator.owner_id,
                                                   coordinator.lease_generation,
                                                   from.node_routing_id, from.lifecycle_generation};
    const auto frozen_record = [&] (bool is_request, const wire::request_source_fence_t &sender) {
        const auto golden = wire::decode_frozen_record (instance_saved_turn (is_request));
        auto route = golden.instance_route.value ();
        route.target.object_generation = source_spot.object_generation;
        route.target.authority_owner_generation = source_spot.authority_owner_generation;
        route.target.owner_lease_generation =
          static_cast<std::uint64_t> (target_lease.lease_generation);
        route.target.store_version = original.ready.store_version;
        return ::zlink::framework::tests::make_saved_application_fixture (
          {.kind = golden.kind,
           .source_kind = golden.source_kind,
           .source = sender,
           .source_spot_id = golden.source_spot_id,
           .metadata = golden.instance_metadata,
           .operation = golden.operation,
           .operation_kind = golden.operation_kind,
           .reply_route_id = golden.reply_route_id,
           .body = wire::frozen_instance_spot_application_body_t{std::move (route), is_request,
                                                                 golden.application.value ()}});
    };
    const auto send = frozen_record (false, send_source);
    const auto request = frozen_record (true, request_source);
    wire::relocation_envelope_t envelope{relocation, object, 1, {{1, false, {}}}, {}, {}, {}, {}};
    if (!use_spot_ingress)
        envelope.saved_work.push_back ({1, 1, wire::freeze_saved_record (send)});
    std::uint32_t checksum = 0;
    const auto payload = wire::encode_relocation_envelope (envelope, &checksum);
    if (!use_spot_ingress) {
        fw::tests::frozen_pb::RelocationRecordHeader header;
        auto &root = *header.mutable_root ();
        root.mutable_relocation ()->set_high (relocation.high);
        root.mutable_relocation ()->set_low (relocation.low);
        auto &identity = *root.mutable_object ()->mutable_case_3 ();
        identity.set_instance_type (object.stable_type);
        identity.set_spot_id (object.object_id);
        identity.set_object_generation (object.object_generation);
        root.set_application_version (1);
        auto expected = fw::tests::frame_relocation_record (header);

        header.Clear ();
        header.mutable_application_state ()->set_participant_id (1);
        const auto participant = fw::tests::frame_relocation_record (header);
        expected.insert (expected.end (), participant.begin (), participant.end ());
        auto turn = fw::tests::saved_turn_header (instance_saved_turn (false));
        auto &sender = *turn.mutable_source ()->mutable_case_2 ();
        sender.set_source_node_rid (send_source.node_routing_id.data (),
                                    send_source.node_routing_id.size ());
        sender.set_source_node_generation (send_source.node_generation);
        sender.set_source_owner_id (send_source.owner_id);
        sender.set_source_owner_lease_generation (send_source.lease_generation);
        auto &authority = *turn.mutable_body ()
                             ->mutable_case_14 ()
                             ->mutable_route ()
                             ->mutable_case_1 ()
                             ->mutable_authority ();
        authority.set_object_generation (source_spot.object_generation);
        authority.set_authority_owner_generation (source_spot.authority_owner_generation);
        authority.set_lease_generation (target_lease.lease_generation);
        authority.set_store_version (original.ready.store_version);
        const auto saved = fw::tests::frame_saved_turn (turn, instance_payload);
        expected.insert (expected.end (), saved.begin (), saved.end ());
        test.require (payload == expected,
                      "saved-work stream must match independently framed bytes");
    }
    const auto manifest = stateful::plan_relocation_payload (payload.size (), 1024, checksum);
    const wire::relocation_prepare_t prepare{
      relocation,
      stateful::first_target_attempt_generation,
      coordinator,
      {to.node_routing_id, to.lifecycle_generation, target_lease.owner_id,
       static_cast<std::uint64_t> (target_lease.lease_generation)},
      wire::pb::RELOCATION_ROLE_SOURCE,
      object,
      from.node_routing_id,
      from.lifecycle_generation,
      manifest.total_length,
      manifest.chunk_count,
      manifest.checksum_crc32c,
      1,
      static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ())};
    const auto preparing = await_task (authority->begin_source_capture (
      {source_spot}, stateful::relocation_authority_fence_t::from_prepare (source_spot, prepare),
      1));
    test.require (preparing && await_task (authority->capture_source (source_spot, *preparing)),
                  "the Location Store must record source capture before Restore");
    auto ready =
      source.request_relocation_prepare (to.node_routing_id, prepare, relocation_wait_budget);
    for (std::uint32_t index = 0; index < manifest.chunk_count; ++index)
        (void) await_task (source.send_relocation_control (
          to.node_routing_id, stateful::make_relocation_state_chunk (
                                relocation, stateful::first_target_attempt_generation, coordinator,
                                object, payload, index, 1024)));
    const auto relay_ready = until ([&] { return ready.await_ready (); }) && ready.result ()
                             && ready.result ().value ().ready;
    test.require (relay_ready, "host must stage saved kind 14 work before becoming relay-ready");
    if (!relay_ready)
        return;

    if (replace_attempt) {
        auto next = prepare;
        ++next.target_attempt_generation;
        auto next_ready =
          source.request_relocation_prepare (to.node_routing_id, next, relocation_wait_budget);
        for (std::uint32_t index = 0; index != manifest.chunk_count; ++index)
            (void) await_task (source.send_relocation_control (
              to.node_routing_id,
              stateful::make_relocation_state_chunk (relocation, next.target_attempt_generation,
                                                     coordinator, object, payload, index, 1024)));
        const auto accepted = until ([&] { return next_ready.await_ready (); })
                              && next_ready.result () && next_ready.result ().value ().ready;
        test.require (accepted, "same target must restore the second attempt and send Ready");
        if (!accepted)
            return;
        const auto snapshot = std::get<fw::authority_snapshot_t> (
          await_task (locations.read_authority (runtime::spot_authority_key ("room"))));
        test.require (
          snapshot.aggregate && snapshot.aggregate->relocation
            && snapshot.aggregate->relocation->phase == "prepared"
            && runtime::authority_aggregate_codec::number (
                 snapshot.aggregate->encoded.at ("relocation").at ("target"), "attemptGeneration")
                 == next.target_attempt_generation,
          "Ready must follow the representative authority CAS");
        return;
    }

    requester.set_operation_owner_resolver ([&] (auto operation, auto route) {
        test.require (operation == runtime::foundation::call_id_t{0x8000000000000000ULL, 37}
                        && route == 41,
                      "host must deliver the reply with the original operation and route");
        return requester.local_operation_owner (operation, route);
    });
    const runtime::foundation::call_id_t slot{client.lifecycle_generation,
                                              request.reply_route_id.value ()};
    test.require (
      requester.operation_registry ()->register_operation (
        slot, std::chrono::steady_clock::now () + relocation_wait_budget,
        runtime::foundation::completion_sink_t::with_reply (
          [&] (runtime::foundation::operation_terminal_t terminal,
               runtime::foundation::completion_payload_t reply) {
              ++replies;
              test.require (terminal == runtime::foundation::operation_terminal_t::completed
                              && reply.frame () && reply.application (),
                            "host must deliver a successful terminal with an application reply");
              if (reply.application ()) {
                  const auto response = wire::decode_application_parts (*reply.application ());
                  test.require (response.size () == 2
                                  && response.back ().to_string () == "one reply",
                                "host must deliver the original request's application reply");
              }
          }),
        {}, {},
        runtime::foundation::operation_registry_t::request_identity_t{
          {request.operation.high, request.operation.low}, requester_lease}),
      "requester must register its original reply route");
    const fw::test::scope_exit_t release_request (
      [&] { (void) requester.unregister_local_operation (slot); });
    wire::relocation_data_t data{relocation,  stateful::first_target_attempt_generation,
                                 coordinator, wire::pb::RELOCATION_ROLE_SOURCE,
                                 object,      wire::freeze_saved_record (request)};
    stateful::relocation_boundary_checksum_t cutover_checksum;
    wire::prepare_relocation_data (data);
    cutover_checksum.add (data.frozen_wire_bytes);
    const wire::relocation_cutover_t cutover{relocation,
                                             stateful::first_target_attempt_generation,
                                             coordinator,
                                             wire::pb::RELOCATION_ROLE_SOURCE,
                                             object,
                                             1,
                                             cutover_checksum.value ()};
    wire::relocation_data_t duplicate_send{relocation,  stateful::first_target_attempt_generation,
                                           coordinator, wire::pb::RELOCATION_ROLE_SOURCE,
                                           object,      wire::freeze_saved_record (send)};
    stateful::relocation_boundary_checksum_t duplicate_checksum;
    wire::prepare_relocation_data (duplicate_send);
    duplicate_checksum.add (duplicate_send.frozen_wire_bytes);
    duplicate_checksum.add (data.frozen_wire_bytes);
    const wire::relocation_cutover_t duplicate_cutover{relocation,
                                                       stateful::first_target_attempt_generation,
                                                       coordinator,
                                                       wire::pb::RELOCATION_ROLE_SOURCE,
                                                       object,
                                                       2,
                                                       duplicate_checksum.value ()};
    const auto send_request = [&] {
        test.require (await_task (source.send_relocation_control (to.node_routing_id, data)),
                      "host replay must submit the request in Command 31");
    };
    if (use_spot_ingress) {
        send_request ();
        test.require (await_task (source.send_relocation_control (to.node_routing_id, cutover)),
                      "host must submit cutover for the Instance Spot ingress request");
        const auto done = until ([&] {
            return replies == 1 && !requester_turn && target->pending_operation_count () == 0
                   && target->relocation_wire ().pending_terminal_relays () == 0;
        });
        test.require (done,
                      "registered Spot handler must finish the kind 14 request and reply once");
        test.require (ingress_handlers == 1
                        && handlers == std::vector{host::record_kind_t::spot_request},
                      "kind 14 request must execute the registered Spot handler once");
        auto ingress_barrier =
          source.request_relocation_prepare (to.node_routing_id, prepare, relocation_wait_budget);
        const auto ingress_barrier_ready = until ([&] { return ingress_barrier.await_ready (); })
                                           && ingress_barrier.result ()
                                           && ingress_barrier.result ().value ().ready;
        test.require (ingress_barrier_ready,
                      "host must consume the ingress request before the final barrier");
        test.require (ingress_handlers == 1 && replies == 1 && handlers.size () == 1,
                      "ingress barrier must leave one handler and one reply");
        return;
    }
    const auto send_retry_batch = [&] {
        test.require (
          await_task (source.send_relocation_control (to.node_routing_id, duplicate_send)),
          "host replay must retransmit the zero-ID send in Command 31");
        send_request ();
    };
    test.require (handlers.empty (), "host must keep saved work gated before cutover");
    test.require (await_task (source.send_relocation_control (to.node_routing_id, data)),
                  "host replay must submit the partial request in Command 31");
    auto partial_barrier =
      source.request_relocation_prepare (to.node_routing_id, prepare, relocation_wait_budget);
    const auto partial_received = until ([&] { return partial_barrier.await_ready (); })
                                  && partial_barrier.result ()
                                  && partial_barrier.result ().value ().ready;
    test.require (partial_received, "host must receive the partial Command 31 batch");
    if (!partial_received)
        return;
    test.require (handlers.empty (), "partial Command 31 must not execute before cutover");
    if (!handlers.empty ())
        return;

    source.disconnect_peer (to.node_routing_id, to.advertised_endpoint);
    const auto disconnected = until ([&] {
        return !source.peer_route (to.node_routing_id).second
               && !target->transport ().peer_route (from.node_routing_id).second;
    });
    test.require (disconnected, "host replay must observe the failed ordered connection");
    if (!disconnected)
        return;
    test.require (source.connect_peer (to.advertised_endpoint, to),
                  "host replay must reconnect before retransmitting the whole batch");
    const auto reconnected = until ([&] {
        return source.peer_route (to.node_routing_id).second
               && target->transport ().peer_route (from.node_routing_id).second;
    });
    test.require (reconnected, "host replay retry connection must be ready");
    if (!reconnected)
        return;

    send_retry_batch ();
    auto retry_barrier =
      source.request_relocation_prepare (to.node_routing_id, prepare, relocation_wait_budget);
    const auto retry_received = until ([&] { return retry_barrier.await_ready (); })
                                && retry_barrier.result ()
                                && retry_barrier.result ().value ().ready;
    test.require (retry_received, "host must receive the full Command 31 retry batch");
    if (!retry_received)
        return;
    test.require (handlers.empty (), "retried Command 31 must not execute before cutover");
    if (!handlers.empty ())
        return;
    test.require (
      await_task (source.send_relocation_control (to.node_routing_id, duplicate_cutover)),
      "host replay must submit cutover");
    const auto delivered = until ([&] { return replies == 1; });
    test.require (delivered
                    && handlers
                         == std::vector{host::record_kind_t::spot_send,
                                        host::record_kind_t::spot_send,
                                        host::record_kind_t::spot_request}
                    && replies == 1,
                  "host must execute saved send, retry send, request, and one reply");
    if (!delivered)
        return;
    const auto relocated = std::get<fw::authority_snapshot_t> (
      await_task (locations.read_authority (runtime::spot_authority_key ("room"))));
    const auto projected = runtime::decode_instance_spot_authority_payload (relocated.payload);
    test.require (projected && projected->state == runtime::instance_spot_authority_state_t::ready
                    && projected->owner_id == target_lease.owner_id
                    && projected->owner_lease_generation
                         == static_cast<std::uint64_t> (target_lease.lease_generation)
                    && projected->mesh_name == to.mesh_name
                    && projected->node_rid.value ()
                         == zlink::routing_id_t::from (to.node_routing_id).to_string ()
                    && projected->node_generation == to.lifecycle_generation,
                  "standalone Instance Spot commit must publish the target owner location");
    // A later transport operation confirms target processing completed after cutover.
    auto barrier =
      source.request_relocation_prepare (to.node_routing_id, prepare, relocation_wait_budget);
    const auto barrier_ready = until ([&] { return barrier.await_ready (); }) && barrier.result ()
                               && barrier.result ().value ().ready;
    test.require (barrier_ready, "host must consume the duplicate batch and the following barrier");
    if (!barrier_ready)
        return;
    test.require (handlers.size () == 3 && replies == 1,
                  "the replaced partial batch must add no duplicate send or reply");
    test.require (until ([&] {
                      return !requester_turn && target->pending_operation_count () == 0
                             && target->relocation_wire ().pending_terminal_relays () == 0;
                  }),
                  "target must process the requester's ACK before closing the host");
}

} // namespace

int main (int argc, char **argv)
{
    fw::completion_owner_t completion_owner;
    test_context_t test;
    const auto selection = argc == 2 ? std::string_view (argv[1]) : std::string_view{};
    if (selection == "--boundary-check") {
        check_boundary_values (test);
    } else if (selection == "--replace-attempt") {
        test_host_replay (test, true, true);
    } else {
        if (selection != "--spot-ingress" && selection != "--relay")
            test_handoff_native_reply (test);
        if (selection != "--spot-ingress" && selection != "--handoff-terminal") {
            test_instance_spot_relocation (test);
            test_host_replay (test, false);
        }
        if (selection != "--relay" && selection != "--handoff-terminal")
            test_host_replay (test, true);
        if (selection.empty ())
            test_host_replay (test, true, true);
    }
    std::cerr << "instance-spot-relocation failures=" << test.failures << '\n';
    return test.failures == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}
