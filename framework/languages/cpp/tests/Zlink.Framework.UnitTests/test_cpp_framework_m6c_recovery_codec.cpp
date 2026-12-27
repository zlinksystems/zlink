/* SPDX-License-Identifier: Elastic-2.0 */

#include "service-wire-v1.pb.h"
#include "runtime/protocol/relocation_stream_record.hpp"

#include "../support/m6c_relocation_store_fixture.hpp"
#include "../support/m6c_runtime_cases.hpp"
#include "../support/m6c_stateful_fixture.hpp"
#include "../support/m6c_task.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/protocol/actor_join_recovery_record.hpp"
#include "runtime/stateful/maintenance_runtime.hpp"

#include <cstddef>
#include <cstdint>
#include <exception>
#include <iterator>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace m6c_test
{

using namespace zlink::framework::runtime::stateful;

namespace
{
namespace protocol = zlink::framework::runtime::protocol;

std::optional<protocol::relocation_envelope_t> read_stream (std::span<const std::uint8_t> bytes,
                                                            std::size_t expected_size,
                                                            std::uint32_t expected_crc)
{
    try {
        protocol::relocation_stream_reader_t reader (expected_size, expected_crc);
        reader.push (bytes);
        return reader.finish ();
    }
    catch (const protocol::service_wire_error_t &) {
        return std::nullopt;
    }
}

bool encoding_rejects (const frozen_object_state_t &state,
                       const protocol::relocation_id_t &relocation)
{
    try {
        (void) maintenance_runtime_t::encode_envelope ({state}, relocation);
        return false;
    }
    catch (const protocol::service_wire_error_t &) {
        return true;
    }
}
}

void test_envelope_round_trip (test_context_t &test)
{
    namespace protocol = zlink::framework::runtime::protocol;
    // One canonical saved-work record, exactly as the seal canonicalizes an
    // accepted Spot request (Stage A retains the typed admission capture).
    protocol::frozen_application_record_t admitted;
    admitted.kind = protocol::frozen_record_kind_t::spot_request;
    admitted.source_kind = protocol::frozen_source_kind_t::node;
    admitted.source = {"request-source", 6, {'n'}, 1};
    admitted.operation = {0, 42};
    admitted.operation_kind = ::zlink::framework::service::v1::MESH_OPERATION_KIND_SPOT_REQUEST;
    admitted.reply_route_id = 99;
    admitted.metadata = {{"correlation", "restore-42"}};
    admitted.message_follow_hop_count = 1;
    admitted.body = protocol::frozen_spot_application_body_t{
      {"spot-a", 3, {'m'}, 2, 9, 0},
      1,
      protocol::application_payload_t{
        "ChatRequest", "application/json", {'{', '"', 'i', 'd', '"', ':', '1', '}'}}};
    const auto canonical = protocol::summarize_frozen_application_record (admitted);

    frozen_object_state_t frozen{.owner = {.kind = object_kind_t::user_spot,
                                           .key = "spot-a",
                                           .object_generation = 3,
                                           .authority_owner_generation = 9,
                                           .mesh_name = "mesh",
                                           .node_id = "node-a"},
                                 .stable_type = "spot",
                                 .application_state = {7, 8, 9},
                                 .pending_application = {turn_record_t{
                                   4,
                                   {},
                                   protocol::application_payload_hwm_bytes (*canonical.application),
                                   std::nullopt,
                                   protocol::freeze_saved_record (canonical)}},
                                 .timers = {{11, 100, 50, 3}}};

    const protocol::relocation_id_t relocation{0, 9};
    bool unmatched_binding_rejected = false;
    try {
        const relocation_session_binding_t binding{{"missing-actor", 1}, {}};
        (void) maintenance_runtime_t::encode_envelope ({frozen}, relocation, 1, {binding});
    }
    catch (const protocol::service_wire_error_t &) {
        unmatched_binding_rejected = true;
    }
    test.require (unmatched_binding_rejected,
                  "an unmatched Session binding must report a protocol error");
    std::uint32_t encoded_crc = 0;
    const auto encoded =
      maintenance_runtime_t::encode_envelope ({frozen}, relocation, 1, {}, &encoded_crc);
    test.require (!encoded.empty (), "the schema relocation envelope must encode");
    const auto envelope = read_stream (encoded, encoded.size (), encoded_crc);
    test.require (envelope.has_value (), "the schema relocation envelope must decode");
    test.require (
      envelope && envelope->relocation == relocation
        && envelope->object.kind == protocol::relocation_object_kind_t::user_spot
        && envelope->object.object_id == "spot-a" && envelope->object.object_generation == 3
        && envelope->object.expected_authority_owner_generation == 9
        && envelope->application_states.size () == 1 && envelope->saved_work.size () == 1
        && envelope->saved_work.front ().order == 1 && envelope->timer_registrations.size () == 1,
      "the stream must carry the declared schema sections");
    // Re-encoding the decoded model must be byte-exact.
    test.require (envelope && protocol::encode_relocation_envelope (*envelope) == encoded,
                  "the schema relocation envelope must re-encode byte-exactly");

    // The stream numbers saved work by its queue position.
    auto received_state = frozen;
    received_state.pending_application.front ().sequence = 1;
    const auto materialized = maintenance_runtime_t::materialize_envelope (
      *envelope,
      {relocation_participant_identity_t{frozen.owner, frozen.stable_type, std::nullopt}});
    test.require (materialized.has_value () && materialized->size () == 1
                    && materialized->front () == received_state,
                  "queue and timer state must round-trip through the schema stream");

    protocol::frozen_record_t expected_execution;
    expected_execution.kind = protocol::frozen_record_kind_t::spot_request;
    expected_execution.source = {"request-source", 6, {'n'}, 1};
    expected_execution.operation = {0, 42};
    expected_execution.operation_kind =
      ::zlink::framework::service::v1::MESH_OPERATION_KIND_SPOT_REQUEST;
    expected_execution.reply_route_id = 99;
    expected_execution.target = protocol::frozen_target_identity_t{
      protocol::relocation_object_kind_t::user_spot, "spot-a", 3, {'m'}, 2, 9, 1};
    expected_execution.has_metadata = true;
    expected_execution.instance_metadata = {{"correlation", "restore-42"}};
    expected_execution.message_follow_hop_count = 1;
    expected_execution.application.emplace (
      "ChatRequest", "application/json",
      std::vector<std::uint8_t>{'{', '"', 'i', 'd', '"', ':', '1', '}'});
    test.require (
      materialized && materialized->size () == 1
        && materialized->front ().pending_application.size () == 1
        && materialized->front ().pending_application.front ().frozen_record
        && protocol::project_saved_record (
             *materialized->front ().pending_application.front ().frozen_record)
             == expected_execution,
      "materialized saved work must project source, reply route, target, metadata and payload");

    // Relocation flow §4.2: saved work keeps the source queue's order, and the target runs it
    // in that order. A turn admitted by the raw dispatch has a sequence; a native one has none.
    auto queued = frozen;
    queued.timers.clear ();
    queued.pending_application.clear ();
    std::vector<protocol::wire_operation_id_t> accepted;
    for (const std::uint64_t admission : {4, 0, 0, 5}) {
        auto item = admitted;
        item.operation = {0, 100 + accepted.size ()};
        item.reply_route_id = item.operation.low;
        accepted.push_back (item.operation);
        queued.pending_application.push_back (
          {admission, {}, std::nullopt, std::nullopt, protocol::freeze_saved_record (item)});
    }
    std::uint32_t queued_crc = 0;
    const auto queued_bytes =
      maintenance_runtime_t::encode_envelope ({queued}, relocation, 1, {}, &queued_crc);
    const auto queued_envelope = read_stream (queued_bytes, queued_bytes.size (), queued_crc);
    std::vector<std::uint64_t> orders;
    if (queued_envelope)
        for (const auto &work : queued_envelope->saved_work)
            orders.push_back (work.order);
    test.require (orders == std::vector<std::uint64_t>{1, 2, 3, 4},
                  "saved work must be numbered by its position in the source queue");
    const auto queued_state =
      queued_envelope
        ? maintenance_runtime_t::materialize_envelope (
            *queued_envelope,
            {relocation_participant_identity_t{queued.owner, queued.stable_type, std::nullopt}})
        : std::nullopt;
    test.require (queued_state && queued_state->size () == 1, "the saved queue must materialize");
    if (queued_state) {
        stateful_object_runtime_t target_objects;
        auto target = queued.owner;
        target.node_id = "node-b";
        ++target.authority_owner_generation;
        const relocation_restore_identity_t identity{"saved-order", 1};
        test.require (
          await_task (target_objects.restore_relocation (queued_state->front (), target, identity))
              == stateful_error_t::none
            && target_objects.commit_relocation_restore (target, identity)
                 == stateful_error_t::none,
          "the target must restore the saved queue");
        std::vector<protocol::wire_operation_id_t> started;
        while (started.size () != accepted.size ()) {
            const auto [error, turn] =
              target_objects.try_claim (target, turn_domain_t::application);
            if (error != stateful_error_t::none || !turn || !turn->frozen_record)
                break;
            started.push_back (protocol::project_saved_record (*turn->frozen_record).operation);
            (void) target_objects.complete_claim (target, turn_domain_t::application);
        }
        test.require (started == accepted, "the target must start saved work in accepted order");
    }

    auto with_retained_turn = frozen;
    with_retained_turn.pending_application.insert (with_retained_turn.pending_application.begin (),
                                                   turn_record_t{3, {}});
    std::uint32_t retained_crc = 0;
    const auto retained_bytes = maintenance_runtime_t::encode_envelope (
      {with_retained_turn}, relocation, 1, {}, &retained_crc);
    // protoc --encode of the Root, ApplicationState, SavedWork and TimerRegistration
    // headers with their length prefixes and raw payloads gives this stream fixture.
    constexpr std::size_t retained_size = 297;
    constexpr std::uint32_t retained_expected_crc = 0x2df9a51f;
    test.require (retained_bytes.size () == retained_size && retained_crc == retained_expected_crc,
                  "the saved-work stream must have the reference length and CRC-32C");
    const auto retained_envelope =
      read_stream (retained_bytes, retained_size, retained_expected_crc);
    test.require (retained_envelope && retained_envelope->saved_work.size () == 1
                    && retained_envelope->saved_work.front ().order == 1,
                  "a retained turn without saved work must take no saved order");

    auto invalid_capture = admitted;
    invalid_capture.operation_kind =
      ::zlink::framework::service::v1::MESH_OPERATION_KIND_UNSPECIFIED;
    auto with_invalid_capture = with_retained_turn;
    with_invalid_capture.pending_application.front ().application_record =
      std::move (invalid_capture);
    test.require (encoding_rejects (with_invalid_capture, relocation),
                  "a saved application capture that fails to freeze must fail the envelope");

    auto with_invalid_payload = with_retained_turn;
    with_invalid_payload.pending_application.front ().payload = {0xff};
    test.require (encoding_rejects (with_invalid_payload, relocation),
                  "a saved payload that fails to decode must fail the envelope");

    // A two-participant aggregate: the canonical inventory order is the
    // UTF-8 authority-key byte order, so the Actor precedes the Spot.
    frozen_object_state_t actor{.owner = {.kind = object_kind_t::actor,
                                          .key = "actor-b",
                                          .object_generation = 5,
                                          .authority_owner_generation = 2,
                                          .mesh_name = "mesh",
                                          .node_id = "node-a"},
                                .stable_type = "actor",
                                .application_state = {1},
                                .pending_application = {},
                                .timers = {},
                                .spot_membership =
                                  std::pair{std::string ("spot-a"), std::uint64_t{3}}};
    std::uint32_t aggregate_crc = 0;
    const auto aggregate_encoded =
      maintenance_runtime_t::encode_envelope ({frozen, actor}, relocation, 1, {}, &aggregate_crc);
    test.require (!aggregate_encoded.empty (), "the aggregate schema envelope must encode");
    const auto aggregate_envelope =
      read_stream (aggregate_encoded, aggregate_encoded.size (), aggregate_crc);
    test.require (aggregate_envelope && aggregate_envelope->application_states.size () == 2
                    && aggregate_envelope->object.object_id == "spot-a"
                    && aggregate_envelope->saved_work.size () == 1
                    && aggregate_envelope->saved_work.front ().participant_id == 2,
                  "participant ids must follow the sorted authority-key inventory");
    auto actor_with_work = actor;
    actor_with_work.pending_application = queued.pending_application;
    std::uint32_t both_crc = 0;
    const auto both_bytes = maintenance_runtime_t::encode_envelope ({queued, actor_with_work},
                                                                    relocation, 1, {}, &both_crc);
    const auto both_envelope = read_stream (both_bytes, both_bytes.size (), both_crc);
    std::vector<std::pair<std::uint64_t, std::uint64_t>> numbered;
    if (both_envelope)
        for (const auto &work : both_envelope->saved_work)
            numbered.emplace_back (work.participant_id, work.order);
    test.require (numbered
                    == std::vector<std::pair<std::uint64_t, std::uint64_t>>{{1, 1},
                                                                            {1, 2},
                                                                            {1, 3},
                                                                            {1, 4},
                                                                            {2, 1},
                                                                            {2, 2},
                                                                            {2, 3},
                                                                            {2, 4}},
                  "each participant must number its own saved work from one");
    // Relocation flow §5.3: the saved records of a unit have no limit of their own.
    auto long_queue = queued;
    long_queue.pending_application.clear ();
    constexpr std::uint64_t long_queue_size = 5000;
    for (std::uint64_t item = 1; item <= long_queue_size; ++item) {
        auto record = admitted;
        record.operation = {1, item};
        record.reply_route_id = item;
        long_queue.pending_application.push_back (
          {0, {}, std::nullopt, std::nullopt, protocol::freeze_saved_record (record)});
    }
    std::uint32_t long_crc = 0;
    const auto long_bytes =
      maintenance_runtime_t::encode_envelope ({long_queue}, relocation, 1, {}, &long_crc);
    const auto long_envelope = read_stream (long_bytes, long_bytes.size (), long_crc);
    test.require (long_envelope && long_envelope->saved_work.size () == long_queue_size
                    && long_envelope->saved_work.back ().order == long_queue_size,
                  "a long source queue must be saved whole");
    const relocation_session_binding_t binding{{actor.owner.key, actor.owner.object_generation},
                                               {0, {'s'}, 7, "session-owner", 9, {'r'}, 11}};
    std::uint32_t bound_crc = 0;
    const auto bound_bytes = maintenance_runtime_t::encode_envelope ({frozen, actor}, relocation, 1,
                                                                     {binding}, &bound_crc);
    const auto bound_envelope = read_stream (bound_bytes, bound_bytes.size (), bound_crc);
    auto expected_binding = binding.second;
    expected_binding.participant_id = 1;
    test.require (
      bound_envelope && bound_envelope->session_bindings == std::vector{expected_binding},
      "Session binding fields use the Actor's canonical participant id without a route");
    const auto aggregate_materialized = maintenance_runtime_t::materialize_envelope (
      *aggregate_envelope,
      {relocation_participant_identity_t{frozen.owner, frozen.stable_type, std::nullopt},
       relocation_participant_identity_t{actor.owner, actor.stable_type,
                                         std::pair{std::string ("spot-a"), std::uint64_t{3}}}});
    test.require (aggregate_materialized && aggregate_materialized->size () == 2
                    && aggregate_materialized->front () == actor
                    && aggregate_materialized->back () == received_state,
                  "aggregate participants must round-trip in inventory order");

    // Tampering with the stream must be rejected by the decoder.
    auto truncated = encoded;
    truncated.pop_back ();
    test.require (!read_stream (truncated, encoded.size (), encoded_crc),
                  "decoder must reject a truncated stream");
    test.require (!read_stream ({}, 0, 0), "decoder must reject an empty stream");
    test.require (maintenance_runtime_t::crc32c (encoded) != 0,
                  "CRC32C must be computed for the retained payload");
}

void test_actor_join_recovery_round_trip (test_context_t &test)
{
    namespace protocol = zlink::framework::runtime::protocol;
    const std::string handoff_id = "00112233445566778899aabbccddeeff";
    const auto relocation = protocol::actor_join_relocation_id (handoff_id);
    auto recovery = protocol::make_actor_join_recovery_record (
      relocation, relocation, {31, 37}, false, {"owner-a", 17, {'s', 'r', 'c'}, 13},
      {"owner-a", 17, {'s', 'r', 'c'}, 13, "store-v1"});
    auto &metadata = *recovery.payload.mutable_metadata ();
    metadata.set_actor_id ("actor-a");
    metadata.set_actor_type ("sample.Actor");
    metadata.set_source_spot_id ("source-spot");
    metadata.set_actor_generation (7);
    metadata.set_actor_authority_owner_generation (11);
    metadata.set_actor_node_generation (13);
    metadata.set_expected_owner_lease_generation (17);
    metadata.set_relocation_content_type (protocol::actor_join_snapshot_content_type);
    metadata.set_request_content_type ("application/json");
    metadata.set_reservation_token (handoff_id);
    metadata.set_reserved_payload_bytes (
      protocol::actor_join_reserved_payload_bytes (2, protocol::actor_join_snapshot_content_type));
    metadata.set_target_spot_id ("target-spot");
    metadata.set_target_node_rid ("dst");
    metadata.set_target_node_generation (19);
    metadata.set_target_spot_generation (23);
    metadata.set_target_authority_owner_generation (12);
    metadata.set_target_spot_authority_owner_generation (29);
    recovery.payload.set_request ("{}");
    recovery.payload.set_reply_content_type ("application/json");
    recovery.payload.set_reply ("[]");

    auto empty_reply = recovery;
    empty_reply.payload.clear_reply ();
    empty_reply.payload.clear_reply_content_type ();
    const auto empty_restored = protocol::decode_actor_join_recovery_saved_work (
      protocol::encode_actor_join_recovery_saved_work (std::move (empty_reply)));
    test.require (
      empty_restored && empty_restored->payload.reply_content_type ().empty ()
        && empty_restored->payload.reply ().empty ()
        && empty_restored->header.body ().join_relocation_saved_work ().operation ().high () == 31
        && empty_restored->header.body ().join_relocation_saved_work ().operation ().low () == 37,
      "empty Join reply must preserve absent metadata and its completion operation");
    auto typed_reply = recovery;
    typed_reply.payload.set_reply_content_type (protocol::framework_multipart_content_type_text ());
    const auto typed_restored = protocol::decode_actor_join_recovery_saved_work (
      protocol::encode_actor_join_recovery_saved_work (std::move (typed_reply)));
    test.require (typed_restored
                    && typed_restored->payload.reply_content_type ()
                         == protocol::framework_multipart_content_type_text ()
                    && typed_restored->payload.reply () == "[]",
                  "typed Join reply must preserve the fixed outer profile through recovery");
    const auto frozen = protocol::encode_actor_join_recovery_saved_work (recovery);
    test.require (frozen.kind == protocol::frozen_record_kind_t::join_relocation_saved_work,
                  "Actor Join recovery must use saved-work case 15");
    const auto decoded = protocol::decode_actor_join_recovery_saved_work (frozen);
    test.require (decoded && *decoded == recovery,
                  "Join saved work must preserve the recovery identity fields");

    auto independent_recovery = recovery;
    const auto independent_handoff =
      protocol::actor_join_relocation_id ("00112233445566778899aabbccddeefe");
    auto *independent_body =
      independent_recovery.header.mutable_body ()->mutable_join_relocation_saved_work ();
    independent_body->mutable_handoff_id ()->set_high (independent_handoff.high);
    independent_body->mutable_handoff_id ()->set_low (independent_handoff.low);
    independent_recovery.payload.mutable_metadata ()->set_reservation_token (
      "target-issued-reservation");
    independent_recovery.payload.mutable_metadata ()->set_reserved_payload_bytes (97);
    const auto independently_issued = protocol::decode_actor_join_recovery_saved_work (
      protocol::encode_actor_join_recovery_saved_work (independent_recovery));
    test.require (independently_issued && *independently_issued == independent_recovery,
                  "ZLJR must preserve independently issued handoff and admission values");

    frozen_object_state_t actor{
      .owner = {object_kind_t::actor, "actor-a", 7, 11, "mesh", "src"},
      .stable_type = "sample.Actor",
      .application_state = {1, 2, 3},
      .pending_application = {turn_record_t{
        1, {}, std::nullopt, std::nullopt, protocol::freeze_saved_record (frozen)}},
      .timers = {}};
    std::uint32_t envelope_crc = 0;
    const auto envelope_bytes =
      maintenance_runtime_t::encode_envelope ({actor}, relocation, 42, {}, &envelope_crc);
    const auto envelope = read_stream (envelope_bytes, envelope_bytes.size (), envelope_crc);
    test.require (
      envelope && envelope->application_version == 42 && envelope->saved_work.size () == 1
        && protocol::decode_actor_join_recovery_saved_work (protocol::project_saved_record (
          std::get<protocol::stored_frozen_record_t> (envelope->saved_work.front ().record))),
      "Join relocation must carry descriptor applicationVersion and one canonical ZLJR record");
    test.require (envelope && protocol::encode_relocation_envelope (*envelope) == envelope_bytes,
                  "the stream writer must preserve the validated Join frame bytes");

    // protoc --encode produced the Root, ApplicationState and SavedWork headers.
    // The Join attachment puts separately encoded reply fields before metadata and request.
    constexpr std::uint8_t reordered_join_stream[] = {
      0x29, 0x12, 0x27, 0x0a, 0x12, 0x09, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x11,
      0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x12, 0x0f, 0x0a, 0x0d, 0x0a, 0x07, 0x61,
      0x63, 0x74, 0x6f, 0x72, 0x2d, 0x61, 0x10, 0x07, 0x18, 0x0b, 0x18, 0x54, 0x04, 0x1a, 0x02,
      0x08, 0x01, 0xbe, 0x01, 0x08, 0xeb, 0x01, 0x22, 0xb8, 0x01, 0x08, 0x01, 0x10, 0x01, 0x1a,
      0xb1, 0x01, 0x0a, 0x1b, 0x0a, 0x19, 0x0a, 0x03, 0x73, 0x72, 0x63, 0x11, 0x0d, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x00, 0x1a, 0x07, 0x6f, 0x77, 0x6e, 0x65, 0x72, 0x2d, 0x61, 0x20,
      0x11, 0x32, 0x91, 0x01, 0x7a, 0x8e, 0x01, 0x0a, 0x12, 0x09, 0x01, 0x00, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x11, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x12, 0x12, 0x09,
      0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x11, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x1a, 0x0b, 0x09, 0x1f, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x25,
      0x22, 0x57, 0x0a, 0x22, 0x5f, 0x5f, 0x7a, 0x6c, 0x69, 0x6e, 0x6b, 0x2e, 0x61, 0x63, 0x74,
      0x6f, 0x72, 0x2e, 0x72, 0x6f, 0x75, 0x74, 0x65, 0x64, 0x5f, 0x6a, 0x6f, 0x69, 0x6e, 0x2e,
      0x72, 0x65, 0x63, 0x6f, 0x76, 0x65, 0x72, 0x79, 0x12, 0x31, 0x61, 0x70, 0x70, 0x6c, 0x69,
      0x63, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x2f, 0x78, 0x2d, 0x7a, 0x6c, 0x69, 0x6e, 0x6b, 0x2d,
      0x61, 0x63, 0x74, 0x6f, 0x72, 0x2d, 0x72, 0x6f, 0x75, 0x74, 0x65, 0x64, 0x2d, 0x6a, 0x6f,
      0x69, 0x6e, 0x2d, 0x72, 0x65, 0x63, 0x6f, 0x76, 0x65, 0x72, 0x79, 0x2d, 0x76, 0x32, 0x1a,
      0x10, 0x61, 0x70, 0x70, 0x6c, 0x69, 0x63, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x2f, 0x6a, 0x73,
      0x6f, 0x6e, 0x22, 0x02, 0x5b, 0x5d, 0x0a, 0xce, 0x01, 0x0a, 0x07, 0x61, 0x63, 0x74, 0x6f,
      0x72, 0x2d, 0x61, 0x12, 0x0c, 0x73, 0x61, 0x6d, 0x70, 0x6c, 0x65, 0x2e, 0x41, 0x63, 0x74,
      0x6f, 0x72, 0x1a, 0x0b, 0x73, 0x6f, 0x75, 0x72, 0x63, 0x65, 0x2d, 0x73, 0x70, 0x6f, 0x74,
      0x20, 0x07, 0x28, 0x0b, 0x30, 0x11, 0x3a, 0x2f, 0x61, 0x70, 0x70, 0x6c, 0x69, 0x63, 0x61,
      0x74, 0x69, 0x6f, 0x6e, 0x2f, 0x76, 0x6e, 0x64, 0x2e, 0x7a, 0x6c, 0x69, 0x6e, 0x6b, 0x2e,
      0x61, 0x63, 0x74, 0x6f, 0x72, 0x2d, 0x72, 0x65, 0x6c, 0x6f, 0x63, 0x61, 0x74, 0x69, 0x6f,
      0x6e, 0x2e, 0x73, 0x6e, 0x61, 0x70, 0x73, 0x68, 0x6f, 0x74, 0x42, 0x10, 0x61, 0x70, 0x70,
      0x6c, 0x69, 0x63, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x2f, 0x6a, 0x73, 0x6f, 0x6e, 0x4a, 0x0b,
      0x72, 0x65, 0x73, 0x65, 0x72, 0x76, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x50, 0x02, 0x5a, 0x0b,
      0x74, 0x61, 0x72, 0x67, 0x65, 0x74, 0x2d, 0x73, 0x70, 0x6f, 0x74, 0x62, 0x03, 0x64, 0x73,
      0x74, 0x69, 0x13, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x70, 0x17, 0x78, 0x0c, 0x80,
      0x01, 0x1d, 0x8a, 0x01, 0x23, 0x0a, 0x07, 0x6f, 0x77, 0x6e, 0x65, 0x72, 0x2d, 0x61, 0x10,
      0x11, 0x1a, 0x03, 0x73, 0x72, 0x63, 0x21, 0x0d, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x2a, 0x08, 0x73, 0x74, 0x6f, 0x72, 0x65, 0x2d, 0x76, 0x31, 0x91, 0x01, 0x0d, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x00, 0x12, 0x02, 0x7b, 0x7d,
    };
    constexpr std::size_t reordered_join_attachment_size = 235;
    constexpr std::uint32_t reordered_join_crc = 0xfc210170;
    const auto received =
      read_stream (reordered_join_stream, sizeof (reordered_join_stream), reordered_join_crc);
    const auto original_attachment =
      std::span (reordered_join_stream).last (reordered_join_attachment_size);
    const std::string_view original_attachment_bytes{
      reinterpret_cast<const char *> (original_attachment.data ()), original_attachment.size ()};
    const auto *saved =
      received && received->saved_work.size () == 1
        ? std::get_if<protocol::stored_frozen_record_t> (&received->saved_work.front ().record)
        : nullptr;
    test.require (
      saved && saved->join_attachment && saved->join_attachment->reply () == "[]"
        && saved->join_attachment->SerializeAsString () != original_attachment_bytes,
      "the received Join attachment must parse and differ from its protobuf reserialization");
    const std::vector<std::uint8_t> original_stream (std::begin (reordered_join_stream),
                                                     std::end (reordered_join_stream));
    test.require (received && protocol::encode_relocation_envelope (*received) == original_stream,
                  "the stream writer must retain the original Join attachment field order");

    auto oversized_recovery = recovery;
    oversized_recovery.payload.mutable_metadata ()->set_reservation_token (
      std::string (protocol::service_wire::BOUNDS.joinRelocationMetadataBytes, 'r'));
    auto oversized_actor = actor;
    const auto oversized_work =
      protocol::encode_actor_join_recovery_saved_work (std::move (oversized_recovery));
    bool oversized_rejected = false;
    try {
        oversized_actor.pending_application.front ().frozen_record =
          protocol::freeze_saved_record (oversized_work);
        oversized_rejected = encoding_rejects (oversized_actor, relocation);
    }
    catch (const protocol::service_wire_error_t &) {
        oversized_rejected = true;
    }
    test.require (oversized_rejected, "Join metadata over the wire bound must fail encoding");

    stateful_object_runtime_t objects;
    objects.configure_relocation_state (
      [] (const auto &, const auto &, std::stop_token)
        -> zlink::framework::task_t<frozen_object_state_t> { co_return frozen_object_state_t{}; },
      [] (const auto &, const auto &, std::stop_token) -> zlink::framework::task_t<bool> {
          co_return true;
      });
    const auto source = create_actor (objects, "invalid-join-recovery");
    auto authority = std::make_shared<settlement_authority_t> ();
    authority->preserved_authority = relocation_authority_t::source_preserved;
    const auto store = std::make_shared<memory_relocation_repository_t> ();
    maintenance_runtime_t maintenance (objects, authority, store);
    auto invalid_recovery = recovery;
    invalid_recovery.payload.clear_metadata ();
    const auto invalid_work =
      protocol::encode_actor_join_recovery_saved_work (std::move (invalid_recovery));
    int target_prepares = 0;
    std::vector<std::string> reported;
    const auto monitoring = zlink::framework::test::runtime_failure_monitoring ();
    monitoring->runtime_failures->bind_runtime_reporter ([&] (std::exception_ptr failure) {
        try {
            std::rethrow_exception (failure);
        }
        catch (const std::exception &error) {
            reported.emplace_back (error.what ());
        }
    });
    eligible_relocation_unit_t::canonical_wire_context_t wire{
      .relocation = relocation,
      .target_attempt_generation = 1,
      .coordinator = {"owner-a", 17, {'s', 'r', 'c'}, 13, "store-v1"},
      .target_node_routing_id = {'d', 's', 't'},
      .target_node_generation = 19,
      .application_version = 42,
      .augment_frozen =
        [&] (std::vector<frozen_object_state_t> &participants) {
            participants.front ().pending_application.push_back (
              {1, {}, std::nullopt, std::nullopt, protocol::freeze_saved_record (invalid_work)});
            return true;
        },
      .prepare_target =
        [&] (const auto &, const auto &) -> zlink::framework::task_t<relocation_prepare_result_t> {
          ++target_prepares;
          co_return relocation_reason_t::restore_failed;
      },
      .abort_target_before_cutover = [] { return true; },
      .monitoring = monitoring};
    const auto result = await_task (maintenance.relocate (source, "target", {"target-owner", 2},
                                                          1024 * 1024, digest_with (0x41), wire));
    test.require (result.terminal == relocation_terminal_t::blocked
                    && result.reason == relocation_reason_t::payload_encoding_failed,
                  "invalid Join saved work must end as an encoding failure");
    test.require (reported.size () == 1 && reported.front ().find (source.key) != std::string::npos,
                  "an encoding failure must be reported once with its object");
    test.require (target_prepares == 0 && store->log.empty (),
                  "invalid Join saved work must fail before target preparation or a Store write");

    const auto bounded = create_actor (objects, "bounded-payload");
    wire.augment_frozen = {};
    const auto over_bound = await_task (
      maintenance.relocate (bounded, "target", {"target-owner", 2}, 1, digest_with (0x41), wire));
    test.require (over_bound.terminal == relocation_terminal_t::blocked
                    && over_bound.reason == relocation_reason_t::payload_bound_exceeded,
                  "a payload over the source's bound must end as an exceeded bound");
    test.require (reported.size () == 2 && target_prepares == 0,
                  "an exceeded bound must be reported and must not reach the target");
}

} // namespace m6c_test
