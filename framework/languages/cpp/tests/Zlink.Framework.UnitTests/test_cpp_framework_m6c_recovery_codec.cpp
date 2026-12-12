/* SPDX-License-Identifier: Elastic-2.0 */

#include "service-wire-v1.pb.h"
#include "runtime/protocol/relocation_stream_record.hpp"

#include "../support/m6c_relocation_store_fixture.hpp"
#include "../support/m6c_runtime_cases.hpp"
#include "../support/m6c_stateful_fixture.hpp"
#include "../support/m6c_task.hpp"
#include "runtime/protocol/actor_join_recovery_record.hpp"
#include "runtime/stateful/maintenance_runtime.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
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

std::optional<protocol::relocation_envelope_t> read_stream (
  std::span<const std::uint8_t> bytes, std::size_t expected_size, std::uint32_t expected_crc)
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

    frozen_object_state_t frozen{
      .owner = {.kind = object_kind_t::user_spot,
                .key = "spot-a",
                .object_generation = 3,
                .authority_owner_generation = 9,
                .mesh_name = "mesh",
                .node_id = "node-a"},
      .stable_type = "spot",
      .application_state = {7, 8, 9},
      .pending_application = {turn_record_t{
        4, {}, protocol::application_payload_hwm_bytes (*canonical.application), std::nullopt,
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
    const auto encoded = maintenance_runtime_t::encode_envelope (
      {frozen}, relocation, 1, {}, &encoded_crc);
    test.require (!encoded.empty (), "the schema relocation envelope must encode");
    const auto envelope = read_stream (encoded, encoded.size (), encoded_crc);
    test.require (envelope.has_value (), "the schema relocation envelope must decode");
    test.require (
      envelope && envelope->relocation == relocation
        && envelope->object.kind == protocol::relocation_object_kind_t::user_spot
        && envelope->object.object_id == "spot-a" && envelope->object.object_generation == 3
        && envelope->object.expected_authority_owner_generation == 9
        && envelope->application_states.size () == 1 && envelope->saved_work.size () == 1
        && envelope->saved_work.front ().order == 4 && envelope->timer_registrations.size () == 1,
      "the stream must carry the declared schema sections");
    // Re-encoding the decoded model must be byte-exact.
    test.require (envelope && protocol::encode_relocation_envelope (*envelope) == encoded,
                  "the schema relocation envelope must re-encode byte-exactly");

    const auto materialized = maintenance_runtime_t::materialize_envelope (
      *envelope,
      {relocation_participant_identity_t{frozen.owner, frozen.stable_type, std::nullopt}});
    test.require (materialized.has_value () && materialized->size () == 1
                    && materialized->front () == frozen,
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
    test.require (materialized && materialized->size () == 1
                    && materialized->front ().pending_application.size () == 1
                    && materialized->front ().pending_application.front ().frozen_record
                    && protocol::project_saved_record (
                         *materialized->front ().pending_application.front ().frozen_record)
                         == expected_execution,
                  "materialized saved work must project source, reply route, target, metadata and payload");

    auto unordered = frozen;
    unordered.pending_application.push_back (unordered.pending_application.front ());
    test.require (maintenance_runtime_t::encode_envelope ({unordered}, relocation).empty (),
                  "encoder must reject duplicate or unordered queue sequences");

    auto with_retained_turn = frozen;
    with_retained_turn.pending_application.insert (
      with_retained_turn.pending_application.begin (), turn_record_t{3, {}});
    std::uint32_t retained_crc = 0;
    const auto retained_bytes = maintenance_runtime_t::encode_envelope (
      {with_retained_turn}, relocation, 1, {}, &retained_crc);
    // protoc --encode of the Root, ApplicationState, SavedWork and TimerRegistration
    // headers with their length prefixes and raw payloads gives this stream fixture.
    constexpr std::size_t retained_size = 297;
    constexpr std::uint32_t retained_expected_crc = 0x1e64ca74;
    test.require (retained_bytes.size () == retained_size && retained_crc == retained_expected_crc,
                  "the saved-work stream must have the reference length and CRC-32C");
    const auto retained_envelope = read_stream (retained_bytes, retained_size, retained_expected_crc);
    test.require (retained_envelope && retained_envelope->saved_work.size () == 1
                    && retained_envelope->saved_work.front ().order == 4,
                  "a retained turn without saved work must preserve the next saved sequence");

    auto invalid_capture = admitted;
    invalid_capture.operation_kind =
      ::zlink::framework::service::v1::MESH_OPERATION_KIND_UNSPECIFIED;
    auto with_invalid_capture = with_retained_turn;
    with_invalid_capture.pending_application.front ().application_record = std::move (invalid_capture);
    test.require (maintenance_runtime_t::encode_envelope ({with_invalid_capture}, relocation).empty (),
                  "a saved application capture that fails to freeze must fail the envelope");

    auto with_invalid_payload = with_retained_turn;
    with_invalid_payload.pending_application.front ().payload = {0xff};
    test.require (maintenance_runtime_t::encode_envelope ({with_invalid_payload}, relocation).empty (),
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
                                .timers = {}};
    std::uint32_t aggregate_crc = 0;
    const auto aggregate_encoded = maintenance_runtime_t::encode_envelope (
      {frozen, actor}, relocation, 1, {}, &aggregate_crc);
    test.require (!aggregate_encoded.empty (), "the aggregate schema envelope must encode");
    const auto aggregate_envelope = read_stream (aggregate_encoded, aggregate_encoded.size (), aggregate_crc);
    test.require (aggregate_envelope && aggregate_envelope->application_states.size () == 2
                    && aggregate_envelope->object.object_id == "spot-a"
                    && aggregate_envelope->saved_work.size () == 1
                    && aggregate_envelope->saved_work.front ().participant_id == 2,
                  "participant ids must follow the sorted authority-key inventory");
    const relocation_session_binding_t binding{{actor.owner.key, actor.owner.object_generation},
                                               {0, {'s'}, 7, "session-owner", 9, {'r'}, 11}};
    std::uint32_t bound_crc = 0;
    const auto bound_bytes = maintenance_runtime_t::encode_envelope (
      {frozen, actor}, relocation, 1, {binding}, &bound_crc);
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
                    && aggregate_materialized->back () == frozen,
                  "aggregate participants must round-trip in inventory order");

    // Tampering with the stream must be rejected by the decoder.
    auto truncated = encoded;
    truncated.pop_back ();
    test.require (!read_stream (truncated, encoded.size (), encoded_crc),
                  "decoder must reject a truncated stream");
    test.require (!read_stream ({}, 0, 0),
                  "decoder must reject an empty stream");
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
    test.require (empty_restored && empty_restored->payload.reply_content_type ().empty ()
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
    independent_recovery.payload.mutable_metadata ()->set_reservation_token ("target-issued-reservation");
    independent_recovery.payload.mutable_metadata ()->set_reserved_payload_bytes (97);
    const auto independently_issued = protocol::decode_actor_join_recovery_saved_work (
      protocol::encode_actor_join_recovery_saved_work (independent_recovery));
    test.require (independently_issued && *independently_issued == independent_recovery,
                  "ZLJR must preserve independently issued handoff and admission values");

    frozen_object_state_t actor{.owner = {object_kind_t::actor, "actor-a", 7, 11, "mesh", "src"},
                                .stable_type = "sample.Actor",
                                .application_state = {1, 2, 3},
                                .pending_application = {turn_record_t{
                                  1, {}, std::nullopt, std::nullopt, protocol::freeze_saved_record (frozen)}},
                                .timers = {}};
    std::uint32_t envelope_crc = 0;
    const auto envelope_bytes = maintenance_runtime_t::encode_envelope (
      {actor}, relocation, 42, {}, &envelope_crc);
    const auto envelope = read_stream (envelope_bytes, envelope_bytes.size (), envelope_crc);
    test.require (
      envelope && envelope->application_version == 42 && envelope->saved_work.size () == 1
        && protocol::decode_actor_join_recovery_saved_work (
             protocol::project_saved_record (envelope->saved_work.front ().record)),
      "Join relocation must carry descriptor applicationVersion and one canonical ZLJR record");
    test.require (envelope && protocol::encode_relocation_envelope (*envelope) == envelope_bytes,
                  "the stream writer must preserve the validated Join frame bytes");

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
        oversized_rejected =
          maintenance_runtime_t::encode_envelope ({oversized_actor}, relocation).empty ();
    }
    catch (const protocol::service_wire_error_t &) {
        oversized_rejected = true;
    }
    test.require (oversized_rejected, "Join metadata over the wire bound must fail encoding");

    stateful_object_runtime_t objects;
    objects.configure_relocation_state (
      [] (const auto &, const auto &, std::stop_token)
        -> zlink::framework::task_t<frozen_object_state_t> { co_return frozen_object_state_t{}; },
      [] (const auto &, const auto &, std::stop_token)
        -> zlink::framework::task_t<bool> { co_return true; });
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
    const eligible_relocation_unit_t::canonical_wire_context_t wire{
      .relocation = relocation,
      .target_attempt_generation = 1,
      .coordinator = {"owner-a", 17, {'s', 'r', 'c'}, 13, "store-v1"},
      .target_node_routing_id = {'d', 's', 't'},
      .target_node_generation = 19,
      .application_version = 42,
      .augment_frozen = [&] (std::vector<frozen_object_state_t> &participants) {
          participants.front ().pending_application.push_back (
            {1, {}, std::nullopt, std::nullopt, protocol::freeze_saved_record (invalid_work)});
          return true;
      },
      .prepare_target = [&] (const auto &, const auto &)
        -> zlink::framework::task_t<relocation_prepare_result_t> {
          ++target_prepares;
          co_return relocation_reason_t::restore_failed;
      },
      .abort_target_before_cutover = [] { return true; }};
    const auto result = await_task (maintenance.relocate (
      source, "target", {"target-owner", 2}, 1024 * 1024, digest_with (0x41), wire));
    test.require (result.terminal == relocation_terminal_t::blocked
                    && result.reason == relocation_reason_t::payload_bound_exceeded,
                  "invalid Join saved work must keep the writer's encode failure terminal");
    test.require (target_prepares == 0 && store->log.empty (),
                  "invalid Join saved work must fail before target preparation or a Store write");

}

} // namespace m6c_test
