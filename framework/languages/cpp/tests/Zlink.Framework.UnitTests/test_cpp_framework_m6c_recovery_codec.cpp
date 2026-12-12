/* SPDX-License-Identifier: Elastic-2.0 */

#include "service-wire-v1.pb.h"

#include "../support/m6c_runtime_cases.hpp"
#include "runtime/protocol/actor_join_recovery_codec.hpp"
#include "runtime/stateful/maintenance_runtime.hpp"

#include <cstddef>
#include <cstdint>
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
        canonical}},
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

    auto unordered = frozen;
    unordered.pending_application.push_back (unordered.pending_application.front ());
    test.require (maintenance_runtime_t::encode_envelope ({unordered}, relocation).empty (),
                  "encoder must reject duplicate or unordered queue sequences");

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
    protocol::actor_join_recovery_t recovery{
      .actor_id = "actor-a",
      .actor_type = "sample.Actor",
      .handoff_id = handoff_id,
      .source_spot_id = "source-spot",
      .source_node_routing_id = {'s', 'r', 'c'},
      .actor_generation = 7,
      .actor_authority_owner_generation = 11,
      .actor_node_generation = 13,
      .expected_owner_lease_generation = 17,
      .relocation = relocation,
      .relocation_content_type = std::string (protocol::actor_join_snapshot_content_type),
      .request_content_type = "application/json",
      .request = {'{', '}'},
      .reservation_token = handoff_id,
      .reserved_payload_bytes =
        protocol::actor_join_reserved_payload_bytes (2, protocol::actor_join_snapshot_content_type),
      .target_spot_id = "target-spot",
      .target_node_routing_id = {'d', 's', 't'},
      .target_node_generation = 19,
      .target_spot_generation = 23,
      .target_authority_owner_generation = 12,
      .target_spot_authority_owner_generation = 29,
      .coordinator = {"owner-a", 17, {'s', 'r', 'c'}, 13, "store-v1"},
      .operation = {31, 37},
      .reply_content_type = "application/json",
      .reply = {'[', ']'}};
    auto empty_reply = recovery;
    empty_reply.reply.clear ();
    empty_reply.reply_content_type.clear ();
    const auto empty_restored = protocol::decode_actor_join_recovery_saved_work (
      protocol::encode_actor_join_recovery_saved_work (empty_reply));
    test.require (empty_restored && empty_restored->reply_content_type.empty ()
                    && empty_restored->reply.empty ()
                    && empty_restored->operation.high == recovery.operation.high
                    && empty_restored->operation.low == recovery.operation.low,
                  "empty Join reply must preserve absent metadata and its completion operation");
    auto typed_reply = recovery;
    typed_reply.reply_content_type = protocol::framework_multipart_content_type;
    const auto typed_restored = protocol::decode_actor_join_recovery_saved_work (
      protocol::encode_actor_join_recovery_saved_work (typed_reply));
    test.require (typed_restored
                    && typed_restored->reply_content_type
                         == protocol::framework_multipart_content_type
                    && typed_restored->reply == recovery.reply,
                  "typed Join reply must preserve the fixed outer profile through recovery");
    const auto frozen = protocol::encode_actor_join_recovery_saved_work (recovery);
    test.require (frozen.kind == protocol::frozen_record_kind_t::join_relocation_saved_work,
                  "Actor Join recovery must use saved-work case 15");
    const auto decoded = protocol::decode_actor_join_recovery_saved_work (frozen);
    test.require (decoded && decoded->actor_id == recovery.actor_id
                    && decoded->actor_type == recovery.actor_type
                    && decoded->handoff_id == handoff_id && decoded->relocation == relocation
                    && decoded->source_spot_id == recovery.source_spot_id
                    && decoded->source_node_routing_id == recovery.source_node_routing_id
                    && decoded->target_spot_id == recovery.target_spot_id
                    && decoded->target_node_routing_id == recovery.target_node_routing_id
                    && decoded->coordinator == recovery.coordinator
                    && decoded->request == recovery.request && decoded->reply == recovery.reply,
                  "Join saved work must preserve the recovery identity fields");

    auto independent_recovery = recovery;
    independent_recovery.handoff_id = "00112233445566778899aabbccddeefe";
    independent_recovery.reservation_token = "target-issued-reservation";
    independent_recovery.reserved_payload_bytes = 97;
    const auto independently_issued = protocol::decode_actor_join_recovery_saved_work (
      protocol::encode_actor_join_recovery_saved_work (independent_recovery));
    test.require (
      independently_issued && independently_issued->relocation == independent_recovery.relocation
        && independently_issued->handoff_id == independent_recovery.handoff_id
        && independently_issued->reservation_token == independent_recovery.reservation_token
        && independently_issued->reserved_payload_bytes
             == independent_recovery.reserved_payload_bytes,
      "ZLJR must preserve independently issued handoff and admission values");

    frozen_object_state_t actor{.owner = {object_kind_t::actor, "actor-a", 7, 11, "mesh", "src"},
                                .stable_type = "sample.Actor",
                                .application_state = {1, 2, 3},
                                .pending_application = {turn_record_t{
                                  1, {}, std::nullopt, std::nullopt, frozen}},
                                .timers = {}};
    std::uint32_t envelope_crc = 0;
    const auto envelope_bytes = maintenance_runtime_t::encode_envelope (
      {actor}, relocation, 42, {}, &envelope_crc);
    const auto envelope = read_stream (envelope_bytes, envelope_bytes.size (), envelope_crc);
    test.require (
      envelope && envelope->application_version == 42 && envelope->saved_work.size () == 1
        && protocol::decode_actor_join_recovery_saved_work (envelope->saved_work.front ().record),
      "Join relocation must carry descriptor applicationVersion and one canonical ZLJR record");
}

} // namespace m6c_test
