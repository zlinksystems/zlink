/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_authority_fixture.hpp"
#include "../support/cpp_source_root.hpp"

#include "runtime/locations/actor_authority_payload.hpp"

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <nlohmann/json.hpp>
#include <string>
#include <string_view>
#include <vector>

namespace
{

using namespace zlink::framework;
using namespace zlink::framework::runtime;

using zlink::framework::tests::from_hex;

std::string hex (std::span<const std::byte> value)
{
    constexpr std::string_view digits = "0123456789abcdef";
    std::string result;
    result.reserve (value.size () * 2);
    for (const auto byte : value) {
        const auto value8 = std::to_integer<std::uint8_t> (byte);
        result.push_back (digits[value8 >> 4]);
        result.push_back (digits[value8 & 0x0f]);
    }
    return result;
}

template <typename T> bool equals_text (const T &value, std::string_view expected)
{
    if constexpr (requires { value.value (); })
        return value.value () == expected;
    else
        return value == expected;
}

void append_rid (std::vector<std::byte> &bytes, std::string_view value)
{
    actor_authority_detail::append_u8 (bytes, static_cast<std::uint8_t> (value.size ()));
    for (const auto byte : value)
        actor_authority_detail::append_u8 (bytes, static_cast<std::uint8_t> (byte));
}

std::vector<std::byte> relocation_slot (std::uint8_t phase,
                                        std::uint64_t aggregate_generation,
                                        std::uint64_t target_attempt_generation)
{
    std::vector<std::byte> slot;
    actor_authority_detail::append_u64be (slot, 1);
    actor_authority_detail::append_u64be (slot, 2);
    actor_authority_detail::append_u64be (slot, aggregate_generation);
    actor_authority_detail::append_u64be (slot, target_attempt_generation);
    actor_authority_detail::append_u16be (slot, 6);
    for (const auto byte : std::string_view{"root/1"})
        actor_authority_detail::append_u8 (slot, static_cast<std::uint8_t> (byte));
    actor_authority_detail::append_u32be (slot, 0x01020304);
    append_rid (slot, "source-node");
    actor_authority_detail::append_u64be (slot, 3);
    actor_authority_detail::append_text8 (slot, "source-owner");
    actor_authority_detail::append_u64be (slot, 4);
    if (target_attempt_generation == 0) {
        actor_authority_detail::append_u8 (slot, 0);
        actor_authority_detail::append_u64be (slot, 0);
        actor_authority_detail::append_u8 (slot, 0);
        actor_authority_detail::append_u64be (slot, 0);
    } else {
        append_rid (slot, "target-node");
        actor_authority_detail::append_u64be (slot, 5);
        actor_authority_detail::append_text8 (slot, "target-owner");
        actor_authority_detail::append_u64be (slot, 6);
    }
    actor_authority_detail::append_text8 (slot, "coordinator-owner");
    actor_authority_detail::append_u64be (slot, 7);
    append_rid (slot, "coordinator-node");
    actor_authority_detail::append_u64be (slot, 8);
    actor_authority_detail::append_u8 (slot, 0); // coordinatorExpectedStoreVersion absent
    actor_authority_detail::append_u8 (slot, phase);
    actor_authority_detail::append_u64be (slot, 0); // applicationVersion i64
    actor_authority_detail::append_u8 (slot, 0);    // sourceCleanupState pending
    return slot;
}

std::vector<std::byte> relocation_state (const nlohmann::json &decoded)
{
    const auto &relocation = decoded.at ("relocation");
    const auto phase = decoded.at ("phase").get<std::string> ();
    const auto source_cleanup = decoded.at ("sourceCleanupState").get<std::string> ();
    const auto phase_value = phase == "preparing"    ? 1
                             : phase == "captured"   ? 2
                             : phase == "prepared"   ? 3
                             : phase == "committed"  ? 4
                             : phase == "activating" ? 5
                             : phase == "activated"  ? 6
                             : phase == "cleaning"   ? 7
                             : phase == "completed"  ? 8
                             : phase == "aborted"    ? 9
                                                     : 0;
    const auto cleanup_value = source_cleanup == "pending"              ? 0
                               : source_cleanup == "completed"          ? 1
                               : source_cleanup == "sourceLeaseExpired" ? 2
                                                                        : 3;
    const auto hex_bytes = [] (const nlohmann::json &value) {
        return from_hex (value.get<std::string> ());
    };
    const auto append_rid_hex = [&] (std::vector<std::byte> &bytes, const nlohmann::json &value) {
        const auto rid = hex_bytes (value);
        actor_authority_detail::append_u8 (bytes, static_cast<std::uint8_t> (rid.size ()));
        actor_authority_detail::append_bytes (bytes, rid);
    };
    const auto u64 = [] (const nlohmann::json &value) {
        return std::stoull (value.get<std::string> ());
    };

    std::vector<std::byte> body;
    actor_authority_detail::append_u64be (body, u64 (relocation.at ("high")));
    actor_authority_detail::append_u64be (body, u64 (relocation.at ("low")));
    actor_authority_detail::append_u64be (body, u64 (decoded.at ("aggregateGeneration")));
    actor_authority_detail::append_u64be (body, u64 (decoded.at ("targetAttemptGeneration")));
    const auto reference = decoded.at ("relocationReference").get<std::string> ();
    actor_authority_detail::append_u16be (body, static_cast<std::uint16_t> (reference.size ()));
    for (const auto byte : reference)
        actor_authority_detail::append_u8 (body, static_cast<std::uint8_t> (byte));
    actor_authority_detail::append_u32be (
      body, decoded.at ("relocationChecksumCrc32c").get<std::uint32_t> ());
    append_rid_hex (body, decoded.at ("sourceNodeRidHex"));
    actor_authority_detail::append_u64be (body, u64 (decoded.at ("sourceNodeGeneration")));
    actor_authority_detail::append_text8 (body, decoded.at ("sourceOwnerId").get<std::string> ());
    actor_authority_detail::append_u64be (body, u64 (decoded.at ("sourceOwnerLeaseGeneration")));
    append_rid_hex (body, decoded.at ("targetNodeRidHex"));
    actor_authority_detail::append_u64be (body, u64 (decoded.at ("targetNodeGeneration")));
    const auto target_owner = decoded.at ("targetOwnerId").get<std::string> ();
    if (target_owner.empty ())
        actor_authority_detail::append_u8 (body, 0);
    else
        actor_authority_detail::append_text8 (body, target_owner);
    actor_authority_detail::append_u64be (body, u64 (decoded.at ("targetOwnerLeaseGeneration")));
    actor_authority_detail::append_text8 (body,
                                          decoded.at ("coordinatorOwnerId").get<std::string> ());
    actor_authority_detail::append_u64be (body, u64 (decoded.at ("coordinatorLeaseGeneration")));
    append_rid_hex (body, decoded.at ("coordinatorNodeRidHex"));
    actor_authority_detail::append_u64be (body, u64 (decoded.at ("coordinatorNodeGeneration")));
    const auto expected_version =
      decoded.at ("coordinatorExpectedStoreVersion").get<std::string> ();
    if (expected_version.empty ())
        actor_authority_detail::append_u8 (body, 0);
    else
        actor_authority_detail::append_text8 (body, expected_version);
    actor_authority_detail::append_u8 (body, static_cast<std::uint8_t> (phase_value));
    actor_authority_detail::append_u64be (body, u64 (decoded.at ("applicationVersion")));
    actor_authority_detail::append_u8 (body, static_cast<std::uint8_t> (cleanup_value));

    std::vector<std::byte> state;
    actor_authority_detail::append_u8 (state, 1);
    actor_authority_detail::append_u32be (state, static_cast<std::uint32_t> (body.size ()));
    actor_authority_detail::append_bytes (state, body);
    return state;
}

bool accepts_relocation_state (std::span<const std::byte> state,
                               std::optional<std::uint64_t> root_generation)
{
    try {
        actor_authority_detail::reader_t reader (state);
        return actor_authority_detail::read_actor_authority_relocation_state (reader,
                                                                              root_generation)
               && reader.done ();
    }
    catch (...) {
        return false;
    }
}

using zlink::framework::tests::with_relocation_slot;

actor_authority_payload_t actor_payload ()
{
    return {.state = actor_authority_state_t::ready,
            .stable_type = "A",
            .actor_id = "B",
            .current_spot_id = "C",
            .current_spot_generation = 2,
            .current_spot_kind = actor_authority_spot_kind_t::entry,
            .owner_id = "D",
            .owner_lease_generation = 3,
            .mesh_name = "E",
            .node_rid = node_rid_t::from_string ("F"),
            .node_generation = 4};
}

} // namespace

int main (int, char **)
{
    const std::vector<std::byte> corrupt{std::byte{0x42}};
    bool rejected_corrupt = false;
    try {
        (void) decode_actor_authority_payload (corrupt, 1, "corrupt-actor");
    }
    catch (const framework_exception_t &error) {
        rejected_corrupt = error.kind () == framework_error_kind_t::data_lost;
    }
    assert (rejected_corrupt);

    std::ifstream fixture (zlink::framework::test::wire_golden ("durable-authority-v1.json"));
    assert (fixture.good ());
    nlohmann::json golden;
    fixture >> golden;
    const auto golden_bytes = from_hex (golden.at ("encodedHex").get<std::string> ());
    const auto golden_decoded = decode_canonical_authority_payload (golden_bytes);
    assert (golden_decoded);
    assert (encode_canonical_authority_payload (*golden_decoded) == golden_bytes);

    instance_spot_authority_payload_t instance{
      .state = instance_spot_authority_state_t::ready,
      .stable_type = "Quest",
      .spot_id = "instance-1",
      .owner_id = "owner-1",
      .owner_lease_generation = 7,
      .mesh_name = "mesh-1",
      .node_rid = node_rid_t::from_string ("node-1"),
      .node_generation = 9,
      .activation_recovery = activation_recovery_pointer_t{
        .reference = "recovery/1",
        .sha256 = {std::byte{0x00}, std::byte{0x01}, std::byte{0x02}, std::byte{0x03},
                   std::byte{0x04}, std::byte{0x05}, std::byte{0x06}, std::byte{0x07},
                   std::byte{0x08}, std::byte{0x09}, std::byte{0x0a}, std::byte{0x0b},
                   std::byte{0x0c}, std::byte{0x0d}, std::byte{0x0e}, std::byte{0x0f},
                   std::byte{0x10}, std::byte{0x11}, std::byte{0x12}, std::byte{0x13},
                   std::byte{0x14}, std::byte{0x15}, std::byte{0x16}, std::byte{0x17},
                   std::byte{0x18}, std::byte{0x19}, std::byte{0x1a}, std::byte{0x1b},
                   std::byte{0x1c}, std::byte{0x1d}, std::byte{0x1e}, std::byte{0x1f}},
        .encoded_size = 1234,
        .inbox_sequence = 1,
        .replay_cursor = 0}};
    const auto instance_bytes = encode_instance_spot_authority_payload (instance);
    constexpr std::string_view node_instance_hex =
      "5a4c41550100000000008c000200170300140200110551756573740a696e7374616e63652d31"
      "076f776e65722d310000000000000007066d6573682d31066e6f64652d310000000000000009"
      "00000000000100000041000a7265636f766572792f3120000102030405060708090a0b0c0d0e"
      "0f101112131415161718191a1b1c1d1e1f000004d200000000000000010000000000000000f9"
      "558cce";
    assert (hex (instance_bytes) == node_instance_hex);
    assert (encode_instance_spot_authority_payload (instance) == from_hex (node_instance_hex));
    const auto decoded_instance = decode_instance_spot_authority_payload (instance_bytes);
    assert (decoded_instance && decoded_instance->state == instance.state
            && decoded_instance->stable_type == instance.stable_type
            && decoded_instance->spot_id == instance.spot_id
            && decoded_instance->owner_id == instance.owner_id
            && decoded_instance->owner_lease_generation == instance.owner_lease_generation
            && decoded_instance->mesh_name == instance.mesh_name
            && decoded_instance->node_rid.value () == instance.node_rid.value ()
            && decoded_instance->node_generation == instance.node_generation
            && decoded_instance->activation_recovery == instance.activation_recovery);
    auto invalid_instance = instance;
    invalid_instance.activation_recovery->replay_cursor = 2;
    bool invalid_cursor_rejected = false;
    try {
        (void) encode_instance_spot_authority_payload (invalid_instance);
    }
    catch (const std::invalid_argument &) {
        invalid_cursor_rejected = true;
    }
    assert (invalid_cursor_rejected);

    constexpr std::string_view actor_hex = "5a4c4155010000000000340001001001410142010143"
                                           "0000000000000002010144000000000000000301450146"
                                           "000000000000000400000000000000000000b2374797";
    const auto actor = encode_actor_authority_payload (actor_payload ());
    assert (hex (actor) == actor_hex);
    const auto decoded = decode_actor_authority_payload (actor, 17);
    assert (decoded && decoded->actor.object_generation () == 17
            && decoded->actor.actor_id ().value () == "B" && equals_text (decoded->spot_id, "C")
            && decoded->spot_generation == 2
            && decoded->spot_kind == actor_authority_spot_kind_t::entry && decoded->owner_id == "D"
            && decoded->owner_lease_generation == 3 && decoded->node_generation == 4);

    // .NET source phase 2 carries an allocated relocation slot before target
    // selection: targetAttemptGeneration and every target fence are zero.
    const auto source_phase_authority = with_relocation_slot (actor, relocation_slot (2, 2, 0));
    const auto source_phase = decode_actor_authority_payload (source_phase_authority, 17);
    assert (source_phase && source_phase->actor.actor_id ().value () == "B"
            && equals_text (source_phase->spot_id, "C") && source_phase->spot_generation == 2
            && source_phase->owner_id == "D");

    const auto target_phase_authority = with_relocation_slot (actor, relocation_slot (3, 2, 9));
    const auto target_phase = decode_actor_authority_payload (target_phase_authority, 17);
    const auto target_phase_canonical = decode_canonical_authority_payload (target_phase_authority);
    assert (target_phase && target_phase_canonical
            && encode_canonical_authority_payload (*target_phase_canonical)
                 == target_phase_authority);

    std::ifstream relocation_fixture (
      zlink::framework::test::wire_golden ("authority-relocation-state-v1.json"));
    assert (relocation_fixture.good ());
    nlohmann::json relocation_golden;
    relocation_fixture >> relocation_golden;
    assert (relocation_golden.at ("format") == "authority-relocation-state-v1");
    for (const auto &entry : relocation_golden.at ("valid")) {
        const auto state = relocation_state (entry.at ("decoded"));
        assert (hex (state) == entry.at ("hex").get<std::string> ());
        const auto root_generation =
          entry.at ("rootAggregateGeneration").is_null ()
            ? std::optional<std::uint64_t>{}
            : std::optional<std::uint64_t>{
                std::stoull (entry.at ("rootAggregateGeneration").get<std::string> ())};
        assert (accepts_relocation_state (state, root_generation));
        assert (decode_actor_authority_payload (
          with_relocation_slot (actor, std::vector<std::byte> (state.begin () + 5, state.end ())),
          17));
    }
    for (const auto &entry : relocation_golden.at ("invalid")) {
        const auto state = from_hex (entry.at ("hex").get<std::string> ());
        const auto root_generation =
          std::stoull (entry.at ("rootAggregateGeneration").get<std::string> ());
        assert (!accepts_relocation_state (state, root_generation));
    }

    constexpr std::string_view user_spot_hex = "5a4c41550100000000002c"
                                               "0002000802000501420141010144"
                                               "0000000000000003"
                                               "01450146"
                                               "0000000000000004"
                                               "0000000000"
                                               "0000000000"
                                               "034b8d34";
    const auto user_spot =
      encode_user_spot_authority_payload ({.state = user_spot_authority_state_t::ready,
                                           .stable_type = "A",
                                           .spot_id = "B",
                                           .owner_id = "D",
                                           .owner_lease_generation = 3,
                                           .mesh_name = "E",
                                           .node_rid = node_rid_t::from_string ("F"),
                                           .node_generation = 4});
    assert (hex (user_spot) == user_spot_hex);
    const auto decoded_user_spot = decode_ready_user_spot_authority_payload (user_spot);
    assert (decoded_user_spot && decoded_user_spot->stable_type == "A"
            && decoded_user_spot->spot_id == "B" && decoded_user_spot->owner_id == "D"
            && decoded_user_spot->owner_lease_generation == 3 && decoded_user_spot->mesh_name == "E"
            && decoded_user_spot->node_rid.value () == "F"
            && decoded_user_spot->node_generation == 4);
    const auto closing_user_spot =
      encode_user_spot_authority_payload ({.state = user_spot_authority_state_t::closing,
                                           .stable_type = "A",
                                           .spot_id = "B",
                                           .owner_id = "D",
                                           .owner_lease_generation = 3,
                                           .mesh_name = "E",
                                           .node_rid = node_rid_t::from_string ("F"),
                                           .node_generation = 4});
    assert (!decode_ready_user_spot_authority_payload (closing_user_spot));
    const std::string_view legacy_user_spot = "zlink:user-spot:ready:v1\nA\nB\n1\n1";
    std::vector<std::byte> legacy_user_spot_bytes;
    legacy_user_spot_bytes.reserve (legacy_user_spot.size ());
    for (const auto byte : legacy_user_spot)
        legacy_user_spot_bytes.push_back (
          static_cast<std::byte> (static_cast<unsigned char> (byte)));
    assert (!decode_ready_user_spot_authority_payload (legacy_user_spot_bytes));
    return 0;
}
