/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_wire_codec.hpp"


#include <algorithm>
#include <array>
#include <cctype>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace zlink::framework::runtime::protocol
{

inline constexpr std::string_view actor_join_recovery_packet_name =
  "__zlink.actor.routed_join.recovery";
inline constexpr std::string_view actor_join_recovery_content_type =
  "application/x-zlink-actor-routed-join-recovery-v1";
inline constexpr std::string_view actor_join_recreate_content_type =
  "application/vnd.zlink.actor-relocation.recreate";
inline constexpr std::string_view actor_join_snapshot_content_type =
  "application/vnd.zlink.actor-relocation.snapshot";

inline constexpr std::uint64_t actor_join_framework_metadata_reservation_bytes = 64u * 1024u;
inline constexpr std::uint64_t actor_join_accepted_journal_reservation_bytes = 16u * 1024u * 1024u;
inline constexpr std::uint64_t actor_join_snapshot_state_reservation_bytes = 64u * 1024u * 1024u;

struct actor_join_recovery_t
{
    std::string actor_id;
    std::string actor_type;
    std::string handoff_id;
    std::string source_spot_id;
    std::vector<std::uint8_t> source_node_routing_id;
    std::uint64_t actor_generation = 0;
    std::uint64_t actor_authority_owner_generation = 0;
    std::uint64_t actor_node_generation = 0;
    std::uint64_t expected_owner_lease_generation = 0;
    relocation_id_t relocation;
    std::string relocation_content_type;
    std::string request_content_type;
    std::vector<std::uint8_t> request;
    std::string reservation_token;
    std::uint64_t reserved_payload_bytes = 0;
    std::string target_spot_id;
    std::vector<std::uint8_t> target_node_routing_id;
    std::uint64_t target_node_generation = 0;
    std::uint64_t target_spot_generation = 0;
    std::uint64_t target_authority_owner_generation = 0;
    std::uint64_t target_spot_authority_owner_generation = 0;
    relocation_coordinator_fence_t coordinator;
    wire_operation_id_t operation;
    std::string reply_content_type;
    std::vector<std::uint8_t> reply;
};

relocation_id_t actor_join_relocation_id (std::string_view handoff_id);

std::string actor_join_handoff_id (const relocation_id_t &relocation);

std::uint64_t actor_join_reserved_payload_bytes (std::size_t request_bytes,
                                                 std::string_view relocation_content_type);

frozen_record_t encode_actor_join_recovery_saved_work (const actor_join_recovery_t &value);

std::optional<actor_join_recovery_t>
decode_actor_join_recovery_saved_work (const frozen_record_t &record);

} // namespace zlink::framework::runtime::protocol
