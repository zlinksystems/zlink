/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_wire_codec.hpp"


namespace zlink::framework::runtime::protocol
{

extern const std::string_view actor_join_recreate_content_type;
extern const std::string_view actor_join_snapshot_content_type;

inline constexpr std::uint64_t actor_join_framework_metadata_reservation_bytes = 64u * 1024u;
inline constexpr std::uint64_t actor_join_accepted_journal_reservation_bytes = 16u * 1024u * 1024u;
inline constexpr std::uint64_t actor_join_snapshot_state_reservation_bytes = 64u * 1024u * 1024u;

relocation_id_t actor_join_relocation_id (std::string_view handoff_id);

std::string actor_join_handoff_id (const relocation_id_t &relocation);

std::uint64_t actor_join_reserved_payload_bytes (std::size_t request_bytes,
                                                 std::string_view relocation_content_type);

frozen_record_t encode_actor_join_recovery_saved_work (actor_join_recovery_record_t value);

std::shared_ptr<const actor_join_recovery_record_t>
decode_actor_join_recovery_saved_work (const frozen_record_t &record);

} // namespace zlink::framework::runtime::protocol
