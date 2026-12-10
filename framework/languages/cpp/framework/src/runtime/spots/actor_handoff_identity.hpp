/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_wire_codec.hpp"

#include <zlink/Contracts/Core/routing_id.hpp>

#include <atomic>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>

namespace zlink::framework::detail
{
// The requester selects the pending operation. The parking node owns its reply token.
// Legacy late replay can forward a complete original request without a valid parking node.
struct handoff_identity_t
{
    struct request_t
    {
        runtime::protocol::wire_operation_id_t operation;
        std::uint64_t reply_route_id;
    };
    std::optional<zlink::routing_id_t> source_owner_node;
    std::optional<zlink::routing_id_t> parking_node;
    std::optional<request_t> request;
    // A legacy input retains its original metadata bytes for re-emission.
    bool project_to_wire = false;

    const zlink::routing_id_t *requester () const noexcept;
    bool can_forward () const noexcept;
    bool can_settle () const noexcept;
};

using handoff_metadata_t = std::map<std::string, std::string>;

handoff_identity_t read_handoff_identity (const handoff_metadata_t &metadata);
void write_handoff_identity (handoff_metadata_t &metadata, const handoff_identity_t &identity);

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
inline std::atomic_uint actor_handoff_metadata_writes{0};
#endif

inline constexpr std::string_view actor_handoff_source_node_key = "__zlink.actorHandoffSourceNode";
/* The node that parked the request and holds its pending handoff entry (the
 * original reply token). The handoff terminal must return HERE — the source
 * node key above names the original requester, which only coincides with the
 * parking node when the requester was local to the current owner. A terminal
 * sent to a remote requester finds no pending entry and the reply is lost. */
inline constexpr std::string_view actor_handoff_parking_node_key =
  "__zlink.actorHandoffParkingNode";
inline constexpr std::string_view actor_handoff_operation_high_key =
  "__zlink.actorHandoffOperationHigh";
inline constexpr std::string_view actor_handoff_operation_low_key =
  "__zlink.actorHandoffOperationLow";
inline constexpr std::string_view actor_handoff_reply_route_key = "__zlink.actorHandoffReplyRoute";
} // namespace zlink::framework::detail
