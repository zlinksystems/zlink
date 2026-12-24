/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <string>

namespace zlink::framework
{

/* Wire bound of one relocation state chunk (service-wire
 * relocationChunkBytes). The startup chunk-limit validation caps
 * relocation_payload_chunk_limit_bytes at this transport frame limit. */
inline constexpr std::uint64_t relocation_chunk_wire_limit_bytes = 67108864;

namespace detail
{
std::chrono::milliseconds default_owner_lease_renew_interval () noexcept;
std::chrono::milliseconds default_owner_lease_ttl () noexcept;
std::chrono::milliseconds default_owner_lease_renew_timeout () noexcept;
std::chrono::milliseconds default_owner_lease_fencing_margin () noexcept;

/* The one default for session_relocation_seal_timeout. Internal option structs
 * read it here instead of from a location_options_t{} temporary, which MSVC
 * 19.44 fails to compile in some translation units (C1001). */
inline constexpr std::chrono::milliseconds default_session_relocation_seal_timeout{3000};
}

struct location_options_t
{
    std::chrono::milliseconds owner_lease_renew_interval{
      detail::default_owner_lease_renew_interval ()};
    std::chrono::milliseconds owner_lease_ttl{detail::default_owner_lease_ttl ()};
    std::chrono::milliseconds polling_interval{1000};
    std::chrono::milliseconds store_failure_grace{30000};
    std::chrono::milliseconds owner_lease_fencing_margin{
      detail::default_owner_lease_fencing_margin ()};
    std::chrono::milliseconds owner_lease_renew_timeout{
      detail::default_owner_lease_renew_timeout ()};
    std::chrono::milliseconds route_cache_max_age{15000};
    std::chrono::milliseconds message_follow_duration{30000};
    /* Startup-only upper bound for an exact Session relocation route update.
     * The value must be a positive whole-millisecond duration. */
    std::chrono::milliseconds session_relocation_seal_timeout{
      detail::default_session_relocation_seal_timeout};
    /* Startup-only positive duration. The target waits this long for cutover
     * after the relay-ready reply, and the source keeps the boundary batch
     * retransmission copy for the same window. */
    std::chrono::milliseconds relocation_cutover_wait_timeout{1000};
    /* Size cap of one encoded chunk a relocation payload is split into.
     * Zero and values above the transport frame limit are startup errors. */
    std::uint64_t relocation_payload_chunk_limit_bytes{262144};
    /* Accounted byte cap for relocation chunks concurrently in flight on one
     * peer connection. Zero disables the budget. */
    std::uint64_t relocation_in_flight_payload_budget_bytes{16777216};
    /* Node-wide variant of the in-flight payload budget. Zero disables it. */
    std::uint64_t relocation_node_in_flight_payload_budget_bytes{0};
    std::size_t max_active_outbound_relocations = 64;
    std::size_t max_active_inbound_relocations = 64;
    std::size_t max_concurrent_relocation_captures = 8;
    std::size_t max_concurrent_relocation_restores = 8;
    std::uint64_t max_relocation_payload_in_flight_bytes = 268435456;

    // Internal paging bound. It is not part of the public configuration
    // contract, but remains here until store scans own their paging policy.
    int list_page_size = 1000;
    /* Spot mesh name to route mesh channel name, used when the two differ.
     * An unmapped mesh name is used as the route channel name as-is. */
    std::map<std::string, std::string> spot_router_channels;
    bool store_outage_retention = false;
    /* Startup-only. A host that can reach neither the Location Store nor another
     * host stops taking new work after this time. Unset means owner_lease_ttl
     * plus 30 seconds. */
    std::optional<std::chrono::milliseconds> owner_isolation_timeout;
};

namespace detail
{
/* The configured owner isolation timeout or its default. */
inline std::chrono::milliseconds
effective_owner_isolation_timeout (const location_options_t &options) noexcept
{
    constexpr std::chrono::milliseconds after_lease{30000};
    if (options.owner_isolation_timeout)
        return *options.owner_isolation_timeout;
    if (options.owner_lease_ttl > std::chrono::milliseconds::max () - after_lease)
        return std::chrono::milliseconds::max ();
    return options.owner_lease_ttl + after_lease;
}
}

} // namespace zlink::framework
