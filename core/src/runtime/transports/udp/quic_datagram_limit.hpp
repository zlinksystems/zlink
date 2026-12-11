/* SPDX-License-Identifier: MPL-2.0 */

#pragma once

#include <msquic.h>

namespace zlink
{
namespace quic
{
inline uint16_t initial_datagram_limit (const QUIC_API_TABLE &api_, HQUIC handle_)
{
    QUIC_STATISTICS_V2 stats = {};
    uint32_t size = sizeof stats;
    if (QUIC_FAILED (api_.GetParam (handle_, QUIC_PARAM_CONN_STATISTICS_V2,
                                    &size, &stats)))
        return 0;

    QUIC_ADDR remote = {};
    size = sizeof remote;
    if (QUIC_FAILED (api_.GetParam (handle_, QUIC_PARAM_CONN_REMOTE_ADDRESS,
                                    &size, &remote)))
        return 0;

    // Match MsQuic's path overhead (datagram.c:17-24, 62-72).
    // The v1 maximum destination CID length bounds the active CID overhead.
    // At MsQuic's minimum MTU, the resulting payload still exceeds the Core limit.
    constexpr uint16_t max_destination_cid = 20;
    constexpr uint16_t short_header = 1 + 4;
    constexpr uint16_t datagram_header = 3;
    constexpr uint16_t encryption_tag = 16;
    constexpr uint16_t udp_header = 8;
    const uint16_t ip_header =
      QuicAddrGetFamily (&remote) == QUIC_ADDRESS_FAMILY_INET ? 20 : 40;
    const uint16_t overhead = ip_header + udp_header + short_header
                              + max_destination_cid + datagram_header + encryption_tag;
    return stats.SendPathMtu > overhead ? stats.SendPathMtu - overhead : 0;
}
}
}
