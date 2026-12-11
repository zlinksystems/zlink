/* SPDX-License-Identifier: MPL-2.0 */

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>

#include <ngtcp2/ngtcp2.h>

#include "runtime/sockets/stream/unreliable_channel_queue.hpp"

namespace zlink_quic {

// Largest unreliable body this connection can carry.
//
//   D     = min(peer max_datagram_frame_size - frame_overhead,
//               path UDP payload - (1 + dcid_len + 4 + 16) - frame_overhead)
//   limit = min(890, D - 10), 0 if that is below 0
//
// D is the DATAGRAM payload (the 10-byte unreliable prefix plus the body). frame_overhead is the
// DATAGRAM frame type byte plus the length varint, which depends on D, so it is solved here.
// 1 + dcid_len + 4 + 16 is the worst 1-RTT short header: flags, destination CID, packet number
// and AEAD tag. 890 is zlink::unreliable::MaxUnreliableBodyBytes (spec 08-stream 4.1).

namespace detail {

constexpr uint64_t kDatagramFrameTypeBytes = 1;
constexpr uint64_t kShortHeaderFirstByteBytes = 1;
constexpr uint64_t kMaxPacketNumberBytes = 4;
constexpr uint64_t kAeadTagBytes = 16;
constexpr uint64_t kOneByteVarintMax = 63;
constexpr uint64_t kTwoByteVarintMax = 16383;
constexpr uint64_t kFourByteVarintMax = 1073741823;
constexpr uint64_t kVarintLengthOne = 1;
constexpr uint64_t kVarintLengthTwo = 2;
constexpr uint64_t kVarintLengthFour = 4;
constexpr uint64_t kVarintLengthEight = 8;

// Largest n such that n + 1 + varint_length(n) <= frame_bytes.
inline uint64_t MaxPayloadForFrame(uint64_t frame_bytes) {
    static const struct { uint64_t length; uint64_t max; } varints[] = {
        {kVarintLengthOne, kOneByteVarintMax}, {kVarintLengthTwo, kTwoByteVarintMax},
        {kVarintLengthFour, kFourByteVarintMax}, {kVarintLengthEight, NGTCP2_MAX_VARINT}};
    for (const auto &varint : varints) {
        if (frame_bytes < kDatagramFrameTypeBytes + varint.length) return 0;
        const uint64_t candidate = frame_bytes - kDatagramFrameTypeBytes - varint.length;
        if (candidate <= varint.max) return candidate;
    }
    return 0;
}

}  // namespace detail

inline size_t DatagramBodyLimit(uint64_t peer_max_datagram_frame_size, uint64_t path_udp_payload,
                                size_t dcid_length) {
    const uint64_t packet_overhead =
        detail::kShortHeaderFirstByteBytes + static_cast<uint64_t>(dcid_length) + detail::kMaxPacketNumberBytes +
        detail::kAeadTagBytes;
    const uint64_t path_frame_bytes =
        path_udp_payload > packet_overhead ? path_udp_payload - packet_overhead : 0;
    const uint64_t datagram_payload = std::min(detail::MaxPayloadForFrame(peer_max_datagram_frame_size),
                                               detail::MaxPayloadForFrame(path_frame_bytes));
    const uint64_t prefix = zlink::unreliable::ChannelLayer::PrefixBytes;
    if (datagram_payload <= prefix) return 0;
    return static_cast<size_t>(std::min<uint64_t>(zlink::unreliable::MaxUnreliableBodyBytes,
                                                  datagram_payload - prefix));
}

}  // namespace zlink_quic
