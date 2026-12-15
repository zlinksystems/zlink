// SPDX-License-Identifier: MPL-2.0

#pragma once

#include "endpoint.hpp"

#include <algorithm>

namespace q85
{
constexpr auto host = "127.0.0.1";
constexpr uint8_t unreliable_channel = 1;
constexpr uint16_t generation = 0;
#if !Q85_QUIC
constexpr uint64_t protocol_id = 0x6533;
constexpr uint64_t client_id = 1;
constexpr std::array<uint8_t, 32> test_key = {1}; // Only the isolated loopback run uses this key.
#endif

constexpr size_t prefix_size = 6;
using packet_t = std::array<uint8_t, prefix_size + reliable_size>;

inline packet_t reliable_packet (const payload_t &payload_)
{
    packet_t wire = {0, header_size, 0, 0, 0, reliable_size - header_size};
    std::copy (payload_.begin (), payload_.end (), wire.begin () + prefix_size);
    return wire;
}

inline frame_t decode_parts (bool reliable_, const uint8_t *header_, size_t header_len_,
                              size_t body_len_)
{
    const auto size = reliable_ ? reliable_size : unreliable_size;
    require (header_len_ == header_size && body_len_ == size - header_size,
             "invalid STREAM PACKET size");
    return decode_payload_header (reliable_, header_);
}

inline frame_t decode_packet (bool reliable_, const uint8_t *packet_, size_t size_)
{
    const auto size = reliable_ ? reliable_size : unreliable_size;
    require (size_ == size + prefix_size && packet_[0] == 0 && packet_[1] == header_size
               && packet_[2] == 0 && packet_[3] == 0 && packet_[4] == 0
               && packet_[5] == size - header_size, "invalid client STREAM PACKET");
    return decode_payload_header (reliable_, packet_ + prefix_size);
}
}
