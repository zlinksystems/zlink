/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_QUIC_V2_VECTOR_H
#define ZLINK_QUIC_V2_VECTOR_H

#include "zlink_quic_client.h"

enum
{
    v2_wait_ms = 10000,
    v2_disconnect_settle_ms = 50,
    v2_packet_prefix = 6,
    v2_token_bytes = 2048,
    v2_header_size = 3,
    /* UNRELIABLE_BODY_MAX in zlink_quic_client.c and 02-udp-transport.md §3.4
     * cap the DATAGRAM header plus body at 890 bytes before any lower path limit. */
    v2_max_payload = 890,
    /* Exercise a small DATAGRAM echo as well as the maximum-size echo. */
    v2_small_datagram_payload = 64,
    v2_channel = 37,
    v2_generation = 0x1234,
    v2_exchange_count = 3
};

static inline void v2_fill (uint8_t *data_, size_t size_, unsigned id_)
{
    for (size_t i = 0; i < size_; ++i)
        data_[i] = (uint8_t) (i * 7 + i / 256 + id_);
}

static inline size_t v2_packet (uint8_t *frame_, unsigned trial_, unsigned exchange_)
{
    const size_t size = exchange_ == v2_exchange_count ? v2_max_payload : v2_small_datagram_payload;
    const size_t body = size - v2_header_size;
    frame_[0] = 0;
    frame_[1] = v2_header_size;
    frame_[2] = 0;
    frame_[3] = 0;
    frame_[4] = (uint8_t) (body >> 8);
    frame_[5] = (uint8_t) body;
    v2_fill (frame_ + v2_packet_prefix, size, trial_ + exchange_);
    return v2_packet_prefix + size;
}

#endif
