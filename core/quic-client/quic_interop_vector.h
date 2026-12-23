/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_QUIC_INTEROP_VECTOR_H
#define ZLINK_QUIC_INTEROP_VECTOR_H

#include "zlink_quic_client.h"

enum
{
    interop_wait_ms = 10000,
    interop_disconnect_settle_ms = 50,
    interop_packet_prefix = 6,
    interop_token_bytes = 2048,
    interop_header_size = 3,
    /* UNRELIABLE_BODY_MAX in zlink_quic_client.c caps the DATAGRAM header plus body at
     * 890 bytes before any lower path limit. */
    interop_max_payload = 890,
    /* Exercise a small DATAGRAM echo as well as the maximum-size echo. */
    interop_small_datagram_payload = 64,
    interop_channel = 37,
    interop_generation = 0x1234,
    interop_exchange_count = 3
};

static inline void interop_fill (uint8_t *data_, size_t size_, unsigned id_)
{
    for (size_t i = 0; i < size_; ++i)
        data_[i] = (uint8_t) (i * 7 + i / 256 + id_);
}

static inline size_t interop_packet (uint8_t *frame_, unsigned trial_, unsigned exchange_)
{
    const size_t size = exchange_ == interop_exchange_count ? interop_max_payload
                                                            : interop_small_datagram_payload;
    const size_t body = size - interop_header_size;
    frame_[0] = 0;
    frame_[1] = interop_header_size;
    frame_[2] = 0;
    frame_[3] = 0;
    frame_[4] = (uint8_t) (body >> 8);
    frame_[5] = (uint8_t) body;
    interop_fill (frame_ + interop_packet_prefix, size, trial_ + exchange_);
    return interop_packet_prefix + size;
}

#endif
