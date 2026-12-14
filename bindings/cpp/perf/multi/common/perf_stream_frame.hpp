#ifndef PERF_STREAM_FRAME_HPP
#define PERF_STREAM_FRAME_HPP

#include <zlink.hpp>

#include <cstdint>
#include <cstring>
#include <string>
#include <chrono>

namespace perf::multi
{
inline constexpr int STREAM_POLL_INTERVAL_MS = 10;
inline constexpr auto stream_poll_interval = std::chrono::milliseconds (STREAM_POLL_INTERVAL_MS);
inline constexpr uint32_t stream_max_frame_body_size = 65536;

inline void write_stream_frame_header (unsigned char *frame, size_t header_size, size_t body_size)
{
    frame[0] = static_cast<unsigned char> ((header_size >> 8) & 0xff);
    frame[1] = static_cast<unsigned char> (header_size & 0xff);
    const auto length = static_cast<uint32_t> (body_size);
    frame[2] = static_cast<unsigned char> ((length >> 24) & 0xff);
    frame[3] = static_cast<unsigned char> ((length >> 16) & 0xff);
    frame[4] = static_cast<unsigned char> ((length >> 8) & 0xff);
    frame[5] = static_cast<unsigned char> (length & 0xff);
}

inline zlink::message_t
stream_frame (const void *header, size_t header_size, const void *body, size_t body_size)
{
    zlink::message_t packet (6 + header_size + body_size);
    if (!packet.valid ())
        return packet;
    auto *frame = reinterpret_cast<unsigned char *> (packet.data ());
    write_stream_frame_header (frame, header_size, body_size);
    if (header_size)
        std::memcpy (frame + 6, header, header_size);
    if (body_size)
        std::memcpy (frame + 6 + header_size, body, body_size);
    return packet;
}

inline zlink::message_t stream_frame (const zlink::message_t &header, const zlink::message_t &body)
{
    return stream_frame (header.data (), header.size (), body.data (), body.size ());
}

inline zlink::message_t stream_frame (const std::string &body)
{
    return stream_frame (nullptr, 0, body.data (), body.size ());
}
} // namespace perf::multi

#endif
