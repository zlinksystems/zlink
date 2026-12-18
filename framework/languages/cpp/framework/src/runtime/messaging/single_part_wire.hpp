/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

// EXPERIMENT (#56, plan B): a ClientServer application record travels as ONE Core message part
//   [0xC5][header_length: 3 bytes, big endian][ChannelHeader bytes][body bytes]
// instead of [ChannelHeader][body]. Control records stay single-part protobuf service records;
// the marker byte tells them apart (a service record never starts with tag 0xC5). The sender
// joins at the socket boundary and the receiver splits back so the layers above keep seeing two
// parts. The split copies header and body once each; a production form would hand out slices.

#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/codecs/wire_body.hpp>
#include <zlink/Contracts/Messaging/received.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

namespace zlink::framework::runtime::messaging
{
// Experiment switch (env ZLINK_CPP_SINGLE_PART, read once): 0 = [header, body] two parts (default),
// 1 = one part, payload copied once into the joined record, 2 = one part, payload joined straight
// from the serializer scratch buffer.
inline int wire_mode () noexcept
{
    static const int mode = [] {
        const char *value = std::getenv ("ZLINK_CPP_SINGLE_PART");
        const int parsed = value == nullptr ? 2 : std::atoi (value);
        if (parsed != 0)
            std::fprintf (stderr, "zlink-cpp single-part wire mode=%d\n", parsed);
        return parsed;
    }();
    return mode;
}

inline constexpr std::uint8_t single_part_marker = 0xC5;
inline constexpr std::size_t single_part_prefix = 4;

inline zlink::message_t join_single_part (const zlink::message_t &header,
                                          const zlink::message_t &body)
{
    const std::size_t header_size = header.size ();
    if (header_size > 0xFFFFFFu)
        throw std::length_error ("ChannelHeader is too large for the single-part wire");
    zlink::message_t joined (single_part_prefix + header_size + body.size ());
    auto *out = reinterpret_cast<std::uint8_t *> (joined.data ());
    out[0] = single_part_marker;
    out[1] = static_cast<std::uint8_t> (header_size >> 16);
    out[2] = static_cast<std::uint8_t> (header_size >> 8);
    out[3] = static_cast<std::uint8_t> (header_size);
    if (header_size != 0)
        std::memcpy (out + single_part_prefix, header.data (), header_size);
    if (body.size () != 0)
        std::memcpy (out + single_part_prefix + header_size, body.data (), body.size ());
    return joined;
}

inline bool is_single_part_record (const zlink::message_t &message) noexcept
{
    return message.size () >= single_part_prefix
           && static_cast<std::uint8_t> (message.data ()[0]) == single_part_marker;
}

struct single_part_view_t
{
    std::span<const std::byte> header;
    std::span<const std::byte> body;
};

// Zero-copy view of a single-part application record's [header, body] spans. The returned spans
// borrow the underlying message buffer and avoid slice/holder allocations when decoding in place.
inline std::optional<single_part_view_t> view_single_part (const zlink::message_t &message) noexcept
{
    if (!is_single_part_record (message))
        return std::nullopt;
    const auto bytes = message.bytes ();
    const auto *in = reinterpret_cast<const std::uint8_t *> (bytes.data ());
    const std::size_t header_size =
      (static_cast<std::size_t> (in[1]) << 16) | (static_cast<std::size_t> (in[2]) << 8) | in[3];
    if (single_part_prefix + header_size > bytes.size ())
        return std::nullopt;
    return single_part_view_t{bytes.subspan (single_part_prefix, header_size),
                              bytes.subspan (single_part_prefix + header_size)};
}

inline std::pair<zlink::message_t, zlink::message_t> split_single_part (zlink::message_t &&message)
{
    const auto *in = reinterpret_cast<const std::uint8_t *> (message.data ());
    const std::size_t header_size =
      (static_cast<std::size_t> (in[1]) << 16) | (static_cast<std::size_t> (in[2]) << 8) | in[3];
    if (single_part_prefix + header_size > message.size ())
        throw std::length_error ("single-part record header length exceeds the message");
    const auto body_size = message.size () - single_part_prefix - header_size;
    auto *holder = new zlink::framework::detail::buffer_holder_t (std::move (message));
    try {
        auto header =
          zlink::framework::detail::slice_message (*holder, single_part_prefix, header_size);
        auto body = zlink::framework::detail::slice_message (
          *holder, single_part_prefix + header_size, body_size);
        zlink::framework::detail::release_buffer_holder (nullptr, holder);
        return {std::move (header), std::move (body)};
    }
    catch (...) {
        zlink::framework::detail::release_buffer_holder (nullptr, holder);
        throw;
    }
}

// Turns a received single-part application record back into [header, body].
inline void normalize_single_part (std::vector<zlink::message_t> &parts)
{
    if (parts.size () != 1 || !is_single_part_record (parts.front ()))
        return;
    auto split = split_single_part (std::move (parts.front ()));
    parts.clear ();
    parts.push_back (std::move (split.first));
    parts.push_back (std::move (split.second));
}

inline void normalize_single_part (zlink::received_t &received)
{
    if (received.parts ().size () == 1)
        normalize_single_part (received.parts ());
}

// Joins the encoded header with a payload straight into one Core-owned message (the payload is
// copied once, from the serializer scratch buffer when it is borrowed).
inline zlink::message_t join_single_part (const zlink::message_t &header,
                                          zlink::framework::detail::wire_body_t &&body)
{
    if (!body.is_borrowed)
        return join_single_part (header, body.message);
    const std::size_t header_size = header.size ();
    if (header_size > 0xFFFFFFu)
        throw std::length_error ("ChannelHeader is too large for the single-part wire");
    zlink::message_t joined (single_part_prefix + header_size + body.borrowed.size ());
    auto *out = reinterpret_cast<std::uint8_t *> (joined.data ());
    out[0] = single_part_marker;
    out[1] = static_cast<std::uint8_t> (header_size >> 16);
    out[2] = static_cast<std::uint8_t> (header_size >> 8);
    out[3] = static_cast<std::uint8_t> (header_size);
    if (header_size != 0)
        std::memcpy (out + single_part_prefix, header.data (), header_size);
    if (!body.borrowed.empty ())
        std::memcpy (out + single_part_prefix + header_size, body.borrowed.data (),
                     body.borrowed.size ());
    return joined;
}

// Joins an outgoing [header, body] pair; any other shape is returned unchanged.
inline std::vector<zlink::message_t> join_single_part (std::vector<zlink::message_t> parts)
{
    if (parts.size () != 2 || wire_mode () == 0)
        return parts;
    std::vector<zlink::message_t> joined;
    joined.push_back (join_single_part (parts[0], parts[1]));
    return joined;
}

// The parts to submit for a channel record: one joined part in the experiment modes, else the
// plain [header, body] pair.
inline std::vector<zlink::message_t> record_parts (zlink::message_t header,
                                                   zlink::framework::detail::wire_body_t &&body)
{
    std::vector<zlink::message_t> parts;
    if (wire_mode () == 0) {
        body.own ();
        parts.push_back (std::move (header));
        parts.push_back (std::move (body.message));
        return parts;
    }
    parts.push_back (join_single_part (header, std::move (body)));
    return parts;
}
} // namespace zlink::framework::runtime::messaging
