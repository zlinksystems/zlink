/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>

namespace zlink::detail::stream_wire
{
struct unreliable_fields_t
{
    std::uint8_t channel;
    std::uint16_t binding_generation;
};

inline constexpr std::uint8_t unreliable_kind = 6;
inline constexpr std::size_t unreliable_fields_size = 3;
// core/doc/spec/core/socket/08-stream.ko.md:183 (§4.1), ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY.
inline constexpr std::size_t max_unreliable_body_bytes = 890;

// Stream Connector §§4.2–4.5 use the Send layout after these fixed fields.
inline bool valid_unreliable_fields (unreliable_fields_t fields, std::uint8_t flags) noexcept
{
    constexpr std::uint8_t request_or_compression = 0x01 | 0x04;
    constexpr std::uint8_t has_slot = 0x20;
    return !(flags & request_or_compression)
           && bool (flags & has_slot) == (fields.binding_generation != 0);
}

inline std::array<std::uint8_t, unreliable_fields_size>
encode_unreliable_fields (unreliable_fields_t fields) noexcept
{
    return {fields.channel, static_cast<std::uint8_t> (fields.binding_generation >> 8),
            static_cast<std::uint8_t> (fields.binding_generation)};
}

inline std::optional<unreliable_fields_t>
decode_unreliable_fields (std::span<const std::uint8_t> bytes, std::uint8_t flags) noexcept
{
    if (bytes.size () < unreliable_fields_size)
        return std::nullopt;
    const unreliable_fields_t fields{bytes[0],
                                     static_cast<std::uint16_t> ((bytes[1] << 8) | bytes[2])};
    if (!valid_unreliable_fields (fields, flags))
        return std::nullopt;
    return fields;
}
} // namespace zlink::detail::stream_wire
