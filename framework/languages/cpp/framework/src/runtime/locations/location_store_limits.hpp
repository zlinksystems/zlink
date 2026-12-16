/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <charconv>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <system_error>
#include <string_view>

namespace zlink::framework::runtime
{

namespace location_store_limits
{
inline constexpr std::size_t key_bytes = 1024;
inline constexpr std::size_t write_keys = 2048;
inline constexpr std::size_t value_bytes = 1024u * 1024u;
inline constexpr std::size_t write_bytes = 4u * 1024u * 1024u;
inline constexpr std::size_t scan_cursor_bytes = 4096;
inline constexpr std::size_t scan_page_bytes = 4u * 1024u * 1024u;
inline constexpr std::size_t scan_page_items = 1000;
inline constexpr std::size_t relocation_blob_bytes = 64u * 1024u * 1024u + 23u;

inline void validate_scan_cursor (std::string_view cursor)
{
    if (cursor.empty () || cursor.size () > scan_cursor_bytes)
        throw std::invalid_argument ("Location Store scan cursor must contain 1..4096 bytes.");
}

// Accepts a cursor field only when it is non-empty ASCII decimal digits that
// from_chars consumes completely (no sign, no space, no trailing characters).
inline bool parse_scan_cursor_field (std::string_view field, std::uint64_t &value)
{
    if (field.empty ())
        return false;
    const char *const end = field.data () + field.size ();
    const auto parsed = std::from_chars (field.data (), end, value, 10);
    return parsed.ec == std::errc{} && parsed.ptr == end;
}

// Cursor layout: "<epoch>:<snapshot>:<offset>". Returns false when malformed.
inline bool parse_scan_cursor (std::string_view cursor,
                               std::uint64_t &epoch,
                               std::uint64_t &snapshot,
                               std::uint64_t &offset)
{
    const auto first = cursor.find (':');
    if (first == std::string_view::npos)
        return false;
    const auto second = cursor.find (':', first + 1);
    if (second == std::string_view::npos)
        return false;
    return parse_scan_cursor_field (cursor.substr (0, first), epoch)
           && parse_scan_cursor_field (cursor.substr (first + 1, second - first - 1), snapshot)
           && parse_scan_cursor_field (cursor.substr (second + 1), offset);
}
}

}
