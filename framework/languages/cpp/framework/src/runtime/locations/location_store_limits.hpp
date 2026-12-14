/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <cstddef>
#include <stdexcept>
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
}

}
