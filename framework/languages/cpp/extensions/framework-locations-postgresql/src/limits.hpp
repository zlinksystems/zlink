/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/location_store_limits.hpp"
#include "../../../../../runtime/wire/generated/cpp/service_wire_constants.hpp"

#include <zlink/framework/contracts/locations/stores.hpp>
#include <zlink/framework/detail/utf8.hpp>

#include <chrono>
#include <cstdint>
#include <stdexcept>

namespace zlink::framework::postgresql::detail::pg_limits
{
inline constexpr std::int64_t max_time = 9223372036854LL;
inline constexpr auto key_bytes = runtime::location_store_limits::key_bytes;
inline constexpr auto value_bytes = runtime::location_store_limits::value_bytes;
inline constexpr std::size_t scan_page_bytes = 4u * 1024u * 1024u;
inline constexpr std::size_t scan_page_items = 1000;
inline constexpr std::size_t scan_cursor_bytes = 4096;
inline constexpr std::size_t scan_item_overhead = 128;
inline constexpr std::size_t relocation_reference_bytes =
  runtime::protocol::relocationReferenceBytes;
inline constexpr std::size_t relocation_blob_bytes = 64u * 1024u * 1024u + 23u;

inline std::int64_t retention_expiry (std::int64_t now, std::chrono::milliseconds retention)
{
    if (now < 0 || now > max_time || retention.count () > max_time - now)
        throw std::invalid_argument ("Store retention exceeds the expiry bound.");
    return now + retention.count ();
}

inline void validate_key (std::string_view key)
{
    if (key.empty () || key.size () > key_bytes || !zlink::framework::detail::is_valid_utf8 (key))
        throw std::invalid_argument ("Invalid Location Store key.");
}

inline void validate_relocation_reference (std::string_view reference)
{
    if (reference.empty () || reference.size () > relocation_reference_bytes
        || !zlink::framework::detail::is_valid_utf8 (reference))
        throw std::invalid_argument ("Invalid Relocation Store reference.");
}

inline void validate_scan_request (const store_scan_request_t &request)
{
    if (request.prefix.size () > key_bytes
        || !zlink::framework::detail::is_valid_utf8 (request.prefix) || request.limit == 0
        || request.limit > scan_page_items)
        throw std::invalid_argument ("Invalid Location Store scan request.");
}

inline bool valid_scan_cursor (std::string_view cursor)
{
    return !cursor.empty () && cursor.size () <= scan_cursor_bytes
           && zlink::framework::detail::is_valid_utf8 (cursor);
}

inline constexpr std::size_t encoded_scan_item_bytes (std::size_t key, std::size_t value)
{
    return key + value + scan_item_overhead;
}
}
