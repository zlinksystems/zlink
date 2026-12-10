/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "../../../../../../runtime/wire/generated/cpp/service_wire_constants.hpp"

#include <zlink/framework/contracts/locations/stores.hpp>
#include <zlink/framework/detail/utf8.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string_view>

namespace zlink::framework::runtime
{

namespace location_store_limits
{
inline constexpr std::int64_t max_time = 9223372036854LL;
inline constexpr std::size_t key_bytes = 1024;
inline constexpr std::size_t write_keys = 2048;
inline constexpr std::size_t value_bytes = 1024u * 1024u;
inline constexpr std::size_t write_bytes = 4u * 1024u * 1024u;
inline constexpr std::size_t scan_page_bytes = 4u * 1024u * 1024u;
inline constexpr std::size_t scan_page_items = 1000;
inline constexpr std::size_t scan_cursor_bytes = 4096;
inline constexpr std::size_t scan_item_overhead = 128;
inline constexpr std::size_t relocation_reference_bytes = protocol::relocationReferenceBytes;
inline constexpr std::size_t relocation_blob_bytes = 64u * 1024u * 1024u + 23u;

inline std::int64_t retention_expiry (std::int64_t store_now, std::chrono::milliseconds retention)
{
    if (retention.count () > max_time - store_now)
        throw std::invalid_argument ("Store retention exceeds the expiry bound.");
    return store_now + retention.count ();
}

inline std::chrono::sys_time<std::chrono::milliseconds>
retention_expiry (std::chrono::sys_time<std::chrono::milliseconds> store_now,
                  std::chrono::milliseconds retention)
{
    return std::chrono::sys_time<std::chrono::milliseconds> (std::chrono::milliseconds (
      retention_expiry (store_now.time_since_epoch ().count (), retention)));
}

inline bool is_valid_key (std::string_view key)
{
    return !key.empty () && key.size () <= key_bytes
           && zlink::framework::detail::is_valid_utf8 (key);
}

inline void validate_key (std::string_view key)
{
    if (!is_valid_key (key))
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
        || !zlink::framework::detail::is_valid_utf8 (request.prefix))
        throw std::invalid_argument ("Invalid Location Store scan prefix.");
    if (request.limit == 0 || request.limit > scan_page_items)
        throw std::invalid_argument ("Invalid Location Store scan limit.");
    if (request.cursor
        && (request.cursor->value.empty () || request.cursor->value.size () > scan_cursor_bytes
            || !zlink::framework::detail::is_valid_utf8 (request.cursor->value)))
        throw std::invalid_argument ("Invalid Location Store scan cursor.");
}

inline constexpr std::size_t encoded_scan_item_bytes (std::size_t key_bytes,
                                                      std::size_t value_bytes)
{
    return key_bytes + value_bytes + scan_item_overhead;
}
}
}
