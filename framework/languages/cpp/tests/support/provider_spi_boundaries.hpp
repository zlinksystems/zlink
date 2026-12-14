/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/location_store_limits.hpp"
#include <zlink/framework/contracts/locations/stores.hpp>
#include <gtest/gtest.h>
#include <chrono>
#include <span>

namespace zlink::framework::test
{
using namespace std::chrono_literals;
using runtime::location_store_limits::key_bytes;
using runtime::location_store_limits::value_bytes;
using runtime::location_store_limits::write_bytes;
using runtime::location_store_limits::write_keys;
inline constexpr std::size_t scan_page_bytes = 4u * 1024u * 1024u;
inline constexpr std::size_t scan_page_items = 1000;
inline constexpr std::size_t scan_cursor_bytes = 4096;
inline constexpr std::size_t relocation_blob_bytes = 64u * 1024u * 1024u + 23u;

inline std::vector<std::byte> spi_bytes (std::string_view value)
{
    const auto input = std::as_bytes (std::span (value));
    return {input.begin (), input.end ()};
}
}
