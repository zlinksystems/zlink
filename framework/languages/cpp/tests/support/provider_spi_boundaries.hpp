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
using runtime::location_store_limits::relocation_blob_bytes;
using runtime::location_store_limits::scan_cursor_bytes;
using runtime::location_store_limits::scan_page_bytes;
using runtime::location_store_limits::scan_page_items;
using runtime::location_store_limits::value_bytes;
using runtime::location_store_limits::write_bytes;
using runtime::location_store_limits::write_keys;

inline std::vector<std::byte> spi_bytes (std::string_view value)
{
    const auto input = std::as_bytes (std::span (value));
    return {input.begin (), input.end ()};
}

template <typename T> void expect_store_failure (const result_t<T> &result)
{
    ASSERT_FALSE (result);
    ASSERT_NE (result.error (), nullptr);
    EXPECT_EQ (result.error_kind (), framework_error_kind_t::internal_failure);
}
}
