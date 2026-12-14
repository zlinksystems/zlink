/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <chrono>
#include <cstdint>
#include <string_view>

namespace zlink::framework::postgresql::detail
{
using lock_number_override_t = std::int64_t (*) (std::string_view key);
void set_lock_number_override_for_test (lock_number_override_t mapping);
void set_snapshot_clock_offset_for_test (std::chrono::steady_clock::duration offset);
}
