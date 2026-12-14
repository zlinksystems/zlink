/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <cstdint>
#include <string_view>

namespace zlink::framework::postgresql::detail
{
using lock_number_override_t = std::int64_t (*) (std::string_view key);
void set_lock_number_override_for_test (lock_number_override_t mapping);
}
