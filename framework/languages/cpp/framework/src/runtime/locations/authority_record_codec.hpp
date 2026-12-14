/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <cstddef>
#include <string_view>
#include <vector>

namespace zlink::framework
{
struct authority_snapshot_t;

namespace runtime
{
std::vector<std::byte> encode_authority (const authority_snapshot_t &value,
                                         std::string_view visible_version = {});
}
} // namespace zlink::framework
