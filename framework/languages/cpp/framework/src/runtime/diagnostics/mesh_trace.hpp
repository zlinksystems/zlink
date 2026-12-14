/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <cstdlib>
#include <string_view>

namespace zlink::framework::detail
{
// Enable ZLINK_CPP_MESH_TRACE only for diagnostic runs, as the Framework perf runner does.
inline bool mesh_trace_enabled () noexcept
{
    static const bool enabled = [] {
        const char *value = std::getenv ("ZLINK_CPP_MESH_TRACE");
        return value != nullptr && *value != '\0' && std::string_view (value) != "0";
    }();
    return enabled;
}
} // namespace zlink::framework::detail
