/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <cstdlib>
#include <string_view>

namespace zlink::framework::detail
{
// ZLINK_CPP_MESH_TRACE writes to stderr synchronously on the calling thread: do not enable it during
// performance measurement (framework/perf/runner/runner.py sets it only for the diagnostic operation).
inline bool mesh_trace_enabled () noexcept
{
    static const bool enabled = [] {
        const char *value = std::getenv ("ZLINK_CPP_MESH_TRACE");
        return value != nullptr && *value != '\0' && std::string_view (value) != "0";
    }();
    return enabled;
}
} // namespace zlink::framework::detail
