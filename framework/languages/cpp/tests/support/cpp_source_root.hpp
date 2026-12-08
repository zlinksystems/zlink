/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once
#include <cstdlib>
#include <filesystem>
#include <stdexcept>

namespace zlink::framework::test
{
// CTest passes the absolute framework/languages/cpp directory in
// ZLINK_CPP_SOURCE_ROOT (zlink_framework_cpp_add_test in CMakeLists.txt).
// Tests must not derive source locations from __FILE__: ccache with
// CCACHE_BASEDIR rewrites it to a relative path.
inline std::filesystem::path cpp_source_root ()
{
    const char *const value = std::getenv ("ZLINK_CPP_SOURCE_ROOT");
    if (value == nullptr || *value == '\0')
        throw std::runtime_error ("ZLINK_CPP_SOURCE_ROOT is not set; run this test through ctest");
    return std::filesystem::path (value);
}

// The one place that knows cpp_source_root () is <repo>/framework/languages/cpp.
inline std::filesystem::path repository_root ()
{
    return cpp_source_root ().parent_path ().parent_path ().parent_path ();
}
} // namespace zlink::framework::test
