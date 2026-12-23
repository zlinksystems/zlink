/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once
#include <cstdlib>
#include <filesystem>
#include <stdexcept>
#include <string>

namespace zlink::framework::test
{
// CTest passes the absolute directories below in environment variables
// (zlink_framework_cpp_add_test in CMakeLists.txt). Tests must not take them from
// a compile definition or from __FILE__: an absolute path in the compile command
// keeps sccache from sharing objects between work trees, and ccache with
// CCACHE_BASEDIR rewrites __FILE__ to a relative path.
inline std::filesystem::path test_directory (const char *variable)
{
    const char *const value = std::getenv (variable);
    if (value == nullptr || *value == '\0')
        throw std::runtime_error (std::string (variable)
                                  + " is not set; run this test through ctest");
    return std::filesystem::path (value);
}

inline std::filesystem::path cpp_source_root ()
{
    return test_directory ("ZLINK_CPP_SOURCE_ROOT");
}

// ZLINK_FRAMEWORK_CPP_REPO_ROOT can name a checkout other than the one around
// cpp_source_root (), so this does not derive from it.
inline std::filesystem::path repository_root ()
{
    return test_directory ("ZLINK_CPP_REPOSITORY_ROOT");
}

// Shared runtime inputs. ZLINK_FRAMEWORK_CPP_RUNTIME_DIR can place them outside the
// repository, so they do not derive from repository_root ().
inline std::filesystem::path runtime_fixture (const std::filesystem::path &relative)
{
    return test_directory ("ZLINK_CPP_RUNTIME_ROOT") / relative;
}

inline std::filesystem::path wire_golden_root ()
{
    return runtime_fixture ("wire/golden");
}

inline std::filesystem::path wire_golden (const std::filesystem::path &name)
{
    return wire_golden_root () / name;
}

// Files the CMake configure or build step writes for the tests.
inline std::filesystem::path cpp_build_root ()
{
    return test_directory ("ZLINK_CPP_BUILD_ROOT");
}

inline std::string tls_certificate_file ()
{
    return (cpp_build_root () / "http-client-test-certs/server.crt").string ();
}

inline std::string tls_private_key_file ()
{
    return (cpp_build_root () / "http-client-test-certs/server.key").string ();
}

inline std::filesystem::path tracked_source_manifest ()
{
    return cpp_build_root () / "layout-source-files";
}
} // namespace zlink::framework::test
