/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <cstdint>
#include <sstream>
#include <string_view>

namespace zlink::framework::detail
{
// Registration zero is for process-scoped diagnostics. A host record carries its existing lease ID.
void submit_diagnostic_stderr (std::string_view message, std::uint64_t registration = 0) noexcept;
void record_process_diagnostic_failure () noexcept;

template <typename Format>
void format_diagnostic_stderr (Format &&format, std::uint64_t registration = 0) noexcept
{
    try {
        std::ostringstream line;
        line.exceptions (std::ios::badbit | std::ios::failbit);
        format (line);
        submit_diagnostic_stderr (line.view (), registration);
    }
    catch (...) {
        record_process_diagnostic_failure ();
    }
}
} // namespace zlink::framework::detail
