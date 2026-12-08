/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/diagnostics/diagnostic_event_sink.hpp"

#include <array>
#include <regex>
#include <typeinfo>

namespace zlink::framework::detail
{

diagnostic_event_sink_t::exception_summary_t
diagnostic_event_sink_t::exception_summary (const std::exception_ptr &exception)
{
    if (!exception)
        return {};
    exception_summary_t summary;
    try {
        std::rethrow_exception (exception);
    }
    catch (const std::exception &error) {
        summary.type = typeid (error).name ();
        summary.message = error.what ();
    }
    catch (...) {
        summary.type = "non-standard exception";
        summary.message = "non-standard exception";
    }
    const auto line_end = summary.message.find_first_of ("\r\n");
    if (line_end != std::string::npos)
        summary.message.resize (line_end);
    static const std::array<std::pair<std::regex, std::string>, 4> credential_patterns{
      std::pair{std::regex (R"(Authorization\s*:\s*(?:(?:Bearer|Basic)\s+)?[^\s,;]+)",
                            std::regex_constants::icase),
                std::string ("Authorization: <redacted>")},
      std::pair{std::regex (R"(Bearer\s+[^\s,;]+)", std::regex_constants::icase),
                std::string ("Bearer <redacted>")},
      std::pair{std::regex (R"(password\s*=\s*[^\s,;]+)", std::regex_constants::icase),
                std::string ("password=<redacted>")},
      std::pair{std::regex (R"(token\s*=\s*[^\s,;]+)", std::regex_constants::icase),
                std::string ("token=<redacted>")}};
    for (const auto &[pattern, replacement] : credential_patterns) {
        summary.message = std::regex_replace (summary.message, pattern, replacement);
    }
    if (summary.message.size () > error_message_max_length)
        summary.message.resize (error_message_max_length);
    return summary;
}

} // namespace zlink::framework::detail
