/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/diagnostics/telemetry_record.hpp"

#include <zlink/framework/contracts/errors/error.hpp>

#include <array>
#include <regex>
#include <type_traits>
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

void dispatch_options_access_t::set_logger (dispatch_options_t &options,
                                            std::optional<logger_t<>> logger)
{
    options._diagnostics_logger = std::move (logger);
    ensure_registration (options);
    if (options._diagnostics_logger)
        diagnostic_event_sink_t::bind_log_registration (*options._diagnostics_logger,
                                                        options._telemetry_registration->id);
}

template <typename Event>
void dispatch_options_access_t::submit (const dispatch_options_t &options,
                                        Event event,
                                        message_flow_log_mode_t mode) noexcept
{
    try {
        telemetry_record_t record;
        record.mode = mode;
        record.include_sizes = options.diagnostics.include_message_sizes ();
        if constexpr (std::is_same_v<Event, message_flow_event_t>)
            record.observer = options._message_flow_observer;
        else
            record.observer = options._dispatch_error_observer;
        if (event.exception) {
            try {
                std::rethrow_exception (event.exception);
            }
            catch (const framework_exception_t &error) {
                if (auto cause = detail::cause (error))
                    event.exception = std::move (cause);
            }
            catch (...) {
                // The event already holds the original exception.
            }
            auto exception = event.exception;
            if constexpr (std::is_same_v<Event, message_dispatch_error_event_t>) {
                if (event.reason == dispatch_error_reason_t::encode_error)
                    exception =
                      diagnostic_event_sink_t::innermost_exception (std::move (exception));
            }
            auto summary = diagnostic_event_sink_t::exception_summary (exception);
            if constexpr (std::is_same_v<Event, message_dispatch_error_event_t>) {
                event.error_type = std::move (summary.type);
                event.error_message = std::move (summary.message);
            } else {
                record.error = std::move (summary);
            }
        }
        if (!record.observer)
            event.exception = nullptr;
        record.event = std::move (event);
        record.logger = options._diagnostics_logger;
        submit_process_telemetry (options._telemetry_registration->id, std::move (record));
    }
    catch (...) {
        telemetry_failure_count ().fetch_add (1, std::memory_order_relaxed);
    }
}

template void dispatch_options_access_t::submit (const dispatch_options_t &,
                                                 message_flow_event_t,
                                                 message_flow_log_mode_t) noexcept;

template void dispatch_options_access_t::submit (const dispatch_options_t &,
                                                 message_dispatch_error_event_t,
                                                 message_flow_log_mode_t) noexcept;

} // namespace zlink::framework::detail
