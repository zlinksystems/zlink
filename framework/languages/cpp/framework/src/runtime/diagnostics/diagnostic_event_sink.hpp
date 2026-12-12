/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/configuration/logging.hpp>

#include <cstddef>
#include <cstdint>
#include <exception>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace zlink::framework::detail
{

struct logging_configuration_t;

class diagnostic_event_sink_t
{
  public:
    static constexpr std::size_t error_message_max_length = 512;

    struct exception_summary_t
    {
        std::string type;
        std::string message;
    };

    static std::exception_ptr innermost_exception (std::exception_ptr exception) noexcept
    {
        while (exception) {
            try {
                std::rethrow_exception (exception);
            }
            catch (const std::nested_exception &error) {
                if (auto nested = error.nested_ptr ()) {
                    exception = std::move (nested);
                    continue;
                }
            }
            catch (...) {
            }
            break;
        }
        return exception;
    }

    static exception_summary_t exception_summary (const std::exception_ptr &exception);

    static void append_field (std::vector<log_field_t> &fields, const char *key, std::string value)
    {
        fields.push_back (log_field_t{key, std::move (value)});
    }

    static void bind_log_registration (logger_t<> &logger, std::uint64_t registration);
    static std::uint64_t log_registration (const logger_t<> &logger) noexcept;

    static void log_application_failure (const logging_builder_t &logging,
                                         std::string_view message) noexcept;

    static void log_host_termination (const logger_t<> &logger,
                                      std::string message,
                                      std::vector<log_field_t> fields);

    static void write_log_record (logging_configuration_t &configuration,
                                  const log_record_t &record,
                                  void (*failure) () noexcept);

    static void write_event_log (const logger_t<> &logger,
                                 log_level_t level,
                                 std::string message,
                                 std::vector<log_field_t> fields,
                                 void (*failure) () noexcept);

    static void log_if_configured (const std::optional<logger_t<>> &logger,
                                   log_level_t level,
                                   std::string_view message,
                                   std::vector<log_field_t> fields) noexcept;
};

} // namespace zlink::framework::detail
