/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/dispatch/execution.hpp>

#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/dispatch_events.hpp"

#include <functional>
#include <optional>
#include <variant>

namespace zlink::framework::detail
{
struct telemetry_record_t
{
    std::variant<message_flow_event_t, message_dispatch_error_event_t> event;
    message_flow_log_mode_t mode = message_flow_log_mode_t::off;
    bool include_sizes = false;
    std::optional<diagnostic_event_sink_t::exception_summary_t> error;
    std::optional<logger_t<>> logger;
    std::function<void (const void *)> observer;
};
} // namespace zlink::framework::detail
