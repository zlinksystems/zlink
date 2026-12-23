/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/messaging/envelope_codec.hpp"

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace zlink::framework::detail
{

/// Builds the callback a handler entry runs to give the permit of its job back. Without a filter
/// the entry runs before the dispatch returns, so the permit stays with the job and the callback
/// allocates nothing. A filter may outlive the dispatch, so its callback owns the permit.
inline std::function<void ()>
permit_handler_entry (runtime::application_job_queue_t::permit_t &permit, bool filtered)
{
    if (!permit)
        return {};
    if (!filtered)
        return [held = &permit] { held->release_for_handler_entry (); };
    auto job = std::make_shared<runtime::application_job_queue_t::permit_t> (std::move (permit));
    return [job = std::move (job)] { job->release_for_handler_entry (); };
}

/// Adds the `dispatched` trace to a handler entry when tracing is on. The callback owns everything
/// it reads, because an abandoned filter continuation may enter after the dispatch has finished.
inline std::function<void ()>
trace_handler_entry (std::function<void ()> before,
                     const dispatch_options_t &options,
                     const runtime::messaging::envelope_header_t &header,
                     const std::string &channel_name,
                     dispatch_message_kind_t kind)
{
    if (kind == dispatch_message_kind_t::publish
        || !message_flow_tracer_t (options).enabled_for (message_flow_outcome_t::dispatched))
        return before;
    auto owned = header;
    owned.ensure_owned ();
    return [before = std::move (before), &options, header = std::move (owned), channel_name, kind] {
        if (before)
            before ();
        message_flow_tracer_t flow (options);
        if (flow.enabled_for (message_flow_outcome_t::dispatched)) {
            flow.trace (message_flow_outcome_t::dispatched,
                        header.flow_id ? std::string_view (*header.flow_id) : std::string_view{},
                        [&] {
                            message_flow_event_t event{message_flow_outcome_t::dispatched,
                                                       dispatch_error_surface_t::channel,
                                                       kind,
                                                       header.message_name,
                                                       channel_name,
                                                       header.topic,
                                                       header.correlation_id,
                                                       std::nullopt,
                                                       std::nullopt,
                                                       std::nullopt,
                                                       std::nullopt};
                            event.flow_id = header.flow_id;
                            event.flow_origin = header.flow_origin;
                            return event;
                        });
        }
    };
}

} // namespace zlink::framework::detail
