/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/execution/serial_application_record.hpp"

namespace zlink::framework::detail
{
// A retained Actor send keeps its wire header after the application body has
// moved to the execution queue. Its terminal belongs to that original flow.
inline void trace_actor_send_drop (const dispatch_options_t &options,
                                   std::string_view actor_id,
                                   const runtime::serial_application_record_t *accepted,
                                   std::string_view packet_name = {},
                                   const runtime::flow_value_t *flow = nullptr)
{
    message_flow_tracer_t tracer (options);
    tracer.trace (message_flow_outcome_t::dropped, [&] {
        message_flow_event_t event{message_flow_outcome_t::dropped,
                                   dispatch_error_surface_t::spot_actor,
                                   dispatch_message_kind_t::actor_send, std::string (packet_name)};
        event.actor_id = std::string (actor_id);
        event.reason = message_flow_reason_t::stale_target;
        if (flow) {
            event.flow_id = flow->flow_id;
            event.flow_origin = flow->origin;
        }
        if (accepted && accepted->identity ()) {
            const auto header_part = accepted->application_header ();
            const auto header = decode_actor_packet_header (
              header_part, stream_message_kind_t::send, tracer.capture_enabled ());
            if (header) {
                event.packet_name = header.value ().message_name;
                event.correlation_id = header.value ().correlation_id;
                if (header.value ().flow_id) {
                    event.flow_id = header.value ().flow_id;
                    event.flow_origin = header.value ().flow_origin;
                }
            }
        }
        return event;
    });
}
} // namespace zlink::framework::detail
