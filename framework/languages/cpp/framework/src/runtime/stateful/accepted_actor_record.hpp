/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"

#include <chrono>
#include <optional>
#include <utility>

namespace zlink::framework::runtime::stateful
{
// The consumer sees the accepted payload only for this call. Canonical bytes
// remain with the turn; reading a dispatch view does not rebuild its metadata.
template <typename Consumer>
auto with_accepted_application (const turn_record_t &turn, Consumer &&consumer)
{
    if (turn.application_record) {
        const auto &record = *turn.application_record;
        const auto &application = std::visit (
          [] (const auto &body) -> const protocol::application_payload_t & {
              return body.application;
          },
          record.body);
        return std::forward<Consumer> (consumer) (record.kind, application);
    }
    if (turn.frozen_record) {
        const auto record = protocol::project_saved_record (*turn.frozen_record);
        if (!record.application)
            throw protocol::service_wire_error_t ("accepted turn has no application payload");
        return std::forward<Consumer> (consumer) (record.kind, *record.application);
    }
    const auto record = protocol::decode_frozen_record (turn.payload);
    if (!record.application)
        throw protocol::service_wire_error_t ("accepted turn has no application payload");
    return std::forward<Consumer> (consumer) (record.kind, *record.application);
}

// Both native ingest and the host's local accepted-message adapter use this
// representation. Source and target authority are supplied by their existing
// admission owner; this conversion makes no routing or authority decision.
protocol::frozen_application_record_t accepted_actor_record (
  const protocol::actor_message_header_t &header,
  protocol::request_source_fence_t source,
  protocol::application_payload_t application,
  bool request,
  std::optional<std::chrono::steady_clock::time_point> received_request_deadline = std::nullopt);
protocol::frozen_application_record_t
accepted_spot_record (const protocol::spot_message_header_t &header,
                      protocol::request_source_fence_t source,
                      protocol::application_payload_t application,
                      bool request);
} // namespace zlink::framework::runtime::stateful
