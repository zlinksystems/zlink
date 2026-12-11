/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"

#include "runtime/mesh/raw_mesh_node_internal.hpp"
#include "runtime/disconnect_rid.hpp"
#include "runtime/mesh/receive_path_probe.hpp"
#include <zlink/framework/contracts/configuration/mesh_node.hpp>
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/mesh/service_channel_membership.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"

#include <array>
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/dispatch/application_job_receive_flow.hpp"
#include "runtime/dispatch/blocking_task.hpp"
#include "runtime/transport/listener_identity.hpp"

#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/protocol/service_record_codec.hpp"

#include <service_wire_pilot_codec.hpp>
#include <service_wire_codec.hpp>

#include <zlink/Contracts/Core/byte_count.hpp>
#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/events.hpp>
#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Errors/errors.hpp>
#include <zlink/Contracts/Sockets/results.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>


#include <nlohmann/json.hpp>
#include <opentelemetry/metrics/provider.h>

#include <algorithm>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>

namespace zlink::framework::runtime::mesh
{

using raw_mesh_reply_detail::request_metric_terminal;

bool raw_mesh_node_owner_t::reply_infrastructure (service_mailbox_reply_view_t request,
                                                  std::vector<std::uint8_t> header)
{
    if (request.source_routing_id.empty () || !request.correlation) {
        throw std::invalid_argument ("raw mesh infrastructure reply requires a request record");
    }
    const auto local = _topology.local_descriptor ();
    if (request.source_routing_id == local.node_routing_id) {
        return _operations->complete (
          operation_id (local.lifecycle_generation, *request.correlation),
          detail::backend::materialize_binding_part (
            protocol::pack_infrastructure_reply ({std::move (header)})));
    }
    if (!request.reply_token ())
        return false;
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        port = _port;
    }
    if (!port)
        return false;
    detail::backend::raw_message_t parts{std::move (header)};
    return port->reply (request.source_rid (), *request.reply_token (), std::move (parts));
}

bool raw_mesh_node_owner_t::reply_user_spot_create (
  service_mailbox_reply_view_t request,
  result_t<protocol::user_spot_create_reply_t> outcome,
  std::optional<protocol::application_payload_t> application_reply)
{
    if (!request.correlation
        || (outcome && outcome.value ().header.correlation != *request.correlation))
        throw std::invalid_argument ("User Spot create reply correlation does not match");
    if (application_reply && (!outcome || outcome.value ().header.terminal_result != 0))
        throw std::invalid_argument ("failed User Spot create reply cannot carry a payload");
    const auto local = _topology.local_descriptor ();
    const bool local_source = request.source_routing_id == local.node_routing_id;
    auto parts = result_t<detail::backend::raw_message_t>::success ({});
    if (outcome) {
        const auto &reply = outcome.value ();
        if (local_source) {
            parts.value ().push_back (protocol::encode_user_spot_create_reply (
              reply.header.correlation, reply.header.terminal_result, reply.header.failure_code,
              reply.result, reply.spot_id, reply.object_generation));
            if (application_reply)
                parts.value ().push_back (protocol::encode_application_payload (*application_reply));
        } else {
            parts.value () = protocol::encode_service_infrastructure_reply (
              reply, application_reply ? &*application_reply : nullptr);
        }
    } else {
        parts = detail::propagate_failure<detail::backend::raw_message_t> (
          outcome, "User Spot creation failed");
    }
    if (local_source) {
        return _operations->complete (
          operation_id (local.lifecycle_generation, *request.correlation),
          parts ? result_t<zlink::message_t>::success (detail::backend::materialize_binding_part (
                    protocol::pack_infrastructure_reply (parts.value ())))
                : detail::propagate_failure<zlink::message_t> (parts, "User Spot creation failed"));
    }
    if (!parts) {
        const auto failure =
          messaging::request_failure_mapper_t{}.target_failure_reply (parts.exception ());
        parts = result_t<detail::backend::raw_message_t>::success (
          protocol::encode_service_infrastructure_reply (
            protocol::user_spot_create_reply_t{
              {*request.correlation, failure->terminal_result, failure->failure_code},
              protocol::user_spot_create_result_t::rejected, {}, 0}, nullptr));
    }
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        port = _port;
    }
    if (!port)
        return false;
    return port->reply (request.source_rid (), *request.reply_token (), std::move (parts.value ()));
}

bool raw_mesh_node_owner_t::reply_actor_create (
  service_mailbox_reply_view_t request,
  const protocol::actor_create_reply_t &reply,
  std::optional<protocol::application_payload_t> application_reply)
{
    if (!request.correlation || reply.header.correlation != *request.correlation)
        throw std::invalid_argument ("Actor create reply correlation does not match");
    if (reply.header.terminal_result != 0 && application_reply)
        throw std::invalid_argument ("failed Actor create reply cannot carry a payload");
    const auto local = _topology.local_descriptor ();
    if (request.source_routing_id == local.node_routing_id) {
        detail::backend::raw_message_t parts{protocol::encode_actor_create_reply (
          reply.header.correlation, reply.header.terminal_result, reply.header.failure_code,
          reply.result, reply.node_routing_id, reply.actor_id, reply.object_generation)};
        if (application_reply)
            parts.push_back (protocol::encode_application_payload (*application_reply));
        return _operations->complete (
          operation_id (local.lifecycle_generation, *request.correlation),
          detail::backend::materialize_binding_part (protocol::pack_infrastructure_reply (parts)));
    }
    auto parts = protocol::encode_service_infrastructure_reply (
      reply, application_reply ? &*application_reply : nullptr);
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        port = _port;
    }
    if (!port)
        return false;
    return port->reply (request.source_rid (), *request.reply_token (), std::move (parts));
}

bool raw_mesh_node_owner_t::reply_actor_join (
  service_mailbox_reply_view_t request,
  const protocol::actor_join_result_t &join_result,
  const std::optional<protocol::actor_join_reply_spot_ref_t> &spot,
  std::uint64_t membership_epoch,
  std::uint32_t receive_chunk_limit_bytes,
  std::uint32_t terminal_result,
  std::uint32_t failure_code,
  std::optional<protocol::application_payload_t> application_reply)
{
    if (!request.correlation || request.source_routing_id.empty () || !request.reply_token ())
        return false;
    if (terminal_result != 0 && application_reply) {
        throw std::invalid_argument ("failed Actor join reply cannot carry a payload");
    }
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        port = _port;
    }
    if (!port)
        return false;
    std::optional<zlink::message_t> body;
    if (application_reply)
        body.emplace (protocol::encode_service_payload_frame (*application_reply));
    std::vector<zlink::message_t> parts;
    parts.push_back (protocol::encode_actor_join_service_reply (
      {{*request.correlation, terminal_result, failure_code}, join_result, spot,
       membership_epoch, receive_chunk_limit_bytes},
      application_reply ? &*application_reply : nullptr,
      body ? std::optional{body->size ()} : std::nullopt));
    if (body)
        parts.push_back (std::move (*body));
    return port->reply (request.source_rid (), *request.reply_token (), std::move (parts));
}

bool raw_mesh_node_owner_t::reply_instance_spot_activation (
  service_mailbox_reply_view_t request,
  std::uint32_t terminal_result,
  std::uint32_t failure_code,
  std::optional<protocol::application_payload_t> application_reply)
{
    if (!request.correlation) {
        return true;
    }
    if (terminal_result != 0 && application_reply) {
        throw std::invalid_argument (
          "failed Instance Spot activation reply cannot carry a payload");
    }
    const auto local = _topology.local_descriptor ();
    // Recovery has no native token. The original Core request owns its terminal;
    // replay cannot create a new reply leg after that connection was lost.
    if (request.source_routing_id != local.node_routing_id && !request.reply_token ())
        return false;
    const protocol::reply_header_t terminal{*request.correlation, terminal_result, failure_code};
    if (request.source_routing_id == local.node_routing_id) {
        detail::backend::raw_message_t parts{
          protocol::encode_reply_header (terminal.correlation, terminal_result, failure_code)};
        if (application_reply)
            parts.push_back (protocol::encode_application_payload (*application_reply));
        return _operations->complete (
          operation_id (local.lifecycle_generation, *request.correlation),
          detail::backend::materialize_binding_part (protocol::pack_infrastructure_reply (parts)),
          {}, request_metric_terminal (terminal));
    }
    std::optional<std::vector<std::uint8_t>> payload;
    if (application_reply)
        payload = protocol::encode_raw_application_payload (*application_reply);
    detail::backend::raw_message_t parts{protocol::encode_route_mesh_reply (
      protocol::command::instanceSpot, terminal, application_reply ? &*application_reply : nullptr,
      payload ? std::optional{payload->size ()} : std::nullopt)};
    if (payload)
        parts.push_back (std::move (*payload));
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        port = _port;
    }
    if (!port)
        return false;
    return port->reply (request.source_rid (), *request.reply_token (), std::move (parts));
}

bool raw_mesh_node_owner_t::reply_user_spot_close (service_mailbox_reply_view_t request,
                                                   const protocol::user_spot_close_reply_t &reply)
{
    if (!request.correlation || reply.header.correlation != *request.correlation) {
        throw std::invalid_argument ("User Spot close reply correlation does not match");
    }
    if (request.source_routing_id == _topology.local_descriptor ().node_routing_id)
        return reply_infrastructure (
          request, protocol::encode_user_spot_close_reply (
                     reply.header.correlation, reply.header.terminal_result,
                     reply.header.failure_code, reply.closed));
    return reply_infrastructure (request, protocol::encode_service_infrastructure_reply (reply));
}

} // namespace zlink::framework::runtime::mesh
