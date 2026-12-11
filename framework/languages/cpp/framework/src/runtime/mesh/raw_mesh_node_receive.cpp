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
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"

#include <array>
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/dispatch/application_job_receive_flow.hpp"
#include "runtime/dispatch/blocking_task.hpp"
#include "runtime/transport/listener_identity.hpp"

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

using receive_detail::raw_received_bytes;
using ::zlink::framework::detail::mesh_trace_enabled;

// Admission records keep the Core selected-route generation as their opaque
// connection identity (Core ROUTER §10.1); only equality is meaningful.
using detail::backend::route_connection_id;

namespace
{
bool is_application_record (protocol::command kind)
{
    switch (kind) {
        case protocol::command::nodeSend:
        case protocol::command::nodeRequest:
        case protocol::command::channelSend:
        case protocol::command::channelRequest:
        case protocol::command::spotSend:
        case protocol::command::spotRequest:
        case protocol::command::actorSend:
        case protocol::command::actorRequest:
        case protocol::command::logicalMulticast:
        case protocol::command::boundSessionSend:
            return true;
        default:
            return false;
    }
}
}

raw_mesh_pump_result_t
raw_mesh_node_owner_t::receive_next (const receive_turn_t &turn,
                                     service_liveness_registry_t::clock_t::time_point now)
{
    _last_pump_bytes.store (0, std::memory_order_relaxed);
    const auto &port = turn.port;
    if (!port)
        return raw_mesh_pump_result_t::no_data;
    // Readiness belongs to the receive turn; within it, the ROUTER is read
    // until it reports no record (08-messaging-hot-path I2).
    service_mailbox_record_t ingress;
    auto *received = &ingress;
    if (!port->receive_if_ready (received->_received, zlink::poll_event_flag_t::pollin)) {
        return raw_mesh_pump_result_t::no_data;
    }
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
    if (receive_path_probe && receive_path_probe->received)
        receive_path_probe->received (receive_path_probe->context, ingress);
#endif
    _last_pump_bytes.store (raw_received_bytes (*received), std::memory_order_relaxed);
    if (received->parts ().empty ()) {
        return raw_mesh_pump_result_t::protocol_error;
    }
    const auto &parts = received->parts ();
    const auto head = protocol::message_bytes (parts.front ());
    const bool legacy = head.size () >= protocol::prefix_size
                        && head[0] == protocol::magic[0] && head[1] == protocol::magic[1];
    const auto reply_source = received->routing_id ();
    const auto reply_token = received->reply_token ();
    auto reply_correlation = legacy && reply_token
                               ? protocol::recover_request_correlation (head) : std::nullopt;
    std::optional<protocol::command> reply_command;
    const auto reject = [&] {
        if (reply_source && reply_token && reply_correlation && *reply_correlation != 0) {
            const protocol::reply_header_t terminal{
              *reply_correlation,
              static_cast<std::uint32_t> (protocol::request_terminal_result::protocolError),
              static_cast<std::uint32_t> (protocol::framework_error_code::requestProtocolError)};
            auto frames = detail::backend::raw_message_t{
              reply_command
                ? protocol::encode_route_mesh_reply (*reply_command, terminal)
                : protocol::encode_reply_header (terminal.correlation, terminal.terminal_result,
                                                 terminal.failure_code)};
            (void) port->reply (*reply_source, *reply_token, std::move (frames));
        }
        return raw_mesh_pump_result_t::protocol_error;
    };
    const auto route_received =
      [&] (std::string owner, service_mailbox_domain_t domain,
           std::optional<std::uint64_t> correlation = std::nullopt, std::uint64_t generation = 0,
           std::optional<std::pair<std::uint64_t, std::uint64_t>> operation = std::nullopt,
           std::optional<service_bound_session_source_t> bound_session = std::nullopt) {
          ingress.owner = std::move (owner);
          ingress.domain = domain;
          ingress.correlation = correlation;
          ingress.source_node_generation = generation;
          ingress.operation = operation;
          ingress.bound_session_source = std::move (bound_session);
          return std::move (ingress);
      };
    try {
        ::zlink::framework::service::v1::ServiceRecord control;
        if (!legacy) {
            if (!protocol::parse_service_record_head (head, control))
                return reject ();
            if (control.has_node_request ()) {
                reply_command = protocol::command::nodeRequest;
                reply_correlation = control.node_request ().correlation ();
            } else if (control.has_channel_request ()) {
                reply_command = protocol::command::channelRequest;
                reply_correlation = control.channel_request ().correlation ();
            }
            protocol::validate_service_record (control, parts.size (),
                                               parts.size () > 1
                                                 ? std::optional{parts[1].size ()}
                                                 : std::nullopt);
        }
        const auto header = legacy
                              ? received->service_header ()
                              : protocol::service_wire_header_t{
                                  static_cast<protocol::command> (control.command_case ()), 0};
        if (mesh_trace_enabled ())
            trace_mesh ("receive kind=" + std::to_string (static_cast<int> (header.kind))
                        + " parts=" + std::to_string (received->parts ().size ()) + " replyToken="
                        + (received->reply_token () ? std::string ("present") : std::string ("-")));
        const auto &source_rid = *received->routing_id ();
        const auto route_generation = received->route_generation ();
        const bool handshake = header.kind == protocol::command::hello
                               || header.kind == protocol::command::admit
                               || header.kind == protocol::command::reject;
        if (handshake || header.kind == protocol::command::update) {
            if (legacy)
                return reject ();
            // Receiving HELLO or ADMIT can race the turn's earlier route observation.
            if (handshake)
                (void) apply_route_snapshot (zlink::poll_event_flag_t::pollroute);
            return dispatch_admission_record (source_rid.to_bytes (), route_generation, header.kind,
                                              control.has_reject ()
                                                ? std::nullopt
                                                : std::optional{protocol::route_mesh_descriptor (
                                                    control, source_rid.to_bytes ())},
                                              now);
        }
        const bool application = is_application_record (header.kind);
        // Only application records can claim an ended admission for their route generation.
        const auto admitted = _topology.claim_ingress_peer (
          {source_rid.data (), source_rid.size ()}, route_generation, application);
        if (!admitted) {
            if (mesh_trace_enabled ())
                trace_mesh ("record-drop reason=route-not-admitted kind="
                            + std::to_string (static_cast<int> (header.kind)));
            return raw_mesh_pump_result_t::infrastructure;
        }
        received->source_routing_id = admitted->descriptor.node_routing_id;
        if (admitted->liveness)
            admitted->liveness->record_received (now);
        if (header.kind == protocol::command::livenessProbe
            || header.kind == protocol::command::livenessAck) {
            if (legacy)
                return reject ();
            const auto record = protocol::service_liveness (control);
            std::array<std::uint8_t, sizeof (received->route_generation ())> connection_id;
            detail::backend::encode_route_connection_id (received->route_generation (),
                                                         connection_id);
            if (record.kind == protocol::command::livenessProbe) {
                const auto ack = _lane.run_sync ([this, &received, &connection_id, &record] {
                    return _liveness.acknowledge_probe_owned (received->source_routing_id,
                                                              connection_id, record.probe_id);
                });
                if (!ack)
                    return reject ();
                const auto submitted = submit_header_only (
                  received->source_routing_id,
                  protocol::encode_liveness (protocol::command::livenessAck, record.probe_id));
                if (submitted == send_start_state_t::terminated)
                    return reject ();
            } else {
                (void) _lane.run_sync ([this, &received, &connection_id, &record, now] {
                    return _liveness.acknowledge_owned (received->source_routing_id, connection_id,
                                                        record.probe_id, now);
                });
            }
            return raw_mesh_pump_result_t::infrastructure;
        }
        if (!legacy
            && (header.kind == protocol::command::relocationPrepare
                || header.kind == protocol::command::relocationData
                || header.kind == protocol::command::relocationCutover
                || header.kind == protocol::command::relocationState)) {
            if (received->reply_token ().has_value ()
                != (header.kind == protocol::command::relocationPrepare))
                return reject ();
            auto relocation = protocol::relocation_service_record (
              control, parts.size () > 1 ? protocol::message_bytes (parts[1])
                                         : std::span<const std::uint8_t>{});
            const auto source_fence = std::visit (
              [] (const auto &value)
                -> std::optional<std::pair<std::vector<std::uint8_t>, std::uint64_t>> {
                  using record_t = std::decay_t<decltype (value)>;
                  if constexpr (std::is_same_v<record_t, protocol::relocation_prepare_t>) {
                      if (value.initiator_role == protocol::relocation_role_t::source)
                          return std::pair{value.source_node_routing_id,
                                           value.source_node_generation};
                      if (value.initiator_role == protocol::relocation_role_t::target)
                          return std::pair{value.target.target_node_routing_id,
                                           value.target.target_node_generation};
                      return std::pair{value.coordinator.node_routing_id,
                                       value.coordinator.node_generation};
                  } else if constexpr (std::is_same_v<record_t, protocol::relocation_data_t>) {
                      // The record source is the original request source, not
                      // the relocation transport peer. The registered target
                      // validates the exact relocation source peer.
                      return std::nullopt;
                  } else {
                      if (value.sender_role == protocol::relocation_role_t::coordinator)
                          return std::pair{value.coordinator.node_routing_id,
                                           value.coordinator.node_generation};
                      return std::nullopt;
                  }
              },
              relocation);
            if (source_fence
                && (source_fence->first != received->source_routing_id
                    || source_fence->first != admitted->descriptor.node_routing_id
                    || source_fence->second != admitted->descriptor.lifecycle_generation)) {
                return reject ();
            }
            received->classify (header);
            received->relocation_control =
              std::make_unique<const protocol::relocation_control_t> (std::move (relocation));
            const auto local = _topology.local_descriptor ();
            return enqueue_received (route_received (owner_key (local.node_routing_id),
                                                     service_mailbox_domain_t::infrastructure,
                                                     std::nullopt,
                                                     admitted->descriptor.lifecycle_generation),
                                     raw_mesh_pump_result_t::infrastructure);
        }
        if (!legacy) {
            const ::zlink::framework::service::v1::MetadataFrame *metadata = nullptr;
            const std::string *channel = nullptr;
            switch (control.command_case ()) {
                case ::zlink::framework::service::v1::ServiceRecord::kNodeSend:
                    metadata = &control.node_send ().metadata ();
                    break;
                case ::zlink::framework::service::v1::ServiceRecord::kNodeRequest:
                    metadata = &control.node_request ().metadata ();
                    break;
                case ::zlink::framework::service::v1::ServiceRecord::kChannelSend:
                    channel = &control.channel_send ().channel_name ();
                    break;
                case ::zlink::framework::service::v1::ServiceRecord::kChannelRequest:
                    channel = &control.channel_request ().channel_name ();
                    break;
                default:
                    return reject ();
            }
            if (reply_token.has_value () != reply_command.has_value ())
                return reject ();
            auto owner = service_mailbox_t::application_owner (host::owner_kind_t::node);
            if (channel) {
                const auto local = _topology.local_descriptor ();
                if (!find_service_channel (local, *channel))
                    return reject ();
                owner = service_mailbox_t::application_owner (host::owner_kind_t::channel, *channel);
                received->service_channel = *channel;
            }
            if (metadata && !metadata->items ().empty ()) {
                std::map<std::string, std::string> entries;
                for (const auto &entry : metadata->items ())
                    entries.emplace (entry.key (), entry.value ());
                received->service_metadata = std::make_shared<const std::vector<std::uint8_t>> (
                  detail::mesh_metadata_codec_t::encode (entries));
            }
            received->classify (header);
            return enqueue_received (
              route_received (std::move (owner), service_mailbox_domain_t::application, reply_correlation,
                              admitted->descriptor.lifecycle_generation),
              raw_mesh_pump_result_t::application);
        }
        if (header.kind == protocol::command::messageFollow) {
            if (header.flags != 0 || received->parts ().size () != 1 || received->reply_token ()) {
                return reject ();
            }
            const auto notice = protocol::decode_message_follow (
              protocol::message_bytes (received->parts ().front ()));
            const auto source_matches_peer = std::visit (
              [&received, &admitted] (const auto &source) {
                  return source.target_node_routing_id == received->source_routing_id
                         && source.target_node_generation
                              == admitted->descriptor.lifecycle_generation;
              },
              notice.source);
            const auto same_object = [&notice] {
                if (const auto *source =
                      std::get_if<protocol::actor_route_fence_t> (&notice.source)) {
                    const auto *target =
                      std::get_if<protocol::actor_route_fence_t> (&notice.target);
                    return target != nullptr && source->actor_id == target->actor_id
                           && source->object_generation == target->object_generation;
                }
                const auto *source = std::get_if<protocol::spot_route_fence_t> (&notice.source);
                const auto *target = std::get_if<protocol::spot_route_fence_t> (&notice.target);
                return target != nullptr && source != nullptr && source->spot_id == target->spot_id
                       && source->object_generation == target->object_generation;
            }();
            const auto authority_generation_increases = std::visit (
              [] (const auto &source, const auto &target) {
                  using source_type = std::decay_t<decltype (source)>;
                  using target_type = std::decay_t<decltype (target)>;
                  if constexpr (!std::is_same_v<source_type, target_type>) {
                      return false;
                  } else {
                      return target.authority_owner_generation > source.authority_owner_generation;
                  }
              },
              notice.source, notice.target);
            const auto local = _topology.local_descriptor ();
            const auto target_matches_topology = std::visit (
              [&local, this] (const auto &target) {
                  if (target.target_node_routing_id == local.node_routing_id) {
                      return target.target_node_generation == local.lifecycle_generation;
                  }
                  const auto admitted_target = _topology.peer (target.target_node_routing_id);
                  return admitted_target
                         && target.target_node_generation
                              == admitted_target->descriptor.lifecycle_generation;
              },
              notice.target);
            if (!source_matches_peer || !same_object || !authority_generation_increases
                || !target_matches_topology) {
                return reject ();
            }
            return enqueue_received (
              route_received (
                owner_key (local.node_routing_id), service_mailbox_domain_t::infrastructure,
                std::nullopt, admitted->descriptor.lifecycle_generation,
                std::pair{notice.original_operation.high, notice.original_operation.low}),
              raw_mesh_pump_result_t::infrastructure);
        }
        if (header.kind == protocol::command::boundSessionSend) {
            if (header.flags != 0 || received->parts ().size () != 2 || received->reply_token ()) {
                return reject ();
            }
            const auto send = protocol::decode_bound_session_send (
              protocol::message_bytes (received->parts ().front ()));
            if (send.actor.target_node_routing_id != received->source_routing_id
                || send.actor.target_node_routing_id != admitted->descriptor.node_routing_id
                || send.actor.target_node_generation != admitted->descriptor.lifecycle_generation) {
                return reject ();
            }
            (void) protocol::decode_application_payload (
              protocol::message_bytes (received->parts ().back ()), false);
            return enqueue_received (route_received ("bound-session:" + send.actor.actor_id,
                                                     service_mailbox_domain_t::application,
                                                     std::nullopt,
                                                     admitted->descriptor.lifecycle_generation),
                                     raw_mesh_pump_result_t::application);
        }
        if (header.kind == protocol::command::boundSessionBind) {
            if (header.flags != 0 || received->parts ().size () != 1 || !received->reply_token ()) {
                return reject ();
            }
            const auto bind = protocol::decode_bound_session_bind (
              protocol::message_bytes (received->parts ().front ()));
            const auto local = _topology.local_descriptor ();
            if (bind.actor.target_node_routing_id != local.node_routing_id
                || bind.actor.target_node_generation != local.lifecycle_generation) {
                return reject ();
            }
            return enqueue_received (route_received (owner_key (local.node_routing_id),
                                                     service_mailbox_domain_t::infrastructure,
                                                     bind.correlation,
                                                     admitted->descriptor.lifecycle_generation),
                                     raw_mesh_pump_result_t::infrastructure);
        }
        if (header.kind == protocol::command::boundSessionClose) {
            if (header.flags != 0 || received->parts ().size () != 1 || !received->reply_token ())
                return reject ();
            const auto close = protocol::decode_bound_session_close (
              protocol::message_bytes (received->parts ().front ()));
            const auto local = _topology.local_descriptor ();
            return enqueue_received (route_received (owner_key (local.node_routing_id),
                                                     service_mailbox_domain_t::infrastructure,
                                                     close.correlation,
                                                     admitted->descriptor.lifecycle_generation),
                                     raw_mesh_pump_result_t::infrastructure);
        }
        if (header.kind == protocol::command::instanceSpotFollow) {
            const auto follow = protocol::decode_instance_spot_follow_header (
              protocol::message_bytes (received->parts ().front ()));
            if (received->reply_token ()
                || received->parts ().size () != (follow.has_metadata ? 3u : 2u))
                return reject ();
            if (follow.has_metadata) {
                namespace wire = protocol::generated::detail;
                wire::metadata_frame_t metadata;
                wire::reader_t reader (protocol::message_bytes (received->parts ()[1]));
                if (wire::decode_value_metadata_frame (reader, metadata) != wire::error_code::ok
                    || !reader.empty ())
                    return reject ();
            }
            (void) protocol::decode_application_payload (
              protocol::message_bytes (received->parts ().back ()), false);
            const auto local = _topology.local_descriptor ();
            return enqueue_received (route_received (owner_key (local.node_routing_id),
                                                     service_mailbox_domain_t::infrastructure),
                                     raw_mesh_pump_result_t::infrastructure);
        }
        if (header.kind == protocol::command::instanceSpot) {
            const auto activation = protocol::decode_instance_spot_activation_header (
              protocol::message_bytes (received->parts ().front ()));
            const auto expected_parts = activation.has_metadata ? 3u : 2u;
            const bool ready_send =
              !activation.request && activation.target.authority_owner_generation != 0;
            // The relocation target authenticates a Ready relay against its attempt.
            if (received->parts ().size () != expected_parts
                || (!ready_send
                    && (activation.source_node_routing_id != received->source_routing_id
                        || activation.source_node_generation
                             != admitted->descriptor.lifecycle_generation))) {
                return reject ();
            }
            const auto local = _topology.local_descriptor ();
            if (activation.target.target_node_routing_id != local.node_routing_id
                || activation.target.target_node_generation != local.lifecycle_generation
                || (activation.request != received->reply_token ().has_value ())
                || (!activation.request && activation.reply_route_id != 0)) {
                return reject ();
            }
            (void) protocol::decode_application_payload (
              protocol::message_bytes (received->parts ().back ()), false);
            return enqueue_received (
              route_received (
                owner_key (local.node_routing_id), service_mailbox_domain_t::infrastructure,
                activation.request ? std::make_optional (activation.reply_route_id) : std::nullopt,
                admitted->descriptor.lifecycle_generation),
              raw_mesh_pump_result_t::infrastructure);
        }
        if (header.kind == protocol::command::actorCreate
            || header.kind == protocol::command::userSpotCreate
            || header.kind == protocol::command::userSpotClose) {
            if (header.flags != 0 || received->parts ().size () != 1 || !received->reply_token ()) {
                return reject ();
            }
            const auto local = _topology.local_descriptor ();
            std::vector<std::uint8_t> source_node_routing_id;
            std::uint64_t source_node_generation = 0;
            std::vector<std::uint8_t> target_node_routing_id;
            std::uint64_t target_node_generation = 0;
            std::uint64_t correlation = 0;
            if (header.kind == protocol::command::actorCreate) {
                const auto create = protocol::decode_actor_create_header (
                  protocol::message_bytes (received->parts ().front ()));
                source_node_routing_id = create.source_node_routing_id;
                source_node_generation = create.source_node_generation;
                target_node_routing_id = create.reservation.target_node_routing_id;
                target_node_generation = create.reservation.target_node_generation;
                correlation = create.correlation;
            } else if (header.kind == protocol::command::userSpotCreate) {
                const auto create = protocol::decode_user_spot_create_header (
                  protocol::message_bytes (received->parts ().front ()));
                source_node_routing_id = create.source_node_routing_id;
                source_node_generation = create.source_node_generation;
                target_node_routing_id = create.reservation.target_node_routing_id;
                target_node_generation = create.reservation.target_node_generation;
                correlation = create.correlation;
            } else {
                const auto close = protocol::decode_user_spot_close_header (
                  protocol::message_bytes (received->parts ().front ()));
                source_node_routing_id = close.source_node_routing_id;
                source_node_generation = close.source_node_generation;
                target_node_routing_id = close.target.target_node_routing_id;
                target_node_generation = close.target.target_node_generation;
                correlation = close.correlation;
            }
            if (source_node_routing_id != received->source_routing_id
                || source_node_routing_id != admitted->descriptor.node_routing_id
                || source_node_generation != admitted->descriptor.lifecycle_generation
                || target_node_routing_id != local.node_routing_id
                || target_node_generation != local.lifecycle_generation) {
                return reject ();
            }
            return enqueue_received (route_received (owner_key (local.node_routing_id),
                                                     service_mailbox_domain_t::infrastructure,
                                                     correlation),
                                     raw_mesh_pump_result_t::infrastructure);
        }
        if (header.kind == protocol::command::actorJoin) {
            if (header.flags != 0 || received->parts ().empty () || received->parts ().size () > 2
                || !received->reply_token ()) {
                return reject ();
            }
            const auto decoded_canonical = [&] {
                try {
                    return protocol::decode_actor_join_28 (
                      detail::backend::copy_binding_parts (received->parts ()));
                }
                catch (const std::invalid_argument &) {
                    throw protocol::service_wire_error_t ("invalid Actor join request");
                }
            }();
            const protocol::actor_join_request_t request{
              decoded_canonical.correlation,
              {decoded_canonical.actor.id, decoded_canonical.actor.generation,
               decoded_canonical.actor.target_node_rid,
               decoded_canonical.actor.target_node_generation,
               decoded_canonical.actor.expected_authority_owner_generation,
               decoded_canonical.actor.expected_owner_lease_generation},
              decoded_canonical.entry,
              {decoded_canonical.target_spot.id, decoded_canonical.target_spot.generation,
               decoded_canonical.target_spot.target_node_rid,
               decoded_canonical.target_spot.target_node_generation,
               decoded_canonical.target_spot.expected_authority_owner_generation,
               decoded_canonical.target_spot.expected_owner_lease_generation}};
            const auto local = _topology.local_descriptor ();
            // Transport owns only the authenticated peer and its exact node
            // execution generation. The canonical target Spot/Authority
            // fences deliberately travel untouched to the target admission;
            // that Store-backed boundary is their single owner.
            if (request.actor.target_node_routing_id != received->source_routing_id
                || request.actor.target_node_routing_id != admitted->descriptor.node_routing_id
                || request.actor.target_node_generation
                     != admitted->descriptor.lifecycle_generation) {
                return reject ();
            }
            return enqueue_received (route_received (owner_key (local.node_routing_id),
                                                     service_mailbox_domain_t::infrastructure,
                                                     request.correlation),
                                     raw_mesh_pump_result_t::infrastructure);
        }
        if (header.kind == protocol::command::actorLeft
            || header.kind == protocol::command::actorDestroy
            || header.kind == protocol::command::replyRelay
            || header.kind == protocol::command::replyRelayAck
            || header.kind == protocol::command::sessionRelocationRoute
            || header.kind == protocol::command::boundSessionReplaced) {
            const auto local = _topology.local_descriptor ();
            return admit_control (local, admitted->descriptor,
                                  route_received (owner_key (local.node_routing_id),
                                                  service_mailbox_domain_t::infrastructure,
                                                  std::nullopt,
                                                  admitted->descriptor.lifecycle_generation));
        }
        if (header.kind == protocol::command::sessionRelocationSeal
            || header.kind == protocol::command::sessionRelocationSealed) {
            if (header.flags != 0 || received->parts ().size () != 1 || received->reply_token ()) {
                return reject ();
            }
            const auto local = _topology.local_descriptor ();
            if (header.kind == protocol::command::sessionRelocationSeal) {
                const auto seal = protocol::decode_session_relocation_seal (
                  protocol::message_bytes (received->parts ().front ()));
                const auto expected_source_rid =
                  seal.sender_role == protocol::relocation_role_t::source
                    ? seal.actor.target_node_routing_id
                    : seal.coordinator.node_routing_id;
                const auto expected_source_generation =
                  seal.sender_role == protocol::relocation_role_t::source
                    ? seal.actor.target_node_generation
                    : seal.coordinator.node_generation;
                if (seal.session_owner_node_routing_id != local.node_routing_id
                    || seal.session_owner_node_generation != local.lifecycle_generation
                    || expected_source_rid != received->source_routing_id
                    || expected_source_rid != admitted->descriptor.node_routing_id
                    || expected_source_generation != admitted->descriptor.lifecycle_generation) {
                    return reject ();
                }
                return enqueue_received (route_received (owner_key (local.node_routing_id),
                                                         service_mailbox_domain_t::infrastructure,
                                                         std::nullopt,
                                                         admitted->descriptor.lifecycle_generation),
                                         raw_mesh_pump_result_t::infrastructure);
            }
            if (header.kind == protocol::command::sessionRelocationSealed) {
                const auto sealed = protocol::decode_session_relocation_sealed (
                  protocol::message_bytes (received->parts ().front ()));
                if (sealed.session_owner_node_routing_id != received->source_routing_id
                    || sealed.session_owner_node_routing_id != admitted->descriptor.node_routing_id
                    || sealed.session_owner_node_generation
                         != admitted->descriptor.lifecycle_generation) {
                    return reject ();
                }
                const auto operation = operation_id (sealed.relocation.high, sealed.relocation.low);
                if (!_operations->complete (operation, received->parts ().front ().copy ())) {
                    return reject ();
                }
                return raw_mesh_pump_result_t::infrastructure;
            }
        }
        if (header.kind == protocol::command::logicalMulticast) {
            namespace wire = protocol::generated::detail;
            wire::logicalMulticast_23_t multicast;
            wire::reader_t reader (protocol::message_bytes (received->parts ().front ()));
            if (wire::decode_head_logicalMulticast_23 (reader, multicast) != wire::error_code::ok
                || received->parts ().size ()
                     != ((multicast.flags & static_cast<std::uint8_t> (protocol::flag::metadata))
                             == 0
                           ? 2u
                           : 3u))
                return reject ();
            if ((multicast.flags & static_cast<std::uint8_t> (protocol::flag::metadata)) != 0) {
                wire::metadata_frame_t metadata;
                wire::reader_t metadata_reader (protocol::message_bytes (received->parts ()[1]));
                if (wire::decode_value_metadata_frame (metadata_reader, metadata)
                      != wire::error_code::ok
                    || !metadata_reader.empty ())
                    return reject ();
            }
            (void) protocol::decode_application_payload (
              protocol::message_bytes (received->parts ().back ()), false);
            return enqueue_received (
              route_received (service_mailbox_t::application_owner (host::owner_kind_t::node),
                              service_mailbox_domain_t::application, std::nullopt,
                              admitted->descriptor.lifecycle_generation),
              raw_mesh_pump_result_t::application);
        }
        if (!application || received->parts ().size () != 2) {
            if (mesh_trace_enabled ())
                trace_mesh ("application-drop reason=invalid-application-shape kind="
                            + std::to_string (static_cast<int> (header.kind))
                            + " parts=" + std::to_string (received->parts ().size ()));
            return reject ();
        }
        std::string mailbox_owner;
        std::optional<std::uint64_t> correlation;
        std::optional<std::pair<std::uint64_t, std::uint64_t>> operation;
        std::optional<service_bound_session_source_t> bound_session_source;
        if (header.kind == protocol::command::spotSend
            || header.kind == protocol::command::spotRequest) {
            if (header.kind == protocol::command::spotRequest && !received->reply_token ()) {
                return reject ();
            }
            const auto spot = protocol::decode_spot_message_header (
              protocol::message_bytes (received->parts ().front ()), header.kind);
            const auto local = _topology.local_descriptor ();
            if (spot.target.target_node_routing_id != local.node_routing_id
                || spot.target.target_node_generation != local.lifecycle_generation) {
                return reject ();
            }
            correlation = spot.correlation;
            operation = std::pair{spot.operation.high, spot.operation.low};
            mailbox_owner =
              service_mailbox_t::application_owner (host::owner_kind_t::spot, spot.target.spot_id);
        } else {
            if (header.kind == protocol::command::actorRequest && !received->reply_token ()) {
                return reject ();
            }
            auto actor = protocol::decode_actor_message_header (
              protocol::message_bytes (received->parts ().front ()), header.kind);
            const auto local = _topology.local_descriptor ();
            if (actor.target.target_node_routing_id != local.node_routing_id
                || actor.target.target_node_generation != local.lifecycle_generation) {
                return reject ();
            }
            correlation = actor.correlation;
            operation = std::pair{actor.operation.high, actor.operation.low};
            if (actor.bound_session_source) {
                bound_session_source = service_bound_session_source_t{
                  std::move (actor.bound_session_source->session_routing_id),
                  actor.bound_session_source->binding_generation,
                  actor.bound_session_source->session_sequence};
            }
            mailbox_owner = service_mailbox_t::application_owner (host::owner_kind_t::actor,
                                                                  actor.target.actor_id);
        }
        auto record = route_received (
          std::move (mailbox_owner), service_mailbox_domain_t::application, correlation,
          admitted->descriptor.lifecycle_generation, operation, std::move (bound_session_source));
        // The receive turn only observes the polling list; a missing source is read by
        // the authority owner after the canonical claim has recorded its shared lookup.
        if (operation && _request_sources)
            if (auto source = _request_sources->cached_request_source (
                  _options.descriptor.mesh_name, record.source_routing_id,
                  record.source_node_generation))
                record.source_original = request_source_t{std::move (*source)};
        auto result = enqueue_received (std::move (record), raw_mesh_pump_result_t::application);
        if (mesh_trace_enabled ())
            trace_mesh (
              "application-enqueue result=" + std::to_string (static_cast<int> (result))
              + " pending="
              + std::to_string (_mailbox.pending_messages (service_mailbox_domain_t::application)));
        return result;
    }
    catch (const protocol::service_wire_error_t &) {
        return reject ();
    }
}

} // namespace zlink::framework::runtime::mesh
