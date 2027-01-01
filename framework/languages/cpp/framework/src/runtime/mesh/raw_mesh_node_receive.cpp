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

#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/protocol/instance_spot_service_record.hpp"

#include "service_wire_validator.generated.hpp"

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
    std::uint64_t read = 0;
    const auto receive_seq = _topology.begin_receive ();
    if (!port->receive_if_ready (received->receive_target (), zlink::poll_event_flag_t::pollin,
                                 &read)) {
        if (_topology.has_retired_ended_admissions ())
            _topology.clear_retired_ended_admissions_on_empty_receive (receive_seq);
        _liveness.receive_drained (now);
        return raw_mesh_pump_result_t::no_data;
    }
    _last_pump_bytes.store (raw_received_bytes (*received), std::memory_order_relaxed);
    protocol::record_view_t wire;
    try {
        wire = protocol::decode_record (received->parts (), protocol::record_kind_t::service);
    }
    catch (const framework_exception_t &) {
        return raw_mesh_pump_result_t::protocol_error;
    }
    const auto reply_source = received->routing_id ();
    const auto reply_token = received->reply_token ();
    std::optional<std::uint64_t> reply_correlation;
    protocol::route_mesh_ingress_t service_ingress;
    const auto reject = [&] {
        if (reply_source && reply_token && service_ingress.reply) {
            const protocol::reply_header_t terminal{
              service_ingress.reply->second,
              static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR),
              static_cast<std::uint32_t> (
                protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR)};
            std::vector<std::uint8_t> head;
            try {
                head = protocol::encode_route_mesh_reply (service_ingress.reply->first, terminal);
            }
            catch (const protocol::service_wire_validation_error_t &) {
                // A malformed request can carry a correlation that the Reply schema rejects.
                return raw_mesh_pump_result_t::protocol_error;
            }
            (void) port->reply (*reply_source, *reply_token,
                                {protocol::encode_control_record (std::move (head))});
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
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        if (receive_path_probe)
            ++receive_path_probe->classifications;
#endif
        protocol::read_route_mesh_ingress (protocol::record_octets (wire.head),
                                           wire.payload.size (), reply_token.has_value (),
                                           service_ingress);
        auto parts = received->take_parts ();
        protocol::retain_record_fields (
          parts, wire,
          !wire.payload.empty () || protocol::service_record_has_payload (service_ingress.record));
        received->replace_parts (std::move (parts));
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        if (receive_path_probe && receive_path_probe->received)
            receive_path_probe->received (receive_path_probe->context, ingress, wire.payload);
#endif
        const auto head = protocol::message_bytes (received->parts ().front ());
        const auto body = received->body_parts ();
        if (service_ingress.reply)
            reply_correlation = service_ingress.reply->second;
        const auto &control = service_ingress.record;
        const auto &command = protocol::service_record_command (control);
        const protocol::service_wire_header_t header{control.command_case (), 0};
        if (mesh_trace_enabled ())
            trace_mesh ("receive kind=" + std::to_string (static_cast<int> (header.kind))
                        + " parts=" + std::to_string (received->parts ().size ()) + " replyToken="
                        + (received->reply_token () ? std::string ("present") : std::string ("-")));
        const auto &source_rid = *received->routing_id ();
        const auto route_generation = received->route_generation ();
        const bool handshake = header.kind == protocol::service_command_t::kHello
                               || header.kind == protocol::service_command_t::kAdmit
                               || header.kind == protocol::service_command_t::kReject;
        if (handshake || header.kind == protocol::service_command_t::kUpdate) {
            // Receiving HELLO or ADMIT can race the turn's earlier route observation.
            if (handshake)
                (void) apply_route_snapshot (zlink::poll_event_flag_t::pollroute);
            return dispatch_admission_record (
              source_rid.to_bytes (), route_generation, read, header.kind,
              control.has_reject ()
                ? std::nullopt
                : std::optional{protocol::route_mesh_descriptor (control, source_rid.to_bytes ())},
              now);
        }
        const bool application = command.layer == "application";
        // Only application records and ACKs can claim an ended admission for their route
        // generation. The Store time in an ACK stays true after its connection has ended.
        const bool acknowledgment = header.kind == protocol::service_command_t::kLivenessAck;
        const auto admitted =
          _topology.claim_ingress_peer ({source_rid.data (), source_rid.size ()}, route_generation,
                                        application || acknowledgment);
        if (!admitted) {
            if (mesh_trace_enabled ())
                trace_mesh ("record-drop reason=route-not-admitted kind="
                            + std::to_string (static_cast<int> (header.kind)));
            return raw_mesh_pump_result_t::infrastructure;
        }
        received->source_routing_id = admitted->descriptor.node_routing_id;
        if (admitted->liveness && _liveness.received (*admitted->liveness, now)) {
            // Every peer had its turn unless a route changed since; then the count starts over.
            (void) apply_route_snapshot (zlink::poll_event_flag_t::pollroute);
            if (_liveness.received (*admitted->liveness, now))
                _liveness.receive_drained (now);
        }
        if (header.kind == protocol::service_command_t::kLivenessProbe || acknowledgment) {
            const auto record = protocol::service_liveness (control);
            std::array<std::uint8_t, sizeof (received->route_generation ())> connection_id;
            detail::backend::encode_route_connection_id (received->route_generation (),
                                                         connection_id);
            if (record.kind == protocol::service_command_t::kLivenessProbe) {
                const auto ack = _lane.run_sync ([this, &received, &connection_id, &record] {
                    return _liveness.acknowledge_probe_owned (received->source_routing_id,
                                                              connection_id, record.probe_id);
                });
                if (!ack)
                    return reject ();
                const auto submitted = submit_header_only (
                  received->source_routing_id,
                  protocol::encode_liveness_ack (
                    record.probe_id, _options.store_time ? _options.store_time () : std::nullopt));
                if (submitted == send_start_state_t::terminated)
                    return reject ();
            } else {
                const auto confirmation =
                  _lane.run_sync ([this, &received, &connection_id, &record, now] {
                      return _liveness.acknowledge_owned (received->source_routing_id,
                                                          connection_id, record.probe_id, now);
                  });
                if (_options.probe_acknowledged)
                    _options.probe_acknowledged (received->source_routing_id, connection_id,
                                                 confirmation.value_or (0), record.store_time);
            }
            return raw_mesh_pump_result_t::infrastructure;
        }
        if (control.has_relocation_prepare () || control.has_relocation_data ()
            || control.has_relocation_cutover () || control.has_relocation_state ()) {
            auto relocation = protocol::relocation_service_record (
              std::move (service_ingress.record), head, body.empty () ? nullptr : &body.front ());
            const auto source_fence = std::visit (
              [] (const auto &value)
                -> std::optional<std::pair<std::vector<std::uint8_t>, std::uint64_t>> {
                  using record_t = std::decay_t<decltype (value)>;
                  if constexpr (std::is_same_v<record_t, protocol::relocation_prepare_t>) {
                      if (value.initiator_role == protocol::pb::RELOCATION_ROLE_SOURCE)
                          return std::pair{value.source_node_routing_id,
                                           value.source_node_generation};
                      if (value.initiator_role == protocol::pb::RELOCATION_ROLE_TARGET)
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
                      if (value.sender_role == protocol::pb::RELOCATION_ROLE_COORDINATOR)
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
              std::make_unique<protocol::relocation_control_t> (std::move (relocation));
            const auto local = _topology.local_descriptor ();
            return enqueue_received (route_received (owner_key (local.node_routing_id),
                                                     service_mailbox_domain_t::infrastructure,
                                                     std::nullopt,
                                                     admitted->descriptor.lifecycle_generation),
                                     raw_mesh_pump_result_t::infrastructure);
        }
        if (control.has_instance_spot () || control.has_instance_spot_follow ()) {
            auto instance = protocol::read_instance_spot_service_record (control);
            const auto &activation = instance.activation;
            const auto local = _topology.local_descriptor ();
            const bool is_follow = control.has_instance_spot_follow ();
            const bool ready_send =
              !activation.request && activation.target.authority_owner_generation != 0;
            if ((!is_follow && !ready_send
                 && (activation.source_node_routing_id != received->source_routing_id
                     || activation.source_node_generation
                          != admitted->descriptor.lifecycle_generation))
                || (!is_follow
                    && (activation.target.target_node_routing_id != local.node_routing_id
                        || activation.target.target_node_generation != local.lifecycle_generation)))
                return reject ();
            const auto correlation =
              activation.request ? std::optional{activation.reply_route_id} : std::nullopt;
            received->classify (header);
            received->instance_spot =
              std::make_unique<protocol::instance_spot_service_record_t> (std::move (instance));
            return enqueue_received (route_received (owner_key (local.node_routing_id),
                                                     service_mailbox_domain_t::infrastructure,
                                                     correlation,
                                                     admitted->descriptor.lifecycle_generation),
                                     raw_mesh_pump_result_t::infrastructure);
        }
        if (control.has_actor_join ()) {
            auto join = protocol::read_actor_join_service_record (
              control.actor_join (), body.empty () ? nullptr : &body.front ());
            const auto &actor = join.request.actor;
            if (actor.target_node_routing_id != received->source_routing_id
                || actor.target_node_generation != admitted->descriptor.lifecycle_generation)
                return reject ();
            const auto local = _topology.local_descriptor ();
            received->classify (header);
            received->actor_join =
              std::make_unique<protocol::actor_join_service_record_t> (std::move (join));
            return enqueue_received (route_received (owner_key (local.node_routing_id),
                                                     service_mailbox_domain_t::infrastructure,
                                                     reply_correlation,
                                                     admitted->descriptor.lifecycle_generation),
                                     raw_mesh_pump_result_t::infrastructure);
        }
        if (control.has_bound_session_send ()) {
            const auto send = protocol::read_bound_session_send (control.bound_session_send ());
            if (send.actor.target_node_routing_id != received->source_routing_id
                || send.actor.target_node_generation != admitted->descriptor.lifecycle_generation)
                return reject ();
            if (!received->decode_bound_session_push (
                  control.bound_session_send (),
                  detail::message_flow_tracer_t (_options.dispatch).flow_tracing ()))
                return reject ();
            if (!send.channel.has_value ()) {
                std::function<std::pair<task_t<void>, std::shared_ptr<void>> (
                  const std::string &, std::uint64_t, std::uint64_t)>
                  reserve_slot;
                {
                    std::lock_guard lock (_bound_session_outbound_order_mutex);
                    reserve_slot = _bound_session_outbound_order.reserve_slot;
                }
                if (reserve_slot) {
                    if (auto *push = received->application.bound_session_push ()) {
                        auto [ready, ticket] =
                          reserve_slot (send.actor.actor_id, send.actor.object_generation,
                                        send.expected_binding_generation);
                        push->outbound_ready.emplace (std::move (ready));
                        push->outbound_ticket = std::move (ticket);
                    }
                }
            }
            received->classify (header);
            received->service_control = std::make_shared<const protocol::service_control_record_t> (
              std::move (service_ingress.record));
            return enqueue_received (route_received ("bound-session:" + send.actor.actor_id,
                                                     service_mailbox_domain_t::application,
                                                     std::nullopt,
                                                     admitted->descriptor.lifecycle_generation),
                                     raw_mesh_pump_result_t::application);
        }
        if (control.has_bound_session_reply ()) {
            const auto wire_reply =
              protocol::read_bound_session_reply (control.bound_session_reply ());
            const auto op_key =
              std::make_pair (wire_reply.operation.high, wire_reply.operation.low);
            std::optional<pending_bound_session_request_t> pending;
            {
                std::lock_guard lock (*_bound_session_requests_mutex);
                const auto found = _bound_session_requests->find (op_key);
                if (found != _bound_session_requests->end ()
                    && found->second.binding_generation == wire_reply.source_binding_generation
                    && found->second.session_sequence == wire_reply.source_session_sequence) {
                    pending = std::move (found->second);
                    _bound_session_requests->erase (found);
                }
            }
            if (!pending) {
                std::lock_guard lock (*_local_hop_bound_session_requests_mutex);
                const auto found = _local_hop_bound_session_requests->find (op_key);
                if (found != _local_hop_bound_session_requests->end ()
                    && found->second.binding_generation == wire_reply.source_binding_generation
                    && found->second.session_sequence == wire_reply.source_session_sequence) {
                    pending = std::move (found->second);
                    _local_hop_bound_session_requests->erase (found);
                }
            }
            if (!pending)
                return raw_mesh_pump_result_t::infrastructure;
            if (wire_reply.terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK) {
                const protocol::reply_header_t failure{
                  pending->correlation, wire_reply.terminal_result, wire_reply.failure_code};
                (void) deliver_bound_session_reply (
                  std::move (*pending), foundation::operation_terminal_t::transport_failed, failure,
                  raw_mesh_reply_detail::request_metric_terminal (failure));
            } else if (control.bound_session_reply ().has_payload_descriptor () && !body.empty ()) {
                const auto &descriptor = control.bound_session_reply ().payload_descriptor ();
                auto payload = protocol::application_payload_t::from_service_frame (
                  descriptor.packet_name (), descriptor.content_type (), std::move (body.front ()));
                (void) deliver_bound_session_reply (
                  std::move (*pending), foundation::operation_terminal_t::completed,
                  protocol::operation_reply_t{
                    protocol::reply_header_t{pending->correlation,
                                             protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                                             protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                    std::move (payload)});
            } else {
                (void) deliver_bound_session_reply (
                  std::move (*pending), foundation::operation_terminal_t::completed,
                  protocol::reply_header_t{pending->correlation,
                                           protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                                           protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED});
            }
            return raw_mesh_pump_result_t::infrastructure;
        }
        if (control.has_actor_left () || control.has_actor_destroy ()
            || control.has_bound_session_replaced () || control.has_bound_session_unbound ()
            || control.has_session_relocation_route () || control.has_reply_relay ()
            || control.has_reply_relay_ack ()) {
            if (control.has_reply_relay ()) {
                const auto relay = protocol::read_reply_relay (control.reply_relay ());
                std::optional<std::tuple<std::string, std::uint64_t, std::uint64_t>> target_binding;
                const auto op_key = std::make_pair (relay.operation.high, relay.operation.low);
                {
                    std::lock_guard lock (*_bound_session_requests_mutex);
                    const auto found = _bound_session_requests->find (op_key);
                    if (found != _bound_session_requests->end ()) {
                        target_binding.emplace (found->second.actor_id,
                                                found->second.object_generation,
                                                found->second.binding_generation);
                    }
                }
                if (!target_binding) {
                    std::lock_guard lock (*_local_hop_bound_session_requests_mutex);
                    const auto found = _local_hop_bound_session_requests->find (op_key);
                    if (found != _local_hop_bound_session_requests->end ()) {
                        target_binding.emplace (found->second.actor_id,
                                                found->second.object_generation,
                                                found->second.binding_generation);
                    }
                }
                if (target_binding) {
                    std::function<std::pair<task_t<void>, std::shared_ptr<void>> (
                      const std::string &, std::uint64_t, std::uint64_t)>
                      reserve_slot;
                    {
                        std::lock_guard lock (_bound_session_outbound_order_mutex);
                        reserve_slot = _bound_session_outbound_order.reserve_slot;
                    }
                    if (reserve_slot) {
                        auto [ready, ticket] = reserve_slot (std::get<0> (*target_binding),
                                                             std::get<1> (*target_binding),
                                                             std::get<2> (*target_binding));
                        received->outbound_ready.emplace (std::move (ready));
                        received->outbound_ticket = std::move (ticket);
                    }
                }
            }
            const auto local = _topology.local_descriptor ();
            received->classify (header);
            received->service_control = std::make_shared<const protocol::service_control_record_t> (
              std::move (service_ingress.record));
            return admit_control (local, admitted->descriptor,
                                  route_received (owner_key (local.node_routing_id),
                                                  service_mailbox_domain_t::infrastructure,
                                                  std::nullopt,
                                                  admitted->descriptor.lifecycle_generation));
        }
        if (control.has_message_follow ()) {
            const auto notice = protocol::read_message_follow (control.message_follow ());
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
            received->classify (header);
            received->service_control = std::make_shared<const protocol::service_control_record_t> (
              std::move (service_ingress.record));
            return enqueue_received (
              route_received (
                owner_key (local.node_routing_id), service_mailbox_domain_t::infrastructure,
                std::nullopt, admitted->descriptor.lifecycle_generation,
                std::pair{notice.original_operation.high, notice.original_operation.low}),
              raw_mesh_pump_result_t::infrastructure);
        }
        if (control.has_session_relocation_seal () || control.has_session_relocation_sealed ()) {
            const auto local = _topology.local_descriptor ();
            if (header.kind == protocol::service_command_t::kSessionRelocationSeal) {
                const auto seal =
                  protocol::read_session_relocation_seal (control.session_relocation_seal ());
                const auto expected_source_rid =
                  seal.sender_role == protocol::pb::RELOCATION_ROLE_SOURCE
                    ? seal.actor.target_node_routing_id
                    : seal.coordinator.node_routing_id;
                const auto expected_source_generation =
                  seal.sender_role == protocol::pb::RELOCATION_ROLE_SOURCE
                    ? seal.actor.target_node_generation
                    : seal.coordinator.node_generation;
                if (seal.session_owner_node_routing_id != local.node_routing_id
                    || seal.session_owner_node_generation != local.lifecycle_generation
                    || expected_source_rid != received->source_routing_id
                    || expected_source_rid != admitted->descriptor.node_routing_id
                    || expected_source_generation != admitted->descriptor.lifecycle_generation) {
                    return reject ();
                }
                received->classify (header);
                received->service_control =
                  std::make_shared<const protocol::service_control_record_t> (
                    std::move (service_ingress.record));
                return enqueue_received (route_received (owner_key (local.node_routing_id),
                                                         service_mailbox_domain_t::infrastructure,
                                                         std::nullopt,
                                                         admitted->descriptor.lifecycle_generation),
                                         raw_mesh_pump_result_t::infrastructure);
            }
            if (header.kind == protocol::service_command_t::kSessionRelocationSealed) {
                const auto &sealed = control.session_relocation_sealed ();
                const auto &sender = sealed.session_owner_node_rid ();
                const auto sender_bytes = std::span (
                  reinterpret_cast<const std::uint8_t *> (sender.data ()), sender.size ());
                if (!std::ranges::equal (sender_bytes, received->source_routing_id)
                    || !std::ranges::equal (sender_bytes, admitted->descriptor.node_routing_id)
                    || sealed.session_owner_node_generation ()
                         != admitted->descriptor.lifecycle_generation) {
                    return reject ();
                }
                const auto operation =
                  operation_id (sealed.relocation ().high (), sealed.relocation ().low ());
                auto reply = foundation::completion_payload_t::sealed_t (
                  service_ingress.record.release_session_relocation_sealed ());
                if (!_operations->complete (operation, std::move (reply))) {
                    return reject ();
                }
                return raw_mesh_pump_result_t::infrastructure;
            }
        }
        if (control.has_bound_session_bind () || control.has_bound_session_close ()
            || control.has_actor_create () || control.has_user_spot_create ()
            || control.has_user_spot_close ()) {
            const auto local = _topology.local_descriptor ();
            const auto is_local = [&] (const auto &target) {
                return target.target_node_routing_id == local.node_routing_id
                       && target.target_node_generation == local.lifecycle_generation;
            };
            const auto matches_source = [&] (const auto &request) {
                return request.source_node_routing_id == received->source_routing_id
                       && request.source_node_generation
                            == admitted->descriptor.lifecycle_generation;
            };
            bool fenced = true;
            if (control.has_bound_session_bind ()) {
                fenced = is_local (
                  protocol::read_bound_session_bind (control.bound_session_bind ()).actor);
            } else if (control.has_actor_create ()) {
                const auto request = protocol::read_actor_create (control.actor_create ());
                fenced = matches_source (request)
                         && request.target_node_routing_id == local.node_routing_id;
            } else if (control.has_user_spot_create ()) {
                const auto request = protocol::read_user_spot_create (control.user_spot_create ());
                fenced = matches_source (request)
                         && request.target_node_routing_id == local.node_routing_id;
            } else if (control.has_user_spot_close ()) {
                const auto request = protocol::read_user_spot_close (control.user_spot_close ());
                fenced = matches_source (request) && is_local (request.target);
            }
            if (!fenced)
                return reject ();
            if (control.has_bound_session_close ()) {
                const auto close =
                  protocol::read_bound_session_close (control.bound_session_close ());
                std::function<std::pair<task_t<void>, std::shared_ptr<void>> (
                  const std::string &, std::uint64_t, std::uint64_t)>
                  reserve_slot;
                {
                    std::lock_guard lock (_bound_session_outbound_order_mutex);
                    reserve_slot = _bound_session_outbound_order.reserve_slot;
                }
                if (reserve_slot) {
                    auto [ready, ticket] = reserve_slot (close.actor_id, close.object_generation,
                                                         close.session.retired_binding_generation);
                    received->outbound_ready.emplace (std::move (ready));
                    received->outbound_ticket = std::move (ticket);
                }
            }
            received->classify (header);
            received->service_control = std::make_shared<const protocol::service_control_record_t> (
              std::move (service_ingress.record));
            return enqueue_received (route_received (owner_key (local.node_routing_id),
                                                     service_mailbox_domain_t::infrastructure,
                                                     reply_correlation,
                                                     admitted->descriptor.lifecycle_generation),
                                     raw_mesh_pump_result_t::infrastructure);
        }
        {
            const ::zlink::framework::service::v1::MetadataFrame *metadata = nullptr;
            const std::string *channel = nullptr;
            std::optional<std::pair<std::uint64_t, std::uint64_t>> operation;
            std::optional<service_bound_session_source_t> bound_session;
            auto owner = service_mailbox_t::application_owner (host::owner_kind_t::node);
            std::optional<service_application_route_t> route;
            using service_record_t = ::zlink::framework::service::v1::ServiceRecord;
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
                case service_record_t::kSpotSend:
                case service_record_t::kSpotRequest: {
                    route.emplace (service_application_route_t::read (control));
                    const auto &spot = std::get<protocol::spot_message_header_t> (route->route);
                    const auto local = _topology.local_descriptor ();
                    if (spot.target.target_node_routing_id != local.node_routing_id
                        || spot.target.target_node_generation != local.lifecycle_generation)
                        return reject ();
                    owner = service_mailbox_t::application_owner (host::owner_kind_t::spot,
                                                                  spot.target.spot_id);
                    operation.emplace (spot.operation.high, spot.operation.low);
                    break;
                }
                case service_record_t::kActorSend:
                case service_record_t::kActorRequest: {
                    route.emplace (service_application_route_t::read (control));
                    const auto &actor = std::get<protocol::actor_message_header_t> (route->route);
                    const auto local = _topology.local_descriptor ();
                    if (actor.target.target_node_routing_id != local.node_routing_id
                        || actor.target.target_node_generation != local.lifecycle_generation)
                        return reject ();
                    owner = service_mailbox_t::application_owner (host::owner_kind_t::actor,
                                                                  actor.target.actor_id);
                    operation.emplace (actor.operation.high, actor.operation.low);
                    if (actor.bound_session_source) {
                        const auto &session = *actor.bound_session_source;
                        bound_session.emplace (service_bound_session_source_t{
                          session.session_routing_id, session.binding_generation,
                          session.session_sequence});
                    }
                    metadata = control.has_actor_request () ? &control.actor_request ().metadata ()
                                                            : &control.actor_send ().metadata ();
                    break;
                }
                case ::zlink::framework::service::v1::ServiceRecord::kLogicalMulticast: {
                    const auto &multicast = control.logical_multicast ();
                    received->service_channel = multicast.channel_name ();
                    received->multicast_topic = multicast.topic ();
                    metadata = &multicast.metadata ();
                    break;
                }
                default:
                    return reject ();
            }
            if (channel) {
                const auto local = _topology.local_descriptor ();
                if (!find_service_channel (local, *channel))
                    return reject ();
                owner =
                  service_mailbox_t::application_owner (host::owner_kind_t::channel, *channel);
                received->service_channel = *channel;
            }
            if (metadata && !metadata->items ().empty ()) {
                std::map<std::string, std::string> entries;
                for (const auto &entry : metadata->items ())
                    entries.emplace (entry.key (), entry.value ());
                received->service_metadata =
                  std::make_shared<const std::map<std::string, std::string>> (std::move (entries));
            }
            if (route)
                received->application_route =
                  std::make_shared<const service_application_route_t> (std::move (*route));
            received->classify (header);
            auto mailbox_record = route_received (
              std::move (owner), service_mailbox_domain_t::application, reply_correlation,
              admitted->descriptor.lifecycle_generation, operation, std::move (bound_session));
            if (operation && _request_sources)
                if (auto source = _request_sources->cached_request_source (
                      _options.descriptor.mesh_name, mailbox_record.source_routing_id,
                      mailbox_record.source_node_generation))
                    mailbox_record.source_original = request_source_t{std::move (*source)};
            return enqueue_received (std::move (mailbox_record),
                                     raw_mesh_pump_result_t::application);
        }
    }
    catch (const protocol::service_wire_validation_error_t &) {
        if (service_ingress.record.has_session_relocation_seal ()) {
            detail::dispatch_error_reporter_t (_options.dispatch).report_lazy ([&] {
                message_dispatch_error_event_t event{
                  dispatch_error_surface_t::stream_session, dispatch_message_kind_t::control,
                  dispatch_error_reason_t::invalid_frame, dispatch_error_action_t::drop};
                const auto &record = service_ingress.record;
                const auto &command = protocol::service_record_command (record);
                event.packet_name = record.GetDescriptor ()
                                      ->FindFieldByName (std::string (command.field))
                                      ->json_name ();
                if (reply_source)
                    event.source_rid = reply_source->to_string ();
                event.exception = std::current_exception ();
                return event;
            });
        }
        if (protocol::unsupported_service_hello_version (service_ingress.record) && reply_source) {
            const auto source = reply_source->to_bytes ();
            const auto generation = received->route_generation ();
            _lane.run_sync ([&] {
                if (route_current_locked (source, generation)) {
                    (void) submit_header_only_on_lane (
                      source, protocol::encode_service_reject (
                                service::v1::REJECT_REASON_PROTOCOL_VERSION_UNSUPPORTED));
                }
            });
        }
        return reject ();
    }
    catch (const protocol::service_wire_error_t &) {
        return reject ();
    }
}

} // namespace zlink::framework::runtime::mesh
