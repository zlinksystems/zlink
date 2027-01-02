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

// Admission records keep the Core selected-route generation as their opaque
// connection identity (Core ROUTER §10.1); only equality is meaningful.
using detail::backend::route_connection_id;

bool raw_mesh_node_owner_t::connect_peer (
  const std::string &endpoint, std::optional<service_node_descriptor_t> expected_descriptor)
{
    std::vector<std::function<void ()>> notifications;
    try {
        const auto connected =
          _lane
            .run ([this, &notifications, &endpoint,
                   expected_descriptor = std::move (expected_descriptor)] () mutable {
                return connect_peer_owned (endpoint, std::move (expected_descriptor),
                                           notifications);
            })
            .get ();
        if (auto failure = deliver_topology_notifications (notifications))
            std::rethrow_exception (failure);
        return connected;
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
}
bool raw_mesh_node_owner_t::connect_peer_owned (
  const std::string &endpoint,
  std::optional<service_node_descriptor_t> expected_descriptor,
  std::vector<std::function<void ()>> &notifications)
{
    std::lock_guard lifecycle_lock (_lifecycle_mutex);
    if (!_router || endpoint.empty ())
        return false;
    const auto expectation =
      expected_descriptor
        ? std::make_optional (std::make_tuple (expected_descriptor->node_routing_id,
                                               expected_descriptor->security_identity,
                                               expected_descriptor->lifecycle_generation))
        : std::nullopt;
    const auto existing = _outbound_endpoints.find (endpoint);
    if (existing != _outbound_endpoints.end ()) {
        if (existing->second == expectation) {
            if (expected_descriptor)
                notifications.push_back (_topology.expect_peer_on_lane (*expected_descriptor));
            return true;
        }
    }
    try {
        std::lock_guard socket_lock (*_socket_mutex);
        if (existing != _outbound_endpoints.end ()) {
            _router->disconnect (endpoint);
            _outbound_endpoints.erase (existing);
            const auto expected_peers = _topology.expected_peers ();
            for (const auto &[rid, descriptor] : *expected_peers) {
                if (descriptor.advertised_endpoint != endpoint)
                    continue;
                notifications.push_back (_topology.forget_peer_on_lane (rid, endpoint));
                end_peer_operations_if_disconnected_locked (rid);
            }
        }
        if (expected_descriptor)
            _router->options ().connect_routing_id (
              zlink::routing_id_t::from (expected_descriptor->node_routing_id));
        _router->connect (endpoint);
        _outbound_endpoints.emplace (endpoint, expectation);
        if (expected_descriptor)
            notifications.push_back (_topology.expect_peer_on_lane (*expected_descriptor));
        return true;
    }
    catch (const zlink::binding_error_t &rejection) {
        // A rejected submission has no transport registration to reuse.
        trace_mesh ("connect rejected endpoint=" + endpoint + " error=" + rejection.what ());
        return false;
    }
}

void raw_mesh_node_owner_t::disconnect_peer (const std::string &endpoint) noexcept
{
    (void) disconnect_peer ({}, endpoint);
}

bool raw_mesh_node_owner_t::disconnect_peer (const std::vector<std::uint8_t> &expected_routing_id,
                                             const std::string &endpoint) noexcept
{
    if (endpoint.empty ())
        return false;
    std::vector<std::function<void ()>> notifications;
    try {
        const auto endpoint_retained =
          _lane
            .run ([this, &expected_routing_id, &endpoint, &notifications] {
                return disconnect_peer_owned (expected_routing_id, endpoint, notifications);
            })
            .get ();
        if (deliver_topology_notifications (notifications))
            return false;
        return endpoint_retained;
    }
    catch (...) {
        (void) deliver_topology_notifications (notifications, std::current_exception ());
        return false;
    }
}

bool raw_mesh_node_owner_t::disconnect_peer_owned (
  const std::vector<std::uint8_t> &expected_routing_id,
  const std::string &endpoint,
  std::vector<std::function<void ()>> &notifications)
{
    if (endpoint.empty ())
        return false;
    if (!_router)
        return false;
    try {
        trace_mesh ("disconnect endpoint=" + endpoint
                    + " expected=" + owner_key (expected_routing_id));
        std::optional<admitted_peer_t> admitted;
        if (!expected_routing_id.empty ()) {
            if (const auto peer = _topology.peer (expected_routing_id))
                admitted = *peer;
        } else {
            for (const auto &candidate : _topology.peers_on_lane ()) {
                if (candidate.descriptor.advertised_endpoint == endpoint) {
                    admitted = candidate;
                    break;
                }
            }
        }
        if (admitted) {
            trace_mesh ("disconnect admitted=" + owner_key (admitted->descriptor.node_routing_id)
                        + " connection=" + owner_key (admitted->connection_id));
            auto publication = _topology.disconnect_on_lane (admitted->descriptor.node_routing_id,
                                                             admitted->connection_id);
            if (publication.second)
                notifications.push_back (std::move (publication.second));
            (void) _liveness.disconnect_owned (admitted->descriptor.node_routing_id,
                                               admitted->connection_id);
            refresh_admission_due_on_lane ();
        } else {
            if (auto retired = _topology.retire_ended_admissions_at_endpoint_on_lane (
                  endpoint, expected_routing_id))
                notifications.push_back (std::move (retired));
            if (_topology.has_retired_ended_admissions ())
                signal_activity ();
        }
        const auto &ended_routing_id = !expected_routing_id.empty () || !admitted
                                         ? expected_routing_id
                                         : admitted->descriptor.node_routing_id;
        if (!ended_routing_id.empty ())
            end_peer_operations_if_disconnected_locked (ended_routing_id);
        // Endpoint ownership is configuration and descriptor intent; Core
        // owns which physical pipe carries the RID (Core ROUTER §10.1).
        bool endpoint_in_use_by_other = false;
        if (!expected_routing_id.empty ()) {
            for (const auto &candidate : _topology.peers_on_lane ()) {
                if (candidate.descriptor.node_routing_id != expected_routing_id
                    && candidate.descriptor.advertised_endpoint == endpoint) {
                    endpoint_in_use_by_other = true;
                    break;
                }
            }
        }
        if (!expected_routing_id.empty ()) {
            std::lock_guard socket_lock (*_socket_mutex);
            try {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
                _peer_disconnect_calls.fetch_add (1, std::memory_order_relaxed);
#endif
                _router->disconnect_rid (zlink::routing_id_t::from (expected_routing_id));
            }
            catch (...) {
                /* The RID can already have no selected route. Endpoint
                           * teardown remains required to disable reconnect for every
                           * pipe configured by this owner. */
            }
        }
        if (!endpoint_in_use_by_other) {
            try {
                std::lock_guard socket_lock (*_socket_mutex);
                // Remove the configured endpoint after terminating the current
                // RID. Otherwise the binding may reconnect the same stale
                // endpoint. This step must still run when the RID index is stale.
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
                _peer_disconnect_calls.fetch_add (1, std::memory_order_relaxed);
#endif
                _router->disconnect (endpoint);
            }
            catch (...) {
            }
            _outbound_endpoints.erase (endpoint);
        }
        trace_mesh ("disconnect endpoint-complete=" + endpoint);
        return endpoint_in_use_by_other;
    }
    catch (...) {
        return false;
    }
}

bool raw_mesh_node_owner_t::connect_peer_endpoint (const std::string &endpoint,
                                                   std::optional<zlink::routing_id_t> expected,
                                                   std::uint64_t expected_lifecycle_generation,
                                                   std::string security_identity,
                                                   bool automatic)
{
    std::vector<std::function<void ()>> notifications;
    try {
        const auto connected =
          _lane
            .run ([this, &notifications, endpoint, expected = std::move (expected),
                   expected_lifecycle_generation, security_identity = std::move (security_identity),
                   automatic] () mutable {
                return connect_peer_endpoint_owned (
                  endpoint, std::move (expected), expected_lifecycle_generation,
                  std::move (security_identity), automatic, notifications);
            })
            .get ();
        if (auto failure = deliver_topology_notifications (notifications))
            std::rethrow_exception (failure);
        return connected;
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
}

bool raw_mesh_node_owner_t::connect_peer_endpoint_owned (
  const std::string &endpoint,
  std::optional<zlink::routing_id_t> expected,
  std::uint64_t expected_lifecycle_generation,
  std::string security_identity,
  bool automatic,
  std::vector<std::function<void ()>> &notifications)
{
    auto expected_key = expected ? expected->to_string () : std::string{};
    if (automatic && expected
        && (peer_route_on_lane (expected->to_bytes (), std::nullopt).first != 0
            || std::any_of (_peer_endpoints.begin (), _peer_endpoints.end (),
                            [&] (const auto &intent) {
                                return intent.first == endpoint || intent.second == expected_key;
                            })))
        return false;
    bool connected = false;
    if (expected) {
        auto descriptor = _options.descriptor;
        descriptor.node_routing_id = expected->to_bytes ();
        descriptor.advertised_endpoint = endpoint;
        descriptor.lifecycle_generation = expected_lifecycle_generation;
        descriptor.security_identity = std::move (security_identity);
        connected = connect_peer_owned (endpoint, std::move (descriptor), notifications);
    } else {
        connected = connect_peer_owned (endpoint, std::nullopt, notifications);
    }
    if (connected)
        _peer_endpoints.insert_or_assign (endpoint, std::move (expected_key));
    return connected;
}

void raw_mesh_node_owner_t::disconnect_peer_endpoint (const std::string &endpoint) noexcept
{
    std::vector<std::function<void ()>> notifications;
    try {
        _lane
          .run ([this, endpoint, &notifications] {
              disconnect_peer_endpoint_owned (endpoint, notifications);
          })
          .get ();
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
    // The old private disconnect contained callback failure even for the void surface.
    (void) deliver_topology_notifications (notifications);
}

bool raw_mesh_node_owner_t::disconnect_peer_endpoint (
  const std::vector<std::uint8_t> &expected_routing_id, const std::string &endpoint) noexcept
{
    std::vector<std::function<void ()>> notifications;
    bool endpoint_retained;
    try {
        endpoint_retained = _lane
                              .run ([this, expected_routing_id, endpoint, &notifications] {
                                  return disconnect_peer_endpoint_owned (expected_routing_id,
                                                                         endpoint, notifications);
                              })
                              .get ();
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
    if (deliver_topology_notifications (notifications))
        return false;
    return endpoint_retained;
}

void raw_mesh_node_owner_t::disconnect_peer_endpoint_owned (
  const std::string &endpoint, std::vector<std::function<void ()>> &notifications)
{
    _peer_endpoints.erase (endpoint);
    (void) disconnect_peer_owned ({}, endpoint, notifications);
}

bool raw_mesh_node_owner_t::disconnect_peer_endpoint_owned (
  const std::vector<std::uint8_t> &expected_routing_id,
  const std::string &endpoint,
  std::vector<std::function<void ()>> &notifications)
{
    const auto endpoint_retained =
      disconnect_peer_owned (expected_routing_id, endpoint, notifications);
    if (!endpoint_retained)
        _peer_endpoints.erase (endpoint);
    return endpoint_retained;
}

void raw_mesh_node_owner_t::connect_peer_intent (const std::string &endpoint,
                                                 std::optional<zlink::routing_id_t> expected,
                                                 std::uint64_t expected_lifecycle_generation,
                                                 std::string security_identity,
                                                 bool automatic)
{
    std::vector<std::function<void ()>> notifications;
    try {
        _lane
          .run ([this, &notifications, endpoint, expected = std::move (expected),
                 expected_lifecycle_generation, security_identity = std::move (security_identity),
                 automatic] () mutable {
              connect_peer_intent_owned (endpoint, std::move (expected),
                                         expected_lifecycle_generation,
                                         std::move (security_identity), automatic, notifications);
          })
          .get ();
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
    if (auto failure = deliver_topology_notifications (notifications))
        std::rethrow_exception (failure);
}

task_t<void>
raw_mesh_node_owner_t::connect_peer_intent_async (std::string endpoint,
                                                  std::optional<zlink::routing_id_t> expected,
                                                  std::uint64_t expected_lifecycle_generation,
                                                  std::string security_identity,
                                                  bool automatic)
{
    std::vector<std::function<void ()>> notifications;
    try {
        co_await _lane.run_task ([this, &notifications, endpoint, expected = std::move (expected),
                                  expected_lifecycle_generation,
                                  security_identity = std::move (security_identity),
                                  automatic] () mutable {
            connect_peer_intent_owned (endpoint, std::move (expected),
                                       expected_lifecycle_generation, std::move (security_identity),
                                       automatic, notifications);
        });
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
    if (auto failure = deliver_topology_notifications (notifications))
        std::rethrow_exception (failure);
}

void raw_mesh_node_owner_t::connect_peer_intent_owned (
  const std::string &endpoint,
  std::optional<zlink::routing_id_t> expected,
  std::uint64_t expected_lifecycle_generation,
  std::string security_identity,
  bool automatic,
  std::vector<std::function<void ()>> &notifications)
{
    if (connect_peer_endpoint_owned (endpoint, std::move (expected), expected_lifecycle_generation,
                                     std::move (security_identity), automatic, notifications)) {
        const auto [intent, inserted] = _peer_connection_intents.try_emplace (endpoint);
        if (inserted)
            intent->second = zlink::framework::detail::next_connection_intent_id ();
    }
}

void raw_mesh_node_owner_t::connect_peer_intent (const mesh_peer_connection_t &configured)
{
    std::vector<std::function<void ()>> notifications;
    try {
        _lane
          .run ([this, &notifications, configured] {
              if (connect_peer_endpoint_owned (configured.endpoint, configured.expected_routing_id,
                                               0, "default", false, notifications))
                  _peer_connection_intents.emplace (
                    configured.endpoint, zlink::framework::detail::next_connection_intent_id ());
          })
          .get ();
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
    if (auto failure = deliver_topology_notifications (notifications))
        std::rethrow_exception (failure);
}

void raw_mesh_node_owner_t::disconnect_peer_intent (const std::string &endpoint)
{
    _lane.run_sync ([&] { disconnect_peer_intent_owned (endpoint, nullptr, false); });
}

void raw_mesh_node_owner_t::disconnect_peer_intent (const zlink::routing_id_t &expected_routing_id,
                                                    const std::string &endpoint,
                                                    bool automatic)
{
    _lane.run_sync (
      [&] { disconnect_peer_intent_owned (endpoint, &expected_routing_id, automatic); });
}

task_t<void> raw_mesh_node_owner_t::disconnect_peer_intent_async (
  zlink::routing_id_t expected_routing_id, std::string endpoint, bool automatic)
{
    co_await _lane.run_task ([this, expected_routing_id, endpoint, automatic] {
        disconnect_peer_intent_owned (endpoint, &expected_routing_id, automatic);
    });
}

void raw_mesh_node_owner_t::disconnect_peer_intent_owned (
  const std::string &endpoint, const zlink::routing_id_t *expected_routing_id, bool automatic)
{
    if (automatic && !_peer_connection_intents.contains (endpoint))
        return;
    const auto registration = _outbound_endpoints.find (endpoint);
    if (registration != _outbound_endpoints.end () && registration->second && expected_routing_id
        && std::get<0> (*registration->second) != expected_routing_id->to_bytes ())
        return;

    // MeshNode §7.1: the intent owns only the outbound registration. The
    // selected-route observer ends admission if Core promotes or loses a route.
    if (_router && registration != _outbound_endpoints.end ()) {
        std::lock_guard socket_lock (*_socket_mutex);
        try {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            _peer_disconnect_calls.fetch_add (1, std::memory_order_relaxed);
#endif
            _router->disconnect (endpoint);
        }
        catch (const zlink::connect_error_t &error) {
            if (error.result () != zlink::connect_result_t::not_found)
                throw;
        }
    }
    _outbound_endpoints.erase (endpoint);
    _peer_endpoints.erase (endpoint);
    _peer_connection_intents.erase (endpoint);
}

void raw_mesh_node_owner_t::clear_peer_connection_intents ()
{
    _lane.run ([this] { _peer_connection_intents.clear (); }).get ();
}

void raw_mesh_node_owner_t::expect_peer (service_node_descriptor_t expected_descriptor)
{
    if (!valid_expected_peer (expected_descriptor))
        return;
    auto changed = _lane
                     .run ([this, &expected_descriptor] {
                         return _topology.expect_peer_on_lane (expected_descriptor);
                     })
                     .get ();
    changed ();
}

task_t<void>
raw_mesh_node_owner_t::expect_peer_async (service_node_descriptor_t expected_descriptor)
{
    if (!valid_expected_peer (expected_descriptor))
        co_return;
    auto changed =
      co_await _lane.run_task ([this, expected_descriptor = std::move (expected_descriptor)] {
          return _topology.expect_peer_on_lane (expected_descriptor);
      });
    changed ();
}

bool raw_mesh_node_owner_t::valid_expected_peer (const service_node_descriptor_t &descriptor)
{
    return !descriptor.node_routing_id.empty () && !descriptor.advertised_endpoint.empty ();
}

void raw_mesh_node_owner_t::configure_peer_reconcile (peer_reconcile_t request)
{
    std::lock_guard lifecycle_lock (_lifecycle_mutex);
    _peer_reconcile = std::move (request);
}

raw_mesh_node_owner_t::peer_reconcile_t raw_mesh_node_owner_t::peer_reconcile () const
{
    std::lock_guard lifecycle_lock (_lifecycle_mutex);
    return _peer_reconcile;
}

void raw_mesh_node_owner_t::configure_request_sources (
  live_location_reader_t *sources,
  std::function<std::shared_ptr<const location_owner_token_t> ()> local_lease)
{
    std::lock_guard lifecycle_lock (_lifecycle_mutex);
    if (_router || _request_sources || _local_request_lease)
        throw std::logic_error ("request source reader must be configured once before start");
    _request_sources = sources;
    _local_request_lease = std::move (local_lease);
}

std::optional<request_source_t>
raw_mesh_node_owner_t::local_accepted_source (const std::vector<std::uint8_t> &rid,
                                              std::uint64_t generation,
                                              const local_request_source_t &local)
{
    if (local.node && rid == local.node->node_routing_id) {
        if (generation != local.node->lifecycle_generation || !local.lease
            || local.lease->owner_id.empty () || local.lease->lease_generation <= 0)
            return std::nullopt;
        return request_source_t{local};
    }
    return std::nullopt;
}

void raw_mesh_node_owner_t::forget_peer (const std::vector<std::uint8_t> &node_routing_id,
                                         const std::string &endpoint)
{
    auto changed = _lane.run_sync ([this, &node_routing_id, &endpoint] {
        return forget_peer_owned (node_routing_id, endpoint);
    });
    if (changed)
        changed ();
}

task_t<void> raw_mesh_node_owner_t::forget_peer_async (std::vector<std::uint8_t> node_routing_id,
                                                       std::string endpoint)
{
    auto changed = co_await _lane.run_task (
      [this, node_routing_id = std::move (node_routing_id), endpoint = std::move (endpoint)] {
          return forget_peer_owned (node_routing_id, endpoint);
      });
    if (changed)
        changed ();
}

void raw_mesh_node_owner_t::retire_ended_admission (
  const std::vector<std::uint8_t> &node_routing_id, std::uint64_t lifecycle_generation)
{
    const bool retired = _lane.run_sync ([this, &node_routing_id, lifecycle_generation] {
        return _topology.retire_ended_admission_on_lane (node_routing_id, lifecycle_generation);
    });
    if (retired)
        signal_activity ();
}

void raw_mesh_node_owner_t::retire_missing_manual_peer_admissions ()
{
    auto [retired, notify] = _lane.run_sync (
      [this] { return _topology.retire_missing_manual_peer_admissions_on_lane (); });
    if (notify)
        notify ();
    if (retired)
        signal_activity ();
}

std::function<void ()>
raw_mesh_node_owner_t::forget_peer_owned (const std::vector<std::uint8_t> &node_routing_id,
                                          const std::string &endpoint)
{
    auto changed = _topology.forget_peer_on_lane (node_routing_id, endpoint);
    end_peer_operations_if_disconnected_locked (node_routing_id);
    if (_topology.has_retired_ended_admissions ())
        signal_activity ();
    return changed;
}

void raw_mesh_node_owner_t::end_peer_operations_if_disconnected_locked (
  const std::vector<std::uint8_t> &node_routing_id)
{
    // Re-evaluate after either input changes. Transport loss alone retains
    // the expectation and therefore does not end durable operations.
    if (!_topology.expected_peers ()->contains (node_routing_id)
        && !_topology.peer (node_routing_id))
        (void) _operations->fail_target (node_routing_id,
                                         foundation::operation_terminal_t::route_unavailable);
}

peer_admission_result_t
raw_mesh_node_owner_t::admit_peer (service_node_descriptor_t descriptor,
                                   std::vector<std::uint8_t> connection_id,
                                   service_liveness_registry_t::clock_t::time_point now)
{
    std::vector<std::function<void ()>> notifications;
    try {
        const auto result =
          _lane
            .run ([this, descriptor = std::move (descriptor),
                   connection_id = std::move (connection_id), now, &notifications] () mutable {
                if (!_router)
                    return peer_admission_result_t::invalid_descriptor;
                auto admission =
                  _topology.admit_on_lane (std::move (descriptor), std::move (connection_id),
                                           nullptr, now, protocol::service_command_t::kAdmit);
                if (admission.second)
                    notifications.push_back (std::move (admission.second));
                refresh_admission_due_on_lane ();
                return admission.first;
            })
            .get ();
        if (auto failure = deliver_topology_notifications (notifications))
            std::rethrow_exception (failure);
        return result;
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
}

task_t<bool>
raw_mesh_node_owner_t::send_to_node (const std::vector<std::uint8_t> &target_routing_id,
                                     protocol::application_payload_t application_payload)
{
    co_return co_await send_to_node_result (target_routing_id, std::move (application_payload))
      == zlink::submit_result_t::ok;
}

task_t<zlink::submit_result_t>
raw_mesh_node_owner_t::send_to_node_result (std::span<const std::uint8_t> target_routing_id,
                                            protocol::application_payload_t application_payload)
{
    try {
        return send_with_header_result (
          target_routing_id,
          [] (const auto &application, std::size_t bytes) {
              return protocol::encode_route_mesh_send ({}, application, bytes);
          },
          std::move (application_payload));
    }
    catch (...) {
        return task_t<zlink::submit_result_t> (
          detail::current_exception_result<zlink::submit_result_t> ());
    }
}

} // namespace zlink::framework::runtime::mesh
