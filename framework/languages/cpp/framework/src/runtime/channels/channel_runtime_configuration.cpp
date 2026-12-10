/* SPDX-License-Identifier: Elastic-2.0 */

#include "channel_runtime.hpp"

#include <zlink/framework/contracts/configuration/framework_options.hpp>
#include <zlink/framework/contracts/configuration/zlink_builder.hpp>
#include <zlink/framework/contracts/spots/spot.hpp>
#include <zlink/Contracts/Core/byte_count.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Messaging/message.hpp>

#include "runtime/channels/channel_outbound_exchange.hpp"
#include "runtime/channels/channel_runtime_manager.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/locations/spot_address_resolvers.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/failure_origin_wire.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_route_packets.hpp"

#include <algorithm>
#include <exception>
#include <stdexcept>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::detail
{

namespace
{

channel_capability_snapshot_t &select_capability (channel_builder_state_t &state,
                                                  channel_capability_t kind)
{
    auto &snapshot = state.target == nullptr ? state.snapshot : *state.target;
    switch (kind) {
        case channel_capability_t::server:
            return snapshot.server;
        case channel_capability_t::client:
            return snapshot.client;
        case channel_capability_t::publisher:
            return snapshot.publisher;
        case channel_capability_t::subscriber:
            return snapshot.subscriber;
    }
    return snapshot.client;
}

} // namespace

} // namespace zlink::framework::detail

namespace zlink::framework
{


namespace
{

channel_capability_snapshot_t &capability_snapshot (detail::capability_builder_state_t &state)
{
    return state.target == nullptr ? state.snapshot : *state.target;
}

const channel_capability_snapshot_t &
capability_snapshot (const detail::capability_builder_state_t &state)
{
    return state.target == nullptr ? state.snapshot : *state.target;
}

} // namespace

capability_builder_t::capability_builder_t () :
    _state (std::make_shared<detail::capability_builder_state_t> ())
{
}

capability_builder_t::capability_builder_t (
  std::shared_ptr<detail::capability_builder_state_t> state) :
    _state (std::move (state))
{
}

capability_builder_t::~capability_builder_t () = default;

capability_builder_t::capability_builder_t (capability_builder_t &&) noexcept = default;

capability_builder_t &capability_builder_t::operator= (capability_builder_t &&) noexcept = default;

capability_builder_t &capability_builder_t::bind (std::string endpoint)
{
    auto &snapshot = capability_snapshot (*_state);
    snapshot.enabled = true;
    snapshot.bind_endpoints.push_back (std::move (endpoint));
    return *this;
}

capability_builder_t &capability_builder_t::connect (std::string endpoint)
{
    auto &snapshot = capability_snapshot (*_state);
    snapshot.discovery = false;
    snapshot.enabled = true;
    snapshot.connect_endpoints.push_back (std::move (endpoint));
    return *this;
}

capability_builder_t &capability_builder_t::set_routing_id (zlink::routing_id_t routing_id)
{
    auto &snapshot = capability_snapshot (*_state);
    snapshot.enabled = true;
    snapshot.routing_id = std::move (routing_id);
    return *this;
}

capability_builder_t &capability_builder_t::max_message_size (zlink::byte_size_t value)
{
    auto &snapshot = capability_snapshot (*_state);
    snapshot.enabled = true;
    snapshot.max_message_size = value;
    return *this;
}

capability_builder_t &capability_builder_t::peer_weight (zlink::peer_weight_t value)
{
    auto &snapshot = capability_snapshot (*_state);
    snapshot.enabled = true;
    snapshot.peer_weight = value;
    snapshot.service_weight = static_cast<int> (value.value ());
    return *this;
}

capability_builder_t &capability_builder_t::service_weight (int value)
{
    if (value < 0 || value > 10000)
        throw std::invalid_argument ("service weight must be in range 0..10000");
    auto &snapshot = capability_snapshot (*_state);
    snapshot.enabled = true;
    snapshot.service_weight = value;
    return *this;
}

capability_builder_t &capability_builder_t::set_no_drop (bool no_drop)
{
    auto &snapshot = capability_snapshot (*_state);
    snapshot.enabled = true;
    snapshot.no_drop = no_drop;
    return *this;
}

capability_builder_t &capability_builder_t::set_send_timeout (std::chrono::milliseconds timeout)
{
    auto &snapshot = capability_snapshot (*_state);
    snapshot.enabled = true;
    snapshot.send_timeout = timeout;
    return *this;
}

channel_capability_snapshot_t capability_builder_t::snapshot () const
{
    return capability_snapshot (*_state);
}

channel_builder_t::channel_builder_t () :
    _state (std::make_shared<detail::channel_builder_state_t> (""))
{
}

channel_builder_t::channel_builder_t (std::shared_ptr<detail::channel_builder_state_t> state) :
    _state (std::move (state))
{
}

channel_builder_t::~channel_builder_t () = default;

channel_builder_t::channel_builder_t (channel_builder_t &&) noexcept = default;

channel_builder_t &channel_builder_t::operator= (channel_builder_t &&) noexcept = default;

capability_builder_t channel_builder_t::enable_capability (channel_capability_snapshot_t &target)
{
    auto state = std::make_shared<detail::capability_builder_state_t> ();
    state->target = &target;
    target.enabled = true;
    return capability_builder_t (state);
}

capability_builder_t channel_builder_t::enable_server ()
{
    auto builder =
      enable_capability (detail::select_capability (*_state, channel_capability_t::server));
    detail::select_capability (*_state, channel_capability_t::server).discovery = true;
    return builder;
}

capability_builder_t channel_builder_t::enable_client ()
{
    auto builder =
      enable_capability (detail::select_capability (*_state, channel_capability_t::client));
    detail::select_capability (*_state, channel_capability_t::client).discovery = true;
    return builder;
}

capability_builder_t channel_builder_t::enable_publisher (bool discovery)
{
    auto builder =
      enable_capability (detail::select_capability (*_state, channel_capability_t::publisher));
    detail::select_capability (*_state, channel_capability_t::publisher).discovery = discovery;
    return builder;
}

capability_builder_t channel_builder_t::enable_subscriber ()
{
    auto builder =
      enable_capability (detail::select_capability (*_state, channel_capability_t::subscriber));
    detail::select_capability (*_state, channel_capability_t::subscriber).discovery = true;
    return builder;
}

channel_builder_t &channel_builder_t::subscriber_subscriptions (std::vector<std::string> topics)
{
    detail::select_capability (*_state, channel_capability_t::subscriber).subscription_topics =
      std::move (topics);
    return *this;
}

channel_builder_t &channel_builder_t::default_request_timeout (std::chrono::milliseconds timeout)
{
    if (timeout <= std::chrono::milliseconds::zero ()) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "channel request timeout must be greater than zero");
    }
    _state->snapshot.default_request_timeout = timeout;
    if (_state->target != nullptr) {
        _state->target->default_request_timeout = timeout;
    }
    return *this;
}

channel_snapshot_t channel_builder_t::snapshot () const
{
    return _state->target == nullptr ? _state->snapshot : *_state->target;
}

route_channel_builder_t::route_channel_builder_t ()
{
}

route_channel_builder_t::route_channel_builder_t (
  std::shared_ptr<detail::route_channel_builder_state_t> state) :
    _state (std::move (state))
{
}

route_channel_builder_t::~route_channel_builder_t () = default;

route_channel_builder_t::route_channel_builder_t (route_channel_builder_t &&) noexcept = default;

route_channel_builder_t &
route_channel_builder_t::operator= (route_channel_builder_t &&) noexcept = default;

route_channel_builder_t &route_channel_builder_t::bind (std::string endpoint)
{
    _state->registration.bind (std::move (endpoint));
    return *this;
}

route_channel_builder_t &route_channel_builder_t::set_routing_id (zlink::routing_id_t routing_id)
{
    _state->registration.set_routing_id (std::move (routing_id));
    return *this;
}

route_channel_builder_t &route_channel_builder_t::connect (std::string endpoint)
{
    _state->registration.connect (std::move (endpoint));
    return *this;
}

void detail::connect_route_channel_peer (route_channel_builder_t &builder,
                                         zlink::routing_id_t peer_rid,
                                         std::string endpoint)
{
    builder._state->registration.connect (std::move (peer_rid), std::move (endpoint));
}

route_channel_builder_t &
route_channel_builder_t::default_request_timeout (std::chrono::milliseconds timeout)
{
    _state->registration.default_request_timeout (timeout);
    return *this;
}

route_channel_builder_t &route_channel_builder_t::add_handler_group (std::string group_name)
{
    _state->registration.add_handler_group (std::move (group_name));
    return *this;
}

route_channel_builder_t &
route_channel_builder_t::add_handler (route_handler_registration_t registration)
{
    _state->registration.add_handler (std::move (registration));
    return *this;
}

message_bus_t::message_bus_t () :
    message_bus_t (std::make_shared<detail::channel_runtime_state_t> ())
{
}

message_bus_t::message_bus_t (std::shared_ptr<detail::channel_runtime_state_t> state) :
    _state (std::move (state))
{
    _preflight = [state = _state] {
        try {
            state->admit_outbound ();
            return result_t<void>::success ();
        }
        catch (...) {
            return detail::current_exception_result<void> ();
        }
    };
}

message_bus_t::message_bus_t (std::shared_ptr<detail::channel_runtime_state_t> state,
                              std::function<result_t<void> ()> preflight) :
    _state (std::move (state)), _preflight (std::move (preflight))
{
}

message_bus_t::~message_bus_t () = default;

message_bus_t::message_bus_t (message_bus_t &&) noexcept = default;

message_bus_t &message_bus_t::operator= (message_bus_t &&) noexcept = default;

std::chrono::milliseconds
message_bus_t::default_request_timeout (const std::string &channel_name) const
{
    return _state->lane
      .run_checked ([&] {
          const auto found = _state->channels.find (channel_name);
          if (found != _state->channels.end () && found->second.default_request_timeout) {
              return *found->second.default_request_timeout;
          }
          return _state->default_request_timeout;
      })
      .get ();
}

serializer_registry_t *message_bus_t::serializers () const noexcept
{
    return _state ? _state->serializers : nullptr;
}

request_task_t<zlink::message_t>
message_bus_t::submit_request_message_async (std::string channel_name,
                                             std::string packet_name,
                                             std::type_index request_type,
                                             payload_encoder_t encode_payload,
                                             std::chrono::milliseconds timeout,
                                             channel_request_call_t::metadata_map_t metadata)
{
    return detail::channel_outbound_exchange_t (_state).submit_request (
      std::move (channel_name), std::move (packet_name), request_type, std::move (encode_payload),
      timeout, metadata);
}

task_t<void> message_bus_t::submit_send (std::string channel_name,
                                         std::string packet_name,
                                         std::type_index message_type,
                                         payload_encoder_t encode_payload,
                                         const send_call_t::metadata_map_t &metadata)
{
    return detail::channel_outbound_exchange_t (_state).submit_send (
      std::move (channel_name), std::move (packet_name), message_type, std::move (encode_payload),
      metadata);
}

task_t<void> message_bus_t::submit_publish (std::string channel_name,
                                            std::string topic,
                                            std::string packet_name,
                                            std::type_index event_type,
                                            payload_encoder_t encode_payload,
                                            std::chrono::milliseconds timeout,
                                            const send_call_t::metadata_map_t &metadata)
{
    return detail::channel_outbound_exchange_t (_state).submit_publish (
      std::move (channel_name), std::move (topic), std::move (packet_name), event_type,
      std::move (encode_payload), timeout, metadata);
}

channel_server_socket_runtime_options_t::channel_server_socket_runtime_options_t () = default;

channel_server_socket_runtime_options_t::channel_server_socket_runtime_options_t (
  std::shared_ptr<detail::channel_runtime_state_t> state, std::string channel_name) :
    _state (std::move (state)), _channel_name (std::move (channel_name))
{
}

channel_server_socket_runtime_options_t::~channel_server_socket_runtime_options_t () = default;

channel_server_socket_runtime_options_t::channel_server_socket_runtime_options_t (
  channel_server_socket_runtime_options_t &&) noexcept = default;

channel_server_socket_runtime_options_t &channel_server_socket_runtime_options_t::operator= (
  channel_server_socket_runtime_options_t &&) noexcept = default;

channel_server_socket_runtime_options_t &
channel_server_socket_runtime_options_t::peer_weight (zlink::peer_weight_t value)
{
    detail::channel_runtime_t (_state).set_server_weight (_channel_name,
                                                          static_cast<int> (value.value ()));
    return *this;
}

channel_server_socket_runtime_options_t &channel_server_socket_runtime_options_t::weight (int value)
{
    detail::channel_runtime_t (_state).set_server_weight (_channel_name, value);
    return *this;
}

client_server_channel_runtime_options_t::client_server_channel_runtime_options_t () = default;

client_server_channel_runtime_options_t::client_server_channel_runtime_options_t (
  std::shared_ptr<detail::channel_runtime_state_t> state, std::string channel_name) :
    _state (std::move (state)), _channel_name (std::move (channel_name))
{
}

client_server_channel_runtime_options_t::~client_server_channel_runtime_options_t () = default;

client_server_channel_runtime_options_t::client_server_channel_runtime_options_t (
  client_server_channel_runtime_options_t &&) noexcept = default;

client_server_channel_runtime_options_t &client_server_channel_runtime_options_t::operator= (
  client_server_channel_runtime_options_t &&) noexcept = default;

channel_server_socket_runtime_options_t
client_server_channel_runtime_options_t::configure_server_socket () const
{
    return channel_server_socket_runtime_options_t (_state, _channel_name);
}

route_mesh_channel_runtime_options_t::route_mesh_channel_runtime_options_t () = default;

route_mesh_channel_runtime_options_t::route_mesh_channel_runtime_options_t (
  std::shared_ptr<detail::channel_runtime_state_t> state, std::string channel_name) :
    _state (std::move (state)), _channel_name (std::move (channel_name))
{
}

route_mesh_channel_runtime_options_t::~route_mesh_channel_runtime_options_t () = default;

route_mesh_channel_runtime_options_t::route_mesh_channel_runtime_options_t (
  route_mesh_channel_runtime_options_t &&) noexcept = default;

route_mesh_channel_runtime_options_t &route_mesh_channel_runtime_options_t::operator= (
  route_mesh_channel_runtime_options_t &&) noexcept = default;

channel_server_socket_runtime_options_t
route_mesh_channel_runtime_options_t::configure_server_socket () const
{
    return channel_server_socket_runtime_options_t (_state, _channel_name);
}

channel_runtime_options_t::channel_runtime_options_t () = default;

channel_runtime_options_t::channel_runtime_options_t (message_bus_t bus) : _state (bus._state)
{
}

channel_runtime_options_t::~channel_runtime_options_t () = default;

channel_runtime_options_t::channel_runtime_options_t (channel_runtime_options_t &&) noexcept =
  default;

channel_runtime_options_t &
channel_runtime_options_t::operator= (channel_runtime_options_t &&) noexcept = default;

client_server_channel_runtime_options_t
channel_runtime_options_t::client_server_channel (std::string channel_name) const
{
    return client_server_channel_runtime_options_t (_state, std::move (channel_name));
}

route_mesh_channel_runtime_options_t
channel_runtime_options_t::route_mesh_channel (std::string_view channel_name) const
{
    return route_mesh_channel_runtime_options_t (_state, std::string (channel_name));
}

} // namespace zlink::framework
