/* SPDX-License-Identifier: Elastic-2.0 */

#include "service_wire_validator.generated.hpp"
#include "runtime/mesh/mesh_node_runtime_internal.hpp"
#include "runtime/mesh/service_channel_membership.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/spots/activation_admission.hpp"
#include <zlink/framework/contracts/configuration/detail/framework_options_state.hpp>
#include <zlink/framework/contracts/configuration/zlink_builder.hpp>

#include <atomic>
#include <cassert>
#include <chrono>
#include <limits>
#include <tuple>
#include <unordered_set>
#include <utility>

namespace zlink::framework::detail
{
using mesh_node_runtime_internal::configuration_error;

namespace mesh_endpoint_notation = mesh_node_runtime_internal::mesh_endpoint_notation;

mesh_node_builder_state_t::mesh_node_builder_state_t (std::string name) :
    mesh_name (name),
    spot_state (std::make_shared<spot_node_builder_state_t> (name)),
    spot_builder (spot_state)
{
    listen_port = 0;
    listen_endpoint = mesh_endpoint_notation::normalize_endpoint (
      "tcp://" + mesh_endpoint_notation::bracket_ipv6_host (bind_host) + ":0");
}

host::node_status_t mesh_node_runtime_t::status () const
{
    if (!_node) {
        throw configuration_error ("MeshNode has not started");
    }
    return _node->status ();
}

std::shared_ptr<const mesh_node_runtime_t::startup_configuration_t>
mesh_node_runtime_t::startup_configuration () const
{
    // Before startup the builder can still change, so reads must use its lane.
    return std::atomic_load_explicit (&_startup_configuration, std::memory_order_acquire);
}

task_t<std::tuple<std::vector<std::string>, std::int32_t, std::int32_t>>
mesh_node_runtime_t::monitoring_configuration_async () const
{
    if (const auto config = startup_configuration ()) {
        using values_t = std::tuple<std::vector<std::string>, std::int32_t, std::int32_t>;
        return task_t<values_t> (result_t<values_t>::success (
          {config->channel_names, config->actor_limit, config->spot_limit}));
    }
    return _state->lane.run_task ([state = _state] {
        return std::tuple{channel_names_on_lane (*state), state->actor_limit, state->spot_limit};
    });
}

task_t<std::pair<std::size_t, std::size_t>> mesh_node_runtime_t::monitoring_counts_async () const
{
    return spot_node_runtime_t (_state->spot_state).monitoring_counts_async ();
}

void mesh_node_runtime_t::configure_relocation_metric_context (
  runtime::stateful::eligible_relocation_unit_t::canonical_wire_context_t &wire,
  runtime::stateful::object_kind_t kind,
  const std::string &stable_type) const
{
    // Startup registrations are immutable while relocation runs. Observe that catalog;
    // metrics never participate in the authority or dispatch decision.
    const auto &catalog = *_state->spot_state;
    wire.monitoring = catalog.monitoring;
    wire.dispatch = &catalog.dispatch;
    wire.mesh_name = _state->mesh_name;
    if (kind == runtime::stateful::object_kind_t::actor) {
        const auto factory = catalog.actor_factories.find (stable_type);
        if (factory != catalog.actor_factories.end ())
            wire.policy = factory->second.relocation.kind;
    } else {
        const auto factory = catalog.spot_factory_relocations.find (stable_type);
        if (factory != catalog.spot_factory_relocations.end ())
            wire.policy = factory->second.kind;
    }
}

bool mesh_node_runtime_t::retains_admission (const zlink::routing_id_t &rid,
                                             std::uint64_t generation) const
{
    if (!_node || !generation)
        return false;
    return _node->transport ().topology ().retains_admission (rid.to_bytes (), generation);
}

void mesh_node_runtime_t::retire_ended_admission (const zlink::routing_id_t &rid,
                                                  std::uint64_t generation)
{
    if (_node)
        _node->transport ().retire_ended_admission (rid.to_bytes (), generation);
}

void mesh_node_runtime_t::retire_missing_manual_peer_admissions ()
{
    if (_node)
        _node->transport ().retire_missing_manual_peer_admissions ();
}

void mesh_node_runtime_t::bind_channel_owners (
  std::shared_ptr<runtime::peer_owner_tracker_t> owners)
{
    if (_node)
        _node->transport ().topology ().bind_channel_owners (std::move (owners));
}

std::string mesh_node_runtime_t::mesh_name () const
{
    if (const auto config = startup_configuration ())
        return config->mesh_name;
    return _state->lane.run_sync ([&] { return _state->mesh_name; });
}

std::chrono::milliseconds mesh_node_runtime_t::default_request_timeout () const
{
    if (const auto config = startup_configuration ())
        return config->default_request_timeout;
    return _state->lane.run_sync ([&] { return _state->default_request_timeout; });
}

std::optional<zlink::routing_id_t> mesh_node_runtime_t::routing_id () const
{
    if (_node)
        return zlink::routing_id_t::from (
          _node->transport ().startup_descriptor ().node_routing_id);
    return _state->lane.run_sync ([&] { return _state->routing_id; });
}

task_t<std::optional<zlink::routing_id_t>> mesh_node_runtime_t::routing_id_async () const
{
    if (_node)
        return task_t<std::optional<zlink::routing_id_t>> (
          result_t<std::optional<zlink::routing_id_t>>::success (
            zlink::routing_id_t::from (_node->transport ().startup_descriptor ().node_routing_id)));
    const auto state = _state;
    return state->lane.run_task ([state] { return state->routing_id; });
}

task_t<std::pair<std::string, std::optional<zlink::routing_id_t>>>
mesh_node_runtime_t::identity_async () const
{
    if (_node) {
        const auto &descriptor = _node->transport ().startup_descriptor ();
        using identity_t = std::pair<std::string, std::optional<zlink::routing_id_t>>;
        return task_t<identity_t> (result_t<identity_t>::success (
          {descriptor.mesh_name, zlink::routing_id_t::from (descriptor.node_routing_id)}));
    }
    const auto state = _state;
    return state->lane.run_task (
      [state] { return std::pair{state->mesh_name, state->routing_id}; });
}

std::string mesh_node_runtime_t::listen_endpoint () const
{
    return _state->lane
      .run ([&] {
          if (_state->listen_port && !_state->bind_host_override) {
              if (const auto options = _state->framework_options.lock ()) {
                  return mesh_endpoint_notation::normalize_endpoint (
                    "tcp://" + mesh_endpoint_notation::bracket_ipv6_host (options->bind_host) + ":"
                    + std::to_string (*_state->listen_port));
              }
          }
          return _state->listen_endpoint;
      })
      .get ();
}

object_role_t mesh_node_runtime_t::object_role () const
{
    if (const auto config = startup_configuration ())
        return config->object_role;
    return _state->lane.run ([&] { return _state->object_role; }).get ();
}

void mesh_node_runtime_t::visit_channel_names (
  const std::function<void (const std::string &)> &visit) const
{
    if (const auto config = startup_configuration ()) {
        for (const auto &name : config->channel_names)
            visit (name);
        return;
    }
    _state->lane.run_sync_result ([&] {
        for (const auto &[name, _] : _state->channels)
            visit (name);
    });
}

std::vector<std::string> mesh_node_runtime_t::channel_names () const
{
    if (const auto config = startup_configuration ())
        return config->channel_names;
    return _state->lane.run_checked ([state = _state] { return channel_names_on_lane (*state); })
      .get ();
}

std::vector<std::string>
mesh_node_runtime_t::channel_names_on_lane (const mesh_node_builder_state_t &state)
{
    std::vector<std::string> result;
    result.reserve (state.channels.size ());
    for (const auto &[name, _] : state.channels)
        result.push_back (name);
    return result;
}

std::map<std::string, int> mesh_node_runtime_t::channel_weights () const
{
    return _state->lane
      .run ([&] {
          std::map<std::string, int> result;
          for (const auto &[name, registration] : _state->channels)
              if (registration.server)
                  result.emplace (name, registration.weight);
          return result;
      })
      .get ();
}

int mesh_node_runtime_t::placement_weight () const
{
    return _state->lane.run ([&] { return _state->placement_weight; }).get ();
}

std::int32_t mesh_node_runtime_t::actor_limit () const
{
    if (const auto config = startup_configuration ())
        return config->actor_limit;
    return _state->lane.run ([&] { return _state->actor_limit; }).get ();
}

std::int32_t mesh_node_runtime_t::spot_limit () const
{
    if (const auto config = startup_configuration ())
        return config->spot_limit;
    return _state->lane.run ([&] { return _state->spot_limit; }).get ();
}

std::uint64_t mesh_node_runtime_t::active_actor_count () const
{
    return spot_node_runtime_t (_state->spot_state).local_actor_count ();
}

std::uint64_t mesh_node_runtime_t::active_spot_count () const
{
    return spot_node_runtime_t (_state->spot_state).active_user_spot_count ();
}

activation_admission_t &mesh_node_runtime_t::activation_admission () const
{
    return *_state->spot_state->activation_admission;
}

void mesh_node_runtime_t::set_placement_weight (int weight)
{
    if (!_node)
        throw configuration_error ("MeshNode has not started");
    if (weight < 0 || weight > static_cast<int> (runtime::protocol::service_wire::BOUNDS.weightMax))
        throw configuration_error ("placement weight must be in range 0..10000");
    std::function<void (const std::map<std::string, int> &, int, std::uint64_t)> publisher;
    std::map<std::string, int> channel_weights;
    _state->lane
      .run ([&] {
          publisher = _descriptor_publisher;
          for (const auto &[name, registration] : _state->channels)
              if (registration.server)
                  channel_weights.emplace (name, registration.weight);
      })
      .get ();
    const auto published = native_node ().transport ().publish_descriptor_update (
      [weight] (runtime::mesh::service_node_descriptor_t &descriptor) {
          if (descriptor.descriptor_revision == std::numeric_limits<std::uint64_t>::max ())
              throw configuration_error ("MeshNode descriptor revision is exhausted");
          descriptor.placement_weight = weight;
          ++descriptor.descriptor_revision;
      });
    if (publisher)
        publisher (channel_weights, weight, published.descriptor_revision);
    _state->lane.run ([&] { _state->placement_weight = weight; }).get ();
}

void mesh_node_runtime_t::set_channel_weight (const std::string &channel_name, int weight)
{
    if (!_node)
        throw configuration_error ("MeshNode has not started");
    if (weight < 0 || weight > static_cast<int> (runtime::protocol::service_wire::BOUNDS.weightMax))
        throw configuration_error ("channel weight must be in range 0..10000");
    std::function<void (const std::map<std::string, int> &, int, std::uint64_t)> publisher;
    std::map<std::string, int> channel_weights;
    int placement_weight = 100;
    _state->lane
      .run ([&] {
          for (const auto &[name, registration] : _state->channels)
              if (registration.server)
                  channel_weights.emplace (name,
                                           name == channel_name ? weight : registration.weight);
          placement_weight = _state->placement_weight;
          publisher = _descriptor_publisher;
      })
      .get ();
    const auto published = native_node ().transport ().publish_descriptor_update (
      [&channel_name, weight] (runtime::mesh::service_node_descriptor_t &descriptor) {
          const auto descriptor_channel =
            runtime::mesh::find_service_channel (descriptor, channel_name);
          if (!descriptor_channel)
              throw configuration_error ("RouteMesh channel is not configured: "
                                         + descriptor.mesh_name + "/" + channel_name);
          descriptor_channel->weight = weight;
          if (descriptor.descriptor_revision == std::numeric_limits<std::uint64_t>::max ())
              throw configuration_error ("MeshNode descriptor revision is exhausted");
          ++descriptor.descriptor_revision;
      });
    if (publisher)
        publisher (channel_weights, placement_weight, published.descriptor_revision);
    _state->lane.run ([&] { _state->channels.at (channel_name).weight = weight; }).get ();
}

void mesh_node_runtime_t::application_work_enqueued () noexcept
{
    _pending_application_callbacks.fetch_add (1, std::memory_order_relaxed);
}

void mesh_node_runtime_t::application_work_started () noexcept
{
    _pending_application_callbacks.fetch_sub (1, std::memory_order_relaxed);
    _active_application_callbacks.fetch_add (1, std::memory_order_relaxed);
}

void mesh_node_runtime_t::application_work_finished () noexcept
{
    [[maybe_unused]] const auto previous =
      _active_application_callbacks.fetch_sub (1, std::memory_order_relaxed);
    assert (previous != 0);
}

void mesh_node_runtime_t::note_local_node_submit_attempt ()
{
}

void mesh_node_runtime_t::local_application_work_finished () noexcept
{
    application_work_finished ();
}

std::uint64_t mesh_node_runtime_t::pending_application_callbacks () const noexcept
{
    return _pending_application_callbacks.load (std::memory_order_relaxed);
}

std::uint64_t mesh_node_runtime_t::active_application_callbacks () const noexcept
{
    return _active_application_callbacks.load (std::memory_order_relaxed);
}

std::size_t mesh_node_runtime_t::pending_transport_operations () const noexcept
{
    return _node ? _node->pending_drain_operation_count () : 0;
}

std::uint64_t mesh_node_runtime_t::active_completion_waiters () const noexcept
{
    return _active_completion_waiters.load (std::memory_order_acquire);
}

std::shared_ptr<mesh_node_runtime_t> mesh_node_runtime_t::from (zlink_builder_t &builder,
                                                                const std::string &mesh_name)
{
    const auto found = builder._state->mesh_nodes.find (mesh_name);
    if (found == builder._state->mesh_nodes.end ()) {
        return {};
    }
    return std::make_shared<mesh_node_runtime_t> (found->second);
}

std::vector<std::shared_ptr<mesh_node_builder_state_t>>
mesh_node_runtime_t::registrations (zlink_builder_t &builder)
{
    std::vector<std::shared_ptr<mesh_node_builder_state_t>> registrations;
    registrations.reserve (builder._state->mesh_nodes.size ());
    for (const auto &[_, registration] : builder._state->mesh_nodes)
        registrations.push_back (registration);
    return registrations;
}
} // namespace zlink::framework::detail

namespace zlink::framework
{

namespace mesh_endpoint_notation = detail::mesh_node_runtime_internal::mesh_endpoint_notation;

mesh_peer_connections_t::mesh_peer_connections_t (
  std::shared_ptr<detail::mesh_node_builder_state_t> state) :
    _state (std::move (state))
{
}

void mesh_peer_connections_t::connect (std::string endpoint)
{
    if (endpoint.empty ()) {
        throw detail::configuration_error ("peer endpoint is required");
    }
    mesh_peer_connection_t connection{
      detail::next_connection_intent_id (), {}, std::move (endpoint)};
    std::function<void (const mesh_peer_connection_t &)> activate;
    _state->lane
      .run ([&] {
          _state->peer_connections.push_back (connection);
          activate = _state->runtime_peer_connect;
      })
      .get ();
    if (activate)
        activate (connection);
}

void mesh_peer_connections_t::connect (zlink::routing_id_t expected_routing_id,
                                       std::string endpoint)
{
    if (endpoint.empty ()) {
        throw detail::configuration_error ("peer endpoint is required");
    }
    mesh_peer_connection_t connection{detail::next_connection_intent_id (),
                                      std::move (expected_routing_id), std::move (endpoint)};
    std::function<void (const mesh_peer_connection_t &)> activate;
    _state->lane
      .run ([&] {
          _state->peer_connections.push_back (connection);
          activate = _state->runtime_peer_connect;
      })
      .get ();
    if (activate)
        activate (connection);
}

void mesh_peer_connections_t::disconnect (std::string endpoint)
{
    std::vector<mesh_peer_connection_t> matches;
    std::function<void (const mesh_peer_connection_t &)> deactivate;
    _state->lane
      .run ([&] {
          for (const auto &connection : _state->peer_connections)
              if (connection.endpoint == endpoint)
                  matches.push_back (connection);
          deactivate = _state->runtime_peer_disconnect;
      })
      .get ();
    if (matches.empty ())
        return;

    // Core owns one outbound registration per endpoint. Retain its public
    // intent IDs on failure and leave any concurrently added IDs untouched.
    if (deactivate) {
        try {
            for (const auto &connection : matches)
                deactivate (connection);
        }
        catch (...) {
            _state->spot_state->runtime_failures ()->report_diagnostic (std::current_exception ());
            return;
        }
    }
    std::unordered_set<std::uint64_t> removed;
    for (const auto &connection : matches)
        removed.insert (connection.intent_id);
    _state->lane
      .run ([&] {
          std::erase_if (_state->peer_connections, [&] (const auto &connection) {
              return removed.contains (connection.intent_id);
          });
      })
      .get ();
}

std::vector<mesh_peer_connection_t> mesh_peer_connections_t::list_connections () const
{
    return _state->lane.run ([&] { return _state->peer_connections; }).get ();
}

mesh_channel_builder_t::mesh_channel_builder_t (
  std::shared_ptr<detail::mesh_node_builder_state_t> state, std::string channel_name) :
    _state (std::move (state)), _channel_name (std::move (channel_name))
{
}

mesh_channel_client_builder_t mesh_channel_builder_t::client ()
{
    return _state->lane
      .run ([&] {
          auto &channel = _state->channels[_channel_name];
          if (channel.role_selected)
              throw detail::configuration_error ("RouteMesh channel role is already selected: "
                                                 + _channel_name);
          channel.role_selected = true;
          channel.server = false;
          return mesh_channel_client_builder_t{};
      })
      .get ();
}

mesh_channel_server_builder_t mesh_channel_builder_t::server ()
{
    _state->lane
      .run ([&] {
          auto &channel = _state->channels[_channel_name];
          if (channel.role_selected)
              throw detail::configuration_error ("RouteMesh channel role is already selected: "
                                                 + _channel_name);
          channel.role_selected = true;
          channel.server = true;
      })
      .get ();
    return mesh_channel_server_builder_t (_state, _channel_name);
}

mesh_channel_server_builder_t::mesh_channel_server_builder_t (
  std::shared_ptr<detail::mesh_node_builder_state_t> state, std::string channel_name) :
    _state (std::move (state)), _channel_name (std::move (channel_name))
{
}

mesh_channel_server_builder_t &mesh_channel_server_builder_t::set_weight (int weight)
{
    if (weight < 0
        || weight > static_cast<int> (runtime::protocol::service_wire::BOUNDS.weightMax)) {
        throw detail::configuration_error ("ChannelName weight must be in range 0..10000");
    }
    _state->lane.run ([&] { _state->channels[_channel_name].weight = weight; }).get ();
    return *this;
}

mesh_channel_server_builder_t &
mesh_channel_server_builder_t::use_handler_group (std::string group_name)
{
    if (group_name.empty ()) {
        throw detail::configuration_error ("handler group name is required");
    }
    std::shared_ptr<detail::handler_group_options_state_t> handler_groups;
    _state->lane
      .run ([&] {
          _state->channels[_channel_name].handler_group = group_name;
          handler_groups = _state->handler_groups;
      })
      .get ();
    if (handler_groups) {
        handler_groups->add_mesh_channel (
          group_name, _channel_name,
          {detail::handler_group_kind_t::request, detail::handler_group_kind_t::send},
          "MeshNode channel");
    }
    return *this;
}

mesh_channel_server_builder_t &
mesh_channel_server_builder_t::add_handler_group (std::string group_name)
{
    return use_handler_group (std::move (group_name));
}

mesh_channel_server_builder_t &mesh_channel_server_builder_t::add_handler_registration (
  detail::mesh_handler_registration_t registration)
{
    detail::route_handler_descriptor_t descriptor{registration.request
                                                    ? runtime::messaging::message_kind_t::request
                                                    : runtime::messaging::message_kind_t::command,
                                                  registration.dispatch_name,
                                                  registration.packet_name,
                                                  registration.owner_type,
                                                  registration.message_type,
                                                  registration.reply_type};
    _state->lane
      .run ([&] {
          _state->handlers.add_handler (std::move (descriptor), std::move (registration.invoke),
                                        std::move (registration.bind_codecs));
      })
      .get ();
    return *this;
}

mesh_node_builder_t::mesh_node_builder_t (
  std::shared_ptr<detail::mesh_node_builder_state_t> state) :
    _state (std::move (state)), _peer_connections (_state)
{
}

mesh_channel_builder_t mesh_node_builder_t::channel_name (std::string channel_name)
{
    if (channel_name.empty ()) {
        throw detail::configuration_error ("ChannelName is required");
    }
    std::function<void (const std::string &)> observer;
    _state->lane
      .run ([&] {
          _state->channels.try_emplace (channel_name);
          observer = _state->channel_name_observer;
      })
      .get ();
    if (observer) {
        observer (channel_name);
    }
    return mesh_channel_builder_t (_state, std::move (channel_name));
}

mesh_channel_builder_t mesh_node_builder_t::channel (std::string channel_name)
{
    return this->channel_name (std::move (channel_name));
}

mesh_node_builder_t &mesh_node_builder_t::listen (std::string endpoint)
{
    if (endpoint.empty ()) {
        throw detail::configuration_error ("MeshNode listen endpoint is required");
    }
    _state->lane
      .run ([&] {
          _state->listen_port.reset ();
          _state->listen_endpoint = mesh_endpoint_notation::normalize_endpoint (endpoint);
      })
      .get ();
    return *this;
}

mesh_node_builder_t &mesh_node_builder_t::listen (std::uint16_t port)
{
    _state->lane
      .run ([&] {
          _state->listen_port = port;
          _state->listen_endpoint = mesh_endpoint_notation::normalize_endpoint (
            "tcp://" + mesh_endpoint_notation::bracket_ipv6_host (_state->bind_host) + ":"
            + std::to_string (port));
      })
      .get ();
    return *this;
}

mesh_node_builder_t &mesh_node_builder_t::set_bind_host (std::string host)
{
    if (host.empty ())
        throw detail::configuration_error ("MeshNode bind host is required");
    _state->lane
      .run ([&] {
          _state->bind_host_override = host;
          _state->bind_host = std::move (host);
          if (_state->listen_port) {
              _state->listen_endpoint = mesh_endpoint_notation::normalize_endpoint (
                "tcp://" + mesh_endpoint_notation::bracket_ipv6_host (_state->bind_host) + ":"
                + std::to_string (*_state->listen_port));
          }
      })
      .get ();
    return *this;
}

mesh_node_builder_t &mesh_node_builder_t::set_advertise_host (std::string host)
{
    if (host.empty ())
        throw detail::configuration_error ("MeshNode advertise host is required");
    _state->lane
      .run ([&] {
          _state->advertise_host_override = host;
          _state->advertise_host = std::move (host);
      })
      .get ();
    return *this;
}

mesh_node_builder_t &mesh_node_builder_t::set_routing_id (zlink::routing_id_t routing_id)
{
    _state->lane
      .run ([&] {
          if (_state->automatic_routing_id_prefix)
              throw detail::configuration_error ("MeshNode cannot configure both a fixed routing "
                                                 "id and an automatic routing id prefix");
          _state->routing_id = std::move (routing_id);
      })
      .get ();
    return *this;
}

mesh_node_builder_t &mesh_node_builder_t::set_automatic_routing_id_prefix (std::string prefix)
{
    if (!detail::is_valid_automatic_routing_id_prefix (prefix))
        throw detail::configuration_error ("MeshNode automatic routing id prefix must contain "
                                           "1..64 ASCII letters, digits, '.', '_' or '-'");
    _state->lane
      .run ([&] {
          if (_state->routing_id || _state->automatic_routing_id_prefix)
              throw detail::configuration_error ("MeshNode cannot configure both a fixed routing "
                                                 "id and an automatic routing id prefix");
          _state->automatic_routing_id_prefix = std::move (prefix);
      })
      .get ();
    return *this;
}

mesh_node_builder_t &mesh_node_builder_t::set_object_role (object_role_t role)
{
    _state->lane.run ([&] { _state->object_role = role; }).get ();
    return *this;
}

mesh_node_builder_t &mesh_node_builder_t::set_placement_weight (int weight)
{
    if (weight < 0 || weight > static_cast<int> (runtime::protocol::service_wire::BOUNDS.weightMax))
        throw detail::configuration_error ("placement weight must be in range 0..10000");
    _state->lane.run ([&] { _state->placement_weight = weight; }).get ();
    return *this;
}

mesh_node_builder_t &mesh_node_builder_t::set_actor_limit (std::int32_t limit)
{
    if (limit < 0)
        throw detail::configuration_error ("Actor capacity limit must be non-negative");
    _state->lane.run ([&] { _state->actor_limit = limit; }).get ();
    return *this;
}

mesh_node_builder_t &mesh_node_builder_t::set_spot_limit (std::int32_t limit)
{
    if (limit < 0)
        throw detail::configuration_error ("Spot capacity limit must be non-negative");
    _state->lane.run ([&] { _state->spot_limit = limit; }).get ();
    return *this;
}

mesh_node_builder_t &
mesh_node_builder_t::set_instance_spot_idle_timeout (std::chrono::milliseconds timeout)
{
    if (timeout < std::chrono::milliseconds::zero ())
        throw detail::configuration_error ("Instance Spot idle timeout must not be negative");
    _state->lane
      .run ([&] {
          _state->instance_spot_idle_timeout = timeout;
          _state->spot_state->lane
            .run ([&] { _state->spot_state->instance_spot_idle_timeout = timeout; })
            .get ();
      })
      .get ();
    return *this;
}

mesh_node_builder_t &mesh_node_builder_t::set_activation_concurrency (std::int32_t limit)
{
    if (limit <= 0)
        throw detail::configuration_error ("Activation concurrency limit must be positive");
    _state->spot_state->activation_admission->set_limit (limit);
    return *this;
}

mesh_node_socket_config_t &mesh_node_builder_t::configure_router_socket ()
{
    return _state->socket;
}

mesh_peer_connections_t &mesh_node_builder_t::peer_connections ()
{
    return _peer_connections;
}

mesh_node_builder_t &
mesh_node_builder_t::set_default_request_timeout (std::chrono::milliseconds timeout)
{
    if (timeout <= std::chrono::milliseconds::zero ()) {
        throw detail::configuration_error ("request timeout must be greater than zero");
    }
    _state->lane.run ([&] { _state->default_request_timeout = timeout; }).get ();
    return *this;
}

void mesh_node_builder_t::mark_node_direct_handler ()
{
    _state->lane.run ([&] { _state->has_node_direct_handler = true; }).get ();
}

spot_node_builder_t &mesh_node_builder_t::spot_builder ()
{
    return _state->spot_builder;
}

std::string mesh_node_builder_t::route_dispatch_name () const
{
    return _state->lane.run ([&] { return _state->mesh_name; }).get ();
}

} // namespace zlink::framework
