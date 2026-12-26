/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/client_server/server_owner_registry.hpp"

#include "runtime/channels/channel_runtime.hpp"
#include "runtime/transport/listener_identity.hpp"

#include <algorithm>
#include <limits>

namespace zlink::framework::runtime::client_server
{

server_owner_registry_t::server_owner_registry_t (
  message_bus_t bus,
  bool has_store,
  std::map<std::string, std::string> advertise_hosts,
  std::shared_ptr<listener_status_registry_t> listeners) :
    _bus (std::move (bus)),
    _has_store (has_store),
    _advertise_hosts (std::move (advertise_hosts)),
    _listeners (listeners ? std::move (listeners) : std::make_shared<listener_status_registry_t> ())
{
}

server_owner_registry_t::path_t
server_owner_registry_t::path_for (const channel_snapshot_t &channel) const noexcept
{
    if (!channel.server.enabled || channel.server.bind_endpoints.empty ())
        return path_t::none;
    return _has_store ? path_t::store : path_t::manual;
}

std::shared_ptr<raw_client_server_server_t>
server_owner_registry_t::start (const channel_snapshot_t &channel,
                                raw_client_server_server_options_t options,
                                offload_executor_t *executor)
{
    const auto runtime = detail::channel_runtime_t::from (_bus);
    const bool manual = path_for (channel) == path_t::manual;
    std::unique_lock lock (_owners_mutex);
    auto [position, inserted] = _owners.try_emplace (channel.name);
    if (!inserted)
        throw std::logic_error ("ClientServer Server already started: " + channel.name);
    auto &entry = position->second;
    try {
        if (manual) {
            entry.manual_poller = std::make_unique<zlink::poller_t> ();
            options.transport_poller = entry.manual_poller.get ();
            options.transport_poller_slot = 1;
            options.transport_monitor_slot = 2;
        }
        auto &descriptor = options.descriptor;
        descriptor.channel_name = channel.name;
        descriptor.lifecycle_generation = make_lifecycle_generation ();
        if (channel.server.routing_id)
            descriptor.server_routing_id = channel.server.routing_id->to_bytes ();
        else if (!manual)
            descriptor.server_routing_id =
              zlink::routing_id_t::from (
                channel.name + ":server:" + std::to_string (make_lifecycle_generation ()))
                .to_bytes ();
        descriptor.weight = static_cast<std::uint32_t> (channel.server.service_weight);
        descriptor.security_identity = transport::default_security_identity;
        const auto max_bytes =
          channel.server.max_message_size ? channel.server.max_message_size->bytes () : 0;
        if (max_bytes > 0) {
            options.max_message_bytes = max_bytes;
            constexpr auto wire_max =
              static_cast<std::int64_t> (std::numeric_limits<std::uint32_t>::max ());
            descriptor.effective_max_message_bytes =
              static_cast<std::uint32_t> (std::min (max_bytes, wire_max));
        } else {
            options.max_message_bytes.reset ();
            descriptor.effective_max_message_bytes = 0u;
        }
        descriptor.advertised_endpoint = detail::client_server_bind_endpoint (channel.server);
        const auto advertise = _advertise_hosts.find (channel.name);
        if (advertise != _advertise_hosts.end ())
            options.advertise_host = advertise->second;
        options.runtime_failures = runtime.runtime_failures ();
        if (!options.diagnostics_logger)
            options.diagnostics_logger = runtime.diagnostics_logger ();
        options.dispatch_options = &runtime.dispatch_options_ref ();
        options.publish_descriptor = [listeners = _listeners] (const auto &value) {
            listeners->update_client_server_descriptor (
              value.channel_name,
              std::make_shared<const protocol::client_server_server_admission_t> (value));
        };
        entry.owner = std::make_shared<raw_client_server_server_t> (
          std::move (options), runtime.core_context (), executor);
        entry.owner->start (manual ? &channel.server : nullptr);
        entry.bound_endpoint = entry.owner->bound_endpoint ();
        return entry.owner;
    }
    catch (...) {
        const auto startup_failure = std::current_exception ();
        lock.unlock ();
        const auto failures = runtime.runtime_failures ();
        // The Store runtime retains its poller with any Server whose close fails.
        if (!failures->capture ([&] { finish_stop (channel.name); }) && manual) {
            failures->retain ([registry = shared_from_this (), name = channel.name] {
                registry->finish_stop (name);
            });
        }
        std::rethrow_exception (startup_failure);
    }
}

void server_owner_registry_t::publish_started (const raw_client_server_server_t &owner)
{
    auto value =
      std::make_shared<const protocol::client_server_server_admission_t> (owner.descriptor ());
    _listeners->update (listener_kind_t::client_server, value->channel_name,
                        value->advertised_endpoint, value);
    std::function<void (const std::string &)> listener;
    {
        std::lock_guard lock (_owners_mutex);
        listener = _started_listener;
    }
    if (listener)
        listener (value->channel_name);
}

void server_owner_registry_t::bind_started_listener (
  std::function<void (const std::string &)> notify)
{
    std::lock_guard lock (_owners_mutex);
    _started_listener = std::move (notify);
}

void server_owner_registry_t::finish_stop (
  const std::string &channel_name, std::optional<std::chrono::steady_clock::time_point> deadline)
{
    std::lock_guard lock (_owners_mutex);
    const auto found = _owners.find (channel_name);
    if (found == _owners.end ())
        return;
    auto &entry = found->second;
    if (entry.owner)
        entry.owner->close (deadline);
    runtime_failure_collector_t::close_resources (entry.manual_poller);
    _listeners->remove (listener_kind_t::client_server, channel_name);
    _owners.erase (found);
}

listener_status_registry_t::client_server_descriptor_ptr_t
server_owner_registry_t::published (const std::string &channel_name) const
{
    return _listeners->client_server_descriptor (channel_name);
}

std::optional<std::string>
server_owner_registry_t::bound_endpoint (const std::string &channel_name) const
{
    std::lock_guard lock (_owners_mutex);
    const auto found = _owners.find (channel_name);
    if (found == _owners.end () || found->second.bound_endpoint.empty ())
        return std::nullopt;
    return found->second.bound_endpoint;
}

} // namespace zlink::framework::runtime::client_server
