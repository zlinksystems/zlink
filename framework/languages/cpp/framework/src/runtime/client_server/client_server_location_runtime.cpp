/* SPDX-License-Identifier: Elastic-2.0 */

#include "client_server_location_runtime_worker.hpp"
#include "runtime/client_server/client_server_location_runtime.hpp"

#include "runtime/execution/task_result.hpp"
#include "runtime/diagnostics/topology_projection.hpp"
#include "runtime/execution/infrastructure_wait_guard.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/client_server/client_server_failure_mapper.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/dispatch_diagnostics_names.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/client_server/weighted_selector.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/monitoring/framework_runtime.hpp>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <variant>

namespace zlink::framework::runtime::client_server
{

using location_runtime_worker::default_security_identity;
using location_runtime_worker::location_options_of;
using location_runtime_worker::next_transport_poller_slot;
using location_runtime_worker::stable_key;

namespace
{

constexpr std::uint32_t default_effective_max_message_bytes =
  static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ());

} // namespace

mesh::service_node_state_t client_server_service_state (framework_runtime_state_t state)
{
    switch (state) {
        case framework_runtime_state_t::preparing:
            return mesh::service_node_state_t::preparing;
        case framework_runtime_state_t::serving:
            return mesh::service_node_state_t::serving;
        case framework_runtime_state_t::relocating:
        case framework_runtime_state_t::relocated:
        case framework_runtime_state_t::draining:
            return mesh::service_node_state_t::draining;
        case framework_runtime_state_t::stopped:
            return mesh::service_node_state_t::stopped;
        case framework_runtime_state_t::error:
            return mesh::service_node_state_t::error;
        default:
            throw std::invalid_argument ("invalid framework ClientServer runtime state");
    }
}

framework_runtime_state_t client_server_framework_state (mesh::service_node_state_t state)
{
    switch (state) {
        case mesh::service_node_state_t::preparing:
            return framework_runtime_state_t::preparing;
        case mesh::service_node_state_t::serving:
            return framework_runtime_state_t::serving;
        case mesh::service_node_state_t::retiring:
            return framework_runtime_state_t::relocating;
        case mesh::service_node_state_t::draining:
            return framework_runtime_state_t::draining;
        case mesh::service_node_state_t::stopped:
            return framework_runtime_state_t::stopped;
        case mesh::service_node_state_t::error:
            return framework_runtime_state_t::error;
        default:
            throw std::invalid_argument ("invalid service ClientServer runtime state");
    }
}


namespace
{


class client_server_observation_t final : public mesh_runtime_observation_t
{
  public:
    explicit client_server_observation_t (
      std::shared_ptr<client_server_location_runtime_t::observer_t> observer) :
        _observer (std::move (observer))
    {
    }

    ~client_server_observation_t () override { close (); }

    void close () override
    {
        if (_observer) {
            _observer->close ();
            _observer.reset ();
        }
    }

  private:
    std::shared_ptr<client_server_location_runtime_t::observer_t> _observer;
};

client_server_role_t local_role (const channel_snapshot_t &channel)
{
    if (channel.client.enabled && channel.server.enabled)
        return client_server_role_t::client_and_server;
    if (channel.server.enabled)
        return client_server_role_t::server;
    return client_server_role_t::client;
}

} // namespace

client_server_location_runtime_t::client_server_location_runtime_t (
  message_bus_t bus,
  std::vector<channel_snapshot_t> channels,
  location_runtime_t *locations,
  location_repository_t *store,
  location_repository_t *leases,
  service_provider_t &services,
  serializer_registry_t &serializers,
  const handler_registry_t &handlers,
  std::function<framework_runtime_state_t ()> framework_state,
  std::map<std::string, std::string> advertise_hosts,
  std::shared_ptr<listener_status_registry_t> listener_statuses,
  std::shared_ptr<application_job_queue_t> application_jobs,
  std::shared_ptr<server_owner_registry_t> server_owners) :
    _bus (std::move (bus)),
    _channel_runtime (detail::channel_runtime_t::from (_bus)),
    _channels (std::move (channels)),
    _locations (locations),
    _store (store),
    _leases (leases),
    _services (services),
    _framework_state (std::move (framework_state)),
    _serializers (&serializers),
    _handlers (&handlers),
    _application_jobs (
      application_jobs
        ? std::move (application_jobs)
        : std::make_shared<application_job_queue_t> (application_job_queue_configuration_t{
            application_job_queue_profile_t::balanced,
            static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ()), 1,
            static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ())})),
    _server_owners (server_owners
                      ? std::move (server_owners)
                      : std::make_shared<server_owner_registry_t> (_bus,
                                                                   _locations != nullptr,
                                                                   std::move (advertise_hosts),
                                                                   std::move (listener_statuses)))
{
    std::erase_if (_channels, [] (const auto &channel) {
        return !channel.server.enabled && !channel.client.enabled;
    });
}

client_server_location_runtime_t::~client_server_location_runtime_t () noexcept
{
    auto failures = _channel_runtime.runtime_failures ();
    if (!failures->capture ([&] { stop (); })) {
        for (const auto &[name, _] : _clients)
            _channel_runtime.unbind_client_server_transport (name);
        failures->retain ([poller = std::move (_transport_poller), servers = std::move (_servers),
                           server_owners = _server_owners, clients = std::move (_clients),
                           supply = std::move (_application_supply)] () mutable {
            runtime_failure_collector_t failures;
            failures.capture ([&] { runtime_failure_collector_t::close_resources (supply); });
            for (auto &[_, channel] : clients)
                for (auto &[__, connection] : channel->connections)
                    failures.capture ([&] { connection.owner->close (); });
            for (const auto &[name, _] : servers)
                failures.capture ([&] { server_owners->finish_stop (name); });
            failures.rethrow_if_failed ();
            runtime_failure_collector_t::close_resources (poller);
        });
    }
}

bool client_server_location_runtime_t::connects (const channel_snapshot_t &channel) noexcept
{
    return channel.client.enabled
           && (channel.client.discovery || !channel.client.connect_endpoints.empty ());
}

bool client_server_location_runtime_t::empty () const noexcept
{
    return std::none_of (_channels.begin (), _channels.end (), [this] (const auto &channel) {
        return _server_owners->path_for (channel) == server_owner_registry_t::path_t::store
               || connects (channel);
    });
}

client_server_location_runtime_t::snapshot_source_t
client_server_location_runtime_t::snapshot_source_locked (const std::string &channel_name) const
{
    snapshot_source_t source;
    source.channel_name = channel_name;
    const auto configured =
      std::find_if (_channels.begin (), _channels.end (),
                    [&] (const auto &channel) { return channel.name == channel_name; });
    if (configured == _channels.end ())
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "ClientServer channel is not configured: " + channel_name);

    source.role = local_role (*configured);
    source.host_state = _stopping.load (std::memory_order_acquire)
                          ? (_transport_poller ? framework_runtime_state_t::draining
                                               : framework_runtime_state_t::stopped)
                          : _framework_state ();
    const auto client = _clients.find (channel_name);
    if (client != _clients.end ()) {
        source.connections.reserve (client->second->connections.size ());
        for (const auto &[key, connection] : client->second->connections)
            source.connections.push_back (
              {connection.descriptor, connection.owner, key.starts_with ("manual|")});
    }
    source.local_admission = _server_owners->published (channel_name);
    const auto sequence = _snapshot_sequences.find (channel_name);
    source.sequence = sequence == _snapshot_sequences.end () ? 0 : sequence->second;
    return source;
}

task_t<client_server_channel_snapshot_t>
client_server_location_runtime_t::snapshot_task (std::string channel_name) const
{
    auto projection = co_await query_projection_task (std::move (channel_name));
    co_return co_await complete_query_task (std::move (projection));
}

task_t<client_server_channel_snapshot_t>
client_server_location_runtime_t::query_projection_task (std::string channel_name) const
{
    auto source = co_await _lane.run_task ([this, channel_name = std::move (channel_name)] {
        return snapshot_source_locked (channel_name);
    });
    co_return co_await build_snapshot_task (std::move (source));
}

task_t<client_server_channel_snapshot_t> client_server_location_runtime_t::complete_query_task (
  client_server_channel_snapshot_t projection) const
{
    auto channel_name = projection.channel_name;
    auto published =
      co_await _lane.run_task ([this, projection = std::move (projection)] () mutable {
          return publish_snapshot_locked (std::move (projection));
      });
    if (published)
        co_return std::move (*published);
    co_return co_await snapshot_task (std::move (channel_name));
}

task_t<client_server_channel_snapshot_t>
client_server_location_runtime_t::build_snapshot_task (snapshot_source_t source) const
{
    for (auto &connection : source.connections)
        connection.transport = co_await connection.owner->snapshot_status_task ();
    co_return build_snapshot (std::move (source));
}

client_server_channel_snapshot_t
client_server_location_runtime_t::build_snapshot (snapshot_source_t source) const
{
#ifndef NDEBUG
    assert (!_lane.is_on_lane ());
#endif
    client_server_channel_snapshot_t result;
    result.channel_name = std::move (source.channel_name);
    result.observed_at = std::chrono::system_clock::now ();
    result.local_role = source.role;
    result.targets.reserve (source.connections.size ()
                            + static_cast<bool> (source.local_admission));
    for (const auto &connection : source.connections) {
        const auto state = connection.manual && connection.transport.server_rid
                             ? client_server_framework_state (connection.transport.server_state)
                             : connection.descriptor.state;
        const auto peer = detail::project_topology_peer (
          connection.transport.server_rid.value_or (connection.descriptor.server_rid), state,
          connection.transport.ready, connection.transport.connecting,
          topology_reason_t::no_ready_target);
        result.targets.push_back (
          {peer.node_rid, connection.descriptor.weight, peer.state, peer.unavailable_reason});
    }
    const auto host_state = source.host_state;
    if (source.local_admission) {
        const auto &admission = *source.local_admission;
        const auto local_state =
          detail::topology_state_for_host (host_state, topology_state_t::ready)
              == topology_state_t::stopping
            ? host_state
            : client_server_framework_state (admission.state);
        const auto peer = detail::project_topology_peer (
          zlink::routing_id_t::from (admission.server_routing_id), local_state,
          admission.state == mesh::service_node_state_t::serving,
          admission.state == mesh::service_node_state_t::preparing,
          topology_reason_t::no_ready_target);
        client_server_target_snapshot_t local{peer.node_rid, static_cast<int> (admission.weight),
                                              peer.state, peer.unavailable_reason};
        const auto existing = std::find_if (
          result.targets.begin (), result.targets.end (),
          [&local] (const auto &target) { return target.node_rid == local.node_rid; });
        if (existing == result.targets.end ())
            result.targets.push_back (std::move (local));
        else
            *existing = std::move (local);
    }
    const auto ready_count =
      std::count_if (result.targets.begin (), result.targets.end (),
                     [] (const auto &target) { return target.state == peer_state_t::ready; });
    result.ready_target_count = static_cast<std::uint32_t> (
      std::min<std::size_t> (ready_count, std::numeric_limits<std::uint32_t>::max ()));
    const bool eligible =
      std::any_of (result.targets.begin (), result.targets.end (), [] (const auto &target) {
          return target.state == peer_state_t::ready && target.weight > 0;
      });
    result.state = detail::topology_state_for_host (
      host_state, eligible ? topology_state_t::ready : topology_state_t::degraded);
    result.is_ready = result.state == topology_state_t::ready;
    result.sequence = source.sequence;
    return result;
}

bool client_server_location_runtime_t::snapshot_equivalent (
  const client_server_channel_snapshot_t &left,
  const client_server_channel_snapshot_t &right) noexcept
{
    return left.channel_name == right.channel_name && left.local_role == right.local_role
           && left.state == right.state && left.is_ready == right.is_ready
           && left.ready_target_count == right.ready_target_count
           && std::equal (left.targets.begin (), left.targets.end (), right.targets.begin (),
                          right.targets.end (), [] (const auto &a, const auto &b) {
                              return a.node_rid == b.node_rid && a.weight == b.weight
                                     && a.state == b.state
                                     && a.unavailable_reason == b.unavailable_reason;
                          });
}

client_server_channel_snapshot_t
client_server_location_runtime_t::snapshot (std::string channel_name) const
{
    return snapshot_task (std::move (channel_name)).result ().value ();
}

std::unique_ptr<mesh_runtime_observation_t> client_server_location_runtime_t::observe (
  std::string channel_name,
  std::size_t capacity,
  std::function<void (const observed_status_t<client_server_channel_snapshot_t> &)> observer)
{
    if (channel_name.empty () || capacity == 0 || !observer)
        throw std::invalid_argument ("ClientServer observation requires a channel and callback");
    auto value = std::make_shared<observer_t> (
      capacity, std::move (observer),
      _locations ? _locations->monitoring ()
                 : std::shared_ptr<framework::detail::monitoring_runtime_state_t>{});
    value->start ();
    auto source = _lane
                    .run_checked ([this, &channel_name, &value] {
                        auto source = snapshot_source_locked (channel_name);
                        _observers[channel_name].push_back (value);
                        return source;
                    })
                    .get ();
    auto initial = build_snapshot_task (std::move (source)).result ().value ();
    _lane
      .run_checked (
        [this, &initial, &value] { publish_snapshot_locked (std::move (initial), value); })
      .get ();
    return std::make_unique<client_server_observation_t> (std::move (value));
}

bool client_server_location_runtime_t::is_ready (std::string channel_name) const
{
    return snapshot (std::move (channel_name)).is_ready;
}

// Runtime monitoring §4·§6: a projection is published only from the status it was taken from.
// When another publication won the turn first, either projection may describe the later
// channel state, so this returns nothing and the caller projects again from the winner. A new
// observer registered with the projection's source has already received that publication.
std::optional<client_server_channel_snapshot_t>
client_server_location_runtime_t::publish_snapshot_locked (
  client_server_channel_snapshot_t current,
  const std::shared_ptr<observer_t> &initial_observer) const
{
    const auto &channel_name = current.channel_name;
    const auto previous = _last_snapshots.find (channel_name);
    if (previous != _last_snapshots.end () && current.sequence < previous->second.sequence)
        return std::nullopt;
    const bool changed =
      previous == _last_snapshots.end () || !snapshot_equivalent (previous->second, current);
    if (changed) {
        current.sequence = ++_snapshot_sequences[channel_name];
        current.observed_at = std::chrono::system_clock::now ();
        _last_snapshots.insert_or_assign (channel_name, current);
    } else if (previous != _last_snapshots.end ()) {
        current = previous->second;
    }
    const bool terminal = detail::topology_is_terminal (current.state);
    auto &registered = _observers[channel_name];
    auto write = registered.begin ();
    for (auto read = registered.begin (); read != registered.end (); ++read) {
        if (auto value = read->lock ()) {
            if (changed || value == initial_observer)
                value->enqueue (channel_name, current, terminal);
            *write++ = *read;
        }
    }
    registered.erase (write, registered.end ());
    return current;
}

task_t<void> client_server_location_runtime_t::publish_snapshot_changes ()
{
    auto sources = co_await _lane.run_task ([this] {
        std::vector<snapshot_source_t> result;
        result.reserve (_channels.size ());
        for (const auto &channel : _channels)
            result.push_back (snapshot_source_locked (channel.name));
        return result;
    });
    std::vector<client_server_channel_snapshot_t> snapshots;
    snapshots.reserve (sources.size ());
    for (auto &source : sources)
        snapshots.push_back (co_await build_snapshot_task (std::move (source)));
    const bool lost =
      co_await _lane.run_task ([this, snapshots = std::move (snapshots)] () mutable {
          bool any_lost = false;
          for (auto &current : snapshots)
              any_lost = !publish_snapshot_locked (std::move (current)) || any_lost;
          return any_lost;
      });
    if (lost)
        co_await publish_snapshot_changes ();
}

void client_server_location_runtime_t::start ()
{
    if (empty ())
        return;
    if (!_locations && std::any_of (_channels.begin (), _channels.end (), [] (const auto &channel) {
            return channel.client.enabled && channel.client.discovery;
        }))
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "ClientServer automatic discovery requires a Location Store");
    const auto owner = _locations ? _locations->current_owner_token () : std::nullopt;

    {
        std::lock_guard lock (_server_progress_mutex);
        _stop = std::stop_source{};
        _stopping.store (false, std::memory_order_release);
    }
    try {
        _lane.run_checked ([this] { _transport_poller = std::make_unique<zlink::poller_t> (); })
          .get ();
        _wake_timer->attach (*_transport_poller);
        _application_supply = std::make_unique<application_supply_slot_t> (
          _application_jobs, [wake = _wake_timer] { wake->signal (); });
        for (const auto &channel : _channels) {
            if (_server_owners->path_for (channel) == server_owner_registry_t::path_t::store)
                start_server (channel, owner);
            if (connects (channel))
                start_client (channel);
        }
        reconcile ();
        _channel_runtime.mark_auto_connect_active ();
        start_transport ();
    }
    catch (...) {
        stop ();
        throw;
    }
}

void client_server_location_runtime_t::start_server (
  const channel_snapshot_t &channel, const std::optional<location_owner_token_t> &publication_owner)
{
    _locations->register_metric_scope ("channel", channel.name);
    raw_client_server_server_options_t transport;
    transport.transport_poller = _transport_poller.get ();
    transport.transport_poller_slot = next_transport_poller_slot ();
    transport.transport_monitor_slot = next_transport_poller_slot ();
    transport.application_jobs = _application_jobs;
    auto entry = std::make_unique<server_entry_t> ();
    entry->capability = channel.server;
    auto &server = *_servers.emplace (channel.name, std::move (entry)).first->second;
    auto raw = _server_owners->start (channel, std::move (transport));
    server.owner = raw;
    raw->mailbox ().bind_application_dispatch (
      {},
      [this, weak = std::weak_ptr<raw_client_server_server_t> (raw)] (const std::string &owner) {
          auto server = weak.lock ();
          if (!server)
              return;
          {
              std::lock_guard lock (_server_progress_mutex);
              ++_active_application_drains;
          }
          std::optional<task_t<void>> task;
          try {
              task.emplace (runtime::handler_coroutine_executor ().submit<void> (
                [this, server = std::move (server), owner] () mutable {
                    return drain_server_owner (std::move (server), std::move (owner));
                }));
          }
          catch (const std::exception &) {
              _channel_runtime.runtime_failures ()->report (std::current_exception ());
              std::lock_guard lock (_server_progress_mutex);
              --_active_application_drains;
              _server_progress_changed.notify_all ();
              return;
          }
          try {
              detail::observe_task_terminal (*task, [this] (const result_t<void> &result) {
                  if (!result)
                      _channel_runtime.runtime_failures ()->report (result.exception ());
                  {
                      std::lock_guard lock (_server_progress_mutex);
                      --_active_application_drains;
                      _server_progress_changed.notify_all ();
                  }
              });
          }
          catch (const std::exception &) {
              _channel_runtime.runtime_failures ()->report (std::current_exception ());
          }
      });
    if (publication_owner) {
        auto descriptor = to_descriptor (raw->descriptor (), *publication_owner);
        const auto stored = infrastructure_result ([&] {
                                return _locations->descriptor_write_confirmed ([&] {
                                    return _store->update_client_server (
                                      descriptor, location_write_intent_t::new_claim);
                                });
                            }).value ();
        if (stored)
            server.published_descriptor = std::move (descriptor);
    }
    _server_owners->publish_started (*raw);
}

void client_server_location_runtime_t::start_client (const channel_snapshot_t &channel)
{
    if (_locations)
        _locations->register_metric_scope ("channel", channel.name);
    auto entry = std::make_shared<client_channel_t> ();
    entry->snapshot = channel;
    entry->routing_id = client_routing_id (channel);
    _lane.run_sync ([&] { _clients.emplace (channel.name, entry); });
    _channel_runtime.bind_client_server_receiver_transport (
      channel.name,
      [this, entry] (std::string_view packet_name, std::string_view content_type,
                     detail::wire_body_t message,
                     const std::map<std::string, std::string> &metadata) {
          return send (*entry, packet_name, content_type, std::move (message), metadata);
      },
      [this, entry] (std::string_view packet_name, std::string_view content_type,
                     detail::wire_body_t message, std::chrono::steady_clock::time_point deadline,
                     const std::map<std::string, std::string> &metadata,
                     detail::request_receiver_t<encoded_payload_t> receiver) {
          request (entry, packet_name, content_type, std::move (message), deadline, metadata,
                   std::move (receiver));
      });
}

bool client_server_location_runtime_t::publish_descriptor_state (
  framework_runtime_state_t state) noexcept
{
    return state != framework_runtime_state_t::draining || request_publication ();
}

task_t<bool>
client_server_location_runtime_t::republish_after_store_recovery (location_write_intent_t intent)
{
    // stop() owns descriptor removal, so a stopping runtime has nothing to republish.
    if (empty () || _stopping.load (std::memory_order_acquire))
        return task_t<bool> (result_t<bool>::success (true));
    return request_publication_task (intent);
}

bool client_server_location_runtime_t::request_publication (location_write_intent_t intent) noexcept
{
    try {
        const auto result = request_publication_task (intent).result ();
        return result && result.value ();
    }
    catch (...) {
        _channel_runtime.runtime_failures ()->report (std::current_exception ());
        return false;
    }
}

task_t<bool>
client_server_location_runtime_t::request_publication_task (location_write_intent_t intent)
{
    auto request = std::make_shared<worker_request_t> ();
    request->intent = intent;
    auto pending = request->completion.task ();
    std::stop_token stop;
    {
        std::lock_guard lock (_server_progress_mutex);
        if (_stopping.load (std::memory_order_acquire))
            co_return false;
        _worker_requests.push_back (request);
        stop = _stop.get_token ();
    }
    _wake_timer->signal ();
    const auto result =
      co_await observe_until (std::move (pending),
                              std::chrono::steady_clock::now ()
                                + location_options_of (_locations).owner_lease_renew_timeout,
                              stop);
    co_return result &&result.value ();
}

task_t<void> client_server_location_runtime_t::request_transport_turn (std::function<void ()> work)
{
    auto request = std::make_shared<worker_request_t> ();
    request->transport_turn = std::move (work);
    auto result = request->completion.task ();
    {
        std::lock_guard lock (_server_progress_mutex);
        _worker_requests.push_back (request);
    }
    _wake_timer->signal ();
    co_await result;
}

void client_server_location_runtime_t::run_transport_turns (offload_executor_t::role_t &role)
{
    for (;;) {
        std::shared_ptr<worker_request_t> request;
        {
            std::lock_guard lock (_server_progress_mutex);
            const auto found =
              std::find_if (_worker_requests.begin (), _worker_requests.end (),
                            [] (const auto &value) { return bool (value->transport_turn); });
            if (found == _worker_requests.end ())
                return;
            request = std::move (*found);
            _worker_requests.erase (found);
        }
        // The waiting reconcile may resume here and call the application's Store.
        const offload_executor_t::receive_pause_t pause (*_transport_workers, role);
        auto result = [&] {
            try {
                request->transport_turn ();
                return result_t<bool>::success (true);
            }
            catch (const framework_exception_t &error) {
                return result_t<bool>::failure (error.kind (), error.what ());
            }
            catch (const std::exception &error) {
                return result_t<bool>::failure (framework_error_kind_t::internal_failure,
                                                error.what ());
            }
        }();
        request->completion.complete (std::move (result));
    }
}

task_t<void>
client_server_location_runtime_t::send (client_channel_t &channel,
                                        std::string_view packet_name,
                                        std::string_view content_type,
                                        detail::wire_body_t message,
                                        const std::map<std::string, std::string> &metadata)
{
    try {
        if (const auto selected = try_select_ready (channel)) {
            return selected->owner->send_mapped (selected->route, packet_name, content_type,
                                                 std::move (message), metadata);
        }
    }
    catch (...) {
        return task_t<void> (detail::current_exception_result<void> ());
    }
    message.own ();
    return send_slow (channel, std::string (packet_name), std::string (content_type),
                      std::move (message), metadata);
}

task_t<void>
client_server_location_runtime_t::send_slow (client_channel_t &channel,
                                             std::string packet_name,
                                             std::string content_type,
                                             detail::wire_body_t message,
                                             std::map<std::string, std::string> metadata)
{
    const auto selected = co_await select_ready (channel);
    co_await selected->owner->send_mapped (selected->route, packet_name, content_type,
                                           std::move (message), metadata);
}

namespace
{
struct detached_client_server_request_t
{
    struct promise_type
    {
        detached_client_server_request_t get_return_object () noexcept { return {}; }
        std::suspend_never initial_suspend () noexcept { return {}; }
        std::suspend_never final_suspend () noexcept { return {}; }
        void return_void () noexcept {}
        void unhandled_exception () noexcept { std::terminate (); }
    };
};
} // namespace

void client_server_location_runtime_t::request (
  const std::shared_ptr<client_channel_t> &channel,
  std::string_view packet_name,
  std::string_view content_type,
  detail::wire_body_t message,
  std::chrono::steady_clock::time_point deadline,
  const std::map<std::string, std::string> &metadata,
  detail::request_receiver_t<encoded_payload_t> receiver)
{
    selected_target_t selected;
    try {
        selected = try_select_ready (*channel, deadline);
    }
    catch (...) {
        const auto failure = detail::current_exception_result<encoded_payload_t> ();
        receiver.admitted->complete (detail::result_access_t::failure<void> (failure.exception ()));
        receiver.complete (failure);
        return;
    }
    if (selected) {
        selected->owner->request_with_receiver (selected->route, packet_name, content_type,
                                                std::move (message), deadline, metadata,
                                                std::move (receiver));
        return;
    }
    message.own ();
    [] (client_server_location_runtime_t *self, std::shared_ptr<client_channel_t> owned_channel,
        std::string owned_packet, std::string owned_content_type, detail::wire_body_t owned_message,
        std::chrono::steady_clock::time_point req_deadline,
        std::map<std::string, std::string> owned_metadata,
        detail::request_receiver_t<encoded_payload_t> req_receiver)
      -> detached_client_server_request_t {
        try {
            const auto target = co_await self->select_ready (*owned_channel, req_deadline);
            target->owner->request_with_receiver (target->route, owned_packet, owned_content_type,
                                                  std::move (owned_message), req_deadline,
                                                  owned_metadata, std::move (req_receiver));
        }
        catch (...) {
            const auto failure = detail::current_exception_result<encoded_payload_t> ();
            req_receiver.admitted->complete (
              detail::result_access_t::failure<void> (failure.exception ()));
            req_receiver.complete (failure);
        }
    }(this, channel, std::string (packet_name), std::string (content_type), std::move (message),
      deadline, metadata, std::move (receiver));
}

client_server_location_runtime_t::selected_target_t
client_server_location_runtime_t::try_select_ready (
  client_channel_t &channel, std::optional<std::chrono::steady_clock::time_point> deadline)
{
    if (_stopping.load (std::memory_order_acquire))
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "ClientServer runtime is stopping");
    if (deadline && std::chrono::steady_clock::now () >= *deadline)
        throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                     "ClientServer admission deadline expired");
    if (const auto plan = channel.published.load (std::memory_order_acquire)) {
        if (const auto index = plan->selector.next_precomputed ())
            return selected_target_t (plan, &plan->targets[*index]);
    }
    return {};
}

void client_server_location_runtime_t::client_channel_t::publish_selection ()
{
    const auto previous = published.load (std::memory_order_relaxed);
    smooth_weighted_selector_t initial;
    auto next = std::make_shared<selection_t> (previous ? previous->selector : initial);
    std::vector<weighted_candidate_t> candidates;
    // connections and the selector both order candidates by connection key.
    for (const auto &[key, connection] : connections) {
        if (!connection.route.port
            || connection.descriptor.state != framework_runtime_state_t::serving
            || connection.descriptor.weight == 0)
            continue;
        candidates.push_back ({key, static_cast<std::uint32_t> (connection.descriptor.weight),
                               stable_key (connection.descriptor)});
        next->targets.push_back ({connection.owner, connection.route});
    }
    next->selector.set_candidates (candidates);
    published.store (std::move (next), std::memory_order_release);
}

task_t<client_server_location_runtime_t::selected_target_t>
client_server_location_runtime_t::select_ready (
  client_channel_t &channel, std::optional<std::chrono::steady_clock::time_point> deadline)
{
    if (_stopping.load (std::memory_order_acquire))
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "ClientServer runtime is stopping");
    if (deadline && std::chrono::steady_clock::now () >= *deadline)
        throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                     "ClientServer admission deadline expired");
    if (const auto plan = channel.published.load (std::memory_order_acquire)) {
        if (const auto index = plan->selector.next_precomputed ())
            co_return selected_target_t (plan, &plan->targets[*index]);
    }

    // Readiness waits and schedules beyond the precomputation budget still
    // require the owner's turn. Recheck under that turn before parking.
    using client_t = selected_target_t;
    using completion_t = task_completion_source_t<client_t>;
    using selection_t = std::variant<result_t<client_t>, std::shared_ptr<completion_t>>;
    auto selected = co_await _lane.run_task (
      [this, channel_name = channel.snapshot.name, deadline] () mutable -> selection_t {
          const auto channel = select_channel_locked (channel_name);
          if (!channel)
              return selection_t (
                std::in_place_index<0>,
                result_t<client_t>::failure (channel.error_kind (), channel.error ()->what ()));
          auto result = select_ready_locked (channel_name, deadline);
          if (result || result.error_kind () != framework_error_kind_t::not_found)
              return selection_t (std::in_place_index<0>, std::move (result));
          auto completion = std::make_shared<completion_t> ();
          auto waiter = std::make_unique<ready_waiter_t> ();
          waiter->channel_name = std::move (channel_name);
          waiter->deadline = deadline;
          waiter->completion = completion;
          _ready_waiters.push_back (std::move (waiter));
          return selection_t (std::in_place_index<1>, std::move (completion));
      });
    if (std::holds_alternative<result_t<client_t>> (selected)) {
        auto result = std::get<result_t<client_t>> (std::move (selected));
        if (!result)
            throw framework_exception_t (result.error_kind (), result.error ()->what ());
        co_return std::move (result.value ());
    }
    _wake_timer->signal ();
    co_return co_await std::get<std::shared_ptr<completion_t>> (selected)->task ();
}

result_t<client_server_location_runtime_t::client_channel_t *>
client_server_location_runtime_t::select_channel_locked (const std::string &channel_name)
{
    if (_stopping.load (std::memory_order_acquire)) {
        return result_t<client_channel_t *>::failure (framework_error_kind_t::shutting_down,
                                                      "ClientServer runtime is stopping");
    }
    const auto channel_it = _clients.find (channel_name);
    if (channel_it == _clients.end ()) {
        return result_t<client_channel_t *>::failure (
          framework_error_kind_t::not_configured,
          "ClientServer Client role is not registered for this channel");
    }
    return result_t<client_channel_t *>::success (channel_it->second.get ());
}

result_t<client_server_location_runtime_t::selected_target_t>
client_server_location_runtime_t::select_ready_locked (
  const std::string &channel_name, std::optional<std::chrono::steady_clock::time_point> deadline)
{
    const auto found = select_channel_locked (channel_name);
    if (!found)
        return result_t<selected_target_t>::failure (found.error_kind (), found.error ()->what ());
    if (deadline && std::chrono::steady_clock::now () >= *deadline)
        return result_t<selected_target_t>::failure (framework_error_kind_t::deadline_exceeded,
                                                     "ClientServer admission deadline expired");
    auto &channel = *found.value ();
    if (const auto plan = channel.published.load (std::memory_order_relaxed)) {
        if (const auto index = plan->selector.select_owned ())
            return result_t<selected_target_t>::success (
              selected_target_t (plan, &plan->targets[*index]));
    }
    const bool has_admitted_target = std::any_of (
      channel.connections.begin (), channel.connections.end (),
      [] (const auto &entry) { return entry.second.route.admitted_state.has_value (); });
    const auto kind =
      has_admitted_target ? framework_error_kind_t::unavailable : framework_error_kind_t::not_found;
    return result_t<selected_target_t>::failure (kind,
                                                 "ClientServer has no selectable target snapshot");
}

task_t<void> client_server_location_runtime_t::complete_ready_waiters ()
{
    using client_t = selected_target_t;
    using completion_t = task_completion_source_t<client_t>;
    std::vector<std::pair<std::shared_ptr<completion_t>, result_t<client_t>>> completed;
    completed = co_await _lane.run_task ([this] {
        std::vector<std::pair<std::shared_ptr<completion_t>, result_t<client_t>>> result;
        auto write = _ready_waiters.begin ();
        for (auto read = _ready_waiters.begin (); read != _ready_waiters.end (); ++read) {
            auto selected = select_ready_locked ((*read)->channel_name, (*read)->deadline);
            const bool terminal =
              selected || selected.error_kind () != framework_error_kind_t::not_found;
            if (!terminal) {
                if (write != read)
                    *write = std::move (*read);
                ++write;
                continue;
            }
            result.emplace_back ((*read)->completion, std::move (selected));
        }
        _ready_waiters.erase (write, _ready_waiters.end ());
        return result;
    });
    for (auto &entry : completed)
        entry.first->complete (std::move (entry.second));
}

void client_server_location_runtime_t::seal_application_dispatch () noexcept
{
    try {
        std::vector<std::shared_ptr<raw_client_server_server_t>> servers;
        _lane
          .run_checked ([this, &servers] {
              servers.reserve (_servers.size ());
              for (const auto &[_, server] : _servers)
                  if (auto owner = server->owner.lock ())
                      servers.push_back (std::move (owner));
          })
          .get ();
        std::lock_guard dispatch_lock (_server_progress_mutex);
        for (auto &server : servers)
            server->mailbox ().close ();
    }
    catch (const std::exception &) {
        _channel_runtime.runtime_failures ()->report (std::current_exception ());
    }
}

bool client_server_location_runtime_t::wait_for_accepted_callbacks_until (
  std::chrono::steady_clock::time_point deadline) noexcept
{
    struct server_wait_t
    {
        std::shared_ptr<raw_client_server_server_t> owner;
        server_entry_t *entry;
        std::shared_ptr<pump_task_state_t> pump;
    };
    std::vector<server_wait_t> servers;
    try {
        _lane
          .run_checked ([this, &servers] {
              servers.reserve (_servers.size ());
              for (const auto &[_, server] : _servers)
                  if (auto owner = server->owner.lock ())
                      servers.push_back ({std::move (owner), server.get (), {}});
          })
          .get ();
        {
            std::lock_guard dispatch_lock (_server_progress_mutex);
            for (auto &server : servers)
                server.pump = server.entry->pump_task;
        }
        for (const auto &server : servers) {
            if (!server.pump)
                continue;
            std::shared_ptr<task_t<bool>> task;
            {
                std::unique_lock lock (_server_progress_mutex);
                if (!_server_progress_changed.wait_until (
                      lock, deadline, [&] { return static_cast<bool> (server.pump->task); }))
                    return false;
                task = server.pump->task;
            }
            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
              std::max (std::chrono::steady_clock::duration::zero (),
                        deadline - std::chrono::steady_clock::now ()));
            if (!task->result_for (remaining))
                return false;
        }
        std::unique_lock lock (_server_progress_mutex);
        const auto settled = [&] {
            if (_active_application_drains != 0)
                return false;
            for (const auto &server : servers) {
                if (server.owner->mailbox ().pending_messages (
                      mesh::service_mailbox_domain_t::application)
                    != 0)
                    return false;
            }
            return true;
        };
        while (!settled () && std::chrono::steady_clock::now () < deadline) {
            _server_progress_changed.wait_until (lock, deadline);
        }
        return settled ();
    }
    catch (const std::exception &) {
        _channel_runtime.runtime_failures ()->report (std::current_exception ());
        return false;
    }
}

std::stop_token client_server_location_runtime_t::stop_token ()
{
    std::lock_guard lock (_server_progress_mutex);
    return _stop.get_token ();
}

void client_server_location_runtime_t::request_stop () noexcept
{
    seal_application_dispatch ();
    std::stop_source stop (std::nostopstate);
    {
        std::lock_guard lock (_server_progress_mutex);
        _stopping.store (true, std::memory_order_release);
        stop = _stop;
    }
    stop.request_stop ();
    _wake_timer->signal ();
}

void client_server_location_runtime_t::stop (
  std::optional<std::chrono::steady_clock::time_point> requested_deadline)
{
    const auto deadline =
      requested_deadline.value_or (std::chrono::steady_clock::now ()
                                   + location_options_of (_locations).owner_lease_renew_timeout);
    runtime_failure_collector_t failures;
    request_stop ();
    {
        std::lock_guard lock (_server_progress_mutex);
        std::erase_if (_worker_requests, [] (const auto &request) {
            if (request->transport_turn)
                return false;
            request->completion.complete (result_t<bool>::success (false));
            return true;
        });
    }
    _server_progress_changed.notify_all ();
    failures.capture ([&] { complete_ready_waiters ().result ().value (); });
    if (_transport_stopped.valid ())
        failures.capture ([&] { _transport_stopped.get (); });
    _transport_workers.reset ();
    failures.capture ([&] { runtime_failure_collector_t::close_resources (_application_supply); });
    failures.capture ([&] { _wake_timer->detach (); });
    std::vector<std::string> client_channels;
    bool has_servers = false;
    bool has_clients = false;
    _lane
      .run_checked ([this, &client_channels, &has_servers, &has_clients] {
          client_channels.reserve (_clients.size ());
          for (const auto &[channel_name, _] : _clients)
              client_channels.push_back (channel_name);
          has_servers = !_servers.empty ();
          has_clients = !_clients.empty ();
      })
      .get ();
    if (has_servers || has_clients) {
        has_clients = !failures.capture ([&] { stop_clients (); });
        has_servers = !failures.capture ([&] { stop_servers (deadline); });
    }
    for (const auto &channel_name : client_channels)
        failures.capture ([&] { _channel_runtime.unbind_client_server_transport (channel_name); });
    if (!has_clients && !has_servers && failures.capture ([&] {
            if (_transport_poller)
                _transport_poller->close ();
        }))
        _lane.run_checked ([this] { _transport_poller.reset (); }).get ();
    failures.capture ([&] { publish_snapshot_changes ().result ().value (); });
    failures.rethrow_if_failed ();
}

void client_server_location_runtime_t::stop_clients ()
{
    runtime_failure_collector_t failures;
    std::vector<std::shared_ptr<raw_client_server_client_t>> clients;
    _lane
      .run_checked ([this, &clients] {
          for (auto &[_, channel] : _clients) {
              for (auto &[__, connection] : channel->connections)
                  clients.push_back (connection.owner);
          }
      })
      .get ();
    for (auto &client : clients)
        failures.capture ([&] { client->close (); });
    failures.rethrow_if_failed ();
    _lane
      .run_checked ([this] {
          _clients.clear ();
          _client_pump_snapshot.clear ();
      })
      .get ();
}

void client_server_location_runtime_t::stop_servers (std::chrono::steady_clock::time_point deadline)
{
    runtime_failure_collector_t failures;
    std::map<std::string, server_entry_t *> servers;
    _lane
      .run_checked ([this, &servers] {
          for (auto &[name, server] : _servers)
              servers.emplace (name, server.get ());
      })
      .get ();
    for (auto &[channel_name, server] : servers) {
        if (const auto raw = server->owner.lock ())
            raw->mailbox ().bind_application_dispatch ({}, {});
        if (server->published_descriptor) {
            failures.capture ([&] {
                (void) infrastructure_result ([this, descriptor = *server->published_descriptor,
                                               deadline] {
                    return _locations->descriptor_write_confirmed (
                      [store = _store, descriptor] {
                          return store->remove_client_server (
                            {descriptor.channel_name, descriptor.server_rid},
                            {descriptor.owner_id, descriptor.lease_generation});
                      },
                      std::chrono::steady_clock::now, std::stop_token{}, deadline);
                }).value ();
            });
        }
        failures.capture ([&] { _server_owners->finish_stop (channel_name); });
    }
    failures.rethrow_if_failed ();
    _lane
      .run_checked ([this] {
          _servers.clear ();
          _server_pump_snapshot.clear ();
      })
      .get ();
}

std::uint32_t client_server_location_runtime_t::effective_max_message_bytes (
  const channel_capability_snapshot_t &capability)
{
    if (!capability.max_message_size || capability.max_message_size->bytes () <= 0)
        return default_effective_max_message_bytes;
    return static_cast<std::uint32_t> (std::min<std::int64_t> (
      capability.max_message_size->bytes (), std::numeric_limits<std::uint32_t>::max ()));
}

std::vector<std::uint8_t>
client_server_location_runtime_t::client_routing_id (const channel_snapshot_t &channel)
{
    if (channel.client.routing_id)
        return channel.client.routing_id->to_bytes ();
    return zlink::routing_id_t::from (channel.name
                                      + ":client:" + std::to_string (make_lifecycle_generation ()))
      .to_bytes ();
}

protocol::client_server_server_admission_t
client_server_location_runtime_t::to_admission (const client_server_server_descriptor_t &descriptor,
                                                std::uint32_t effective_max_message_bytes)
{
    protocol::client_server_server_admission_t admission;
    admission.channel_name = descriptor.channel_name;
    admission.server_routing_id = descriptor.server_rid.to_bytes ();
    admission.lifecycle_generation = descriptor.lifecycle_generation;
    admission.descriptor_revision = descriptor.descriptor_revision;
    admission.weight = static_cast<std::uint32_t> (descriptor.weight);
    admission.state = client_server_service_state (descriptor.state);
    admission.security_identity = descriptor.security_identity;
    admission.effective_max_message_bytes = effective_max_message_bytes;
    admission.advertised_endpoint = descriptor.endpoint;
    return admission;
}

client_server_server_descriptor_t client_server_location_runtime_t::to_descriptor (
  const protocol::client_server_server_admission_t &admission, const location_owner_token_t &owner)
{
    return client_server_server_descriptor_t{
      .channel_name = admission.channel_name,
      .server_rid = zlink::routing_id_t::from (admission.server_routing_id),
      .lifecycle_generation = admission.lifecycle_generation,
      .descriptor_revision = admission.descriptor_revision,
      .endpoint = admission.advertised_endpoint,
      .weight = static_cast<int> (admission.weight),
      .state = client_server_framework_state (admission.state),
      .security_identity = admission.security_identity,
      .owner_id = owner.owner_id,
      .lease_generation = owner.lease_generation};
}

task_t<bool> client_server_location_runtime_t::owner_is_live_task (
  client_server_server_descriptor_t descriptor) const
{
    const auto lease = co_await _leases->read_owner_lease (descriptor.owner_id);
    const auto *found = std::get_if<owner_lease_found_t> (&lease);
    co_return found != nullptr && found->token.owner_id == descriptor.owner_id
      && found->token.lease_generation == descriptor.lease_generation
      && found->lease_expires_at > found->store_now;
}

} // namespace zlink::framework::runtime::client_server
