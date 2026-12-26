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
#include "runtime/configuration/service_scope.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/transport/endpoint_notation.hpp"
#include "runtime/transport/listener_identity.hpp"

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/monitoring/framework_runtime.hpp>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdlib>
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
                                                                   std::move (listener_statuses))),
    _manual_updates (std::make_shared<manual_endpoint_queue_t> ())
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
                if (channel->client)
                    failures.capture ([&] { channel->client->close (); });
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
           && (channel.client.discovery || !channel.client.connect_endpoints.empty ()
               || (channel.server.enabled && !channel.server.bind_endpoints.empty ()));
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
        source.client = client->second->client;
        source.descriptors_by_endpoint = client->second->descriptors_by_endpoint;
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
    if (source.client)
        source.transport_targets = co_await source.client->snapshot_targets_task ();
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
    result.targets.reserve (source.transport_targets.size ()
                            + static_cast<bool> (source.local_admission));
    for (const auto &target : source.transport_targets) {
        const client_server_server_descriptor_t *descriptor = nullptr;
        if (const auto by_ep = source.descriptors_by_endpoint.find (target.endpoint);
            by_ep != source.descriptors_by_endpoint.end ()) {
            descriptor = &by_ep->second;
        } else if (target.ready && target.server_rid) {
            for (const auto &[_, candidate] : source.descriptors_by_endpoint) {
                if (candidate.server_rid == *target.server_rid) {
                    descriptor = &candidate;
                    break;
                }
            }
        }
        // Spec 06-observability/01-runtime-monitoring.ko.md:278-279 & 03-client-server-channel.ko.md §7:
        // - Omit manual targets that have never connected (RID unknown).
        // - Never pair a stale pre-restart RID with a restarted Server's new descriptor/generation:
        //   when not ready, a live Store descriptor's server_rid supersedes a stale cached RID;
        //   when ready, only attach descriptor state when its server_rid matches the connected RID.
        std::optional<zlink::routing_id_t> node_rid;
        if (target.ready) {
            node_rid = target.server_rid
                         ? target.server_rid
                         : (descriptor ? std::optional{descriptor->server_rid} : std::nullopt);
            if (descriptor && node_rid && descriptor->server_rid != *node_rid)
                descriptor = nullptr;
        } else {
            node_rid = descriptor ? std::optional{descriptor->server_rid} : target.server_rid;
        }
        if (!node_rid)
            continue;
        const auto state = descriptor ? descriptor->state : framework_runtime_state_t::serving;
        // Spec 06-observability/01-runtime-monitoring.ko.md:255-256:
        // Target weight defaults to 100 until Core notifies ZLINK_EVENT_PEER_WEIGHT_CHANGED.
        const int weight = target.weight.value_or (100);
        const auto peer = detail::project_topology_peer (
          *node_rid, state, target.ready, target.connecting, topology_reason_t::no_ready_target);
        result.targets.push_back ({peer.node_rid, weight, peer.state, peer.unavailable_reason});
    }
    const auto host_state = source.host_state;
    // Spec 05-transport-liveness.ko.md:277 & 01-runtime-monitoring.ko.md:253-256, 275-280 (S7):
    // When the channel has a Client role, targets come exclusively from DEALER observations.
    // Only Server-only channels project their own local_admission as the target.
    if (source.role == client_server_role_t::server && source.local_admission) {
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
        result.targets.push_back ({peer.node_rid, static_cast<int> (admission.weight), peer.state,
                                   peer.unavailable_reason});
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
            return channel.client.enabled && channel.client.discovery
                   && !(channel.server.enabled && !channel.server.bind_endpoints.empty ());
        }))
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "ClientServer automatic discovery requires a Location Store");
    const auto owner = _locations ? _locations->descriptor_publication_owner () : std::nullopt;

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
          _application_jobs, [wake = _wake_timer] { wake->signal (); },
          application_job_queue_t::source_kind_t::pausable);
        for (const auto &channel : _channels) {
            if (_server_owners->path_for (channel) == server_owner_registry_t::path_t::store)
                start_server (channel, owner);
            if (connects (channel))
                start_client (channel);
        }
        _manual_updates->reset_for_start ();
        _channel_runtime.bind_store_server_options_changed (
          [wake = _wake_timer] { wake->signal (); });
        _channel_runtime.bind_client_server_manual_connection_hooks (
          [queue = _manual_updates, wake = _wake_timer] (const std::string &channel_name,
                                                         const std::string &endpoint) {
              if (queue->enqueue (true, channel_name, endpoint))
                  wake->signal ();
          },
          [queue = _manual_updates, wake = _wake_timer] (const std::string &channel_name,
                                                         const std::string &endpoint) {
              if (queue->enqueue (false, channel_name, endpoint))
                  wake->signal ();
          });
        _server_owners->bind_started_listener (
          [queue = _manual_updates, wake = _wake_timer] (const std::string &) {
              if (queue->request_reconcile ())
                  wake->signal ();
          });
        if (_locations && !_servers.empty ()) {
            (void) _locations
              ->on_execution_discard ([wake = _wake_timer] (auto) { wake->signal (); }, {},
                                      [wake = _wake_timer] { wake->signal (); })
              .result ();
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
    // This runtime polls with its own timer; the transport role does not read the port's.
    transport.wake_receiver = [wake = _wake_timer] { wake->signal (); };
    // Start fenced until startup publication opens execution right (01-location-runtime §5.1).
    transport.initial_fenced = _locations != nullptr && !_locations->owner_lease_usable ();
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
    for (const auto &endpoint : channel.client.connect_endpoints) {
        const auto normalized = transport::normalize_endpoint (endpoint);
        if (!normalized.empty ()
            && std::find (entry->manual_endpoints.begin (), entry->manual_endpoints.end (),
                          normalized)
                 == entry->manual_endpoints.end ()) {
            entry->manual_endpoints.push_back (normalized);
        }
    }
    raw_client_server_client_options_t options;
    options.channel_name = channel.name;
    if (channel.client.routing_id)
        options.client_routing_id = channel.client.routing_id->to_bytes ();
    if (channel.client.max_message_size && channel.client.max_message_size->bytes () > 0)
        options.max_message_bytes =
          static_cast<std::uint64_t> (channel.client.max_message_size->bytes ());
    options.transport_poller = _transport_poller.get ();
    options.transport_poller_slot = next_transport_poller_slot ();
    options.transport_monitor_slot = next_transport_poller_slot ();
    options.runtime_failures = _channel_runtime.runtime_failures ();
    options.outbound_pending = _channel_runtime.outbound_pending_counter ();
    entry->client = std::make_shared<raw_client_server_client_t> (std::move (options),
                                                                  _channel_runtime.core_context ());
    entry->client->start ();
    // Connect configured manual endpoints at startup so malformed manual endpoint syntax
    // fails host startup immediately, while deduplicating multiple loopback addresses that
    // already point to the same-process local Server (keeping the first-registered address).
    std::optional<std::string> known_local_bound = _server_owners->bound_endpoint (channel.name);
    if (!known_local_bound && channel.server.enabled && !channel.server.bind_endpoints.empty ()) {
        const auto configured =
          transport::normalize_endpoint (channel.server.bind_endpoints.front ());
        if (!configured.empty () && !configured.ends_with (":*") && !configured.ends_with (":0"))
            known_local_bound = configured;
    }
    bool local_manual_selected = false;
    for (const auto &ep : entry->manual_endpoints) {
        if (known_local_bound && transport::manual_matches_local_server (ep, *known_local_bound)) {
            if (local_manual_selected)
                continue;
            local_manual_selected = true;
        }
        (void) entry->client->connect_endpoint (ep);
    }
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
    if (state != framework_runtime_state_t::draining)
        return true;
    // Spec 03-client-server-channel.ko.md §6 step 1:
    // Set ZLINK_ROUTER_OPT_WEIGHT = 0 immediately when drain begins so both manual
    // and automatic clients stop selecting this server before Store write completes.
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
        for (auto &server : servers)
            server->publish_draining ();
    }
    catch (...) {
        _channel_runtime.runtime_failures ()->report (std::current_exception ());
    }
    return request_publication ();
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
    if (_stopping.load (std::memory_order_acquire))
        return task_t<void> (result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                      "ClientServer runtime is stopping"));
    return channel.client->send_mapped (packet_name, content_type, std::move (message), metadata);
}

void client_server_location_runtime_t::request (
  const std::shared_ptr<client_channel_t> &channel,
  std::string_view packet_name,
  std::string_view content_type,
  detail::wire_body_t message,
  std::chrono::steady_clock::time_point deadline,
  const std::map<std::string, std::string> &metadata,
  detail::request_receiver_t<encoded_payload_t> receiver)
{
    if (_stopping.load (std::memory_order_acquire)) {
        const auto failure = result_t<encoded_payload_t>::failure (
          framework_error_kind_t::shutting_down, "ClientServer runtime is stopping");
        receiver.admitted->complete (detail::result_access_t::failure<void> (failure.exception ()));
        receiver.complete (failure);
        return;
    }
    channel->client->request_with_receiver (packet_name, content_type, std::move (message),
                                            deadline, metadata, std::move (receiver));
}

std::vector<std::shared_ptr<raw_client_server_server_t>>
client_server_location_runtime_t::live_servers ()
{
    std::vector<std::shared_ptr<raw_client_server_server_t>> servers;
    _lane
      .run_checked ([this, &servers] {
          servers.reserve (_servers.size ());
          for (const auto &[_, server] : _servers)
              if (auto owner = server->owner.lock ())
                  servers.push_back (std::move (owner));
      })
      .get ();
    return servers;
}

void client_server_location_runtime_t::seal_application_dispatch () noexcept
{
    try {
        const auto servers = live_servers ();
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
    try {
        const bool handlers_ended = wait_for_handlers_until (deadline);
        bool replies_sent = true;
        for (const auto &server : live_servers ()) {
            if (handlers_ended)
                replies_sent = server->wait_for_replies_until (deadline) && replies_sent;
            else
                server->finish_replies ();
        }
        return handlers_ended && replies_sent;
    }
    catch (const std::exception &) {
        _channel_runtime.runtime_failures ()->report (std::current_exception ());
        return false;
    }
}

bool client_server_location_runtime_t::wait_for_handlers_until (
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
            const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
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
        for (;;) {
            if (settled ())
                return true;
            if (std::chrono::steady_clock::now () >= deadline)
                return false;
            _server_progress_changed.wait_until (lock, deadline);
        }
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
    _manual_updates->stop ();
    seal_application_dispatch ();
    try {
        // A graceful stop has no waiting reply here; wait_for_accepted_callbacks_until() ends it.
        for (const auto &server : live_servers ())
            server->finish_replies ();
    }
    catch (const std::exception &) {
        _channel_runtime.runtime_failures ()->report (std::current_exception ());
    }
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
    failures.capture ([&] { _channel_runtime.bind_store_server_options_changed ({}); });
    failures.capture (
      [&] { _channel_runtime.bind_client_server_manual_connection_hooks ({}, {}); });
    failures.capture ([&] { _server_owners->bind_started_listener ({}); });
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
          clients.reserve (_clients.size ());
          for (auto &[_, channel] : _clients) {
              if (channel->client)
                  clients.push_back (channel->client);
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
        failures.capture ([&] { _server_owners->finish_stop (channel_name, deadline); });
    }
    failures.rethrow_if_failed ();
    _lane
      .run_checked ([this] {
          _servers.clear ();
          _server_pump_snapshot.clear ();
      })
      .get ();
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

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
std::shared_ptr<raw_client_server_server_t>
client_server_location_runtime_t::server_owner_for_tests (const std::string &channel_name) const
{
    return _lane
      .run_checked ([this, &channel_name] () -> std::shared_ptr<raw_client_server_server_t> {
          const auto found = _servers.find (channel_name);
          return found == _servers.end () ? nullptr : found->second->owner.lock ();
      })
      .get ();
}

std::shared_ptr<raw_client_server_client_t>
client_server_location_runtime_t::client_owner_for_tests (const std::string &channel_name) const
{
    return _lane
      .run_checked ([this, &channel_name] () -> std::shared_ptr<raw_client_server_client_t> {
          const auto found = _clients.find (channel_name);
          return found == _clients.end () ? nullptr : found->second->client;
      })
      .get ();
}
#endif

} // namespace zlink::framework::runtime::client_server
