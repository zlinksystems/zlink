/* SPDX-License-Identifier: Elastic-2.0 */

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

namespace
{

constexpr std::string_view default_security_identity = "default";
constexpr std::uint32_t default_effective_max_message_bytes =
  static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ());

std::atomic<std::uintptr_t> next_client_server_poller_slot{1};

std::uintptr_t next_transport_poller_slot () noexcept
{
    auto slot = next_client_server_poller_slot.fetch_add (1, std::memory_order_relaxed);
    if (slot == 0) {
        slot = next_client_server_poller_slot.fetch_add (1, std::memory_order_relaxed);
    }
    return slot;
}

std::string connection_key (const client_server_server_descriptor_t &descriptor)
{
    return descriptor.server_rid.to_hex () + "|" + std::to_string (descriptor.lifecycle_generation);
}

std::string stable_key (const client_server_server_descriptor_t &descriptor)
{
    return descriptor.server_rid.to_hex ();
}

void report_client_server_dispatch_error (const dispatch_options_t &options,
                                          const mesh::service_mailbox_record_t &record,
                                          std::string_view packet_name,
                                          dispatch_message_kind_t message_kind,
                                          dispatch_error_action_t action,
                                          const framework_exception_t &error) noexcept
{
    zlink::framework::detail::dispatch_error_reporter_t (options).report_lazy ([&] {
        std::optional<std::string> correlation;
        if (record.correlation)
            correlation = std::to_string (*record.correlation);
        return message_dispatch_error_event_t{
          dispatch_error_surface_t::channel,
          message_kind,
          zlink::framework::detail::dispatch_reason_from_error (&error),
          action,
          std::string (packet_name),
          record.owner,
          std::nullopt,
          std::nullopt,
          std::nullopt,
          std::nullopt,
          std::move (correlation),
          std::make_exception_ptr (error)};
    });
}

std::string manual_connection_key (std::string_view endpoint)
{
    return "manual|" + std::string (endpoint);
}

void trace_client_server_runtime_failure (std::string_view stage, std::string_view error) noexcept
{
    try {
        const auto *trace = std::getenv ("ZLINK_CPP_CLIENT_SERVER_TRACE");
        if (trace == nullptr || std::string_view (trace) == "0"
            || std::string_view (trace).empty ())
            return;
        std::cerr << "zlink-cpp-client-server-trace stage=" << stage << " error=" << error
                  << std::endl;
    }
    catch (...) {
    }
}

client_server_server_descriptor_t manual_descriptor (std::string_view channel_name,
                                                     std::string_view endpoint)
{
    return client_server_server_descriptor_t{.channel_name = std::string (channel_name),
                                             .endpoint = std::string (endpoint),
                                             .weight = 100,
                                             .state = framework_runtime_state_t::serving,
                                             .security_identity =
                                               std::string (default_security_identity)};
}

// A runtime without a Location Store has no lease or polling options; the
// defaults pace manual-endpoint reconciliation and bound the stop wait.
const location_options_t &location_options_of (const location_runtime_t *locations)
{
    static const location_options_t defaults;
    return locations ? locations->options () : defaults;
}

framework_runtime_state_t current_state (const location_runtime_t &locations)
{
    return locations.draining () ? framework_runtime_state_t::draining
                                 : framework_runtime_state_t::serving;
}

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

struct client_server_location_runtime_t::server_entry_t
{
    channel_capability_snapshot_t capability;
    std::shared_ptr<raw_client_server_server_t> owner;
    std::optional<client_server_server_descriptor_t> published_descriptor;
    std::shared_ptr<pump_task_state_t> pump_task;
};

struct client_server_location_runtime_t::client_connection_t
{
    client_server_server_descriptor_t descriptor;
    std::shared_ptr<raw_client_server_client_t> owner;
    bool selector_ready = false;
    std::shared_ptr<pump_task_state_t> pump_task;
};

struct client_server_location_runtime_t::snapshot_connection_t
{
    client_server_server_descriptor_t descriptor;
    std::shared_ptr<raw_client_server_client_t> owner;
    raw_client_server_client_t::snapshot_status_t transport{};
};

struct client_server_location_runtime_t::snapshot_source_t
{
    std::string channel_name;
    client_server_role_t role = client_server_role_t::client;
    framework_runtime_state_t host_state = framework_runtime_state_t::preparing;
    std::vector<snapshot_connection_t> connections;
    std::shared_ptr<raw_client_server_server_t> local_server;
    std::optional<protocol::client_server_server_admission_t> local_admission;
    std::uint64_t sequence = 0;
};

struct client_server_location_runtime_t::worker_lane_snapshot_t
{
    std::vector<client_connection_t *> connections;
    std::vector<std::shared_ptr<raw_client_server_client_t>> owners;
    std::vector<std::shared_ptr<raw_client_server_server_t>> servers;
    std::optional<std::chrono::steady_clock::time_point> ready_deadline;
    std::optional<mesh::service_liveness_registry_t::clock_t::time_point> next_activity;

    std::optional<std::chrono::steady_clock::time_point> next_deadline () const
    {
        if (!ready_deadline)
            return next_activity;
        if (!next_activity)
            return ready_deadline;
        return std::min (*ready_deadline, *next_activity);
    }
};

struct client_server_location_runtime_t::pump_task_state_t
{
    std::shared_ptr<task_t<bool>> task;

    bool needs_publication ()
    {
        if (!task || !task->await_ready ())
            return false;
        const auto &result = detail::task_result_access_t::read (*task);
        return !result || result.value ();
    }
};

struct client_server_location_runtime_t::worker_request_t
{
    std::function<void ()> transport_turn;
    location_write_intent_t intent = location_write_intent_t::renew;
    task_completion_source_t<bool> completion;
};

struct client_server_location_runtime_t::ready_waiter_t
{
    std::string channel_name;
    std::optional<std::chrono::steady_clock::time_point> deadline;
    std::shared_ptr<task_completion_source_t<std::shared_ptr<raw_client_server_client_t>>>
      completion;
};

struct client_server_location_runtime_t::client_channel_t
{
    channel_snapshot_t snapshot;
    std::vector<std::uint8_t> routing_id;
    std::map<std::string, client_connection_t> connections;
    smooth_weighted_selector_t selector;
    std::vector<weighted_candidate_t> selector_candidates;
    bool selector_dirty = true;
};

task_t<bool>
pump_server_transport (std::shared_ptr<raw_client_server_server_t> server,
                       mesh::service_liveness_registry_t::clock_t::time_point now,
                       std::shared_ptr<application_job_queue_t> application_jobs,
                       std::shared_ptr<application_job_queue_t::permit_t> application_permit,
                       receive_batch_budget_t budget,
                       const dispatch_options_t *dispatch_options)
{
    bool progressed = (co_await server->drain_monitor_events_task (now)) != 0;
    std::vector<received_application_record_t> application_records;
    while (application_permit && budget.can_receive ()) {
        const auto result = co_await server->pump_one (now, std::move (application_permit), &budget,
                                                       &application_records, dispatch_options);
        if (result == client_server_pump_result_t::no_data
            || result == client_server_pump_result_t::backpressured)
            break;
        progressed = true;
        if (budget.exhausted ())
            break;
        if (auto next = application_jobs->try_reserve_supply ())
            application_permit =
              std::make_shared<application_job_queue_t::permit_t> (std::move (*next));
    }
    (void) co_await server->enqueue_application_records (application_records, dispatch_options);
    const auto tick = co_await server->tick_liveness (now);
    co_return progressed || !tick.probes.empty () || !tick.timed_out_nodes.empty ();
}

namespace
{

task_t<bool> pump_client_transport (std::shared_ptr<raw_client_server_client_t> client,
                                    mesh::service_liveness_registry_t::clock_t::time_point now)
{
    bool progressed = (co_await client->drain_monitor_events (now)) != 0;
    receive_batch_budget_t budget;
    while (budget.can_receive ()) {
        const auto result = co_await client->pump_one (now);
        if (result == client_server_pump_result_t::no_data
            || result == client_server_pump_result_t::backpressured)
            break;
        progressed = true;
        budget.account (co_await client->last_pump_bytes_task ());
        if (budget.exhausted ())
            break;
    }
    const auto tick = co_await client->tick_liveness (now);
    co_return progressed || !tick.probes.empty () || !tick.timed_out_nodes.empty ();
}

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
  std::shared_ptr<application_job_queue_t> application_jobs) :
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
    _advertise_hosts (std::move (advertise_hosts)),
    _listener_statuses (std::move (listener_statuses))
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
                           clients = std::move (_clients),
                           supply = std::move (_application_supply)] () mutable {
            runtime_failure_collector_t failures;
            failures.capture ([&] { runtime_failure_collector_t::close_resources (supply); });
            for (auto &[_, channel] : clients)
                for (auto &[__, connection] : channel->connections)
                    failures.capture ([&] { connection.owner->close (); });
            for (auto &[_, server] : servers)
                failures.capture ([&] { server->owner->close (); });
            failures.rethrow_if_failed ();
            runtime_failure_collector_t::close_resources (poller);
        });
    }
}

bool client_server_location_runtime_t::serves (const channel_snapshot_t &channel) const noexcept
{
    // Server listeners publish descriptors, so they need the Store; without one
    // the manual server listener belongs to channel_host_service_t.
    return _locations && channel.server.enabled && !channel.server.bind_endpoints.empty ();
}

bool client_server_location_runtime_t::connects (const channel_snapshot_t &channel) noexcept
{
    return channel.client.enabled
           && (channel.client.discovery || !channel.client.connect_endpoints.empty ());
}

bool client_server_location_runtime_t::empty () const noexcept
{
    return std::none_of (_channels.begin (), _channels.end (), [this] (const auto &channel) {
        return serves (channel) || connects (channel);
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
    source.host_state = _stop->stop_requested ()
                          ? (_transport_poller ? framework_runtime_state_t::draining
                                               : framework_runtime_state_t::stopped)
                          : _framework_state ();
    const auto client = _clients.find (channel_name);
    if (client != _clients.end ()) {
        source.connections.reserve (client->second->connections.size ());
        for (const auto &[key, connection] : client->second->connections)
            source.connections.push_back ({connection.descriptor, connection.owner});
    }
    const auto local_server = _servers.find (channel_name);
    if (local_server != _servers.end ())
        source.local_server = local_server->second->owner;
    else if (_listener_statuses) {
        if (const auto published = _listener_statuses->client_server_descriptor (channel_name))
            source.local_admission = *published;
    }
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
    if (source.local_server)
        source.local_admission = co_await source.local_server->descriptor_task ();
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
    result.targets.reserve (source.connections.size () + source.local_admission.has_value ());
    for (const auto &connection : source.connections) {
        const auto peer = detail::project_topology_peer (
          connection.transport.server_rid.value_or (connection.descriptor.server_rid),
          connection.descriptor.state, connection.transport.ready, connection.transport.connecting,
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

    _stop = std::make_shared<std::stop_source> ();
    try {
        _lane.run_checked ([this] { _transport_poller = std::make_unique<zlink::poller_t> (); })
          .get ();
        _wake_timer->attach (*_transport_poller);
        _application_supply = std::make_unique<application_supply_slot_t> (
          _application_jobs, [wake = _wake_timer] { wake->signal (); });
        for (const auto &channel : _channels) {
            if (serves (channel))
                start_server (channel, owner);
            if (connects (channel))
                start_client (channel);
        }
        reconcile ();
        _channel_runtime.mark_auto_connect_active ();
        _thread = std::thread ([this] {
#ifndef NDEBUG
            runtime::infrastructure_wait_guard::infrastructure_scope_t scope (this);
#endif
            run ();
        });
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
    protocol::client_server_server_admission_t admission;
    admission.channel_name = channel.name;
    admission.server_routing_id = server_routing_id (channel);
    admission.lifecycle_generation = make_lifecycle_generation ();
    admission.weight = static_cast<std::uint32_t> (channel.server.service_weight);
    admission.state = mesh::service_node_state_t::preparing;
    admission.security_identity = std::string (default_security_identity);
    admission.effective_max_message_bytes = effective_max_message_bytes (channel.server);
    admission.advertised_endpoint =
      zlink::framework::detail::client_server_bind_endpoint (channel.server);

    const auto advertise = _advertise_hosts.find (channel.name);
    raw_client_server_server_options_t options{admission,
                                               advertise == _advertise_hosts.end ()
                                                 ? std::nullopt
                                                 : std::optional<std::string> (advertise->second)};
    options.transport_poller = _transport_poller.get ();
    options.transport_poller_slot = next_transport_poller_slot ();
    options.transport_monitor_slot = next_transport_poller_slot ();
    options.application_jobs = _application_jobs;
    options.runtime_failures = _channel_runtime.runtime_failures ();
    auto raw = std::make_shared<raw_client_server_server_t> (std::move (options),
                                                             _channel_runtime.core_context ());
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
    raw->start ();
    auto entry = std::make_unique<server_entry_t> ();
    entry->capability = channel.server;
    entry->owner = std::move (raw);
    if (publication_owner) {
        auto descriptor = to_descriptor (entry->owner->descriptor (), *publication_owner);
        const auto stored = infrastructure_result ([&] {
                                return _locations->descriptor_write_confirmed ([&] {
                                    return _store->update_client_server (
                                      descriptor, location_write_intent_t::new_claim);
                                });
                            }).value ();
        if (stored)
            entry->published_descriptor = std::move (descriptor);
    }
    const auto endpoint = entry->owner->endpoint ();
    _servers.emplace (channel.name, std::move (entry));
    if (_listener_statuses)
        _listener_statuses->update (listener_kind_t::client_server, channel.name, endpoint);
}

void client_server_location_runtime_t::start_client (const channel_snapshot_t &channel)
{
    if (_locations)
        _locations->register_metric_scope ("channel", channel.name);
    auto entry = std::make_unique<client_channel_t> ();
    entry->snapshot = channel;
    entry->routing_id = client_routing_id (channel);
    _clients.emplace (channel.name, std::move (entry));
    _channel_runtime.bind_client_server_transport (
      channel.name,
      [this, name = channel.name] (std::string packet_name, std::string content_type,
                                   zlink::message_t message,
                                   std::map<std::string, std::string> metadata) {
          return send (name, std::move (packet_name), std::move (content_type), std::move (message),
                       std::move (metadata));
      },
      [this, name = channel.name] (std::string packet_name, std::string content_type,
                                   zlink::message_t message, std::chrono::milliseconds timeout,
                                   std::map<std::string, std::string> metadata) {
          return request (name, std::move (packet_name), std::move (content_type),
                          std::move (message), timeout, std::move (metadata));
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
    if (empty () || _stop->stop_requested ())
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
    {
        std::lock_guard lock (_server_progress_mutex);
        if (_stop->stop_requested ())
            co_return false;
        _worker_requests.push_back (request);
    }
    _wake_timer->signal ();
    const auto result =
      co_await observe_until (std::move (pending),
                              std::chrono::steady_clock::now ()
                                + location_options_of (_locations).owner_lease_renew_timeout,
                              _stop->get_token ());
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

void client_server_location_runtime_t::run_transport_turns ()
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

void client_server_location_runtime_t::run ()
{
    auto next_reconcile = std::chrono::steady_clock::now ();
    std::shared_ptr<task_t<worker_lane_snapshot_t>> pending_worker_snapshot;
    std::shared_ptr<task_t<bool>> pending_maintenance;
    std::shared_ptr<task_t<void>> pending_reconcile;
    // Requests taken by the in-flight maintenance turn; empty for a periodic turn.
    std::vector<std::shared_ptr<worker_request_t>> serving;
    std::optional<std::chrono::steady_clock::time_point> next_worker_deadline;
    for (;;) {
        // Reconcile can await registration while the worker remains the poller owner.
        run_transport_turns ();
        if (pending_maintenance && pending_maintenance->await_ready ()) {
            auto completed = std::move (pending_maintenance);
            const auto &result = detail::task_result_access_t::read (*completed);
            const bool published = result && result.value ();
            const bool reconcile_after_publish = serving.empty ();
            if (!result)
                _channel_runtime.runtime_failures ()->report (result.exception ());
            if (!reconcile_after_publish) {
                // Completion may resume the coordinator and enqueue its next
                // request, so it must run outside the request-queue mutex.
                for (const auto &request : serving)
                    request->completion.complete (result_t<bool>::success (published));
                serving.clear ();
                _server_progress_changed.notify_all ();
            }
            if (reconcile_after_publish && result && !_stop->stop_requested ()) {
                pending_reconcile = std::make_shared<task_t<void>> (
                  reconcile_task ([this] (std::function<void ()> work) {
                      return request_transport_turn (std::move (work));
                  }));
                detail::observe_task_terminal (
                  *pending_reconcile,
                  [wake = _wake_timer] (const result_t<void> &) { wake->signal (); });
            } else if (reconcile_after_publish) {
                next_reconcile = std::chrono::steady_clock::now ()
                                 + location_options_of (_locations).polling_interval;
            }
        }
        if (pending_reconcile && pending_reconcile->await_ready ()) {
            auto completed = std::move (pending_reconcile);
            if (!detail::task_result_access_t::read (*completed))
                _channel_runtime.runtime_failures ()->report (
                  detail::task_result_access_t::read (*completed).exception ());
            next_reconcile =
              std::chrono::steady_clock::now () + location_options_of (_locations).polling_interval;
        }
        if (pending_worker_snapshot && pending_worker_snapshot->await_ready ()) {
            auto completed = std::move (pending_worker_snapshot);
            const auto &result = detail::task_result_access_t::read (*completed);
            if (result) {
                next_worker_deadline = result.value ().next_deadline ();
            } else {
                trace_client_server_runtime_failure ("runtime-loop-error",
                                                     result.error ()->what ());
            }
        }
        const auto now = std::chrono::steady_clock::now ();
        if (!_stop->stop_requested () && !pending_maintenance && !pending_reconcile
            && !pending_worker_snapshot) {
            {
                std::lock_guard lock (_server_progress_mutex);
                serving.swap (_worker_requests);
            }
            if (!serving.empty () || now >= next_reconcile) {
                _client_pump_snapshot.clear ();
                const auto intent =
                  std::any_of (serving.begin (), serving.end (),
                               [] (const auto &request) {
                                   return request->intent == location_write_intent_t::new_claim;
                               })
                    ? location_write_intent_t::new_claim
                    : location_write_intent_t::renew;
                pending_maintenance =
                  std::make_shared<task_t<bool>> (publish_servers_task (intent));
                detail::observe_task_terminal (
                  *pending_maintenance,
                  [wake = _wake_timer] (const result_t<bool> &) { wake->signal (); });
            }
        }
        try {
            if (!_stop->stop_requested () && !pending_maintenance && !pending_reconcile
                && !pending_worker_snapshot) {
                pending_worker_snapshot =
                  std::make_shared<task_t<worker_lane_snapshot_t>> (run_worker_turn ());
                detail::observe_task_terminal (
                  *pending_worker_snapshot,
                  [stop = _stop, wake = _wake_timer,
                   deadline =
                     std::min (next_reconcile, next_worker_deadline.value_or (
                                                 std::chrono::steady_clock::time_point::max ()))] (
                    const result_t<worker_lane_snapshot_t> &result) {
                      // The worker turn is not a new input. Only an earlier deadline,
                      // a due reconcile, failure or shutdown requires another poll turn.
                      if (!result || stop->stop_requested ()
                          || std::chrono::steady_clock::now () >= deadline
                          || result.value ().next_deadline ().value_or (
                               std::chrono::steady_clock::time_point::max ())
                               < deadline)
                          wake->signal ();
                  });
            }
        }
        catch (const std::exception &error) {
            trace_client_server_runtime_failure ("runtime-loop-error", error.what ());
        }
        catch (...) {
            trace_client_server_runtime_failure ("runtime-loop-error", "unknown exception");
        }
        // The only exit. In-flight work references state that stop() releases after the
        // join, so the worker leaves only once that work has completed.
        const bool pending = pending_maintenance || pending_reconcile || pending_worker_snapshot;
        if (_stop->stop_requested () && !pending)
            break;

        const auto after_pump = std::chrono::steady_clock::now ();
        // In-flight work owns expired deadlines and signals when it completes.
        // Future deadlines still bound the wait even if the turn has no new input.
        auto wake_at = pending && next_reconcile <= after_pump
                         ? std::chrono::steady_clock::time_point::max ()
                         : next_reconcile;
        if (next_worker_deadline && (!pending || *next_worker_deadline > after_pump))
            wake_at = std::min (wake_at, *next_worker_deadline);
        if (wake_at <= after_pump || !_transport_poller)
            continue;
        try {
            zlink::poll_event_t readiness;
            const auto count = _transport_poller->wait (
              &readiness, 1, std::chrono::ceil<std::chrono::milliseconds> (wake_at - after_pump));
            if (count == 1 && _wake_timer->is_event (readiness)) {
                _wake_timer->consume ();
                // Input received during a turn still needs a subsequent turn.
                // Register on the existing task so its terminal cannot absorb that input.
                if (pending_worker_snapshot && !pending_worker_snapshot->await_ready ())
                    detail::observe_task_terminal (
                      *pending_worker_snapshot,
                      [wake = _wake_timer] (const result_t<worker_lane_snapshot_t> &) {
                          wake->signal ();
                      });
            }
        }
        catch (...) {
            // A failed wait ends only this wait; the next iteration still owns pending work.
        }
    }
}

task_t<bool> client_server_location_runtime_t::publish_servers_task (location_write_intent_t intent)
{
    if (!_locations)
        co_return true;
    const auto owner = co_await _locations->current_owner_token_task ();
    if (!owner) {
        co_return std::none_of (_servers.begin (), _servers.end (), [] (const auto &entry) {
            return entry.second->published_descriptor.has_value ();
        });
    }
    bool published = true;
    for (auto &[channel_name, server] : _servers) {
        if (_stop->stop_requested ())
            co_return false;
        const auto weight_override = _channel_runtime.server_peer_weight_override (channel_name);
        const auto weight = weight_override.value_or (server->capability.service_weight);
        const auto state = current_state (*_locations);
        const bool new_owner =
          !server->published_descriptor || server->published_descriptor->owner_id != owner->owner_id
          || server->published_descriptor->lease_generation != owner->lease_generation;
        if (!new_owner && server->published_descriptor->weight == weight
            && server->published_descriptor->state == state)
            continue;
        if (new_owner && intent == location_write_intent_t::renew) {
            published = false;
            continue;
        }

        auto admission = co_await server->owner->descriptor_task ();
        if (admission.descriptor_revision == std::numeric_limits<std::uint64_t>::max ())
            throw std::overflow_error ("ClientServer descriptor revision is exhausted");
        if (server->published_descriptor) {
            ++admission.descriptor_revision;
            admission.weight = static_cast<std::uint32_t> (weight);
            admission.state = client_server_service_state (state);
            co_await server->owner->update_descriptor_task (admission);
        }
        admission.weight = static_cast<std::uint32_t> (weight);
        admission.state = client_server_service_state (state);
        auto descriptor = to_descriptor (admission, *owner);
        const auto written = co_await _locations->descriptor_write_confirmed (
          [store = _store, descriptor, new_owner] {
              return store->update_client_server (descriptor, new_owner
                                                                ? location_write_intent_t::new_claim
                                                                : location_write_intent_t::renew);
          },
          std::chrono::steady_clock::now, _stop->get_token ());
        if (_stop->stop_requested ())
            co_return false;
        if (written)
            server->published_descriptor = std::move (descriptor);
        else
            published = false;
    }
    co_return published;
}

void client_server_location_runtime_t::reconcile ()
{
    reconcile_task ().result ().value ();
}

task_t<void> client_server_location_runtime_t::reconcile_task (
  raw_client_server_client_t::transport_turn_t transport_turn)
{
    for (auto &[_, channel] : _clients)
        co_await reconcile_channel_task (*channel, transport_turn);
}

task_t<void> client_server_location_runtime_t::reconcile_channel_task (
  client_channel_t &channel, const raw_client_server_client_t::transport_turn_t &transport_turn)
{
    std::map<std::string, client_server_server_descriptor_t> desired;
    location_page_request_t page;
    do {
        if (!_store)
            break;
        const auto listed = co_await _store->list_client_servers (channel.snapshot.name, page);
        for (const auto &descriptor : listed.items) {
            if ((descriptor.state == framework_runtime_state_t::stopped)
                || descriptor.state == framework_runtime_state_t::error)
                continue;
            if (!(co_await owner_is_live_task (descriptor)))
                continue;
            desired.insert_or_assign (connection_key (descriptor), descriptor);
        }
        page.continuation_token = listed.continuation_token;
    } while (page.continuation_token);

    for (const auto &endpoint : channel.snapshot.client.connect_endpoints) {
        const auto discovered =
          std::find_if (desired.begin (), desired.end (),
                        [&] (const auto &entry) { return entry.second.endpoint == endpoint; });
        if (discovered == desired.end ()) {
            desired.emplace (manual_connection_key (endpoint),
                             manual_descriptor (channel.snapshot.name, endpoint));
        }
    }
    std::vector<std::shared_ptr<raw_client_server_client_t>> close;
    for (const auto &[key, descriptor] : desired) {
        bool exists = false;
        {
            co_await _lane.run_task ([&] {
                const auto found = channel.connections.find (key);
                if (found != channel.connections.end ()) {
                    if (found->second.descriptor.endpoint != descriptor.endpoint
                        || found->second.descriptor.server_rid != descriptor.server_rid
                        || found->second.descriptor.lifecycle_generation
                             != descriptor.lifecycle_generation
                        || found->second.descriptor.weight != descriptor.weight
                        || found->second.descriptor.state != descriptor.state) {
                        channel.selector_dirty = true;
                        found->second.descriptor = descriptor;
                    }
                    exists = true;
                } else if (!key.starts_with ("manual|")) {
                    const auto manual =
                      channel.connections.find (manual_connection_key (descriptor.endpoint));
                    if (manual != channel.connections.end ()) {
                        auto connection = std::move (manual->second);
                        channel.selector_dirty = true;
                        channel.connections.erase (manual);
                        connection.descriptor = descriptor;
                        channel.connections.emplace (key, std::move (connection));
                        exists = true;
                    }
                }
                return true;
            });
        }
        if (exists)
            continue;
        protocol::client_server_client_admission_t admission;
        admission.channel_name = channel.snapshot.name;
        admission.security_identity = std::string (default_security_identity);
        admission.effective_max_message_bytes =
          effective_max_message_bytes (channel.snapshot.client);
        auto expected =
          key.starts_with ("manual|")
            ? protocol::client_server_server_admission_t{.channel_name = channel.snapshot.name,
                                                         .security_identity =
                                                           std::string (default_security_identity),
                                                         .effective_max_message_bytes =
                                                           admission.effective_max_message_bytes,
                                                         .advertised_endpoint = descriptor.endpoint}
            : to_admission (descriptor, admission.effective_max_message_bytes);
        raw_client_server_client_options_t options{channel.routing_id, admission,
                                                   std::move (expected)};
        options.transport_poller = _transport_poller.get ();
        options.transport_poller_slot = next_transport_poller_slot ();
        options.transport_monitor_slot = next_transport_poller_slot ();
        options.runtime_failures = _channel_runtime.runtime_failures ();
        options.control_reply_parked = [wake = _wake_timer] { wake->signal (); };
        auto raw = std::make_shared<raw_client_server_client_t> (std::move (options),
                                                                 _channel_runtime.core_context ());
        co_await raw->start_task (transport_turn);
        co_await _lane.run_task ([&] {
            channel.selector_dirty = true;
            channel.connections.emplace (key, client_connection_t{descriptor, std::move (raw)});
            return true;
        });
    }

    auto stale = co_await _lane.run_task ([&] {
        std::vector<std::pair<std::string, std::shared_ptr<raw_client_server_client_t>>> result;
        for (const auto &[key, connection] : channel.connections) {
            if (desired.contains (key))
                continue;
            const auto stable = stable_key (connection.descriptor);
            const auto replacement =
              std::find_if (channel.connections.begin (), channel.connections.end (),
                            [&] (const auto &candidate) {
                                return desired.contains (candidate.first)
                                       && stable_key (candidate.second.descriptor) == stable;
                            });
            result.emplace_back (
              key, replacement == channel.connections.end () ? nullptr : replacement->second.owner);
        }
        return result;
    });
    std::vector<bool> remove;
    remove.reserve (stale.size ());
    for (const auto &[_, replacement] : stale) {
        bool remove_stale = !replacement;
        if (replacement)
            remove_stale = co_await replacement->ready_task ();
        remove.push_back (remove_stale);
    }
    if (!stale.empty ()) {
        co_await _lane.run_task ([&] {
            for (std::size_t i = 0; i < stale.size (); ++i) {
                if (!remove[i])
                    continue;
                const auto found = channel.connections.find (stale[i].first);
                close.push_back (found->second.owner);
                channel.selector_dirty = true;
                channel.connections.erase (found);
            }
            return true;
        });
    }
    for (auto &owner : close)
        co_await owner->close_task (transport_turn);
}

task_t<void> client_server_location_runtime_t::pump ()
{
    /* The worker uses the same client snapshot for pumping and liveness scheduling. */
    const auto now = mesh::service_liveness_registry_t::clock_t::now ();
    const auto take_completed =
      [] (const std::shared_ptr<pump_task_state_t> &state) -> std::optional<result_t<bool>> {
        if (!state || !state->task || !state->task->await_ready ())
            return std::nullopt;
        return detail::task_result_access_t::read (*state->task);
    };
    const auto observe_pump = [wake =
                                 _wake_timer] (const std::shared_ptr<pump_task_state_t> &state) {
        detail::observe_task_terminal (*state->task, [state, wake] (const result_t<bool> &) {
            // No-data completion only retires this turn. Readiness, supply and
            // deadlines own the next turn; failures and state changes need publication.
            if (state->needs_publication ())
                wake->signal ();
        });
    };

    _server_pump_snapshot.clear ();
    _server_pump_snapshot.reserve (_servers.size ());
    for (auto &[_, server] : _servers)
        _server_pump_snapshot.push_back (server.get ());
    if (!_server_pump_snapshot.empty ()) {
        const auto start = _server_pump_cursor % _server_pump_snapshot.size ();
        for (std::size_t offset = 0; offset < _server_pump_snapshot.size (); ++offset) {
            auto &server = *_server_pump_snapshot[(start + offset) % _server_pump_snapshot.size ()];
            std::shared_ptr<pump_task_state_t> current;
            {
                std::lock_guard dispatch_lock (_server_progress_mutex);
                current = server.pump_task;
            }
            if (const auto completed = take_completed (current)) {
                std::lock_guard dispatch_lock (_server_progress_mutex);
                if (server.pump_task == current)
                    server.pump_task.reset ();
            }
            bool can_start;
            {
                std::lock_guard dispatch_lock (_server_progress_mutex);
                can_start = !server.pump_task;
            }
            if (can_start) {
                _application_supply->ensure_waiter ();
                if (auto reserved = _application_supply->take ()) {
                    auto state = std::make_shared<pump_task_state_t> ();
                    bool installed = false;
                    {
                        std::lock_guard dispatch_lock (_server_progress_mutex);
                        if (!server.pump_task) {
                            server.pump_task = state;
                            installed = true;
                        }
                    }
                    if (installed) {
                        auto task = std::make_shared<task_t<bool>> (pump_server_transport (
                          server.owner, now, _application_jobs,
                          std::make_shared<application_job_queue_t::permit_t> (
                            std::move (*reserved)),
                          {}, &_channel_runtime.dispatch_options_ref ()));
                        {
                            std::lock_guard dispatch_lock (_server_progress_mutex);
                            state->task = task;
                            _server_progress_changed.notify_all ();
                        }
                        observe_pump (state);
                    }
                }
            }
        }
        _server_pump_cursor = (start + 1) % _server_pump_snapshot.size ();
    }
    if (!_client_pump_snapshot.empty ()) {
        const auto start = _client_pump_cursor % _client_pump_snapshot.size ();
        for (std::size_t offset = 0; offset < _client_pump_snapshot.size (); ++offset) {
            auto &connection =
              *_client_pump_snapshot[(start + offset) % _client_pump_snapshot.size ()];
            if (const auto completed = take_completed (connection.pump_task)) {
                connection.pump_task.reset ();
            }
            if (!connection.pump_task) {
                auto state = std::make_shared<pump_task_state_t> ();
                state->task =
                  std::make_shared<task_t<bool>> (pump_client_transport (connection.owner, now));
                connection.pump_task = state;
                observe_pump (state);
            } else {
                // This turn's input (a parked control reply) may arrive after the busy pump
                // read its queue. Like an in-flight worker turn, the busy pump then owns the
                // next turn when it completes, so the input is not absorbed.
                detail::observe_task_terminal (
                  *connection.pump_task->task,
                  [wake = _wake_timer] (const result_t<bool> &) { wake->signal (); });
            }
        }
        _client_pump_cursor = (start + 1) % _client_pump_snapshot.size ();
    }
    return complete_ready_waiters ();
}

task_t<client_server_location_runtime_t::worker_lane_snapshot_t>
client_server_location_runtime_t::run_worker_turn ()
{
    auto snapshot = co_await _lane.run_task ([this] {
        worker_lane_snapshot_t result;
        for (auto &[_, channel] : _clients) {
            for (auto &[__, connection] : channel->connections) {
                result.connections.push_back (&connection);
                result.owners.push_back (connection.owner);
            }
        }
        for (auto &[_, server] : _servers)
            result.servers.push_back (server->owner);
        for (const auto &waiter : _ready_waiters) {
            if (waiter->deadline
                && (!result.ready_deadline || *waiter->deadline < *result.ready_deadline))
                result.ready_deadline = waiter->deadline;
        }
        return result;
    });
    std::vector<bool> ready;
    ready.reserve (snapshot.owners.size ());
    const auto include_activity = [&snapshot] (auto activity) {
        if (activity && (!snapshot.next_activity || *activity < *snapshot.next_activity))
            snapshot.next_activity = *activity;
    };
    for (const auto &owner : snapshot.owners) {
        const auto status = co_await owner->pump_status_task ();
        ready.push_back (status.ready);
        include_activity (status.next_activity);
    }
    for (const auto &server : snapshot.servers)
        include_activity (co_await server->next_liveness_activity_task ());
    co_await _lane.run_task ([this, &snapshot, ready = std::move (ready)] {
        std::map<raw_client_server_client_t *, bool> current_ready;
        for (std::size_t i = 0; i < snapshot.owners.size (); ++i)
            current_ready.emplace (snapshot.owners[i].get (), ready[i]);
        for (auto &[_, channel] : _clients) {
            for (auto &[__, connection] : channel->connections) {
                const auto status = current_ready.find (connection.owner.get ());
                if (status == current_ready.end ())
                    continue;
                const bool selectable = status->second;
                if (selectable != connection.selector_ready) {
                    connection.selector_ready = selectable;
                    channel->selector_dirty = true;
                }
            }
        }
        return true;
    });
    _client_pump_snapshot = std::move (snapshot.connections);
    snapshot.owners.clear ();
    snapshot.servers.clear ();
    co_await pump ();
    co_await publish_snapshot_changes ();
    co_return snapshot;
}

task_t<void> client_server_location_runtime_t::dispatch_server_record (
  std::shared_ptr<raw_client_server_server_t> owner, mesh::service_mailbox_record_t record)
{
    if (_stop->stop_requested ()) {
        if (record.reply_token ()) {
            const framework_exception_t error (
              framework_error_kind_t::shutting_down,
              "ClientServer is shutting down and rejects application work");
            (void) co_await owner->reply (record, error);
        }
        co_return;
    }
    if (record.parts ().size () != 2)
        co_return;
    std::optional<zlink::message_t> pending_reply;
    std::optional<framework_exception_t> pending_failure_reply;
    try {
        /* Ingress validates the envelope and captures flow fields.
         * The worker consumes its header and the native payload. */
        auto &request_envelope = record.envelope_header;
        auto message = std::move (record.body_parts ()[0]);
        detail::inbound_message_context_t inbound{
          .message = {.received_at = record.application_received_at ()}};
        inbound.before_application_handler = record.before_application_handler;
        inbound.message.channel_name = record.owner;
        inbound.message.packet_name = request_envelope.message_name;
        inbound.message.content_type = request_envelope.content_type;
        inbound.message.metadata =
          message_metadata_t (std::move (request_envelope.metadata).take_values ());
        if (!request_envelope.correlation_id.empty ())
            inbound.message.correlation_id = request_envelope.correlation_id;
        detail::message_flow_tracer_t flow (_channel_runtime.dispatch_options_ref ());
        auto flow_scope =
          runtime::flow_context_t::enter (request_envelope.flow_id, request_envelope.flow_origin,
                                          flow.mode (), flow_origin_t::inbound, std::nullopt);
        if (flow.enabled_for (message_flow_outcome_t::dispatched)) {
            inbound.before_application_handler = [before =
                                                    std::move (inbound.before_application_handler),
                                                  &flow, &request_envelope, &record] {
                if (before)
                    before ();
                if (flow.enabled_for (message_flow_outcome_t::dispatched)) {
                    flow.trace (message_flow_outcome_t::dispatched,
                                request_envelope.flow_id
                                  ? std::string_view (*request_envelope.flow_id)
                                  : std::string_view{},
                                [&] {
                                    message_flow_event_t event{
                                      message_flow_outcome_t::dispatched,
                                      dispatch_error_surface_t::channel,
                                      request_envelope.kind == messaging::message_kind_t::request
                                        ? dispatch_message_kind_t::request
                                        : dispatch_message_kind_t::send,
                                      request_envelope.message_name,
                                      record.owner,
                                      std::nullopt,
                                      request_envelope.correlation_id,
                                      std::nullopt,
                                      std::nullopt,
                                      std::nullopt,
                                      std::nullopt};
                                    event.flow_id = request_envelope.flow_id;
                                    event.flow_origin = request_envelope.flow_origin;
                                    return event;
                                });
                }
            };
        }
        auto scope = zlink::framework::detail::service_scope_t::create (
          _services, zlink::framework::detail::service_scope_kind_t::handler_invocation);
        if (record.reply_token ()) {
            auto reply = co_await _channel_runtime.dispatch_request_on_handler_executor (
              record.owner, {}, request_envelope.message_name, scope.provider (), *_serializers,
              *_handlers, std::move (message), inbound);
            if (reply) {
                pending_reply.emplace (std::move (reply.value ()));
            } else {
                const framework_exception_t error (reply.error_kind (),
                                                   reply.error () != nullptr
                                                     ? reply.error ()->what ()
                                                     : "ClientServer request handler failed");
                report_client_server_dispatch_error (
                  _channel_runtime.dispatch_options_ref (), record, request_envelope.message_name,
                  dispatch_message_kind_t::request, dispatch_error_action_t::reply_error, error);
                pending_failure_reply = error;
            }
        } else {
            try {
                co_await _channel_runtime.dispatch_send_on_handler_executor (
                  record.owner, {}, request_envelope.message_name, scope.provider (), *_serializers,
                  *_handlers, std::move (message), inbound);
                if (flow.enabled_for (message_flow_outcome_t::completed)) {
                    flow.trace (message_flow_outcome_t::completed,
                                request_envelope.flow_id
                                  ? std::string_view (*request_envelope.flow_id)
                                  : std::string_view{},
                                [&] {
                                    message_flow_event_t event{message_flow_outcome_t::completed,
                                                               dispatch_error_surface_t::channel,
                                                               dispatch_message_kind_t::send,
                                                               request_envelope.message_name,
                                                               record.owner,
                                                               std::nullopt,
                                                               inbound.message.correlation_id,
                                                               std::nullopt,
                                                               std::nullopt,
                                                               std::nullopt,
                                                               std::nullopt};
                                    event.flow_id = request_envelope.flow_id;
                                    event.flow_origin = request_envelope.flow_origin;
                                    return event;
                                });
                }
            }
            catch (const framework_exception_t &error) {
                report_client_server_dispatch_error (
                  _channel_runtime.dispatch_options_ref (), record, request_envelope.message_name,
                  dispatch_message_kind_t::send, dispatch_error_action_t::drop, error);
            }
        }
    }
    catch (const framework_exception_t &error) {
        report_client_server_dispatch_error (
          _channel_runtime.dispatch_options_ref (), record,
          record.parts ().size () > 1 ? zlink::framework::detail::diagnostic_decoded_value
                                      : zlink::framework::detail::diagnostic_absent_value,
          record.reply_token () ? dispatch_message_kind_t::request : dispatch_message_kind_t::send,
          record.reply_token () ? dispatch_error_action_t::reply_error
                                : dispatch_error_action_t::drop,
          error);
        if (record.reply_token ()) {
            pending_reply.reset ();
            pending_failure_reply = error;
        }
    }
    catch (const std::exception &error) {
        const framework_exception_t failure (framework_error_kind_t::internal_failure,
                                             error.what ());
        report_client_server_dispatch_error (
          _channel_runtime.dispatch_options_ref (), record,
          record.parts ().size () > 1 ? zlink::framework::detail::diagnostic_decoded_value
                                      : zlink::framework::detail::diagnostic_absent_value,
          record.reply_token () ? dispatch_message_kind_t::request : dispatch_message_kind_t::send,
          record.reply_token () ? dispatch_error_action_t::reply_error
                                : dispatch_error_action_t::drop,
          failure);
        if (record.reply_token ()) {
            pending_reply.reset ();
            pending_failure_reply = failure;
        }
    }
    catch (...) {
        const framework_exception_t failure (framework_error_kind_t::internal_failure,
                                             "ClientServer dispatch failed");
        report_client_server_dispatch_error (
          _channel_runtime.dispatch_options_ref (), record,
          record.parts ().size () > 1 ? zlink::framework::detail::diagnostic_decoded_value
                                      : zlink::framework::detail::diagnostic_absent_value,
          record.reply_token () ? dispatch_message_kind_t::request : dispatch_message_kind_t::send,
          record.reply_token () ? dispatch_error_action_t::reply_error
                                : dispatch_error_action_t::drop,
          failure);
        if (record.reply_token ()) {
            pending_reply.reset ();
            pending_failure_reply = failure;
        }
    }
    if (pending_reply || pending_failure_reply) {
        detail::message_flow_tracer_t flow (_channel_runtime.dispatch_options_ref ());
        const auto &header = record.envelope_header;
        if (flow.enabled_for (message_flow_outcome_t::replied)) {
            flow.trace (
              message_flow_outcome_t::replied,
              header.flow_id ? std::string_view (*header.flow_id) : std::string_view{}, [&] {
                  message_flow_event_t event{message_flow_outcome_t::replied,
                                             dispatch_error_surface_t::channel,
                                             header.kind == messaging::message_kind_t::request
                                               ? dispatch_message_kind_t::request
                                               : dispatch_message_kind_t::send,
                                             header.message_name,
                                             record.owner,
                                             std::nullopt,
                                             header.correlation_id,
                                             std::nullopt,
                                             std::nullopt,
                                             std::nullopt,
                                             std::nullopt};
                  event.flow_id = header.flow_id;
                  event.flow_origin = header.flow_origin;
                  return event;
              });
        }
    }
    try {
        if (pending_reply)
            (void) co_await owner->reply (
              record, std::move (*pending_reply),
              runtime::messaging::envelope_codec_t::default_content_type);
        else if (pending_failure_reply)
            (void) co_await owner->reply (record, *pending_failure_reply);
    }
    catch (...) {
        detail::dispatch_error_reporter_t (_channel_runtime.dispatch_options_ref ())
          .report_lazy ([&] {
              return message_dispatch_error_event_t{dispatch_error_surface_t::channel,
                                                    dispatch_message_kind_t::request,
                                                    dispatch_error_reason_t::reply_path_missing,
                                                    dispatch_error_action_t::drop,
                                                    std::nullopt,
                                                    record.owner,
                                                    std::nullopt,
                                                    std::nullopt,
                                                    std::nullopt,
                                                    std::nullopt,
                                                    std::nullopt,
                                                    std::current_exception ()};
          });
    }
    co_return;
}

boost::asio::awaitable<result_t<void>> client_server_location_runtime_t::drain_server_owner (
  std::shared_ptr<raw_client_server_server_t> owner, std::string owner_name)
{
    auto &mailbox = owner->mailbox ();
    if (!mailbox.begin_application_drain (owner_name))
        co_return result_t<void>::success ();
    const auto deadline = std::chrono::steady_clock::now () + dispatch_limits::owner_time_budget;
    std::shared_ptr<mesh::service_mailbox_claim_t> active_claim;
    try {
        for (;;) {
            std::optional<mesh::service_mailbox_record_t> original;
            active_claim = mailbox.try_claim_owner (
              mesh::service_mailbox_domain_t::application, owner_name, 1,
              dispatch_limits::receive_batch_bytes, [&] (const auto &claim) noexcept {
                  original.emplace (std::move (*claim->records.front ()));
                  claim->records.front ()->application.reset ();
              });
            if (!active_claim)
                break;
            {
                std::lock_guard lock (_server_progress_mutex);
                ++_active_application_drains;
            }
            // The hot task enters the pipeline in FIFO order and owns the original
            // through its reply terminal. The claim only reserves the FIFO prefix.
            auto terminal = [&] {
                // A suspended record retains its own flow through task continuations.
                // Restore the drain context before entering the next pipeline.
                runtime::flow_context_t::scope_t flow_scope (runtime::flow_context_t::current ());
                return dispatch_server_record (owner, std::move (*original));
            }();
            detail::observe_task_terminal (terminal, [this] (const result_t<void> &result) {
                if (!result)
                    _channel_runtime.runtime_failures ()->report (result.exception ());
                std::lock_guard lock (_server_progress_mutex);
                if (--_active_application_drains == 0)
                    _server_progress_changed.notify_all ();
            });
            (void) mailbox.release (*active_claim);
            active_claim.reset ();
            if (std::chrono::steady_clock::now () >= deadline)
                break;
        }
    }
    catch (...) {
        if (active_claim)
            (void) mailbox.release (*active_claim);
        mailbox.end_application_drain (owner_name);
        throw;
    }
    mailbox.end_application_drain (owner_name);
    co_return result_t<void>::success ();
}

task_t<void> client_server_location_runtime_t::send (const std::string &channel_name,
                                                     std::string packet_name,
                                                     std::string content_type,
                                                     zlink::message_t message,
                                                     std::map<std::string, std::string> metadata)
{
    auto selected = co_await select_ready (channel_name);
    const auto submitted = co_await selected->send (
      std::move (packet_name), std::move (content_type), std::move (message), std::move (metadata));
    if (submitted != zlink::submit_result_t::ok) {
        throw runtime::messaging::map_submit_result_exception (submitted,
                                                               "ClientServer send failed");
    }
    co_return;
}

request_task_t<zlink::message_t>
client_server_location_runtime_t::request (const std::string &channel_name,
                                           std::string packet_name,
                                           std::string content_type,
                                           zlink::message_t message,
                                           std::chrono::milliseconds timeout,
                                           std::map<std::string, std::string> metadata)
{
    const auto effective =
      timeout > std::chrono::milliseconds::zero () ? timeout : std::chrono::seconds (30);
    const auto deadline = std::chrono::steady_clock::now () + effective;
    std::shared_ptr<raw_client_server_client_t> selected;
    try {
        selected = co_await select_ready (channel_name, deadline);
    }
    catch (const framework_exception_t &error) {
        co_return detail::result_access_t::failure<zlink::message_t> (error);
    }
    const auto remaining =
      std::chrono::ceil<std::chrono::milliseconds> (deadline - std::chrono::steady_clock::now ());
    if (remaining <= std::chrono::milliseconds::zero ())
        co_return result_t<zlink::message_t>::failure (framework_error_kind_t::deadline_exceeded,
                                                       "ClientServer request deadline expired");
    auto completion = co_await detail::request_submission (
      selected->request (std::move (packet_name), std::move (content_type), std::move (message),
                         remaining, std::move (metadata)));
    if (completion.terminal != foundation::operation_terminal_t::completed) {
        co_return detail::result_access_t::failure<zlink::message_t> (
          client_server_operation_exception (completion.terminal, "ClientServer request"));
    }
    if (completion.error_code) {
        const auto error = runtime::messaging::request_failure_mapper_t{}.error_header_exception (
          *completion.error_code, completion.error_message.value_or ("ClientServer request failed"),
          "ClientServer request");
        co_return detail::result_access_t::failure<zlink::message_t> (error);
    }
    /* The response envelope body is the reply payload as-is. */
    co_return std::move (completion.payload);
}

task_t<std::shared_ptr<raw_client_server_client_t>> client_server_location_runtime_t::select_ready (
  std::string channel_name, std::optional<std::chrono::steady_clock::time_point> deadline)
{
    using client_t = std::shared_ptr<raw_client_server_client_t>;
    using completion_t = task_completion_source_t<client_t>;
    using selection_t = std::variant<result_t<client_t>, std::shared_ptr<completion_t>>;
    auto selected = co_await _lane.run_task (
      [this, channel_name = std::move (channel_name), deadline] () mutable -> selection_t {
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
    if (_stop->stop_requested ()) {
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

result_t<std::shared_ptr<raw_client_server_client_t>>
client_server_location_runtime_t::select_ready_locked (
  const std::string &channel_name, std::optional<std::chrono::steady_clock::time_point> deadline)
{
    const auto found = select_channel_locked (channel_name);
    if (!found)
        return result_t<std::shared_ptr<raw_client_server_client_t>>::failure (
          found.error_kind (), found.error ()->what ());
    if (deadline && std::chrono::steady_clock::now () >= *deadline)
        return result_t<std::shared_ptr<raw_client_server_client_t>>::failure (
          framework_error_kind_t::deadline_exceeded, "ClientServer admission deadline expired");
    auto &channel = *found.value ();
    if (channel.selector_dirty) {
        channel.selector_candidates.clear ();
        channel.selector_candidates.reserve (channel.connections.size ());
        for (auto &[key, connection] : channel.connections) {
            if (!connection.selector_ready
                || connection.descriptor.state != framework_runtime_state_t::serving)
                continue;
            channel.selector_candidates.push_back (
              {key, static_cast<std::uint32_t> (connection.descriptor.weight),
               stable_key (connection.descriptor)});
        }
        channel.selector.set_candidates (channel.selector_candidates);
        channel.selector_dirty = false;
    }
    const auto selected = channel.selector.select ();
    if (!selected) {
        const bool has_ready_target =
          std::any_of (channel.connections.begin (), channel.connections.end (),
                       [] (const auto &entry) { return entry.second.selector_ready; });
        const auto kind = has_ready_target ? framework_error_kind_t::unavailable
                                           : framework_error_kind_t::not_found;
        return result_t<std::shared_ptr<raw_client_server_client_t>>::failure (
          kind, "ClientServer has no selectable target snapshot");
    }
    const auto connection = channel.connections.find (*selected);
    if (connection == channel.connections.end ()) {
        channel.selector_dirty = true;
        return result_t<std::shared_ptr<raw_client_server_client_t>>::failure (
          framework_error_kind_t::unavailable,
          "ClientServer selected target is no longer registered");
    }
    return result_t<std::shared_ptr<raw_client_server_client_t>>::success (
      connection->second.owner);
}

task_t<void> client_server_location_runtime_t::complete_ready_waiters ()
{
    using client_t = std::shared_ptr<raw_client_server_client_t>;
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
              for (auto &[_, server] : _servers)
                  servers.push_back (server->owner);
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
              for (auto &[_, server] : _servers)
                  servers.push_back ({server->owner, server.get (), {}});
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

void client_server_location_runtime_t::request_stop () noexcept
{
    seal_application_dispatch ();
    _stop->request_stop ();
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
    if (_thread.joinable ())
        failures.capture ([&] {
            runtime::infrastructure_wait_guard::join (_thread, "client-server-location/worker");
        });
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
        server->owner->mailbox ().bind_application_dispatch ({}, {});
        if (!server->published_descriptor) {
            failures.capture ([&] { server->owner->close (); });
            if (_listener_statuses)
                failures.capture ([&] {
                    _listener_statuses->remove (listener_kind_t::client_server, channel_name);
                });
            continue;
        }
        failures.capture ([&] {
            auto admission = server->owner->descriptor ();
            if (admission.state != mesh::service_node_state_t::draining) {
                ++admission.descriptor_revision;
                admission.state = mesh::service_node_state_t::draining;
                admission.weight = 0;
                auto draining = *server->published_descriptor;
                draining.descriptor_revision = admission.descriptor_revision;
                draining.state = framework_runtime_state_t::draining;
                draining.weight = 0;
                const auto written =
                  infrastructure_result ([this, draining, deadline] {
                      return _locations->descriptor_write_confirmed (
                        [store = _store, draining] {
                            return store->update_client_server (draining,
                                                                location_write_intent_t::renew);
                        },
                        std::chrono::steady_clock::now, std::stop_token{}, deadline);
                  }).value ();
                if (written)
                    server->published_descriptor = std::move (draining);
            }
        });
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
        failures.capture ([&] { server->owner->close (); });
        if (_listener_statuses)
            failures.capture (
              [&] { _listener_statuses->remove (listener_kind_t::client_server, channel_name); });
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

std::vector<std::uint8_t>
client_server_location_runtime_t::server_routing_id (const channel_snapshot_t &channel)
{
    if (channel.server.routing_id)
        return channel.server.routing_id->to_bytes ();
    return zlink::routing_id_t::from (channel.name
                                      + ":server:" + std::to_string (make_lifecycle_generation ()))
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
