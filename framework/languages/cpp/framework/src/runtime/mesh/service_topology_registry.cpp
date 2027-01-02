/* SPDX-License-Identifier: Elastic-2.0 */

#include "service_wire_validator.generated.hpp"
#include "runtime/mesh/service_topology_registry.hpp"
#include "runtime/locations/peer_owner_tracker.hpp"
#include "runtime/backend/raw_route_port.hpp"
#include "runtime/mesh/service_channel_membership.hpp"
#include "runtime/client_server/weighted_selector.hpp"
#include <opentelemetry/metrics/provider.h>
#include "runtime/mesh/route_mesh_connection_policy.hpp"

#include <algorithm>
#include <chrono>
#include <limits>
#include <set>
#include <stdexcept>
#include <utility>

namespace zlink::framework::runtime::mesh
{

bool route_mesh_connection_not_required (const service_node_descriptor_t &local,
                                         const service_node_descriptor_t &remote) noexcept
{
    const auto public_role = [] (service_object_role_t role) {
        return role == service_object_role_t::client   ? object_role_t::client
               : role == service_object_role_t::server ? object_role_t::server
                                                       : object_role_t::none;
    };
    return route_mesh_connection_not_required (
      public_role (local.object_role), !local.channels.empty (), public_role (remote.object_role),
      !remote.channels.empty ());
}

std::uint64_t sum_service_weights (std::span<const int> weights)
{
    std::uint64_t total = 0;
    for (const auto weight : weights) {
        if (weight < 0 || weight > static_cast<int> (protocol::service_wire::BOUNDS.weightMax))
            throw std::invalid_argument ("service weight must be in range 0..10000");
        const auto value = static_cast<std::uint64_t> (weight);
        if (total > std::numeric_limits<std::uint64_t>::max () - value)
            throw std::overflow_error ("service weight sum is exhausted");
        total += value;
    }
    return total;
}

namespace
{

bool valid_channels (const std::vector<service_channel_descriptor_t> &channels)
{
    std::string previous;
    bool first = true;
    for (const auto &channel : channels) {
        if (channel.name.empty ()) {
            return false;
        }
        if (channel.weight < 0
            || channel.weight > static_cast<int> (protocol::service_wire::BOUNDS.weightMax)) {
            return false;
        }
        if (!first && previous >= channel.name) {
            return false;
        }
        previous = channel.name;
        first = false;
    }
    return true;
}

bool immutable_fields_match (const service_node_descriptor_t &current,
                             const service_node_descriptor_t &incoming,
                             bool allow_initial_endpoint_resolution = false)
{
    if (current.mesh_name != incoming.mesh_name
        || current.node_routing_id != incoming.node_routing_id
        || current.lifecycle_generation != incoming.lifecycle_generation
        || (!allow_initial_endpoint_resolution
            && current.advertised_endpoint != incoming.advertised_endpoint)
        || current.security_identity != incoming.security_identity
        || current.application_version != incoming.application_version
        || current.protocol_capabilities != incoming.protocol_capabilities
        || current.spot_types != incoming.spot_types
        || current.stateful_capabilities != incoming.stateful_capabilities
        || current.object_role != incoming.object_role
        || current.active_capacity_limit != incoming.active_capacity_limit
        || current.pending_capacity_limit != incoming.pending_capacity_limit
        || current.channels.size () != incoming.channels.size ()) {
        return false;
    }
    return std::equal (
      current.channels.begin (), current.channels.end (), incoming.channels.begin (),
      [] (const auto &left, const auto &right) { return left.name == right.name; });
}

bool discovery_expectation_matches (const service_node_descriptor_t &expected,
                                    const service_node_descriptor_t &incoming)
{
    return expected.mesh_name == incoming.mesh_name
           && expected.node_routing_id == incoming.node_routing_id
           && expected.advertised_endpoint == incoming.advertised_endpoint
           && expected.security_identity == incoming.security_identity
           && expected.lifecycle_generation == incoming.lifecycle_generation;
}

} // namespace

service_topology_registry_t::service_topology_registry_t (
  runtime::state_lane_t &lane,
  service_node_descriptor_t local,
  std::vector<std::string> metric_channel_names,
  service_liveness_registry_t *liveness_owner,
  metric_provider_t provider) :
    _lane (lane),
    _metric_provider (provider),
    _topology (std::make_shared<std::shared_ptr<const topology_state_t>> (
      std::make_shared<const topology_state_t> (std::move (local)))),
    _liveness_owner (liveness_owner),
    _metric_channel_names (std::move (metric_channel_names))
{
    const auto topology = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    if (!valid_descriptor (topology->local)) {
        throw std::invalid_argument ("local service descriptor is invalid");
    }
    for (const auto &channel : topology->local.channels)
        _metric_channel_names.push_back (channel.name);
    std::sort (_metric_channel_names.begin (), _metric_channel_names.end ());
    _metric_channel_names.erase (
      std::unique (_metric_channel_names.begin (), _metric_channel_names.end ()),
      _metric_channel_names.end ());
    const auto meter = provider->GetMeter ("zlink.framework");
    if (meter)
        _selection_failures = meter->CreateDoubleCounter (
          "zlink.mesh_node.channel.selection_failures", "", "{failure}");
}

service_topology_registry_t::~service_topology_registry_t ()
{
    if (_channel_owners) {
        const auto current =
          std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
        if (current && !current->local.mesh_name.empty ())
            _channel_owners->unbind_route_retention (current->local.mesh_name);
    }
}

bool service_topology_registry_t::valid_descriptor (const service_node_descriptor_t &descriptor)
{
    return !descriptor.mesh_name.empty () && !descriptor.node_routing_id.empty ()
           && descriptor.lifecycle_generation != 0 && descriptor.descriptor_revision != 0
           && !descriptor.advertised_endpoint.empty () && valid_channels (descriptor.channels)
           && !descriptor.security_identity.empty () && descriptor.application_version >= 0
           && descriptor.placement_weight >= 0
           && descriptor.placement_weight
                <= static_cast<int> (protocol::service_wire::BOUNDS.weightMax)
           && descriptor.active_capacity_limit != 0
           && descriptor.active_capacity_limit <= 2147483647u
           && descriptor.pending_capacity_limit <= 2147483647u
           && descriptor.active_capacity_used <= descriptor.active_capacity_limit
           && descriptor.pending_capacity_used <= descriptor.pending_capacity_limit
           && std::is_sorted (descriptor.protocol_capabilities.begin (),
                              descriptor.protocol_capabilities.end ())
           && std::adjacent_find (descriptor.protocol_capabilities.begin (),
                                  descriptor.protocol_capabilities.end ())
                == descriptor.protocol_capabilities.end ()
           && std::find (descriptor.protocol_capabilities.begin (),
                         descriptor.protocol_capabilities.end (), route_mesh_required_capability ())
                != descriptor.protocol_capabilities.end ();
}

bool service_topology_registry_t::selectable (const service_node_descriptor_t &descriptor,
                                              const std::string &channel_name)
{
    if (descriptor.state != service_node_state_t::serving) {
        return false;
    }
    const auto *found = find_service_channel (descriptor, channel_name);
    return found != nullptr && found->weight != 0;
}

std::function<void ()>
service_topology_registry_t::publish_local_on_lane (service_node_descriptor_t descriptor)
{
    const auto current = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    if (!valid_descriptor (descriptor))
        throw std::invalid_argument ("published service descriptor is invalid");
    if (descriptor.mesh_name != current->local.mesh_name
        || descriptor.node_routing_id != current->local.node_routing_id
        || descriptor.lifecycle_generation != current->local.lifecycle_generation) {
        throw std::invalid_argument ("published service descriptor changes the local identity");
    }
    if (descriptor.descriptor_revision <= current->local.descriptor_revision) {
        throw std::invalid_argument ("published service descriptor revision is not increasing");
    }
    const bool resolving_bound_endpoint = current->local.state == service_node_state_t::preparing
                                          && descriptor.state == service_node_state_t::serving;
    if (!immutable_fields_match (current->local, descriptor, resolving_bound_endpoint)) {
        throw std::invalid_argument ("published service descriptor changes immutable fields");
    }
    auto topology = std::make_shared<topology_state_t> (*current);
    topology->local = std::move (descriptor);
    for (auto it = topology->not_required.begin (); it != topology->not_required.end ();) {
        if (!route_mesh_connection_not_required (topology->local, it->second))
            it = topology->not_required.erase (it);
        else
            ++it;
    }
    return publish_topology (std::move (topology), _change_handler);
}

void service_topology_registry_t::publish_local (service_node_descriptor_t descriptor)
{
    auto changed = _lane
                     .run ([this, descriptor = std::move (descriptor)] () mutable {
                         return publish_local_on_lane (std::move (descriptor));
                     })
                     .get ();
    if (changed)
        changed ();
}

std::vector<admitted_peer_t>
service_topology_registry_t::publish_local_snapshot (service_node_descriptor_t descriptor)
{
    auto publication = _lane
                         .run ([this, descriptor = std::move (descriptor)] () mutable {
                             auto changed = publish_local_on_lane (std::move (descriptor));
                             return std::pair{peers_on_lane (), std::move (changed)};
                         })
                         .get ();
    if (publication.second)
        publication.second ();
    return std::move (publication.first);
}

std::pair<service_node_descriptor_t, std::vector<admitted_peer_t>>
service_topology_registry_t::publish_draining_snapshot ()
{
    auto publication = _lane.run ([this] { return publish_draining_on_lane (); }).get ();
    if (std::get<2> (publication))
        std::get<2> (publication) ();
    return {std::move (std::get<0> (publication)), std::move (std::get<1> (publication))};
}


std::tuple<service_node_descriptor_t, std::vector<admitted_peer_t>, std::function<void ()>>
service_topology_registry_t::publish_draining_on_lane ()
{
    auto descriptor =
      std::atomic_load_explicit (_topology.get (), std::memory_order_acquire)->local;
    std::function<void ()> changed;
    if (descriptor.state != service_node_state_t::draining) {
        if (descriptor.descriptor_revision == std::numeric_limits<std::uint64_t>::max ())
            throw std::overflow_error ("service descriptor revision is exhausted");
        descriptor.state = service_node_state_t::draining;
        ++descriptor.descriptor_revision;
        changed = publish_local_on_lane (descriptor);
    }
    return std::tuple{std::move (descriptor), peers_on_lane (), std::move (changed)};
}


void service_topology_registry_t::report_peer_changes (const peers_t &before,
                                                       const peers_t &after) const
{
    if (!_peer_changed)
        return;
    const auto report_missing = [this] (const peers_t &present, const peers_t &other, bool ready) {
        for (const auto &[node, peer] : present) {
            if (!peer.ready)
                continue;
            const auto same = other.find (node);
            if (same == other.end () || !same->second.ready
                || same->second.connection_id != peer.connection_id)
                _peer_changed (node, peer.connection_id, ready);
        }
    };
    report_missing (before, after, false);
    report_missing (after, before, true);
}

std::function<void ()>
service_topology_registry_t::publish_topology (std::shared_ptr<topology_state_t> next,
                                               std::function<void ()> handler)
{
    const auto previous = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    next->changed = std::make_shared<task_completion_source_t<void>> ();
    report_peer_changes (previous->peers, next->peers);
    struct removed_ended_t
    {
        std::string mesh_name;
        std::vector<std::uint8_t> rid;
        std::uint64_t generation = 0;
    };
    std::vector<removed_ended_t> removed_ended;
    if (_channel_owners && !previous->ended_admissions.empty ()) {
        for (const auto &[rid, prev_ended] : previous->ended_admissions) {
            const auto next_it = next->ended_admissions.find (rid);
            if (next_it == next->ended_admissions.end ()
                || next_it->second.peer.descriptor.lifecycle_generation
                     != prev_ended.peer.descriptor.lifecycle_generation) {
                removed_ended.push_back ({prev_ended.peer.descriptor.mesh_name, rid,
                                          prev_ended.peer.descriptor.lifecycle_generation});
            }
        }
    }
    auto owners = removed_ended.empty () ? nullptr : _channel_owners;
    std::size_t retired_count = 0;
    for (const auto &[_, ended] : next->ended_admissions) {
        if (ended.retired_after_receive_seq.has_value ())
            ++retired_count;
    }
    _retired_ended_count.store (retired_count, std::memory_order_release);
    std::atomic_store_explicit (_topology.get (),
                                std::shared_ptr<const topology_state_t>{std::move (next)},
                                std::memory_order_release);
    return [signal = previous->changed, handler = std::move (handler), owners = std::move (owners),
            removed_ended = std::move (removed_ended)] {
        if (owners) {
            for (const auto &removed : removed_ended)
                owners->on_ended_admission_removed (removed.mesh_name, removed.rid,
                                                    removed.generation);
        }
        signal->complete (result_t<void>::success ());
        if (handler)
            handler ();
    };
}

service_topology_registry_t::peer_observer_t
service_topology_registry_t::observe_peer (std::vector<std::uint8_t> node_routing_id,
                                           std::string endpoint) const
{
    // Retain the immutable publication source, not the registry's lifetime.
    return [publication = _topology, node_routing_id = std::move (node_routing_id),
            endpoint = std::move (endpoint)] {
        const auto snapshot =
          std::atomic_load_explicit (publication.get (), std::memory_order_acquire);
        const auto found = snapshot->peers.find (node_routing_id);
        const auto expected = snapshot->expected_peers.find (node_routing_id);
        const auto &target_endpoint = expected != snapshot->expected_peers.end ()
                                        ? expected->second.advertised_endpoint
                                      : endpoint.empty () && found != snapshot->peers.end ()
                                        ? found->second.descriptor.advertised_endpoint
                                        : endpoint;
        return peer_observation_t{
          found == snapshot->peers.end () ? std::nullopt
                                          : std::optional<admitted_peer_t>{found->second},
          snapshot->changed->task (),
          {snapshot, &snapshot->attempts},
          target_endpoint,
          expected == snapshot->expected_peers.end ()
            ? nullptr
            : std::shared_ptr<const service_node_descriptor_t>{snapshot, &expected->second}};
    };
}

std::shared_ptr<const service_topology_registry_t::expected_peers_t>
service_topology_registry_t::expected_peers () const
{
    auto snapshot = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    const auto *expected = &snapshot->expected_peers;
    return {std::move (snapshot), expected};
}

std::function<void ()>
service_topology_registry_t::expect_peer_on_lane (const service_node_descriptor_t &descriptor)
{
    auto next = std::make_shared<topology_state_t> (
      *std::atomic_load_explicit (_topology.get (), std::memory_order_acquire));
    const auto ended = next->ended_admissions.find (descriptor.node_routing_id);
    if (ended != next->ended_admissions.end () && descriptor.lifecycle_generation != 0
        && ended->second.peer.descriptor.lifecycle_generation != descriptor.lifecycle_generation)
        next->ended_admissions.erase (ended);
    next->withdrawn_admitted_lifecycles.erase (descriptor.node_routing_id);
    if (next->expected_peers.insert_or_assign (descriptor.node_routing_id, descriptor).second
        && next->peers.contains (descriptor.node_routing_id))
        refresh_channel_owners (*next);
    return publish_topology (std::move (next), {});
}

std::function<void ()>
service_topology_registry_t::forget_peer_on_lane (const std::vector<std::uint8_t> &node_routing_id,
                                                  const std::string &endpoint)
{
    const auto current = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    const auto found = current->expected_peers.find (node_routing_id);
    const auto ended = current->ended_admissions.find (node_routing_id);
    const auto active = current->peers.find (node_routing_id);
    if (found == current->expected_peers.end ()) {
        const bool ended_match = ended != current->ended_admissions.end ()
                                 && ended->second.peer.descriptor.advertised_endpoint == endpoint;
        const bool active_match = active != current->peers.end ()
                                  && active->second.descriptor.advertised_endpoint == endpoint;
        if (!ended_match && !active_match)
            return {};
    } else if (found->second.advertised_endpoint != endpoint) {
        return {};
    }
    auto next = std::make_shared<topology_state_t> (*current);
    if (next->expected_peers.erase (node_routing_id) && next->peers.contains (node_routing_id))
        refresh_channel_owners (*next);
    const auto seq = _receive_start_seq.load (std::memory_order_acquire);
    if (const auto next_ended = next->ended_admissions.find (node_routing_id);
        next_ended != next->ended_admissions.end ()
        && next_ended->second.peer.descriptor.advertised_endpoint == endpoint) {
        if (!next_ended->second.retired_after_receive_seq.has_value ()
            || seq < *next_ended->second.retired_after_receive_seq)
            next_ended->second.retired_after_receive_seq = seq;
    }
    if (const auto next_active = next->peers.find (node_routing_id);
        next_active != next->peers.end ()
        && next_active->second.descriptor.advertised_endpoint == endpoint) {
        next->withdrawn_admitted_lifecycles.insert_or_assign (
          node_routing_id, next_active->second.descriptor.lifecycle_generation);
    }
    return publish_topology (std::move (next), {});
}

bool service_topology_registry_t::retains_admission (std::span<const std::uint8_t> node_routing_id,
                                                     std::uint64_t lifecycle_generation) const
{
    const auto current = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    if (!current)
        return false;
    if (const auto it = current->peers.find (node_routing_id); it != current->peers.end ()) {
        if (it->second.ready
            && (lifecycle_generation == 0
                || it->second.descriptor.lifecycle_generation == lifecycle_generation))
            return true;
    }
    if (const auto ended = current->ended_admissions.find (node_routing_id);
        ended != current->ended_admissions.end ()) {
        return lifecycle_generation == 0
               || ended->second.peer.descriptor.lifecycle_generation == lifecycle_generation;
    }
    return false;
}

bool service_topology_registry_t::retire_ended_admission_on_lane (
  const std::vector<std::uint8_t> &node_routing_id, std::uint64_t lifecycle_generation)
{
    const auto current = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    const auto found = current->ended_admissions.find (node_routing_id);
    if (found == current->ended_admissions.end ())
        return false;
    if (lifecycle_generation != 0
        && found->second.peer.descriptor.lifecycle_generation != lifecycle_generation)
        return false;
    const auto seq = _receive_start_seq.load (std::memory_order_acquire);
    if (found->second.retired_after_receive_seq.has_value ()
        && *found->second.retired_after_receive_seq <= seq)
        return true;
    auto next = std::make_shared<topology_state_t> (*current);
    next->ended_admissions.at (node_routing_id).retired_after_receive_seq = seq;
    (void) publish_topology (std::move (next), {});
    return true;
}

std::pair<bool, std::function<void ()>>
service_topology_registry_t::retire_missing_manual_peer_admissions_on_lane ()
{
    if (!_channel_owners)
        return {false, {}};
    const auto current = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    if (current->ended_admissions.empty () && current->peers.empty ())
        return {false, {}};
    const auto seq = _receive_start_seq.load (std::memory_order_acquire);
    std::shared_ptr<topology_state_t> next;
    bool retired_ended = false;
    for (const auto &[rid, ended] : current->ended_admissions) {
        if (current->expected_peers.contains (rid))
            continue;
        const auto &d = ended.peer.descriptor;
        if (!_channel_owners->is_descriptor_missing_from_scan (d.mesh_name, rid,
                                                               d.lifecycle_generation))
            continue;
        if (ended.retired_after_receive_seq.has_value () && *ended.retired_after_receive_seq <= seq)
            continue;
        if (!next)
            next = std::make_shared<topology_state_t> (*current);
        next->ended_admissions.at (rid).retired_after_receive_seq = seq;
        retired_ended = true;
    }
    for (const auto &[rid, active] : current->peers) {
        if (!active.ready || current->expected_peers.contains (rid))
            continue;
        const auto &d = active.descriptor;
        if (!_channel_owners->is_descriptor_missing_from_scan (d.mesh_name, rid,
                                                               d.lifecycle_generation))
            continue;
        const auto existing = current->withdrawn_admitted_lifecycles.find (rid);
        if (existing != current->withdrawn_admitted_lifecycles.end ()
            && existing->second == d.lifecycle_generation)
            continue;
        if (!next)
            next = std::make_shared<topology_state_t> (*current);
        next->withdrawn_admitted_lifecycles.insert_or_assign (rid, d.lifecycle_generation);
    }
    if (!next)
        return {false, {}};
    return {retired_ended, publish_topology (std::move (next), {})};
}

std::function<void ()> service_topology_registry_t::retire_ended_admissions_at_endpoint_on_lane (
  const std::string &endpoint, const std::vector<std::uint8_t> &node_routing_id)
{
    const auto current = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    const auto seq = _receive_start_seq.load (std::memory_order_acquire);
    bool changed = false;
    auto next = std::make_shared<topology_state_t> (*current);
    for (auto &[rid, ended] : next->ended_admissions) {
        if ((!node_routing_id.empty () && rid != node_routing_id)
            || ended.peer.descriptor.advertised_endpoint != endpoint)
            continue;
        if (!ended.retired_after_receive_seq.has_value ()
            || seq < *ended.retired_after_receive_seq) {
            ended.retired_after_receive_seq = seq;
            changed = true;
        }
    }
    if (!changed)
        return {};
    return publish_topology (std::move (next), {});
}

void service_topology_registry_t::clear_retired_ended_admissions_on_empty_receive (
  std::uint64_t started_receive_seq)
{
    auto notify =
      _lane
        .run ([this, started_receive_seq] () -> std::function<void ()> {
            const auto current =
              std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
            bool removed = false;
            for (const auto &[_, ended] : current->ended_admissions) {
                if (ended.retired_after_receive_seq.has_value ()
                    && *ended.retired_after_receive_seq < started_receive_seq) {
                    removed = true;
                    break;
                }
            }
            if (!removed)
                return {};
            auto next = std::make_shared<topology_state_t> (*current);
            for (auto it = next->ended_admissions.begin (); it != next->ended_admissions.end ();) {
                if (it->second.retired_after_receive_seq.has_value ()
                    && *it->second.retired_after_receive_seq < started_receive_seq) {
                    it = next->ended_admissions.erase (it);
                } else {
                    ++it;
                }
            }
            return publish_topology (std::move (next), {});
        })
        .get ();
    if (notify)
        notify ();
}

std::optional<zlink::connection_attempt_t>
service_topology_registry_t::peer_observation_t::connection_attempt () const
{
    const auto found = std::find_if (attempts->begin (), attempts->end (),
                                     [&] (const auto &row) { return row.endpoint == endpoint; });
    return found == attempts->end () ? std::nullopt
                                     : std::optional<zlink::connection_attempt_t>{*found};
}

std::function<void ()> service_topology_registry_t::publish_connection_attempts_on_lane (
  std::vector<zlink::connection_attempt_t> attempts)
{
    auto next = std::make_shared<topology_state_t> (
      *std::atomic_load_explicit (_topology.get (), std::memory_order_acquire));
    next->attempts = std::move (attempts);
    return publish_topology (std::move (next), {});
}

void service_topology_registry_t::set_change_handler (std::function<void ()> handler)
{
    _lane.run ([&, this] { _change_handler = std::move (handler); }).get ();
}

service_node_descriptor_t service_topology_registry_t::local_descriptor () const
{
    auto topology = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    return topology->local;
}

service_topology_registry_t::monitoring_view_t
service_topology_registry_t::monitoring_snapshot_on_lane () const
{
    auto topology = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    return {{topology, &topology->local},
            {topology, &topology->peers},
            {topology, &topology->not_required}};
}

service_topology_registry_t::monitoring_view_t
service_topology_registry_t::monitoring_snapshot () const
{
    return _lane.run_sync_result ([this] { return monitoring_snapshot_on_lane (); });
}

task_t<service_topology_registry_t::monitoring_view_t>
service_topology_registry_t::monitoring_snapshot_async () const
{
    return _lane.run_task ([this] { return monitoring_snapshot_on_lane (); });
}

peer_admission_result_t
service_topology_registry_t::admit (service_node_descriptor_t descriptor,
                                    std::vector<std::uint8_t> connection_id,
                                    service_liveness_registry_t::clock_t::time_point now,
                                    protocol::service_command_t command)
{
    return admit_impl (std::move (descriptor), std::move (connection_id), nullptr, now, command);
}

peer_admission_result_t
service_topology_registry_t::admit (service_node_descriptor_t descriptor,
                                    std::vector<std::uint8_t> connection_id,
                                    const service_node_descriptor_t &expected_descriptor,
                                    service_liveness_registry_t::clock_t::time_point now,
                                    protocol::service_command_t command)
{
    return admit_impl (std::move (descriptor), std::move (connection_id), &expected_descriptor, now,
                       command);
}

peer_admission_result_t
service_topology_registry_t::admit_impl (service_node_descriptor_t descriptor,
                                         std::vector<std::uint8_t> connection_id,
                                         const service_node_descriptor_t *expected_descriptor,
                                         service_liveness_registry_t::clock_t::time_point now,
                                         protocol::service_command_t command)
{
    if (!valid_descriptor (descriptor) || connection_id.empty ()) {
        return peer_admission_result_t::invalid_descriptor;
    }
    const auto result =
      _lane
        .run ([&, this] {
            return admit_on_lane (std::move (descriptor), std::move (connection_id),
                                  expected_descriptor, now, command);
        })
        .get ();
    if (result.second)
        result.second ();
    return result.first;
}

std::pair<peer_admission_result_t, std::function<void ()>>
service_topology_registry_t::admit_on_lane (service_node_descriptor_t descriptor,
                                            std::vector<std::uint8_t> connection_id,
                                            const service_node_descriptor_t *expected_descriptor,
                                            service_liveness_registry_t::clock_t::time_point now,
                                            protocol::service_command_t command)
{
    if (!valid_descriptor (descriptor) || connection_id.empty ())
        return {peer_admission_result_t::invalid_descriptor, {}};
    const auto topology = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    if (descriptor.mesh_name != topology->local.mesh_name) {
        return std::pair{peer_admission_result_t::mesh_mismatch, std::function<void ()>{}};
    }
    if (descriptor.node_routing_id == topology->local.node_routing_id) {
        return std::pair{peer_admission_result_t::invalid_descriptor, std::function<void ()>{}};
    }
    if (expected_descriptor != nullptr
        && !discovery_expectation_matches (*expected_descriptor, descriptor)) {
        return std::pair{peer_admission_result_t::stale_descriptor, std::function<void ()>{}};
    }
    const auto admitted = topology->peers.find (descriptor.node_routing_id);
    const auto not_required = topology->not_required.find (descriptor.node_routing_id);
    const auto *current = admitted != topology->peers.end () ? &admitted->second.descriptor
                          : not_required != topology->not_required.end () ? &not_required->second
                                                                          : nullptr;
    if ((current == nullptr || descriptor.lifecycle_generation != current->lifecycle_generation)
        && (command == protocol::service_command_t::kUpdate
            || (current != nullptr && expected_descriptor == nullptr))) {
        return std::pair{peer_admission_result_t::stale_descriptor, std::function<void ()>{}};
    }
    if (current != nullptr && descriptor.lifecycle_generation == current->lifecycle_generation
        && (descriptor.descriptor_revision < current->descriptor_revision
            || (descriptor.descriptor_revision == current->descriptor_revision
                && *current != descriptor)
            || (descriptor.descriptor_revision > current->descriptor_revision
                && !immutable_fields_match (*current, descriptor)))) {
        return std::pair{peer_admission_result_t::stale_descriptor, std::function<void ()>{}};
    }
    if (route_mesh_connection_not_required (topology->local, descriptor)) {
        auto next = std::make_shared<topology_state_t> (*topology);
        auto key = descriptor.node_routing_id;
        next->peers.erase (key);
        next->ended_admissions.erase (key);
        next->withdrawn_admitted_lifecycles.erase (key);
        next->not_required.insert_or_assign (std::move (key), std::move (descriptor));
        ++_topology_version;
        auto changed = publish_topology (std::move (next), _change_handler);
        rebuild_channel_selections ();
        return std::pair{peer_admission_result_t::not_required, std::move (changed)};
    }

    service_liveness_registry_t::connection_t connection =
      admitted != topology->peers.end () && admitted->second.connection_id == connection_id
        ? admitted->second.liveness
        : nullptr;
    if (_liveness_owner) {
        if (!connection)
            connection =
              _liveness_owner->admit_owned (descriptor.node_routing_id, connection_id, now);
        (void) _liveness_owner->received_owned (*connection, now);
    }
    const bool ready =
      command == protocol::service_command_t::kAdmit
      || (admitted != topology->peers.end () && admitted->second.connection_id == connection_id
          && admitted->second.ready);
    const bool same_admission = admitted != topology->peers.end ()
                                && admitted->second.connection_id == connection_id
                                && admitted->second.descriptor == descriptor;
    if (same_admission && admitted->second.ready == ready) {
        return std::pair{peer_admission_result_t::duplicate_connection, std::function<void ()>{}};
    }

    auto next = std::make_shared<topology_state_t> (*topology);
    next->not_required.erase (descriptor.node_routing_id);
    auto key = descriptor.node_routing_id;
    const auto ended = next->ended_admissions.find (key);
    if (ended != next->ended_admissions.end ()
        && (ready
            || ended->second.peer.descriptor.lifecycle_generation
                 != descriptor.lifecycle_generation))
        next->ended_admissions.erase (ended);
    if (ready)
        next->withdrawn_admitted_lifecycles.erase (key);
    ++_topology_version;
    const auto admission_epoch =
      same_admission ? admitted->second.admission_epoch : _topology_version;
    next->peers.insert_or_assign (std::move (key),
                                  admitted_peer_t{std::move (descriptor), std::move (connection_id),
                                                  admission_epoch, ready, std::move (connection)});
    auto changed = publish_topology (std::move (next), _change_handler);
    rebuild_channel_selections ();
    return std::pair{same_admission ? peer_admission_result_t::duplicate_connection
                                    : peer_admission_result_t::admitted,
                     std::move (changed)};
}


bool service_topology_registry_t::disconnect (const std::vector<std::uint8_t> &node_routing_id,
                                              const std::vector<std::uint8_t> &connection_id)
{
    auto changed =
      _lane.run ([&, this] { return disconnect_on_lane (node_routing_id, connection_id); }).get ();
    if (changed.second)
        changed.second ();
    return changed.first;
}

std::pair<bool, std::function<void ()>>
service_topology_registry_t::disconnect_on_lane (const std::vector<std::uint8_t> &node_routing_id,
                                                 const std::vector<std::uint8_t> &connection_id,
                                                 peer_disconnect_t reason)
{
    const auto topology = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    std::function<void ()> changed;
    const auto found = topology->peers.find (node_routing_id);
    if (found == topology->peers.end () || found->second.connection_id != connection_id) {
        return std::pair{false, std::move (changed)};
    }
    auto next = std::make_shared<topology_state_t> (*topology);
    auto ended = next->peers.extract (node_routing_id);
    std::optional<std::uint64_t> withdrawn_lifecycle;
    if (const auto withdrawn = next->withdrawn_admitted_lifecycles.find (node_routing_id);
        withdrawn != next->withdrawn_admitted_lifecycles.end ()) {
        withdrawn_lifecycle = withdrawn->second;
        next->withdrawn_admitted_lifecycles.erase (withdrawn);
    }
    if (reason == peer_disconnect_t::removal) {
        next->ended_admissions.erase (node_routing_id);
    } else if (ended.mapped ().ready) {
        const auto expected = topology->expected_peers.find (node_routing_id);
        if (expected == topology->expected_peers.end ()
            || expected->second.lifecycle_generation == 0
            || expected->second.lifecycle_generation
                 == ended.mapped ().descriptor.lifecycle_generation) {
            ended.mapped ().liveness.reset ();
            std::optional<std::uint64_t> retired_at;
            if (withdrawn_lifecycle
                && *withdrawn_lifecycle == ended.mapped ().descriptor.lifecycle_generation)
                retired_at = _receive_start_seq.load (std::memory_order_acquire);
            next->ended_admissions.insert_or_assign (
              node_routing_id, ended_admission_t{std::move (ended.mapped ()), retired_at});
        }
    }
    ++_topology_version;
    changed = publish_topology (std::move (next), _change_handler);
    rebuild_channel_selections ();
    return std::pair{true, std::move (changed)};
}


std::vector<admitted_peer_t> service_topology_registry_t::peers () const
{
    return _lane.run_checked ([this] { return peers_on_lane (); }).get ();
}

std::vector<service_node_descriptor_t> service_topology_registry_t::not_required_peers () const
{
    return _lane.run_checked ([this] { return not_required_peers_on_lane (); }).get ();
}

std::vector<admitted_peer_t> service_topology_registry_t::peers_on_lane () const
{
    std::vector<admitted_peer_t> result;
    const auto topology = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    result.reserve (topology->peers.size ());
    for (const auto &[_, peer] : topology->peers)
        result.push_back (peer);
    return result;
}

std::vector<service_node_descriptor_t>
service_topology_registry_t::not_required_peers_on_lane () const
{
    std::vector<service_node_descriptor_t> result;
    const auto topology = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    result.reserve (topology->not_required.size ());
    for (const auto &[_, descriptor] : topology->not_required)
        result.push_back (descriptor);
    return result;
}

std::shared_ptr<const admitted_peer_t>
service_topology_registry_t::peer (std::span<const std::uint8_t> node_routing_id) const
{
    auto topology = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    const auto found = topology->peers.find (node_routing_id);
    if (found == topology->peers.end ())
        return nullptr;
    return std::shared_ptr<const admitted_peer_t> (std::move (topology), &found->second);
}

std::shared_ptr<const admitted_peer_t>
service_topology_registry_t::claim_ingress_peer (std::span<const std::uint8_t> node_routing_id,
                                                 std::uint64_t route_generation,
                                                 bool application) const
{
    auto topology = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    const auto current = topology->peers.find (node_routing_id);
    if (current != topology->peers.end ()
        && detail::backend::is_route_connection (current->second.connection_id, route_generation))
        return {std::move (topology), &current->second};
    if (application) {
        const auto ended = topology->ended_admissions.find (node_routing_id);
        if (ended != topology->ended_admissions.end ()
            && detail::backend::is_route_connection (ended->second.peer.connection_id,
                                                     route_generation))
            return {std::move (topology), &ended->second.peer};
    }
    return nullptr;
}

void service_topology_registry_t::materialize_selection_state (selection_state_t &state)
{
    if (!state.precomputed)
        return;
    std::vector<std::size_t> selected_counts (state.ordered_node_ids.size (), 0);
    for (std::size_t step = 0; step < state.precomputed_cursor; ++step)
        ++selected_counts[state.precomputed_schedule[step]];
    const auto total_selections = static_cast<std::int64_t> (state.precomputed_cursor);
    for (std::size_t index = 0; index < state.ordered_node_ids.size (); ++index) {
        const auto weight = static_cast<std::int64_t> (state.ordered_weights[index]);
        state.cumulative[state.ordered_node_ids[index].first] =
          state.precomputed_initial_cumulative[index] + total_selections * weight
          - static_cast<std::int64_t> (selected_counts[index])
              * static_cast<std::int64_t> (state.total_weight);
    }
    state.precomputed = false;
    state.precomputed_initial_cumulative.clear ();
    state.precomputed_schedule.clear ();
    state.precomputed_cursor = 0;
    state.precomputed_cycle_start = 0;
}

void service_topology_registry_t::rebuild_selection_schedule (selection_state_t &state)
{
    state.precomputed = false;
    state.precomputed_initial_cumulative.clear ();
    state.precomputed_schedule.clear ();
    state.precomputed_cursor = 0;
    state.precomputed_cycle_start = 0;
    if (state.ordered_node_ids.empty () || state.total_weight == 0
        || state.total_weight
             > static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ()))
        return;

    std::vector<std::int64_t> initial;
    initial.reserve (state.ordered_node_ids.size ());
    for (const auto &node_id : state.ordered_node_ids)
        initial.push_back (state.cumulative[node_id.first]);
    const auto select_index = [&] (const std::vector<std::int64_t> &credits) {
        std::optional<std::size_t> selected;
        for (std::size_t index = 0; index < credits.size (); ++index) {
            const auto candidate_credit =
              credits[index] + static_cast<std::int64_t> (state.ordered_weights[index]);
            if (!selected
                || candidate_credit
                     > credits[*selected]
                         + static_cast<std::int64_t> (state.ordered_weights[*selected])
                || (candidate_credit
                      == credits[*selected]
                           + static_cast<std::int64_t> (state.ordered_weights[*selected])
                    && state.ordered_node_ids[index].first
                         < state.ordered_node_ids[*selected].first)) {
                selected = index;
            }
        }
        return selected;
    };

    const auto apply_selection = [&] (std::vector<std::int64_t> &credits, std::size_t selected) {
        for (std::size_t index = 0; index < credits.size (); ++index)
            credits[index] += static_cast<std::int64_t> (state.ordered_weights[index]);
        credits[selected] -= static_cast<std::int64_t> (state.total_weight);
    };

    std::vector<std::size_t> schedule;
    std::size_t cycle_start = 0;
    if (!client_server::precompute_weighted_schedule (initial, schedule, cycle_start, select_index,
                                                      apply_selection))
        return;
    state.precomputed = true;
    state.precomputed_initial_cumulative = initial;
    state.precomputed_cycle_start = cycle_start;
    state.precomputed_schedule = std::move (schedule);
}

void service_topology_registry_t::bind_channel_owners (std::shared_ptr<peer_owner_tracker_t> owners)
{
    _lane
      .run ([this, owners = std::move (owners)] {
          const auto topology =
            std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
          if (_channel_owners && _channel_owners != owners && topology
              && !topology->local.mesh_name.empty ()) {
              _channel_owners->unbind_route_retention (topology->local.mesh_name);
          }
          _channel_owners = owners;
          if (_channel_owners && topology && !topology->local.mesh_name.empty ()) {
              std::weak_ptr<std::shared_ptr<const topology_state_t>> weak_topology = _topology;
              _channel_owners->bind_route_retention (
                topology->local.mesh_name,
                [weak_topology] (const std::vector<std::uint8_t> &rid, std::uint64_t generation) {
                    const auto publication = weak_topology.lock ();
                    if (!publication)
                        return false;
                    const auto current =
                      std::atomic_load_explicit (publication.get (), std::memory_order_acquire);
                    if (!current)
                        return false;
                    if (const auto it = current->peers.find (rid); it != current->peers.end ()) {
                        if (it->second.ready
                            && (generation == 0
                                || it->second.descriptor.lifecycle_generation == generation))
                            return true;
                    }
                    if (const auto ended = current->ended_admissions.find (rid);
                        ended != current->ended_admissions.end ()) {
                        return generation == 0
                               || ended->second.peer.descriptor.lifecycle_generation == generation;
                    }
                    return false;
                });
          }
          refresh_channel_owners (*topology);
      })
      .get ();
}

void service_topology_registry_t::refresh_channel_owners (const topology_state_t &topology)
{
    for (auto &[_, state] : _selection_state) {
        state.exclusions.clear ();
        state.exclusions.reserve (state.ordered_node_ids.size ());
        for (const auto &target : state.ordered_node_ids) {
            const auto &id = target.first;
            if (!_channel_owners) {
                state.exclusions.emplace_back ();
                continue;
            }
            const auto &d = topology.peers.at (id).descriptor;
            const bool check_missing = topology.expected_peers.contains (id);
            state.exclusions.push_back (_channel_owners->channel_exclusion (
              d.mesh_name, id, d.lifecycle_generation, check_missing));
        }
    }
}

void service_topology_registry_t::rebuild_channel_selections ()
{
    const auto topology = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    std::set<std::string> channel_names;
    for (const auto &[_, peer] : topology->peers) {
        for (const auto &channel : peer.descriptor.channels)
            channel_names.insert (channel.name);
    }

    for (auto state = _selection_state.begin (); state != _selection_state.end ();) {
        if (!channel_names.contains (state->first))
            state = _selection_state.erase (state);
        else
            ++state;
    }

    for (const auto &channel_name : channel_names) {
        auto &state = _selection_state[channel_name];
        materialize_selection_state (state);
        state.weights.clear ();
        state.total_weight = 0;
        bool all_draining = true;
        for (const auto &[node_id, peer] : topology->peers) {
            const auto *channel = find_service_channel (peer.descriptor, channel_name);
            if (channel == nullptr)
                continue;
            all_draining &= peer.descriptor.state == service_node_state_t::draining;
            if (!peer.ready || !selectable (peer.descriptor, channel_name))
                continue;
            const auto weight = static_cast<std::uint64_t> (channel->weight);
            if (state.total_weight > std::numeric_limits<std::uint64_t>::max () - weight)
                throw std::overflow_error ("RouteMesh selection weight total is exhausted");
            state.weights.insert_or_assign (node_id, weight);
            state.total_weight += weight;
        }
        state.unavailable_reason = all_draining ? "draining" : "not_ready";
        for (auto current = state.cumulative.begin (); current != state.cumulative.end ();) {
            if (!state.weights.contains (current->first))
                current = state.cumulative.erase (current);
            else
                ++current;
        }
        state.ordered_node_ids.clear ();
        state.ordered_weights.clear ();
        state.ordered_node_ids.reserve (state.weights.size ());
        state.ordered_weights.reserve (state.weights.size ());
        for (const auto &[node_id, weight] : state.weights) {
            state.ordered_node_ids.emplace_back (node_id, topology->peers.at (node_id).liveness);
            state.ordered_weights.push_back (weight);
        }
        rebuild_selection_schedule (state);
    }
    refresh_channel_owners (*topology);
}

result_t<std::vector<std::uint8_t>>
service_topology_registry_t::select (const std::string &channel_name,
                                     service_liveness_registry_t::connection_t *admission)
{
    if (channel_name.empty ()) {
        return result_t<std::vector<std::uint8_t>>::failure (
          framework_error_kind_t::not_found, "RouteMesh has no ready channel target snapshot");
    }
    return _lane
      .run ([&, this] () -> result_t<std::vector<std::uint8_t>> {
          const auto found = _selection_state.find (channel_name);
          if (found == _selection_state.end ()) {
              record_selection_failure (channel_name);
              return result_t<std::vector<std::uint8_t>>::failure (
                framework_error_kind_t::not_found,
                "RouteMesh has no ready channel target snapshot");
          }
          auto &state = found->second;

          if (state.precomputed) {
              // Keep the weighted cycle intact. One pass also covers any nonrepeating prefix.
              for (auto left = state.precomputed_schedule.size (); left != 0; --left) {
                  const auto index = state.precomputed_schedule[state.precomputed_cursor++];
                  if (state.precomputed_cursor == state.precomputed_schedule.size ())
                      state.precomputed_cursor = state.precomputed_cycle_start;
                  if (!state.eligible (index))
                      continue;
                  const auto &target = state.ordered_node_ids[index];
                  if (admission)
                      *admission = target.second;
                  return result_t<std::vector<std::uint8_t>>::success (target.first);
              }
              record_selection_failure (channel_name);
              return result_t<std::vector<std::uint8_t>>::failure (
                framework_error_kind_t::unavailable, "RouteMesh has no selectable channel member");
          }

          const auto topology =
            std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
          std::uint64_t eligible_weight = 0;
          const admitted_peer_t *selected = nullptr;
          std::int64_t selected_cumulative = std::numeric_limits<std::int64_t>::min ();
          for (std::size_t index = 0; index < state.ordered_node_ids.size (); ++index) {
              if (!state.eligible (index))
                  continue;
              const auto &node_id = state.ordered_node_ids[index].first;
              const auto weight = state.ordered_weights[index];
              const auto peer = topology->peers.find (node_id);
              eligible_weight += weight;
              auto &cumulative = state.cumulative[node_id];
              if (cumulative > std::numeric_limits<std::int64_t>::max ()
                                 - static_cast<std::int64_t> (weight)) {
                  throw std::overflow_error ("RouteMesh selection cumulative value is exhausted");
              }
              cumulative += static_cast<std::int64_t> (weight);
              if (selected == nullptr || cumulative > selected_cumulative
                  || (cumulative == selected_cumulative
                      && node_id < selected->descriptor.node_routing_id)) {
                  selected = &peer->second;
                  selected_cumulative = cumulative;
              }
          }
          if (selected == nullptr) {
              record_selection_failure (channel_name);
              const bool has_ready_target =
                std::any_of (topology->peers.begin (), topology->peers.end (),
                             [&channel_name] (const auto &entry) {
                                 const auto &descriptor = entry.second.descriptor;
                                 if (descriptor.state != service_node_state_t::serving
                                     && descriptor.state != service_node_state_t::draining
                                     && descriptor.state != service_node_state_t::retiring)
                                     return false;
                                 return find_service_channel (descriptor, channel_name) != nullptr;
                             });
              return result_t<std::vector<std::uint8_t>>::failure (
                has_ready_target ? framework_error_kind_t::unavailable
                                 : framework_error_kind_t::not_found,
                "RouteMesh has no selectable channel member");
          }

          auto &selected_value = state.cumulative[selected->descriptor.node_routing_id];
          selected_value -= static_cast<std::int64_t> (eligible_weight);
          if (admission)
              *admission = selected->liveness;
          return result_t<std::vector<std::uint8_t>>::success (
            selected->descriptor.node_routing_id);
      })
      .get ();
}

void service_topology_registry_t::record_selection_failure (
  const std::string &channel_name) const noexcept
{
    if (!_selection_failures)
        return;
    // Labels come only from startup registrations; arbitrary requested names
    // and per-peer identities cannot create metric series.
    if (!std::binary_search (_metric_channel_names.begin (), _metric_channel_names.end (),
                             channel_name))
        return;
    const auto found = _selection_state.find (channel_name);
    const auto topology = std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
    const char *reason = topology->local.state == service_node_state_t::draining ? "draining"
                         : found == _selection_state.end ()                      ? "no_member"
                                                            : found->second.unavailable_reason;
    _selection_failures->Add (
      1, {{"mesh_name", opentelemetry::nostd::string_view (topology->local.mesh_name.data (),
                                                           topology->local.mesh_name.size ())},
          {"channel_name",
           opentelemetry::nostd::string_view (channel_name.data (), channel_name.size ())},
          {"reason", reason}});
}

void service_topology_registry_t::observe_channel_metrics (
  opentelemetry::metrics::ObserverResult result, bool closed) const
{
    auto observer = opentelemetry::nostd::get<
      opentelemetry::nostd::shared_ptr<opentelemetry::metrics::ObserverResultT<double>>> (result);
    _lane
      .run ([&] {
          const auto topology =
            std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
          // Selection already maintains the bounded member aggregates. No
          // application object, mailbox or Location Store traversal is needed.
          for (const auto &channel : _metric_channel_names) {
              const auto found = _selection_state.find (channel);
              const auto count =
                closed || found == _selection_state.end () ? 0 : found->second.weights.size ();
              observer->Observe (
                static_cast<double> (count),
                {{"mesh_name", topology->local.mesh_name}, {"channel_name", channel}});
          }
      })
      .get ();
}

std::vector<admitted_peer_t>
service_topology_registry_t::multicast_targets (const std::string &channel_name) const
{
    if (channel_name.empty ())
        return {};
    return _lane
      .run ([&, this] {
          const auto topology =
            std::atomic_load_explicit (_topology.get (), std::memory_order_acquire);
          std::vector<admitted_peer_t> result;
          const auto found = _selection_state.find (channel_name);
          if (found == _selection_state.end ())
              return result;
          const auto &state = found->second;
          result.reserve (state.ordered_node_ids.size ());
          for (std::size_t index = 0; index < state.ordered_node_ids.size (); ++index) {
              if (state.eligible (index))
                  result.push_back (topology->peers.at (state.ordered_node_ids[index].first));
          }
          return result;
      })
      .get ();
}

} // namespace zlink::framework::runtime::mesh
