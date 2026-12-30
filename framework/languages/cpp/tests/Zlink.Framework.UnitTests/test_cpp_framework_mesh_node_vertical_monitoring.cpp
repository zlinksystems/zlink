/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/owner_lease_options.hpp"
#include "../support/in_memory_location_repository_test_access.hpp"
#include "../support/mesh_node_vertical_cases.hpp"
#include "../support/allocation_counter.hpp"
#include <zlink.hpp>
#include <atomic>
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/execution/infrastructure_wait_guard.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/route_mesh_runtime_options_service.hpp"
#include "runtime/mesh/route_mesh_runtime_service.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "../support/loopback_tcp_endpoint.hpp"
#include <algorithm>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <latch>
#include <iostream>
#include <map>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>
#include "../support/mesh_node_vertical_location_store_fixture.hpp"
#include "../support/mesh_node_vertical_transport_fixture.hpp"

#include "../support/host_lifecycle_remote_create_spot.hpp"
#include "../support/host_lifecycle_wait.hpp"
#include "../support/route_mesh_runtime_service_test_access.hpp"
#include "../support/spot_node_runtime_test_access.hpp"

using namespace framework_mesh_node_vertical_fixture;

using namespace std::chrono_literals;

namespace
{
using monitoring_actor_t = zlink::framework::test::host_lifecycle::configuration_actor_t;

class monitoring_spot_t final : public zlink::framework::spot_t<monitoring_actor_t>
{
  public:
    explicit monitoring_spot_t (zlink::framework::spot_context_t context) :
        _context (std::move (context))
    {
    }

    zlink::framework::spot_context_t &context () noexcept override { return _context; }
    const zlink::framework::spot_context_t &context () const noexcept override { return _context; }
    void configure () override {}
    zlink::framework::task_t<zlink::framework::spot_actor_join_result_t>
    on_actor_join (std::string_view, const zlink::framework::message_t &) override
    {
        co_return zlink::framework::spot_actor_join_result_t::accept ();
    }
    zlink::framework::task_t<void> on_actor_joined (monitoring_actor_t &) override { co_return; }
    zlink::framework::task_t<void> on_leave_actor (monitoring_actor_t &) override { co_return; }

  private:
    zlink::framework::spot_context_t _context;
};

template <typename T>
concept exposes_descriptor_revision = requires (const T &value) { value.descriptor_revision; };

template <typename T>
concept exposes_endpoint = requires (const T &value) { value.endpoint; };

static_assert (!exposes_descriptor_revision<zlink::framework::mesh_node_snapshot_t>);

static_assert (!exposes_endpoint<zlink::framework::mesh_node_snapshot_t>);

static_assert (!exposes_descriptor_revision<zlink::framework::mesh_peer_snapshot_t>);

static_assert (!exposes_endpoint<zlink::framework::mesh_peer_snapshot_t>);
} // namespace

namespace framework_mesh_node_vertical_tests
{
void verify_location_polling_interval ()
{
    namespace fw = zlink::framework;
    auto registration = make_node ("tcp://127.0.0.1:0", "observe-initial-weight");
    registration->placement_weight = 100;
    registration->object_role = fw::object_role_t::client;
    registration->channels.clear ();
    auto node = std::make_shared<fw::detail::mesh_node_runtime_t> (registration);
    node->start ().result ().value ();
    monitoring_mesh_store_t monitoring_store;
    using access = fw::runtime::route_mesh_runtime_service_test_access_t;
    fw::runtime::live_location_reader_t reader (monitoring_store);
    constexpr auto interval = 700ms;
    fw::runtime::route_mesh_runtime_service_t runtime ({node}, nullptr, &monitoring_store, {}, {},
                                                       &reader, interval);
    fw::runtime::route_mesh_runtime_service_t standalone ({node}, nullptr, &monitoring_store, {},
                                                          {}, nullptr, interval);
    for (auto *monitor : {&runtime, &standalone}) {
        monitoring_store.lists = 0;
        monitoring_store.listing_fails = false;
        monitoring_store.set_remote (std::nullopt);
        fw::mesh_node_descriptor_t remote;
        remote.rid = zlink::routing_id_t::from ("observed-peer");
        remote.mesh_name = "vertical-mesh";
        remote.state = fw::framework_runtime_state_t::serving;
        remote.object_role = fw::object_role_t::server;
        using clock_access = fw::runtime::in_memory_location_repository_test_access_t;
        const auto started = std::chrono::system_clock::now ();
        clock_access::set_store_time (monitoring_store, started);
        const auto owner =
          std::get<fw::owner_lease_claimed_t> (
            monitoring_store.claim_owner_lease ("observed-owner", 1h).result ().value ())
            .token;
        remote.owner_id = owner.owner_id;
        remote.lease_generation = owner.lease_generation;
        remote.channel_weights["events"] = 100;
        auto now = std::chrono::steady_clock::time_point{};
        const auto refresh = [&] {
            if (now.time_since_epoch () == 100ms)
                monitoring_store.set_remote (remote);
            if (now.time_since_epoch () == 2 * interval) {
                clock_access::set_store_time (monitoring_store, started + 1h);
                monitoring_store.listing_fails = true;
            }
            if (monitor == &runtime && now.time_since_epoch () % interval == 0ms) {
                auto scan = reader.poll_mesh_sources ("vertical-mesh");
                assert (static_cast<bool> (scan.result ()) != monitoring_store.listing_fails);
            }
            access::poll_descriptors (*monitor, "vertical-mesh", now);
            assert (monitoring_store.lists == 1 + now.time_since_epoch () / interval);
            auto status = monitor->snapshot ("vertical-mesh");
            const auto visible = std::ranges::any_of (
              status->peers, [&] (const auto &peer) { return peer.node_rid == remote.rid; });
            assert (visible == (now.time_since_epoch () >= interval));
            if (visible)
                assert (status->state == fw::topology_state_t::degraded);
        };
        refresh ();
        access::pump_management ([&] { return now; }, refresh,
                                 [&] (auto due) {
                                     now = due;
                                     return now.time_since_epoch () <= 2 * interval;
                                 });
        assert (monitoring_store.lists == 3);
        if (monitor == &runtime) {
            monitoring_store.listing_fails = false;
            reader.poll_mesh_sources ("vertical-mesh").result ().value ();
            access::poll_descriptors (*monitor, "vertical-mesh", now);
            const auto status = monitor->snapshot ("vertical-mesh");
            assert (status->peers.empty ());
            assert (status->state == fw::topology_state_t::ready);
            assert (monitoring_store.lists == 4);

            auto &topology = node->native_node ().transport ().topology ();
            auto peer = topology.local_descriptor ();
            peer.node_routing_id = remote.rid.to_bytes ();
            peer.advertised_endpoint = "tcp://127.0.0.1:12345";
            peer.object_role = fw::runtime::mesh::service_object_role_t::server;
            assert (topology.admit (peer, peer.node_routing_id)
                    == fw::runtime::mesh::peer_admission_result_t::admitted);
            assert (monitor->snapshot ("vertical-mesh")->ready_peer_count == 1);
            assert (topology.disconnect (peer.node_routing_id, peer.node_routing_id));
            assert (monitor->snapshot ("vertical-mesh")->peers.empty ());
            assert (monitoring_store.lists == 4);
        }
    }
    node->stop ();
}

void verify_observation_starts_with_weight_changed_before_subscription ()
{
    namespace fw = zlink::framework;
    auto registration = make_node ("tcp://127.0.0.1:0", "observe-initial-weight");
    registration->placement_weight = 100;
    auto node = std::make_shared<fw::detail::mesh_node_runtime_t> (registration);
    node->start ().result ().value ();
    monitoring_mesh_store_t monitoring_store;
    fw::runtime::route_mesh_runtime_service_t runtime ({node}, nullptr, &monitoring_store);
    runtime.start ();
    fw::runtime::route_mesh_runtime_options_service_t runtime_options ({node});
    std::mutex event_mutex;
    std::condition_variable event_ready;
    std::vector<fw::observed_status_t<fw::mesh_node_snapshot_t>> received;
    const auto on_status = [&] (const auto &observed) {
        {
            std::lock_guard lock (event_mutex);
            received.push_back (observed);
        }
        event_ready.notify_one ();
    };
    auto before_subscription = runtime.observe ("vertical-mesh", 1, on_status);
    {
        std::unique_lock lock (event_mutex);
        assert (event_ready.wait_for (lock, 2s, [&] {
            return !received.empty () && received.back ().status.placement.is_available;
        }));
    }
    runtime_options.mesh ("vertical-mesh").placement_weight (0);
    {
        std::unique_lock lock (event_mutex);
        assert (event_ready.wait_for (lock, 2s, [&] {
            return !received.empty () && !received.back ().status.placement.is_available;
        }));
    }
    before_subscription->close ();
    received.clear ();

    auto observation = runtime.observe ("vertical-mesh", 1, on_status);
    {
        std::unique_lock lock (event_mutex);
        assert (event_ready.wait_for (lock, 2s, [&] { return !received.empty (); }));
        const auto &observed = received.front ();
        assert (!observed.status.placement.is_available);
        assert (observed.status.placement.unavailable_reason
                == fw::topology_reason_t::capacity_exceeded);
        assert (observed.loss.coalesced_count == 0);
        assert (observed.loss.discarded_terminal_count == 0);
    }
    observation->close ();
    runtime.stop ();
    node->stop ();
}

void verify_unchanged_snapshot_allocations ()
{
    namespace fw = zlink::framework;
    namespace mesh = fw::runtime::mesh;
    using access = fw::runtime::route_mesh_runtime_service_test_access_t;
    using fw::tests::measure_allocations;
    constexpr std::size_t queries = 32;
    // The unchanged projection uses 144 B per query in the common cases. Leave
    // room for channel scratch storage and allocator metadata at 64 channels.
    constexpr std::size_t allocation_limit = 1024;
    // Peer and location count changes should not add per-peer allocations.
    // 128 B accommodates fixed measurement and allocator metadata variance.
    constexpr std::size_t growth_limit = 128;
    const std::string mesh_name = "vertical-mesh";

    const auto measure = [&] (int peer_count, int channel_count,
                              std::optional<int> location_only_count = std::nullopt) {
        auto registration = make_node ("tcp://127.0.0.1:0", "allocation-local");
        registration->channels.clear ();
        for (int i = 0; i < channel_count; ++i)
            registration->channels.emplace (
              "allocation-channel-" + std::to_string (i),
              fw::detail::mesh_channel_registration_t{100, {}, true, true});
        auto node = std::make_shared<fw::detail::mesh_node_runtime_t> (registration);
        node->start ().result ().value ();
        monitoring_mesh_store_t store;
        fw::runtime::route_mesh_runtime_service_t runtime ({node}, nullptr,
                                                           location_only_count ? &store : nullptr);
        auto &topology = node->native_node ().transport ().topology ();
        auto peer = topology.local_descriptor ();
        std::vector<fw::mesh_node_descriptor_t> locations;
        for (int i = 0; i < peer_count; ++i) {
            peer.node_routing_id =
              zlink::routing_id_t::from ("allocation-peer-" + std::to_string (i)).to_bytes ();
            peer.advertised_endpoint = "tcp://127.0.0.1:" + std::to_string (10000 + i);
            assert (topology.admit (peer, peer.node_routing_id)
                    == mesh::peer_admission_result_t::admitted);
            if (location_only_count) {
                fw::mesh_node_descriptor_t location;
                location.mesh_name = mesh_name;
                location.rid = zlink::routing_id_t::from (peer.node_routing_id);
                location.lifecycle_generation = peer.lifecycle_generation;
                location.state = fw::framework_runtime_state_t::serving;
                location.object_role = fw::object_role_t::server;
                for (const auto &channel : peer.channels)
                    location.channel_weights.emplace (channel.name, channel.weight);
                if (!location.channel_weights.empty ())
                    location.channel_weights.begin ()->second = 0;
                locations.push_back (std::move (location));
            }
        }
        if (location_only_count) {
            for (int i = 0; i < *location_only_count; ++i) {
                auto location = locations.front ();
                location.rid = zlink::routing_id_t::from ("location-only-" + std::to_string (i));
                locations.push_back (std::move (location));
            }
            store.set_remotes (std::move (locations));
            runtime.start ();
        }
        const auto query = [&] {
            access::inspect_projection (runtime, mesh_name, [&] (const auto &value) {
                assert (
                  value.peers.size ()
                  == static_cast<std::size_t> (peer_count + location_only_count.value_or (0)));
                assert (value.ready_peer_count == static_cast<std::uint32_t> (peer_count));
                assert (value.channels.size () == static_cast<std::size_t> (channel_count));
                if (location_only_count) {
                    for (std::size_t i = 0; i < value.channels.size (); ++i) {
                        assert (value.channels[i].ready_target_count
                                == static_cast<unsigned> (i == 0 ? 1 : peer_count + 1));
                    }
                }
            });
        };
        const auto cold = location_only_count ? 0 : measure_allocations (query).bytes;
        const auto published = runtime.snapshot (mesh_name);
        query ();
        const auto projection = measure_allocations ([&] {
                                    for (std::size_t i = 0; i < queries; ++i)
                                        query ();
                                }).bytes
                                / queries;
        // The query boundary also reads the existing local activation inventory.
        // Measure that owner separately so the absolute cap covers mesh projection,
        // while the growth assertions below still use the full query boundary.
        const auto activation_inventory = measure_allocations ([&] {
                                              for (std::size_t i = 0; i < queries; ++i) {
                                                  assert (node->active_actor_count () == 0);
                                                  assert (node->active_spot_count () == 0);
                                              }
                                          }).bytes
                                          / queries;
        const auto public_query = measure_allocations ([&] {
                                      for (std::size_t i = 0; i < queries; ++i) {
                                          const auto value = runtime.snapshot (mesh_name);
                                          assert (value->sequence == published->sequence);
                                          assert (value->observed_at == published->observed_at);
                                      }
                                  }).bytes
                                  / queries;
        assert (projection >= activation_inventory);
        const auto projection_bytes = projection - activation_inventory;
        if (location_only_count)
            std::fprintf (stderr, "%d location-only peers, %d location descriptors\n",
                          *location_only_count, peer_count + *location_only_count);
        std::fprintf (stderr,
                      "%d peers, %d channels: query_projection=%zu activation_inventory=%zu "
                      "projection=%zu public=%zu B/call\n",
                      peer_count, channel_count, projection, activation_inventory, projection_bytes,
                      public_query);
        if (!location_only_count)
            std::fprintf (stderr, "First projection before publication=%zu B/call\n", cold);
        runtime.stop ();
        node->stop ();
        return std::pair{projection, projection_bytes};
    };

    const auto [small, small_projection] = measure (4, 0);
    const auto [small_with_channels, small_channels_projection] = measure (4, 4);
    const auto [large, large_projection] = measure (64, 0);
    const auto [large_with_channels, large_channels_projection] = measure (64, 4);
    const auto [seventeen_channels, seventeen_channels_projection] = measure (4, 17);
    const auto [sixty_four_channels, sixty_four_channels_projection] = measure (4, 64);
    assert (large <= small + growth_limit);
    assert (large_with_channels <= small_with_channels + growth_limit);
    assert (large_with_channels <= large + growth_limit);
    assert (std::max ({small_projection, small_channels_projection, large_projection,
                       large_channels_projection, seventeen_channels_projection,
                       sixty_four_channels_projection})
            <= allocation_limit);

    const auto [small_with_locations, small_location_projection] = measure (4, 4, 64);
    const auto [large_with_locations, large_location_projection] = measure (64, 4, 64);
    assert (large_with_locations <= small_with_locations + growth_limit);
    assert (large_location_projection <= small_location_projection + growth_limit);
    assert (std::max (small_location_projection, large_location_projection) <= allocation_limit);
}

void verify_snapshot_location_order ()
{
    namespace fw = zlink::framework;
    namespace mesh = fw::runtime::mesh;
    using state = fw::framework_runtime_state_t;
    using peer_state = fw::peer_state_t;
    using reason = fw::topology_reason_t;
    constexpr auto mesh_name = "vertical-mesh";
    auto registration = make_node ("tcp://127.0.0.1:0", "location-local");
    registration->object_role = fw::object_role_t::client;
    registration->channels.clear ();
    auto node = std::make_shared<fw::detail::mesh_node_runtime_t> (registration);
    node->start ().result ().value ();
    auto &topology = node->native_node ().transport ().topology ();
    auto peer = topology.local_descriptor ();
    peer.node_routing_id = zlink::routing_id_t::from ("location-admitted").to_bytes ();
    peer.advertised_endpoint = "tcp://127.0.0.1:12345";
    peer.object_role = mesh::service_object_role_t::server;
    assert (topology.admit (peer, peer.node_routing_id) == mesh::peer_admission_result_t::admitted);

    const auto location = [&] (const char *rid, state lifecycle,
                               fw::object_role_t role = fw::object_role_t::server) {
        fw::mesh_node_descriptor_t entry;
        entry.mesh_name = mesh_name;
        entry.rid = zlink::routing_id_t::from (rid);
        entry.lifecycle_generation = peer.lifecycle_generation;
        entry.state = lifecycle;
        entry.object_role = role;
        return entry;
    };
    auto draining = location ("m-draining-first", state::draining);
    const auto disconnected = location ("a-serving-first", state::serving);
    const auto stopped_first = location ("z-stopped-first", state::stopped);
    const auto serving_after_stopped = location ("z-stopped-first", state::serving);
    const auto optional = location ("b-optional", state::serving, fw::object_role_t::client);
    const auto admitted = location ("location-admitted", state::serving);
    const auto local = location ("location-local", state::serving, fw::object_role_t::client);
    const auto local_duplicate = location ("location-local", state::draining);
    const auto local_relocated = location ("location-local", state::relocated);

    monitoring_mesh_store_t store;
    const auto publish_locations = [&] {
        store.set_remotes ({
          stopped_first,
          draining,
          disconnected,
          serving_after_stopped,
          local,
          optional,
          location ("m-draining-first", state::serving),
          location ("a-serving-first", state::draining),
          location ("b-optional", state::serving),
          admitted,
          location ("location-admitted", state::stopped),
          location ("hidden", state::relocated),
          local_duplicate,
          local_relocated,
        });
    };
    publish_locations ();
    fw::runtime::route_mesh_runtime_service_t runtime ({node}, nullptr, &store);
    runtime.start ();

    const auto check = [&] (const fw::mesh_node_snapshot_t &snapshot, bool first_is_draining) {
        assert (std::ranges::none_of (
          snapshot.peers, [&] (const auto &peer) { return peer.node_rid == local.rid; }));
        assert (snapshot.state == fw::topology_state_t::degraded);
        assert (snapshot.ready_peer_count == 1 && snapshot.channels.empty ());
        const std::vector<fw::mesh_peer_snapshot_t> expected{
          {admitted.rid, peer_state::ready, std::nullopt},
          {draining.rid, first_is_draining ? peer_state::draining : peer_state::not_connected,
           first_is_draining ? reason::draining : reason::no_ready_peer},
          {disconnected.rid, peer_state::not_connected, reason::no_ready_peer},
          {serving_after_stopped.rid, peer_state::not_connected, reason::no_ready_peer},
          {optional.rid, peer_state::not_required, std::nullopt},
        };
        assert (snapshot.peers.size () == expected.size ());
        for (std::size_t i = 0; i < expected.size (); ++i) {
            assert (snapshot.peers[i].node_rid == expected[i].node_rid);
            assert (snapshot.peers[i].state == expected[i].state);
            assert (snapshot.peers[i].unavailable_reason == expected[i].unavailable_reason);
        }
    };
    const auto first = runtime.snapshot (mesh_name);
    check (*first, true);
    assert (first->sequence == 1);
    const auto unchanged = runtime.snapshot (mesh_name);
    assert (unchanged->sequence == first->sequence && unchanged->observed_at == first->observed_at);

    draining.state = state::serving;
    publish_locations ();
    std::shared_ptr<const fw::mesh_node_snapshot_t> changed;
    assert (fw::test::host_lifecycle::wait_until (
      [&] {
          changed = runtime.snapshot (mesh_name);
          return changed->sequence != first->sequence;
      },
      2s));
    check (*changed, false);
    assert (changed->sequence == first->sequence + 1);
    const auto repeated = runtime.snapshot (mesh_name);
    assert (repeated->sequence == changed->sequence
            && repeated->observed_at == changed->observed_at);
    std::fprintf (
      stderr,
      "Location snapshot order, first visible duplicate, and local RID exclusion passed "
      "(Sequence %llu -> %llu)\n",
      static_cast<unsigned long long> (first->sequence),
      static_cast<unsigned long long> (changed->sequence));
    runtime.stop ();
    node->stop ();
}

// Runtime monitoring §5: a connected peer whose host relocates, has relocated or drains is draining
// and leaves the RouteMesh ready. The record of another lifecycle generation says nothing: such a
// peer is as its connection is.
void verify_snapshot_peer_host_state ()
{
    namespace fw = zlink::framework;
    namespace mesh = fw::runtime::mesh;
    using state = fw::framework_runtime_state_t;
    auto registration = make_node ("tcp://127.0.0.1:0", "host-state-local");
    registration->object_role = fw::object_role_t::client;
    registration->channels.clear ();
    auto node = std::make_shared<fw::detail::mesh_node_runtime_t> (registration);
    node->start ().result ().value ();
    auto &topology = node->native_node ().transport ().topology ();
    auto peer = topology.local_descriptor ();
    peer.node_routing_id = zlink::routing_id_t::from ("host-state-peer").to_bytes ();
    peer.advertised_endpoint = "tcp://127.0.0.1:12345";
    peer.object_role = mesh::service_object_role_t::server;
    assert (topology.admit (peer, peer.node_routing_id) == mesh::peer_admission_result_t::admitted);

    const auto check = [&] (state host, std::uint64_t generation, fw::peer_state_t expected,
                            fw::topology_state_t expected_mesh) {
        fw::mesh_node_descriptor_t entry;
        entry.mesh_name = "vertical-mesh";
        entry.rid = zlink::routing_id_t::from (peer.node_routing_id);
        entry.lifecycle_generation = generation;
        entry.state = host;
        entry.object_role = fw::object_role_t::server;
        monitoring_mesh_store_t store;
        store.set_remotes ({entry});
        fw::runtime::route_mesh_runtime_service_t runtime ({node}, nullptr, &store);
        runtime.start ();
        const auto snapshot = runtime.snapshot ("vertical-mesh");
        assert (snapshot->peers.size () == 1);
        assert (snapshot->peers.front ().state == expected);
        assert (snapshot->ready_peer_count == (expected == fw::peer_state_t::ready ? 1u : 0u));
        assert (snapshot->state == expected_mesh);
        runtime.stop ();
    };
    const auto own = peer.lifecycle_generation;
    check (state::serving, own, fw::peer_state_t::ready, fw::topology_state_t::ready);
    check (state::serving, own + 1, fw::peer_state_t::ready, fw::topology_state_t::ready);
    for (const auto host : {state::relocating, state::relocated, state::draining}) {
        check (host, own, fw::peer_state_t::draining, fw::topology_state_t::ready);
        check (host, own + 1, fw::peer_state_t::ready, fw::topology_state_t::ready);
    }
    node->stop ();
}

void verify_snapshot_peer_changes ()
{
    namespace fw = zlink::framework;
    namespace mesh = fw::runtime::mesh;
    constexpr auto mesh_name = "vertical-mesh";
    auto registration = make_node ("tcp://127.0.0.1:0", "projection-local");
    registration->channels.at ("work").weight = 0;
    auto node = std::make_shared<fw::detail::mesh_node_runtime_t> (registration);
    node->start ().result ().value ();
    auto host_state = fw::framework_runtime_state_t::serving;
    // Drive publication with queries so both edits in the replacement are read together.
    fw::runtime::route_mesh_runtime_service_t runtime ({node}, nullptr, nullptr, nullptr,
                                                       [&] { return host_state; });
    auto &topology = node->native_node ().transport ().topology ();
    auto peer = topology.local_descriptor ();
    peer.node_routing_id = zlink::routing_id_t::from ("projection-original").to_bytes ();
    peer.advertised_endpoint = "tcp://127.0.0.1:12345";
    peer.channels.front ().weight = 100;
    const std::vector<std::uint8_t> connection{1};
    assert (topology.admit (peer, connection) == mesh::peer_admission_result_t::admitted);
    const auto first = runtime.snapshot (mesh_name);
    assert (first);
    assert (first->peers.size () == 1 && first->ready_peer_count == 1);
    assert (first->peers.front ().node_rid == zlink::routing_id_t::from (peer.node_routing_id));
    assert (first->channels.size () == 1 && first->channels.front ().is_ready);
    assert (first->channels.front ().ready_target_count == 1);
    const auto first_sequence = first->sequence;
    const auto original_peer = first->peers.front ();
    const auto unchanged = runtime.snapshot (mesh_name);
    assert (unchanged && unchanged->sequence == first_sequence);

    assert (topology.disconnect (peer.node_routing_id, connection));
    const auto replacement_rid = zlink::routing_id_t::from ("projection-replacement");
    peer.node_routing_id = replacement_rid.to_bytes ();
    assert (topology.admit (peer, connection) == mesh::peer_admission_result_t::admitted);
    const auto replacement = runtime.snapshot (mesh_name);
    assert (replacement);
    assert (replacement->sequence == first->sequence + 1);
    assert (replacement->peers.size () == 1 && replacement->ready_peer_count == 1);
    assert (replacement->peers.front ().node_rid == replacement_rid);
    assert (replacement->peers.front ().state == first->peers.front ().state);
    assert (replacement->channels.front ().ready_target_count == 1);
    assert (first->sequence == first_sequence);
    assert (first->peers.size () == 1 && first->peers.front ().node_rid == original_peer.node_rid);
    std::fprintf (stderr, "Same-count peer RID replacement passed\n");

    const auto set_weight = [&] (int weight) {
        ++peer.descriptor_revision;
        peer.channels.front ().weight = weight;
        assert (topology.admit (peer, connection, std::chrono::steady_clock::now (),
                                fw::runtime::protocol::service_command_t::kUpdate)
                == mesh::peer_admission_result_t::admitted);
        return runtime.snapshot (mesh_name);
    };
    const auto zero = set_weight (0);
    assert (zero->sequence == replacement->sequence + 1);
    assert (zero->peers.front ().node_rid == replacement_rid && zero->ready_peer_count == 1);
    assert (!zero->channels.front ().is_ready && zero->channels.front ().ready_target_count == 0);
    const auto positive = set_weight (1);
    assert (positive->sequence == zero->sequence + 1);
    assert (positive->peers.front ().node_rid == replacement_rid
            && positive->ready_peer_count == 1);
    assert (positive->channels.front ().is_ready
            && positive->channels.front ().ready_target_count == 1);
    const auto same = set_weight (2);
    assert (same->sequence == positive->sequence && same->observed_at == positive->observed_at);
    std::fprintf (stderr,
                  "Remote channel weight boundaries and equivalent positive weight passed\n");

    host_state = fw::framework_runtime_state_t::stopped;
    const auto terminal = runtime.snapshot (mesh_name);
    assert (terminal->state == fw::topology_state_t::stopped);
    assert (terminal->sequence == positive->sequence + 1);
    host_state = fw::framework_runtime_state_t::serving;
    assert (topology.disconnect (peer.node_routing_id, connection));
    const auto after_terminal = runtime.snapshot (mesh_name);
    assert (after_terminal->state == terminal->state
            && after_terminal->sequence == terminal->sequence);
    assert (after_terminal->observed_at == terminal->observed_at);
    assert (after_terminal->peers.size () == 1
            && after_terminal->peers.front ().node_rid == replacement_rid);
    std::fprintf (stderr, "Terminal publication remains fixed after host and membership changes\n");
    runtime.stop ();
    node->stop ();
    assert (first->sequence == first_sequence);
    assert (first->peers.size () == 1);
    assert (first->peers.front ().node_rid == original_peer.node_rid);
    assert (first->peers.front ().state == original_peer.state);
    assert (first->peers.front ().unavailable_reason == original_peer.unavailable_reason);
}

void verify_snapshot_activation_counts ()
{
    namespace fw = zlink::framework;
    using namespace fw::test::host_lifecycle;
    const std::string mesh_name = "projection-activation";
    auto app = fw::app_t::create ();
    app.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        // Match the in-memory host fixtures' lease and publication cadence.
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().polling_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (std::make_shared<fw::runtime::in_memory_location_store_t> ());
        options.add_relocation_store (
          std::make_shared<fw::runtime::in_memory_relocation_store_t> ());
        auto mesh = options.add_route_mesh (mesh_name);
        mesh.set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from ("projection-activation-local"))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<remote_create_entry_spot_t> ([] (fw::entry_spot_context_t context) {
              return std::make_shared<remote_create_entry_spot_t> (std::move (context));
          })
          .add_actor_factory<configuration_actor_t, configuration_actor_factory_t> (
            "projection-actor", std::make_shared<configuration_actor_factory_t> (),
            [] (auto &factory) { factory.disable_relocation (); })
          .add_spot_factory<monitoring_spot_t> (
            "projection-room",
            [] (fw::spot_context_t context) {
                return std::make_shared<monitoring_spot_t> (std::move (context));
            },
            [] (auto &factory) { factory.disable_relocation (); });
        mesh.channel ("work").server ();
    });
    auto running = std::async (std::launch::async, [&] { return app.run (0, nullptr); });
    const bool ready = wait_until ([&] { return app.is_ready (); }, 5s);
    if (!ready) {
        auto provider = app.advanced ().services ().build_provider ();
        auto &query = provider.get_required<fw::location_runtime_query_t> ();
        const auto status = query.get_status ().result ().value ();
        std::cerr << "Activation fixture host state " << static_cast<int> (app.runtime_state ())
                  << ", Store health " << status.store_healthy << ", error "
                  << status.last_error.value_or ("") << '\n';
    }
    assert (ready);
    auto services = app.advanced ().services ().build_provider ();
    auto &runtime = services.get_required<fw::route_mesh_runtime_t> ();
    const auto initial = runtime.snapshot (mesh_name);
    assert (initial->peers.empty () && initial->channels.size () == 1);
    assert (initial->channels.front ().is_ready
            && initial->channels.front ().ready_target_count == 1);
    assert (initial->placement.active_actor_count == 0
            && initial->placement.active_spot_count == 0);

    const auto actor = services.get_required<fw::actor_manager_t> ()
                         .get_or_create (fw::actor_id_t ("projection-actor-id"), "projection-actor")
                         .async ()
                         .result ()
                         .value ();
    assert (std::holds_alternative<fw::actor_create_created_t> (actor));
    const auto with_actor = runtime.snapshot (mesh_name);
    assert (with_actor->sequence > initial->sequence);
    assert (with_actor->placement.active_actor_count == 1);
    assert (with_actor->placement.active_spot_count == 0);

    const auto spot = services.get_required<fw::spot_manager_t> ()
                        .get_or_create (fw::spot_id_t ("projection-spot-id"), "projection-room")
                        .async ()
                        .result ()
                        .value ();
    assert (spot.state == fw::spot_create_state_t::created);
    const auto with_spot = runtime.snapshot (mesh_name);
    assert (with_spot->sequence > with_actor->sequence);
    assert (with_spot->placement.active_actor_count == 1);
    assert (with_spot->placement.active_spot_count == 1);
    for (const auto *value : {with_actor.get (), with_spot.get ()}) {
        assert (value->peers.empty () && value->channels.size () == 1);
        assert (value->channels.front ().channel_name == initial->channels.front ().channel_name);
        assert (value->channels.front ().is_ready
                && value->channels.front ().ready_target_count == 1);
    }

    app.stop ();
    assert (running.get () == 0);
    std::fprintf (stderr, "Active Actor and Spot counts published with unchanged topology\n");
}

void verify_public_runtime_surface ()
{
    auto registration = make_node ("tcp://127.0.0.1:0", "runtime-a");
    registration->channels.emplace (
      "client-only", zlink::framework::detail::mesh_channel_registration_t{100, {}, true, false});
    registration->actor_limit = 0;
    registration->spot_limit = 17;
    registration->spot_state->activation_admission->set_limit (5);
    registration->placement_weight = 42;
    auto node = std::make_shared<zlink::framework::detail::mesh_node_runtime_t> (registration);
    node->start ().result ().value ();
    monitoring_mesh_store_t monitoring_store;
    const auto node_status = node->status ();
    zlink::framework::mesh_node_descriptor_t local_descriptor;
    local_descriptor.mesh_name = "vertical-mesh";
    local_descriptor.rid = node_status.routing_id ();
    local_descriptor.lifecycle_generation = node_status.lifecycle_generation ();
    local_descriptor.descriptor_revision = 3;
    local_descriptor.object_role = zlink::framework::object_role_t::server;
    local_descriptor.channel_weights.emplace ("work", 100);
    local_descriptor.state = zlink::framework::framework_runtime_state_t::serving;
    local_descriptor.placement_weight = 42;
    local_descriptor.capacity = {
      .actors = {.active = 4, .reserved = 2, .limit = 0},
      .spots = {.active = 3, .reserved = 1, .limit = 17},
      .spot_types = {{.object_kind = zlink::framework::placement_object_kind_t::user_spot,
                      .stable_type = "room",
                      .usage = {.active = 3, .reserved = 1, .limit = 9}}}};
    local_descriptor.activation_concurrency = {.active = 2, .limit = 5};
    monitoring_store.set_local (local_descriptor);
    assert (registration->listen_endpoint == node->status ().local_endpoint ());
    assert (registration->listen_endpoint != "tcp://127.0.0.1:0");
    std::atomic host_state{zlink::framework::framework_runtime_state_t::serving};
    auto runtime = std::make_shared<zlink::framework::runtime::route_mesh_runtime_service_t> (
      std::vector<std::shared_ptr<zlink::framework::detail::mesh_node_runtime_t>>{node}, nullptr,
      &monitoring_store, nullptr, [&] { return host_state.load (); });
    runtime->start ();
    zlink::framework::runtime::route_mesh_runtime_options_service_t runtime_options ({node});

    const auto first = runtime->snapshot ("vertical-mesh");
    const auto second = runtime->snapshot ("vertical-mesh");
    assert (first->mesh_name == "vertical-mesh");
    assert (first->state == zlink::framework::topology_state_t::ready);
    assert (first->is_ready);
    // Status counts come from this MeshNode's activation records, not from the
    // Location Store projection (runtime monitoring §5): nothing is active here.
    assert (first->placement.active_actor_count == 0);
    assert (first->placement.active_spot_count == 0);
    assert (first->placement.is_available);
    assert (first->channels.size () == 2);
    const auto client_only_initial =
      std::find_if (first->channels.begin (), first->channels.end (),
                    [] (const auto &channel) { return channel.channel_name == "client-only"; });
    assert (client_only_initial != first->channels.end ());
    assert (!client_only_initial->is_ready);
    assert (client_only_initial->ready_target_count == 0);
    const auto work_initial =
      std::find_if (first->channels.begin (), first->channels.end (),
                    [] (const auto &channel) { return channel.channel_name == "work"; });
    assert (work_initial != first->channels.end ());
    assert (work_initial->ready_target_count == 1);
    assert (work_initial->is_ready);
    assert (first->sequence == 1);
    assert (second->sequence == first->sequence);
    assert (second->observed_at == first->observed_at);
    auto &channel_options = runtime_options.channel ("work");
    channel_options.weight (0);
    assert (channel_options.weight () == 0);
    const auto without_work = runtime->snapshot ("vertical-mesh");
    assert (!without_work->channels.front ().is_ready);
    assert (without_work->sequence == second->sequence + 1);
    assert (runtime->snapshot ("vertical-mesh")->sequence == without_work->sequence);
    channel_options.weight (100);
    assert (channel_options.weight () == 100);
    runtime_options.mesh ("vertical-mesh").placement_weight (0);
    assert (runtime_options.mesh ("vertical-mesh").placement_weight () == 0);
    runtime_options.mesh ("vertical-mesh").placement_weight (100);
    assert (runtime_options.mesh ("vertical-mesh").placement_weight () == 100);

    // Runtime monitoring §4 and §6: a query returns the value at that time. Two queries project
    // from the same published status. The older one (it reports a ready peer the node no longer
    // has) wins the publication turn; the later query must still return the current state.
    {
        using access = zlink::framework::runtime::route_mesh_runtime_service_test_access_t;
        const auto base = runtime->snapshot ("vertical-mesh");
        auto older = access::query_projection (*runtime, "vertical-mesh");
        auto newer = access::query_projection (*runtime, "vertical-mesh");
        assert (older.value ().sequence == base->sequence);
        assert (newer.value ().sequence == base->sequence);
        older.changed = older.value ();
        older.changed->ready_peer_count = base->ready_peer_count + 1;
        const auto older_published =
          access::complete_query (*runtime, "vertical-mesh", std::move (older));
        assert (older_published->ready_peer_count == base->ready_peer_count + 1);
        assert (older_published->sequence == base->sequence + 1);
        const auto returned = access::complete_query (*runtime, "vertical-mesh", std::move (newer));
        if (returned->ready_peer_count != base->ready_peer_count
            || returned->sequence != base->sequence + 2) {
            std::cerr << "status query returned the older projection: sequence "
                      << returned->sequence << " ready peers " << returned->ready_peer_count
                      << '\n';
            std::abort ();
        }
    }

    std::mutex event_mutex;
    std::condition_variable event_ready;
    std::vector<zlink::framework::mesh_node_snapshot_t> received;
    std::this_thread::sleep_for (150ms);
    auto observation = runtime->observe (
      "vertical-mesh", 1,
      [&] (const zlink::framework::observed_status_t<zlink::framework::mesh_node_snapshot_t>
             &observed) {
          const auto &status = observed.status;
          {
              std::lock_guard lock (event_mutex);
              received.push_back (status);
          }
          event_ready.notify_one ();
      });
    auto wait_for_snapshot = [&] (const auto &predicate) {
        std::unique_lock lock (event_mutex);
        return event_ready.wait_for (
          lock, 2s, [&] { return !received.empty () && predicate (received.back ()); });
    };
    {
        std::unique_lock lock (event_mutex);
        assert (event_ready.wait_for (lock, 2s, [&] { return !received.empty (); }));
        assert (received.back ().mesh_name == "vertical-mesh");
        assert (received.back ().state == zlink::framework::topology_state_t::ready);
    }

    auto remote_location = local_descriptor;
    remote_location.rid = zlink::routing_id_t::from (std::string ("runtime-peer"));
    remote_location.lifecycle_generation = 99;
    remote_location.descriptor_revision = 1;
    remote_location.endpoint = "tcp://127.0.0.1:39999";
    remote_location.channel_weights.emplace ("client-only", 100);
    monitoring_store.set_remote (remote_location);
    assert (wait_for_snapshot ([] (const auto &snapshot) {
        return snapshot.state == zlink::framework::topology_state_t::degraded && !snapshot.is_ready
               && std::any_of (
                 snapshot.peers.begin (), snapshot.peers.end (), [] (const auto &peer) {
                     return peer.state == zlink::framework::peer_state_t::not_connected;
                 });
    }));
    assert (!runtime->is_ready ("vertical-mesh"));

    auto remote_service = node->native_node ().transport ().topology ().local_descriptor ();
    remote_service.node_routing_id = remote_location.rid.to_bytes ();
    remote_service.lifecycle_generation = remote_location.lifecycle_generation;
    remote_service.descriptor_revision = remote_location.descriptor_revision;
    remote_service.advertised_endpoint = remote_location.endpoint;
    remote_service.channels.push_back (
      zlink::framework::runtime::mesh::service_channel_descriptor_t{"client-only", 100});
    std::sort (remote_service.channels.begin (), remote_service.channels.end (),
               [] (const auto &left, const auto &right) { return left.name < right.name; });
    const std::vector<std::uint8_t> connection_id{0x41, 0x42};
    assert (node->native_node ().transport ().topology ().admit (remote_service, connection_id)
            == zlink::framework::runtime::mesh::peer_admission_result_t::admitted);
    assert (wait_for_snapshot ([] (const auto &snapshot) {
        return snapshot.state == zlink::framework::topology_state_t::ready
               && snapshot.ready_peer_count == 1;
    }));
    assert (runtime->is_ready ("vertical-mesh"));
    {
        const auto current = runtime->snapshot ("vertical-mesh");
        const auto client_only =
          std::find_if (current->channels.begin (), current->channels.end (),
                        [] (const auto &channel) { return channel.channel_name == "client-only"; });
        assert (client_only != current->channels.end ());
        assert (client_only->is_ready);
        assert (client_only->ready_target_count == 1);
    }

    channel_options.weight (0);
    assert (wait_for_snapshot ([] (const auto &snapshot) {
        const auto work =
          std::find_if (snapshot.channels.begin (), snapshot.channels.end (),
                        [] (const auto &channel) { return channel.channel_name == "work"; });
        return work != snapshot.channels.end () && work->ready_target_count == 1;
    }));
    channel_options.weight (100);
    assert (wait_for_snapshot ([] (const auto &snapshot) {
        const auto work =
          std::find_if (snapshot.channels.begin (), snapshot.channels.end (),
                        [] (const auto &channel) { return channel.channel_name == "work"; });
        return work != snapshot.channels.end () && work->ready_target_count == 2;
    }));

    assert (node->native_node ().transport ().topology ().disconnect (
      remote_service.node_routing_id, connection_id));
    assert (wait_for_snapshot ([] (const auto &snapshot) {
        return snapshot.state == zlink::framework::topology_state_t::degraded;
    }));
    assert (!runtime->is_ready ("vertical-mesh"));
    monitoring_store.set_remote (std::nullopt);
    assert (wait_for_snapshot ([] (const auto &snapshot) {
        return snapshot.state == zlink::framework::topology_state_t::ready
               && snapshot.peers.empty ();
    }));
    assert (runtime->is_ready ("vertical-mesh"));

    // Local weight changes enter through the same owner as runtime option reads.
    runtime_options.mesh ("vertical-mesh").placement_weight (0);
    auto unavailable = monitoring_store.local ();
    ++unavailable.descriptor_revision;
    unavailable.placement_weight = 0;
    (void) monitoring_store.update_mesh_node (unavailable,
                                              zlink::framework::location_write_intent_t::renew);
    assert (wait_for_snapshot ([] (const auto &snapshot) {
        return !snapshot.placement.is_available
               && snapshot.placement.unavailable_reason
                    == zlink::framework::topology_reason_t::capacity_exceeded;
    }));

    runtime_options.mesh ("vertical-mesh").placement_weight (100);
    unavailable.placement_weight = 100;
    // The reserved slots alone exhaust both limits (MeshNode §5.1).
    unavailable.capacity.actors.limit = 2;
    unavailable.capacity.spots.limit = 1;
    ++unavailable.descriptor_revision;
    (void) monitoring_store.update_mesh_node (unavailable,
                                              zlink::framework::location_write_intent_t::renew);
    assert (
      wait_for_snapshot ([] (const auto &snapshot) { return !snapshot.placement.is_available; }));

    unavailable.capacity.spots.limit = 17;
    ++unavailable.descriptor_revision;
    (void) monitoring_store.update_mesh_node (unavailable,
                                              zlink::framework::location_write_intent_t::renew);
    assert (
      wait_for_snapshot ([] (const auto &snapshot) { return snapshot.placement.is_available; }));

    host_state.store (zlink::framework::framework_runtime_state_t::relocating);
    unavailable.state = zlink::framework::framework_runtime_state_t::relocating;
    ++unavailable.descriptor_revision;
    (void) monitoring_store.update_mesh_node (unavailable,
                                              zlink::framework::location_write_intent_t::renew);
    assert (wait_for_snapshot ([] (const auto &snapshot) {
        return snapshot.state == zlink::framework::topology_state_t::stopping && !snapshot.is_ready
               && std::all_of (snapshot.channels.begin (), snapshot.channels.end (),
                               [] (const auto &channel) { return !channel.is_ready; })
               && std::any_of (snapshot.channels.begin (), snapshot.channels.end (),
                               [] (const auto &channel) { return channel.ready_target_count > 0; });
    }));
    assert (!runtime->is_ready ("vertical-mesh"));

    host_state.store (zlink::framework::framework_runtime_state_t::serving);
    unavailable.state = zlink::framework::framework_runtime_state_t::serving;
    ++unavailable.descriptor_revision;
    (void) monitoring_store.update_mesh_node (unavailable,
                                              zlink::framework::location_write_intent_t::renew);
    assert (wait_for_snapshot ([] (const auto &snapshot) {
        return snapshot.state == zlink::framework::topology_state_t::ready && snapshot.is_ready;
    }));

    bool rejected_capacity = false;
    try {
        (void) runtime->observe (
          "vertical-mesh", 0,
          [] (const zlink::framework::observed_status_t<zlink::framework::mesh_node_snapshot_t> &) {
          });
    }
    catch (const zlink::framework::framework_exception_t &) {
        rejected_capacity = true;
    }
    assert (rejected_capacity);

    bool rejected_mesh = false;
    try {
        (void) runtime->snapshot ("missing");
    }
    catch (const zlink::framework::framework_exception_t &) {
        rejected_mesh = true;
    }
    assert (rejected_mesh);
    assert (runtime->is_ready ("vertical-mesh"));

    runtime->stop ();
    assert (wait_for_snapshot ([] (const auto &snapshot) {
        return snapshot.state == zlink::framework::topology_state_t::stopped && !snapshot.is_ready
               && snapshot.ready_peer_count == 0
               && std::all_of (snapshot.channels.begin (), snapshot.channels.end (),
                               [] (const auto &channel) {
                                   return !channel.is_ready && channel.ready_target_count == 0;
                               });
    }));
    assert (!runtime->is_ready ("vertical-mesh"));
    assert (runtime->snapshot ("vertical-mesh")->state
            == zlink::framework::topology_state_t::stopped);
    const auto terminal = runtime->snapshot ("vertical-mesh");
    assert (runtime->snapshot ("vertical-mesh")->sequence == terminal->sequence);
    assert (runtime->snapshot ("vertical-mesh")->observed_at == terminal->observed_at);
    {
        std::lock_guard lock (event_mutex);
        assert (received.back ().sequence == terminal->sequence);
        assert (received.back ().observed_at == terminal->observed_at);
    }
    observation->close ();
    node->stop ();
}

void verify_manual_peer_public_status ()
{
    auto local_registration = make_node ("tcp://127.0.0.1:0", "manual-status-local");
    local_registration->channels.emplace (
      "manual-channel",
      zlink::framework::detail::mesh_channel_registration_t{100, {}, true, false});
    auto remote_registration = make_node ("tcp://127.0.0.1:0", "manual-status-remote");
    remote_registration->channels.emplace (
      "manual-channel", zlink::framework::detail::mesh_channel_registration_t{100, {}, true, true});
    auto local =
      std::make_shared<zlink::framework::detail::mesh_node_runtime_t> (local_registration);
    auto remote =
      std::make_shared<zlink::framework::detail::mesh_node_runtime_t> (remote_registration);
    local->start ().result ().value ();
    remote->start ().result ().value ();
    const auto remote_endpoint = remote->listen_endpoint ();
    const auto remote_status = remote->status ();
    auto runtime = std::make_shared<zlink::framework::runtime::route_mesh_runtime_service_t> (
      std::vector<std::shared_ptr<zlink::framework::detail::mesh_node_runtime_t>>{local}, nullptr);
    zlink::framework::route_mesh_runtime_t &public_runtime = *runtime;
    runtime->start ();
    local->connect_peer (remote_endpoint);

    const auto dispatch_ready = [] (zlink::framework::detail::mesh_node_runtime_t &node) {
        (void) std::move (
          node.dispatch_ready ([] (const zlink::framework::runtime::host::ready_record_t &,
                                   const zlink::framework::runtime::host::receive_record_t &,
                                   std::vector<zlink::message_t>, auto) {}))
          .result ()
          .value ();
    };
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    bool admitted = false;
    while (std::chrono::steady_clock::now () < deadline) {
        dispatch_ready (*local);
        dispatch_ready (*remote);
        admitted = local->has_admitted_peer (remote_status.routing_id (),
                                             remote_status.lifecycle_generation ());
        if (admitted)
            break;
        std::this_thread::sleep_for (1ms);
    }
    if (!admitted)
        std::fprintf (stderr, "[manual-status] manual endpoint handshake was not admitted\n");
    assert (admitted);

    const auto status = public_runtime.snapshot ("vertical-mesh");
    const auto channel =
      std::find_if (status->channels.begin (), status->channels.end (),
                    [] (const auto &value) { return value.channel_name == "manual-channel"; });
    const auto ready_target_count =
      channel == status->channels.end () ? 0 : channel->ready_target_count;
    if (status->peers.size () != 1 || status->ready_peer_count != 1 || ready_target_count != 1) {
        std::fprintf (stderr,
                      "[manual-status] peerCount=%zu readyPeerCount=%u readyTargetCount=%u\n",
                      status->peers.size (), status->ready_peer_count, ready_target_count);
    }
    assert (status->peers.size () == 1);
    assert (status->ready_peer_count == 1);
    assert (ready_target_count == 1);

    runtime->stop ();
    local->disconnect_peer (remote_endpoint);
    remote->stop ();
    local->stop ();
}

void verify_monitor_pump_does_not_wait_for_spot_lane ()
{
    auto registration = make_node ("tcp://127.0.0.1:0", "monitor-pump-node");
    auto node = std::make_shared<zlink::framework::detail::mesh_node_runtime_t> (registration);
    node->start ().result ().value ();

    const auto status = node->status ();
    zlink::framework::mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = "vertical-mesh";
    descriptor.rid = status.routing_id ();
    descriptor.lifecycle_generation = status.lifecycle_generation ();
    descriptor.object_role = zlink::framework::object_role_t::server;
    descriptor.state = zlink::framework::framework_runtime_state_t::serving;
    monitoring_mesh_store_t store;
    store.set_local (descriptor);
    monitoring_location_query_t location_query;
    std::promise<void> unhealthy_polled;
    location_query.on_unhealthy_status = [&] { unhealthy_polled.set_value (); };
    zlink::framework::runtime::route_mesh_runtime_service_t runtime ({node}, &location_query,
                                                                     &store);
    runtime.start ();
    auto observation = runtime.observe (
      "vertical-mesh", 1,
      [] (const zlink::framework::observed_status_t<zlink::framework::mesh_node_snapshot_t> &) {});

    std::promise<void> lane_entered;
    std::promise<void> release_lane;
    auto release = release_lane.get_future ().share ();
    assert (registration->spot_state->lane.try_post ([&] {
        lane_entered.set_value ();
        release.wait ();
    }));
    lane_entered.get_future ().wait ();
    location_query.set_store_healthy (false);
    unhealthy_polled.get_future ().wait ();
    runtime.stop ();
    release_lane.set_value ();
    observation->close ();
    node->stop ();
}

void verify_slow_observer_does_not_block_stop ()
{
    auto registration = make_node ("tcp://127.0.0.1:0", "slow-observer");
    auto node = std::make_shared<zlink::framework::detail::mesh_node_runtime_t> (registration);
    node->start ().result ().value ();
    auto runtime = std::make_shared<zlink::framework::runtime::route_mesh_runtime_service_t> (
      std::vector<std::shared_ptr<zlink::framework::detail::mesh_node_runtime_t>>{node}, nullptr);
    runtime->start ();
    zlink::framework::runtime::route_mesh_runtime_options_service_t runtime_options ({node});

    std::mutex gate;
    std::condition_variable changed;
    bool entered = false;
    bool released = false;
    std::size_t stopped_count = 0;
    auto observation = runtime->observe (
      "vertical-mesh", 4,
      [&] (const zlink::framework::observed_status_t<zlink::framework::mesh_node_snapshot_t>
             &observed) {
          const auto &snapshot = observed.status;
          std::unique_lock lock (gate);
          if (!entered) {
              entered = true;
              changed.notify_all ();
              changed.wait (lock, [&] { return released; });
          }
          if (snapshot.state == zlink::framework::topology_state_t::stopped) {
              ++stopped_count;
              changed.notify_all ();
          }
      });
    {
        std::unique_lock lock (gate);
        assert (changed.wait_for (lock, 1s, [&] { return entered; }));
    }

    // Queue a non-terminal change while the callback is blocked. Stop must
    // replace it with one immutable terminal snapshot before the runtime is
    // destroyed; the callback must never read the destroyed runtime.
    runtime_options.channel ("work").weight (0);
    auto stopping = std::async (std::launch::async, [&] { runtime->stop (); });
    assert (stopping.wait_for (1s) == std::future_status::ready);
    stopping.get ();
    runtime.reset ();
    {
        std::lock_guard lock (gate);
        released = true;
    }
    changed.notify_all ();
    {
        std::unique_lock lock (gate);
        assert (changed.wait_for (lock, 1s, [&] { return stopped_count == 1; }));
    }
    std::this_thread::sleep_for (50ms);
    {
        std::lock_guard lock (gate);
        assert (stopped_count == 1);
    }
    observation->close ();
    node->stop ();
}
} // namespace framework_mesh_node_vertical_tests

namespace framework_mesh_node_vertical_tests
{
void verify_active_actor_inventory_filter ()
{
    namespace fw = zlink::framework;
    namespace stateful = fw::runtime::stateful;
    auto registration = make_node ("tcp://127.0.0.1:0", "active-actor-filter");
    auto node = std::make_shared<fw::detail::mesh_node_runtime_t> (registration);
    node->start ().result ().value ();
    auto state = registration->spot_state;
    state->lane
      .run ([state] {
          const auto local_rid = fw::detail::effective_spot_node_rid (state->snapshot);
          const auto actor = [&] (std::string id, std::string node_id,
                                  stateful::object_state_t status) {
              return stateful::object_inventory_t{.owner = {.kind = stateful::object_kind_t::actor,
                                                            .key = std::move (id),
                                                            .node_id = std::move (node_id)},
                                                  .stable_type = "vertical.actor",
                                                  .state = status};
          };
          state->actor_instances.emplace ("vertical.actor:ready", std::make_shared<int> (1));
          state->actor_instances.emplace ("vertical.actor:moving", std::make_shared<int> (1));
          state->actor_instances.emplace ("vertical.actor:other-node", std::make_shared<int> (1));
          state->actor_instances.emplace ("vertical.actor:creating", std::make_shared<int> (1));
          state->actor_instances.emplace ("vertical.actor:recovering", std::make_shared<int> (1));
          state->actor_instances.emplace ("vertical.actor:null-instance", std::shared_ptr<void>{});
          std::vector<stateful::object_inventory_t> inventory;
          inventory.push_back (actor ("ready", local_rid, stateful::object_state_t::ready));
          inventory.push_back (actor ("moving", local_rid, stateful::object_state_t::moving));
          inventory.push_back (
            actor ("other-node", "different-rid", stateful::object_state_t::ready));
          inventory.push_back (actor ("creating", local_rid, stateful::object_state_t::creating));
          inventory.push_back (
            actor ("recovering", local_rid, stateful::object_state_t::recovering));
          inventory.push_back (actor ("missing", local_rid, stateful::object_state_t::ready));
          inventory.push_back (actor ("null-instance", local_rid, stateful::object_state_t::ready));
          fw::detail::spot_node_runtime_test_access_t::filter (*state, inventory);
          assert (inventory.size () == 2);
          assert (inventory[0].owner.key == "ready");
          assert (inventory[1].owner.key == "moving");
      })
      .get ();
    assert (node->active_actor_count () == 0);
    const auto created =
      node->create_application_actor ("vertical.actor", "transition", std::nullopt, 5s);
    assert (created);
    state->lane
      .run ([state] {
          state->actor_instances.emplace ("vertical.actor:transition", std::make_shared<int> (1));
      })
      .get ();
    assert (node->active_actor_count () == 1);
    state->lane.run ([state] { state->actor_instances.erase ("vertical.actor:transition"); })
      .get ();
    assert (node->active_actor_count () == 0);
    node->stop ();
}
}
