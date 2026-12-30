/* SPDX-License-Identifier: Elastic-2.0 */
#include "mailbox_claim_fixture.hpp"
#include "../support/telemetry_observation.hpp"

#include "../support/runtime_failure_fixture.hpp"
#include "../support/exception_payload.hpp"

#include "runtime/foundation/operation_registry.hpp"
#include "runtime/channels/route_packet_dispatcher.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <gtest/gtest.h>

#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <exception>
#include <stdexcept>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace
{

using namespace std::chrono_literals;
namespace foundation = zlink::framework::runtime::foundation;
namespace mesh = zlink::framework::runtime::mesh;
namespace protocol = zlink::framework::runtime::protocol;

TEST (CppFrameworkExceptionPayload, CopiesPreserveCauseAndReplacementsAreRejected)
{
    using failure_t = zlink::framework::test::marked_exception_t<std::runtime_error>;
    const auto marker = std::make_shared<const int> (369300);
    const failure_t original (marker, "original cause");
    const auto first = std::make_exception_ptr (original);
    const auto copy = std::make_exception_ptr (original);
    // Model a capture implementation that owns a separate copy of the same cause.
    EXPECT_NE (first, copy);
    const auto preserved = [&] (std::exception_ptr error) {
        return zlink::framework::test::exception_payload_matches<failure_t> (
          error, [&] (const auto &cause) {
              return cause.marker == marker && std::string (cause.what ()) == "original cause";
          });
    };
    EXPECT_TRUE (preserved (first));
    EXPECT_TRUE (preserved (copy));
    EXPECT_FALSE (preserved (nullptr));
    EXPECT_FALSE (preserved (std::make_exception_ptr (std::runtime_error ("original cause"))));
    EXPECT_FALSE (preserved (std::make_exception_ptr (
      failure_t (std::make_shared<const int> (369300), "original cause"))));
    EXPECT_FALSE (preserved (std::make_exception_ptr (failure_t (marker, "changed cause"))));
}

TEST (CppFrameworkRawMeshStarted, ResourceQueryDoesNotWaitForPeerControlOwner)
{
    mesh::service_node_descriptor_t descriptor{
      "started-query", {'s'}, 1, 1, "inproc://started-query-owner", {{"X", 100}}};
    mesh::raw_mesh_node_owner_t source (zlink::framework::test::runtime_failure_options (
      mesh::raw_mesh_node_options_t{std::move (descriptor)}));
    EXPECT_FALSE (source.started ());
    source.start ();
    EXPECT_TRUE (source.started ());
    std::promise<void> entered;
    auto callback_entered = entered.get_future ();
    std::promise<void> release;
    const auto released = release.get_future ().share ();
    bool owner_held = false;
    std::promise<void> published;
    auto publication = published.get_future ();
    std::thread publisher ([&] {
        try {
            source.publish_descriptor_update ([&] (auto &value) {
                ++value.descriptor_revision;
                owner_held = zlink::framework::runtime::state_lane_t::current () != nullptr;
                entered.set_value ();
                released.wait ();
            });
            published.set_value ();
        }
        catch (...) {
            published.set_exception (std::current_exception ());
        }
    });
    const auto entered_status = callback_entered.wait_for (2s);
    std::promise<bool> queried;
    auto query = queried.get_future ();
    std::thread reader ([&] { queried.set_value (source.started ()); });
    const auto query_before_release = query.wait_for (2s);
    // Both the original owner-hop negative control and the resource query must clean up.
    release.set_value ();
    publisher.join ();
    reader.join ();
    const auto observed = query.get ();
    source.close ();
    EXPECT_FALSE (source.started ());
    EXPECT_TRUE (owner_held);
    EXPECT_EQ (std::future_status::ready, entered_status);
    EXPECT_NO_THROW (publication.get ());
    EXPECT_EQ (std::future_status::ready, query_before_release);
    EXPECT_TRUE (observed);
}

TEST (CppFrameworkTopologyNotifications, RawPublicationCanReadCommittedMonitoringSnapshot)
{
    mesh::service_node_descriptor_t descriptor{"notification-snapshot",          {'s'},       1, 1,
                                               "inproc://notification-snapshot", {{"X", 100}}};
    mesh::raw_mesh_node_owner_t source (
      zlink::framework::test::runtime_failure_options (mesh::raw_mesh_node_options_t{descriptor}));
    const auto before = source.topology ().observe_peer ({'p'}) ();
    int calls = 0;
    bool on_lane = true;
    mesh::service_node_descriptor_t observed;
    std::size_t peer_count = 1;
    source.topology ().set_change_handler ([&] {
        ++calls;
        on_lane = zlink::framework::runtime::state_lane_t::current () != nullptr;
        auto snapshot = source.topology ().monitoring_snapshot_async ();
        const auto &actual = snapshot.result ().value ();
        observed = *actual.local;
        peer_count = actual.peers->size ();
    });
    const auto committed =
      source.publish_descriptor_update ([] (auto &value) { ++value.descriptor_revision; });
    source.topology ().set_change_handler ({});
    source.close ();
    EXPECT_EQ (1, calls);
    EXPECT_FALSE (on_lane);
    EXPECT_EQ (committed, observed);
    EXPECT_EQ (descriptor.descriptor_revision + 1, observed.descriptor_revision);
    EXPECT_EQ (0u, peer_count);
    ASSERT_TRUE (before.changed.await_ready ());
    EXPECT_TRUE (before.changed.result ());
}

TEST (CppFrameworkTopologyNotifications, MonitoringViewRetainsOnePublication)
{
    mesh::service_node_descriptor_t descriptor{"monitoring-view",          {'s'},       1, 1,
                                               "inproc://monitoring-view", {{"X", 100}}};
    zlink::framework::runtime::state_lane_t lane;
    mesh::service_topology_registry_t topology (lane, descriptor);
    const auto before = topology.monitoring_snapshot ();
    EXPECT_EQ (descriptor, *before.local);
    EXPECT_TRUE (before.peers->empty ());
    EXPECT_TRUE (before.not_required->empty ());

    ++descriptor.descriptor_revision;
    topology.publish_local (descriptor);
    const auto after = topology.monitoring_snapshot_async ().result ().value ();
    EXPECT_EQ (descriptor, *after.local);
    EXPECT_EQ (descriptor.descriptor_revision - 1, before.local->descriptor_revision);
    EXPECT_NE (before.local.get (), after.local.get ());
}

TEST (CppFrameworkTopologyNotifications, StandalonePublicationKeepsOutsideOwnerSnapshot)
{
    mesh::service_node_descriptor_t descriptor{
      "notification-standalone", {'s'}, 1, 1, "inproc://notification-standalone", {{"X", 100}}};
    zlink::framework::runtime::state_lane_t lane;
    mesh::service_topology_registry_t topology (lane, descriptor);
    const auto before = topology.observe_peer ({'p'}) ();
    int calls = 0;
    bool on_lane = true;
    mesh::service_node_descriptor_t observed;
    topology.set_change_handler ([&] {
        ++calls;
        on_lane = zlink::framework::runtime::state_lane_t::current () != nullptr;
        auto snapshot = topology.monitoring_snapshot_async ();
        observed = *snapshot.result ().value ().local;
    });
    ++descriptor.descriptor_revision;
    topology.publish_local (descriptor);
    topology.set_change_handler ({});
    EXPECT_EQ (1, calls);
    EXPECT_FALSE (on_lane);
    EXPECT_EQ (descriptor, observed);
    ASSERT_TRUE (before.changed.await_ready ());
    EXPECT_TRUE (before.changed.result ());
}

TEST (CppFrameworkTopologyNotifications, CommittedBatchDeliversEverySignalDespiteHandlerFailure)
{
    auto failures = std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
    mesh::service_node_descriptor_t descriptor{"notification-batch",          {'s'},       1, 1,
                                               "inproc://notification-batch", {{"X", 100}}};
    mesh::raw_mesh_node_options_t options{descriptor};
    options.runtime_failures = failures;
    mesh::raw_mesh_node_owner_t source (std::move (options));
    source.start ();
    auto first = source.topology ().local_descriptor ();
    first.node_routing_id = {'a'};
    first.advertised_endpoint = "inproc://notification-batch-first";
    auto second = first;
    second.node_routing_id = {'b'};
    second.advertised_endpoint = "inproc://notification-batch-second";
    const auto now = mesh::service_liveness_registry_t::clock_t::now ();
    const auto marker = std::make_shared<const int> (369301);
    using failure_t = zlink::framework::test::marked_exception_t<std::runtime_error>;
    const auto injected = std::make_exception_ptr (failure_t (marker, "notification failure"));
    const auto preserved = [&] (std::exception_ptr error) {
        return zlink::framework::test::exception_payload_matches<failure_t> (
          error, [&] (const auto &cause) {
              return cause.marker == marker
                     && std::string (cause.what ()) == "notification failure";
          });
    };
    std::vector<std::size_t> observed_peers;
    int on_lane = 0;
    bool same_peer_state = true;
    source.topology ().set_change_handler ([&] {
        on_lane += zlink::framework::runtime::state_lane_t::current () != nullptr;
        auto snapshot = source.topology ().monitoring_snapshot_async ();
        const auto &actual = snapshot.result ().value ();
        same_peer_state =
          same_peer_state && *actual.local == source.topology ().local_descriptor ();
        for (const auto &[_, peer] : *actual.peers) {
            const auto published = source.topology ().peer (peer.descriptor.node_routing_id);
            same_peer_state =
              same_peer_state && published && published->descriptor == peer.descriptor
              && published->connection_id == peer.connection_id
              && published->admission_epoch == peer.admission_epoch
              && published->ready == peer.ready && published->liveness == peer.liveness;
        }
        observed_peers.push_back (actual.peers->size ());
        std::rethrow_exception (injected);
    });
    const auto before_first = source.topology ().observe_peer (first.node_routing_id) ();
    std::exception_ptr first_error;
    try {
        (void) source.admit_peer (first, {1}, now);
    }
    catch (...) {
        first_error = std::current_exception ();
    }
    EXPECT_TRUE (preserved (first_error));
    ASSERT_TRUE (source.topology ().peer (first.node_routing_id));
    ASSERT_TRUE (before_first.changed.await_ready ());
    EXPECT_TRUE (before_first.changed.result ());
    const auto before_second = source.topology ().observe_peer (second.node_routing_id) ();
    std::exception_ptr second_error;
    try {
        (void) source.admit_peer (second, {2}, now);
    }
    catch (...) {
        second_error = std::current_exception ();
    }
    EXPECT_TRUE (preserved (second_error));
    ASSERT_TRUE (source.topology ().peer (second.node_routing_id));
    ASSERT_TRUE (before_second.changed.await_ready ());
    EXPECT_TRUE (before_second.changed.result ());
    EXPECT_EQ ((std::vector<std::size_t>{1, 2}), observed_peers);
    const auto before_batch = source.topology ().observe_peer (first.node_routing_id) ();
    const auto tick =
      source.tick_liveness (now + mesh::service_liveness_registry_t::default_peer_timeout);
    const auto &terminal = tick.result ();
    EXPECT_FALSE (terminal);
    EXPECT_TRUE (preserved (terminal.exception ()));
    EXPECT_EQ ((std::vector<std::size_t>{1, 2, 0, 0}), observed_peers);
    EXPECT_EQ (0, on_lane);
    EXPECT_TRUE (same_peer_state);
    EXPECT_TRUE (source.topology ().peers ().empty ());
    ASSERT_TRUE (before_batch.changed.await_ready ());
    EXPECT_TRUE (before_batch.changed.result ());
    std::exception_ptr secondary;
    try {
        failures->rethrow_if_failed ();
    }
    catch (...) {
        secondary = std::current_exception ();
    }
    EXPECT_TRUE (preserved (secondary)); // Exactly one additional callback failure was reported.
    source.topology ().set_change_handler ({});
    source.close ();
}

TEST (CppFrameworkTopologyNotifications, DisconnectSurfacesKeepTheirCallbackFailureContainment)
{
    for (const std::string_view surface :
         {"raw", "raw-void", "endpoint", "endpoint-void", "intent", "intent-rid"}) {
        SCOPED_TRACE (surface);
        auto failures = std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
        mesh::service_node_descriptor_t descriptor{
          "notification-disconnect", {'s'}, 1, 1, "inproc://notification-disconnect", {{"X", 100}}};
        mesh::raw_mesh_node_options_t options{descriptor};
        options.runtime_failures = failures;
        mesh::raw_mesh_node_owner_t source (std::move (options));
        source.start ();
        auto remote = source.topology ().local_descriptor ();
        remote.node_routing_id = {'p'};
        remote.advertised_endpoint = "inproc://notification-disconnect-remote";
        ASSERT_EQ (
          mesh::peer_admission_result_t::admitted,
          source.admit_peer (remote, {1}, mesh::service_liveness_registry_t::clock_t::now ()));
        const auto before = source.topology ().observe_peer (remote.node_routing_id) ();
        int calls = 0;
        bool on_lane = true;
        std::size_t peers = 1;
        source.topology ().set_change_handler ([&] {
            ++calls;
            on_lane = zlink::framework::runtime::state_lane_t::current () != nullptr;
            auto snapshot = source.topology ().monitoring_snapshot_async ();
            peers = snapshot.result ().value ().peers->size ();
            throw std::runtime_error ("contained notification failure");
        });
        bool retained = true;
        EXPECT_NO_THROW ({
            if (surface == "raw")
                retained =
                  source.disconnect_peer (remote.node_routing_id, remote.advertised_endpoint);
            else if (surface == "raw-void")
                source.disconnect_peer (remote.advertised_endpoint);
            else if (surface == "endpoint")
                retained = source.disconnect_peer_endpoint (remote.node_routing_id,
                                                            remote.advertised_endpoint);
            else if (surface == "endpoint-void")
                source.disconnect_peer_endpoint (remote.advertised_endpoint);
            else if (surface == "intent")
                source.disconnect_peer_intent (remote.advertised_endpoint);
            else
                source.disconnect_peer_intent (zlink::routing_id_t::from (remote.node_routing_id),
                                               remote.advertised_endpoint, false);
        });
        if (surface == "intent" || surface == "intent-rid") {
            EXPECT_EQ (0, calls);
            EXPECT_TRUE (source.topology ().peer (remote.node_routing_id));
            EXPECT_FALSE (before.changed.await_ready ());
            source.topology ().set_change_handler ({});
            source.close ();
            continue;
        }
        if (surface == "raw" || surface == "endpoint")
            EXPECT_FALSE (retained);
        EXPECT_EQ (1, calls);
        EXPECT_FALSE (on_lane);
        EXPECT_EQ (0u, peers);
        EXPECT_FALSE (source.topology ().peer (remote.node_routing_id));
        ASSERT_TRUE (before.changed.await_ready ());
        EXPECT_TRUE (before.changed.result ());
        EXPECT_NO_THROW (failures->rethrow_if_failed ());
        source.topology ().set_change_handler ({});
        source.close ();
    }
}

TEST (ServiceTopologyPreparedFacts, ReadsDoNotRequestTopologyTurns)
{
    mesh::service_node_descriptor_t local{"prepared-facts",
                                          {'a'},
                                          1,
                                          1,
                                          "tcp://127.0.0.1:1",
                                          {{"X", 100}},
                                          mesh::service_node_state_t::serving};
    zlink::framework::runtime::state_lane_t topology_lane;
    mesh::service_topology_registry_t topology (topology_lane, local);
    auto remote = local;
    remote.node_routing_id = {'b'};
    ASSERT_EQ (mesh::peer_admission_result_t::admitted, topology.admit (remote, {1}));
    topology_lane.close ();

    // These are the facts read by the message receive/send paths (spec 08 §3 E2).
    EXPECT_NO_THROW (EXPECT_EQ (local, topology.local_descriptor ()));
    EXPECT_NO_THROW ({
        const auto peer = topology.peer (remote.node_routing_id);
        ASSERT_TRUE (peer);
        EXPECT_EQ (remote, peer->descriptor);
        EXPECT_EQ (std::vector<std::uint8_t>{1}, peer->connection_id);
    });
    EXPECT_NO_THROW (EXPECT_FALSE (topology.peer (std::array<std::uint8_t, 1>{'c'})));
}

TEST (ServiceTopologyPreparedFacts, PublishesChangesBeforeNotification)
{
    mesh::service_node_descriptor_t local{"prepared-facts",
                                          {'a'},
                                          1,
                                          1,
                                          "tcp://127.0.0.1:1",
                                          {{"X", 100}},
                                          mesh::service_node_state_t::serving};
    zlink::framework::runtime::state_lane_t topology_lane;
    mesh::service_topology_registry_t topology (topology_lane, local);
    auto remote = local;
    remote.node_routing_id = {'b'};
    std::shared_ptr<const mesh::admitted_peer_t> notified_peer;
    auto notified_local = local;
    int notifications = 0;
    topology.set_change_handler ([&] {
        notified_local = topology.local_descriptor ();
        notified_peer = topology.peer (remote.node_routing_id);
        ++notifications;
    });
    ASSERT_EQ (mesh::peer_admission_result_t::admitted, topology.admit (remote, {1}));
    ASSERT_TRUE (notified_peer);
    EXPECT_EQ (remote, notified_peer->descriptor);
    const auto retained = notified_peer;

    ++remote.descriptor_revision;
    remote.channels.front ().weight = 50;
    ASSERT_EQ (mesh::peer_admission_result_t::admitted,
               topology.admit (remote, {1}, mesh::service_liveness_registry_t::clock_t::now (),
                               protocol::service_command_t::kUpdate));
    ASSERT_TRUE (notified_peer);
    EXPECT_EQ (remote, notified_peer->descriptor);
    EXPECT_GT (notified_peer->admission_epoch, retained->admission_epoch);
    EXPECT_EQ (100, retained->descriptor.channels.front ().weight);
    EXPECT_EQ (mesh::peer_admission_result_t::duplicate_connection, topology.admit (remote, {1}));
    EXPECT_FALSE (topology.disconnect (remote.node_routing_id, {2}));
    EXPECT_EQ (2, notifications);

    ++local.descriptor_revision;
    local.state = mesh::service_node_state_t::draining;
    topology.publish_local (local);
    EXPECT_EQ (local, notified_local);
    ASSERT_TRUE (notified_peer);
    EXPECT_EQ (remote, notified_peer->descriptor);
    EXPECT_TRUE (topology.disconnect (remote.node_routing_id, {1}));
    EXPECT_FALSE (notified_peer);
    EXPECT_EQ (4, notifications);
    topology.set_change_handler ({});
}

TEST (ServiceTopologyPreparedFacts, ConcurrentReadsRetainCompleteDescriptors)
{
    mesh::service_node_descriptor_t local{"prepared-facts",
                                          {'a'},
                                          1,
                                          1,
                                          "tcp://127.0.0.1:1",
                                          {{"X", 100}},
                                          mesh::service_node_state_t::serving};
    zlink::framework::runtime::state_lane_t topology_lane;
    mesh::service_topology_registry_t topology (topology_lane, local);
    auto remote = local;
    remote.node_routing_id = {'b'};
    remote.active_capacity_used = static_cast<std::uint32_t> (remote.descriptor_revision);
    ASSERT_EQ (mesh::peer_admission_result_t::admitted, topology.admit (remote, {1}));
    const auto remote_routing_id = remote.node_routing_id;
    std::promise<void> reader_started;
    std::atomic<bool> writer_done = false;
    std::atomic<bool> incomplete_descriptor = false;
    std::jthread reader ([&] {
        auto retained = topology.peer (remote_routing_id);
        reader_started.set_value ();
        do {
            const auto peer = topology.peer (remote_routing_id);
            if (!peer
                || peer->descriptor.active_capacity_used != peer->descriptor.descriptor_revision)
                incomplete_descriptor.store (true);
        } while (!writer_done.load ());
        if (!retained || retained->descriptor.descriptor_revision != 1
            || retained->descriptor.active_capacity_used != 1)
            incomplete_descriptor.store (true);
    });
    reader_started.get_future ().wait ();
    constexpr int update_count = 64;
    for (int update = 0; update < update_count; ++update) {
        ++remote.descriptor_revision;
        remote.active_capacity_used = static_cast<std::uint32_t> (remote.descriptor_revision);
        EXPECT_EQ (mesh::peer_admission_result_t::admitted,
                   topology.admit (remote, {1}, mesh::service_liveness_registry_t::clock_t::now (),
                                   protocol::service_command_t::kUpdate));
    }
    writer_done.store (true);
    reader.join ();
    EXPECT_FALSE (incomplete_descriptor.load ());
}

template <typename T> T await_task (zlink::framework::task_t<T> task)
{
    return std::move (task).result ().value ();
}

std::vector<std::uint8_t> bytes (const std::string &value)
{
    return {value.begin (), value.end ()};
}

bool pump_until (mesh::raw_mesh_node_owner_t &source,
                 mesh::raw_mesh_node_owner_t &target,
                 const std::function<bool ()> &condition)
{
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    bool satisfied = condition ();
    while (!satisfied && std::chrono::steady_clock::now () < deadline) {
        const auto now = mesh::service_liveness_registry_t::clock_t::now ();
        (void) source.observe_routes ();
        (void) target.observe_routes ();
        (void) await_task (source.pump_one (now));
        (void) await_task (target.pump_one (now));
        std::this_thread::yield ();
        satisfied = condition ();
    }
    return satisfied;
}

std::optional<int> peer_channel_weight (mesh::raw_mesh_node_owner_t &source,
                                        const std::vector<std::uint8_t> &target_routing_id,
                                        const std::string &channel_name)
{
    const auto peer = source.topology ().peer (target_routing_id);
    if (!peer)
        return std::nullopt;
    for (const auto &channel : peer->descriptor.channels) {
        if (channel.name == channel_name)
            return channel.weight;
    }
    return std::nullopt;
}

void expect_successful_channel_request (mesh::raw_mesh_node_owner_t &source,
                                        mesh::raw_mesh_node_owner_t &target)
{
    using completion_t = std::pair<foundation::operation_terminal_t, std::vector<std::uint8_t>>;
    std::promise<completion_t> promise;
    auto completion = promise.get_future ();
    const protocol::application_payload_t request{"WeightRequest", "application/json",
                                                  bytes ("request")};
    ASSERT_TRUE (await_task (source.request_to_channel (
      "X", request, 2s,
      [&promise] (foundation::operation_terminal_t terminal,
                  ::zlink::framework::result_t<zlink::message_t> completion_payload) mutable {
          auto native_payload = std::move (completion_payload.value ());
          auto payload = native_payload.to_bytes ();
          promise.set_value ({terminal, std::move (payload)});
      })));

    zlink::framework::test::mailbox_claim_t claim;
    const auto request_deadline = std::chrono::steady_clock::now () + 2s;
    while (!claim && std::chrono::steady_clock::now () < request_deadline) {
        claim = zlink::framework::test::claim_mailbox (
          target.mailbox (), mesh::service_mailbox_domain_t::application, 1, 64u * 1024u);
        if (!claim) {
            ASSERT_NE (
              mesh::raw_mesh_pump_result_t::protocol_error,
              await_task (target.pump_one (mesh::service_liveness_registry_t::clock_t::now ())));
        }
    }
    ASSERT_TRUE (claim);
    ASSERT_EQ (1u, claim->records.size ());
    const protocol::application_payload_t reply{"WeightReply", "application/json", bytes ("reply")};
    ASSERT_TRUE (target.reply ((*claim->records.front ()), reply));
    ASSERT_TRUE (target.mailbox ().release (*claim));

    const auto reply_deadline = std::chrono::steady_clock::now () + 2s;
    while (completion.wait_for (0ms) != std::future_status::ready
           && std::chrono::steady_clock::now () < reply_deadline) {
        ASSERT_NE (
          mesh::raw_mesh_pump_result_t::protocol_error,
          await_task (source.pump_one (mesh::service_liveness_registry_t::clock_t::now (), false)));
    }
    ASSERT_EQ (std::future_status::ready, completion.wait_for (0ms));
    EXPECT_EQ (foundation::operation_terminal_t::completed, completion.get ().first);
}

TEST (CppFrameworkRouteMeshWeightUpdate, SoleTargetStopsAndResumesAfterLiveWeightChanges)
{
    auto context = std::make_shared<zlink::context_t> ();
    auto target_state = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::mesh_node_builder_state_t> ("weight-update-mesh");
    target_state->core_context = context;
    target_state->listen_endpoint = "inproc://weight-update-target";
    target_state->routing_id = zlink::routing_id_t::from ("weight-update-target");
    target_state->channels.emplace (
      "X", zlink::framework::detail::mesh_channel_registration_t{100, {}, true, true});
    zlink::framework::detail::mesh_node_runtime_t target_node (target_state);
    target_node.start ().result ().value ();
    auto &target = target_node.native_node ().transport ();

    mesh::service_node_descriptor_t source_descriptor;
    source_descriptor.mesh_name = "weight-update-mesh";
    source_descriptor.node_routing_id = bytes ("weight-update-source");
    source_descriptor.lifecycle_generation = 1;
    source_descriptor.descriptor_revision = 1;
    source_descriptor.advertised_endpoint = "inproc://weight-update-source";
    mesh::raw_mesh_node_owner_t source (
      zlink::framework::test::runtime_failure_options (
        zlink::framework::runtime::mesh::raw_mesh_node_options_t{std::move (source_descriptor)}),
      context);
    source.start ();

    const auto target_descriptor = target.topology ().local_descriptor ();
    source.expect_peer (target_descriptor);
    ASSERT_TRUE (source.connect_peer (target.endpoint (), target_descriptor));
    ASSERT_TRUE (pump_until (source, target, [&] {
        const auto peer = source.topology ().peer (target_descriptor.node_routing_id);
        return peer && peer->ready;
    }));

    expect_successful_channel_request (source, target);

    target_node.set_channel_weight ("X", 0);
    ASSERT_TRUE (pump_until (
      source, target,
      [&] { return peer_channel_weight (source, target_descriptor.node_routing_id, "X") == 0; }))
      << "peer did not receive the runtime weight-zero descriptor update";
    const protocol::application_payload_t rejected{"WeightRequest", "application/json",
                                                   bytes ("request")};
    const auto rejected_request =
      source.request_to_channel ("X", rejected, 2s, [] (auto, auto) {}).result ();
    EXPECT_FALSE (rejected_request);
    EXPECT_EQ (zlink::framework::framework_error_kind_t::unavailable,
               rejected_request.error_kind ());

    target_node.set_channel_weight ("X", 100);
    ASSERT_TRUE (pump_until (
      source, target,
      [&] { return peer_channel_weight (source, target_descriptor.node_routing_id, "X") == 100; }))
      << "peer did not receive the restored positive-weight descriptor update";
    expect_successful_channel_request (source, target);

    source.close ();
    target_node.stop ();
}

// A descriptor revision is read, published, and submitted to every admitted
// route in one owner turn, so a route never receives a lower revision after a
// higher one (wire-protocol §4 DescriptorRevision ordering).  The first
// publication pauses after the topology accepted it and before its UPDATE was
// submitted; a second weight change may not overtake it on the route.
TEST (CppFrameworkRouteMeshWeightUpdate, ConcurrentWeightChangesReachPeerInRevisionOrder)
{
    auto context = std::make_shared<zlink::context_t> ();
    auto target_state = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::mesh_node_builder_state_t> ("weight-order-mesh");
    target_state->core_context = context;
    target_state->listen_endpoint = "inproc://weight-order-target";
    target_state->routing_id = zlink::routing_id_t::from ("weight-order-target");
    target_state->channels.emplace (
      "X", zlink::framework::detail::mesh_channel_registration_t{100, {}, true, true});
    zlink::framework::detail::mesh_node_runtime_t target_node (target_state);
    target_node.start ().result ().value ();
    auto &target = target_node.native_node ().transport ();

    mesh::service_node_descriptor_t source_descriptor;
    source_descriptor.mesh_name = "weight-order-mesh";
    source_descriptor.node_routing_id = bytes ("weight-order-source");
    source_descriptor.lifecycle_generation = 1;
    source_descriptor.descriptor_revision = 1;
    source_descriptor.advertised_endpoint = "inproc://weight-order-source";
    const auto source_routing_id = source_descriptor.node_routing_id;
    mesh::raw_mesh_node_owner_t source (
      zlink::framework::test::runtime_failure_options (
        zlink::framework::runtime::mesh::raw_mesh_node_options_t{std::move (source_descriptor)}),
      context);
    source.start ();

    const auto target_descriptor = target.topology ().local_descriptor ();
    source.expect_peer (target_descriptor);
    ASSERT_TRUE (source.connect_peer (target.endpoint (), target_descriptor));
    ASSERT_TRUE (pump_until (source, target, [&] {
        const auto source_peer = source.topology ().peer (target_descriptor.node_routing_id);
        const auto target_peer = target.topology ().peer (source_routing_id);
        return source_peer && source_peer->ready && target_peer && target_peer->ready;
    }));

    std::promise<void> first_published;
    std::promise<void> second_finished;
    auto second_finished_signal = second_finished.get_future ().share ();
    std::atomic<int> publications{0};
    target.topology ().set_change_handler ([&] {
        if (publications.fetch_add (1) != 0)
            return;
        first_published.set_value ();
        // Without one owner turn the second change completes here, before
        // the first UPDATE is submitted.  With it, the second change waits
        // for this turn, and the bounded wait only ends the pause.
        (void) second_finished_signal.wait_for (1s);
    });

    std::thread first ([&] { target_node.set_channel_weight ("X", 50); });
    first_published.get_future ().wait ();
    std::thread second ([&] {
        target_node.set_channel_weight ("X", 100);
        second_finished.set_value ();
    });
    second.join ();
    first.join ();
    target.topology ().set_change_handler ({});

    ASSERT_TRUE (pump_until (source, target, [&] {
        return peer_channel_weight (source, target_descriptor.node_routing_id, "X") == 100;
    }));
    // Drain every UPDATE the source received.  A lower revision after the
    // higher one is stale: the source answers REJECT and the target drops it.
    const auto drain_deadline = std::chrono::steady_clock::now () + 200ms;
    while (std::chrono::steady_clock::now () < drain_deadline) {
        (void) await_task (source.pump_one (mesh::service_liveness_registry_t::clock_t::now ()));
        std::this_thread::yield ();
    }
    EXPECT_EQ (100, peer_channel_weight (source, target_descriptor.node_routing_id, "X"));
    expect_successful_channel_request (source, target);
    EXPECT_TRUE (target.topology ().peer (source_routing_id) != nullptr)
      << "the target dropped the peer after it received descriptor revisions out of order";

    source.close ();
    target_node.stop ();
}


struct channel_flow_handler_t
{
    std::string request (const std::string &value,
                         const zlink::framework::route_message_context_t &)
    {
        return value;
    }
    void send (const std::string &, const zlink::framework::route_message_context_t &) {}
};

class RouteMeshMessageFlow : public ::testing::TestWithParam<bool>
{
};

TEST_P (RouteMeshMessageFlow, RouteMeshRequestAndSendRecordAllReceiverStages)
{
    using namespace zlink::framework;
    auto observations = std::make_shared<test::telemetry_observations_t<message_flow_event_t>> ();
    dispatch_options_t options;
    options.message_flow (message_flow_log_mode_t::normal);
    detail::dispatch_options_access_t::set_observer_for_tests (
      options, [observations] (const auto &event) { observations->record (event); });
    auto context = std::make_shared<zlink::context_t> ();
    mesh::service_node_descriptor_t target_descriptor{"channel-flow",
                                                      bytes ("flow-target"),
                                                      1,
                                                      1,
                                                      "inproc://channel-flow-target",
                                                      {{"X", 100}},
                                                      mesh::service_node_state_t::serving};
    auto source_descriptor = target_descriptor;
    source_descriptor.node_routing_id = bytes ("flow-source");
    source_descriptor.advertised_endpoint = "inproc://channel-flow-source";
    source_descriptor.channels.clear ();
    mesh::raw_mesh_node_options_t target_options{target_descriptor};
    target_options.dispatch = options;
    mesh::raw_mesh_node_owner_t target (
      zlink::framework::test::runtime_failure_options (std::move (target_options)), context);
    mesh::raw_mesh_node_owner_t source (zlink::framework::test::runtime_failure_options (
                                          mesh::raw_mesh_node_options_t{source_descriptor}),
                                        context);
    target.start ();
    source.start ();
    source.expect_peer (target_descriptor);
    ASSERT_TRUE (source.connect_peer (target.endpoint (), target_descriptor));
    ASSERT_TRUE (pump_until (source, target, [&] {
        auto peer = source.topology ().peer (target_descriptor.node_routing_id);
        return peer && peer->ready;
    }));
    service_collection_t services;
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    serializers.add<std::string> (
      [] (const std::string &value) { return encoded_payload_t::from_string (value); },
      [] (const encoded_payload_t &value) { return value.to_string (); }, "application/json");
    detail::route_handler_registry_t handlers;
    handlers.on_request<channel_flow_handler_t, std::string, std::string> (
      "X", "FlowRequest", &channel_flow_handler_t::request);
    handlers.on_send<channel_flow_handler_t, std::string> ("X", "FlowSend",
                                                           &channel_flow_handler_t::send);
    detail::no_route_internal_packet_dispatcher_t no_internal;
    handler_registry_t filters;
    detail::route_packet_dispatcher_t dispatcher (
      "X", provider, serializers, handlers, no_internal, options, &filters,
      handler_dispatch_kind_t::channel_send, handler_dispatch_kind_t::channel_request);
    const bool request = GetParam ();
    test::acknowledge_delivery ();
    observations->clear ();
    runtime::messaging::envelope_header_t outbound;
    outbound.kind = request ? runtime::messaging::message_kind_t::request
                            : runtime::messaging::message_kind_t::command;
    outbound.channel_name = "X";
    outbound.message_name = request ? "FlowRequest" : "FlowSend";
    outbound.correlation_id = request ? "channel-flow-correlation" : "";
    outbound.flow_id = "01890a5d-ac96-774b-bcce-b302099a8057";
    outbound.flow_origin = flow_origin_t::application;
    auto outbound_parts = runtime::messaging::envelope_codec_t{}.encode_raw_body_parts (
      outbound, zlink::message_t::from ("body"));
    auto payload =
      protocol::application_payload_t::from_parts (std::move (outbound_parts).take_items ());
    auto replied = std::make_shared<std::promise<void>> ();
    auto reply = replied->get_future ();
    if (request)
        ASSERT_TRUE (await_task (source.request_to_channel (
          "X", payload, 2s, [replied] (auto, auto) { replied->set_value (); })));
    else
        ASSERT_TRUE (await_task (source.send_to_channel ("X", payload)));
    zlink::framework::test::mailbox_claim_t claim;
    ASSERT_TRUE (pump_until (source, target, [&] {
        if (!claim)
            claim = zlink::framework::test::claim_mailbox (
              target.mailbox (), mesh::service_mailbox_domain_t::application, 1, 64u * 1024u);
        return static_cast<bool> (claim);
    }));
    auto &received = *claim->records.front ();
    auto parts = protocol::decode_service_multipart (received.parts ()[1].copy ());
    runtime::messaging::message_parts_t encoded (std::move (parts));
    auto header = runtime::messaging::envelope_codec_t{}.decode_header (encoded, true).value ();
    header.kind = request ? runtime::messaging::message_kind_t::request
                          : runtime::messaging::message_kind_t::command;
    header.channel_name = "X";

    auto result = dispatcher
                    .dispatch ({zlink::routing_id_t::from ("flow-source"),
                                received.correlation,
                                std::move (encoded),
                                {}},
                               std::move (header))
                    .result ();
    ASSERT_TRUE (result);
    test::acknowledge_delivery ();
    const auto events = observations->snapshot ();
    ASSERT_EQ (4u, events.size ());
    EXPECT_EQ (message_flow_outcome_t::received, events[0].outcome);
    EXPECT_EQ (message_flow_outcome_t::admitted, events[1].outcome);
    EXPECT_EQ (message_flow_outcome_t::dispatched, events[2].outcome);
    EXPECT_EQ (request ? message_flow_outcome_t::replied : message_flow_outcome_t::completed,
               events[3].outcome);
    for (const auto &event : events) {
        EXPECT_EQ (outbound.flow_id, event.flow_id);
        EXPECT_EQ (events.front ().correlation_id.value_or (""),
                   event.correlation_id.value_or (""));
    }
    if (request)
        ASSERT_TRUE (target.reply (received, protocol::application_payload_t{
                                               "FlowReply", "application/json", bytes ("reply")}));
    ASSERT_TRUE (target.mailbox ().release (*claim));
    if (request)
        ASSERT_TRUE (pump_until (
          source, target, [&] { return reply.wait_for (0ms) == std::future_status::ready; }));

    source.close ();
    target.close ();
}

INSTANTIATE_TEST_SUITE_P (Modes, RouteMeshMessageFlow, ::testing::Values (false, true));

} // namespace
