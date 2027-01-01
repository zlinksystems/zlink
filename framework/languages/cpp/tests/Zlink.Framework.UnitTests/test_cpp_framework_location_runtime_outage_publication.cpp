/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/location_runtime_auto_connect_fixture.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/location_runtime_test_access.hpp"
#include "../support/location_reclaim_clock.hpp"

#include "../support/runtime_metric_contract.hpp"
#include "../support/manual_deadlines.hpp"
#include "../support/allocation_counter.hpp"
#include "../support/manual_internal_scheduler.hpp"

#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/utils/available_processor_count.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/execution/serial_handler_participant.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/locations/location_auto_connect_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include <zlink/framework/contracts/configuration/detail/framework_options_validation.hpp>

#include <zlink/framework/contracts/configuration/app.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdio>
#include <future>
#include <latch>
#include <stop_token>
#include <thread>
#include "../support/location_runtime_outage_fixture.hpp"

namespace zlink::framework::runtime
{
namespace
{
TEST_P (StoreOutage, OrdinaryPublicationTransfersCallbackWithoutStart)
{
    for (const bool confirmed : {false, true}) {
        location_runtime_t runtime (store (), options,
                                    confirmed ? "callback-confirmed" : "callback-unconfirmed");
        claim (runtime);
        auto builder = test::runtime_failure_builder ();
        handler_registry_t handlers;
        serializer_registry_t serializers;
        auto failures = std::make_shared<runtime_failure_collector_t> ();
        unsigned publications = 0;
        location_auto_connect_host_service_t service (
          failures, builder.message_bus (), {}, handlers, serializers,
          [] { return framework_runtime_state_t::serving; }, {}, {}, {}, {},
          [&] (auto intent, auto, auto) {
              ++publications;
              EXPECT_EQ (location_write_intent_t::renew, intent);
              return task_t<bool> (result_t<bool>::success (confirmed));
          });
        EXPECT_EQ (confirmed,
                   location_auto_connect_test_access_t::publish_without_start (service, runtime)
                     .result ()
                     .value ());
        EXPECT_EQ (1u, publications);
        EXPECT_EQ (confirmed,
                   runtime
                     .republish_descriptors (location_write_intent_t::renew, {},
                                             clock_now.load () + options.owner_lease_renew_timeout)
                     .result ()
                     .value ()
                     .has_value ());
        EXPECT_EQ (2u, publications);
        EXPECT_EQ (confirmed,
                   location_auto_connect_test_access_t::publish_without_start (service, runtime)
                     .result ()
                     .value ());
        EXPECT_EQ (3u, publications);
        service.stop ();
        EXPECT_FALSE (
          runtime
            .republish_descriptors (location_write_intent_t::renew, {},
                                    clock_now.load () + options.owner_lease_renew_timeout)
            .result ()
            .value ());
        EXPECT_EQ (3u, publications);
        failures->rethrow_if_failed ();
    }
}

TEST_P (StoreOutage, FirstPublicationWaitsForRenewalObservation)
{
    location_runtime_t runtime (store (), options, "first-publication-owner");
    // As the host does before it starts: the host stays closed until its descriptor is stored.
    runtime.configure_host (true);
    claim (runtime);
    serializer_registry_t serializers;
    mesh_node_host_service_t host (std::make_shared<runtime_failure_collector_t> (), {},
                                   serializers);
    mesh_node_host_service_test_access_t::configure (
      host, std::shared_ptr<location_repository_t> (&store (), [] (auto *) {}), runtime);
    runtime
      .set_descriptor_publisher ([&] (auto intent, auto cancellation, auto deadline) {
          return host.republish_after_store_recovery (intent, cancellation, deadline);
      })
      .result ()
      .value ();
    const auto observed = runtime.owner_lease_observation ();
    const auto [unchanged, ordinary] = runtime.descriptor_publication_observation (observed);
    EXPECT_EQ (observed, unchanged);
    EXPECT_FALSE (
      runtime
        .republish_descriptors (ordinary, {}, clock_now.load () + options.owner_lease_renew_timeout)
        .result ()
        .value ());
    const auto listed = [&] {
        return store ().list_mesh_nodes_core ("publication-mesh").result ().value ().items.size ();
    };
    EXPECT_EQ (0u, listed ());
    EXPECT_FALSE (runtime.owner_lease_usable ());
    EXPECT_FALSE (store ().list_mesh_nodes ("publication-mesh").result ());
    advance (1ms);
    renew (runtime);
    const auto [renewed, retry] = runtime.descriptor_publication_observation (observed);
    EXPECT_NE (observed, renewed);
    EXPECT_TRUE (
      runtime
        .republish_descriptors (retry, {}, clock_now.load () + options.owner_lease_renew_timeout)
        .result ()
        .value ());
    EXPECT_EQ (1u, listed ());
    EXPECT_TRUE (runtime.owner_lease_healthy ());
    EXPECT_TRUE (runtime.owner_lease_usable ());
    EXPECT_EQ (1u, store ().list_mesh_nodes ("publication-mesh").result ().value ().items.size ());
}

TEST_P (StoreOutage, HostOpensWithItsFirstConfirmedPublication)
{
    for (const bool confirmed : {false, true}) {
        location_runtime_t runtime (store (), options,
                                    confirmed ? "startup-confirmed" : "startup-waiting");
        unsigned publications = 0;
        runtime
          .set_descriptor_publisher ([&] (auto intent, auto, auto) {
              ++publications;
              EXPECT_EQ (location_write_intent_t::renew, intent);
              return task_t<bool> (result_t<bool>::success (confirmed));
          })
          .result ()
          .value ();
        claim (runtime);
        const auto initial = *lease_access::snapshot (runtime)->token;
        EXPECT_EQ (0u, publications);
        EXPECT_FALSE (runtime.owner_lease_usable ());
        advance (1ms);
        renew (runtime);
        EXPECT_EQ (initial.lease_generation,
                   lease_access::snapshot (runtime)->token->lease_generation);
        // Only the startup of the host makes the first publication.
        EXPECT_EQ (0u, publications);
        EXPECT_FALSE (runtime.owner_lease_usable ());
        EXPECT_EQ (confirmed,
                   runtime
                     .republish_descriptors (location_write_intent_t::renew, {},
                                             clock_now.load () + options.owner_lease_renew_timeout)
                     .result ()
                     .value ()
                     .has_value ());
        EXPECT_EQ (1u, publications);
        EXPECT_TRUE (runtime.owner_lease_healthy ());
        EXPECT_EQ (confirmed, runtime.owner_lease_usable ());
    }
}

// Location runtime §5.1: a host that joins a replaced Store has another owner ID there.
TEST_P (StoreOutage, OnlyTheSameExecutionRejoinsItsDescriptorWithoutWaiting)
{
    const auto owner = [&] (const char *id) {
        return std::get<owner_lease_claimed_t> (
                 store ().claim_owner_lease (id, options.owner_lease_ttl).result ().value ())
          .token;
    };
    const auto first = owner ("rejoin-first");
    const auto next = owner ("rejoin-next");
    mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = "rejoin-mesh";
    descriptor.rid = zlink::routing_id_t::from ("rejoin-node");
    descriptor.endpoint = "inproc://rejoin-node";
    descriptor.security_identity = "default";
    descriptor.activation_concurrency.limit = 1;
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    const auto rejoin = [&] (const location_owner_token_t &token, std::uint64_t lifecycle) {
        auto copy = descriptor;
        copy.owner_id = token.owner_id;
        copy.lease_generation = token.lease_generation;
        copy.lifecycle_generation = lifecycle;
        ++descriptor.descriptor_revision;
        return store ()
          .update_mesh_node (copy, location_write_intent_t::rejoin)
          .result ()
          .value ()
          .status;
    };
    // The replaced Store may hold no row, or the one that this execution wrote before.
    EXPECT_EQ (location_write_status_t::stored, rejoin (first, 1));
    EXPECT_EQ (location_write_status_t::stored, rejoin (next, 1));
    // Another execution holds the RID.
    EXPECT_EQ (location_write_status_t::rejected_conflict, rejoin (first, 2));
    const auto rows = store ().list_mesh_nodes ("rejoin-mesh").result ().value ().items;
    ASSERT_EQ (1u, rows.size ());
    EXPECT_EQ (next.owner_id, rows.front ().owner_id);
    EXPECT_EQ (1u, rows.front ().lifecycle_generation);
}

TEST_P (StoreOutage, CachedBoundSpotRoutePerActor)
{
    registered_owner (false, -1);
}

TEST_P (StoreOutage, CachedBoundSpotRouteSpotWide)
{
    registered_owner (true, -1);
}

TEST (ZLinkFrameworkLocationRuntime, ReopenedParentRunsThousandHeldTurnsWithOneControlTurnEach)
{
    for (bool shared : {false, true}) {
        test::manual_internal_scheduler_t scheduler;
        auto parent = std::make_shared<serial_execution_queue_t> (
          scheduler, serial_execution_queue_options_t{},
          serial_execution_queue_t::error_handler_t{},
          shared ? serial_lane_policy_t::spot_wide () : serial_lane_policy_t::per_actor_spot ());
        auto child = std::make_shared<serial_execution_queue_t> (scheduler);
        bool open = true;
        parent->set_execution_policy ([&] { return open; });
        child->set_execution_policy ([] { return true; });
        child->attach_spot_gate (parent);
        scheduler.run_all ();
        unsigned calls = 0;
        for (unsigned i = 0; i != 1000; ++i)
            ASSERT_TRUE (child->try_post ("held", [&] { ++calls; }));
        open = false;
        EXPECT_FALSE (child->try_post ("new-while-closed", [] {}));
        scheduler.run_all ();
        EXPECT_EQ (0u, calls);
        open = true;
        parent->execution_operation_changed ();
        child->execution_operation_changed ();
        // One for each queue and none for each message.
        EXPECT_LE (scheduler.pending_work (), 2u);
        scheduler.run_all ();
        EXPECT_EQ (1000u, calls);
        EXPECT_EQ (0u, scheduler.pending_work ());
        child->cancel_pending ();
        parent->cancel_pending ();
        scheduler.run_all ();
    }
}

INSTANTIATE_TEST_SUITE_P (BothRepositories, StoreOutage, ::testing::Bool ());

TEST (ZLinkFrameworkLocationRuntime, OwnerIsolationTimeoutIsStartupCopy)
{
    location_options_t positional{7s};
    EXPECT_EQ (7s, positional.owner_lease_renew_interval);
    EXPECT_FALSE (positional.owner_isolation_timeout);
    app_t app;
    auto &builder = app.add_zlink_framework ();
    EXPECT_FALSE (builder.location_options ().owner_isolation_timeout);
    builder.configure_locations ().owner_isolation_timeout = 90s;
    auto options = builder.location_options ();
    detail::validate_location_options (options);
    in_memory_location_repository_t store;
    location_runtime_t runtime (store, options, "startup-owner");
    options.owner_isolation_timeout = 80s;
    builder.configure_locations ().owner_isolation_timeout = 80s;
    EXPECT_EQ (90s, runtime.options ().owner_isolation_timeout);
    static_assert (std::is_const_v<std::remove_reference_t<decltype (runtime.options ())>>);
}
} // namespace
} // namespace zlink::framework::runtime
