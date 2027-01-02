/* SPDX-License-Identifier: Elastic-2.0 */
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
#include "../support/location_runtime_mesh_host_test_access.hpp"

namespace zlink::framework::runtime
{
namespace
{
TEST_P (StoreOutage, RuntimeStopPreventsQueuedOwnerCleanupPerActor)
{
    registered_owner (false, -3);
}

TEST_P (StoreOutage, RuntimeStopPreventsQueuedOwnerCleanupSpotWide)
{
    registered_owner (true, -3);
}

TEST_P (StoreOutage, RegisteredObjectOwnerPerActor)
{
    registered_owner (false);
}

TEST_P (StoreOutage, RegisteredObjectOwnerSpotWide)
{
    registered_owner (true);
}

TEST_P (StoreOutage, BusyOwnerLaneCannotDelayTheDiscard)
{
    location_runtime_t runtime (store (), options, "busy-lane-owner");
    claim (runtime);
    auto scheduler = std::make_shared<test::manual_internal_scheduler_t> ();
    auto node = test::runtime_failure_fixture<detail::spot_node_builder_state_t> ("contended");
    node->worker_executor = scheduler;
    detail::spot_node_runtime_t owner (node);
    location_lifecycle_t lifecycle (runtime);
    owner.bind_location_lifecycle (lifecycle);
    auto context = std::make_shared<detail::spot_context_state_t> ();
    context->node = node;
    context->lane_owner = node;
    context->serial_executor = scheduler;
    context->spot_id = spot_id_t ("contended-spot");
    context->mesh_name = "contended";
    context->node_rid = node_rid_t::from_string ("contended-node");
    node->spot_contexts_by_id.emplace ("contended-spot",
                                       detail::spot_context_access_t::create (context));
    auto gate = context->ensure_spot_serial_executor ()->spot_queue ();
    int calls = 0;
    ASSERT_TRUE (gate->try_post ("before-the-loss", [&] { ++calls; }));
    scheduler->run_all ();
    ASSERT_EQ (1, calls);
    std::latch entered (1), released (1);
    auto held = std::async (std::launch::async, [&] {
        node->lane.run_sync ([&] {
            entered.count_down ();
            released.wait ();
        });
    });
    entered.wait ();
    lose_lease (runtime);
    EXPECT_TRUE (gate->try_post ("while-the-owner-lane-is-busy", [&] { ++calls; }));
    scheduler->run_all ();
    released.count_down ();
    held.get ();
    EXPECT_EQ (1, calls);
    gate->cancel_pending ();
    scheduler->run_all ();
    node->lane.run_sync ([&] {
        node->spot_contexts_by_id.clear ();
        context->node.reset ();
    });
}

TEST_P (StoreOutage, PolicyOutlivesTheRuntimeAndStillCloses)
{
    auto runtime = std::make_unique<location_runtime_t> (store (), options, "policy-lifetime");
    claim (*runtime);
    test::manual_internal_scheduler_t scheduler;
    auto gate = std::make_shared<serial_execution_queue_t> (scheduler);
    gate->set_execution_policy (runtime->execution_policy ());
    auto writer = gate->ready_confirmation ();
    ASSERT_TRUE (writer);
    writer (clock_now.load ());
    int calls = 0;
    ASSERT_TRUE (gate->try_post ("queued-before-the-runtime-ended", [&] { ++calls; }));
    runtime.reset ();
    // Nothing renews any more; the clock alone closes the host.
    advance (options.owner_lease_renew_interval + options.owner_lease_renew_timeout + 1s);
    EXPECT_FALSE (gate->try_post ("after-the-runtime-ended", [&] { ++calls; }));
    const auto rejected = gate->try_post_cancellable_async (
      "cancellable-after-the-runtime-ended", [] (auto complete) { complete ([] {}); }, [] {});
    ASSERT_FALSE (rejected);
    EXPECT_EQ (framework_error_kind_t::shutting_down, rejected.error_kind ());
    scheduler.run_all ();
    EXPECT_EQ (0, calls);
    gate->cancel_pending ();
    scheduler.run_all ();
    gate.reset ();
    writer (clock_now.load ());
}

TEST_P (StoreOutage, RenewalWithoutAnAnswerDiscardsNothing)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    enum class failure_t
    {
        error,
        error_with_exact_read,
        timeout
    };
    for (const auto failure :
         {failure_t::error, failure_t::error_with_exact_read, failure_t::timeout}) {
        const auto name = "unanswered-owner-" + std::to_string (static_cast<int> (failure));
        SCOPED_TRACE (name);
        location_runtime_t runtime (store (), options, name);
        claim (runtime);
        std::atomic_uint discards = 0;
        runtime.on_execution_discard ([&] (auto) { ++discards; }).result ().value ();
        test::manual_internal_scheduler_t scheduler;
        serial_execution_queue_t queue (scheduler);
        const auto policy = runtime.execution_policy ();
        const auto token = *lease_access::snapshot (runtime)->token;
        advance (options.owner_lease_renew_interval);
        switch (failure) {
            case failure_t::error:
                unreachable (true);
                renew (runtime);
                unreachable (false);
                break;
            case failure_t::error_with_exact_read:
                provider.fail_next_read = memory.fail_renew = true;
                renew (runtime);
                EXPECT_FALSE (provider.fail_next_read.exchange (false) && GetParam ());
                memory.fail_renew = false;
                break;
            case failure_t::timeout:
                provider.hold_read = memory.hold_renew = true;
                lease_access::heartbeat (runtime, clock_now.load (), [&] {
                    advance (options.owner_lease_renew_timeout);
                    provider.hold_read = memory.hold_renew = false;
                    provider.resume.complete (result_t<void>::success ());
                    memory.resume.complete (result_t<void>::success ());
                });
                flush (runtime);
                break;
        }
        ASSERT_TRUE (lease_access::snapshot (runtime)->token);
        EXPECT_EQ (token.lease_generation,
                   lease_access::snapshot (runtime)->token->lease_generation);
        EXPECT_EQ (status_t::allowed, policy (queue));
        advance (1s);
        renew (runtime);
        EXPECT_TRUE (runtime.owner_lease_healthy ());
        EXPECT_EQ (token.lease_generation,
                   lease_access::snapshot (runtime)->token->lease_generation);
        EXPECT_EQ (status_t::allowed, policy (queue));
        runtime.stop ();
        EXPECT_EQ (0u, discards.load ());
    }
}

// §5.1: the host has a companion that uses the same Store, so rule 3 does not apply.
TEST_P (StoreOutage, HostWithACompanionRunsItsObjectsThroughAnyOutage)
{
    location_runtime_t runtime (store (), options, "companion-owner");
    open_host (runtime);
    add_object_host ("host-mesh", "another-host");
    list_hosts (runtime);
    const auto confirmed = runtime.owner_lease_renewed_at ();
    ASSERT_TRUE (confirmed);
    const auto store_id = store ().remembered_store_id ();
    ASSERT_TRUE (store_id);
    const peer_connection_t peer{"host-mesh", {1}, {1}};
    lease_access::right (runtime).peer_ready (peer);
    lease_access::right (runtime).probe_acknowledged (peer, execution_right_t::no_confirmation,
                                                      store_time_t{*store_id, *confirmed});
    std::atomic_uint discards = 0;
    runtime.on_execution_discard ([&] (auto) { ++discards; }).result ().value ();
    test::manual_internal_scheduler_t scheduler;
    auto object = std::make_shared<serial_execution_queue_t> (scheduler);
    object->set_execution_policy (runtime.execution_policy ());
    const auto token = *lease_access::snapshot (runtime)->token;

    unreachable (true);
    unsigned calls = 0;
    for (unsigned turn = 1; turn != 11; ++turn) {
        run_for (runtime, options.owner_lease_ttl * 2);
        ASSERT_TRUE (object->try_post ("during-the-outage", [&] { ++calls; }));
        scheduler.run_all ();
        ASSERT_EQ (turn, calls);
    }

    unreachable (false);
    advance (options.owner_lease_renew_interval);
    renew (runtime);
    EXPECT_TRUE (runtime.owner_lease_healthy ());
    EXPECT_EQ (token.lease_generation, lease_access::snapshot (runtime)->token->lease_generation);
    ASSERT_TRUE (object->try_post ("after-the-outage", [&] { ++calls; }));
    scheduler.run_all ();
    EXPECT_EQ (11u, calls);
    runtime.stop ();
    EXPECT_EQ (0u, discards.load ());
    object->cancel_pending ();
    scheduler.run_all ();
}

TEST_P (StoreOutage, IsolatedHostClosesAndThenDiscardsOnce)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    location_runtime_t runtime (store (), options, "isolated-owner");
    open_host (runtime);
    add_object_host ("host-mesh", "another-host");
    list_hosts (runtime);
    std::atomic_uint discards = 0;
    runtime.on_execution_discard ([&] (auto) { ++discards; }).result ().value ();
    test::manual_internal_scheduler_t scheduler;
    serial_execution_queue_t queue (scheduler);
    const auto old = runtime.execution_policy ();
    const auto token = *lease_access::snapshot (runtime)->token;
    const auto isolation = detail::effective_owner_isolation_timeout (options);

    unreachable (true);
    run_for (runtime, isolation - options.owner_lease_renew_interval);
    EXPECT_EQ (status_t::allowed, old (queue));
    EXPECT_TRUE (runtime.owner_lease_usable ());
    run_for (runtime, options.owner_lease_renew_interval);
    EXPECT_EQ (status_t::stopped, old (queue));
    EXPECT_FALSE (runtime.owner_lease_usable ());
    run_for (runtime,
             execution_right_t::isolated_discard_delay - options.owner_lease_renew_interval);
    EXPECT_EQ (status_t::stopped, old (queue));
    EXPECT_EQ (0u, discards.load ());
    run_for (runtime, options.owner_lease_renew_interval);
    EXPECT_EQ (status_t::ownership_lost, old (queue));
    EXPECT_TRUE (eventually ([&] { return discards == 1; }));
    run_for (runtime, isolation);
    EXPECT_FALSE (runtime.owner_lease_usable ());

    unreachable (false);
    advance (options.owner_lease_renew_interval);
    renew (runtime);
    // The host opens with the same lease, but not for the objects that it discarded.
    EXPECT_EQ (token.lease_generation, lease_access::snapshot (runtime)->token->lease_generation);
    EXPECT_TRUE (runtime.owner_lease_usable ());
    EXPECT_EQ (status_t::ownership_lost, old (queue));
    EXPECT_EQ (status_t::allowed, runtime.execution_policy () (queue));
    runtime.stop ();
    EXPECT_EQ (1u, discards.load ());
}

TEST_P (StoreOutage, ExactReadIsNoRenewalForAnIsolatedHost)
{
    location_runtime_t runtime (store (), options, "exact-read-owner");
    open_host (runtime);
    add_object_host ("host-mesh", "another-host");
    list_hosts (runtime);
    const auto isolated_at =
      clock_now.load () + detail::effective_owner_isolation_timeout (options);
    while (clock_now.load () < isolated_at) {
        EXPECT_TRUE (runtime.owner_lease_usable ());
        advance (options.owner_lease_renew_interval);
        expire (runtime);
        // The renewal fails and the read after it finds the lease.
        provider.fail_next_read = memory.fail_renew = true;
        renew (runtime);
    }
    EXPECT_FALSE (runtime.owner_lease_usable ());
}

// §5.1: nobody can take the objects while no other host of the namespace creates objects.
TEST_P (StoreOutage, OnlyAnotherObjectHostOfTheNamespaceIsolatesTheHost)
{
    location_runtime_t runtime (store (), options, "namespace-owner");
    open_host (runtime);
    const auto token = *lease_access::snapshot (runtime)->token;
    mesh_node_descriptor_t own;
    own.mesh_name = "a-mesh";
    own.rid = zlink::routing_id_t::from ("own-node");
    own.lifecycle_generation = own.descriptor_revision = 1;
    own.endpoint = "tcp://127.0.0.1:7003";
    own.owner_id = token.owner_id;
    own.lease_generation = token.lease_generation;
    own.object_role = object_role_t::server;
    own.security_identity = "default";
    own.state = framework_runtime_state_t::serving;
    ASSERT_EQ (location_write_status_t::stored,
               store ()
                 .update_mesh_node (own, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    // Every page holds one record, so another host is on a later page.
    provider.scan_limit = memory.scan_limit = 1;
    add_object_host ("a-mesh", "host-without-objects", object_role_t::client);
    const auto isolation = detail::effective_owner_isolation_timeout (options);
    list_hosts (runtime);
    unreachable (true);
    run_for (runtime, isolation * 5);
    EXPECT_TRUE (runtime.owner_lease_usable ());

    unreachable (false);
    add_object_host ("b-mesh", "another-host");
    advance (options.owner_lease_renew_interval);
    list_hosts (runtime);
    unreachable (true);
    run_for (runtime, isolation);
    EXPECT_FALSE (runtime.owner_lease_usable ());
}

TEST_P (StoreOutage, StoreTimeOfAPeerAtTheExpiryDiscards)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    location_runtime_t runtime (store (), options, "peer-time-owner");
    claim (runtime);
    std::atomic_uint discards = 0;
    runtime.on_execution_discard ([&] (auto) { ++discards; }).result ().value ();
    test::manual_internal_scheduler_t scheduler;
    serial_execution_queue_t queue (scheduler);
    const auto old = runtime.execution_policy ();
    const auto lease = std::get<owner_lease_found_t> (
      store ().read_owner_lease (runtime.owner_id ()).result ().value ());
    const auto store_id = store ().remembered_store_id ();
    ASSERT_TRUE (store_id);
    const peer_connection_t peer{"host-mesh", {1}, {1}};
    auto &right = lease_access::right (runtime);
    right.peer_ready (peer);
    unreachable (true);
    right.probe_acknowledged (peer, execution_right_t::no_confirmation,
                              store_time_t{*store_id, lease.lease_expires_at - 1ms});
    flush (runtime);
    EXPECT_EQ (status_t::allowed, old (queue));
    right.probe_acknowledged (peer, execution_right_t::no_confirmation,
                              store_time_t{*store_id, lease.lease_expires_at});
    flush (runtime);
    EXPECT_EQ (status_t::ownership_lost, old (queue));
    EXPECT_FALSE (runtime.owner_lease_usable ());
    runtime.stop ();
    EXPECT_EQ (1u, discards.load ());
}

// §5.1 rule 4: only a companion of the same Store has to answer, and only the current probe counts.
TEST_P (StoreOutage, StalledHostOpensAfterARenewalAndTheAnswersOfItsCompanions)
{
    std::mutex mutex;
    std::vector<std::pair<peer_connection_t, std::uint64_t>> asked;
    const auto questions = [&] {
        const std::lock_guard lock (mutex);
        return asked;
    };
    location_runtime_t runtime (store (), options, "asking-owner");
    open_host (runtime);
    runtime
      .on_peer_confirmation ([&] (const peer_connection_t &connection, std::uint64_t number) {
          const std::lock_guard lock (mutex);
          asked.emplace_back (connection, number);
      })
      .result ()
      .value ();
    const auto confirmed = runtime.owner_lease_renewed_at ();
    const auto store_id = store ().remembered_store_id ();
    ASSERT_TRUE (confirmed && store_id);
    const peer_connection_t companion{"host-mesh", {1}, {1}}, other{"host-mesh", {2}, {2}};
    auto &right = lease_access::right (runtime);
    right.peer_ready (companion);
    right.peer_ready (other);
    right.probe_acknowledged (companion, execution_right_t::no_confirmation,
                              store_time_t{*store_id, *confirmed});
    flush (runtime);
    EXPECT_FALSE (lease_access::renewal_requested (runtime));

    stall (runtime);
    EXPECT_TRUE (lease_access::renewal_requested (runtime));
    ASSERT_TRUE (eventually ([&] { return !questions ().empty (); }));
    const auto question = questions ().front ();
    EXPECT_EQ (companion, question.first);
    // The renewal has to end, but it need not succeed.
    unreachable (true);
    renew (runtime);
    EXPECT_FALSE (runtime.owner_lease_usable ());
    right.probe_acknowledged (companion, execution_right_t::no_confirmation, std::nullopt);
    EXPECT_FALSE (runtime.owner_lease_usable ());
    right.probe_acknowledged (companion, question.second, std::nullopt);
    flush (runtime);
    EXPECT_TRUE (runtime.owner_lease_usable ());
    runtime.stop ();
    EXPECT_EQ (1u, questions ().size ());
}

// The host itself ends the objects of a stopped runtime.
TEST_P (StoreOutage, StoppedRuntimeRequestsNoDiscardForAnExpiredLease)
{
    location_runtime_t runtime (store (), options, "stopped-expiry-owner");
    claim (runtime);
    std::atomic_uint discards = 0;
    runtime.on_execution_discard ([&] (auto) { ++discards; }).result ().value ();
    const auto lease = std::get<owner_lease_found_t> (
      store ().read_owner_lease (runtime.owner_id ()).result ().value ());
    const auto store_id = store ().remembered_store_id ();
    ASSERT_TRUE (store_id);
    const peer_connection_t peer{"host-mesh", {1}, {1}};
    auto &right = lease_access::right (runtime);
    right.peer_ready (peer);
    runtime.stop ();
    const auto term = right.decision ().term;
    right.probe_acknowledged (peer, execution_right_t::no_confirmation,
                              store_time_t{*store_id, lease.lease_expires_at});
    EXPECT_NE (term, right.decision ().term);
    flush (runtime);
    EXPECT_TRUE (
      eventually ([&] { return lease_access::pending_store_operations (runtime) == 0; }));
    EXPECT_EQ (0u, discards.load ());
}

// The lease found later may be the one that the first request made.
TEST_F (StoreOutage, ClaimWithoutAnAnswerCountsFromItsStart)
{
    location_runtime_t runtime (repository, options, "lost-claim-owner");
    runtime.configure_host (true);
    lease_access::clock (runtime, [this] { return clock_now.load (); });
    const auto claimed_at = clock_now.load ();
    provider.lose_claim_answer = true;
    renew (runtime);
    ASSERT_FALSE (provider.lose_claim_answer);
    ASSERT_FALSE (lease_access::snapshot (runtime)->token);
    advance (options.owner_lease_renew_interval);
    unreachable (false);
    renew (runtime);
    ASSERT_TRUE (lease_access::snapshot (runtime)->token);
    ASSERT_TRUE (runtime
                   .republish_descriptors (location_write_intent_t::renew, {},
                                           clock_now.load () + options.owner_lease_renew_timeout)
                   .result ()
                   .value ());
    ASSERT_TRUE (
      eventually ([&] { return lease_access::pending_store_operations (runtime) == 0; }));
    runtime.object_hosts_listed ("host-mesh", {"another-host"}).result ().value ();

    unreachable (true);
    const auto isolated_at = claimed_at + detail::effective_owner_isolation_timeout (options);
    run_for (runtime, isolated_at - clock_now.load () - 1ms);
    EXPECT_TRUE (runtime.owner_lease_usable ());
    run_for (runtime, 1ms);
    EXPECT_FALSE (runtime.owner_lease_usable ());
}

// Rule 2 with the Store time of any answer, here of a list that has nothing to do with the lease.
TEST_F (StoreOutage, AnswerOfTheStoreAtTheExpiryDiscards)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    const location_reclaim_test_access_t store_clock;
    store_clock.bind (*provider.inner);
    location_runtime_t runtime (repository, options, "answer-owner");
    claim (runtime);
    test::manual_internal_scheduler_t scheduler;
    serial_execution_queue_t queue (scheduler);
    const auto old = runtime.execution_policy ();
    const auto list = [&] {
        repository.list_mesh_nodes_core ("host-mesh").result ().value ();
        flush (runtime);
    };
    store_clock.advance_store (options.owner_lease_ttl - 1ms);
    list ();
    EXPECT_EQ (status_t::allowed, old (queue));
    EXPECT_TRUE (runtime.owner_lease_usable ());
    store_clock.advance_store (1ms);
    list ();
    EXPECT_EQ (status_t::ownership_lost, old (queue));
    EXPECT_FALSE (runtime.owner_lease_usable ());
}

// Location runtime §5.1 and Location Store §8.1. Only the provider repository can meet another
// Store.
TEST_F (StoreOutage, ReplacedStoreDiscardsAndIsJoinedUnderAnotherOwner)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    location_runtime_t runtime (repository, options, "replaced-store-owner");
    unsigned replaced = 0;
    runtime.on_store_replaced ([&] { ++replaced; });
    claim (runtime);
    const auto old_owner = runtime.owner_id ();
    const auto old_store = repository.remembered_store_id ();
    test::manual_internal_scheduler_t scheduler;
    serial_execution_queue_t queue (scheduler);
    const auto old = runtime.execution_policy ();

    provider.inner = std::make_shared<in_memory_location_store_t> ();
    advance (options.owner_lease_renew_interval);
    renew (runtime);
    EXPECT_EQ (1u, replaced);
    EXPECT_NE (old_owner, runtime.owner_id ());
    EXPECT_FALSE (lease_access::snapshot (runtime)->token);
    EXPECT_FALSE (runtime.owner_lease_usable ());
    EXPECT_EQ (status_t::ownership_lost, old (queue));

    renew (runtime);
    EXPECT_TRUE (runtime.owner_lease_usable ());
    EXPECT_NE (old_store, repository.remembered_store_id ());
    EXPECT_TRUE (std::holds_alternative<owner_lease_found_t> (
      repository.read_owner_lease (runtime.owner_id ()).result ().value ()));
    EXPECT_EQ (status_t::allowed, runtime.execution_policy () (queue));
    EXPECT_EQ (status_t::ownership_lost, old (queue));
    EXPECT_EQ (1u, replaced);
}

TEST_F (StoreOutage, StoreThatWentBackDiscardsAndIsJoinedUnderAnotherOwner)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    location_runtime_t runtime (repository, options, "restored-store-owner");
    unsigned replaced = 0;
    runtime.on_store_replaced ([&] { ++replaced; });
    claim (runtime);
    const auto old_owner = runtime.owner_id ();
    const auto store_id = repository.remembered_store_id ();
    test::manual_internal_scheduler_t scheduler;
    serial_execution_queue_t queue (scheduler);
    const auto old = runtime.execution_policy ();
    const auto claim_another = [&] (const char *owner_id) {
        repository.claim_owner_lease (owner_id, options.owner_lease_ttl).result ().value ();
        flush (runtime);
    };

    const store_key_t counter{"zlink:v11:owner-counter"};
    const auto backup =
      std::get<store_found_t> (provider.inner->read (counter).result ().value ()).value.bytes;
    claim_another ("claimed-after-the-backup");
    ASSERT_EQ (0u, replaced);
    provider.inner->write ({{}, {store_put_t{counter, backup, std::nullopt}}}).result ().value ();
    claim_another ("claimed-after-the-restore");
    EXPECT_EQ (1u, replaced);
    EXPECT_NE (old_owner, runtime.owner_id ());
    EXPECT_FALSE (runtime.owner_lease_usable ());
    EXPECT_EQ (status_t::ownership_lost, old (queue));

    renew (runtime);
    EXPECT_TRUE (runtime.owner_lease_usable ());
    // The Store is the same one.
    EXPECT_EQ (store_id, repository.remembered_store_id ());
    EXPECT_EQ (status_t::allowed, runtime.execution_policy () (queue));
    EXPECT_EQ (status_t::ownership_lost, old (queue));
    EXPECT_EQ (1u, replaced);
}

TEST_F (StoreOutage, StoreThatWentBackDiscardsImmediatelyBeforeLaneRuns)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    location_runtime_t runtime (repository, options, "restored-store-immediate-owner");
    unsigned replaced = 0;
    runtime.on_store_replaced ([&] { ++replaced; });
    std::atomic_uint discards = 0;
    runtime.on_execution_discard ([&] (auto) { ++discards; }).result ().value ();
    claim (runtime);
    const auto old_owner = runtime.owner_id ();
    const auto store_id = repository.remembered_store_id ();
    test::manual_internal_scheduler_t scheduler;
    serial_execution_queue_t queue (scheduler);
    const auto old = runtime.execution_policy ();
    ASSERT_EQ (status_t::allowed, old (queue));
    ASSERT_TRUE (runtime.owner_lease_usable ());

    const store_key_t counter{"zlink:v11:owner-counter"};
    const auto backup =
      std::get<store_found_t> (provider.inner->read (counter).result ().value ()).value.bytes;
    repository.claim_owner_lease ("claimed-after-the-backup", options.owner_lease_ttl)
      .result ()
      .value ();
    flush (runtime);
    ASSERT_EQ (0u, replaced);
    ASSERT_EQ (0u, discards.load ());

    provider.inner->write ({{}, {store_put_t{counter, backup, std::nullopt}}}).result ().value ();
    std::promise<void> entered;
    auto lane_entered = entered.get_future ();
    std::latch released (1);
    bool entered_lane = false;
    auto held = std::async (std::launch::async, [&] {
        try {
            lease_access::lane (runtime).run_sync ([&] {
                entered_lane = true;
                entered.set_value ();
                released.wait ();
            });
        }
        catch (...) {
            if (!entered_lane)
                entered.set_exception (std::current_exception ());
            throw;
        }
    });
    struct lane_release_guard_t
    {
        std::latch &released;
        std::future<void> &held;
        bool active = true;
        void release ()
        {
            if (!active)
                return;
            active = false;
            released.count_down ();
            held.get ();
        }
        ~lane_release_guard_t () noexcept
        {
            if (!active)
                return;
            released.count_down ();
            try {
                held.get ();
            }
            catch (...) {
            }
        }
    } release_lane{released, held};
    lane_entered.get ();
    repository.claim_owner_lease ("claimed-after-the-restore", options.owner_lease_ttl)
      .result ()
      .value ();
    // Recorded immediately, before the runtime lane can process replace_store_on_lane.
    EXPECT_EQ (status_t::ownership_lost, old (queue));
    EXPECT_FALSE (runtime.owner_lease_usable ());
    EXPECT_EQ (0u, replaced);
    release_lane.release ();

    flush (runtime);
    EXPECT_TRUE (eventually ([&] {
        return discards.load () == 1u && lease_access::pending_store_operations (runtime) == 0u;
    }));
    EXPECT_EQ (1u, replaced);
    EXPECT_EQ (1u, discards.load ());
    EXPECT_NE (old_owner, runtime.owner_id ());
    EXPECT_FALSE (runtime.owner_lease_usable ());
    EXPECT_EQ (status_t::ownership_lost, old (queue));

    renew (runtime);
    EXPECT_TRUE (runtime.owner_lease_usable ());
    EXPECT_EQ (store_id, repository.remembered_store_id ());
    EXPECT_EQ (status_t::allowed, runtime.execution_policy () (queue));
    EXPECT_EQ (status_t::ownership_lost, old (queue));
    EXPECT_EQ (1u, replaced);
    runtime.stop ();
    EXPECT_EQ (1u, discards.load ());
}

// Location runtime §5.1: the host keeps its routing ID in the new Store unless another process
// took it there first.
TEST_F (StoreOutage, HostRecordsItsRoutingIdInTheNewStore)
{
    for (const bool taken : {false, true}) {
        SCOPED_TRACE (taken);
        outage_provider_t location_store;
        provider_location_repository_t rows{location_store};
        location_runtime_t runtime (rows, options, "moving-owner");
        claim (runtime);
        serializer_registry_t serializers;
        mesh_node_host_service_t host (std::make_shared<runtime_failure_collector_t> (), {},
                                       serializers);
        unsigned lost = 0;
        host.on_routing_id_lost ([&] { ++lost; });
        mesh_node_host_service_test_access_t::configure (
          host, std::shared_ptr<location_repository_t> (&rows, [] (auto *) {}), runtime, true);
        runtime
          .set_descriptor_publisher ([&] (auto intent, auto cancellation, auto deadline) {
              return host.republish_after_store_recovery (intent, cancellation, deadline);
          })
          .result ()
          .value ();
        ASSERT_TRUE (
          runtime
            .republish_descriptors (location_write_intent_t::renew, {},
                                    clock_now.load () + options.owner_lease_renew_timeout)
            .result ()
            .value ());
        const auto listed = [&] {
            return rows.list_mesh_nodes_core ("publication-mesh").result ().value ().items;
        };
        auto descriptor = listed ().at (0);

        location_store.inner = std::make_shared<in_memory_location_store_t> ();
        provider_location_repository_t other{*location_store.inner};
        if (taken) {
            const auto owner =
              std::get<owner_lease_claimed_t> (
                other.claim_owner_lease ("another-process", options.owner_lease_ttl)
                  .result ()
                  .value ())
                .token;
            descriptor.owner_id = owner.owner_id;
            descriptor.lease_generation = owner.lease_generation;
            ++descriptor.lifecycle_generation;
            ASSERT_EQ (location_write_status_t::stored,
                       other.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                         .result ()
                         .value ()
                         .status);
        }
        advance (options.owner_lease_renew_interval);
        renew (runtime);
        for (int renewal = 0; renewal != 2; ++renewal) {
            advance (1s);
            renew (runtime);
        }
        EXPECT_TRUE (
          eventually ([&] { return lease_access::pending_store_operations (runtime) == 0u; }));
        ASSERT_TRUE (lease_access::snapshot (runtime)->token);
        const auto rows_now = listed ();
        ASSERT_EQ (1u, rows_now.size ());
        EXPECT_EQ (taken ? "another-process" : runtime.owner_id (), rows_now.front ().owner_id);
        EXPECT_EQ (!taken, runtime.owner_lease_usable ());
        EXPECT_EQ (taken ? 1u : 0u, lost);
    }
}
} // namespace
} // namespace zlink::framework::runtime
