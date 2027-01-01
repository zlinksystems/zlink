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

namespace zlink::framework::runtime
{
namespace
{
TEST (StoreOutageWait, BoundedTerminalWaitReportsMissingAndCompletedSignals)
{
    test::manual_internal_scheduler_t scheduler;
    task_completion_source_t<void> source;
    auto terminal = source.task ();
    EXPECT_FALSE (scheduler.run_until (terminal, 0ms));
    ASSERT_TRUE (
      scheduler.try_submit_internal ([&] { source.complete (result_t<void>::success ()); }));
    EXPECT_TRUE (scheduler.run_until (terminal, auto_connect_wait));
}
} // namespace

// Every object of the host ends with the lease: the User Spots with their Actors and timers and the
// Actors in the Entry Spot, in whatever state they are. The Entry Spot belongs to the host. rejoin
// loses the lease while the host is closed and then uses it again.
void StoreOutage::discard_all (bool shared, bool rejoin)
{
    location_runtime_t runtime (store (), options, "discard-owner");
    claim (runtime);
    location_lifecycle_t lifecycle (runtime);
    auto builder =
      test::runtime_failure_fixture<detail::mesh_node_builder_state_t> ("discard-mesh");
    builder->routing_id = zlink::routing_id_t::from ("discard-node");
    builder->core_context = std::make_shared<zlink::context_t> ();
    auto node = builder->spot_state;
    node->snapshot.routing_id = builder->routing_id;
    node->snapshot.actor_types.push_back ("player");
    auto scheduler = std::make_shared<test::manual_internal_scheduler_t> ();
    node->worker_executor = scheduler;
    detail::spot_node_runtime_t owner (node);
    owner.bind_location_lifecycle (lifecycle);
    std::map<std::string, std::weak_ptr<void>> instances;
    int handlers = 0, completed = 0;
    serial_work_options_t pending;
    std::shared_ptr<detail::timer_state_t> timer;
    detail::mesh_node_runtime_t mesh (builder);
    mesh.start ().result ().value ();
    service_collection_t services;
    auto gateway_state = std::make_shared<detail::actor_gateway_state_t> ();
    services.add_singleton<detail::actor_gateway_runtime_t> (
      std::make_unique<detail::actor_gateway_runtime_t> (gateway_state));
    auto service_provider = services.build_provider ();
    node->root_services = service_provider;
    auto &gateway = service_provider.get_required<detail::actor_gateway_runtime_t> ();
    std::vector<std::shared_ptr<detail::spot_context_state_t>> contexts;
    // Close settles on the offload worker after its lane turn erases the context entry.
    std::vector<std::shared_ptr<std::atomic<bool>>> close_settled;
    const auto add_context = [&] (std::string id, bool track_close = false) {
        auto context = std::make_shared<detail::spot_context_state_t> ();
        if (track_close) {
            auto settled = std::make_shared<std::atomic<bool>> (false);
            context->merged_close_results.push_back (
              [settled] (result_t<bool>) mutable { settled->store (true); });
            close_settled.push_back (settled);
        }
        context->node = node;
        context->lane_owner = node;
        context->serial_executor = scheduler;
        context->spot_id = spot_id_t (id);
        context->spot_name = "room";
        context->mesh_name = "discard-mesh";
        context->node_rid = node_rid_t::from_string ("discard-node");
        context->execution_mode =
          shared ? user_spot_execution_mode_t::spot_wide : user_spot_execution_mode_t::per_actor;
        contexts.push_back (context);
        node->spot_contexts_by_id.emplace (id, detail::spot_context_access_t::create (context));
        return context;
    };
    auto spot = add_context ("first-spot", true);
    auto entry = add_context ("entry");
    entry->lifecycle_domain = detail::spot_lifecycle_domain_t::entry ();
    std::map<std::string, std::shared_ptr<serial_execution_queue_t>> gates;
    const auto add_actor = [&] (std::string id, auto context) {
        auto key = "player:" + id;
        auto actor = ::zlink::framework::detail::actor_ref_access_t::make (context->node_rid,
                                                                           "player", id, 1, {});
        node->actor_types_by_id[id] = "player";
        node->actor_spot_ids[key] = context->spot_id;
        node->actor_generations[key] = 1;
        node->actor_instances[key] = std::make_shared<int> (1);
        instances[id] = node->actor_instances[key];
        ++context->actor_count;
        stateful::object_ref_t object{
          stateful::object_kind_t::actor, id, 1, 1, "discard-mesh", "discard-node"};
        auto creating = mesh.native_node ().create_reserved_actor_async ("player", object);
        EXPECT_TRUE (scheduler->run_until (creating));
        creating.result ().value ();
        EXPECT_TRUE (mesh.native_node ().objects ().find (stateful::object_kind_t::actor, id));
        auto queue = context->ensure_spot_serial_executor ()->actor_executor (key)->queue ();
        gates.emplace (id, queue);
        gateway.bind_session_sink (actor,
                                   [] (std::string, stream_codec_t, const zlink::message_t &) {
                                       return task_t<void> (result_t<void>::success ());
                                   });
    };
    auto other_spot = add_context ("other-spot", true);
    auto other_spot_gate = other_spot->ensure_spot_serial_executor ()->spot_queue ();
    auto spot_gate = spot->ensure_spot_serial_executor ()->spot_queue ();
    auto entry_gate = entry->ensure_spot_serial_executor ()->spot_queue ();
    add_actor ("member", spot);
    add_actor ("late-member", spot);
    add_actor ("other-member", other_spot);
    add_actor ("independent", entry);
    // The destroy that has started removes this Actor; the discard only ends its queue.
    add_actor ("destroying", entry);
    node->destroying_actors.emplace (
      "player:destroying",
      std::make_shared<detail::spot_node_builder_state_t::actor_destroy_t> (1));
    // Ready is not recorded for any of them, so the discard cannot depend on it.
    auto timer_queue = spot->ensure_spot_serial_executor ()->timer_queue ("pending-timer");
    timer = std::make_shared<detail::timer_state_t> ();
    timer->name = "pending-timer";
    timer->serial_queue = timer_queue;
    spot->timers.push_back (timer);
    scheduler->run_all ();
    const auto check_store_closed = [&] {
        const auto check = [] (const auto &result) {
            ASSERT_FALSE (result);
            EXPECT_EQ (framework_error_kind_t::shutting_down, result.error_kind ());
        };
        check (store ().reserve ({}).result ());
        check (store ().read_authority (actor_authority_key ("rejoined-actor")).result ());
        check (store ().list_mesh_nodes ("discard-mesh").result ());
    };
    pending.completion = [&] (result_t<void> result) {
        EXPECT_FALSE (timer->disposed.load ());
        EXPECT_FALSE (result);
        if (!result)
            EXPECT_EQ (framework_error_kind_t::not_found, result.error_kind ());
        ++completed;
    };
    const auto discarded = {"independent", "other-member", "member", "late-member"};
    for (const auto &id : discarded) {
        auto actor_pending = pending;
        actor_pending.completion = [&, id = std::string (id)] (result_t<void> result) {
            EXPECT_FALSE (instances.at (id).expired ()) << id;
            pending.completion (std::move (result));
        };
        EXPECT_TRUE (gates.at (id)->try_post (id, [&] { ++handlers; }, actor_pending)) << id;
    }
    EXPECT_TRUE (spot_gate->try_post ("pending-spot", [&] { ++handlers; }, pending));
    EXPECT_TRUE (timer_queue->try_post ("pending-timer", [&] { ++handlers; }, pending));
    if (rejoin) {
        stall (runtime);
        forbid_io (true);
        check_store_closed ();
        EXPECT_FALSE (gates.at ("member")->try_post ("while-closed", [&] { ++handlers; }));
        scheduler->run_all ();
        EXPECT_EQ (0, handlers);
        EXPECT_EQ (0, completed);
        EXPECT_EQ (0, forbidden_calls ());
        forbid_io (false);
    }
    std::latch entered (1), release (1);
    auto held = std::async (std::launch::async, [&] {
        node->lane.run_sync ([&] {
            entered.count_down ();
            release.wait ();
        });
    });
    entered.wait ();
    // The owner lane is busy, but no turn may start any more.
    lose_lease (runtime);
    // Cleanup uses only local resources: these objects have no record in the Store.
    forbid_io (true);
    for (const auto &queue : {spot_gate, other_spot_gate, timer_queue})
        EXPECT_FALSE (queue->execution_allowed ());
    for (const auto &[id, queue] : gates)
        EXPECT_FALSE (queue->execution_allowed ()) << id;
    EXPECT_TRUE (entry_gate->execution_allowed ());
    scheduler->run_all ();
    EXPECT_EQ (0, handlers);
    EXPECT_EQ (0, completed);
    release.count_down ();
    held.get ();
    const auto removed = [&] (const char *id) {
        return node->lane.run_sync ([&] { return !node->actor_types_by_id.contains (id); })
               && !mesh.native_node ().objects ().find (stateful::object_kind_t::actor, id);
    };
    const auto wait = [&] (const auto &reached) {
        return eventually ([&] {
            scheduler->run_all ();
            return reached ();
        });
    };
    EXPECT_TRUE (wait ([&] {
        return close_settled[0]->load () && close_settled[1]->load ()
               && std::all_of (discarded.begin (), discarded.end (), removed);
    }));
    EXPECT_TRUE (spot->closed.has_value ());
    EXPECT_TRUE (other_spot->closed.has_value ());
    EXPECT_FALSE (entry->closed.has_value ());
    EXPECT_FALSE (entry_gate->closed ());
    EXPECT_TRUE (timer->disposed.load ());
    EXPECT_EQ (6, completed);
    EXPECT_EQ (0, handlers);
    for (const auto &[id, queue] : gates)
        EXPECT_TRUE (queue->closed ()) << id;
    node->lane.run_sync ([&] {
        EXPECT_FALSE (node->spot_contexts_by_id.contains ("first-spot"));
        EXPECT_FALSE (node->spot_contexts_by_id.contains ("other-spot"));
        EXPECT_TRUE (node->spot_contexts_by_id.contains ("entry"));
    });
    gateway_state->sync ([&] {
        for (const auto &id : discarded) {
            EXPECT_FALSE (gateway_state->actors_by_id.contains (id)) << id;
            EXPECT_FALSE (gateway_state->bound_session_sinks.contains (id)) << id;
        }
    });
    EXPECT_EQ (0, forbidden_calls ());
    forbid_io (false);
    if (rejoin) {
        const auto token = *lease_access::snapshot (runtime)->token;
        ASSERT_TRUE (runtime.owner_lease_usable ());
        mesh_node_descriptor_t descriptor;
        descriptor.mesh_name = "discard-mesh";
        descriptor.rid = zlink::routing_id_t::from ("discard-node");
        descriptor.lifecycle_generation = 1;
        descriptor.descriptor_revision = 1;
        descriptor.endpoint = "tcp://127.0.0.1:7001";
        descriptor.owner_id = token.owner_id;
        descriptor.lease_generation = token.lease_generation;
        descriptor.object_role = object_role_t::server;
        descriptor.security_identity = "default";
        descriptor.state = framework_runtime_state_t::serving;
        descriptor.object_capabilities = {
          {placement_object_kind_t::actor, "player", maintenance_policy_kind_t::snapshot, true, 0}};
        descriptor.capacity.actors.limit = 1;
        ASSERT_EQ (location_write_status_t::stored,
                   store ()
                     .update_mesh_node (descriptor, location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status);
        object_reserve_request_t request;
        request.key = {placement_object_kind_t::actor, "rejoined-actor"};
        request.intent.stable_type = "player";
        request.target = {descriptor.mesh_name, node_rid_t::from_string ("discard-node"), 1, token};
        request.creating_payload = {std::byte{0}};
        request.capacity_bundle.actor_slots = 1;
        const auto reservation = store ().reserve (request).result ();
        EXPECT_TRUE (reservation);
        if (reservation)
            EXPECT_TRUE (std::holds_alternative<object_reserved_t> (reservation.value ()));
        const auto authority =
          store ().read_authority (actor_authority_key ("rejoined-actor")).result ();
        EXPECT_TRUE (authority);
        if (authority)
            EXPECT_TRUE (std::holds_alternative<authority_snapshot_t> (authority.value ()));
        const auto nodes = store ().list_mesh_nodes ("discard-mesh").result ();
        EXPECT_TRUE (nodes);
        if (nodes)
            EXPECT_EQ (1u, nodes.value ().items.size ());
        const auto *reserved =
          reservation ? std::get_if<object_reserved_t> (&reservation.value ()) : nullptr;
        EXPECT_TRUE (reserved);
        if (reserved) {
            const auto payload = encode_actor_authority_payload (actor_authority_payload_t{
              .state = actor_authority_state_t::ready,
              .stable_type = "player",
              .actor_id = "rejoined-actor",
              .current_spot_id = "entry",
              .current_spot_generation = 1,
              .current_spot_kind = actor_authority_spot_kind_t::entry,
              .owner_id = token.owner_id,
              .owner_lease_generation = static_cast<std::uint64_t> (token.lease_generation),
              .mesh_name = descriptor.mesh_name,
              .node_rid = entry->node_rid,
              .node_generation = 1});
            add_actor ("rejoined-actor", entry);
            const auto published =
              store ().commit ({request.key, reserved->fence, payload}).result ().value ();
            EXPECT_TRUE (std::holds_alternative<object_committed_t> (published));
        }
        // The new object runs, also after the host was closed for a while.
        int calls = 0;
        const auto rejoined = gates.find ("rejoined-actor");
        if (rejoined != gates.end ()) {
            EXPECT_TRUE (rejoined->second->try_post ("after-the-new-lease", [&] { ++calls; }));
            scheduler->run_all ();
            EXPECT_EQ (1, calls);
            stall (runtime);
            renew (runtime);
            EXPECT_TRUE (rejoined->second->try_post ("after-the-stall", [&] { ++calls; }));
            scheduler->run_all ();
            EXPECT_EQ (2, calls);
            lose_lease (runtime);
            EXPECT_TRUE (wait ([&] { return removed ("rejoined-actor"); }));
            EXPECT_FALSE (rejoined->second->try_post ("after-the-next-loss", [&] { ++calls; }));
            EXPECT_EQ (2, calls);
        }
    }
    for (const auto &id : discarded)
        EXPECT_FALSE (gates.at (id)->try_post ("after-new-claim", [&] { ++handlers; }));
    EXPECT_FALSE (spot_gate->try_post ("after-new-claim", [&] { ++handlers; }));
    EXPECT_FALSE (timer_queue->try_post ("after-new-claim", [&] { ++handlers; }));
    scheduler->run_all ();
    EXPECT_EQ (0, handlers);
    EXPECT_EQ (6, completed);
    for (const auto &[_, queue] : gates)
        queue->cancel_pending ();
    for (const auto &context : contexts)
        context->ensure_spot_serial_executor ()->close ();
    // Teardown waits for every started Close to settle, then clears the map on its lane.
    const auto closes_settled = [&] {
        return node->lane.run_sync ([&] {
            if (!std::ranges::all_of (node->isolated_cleanups,
                                      [] (const auto &entry) { return entry.second.expired (); }))
                return false;
            for (const auto &settled : close_settled)
                if (!settled->load ())
                    return false;
            return true;
        });
    };
    const bool all_closes_settled = wait (closes_settled);
    EXPECT_TRUE (all_closes_settled);
    while (!all_closes_settled && !closes_settled ()) {
        scheduler->run_all ();
        std::this_thread::sleep_for (1ms);
    }
    node->lane.run_sync ([&] {
        for (const auto &context : contexts)
            context->node.reset ();
        node->spot_contexts_by_id.clear ();
    });
    mesh.stop ();
}

namespace
{
TEST_P (StoreOutage, ClosedHostRefusesNewStoreWork)
{
    location_runtime_t runtime (store (), options, "admission-owner");
    claim (runtime);
    test::manual_internal_scheduler_t scheduler;
    auto bound = std::make_shared<serial_execution_queue_t> (scheduler);
    bound->set_execution_policy (runtime.execution_policy ());
    scheduler.run_all ();
    int handlers = 0;
    stall (runtime);
    EXPECT_FALSE (bound->try_post ("cached-bound-message", [&] { ++handlers; }));
    scheduler.run_all ();
    forbid_io (true);
    store_location_resolvers_t resolvers (store (), options);
    const auto check = [] (const auto &result) {
        EXPECT_FALSE (result);
        if (!result) {
            EXPECT_NE (nullptr, result.error ());
            if (result.error ())
                EXPECT_EQ (framework_error_kind_t::shutting_down, result.error_kind ());
        }
    };
    check (store ().read_authority ({"uncached-route"}).result ());
    check (store ().list_mesh_nodes ("uncached-mesh").result ());
    check (resolvers.resolve_spot_address ("uncached-mesh", "uncached-spot").result ());
    check (resolvers.resolve_actor_address ("uncached-actor").result ());
    check (resolvers.list_live_mesh_nodes ("uncached-mesh").result ());
    check (store ().prepare_aggregate ({}).result ());
    check (store ().reserve ({}).result ());
    check (store ().commit ({}).result ());
    check (store ().complete_creation ({}).result ());
    check (store ()
             .compare_exchange_authority ({"relocation"}, "old", authority_retarget_t{})
             .result ());
    EXPECT_EQ (0, forbidden_calls ());
    forbid_io (false);
    EXPECT_EQ (0, handlers);
    // The next renewal opens the host for both.
    renew (runtime);
    EXPECT_TRUE (store ().list_mesh_nodes ("uncached-mesh").result ());
    EXPECT_TRUE (bound->try_post ("after-the-renewal", [&] { ++handlers; }));
    scheduler.run_all ();
    EXPECT_EQ (1, handlers);
    bound->cancel_pending ();
    scheduler.run_all ();
}

TEST_P (StoreOutage, ClosedAdmissionEndsNewRoutesAndKeepsCachedRoutes)
{
    // The route cache expires on the real clock, not on clock_now. Neither the cache age nor the
    // owner lease that bounds it may end while this test runs.
    options.route_cache_max_age = 1h;
    options.owner_lease_ttl = 1h;
    location_runtime_t runtime (store (), options, "route-owner");
    claim (runtime);
    const auto owner = *lease_access::snapshot (runtime)->token;

    mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = "route-mesh";
    descriptor.rid = zlink::routing_id_t::from ("route-node");
    descriptor.endpoint = "tcp://127.0.0.1:7001";
    descriptor.security_identity = "default";
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.owner_id = owner.owner_id;
    descriptor.lease_generation = owner.lease_generation;
    descriptor.state = framework_runtime_state_t::serving;
    descriptor.object_role = object_role_t::server;
    descriptor.object_capabilities = {
      {placement_object_kind_t::actor, "player", maintenance_policy_kind_t::snapshot, true, 0},
      {placement_object_kind_t::user_spot, "room", maintenance_policy_kind_t::snapshot, true, 1}};
    descriptor.capacity.actors.limit = 1;
    descriptor.capacity.spots.limit = 1;
    descriptor.capacity.spot_types.push_back (
      {placement_object_kind_t::user_spot, "room", {0, 0, 1}});
    ASSERT_EQ (location_write_status_t::stored,
               store ()
                 .update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    const auto node_rid = node_rid_t::from_string ("route-node");
    const auto lease_generation = static_cast<std::uint64_t> (owner.lease_generation);
    const auto publish = [&] (object_reserve_request_t request, std::vector<std::byte> ready) {
        request.target = {descriptor.mesh_name, node_rid, 1, owner};
        const auto reserved = store ().reserve (request).result ().value ();
        const auto *winner = std::get_if<object_reserved_t> (&reserved);
        ASSERT_TRUE (winner);
        const auto committed =
          store ().commit ({request.key, winner->fence, std::move (ready)}).result ().value ();
        ASSERT_TRUE (std::holds_alternative<object_committed_t> (committed));
    };
    object_reserve_request_t spot;
    spot.key = {placement_object_kind_t::user_spot, "cached-spot"};
    spot.intent.stable_type = "room";
    spot.capacity_bundle = {
      0, 1, spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "room", 1}};
    spot.creating_payload = encode_user_spot_authority_payload (
      {user_spot_authority_state_t::creating, spot.intent.stable_type, spot.key.global_id,
       owner.owner_id, lease_generation, descriptor.mesh_name, node_rid,
       descriptor.lifecycle_generation});
    publish (spot, encode_user_spot_authority_payload (
                     user_spot_authority_payload_t{.state = user_spot_authority_state_t::ready,
                                                   .stable_type = "room",
                                                   .spot_id = "cached-spot",
                                                   .owner_id = owner.owner_id,
                                                   .owner_lease_generation = lease_generation,
                                                   .mesh_name = descriptor.mesh_name,
                                                   .node_rid = node_rid,
                                                   .node_generation = 1}));
    object_reserve_request_t actor;
    actor.key = {placement_object_kind_t::actor, "cached-actor"};
    actor.intent.stable_type = "player";
    actor.capacity_bundle.actor_slots = 1;
    actor.creating_payload = {std::byte{0}};
    publish (actor, encode_actor_authority_payload (actor_authority_payload_t{
                      .state = actor_authority_state_t::ready,
                      .stable_type = "player",
                      .actor_id = "cached-actor",
                      .current_spot_id = "entry",
                      .current_spot_generation = 1,
                      .current_spot_kind = actor_authority_spot_kind_t::entry,
                      .owner_id = owner.owner_id,
                      .owner_lease_generation = lease_generation,
                      .mesh_name = descriptor.mesh_name,
                      .node_rid = node_rid,
                      .node_generation = 1}));

    store_location_resolvers_t resolvers (store (), options);
    const auto spot_before = resolvers.resolve_spot_address ({}, "cached-spot").result ().value ();
    const auto actor_before = resolvers.resolve_actor_address ("cached-actor").result ().value ();
    ASSERT_TRUE (spot_before);
    ASSERT_TRUE (actor_before);

    stall (runtime);
    forbid_io (true);
    const auto same_route = [] (const auto &before, const auto &found) {
        ASSERT_TRUE (found);
        ASSERT_TRUE (found.value ());
        EXPECT_EQ (before->node_rid, found.value ()->node_rid);
        EXPECT_EQ (before->spot_id, found.value ()->spot_id);
        EXPECT_EQ (before->store_version, found.value ()->store_version);
        EXPECT_EQ (before->authority_owner_generation, found.value ()->authority_owner_generation);
    };
    const auto shutting_down = [] (const auto &result) {
        ASSERT_FALSE (result);
        EXPECT_EQ (framework_error_kind_t::shutting_down, result.error_kind ());
    };
    same_route (spot_before, resolvers.resolve_spot_address ({}, "cached-spot").result ());
    same_route (actor_before, resolvers.resolve_actor_address ("cached-actor").result ());
    shutting_down (resolvers.resolve_spot_address ({}, "new-spot").result ());
    shutting_down (resolvers.resolve_actor_address ("new-actor").result ());
    EXPECT_EQ (0, forbidden_calls ());
    forbid_io (false);

    // Location runtime §7.4: operational queries report the Store, not the owner admission.
    store_location_runtime_query_t query (store (), runtime, options);
    const auto location = query.find_actor_location (actor_id_t ("cached-actor")).result ();
    ASSERT_TRUE (location);
    ASSERT_TRUE (location.value ());
    EXPECT_EQ (location_object_state_t::ready, location.value ()->state);
    const auto topology = query.list_topology ({.mesh_name = "route-mesh"}).result ();
    ASSERT_TRUE (topology);
    EXPECT_EQ (1u, topology.value ().items.size ());
    const auto summaries = query.list_service_summaries ({.mesh_name = "route-mesh"}).result ();
    ASSERT_TRUE (summaries);
    ASSERT_EQ (1u, summaries.value ().items.size ());
    EXPECT_EQ (1u, summaries.value ().items.front ().ready_count);
    memory.failed_authority = actor_authority_key ("cached-actor").value;
    provider.failed_authority = std::string ("authority") + '\0' + "actor" + '\0' + "cached-actor";
    const auto failed = query.find_actor_location (actor_id_t ("cached-actor")).result ();
    ASSERT_FALSE (failed);
    EXPECT_EQ (framework_error_kind_t::unavailable, failed.error_kind ());
}

TEST_F (StoreOutage, AdmissionGuardCountsEveryMemoryStoreEntry)
{
    memory.forbid_io = true;
    EXPECT_FALSE (memory.list_mesh_nodes ("guard").result ());
    EXPECT_FALSE (memory.reserve ({}).result ());
    EXPECT_FALSE (memory.commit ({}).result ());
    EXPECT_FALSE (memory.complete_creation ({}).result ());
    EXPECT_FALSE (memory.prepare_aggregate ({}).result ());
    EXPECT_FALSE (memory.list_all_mesh_nodes_core ().result ());
    EXPECT_EQ (6, memory.forbidden_calls.load ());
}

TEST_P (StoreOutage, ObjectCloseKeepsShuttingDownResultInBothExecutionModes)
{
    for (bool shared : {false, true}) {
        location_runtime_t runtime (store (), options, "close-owner");
        test::manual_internal_scheduler_t scheduler;
        auto spot = std::make_shared<serial_execution_queue_t> (
          scheduler, serial_execution_queue_options_t{},
          serial_execution_queue_t::error_handler_t{},
          shared ? serial_lane_policy_t::spot_wide () : serial_lane_policy_t::per_actor_spot ());
        auto actor = std::make_shared<serial_execution_queue_t> (scheduler);
        actor->attach_spot_gate (spot);
        int handlers = 0, completed = 0;
        serial_work_options_t pending;
        pending.completion = [&] (result_t<void> result) {
            EXPECT_FALSE (result);
            EXPECT_EQ (framework_error_kind_t::shutting_down, result.error_kind ());
            ++completed;
        };
        for (const auto &queue : {spot, actor}) {
            queue->set_execution_policy (runtime.execution_policy ());
            ASSERT_TRUE (queue->try_post ("before-close", [&] { ++handlers; }, pending));
        }
        actor->cancel_pending ();
        spot->cancel_pending ();
        scheduler.run_all ();
        EXPECT_EQ (0, handlers);
        EXPECT_EQ (2, completed);
    }
}

TEST_P (StoreOutage, StoppedRuntimeDiscardsNothingAndItsWorkEndsWithShuttingDown)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    for (bool shared : {false, true}) {
        location_runtime_t runtime (store (), options, "stop-owner");
        claim (runtime);
        const auto token = *lease_access::snapshot (runtime)->token;
        test::manual_internal_scheduler_t scheduler;
        auto spot = std::make_shared<serial_execution_queue_t> (
          scheduler, serial_execution_queue_options_t{},
          serial_execution_queue_t::error_handler_t{},
          shared ? serial_lane_policy_t::spot_wide () : serial_lane_policy_t::per_actor_spot ());
        auto actor = std::make_shared<serial_execution_queue_t> (scheduler);
        actor->attach_spot_gate (spot);
        for (const auto &gate : {spot, actor})
            gate->set_execution_policy (runtime.execution_policy ());
        scheduler.run_all ();
        std::atomic_uint discards = 0;
        runtime.on_execution_discard ([&] (auto) { ++discards; }).result ().value ();
        unsigned handlers = 0;
        std::array<std::optional<result_t<void>>, 2> outcomes;
        std::vector<task_t<void>> cancellations;
        serial_work_options_t pending;
        std::size_t index = 0;
        for (const auto &gate : {spot, actor}) {
            pending.completion = [&, current = index++] (result_t<void> result) {
                outcomes[current] = std::move (result);
            };
            ASSERT_TRUE (gate->try_post ("queued-before-stop", [&] { ++handlers; }, pending));
        }
        runtime.stop ();
        // Nothing renews any more. The host closes, but its objects are the business of the stop.
        advance (options.owner_lease_ttl * 4);
        expire (runtime);
        for (const auto &gate : {actor, spot}) {
            EXPECT_EQ (status_t::stopped, gate->execution_status ());
            cancellations.push_back (gate->cancel_pending_async ());
        }
        for (auto &cancelled : cancellations) {
            scheduler.run_until (cancelled);
            cancelled.result ().value ();
        }
        scheduler.run_all ();
        EXPECT_EQ (0u, discards.load ());
        EXPECT_EQ (0u, handlers);
        for (const auto &outcome : outcomes) {
            ASSERT_TRUE (outcome);
            EXPECT_FALSE (*outcome);
            if (!*outcome)
                EXPECT_EQ (framework_error_kind_t::shutting_down, outcome->error_kind ());
        }
        store ().release_owner_lease (token).result ().value ();
    }
}

TEST_P (StoreOutage, RuntimeStopSuppressesAlreadyDeliveredDiscardAndKeepsNotFound)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    location_runtime_t runtime (store (), options, "queued-discard-owner");
    claim (runtime);
    test::manual_internal_scheduler_t scheduler;
    auto gate = std::make_shared<serial_execution_queue_t> (scheduler);
    gate->set_execution_policy (runtime.execution_policy ());
    scheduler.run_all ();
    serial_execution_queue_t::execution_admission_t delivered;
    std::atomic_uint requests = 0;
    runtime
      .on_execution_discard ([&] (auto policy) {
          delivered = std::move (policy);
          ++requests;
      })
      .result ()
      .value ();
    lose_lease (runtime);
    ASSERT_TRUE (eventually ([&] { return requests == 1; }));
    ASSERT_TRUE (delivered);
    ASSERT_EQ (status_t::ownership_lost, delivered (*gate));
    runtime.stop ();
    // The owner has received the request, but has not submitted object cleanup yet.
    EXPECT_EQ (status_t::allowed, delivered (*gate));
    EXPECT_EQ (status_t::ownership_lost, gate->execution_status ());
    std::optional<result_t<void>> outcome;
    serial_work_options_t pending;
    pending.completion = [&] (result_t<void> result) { outcome = std::move (result); };
    ASSERT_TRUE (gate->try_post ("discarded-before-stop", [] {}, pending));
    auto cancelled = gate->cancel_pending_async ();
    scheduler.run_until (cancelled);
    cancelled.result ().value ();
    scheduler.run_all ();
    ASSERT_TRUE (outcome);
    EXPECT_FALSE (*outcome);
    if (!*outcome)
        EXPECT_EQ (framework_error_kind_t::not_found, outcome->error_kind ());
    EXPECT_EQ (1u, requests.load ());
    gate->cancel_pending ();
}

TEST_P (StoreOutage, RuntimeStopDrainsLatePublicationWithoutDiscard)
{
    location_runtime_t runtime (store (), options, "stop-publication-owner");
    claim (runtime);
    std::atomic_uint requests = 0;
    runtime.on_execution_discard ([&] (auto) { ++requests; }).result ().value ();
    task_completion_source_t<location_write_result_t> provider_completion;
    auto publication = runtime.descriptor_write_confirmed (
      [&] { return provider_completion.task (); }, [&] { return clock_now.load (); });
    ASSERT_FALSE (publication.await_ready ());
    auto stopped = std::async (std::launch::async, [&] { runtime.stop (); });
    // Observation completes on cancellation; physical publication is still pending.
    const auto observed = publication.result ();
    provider_completion.complete (
      result_t<location_write_result_t>::success ({location_write_status_t::stored, 1, {}}));
    stopped.get ();
    EXPECT_FALSE (observed);
    advance (options.owner_lease_ttl * 4);
    expire (runtime);
    EXPECT_EQ (0u, requests.load ());
}

TEST_P (StoreOutage, DiscardedWorkEndsWithNotFound)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    for (bool shared : {false, true}) {
        location_runtime_t runtime (store (), options, "discard-result-owner");
        claim (runtime);
        test::manual_internal_scheduler_t scheduler;
        auto spot = std::make_shared<serial_execution_queue_t> (
          scheduler, serial_execution_queue_options_t{},
          serial_execution_queue_t::error_handler_t{},
          shared ? serial_lane_policy_t::spot_wide () : serial_lane_policy_t::per_actor_spot ());
        auto actor = std::make_shared<serial_execution_queue_t> (scheduler);
        actor->attach_spot_gate (spot);
        for (const auto &queue : {spot, actor})
            queue->set_execution_policy (runtime.execution_policy ());
        scheduler.run_all ();
        int handlers = 0, completed = 0;
        serial_work_options_t pending;
        pending.completion = [&] (result_t<void> result) {
            EXPECT_FALSE (result);
            EXPECT_EQ (framework_error_kind_t::not_found, result.error_kind ());
            ++completed;
        };
        for (const auto &queue : {spot, actor})
            ASSERT_TRUE (queue->try_post ("before-the-loss", [&] { ++handlers; }, pending));
        lose_lease (runtime);
        for (const auto &queue : {actor, spot}) {
            EXPECT_EQ (status_t::ownership_lost, queue->execution_status ());
            queue->cancel_pending ();
        }
        scheduler.run_all ();
        EXPECT_EQ (0, handlers);
        EXPECT_EQ (2, completed);
        store ().release_owner_lease (*lease_access::snapshot (runtime)->token).result ().value ();
    }
}

TEST_F (StoreOutage, StoreCallGuardRejectsReadsAndWrites)
{
    provider.forbid_io = memory.forbid_io = true;
    EXPECT_FALSE (provider.read ({"guard"}).result ());
    EXPECT_FALSE (provider.write ({}).result ());
    EXPECT_FALSE (provider.scan ({}).result ());
    EXPECT_EQ (3, provider.forbidden_calls.load ());
    EXPECT_FALSE (memory.read_authority ({"guard"}).result ());
    EXPECT_FALSE (
      memory.compare_exchange_authority ({"guard"}, "v", authority_delete_t{}).result ());
    EXPECT_EQ (2, memory.forbidden_calls.load ());
}

TEST_P (StoreOutage, LostLeaseDiscardsEveryObjectPerActor)
{
    discard_all (false);
}

TEST_P (StoreOutage, LostLeaseDiscardsEveryObjectSpotWide)
{
    discard_all (true);
}

TEST_P (StoreOutage, NextLeaseReopensTheStoreForNewObjectsPerActor)
{
    discard_all (false, true);
}

TEST_P (StoreOutage, NextLeaseReopensTheStoreForNewObjectsSpotWide)
{
    discard_all (true, true);
}
} // namespace
} // namespace zlink::framework::runtime
