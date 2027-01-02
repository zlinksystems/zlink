/* SPDX-License-Identifier: Elastic-2.0 */
#include "spot_authority_fixture.hpp"
#include "location_runtime_mesh_host_test_access.hpp"
#include "public_host_runtime_test_access.hpp"
#include "spot_node_runtime_test_access.hpp"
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
#include "runtime/execution/task_result.hpp"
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
#include "location_runtime_outage_fixture.hpp"

namespace zlink::framework::runtime
{
void StoreOutage::add_object_host (std::string mesh_name, std::string owner_id, object_role_t role)
{
    const auto claimed = std::get<owner_lease_claimed_t> (
      store ().claim_owner_lease (owner_id, options.owner_lease_ttl).result ().value ());
    mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = std::move (mesh_name);
    descriptor.rid = zlink::routing_id_t::from ("node-of-" + owner_id);
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7002";
    descriptor.owner_id = std::move (owner_id);
    descriptor.lease_generation = claimed.token.lease_generation;
    descriptor.object_role = role;
    descriptor.security_identity = "default";
    descriptor.state = framework_runtime_state_t::serving;
    ASSERT_EQ (location_write_status_t::stored,
               store ()
                 .update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
}

// loss 0: the lease is lost with objects in every state.
// loss 1 to 4: an exact read shows another incarnation or owner generation of one object.
// loss -1: the Store cannot be reached, but the host keeps its right.
// loss -3: the runtime stops while the discard waits for the owner lane.
// loss -60: the lease is lost and the discard callback does not return.
// loss -61: the host discards its objects and keeps the lease.
void StoreOutage::registered_owner (bool shared, int loss)
{
    location_runtime_t runtime (store (), options, "registered-owner");
    claim (runtime);
    const auto token = *lease_access::snapshot (runtime)->token;
    mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = "registered-mesh";
    descriptor.rid = zlink::routing_id_t::from ("registered-node");
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7001";
    descriptor.owner_id = token.owner_id;
    descriptor.lease_generation = token.lease_generation;
    descriptor.object_role = object_role_t::server;
    descriptor.security_identity = "default";
    descriptor.state = framework_runtime_state_t::serving;
    descriptor.object_capabilities = {
      {placement_object_kind_t::actor, "player", maintenance_policy_kind_t::snapshot, true, 0},
      {placement_object_kind_t::user_spot, "room", maintenance_policy_kind_t::snapshot, true, 10}};
    descriptor.capacity.actors.limit = 10;
    descriptor.capacity.spots.limit = 10;
    descriptor.capacity.spot_types.push_back (
      {placement_object_kind_t::user_spot, "room", {0, 0, 10}});
    ASSERT_EQ (location_write_status_t::stored,
               store ()
                 .update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    auto node =
      test::runtime_failure_fixture<detail::spot_node_builder_state_t> (descriptor.mesh_name);
    auto scheduler = std::make_shared<test::manual_internal_scheduler_t> ();
    const auto close_executor = [&] (const auto &executor) {
        std::vector<task_t<void>> completions;
        executor->close (&completions);
        for (auto &completion : completions)
            if (!scheduler->run_until (completion, auto_connect_wait))
                return false;
        scheduler->retire ();
        return true;
    };
    node->worker_executor = scheduler;
    mesh::service_node_descriptor_t native_descriptor;
    native_descriptor.mesh_name = descriptor.mesh_name;
    native_descriptor.node_routing_id = descriptor.rid.to_bytes ();
    native_descriptor.lifecycle_generation = 1;
    native_descriptor.descriptor_revision = 1;
    native_descriptor.advertised_endpoint = "tcp://127.0.0.1:0";
    auto native = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = mesh::raw_mesh_node_options_t{.descriptor = native_descriptor,
                                            .runtime_failures =
                                              std::make_shared<runtime_failure_collector_t> ()},
      .object_stable_types = {"framework.spot", "player"}});
    node->native_node = native;
    auto context = std::make_shared<detail::spot_context_state_t> ();
    context->node = node;
    context->lane_owner = node;
    context->serial_executor = scheduler;
    context->spot_id = spot_id_t ("registered-spot");
    context->spot_name = "room";
    context->mesh_name = descriptor.mesh_name;
    context->node_rid = node_rid_t::from_string (descriptor.rid.to_string ());
    context->execution_mode =
      shared ? user_spot_execution_mode_t::spot_wide : user_spot_execution_mode_t::per_actor;
    context->object_generation = 1;
    context->authority_owner_generation = 1;
    node->spot_contexts_by_id.emplace ("registered-spot",
                                       detail::spot_context_access_t::create (context));
    const auto release_context = [&] {
        node->lane.run_sync ([&] {
            context->node.reset ();
            node->spot_contexts_by_id.clear ();
        });
    };
    for (const auto &id : {"early", "late"}) {
        const std::string key = std::string ("player:") + id;
        node->actor_types_by_id[id] = "player";
        node->actor_spot_ids[key] = context->spot_id;
        node->actor_generations[key] = 1;
    }
    detail::spot_node_runtime_t owner (node);
    location_lifecycle_t lifecycle (runtime);
    owner.bind_location_lifecycle (lifecycle);
    native->configure_location_execution (runtime.execution_clock (),
                                          [&] (stateful::object_ref_t object) {
                                              return owner.prepare_store_ready (std::move (object));
                                          });
    std::uint64_t registered_spot_generation = 1;
    const auto commit = [&] (placement_object_kind_t kind, std::string id, std::string type,
                             const std::shared_ptr<detail::spot_context_state_t> &spot_context = {})
      -> std::optional<object_reservation_fence_t> {
        object_reserve_request_t request;
        request.key = {kind, id};
        request.intent.stable_type = type;
        request.target = {descriptor.mesh_name, context->node_rid, 1, token};
        request.creating_payload = {std::byte{0}};
        request.capacity_bundle.actor_slots = kind == placement_object_kind_t::actor ? 1 : 0;
        request.capacity_bundle.spot_slots = kind == placement_object_kind_t::user_spot ? 1 : 0;
        if (kind == placement_object_kind_t::user_spot) {
            request.creating_payload = test::spot_authority_fixture (request, true);
            request.capacity_bundle.spot_type = spot_type_capacity_delta_t{kind, type, 1};
        }
        const auto reserved = store ().reserve (request).result ().value ();
        const auto *reservation = std::get_if<object_reserved_t> (&reserved);
        EXPECT_NE (nullptr, reservation);
        if (!reservation)
            return std::nullopt;
        if (kind == placement_object_kind_t::user_spot && spot_context) {
            spot_context->object_generation = reservation->fence.object_generation;
            spot_context->authority_owner_generation =
              reservation->fence.authority_owner_generation;
        }
        if (kind == placement_object_kind_t::actor) {
            const stateful::object_ref_t reserved_actor{
              stateful::object_kind_t::actor,
              id,
              reservation->fence.object_generation,
              reservation->fence.authority_owner_generation,
              descriptor.mesh_name,
              descriptor.rid.to_string ()};
            native->create_reserved_actor_async (type, reserved_actor).result ().value ();
            node->actor_generations["player:" + id] = reserved_actor.object_generation;
        }
        const auto ready_payload =
          kind == placement_object_kind_t::actor
            ? encode_actor_authority_payload (actor_authority_payload_t{
                .state = actor_authority_state_t::ready,
                .stable_type = type,
                .actor_id = id,
                .current_spot_id = std::string (context->spot_id),
                .current_spot_generation = registered_spot_generation,
                .owner_id = token.owner_id,
                .owner_lease_generation = static_cast<std::uint64_t> (token.lease_generation),
                .mesh_name = descriptor.mesh_name,
                .node_rid = context->node_rid,
                .node_generation = 1})
            : encode_user_spot_authority_payload (user_spot_authority_payload_t{
                .state = user_spot_authority_state_t::ready,
                .stable_type = type,
                .spot_id = id,
                .owner_id = token.owner_id,
                .owner_lease_generation = static_cast<std::uint64_t> (token.lease_generation),
                .mesh_name = descriptor.mesh_name,
                .node_rid = context->node_rid,
                .node_generation = 1});
        const stateful::object_ref_t object{kind == placement_object_kind_t::actor
                                              ? stateful::object_kind_t::actor
                                              : stateful::object_kind_t::user_spot,
                                            id,
                                            reservation->fence.object_generation,
                                            reservation->fence.authority_owner_generation,
                                            descriptor.mesh_name,
                                            descriptor.rid.to_string ()};
        if (kind != placement_object_kind_t::actor)
            native->get_or_create_spot_async (id, object, "framework.spot").result ().value ();
        auto confirm = native->prepare_store_ready (object).result ().value ();
        const auto committed =
          store ().commit ({request.key, reservation->fence, ready_payload}).result ().value ();
        const auto *ready = std::get_if<object_committed_t> (&committed);
        EXPECT_NE (nullptr, ready);
        if (ready && confirm)
            confirm (ready->ready).result ().value ();
        return reservation->fence;
    };
    if (const auto spot_fence =
          commit (placement_object_kind_t::user_spot, "registered-spot", "room", context)) {
        registered_spot_generation = spot_fence->object_generation;
    }
    commit (placement_object_kind_t::actor, "early", "player");
    if (loss == -60 || loss == -61) {
        using status_t = serial_execution_queue_t::execution_status_t;
        location_reclaim_test_access_t reclaim_clock;
        reclaim_clock.bind (store ());
        auto executor = context->ensure_spot_serial_executor ();
        auto spot = executor->spot_queue ();
        auto actor = executor->actor_executor ("player:early")->queue ();
        auto timer_queue = std::make_shared<serial_execution_queue_t> (*scheduler);
        timer_queue->attach_spot_gate (spot);
        timer_queue->set_execution_policy (runtime.execution_policy ());
        timer_queue->confirm_execution_ready (clock_now.load ());
        context->channel_runtime = std::make_shared<detail::channel_runtime_state_t> ();
        serializer_registry_t serializers;
        context->channel_runtime->serializers = &serializers;
        auto timer = std::make_shared<detail::timer_state_t> ();
        timer->name = "stale-timer";
        timer->serial_queue = timer_queue;
        auto handler = std::make_shared<int> (0);
        timer->handler_instance = handler;
        int timer_calls = 0, actor_calls = 0;
        timer->handler_invoker = [&] (void *, void *, serializer_registry_t &,
                                      const timer_tick_t &) {
            ++timer_calls;
            return task_t<zlink::message_t> (result_t<zlink::message_t>::success ({}));
        };
        context->timers.push_back (timer);
        scheduler->run_all ();
        task_completion_source_t<void> applied, acknowledged, terminal;
        runtime
          .on_execution_discard ([&] (auto policy) {
              return continue_task<void> (
                owner.request_location_execution_discard (std::move (policy)), [&] {
                    applied.complete (result_t<void>::success ());
                    return acknowledged.task ();
                });
          })
          .result ()
          .value ();
        serial_work_options_t work;
        work.completion = [&] (result_t<void> result) { terminal.complete (result); };
        ASSERT_TRUE (actor->try_post ("before-stale", [&] { ++actor_calls; }, work));
        detail::timer_runtime_t::post_fire_count (context, timer, timer_queue, 1);
        // Exercise a temporarily closed admission as well as an open gate.
        stall (runtime);
        ASSERT_EQ (status_t::stopped, actor->execution_status ());
        if (loss == -60) {
            // The claim does not wait for the discard, which has not returned yet.
            lose_lease (runtime);
            EXPECT_TRUE (runtime.owner_lease_usable ());
            ASSERT_TRUE (applied.task ().result_for (auto_connect_wait));
        } else {
            owner
              .request_location_execution_discard (
                [] (const auto &) { return status_t::ownership_lost; })
              .result ()
              .value ();
            renew (runtime);
            EXPECT_EQ (token.lease_generation,
                       lease_access::snapshot (runtime)->token->lease_generation);
        }
        EXPECT_EQ (status_t::ownership_lost, actor->execution_status ());
        EXPECT_EQ (status_t::ownership_lost, spot->execution_status ());
        auto terminal_task = terminal.task ();
        ASSERT_TRUE (scheduler->run_until (terminal_task, auto_connect_wait));
        scheduler->run_all ();
        EXPECT_FALSE (terminal.task ().result ());
        EXPECT_EQ (framework_error_kind_t::not_found, terminal.task ().result ().error_kind ());
        EXPECT_EQ (0, actor_calls);
        EXPECT_EQ (0, timer_calls);
        EXPECT_EQ (status_t::ownership_lost, actor->execution_status ());
        EXPECT_EQ (status_t::ownership_lost, timer_queue->execution_status ());
        actor->set_execution_policy (runtime.execution_policy ());
        actor->confirm_execution_ready (clock_now.load ());
        EXPECT_FALSE (actor->try_post ("after-new-claim", [&] { ++actor_calls; }));
        auto fresh = std::make_shared<serial_execution_queue_t> (*scheduler);
        fresh->set_execution_policy (runtime.execution_policy ());
        fresh->confirm_execution_ready (clock_now.load ());
        ASSERT_TRUE (fresh->try_post ("new-incarnation", [&] { ++actor_calls; }));
        scheduler->run_all ();
        EXPECT_EQ (1, actor_calls);
        fresh->cancel_pending ();
        acknowledged.complete (result_t<void>::success ());
        // Local discard must settle before the repository starts release.
        // The reclaim clock is independent of the owner's admission clock.
        ASSERT_TRUE (lease_access::cleanup_submitted (runtime, auto_connect_wait,
                                                      [&] { scheduler->run_all (); }));
        // The owner recorded this discard itself, so the release wait does not apply (§6.1): the
        // reclaim clock never moved and no observation was needed.
        EXPECT_TRUE (std::holds_alternative<authority_missing_t> (
          store ().read_authority_core (actor_authority_key ("early")).result ().value ()));
        EXPECT_EQ (0u, location_reclaim_test_access_t::observations (store ()));
        scheduler->run_all ();
        runtime.stop ();
        ASSERT_TRUE (close_executor (executor));
        release_context ();
        return;
    }
    if (loss == -3) {
        auto executor = context->ensure_spot_serial_executor ();
        auto gate = executor->actor_executor ("player:early")->queue ();
        context->actor_count = 1;
        node->actor_instances["player:early"] = std::make_shared<int> (1);
        task_completion_source_t<void> requested;
        runtime
          .on_execution_discard ([weak = std::weak_ptr (node), &requested] (auto policy) {
              if (auto state = weak.lock ())
                  detail::spot_node_runtime_t (state).request_location_execution_discard (
                    std::move (policy));
              requested.complete (result_t<void>::success ());
          })
          .result ()
          .value ();
        scheduler->run_all ();
        std::latch entered (1), release (1);
        auto blocked = std::async (std::launch::async, [&] {
            node->lane.run_sync ([&] {
                entered.count_down ();
                release.wait ();
            });
        });
        entered.wait ();
        lose_lease (runtime);
        ASSERT_TRUE (requested.task ().result_for (auto_connect_wait));
        runtime.stop ();
        release.count_down ();
        blocked.get ();
        // Fence the owner's queued discard decision before observing its worker submissions.
        node->lane.run_sync ([] {});
        EXPECT_EQ (0u, scheduler->pending_work ());
        EXPECT_FALSE (context->closed);
        EXPECT_EQ (1u, context->actor_count);
        EXPECT_TRUE (node->actor_instances.contains ("player:early"));
        gate->cancel_pending ();
        ASSERT_TRUE (close_executor (executor));
        release_context ();
        node->lane.run_sync ([&] { node->native_node.reset (); });
        return;
    }
    if (loss == -1) {
        auto executor = context->ensure_spot_serial_executor ();
        scheduler->run_all ();
        // Failed renewals decide nothing, even after more than the lease TTL.
        unreachable (true);
        run_for (runtime, 2 * options.owner_lease_ttl);
        EXPECT_TRUE (runtime.owner_lease_usable ());
        protocol::spot_route_fence_t route{
          .spot_id = "registered-spot",
          .object_generation = context->object_generation,
          .target_node_routing_id = descriptor.rid.to_bytes (),
          .target_node_generation = 1,
          .authority_owner_generation = context->authority_owner_generation,
          .owner_lease_generation = static_cast<std::uint64_t> (token.lease_generation)};
        stateful::accepted_record_authority_query_t actor_query;
        actor_query.target = *native->objects ().find (stateful::object_kind_t::actor, "early");
        actor_query.requested_authority_owner_generation =
          actor_query.target.authority_owner_generation;
        actor_query.requested_object_generation = actor_query.target.object_generation;
        actor_query.target_node_routing_id = descriptor.rid.to_bytes ();
        actor_query.target_node_generation = 1;
        actor_query.source_node_routing_id = descriptor.rid.to_bytes ();
        actor_query.source_node_generation = 1;
        actor_query.source_original =
          mesh::request_source_t{std::make_shared<const mesh_node_descriptor_t> (descriptor)};
        const auto accepted = [&] {
            return native
              ->accepted_record_authority (actor_query, runtime.current_owner_observation ())
              .result ()
              .value ()
              .has_value ();
        };
        const auto dispatched = [&] {
            auto prepared = owner.prepare_spot_dispatch ("registered-spot", route).result ();
            if (prepared)
                prepared.value ()->terminal ();
            return bool (prepared);
        };
        forbid_io (true);
        EXPECT_TRUE (accepted ());
        EXPECT_TRUE (dispatched ());
        EXPECT_EQ (0, forbidden_calls ());
        forbid_io (false);
        stall (runtime);
        EXPECT_FALSE (accepted ());
        EXPECT_FALSE (dispatched ());
        // The Store returns with the same lease: the objects go on and nothing reads them again.
        unreachable (false);
        provider.authority_reads = 0;
        memory.authority_reads = 0;
        renew (runtime);
        EXPECT_TRUE (accepted ());
        EXPECT_TRUE (dispatched ());
        EXPECT_EQ (0u, provider.authority_reads.load () + memory.authority_reads.load ());
        ASSERT_TRUE (close_executor (executor));
        release_context ();
        return;
    }
    if (loss != 0) {
        node->snapshot.routing_id = descriptor.rid;
        context->actor_count = 2;
        commit (placement_object_kind_t::actor, "late", "player");
        node->actor_instances["player:early"] = std::make_shared<int> (1);
        node->actor_instances["player:late"] = std::make_shared<int> (2);
        const std::weak_ptr<void> early_instance = node->actor_instances.at ("player:early");
        const std::weak_ptr<void> late_instance = node->actor_instances.at ("player:late");
        runtime
          .on_execution_discard (
            [weak = std::weak_ptr (node)] (auto policy) {
                if (auto state = weak.lock ())
                    detail::spot_node_runtime_t (state).request_location_execution_discard (
                      std::move (policy));
            },
            [weak = std::weak_ptr (node),
             owner_id = runtime.owner_id ()] (authority_key_t key, authority_snapshot_t snapshot) {
                if (auto state = weak.lock ())
                    detail::spot_node_runtime_t (state).observe_location_authority (
                      std::move (key), std::move (snapshot), owner_id);
            })
          .result ()
          .value ();
        auto finished = std::make_shared<task_completion_source_t<bool>> ();
        context->merged_close_results.push_back (
          [finished] (result_t<bool> result) { finished->complete (std::move (result)); });
        auto executor = context->ensure_spot_serial_executor ();
        auto early = executor->actor_executor ("player:early")->queue ();
        auto late = executor->actor_executor ("player:late")->queue ();
        auto spot_gate = executor->spot_queue ();
        const auto key =
          loss % 2 == 0 ? spot_authority_key ("registered-spot") : actor_authority_key ("early");
        const auto before = store ().read_authority (key).result ().value ();
        const auto snapshot = std::get<authority_snapshot_t> (before);
        const authority_mutation_t mutation =
          loss > 2 ? authority_mutation_t{authority_retarget_t{snapshot.payload,
                                                               snapshot.allocation.target}}
                   : authority_mutation_t{authority_reincarnate_t{snapshot.payload}};
        const auto changed = store ()
                               .compare_exchange_authority (key, snapshot.store_version, mutation)
                               .result ()
                               .value ();
        ASSERT_TRUE (std::holds_alternative<authority_stored_t> (changed));
        scheduler->run_all ();
        int handlers = 0;
        std::atomic_int cancelled{0};
        auto cancellations = std::make_shared<task_completion_source_t<void>> ();
        auto cancellations_finished = cancellations->task ();
        const auto expected_cancellations = loss % 2 == 0 ? 2 : 1;
        serial_work_options_t pending;
        pending.completion = [&] (result_t<void> result) {
            EXPECT_FALSE (result);
            if (!result && result.error ())
                EXPECT_EQ (framework_error_kind_t::not_found, result.error_kind ());
            if (cancelled.fetch_add (1) + 1 == expected_cancellations)
                cancellations->complete (result_t<void>::success ());
        };
        ASSERT_TRUE (early->try_post ("lost-actor", [&] { ++handlers; }, pending));
        if (loss % 2 == 0)
            ASSERT_TRUE (spot_gate->try_post ("lost-spot", [&] { ++handlers; }, pending));
        // This exact read shows the changed incarnation while the lease stays the same.
        store ().read_authority (key).result ().value ();
        lease_access::lane (runtime).run_sync ([] {});
        node->lane.run_sync ([] {});
        native->objects ().find_async (stateful::object_kind_t::actor, "early").result ().value ();
        node->lane.run_sync ([] {});
        // The local cleanup does not need the Store.
        unreachable (true);
        scheduler->run_all ();
        ASSERT_TRUE (scheduler->run_until (cancellations_finished, auto_connect_wait));
        if (loss % 2 == 0 && spot_gate->closed ()) {
            auto closed = finished->task ();
            ASSERT_TRUE (scheduler->run_until (closed, auto_connect_wait));
            EXPECT_TRUE (closed.result ().value ());
        }
        EXPECT_EQ (0, handlers);
        EXPECT_EQ (expected_cancellations, cancelled.load ());
        EXPECT_TRUE (early->closed ());
        if (loss % 2 == 0) {
            EXPECT_TRUE (late->closed ());
            EXPECT_TRUE (spot_gate->closed ());
        } else {
            ASSERT_TRUE (late->try_post ("other-preserved", [&] { ++handlers; }));
            scheduler->run_all ();
            EXPECT_EQ (1, handlers);
            EXPECT_FALSE (late_instance.expired ());
            unreachable (false);
            lose_lease (runtime);
            auto closed = finished->task ();
            ASSERT_TRUE (scheduler->run_until (closed, auto_connect_wait));
            EXPECT_TRUE (closed.result ().value ());
            EXPECT_TRUE (late->closed ());
        }
        EXPECT_TRUE (early_instance.expired ());
        EXPECT_TRUE (late_instance.expired ());
        unreachable (false);
        lose_lease (runtime);
        EXPECT_FALSE (early->try_post ("cannot-resume", [&] { ++handlers; }));
        if (loss % 2 == 0)
            EXPECT_FALSE (spot_gate->try_post ("cannot-resume-spot", [&] { ++handlers; }));
        // The discard of the last claim must not use the node below.
        runtime.stop ();
        node->lane.run_sync ([] {});
        ASSERT_TRUE (close_executor (executor));
        release_context ();
        return;
    }
    std::vector<std::shared_ptr<detail::spot_context_state_t>> excluded_spots;
    auto closing = std::make_shared<task_completion_source_t<host::spot_close_commit_t>> ();
    auto closing_finished = std::make_shared<task_completion_source_t<bool>> ();
    for (const auto &id : {"creating-spot", "closing-spot", "source-spot", "target-spot"}) {
        auto excluded = std::make_shared<detail::spot_context_state_t> ();
        excluded->node = node;
        excluded->lane_owner = node;
        excluded->serial_executor = scheduler;
        excluded->spot_id = spot_id_t (id);
        excluded->spot_name = "room";
        excluded->mesh_name = descriptor.mesh_name;
        excluded->node_rid = context->node_rid;
        excluded->object_generation = 1;
        excluded->authority_owner_generation = 1;
        excluded->execution_mode = context->execution_mode;
        node->lane.run_sync ([&] {
            node->spot_contexts_by_id.emplace (id,
                                               detail::spot_context_access_t::create (excluded));
        });
        excluded->ensure_spot_serial_executor ();
        if (std::string_view (id) != "creating-spot") {
            commit (placement_object_kind_t::user_spot, id, "room", excluded);
        }
        if (std::string_view (id) == "closing-spot") {
            auto late_confirmation =
              native
                ->prepare_store_ready ({stateful::object_kind_t::user_spot, id,
                                        excluded->object_generation,
                                        excluded->authority_owner_generation, descriptor.mesh_name,
                                        descriptor.rid.to_string ()})
                .result ()
                .value ();
            excluded->request_close ([closing] { return closing->task (); },
                                     [finished = closing_finished] (result_t<bool> result) mutable {
                                         finished->complete (std::move (result));
                                     });
            scheduler->run_all ();
            EXPECT_NE (0u, excluded->close_reservation);
            ASSERT_TRUE (late_confirmation);
            late_confirmation (std::nullopt).result ().value ();
        }
        if (std::string_view (id) == "source-spot" || std::string_view (id) == "target-spot") {
            const auto object = native->objects ().find (stateful::object_kind_t::user_spot, id);
            ASSERT_TRUE (object);
            const auto seal =
              native->objects ().try_seal_relocation_aggregate ({*object}).result ().value ();
            ASSERT_EQ (stateful::stateful_error_t::none, seal.error);
        }
        excluded_spots.push_back (excluded);
    }
    const auto creating = native->objects ().begin_create (
      {stateful::object_kind_t::actor, "creating-actor", "player", descriptor.mesh_name});
    ASSERT_EQ (stateful::stateful_error_t::none, creating.error);
    node->actor_types_by_id["creating-actor"] = "player";
    node->actor_spot_ids["player:creating-actor"] = context->spot_id;
    node->actor_generations["player:creating-actor"] = creating.object.object_generation;
    auto creating_gate =
      context->ensure_spot_serial_executor ()->actor_executor ("player:creating-actor")->queue ();
    EXPECT_FALSE (native->objects ().find (stateful::object_kind_t::actor, "creating-actor"));
    auto executor = context->ensure_spot_serial_executor ();
    auto early = executor->actor_executor ("player:early")->queue ();
    auto late = executor->actor_executor ("player:late")->queue ();
    auto timer = executor->timer_queue ("registered-timer");
    unreachable (true);
    run_for (runtime, options.owner_lease_ttl);
    auto new_timer = executor->timer_queue ("created-during-the-outage");
    unreachable (false);
    commit (placement_object_kind_t::actor, "late", "player");
    int early_calls = 0, late_calls = 0, timer_calls = 0, new_timer_calls = 0;
    ASSERT_TRUE (early->try_post ("early", [&] { ++early_calls; }));
    ASSERT_TRUE (timer->try_post ("timer", [&] { ++timer_calls; }));
    ASSERT_TRUE (new_timer->try_post ("new-timer", [&] { ++new_timer_calls; }));
    scheduler->run_all ();
    EXPECT_EQ (1, new_timer_calls);
    EXPECT_EQ (1, early_calls);
    EXPECT_EQ (1, timer_calls);
    // Losing the lease discards the objects in every state.
    lose_lease (runtime);
    EXPECT_FALSE (creating_gate->execution_allowed ());
    for (const auto &excluded : excluded_spots) {
        const auto gate = excluded->ensure_spot_serial_executor ()->spot_queue ();
        EXPECT_FALSE (gate->execution_allowed ());
    }
    ASSERT_TRUE (early->try_post ("after-loss", [&] { ++early_calls; }));
    ASSERT_TRUE (late->try_post ("after-loss-late", [&] { ++late_calls; }));
    ASSERT_TRUE (timer->try_post ("after-loss-timer", [&] { ++timer_calls; }));
    ASSERT_TRUE (new_timer->try_post ("after-loss-new-timer", [&] { ++new_timer_calls; }));
    scheduler->run_all ();
    EXPECT_EQ (1, early_calls);
    EXPECT_EQ (0, late_calls);
    EXPECT_EQ (1, timer_calls);
    EXPECT_EQ (1, new_timer_calls);
    const auto early_ref = native->objects ().find (stateful::object_kind_t::actor, "early");
    ASSERT_TRUE (early_ref);
    auto replay_confirmation = native->prepare_store_ready (*early_ref).result ().value ();
    ASSERT_TRUE (replay_confirmation);
    replay_confirmation (std::nullopt).result ().value ();
    early->invalidate_execution_ready ();
    early->confirm_execution_ready (clock_now.load ());
    ASSERT_TRUE (early->try_post ("after-new-claim", [&] { ++early_calls; }));
    scheduler->run_all ();
    EXPECT_EQ (1, early_calls);
    early->cancel_pending ();
    late->cancel_pending ();
    executor->spot_queue ()->cancel_pending ();
    timer->cancel_pending ();
    new_timer->cancel_pending ();
    scheduler->run_all ();
    closing->complete (result_t<host::spot_close_commit_t>::success ({}));
    auto close_terminal = closing_finished->task ();
    ASSERT_TRUE (scheduler->run_until (close_terminal, auto_connect_wait));
    EXPECT_FALSE (close_terminal.result ().value ());
    scheduler->run_all ();
    for (const auto &excluded : excluded_spots)
        excluded->ensure_spot_serial_executor ()->spot_queue ()->cancel_pending ();
    creating_gate->cancel_pending ();
    scheduler->run_all ();
    node->lane.run_sync ([&] {
        for (const auto &excluded : excluded_spots)
            excluded->node.reset ();
        node->spot_contexts_by_id.clear ();
        node->native_node.reset ();
        context->node.reset ();
    });
}
} // namespace zlink::framework::runtime
