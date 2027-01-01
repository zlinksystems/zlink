/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/allocation_counter.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/channels/route_channel_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/spots/spot_runtime_ingress_internal.hpp"

#include <zlink/Contracts/Core/context.hpp>
#include <gtest/gtest.h>
#include <future>

namespace
{
using namespace std::chrono_literals;
using namespace zlink::framework;

template <typename Read> void expect_read_while_busy (runtime::state_lane_t &lane, Read read)
{
    auto work = std::make_shared<std::packaged_task<task_t<void> ()>> (std::move (read));
    auto submitted = work->get_future ();
    // Hold the lane on the test thread until the infrastructure coroutine returns.
    // The deadline only releases a blocked reader on failure.
    lane.run_sync ([&] {
        lane.executor ().submit ([work] { (*work) (); });
        EXPECT_EQ (std::future_status::ready, submitted.wait_for (2s));
    });
    auto completed = submitted.get ();
    ASSERT_TRUE (completed.await_ready ());
    completed.result ().value ();
}

TEST (CppFrameworkLaneGetters, StartedMeshConfigurationIsReadableWhileOwnerIsBusy)
{
    auto state = test::runtime_failure_fixture<detail::mesh_node_builder_state_t> ("work");
    state->core_context = std::make_shared<zlink::context_t> ();
    state->default_request_timeout = 123ms;
    state->object_role = object_role_t::server;
    state->actor_limit = 17;
    state->spot_limit = 23;
    state->channels.emplace ("chat", detail::mesh_channel_registration_t{100, {}, true, false});
    state->channels.emplace ("game", detail::mesh_channel_registration_t{100, {}, true, true});
    detail::mesh_node_runtime_t node (state);
    node.start ().result ().value ();
    const auto rid = node.status ().routing_id ();
    expect_read_while_busy (state->lane, [&] () -> task_t<void> {
        EXPECT_EQ ("work", node.mesh_name ());
        EXPECT_EQ (123ms, node.default_request_timeout ());
        EXPECT_EQ (rid, node.routing_id ());
        EXPECT_EQ (object_role_t::server, node.object_role ());
        EXPECT_EQ (17, node.actor_limit ());
        EXPECT_EQ (23, node.spot_limit ());
        const std::vector<std::string> expected{"chat", "game"};
        EXPECT_EQ (expected, node.channel_names ());
        std::vector<std::string> visited;
        node.visit_channel_names ([&] (const auto &name) { visited.push_back (name); });
        EXPECT_EQ (expected, visited);
        auto monitoring = node.monitoring_configuration_async ();
        if (monitoring.await_ready ())
            EXPECT_EQ (std::make_tuple (expected, 17, 23), monitoring.result ().value ());
        else
            ADD_FAILURE () << "Monitoring configuration was deferred";
        co_return;
    });
    node.stop ();
}

TEST (CppFrameworkLaneGetters, RouteTimeoutIsReadableWhileOwnerIsBusy)
{
    detail::route_channel_runtime_t route ("work");
    route.default_request_timeout (321ms);
    route.start ();
    expect_read_while_busy (auto_connect_owner_lane (route), [&] () -> task_t<void> {
        EXPECT_EQ (321ms, route.default_request_timeout ());
        co_return;
    });
}

TEST (CppFrameworkLaneGetters, SynchronousMeshSnapshotsOnlyAllocateTheirReturnedValue)
{
    auto state =
      test::runtime_failure_fixture<detail::mesh_node_builder_state_t> (std::string (128, 'm'));
    state->routing_id = zlink::routing_id_t::from (std::string ("getter-node"));
    state->default_request_timeout = 123ms;
    detail::mesh_node_runtime_t node (state);
    // Warm the lane and counter before measuring the synchronous owner turn.
    ASSERT_EQ (state->routing_id, node.routing_id ());
    ASSERT_EQ (state->default_request_timeout, node.default_request_timeout ());
    ASSERT_EQ (state->mesh_name, node.mesh_name ());

    std::optional<zlink::routing_id_t> rid;
    auto timeout = 0ms;
    std::string name;
    std::string baseline;
    const auto copy_allocations = tests::count_allocations ([&] { baseline = state->mesh_name; });
    const auto rid_allocations = tests::count_allocations ([&] { rid = node.routing_id (); });
    const auto timeout_allocations =
      tests::count_allocations ([&] { timeout = node.default_request_timeout (); });
    const auto name_allocations = tests::count_allocations ([&] { name = node.mesh_name (); });
    EXPECT_EQ (state->routing_id, rid);
    EXPECT_EQ (123ms, timeout);
    EXPECT_EQ (baseline, name);
    EXPECT_EQ (0u, rid_allocations);
    EXPECT_EQ (0u, timeout_allocations);
    EXPECT_EQ (copy_allocations, name_allocations);
    RecordProperty ("routing_id_allocations", rid_allocations);
    RecordProperty ("timeout_allocations", timeout_allocations);
    RecordProperty ("mesh_name_allocations", name_allocations);
    RecordProperty ("mesh_name_copy_allocations", copy_allocations);
}

TEST (CppFrameworkLaneGetters, RouteChannelSnapshotsDoNotAllocateCompletionState)
{
    detail::route_channel_runtime_t route ("getter-route");
    const auto expected = zlink::routing_id_t::from (std::string ("route-node"));
    route.routing_id (expected);
    route.default_request_timeout (321ms);
    route.start ();
    ASSERT_EQ (expected, route.routing_id ());
    ASSERT_EQ (321ms, route.default_request_timeout ());
    ASSERT_TRUE (route.running ());
    std::optional<zlink::routing_id_t> rid;
    auto timeout = 0ms;
    bool running = false;
    const auto rid_allocations = tests::count_allocations ([&] { rid = route.routing_id (); });
    const auto timeout_allocations =
      tests::count_allocations ([&] { timeout = route.default_request_timeout (); });
    const auto running_allocations = tests::count_allocations ([&] { running = route.running (); });
    EXPECT_EQ (expected, rid);
    EXPECT_EQ (321ms, timeout);
    EXPECT_TRUE (running);
    EXPECT_EQ (0u, rid_allocations);
    EXPECT_EQ (0u, timeout_allocations);
    EXPECT_EQ (0u, running_allocations);
    RecordProperty ("route_routing_id_allocations", rid_allocations);
    RecordProperty ("route_timeout_allocations", timeout_allocations);
    RecordProperty ("route_running_allocations", running_allocations);
    route.stop ();
}

TEST (CppFrameworkLaneGetters, MeshSnapshotsRetainReentrancyAndClosedLaneErrors)
{
    auto state = test::runtime_failure_fixture<detail::mesh_node_builder_state_t> ("getter-errors");
    detail::mesh_node_runtime_t node (state);
    state->lane.run_sync ([&] {
        EXPECT_THROW (node.routing_id (), std::logic_error);
        EXPECT_THROW (node.default_request_timeout (), std::logic_error);
        EXPECT_THROW (node.mesh_name (), std::logic_error);
    });
    state->lane.close ();
    EXPECT_THROW (node.routing_id (), std::runtime_error);
    EXPECT_THROW (node.default_request_timeout (), std::runtime_error);
    EXPECT_THROW (node.mesh_name (), std::runtime_error);
}

TEST (CppFrameworkLaneGetters, WarmActorIngressRetainsExistingIndexEntry)
{
    auto node = std::make_shared<detail::spot_node_builder_state_t> ("actor-index");
    auto spot = std::make_shared<detail::spot_context_state_t> ();
    spot->node = node;
    spot->spot_id = "entry";
    spot->spot_instance = std::make_shared<int> (0);
    node->spot_contexts_by_id.emplace (spot->spot_id, detail::spot_context_access_t::create (spot));
    node->actor_factories.try_emplace ("player");

    constexpr std::size_t actor_count = 1000;
    const auto rid = node_rid_t::from_string ("actor-index");
    const auto actor = detail::actor_ref_access_t::make (rid, "player", "actor-0", 1, {});
    const auto key = std::string ("player:actor-0");
    node->lane
      .run ([&] {
          for (std::size_t i = 0; i < actor_count; ++i) {
              const auto id = "actor-" + std::to_string (i);
              node->set_actor_instance ("player:" + id,
                                        detail::actor_ref_access_t::make (rid, "player", id, 1, {}),
                                        std::make_shared<int> (0));
          }
          node->actor_spot_ids.emplace (key, spot->spot_id);
      })
      .get ();
    const auto [instance, capacity] =
      node->lane
        .run ([&] {
            const auto selected = node->actor_instances.at (key);
            auto &indexed_id = node->actor_instance_index.at (selected.get ()).second;
            // Mark the storage while keeping the indexed identity unchanged.
            indexed_id.reserve (512);
            return std::pair{selected, indexed_id.capacity ()};
        })
        .get ();

    for (int i = 0; i < 16; ++i) {
        detail::actor_dispatch_admission_token_t admission (node, key, {}, {}, {});
        const auto acquired = admission.acquire_dispatch_phase (actor);
        ASSERT_TRUE (acquired);
        ASSERT_TRUE (acquired.value ().warm_materialization);
        EXPECT_EQ (instance, acquired.value ().warm_materialization->actor_instance);
    }
    node->lane
      .run ([&] {
          EXPECT_EQ (actor_count, node->actor_instance_index.size ());
          const auto &entry = node->actor_instance_index.at (instance.get ());
          EXPECT_EQ ("actor-0", entry.second);
          EXPECT_EQ (capacity, entry.second.capacity ());
      })
      .get ();
}

TEST (CppFrameworkLaneGetters, ReplacingAndRecreatingActorRetiresOldAddresses)
{
    auto node = std::make_shared<detail::spot_node_builder_state_t> ("actor-index");
    const auto rid = node_rid_t::from_string ("actor-index");
    const auto original = detail::actor_ref_access_t::make (rid, "player", "actor-0", 1, {});
    const auto recreated = detail::actor_ref_access_t::make (rid, "player", "actor-0", 2, {});
    const auto key = std::string ("player:actor-0");
    const auto first = std::make_shared<int> (1);
    const auto replacement = std::make_shared<int> (2);
    const auto recreated_instance = std::make_shared<int> (3);

    node->lane
      .run ([&] {
          node->set_actor_instance (key, original, first);
          ASSERT_TRUE (node->actor_instance_index.contains (first.get ()));
          node->set_actor_instance (key, original, replacement);
          EXPECT_FALSE (node->actor_instance_index.contains (first.get ()));
          EXPECT_TRUE (node->actor_instance_index.contains (replacement.get ()));
          node->erase_actor_instance (key);
          EXPECT_TRUE (node->actor_instance_index.empty ());

          node->set_actor_instance (key, recreated, recreated_instance);
          EXPECT_EQ (1u, node->actor_instance_index.size ());
          EXPECT_TRUE (node->actor_instance_index.contains (recreated_instance.get ()));
      })
      .get ();
}

TEST (CppFrameworkLaneGetters, ErasingActorExecutorsDoesNotAllocateMapCopies)
{
    auto worker = std::make_shared<runtime::offload_executor_t> (2);
    runtime::state_lane_t lane (*worker);
    detail::spot_serial_executor_t serial (worker, lane,
                                           runtime::serial_lane_policy_t::spot_wide ());
    std::vector<std::string> keys;
    for (int i = 0; i < 1000; ++i)
        keys.push_back ("player:actor-" + std::to_string (i));
    lane
      .run ([&] {
          for (const auto &key : keys)
              ASSERT_TRUE (serial.ensure_actor_queue (key));

          const auto allocations = tests::count_allocations ([&] {
              for (const auto &key : keys)
                  serial.erase_actor_queue (key);
          });
          EXPECT_EQ (0u, allocations);
          for (const auto &key : keys)
              EXPECT_FALSE (serial.find_actor_executor (key));
      })
      .get ();
    serial.close ();
}

TEST (CppFrameworkLaneGetters, ActorDispatchDoesNotEnterNodeLane)
{
    auto worker = std::make_shared<runtime::offload_executor_t> (2);
    runtime::state_lane_t lane (*worker);
    detail::spot_serial_executor_t serial (worker, lane,
                                           runtime::serial_lane_policy_t::per_actor_spot ());
    const std::string key = "player:actor";
    const auto executor = serial.actor_executor (key);
    ASSERT_TRUE (executor);
    const auto identity = executor->queue_identity ();
    ASSERT_NE (nullptr, identity);

    // The node lane rejects every new turn after close. The retained Actor
    // queue and its worker remain live independently of the node lane.
    lane.close ();
    const auto work = [] (auto complete) { complete ([] {}); };
    EXPECT_NO_THROW (EXPECT_EQ (identity, serial.actor_queue_identity (key)));
    EXPECT_NO_THROW (EXPECT_TRUE (serial.actor_queue_matches (key, identity)));
    EXPECT_NO_THROW (EXPECT_TRUE (serial.execute_actor (key, "dispatch", work)));
    EXPECT_NO_THROW ({
        const auto submitted = serial.execute_actor_cancellable (key, "cancellable", work, [] {});
        ASSERT_TRUE (submitted);
        EXPECT_EQ (executor->queue (), submitted.value ().queue);
    });
    EXPECT_NO_THROW (EXPECT_EQ (nullptr, serial.actor_queue_identity ("missing")));
    EXPECT_NO_THROW (EXPECT_FALSE (serial.execute_actor ("missing", "dispatch", work)));
    EXPECT_NO_THROW (
      EXPECT_FALSE (serial.execute_actor_cancellable ("missing", "cancellable", work, [] {})));
    executor->queue ()->drain ();
}
} // namespace
