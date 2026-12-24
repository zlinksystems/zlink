/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/actor_maintenance_join_stream_fixture.hpp"
#include "../support/host_lifecycle_wait.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <variant>

namespace zlink::framework::test::actor_maintenance_join
{
void joined_first_view_reaches_client (bool remote)
{
    auto evidence = std::make_shared<observations_t> ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t source, target;
    configure (source, evidence, first_rid, store, relocations);
    source.app.advanced ().services ().add_factory<relay_session_t> (
      [evidence] (fw::service_provider_t &provider) {
          return std::make_unique<relay_session_t> (provider.get_required<fw::actor_manager_t> (),
                                                    evidence);
      },
      fw::service_lifetime_t::scoped);
    source.app.add_zlink_framework ()
      .add_stream_node (stream_name)
      .bind ("tcp://127.0.0.1:0")
      .register_session<relay_session_t> ();
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    view_client_t connection (services.get_required<fw::framework_runtime_t> ()
                                .listener_status (fw::listener_kind_t::stream, stream_name)
                                .endpoint);
    ASSERT_TRUE (connection.connect ());
    ASSERT_TRUE (connection.view ().has_value ());

    std::optional<fw::service_provider_t> target_services;
    auto *destination = &services;
    if (remote) {
        configure (target, evidence, second_rid, store, relocations);
        target.start ();
        ASSERT_TRUE (ready (target));
        target_services.emplace (target.app.advanced ().services ().build_provider ());
        ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> (), second_rid));
        ASSERT_TRUE (
          peer_ready (target_services->get_required<fw::route_mesh_runtime_t> (), first_rid));
        ASSERT_TRUE (set_published_placement_weight (services, 0, &*target_services));
        destination = &*target_services;
    }
    ASSERT_TRUE (destination->get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                   .async ()
                   .result ());

    auto submitted = std::make_shared<fw::task_completion_source_t<void>> ();
    auto release = std::make_shared<fw::task_completion_source_t<void>> ();
    auto *sender = &destination->get_required<fw::actor_client_t> ();
    evidence->joined_view = [sender, submitted, release] (fw::actor_id_t id) -> fw::task_t<void> {
        // The same public path as Table::publish -> deliver -> bound_session.send.
        co_await sender->send (std::move (id), view_request_t{}).async ();
        submitted->complete (fw::result_t<void>::success ());
        co_await release->task ();
    };
    struct release_joined_t
    {
        std::shared_ptr<fw::task_completion_source_t<void>> release;
        ~release_joined_t () { release->complete (fw::result_t<void>::success ()); }
    } release_joined{release};
    ASSERT_TRUE (services.get_required<fw::actor_client_t> ()
                   .send (fw::actor_id_t (actor_id), move_t{local_spot})
                   .async ()
                   .result ());
    const auto admitted = submitted->task ().result_for (wait_budget);
    ASSERT_TRUE (admitted.has_value ());
    ASSERT_TRUE (*admitted);
    // Membership §4: payload dispatch waits for the joined callback and completion.
    EXPECT_EQ (connection.received_views (), 1u);
    {
        std::lock_guard lock (evidence->mutex);
        EXPECT_TRUE (evidence->completions.empty ());
    }
    release->complete (fw::result_t<void>::success ());
    EXPECT_TRUE (connection.wait_view (1).has_value ());
    {
        std::lock_guard lock (evidence->mutex);
        ASSERT_EQ (evidence->completions.size (), 1u);
        EXPECT_TRUE (
          std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions.front ()));
        EXPECT_EQ (evidence->completion_owners.front (), remote ? second_rid : first_rid);
        EXPECT_EQ (evidence->completion_spots.front (), fw::spot_id_t (local_spot));
    }
}

TEST (ActorMaintenanceJoin, JoinedFirstViewReachesClientLocal)
{
    joined_first_view_reaches_client (false);
}
TEST (ActorMaintenanceJoin, JoinedFirstViewReachesClientRemote)
{
    joined_first_view_reaches_client (true);
}

// Session–Actor binding §5/§8.1: an Actor that a Join moves onto the node that accepted its STREAM
// Session pushes without waiting for command 44. `returning` starts the Actor on the Session's node,
// so that node has already been a relocation source for the same binding.
void relocated_actor_reaches_session_on_target_node (bool returning)
{
    constexpr int completion_view = 100;
    auto evidence = std::make_shared<observations_t> ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t session_host, actor_host;
    configure (session_host, evidence, first_rid, store, relocations);
    session_host.app.advanced ().services ().add_factory<relay_session_t> (
      [evidence] (fw::service_provider_t &provider) {
          return std::make_unique<relay_session_t> (provider.get_required<fw::actor_manager_t> (),
                                                    evidence);
      },
      fw::service_lifetime_t::scoped);
    session_host.app.add_zlink_framework ()
      .add_stream_node (stream_name)
      .bind ("tcp://127.0.0.1:0")
      .register_session<relay_session_t> ();
    session_host.start ();
    ASSERT_TRUE (ready (session_host));
    auto session_services = session_host.app.advanced ().services ().build_provider ();
    // Only this node is placeable yet, so the target room is on the Session's node.
    ASSERT_TRUE (session_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                   .async ()
                   .result ());
    if (returning)
        ASSERT_TRUE (session_services.get_required<fw::actor_manager_t> ()
                       .get_or_create (fw::actor_id_t (actor_id), actor_type)
                       .async ()
                       .result ());

    configure (actor_host, evidence, second_rid, store, relocations);
    actor_host.start ();
    ASSERT_TRUE (ready (actor_host));
    auto actor_services = actor_host.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (session_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (actor_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
    ASSERT_TRUE (set_published_placement_weight (session_services, 0, &actor_services));

    view_client_t connection (session_services.get_required<fw::framework_runtime_t> ()
                                .listener_status (fw::listener_kind_t::stream, stream_name)
                                .endpoint);
    ASSERT_TRUE (connection.connect ());
    int instance = 1;
    std::size_t joins = 0;
    if (returning) {
        ASSERT_TRUE (actor_services.get_required<fw::spot_manager_t> ()
                       .get_or_create (fw::spot_id_t (current_spot), room_type)
                       .async ()
                       .result ());
        ASSERT_EQ (connection.view (), std::optional<int>{instance});
        ASSERT_TRUE (move_to (session_services.get_required<fw::actor_client_t> (), *evidence,
                              current_spot, ++joins));
        ++instance;
    } else {
        const auto created = actor_services.get_required<fw::actor_manager_t> ()
                               .get_or_create (fw::actor_id_t (actor_id), actor_type)
                               .async ()
                               .result ();
        ASSERT_TRUE (created);
        ASSERT_TRUE (std::holds_alternative<fw::actor_create_created_t> (created.value ()));
        ASSERT_EQ (
          std::get<fw::actor_create_created_t> (created.value ()).actor.node_rid ().value (),
          second_rid);
    }
    // The Actor is on the other node: this View crosses the mesh to reach the Session.
    ASSERT_EQ (connection.view (), std::optional<int>{instance});

    const auto native =
      fw::detail::spot_node_runtime_t (
        fw::detail::mesh_node_runtime_t::registrations (session_host.app.advanced ().zlink ())
          .front ()
          ->spot_state)
        .native_node ();
    ASSERT_TRUE (native);
    const auto session_route = [weak = std::weak_ptr (native)] () -> std::string {
        const auto node = weak.lock ();
        const auto binding = node ? node->sessions ().current_binding (actor_id) : std::nullopt;
        return binding ? binding->actor.node_id : std::string ();
    };
    ASSERT_EQ (session_route (), second_rid);
    auto route_at_completion = std::make_shared<std::string> ();
    evidence->join_completion_view = [session_route, route_at_completion] {
        *route_at_completion = session_route ();
        return fw::task_t<void> (fw::result_t<void>::success ());
    };
    evidence->completion_push = completion_view;
    const auto before_join = connection.received_views ();
    ASSERT_TRUE (move_to (actor_services.get_required<fw::actor_client_t> (), *evidence, local_spot,
                          ++joins));
    {
        std::lock_guard lock (evidence->mutex);
        ASSERT_TRUE (
          std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions.back ()));
        ASSERT_EQ (evidence->completion_owners.back (), first_rid);
        // Command 44 follows the completion callback, so this push precedes the route update.
        EXPECT_EQ (*route_at_completion, second_rid);
        ASSERT_TRUE (evidence->completion_push_result);
        const auto &pushed = *evidence->completion_push_result;
        EXPECT_TRUE (pushed) << (pushed.error () ? pushed.error ()->what () : "no error");
    }
    EXPECT_EQ (connection.wait_view (before_join), std::optional<int>{completion_view});

    ASSERT_TRUE (
      host_lifecycle::wait_until ([&] { return session_route () == first_rid; }, wait_budget));
    const auto before_push = connection.received_views ();
    ASSERT_TRUE (session_services.get_required<fw::actor_client_t> ()
                   .send (fw::actor_id_t (actor_id), view_request_t{})
                   .async ()
                   .result ());
    EXPECT_EQ (connection.wait_view (before_push), std::optional<int>{instance + 1});
    EXPECT_EQ (connection.probe (7), std::optional<int>{7});
}

TEST (BoundSessionPush, RelocatedActorReachesSessionOnTargetNode)
{
    relocated_actor_reaches_session_on_target_node (false);
}
TEST (BoundSessionPush, ReturningActorReachesSessionOnTargetNode)
{
    relocated_actor_reaches_session_on_target_node (true);
}
} // namespace zlink::framework::test::actor_maintenance_join
