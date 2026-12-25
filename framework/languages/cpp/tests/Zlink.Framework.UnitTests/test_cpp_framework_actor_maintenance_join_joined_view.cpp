/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_actors.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/actor_maintenance_join_stream_fixture.hpp"
#include "../support/host_lifecycle_wait.hpp"
#include "../support/scope_exit.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <cstdio>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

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

// Two nodes: `session_host` accepts the STREAM Session and owns the `local_spot` room the Actor joins,
// and `actor_host` owns the Actor before that Join.
inline std::string diag_error (const std::exception_ptr &error)
{
    if (!error)
        return "-";
    try {
        std::rethrow_exception (error);
    }
    catch (const std::exception &caught) {
        return caught.what ();
    }
    catch (...) {
        return "unknown";
    }
}
inline void diag_flow (const char *node, const fw::message_flow_event_t &event)
{
    if (event.outcome != fw::message_flow_outcome_t::dropped && !event.exception && !event.reason
        && !(event.actor_id == actor_id && event.detail_stage
             && event.detail_stage->starts_with ("relay_actor_packet")))
        return;
    diag_note (
                  "flow %s outcome=%d surface=%d kind=%d packet=%s stage=%s result=%s "
                  "reason=%d error=%s",
                  node, static_cast<int> (event.outcome), static_cast<int> (event.surface),
                  static_cast<int> (event.message_kind), event.packet_name.value_or ("-").c_str (),
                  event.detail_stage.value_or ("-").c_str (),
                  event.detail_result.value_or ("-").c_str (),
                  event.reason ? static_cast<int> (*event.reason) : -1,
                  diag_error (event.exception).c_str ());
}
inline void diag_observe (host_t &host,
                          const char *node,
                          std::function<void (const fw::message_flow_event_t &)> next)
{
    auto &dispatch = host.app.add_zlink_framework ().configure_dispatch ();
    fw::detail::dispatch_options_access_t::set_observer_for_tests (
      dispatch, [node, next = std::move (next)] (const fw::message_flow_event_t &event) {
          diag_flow (node, event);
          if (next)
              next (event);
      });
    fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      dispatch, [node] (const fw::message_dispatch_error_event_t &event) {
          diag_note ("error %s surface=%d reason=%d packet=%s error=%s", node,
                        static_cast<int> (event.surface), static_cast<int> (event.reason),
                        event.packet_name.value_or ("-").c_str (),
                        diag_error (event.exception).c_str ());
      });
}
inline void diag_gateway (const char *label, fw::detail::actor_gateway_runtime_t &gateway)
{
    const auto state = gateway.weak_state ().lock ();
    if (!state)
        return;
    state->sync ([&] {
        const auto found = state->actors_by_id.find (actor_id);
        if (found == state->actors_by_id.end ()) {
            diag_note ("gateway %s record=none", label);
            return;
        }
        const auto &record = found->second;
        const auto &route = record.bound_session_route;
        diag_note (
          "gateway %s ref=%s bound=%d disconnected=%d stream=%d token=%llu sink=%d route=%s "
          "authority=%llu lease=%llu binding=%llu sequence=%llu unknown=%d",
          label, std::string (record.ref.node_rid ().value ()).c_str (), record.bound,
          static_cast<bool> (record.disconnected), record.bound_session_stream_sink,
          static_cast<unsigned long long> (record.binding_token),
          static_cast<int> (state->bound_session_sinks.contains (actor_id)),
          route ? route->node_rid.to_string ().c_str () : "none",
          static_cast<unsigned long long> (route ? route->authority_owner_generation : 0),
          static_cast<unsigned long long> (route ? route->owner_lease_generation : 0),
          static_cast<unsigned long long> (route ? route->binding_generation : 0),
          static_cast<unsigned long long> (route ? route->session_sequence : 0),
          route ? route->session_sequence_baseline_unknown : false);
    });
}

struct session_target_pair_t
{
    std::shared_ptr<observations_t> evidence = std::make_shared<observations_t> ();
    std::function<void (const fw::message_flow_event_t &)> observer;
    host_t session_host, actor_host;
    std::optional<fw::service_provider_t> session_services, actor_services;
    std::string endpoint;

    // `returning` creates the Actor on the Session's node; the caller moves it away first.
    void start (bool returning)
    {
        auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
        auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
        configure (session_host, evidence, first_rid, store, relocations);
        diag_observe (session_host, "A", observer);
        session_host.app.advanced ().services ().add_factory<relay_session_t> (
          [evidence = evidence] (fw::service_provider_t &provider) {
              return std::make_unique<relay_session_t> (
                provider.get_required<fw::actor_manager_t> (), evidence);
          },
          fw::service_lifetime_t::scoped);
        session_host.app.add_zlink_framework ()
          .add_stream_node (stream_name)
          .bind ("tcp://127.0.0.1:0")
          .register_session<relay_session_t> ();
        session_host.start ();
        ASSERT_TRUE (ready (session_host));
        session_services.emplace (session_host.app.advanced ().services ().build_provider ());
        // Only this node is placeable yet, so the target room is on the Session's node.
        ASSERT_TRUE (session_services->get_required<fw::spot_manager_t> ()
                       .get_or_create (fw::spot_id_t (local_spot), room_type)
                       .async ()
                       .result ());
        if (returning)
            ASSERT_TRUE (session_services->get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .async ()
                           .result ());

        configure (actor_host, evidence, second_rid, store, relocations);
        diag_observe (actor_host, "B", {});
        actor_host.start ();
        ASSERT_TRUE (ready (actor_host));
        actor_services.emplace (actor_host.app.advanced ().services ().build_provider ());
        ASSERT_TRUE (
          peer_ready (session_services->get_required<fw::route_mesh_runtime_t> (), second_rid));
        ASSERT_TRUE (
          peer_ready (actor_services->get_required<fw::route_mesh_runtime_t> (), first_rid));
        ASSERT_TRUE (set_published_placement_weight (*session_services, 0, &*actor_services));
        endpoint = session_services->get_required<fw::framework_runtime_t> ()
                     .listener_status (fw::listener_kind_t::stream, stream_name)
                     .endpoint;
        if (returning)
            return;
        const auto created = actor_services->get_required<fw::actor_manager_t> ()
                               .get_or_create (fw::actor_id_t (actor_id), actor_type)
                               .async ()
                               .result ();
        ASSERT_TRUE (created);
        ASSERT_TRUE (std::holds_alternative<fw::actor_create_created_t> (created.value ()));
        ASSERT_EQ (
          std::get<fw::actor_create_created_t> (created.value ()).actor.node_rid ().value (),
          second_rid);
    }

    std::shared_ptr<fw::runtime::host::public_host_runtime_t> session_node ()
    {
        return fw::detail::spot_node_runtime_t (fw::detail::mesh_node_runtime_t::registrations (
                                                  session_host.app.advanced ().zlink ())
                                                  .front ()
                                                  ->spot_state)
          .native_node ();
    }
};

// Session–Actor binding §5/§8.1: an Actor that a Join moves onto the node that accepted its STREAM
// Session pushes without waiting for command 44. `returning` starts the Actor on the Session's node,
// so that node has already been a relocation source for the same binding.
void relocated_actor_reaches_session_on_target_node (bool returning)
{
    constexpr int completion_view = 100;
    session_target_pair_t nodes;
    ASSERT_NO_FATAL_FAILURE (nodes.start (returning));
    auto &evidence = *nodes.evidence;
    view_client_t connection (nodes.endpoint);
    ASSERT_TRUE (connection.connect ());
    int instance = 1;
    std::size_t joins = 0;
    if (returning) {
        ASSERT_TRUE (nodes.actor_services->get_required<fw::spot_manager_t> ()
                       .get_or_create (fw::spot_id_t (current_spot), room_type)
                       .async ()
                       .result ());
        ASSERT_EQ (connection.view (), std::optional<int>{instance});
        ASSERT_TRUE (move_to (nodes.session_services->get_required<fw::actor_client_t> (), evidence,
                              current_spot, ++joins));
        ++instance;
    }
    // The Actor is on the other node: this View crosses the mesh to reach the Session.
    ASSERT_EQ (connection.view (), std::optional<int>{instance});

    const auto session_node = nodes.session_node ();
    ASSERT_TRUE (session_node);
    const auto session_route = [weak = std::weak_ptr (session_node)] () -> std::string {
        const auto node = weak.lock ();
        const auto binding = node ? node->sessions ().current_binding (actor_id) : std::nullopt;
        return binding ? binding->actor.node_id : std::string ();
    };
    ASSERT_TRUE (
      host_lifecycle::wait_until ([&] { return session_route () == second_rid; }, wait_budget));
    auto route_at_completion = std::make_shared<std::string> ();
    evidence.join_completion_view = [session_route, route_at_completion] {
        *route_at_completion = session_route ();
        return fw::task_t<void> (fw::result_t<void>::success ());
    };
    evidence.completion_push = completion_view;
    const auto before_join = connection.received_views ();
    ASSERT_TRUE (move_to (nodes.actor_services->get_required<fw::actor_client_t> (), evidence,
                          local_spot, ++joins));
    {
        std::lock_guard lock (evidence.mutex);
        ASSERT_TRUE (
          std::holds_alternative<fw::actor_join_accepted_t> (evidence.completions.back ()));
        ASSERT_EQ (evidence.completion_owners.back (), first_rid);
        // Command 44 follows the completion callback, so this push precedes the route update.
        EXPECT_EQ (*route_at_completion, second_rid);
        ASSERT_TRUE (evidence.completion_push_result);
        const auto &pushed = *evidence.completion_push_result;
        EXPECT_TRUE (pushed) << (pushed.error () ? pushed.error ()->what () : "no error");
    }
    EXPECT_EQ (connection.wait_view (before_join), std::optional<int>{completion_view});

    ASSERT_TRUE (
      host_lifecycle::wait_until ([&] { return session_route () == first_rid; }, wait_budget));
    auto &gateway = nodes.session_services->get_required<fw::detail::actor_gateway_runtime_t> ();
    diag_gateway ("before push", gateway);
    const auto before_push = connection.received_views ();
    ASSERT_TRUE (nodes.session_services->get_required<fw::actor_client_t> ()
                   .send (fw::actor_id_t (actor_id), view_request_t{})
                   .async ()
                   .result ());
    EXPECT_EQ (connection.wait_view (before_push), std::optional<int>{instance + 1});
    diag_gateway ("after push", gateway);
    EXPECT_EQ (connection.probe (7), std::optional<int>{7});
    diag_gateway ("after probe", gateway);
    diag_print ();
}

TEST (BoundSessionPush, RelocatedActorReachesSessionOnTargetNode)
{
    relocated_actor_reaches_session_on_target_node (false);
}
TEST (BoundSessionPush, ReturningActorReachesSessionOnTargetNode)
{
    relocated_actor_reaches_session_on_target_node (true);
}

// Session–Actor binding §5 item 4, §12: the Session closes during the Join and its writer is gone when
// the target publishes the sealed route, so that route names this node itself. The push ends
// Unavailable with one drop record, and the next connection receives the Actor's pushes.
void session_closed_during_join (bool restore_dispatcher)
{
    struct drops_t
    {
        std::mutex mutex;
        std::vector<fw::message_flow_event_t> events;
    };
    auto drops = std::make_shared<drops_t> ();
    session_target_pair_t nodes;
    const auto restore = nodes.evidence->actor_restore =
      std::make_shared<actor_relocation_gate_t> ();
    nodes.observer = [drops] (const fw::message_flow_event_t &event) {
        if (event.outcome != fw::message_flow_outcome_t::dropped || event.actor_id != actor_id
            || event.surface != fw::dispatch_error_surface_t::stream_session)
            return;
        std::lock_guard lock (drops->mutex);
        drops->events.push_back (event);
    };
    ASSERT_NO_FATAL_FAILURE (nodes.start (false));
    auto &evidence = *nodes.evidence;
    std::optional<view_client_t> connection (std::in_place, nodes.endpoint);
    ASSERT_TRUE (connection->connect ());
    ASSERT_EQ (connection->view (), std::optional<int>{1});

    const auto session_node = nodes.session_node ();
    ASSERT_TRUE (session_node);
    auto &gateway = nodes.session_services->get_required<fw::detail::actor_gateway_runtime_t> ();
    struct projection_t
    {
        bool writer = false;
        bool self_route = false;
    };
    const auto projection = [weak = gateway.weak_state ()] {
        projection_t result;
        if (const auto state = weak.lock ())
            state->sync ([&] {
                const auto found = state->actors_by_id.find (actor_id);
                if (found == state->actors_by_id.end ())
                    return;
                result.writer = found->second.bound_session_stream_sink;
                result.self_route = found->second.bound_session_route
                                    && found->second.bound_session_route->node_rid
                                         == zlink::routing_id_t::from (first_rid);
            });
        return result;
    };
    auto at_completion = std::make_shared<projection_t> ();
    evidence.join_completion_view = [projection, at_completion] {
        *at_completion = projection ();
        return fw::task_t<void> (fw::result_t<void>::success ());
    };
    evidence.completion_push = 100;
    scope_exit_t release_restore (
      [&] { restore->release.complete (fw::result_t<void>::success ()); });
    ASSERT_TRUE (nodes.actor_services->get_required<fw::actor_client_t> ()
                   .send (fw::actor_id_t (actor_id), move_t{local_spot})
                   .async ()
                   .result ());
    const auto restoring = restore->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (restoring && *restoring);
    ASSERT_TRUE (session_node->sessions ().remote_route_sealed (actor_id));
    // §7 continues the cleanup when the disconnect notification fails. The failure releases the
    // writer while the Actor is still being restored.
    const auto product_dispatcher = [&] {
        const auto state = gateway.weak_state ().lock ();
        return state->sync ([&] { return state->disconnect_dispatcher; });
    }();
    gateway.on_disconnect (
      [] (const fw::actor_ref_t &, const std::optional<fw::runtime::stateful::stream_binding_t> &) {
          return fw::task_t<void> (fw::result_t<void>::failure (
            fw::framework_error_kind_t::unavailable, "disconnect notification failed"));
      });
    connection.reset ();
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] {
          return !session_node->sessions ().current_binding (actor_id) && !projection ().writer;
      },
      wait_budget));
    release_restore.run ();
    {
        std::unique_lock lock (evidence.mutex);
        ASSERT_TRUE (evidence.changed.wait_for (lock, wait_budget,
                                                [&] { return !evidence.completions.empty (); }));
        ASSERT_TRUE (
          std::holds_alternative<fw::actor_join_accepted_t> (evidence.completions.front ()));
        ASSERT_EQ (evidence.completion_owners.front (), first_rid);
        EXPECT_FALSE (at_completion->writer);
        EXPECT_TRUE (at_completion->self_route);
        ASSERT_TRUE (evidence.completion_push_result);
        const auto &pushed = *evidence.completion_push_result;
        ASSERT_FALSE (pushed);
        EXPECT_EQ (pushed.error_kind (), fw::framework_error_kind_t::unavailable)
          << pushed.error ()->what ();
    }
    EXPECT_TRUE (host_lifecycle::wait_until (
      [&] {
          std::lock_guard lock (drops->mutex);
          return !drops->events.empty ();
      },
      wait_budget));
    if (restore_dispatcher)
        gateway.on_disconnect (product_dispatcher);
    diag_gateway ("before next", gateway);
    view_client_t next (nodes.endpoint);
    ASSERT_TRUE (next.connect ());
    EXPECT_EQ (next.view (), std::optional<int>{2});
    diag_gateway ("after next", gateway);
    EXPECT_EQ (next.view (), std::optional<int>{2});
    EXPECT_EQ (next.probe (7), std::optional<int>{7});
    diag_gateway ("after next probe", gateway);
    diag_print ();
    std::lock_guard lock (drops->mutex);
    EXPECT_EQ (drops->events.size (), 1u);
    for (const auto &event : drops->events)
        EXPECT_EQ (event.reason, fw::message_flow_reason_t::target_closed)
          << event.detail_stage.value_or ("") << " " << event.detail_result.value_or ("");
}
TEST (BoundSessionPush, SessionClosedDuringJoinToItsNodeEndsPushUnavailable)
{
    session_closed_during_join (false);
}
TEST (BoundSessionPush, NextConnectionAfterRelocation)
{
    session_target_pair_t nodes;
    ASSERT_NO_FATAL_FAILURE (nodes.start (false));
    auto &gateway = nodes.session_services->get_required<fw::detail::actor_gateway_runtime_t> ();
    const auto session_node = nodes.session_node ();
    std::optional<view_client_t> connection (std::in_place, nodes.endpoint);
    ASSERT_TRUE (connection->connect ());
    ASSERT_EQ (connection->view (), std::optional<int>{1});
    ASSERT_TRUE (move_to (nodes.actor_services->get_required<fw::actor_client_t> (),
                          *nodes.evidence, local_spot, 1));
    EXPECT_EQ (connection->view (), std::optional<int>{2});
    diag_gateway ("moved", gateway);
    connection.reset ();
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] { return !session_node->sessions ().current_binding (actor_id); }, wait_budget));
    diag_gateway ("closed", gateway);
    view_client_t next (nodes.endpoint);
    ASSERT_TRUE (next.connect ());
    EXPECT_EQ (next.view (), std::optional<int>{2});
    diag_gateway ("after next", gateway);
    EXPECT_EQ (next.probe (7), std::optional<int>{7});
    diag_print ();
}
TEST (BoundSessionPush, SessionClosedDuringJoinRestoredDispatcher)
{
    session_closed_during_join (true);
}
} // namespace zlink::framework::test::actor_maintenance_join
