/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/actor_maintenance_join_settlement_access.hpp"
#include "../support/actor_maintenance_join_stream_fixture.hpp"
#include "../support/telemetry_observation.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <chrono>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

namespace zlink::framework::test::actor_maintenance_join::session_seal_timeout
{
namespace
{
namespace protocol = fw::runtime::protocol;
using terminal_t = fw::runtime::foundation::operation_terminal_t;
using seal_result_t = fw::runtime::host::session_relocation_seal_result_t;

constexpr auto wait_limit = 10s;
// Longer than the CTest limit on both ends, so a heartbeat cannot close a connection here.
constexpr auto heartbeat_limit = 120s;
constexpr int recorded_value = 41;
// Each push names itself.
constexpr int push_while_closed = 71;
constexpr int push_after_rebind = 72;
constexpr int last_push = 73;

std::shared_ptr<fw::runtime::host::public_host_runtime_t> native_node (host_t &host)
{
    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ()).front ();
    return fw::detail::spot_node_runtime_t (registration->spot_state).native_node ();
}
} // namespace

// ST-E1C, the Session side of the variant whose route update is withheld. No relocation runs: the
// Actor owner sends the seal of one, so it stands for both the source and the target. The variant
// that delivers the update in time and the result of the relocation itself are not covered here.
TEST (SessionSealTimeout, st_e1c_reconnect_rebinds_the_same_actor)
{
    auto evidence = std::make_shared<observations_t> ();
    auto late_updates =
      std::make_shared<fw::test::telemetry_observations_t<fw::message_dispatch_error_event_t>> ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t owner, session;
    configure (owner, evidence, first_rid, store, relocations);
    owner.start ();
    ASSERT_TRUE (ready (owner));
    configure_session (session, evidence, store, relocations, heartbeat_limit);
    auto &session_options = session.app.add_zlink_framework ();
    // The time runs from the installation of the seal, so it leaves room for a slow seal reply.
    session_options.configure_locations ().session_relocation_seal_timeout = 1s;
    fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      session_options.configure_dispatch (), [late_updates] (const auto &event) {
          if (event.error_message == "late_session_route_update")
              late_updates->record (event);
      });
    session.start ();
    ASSERT_TRUE (ready (session));
    auto services = owner.app.advanced ().services ().build_provider ();
    auto session_services = session.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> (), session_rid));
    ASSERT_TRUE (
      peer_ready (session_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
    const auto endpoint = session_services.get_required<fw::framework_runtime_t> ()
                            .listener_status (fw::listener_kind_t::stream, stream_name)
                            .endpoint;
    const auto owner_node = native_node (owner);
    const auto session_node = native_node (session);
    ASSERT_TRUE (owner_node && session_node);
    auto &sessions = session_node->sessions ();

    auto &actors = services.get_required<fw::actor_client_t> ();
    const auto push = [&] (int value) {
        return static_cast<bool> (
          actors.send (fw::actor_id_t (actor_id), view_request_t{value}).async ().result ());
    };

    // 1. The first packet creates the Actor and binds it.
    view_client_t first (endpoint, heartbeat_limit);
    ASSERT_TRUE (first.connect ());
    first.record (recorded_value);
    ASSERT_EQ (first.probe (recorded_probe, wait_limit), std::optional<int>{recorded_value});
    const auto bound = sessions.current_binding (actor_id);
    ASSERT_TRUE (bound);
    const auto actor =
      fw::detail::actor_ref_access_t::make (fw::node_rid_t::from_string (first_rid), actor_type,
                                            actor_id, bound->actor.object_generation, {});
    const auto route = services.get_required<fw::detail::actor_gateway_runtime_t> ()
                         .bound_session_route_async (actor)
                         .result ()
                         .value ();
    ASSERT_TRUE (route && route->session_rid);
    ASSERT_EQ (route->binding_generation, bound->binding_generation);

    // 2. The seal is accepted and no route update follows it.
    const auto owner_status = owner_node->status ();
    const auto owner_rid = owner_status.routing_id ().to_bytes ();
    const auto owner_generation = owner_status.lifecycle_generation ();
    const protocol::session_relocation_seal_t seal{
      {91, 92},
      {"st-e1c-coordinator", 7, owner_rid, owner_generation, "store-v1"},
      protocol::pb::RELOCATION_ROLE_SOURCE,
      {actor_id, route->object_generation, owner_rid, owner_generation,
       route->authority_owner_generation, route->owner_lease_generation},
      route->node_rid.to_bytes (),
      route->node_generation,
      route->session_owner_id,
      route->session_owner_lease_generation,
      route->session_rid->to_bytes (),
      route->binding_generation,
      owner_rid,
      owner_generation};
    auto seal_reply = std::make_shared<std::promise<std::optional<seal_result_t>>> ();
    auto seal_replied = seal_reply->get_future ();
    ASSERT_TRUE (owner_node
                   ->seal_session_remote (
                     route->node_rid, seal, wait_limit,
                     std::chrono::steady_clock::now () + wait_limit,
                     [seal_reply] (terminal_t terminal, std::optional<seal_result_t> result) {
                         if (terminal != terminal_t::completed)
                             result.reset ();
                         seal_reply->set_value (std::move (result));
                     })
                   .result ()
                   .value ());
    ASSERT_EQ (seal_replied.wait_for (wait_limit), std::future_status::ready);
    const auto sealed = seal_replied.get ();
    ASSERT_TRUE (sealed);
    ASSERT_EQ (sealed->sealed.seal_result, protocol::pb::SESSION_SEAL_RESULT_SEALED);
    ASSERT_TRUE (first.wait_closed (wait_limit));
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (evidence->changed.wait_for (
          lock, wait_limit, [&] { return evidence->disconnect_callbacks != 0; }));
    }
    auto &gateway = services.get_required<fw::detail::actor_gateway_runtime_t> ();
    ASSERT_TRUE (contract_wait_until (
      [&] { return !gateway.bound_session_route_async (actor).result ().value (); }, wait_limit));
    EXPECT_FALSE (sessions.current_binding (actor_id));
    // The Actor handles the push before the request, so its push has met the closed binding.
    ASSERT_TRUE (push (push_while_closed));
    const auto handled = actors.request (fw::actor_id_t (actor_id), probe_t{recorded_probe})
                           .async<probe_t> ()
                           .result_for (wait_limit);
    ASSERT_TRUE (handled && *handled);

    // 3. A new connection binds the Actor that outlived the closed one.
    view_client_t second (endpoint, heartbeat_limit);
    ASSERT_TRUE (second.connect ());
    EXPECT_EQ (second.probe (recorded_probe, wait_limit), std::optional<int>{recorded_value});
    const auto rebound = sessions.current_binding (actor_id);
    ASSERT_TRUE (rebound);
    EXPECT_EQ (rebound->actor.key, bound->actor.key);
    EXPECT_EQ (rebound->actor.object_generation, bound->actor.object_generation);
    EXPECT_GT (rebound->binding_generation, bound->binding_generation);
    {
        std::lock_guard lock (evidence->mutex);
        EXPECT_EQ (evidence->instances, 1);
        EXPECT_EQ (evidence->creation_callbacks, 1);
        EXPECT_EQ (evidence->disconnect_callbacks, 1);
    }

    // 4. The withheld route update arrives for the binding of step 1.
    const protocol::session_relocation_route_t late_route{
      seal.relocation,
      seal.coordinator,
      protocol::pb::RELOCATION_ROLE_TARGET,
      {actor_id, route->object_generation},
      seal.session_owner_node_routing_id,
      seal.session_owner_node_generation,
      seal.session_owner_id,
      seal.session_owner_lease_generation,
      seal.session_routing_id,
      seal.binding_generation,
      {protocol::session_relocation_route_action_t::commit, route->authority_owner_generation,
       route->authority_owner_generation + 1, owner_rid, owner_generation, 0,
       route->owner_lease_generation}};
    ASSERT_TRUE (owner_node->route_session_remote (route->node_rid, late_route).result ().value ());
    {
        // The Session owner logs this Warning after it has decided to ignore the update.
        std::unique_lock lock (late_updates->mutex);
        ASSERT_TRUE (late_updates->changed.wait_for (
          lock, wait_limit, [&] { return !late_updates->events.empty (); }));
    }
    EXPECT_TRUE (sessions.current_binding (actor_id) == rebound);
    EXPECT_TRUE (sessions.bindings (bound->connection).empty ());
    EXPECT_FALSE (second.closed ());

    // 5. The new connection carries a request and an Actor push.
    EXPECT_EQ (second.probe (recorded_probe, wait_limit), std::optional<int>{recorded_value});
    ASSERT_TRUE (push (push_after_rebind));
    ASSERT_TRUE (push (last_push));
    // Pushes arrive in order, so a repeated or a late one would take a place before the last.
    EXPECT_EQ (second.wait_view (0, wait_limit), std::optional<int>{push_after_rebind});
    EXPECT_EQ (second.wait_view (1, wait_limit), std::optional<int>{last_push});
    EXPECT_EQ (second.received_views (), 2u);
    EXPECT_EQ (first.received_views (), 0u);
    EXPECT_FALSE (second.closed ());
}
} // namespace zlink::framework::test::actor_maintenance_join::session_seal_timeout
