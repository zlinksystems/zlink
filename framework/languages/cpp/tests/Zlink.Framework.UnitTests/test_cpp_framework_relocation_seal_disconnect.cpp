/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/public_host_runtime_test_access.hpp"
#include "../support/relocation_seal_execution_fixture.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/session_disconnect_probe_spot.hpp"
#include "../support/stateful_ingress_fixture.hpp"
#include "../support/stateful_object_sync.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include <gtest/gtest.h>
#include <atomic>
#include <future>

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::detail;
namespace host = runtime::host;
namespace mesh = runtime::mesh;
namespace wire = runtime::protocol;
namespace stateful = runtime::stateful;
using error_t = stateful::stateful_error_t;
using access_t = host::public_host_runtime_test_access_t;

struct DisconnectIngress : ::testing::Test
{
    struct empty_store_t : runtime::in_memory_location_repository_t
    {
        std::atomic_int reads{0};
        task_t<location_page_t<mesh_node_descriptor_t>>
        list_mesh_nodes_core (std::string, location_page_request_t = {}) override
        {
            ++reads;
            co_return location_page_t<mesh_node_descriptor_t>{};
        }
    } store;
    runtime::live_location_reader_t reader{store};
    const stateful::object_ref_t actor{stateful::object_kind_t::actor, "one",   1, 1,
                                       "relocation-seal-test",         "source"};
    const wire::request_source_fence_t source{"actor-owner", 3,
                                              zlink::routing_id_t::from ("source").to_bytes (), 1};
    const wire::session_disconnected_identity_t binding{
      zlink::routing_id_t::from ("session-owner").to_bytes (), 2, 7};
    std::shared_ptr<host::public_host_runtime_t> host = make_host ("source");
    stateful::raw_stateful_dispatch_t &dispatch = access_t::stateful_dispatch (*host);
    wire::actor_message_header_t route{.operation = {1, 2},
                                       .correlation = 17,
                                       .target = {actor.key, 1, source.node_routing_id, 1, 1, 3}};

    std::shared_ptr<host::public_host_runtime_t> make_host (std::string node)
    {
        auto result = std::make_shared<host::public_host_runtime_t> (
          host::host_options_t{mesh::raw_mesh_node_options_t{
            .descriptor = framework_relocation_seal_fixture::test_descriptor (node),
            .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
        result->configure_stateful_dispatch (
          [] {
              return std::make_shared<const location_owner_token_t> (
                location_owner_token_t{"actor-owner", 3});
          },
          &reader);
        return result;
    }

    void SetUp () override
    {
        auto created =
          zlink::framework::test::begin_reserved_object (host->objects (), actor, "player", {});
        ASSERT_EQ (created.error, error_t::none);
        ASSERT_EQ (host->objects ().commit_create (created.attempt), error_t::none);
    }

    void TearDown () override { host->close (); }

    mesh::service_mailbox_record_t notification (
      const wire::session_disconnected_identity_t &identity,
      const char *packet = wire::session_disconnected_packet_name,
      runtime::messaging::message_kind_t kind = runtime::messaging::message_kind_t::request,
      bool extra_part = false)
    {
        runtime::messaging::envelope_header_t header;
        header.kind = kind;
        header.message_name = packet;
        header.content_type = "application/octet-stream";
        auto parts = encode_actor_packet (header, zlink::message_t::from (
                                                    wire::encode_session_disconnected (identity)))
                       .take_items ();
        if (extra_part)
            parts.push_back (zlink::message_t::from ("extra"));
        return mesh::service_mailbox_record_t::from_parts (
          mesh::service_mailbox_t::application_owner (host::owner_kind_t::actor, actor.key),
          mesh::service_mailbox_domain_t::application,
          zlink::framework::test::stateful_route_frames (
            route, wire::application_payload_t::from_parts (std::move (parts))),
          binding.session_owner_node_rid, route.correlation, binding.session_owner_node_generation);
    }

    error_t ingest (mesh::service_mailbox_record_t original)
    {
        auto slot = zlink::framework::test::publish_stateful_claim (host->transport (), actor,
                                                                    std::move (original));
        return dispatch
          .ingest_claimed (
            actor, slot,
            zlink::framework::test::retained_ingress_snapshot (host->objects (), actor))
          .result ()
          .value ();
    }

    void deliver (host::public_host_runtime_t &owner,
                  const stateful::object_ref_t &object,
                  bool matches = true)
    {
        auto node = zlink::framework::test::runtime_failure_fixture<spot_node_builder_state_t> (
          object.node_id);
        node->worker_executor = std::make_shared<runtime::offload_executor_t> (1, "disconnect");
        auto spot = std::make_shared<spot_context_state_t> ();
        spot->node = node;
        spot->node_rid = node_rid_t::from_string (object.node_id);
        spot->spot_id = spot_id_t ("room");
        spot->spot_name = "room";
        spot->serial_executor = node->worker_executor;
        node->spot_contexts_by_id.emplace (spot->spot_id, spot_context_access_t::create (spot));
        auto callbacks = std::make_shared<std::atomic_int> (0);
        zlink::framework::test::register_session_disconnect_probe (
          spot, [callbacks] (void *, void *) -> task_t<void> {
              ++*callbacks;
              co_return;
          });
        const auto ref =
          actor_ref_access_t::make (spot->node_rid, "player", object.key, 1, spot->mesh_name);
        node->lane
          .run ([&] {
              node->actor_factories["player"].actor_type = std::type_index (typeid (int));
              node->actor_factories["player"].configure_instance = [] (void *, const actor_ref_t &,
                                                                       void *) {};
              node->set_actor_instance ("player:one", ref, std::make_shared<int> (7));
              node->actor_types_by_id.emplace (object.key, "player");
              node->actor_spot_ids.emplace ("player:one", spot->spot_id);
              node->actor_generations.emplace ("player:one", 1);
          })
          .get ();
        service_collection_t services;
        services.add_singleton<actor_gateway_runtime_t> ();
        auto provider = services.build_provider ();
        auto &gateway = provider.get_required<actor_gateway_runtime_t> ();
        (void) gateway.actor_context (ref);
        ASSERT_TRUE (gateway.record_bound_session_route (
          ref, zlink::routing_id_t::from (binding.session_owner_node_rid), {},
          zlink::routing_id_t::from ("session"), 2, 1, 1, 7));
        spot_node_runtime_t spots (node);
        serializer_registry_t serializers;
        auto terminal = std::make_shared<std::promise<void>> ();
        auto successes = std::make_shared<std::atomic_int> (0);
        bool deferred = false;
        ASSERT_TRUE (access_t::dispatch_owner (
                       owner, object,
                       [&] (const auto &ready, auto &record, auto parts, auto) {
                           auto header = runtime::decode_mesh_record_header (record, parts, false);
                           ASSERT_TRUE (header);
                           record.reply_token.local_reply =
                             [successes, reply = std::move (record.reply_token.local_reply)] (
                               const auto &parts) {
                                 const auto result =
                                   decode_actor_reply (runtime::messaging::message_parts_t (parts));
                                 if (result && result.value () && result.value ()->is_empty ())
                                     ++*successes;
                                 else
                                     ADD_FAILURE ()
                                       << (result.error () ? result.error ()->what ()
                                                           : "unexpected disconnect reply");
                                 return reply (parts);
                             };
                           ASSERT_TRUE (spots.dispatch_mesh_record (
                             ready, record, parts, header.value (), provider, serializers,
                             [terminal] { terminal->set_value (); }, &deferred));
                       })
                       .result ()
                       .value ());
        ASSERT_TRUE (deferred);
        ASSERT_EQ (terminal->get_future ().wait_for (std::chrono::seconds (5)),
                   std::future_status::ready);
        node->worker_executor->drain ();
        EXPECT_EQ (successes->load (), 1);
        EXPECT_EQ (callbacks->load (), matches ? 1 : 0);
        EXPECT_EQ (gateway.bound_session_route_async (ref).result ().value ().has_value (),
                   !matches);
        spots.release_native_handles ();
    }
};

TEST_F (DisconnectIngress, actor_turn_validates_notification_identity)
{
    for (const auto &identity :
         {wire::session_disconnected_identity_t{{9}, 2, 7},
          wire::session_disconnected_identity_t{binding.session_owner_node_rid, 3, 7},
          wire::session_disconnected_identity_t{binding.session_owner_node_rid, 2, 8}}) {
        ASSERT_EQ (ingest (notification (identity)), error_t::none);
        deliver (*host, actor, false);
        ++route.operation.low;
    }
    ASSERT_EQ (ingest (notification (binding)), error_t::none);
    deliver (*host, actor);
    EXPECT_EQ (store.reads.load (), 0);
}

TEST_F (DisconnectIngress, followed_notification_uses_the_session_identity_in_the_body)
{
    route.message_follow_hop_count = 1;
    auto forwarded = notification (binding);
    forwarded.source_routing_id = zlink::routing_id_t::from ("forwarder").to_bytes ();
    forwarded.source_node_generation = 19;
    ASSERT_EQ (ingest (std::move (forwarded)), error_t::none);
    deliver (*host, actor);
    EXPECT_EQ (store.reads.load (), 0);
}

TEST_F (DisconnectIngress, only_disconnect_requests_use_binding_admission)
{
    constexpr auto packet = wire::session_disconnected_packet_name;
    EXPECT_EQ (ingest (notification (binding, "ordinary")), error_t::unavailable);
    EXPECT_GT (store.reads.load (), 0);
    EXPECT_EQ (ingest (notification (binding, packet, runtime::messaging::message_kind_t::command)),
               error_t::unavailable);
    EXPECT_EQ (
      ingest (notification (binding, packet, runtime::messaging::message_kind_t::request, true)),
      error_t::unavailable);
    route.source_actor = std::pair{"other", 1};
    EXPECT_EQ (ingest (notification (binding)), error_t::unavailable);
    route.source_actor.reset ();
    route.bound_session_source = wire::actor_message_header_t::bound_session_source_t{{42}, 7, 1};
    EXPECT_EQ (ingest (notification (binding)), error_t::unavailable);
    route.bound_session_source.reset ();
    ++route.target.owner_lease_generation;
    EXPECT_EQ (ingest (notification (binding)), error_t::conflict);
    EXPECT_FALSE (dispatch.try_claim (actor).second);
}

TEST_F (DisconnectIngress, capture_preserves_disconnect_for_the_temporary_target_queue)
{
    ASSERT_TRUE (host->transport ().mailbox ().try_enqueue (notification (binding)));
    const auto sealed = host->objects ().try_seal_relocation_aggregate ({actor}).result ().value ();
    ASSERT_EQ (sealed.error, error_t::none);
    const auto &captured = sealed.seal.participants.at (0).pending_application;
    ASSERT_EQ (captured.size (), 1u);
    auto turn = captured.front ();
    ASSERT_TRUE (turn.frozen_record);
    EXPECT_EQ (store.reads.load (), 0);
    EXPECT_EQ (wire::saved_request_source (turn.frozen_record->record), source);
    EXPECT_EQ (wire::saved_reply_route_id (turn.frozen_record->record), 17u);
    auto target = actor;
    target.node_id = "target";
    ++target.authority_owner_generation;
    auto destination = make_host (target.node_id);
    auto &objects = destination->objects ();
    objects.configure_relocation_state (
      [] (const auto &, const auto &, std::stop_token) -> task_t<stateful::frozen_object_state_t> {
          co_return stateful::frozen_object_state_t{};
      },
      [] (const auto &, const auto &, std::stop_token) -> task_t<bool> { co_return true; });
    const stateful::relocation_restore_identity_t restore{"disconnect", 1};
    ASSERT_EQ (objects.restore_relocation ({actor, "player"}, target, restore).result ().value (),
               error_t::none);
    auto &replay = access_t::stateful_dispatch (*destination);
    auto replies = std::make_shared<std::atomic_int> (0);
    ASSERT_EQ (replay
                 .stage_relocated (
                   target, std::move (turn),
                   [replies] (const auto &reply) {
                       if (reply)
                           ++*replies;
                       return true;
                   },
                   &restore)
                 .result ()
                 .value (),
               error_t::none);
    EXPECT_FALSE (replay.try_claim (target).second);
    ASSERT_EQ (objects.commit_relocation_restore (target, restore), error_t::none);
    deliver (*destination, target);
    EXPECT_EQ (replies->load (), 1);
    destination->close ();
    dispatch.release_relocated_payloads (actor, captured);
}

TEST_F (DisconnectIngress, retained_source_checks_fence_before_following_disconnect)
{
    auto &objects = host->objects ();
    const auto sealed = objects.try_seal_relocation_aggregate ({actor}).result ().value ();
    ASSERT_EQ (sealed.error, error_t::none);
    std::optional<stateful::turn_record_t> forwarded;
    ASSERT_EQ (
      objects
        .begin_relocation_boundary (
          sealed.seal.token, [&] (const auto &, const auto &turn) { forwarded = turn; }, source)
        .first,
      error_t::none);
    ASSERT_TRUE (zlink::framework::test::retained_ingress_snapshot (objects, actor));
    ++route.target.owner_lease_generation;
    EXPECT_EQ (ingest (notification (binding)), error_t::conflict);
    EXPECT_FALSE (forwarded);
    --route.target.owner_lease_generation;
    ASSERT_EQ (ingest (notification (binding)), error_t::none);
    ASSERT_TRUE (forwarded);
    ASSERT_TRUE (forwarded->application_record);
    EXPECT_EQ (forwarded->application_record->source, source);
}
} // namespace
