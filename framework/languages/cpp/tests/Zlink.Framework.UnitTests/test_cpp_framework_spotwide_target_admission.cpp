/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/stateful_ingress_fixture.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/relocation_seal_execution_fixture.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "../support/raw_stateful_dispatch_test_access.hpp"

#include "../support/runtime_failure_fixture.hpp"
#include "../support/session_disconnect_probe_spot.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include <future>
#include <gtest/gtest.h>
#include <ostream>

namespace
{
namespace fw = zlink::framework;
namespace rt = fw::runtime;
namespace host = rt::host;
namespace sf = rt::stateful;
namespace mesh = rt::mesh;
namespace wire = rt::protocol;

class committed_repository_t final : public rt::in_memory_location_repository_t
{
  public:
    fw::task_t<fw::authority_read_result_t>
    read_authority_core (fw::authority_key_t key,
                         zlink::framework::location_store_cancellation_t stop) override
    {
        if (snapshot && key.value == rt::actor_authority_key ("member").value)
            return fw::task_t<fw::authority_read_result_t> (
              fw::result_t<fw::authority_read_result_t>::success (*snapshot));
        return in_memory_location_repository_t::read_authority_core (std::move (key), stop);
    }
    std::optional<fw::authority_snapshot_t> snapshot;
};

class SpotWideTargetAdmission : public testing::TestWithParam<bool>
{
};

TEST_P (SpotWideTargetAdmission, QueuesCommittedMemberRequestsBeforeDispatchOpens)
{
    const auto local = GetParam ();
    auto descriptor = framework_relocation_seal_fixture::test_descriptor ("target");
    committed_repository_t repository;
    rt::live_location_reader_t reader (repository);
    auto lease = std::make_shared<const fw::location_owner_token_t> (
      fw::location_owner_token_t{"target-owner", 5});
    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor,
        .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
    target->configure_stateful_dispatch ([lease] { return lease; }, &reader);

    const sf::object_ref_t source{sf::object_kind_t::actor, "member", 3, 4,
                                  descriptor.mesh_name,     "source"};
    auto staged = source;
    staged.node_id = "target";
    auto committed = staged;
    committed.authority_owner_generation = 19;
    const sf::relocation_restore_identity_t identity{"relocation/member", 704};
    auto &objects = target->objects ();
    auto &dispatch = host::public_host_runtime_test_access_t::stateful_dispatch (*target);
    ASSERT_EQ (
      objects.restore_relocation ({.owner = source, .stable_type = "member"}, staged, identity)
        .result ()
        .value (),
      sf::stateful_error_t::none);

    wire::relocation_prepare_t prepare;
    prepare.target = {descriptor.node_routing_id, descriptor.lifecycle_generation, lease->owner_id,
                      static_cast<std::uint64_t> (lease->lease_generation)};
    host::public_host_runtime_test_access_t::stage_relay (*target, prepare, source, staged,
                                                          identity);
    const rt::actor_authority_payload_t row{.stable_type = "member",
                                            .actor_id = committed.key,
                                            .current_spot_id = "room",
                                            .current_spot_generation = 1,
                                            .owner_id = lease->owner_id,
                                            .owner_lease_generation =
                                              static_cast<std::uint64_t> (lease->lease_generation),
                                            .mesh_name = descriptor.mesh_name,
                                            .node_rid = fw::node_rid_t::from_string ("target"),
                                            .node_generation = descriptor.lifecycle_generation};
    repository.snapshot = fw::authority_snapshot_t{
      .payload = rt::encode_actor_authority_payload (row),
      .object_generation = committed.object_generation,
      .authority_owner_generation = committed.authority_owner_generation,
      .owner = *lease,
      .allocation = {.state = fw::placement_allocation_state_t::active,
                     .target = {descriptor.mesh_name, fw::node_rid_t::from_string ("target"),
                                descriptor.lifecycle_generation, *lease}}};

    const auto payload = [] (rt::messaging::message_kind_t kind) {
        rt::messaging::envelope_header_t header;
        header.kind = kind;
        header.channel_name = "relocation";
        header.message_name = "Probe";
        std::vector<zlink::message_t> parts;
        parts.push_back (rt::messaging::envelope_codec_t{}.encode_header (header));
        parts.push_back (zlink::message_t::from ("{}"));
        return wire::application_payload_t::from_parts (parts);
    };
    const auto body = payload (rt::messaging::message_kind_t::request);
    const auto reply = payload (rt::messaging::message_kind_t::response);
    std::vector<std::uint64_t> replies;
    const auto ingest = [&] (std::uint64_t operation, std::uint64_t generation) {
        const wire::actor_route_fence_t route{staged.key,
                                              staged.object_generation,
                                              descriptor.node_routing_id,
                                              descriptor.lifecycle_generation,
                                              generation,
                                              static_cast<std::uint64_t> (lease->lease_generation)};
        if (!local) {
            auto parts = zlink::framework::test::stateful_route_frames (
              wire::actor_message_header_t{{1, operation}, 0, operation, {}, route}, body);
            auto original = mesh::service_mailbox_record_t::from_parts (
              mesh::service_mailbox_t::application_owner (host::owner_kind_t::actor, staged.key),
              mesh::service_mailbox_domain_t::application, std::move (parts),
              zlink::routing_id_t::from ("requester").to_bytes (), operation, 1);
            auto requester = std::make_shared<fw::mesh_node_descriptor_t> ();
            requester->owner_id = "requester-owner";
            requester->lease_generation = 8;
            original.source_original =
              std::shared_ptr<const fw::mesh_node_descriptor_t> (requester);
            const auto slot =
              fw::test::publish_stateful_claim (target->transport (), staged, std::move (original));
            const auto result =
              dispatch.ingest_claimed (staged, slot, std::nullopt).result ().value ();
            EXPECT_TRUE (result == sf::stateful_error_t::none
                         || result == sf::stateful_error_t::conflict);
            return result == sf::stateful_error_t::none;
        }
        mesh::service_mailbox_record_t original;
        original.source_original = mesh::local_request_source_t{lease, {}};
        original.application.emplace ();
        auto &application = *original.application;
        const auto rid = zlink::routing_id_t::from (descriptor.node_routing_id);
        application.owner.owner_kind = host::owner_kind_t::actor;
        application.owner.actor =
          host::public_host_runtime_t::remote_actor_ref (rid, staged.key, staged.object_generation);
        application.record.kind = host::record_kind_t::actor_request;
        application.record.source_node_rid = rid;
        application.record.actor_route = route;
        application.record.operation_id = {1, operation};
        application.record.reply_route_id = operation;
        application.record.reply_token.local_reply = [&replies, operation] (const auto &) {
            replies.push_back (operation);
            return true;
        };
        application.parts = wire::decode_application_parts (body);
        const auto slot =
          fw::test::publish_stateful_claim (target->transport (), staged, std::move (original));
        return host::public_host_runtime_test_access_t::dispatch_claim (
                 *target, slot.claim,
                 [] (const auto &, const auto &, auto, auto) {
                     ADD_FAILURE () << "Application dispatch ran while the target was recovering";
                 })
                 .result ()
                 .value ()
               == 1;
    };

    EXPECT_FALSE (ingest (1, committed.authority_owner_generation + 1));
    EXPECT_EQ (objects.pending (staged, sf::turn_domain_t::application), 0u);
    ASSERT_TRUE (ingest (2, committed.authority_owner_generation));
    ASSERT_TRUE (ingest (3, committed.authority_owner_generation));
    EXPECT_EQ (objects.pending (staged, sf::turn_domain_t::application), 2u);
    EXPECT_FALSE (dispatch.try_claim (staged).second);

    ASSERT_EQ (objects.reconcile_relocation_restore_authority (staged, committed, identity),
               sf::stateful_error_t::none);
    ASSERT_EQ (objects.commit_relocation_restore (committed, identity), sf::stateful_error_t::none);
    for (const auto operation : {2u, 3u}) {
        auto [error, delivery] = dispatch.try_claim (committed);
        ASSERT_EQ (error, sf::stateful_error_t::none);
        ASSERT_TRUE (delivery);
        EXPECT_EQ (delivery->frozen.operation.low, operation);
        EXPECT_TRUE (delivery->request);
        const auto completed = dispatch.complete (*delivery, reply);
        EXPECT_EQ (completed, local ? sf::stateful_error_t::none : sf::stateful_error_t::conflict);
    }
    EXPECT_FALSE (dispatch.try_claim (committed).second);
    if (local)
        EXPECT_EQ (replies, (std::vector<std::uint64_t>{2, 3}));
}

INSTANTIATE_TEST_SUITE_P (LocalAndRemote, SpotWideTargetAdmission, testing::Bool ());

enum class delivery_transition_t
{
    reconciled_before_commit,
    committed_before_authority_check,
    authority_before_commit
};

struct delivery_case_t
{
    sf::object_kind_t kind;
    bool request;
    delivery_transition_t transition;
};

void PrintTo (const delivery_case_t &value, std::ostream *os)
{
    if (!os)
        return;
    const char *kind = "unknown";
    switch (value.kind) {
        case sf::object_kind_t::actor:
            kind = "actor";
            break;
        case sf::object_kind_t::user_spot:
            kind = "user_spot";
            break;
        case sf::object_kind_t::instance_spot:
            kind = "instance_spot";
            break;
    }
    const char *transition = "unknown";
    switch (value.transition) {
        case delivery_transition_t::reconciled_before_commit:
            transition = "reconciled_before_commit";
            break;
        case delivery_transition_t::committed_before_authority_check:
            transition = "committed_before_authority_check";
            break;
        case delivery_transition_t::authority_before_commit:
            transition = "authority_before_commit";
            break;
    }
    *os << "{kind=" << kind << ", request=" << (value.request ? "true" : "false")
        << ", transition=" << transition << '}';
}

class RelocationTargetDelivery : public testing::TestWithParam<delivery_case_t>
{
};

wire::application_payload_t probe_application_payload (rt::messaging::message_kind_t kind)
{
    rt::messaging::envelope_header_t header;
    header.kind = kind;
    header.channel_name = "relocation";
    header.message_name = "Probe";
    std::vector<zlink::message_t> parts;
    parts.push_back (rt::messaging::envelope_codec_t{}.encode_header (header));
    parts.push_back (zlink::message_t::from ("{}"));
    return wire::application_payload_t::from_parts (parts);
}

wire::frozen_application_record_t frozen_probe_record (sf::object_kind_t kind,
                                                       const sf::object_ref_t &target,
                                                       const std::vector<std::uint8_t> &target_rid,
                                                       std::uint64_t target_node_generation,
                                                       const std::vector<std::uint8_t> &source_rid,
                                                       std::uint64_t source_node_generation,
                                                       std::uint64_t lease_generation,
                                                       std::uint64_t operation,
                                                       bool request)
{
    const auto body = probe_application_payload (request ? rt::messaging::message_kind_t::request
                                                         : rt::messaging::message_kind_t::command);
    const wire::request_source_fence_t source_fence{"source-owner", 1, source_rid,
                                                    source_node_generation};
    const auto correlation = request ? std::optional<std::uint64_t>{operation} : std::nullopt;
    if (kind == sf::object_kind_t::actor) {
        return sf::accepted_actor_record (
          wire::actor_message_header_t{{1, operation},
                                       0,
                                       correlation,
                                       {},
                                       {target.key, target.object_generation, target_rid,
                                        target_node_generation, target.authority_owner_generation,
                                        lease_generation}},
          source_fence, body, request);
    }
    return sf::accepted_spot_record (
      wire::spot_message_header_t{{1, operation},
                                  0,
                                  correlation,
                                  "source-spot",
                                  {target.key, target.object_generation, target_rid,
                                   target_node_generation, target.authority_owner_generation,
                                   lease_generation}},
      source_fence, body, request);
}

mesh::service_mailbox_t::claim_handle_t
publish_forwarded_record (host::public_host_runtime_t &target,
                          sf::object_kind_t kind,
                          const sf::object_ref_t &staged,
                          const std::vector<std::uint8_t> &target_rid,
                          std::uint64_t target_node_generation,
                          const std::vector<std::uint8_t> &source_rid,
                          std::uint64_t source_node_generation,
                          std::uint64_t lease_generation,
                          std::uint64_t operation,
                          bool request)
{
    const auto body = probe_application_payload (request ? rt::messaging::message_kind_t::request
                                                         : rt::messaging::message_kind_t::command);
    auto frames = kind == sf::object_kind_t::actor
                    ? fw::test::stateful_route_frames (
                        wire::actor_message_header_t{
                          {1, operation},
                          0,
                          request ? std::optional<std::uint64_t>{operation} : std::nullopt,
                          {},
                          {staged.key, staged.object_generation, target_rid, target_node_generation,
                           staged.authority_owner_generation, lease_generation}},
                        body)
                    : fw::test::stateful_route_frames (
                        wire::spot_message_header_t{
                          {1, operation},
                          0,
                          request ? std::optional<std::uint64_t>{operation} : std::nullopt,
                          "source-spot",
                          {staged.key, staged.object_generation, target_rid, target_node_generation,
                           staged.authority_owner_generation, lease_generation}},
                        body);
    auto original = mesh::service_mailbox_record_t::from_parts (
      mesh::service_mailbox_t::application_owner (
        kind == sf::object_kind_t::actor ? host::owner_kind_t::actor : host::owner_kind_t::spot,
        staged.key),
      mesh::service_mailbox_domain_t::application, std::move (frames), source_rid,
      request ? std::optional<std::uint64_t>{operation} : std::nullopt, source_node_generation);
    return fw::test::publish_stateful_claim (target.transport (), staged, std::move (original));
}

wire::relocation_prepare_t make_prepare (const rt::mesh::service_node_descriptor_t &target_desc,
                                         const fw::location_owner_token_t &target_lease,
                                         const std::vector<std::uint8_t> &source_rid,
                                         std::uint64_t source_node_generation)
{
    wire::relocation_prepare_t prepare;
    prepare.relocation = {1, 2};
    prepare.target_attempt_generation = 1;
    prepare.coordinator = {"source-owner", 1, source_rid, source_node_generation, "v1"};
    prepare.source_node_routing_id = source_rid;
    prepare.source_node_generation = source_node_generation;
    prepare.target = {target_desc.node_routing_id, target_desc.lifecycle_generation,
                      target_lease.owner_id,
                      static_cast<std::uint64_t> (target_lease.lease_generation)};
    return prepare;
}

TEST (RelocationTargetDelivery, SessionDisconnectFollowsActorToCommittedTarget)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    constexpr auto kind = sf::object_kind_t::actor;
    auto descriptor = framework_relocation_seal_fixture::test_descriptor ("target");
    const auto source_rid = zlink::routing_id_t::from ("source").to_bytes ();
    constexpr std::uint64_t source_gen = 1;
    auto lease = std::make_shared<const fw::location_owner_token_t> (
      fw::location_owner_token_t{"target-owner", 5});
    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor,
        .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
    target->configure_stateful_dispatch (
      [] (const sf::accepted_record_authority_query_t &)
        -> fw::task_t<std::optional<sf::accepted_record_authority_t>> { co_return std::nullopt; });

    const sf::object_ref_t source{kind, "unit", 3, 4, descriptor.mesh_name, "source"};
    auto staged = source;
    staged.node_id = "target";
    auto committed = staged;
    committed.authority_owner_generation = 19;
    const sf::relocation_restore_identity_t identity{"relocation/unit", 804};
    auto &objects = target->objects ();
    auto &dispatch = host::public_host_runtime_test_access_t::stateful_dispatch (*target);
    ASSERT_EQ (
      objects.restore_relocation ({.owner = source, .stable_type = "unit"}, staged, identity)
        .result ()
        .value (),
      sf::stateful_error_t::none);
    const auto prepare = make_prepare (descriptor, *lease, source_rid, source_gen);
    host::public_host_runtime_test_access_t::stage_relay (*target, prepare, source, staged,
                                                          identity);


    const auto session_owner = zlink::routing_id_t::from ("session-owner");
    rt::messaging::envelope_header_t header;
    header.kind = rt::messaging::message_kind_t::request;
    header.message_name = wire::session_disconnected_packet_name;
    auto encoded =
      encode_actor_packet (header, zlink::message_t::from (wire::encode_session_disconnected (
                                     {session_owner.to_bytes (), 2, 7})));
    const wire::actor_message_header_t followed{
      {1, 2},
      1,
      2,
      {},
      {staged.key, staged.object_generation, descriptor.node_routing_id,
       descriptor.lifecycle_generation, staged.authority_owner_generation, 5}};
    auto frames = fw::test::stateful_route_frames (
      followed, wire::application_payload_t::from_parts (encoded.items ()));
    auto original = mesh::service_mailbox_record_t::from_parts (
      mesh::service_mailbox_t::application_owner (host::owner_kind_t::actor, staged.key),
      mesh::service_mailbox_domain_t::application, std::move (frames), source_rid, 2, source_gen);
    const auto slot =
      fw::test::publish_stateful_claim (target->transport (), staged, std::move (original));
    ASSERT_EQ (dispatch.ingest_claimed (staged, slot, std::nullopt).result ().value (),
               sf::stateful_error_t::none);
    EXPECT_EQ (objects.pending (staged, sf::turn_domain_t::application), 1u);
    EXPECT_FALSE (dispatch.try_claim (staged).second);

    serializer_registry_t serializers;
    auto node = test::runtime_failure_fixture<spot_node_builder_state_t> ("target");
    node->worker_executor = std::make_shared<runtime::offload_executor_t> (1, "disconnect-test");
    auto spot = std::make_shared<spot_context_state_t> ();
    spot->node = node;
    spot->node_rid = node_rid_t::from_string ("target");
    spot->spot_id = spot_id_t ("disconnect-spot");
    spot->spot_name = "disconnect";
    spot->serial_executor = node->worker_executor;
    node->spot_contexts_by_id.emplace (spot->spot_id, spot_context_access_t::create (spot));
    auto callbacks_counter = std::make_shared<std::atomic_int> (0);
    const auto &callbacks = *callbacks_counter;
    spot_actor_admission_callbacks_t admission;
    admission.on_disconnect_actor = [callbacks_counter] (void *, void *) -> task_t<void> {
        ++*callbacks_counter;
        co_return;
    };
    test::register_session_disconnect_probe (spot, std::move (admission.on_disconnect_actor));
    spot_node_builder_state_t::actor_factory_registration_t factory;
    factory.actor_type = std::type_index (typeid (int));
    factory.create_instance = [] (std::string) { return std::make_shared<int> (7); };
    factory.configure_instance = [] (void *, const actor_ref_t &, void *) {};
    node->actor_factories.emplace ("player", std::move (factory));
    const auto actor =
      actor_ref_access_t::make (node_rid_t::from_string ("target"), "player", "unit", 3, {});
    node->lane
      .run ([&] { node->set_actor_instance ("player:unit", actor, std::make_shared<int> (7)); })
      .get ();
    node->actor_spot_ids.emplace ("player:unit", spot->spot_id);
    node->actor_generations.emplace ("player:unit", 3);
    service_collection_t services;
    services.add_singleton<actor_gateway_runtime_t> ();
    auto provider = services.build_provider ();
    auto &gateway = provider.get_required<actor_gateway_runtime_t> ();

    ASSERT_TRUE (gateway.record_bound_session_route (
      actor, session_owner, {}, zlink::routing_id_t::from ("session"), 2, 1, 1, 7));
    EXPECT_EQ (callbacks, 0);
    ASSERT_EQ (objects.reconcile_relocation_restore_authority (staged, committed, identity),
               sf::stateful_error_t::none);
    ASSERT_EQ (objects.commit_relocation_restore (committed, identity), sf::stateful_error_t::none);
    auto [error, delivery] = dispatch.try_claim (committed);
    ASSERT_EQ (error, sf::stateful_error_t::none);
    ASSERT_TRUE (delivery && delivery->request);
    ASSERT_EQ (delivery->frozen.message_follow_hop_count, 1);
    ASSERT_TRUE (delivery->frozen.reply_route_id);
    int replies = 0;
    sf::raw_stateful_dispatch_test_access_t::set_reply_sink (dispatch, *delivery,
                                                             [&replies] (const auto &response) {
                                                                 ++replies;
                                                                 return response.has_value ();
                                                             });
    auto parts = sf::with_accepted_application (delivery->turn, [] (auto, const auto &payload) {
        return wire::decode_application_parts (payload);
    });
    ASSERT_EQ (parts.size (), 2u);
    auto received =
      decode_actor_packet_header (parts.front (), stream_message_kind_t::request, false);
    ASSERT_TRUE (received);
    spot_inbound_message_t metadata;
    write_handoff_identity (
      metadata.values,
      {session_owner, zlink::routing_id_t::from (source_rid),
       handoff_identity_t::request_t{delivery->frozen.operation, *delivery->frozen.reply_route_id},
       true});
    const auto deliver = [&] {
        return spot_node_runtime_t (node)
          .relay_actor_packet (actor, gateway.actor_context (actor), stream_message_kind_t::request,
                               received.value ().message_name, parts.back (), provider, serializers,
                               metadata)
          .result ();
    };
    auto reply = deliver ();
    ASSERT_TRUE (reply && reply.value () && reply.value ()->is_empty ());
    EXPECT_EQ (callbacks, 1);
    EXPECT_FALSE (gateway.bound_session_route_async (actor).result ().value ());
    const auto response = probe_application_payload (rt::messaging::message_kind_t::response);
    EXPECT_EQ (dispatch.complete (*delivery, response), sf::stateful_error_t::none);
    // Re-observing the same operation can neither invoke the callback nor settle it again.
    ASSERT_TRUE (deliver ());
    EXPECT_EQ (callbacks, 1);
    EXPECT_EQ (dispatch.complete (*delivery, response), sf::stateful_error_t::conflict);
    EXPECT_EQ (replies, 1);
    EXPECT_FALSE (dispatch.try_claim (committed).second);
    node->worker_executor->drain ();
}

TEST_P (RelocationTargetDelivery, DeliversForwardedRecordsAcrossAuthorityCommit)
{
    const auto [kind, request, transition] = GetParam ();
    auto descriptor = framework_relocation_seal_fixture::test_descriptor ("target");
    const auto source_rid = zlink::routing_id_t::from ("source").to_bytes ();
    constexpr std::uint64_t source_gen = 1;
    auto lease = std::make_shared<const fw::location_owner_token_t> (
      fw::location_owner_token_t{"target-owner", 5});
    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor,
        .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
    target->configure_stateful_dispatch (
      [] (const sf::accepted_record_authority_query_t &)
        -> fw::task_t<std::optional<sf::accepted_record_authority_t>> { co_return std::nullopt; });

    const sf::object_ref_t source{kind, "unit", 3, 4, descriptor.mesh_name, "source"};
    auto staged = source;
    staged.node_id = "target";
    auto committed = staged;
    committed.authority_owner_generation = 19;
    const sf::relocation_restore_identity_t identity{"relocation/unit", 804};
    auto &objects = target->objects ();
    auto &dispatch = host::public_host_runtime_test_access_t::stateful_dispatch (*target);
    ASSERT_EQ (
      objects.restore_relocation ({.owner = source, .stable_type = "unit"}, staged, identity)
        .result ()
        .value (),
      sf::stateful_error_t::none);
    const auto saved = frozen_probe_record (
      kind, staged, descriptor.node_routing_id, descriptor.lifecycle_generation, source_rid,
      source_gen, static_cast<std::uint64_t> (lease->lease_generation), 1, false);
    ASSERT_EQ (
      dispatch.stage_relocated (staged, {.application_record = saved}, {}).result ().value (),
      sf::stateful_error_t::none);

    const auto prepare = make_prepare (descriptor, *lease, source_rid, source_gen);
    host::public_host_runtime_test_access_t::stage_relay (*target, prepare, source, staged,
                                                          identity);

    if (transition == delivery_transition_t::reconciled_before_commit) {
        ASSERT_EQ (objects.reconcile_relocation_restore_authority (staged, committed, identity),
                   sf::stateful_error_t::none);
        const auto slot = publish_forwarded_record (
          *target, kind, staged, descriptor.node_routing_id, descriptor.lifecycle_generation,
          source_rid, source_gen, static_cast<std::uint64_t> (lease->lease_generation), 2, request);
        auto accepted_owner = committed;
        ASSERT_EQ (
          dispatch.ingest_claimed (committed, slot, std::nullopt, std::nullopt, &accepted_owner)
            .result ()
            .value (),
          sf::stateful_error_t::none);
        EXPECT_EQ (accepted_owner, committed);
        EXPECT_FALSE (dispatch.try_claim (committed).second);
        ASSERT_EQ (objects.commit_relocation_restore (committed, identity),
                   sf::stateful_error_t::none);
    } else if (transition == delivery_transition_t::committed_before_authority_check) {
        std::promise<void> held;
        std::promise<void> entered;
        bool released = false;
        const auto release = [&] {
            if (!released) {
                released = true;
                held.set_value ();
            }
        };
        struct release_guard_t
        {
            const decltype (release) *fn;
            ~release_guard_t () { (*fn) (); }
        } guard{&release};
        auto gate = held.get_future ().share ();
        ASSERT_TRUE (host::public_host_runtime_test_access_t::try_post_terminal_turn (
          *target, [&entered, gate] {
              entered.set_value ();
              gate.wait ();
          }));
        entered.get_future ().wait ();
        const auto slot = publish_forwarded_record (
          *target, kind, staged, descriptor.node_routing_id, descriptor.lifecycle_generation,
          source_rid, source_gen, static_cast<std::uint64_t> (lease->lease_generation), 2, request);
        auto accepted_owner = staged;
        auto ingesting =
          dispatch.ingest_claimed (staged, slot, std::nullopt, std::nullopt, &accepted_owner);
        ASSERT_EQ (objects.reconcile_relocation_restore_authority (staged, committed, identity),
                   sf::stateful_error_t::none);
        ASSERT_EQ (objects.commit_relocation_restore (committed, identity),
                   sf::stateful_error_t::none);
        host::public_host_runtime_test_access_t::stage_relay (*target, prepare, source, committed,
                                                              identity);
        release ();
        ASSERT_EQ (ingesting.result ().value (), sf::stateful_error_t::none);
        EXPECT_EQ (accepted_owner, committed);
    } else {
        auto authority = [&] () {
            if (kind == sf::object_kind_t::actor) {
                wire::actor_message_header_t header{
                  {1, 2},
                  0,
                  request ? std::optional<std::uint64_t>{2} : std::nullopt,
                  {},
                  {staged.key, staged.object_generation, descriptor.node_routing_id,
                   descriptor.lifecycle_generation, staged.authority_owner_generation,
                   static_cast<std::uint64_t> (lease->lease_generation)}};
                return dispatch
                  .accepted_actor_authority (staged, header, source_rid, source_gen, std::nullopt,
                                             false, std::nullopt)
                  .result ()
                  .value ();
            }
            wire::spot_message_header_t header{
              {1, 2},
              0,
              request ? std::optional<std::uint64_t>{2} : std::nullopt,
              "source-spot",
              {staged.key, staged.object_generation, descriptor.node_routing_id,
               descriptor.lifecycle_generation, staged.authority_owner_generation,
               static_cast<std::uint64_t> (lease->lease_generation)}};
            return dispatch
              .accepted_spot_authority (staged, header, source_rid, source_gen, std::nullopt,
                                        std::nullopt)
              .result ()
              .value ();
        }();
        ASSERT_EQ (authority.first, sf::stateful_error_t::none);
        ASSERT_TRUE (authority.second);
        ASSERT_TRUE (authority.second->committed_target);

        auto target_after_auth = std::make_shared<host::public_host_runtime_t> (
          host::host_options_t{mesh::raw_mesh_node_options_t{
            .descriptor = descriptor,
            .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
        auto &after_objects = target_after_auth->objects ();
        ASSERT_EQ (
          after_objects
            .restore_relocation ({.owner = source, .stable_type = "unit"}, staged, identity)
            .result ()
            .value (),
          sf::stateful_error_t::none);
        sf::raw_stateful_dispatch_t after_dispatch (
          after_objects, target_after_auth->transport (),
          [&, captured = *authority.second] (const sf::accepted_record_authority_query_t &)
            -> fw::task_t<std::optional<sf::accepted_record_authority_t>> {
              EXPECT_EQ (
                after_objects.reconcile_relocation_restore_authority (staged, committed, identity),
                sf::stateful_error_t::none);
              EXPECT_EQ (after_objects.commit_relocation_restore (committed, identity),
                         sf::stateful_error_t::none);
              co_return captured;
          });
        ASSERT_EQ (after_dispatch.stage_relocated (staged, {.application_record = saved}, {})
                     .result ()
                     .value (),
                   sf::stateful_error_t::none);

        const auto slot = publish_forwarded_record (
          *target_after_auth, kind, staged, descriptor.node_routing_id,
          descriptor.lifecycle_generation, source_rid, source_gen,
          static_cast<std::uint64_t> (lease->lease_generation), 2, request);
        auto accepted_owner = staged;
        ASSERT_EQ (
          after_dispatch.ingest_claimed (staged, slot, std::nullopt, std::nullopt, &accepted_owner)
            .result ()
            .value (),
          sf::stateful_error_t::none);
        EXPECT_EQ (accepted_owner, committed);
        EXPECT_EQ (sf::raw_stateful_dispatch_test_access_t::pending_owner (after_dispatch,
                                                                           accepted_owner, 2u),
                   committed);
        for (const auto expected_op : {1u, 2u}) {
            auto [error, delivery] = after_dispatch.try_claim (accepted_owner);
            ASSERT_EQ (error, sf::stateful_error_t::none);
            ASSERT_TRUE (delivery);
            EXPECT_EQ (delivery->frozen.operation.low, expected_op);
            EXPECT_EQ (delivery->request, expected_op == 2u && request);
            ASSERT_EQ (after_dispatch.release_application_claim (accepted_owner),
                       sf::stateful_error_t::none);
        }
        EXPECT_FALSE (after_dispatch.try_claim (accepted_owner).second);
        return;
    }

    for (const auto expected_op : {1u, 2u}) {
        auto [error, delivery] = dispatch.try_claim (committed);
        ASSERT_EQ (error, sf::stateful_error_t::none);
        ASSERT_TRUE (delivery);
        EXPECT_EQ (delivery->frozen.operation.low, expected_op);
        EXPECT_EQ (delivery->request, expected_op == 2u && request);
        ASSERT_EQ (dispatch.release_application_claim (committed), sf::stateful_error_t::none);
    }
    EXPECT_FALSE (dispatch.try_claim (committed).second);
}

INSTANTIATE_TEST_SUITE_P (
  SpotAndActor,
  RelocationTargetDelivery,
  testing::Values (delivery_case_t{sf::object_kind_t::user_spot, false,
                                   delivery_transition_t::reconciled_before_commit},
                   delivery_case_t{sf::object_kind_t::user_spot, true,
                                   delivery_transition_t::reconciled_before_commit},
                   delivery_case_t{sf::object_kind_t::actor, false,
                                   delivery_transition_t::reconciled_before_commit},
                   delivery_case_t{sf::object_kind_t::actor, true,
                                   delivery_transition_t::reconciled_before_commit},
                   delivery_case_t{sf::object_kind_t::user_spot, false,
                                   delivery_transition_t::committed_before_authority_check},
                   delivery_case_t{sf::object_kind_t::user_spot, true,
                                   delivery_transition_t::committed_before_authority_check},
                   delivery_case_t{sf::object_kind_t::actor, false,
                                   delivery_transition_t::committed_before_authority_check},
                   delivery_case_t{sf::object_kind_t::actor, true,
                                   delivery_transition_t::committed_before_authority_check},
                   delivery_case_t{sf::object_kind_t::user_spot, false,
                                   delivery_transition_t::authority_before_commit},
                   delivery_case_t{sf::object_kind_t::user_spot, true,
                                   delivery_transition_t::authority_before_commit},
                   delivery_case_t{sf::object_kind_t::actor, false,
                                   delivery_transition_t::authority_before_commit},
                   delivery_case_t{sf::object_kind_t::actor, true,
                                   delivery_transition_t::authority_before_commit}));

TEST (RelocationTargetDelivery, DeliversInstanceSpotFollowAcrossAuthorityCommit)
{
    auto descriptor = framework_relocation_seal_fixture::test_descriptor ("target");
    const auto source_rid = zlink::routing_id_t::from ("source").to_bytes ();
    auto lease = std::make_shared<const fw::location_owner_token_t> (
      fw::location_owner_token_t{"target-owner", 5});
    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor,
        .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
    target->configure_stateful_dispatch (
      [] (const sf::accepted_record_authority_query_t &)
        -> fw::task_t<std::optional<sf::accepted_record_authority_t>> { co_return std::nullopt; });

    const sf::object_ref_t source{
      sf::object_kind_t::instance_spot, "inst", 3, 4, descriptor.mesh_name, "source"};
    auto staged = source;
    staged.node_id = "target";
    auto committed = staged;
    committed.authority_owner_generation = 19;
    const sf::relocation_restore_identity_t identity{"relocation/inst", 904};
    auto &objects = target->objects ();
    auto &dispatch = host::public_host_runtime_test_access_t::stateful_dispatch (*target);
    ASSERT_EQ (
      objects.restore_relocation ({.owner = source, .stable_type = "inst"}, staged, identity)
        .result ()
        .value (),
      sf::stateful_error_t::none);
    const auto saved =
      frozen_probe_record (sf::object_kind_t::instance_spot, staged, descriptor.node_routing_id,
                           descriptor.lifecycle_generation, source_rid, 1,
                           static_cast<std::uint64_t> (lease->lease_generation), 1, false);
    ASSERT_EQ (
      dispatch.stage_relocated (staged, {.application_record = saved}, {}).result ().value (),
      sf::stateful_error_t::none);
    ASSERT_EQ (objects.reconcile_relocation_restore_authority (staged, committed, identity),
               sf::stateful_error_t::none);
    ASSERT_EQ (objects.commit_relocation_restore (committed, identity), sf::stateful_error_t::none);

    auto accepted_owner = staged;
    const auto follow =
      frozen_probe_record (sf::object_kind_t::instance_spot, staged, descriptor.node_routing_id,
                           descriptor.lifecycle_generation, source_rid, 1,
                           static_cast<std::uint64_t> (lease->lease_generation), 2, false);
    ASSERT_EQ (
      dispatch
        .stage_relocated (staged, {.application_record = follow}, {}, &identity, &accepted_owner)
        .result ()
        .value (),
      sf::stateful_error_t::none);
    EXPECT_EQ (accepted_owner, committed);
    EXPECT_EQ (
      sf::raw_stateful_dispatch_test_access_t::pending_owner (dispatch, accepted_owner, 2u),
      committed);
    for (const auto expected_op : {1u, 2u}) {
        auto [error, delivery] = dispatch.try_claim (accepted_owner);
        ASSERT_EQ (error, sf::stateful_error_t::none);
        ASSERT_TRUE (delivery);
        EXPECT_EQ (delivery->frozen.operation.low, expected_op);
        ASSERT_EQ (dispatch.release_application_claim (accepted_owner), sf::stateful_error_t::none);
    }
    EXPECT_FALSE (dispatch.try_claim (accepted_owner).second);
}

TEST (RelocationTargetDelivery, RejectsPriorAttemptAfterReplacementRestore)
{
    const auto admit_with_committed =
      [] (sf::stateful_object_runtime_t &objects, const sf::object_ref_t &owner,
          const sf::committed_target_ingress_t &committed, std::uint64_t sequence) {
          return objects
            .enqueue_admitted (
              owner,
              [sequence] (const sf::relocation_seal_binding_t *) {
                  return sf::stateful_object_runtime_t::admitted_turn_t{sf::stateful_error_t::none,
                                                                        {.sequence = sequence}};
              },
              false, &committed)
            .result ()
            .value ();
      };
    const auto admit_with_temporary =
      [] (sf::stateful_object_runtime_t &objects, const sf::object_ref_t &owner,
          const sf::relocation_restore_identity_t &identity, std::uint64_t sequence) {
          return objects
            .enqueue_admitted (
              owner,
              [sequence] (const sf::relocation_seal_binding_t *) {
                  return sf::stateful_object_runtime_t::admitted_turn_t{sf::stateful_error_t::none,
                                                                        {.sequence = sequence}};
              },
              false, nullptr, &identity)
            .result ()
            .value ();
      };

    const sf::object_ref_t source{sf::object_kind_t::user_spot, "room", 3, 4, "mesh", "source"};
    auto staged = source;
    staged.node_id = "target";
    auto committed = staged;
    committed.authority_owner_generation = 19;
    const sf::relocation_restore_identity_t first_identity{"relocation/first", 101};
    const sf::relocation_restore_identity_t second_identity{"relocation/second", 202};

    // Case 1: replacement restore after a return relocation.
    {
        sf::stateful_object_runtime_t objects;
        ASSERT_EQ (
          objects
            .restore_relocation ({.owner = source, .stable_type = "room"}, staged, first_identity)
            .result ()
            .value (),
          sf::stateful_error_t::none);
        ASSERT_EQ (
          objects.reconcile_relocation_restore_authority (staged, committed, first_identity),
          sf::stateful_error_t::none);
        ASSERT_EQ (objects.commit_relocation_restore (committed, first_identity),
                   sf::stateful_error_t::none);

        const auto seal = objects.try_seal_relocation_aggregate ({committed}).result ().value ();
        ASSERT_EQ (seal.error, sf::stateful_error_t::none);
        ASSERT_EQ (objects.begin_relocation_boundary (seal.seal.token, {}, {}).first,
                   sf::stateful_error_t::none);
        ASSERT_EQ (objects.finalize_relocation_cutover (seal.seal.token).result ().value (),
                   sf::stateful_error_t::none);

        auto returning_source = committed;
        returning_source.node_id = "third";
        returning_source.authority_owner_generation = 25;
        auto returning_target = returning_source;
        returning_target.node_id = "target";
        returning_target.authority_owner_generation = 31;
        ASSERT_EQ (objects
                     .restore_relocation ({.owner = returning_source, .stable_type = "room"},
                                          returning_target, second_identity)
                     .result ()
                     .value (),
                   sf::stateful_error_t::none);
        ASSERT_EQ (objects.commit_relocation_restore (returning_target, second_identity),
                   sf::stateful_error_t::none);

        EXPECT_EQ (admit_with_committed (objects, staged, {staged, first_identity}, 1).error,
                   sf::stateful_error_t::generation_stale);
        EXPECT_EQ (
          admit_with_committed (objects, staged, {returning_target, first_identity}, 2).error,
          sf::stateful_error_t::generation_stale);
        EXPECT_EQ (admit_with_temporary (objects, staged, first_identity, 3).error,
                   sf::stateful_error_t::generation_stale);
        EXPECT_EQ (admit_with_temporary (objects, returning_target, first_identity, 4).error,
                   sf::stateful_error_t::generation_stale);

        auto returning_prior = returning_target;
        returning_prior.authority_owner_generation = 25;
        EXPECT_EQ (
          admit_with_committed (objects, returning_prior, {returning_prior, second_identity}, 5)
            .error,
          sf::stateful_error_t::none);
        EXPECT_EQ (admit_with_temporary (objects, returning_prior, second_identity, 6).error,
                   sf::stateful_error_t::none);
    }

    // Case 2: retry restore with the same source generation (recovering and committed).
    {
        sf::stateful_object_runtime_t objects;
        ASSERT_EQ (
          objects
            .restore_relocation ({.owner = source, .stable_type = "room"}, staged, first_identity)
            .result ()
            .value (),
          sf::stateful_error_t::none);
        ASSERT_EQ (
          objects.abort_relocation_restore_async (staged, first_identity).result ().value (),
          sf::stateful_error_t::none);
        ASSERT_EQ (
          objects
            .restore_relocation ({.owner = source, .stable_type = "room"}, staged, second_identity)
            .result ()
            .value (),
          sf::stateful_error_t::none);

        EXPECT_EQ (admit_with_committed (objects, staged, {staged, first_identity}, 1).error,
                   sf::stateful_error_t::generation_stale);
        EXPECT_EQ (admit_with_temporary (objects, staged, first_identity, 2).error,
                   sf::stateful_error_t::generation_stale);
        EXPECT_EQ (admit_with_committed (objects, staged, {staged, second_identity}, 3).error,
                   sf::stateful_error_t::none);
        EXPECT_EQ (admit_with_temporary (objects, staged, second_identity, 4).error,
                   sf::stateful_error_t::none);

        ASSERT_EQ (
          objects.reconcile_relocation_restore_authority (staged, committed, second_identity),
          sf::stateful_error_t::none);
        ASSERT_EQ (objects.commit_relocation_restore (committed, second_identity),
                   sf::stateful_error_t::none);

        EXPECT_EQ (admit_with_committed (objects, staged, {committed, first_identity}, 5).error,
                   sf::stateful_error_t::generation_stale);
        EXPECT_EQ (admit_with_temporary (objects, committed, first_identity, 6).error,
                   sf::stateful_error_t::generation_stale);
        EXPECT_EQ (admit_with_committed (objects, staged, {staged, second_identity}, 7).error,
                   sf::stateful_error_t::none);
        EXPECT_EQ (admit_with_temporary (objects, staged, second_identity, 8).error,
                   sf::stateful_error_t::none);
    }
}

TEST (RelocationTargetDelivery, AdoptsCommittedAuthorityForNativeSpotDispatch)
{
    auto descriptor = framework_relocation_seal_fixture::test_descriptor ("target");
    const auto source_rid = zlink::routing_id_t::from ("source").to_bytes ();
    constexpr std::uint64_t source_gen = 1;
    auto lease = std::make_shared<const fw::location_owner_token_t> (
      fw::location_owner_token_t{"target-owner", 5});

    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor,
        .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
    target->configure_stateful_dispatch (
      [] (const sf::accepted_record_authority_query_t &)
        -> fw::task_t<std::optional<sf::accepted_record_authority_t>> { co_return std::nullopt; });

    std::optional<std::uint64_t> observed_route_ag;
    std::optional<std::uint64_t> observed_lease_gen;
    target->configure_relocation_gate (
      {},
      [&] (const std::string &, std::optional<wire::spot_route_fence_t> route)
        -> fw::task_t<std::shared_ptr<rt::serial_application_target_t>> {
          if (route) {
              observed_route_ag = route->authority_owner_generation;
              observed_lease_gen = route->owner_lease_generation;
          }
          auto prepared = std::make_shared<rt::serial_application_target_t> ();
          prepared->context = std::shared_ptr<void>{};
          co_return prepared;
      },
      {});

    const sf::object_ref_t source{sf::object_kind_t::user_spot, "room",  3, 4,
                                  descriptor.mesh_name,         "source"};
    auto staged = source;
    staged.node_id = "target";
    auto committed = staged;
    committed.authority_owner_generation = 19;
    const sf::relocation_restore_identity_t identity{"relocation/native-spot", 909};
    auto &objects = target->objects ();
    ASSERT_EQ (
      objects.restore_relocation ({.owner = source, .stable_type = "room"}, staged, identity)
        .result ()
        .value (),
      sf::stateful_error_t::none);
    ASSERT_EQ (objects.reconcile_relocation_restore_authority (staged, committed, identity),
               sf::stateful_error_t::none);
    ASSERT_EQ (objects.commit_relocation_restore (committed, identity), sf::stateful_error_t::none);

    const auto prepare = make_prepare (descriptor, *lease, source_rid, source_gen);
    host::public_host_runtime_test_access_t::stage_relay (*target, prepare, source, committed,
                                                          identity);

    const auto slot = publish_forwarded_record (
      *target, sf::object_kind_t::user_spot, staged, descriptor.node_routing_id,
      descriptor.lifecycle_generation, source_rid, source_gen,
      static_cast<std::uint64_t> (lease->lease_generation), 2, false);
    std::optional<std::uint64_t> dispatched_route_ag;
    const auto dispatched =
      host::public_host_runtime_test_access_t::dispatch_claim (
        *target, slot.claim,
        [&] (const host::ready_record_t &, const host::receive_record_t &record, auto,
             auto permit) {
            if (record.spot_route)
                dispatched_route_ag = record.spot_route->authority_owner_generation;
            rt::handler_entry_t terminal (record.before_application_handler, std::move (permit));
        })
        .result ()
        .value ();
    EXPECT_EQ (dispatched, 1u);
    ASSERT_TRUE (observed_route_ag.has_value ());
    EXPECT_EQ (*observed_route_ag, committed.authority_owner_generation);
    ASSERT_TRUE (observed_lease_gen.has_value ());
    EXPECT_EQ (*observed_lease_gen, static_cast<std::uint64_t> (lease->lease_generation));
    ASSERT_TRUE (dispatched_route_ag.has_value ());
    EXPECT_EQ (*dispatched_route_ag, committed.authority_owner_generation);
}

struct pending_fence_case_t
{
    sf::object_kind_t kind;
    bool request;
    bool direct_authority;
};

void PrintTo (const pending_fence_case_t &value, std::ostream *os)
{
    if (!os)
        return;
    const char *kind =
      value.kind == sf::object_kind_t::instance_spot ? "instance_spot" : "user_spot";
    *os << "{kind=" << kind << ", request=" << (value.request ? "true" : "false")
        << ", direct_authority=" << (value.direct_authority ? "true" : "false") << '}';
}

class PendingTargetFenceDelivery : public testing::TestWithParam<pending_fence_case_t>
{
};

TEST_P (PendingTargetFenceDelivery, DefersNativeDispatchUntilTargetFenceMatches)
{
    const auto [kind, request, direct_authority] = GetParam ();
    auto descriptor = framework_relocation_seal_fixture::test_descriptor ("target");
    const auto source_rid = zlink::routing_id_t::from ("source").to_bytes ();
    constexpr std::uint64_t source_gen = 1;
    auto lease = std::make_shared<const fw::location_owner_token_t> (
      fw::location_owner_token_t{"target-owner", 5});

    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor,
        .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
    target->configure_stateful_dispatch (
      [direct_authority, source_rid, lease] (const sf::accepted_record_authority_query_t &)
        -> fw::task_t<std::optional<sf::accepted_record_authority_t>> {
          if (direct_authority)
              co_return sf::accepted_record_authority_t{
                {"source-owner", 1, source_rid, source_gen},
                static_cast<std::uint64_t> (lease->lease_generation)};
          co_return std::nullopt;
      });

    bool prepare_called = false;
    target->configure_relocation_gate (
      {},
      [&] (const std::string &, std::optional<wire::spot_route_fence_t> route)
        -> fw::task_t<std::shared_ptr<rt::serial_application_target_t>> {
          prepare_called = true;
          EXPECT_TRUE (route.has_value ());
          throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                           "Spot route fence is stale");
      },
      {});

    const sf::object_ref_t source{kind, "room", 3, 4, descriptor.mesh_name, "source"};
    auto staged = source;
    staged.node_id = "target";
    auto committed = staged;
    committed.authority_owner_generation = 19;
    const sf::relocation_restore_identity_t identity{"relocation/pending-fence", 910};
    auto &objects = target->objects ();
    auto &dispatch = host::public_host_runtime_test_access_t::stateful_dispatch (*target);
    ASSERT_EQ (
      objects.restore_relocation ({.owner = source, .stable_type = "room"}, staged, identity)
        .result ()
        .value (),
      sf::stateful_error_t::none);
    ASSERT_EQ (objects.reconcile_relocation_restore_authority (staged, committed, identity),
               sf::stateful_error_t::none);

    if (!direct_authority) {
        const auto prepare = make_prepare (descriptor, *lease, source_rid, source_gen);
        host::public_host_runtime_test_access_t::stage_relay (*target, prepare, source, committed,
                                                              identity);
    }

    const auto &wire_ref = direct_authority ? committed : staged;
    const auto slot = publish_forwarded_record (
      *target, kind, wire_ref, descriptor.node_routing_id, descriptor.lifecycle_generation,
      source_rid, source_gen, static_cast<std::uint64_t> (lease->lease_generation), 2, request);

    bool native_dispatched = false;
    if (kind == sf::object_kind_t::user_spot) {
        const auto dispatched = host::public_host_runtime_test_access_t::dispatch_claim (
                                  *target, slot.claim,
                                  [&] (const host::ready_record_t &,
                                       const host::receive_record_t &record, auto, auto permit) {
                                      native_dispatched = true;
                                      rt::handler_entry_t terminal (
                                        record.before_application_handler, std::move (permit));
                                  })
                                  .result ()
                                  .value ();
        EXPECT_EQ (dispatched, 1u);
    } else {
        wire::instance_activation_message_t command;
        command.activation.target = {
          .target_node_routing_id = descriptor.node_routing_id,
          .target_node_generation = descriptor.lifecycle_generation,
          .spot_id = wire_ref.key,
          .mesh_name = descriptor.mesh_name,
          .stable_type = "room",
          .object_generation = wire_ref.object_generation,
          .authority_owner_generation = wire_ref.authority_owner_generation,
          .owner_id = lease->owner_id,
          .owner_lease_generation = static_cast<std::uint64_t> (lease->lease_generation)};
        command.activation.source_node_generation = source_gen;
        command.activation.source_node_routing_id = source_rid;
        command.activation.source_spot_id = "source-spot";
        command.activation.request = request;
        command.activation.operation = {1, 2};
        command.activation.reply_route_id = request ? 2u : 0u;
        command.application_payload =
          probe_application_payload (request ? rt::messaging::message_kind_t::request
                                             : rt::messaging::message_kind_t::command);
        const auto accepted =
          host::public_host_runtime_test_access_t::dispatch_ready_instance_spot (*target, command,
                                                                                 slot, {})
            .result ()
            .value ();
        EXPECT_EQ (accepted, sf::stateful_error_t::none);
    }

    EXPECT_TRUE (prepare_called);
    EXPECT_FALSE (native_dispatched);
    EXPECT_EQ (objects.pending (committed, sf::turn_domain_t::application), 1u);
    EXPECT_EQ (sf::raw_stateful_dispatch_test_access_t::pending_owner (dispatch, committed, 1u),
               committed);

    ASSERT_EQ (objects.commit_relocation_restore (committed, identity), sf::stateful_error_t::none);
    auto [error, delivery] = dispatch.try_claim (committed);
    ASSERT_EQ (error, sf::stateful_error_t::none);
    ASSERT_TRUE (delivery);
    EXPECT_EQ (delivery->frozen.operation.low, 2u);
    EXPECT_EQ (delivery->request, request);
    ASSERT_EQ (dispatch.release_application_claim (committed), sf::stateful_error_t::none);
    EXPECT_FALSE (dispatch.try_claim (committed).second);
}

INSTANTIATE_TEST_SUITE_P (
  SpotKindsAndModes,
  PendingTargetFenceDelivery,
  testing::Values (pending_fence_case_t{sf::object_kind_t::user_spot, false, false},
                   pending_fence_case_t{sf::object_kind_t::user_spot, true, false},
                   pending_fence_case_t{sf::object_kind_t::user_spot, false, true},
                   pending_fence_case_t{sf::object_kind_t::user_spot, true, true},
                   pending_fence_case_t{sf::object_kind_t::instance_spot, false, false},
                   pending_fence_case_t{sf::object_kind_t::instance_spot, true, false},
                   pending_fence_case_t{sf::object_kind_t::instance_spot, false, true},
                   pending_fence_case_t{sf::object_kind_t::instance_spot, true, true}));
} // namespace
