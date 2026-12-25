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
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"

#include <future>
#include <gtest/gtest.h>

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
        ASSERT_EQ (objects.reconcile_relocation_restore_authority (staged, committed, identity),
                   sf::stateful_error_t::none);
        ASSERT_EQ (objects.commit_relocation_restore (committed, identity),
                   sf::stateful_error_t::none);
        const auto forwarded = frozen_probe_record (
          kind, staged, descriptor.node_routing_id, descriptor.lifecycle_generation, source_rid,
          source_gen, static_cast<std::uint64_t> (lease->lease_generation), 2, request);
        const auto outcome =
          objects
            .enqueue_admitted (
              staged,
              [&] (const sf::relocation_seal_binding_t *) {
                  return sf::stateful_object_runtime_t::admitted_turn_t{
                    sf::stateful_error_t::none, {.sequence = 2, .application_record = forwarded}};
              },
              false, authority.second->committed_target.get ())
            .result ()
            .value ();
        ASSERT_EQ (outcome.error, sf::stateful_error_t::none);
        EXPECT_EQ (objects.pending (committed, sf::turn_domain_t::application), 2u);
        const auto op_low = [] (const sf::turn_record_t &turn) {
            return turn.application_record ? turn.application_record->operation.low
                                           : turn.frozen_record->record.operation_id ().low ();
        };
        auto [err1, first] = objects.try_claim (committed, sf::turn_domain_t::application);
        ASSERT_EQ (err1, sf::stateful_error_t::none);
        ASSERT_TRUE (first);
        EXPECT_EQ (op_low (*first), 1u);
        ASSERT_EQ (objects.complete_claim (committed, sf::turn_domain_t::application),
                   sf::stateful_error_t::none);
        auto [err2, second] = objects.try_claim (committed, sf::turn_domain_t::application);
        ASSERT_EQ (err2, sf::stateful_error_t::none);
        ASSERT_TRUE (second);
        EXPECT_EQ (op_low (*second), 2u);
        ASSERT_EQ (objects.complete_claim (committed, sf::turn_domain_t::application),
                   sf::stateful_error_t::none);
        EXPECT_FALSE (objects.try_claim (committed, sf::turn_domain_t::application).second);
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

    const auto follow =
      frozen_probe_record (sf::object_kind_t::instance_spot, staged, descriptor.node_routing_id,
                           descriptor.lifecycle_generation, source_rid, 1,
                           static_cast<std::uint64_t> (lease->lease_generation), 2, false);
    ASSERT_EQ (dispatch.stage_relocated (staged, {.application_record = follow}, {}, &identity)
                 .result ()
                 .value (),
               sf::stateful_error_t::none);
    for (const auto expected_op : {1u, 2u}) {
        auto [error, delivery] = dispatch.try_claim (committed);
        ASSERT_EQ (error, sf::stateful_error_t::none);
        ASSERT_TRUE (delivery);
        EXPECT_EQ (delivery->frozen.operation.low, expected_op);
        ASSERT_EQ (dispatch.release_application_claim (committed), sf::stateful_error_t::none);
    }
    EXPECT_FALSE (dispatch.try_claim (committed).second);
}

TEST (RelocationTargetDelivery, RejectsPriorAttemptAfterReplacementRestore)
{
    sf::stateful_object_runtime_t objects;
    const sf::object_ref_t source{sf::object_kind_t::user_spot, "room", 3, 4, "mesh", "source"};
    auto staged = source;
    staged.node_id = "target";
    auto committed = staged;
    committed.authority_owner_generation = 19;
    const sf::relocation_restore_identity_t first_identity{"relocation/first", 101};
    ASSERT_EQ (
      objects.restore_relocation ({.owner = source, .stable_type = "room"}, staged, first_identity)
        .result ()
        .value (),
      sf::stateful_error_t::none);
    ASSERT_EQ (objects.reconcile_relocation_restore_authority (staged, committed, first_identity),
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
    const sf::relocation_restore_identity_t second_identity{"relocation/second", 202};
    ASSERT_EQ (objects
                 .restore_relocation ({.owner = returning_source, .stable_type = "room"},
                                      returning_target, second_identity)
                 .result ()
                 .value (),
               sf::stateful_error_t::none);
    ASSERT_EQ (objects.commit_relocation_restore (returning_target, second_identity),
               sf::stateful_error_t::none);

    const sf::committed_target_ingress_t prior{staged, first_identity};
    const auto stale_committed = objects
                                   .enqueue_admitted (
                                     staged,
                                     [] (const sf::relocation_seal_binding_t *) {
                                         return sf::stateful_object_runtime_t::admitted_turn_t{};
                                     },
                                     false, &prior)
                                   .result ()
                                   .value ();
    EXPECT_EQ (stale_committed.error, sf::stateful_error_t::generation_stale);

    const auto stale_temporary = objects
                                   .enqueue_admitted (
                                     staged,
                                     [] (const sf::relocation_seal_binding_t *) {
                                         return sf::stateful_object_runtime_t::admitted_turn_t{};
                                     },
                                     false, nullptr, &first_identity)
                                   .result ()
                                   .value ();
    EXPECT_EQ (stale_temporary.error, sf::stateful_error_t::generation_stale);
}
} // namespace
