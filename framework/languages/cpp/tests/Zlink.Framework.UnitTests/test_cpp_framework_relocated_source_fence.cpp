/* SPDX-License-Identifier: Elastic-2.0 */

// Relocation flow §4.4: the owner of a relocated object's generation accepts the generation its
// source had only from that source and for that object, before and after the object's next move.
// Each case changes one condition of an accepted route.

#include "../support/public_host_runtime_test_access.hpp"
#include "../support/relocation_seal_execution_fixture.hpp"
#include "../support/stateful_ingress_fixture.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/spots/instance_spot_application.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

namespace
{
namespace fw = zlink::framework;
namespace rt = fw::runtime;
namespace sf = rt::stateful;
namespace mesh = rt::mesh;
namespace wire = rt::protocol;
using namespace std::chrono_literals;
using access_t = rt::host::public_host_runtime_test_access_t;

const sf::relocation_restore_identity_t identity{"relocation/room", 704};
const wire::request_source_fence_t source_node{"source-owner", 8, {1}, 5};

struct route_t
{
    std::uint64_t object_generation = 3;
    std::uint64_t owner_generation = 7;
    wire::request_source_fence_t sender = source_node;
};

struct case_t
{
    const char *name;
    std::function<void (route_t &)> change;
    bool accepted;
};

const std::vector<case_t> cases{
  {"SourceRoute", [] (route_t &) {}, true},
  {"CommittedNumber",
   [] (route_t &route) {
       route.owner_generation = 19;
       route.sender.node_routing_id = {9};
   },
   true},
  {"OtherNode", [] (route_t &route) { route.sender.node_routing_id = {9}; }, false},
  {"OtherNodeGeneration", [] (route_t &route) { ++route.sender.node_generation; }, false},
  {"OtherObjectGeneration", [] (route_t &route) { ++route.object_generation; }, false},
  {"OlderNumber", [] (route_t &route) { --route.owner_generation; }, false},
  {"NumberBetweenSourceAndTarget", [] (route_t &route) { route.owner_generation = 18; }, false},
};

// The target of one move, whose object can move on.
struct moved_target_t
{
    explicit moved_target_t (sf::object_kind_t kind) :
        source{kind, "moving", 3, 7, descriptor.mesh_name, "source"}
    {
        staged = source;
        staged.node_id = "target";
        committed = staged;
        committed.authority_owner_generation = 19;
        host->configure_stateful_dispatch ([lease = lease] { return lease; }, &reader);
    }
    ~moved_target_t () { host->close (); }

    sf::retained_relocation_source_t evidence () const { return {source, source_node}; }

    // The object has the committed number; its dispatch is still closed.
    void adopt ()
    {
        auto &objects = host->objects ();
        ASSERT_EQ (
          objects.restore_relocation ({.owner = source, .stable_type = "type"}, staged, identity)
            .result ()
            .value (),
          sf::stateful_error_t::none);
        ASSERT_EQ (
          objects.reconcile_relocation_restore_authority (staged, committed, identity, evidence ()),
          sf::stateful_error_t::none);
    }

    void restore ()
    {
        ASSERT_NO_FATAL_FAILURE (adopt ());
        ASSERT_EQ (host->objects ().commit_relocation_restore (committed, identity),
                   sf::stateful_error_t::none);
    }

    // The attempt still names the staged number.
    void stage_attempt ()
    {
        wire::relocation_prepare_t prepare;
        prepare.source_node_routing_id = source_node.node_routing_id;
        prepare.source_node_generation = source_node.node_generation;
        prepare.coordinator = {source_node.owner_id, source_node.lease_generation,
                               source_node.node_routing_id, source_node.node_generation,
                               "captured"};
        prepare.target = {descriptor.node_routing_id, descriptor.lifecycle_generation,
                          lease->owner_id, static_cast<std::uint64_t> (lease->lease_generation)};
        access_t::stage_relay (*host, prepare, source, staged, identity);
    }

    std::optional<sf::object_ref_t> resolve (std::uint64_t owner_generation,
                                             const wire::request_source_fence_t &sender)
    {
        return host->objects ()
          .resolve_route_async (source.kind, source.key, source.object_generation, owner_generation,
                                sender)
          .result ()
          .value ();
    }

    void move_on (std::function<void (const sf::object_ref_t &, const sf::turn_record_t &)> deliver)
    {
        auto &objects = host->objects ();
        const auto sealed = objects.try_seal_relocation_aggregate ({committed}).result ().value ();
        ASSERT_EQ (sealed.error, sf::stateful_error_t::none);
        ASSERT_EQ (objects
                     .begin_relocation_boundary (
                       sealed.seal.token, std::move (deliver),
                       {lease->owner_id, static_cast<std::uint64_t> (lease->lease_generation),
                        descriptor.node_routing_id, descriptor.lifecycle_generation})
                     .first,
                   sf::stateful_error_t::none);
        ASSERT_EQ (objects.finalize_relocation_cutover (sealed.seal.token).result ().value (),
                   sf::stateful_error_t::none);
    }

    sf::stateful_error_t ingest (std::uint64_t operation,
                                 const wire::request_source_fence_t &sender,
                                 std::uint64_t object_generation,
                                 std::uint64_t owner_generation)
    {
        return ingest (operation, sender, object_generation, owner_generation, committed);
    }

    // owner is the reference this ingress read before its message is placed.
    sf::stateful_error_t ingest (std::uint64_t operation,
                                 const wire::request_source_fence_t &sender,
                                 std::uint64_t object_generation,
                                 std::uint64_t owner_generation,
                                 const sf::object_ref_t &owner)
    {
        rt::messaging::envelope_header_t header;
        header.kind = rt::messaging::message_kind_t::command;
        header.channel_name = "relocation";
        header.message_name = "Probe";
        std::vector<zlink::message_t> application;
        application.push_back (rt::messaging::envelope_codec_t{}.encode_header (header));
        application.push_back (zlink::message_t::from ("{}"));
        const auto payload = wire::application_payload_t::from_parts (std::move (application));
        const auto owner_lease = static_cast<std::uint64_t> (lease->lease_generation);
        const bool actor = source.kind == sf::object_kind_t::actor;
        std::vector<zlink::message_t> frames;
        if (actor) {
            wire::actor_message_header_t message;
            message.operation = {1, operation};
            message.target = {source.key,
                              object_generation,
                              descriptor.node_routing_id,
                              descriptor.lifecycle_generation,
                              owner_generation,
                              owner_lease};
            frames = fw::test::stateful_route_frames (message, payload);
        } else {
            wire::spot_message_header_t message;
            message.operation = {1, operation};
            message.source_spot_id = "sender";
            message.target = {source.key,
                              object_generation,
                              descriptor.node_routing_id,
                              descriptor.lifecycle_generation,
                              owner_generation,
                              owner_lease};
            frames = fw::test::stateful_route_frames (message, payload);
        }
        auto original = mesh::service_mailbox_record_t::from_parts (
          mesh::service_mailbox_t::application_owner (
            actor ? host_owner_t::actor : host_owner_t::spot, source.key),
          mesh::service_mailbox_domain_t::application, std::move (frames), sender.node_routing_id,
          std::nullopt, sender.node_generation);
        auto node = std::make_shared<fw::mesh_node_descriptor_t> ();
        node->owner_id = "sender-owner";
        node->lease_generation = 8;
        original.source_original = std::shared_ptr<const fw::mesh_node_descriptor_t> (node);
        const auto slot =
          fw::test::publish_stateful_claim (host->transport (), owner, std::move (original));
        return access_t::stateful_dispatch (*host)
          .ingest_claimed (owner, slot,
                           fw::test::retained_ingress_snapshot (host->objects (), owner))
          .result ()
          .value ();
    }

    // The send of an Instance Spot that peer relays with the source's own fence.
    bool relay_instance_send (const wire::request_source_fence_t &peer)
    {
        const std::vector<std::uint8_t> sender{7};
        const auto sender_lease =
          std::get<fw::owner_lease_claimed_t> (
            repository.claim_owner_lease ("sender-owner", 10min).result ().value ())
            .token;
        EXPECT_EQ (repository
                     .update_mesh_node ({.mesh_name = descriptor.mesh_name,
                                         .rid = zlink::routing_id_t::from (sender),
                                         .lifecycle_generation = 2,
                                         .descriptor_revision = 1,
                                         .endpoint = "tcp://127.0.0.1:1",
                                         .state = fw::framework_runtime_state_t::serving,
                                         .security_identity = "test",
                                         .owner_id = sender_lease.owner_id,
                                         .lease_generation = sender_lease.lease_generation},
                                        fw::location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status,
                   fw::location_write_status_t::stored);
        wire::instance_spot_activation_header_t header;
        header.target = {.target_node_routing_id = descriptor.node_routing_id,
                         .target_node_generation = descriptor.lifecycle_generation,
                         .spot_id = source.key,
                         .object_generation = source.object_generation,
                         .authority_owner_generation = source.authority_owner_generation,
                         .owner_id = source_node.owner_id,
                         .owner_lease_generation = source_node.lease_generation,
                         .store_version = "captured"};
        header.source_node_routing_id = sender;
        header.source_node_generation = 2;
        rt::messaging::envelope_header_t envelope;
        envelope.kind = rt::messaging::message_kind_t::command;
        envelope.channel_name = descriptor.mesh_name;
        envelope.message_name = "Probe";
        return access_t::accept_relayed_send (
          *host, header,
          rt::messaging::encode_instance_spot_application (envelope, zlink::message_t::from ("{}")),
          peer.node_routing_id, peer.node_generation);
    }

    using host_owner_t = rt::host::owner_kind_t;
    mesh::service_node_descriptor_t descriptor =
      framework_relocation_seal_fixture::test_descriptor ("target");
    std::shared_ptr<const fw::location_owner_token_t> lease =
      std::make_shared<const fw::location_owner_token_t> (
        fw::location_owner_token_t{"target-owner", 5});
    rt::in_memory_location_repository_t repository;
    rt::live_location_reader_t reader{repository};
    std::shared_ptr<rt::host::public_host_runtime_t> host =
      std::make_shared<rt::host::public_host_runtime_t> (
        rt::host::host_options_t{mesh::raw_mesh_node_options_t{
          .descriptor = descriptor,
          .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
    sf::object_ref_t source, staged, committed;
};

class RelocatedSourceFence : public testing::TestWithParam<case_t>
{
  protected:
    void SetUp () override { GetParam ().change (route); }

    sf::object_ref_t source{sf::object_kind_t::user_spot, "room", 3, 7, "mesh", "source"};
    route_t route;
};

TEST_P (RelocatedSourceFence, ObjectOwnerPlacesOnlyTheMovesRoute)
{
    auto staged = source;
    staged.node_id = "target";
    auto committed = staged;
    committed.authority_owner_generation = 19;
    for (const bool open : {false, true}) {
        SCOPED_TRACE (open);
        sf::stateful_object_runtime_t objects;
        ASSERT_EQ (
          objects.restore_relocation ({.owner = source, .stable_type = "room"}, staged, identity)
            .result ()
            .value (),
          sf::stateful_error_t::none);
        ASSERT_EQ (
          objects.reconcile_relocation_restore_authority (
            staged, committed, identity, sf::retained_relocation_source_t{source, source_node}),
          sf::stateful_error_t::none);
        if (open)
            ASSERT_EQ (objects.commit_relocation_restore (committed, identity),
                       sf::stateful_error_t::none);
        EXPECT_EQ (objects
                     .resolve_route_async (source.kind, source.key, route.object_generation,
                                           route.owner_generation, route.sender)
                     .result ()
                     .value (),
                   GetParam ().accepted ? std::optional{committed} : std::nullopt);
        // The ingress read its owner before the commit replaced the generation.
        sf::ingress_route_t ingress{route.object_generation, route.owner_generation, &route.sender,
                                    std::nullopt};
        const auto place = [&] (const sf::object_ref_t &owner,
                                const sf::relocation_restore_identity_t *temporary) {
            ingress.accepted_owner.reset ();
            return objects
              .enqueue_admitted (
                owner,
                [] (const sf::relocation_seal_binding_t *) {
                    sf::stateful_object_runtime_t::admitted_turn_t turn;
                    turn.turn.sequence = 1;
                    return turn;
                },
                false, nullptr, temporary, &ingress)
              .result ()
              .value ()
              .error;
        };
        const auto expected = GetParam ().accepted ? sf::stateful_error_t::none
                                                   : sf::stateful_error_t::generation_stale;
        const auto accepted_owner = GetParam ().accepted ? std::optional{committed} : std::nullopt;
        std::size_t pending = GetParam ().accepted ? 1 : 0;
        EXPECT_EQ (place (staged, nullptr), expected);
        EXPECT_EQ (ingress.accepted_owner, accepted_owner);
        EXPECT_EQ (objects.pending (committed, sf::turn_domain_t::application), pending);
        // A record of the move's own attempt belongs to the object while it is restored. After
        // that the route decides, unless the attempt already names the object's reference.
        EXPECT_EQ (place (staged, &identity), open ? expected : sf::stateful_error_t::none);
        EXPECT_EQ (ingress.accepted_owner, accepted_owner);
        EXPECT_EQ (place (committed, &identity), sf::stateful_error_t::none);
        pending += GetParam ().accepted || !open ? 2 : 1;
        EXPECT_EQ (objects.pending (committed, sf::turn_domain_t::application), pending);
    }
}

// The object's next move has handed it to another node. What the first source relays then follows
// the object with the reference this node had, and nothing else does.
TEST_P (RelocatedSourceFence, NextMoveForwardsOnlyTheMovesRoute)
{
    for (const auto kind : {sf::object_kind_t::user_spot, sf::object_kind_t::actor}) {
        SCOPED_TRACE (static_cast<int> (kind));
        moved_target_t target (kind);
        ASSERT_NO_FATAL_FAILURE (target.restore ());
        std::vector<sf::object_ref_t> forwarded;
        ASSERT_NO_FATAL_FAILURE (target.move_on (
          [&] (const auto &owner, const sf::turn_record_t &) { forwarded.push_back (owner); }));
        const auto result =
          target.ingest (1, route.sender, route.object_generation, route.owner_generation);
        EXPECT_EQ (result == sf::stateful_error_t::none, GetParam ().accepted);
        EXPECT_EQ (forwarded, GetParam ().accepted ? std::vector<sf::object_ref_t>{target.committed}
                                                   : std::vector<sf::object_ref_t>{});
    }
}

INSTANTIATE_TEST_SUITE_P (Conditions,
                          RelocatedSourceFence,
                          testing::ValuesIn (cases),
                          [] (const auto &info) { return std::string (info.param.name); });

// The object has the committed number while the relocation attempt still names the staged one.
TEST (RelocatedSourceEvidence, ActorIngressAcceptsItsSourceBeforeTheAttemptIsUpdated)
{
    auto other = source_node;
    other.node_routing_id = {9};
    const std::vector<std::tuple<wire::request_source_fence_t, std::uint64_t, sf::stateful_error_t>>
      routes{{source_node, 7, sf::stateful_error_t::none},
             {other, 7, sf::stateful_error_t::conflict},
             {source_node, 6, sf::stateful_error_t::conflict}};
    for (const auto &[sender, owner_generation, expected] : routes) {
        SCOPED_TRACE (testing::Message () << static_cast<int> (sender.node_routing_id.front ())
                                          << "/" << owner_generation);
        moved_target_t target (sf::object_kind_t::actor);
        target.stage_attempt ();
        ASSERT_NO_FATAL_FAILURE (target.restore ());
        EXPECT_EQ (target.ingest (1, sender, 3, owner_generation), expected);
        EXPECT_EQ (
          target.host->objects ().pending (target.committed, sf::turn_domain_t::application),
          expected == sf::stateful_error_t::none ? 1u : 0u);
    }
}

TEST (RelocatedSourceEvidence, InstanceRelayAcceptsItsSourceBeforeTheAttemptIsUpdated)
{
    moved_target_t target (sf::object_kind_t::instance_spot);
    std::vector<sf::object_ref_t> notified;
    target.host->configure_relocation_gate (
      [&] (const sf::object_ref_t &owner) {
          notified.push_back (owner);
          using gate_t = std::shared_ptr<rt::serial_execution_queue_t>;
          return fw::task_t<gate_t> (fw::result_t<gate_t>::success (nullptr));
      },
      {}, [] (const auto &, const auto &, auto, auto) {});
    target.stage_attempt ();
    ASSERT_NO_FATAL_FAILURE (target.restore ());
    EXPECT_TRUE (target.relay_instance_send (source_node));
    EXPECT_EQ (target.host->objects ().pending (target.committed, sf::turn_domain_t::application),
               1u);
    // An open object is told that it has work.
    EXPECT_EQ (notified, std::vector<sf::object_ref_t>{target.committed});
}

// The next move compares each unstarted record with the reference it moves.
TEST (RelocatedSourceEvidence, AcceptedRecordMovesOnWithTheObjectsOwnGeneration)
{
    for (const auto &[kind, wire_kind] :
         {std::pair{sf::object_kind_t::user_spot, wire::relocation_object_kind_t::user_spot},
          std::pair{sf::object_kind_t::actor, wire::relocation_object_kind_t::actor},
          std::pair{sf::object_kind_t::instance_spot,
                    wire::relocation_object_kind_t::instance_spot}}) {
        SCOPED_TRACE (static_cast<int> (kind));
        moved_target_t target (kind);
        ASSERT_NO_FATAL_FAILURE (target.restore ());
        if (kind == sf::object_kind_t::instance_spot) {
            target.stage_attempt ();
            ASSERT_TRUE (target.relay_instance_send (source_node));
        } else {
            // This ingress read the staged reference before the commit replaced it.
            ASSERT_EQ (target.ingest (1, source_node, 3, 7, target.staged),
                       sf::stateful_error_t::none);
        }
        const auto sealed = target.host->objects ()
                              .try_seal_relocation_aggregate ({target.committed})
                              .result ()
                              .value ();
        ASSERT_EQ (sealed.error, sf::stateful_error_t::none);
        const auto &saved = sealed.seal.participants.front ().pending_application;
        ASSERT_EQ (saved.size (), 1u);
        ASSERT_TRUE (saved.front ().frozen_record);
        EXPECT_TRUE (sf::frozen_matches_relocation_participant (
          saved.front ().frozen_record->record,
          {wire_kind, "type", target.source.key, target.committed.object_generation,
           target.committed.authority_owner_generation}));
    }
}

TEST (RelocatedSourceEvidence, EndsWhenTheTargetAbandonsOrClosesTheObject)
{
    {
        moved_target_t target (sf::object_kind_t::user_spot);
        ASSERT_NO_FATAL_FAILURE (target.adopt ());
        EXPECT_EQ (target.resolve (7, source_node), target.committed);
        ASSERT_EQ (target.host->objects ()
                     .abort_relocation_restore_async (target.committed, identity)
                     .result ()
                     .value (),
                   sf::stateful_error_t::none);
        EXPECT_FALSE (target.resolve (7, source_node));
        EXPECT_NE (target.ingest (1, source_node, 3, 7), sf::stateful_error_t::none);
    }
    {
        moved_target_t target (sf::object_kind_t::user_spot);
        ASSERT_NO_FATAL_FAILURE (target.restore ());
        EXPECT_EQ (target.resolve (7, source_node), target.committed);
        ASSERT_EQ (target.host->objects ().close_spot (target.committed),
                   (std::pair{sf::stateful_error_t::none, true}));
        EXPECT_FALSE (target.resolve (7, source_node));
        EXPECT_NE (target.ingest (1, source_node, 3, 7), sf::stateful_error_t::none);
    }
}
} // namespace
