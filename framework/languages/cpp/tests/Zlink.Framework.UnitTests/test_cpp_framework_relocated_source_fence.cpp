/* SPDX-License-Identifier: Elastic-2.0 */

// Location §7.3 and relocation flow §4.4: the owner of a relocated object's generation accepts
// the generation its source had only from that source, for that object, in the Message Follow
// period, before and after the object's next move. Each case changes one condition of an
// accepted route.

#include "../support/public_host_runtime_test_access.hpp"
#include "../support/relocation_seal_execution_fixture.hpp"
#include "../support/stateful_ingress_fixture.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/messaging/envelope_codec.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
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
    std::chrono::steady_clock::duration period = 1h;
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
  {"PeriodEnded", [] (route_t &route) { route.period = -1ms; }, false},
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

    void restore (sf::relocated_source_t evidence)
    {
        auto &objects = host->objects ();
        ASSERT_EQ (
          objects.restore_relocation ({.owner = source, .stable_type = "type"}, staged, identity)
            .result ()
            .value (),
          sf::stateful_error_t::none);
        ASSERT_EQ (objects.reconcile_relocation_restore_authority (staged, committed, identity,
                                                                   std::move (evidence)),
                   sf::stateful_error_t::none);
        ASSERT_EQ (objects.commit_relocation_restore (committed, identity),
                   sf::stateful_error_t::none);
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
          fw::test::publish_stateful_claim (host->transport (), committed, std::move (original));
        return access_t::stateful_dispatch (*host)
          .ingest_claimed (committed, slot,
                           fw::test::retained_ingress_snapshot (host->objects (), committed))
          .result ()
          .value ();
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

    sf::relocated_source_t evidence () const
    {
        return {{source, source_node}, std::chrono::steady_clock::now () + route.period};
    }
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
          objects.reconcile_relocation_restore_authority (staged, committed, identity, evidence ()),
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
        const auto placed = objects
                              .enqueue_admitted (
                                staged,
                                [] (const sf::relocation_seal_binding_t *) {
                                    sf::stateful_object_runtime_t::admitted_turn_t turn;
                                    turn.turn.sequence = 1;
                                    return turn;
                                },
                                false, nullptr, nullptr, &ingress)
                              .result ()
                              .value ();
        EXPECT_EQ (placed.error, GetParam ().accepted ? sf::stateful_error_t::none
                                                      : sf::stateful_error_t::generation_stale);
        EXPECT_EQ (objects.pending (committed, sf::turn_domain_t::application),
                   GetParam ().accepted ? 1u : 0u);
        EXPECT_EQ (ingress.accepted_owner,
                   GetParam ().accepted ? std::optional{committed} : std::nullopt);
    }
}

// The object's next move has handed it to another node. What the first source relays then follows
// the object with the reference this node had, and nothing else does.
TEST_P (RelocatedSourceFence, NextMoveForwardsOnlyTheMovesRoute)
{
    for (const auto kind : {sf::object_kind_t::user_spot, sf::object_kind_t::actor}) {
        SCOPED_TRACE (static_cast<int> (kind));
        moved_target_t target (kind);
        source = target.source;
        ASSERT_NO_FATAL_FAILURE (target.restore (evidence ()));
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
        wire::relocation_prepare_t prepare;
        prepare.source_node_routing_id = source_node.node_routing_id;
        prepare.source_node_generation = source_node.node_generation;
        prepare.target = {target.descriptor.node_routing_id, target.descriptor.lifecycle_generation,
                          target.lease->owner_id,
                          static_cast<std::uint64_t> (target.lease->lease_generation)};
        access_t::stage_relay (*target.host, prepare, target.source, target.staged, identity);
        ASSERT_NO_FATAL_FAILURE (
          target.restore ({{target.source, source_node}, std::chrono::steady_clock::now () + 1h}));
        EXPECT_EQ (target.ingest (1, sender, 3, owner_generation), expected);
        EXPECT_EQ (
          target.host->objects ().pending (target.committed, sf::turn_domain_t::application),
          expected == sf::stateful_error_t::none ? 1u : 0u);
    }
}
} // namespace
