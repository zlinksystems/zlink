/* SPDX-License-Identifier: Elastic-2.0 */

// Location §7.3 and relocation flow §4.4: the two owners of a relocated object's generation
// accept the generation its source had only from that source, for that object, in the Message
// Follow period. Each case changes one condition of an accepted route.

#include "../support/public_host_runtime_test_access.hpp"
#include "../support/relocation_seal_execution_fixture.hpp"
#include "../support/stateful_ingress_fixture.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace
{
namespace fw = zlink::framework;
namespace rt = fw::runtime;
namespace host = rt::host;
namespace sf = rt::stateful;
namespace mesh = rt::mesh;
namespace wire = rt::protocol;
using namespace std::chrono_literals;
using access_t = host::public_host_runtime_test_access_t;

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

TEST_P (RelocatedSourceFence, SpotOwnerAdmitsOnlyTheMovesRoute)
{
    fw::detail::spot_context_state_t state;
    state.spot_id = "room";
    state.object_generation = 3;
    state.authority_owner_generation = 19;
    const fw::location_owner_token_t lease{"target-owner", 31};
    const wire::spot_route_fence_t target{"room", route.object_generation, {},
                                          3,      route.owner_generation,  31};
    // A Spot that no move brought here knows its own number only.
    EXPECT_EQ (state.accepts_route_fence (target, lease, &route.sender),
               route.owner_generation == 19);
    state.relocated_source = evidence ();
    EXPECT_EQ (state.accepts_route_fence (target, lease, &route.sender), GetParam ().accepted);
    EXPECT_EQ (state.accepts_route_fence (target, lease), route.owner_generation == 19);
    auto other_lease = target;
    ++other_lease.owner_lease_generation;
    EXPECT_FALSE (state.accepts_route_fence (other_lease, lease, &route.sender));
    EXPECT_FALSE (state.accepts_route_fence (target, std::nullopt, &route.sender));
}

INSTANTIATE_TEST_SUITE_P (Conditions,
                          RelocatedSourceFence,
                          testing::ValuesIn (cases),
                          [] (const auto &info) { return std::string (info.param.name); });

// The object keeps no evidence once its next move has handed it to another node.
TEST (RelocatedSourceEvidence, EndsWithTheNextMove)
{
    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = framework_relocation_seal_fixture::test_descriptor ("target"),
        .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
    target->configure_stateful_dispatch (
      [] (const auto &) -> fw::task_t<std::optional<sf::accepted_record_authority_t>> {
          co_return std::nullopt;
      });
    const sf::object_ref_t source{sf::object_kind_t::user_spot, "room", 3, 7, "mesh", "source"};
    auto staged = source;
    staged.node_id = "target";
    auto committed = staged;
    committed.authority_owner_generation = 19;
    auto &objects = target->objects ();
    ASSERT_EQ (
      objects.restore_relocation ({.owner = source, .stable_type = "room"}, staged, identity)
        .result ()
        .value (),
      sf::stateful_error_t::none);
    ASSERT_EQ (
      objects.reconcile_relocation_restore_authority (
        staged, committed, identity,
        sf::relocated_source_t{{source, source_node}, std::chrono::steady_clock::now () + 1h}),
      sf::stateful_error_t::none);
    ASSERT_EQ (objects.commit_relocation_restore (committed, identity), sf::stateful_error_t::none);
    EXPECT_TRUE (objects.relocated_source (committed));

    const auto sealed = objects.try_seal_relocation_aggregate ({committed}).result ().value ();
    ASSERT_EQ (sealed.error, sf::stateful_error_t::none);
    ASSERT_EQ (objects.begin_relocation_boundary (sealed.seal.token).first,
               sf::stateful_error_t::none);
    ASSERT_EQ (objects.finalize_relocation_cutover (sealed.seal.token).result ().value (),
               sf::stateful_error_t::none);
    EXPECT_FALSE (objects.relocated_source (committed));
    target->close ();
}

// The object has the committed number while the relocation attempt still names the staged one.
TEST (RelocatedSourceEvidence, ActorIngressAcceptsItsSourceBeforeTheAttemptIsUpdated)
{
    auto descriptor = framework_relocation_seal_fixture::test_descriptor ("target");
    rt::in_memory_location_repository_t repository;
    rt::live_location_reader_t reader (repository);
    const auto lease = std::make_shared<const fw::location_owner_token_t> (
      fw::location_owner_token_t{"target-owner", 5});
    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor,
        .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
    target->configure_stateful_dispatch ([lease] { return lease; }, &reader);
    const sf::object_ref_t source{sf::object_kind_t::actor, "member", 3, 7,
                                  descriptor.mesh_name,     "source"};
    auto staged = source;
    staged.node_id = "target";
    auto committed = staged;
    committed.authority_owner_generation = 19;
    auto &objects = target->objects ();
    ASSERT_EQ (
      objects.restore_relocation ({.owner = source, .stable_type = "member"}, staged, identity)
        .result ()
        .value (),
      sf::stateful_error_t::none);
    const auto source_rid = zlink::routing_id_t::from ("source").to_bytes ();
    wire::relocation_prepare_t prepare;
    prepare.source_node_routing_id = source_rid;
    prepare.source_node_generation = 1;
    prepare.target = {descriptor.node_routing_id, descriptor.lifecycle_generation, lease->owner_id,
                      static_cast<std::uint64_t> (lease->lease_generation)};
    access_t::stage_relay (*target, prepare, source, staged, identity);
    ASSERT_EQ (objects.reconcile_relocation_restore_authority (
                 staged, committed, identity,
                 sf::relocated_source_t{{source, {"source-owner", 8, source_rid, 1}},
                                        std::chrono::steady_clock::now () + 1h}),
               sf::stateful_error_t::none);

    const auto ingest = [&] (std::uint64_t operation, const char *sender, std::uint64_t number) {
        rt::messaging::envelope_header_t header;
        header.kind = rt::messaging::message_kind_t::command;
        header.channel_name = "relocation";
        header.message_name = "Probe";
        std::vector<zlink::message_t> application;
        application.push_back (rt::messaging::envelope_codec_t{}.encode_header (header));
        application.push_back (zlink::message_t::from ("{}"));
        auto original = mesh::service_mailbox_record_t::from_parts (
          mesh::service_mailbox_t::application_owner (host::owner_kind_t::actor, committed.key),
          mesh::service_mailbox_domain_t::application,
          fw::test::stateful_route_frames (
            wire::actor_message_header_t{{1, operation},
                                         0,
                                         std::nullopt,
                                         {},
                                         {committed.key, committed.object_generation,
                                          descriptor.node_routing_id,
                                          descriptor.lifecycle_generation, number,
                                          static_cast<std::uint64_t> (lease->lease_generation)}},
            wire::application_payload_t::from_parts (std::move (application))),
          zlink::routing_id_t::from (sender).to_bytes (), std::nullopt, 1);
        auto node = std::make_shared<fw::mesh_node_descriptor_t> ();
        node->owner_id = std::string (sender) + "-owner";
        node->lease_generation = 8;
        original.source_original = std::shared_ptr<const fw::mesh_node_descriptor_t> (node);
        const auto slot =
          fw::test::publish_stateful_claim (target->transport (), committed, std::move (original));
        return access_t::stateful_dispatch (*target)
          .ingest_claimed (committed, slot, std::nullopt)
          .result ()
          .value ();
    };
    EXPECT_EQ (ingest (1, "source", 7), sf::stateful_error_t::none);
    EXPECT_EQ (ingest (2, "other", 7), sf::stateful_error_t::conflict);
    EXPECT_EQ (ingest (3, "source", 6), sf::stateful_error_t::conflict);
    EXPECT_EQ (objects.pending (committed, sf::turn_domain_t::application), 1u);
}
} // namespace
