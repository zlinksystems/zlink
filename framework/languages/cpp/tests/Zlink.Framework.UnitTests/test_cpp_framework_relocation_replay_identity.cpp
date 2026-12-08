/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/runtime_failure_fixture.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"

#include <gtest/gtest.h>

namespace
{
namespace mesh = zlink::framework::runtime::mesh;
namespace stateful = zlink::framework::runtime::stateful;
using zlink::framework::runtime::protocol::relocation_object_kind_t;
using zlink::framework::test::runtime_failure_options;

TEST (RelocationReplayIdentity, TargetLookupUsesTheFieldsOfItsWireKind)
{
    mesh::raw_mesh_node_owner_t transport (runtime_failure_options (mesh::raw_mesh_node_options_t{
      .descriptor = {
        "mesh", {'t'}, 1, 1, "tcp://127.0.0.1:0", {}, mesh::service_node_state_t::preparing}}));
    stateful::raw_relocation_replay_coordinator_t replay (transport);

    for (const auto kind : {relocation_object_kind_t::actor, relocation_object_kind_t::user_spot,
                            relocation_object_kind_t::instance_spot}) {
        SCOPED_TRACE (static_cast<int> (kind));
        stateful::raw_relocation_target_registration_t registration{
          {1, 2},
          1,
          {"source-owner", 11, {'s'}, 7, "store-version"},
          {'s'},
          7,
          {kind, "Room", "room", 17, 19},
          [] (const auto &) { return true; },
          {}};
        auto distinct = registration.object;
        auto equivalent = registration.object;
        if (kind == relocation_object_kind_t::instance_spot) {
            distinct.stable_type = "OtherRoom";
            equivalent.expected_authority_owner_generation = 0;
            auto invalid = registration;
            invalid.object = equivalent;
            EXPECT_FALSE (replay.register_target (invalid));
        } else {
            ++distinct.expected_authority_owner_generation;
            equivalent.stable_type = "OtherRoom";
        }
        ASSERT_TRUE (replay.register_target (registration));
        EXPECT_FALSE (replay.unregister_target (registration.relocation,
                                                registration.target_attempt_generation, distinct));
        EXPECT_TRUE (replay.unregister_target (registration.relocation,
                                               registration.target_attempt_generation, equivalent));
    }
}
} // namespace
