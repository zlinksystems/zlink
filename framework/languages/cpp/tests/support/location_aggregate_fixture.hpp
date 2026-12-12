/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_repository.hpp"
#include <nlohmann/json.hpp>
#include "opaque_store_creation_fixture.hpp"
#include "opaque_store_record_fixture.hpp"
#include "spot_authority_fixture.hpp"

namespace zlink::framework::test
{
using namespace std::chrono_literals;

class location_aggregate_fixture_t : public testing::Test
{
  protected:
    object_creation_target_t publish (location_repository_t &repository, const std::string &node)
    {
        const auto claim = repository.claim_owner_lease (node, 30s).result ().value ();
        const auto token = std::get<owner_lease_claimed_t> (claim).token;
        mesh_node_descriptor_t descriptor;
        descriptor.mesh_name = "inventory";
        descriptor.rid = zlink::routing_id_t::from (node);
        descriptor.lifecycle_generation = 1;
        descriptor.descriptor_revision = 1;
        descriptor.endpoint = "tcp://127.0.0.1:7001";
        descriptor.owner_id = token.owner_id;
        descriptor.lease_generation = token.lease_generation;
        descriptor.object_role = object_role_t::server;
        descriptor.state = framework_runtime_state_t::serving;
        descriptor.activation_concurrency.limit = 2;
        descriptor.security_identity = "inventory";
        descriptor.object_capabilities = {
          {placement_object_kind_t::actor, "player", maintenance_policy_kind_t::recreate, false, 0},
          {placement_object_kind_t::user_spot, "room", maintenance_policy_kind_t::snapshot, true,
           8}};
        descriptor.capacity.actors.limit = 2;
        descriptor.capacity.spots.limit = 1;
        descriptor.capacity.spot_types.push_back (
          {placement_object_kind_t::user_spot, "room", {0, 0, 1}});
        EXPECT_EQ (repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status,
                   location_write_status_t::stored);
        return {descriptor.mesh_name, node_rid_t::from_string (node), 1, token};
    }

    static std::vector<std::byte> ready_payload (
      const object_creation_key_t &key, const object_creation_target_t &placement)
    {
        if (key.kind == placement_object_kind_t::user_spot)
            return spot_authority_fixture (key, "room", placement, false);
        return runtime::encode_actor_authority_payload ({
          .stable_type = "player",
          .actor_id = key.global_id,
          .current_spot_id = "entry",
          .current_spot_generation = placement.node_lifecycle_generation,
          .current_spot_kind = runtime::actor_authority_spot_kind_t::entry,
          .owner_id = placement.owner.owner_id,
          .owner_lease_generation = static_cast<std::uint64_t> (placement.owner.lease_generation),
          .mesh_name = placement.mesh_name,
          .node_rid = placement.node_rid,
          .node_generation = placement.node_lifecycle_generation});
    }

    aggregate_prepare_request_t make_request (location_repository_t &repository)
    {
        source = publish (repository, "source");
        target = publish (repository, "target");
        aggregate_prepare_request_t request;
        request.aggregate_id.value[6] = std::byte{0x40};
        request.aggregate_id.value[8] = std::byte{0x80};
        request.aggregate_id.value[15] = std::byte{0x35};
        request.aggregate_generation = 1;
        request.target_descriptor = {target.mesh_name, zlink::routing_id_t::from ("target")};
        request.target_descriptor_lifecycle_generation = target.node_lifecycle_generation;
        request.target_owner = target.owner;
        request.capacity_bundle = {
          2, 1, spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "room", 1}};
        for (const auto &id : {"actor-a", "actor-b", "spot"}) {
            const bool spot = std::string_view (id) == "spot";
            object_reserve_request_t reserve;
            reserve.key = {
              spot ? placement_object_kind_t::user_spot : placement_object_kind_t::actor, id};
            reserve.intent.stable_type = spot ? "room" : "player";
            reserve.target = source;
            reserve.capacity_bundle =
              spot ? placement_capacity_bundle_t{0, 1, request.capacity_bundle.spot_type}
                   : placement_capacity_bundle_t{1, 0, {}};
            if (spot)
                reserve.creating_payload = spot_authority_fixture (reserve, true);
            const auto reserved = repository.reserve (reserve).result ().value ();
            const auto fence = std::get<object_reserved_t> (reserved).fence;
            const auto result =
              repository.commit ({reserve.key, fence, ready_payload (reserve.key, source)})
                .result ()
                .value ();
            const auto snapshot = std::get<object_committed_t> (result).ready;
            request.participants.push_back (
              {spot ? runtime::spot_authority_key (id) : runtime::actor_authority_key (id),
               snapshot.store_version,
               authority_generation_transition_t::new_owner,
               ready_payload (reserve.key, target),
               {}});
        }
        return request;
    }

    authority_snapshot_t current (location_repository_t &repository, const authority_key_t &key)
    {
        return std::get<authority_snapshot_t> (repository.read_authority (key).result ().value ());
    }

    object_creation_target_t source;
    object_creation_target_t target;
};
} // namespace zlink::framework::test
