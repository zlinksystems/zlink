/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <gtest/gtest.h>
#include <zlink/framework.hpp>
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/target_reservation.hpp"
#include "runtime/stateful/public_host_runtime_authority_shared.hpp"

namespace zlink::framework::test::target_reservation
{
using namespace std::chrono_literals;
using namespace zlink::framework;
using namespace zlink::framework::runtime;

inline location_owner_token_t make_owner (std::string id = "owner-1", std::int64_t gen = 1)
{
    return {std::move (id), gen};
}

inline object_creation_key_t actor_key (std::string id = "actor-1")
{
    return {placement_object_kind_t::actor, std::move (id)};
}

inline authority_snapshot_t make_creating_snapshot (const std::string &actor_id,
                                                    const std::string &reservation_id,
                                                    const std::string &store_version = "v1",
                                                    std::uint64_t obj_gen = 1,
                                                    std::uint64_t owner_gen = 1,
                                                    location_owner_token_t owner = make_owner ())
{
    authority_snapshot_t snap;
    snap.store_version = store_version;
    snap.object_generation = obj_gen;
    snap.authority_owner_generation = owner_gen;
    snap.owner = owner;
    snap.allocation.object_kind = placement_object_kind_t::actor;
    snap.allocation.state = placement_allocation_state_t::reserved;
    snap.allocation.stable_type = "player";
    snap.allocation.target = {"mesh", node_rid_t::from_string ("node-1"), 7, owner};
    snap.allocation.capacity_bundle = {.actor_slots = 1};
    snap.pending_creation = pending_object_creation_t{reservation_id};
    (void) actor_id;
    return snap;
}

inline object_reserve_request_t make_reserve_request (const std::string &actor_id = "actor-1",
                                                      location_owner_token_t owner = make_owner ())
{
    object_reserve_request_t req;
    req.key = actor_key (actor_id);
    req.intent = {.stable_type = "player"};
    req.target = {"mesh", node_rid_t::from_string ("node-1"), 7, owner};
    req.capacity_bundle = {.actor_slots = 1};
    return req;
}

inline creation_operation_identity_t make_operation (std::uint64_t low = 42)
{
    return {node_rid_t::from_string ("source-1"), 3, {1, low}};
}

inline task_t<void> completed_void ()
{
    co_return;
}

class recording_location_store_t final : public location_store_t
{
  public:
    explicit recording_location_store_t (std::shared_ptr<location_store_t> inner) :
        _inner (std::move (inner))
    {
    }

    task_t<store_read_result_t> read (store_key_t key) override
    {
        read_keys.push_back (key.value);
        return _inner->read (std::move (key));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        last_write_conditions = request.conditions;
        if (auto hook = std::exchange (before_write, std::function<void ()>{}))
            hook ();
        for (const auto &mutation : request.mutations) {
            if (const auto *put = std::get_if<store_put_t> (&mutation)) {
                if (put->key.value.starts_with (std::string ("creation-request") + '\0'))
                    saw_creation_request_write = true;
                if (put->key.value.starts_with (std::string ("creation-terminal") + '\0'))
                    saw_creation_terminal_write = true;
            }
        }
        return _inner->write (std::move (request));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return _inner->scan (std::move (request));
    }

    std::vector<std::string> read_keys;
    std::function<void ()> before_write;
    std::vector<store_condition_t> last_write_conditions;
    bool saw_creation_request_write = false;
    bool saw_creation_terminal_write = false;

  private:
    std::shared_ptr<location_store_t> _inner;
};

inline mesh_node_descriptor_t
make_node_descriptor (const location_owner_token_t &owner,
                      const std::string &rid_text = "node-1",
                      placement_object_kind_t kind = placement_object_kind_t::user_spot,
                      const std::string &stable_type = "room")
{
    mesh_node_descriptor_t desc;
    desc.mesh_name = "mesh";
    desc.rid = zlink::routing_id_t::from (rid_text);
    desc.lifecycle_generation = 1;
    desc.descriptor_revision = 1;
    desc.endpoint = "tcp://127.0.0.1:1";
    desc.application_version = 1;
    desc.object_capabilities.push_back ({.object_kind = kind,
                                         .stable_type = stable_type,
                                         .policy = maintenance_policy_kind_t::recreate});
    desc.object_role = object_role_t::server;
    desc.capacity.actors = {.limit = 16};
    desc.capacity.spots = {.limit = 16};
    if (kind == placement_object_kind_t::user_spot
        || kind == placement_object_kind_t::instance_spot)
        desc.capacity.spot_types.push_back ({kind, stable_type, {0, 0, 16}});
    desc.state = framework_runtime_state_t::serving;
    desc.security_identity = "test";
    desc.owner_id = owner.owner_id;
    desc.lease_generation = owner.lease_generation;
    return desc;
}

inline std::vector<std::byte> make_user_spot_payload (user_spot_authority_state_t state,
                                                      const std::string &spot_id,
                                                      const location_owner_token_t &owner)
{
    return encode_user_spot_authority_payload (
      {.state = state,
       .stable_type = "room",
       .spot_id = spot_id,
       .owner_id = owner.owner_id,
       .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
       .mesh_name = "mesh",
       .node_rid = node_rid_t::from_string ("node-1"),
       .node_generation = 1});
}

class TargetReservationCleanup : public ::testing::Test
{
  protected:
    void check_cleanup (bool before_abort,
                        bool reply = false,
                        bool close_host = false,
                        bool renew_during_read = false);
};
} // namespace zlink::framework::test::target_reservation
