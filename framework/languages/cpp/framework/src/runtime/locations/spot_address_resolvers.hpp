/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>
#include <zlink/framework/contracts/actors/actor.hpp>
#include <zlink/framework/contracts/locations/values.hpp>
#include <runtime/locations/location_repository_values.hpp>
#include <runtime/locations/actor_authority_payload.hpp>

#include "runtime/protocol/operation_reply.hpp"

#include <cstdint>
#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace zlink::framework::runtime
{

inline constexpr auto creation_authority_poll_interval = std::chrono::milliseconds (10);

/* Internal resolved address. Public direct messaging accepts only a global
 * SpotId; lifecycle and relocation code may retain this exact owner snapshot. */
struct spot_address_t
{
    std::string mesh_name;
    zlink::routing_id_t node_rid = zlink::routing_id_t::from (std::uint32_t{0});
    std::string spot_id;
    std::uint64_t spot_generation = 0;
    std::string store_version;
    std::uint64_t object_generation = 0;
    std::uint64_t authority_owner_generation = 0;
    location_owner_token_t owner;
    std::uint64_t node_generation = 0;
    // The type of the authority record. Without an authority fence, the address is the stored
    // record of an ID that has no Ready owner. Shared, because each message copies the address.
    std::shared_ptr<const std::string> stable_type;
    user_spot_authority_state_t authority_state = user_spot_authority_state_t::ready;
    // The kind of the authority record. An address that no record gave has none.
    std::optional<placement_object_kind_t> object_kind;
};

class spot_address_resolver_t
{
  public:
    virtual ~spot_address_resolver_t () = default;
    virtual task_t<std::optional<spot_address_t>> resolve_spot_address (std::string mesh_name,
                                                                        std::string spot_id) = 0;
    virtual task_t<std::optional<spot_address_t>>
    resolve_spot_address (std::string mesh_name, std::string spot_id, bool /* instance_intent */)
    {
        return resolve_spot_address (std::move (mesh_name), std::move (spot_id));
    }
    virtual void invalidate_spot_address (std::string_view spot_id) = 0;
    virtual bool invalidate_spot_address_if_matches (std::string_view spot_id,
                                                     const spot_address_t &expected)
    {
        (void) spot_id;
        (void) expected;
        return false;
    }
    virtual void invalidate_all_routes_after_store_recovery () = 0;
};

// Routing §2.2: only framework stale-route results invalidate the next call.
inline void invalidate_stale_spot_route (spot_address_resolver_t &resolver,
                                         std::string_view target,
                                         const framework_exception_t *error)
{
    if (error
        && (error->kind () == framework_error_kind_t::not_found
            || error->kind () == framework_error_kind_t::unavailable
            || detail::failure_code (*error)
                 == static_cast<std::uint32_t> (
                   protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE))
        && detail::error_origin (*error) != detail::error_origin_t::application)
        resolver.invalidate_spot_address (target);
}

class actor_address_resolver_t
{
  public:
    virtual ~actor_address_resolver_t () = default;
    virtual task_t<std::optional<spot_address_t>> resolve_actor_address (std::string actor_id) = 0;
    virtual task_t<std::optional<spot_address_t>>
    resolve_actor_session_binding_address (actor_ref_t actor) = 0;
    virtual void invalidate_actor_address (std::string_view actor_id) { (void) actor_id; }
    virtual bool invalidate_actor_address_if_matches (std::string_view actor_id,
                                                      const spot_address_t &expected)
    {
        (void) actor_id;
        (void) expected;
        return false;
    }
    virtual task_t<bool> invalidate_actor_address_if_matches_async (std::string actor_id,
                                                                    spot_address_t expected)
    {
        return task_t<bool> (
          result_t<bool>::success (invalidate_actor_address_if_matches (actor_id, expected)));
    }
};

} // namespace zlink::framework::runtime
