/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include <algorithm>
#include <map>

namespace zlink::framework::runtime
{

enum class provider_location_repository_t::stale_authority_reclaim_result_t
{
    owner_live,
    reclaimed,
    conflict,
    recovery_required
};

enum class provider_location_repository_t::generation_kind_t
{
    object,
    owner
};

struct provider_location_repository_t::stored_target_t
{
    store_key_t key;
    std::string provider_version;
    bool owner_present;
    mesh_node_descriptor_t descriptor;
};

struct provider_location_repository_t::stored_aggregate_t
{
    store_key_t key;
    store_version_t version;
    json_t record;
};

struct provider_location_repository_t::resolved_authority_t
{
    authority_snapshot_t snapshot;
    std::optional<stored_aggregate_t> participation;
    std::optional<actor_authority_payload_t> actor;
};

class provider_location_repository_t::capacity_changes_t
{
  public:
    void change (const object_creation_target_t &target,
                 const placement_capacity_bundle_t &bundle,
                 std::int64_t pending,
                 std::int64_t active)
    {
        for_each_dimension (bundle, [&] (std::string_view dimension, std::uint32_t slots) {
            add (target, dimension, slots, pending, active, 0);
        });
    }

    bool reserve (const object_creation_target_t &target,
                  const placement_capacity_bundle_t &bundle,
                  const mesh_node_descriptor_t &descriptor)
    {
        std::int32_t spot_type_limit = 0;
        if (bundle.spot_type) {
            const auto &type = *bundle.spot_type;
            const auto &types = descriptor.capacity.spot_types;
            const auto entry = std::find_if (types.begin (), types.end (), [&] (const auto &item) {
                return item.object_kind == type.object_kind && item.stable_type == type.stable_type;
            });
            if (entry == types.end ())
                return false;
            spot_type_limit = entry->usage.limit;
        }
        for_each_dimension (bundle, [&] (std::string_view dimension, std::uint32_t slots) {
            const auto limit = [&] {
                if (dimension == "actors")
                    return descriptor.capacity.actors.limit;
                if (dimension == "spots")
                    return descriptor.capacity.spots.limit;
                return spot_type_limit;
            }();
            add (target, dimension, slots, 1, 0, limit);
        });
        return true;
    }

    bool limited () const { return !limits.empty (); }

    void append_to (store_write_request_t &request) const
    {
        request.conditions.insert (request.conditions.end (), limits.begin (), limits.end ());
        for (const auto &[key, delta] : deltas)
            if (delta != 0)
                request.mutations.push_back (store_add_t{{key}, delta});
    }

    store_write_request_t recheck () const { return {limits, {}}; }

  private:
    template <typename Visit>
    static void for_each_dimension (const placement_capacity_bundle_t &bundle, Visit visit)
    {
        if (bundle.actor_slots != 0)
            visit ("actors", bundle.actor_slots);
        if (bundle.spot_slots != 0)
            visit ("spots", bundle.spot_slots);
        if (bundle.spot_type && bundle.spot_type->slots != 0)
            visit (capacity_type_dimension (bundle.spot_type->object_kind,
                                            bundle.spot_type->stable_type),
                   bundle.spot_type->slots);
    }

    void add (const object_creation_target_t &target,
              std::string_view dimension,
              std::uint32_t slots,
              std::int64_t pending,
              std::int64_t active,
              std::int32_t limit)
    {
        const auto scope = capacity_scope (target);
        const auto active_key = capacity_counter_key (scope, dimension, "active");
        const auto pending_key = capacity_counter_key (scope, dimension, "pending");
        if (limit != 0)
            limits.push_back (
              store_sum_at_most_condition_t{{{active_key}, {pending_key}}, slots, limit});
        if (active != 0)
            deltas[active_key] += active * slots;
        if (pending != 0)
            deltas[pending_key] += pending * slots;
    }

    std::vector<store_condition_t> limits;
    std::map<std::string, std::int64_t> deltas;
};

template <typename T> task_t<T> provider_location_repository_t::cancelled ()
{
    return task_t<T> (detail::result_access_t::failure<T> (
      detail::make_cancellation_exception ("location store operation was cancelled")));
}

} // namespace zlink::framework::runtime
