/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/locations/in_memory_location_store.hpp>

#include "runtime/execution/state_lane.hpp"
#include "runtime/locations/location_repository.hpp"
#include "runtime/locations/location_store_limits.hpp"
#include "runtime/locations/location_store_write.hpp"

#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>
#include <string>

namespace zlink::framework::runtime
{
class state_lane_t;
}

namespace zlink::framework::detail
{

struct in_memory_location_store_access_t
{
    static std::unique_ptr<in_memory_location_store_t>
    create (std::function<std::chrono::system_clock::time_point ()> wall_clock,
            std::function<std::chrono::steady_clock::time_point ()> monotonic_clock,
            bool seed_initial_counters = true);

    static std::unique_ptr<in_memory_location_store_t> create_empty ();

    static runtime::state_lane_t &lane (in_memory_location_store_t &store);

    static void set_clock_override (in_memory_location_store_t &store,
                                    std::function<std::chrono::system_clock::time_point ()> clock);

    static void expire_owner_lease (in_memory_location_store_t &store, const std::string &owner);

    static std::size_t entry_count (in_memory_location_store_t &store);
    static std::size_t expiry_index_count (in_memory_location_store_t &store);
    static std::size_t active_snapshot_count (in_memory_location_store_t &store);
};

} // namespace zlink::framework::detail

namespace zlink::framework::runtime
{

using in_memory_location_store_t = ::zlink::framework::in_memory_location_store_t;

} // namespace zlink::framework::runtime
