/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include <string>

namespace zlink::framework::runtime
{
struct in_memory_store_continuation_test_access_t
{
    static state_lane_t &lane (in_memory_location_repository_t &store) { return store._lane; }
    static state_lane_t &lane (in_memory_location_store_t &store)
    {
        return detail::in_memory_location_store_access_t::lane (store);
    }

    static void expire (in_memory_location_store_t &store, const std::string &owner)
    {
        detail::in_memory_location_store_access_t::expire_owner_lease (store, owner);
    }
};
} // namespace zlink::framework::runtime
