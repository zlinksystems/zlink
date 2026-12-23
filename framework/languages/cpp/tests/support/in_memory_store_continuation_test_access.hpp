/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include <chrono>
#include <string>

namespace zlink::framework::runtime
{
struct in_memory_store_continuation_test_access_t
{
    static state_lane_t &lane (in_memory_location_repository_t &store) { return store._lane; }
    static state_lane_t &lane (in_memory_location_store_t &store) { return store._lane; }

    static void expire (in_memory_location_store_t &store, const std::string &owner)
    {
        store._lane
          .run ([&] {
              const auto key = std::string ("owner-lease") + '\0' + owner;
              store._values.at (key).expires_at = std::chrono::system_clock::time_point{};
          })
          .get ();
    }
};
} // namespace zlink::framework::runtime
