/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/store_location_resolvers.hpp"
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <tuple>
#include <utility>

namespace zlink::framework::runtime
{
struct auto_connect_cache_test_access_t
{
    static state_lane_t &lane (store_location_resolvers_t &cache) { return cache._lane; }

    static void seed (store_location_resolvers_t &cache)
    {
        cache._lane.run_sync ([&] {
            cache._spot_routes.try_emplace_for_test ("spot");
            cache._actor_routes.try_emplace_for_test ("actor");
        });
    }

    // Cached Spot routes, cached Actor routes and the Store recovery generation.
    static std::tuple<std::size_t, std::size_t, std::uint64_t>
    recovery_snapshot (store_location_resolvers_t &cache)
    {
        return cache._lane.run_sync ([&] {
            return std::tuple<std::size_t, std::size_t, std::uint64_t> (
              cache._spot_routes.size (), cache._actor_routes.size (),
              cache._store_recovery_generation);
        });
    }

    static std::size_t spot_in_flight_attempts (store_location_resolvers_t &cache)
    {
        return cache._lane.run_sync ([&] { return cache._spot_routes.in_flight_attempt_count (); });
    }

    static std::size_t actor_in_flight_attempts (store_location_resolvers_t &cache)
    {
        return cache._lane.run_sync (
          [&] { return cache._actor_routes.in_flight_attempt_count (); });
    }

    static std::chrono::steady_clock::time_point
    cache_expiry (store_location_resolvers_t &resolver,
                  std::string key,
                  spot_address_t address,
                  std::chrono::steady_clock::time_point owner_admission_deadline)
    {
        const auto route_key = key;
        const auto remaining = std::chrono::duration_cast<std::chrono::system_clock::duration> (
          owner_admission_deadline - std::chrono::steady_clock::now ());
        const auto recovery_gen = resolver.current_recovery_generation_owned ();
        resolver
          .cache_ready_route (resolver._spot_routes, std::move (key), std::move (address),
                              std::chrono::system_clock::now () + remaining, recovery_gen, 0)
          .result ();
        auto &meta = resolver._spot_routes.at_for_test (route_key).meta;
        if (meta.soft_expires_at > owner_admission_deadline)
            meta.soft_expires_at = owner_admission_deadline;
        return meta.soft_expires_at;
    }

    // Expires the cached route now and returns the expiry it was stored with.
    static std::chrono::steady_clock::time_point
    expire_spot_route (store_location_resolvers_t &resolver, const std::string &key)
    {
        return std::exchange (resolver._spot_routes.at_for_test (key).meta.soft_expires_at,
                              std::chrono::steady_clock::now ());
    }
};
} // namespace zlink::framework::runtime
