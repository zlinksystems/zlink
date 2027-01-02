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
    static void
    set_joiner_capture (store_location_resolvers_t &cache,
                        decltype (&detail::capture_runtime_native_continuation_scheduler) capture)
    {
        cache._capture_joiner = capture;
    }

    static void use_route_clock (store_location_resolvers_t &cache,
                                 std::chrono::steady_clock::time_point &now)
    {
        cache._route_now = [&now] { return now; };
    }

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

    static void expire_pending_spot_read (store_location_resolvers_t &cache, const std::string &id)
    {
        cache._lane.run_sync ([&] {
            cache._spot_in_flight.at (id).joinable->started_at -=
              cache._options.route_cache_max_age;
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

    static bool cache_spot (store_location_resolvers_t &resolver,
                            std::string key,
                            spot_address_t address,
                            std::chrono::system_clock::time_point expires_at)
    {
        const auto generation = resolver.current_recovery_generation_owned ();
        return resolver
          .cache_ready_route (resolver._spot_routes, std::move (key), std::move (address),
                              expires_at, generation, owner_lease_read_order_t::begin (0).sequence,
                              std::chrono::steady_clock::now ())
          .result ()
          .value ();
    }

    static bool has_live_spot (store_location_resolvers_t &resolver, std::string_view key)
    {
        return resolver.find_cached_route (resolver._spot_routes, key).has_value ();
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
