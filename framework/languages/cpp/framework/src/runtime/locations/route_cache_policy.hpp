/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/errors/error.hpp>
#include <zlink/framework/contracts/locations/options.hpp>

#include <chrono>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>

namespace zlink::framework::runtime
{

enum class route_cache_action_t
{
    hit,
    evict,
    revalidate,
    use_retained_during_outage
};

struct route_cache_entry_meta_t
{
    std::optional<std::chrono::system_clock::time_point> owner_lease_expires_at;
    std::chrono::steady_clock::time_point soft_expires_at{};
    std::string store_version;
    std::uint64_t store_recovery_generation = 0;
    std::optional<std::chrono::steady_clock::time_point> last_retry_at;
    bool retry_in_flight = false;
};

// Single decision owner for remembered route cache retention, confirmed Store-time lease expiry,
// outage retention, and renew-interval retry throttling (Location runtime §7.3).
class route_cache_policy_t final
{
  public:
    static route_cache_entry_meta_t
    make_entry (std::chrono::steady_clock::time_point now,
                std::chrono::milliseconds max_age,
                std::optional<std::chrono::system_clock::time_point> owner_lease_expires_at,
                std::string store_version,
                std::uint64_t store_recovery_generation = 0) noexcept
    {
        return route_cache_entry_meta_t{
          owner_lease_expires_at,
          now + std::chrono::duration_cast<std::chrono::steady_clock::duration> (max_age),
          std::move (store_version),
          store_recovery_generation,
          std::nullopt,
          false};
    }

    static bool is_communication_failure (framework_error_kind_t kind) noexcept
    {
        return kind == framework_error_kind_t::unavailable
               || kind == framework_error_kind_t::deadline_exceeded;
    }

    static bool is_higher_store_version (std::string_view cached_version,
                                         std::string_view observed_version) noexcept
    {
        if (observed_version.empty ())
            return true;
        if (cached_version.empty () || cached_version == observed_version)
            return false;
        const auto parse_u64 = [] (std::string_view text) -> std::optional<std::uint64_t> {
            if (text.empty ())
                return std::nullopt;
            std::uint64_t value = 0;
            for (const char ch : text) {
                if (ch < '0' || ch > '9')
                    return std::nullopt;
                const auto digit = static_cast<std::uint64_t> (ch - '0');
                if (value > (std::numeric_limits<std::uint64_t>::max () - digit) / 10)
                    return std::nullopt;
                value = value * 10 + digit;
            }
            return value;
        };
        const auto cached_num = parse_u64 (cached_version);
        const auto observed_num = parse_u64 (observed_version);
        if (cached_num && observed_num)
            return *observed_num > *cached_num;
        return true;
    }

    static route_cache_action_t evaluate (
      const route_cache_entry_meta_t &entry,
      std::chrono::steady_clock::time_point now,
      const location_options_t &options,
      std::uint64_t current_recovery_generation,
      const std::optional<std::chrono::system_clock::time_point> &confirmed_store_time) noexcept
    {
        if (options.route_cache_max_age <= std::chrono::milliseconds::zero ())
            return route_cache_action_t::evict;
        if (entry.store_recovery_generation != current_recovery_generation)
            return route_cache_action_t::evict;
        if (entry.owner_lease_expires_at && confirmed_store_time
            && *confirmed_store_time >= *entry.owner_lease_expires_at) {
            return route_cache_action_t::evict;
        }
        if (now < entry.soft_expires_at)
            return route_cache_action_t::hit;
        if (entry.retry_in_flight)
            return route_cache_action_t::use_retained_during_outage;
        if (entry.last_retry_at) {
            const auto interval = std::chrono::duration_cast<std::chrono::steady_clock::duration> (
              options.owner_lease_renew_interval);
            if (interval > std::chrono::steady_clock::duration::zero ()
                && now - *entry.last_retry_at < interval) {
                return route_cache_action_t::use_retained_during_outage;
            }
        }
        return route_cache_action_t::revalidate;
    }

    static void record_retry_started (route_cache_entry_meta_t &entry) noexcept
    {
        entry.retry_in_flight = true;
    }

    static void record_retry_failed (route_cache_entry_meta_t &entry,
                                     std::chrono::steady_clock::time_point now) noexcept
    {
        entry.retry_in_flight = false;
        entry.last_retry_at = now;
    }
};

} // namespace zlink::framework::runtime
