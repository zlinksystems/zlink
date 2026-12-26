/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/owner_lease_read_order.hpp"

#include <zlink/framework/contracts/errors/error.hpp>
#include <zlink/framework/contracts/locations/options.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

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
    std::uint64_t entry_id = 0;
    std::uint64_t read_sequence = 0;
    std::optional<std::chrono::steady_clock::time_point> last_retry_at;
    std::uint64_t active_attempt_id = 0;
};

struct route_revalidation_handle_t
{
    std::uint64_t recovery_generation = 0;
    std::uint64_t entry_id = 0;
    std::uint64_t attempt_id = 0;
    std::string store_version;

    explicit operator bool () const noexcept { return entry_id != 0 && attempt_id != 0; }
};

// Single decision owner for remembered route cache retention, confirmed Store-time lease expiry,
// opaque StoreVersion equality, outage retention, and attempt-scoped revalidation throttling
// (Location runtime §3.3, §7.3).
class route_cache_policy_t final
{
  public:
    static std::uint64_t next_entry_id () noexcept
    {
        static std::atomic<std::uint64_t> counter{0};
        return counter.fetch_add (1, std::memory_order_relaxed) + 1;
    }

    static std::uint64_t next_attempt_id () noexcept
    {
        static std::atomic<std::uint64_t> counter{0};
        return counter.fetch_add (1, std::memory_order_relaxed) + 1;
    }

    static route_cache_entry_meta_t
    make_entry (std::chrono::steady_clock::time_point now,
                std::chrono::milliseconds max_age,
                std::optional<std::chrono::system_clock::time_point> owner_lease_expires_at,
                std::string store_version,
                std::uint64_t store_recovery_generation = 0,
                std::uint64_t read_sequence = 0,
                std::uint64_t entry_id = 0) noexcept
    {
        return route_cache_entry_meta_t{
          owner_lease_expires_at,
          now + std::chrono::duration_cast<std::chrono::steady_clock::duration> (max_age),
          std::move (store_version),
          store_recovery_generation,
          entry_id != 0 ? entry_id : next_entry_id (),
          read_sequence,
          std::nullopt,
          0};
    }

    static bool is_communication_failure (framework_error_kind_t kind) noexcept
    {
        return kind == framework_error_kind_t::unavailable
               || kind == framework_error_kind_t::deadline_exceeded;
    }

    // StoreVersion is opaque (§3.3): only exact equality is permitted.
    static bool store_versions_equal (std::string_view left, std::string_view right) noexcept
    {
        return left == right;
    }

    static bool matches_entry (const route_cache_entry_meta_t &entry,
                               std::uint64_t expected_recovery_generation,
                               std::uint64_t expected_entry_id) noexcept
    {
        return entry.store_recovery_generation == expected_recovery_generation
               && expected_entry_id != 0 && entry.entry_id == expected_entry_id;
    }

    static bool matches_attempt (const route_cache_entry_meta_t &entry,
                                 std::uint64_t expected_recovery_generation,
                                 std::uint64_t expected_entry_id,
                                 std::uint64_t expected_attempt_id) noexcept
    {
        return matches_entry (entry, expected_recovery_generation, expected_entry_id)
               && expected_attempt_id != 0 && entry.active_attempt_id == expected_attempt_id;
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
        if (entry.active_attempt_id != 0)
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

    static std::uint64_t record_retry_started (route_cache_entry_meta_t &entry) noexcept
    {
        const auto attempt_id = next_attempt_id ();
        entry.active_attempt_id = attempt_id;
        return attempt_id;
    }

    static bool record_retry_failed (route_cache_entry_meta_t &entry,
                                     std::uint64_t attempt_id,
                                     std::chrono::steady_clock::time_point now) noexcept
    {
        if (attempt_id == 0 || entry.active_attempt_id != attempt_id)
            return false;
        entry.active_attempt_id = 0;
        entry.last_retry_at = now;
        return true;
    }

    static bool clear_retry_in_flight (route_cache_entry_meta_t &entry,
                                       std::uint64_t attempt_id) noexcept
    {
        if (attempt_id == 0 || entry.active_attempt_id != attempt_id)
            return false;
        entry.active_attempt_id = 0;
        return true;
    }
};

// Shared cache table owning entry storage and guarded state transitions.
// Callers provide external serialization (lane or mutex).
template <typename TValue> class route_cache_table_t final
{
  public:
    struct entry_t
    {
        TValue value;
        route_cache_entry_meta_t meta;
    };

    struct lookup_result_t
    {
        route_cache_action_t action = route_cache_action_t::evict;
        std::optional<TValue> value;
        route_revalidation_handle_t handle;
    };

    lookup_result_t
    lookup (std::string_view key,
            std::chrono::steady_clock::time_point now,
            const location_options_t &options,
            std::uint64_t current_recovery_generation,
            const std::optional<std::chrono::system_clock::time_point> &confirmed_store_time)
    {
        if (options.route_cache_max_age <= std::chrono::milliseconds::zero ())
            return {};
        const auto found = _entries.find (std::string (key));
        if (found == _entries.end ())
            return {};
        const auto action = route_cache_policy_t::evaluate (
          found->second.meta, now, options, current_recovery_generation, confirmed_store_time);
        if (action == route_cache_action_t::evict) {
            _entries.erase (found);
            return {};
        }
        route_revalidation_handle_t handle;
        if (action == route_cache_action_t::revalidate) {
            const auto attempt_id = route_cache_policy_t::record_retry_started (found->second.meta);
            handle = {current_recovery_generation, found->second.meta.entry_id, attempt_id,
                      found->second.meta.store_version};
        }
        return {action, found->second.value, std::move (handle)};
    }

    bool record_retry_failed (std::string_view key,
                              const route_revalidation_handle_t &handle,
                              std::chrono::steady_clock::time_point now) noexcept
    {
        const auto found = _entries.find (std::string (key));
        if (found == _entries.end ()
            || !route_cache_policy_t::matches_attempt (
              found->second.meta, handle.recovery_generation, handle.entry_id, handle.attempt_id)) {
            return false;
        }
        return route_cache_policy_t::record_retry_failed (found->second.meta, handle.attempt_id,
                                                          now);
    }

    bool release_retry (std::string_view key, const route_revalidation_handle_t &handle) noexcept
    {
        const auto found = _entries.find (std::string (key));
        if (found == _entries.end ()
            || !route_cache_policy_t::matches_attempt (
              found->second.meta, handle.recovery_generation, handle.entry_id, handle.attempt_id)) {
            return false;
        }
        return route_cache_policy_t::clear_retry_in_flight (found->second.meta, handle.attempt_id);
    }

    bool evict_if_matches (std::string_view key, const route_revalidation_handle_t &handle) noexcept
    {
        const auto found = _entries.find (std::string (key));
        if (found == _entries.end ()
            || !route_cache_policy_t::matches_entry (found->second.meta, handle.recovery_generation,
                                                     handle.entry_id)) {
            return false;
        }
        _entries.erase (found);
        return true;
    }

    bool observe_version (std::string_view key,
                          const std::optional<std::string> &observed_version,
                          std::optional<std::uint64_t> read_sequence) noexcept
    {
        const auto found = _entries.find (std::string (key));
        if (found == _entries.end ())
            return false;
        if (read_sequence
            && !owner_lease_read_order_t::should_apply (found->second.meta.read_sequence,
                                                        *read_sequence)) {
            return false;
        }
        if (!observed_version
            || !route_cache_policy_t::store_versions_equal (found->second.meta.store_version,
                                                            *observed_version)) {
            _entries.erase (found);
            return true;
        }
        return false;
    }

    bool commit (std::string key,
                 TValue value,
                 std::chrono::steady_clock::time_point now,
                 std::chrono::milliseconds max_age,
                 std::optional<std::chrono::system_clock::time_point> owner_lease_expires_at,
                 std::string store_version,
                 std::uint64_t start_recovery_generation,
                 std::uint64_t current_recovery_generation,
                 std::uint64_t read_sequence,
                 const std::optional<route_revalidation_handle_t> &expected_handle = std::nullopt)
    {
        if (max_age <= std::chrono::milliseconds::zero ()
            || start_recovery_generation != current_recovery_generation) {
            return false;
        }
        if (expected_handle && *expected_handle) {
            const auto found = _entries.find (key);
            if (found == _entries.end ()
                || !route_cache_policy_t::matches_attempt (
                  found->second.meta, expected_handle->recovery_generation,
                  expected_handle->entry_id, expected_handle->attempt_id)) {
                return false;
            }
        } else if (read_sequence != 0) {
            const auto found = _entries.find (key);
            if (found != _entries.end ()
                && !owner_lease_read_order_t::should_apply (found->second.meta.read_sequence,
                                                            read_sequence)) {
                return false;
            }
        }
        auto meta = route_cache_policy_t::make_entry (now, max_age, owner_lease_expires_at,
                                                      std::move (store_version),
                                                      current_recovery_generation, read_sequence);
        _entries.insert_or_assign (std::move (key), entry_t{std::move (value), std::move (meta)});
        return true;
    }

    template <typename TPred> bool erase_if_matches (std::string_view key, TPred &&pred)
    {
        const auto found = _entries.find (std::string (key));
        if (found == _entries.end () || !pred (found->second))
            return false;
        _entries.erase (found);
        return true;
    }

    void insert_unchecked (std::string key, TValue value, route_cache_entry_meta_t meta)
    {
        _entries.insert_or_assign (std::move (key), entry_t{std::move (value), std::move (meta)});
    }

    std::size_t size () const noexcept { return _entries.size (); }
    void erase (std::string_view key) { _entries.erase (std::string (key)); }
    void clear () noexcept { _entries.clear (); }
    bool contains (std::string_view key) const { return _entries.contains (std::string (key)); }
    entry_t &at_for_test (const std::string &key) { return _entries.at (key); }
    const entry_t &at_for_test (const std::string &key) const { return _entries.at (key); }
    void try_emplace_for_test (std::string key) { _entries.try_emplace (std::move (key)); }

  private:
    std::map<std::string, entry_t> _entries;
};

} // namespace zlink::framework::runtime
