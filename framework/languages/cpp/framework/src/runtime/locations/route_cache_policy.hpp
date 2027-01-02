/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/owner_lease_read_order.hpp"

#include <zlink/framework/contracts/errors/error.hpp>
#include <zlink/framework/contracts/locations/options.hpp>

#include <boost/intrusive/set.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

namespace zlink::framework::runtime
{

enum class route_cache_action_t
{
    hit,
    evict,
    revalidate,
    read_store,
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

    // Concurrent readers identify the entry but do not own the outstanding attempt.
    bool has_entry () const noexcept { return entry_id != 0; }
    explicit operator bool () const noexcept { return has_entry () && attempt_id != 0; }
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
        if (entry.last_retry_at) {
            const auto interval = std::chrono::duration_cast<std::chrono::steady_clock::duration> (
              options.owner_lease_renew_interval);
            if (interval > std::chrono::steady_clock::duration::zero ()
                && now - *entry.last_retry_at < interval) {
                return route_cache_action_t::use_retained_during_outage;
            }
        }
        // A concurrent read can establish an outage while the first read is still pending.
        return entry.active_attempt_id != 0 ? route_cache_action_t::read_store
                                            : route_cache_action_t::revalidate;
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
        if (attempt_id != 0 && !clear_retry_in_flight (entry, attempt_id))
            return false;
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

// Shared cache table owning entry storage, per-key observation sequence/tombstones, and guarded
// state transitions. Callers provide external serialization (lane or mutex).
template <typename TValue> class route_cache_table_t final
{
  public:
    static constexpr std::size_t k_max_observed_sequences = 16384;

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
        if (!sync_recovery_generation (current_recovery_generation))
            return {};
        if (options.route_cache_max_age <= std::chrono::milliseconds::zero ())
            return {};
        const auto found = _entries.find (key);
        if (found == _entries.end ())
            return {};
        const auto action = route_cache_policy_t::evaluate (
          found->second.meta, now, options, current_recovery_generation, confirmed_store_time);
        if (action == route_cache_action_t::evict) {
            erase_entry_keeping_sequence (found);
            return {};
        }
        if (action == route_cache_action_t::read_store) {
            const auto &meta = found->second.meta;
            return {
              action, {}, {current_recovery_generation, meta.entry_id, 0, meta.store_version}};
        }
        // Copy value and store_version and register attempt protection before mutating
        // active_attempt_id so an exception cannot leave an entry permanently marked in flight.
        std::optional<TValue> value_copy = found->second.value;
        route_revalidation_handle_t handle;
        if (action == route_cache_action_t::revalidate) {
            std::string version_copy = found->second.meta.store_version;
            const auto attempt_id = route_cache_policy_t::next_attempt_id ();
            _in_flight_attempts.emplace (attempt_id, std::string (key));
            ++_observed.at (found->first).attempts;
            found->second.meta.active_attempt_id = attempt_id;
            handle = {current_recovery_generation, found->second.meta.entry_id, attempt_id,
                      std::move (version_copy)};
        }
        return {action, std::move (value_copy), std::move (handle)};
    }

    std::optional<TValue> find_live_value (
      std::string_view key,
      std::chrono::steady_clock::time_point now,
      const location_options_t &options,
      std::uint64_t current_recovery_generation,
      const std::optional<std::chrono::system_clock::time_point> &confirmed_store_time)
    {
        if (!sync_recovery_generation (current_recovery_generation))
            return std::nullopt;
        if (options.route_cache_max_age <= std::chrono::milliseconds::zero ())
            return std::nullopt;
        const auto found = _entries.find (key);
        if (found == _entries.end ())
            return std::nullopt;
        if (route_cache_policy_t::evaluate (found->second.meta, now, options,
                                            current_recovery_generation, confirmed_store_time)
            == route_cache_action_t::evict) {
            erase_entry_keeping_sequence (found);
            return std::nullopt;
        }
        return found->second.value;
    }

    std::optional<TValue> record_retry_failed (
      std::string_view key,
      const route_revalidation_handle_t &handle,
      std::chrono::steady_clock::time_point now,
      const location_options_t &options,
      std::uint64_t current_recovery_generation,
      const std::optional<std::chrono::system_clock::time_point> &confirmed_store_time)
    {
        if (handle)
            erase_in_flight_attempt (handle);
        if (!sync_recovery_generation (current_recovery_generation)
            || handle.recovery_generation != current_recovery_generation)
            return std::nullopt;
        const auto found = _entries.find (key);
        if (found == _entries.end ()
            || !route_cache_policy_t::matches_entry (found->second.meta, handle.recovery_generation,
                                                     handle.entry_id)
            || (handle && found->second.meta.active_attempt_id != handle.attempt_id)) {
            return std::nullopt;
        }
        if (route_cache_policy_t::evaluate (found->second.meta, now, options,
                                            current_recovery_generation, confirmed_store_time)
            == route_cache_action_t::evict) {
            erase_entry_keeping_sequence (found);
            return std::nullopt;
        }
        if (!route_cache_policy_t::record_retry_failed (found->second.meta, handle.attempt_id, now))
            return std::nullopt;
        return found->second.value;
    }

    bool release_retry (std::string_view key, const route_revalidation_handle_t &handle) noexcept
    {
        erase_in_flight_attempt (handle);
        const auto found = _entries.find (key);
        if (found == _entries.end ()
            || !route_cache_policy_t::matches_attempt (
              found->second.meta, handle.recovery_generation, handle.entry_id, handle.attempt_id)) {
            return false;
        }
        return route_cache_policy_t::clear_retry_in_flight (found->second.meta, handle.attempt_id);
    }

    bool evict_if_matches (std::string_view key, const route_revalidation_handle_t &handle) noexcept
    {
        const auto found = _entries.find (key);
        if (found == _entries.end ()
            || !route_cache_policy_t::matches_attempt (
              found->second.meta, handle.recovery_generation, handle.entry_id, handle.attempt_id)) {
            return false;
        }
        erase_entry_keeping_sequence (found);
        return true;
    }

    // Tracks per-key latest observed sequence (including same-version refreshes and Missing
    // tombstones). Returns true when an existing cached entry was evicted.
    bool observe_version (std::string_view key,
                          std::uint64_t current_recovery_generation,
                          const std::optional<std::string> &observed_version,
                          std::optional<std::uint64_t> read_sequence)
    {
        if (!sync_recovery_generation (current_recovery_generation))
            return false;
        const auto found = _entries.find (key);
        const auto obs = _observed.find (key);
        const auto latest_seq = latest_sequence_for (found, obs);
        if (read_sequence) {
            if (observation_pruned (found, obs, *read_sequence)) {
                return false;
            }
            if (!owner_lease_read_order_t::should_apply (latest_seq, *read_sequence))
                return false;
            record_observed (key, *read_sequence, observed_version);
            if (found != _entries.end () && observed_version
                && route_cache_policy_t::store_versions_equal (found->second.meta.store_version,
                                                               *observed_version)) {
                found->second.meta.read_sequence = *read_sequence;
                return false;
            }
        } else {
            record_observed (key, latest_seq, observed_version);
        }
        if (found == _entries.end ()) {
            index_inactive (_observed.find (key));
            return false;
        }
        if (!observed_version
            || !route_cache_policy_t::store_versions_equal (found->second.meta.store_version,
                                                            *observed_version)) {
            _entries.erase (found);
            index_inactive (_observed.find (key));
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
            if (expected_handle)
                erase_in_flight_attempt (*expected_handle);
            return false;
        }
        if (!sync_recovery_generation (current_recovery_generation)) {
            if (expected_handle)
                erase_in_flight_attempt (*expected_handle);
            return false;
        }
        const auto found = _entries.find (key);
        const auto obs = _observed.find (key);
        const bool self_observed =
          obs != _observed.end () && obs->second.sequence == read_sequence && obs->second.version
          && route_cache_policy_t::store_versions_equal (*obs->second.version, store_version);
        if (publication (found, obs, read_sequence) != publication_t::current
            || (obs != _observed.end () && read_sequence == obs->second.sequence
                && !self_observed)) {
            if (expected_handle)
                erase_in_flight_attempt (*expected_handle);
            return false;
        }
        if (expected_handle && *expected_handle) {
            if (found != _entries.end ()) {
                if (!route_cache_policy_t::matches_attempt (
                      found->second.meta, expected_handle->recovery_generation,
                      expected_handle->entry_id, expected_handle->attempt_id)) {
                    erase_in_flight_attempt (*expected_handle);
                    return false;
                }
            } else if (!self_observed) {
                erase_in_flight_attempt (*expected_handle);
                return false;
            }
        }
        record_observed (key, read_sequence, store_version);
        auto meta = route_cache_policy_t::make_entry (now, max_age, owner_lease_expires_at,
                                                      std::move (store_version),
                                                      current_recovery_generation, read_sequence);
        if (found != _entries.end ()
            && route_cache_policy_t::store_versions_equal (found->second.meta.store_version,
                                                           meta.store_version)
            && found->second.meta.soft_expires_at > meta.soft_expires_at) {
            if (read_sequence > found->second.meta.read_sequence)
                found->second.meta.read_sequence = read_sequence;
            if (expected_handle) {
                if (*expected_handle) {
                    (void) route_cache_policy_t::clear_retry_in_flight (
                      found->second.meta, expected_handle->attempt_id);
                }
                erase_in_flight_attempt (*expected_handle);
            }
            return true;
        }
        _entries.insert_or_assign (std::move (key), entry_t{std::move (value), std::move (meta)});
        if (expected_handle)
            erase_in_flight_attempt (*expected_handle);
        return true;
    }

    template <typename TPred> bool erase_if_matches (std::string_view key, TPred &&pred)
    {
        const auto found = _entries.find (key);
        if (found == _entries.end () || !pred (found->second))
            return false;
        erase (key);
        return true;
    }

    void insert_unchecked (std::string key, TValue value, route_cache_entry_meta_t meta)
    {
        if (!sync_recovery_generation (meta.store_recovery_generation))
            return;
        record_observed (key, meta.read_sequence, meta.store_version);
        _entries.insert_or_assign (std::move (key), entry_t{std::move (value), std::move (meta)});
    }

    std::size_t size () const noexcept { return _entries.size (); }
    std::size_t in_flight_attempt_count () const noexcept { return _in_flight_attempts.size (); }
    void erase (std::string_view key,
                std::uint64_t sequence = owner_lease_read_order_t::begin (0).sequence)
    {
        // A cold read can still be awaiting owner admission before its first cache entry exists.
        record_observed (key, sequence, std::nullopt, true);
        if (const auto found = _entries.find (key); found != _entries.end ())
            _entries.erase (found);
        index_inactive (_observed.find (key));
    }

    bool invalidated_after (std::string_view key, std::uint64_t read_sequence) const
    {
        const auto obs = _observed.find (key);
        return obs != _observed.end () && obs->second.invalidated
               && obs->second.sequence > read_sequence;
    }

    enum class publication_t
    {
        current,
        newer_version,
        missing,
        evicted
    };

    publication_t publication (std::string_view key, std::uint64_t read_sequence) const
    {
        return publication (_entries.find (key), _observed.find (key), read_sequence);
    }

    bool publication_blocked_by_eviction (std::string_view key, std::uint64_t read_sequence) const
    {
        return publication (key, read_sequence) == publication_t::evicted;
    }
    void clear () noexcept
    {
        _inactive.clear ();
        _entries.clear ();
        _observed.clear ();
        _in_flight_attempts.clear ();
        _pruned_sequence_watermark = 0;
    }
    bool contains (std::string_view key) const { return _entries.contains (key); }
    entry_t &at_for_test (const std::string &key) { return _entries.at (key); }
    const entry_t &at_for_test (const std::string &key) const { return _entries.at (key); }
    void try_emplace_for_test (std::string key)
    {
        if (!_entries.contains (key))
            insert_unchecked (std::move (key), TValue{}, {});
    }

  private:
    struct observed_state_t : boost::intrusive::set_base_hook<>
    {
        std::string_view key; // Owned by the stable _observed map node.
        std::size_t attempts = 0;
        std::uint64_t sequence = 0;
        std::optional<std::string> version;
        bool invalidated = false;

        bool operator< (const observed_state_t &other) const noexcept
        {
            return sequence != other.sequence ? sequence < other.sequence : key < other.key;
        }
    };

    using entries_map_t = std::map<std::string, entry_t, std::less<>>;
    using observed_map_t = std::map<std::string, observed_state_t, std::less<>>;

    publication_t publication (entries_map_t::const_iterator entry,
                               observed_map_t::const_iterator obs,
                               std::uint64_t read_sequence) const
    {
        if (observation_pruned (entry, obs, read_sequence))
            return publication_t::evicted;
        if (obs == _observed.end () || obs->second.sequence <= read_sequence)
            return publication_t::current;
        if (obs->second.invalidated)
            return publication_t::evicted;
        return obs->second.version ? publication_t::newer_version : publication_t::missing;
    }

    bool observation_pruned (entries_map_t::const_iterator entry,
                             observed_map_t::const_iterator observation,
                             std::uint64_t read_sequence) const
    {
        return observation == _observed.end () && entry == _entries.end ()
               && _pruned_sequence_watermark != 0 && read_sequence <= _pruned_sequence_watermark;
    }

    bool sync_recovery_generation (std::uint64_t current_recovery_generation) noexcept
    {
        if (current_recovery_generation < _recovery_generation)
            return false;
        if (current_recovery_generation > _recovery_generation) {
            clear ();
            _recovery_generation = current_recovery_generation;
        }
        return true;
    }

    void erase_in_flight_attempt (const route_revalidation_handle_t &handle) noexcept
    {
        const auto attempt = _in_flight_attempts.find (handle.attempt_id);
        if (attempt == _in_flight_attempts.end ())
            return;
        const auto obs = _observed.find (attempt->second);
        _in_flight_attempts.erase (attempt);
        if (--obs->second.attempts == 0 && !_entries.contains (obs->first))
            index_inactive (obs);
    }

    std::uint64_t latest_sequence_for (typename entries_map_t::const_iterator found,
                                       typename observed_map_t::const_iterator obs) const noexcept
    {
        return std::max (found != _entries.end () ? found->second.meta.read_sequence
                                                  : std::uint64_t{0},
                         obs != _observed.end () ? obs->second.sequence : std::uint64_t{0});
    }

    void erase_entry_keeping_sequence (typename entries_map_t::iterator found) noexcept
    {
        const auto seq = found->second.meta.read_sequence;
        if (const auto obs = _observed.find (found->first); obs != _observed.end ()) {
            if (seq > obs->second.sequence)
                obs->second.sequence = seq;
            obs->second.version.reset ();
        }
        const auto observation = _observed.find (found->first);
        _entries.erase (found);
        index_inactive (observation);
    }

    // Entries and outstanding reads protect their own history outside the inactive budget.
    // Embedding the hook keeps eviction and attempt release allocation-free.
    void index_inactive (typename observed_map_t::iterator observation) noexcept
    {
        if (observation == _observed.end () || observation->second.attempts != 0)
            return;
        _inactive.insert (observation->second);
        if (_inactive.size () > k_max_observed_sequences) {
            const auto oldest = _inactive.begin ();
            _pruned_sequence_watermark = std::max (_pruned_sequence_watermark, oldest->sequence);
            const auto victim = _observed.find (oldest->key);
            _inactive.erase (oldest);
            _observed.erase (victim);
        }
    }

    void record_observed (std::string_view key,
                          std::uint64_t sequence,
                          std::optional<std::string> version,
                          bool invalidated = false)
    {
        auto obs = _observed.find (key);
        if (obs == _observed.end ())
            obs = _observed.try_emplace (std::string (key)).first;
        auto &state = obs->second;
        if (state.is_linked ())
            _inactive.erase (_inactive.iterator_to (state));
        if (sequence >= state.sequence) {
            state.key = obs->first;
            state.sequence = sequence;
            state.version = std::move (version);
            state.invalidated = invalidated;
        }
    }

    std::uint64_t _recovery_generation = 0;
    std::uint64_t _pruned_sequence_watermark = 0;
    entries_map_t _entries;
    observed_map_t _observed;
    boost::intrusive::set<observed_state_t> _inactive;
    std::unordered_map<std::uint64_t, std::string> _in_flight_attempts;
};

} // namespace zlink::framework::runtime
