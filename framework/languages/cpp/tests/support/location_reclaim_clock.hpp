/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_repository.hpp"
#include <atomic>
#include <memory>

namespace zlink::framework
{
// Replaces the releaser's monotonic clock and the clock of the in-memory Stores. Neither moves by
// itself. `advance` moves both, because the release wait needs both; the other two move one.
struct location_reclaim_test_access_t
{
    // The wait that the default options give (Location runtime §6.1).
    static constexpr std::chrono::milliseconds default_wait = std::chrono::seconds (35);

    std::shared_ptr<std::atomic<std::int64_t>> elapsed =
      std::make_shared<std::atomic<std::int64_t>> (0);
    std::shared_ptr<std::atomic<std::int64_t>> store_elapsed =
      std::make_shared<std::atomic<std::int64_t>> (0);

    void bind (location_repository_t &repository, std::function<void ()> observed = {}) const
    {
        {
            const std::lock_guard lock (repository._reclaim_mutex);
            repository._reclaim_now = [clock = elapsed, observed = std::move (observed)] {
                const auto now = std::chrono::steady_clock::time_point{}
                                 + std::chrono::milliseconds (clock->load ());
                if (observed)
                    observed ();
                return now;
            };
        }
        if (auto *memory = dynamic_cast<runtime::in_memory_location_repository_t *> (&repository))
            memory->_lane.run_sync ([&] { memory->_store_now = store_clock (); });
    }

    void bind (runtime::in_memory_location_store_t &store) const
    {
        // A running host reads the clock on the Store's lane.
        detail::in_memory_location_store_access_t::set_clock_override (store, store_clock ());
    }

    void advance (std::chrono::milliseconds duration) const
    {
        advance_monotonic (duration);
        advance_store (duration);
    }

    void advance_monotonic (std::chrono::milliseconds duration) const
    {
        elapsed->fetch_add (duration.count ());
    }

    void advance_store (std::chrono::milliseconds duration) const
    {
        store_elapsed->fetch_add (duration.count ());
    }

    // Observations from the advanced clock would count as elapsed on the steady clock.
    static void restore_steady_clock (location_repository_t &repository)
    {
        const std::lock_guard lock (repository._reclaim_mutex);
        repository._reclaim_now = std::chrono::steady_clock::now;
        repository._release_observations.clear ();
    }

    static void restart_observer (location_repository_t &repository)
    {
        const std::lock_guard lock (repository._reclaim_mutex);
        repository._release_observations.clear ();
    }

    static std::size_t observations (location_repository_t &repository)
    {
        const std::lock_guard lock (repository._reclaim_mutex);
        return repository._release_observations.size ();
    }

    static bool observe (location_repository_t &repository,
                         const location_owner_token_t &owner,
                         std::chrono::system_clock::time_point store_now)
    {
        return repository.release_wait_elapsed (owner, store_now);
    }

  private:
    std::function<std::chrono::system_clock::time_point ()> store_clock () const
    {
        return [clock = store_elapsed, start = _store_start] {
            return start + std::chrono::milliseconds (clock->load ());
        };
    }

    std::chrono::system_clock::time_point _store_start =
      std::chrono::floor<std::chrono::milliseconds> (std::chrono::system_clock::now ());
};
} // namespace zlink::framework
