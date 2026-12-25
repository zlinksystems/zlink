/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"

#include <atomic>
#include <chrono>
#include <mutex>
#include <string>
#include <utility>

namespace zlink::framework::tests
{

class owner_lease_time_store_t final : public location_store_t
{
  public:
    enum class lease_view_t
    {
        expired,
        live,
        missing_expiry,
        clock_advanced
    };

    owner_lease_time_store_t (runtime::in_memory_location_store_t &inner,
                              std::string owner_id,
                              lease_view_t lease_view) :
        _inner (&inner),
        _owner_key (std::string ("owner-lease") + '\0' + std::move (owner_id)),
        _lease_view (lease_view)
    {
    }

    task_t<store_read_result_t> read (store_key_t key) override
    {
        using namespace std::chrono_literals;
        const auto inject_owner_time = key.value == _owner_key;
        {
            const std::lock_guard lock (_observation_mutex);
            const auto &flow = runtime::flow_context_t::current ();
            if (flow && !_observed_flow_id.empty () && flow->flow_id == _observed_flow_id) {
                if (key.value == _watched_authority)
                    ++_watched_authority_reads;
                if (inject_owner_time && _watched_authority_reads == _authority_reads_before_owner)
                    _owner_read_in_expected_order = true;
            }
        }
        auto result = co_await _inner->read (std::move (key));
        if (inject_owner_time) {
            if (auto *found = std::get_if<store_found_t> (&result)) {
                if (_lease_view == lease_view_t::clock_advanced) {
                    // Subtract from expires_at instead of advancing store_now for one key so a
                    // live host reading this row does not observe a jumped global Store clock.
                    if (found->value.expires_at)
                        *found->value.expires_at -=
                          std::chrono::system_clock::duration (_store_clock_advance.load ());
                }
                else if (_lease_view == lease_view_t::missing_expiry)
                    found->value.expires_at.reset ();
                else
                    found->value.expires_at =
                      found->value.store_now + (_lease_view == lease_view_t::live ? 1min : 0min);
            }
        }
        co_return result;
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        return _inner->write (std::move (request));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return _inner->scan (std::move (request));
    }

    /* Counts only the reads of one request flow. The request resumes on
     * handler workers after it awaits the store, and the ambient flow follows
     * those continuations (flow-correlation MFLOW-EXT-014), so reads of other
     * flows and background reads are never counted. */
    void observe_owner_read_order (std::string spot_id,
                                   unsigned authority_reads_before_owner,
                                   std::string flow_id)
    {
        const std::lock_guard lock (_observation_mutex);
        _observed_flow_id = std::move (flow_id);
        _watched_authority = std::string ("authority") + '\0' + "spot" + '\0' + spot_id;
        _authority_reads_before_owner = authority_reads_before_owner;
        _watched_authority_reads = 0;
        _owner_read_in_expected_order = false;
    }

    bool owner_was_read_in_expected_order () const
    {
        const std::lock_guard lock (_observation_mutex);
        return _owner_read_in_expected_order;
    }

    void advance_store_clock (std::chrono::system_clock::duration elapsed)
    {
        _store_clock_advance.fetch_add (elapsed.count ());
    }

  private:
    runtime::in_memory_location_store_t *_inner;
    std::string _owner_key;
    lease_view_t _lease_view;
    mutable std::mutex _observation_mutex;
    std::string _observed_flow_id;
    std::string _watched_authority;
    unsigned _authority_reads_before_owner = 0;
    unsigned _watched_authority_reads = 0;
    bool _owner_read_in_expected_order = false;
    // A running host reads this view while the test moves its clock.
    std::atomic<std::chrono::system_clock::rep> _store_clock_advance{0};
};

} // namespace zlink::framework::tests
