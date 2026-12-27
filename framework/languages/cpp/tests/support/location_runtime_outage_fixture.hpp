/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "location_runtime_wait.hpp"
#include "runtime_failure_fixture.hpp"
#include "location_runtime_test_access.hpp"
#include "location_reclaim_clock.hpp"

#include "runtime_metric_contract.hpp"
#include "manual_deadlines.hpp"
#include "allocation_counter.hpp"
#include "manual_internal_scheduler.hpp"

#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/utils/available_processor_count.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/execution/serial_handler_participant.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/locations/location_auto_connect_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include <zlink/framework/contracts/configuration/detail/framework_options_validation.hpp>

#include <zlink/framework/contracts/configuration/app.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdio>
#include <future>
#include <latch>
#include <stop_token>
#include <thread>

namespace zlink::framework::runtime
{
using namespace std::chrono_literals;
using lease_access = location_runtime_test_access_t;
using monotonic_time = std::chrono::steady_clock::time_point;

// Waits for work that ends on another thread.
template <class Predicate>
bool eventually (Predicate reached, std::chrono::milliseconds timeout = auto_connect_wait)
{
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (!reached ()) {
        if (std::chrono::steady_clock::now () >= deadline)
            return false;
        std::this_thread::yield ();
    }
    return true;
}

class outage_provider_t final : public location_store_t
{
  public:
    std::shared_ptr<in_memory_location_store_t> inner =
      std::make_shared<in_memory_location_store_t> ();
    // Every request fails, as when the Store cannot be reached.
    std::atomic_bool fail = false;
    std::atomic_bool fail_next_read = false;
    std::atomic_bool hold_read = false;
    task_completion_source_t<void> resume;
    // The next claim reaches the Store, but its answer and everything after it does not arrive.
    std::atomic_bool lose_claim_answer = false;
    std::atomic_bool forbid_io = false;
    std::atomic_int forbidden_calls = 0;
    std::string failed_authority;
    std::atomic_uint authority_reads = 0;
    // Zero keeps the size that the caller asked for.
    std::atomic_uint scan_limit = 0;

    task_t<store_read_result_t> read (store_key_t key) override
    {
        if (key.value.starts_with (std::string_view ("authority\0", 10)))
            ++authority_reads;
        if (!failed_authority.empty () && key.value == failed_authority)
            return failure<store_read_result_t> (framework_error_kind_t::unavailable);
        if (forbid_io)
            ++forbidden_calls;
        if (fail || forbid_io || fail_next_read.exchange (false))
            return failure<store_read_result_t> (framework_error_kind_t::internal_failure);
        if (hold_read)
            return continue_task<store_read_result_t> (
              resume.task (), [store = inner, key = std::move (key)] () mutable {
                  return store->read (std::move (key));
              });
        return inner->read (std::move (key));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        if (forbid_io)
            ++forbidden_calls;
        if (fail || forbid_io)
            return failure<store_write_result_t> (framework_error_kind_t::internal_failure);
        if (lose_claim_answer && claims (request)) {
            lose_claim_answer = false;
            fail = true;
            inner->write (std::move (request)).result ().value ();
            return failure<store_write_result_t> (framework_error_kind_t::internal_failure);
        }
        return inner->write (std::move (request));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        if (forbid_io)
            ++forbidden_calls;
        if (fail || forbid_io)
            return failure<store_scan_result_t> (framework_error_kind_t::internal_failure);
        if (const auto limit = scan_limit.load ())
            request.limit = limit;
        return inner->scan (std::move (request));
    }

  private:
    // Only a claim issues an owner generation.
    static bool claims (const store_write_request_t &request)
    {
        return std::any_of (request.mutations.begin (), request.mutations.end (),
                            [] (const auto &mutation) {
                                const auto *put = std::get_if<store_put_t> (&mutation);
                                return put && put->key.value == "zlink:v11:owner-counter";
                            });
    }

    template <typename T> static task_t<T> failure (framework_error_kind_t kind)
    {
        return task_t<T> (result_t<T>::failure (kind, "injected Store failure"));
    }
};

class outage_memory_t final : public in_memory_location_repository_t
{
  public:
    std::atomic_bool fail = false;
    std::atomic_bool fail_renew = false;
    std::atomic_bool hold_renew = false;
    task_completion_source_t<void> resume;
    std::atomic_bool forbid_io = false;
    std::atomic_int forbidden_calls = 0;
    std::string failed_authority;
    std::atomic_uint authority_reads = 0;
    std::atomic_uint scan_limit = 0;

    task_t<authority_read_result_t>
    read_authority_core (authority_key_t key,
                         zlink::framework::location_store_cancellation_t cancellation = {}) override
    {
        if (forbid_io)
            return forbidden<authority_read_result_t> ();
        ++authority_reads;
        if (!failed_authority.empty () && key.value == failed_authority)
            return failure<authority_read_result_t> (framework_error_kind_t::unavailable);
        return in_memory_location_repository_t::read_authority_core (std::move (key), cancellation);
    }

    task_t<authority_compare_exchange_result_t> compare_exchange_authority_core (
      authority_key_t key,
      std::string version,
      authority_mutation_t mutation,
      zlink::framework::location_store_cancellation_t cancellation = {}) override
    {
        if (forbid_io)
            return forbidden<authority_compare_exchange_result_t> ();
        return in_memory_location_repository_t::compare_exchange_authority_core (
          std::move (key), std::move (version), std::move (mutation), cancellation);
    }

    task_t<location_page_t<mesh_node_descriptor_t>>
    list_mesh_nodes_core (std::string mesh, location_page_request_t page = {}) override
    {
        if (forbid_io)
            return forbidden<location_page_t<mesh_node_descriptor_t>> ();
        return in_memory_location_repository_t::list_mesh_nodes_core (std::move (mesh),
                                                                      std::move (page));
    }

    task_t<location_page_t<mesh_node_descriptor_t>>
    list_all_mesh_nodes_core (location_page_request_t page = {}) override
    {
        if (forbid_io)
            return forbidden<location_page_t<mesh_node_descriptor_t>> ();
        if (fail)
            return failure<location_page_t<mesh_node_descriptor_t>> (
              framework_error_kind_t::internal_failure);
        if (const auto limit = scan_limit.load ())
            page.page_size = static_cast<int> (limit);
        return in_memory_location_repository_t::list_all_mesh_nodes_core (std::move (page));
    }

    task_t<object_reserve_result_t> reserve_core (object_reserve_request_t request,
                                                  std::stop_token cancellation = {}) override
    {
        if (forbid_io)
            return forbidden<object_reserve_result_t> ();
        return in_memory_location_repository_t::reserve_core (std::move (request), cancellation);
    }

    task_t<object_complete_creation_result_t>
    complete_creation_core (object_complete_creation_request_t request,
                            std::stop_token cancellation = {}) override
    {
        if (forbid_io)
            return forbidden<object_complete_creation_result_t> ();
        return in_memory_location_repository_t::complete_creation_core (std::move (request),
                                                                        cancellation);
    }

    task_t<object_commit_result_t>
    commit_core (object_commit_request_t request,
                 std::stop_token cancellation = {},
                 std::chrono::system_clock::time_point deadline = {}) override
    {
        if (forbid_io)
            return forbidden<object_commit_result_t> ();
        return in_memory_location_repository_t::commit_core (std::move (request), cancellation,
                                                             deadline);
    }

    task_t<aggregate_prepare_result_t>
    prepare_aggregate_core (aggregate_prepare_request_t request,
                            std::stop_token cancellation = {}) override
    {
        if (forbid_io)
            return forbidden<aggregate_prepare_result_t> ();
        return in_memory_location_repository_t::prepare_aggregate_core (std::move (request),
                                                                        cancellation);
    }

    task_t<owner_lease_renew_result_t> renew_owner_lease (location_owner_token_t token,
                                                          std::chrono::milliseconds ttl) override
    {
        if (fail || fail_renew)
            return failure<owner_lease_renew_result_t> (framework_error_kind_t::internal_failure);
        if (hold_renew)
            return continue_task<owner_lease_renew_result_t> (
              resume.task (), [this, token = std::move (token), ttl] () mutable {
                  return in_memory_location_repository_t::renew_owner_lease (std::move (token),
                                                                             ttl);
              });
        return in_memory_location_repository_t::renew_owner_lease (std::move (token), ttl);
    }

    task_t<owner_lease_read_result_t>
    read_owner_lease (std::string owner,
                      zlink::framework::location_store_cancellation_t cancellation = {}) override
    {
        if (fail)
            return failure<owner_lease_read_result_t> (framework_error_kind_t::internal_failure);
        return in_memory_location_repository_t::read_owner_lease (std::move (owner), cancellation);
    }

  private:
    template <typename T> static task_t<T> failure (framework_error_kind_t kind)
    {
        return task_t<T> (result_t<T>::failure (kind, "injected Store failure"));
    }

    template <typename T> task_t<T> forbidden ()
    {
        ++forbidden_calls;
        return failure<T> (framework_error_kind_t::internal_failure);
    }
};

// Location runtime §5.1 with both repositories, on a synthetic clock.
class StoreOutage : public ::testing::TestWithParam<bool>
{
  protected:
    outage_provider_t provider;
    outage_memory_t memory;
    provider_location_repository_t repository{provider};
    location_repository_t &store ()
    {
        return GetParam () ? static_cast<location_repository_t &> (repository) : memory;
    }
    // Future synthetic epoch keeps the real scheduler asleep; only expire () dispatches it.
    std::atomic<monotonic_time> clock_now{monotonic_time{std::chrono::hours (1000000)}};
    location_options_t options;

    void advance (std::chrono::steady_clock::duration duration)
    {
        clock_now.store (clock_now.load () + duration);
    }

    static void flush (location_runtime_t &runtime)
    {
        lease_access::lane (runtime).run_sync ([] {});
    }

    // Runs the timers that are due at the current time.
    void expire (location_runtime_t &runtime)
    {
        detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        flush (runtime);
    }

    void renew (location_runtime_t &runtime)
    {
        lease_access::heartbeat (runtime, clock_now.load ());
        flush (runtime);
    }

    void claim (location_runtime_t &runtime)
    {
        lease_access::clock (runtime, [this] { return clock_now.load (); });
        renew (runtime);
        ASSERT_TRUE (lease_access::snapshot (runtime)->token);
        // The reply row scan of the claim must not count as Store work of the test.
        lease_access::wait_reply_renewal (runtime);
    }

    // An Object Server that published its descriptors, so that rule 3 applies to it.
    void open_host (location_runtime_t &runtime)
    {
        runtime.configure_host (true);
        claim (runtime);
        ASSERT_FALSE (runtime.owner_lease_usable ());
        ASSERT_TRUE (
          runtime
            .republish_descriptors (location_write_intent_t::renew, {},
                                    clock_now.load () + options.owner_lease_renew_timeout)
            .result ()
            .value ());
        ASSERT_TRUE (runtime.owner_lease_usable ());
        ASSERT_TRUE (
          eventually ([&] { return lease_access::pending_store_operations (runtime) == 0; }));
    }

    // A renewal and the descriptor list that the host reads after it.
    void list_hosts (location_runtime_t &runtime)
    {
        renew (runtime);
        ASSERT_TRUE (
          eventually ([&] { return lease_access::pending_store_operations (runtime) == 0; }));
    }

    // Rule 4: the host noticed that it did not run for a while. The next renewal opens it.
    void stall (location_runtime_t &runtime)
    {
        advance (options.owner_lease_renew_interval + options.owner_lease_renew_timeout + 1s);
        expire (runtime);
        ASSERT_FALSE (runtime.owner_lease_usable ());
    }

    // Rule 1: the Store no longer has the lease, so the host claims it again.
    void lose_lease (location_runtime_t &runtime)
    {
        const auto lost = *lease_access::snapshot (runtime)->token;
        store ().release_owner_lease (lost).result ().value ();
        renew (runtime);
        const auto next = lease_access::snapshot (runtime)->token;
        ASSERT_TRUE (next);
        EXPECT_NE (lost.lease_generation, next->lease_generation);
        lease_access::wait_reply_renewal (runtime);
    }

    void unreachable (bool value)
    {
        provider.fail = value;
        memory.fail = value;
    }

    void forbid_io (bool value)
    {
        provider.forbid_io = value;
        memory.forbid_io = value;
    }

    int forbidden_calls () const
    {
        return provider.forbidden_calls.load () + memory.forbidden_calls.load ();
    }

    // Renews at each interval while the time passes.
    void run_for (location_runtime_t &runtime, std::chrono::steady_clock::duration duration)
    {
        const auto end = clock_now.load () + duration;
        while (clock_now.load () < end) {
            advance (std::min<std::chrono::steady_clock::duration> (
              options.owner_lease_renew_interval, end - clock_now.load ()));
            expire (runtime);
            renew (runtime);
        }
    }

    // Another host. An Object Server could take the objects of this one.
    void add_object_host (std::string mesh_name,
                          std::string owner_id,
                          object_role_t role = object_role_t::server);

    void registered_owner (bool shared, int loss = 0);
    void discard_all (bool shared, bool rejoin = false);
};
} // namespace zlink::framework::runtime
