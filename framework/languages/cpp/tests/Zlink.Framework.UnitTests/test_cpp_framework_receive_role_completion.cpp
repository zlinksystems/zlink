/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"

#include <atomic>
#include <cassert>
#include <chrono>
#include <future>
#include <thread>

#if defined(ZLINK_TEST_RECEIVE_WAIT_WRAP)
#include <zlink.h>
#include <condition_variable>
#include <iostream>
#include <mutex>

namespace
{
std::atomic<void *> receive_poller{nullptr};
std::mutex observation_mutex;
std::condition_variable observation_changed;
unsigned observation_phase = 0;
bool observed_wait = false;
bool release_observation = false;
}

extern "C" zlink_config_result_t __real_zlink_poller_add (void *, void *, void *, short);
extern "C" zlink_config_result_t
__wrap_zlink_poller_add (void *poller, void *socket, void *user, short events)
{
    const auto result = __real_zlink_poller_add (poller, socket, user, events);
    if (result == ZLINK_CONFIG_OK && (events & ZLINK_POLLROUTE) != 0)
        receive_poller.store (poller);
    return result;
}

extern "C" int
__real_zlink_poller_wait (void *, zlink_poller_event_t *, int, long, zlink_config_result_t *);
extern "C" int __wrap_zlink_poller_wait (void *poller,
                                         zlink_poller_event_t *events,
                                         int capacity,
                                         long timeout,
                                         zlink_config_result_t *error)
{
    if (poller == receive_poller.load ()) {
        std::unique_lock lock (observation_mutex);
        if (observation_phase == 1 && timeout == 0) {
            // A readiness miss must lead to a wait before another empty rotation.
            observation_phase = 2;
            if (error)
                *error = ZLINK_CONFIG_OK;
            return 0;
        }
        if (observation_phase == 2) {
            observed_wait = false;
            observation_phase = 3;
            observation_changed.notify_all ();
            observation_changed.wait (lock, [] { return release_observation; });
        }
    }
    return __real_zlink_poller_wait (poller, events, capacity, timeout, error);
}

using receive_wait_host_t = zlink::framework::runtime::host::public_host_runtime_t;
using receive_wait_deadline_t = std::optional<std::chrono::steady_clock::time_point>;
using receive_wait_result_t = std::optional<zlink::poll_event_flag_t>;
extern "C" receive_wait_result_t real_receive_wait (receive_wait_host_t *,
                                                    std::chrono::milliseconds,
                                                    bool,
                                                    receive_wait_deadline_t) noexcept
  __asm__ ("__real_" ZLINK_TEST_RECEIVE_WAIT_SYMBOL);
extern "C" receive_wait_result_t wrapped_receive_wait (receive_wait_host_t *,
                                                       std::chrono::milliseconds,
                                                       bool,
                                                       receive_wait_deadline_t) noexcept
  __asm__ ("__wrap_" ZLINK_TEST_RECEIVE_WAIT_SYMBOL);
extern "C" receive_wait_result_t wrapped_receive_wait (receive_wait_host_t *host,
                                                       std::chrono::milliseconds timeout,
                                                       bool accept_receive,
                                                       receive_wait_deadline_t deadline) noexcept
{
    {
        std::unique_lock lock (observation_mutex);
        if (observation_phase == 2) {
            observed_wait = true;
            observation_phase = 3;
            observation_changed.notify_all ();
            observation_changed.wait (lock, [] { return release_observation; });
        }
    }
    return real_receive_wait (host, timeout, accept_receive, deadline);
}
#endif

namespace zlink::framework::runtime
{
struct offload_executor_test_access_t
{
    static std::size_t assign_and_wake (offload_executor_t &pool, offload_executor_t::turns_t work)
    {
        // Declared before the lock so that retired workers join outside the mutex.
        offload_executor_t::retired_worker_joiner_t retired;
        std::lock_guard lock (pool._mutex);
        pool.push_batch_locked (work, retired.workers);
        std::size_t woken = 0;
        while (auto worker = pool.assign_worker_locked (nullptr)) {
            worker->ready.notify_one ();
            ++woken;
        }
        return woken;
    }

    static void verify_work_after_reserved_batch (offload_executor_t &pool)
    {
        offload_executor_t::retired_worker_joiner_t retired;
        std::lock_guard lock (pool._mutex);
        offload_executor_t::turns_t work;
        work.emplace_back ([] {});
        pool.push_batch_locked (work, retired.workers);
        auto batch_worker = pool.assign_worker_locked (nullptr);
        assert (batch_worker);
        pool._queue.push_back ({std::function<void ()> ([] {}), std::nullopt, true});
        auto following_worker = pool.assign_worker_locked (nullptr);
        assert (following_worker);
        assert (
          std::holds_alternative<std::function<void ()>> (following_worker->assignment->work));
        batch_worker->ready.notify_one ();
        following_worker->ready.notify_one ();
    }

    static bool all_idle (offload_executor_t &pool, std::size_t workers)
    {
        std::lock_guard lock (pool._mutex);
        return pool.idle_workers_exceed_locked (workers - 1);
    }
};
}

void verify_batch_wake_limit ()
{
    using namespace zlink::framework::runtime;
    using namespace std::chrono_literals;
    for (const auto workers : {3u, 5u, 8u}) {
        offload_executor_t pool (workers, "batch-wake-limit");
        for (std::size_t iteration = 0; iteration < 4000; ++iteration) {
            const auto size = iteration < 2 ? iteration + 1 : (iteration % (2 * workers)) + 1;
            const auto deadline = std::chrono::steady_clock::now () + 5s;
            while (!offload_executor_test_access_t::all_idle (pool, workers)) {
                assert (std::chrono::steady_clock::now () < deadline);
                std::this_thread::yield ();
            }
            std::atomic_size_t completed{0};
            offload_executor_t::turns_t batch;
            for (std::size_t i = 0; i < size; ++i)
                batch.emplace_back ([&] { ++completed; });
            if (iteration < 2) {
                const auto woken =
                  offload_executor_test_access_t::assign_and_wake (pool, std::move (batch));
                assert (woken <= size && "native batch woke more workers than it had items");
            } else {
                assert (pool.try_submit_native_batch (batch));
            }
            assert (pool.wait_for_idle_until (deadline));
            assert (completed == size);
        }
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (!offload_executor_test_access_t::all_idle (pool, workers)) {
            assert (std::chrono::steady_clock::now () < deadline);
            std::this_thread::yield ();
        }
        offload_executor_test_access_t::verify_work_after_reserved_batch (pool);
        pool.drain ();
    }
}

void verify_blocked_batch_items_leave_remaining_completion_claimable ()
{
    using namespace std::chrono_literals;
    zlink::framework::runtime::offload_executor_t pool (3, "batch-independence");
    std::promise<void> occupied, release_worker, release_batch, third;
    std::promise<void> first, second;
    auto worker_gate = release_worker.get_future ().share ();
    auto batch_gate = release_batch.get_future ().share ();

    assert (pool.try_submit_native ([&] {
        occupied.set_value ();
        worker_gate.wait ();
    }));
    occupied.get_future ().wait ();

    zlink::framework::runtime::offload_executor_t::turns_t batch;
    batch.emplace_back ([&] {
        first.set_value ();
        batch_gate.wait ();
    });
    batch.emplace_back ([&] {
        second.set_value ();
        batch_gate.wait ();
    });
    batch.emplace_back ([&] { third.set_value (); });
    assert (pool.try_submit_native_batch (batch));
    const auto first_ready = first.get_future ().wait_for (2s) == std::future_status::ready;
    const auto second_ready = second.get_future ().wait_for (2s) == std::future_status::ready;
    release_worker.set_value ();
    const auto third_ready = third.get_future ().wait_for (2s) == std::future_status::ready;
    release_batch.set_value ();
    pool.drain ();
    assert (first_ready && second_ready);
    assert (third_ready && "an unrelated batch completion waited for a blocked callback");
}

int main ()
{
    verify_batch_wake_limit ();
    verify_blocked_batch_items_leave_remaining_completion_claimable ();
    zlink::framework::completion_owner_t completion_owner;
    using namespace zlink::framework;
    using namespace std::chrono_literals;
    auto registration =
      test::runtime_failure_fixture<detail::mesh_node_builder_state_t> ("completion-only-mesh");
    registration->core_context = std::make_shared<zlink::context_t> ();
    registration->listen_endpoint = "tcp://127.0.0.1:0";
    registration->listen_port.reset ();
    registration->routing_id = zlink::routing_id_t::from ("completion-only-node");

    serializer_registry_t serializers;
    service_collection_t services;
    auto owned_store = std::make_unique<runtime::in_memory_location_repository_t> ();
    auto &store = *owned_store;
    services.add_singleton<location_repository_t> (
      std::unique_ptr<location_repository_t> (owned_store.release ()));
    services.add_factory<runtime::live_location_reader_t> (
      [] (service_provider_t &provider) {
          return std::make_unique<runtime::live_location_reader_t> (
            provider.get_required<location_repository_t> ());
      },
      service_lifetime_t::singleton);
    services.add_singleton<runtime::location_runtime_t> (
      std::make_unique<runtime::location_runtime_t> (store));
    auto resolvers = std::make_shared<runtime::store_location_resolvers_t> (store);
    services.add_factory<runtime::spot_address_resolver_t> (
      [resolvers] (service_provider_t &) {
          return std::static_pointer_cast<runtime::spot_address_resolver_t> (resolvers);
      },
      service_lifetime_t::singleton);
    services.add_factory<runtime::actor_address_resolver_t> (
      [resolvers] (service_provider_t &) {
          return std::static_pointer_cast<runtime::actor_address_resolver_t> (resolvers);
      },
      service_lifetime_t::singleton);
    auto provider = services.build_provider ();
    provider.get_required<runtime::location_runtime_t> ().start (*registration->routing_id);
    runtime::mesh_node_host_service_t service (
      std::make_shared<runtime::runtime_failure_collector_t> (), {registration}, serializers);
#if defined(ZLINK_TEST_RECEIVE_WAIT_WRAP)
    {
        std::lock_guard lock (observation_mutex);
        observation_phase = 1;
    }
#endif
    service.start (provider).result ().value ();
    const auto node = service.nodes ().front ();

#if defined(ZLINK_TEST_RECEIVE_WAIT_WRAP)
    assert (receive_poller.load () != nullptr);
    node->signal_dispatch_activity ();
    bool waited;
    {
        std::unique_lock lock (observation_mutex);
        observation_changed.wait (lock, [] { return observation_phase == 3; });
        waited = observed_wait;
        release_observation = true;
    }
    observation_changed.notify_all ();
    if (!waited) {
        service.request_stop ();
        service.stop ();
        std::cerr << "idle receive started another zero-time rotation before readiness wait\n";
        return 1;
    }
#endif

    std::promise<runtime::foundation::operation_terminal_t> completed;
    auto terminal = completed.get_future ();
    // Expiry contributes an E5 completion and no ordinary receive record.
    const auto operation =
      node->native_node ()
        .transport ()
        .register_local_operation_async (
          runtime::foundation::operation_registry_t::clock_t::time_point::min (),
          [&] (runtime::foundation::operation_terminal_t result,
               ::zlink::framework::result_t<zlink::message_t>) {
              assert (detail::current_completion_owner () != nullptr);
              completed.set_value (result);
          })
        .result ()
        .value ();
    assert (operation);
    assert (terminal.wait_for (1s) == std::future_status::ready);
    assert (terminal.get () == runtime::foundation::operation_terminal_t::timed_out);
    assert (node->native_node ().transport ().pending_operation_count () == 0);
    std::promise<void> callback_entered, release_callback, stop_started;
    auto callback_running = callback_entered.get_future ();
    auto released = release_callback.get_future ();
    std::atomic_size_t callbacks{0};
    assert (node->native_node ()
              .transport ()
              .register_local_operation_async (
                runtime::foundation::operation_registry_t::clock_t::time_point::min (),
                [&] (runtime::foundation::operation_terminal_t result,
                     ::zlink::framework::result_t<zlink::message_t>) {
                    assert (detail::current_completion_owner () != nullptr);
                    assert (result == runtime::foundation::operation_terminal_t::timed_out);
                    callback_entered.set_value ();
                    assert (released.wait_for (5s) == std::future_status::ready);
                    ++callbacks;
                })
              .result ()
              .value ());
    assert (callback_running.wait_for (1s) == std::future_status::ready);
    std::promise<runtime::foundation::operation_terminal_t> shutdown_terminal;
    auto shutdown_delivered = shutdown_terminal.get_future ();
    assert (node->native_node ()
              .transport ()
              .register_local_operation_async (
                runtime::foundation::operation_registry_t::clock_t::time_point::max (),
                [&] (runtime::foundation::operation_terminal_t result,
                     ::zlink::framework::result_t<zlink::message_t>) {
                    assert (detail::current_completion_owner () != nullptr);
                    ++callbacks;
                    shutdown_terminal.set_value (result);
                })
              .result ()
              .value ());
    // T08: A remains blocked while an unrelated operation reaches C1 and its
    // completion callback. A serial callback batch cannot satisfy this probe.
    std::promise<void> independent;
    auto independent_delivered = independent.get_future ();
    assert (node->native_node ()
              .transport ()
              .register_local_operation_async (
                runtime::foundation::operation_registry_t::clock_t::time_point::min (),
                [&] (auto result, ::zlink::framework::result_t<zlink::message_t>) {
                    assert (result == runtime::foundation::operation_terminal_t::timed_out);
                    independent.set_value ();
                })
              .result ()
              .value ());
    const bool independent_progress =
      independent_delivered.wait_for (1s) == std::future_status::ready;
    service.request_stop ();
    auto stopping = std::async (std::launch::async, [&] {
        stop_started.set_value ();
        service.stop ();
    });
    stop_started.get_future ().get ();
    release_callback.set_value ();
    assert (stopping.wait_for (5s) == std::future_status::ready);
    stopping.get ();
    assert (shutdown_delivered.wait_for (0s) == std::future_status::ready);
    assert (shutdown_delivered.get () == runtime::foundation::operation_terminal_t::shutdown);
    assert (independent_progress);
    assert (callbacks == 2 && node->pending_transport_operations () == 0);
}
