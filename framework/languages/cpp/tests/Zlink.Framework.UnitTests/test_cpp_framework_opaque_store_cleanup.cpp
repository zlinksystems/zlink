/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/shutdown_mesh_observation.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/manual_deadlines.hpp"
#include "../support/opaque_store_descriptor_fixture.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/execution/infrastructure_wait_guard.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/timers/async_delay.hpp"
#include <fstream>
#include <condition_variable>
#include <zlink/framework/contracts/configuration/app.hpp>

#include <gtest/gtest.h>
#include <zlink/framework/contracts/detail/handler_invocation.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <future>
#include <functional>
#include <limits>
#include <span>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "../support/opaque_store_creation_fixture.hpp"

namespace
{
using namespace std::chrono_literals;
using namespace zlink::framework;
using namespace zlink::framework::runtime;
using namespace zlink::framework::test::opaque_store;

void expect_cleanup3462_capacity_returned (bool active)
{
    in_memory_location_store_t opaque;
    provider_location_repository_t repository (opaque);
    repository.configure_release_wait (std::chrono::milliseconds::zero ());
    const auto owner = std::get<owner_lease_claimed_t> (
                         repository.claim_owner_lease ("cleanup-owner", 60s).result ().value ())
                         .token;
    const auto other = std::get<owner_lease_claimed_t> (
                         repository.claim_owner_lease ("other-owner", 60s).result ().value ())
                         .token;
    for (const auto &token : {owner, other}) {
        mesh_node_descriptor_t descriptor;
        descriptor.mesh_name = "cleanup";
        descriptor.rid = zlink::routing_id_t::from (token.owner_id);
        descriptor.lifecycle_generation = 1;
        descriptor.descriptor_revision = 1;
        descriptor.endpoint = "tcp://127.0.0.1:7001";
        descriptor.owner_id = token.owner_id;
        descriptor.lease_generation = token.lease_generation;
        descriptor.object_role = object_role_t::server;
        descriptor.state = framework_runtime_state_t::serving;
        descriptor.security_identity = "cleanup";
        descriptor.entry_spot_id = token.owner_id + "-entry";
        descriptor.object_capabilities = {{placement_object_kind_t::actor, "player",
                                           maintenance_policy_kind_t::disabled, false, 0, true}};
        descriptor.placement_weight = 100;
        descriptor.capacity.actors = {0, 0, 8};
        descriptor.activation_concurrency = {0, 128};
        ASSERT_EQ (location_write_status_t::stored,
                   repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status);
        object_reserve_request_t request{
          .key = {placement_object_kind_t::actor, token.owner_id},
          .intent = {.stable_type = "player"},
          .target = {.mesh_name = "cleanup",
                     .node_rid = node_rid_t::from_string (token.owner_id),
                     .node_lifecycle_generation = 1,
                     .owner = token},
          .creating_payload = {std::byte{1}},
          .capacity_bundle = {.actor_slots = 1}};
        const auto result = repository.reserve (request).result ().value ();
        ASSERT_TRUE (std::holds_alternative<object_reserved_t> (result));
        if (active) {
            const auto &reservation = std::get<object_reserved_t> (result);
            ASSERT_TRUE (std::holds_alternative<object_committed_t> (
              repository
                .commit ({request.key, reservation.fence,
                          ready_actor_record (request.key.global_id, request.intent.stable_type,
                                              descriptor.entry_spot_id.value (), request.target)})
                .result ()
                .value ()));
        }
    }
    EXPECT_EQ (0, repository.remove_all_by_owner ({owner.owner_id, owner.lease_generation + 1})
                    .result ()
                    .value ());
    const auto before = repository.list_mesh_nodes ("cleanup").result ().value ();
    for (const auto &descriptor : before.items) {
        EXPECT_EQ (active ? 1u : 0u, descriptor.capacity.actors.active);
        EXPECT_EQ (active ? 0u : 1u, descriptor.capacity.actors.reserved);
    }
    EXPECT_EQ (1, repository.remove_all_by_owner (owner).result ().value ());
    const auto after = repository.list_mesh_nodes ("cleanup").result ().value ();
    for (const auto &descriptor : after.items) {
        const bool kept = descriptor.owner_id == other.owner_id;
        EXPECT_EQ (active && kept ? 1u : 0u, descriptor.capacity.actors.active);
        EXPECT_EQ (!active && kept ? 1u : 0u, descriptor.capacity.actors.reserved);
    }
    EXPECT_EQ (0, repository.remove_all_by_owner (owner).result ().value ());
    EXPECT_TRUE (std::holds_alternative<authority_missing_t> (
      repository.read_authority (actor_authority_key (owner.owner_id)).result ().value ()));
    EXPECT_TRUE (std::holds_alternative<authority_snapshot_t> (
      repository.read_authority (actor_authority_key (other.owner_id)).result ().value ()));
    EXPECT_EQ (2u, repository.list_mesh_nodes ("cleanup").result ().value ().items.size ());
    EXPECT_TRUE (std::holds_alternative<owner_lease_found_t> (
      repository.read_owner_lease (owner.owner_id).result ().value ()));
}

TEST (ZLinkFrameworkOpaqueStoreProviders, ForceStop2646SweepDeletesAuthorityAndPreservesDescriptors)
{
    expect_cleanup3462_capacity_returned (false);
}
TEST (ZLinkFrameworkOpaqueStoreProviders, Cleanup3462ActiveSweepReturnsCapacity)
{
    expect_cleanup3462_capacity_returned (true);
}

void expect_cleanup3462_descriptor_deadline (bool expire)
{
    unanswered_descriptor_store_t opaque (unanswered_descriptor_store_t::phase_t::initial_read);
    provider_location_repository_t repository (opaque);
    repository.configure_release_wait (std::chrono::milliseconds::zero ());
    const auto owner = std::get<owner_lease_claimed_t> (
                         repository.claim_owner_lease ("deadline-owner", 60s).result ().value ())
                         .token;
    mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = "deadline";
    descriptor.rid = zlink::routing_id_t::from ("deadline-node");
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7001";
    descriptor.owner_id = owner.owner_id;
    descriptor.lease_generation = owner.lease_generation;
    descriptor.security_identity = "deadline";
    ASSERT_EQ (location_write_status_t::stored,
               repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    const auto deadline = std::chrono::steady_clock::now () + (expire ? 20ms : 30s);
    opaque.armed = true;
    auto removing =
      repository.remove_mesh_node ({descriptor.mesh_name, descriptor.rid}, owner, deadline);
    ASSERT_TRUE (opaque.held.task ().await_ready ());
    EXPECT_FALSE (removing.await_ready ());
    if (expire) {
        EXPECT_FALSE (removing.result_for (std::chrono::ceil<std::chrono::milliseconds> (
          deadline - std::chrono::steady_clock::now ())));
        EXPECT_GE (std::chrono::steady_clock::now (), deadline);
    }
    opaque.release.complete (result_t<void>::success ());
    const auto result = removing.result ();
    EXPECT_EQ (expire ? 0 : 1, opaque.delete_writes);
    if (expire) {
        ASSERT_FALSE (result);
        ASSERT_NE (nullptr, result.error ());
        EXPECT_EQ (framework_error_kind_t::deadline_exceeded, result.error ()->kind ());
    } else {
        EXPECT_EQ (location_write_status_t::stored, result.value ());
    }
    opaque.armed = false;
    EXPECT_EQ (expire ? 1u : 0u,
               repository.list_mesh_nodes ("deadline").result ().value ().items.size ());
}
TEST (ZLinkFrameworkOpaqueStoreProviders, Cleanup3462DescriptorReadAfterDeadlineStartsNoWrite)
{
    expect_cleanup3462_descriptor_deadline (true);
}
TEST (ZLinkFrameworkOpaqueStoreProviders, Cleanup3462DescriptorReadBeforeDeadlineRemovesDescriptor)
{
    expect_cleanup3462_descriptor_deadline (false);
}

struct owner_cleanup_probe_t
{
    std::atomic_bool armed{false};
    std::atomic_int calls{0};
    std::atomic_int destroyed{0};
    std::promise<void> entered;
    std::promise<void> disposed;
    task_completion_source_t<void> release;
};

class pending_owner_cleanup_store_t final : public location_store_t
{
  public:
    explicit pending_owner_cleanup_store_t (std::shared_ptr<owner_cleanup_probe_t> probe) :
        _probe (std::move (probe))
    {
    }

    ~pending_owner_cleanup_store_t () override
    {
        ++_probe->destroyed;
        _probe->disposed.set_value ();
    }

    task_t<store_read_result_t> read (store_key_t key) override
    {
        ++_probe->calls;
        return _inner.read (std::move (key));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        ++_probe->calls;
        return _inner.write (std::move (request));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        ++_probe->calls;
        if (request.prefix.starts_with ("authority") && _probe->armed.exchange (false)) {
            _probe->entered.set_value ();
            co_await _probe->release.task ();
            auto page = std::get<store_scan_page_t> (co_await _inner.scan (std::move (request)));
            page.next_cursor = store_scan_cursor_t{"late"};
            co_return page;
        }
        co_return co_await _inner.scan (std::move (request));
    }

  private:
    std::shared_ptr<owner_cleanup_probe_t> _probe;
    in_memory_location_store_t _inner;
};

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
TEST (ZLinkFrameworkOpaqueStoreProviders, LookupDoesNotWaitForRegistryTurn)
{
    service_collection_t services;
    services.add_singleton<int> (std::make_unique<int> (42));
    auto provider = services.build_provider ();
    std::promise<void> entered, release;
    auto started = entered.get_future ();
    auto resume = release.get_future ();
    auto holding = std::async (std::launch::async, [&] {
        detail::service_scope_access_t::with_registry_turn (provider, [&] {
            entered.set_value ();
            resume.wait ();
        });
    });
    started.wait ();
    auto lookup = std::async (std::launch::async, [&] { return provider.get_required<int> (); });
    const auto status = lookup.wait_for (1s);
    release.set_value ();
    holding.get ();
    EXPECT_EQ (status, std::future_status::ready);
    EXPECT_EQ (lookup.get (), 42);
}
#endif

TEST (ZLinkFrameworkOpaqueStoreProviders, StoreReleasePreservesAnInProgressResolution)
{
    service_collection_t services;
    std::promise<void> entered, release;
    auto started = entered.get_future ();
    auto resume = release.get_future ();
    services.add_factory<location_store_t> (
      [&] (service_provider_t &) -> std::shared_ptr<location_store_t> {
          entered.set_value ();
          resume.wait ();
          return std::make_shared<in_memory_location_store_t> ();
      },
      service_lifetime_t::singleton);
    auto consumer = services.build_provider ();
    auto owner = services.build_provider ();
    auto resolving = std::async (std::launch::async, [&] {
        return detail::service_scope_access_t::get_required_shared<location_store_t> (consumer);
    });
    started.wait ();
    detail::service_scope_access_t::release_store_instances (owner);
    release.set_value ();
    auto store = resolving.get ();
    std::weak_ptr<location_store_t> observed = store;
    EXPECT_TRUE (store);
    EXPECT_FALSE (owner.get<location_store_t> ());
    store.reset ();
    EXPECT_TRUE (observed.expired ());
}

TEST (ZLinkFrameworkOpaqueStoreProviders, ShutdownHandsOffUnresponsiveOwnerCleanup)
{
    auto probe = std::make_shared<owner_cleanup_probe_t> ();
    auto entered = probe->entered.get_future ();
    auto disposed = probe->disposed.get_future ();
    {
        auto app = app_t::create ();
        auto &options = app.add_zlink_framework ();
        options.add_location_store (std::make_shared<pending_owner_cleanup_store_t> (probe));
        std::jthread running ([&] { app.run (0, nullptr); });
        struct stop_on_exit_t
        {
            app_t &app;
            owner_cleanup_probe_t &probe;
            bool release_on_exit = true;
            ~stop_on_exit_t ()
            {
                if (release_on_exit)
                    probe.release.complete (result_t<void>::success ());
                app.request_stop ();
            }
        } guard{app, *probe};
        const auto ready_by = std::chrono::steady_clock::now () + 5s;
        while (!app.is_ready () && std::chrono::steady_clock::now () < ready_by)
            std::this_thread::yield ();
        ASSERT_TRUE (app.is_ready ());
        probe->armed = true;
        auto shutdown = app.shutdown (500ms);
        ASSERT_EQ (entered.wait_for (2s), std::future_status::ready);
        detail::deadline_scheduler_test_access_t::advance_to (std::chrono::steady_clock::now ()
                                                              + 500ms);
        const auto terminal = shutdown.result_for (10s);
        ASSERT_TRUE (terminal.has_value ()) << "Shutdown still waits for the Store terminal";
        ASSERT_TRUE (*terminal);
        EXPECT_EQ (terminal->value ().outcome, termination_outcome_t::force_stopped);
        EXPECT_EQ (terminal->value ().reason, termination_reason_t::teardown_failed);
        EXPECT_EQ (app.shutdown (500ms).result ().value ().reason, terminal->value ().reason);
        running.join ();
        EXPECT_EQ (probe->destroyed.load (), 0);
        const auto calls = probe->calls.load ();
        probe->release.complete (result_t<void>::success ());
        guard.release_on_exit = false;
        ASSERT_EQ (disposed.wait_for (2s), std::future_status::ready);
        EXPECT_EQ (probe->calls.load (), calls);
        EXPECT_EQ (probe->destroyed.load (), 1);
    }
}

void wait_until_shutdown_deadline_expired (detail::delay_owner_t &delays)
{
    std::mutex mutex;
    std::condition_variable changed;
    const auto token = delays.relocation_stop_token ();
    // Taking the mutex orders the notification after a waiter that already saw no stop.
    std::stop_callback wake (token, [&] {
        {
            const std::lock_guard lock (mutex);
        }
        changed.notify_all ();
    });
    std::unique_lock lock (mutex);
    changed.wait (lock, [&] { return token.stop_requested (); });
}

class shutdown_stage_probe_service_t final : public hosted_service_t,
                                             public hosted_service_lifecycle_t
{
  public:
    std::function<void ()> on_seal;
    std::function<bool (framework_runtime_state_t)> on_publish_descriptor;
    std::function<bool (std::chrono::steady_clock::time_point)> on_wait_for_accepted_callbacks;
    std::function<bool (std::chrono::steady_clock::time_point)> on_drain_sessions;

    task_t<void> start (service_provider_t &) override { co_return; }
    void stop () noexcept override {}

    void seal_application_dispatch () noexcept override
    {
        if (on_seal)
            on_seal ();
    }

    bool publish_descriptor_state (framework_runtime_state_t state) noexcept override
    {
        return on_publish_descriptor ? on_publish_descriptor (state) : true;
    }

    bool wait_for_accepted_callbacks_until (
      std::chrono::steady_clock::time_point deadline) noexcept override
    {
        return on_wait_for_accepted_callbacks ? on_wait_for_accepted_callbacks (deadline) : true;
    }

    bool drain_sessions_until (std::chrono::steady_clock::time_point deadline) noexcept override
    {
        return on_drain_sessions ? on_drain_sessions (deadline) : true;
    }
};

class pending_mesh_draining_store_t final : public location_store_t
{
  public:
    explicit pending_mesh_draining_store_t (std::shared_ptr<owner_cleanup_probe_t> probe) :
        _probe (std::move (probe))
    {
    }

    ~pending_mesh_draining_store_t () override
    {
        ++_probe->destroyed;
        _probe->disposed.set_value ();
    }

    task_t<store_read_result_t> read (store_key_t key) override
    {
        ++_probe->calls;
        return _inner.read (std::move (key));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        ++_probe->calls;
        return _inner.write (std::move (request));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        ++_probe->calls;
        if (request.prefix.starts_with ("mesh-node") && _probe->armed.exchange (false)) {
            _probe->entered.set_value ();
            co_await _probe->release.task ();
            co_return co_await _inner.scan (std::move (request));
        }
        co_return co_await _inner.scan (std::move (request));
    }

  private:
    std::shared_ptr<owner_cleanup_probe_t> _probe;
    in_memory_location_store_t _inner;
};

bool wait_ready_with_manual_renewal (app_t &app)
{
    const auto ready_by = std::chrono::steady_clock::now () + 5s;
    while (!app.is_ready () && std::chrono::steady_clock::now () < ready_by) {
        auto services = app.advanced ().services ().build_provider ();
        if (auto location = services.get<location_runtime_t> ();
            location && location->get ().current_owner_token ().has_value ()) {
            try {
                (void) location->get ().renew_owner_lease_once ();
            }
            catch (...) {
            }
        }
        std::this_thread::sleep_for (2ms);
    }
    return app.is_ready ();
}

TEST (ZLinkFrameworkOpaqueStoreProviders,
      ShutdownDrainingMarkersAfterDeadlineReportsDeadlineExceeded)
{
    auto app = app_t::create ();
    app.advanced ().services ().add_factory<location_runtime_t> (
      [] (service_provider_t &) -> std::unique_ptr<location_runtime_t> {
          throw std::runtime_error ("draining marker lookup failed");
      },
      service_lifetime_t::transient);
    const auto terminal = app.shutdown (20ms).result_for (10s);
    ASSERT_TRUE (terminal.has_value ());
    ASSERT_TRUE (*terminal);
    EXPECT_EQ (terminal->value ().outcome, termination_outcome_t::force_stopped);
    EXPECT_EQ (terminal->value ().reason, termination_reason_t::deadline_exceeded);
}

TEST (ZLinkFrameworkOpaqueStoreProviders,
      ShutdownMeshDescriptorStateAfterDeadlineReportsDeadlineExceeded)
{
    auto app = app_t::create ();
    auto &options = app.add_zlink_framework ();
    options.configure_locations ().owner_lease_renew_interval = 30s;
    options.configure_locations ().owner_lease_ttl = 60s;
    options.configure_locations ().owner_isolation_timeout = 120s;
    options.configure_locations ().owner_lease_fencing_margin =
      zlink::framework::test::short_owner_lease_fencing_margin;
    options.add_location_store (std::make_shared<in_memory_location_store_t> ());
    options.add_route_mesh ("shutdown-descriptor-deadline")
      .listen ("tcp://127.0.0.1:0")
      .set_routing_id (zlink::routing_id_t::from ("shutdown-descriptor-deadline"));
    auto probe = std::make_unique<shutdown_stage_probe_service_t> ();
    auto *delays =
      &app.advanced ().services ().build_provider ().get_required<detail::delay_owner_t> ();
    probe->on_seal = [delays] { wait_until_shutdown_deadline_expired (*delays); };
    app.add_hosted_service (std::move (probe));

    std::jthread running ([&] { app.run (0, nullptr); });
    // A failed assertion must stop the host before the thread above joins.
    struct stop_on_exit_t
    {
        app_t &app;
        ~stop_on_exit_t () { app.request_stop (); }
    } guard{app};
    ASSERT_TRUE (wait_ready_with_manual_renewal (app));
    zlink::framework::test::stop_mesh_observation (app);
    const auto terminal = app.shutdown (20ms).result_for (10s);
    ASSERT_TRUE (terminal.has_value ());
    ASSERT_TRUE (*terminal);
    EXPECT_EQ (terminal->value ().outcome, termination_outcome_t::force_stopped);
    EXPECT_EQ (terminal->value ().reason, termination_reason_t::deadline_exceeded);
}

TEST (ZLinkFrameworkOpaqueStoreProviders,
      ShutdownMeshDescriptorStateBeforeDeadlineFailureReportsTeardownFailed)
{
    auto app = app_t::create ();
    auto probe = std::make_unique<shutdown_stage_probe_service_t> ();
    probe->on_publish_descriptor = [] (framework_runtime_state_t state) {
        return state != framework_runtime_state_t::draining;
    };
    app.add_hosted_service (std::move (probe));
    const auto terminal = app.shutdown (5s).result_for (10s);
    ASSERT_TRUE (terminal.has_value ());
    ASSERT_TRUE (*terminal);
    EXPECT_EQ (terminal->value ().outcome, termination_outcome_t::force_stopped);
    EXPECT_EQ (terminal->value ().reason, termination_reason_t::teardown_failed);
}

TEST (ZLinkFrameworkOpaqueStoreProviders,
      ShutdownMeshDescriptorStateHandedOffStoreCallReportsTeardownFailed)
{
    auto probe = std::make_shared<owner_cleanup_probe_t> ();
    auto entered = probe->entered.get_future ();
    auto disposed = probe->disposed.get_future ();
    {
        auto app = app_t::create ();
        auto &options = app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = 30s;
        options.configure_locations ().owner_lease_ttl = 60s;
        options.configure_locations ().owner_isolation_timeout = 120s;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (std::make_shared<pending_mesh_draining_store_t> (probe));
        options.add_route_mesh ("shutdown-descriptor-handoff")
          .listen ("tcp://127.0.0.1:0")
          .set_routing_id (zlink::routing_id_t::from ("shutdown-descriptor-handoff"));
        auto stage_probe = std::make_unique<shutdown_stage_probe_service_t> ();
        stage_probe->on_seal = [probe] { probe->armed = true; };
        app.add_hosted_service (std::move (stage_probe));
        std::jthread running ([&] { app.run (0, nullptr); });
        struct stop_on_exit_t
        {
            app_t &app;
            owner_cleanup_probe_t &probe;
            bool release_on_exit = true;
            ~stop_on_exit_t ()
            {
                if (release_on_exit)
                    probe.release.complete (result_t<void>::success ());
                app.request_stop ();
            }
        } guard{app, *probe};
        ASSERT_TRUE (wait_ready_with_manual_renewal (app));
        // Only the deadline hands the pending call off, so it must leave the
        // shutdown thread time to enter the Store.
        auto shutdown = app.shutdown (1s);
        ASSERT_EQ (entered.wait_for (2s), std::future_status::ready);
        detail::deadline_scheduler_test_access_t::advance_to (std::chrono::steady_clock::now ()
                                                              + 1s);
        const auto terminal = shutdown.result_for (3s);
        ASSERT_TRUE (terminal.has_value ());
        ASSERT_TRUE (*terminal);
        EXPECT_EQ (terminal->value ().outcome, termination_outcome_t::force_stopped);
        EXPECT_EQ (terminal->value ().reason, termination_reason_t::teardown_failed);
        running.join ();
        EXPECT_EQ (probe->destroyed.load (), 0);
        probe->release.complete (result_t<void>::success ());
        guard.release_on_exit = false;
        ASSERT_EQ (disposed.wait_for (2s), std::future_status::ready);
        EXPECT_EQ (probe->destroyed.load (), 1);
    }
}

TEST (ZLinkFrameworkOpaqueStoreProviders, ShutdownAwaitsWorkSentThroughAnAlreadyCheckedService)
{
    for (const bool during_session_drain : {false, true}) {
        SCOPED_TRACE (during_session_drain);
        int earlier_checks = 0;
        bool sent = false;
        bool settled = false;
        bool settled_at_session_drain = false;
        auto app = app_t::create ();
        // The accepted handler sends through the earlier service, then ends.
        const auto send = [&] {
            EXPECT_GE (earlier_checks, 1);
            sent = true;
        };
        auto earlier = std::make_unique<shutdown_stage_probe_service_t> ();
        earlier->on_wait_for_accepted_callbacks = [&] (std::chrono::steady_clock::time_point) {
            ++earlier_checks;
            settled = sent;
            return true;
        };
        auto later = std::make_unique<shutdown_stage_probe_service_t> ();
        later->on_wait_for_accepted_callbacks = [&] (std::chrono::steady_clock::time_point) {
            if (!during_session_drain && !sent)
                send ();
            return true;
        };
        later->on_drain_sessions = [&] (std::chrono::steady_clock::time_point) {
            settled_at_session_drain = settled;
            if (during_session_drain)
                send ();
            return true;
        };
        app.add_hosted_service (std::move (earlier));
        app.add_hosted_service (std::move (later));
        const auto terminal = app.shutdown (5s).result_for (6s);
        ASSERT_TRUE (terminal.has_value ());
        ASSERT_TRUE (*terminal);
        EXPECT_TRUE (sent);
        EXPECT_EQ (settled_at_session_drain, !during_session_drain);
        EXPECT_TRUE (settled);
        EXPECT_EQ (terminal->value ().outcome, termination_outcome_t::stopped);
        EXPECT_EQ (terminal->value ().reason, termination_reason_t::none);
    }
}

TEST (ZLinkFrameworkOpaqueStoreProviders, ShutdownKeepsWaitingWhenOutboundWorkReappears)
{
    // The pending count changes between any two reads, so a decision that reads
    // it twice force-stops some of these hosts before their deadline.
    for (int host = 0; host < 20; ++host) {
        SCOPED_TRACE (host);
        auto app = app_t::create ();
        const auto pending =
          detail::channel_runtime_t::from (app.advanced ().zlink ().message_bus ())
            .outbound_pending_counter ();
        std::jthread sender ([pending] (std::stop_token stop) {
            while (!stop.stop_requested ()) {
                pending->fetch_add (1);
                pending->fetch_sub (1);
            }
        });
        const auto terminal = app.shutdown (30s).result_for (40s);
        ASSERT_TRUE (terminal.has_value ());
        ASSERT_TRUE (*terminal);
        EXPECT_EQ (terminal->value ().outcome, termination_outcome_t::stopped);
        EXPECT_EQ (terminal->value ().reason, termination_reason_t::none);
    }
}

TEST (ZLinkFrameworkOpaqueStoreProviders, ShutdownDrainSessionsClassifiesDeadlineAndPreDeadline)
{
    for (const bool expire : {true, false}) {
        SCOPED_TRACE (expire);
        auto app = app_t::create ();
        auto *delays =
          &app.advanced ().services ().build_provider ().get_required<detail::delay_owner_t> ();
        auto probe = std::make_unique<shutdown_stage_probe_service_t> ();
        probe->on_drain_sessions = [expire, delays] (std::chrono::steady_clock::time_point) {
            if (expire)
                wait_until_shutdown_deadline_expired (*delays);
            return false;
        };
        app.add_hosted_service (std::move (probe));
        const auto terminal = app.shutdown (expire ? 20ms : 5s).result_for (10s);
        ASSERT_TRUE (terminal.has_value ());
        ASSERT_TRUE (*terminal);
        EXPECT_EQ (terminal->value ().outcome, termination_outcome_t::force_stopped);
        EXPECT_EQ (terminal->value ().reason, expire ? termination_reason_t::deadline_exceeded
                                                     : termination_reason_t::teardown_failed);
    }
}

TEST (ZLinkFrameworkOpaqueStoreProviders, ShutdownCleanupOwnerThrowClassifiesDeadlineAndPreDeadline)
{
    for (const bool expire : {true, false}) {
        SCOPED_TRACE (expire);
        in_memory_location_store_t backing;
        provider_location_repository_t repository (backing);
        auto app = app_t::create ();
        auto *delays =
          &app.advanced ().services ().build_provider ().get_required<detail::delay_owner_t> ();
        auto lookups = std::make_shared<std::atomic_int> (0);
        app.advanced ().services ().add_factory<location_runtime_t> (
          [&repository, lookups] (service_provider_t &) -> std::unique_ptr<location_runtime_t> {
              if (lookups->fetch_add (1) == 0)
                  return std::make_unique<location_runtime_t> (repository, location_options_t{},
                                                               "owner-throw");
              throw std::runtime_error ("cleanup_owner lookup failed");
          },
          service_lifetime_t::transient);
        auto probe = std::make_unique<shutdown_stage_probe_service_t> ();
        probe->on_drain_sessions = [expire, delays] (std::chrono::steady_clock::time_point) {
            if (expire)
                wait_until_shutdown_deadline_expired (*delays);
            return true;
        };
        app.add_hosted_service (std::move (probe));
        const auto terminal = app.shutdown (expire ? 20ms : 5s).result_for (10s);
        ASSERT_TRUE (terminal.has_value ());
        ASSERT_TRUE (*terminal);
        EXPECT_EQ (terminal->value ().outcome, termination_outcome_t::force_stopped);
        EXPECT_EQ (terminal->value ().reason, expire ? termination_reason_t::deadline_exceeded
                                                     : termination_reason_t::teardown_failed);
    }
}
}

struct owner_renewal_probe_t
{
    std::atomic_bool armed{false};
    std::atomic_int renewal_writes{0};
    std::atomic_int owner_deletes{0};
    std::atomic_int destroyed{0};
    std::promise<void> entered;
    std::promise<void> disposed;
    task_completion_source_t<void> release;
    std::mutex events_mutex;
    std::vector<std::string> events;

    void record (std::string event)
    {
        std::lock_guard<std::mutex> lock (events_mutex);
        events.push_back (std::move (event));
    }
};

class pending_owner_renewal_store_t final : public location_store_t
{
  public:
    explicit pending_owner_renewal_store_t (std::shared_ptr<owner_renewal_probe_t> probe) :
        _probe (std::move (probe))
    {
    }

    ~pending_owner_renewal_store_t () override
    {
        ++_probe->destroyed;
        _probe->disposed.set_value ();
    }

    task_t<store_read_result_t> read (store_key_t key) override
    {
        return _inner.read (std::move (key));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        bool is_owner_put = false;
        bool is_owner_delete = false;
        for (const auto &mutation : request.mutations) {
            if (const auto *put = std::get_if<store_put_t> (&mutation);
                put && put->key.value.find ("owner-lease") != std::string::npos)
                is_owner_put = true;
            if (const auto *del = std::get_if<store_delete_t> (&mutation);
                del && del->key.value.find ("owner-lease") != std::string::npos)
                is_owner_delete = true;
        }
        if (is_owner_delete) {
            _probe->record ("owner_delete_started");
            ++_probe->owner_deletes;
        } else if (is_owner_put) {
            bool has_version_cond = false;
            for (const auto &cond : request.conditions) {
                if (std::holds_alternative<store_version_condition_t> (cond))
                    has_version_cond = true;
            }
            if (has_version_cond) {
                ++_probe->renewal_writes;
                if (_probe->armed.exchange (false)) {
                    _probe->entered.set_value ();
                    co_await _probe->release.task ();
                    auto result = co_await _inner.write (std::move (request));
                    _probe->record ("renewal_completed");
                    co_return result;
                }
            }
        }
        co_return co_await _inner.write (std::move (request));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return _inner.scan (std::move (request));
    }

  private:
    std::shared_ptr<owner_renewal_probe_t> _probe;
    in_memory_location_store_t _inner;
};

TEST (ZLinkFrameworkOpaqueStoreProviders, HostShutdownWaitsForActiveRenewalBeforeDeadline)
{
    auto probe = std::make_shared<owner_renewal_probe_t> ();
    auto entered = probe->entered.get_future ();
    auto disposed = probe->disposed.get_future ();
    {
        auto app = app_t::create ();
        auto &options = app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_ttl = 30s;
        options.configure_locations ().owner_isolation_timeout = 60s;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (std::make_shared<pending_owner_renewal_store_t> (probe));
        std::promise<void> draining_entered;
        auto draining = draining_entered.get_future ();
        auto stage_probe = std::make_unique<shutdown_stage_probe_service_t> ();
        stage_probe->on_drain_sessions =
          [&draining_entered] (std::chrono::steady_clock::time_point) {
              draining_entered.set_value ();
              return true;
          };
        app.add_hosted_service (std::move (stage_probe));
        std::jthread running ([&] { app.run (0, nullptr); });
        struct stop_on_exit_t
        {
            app_t &app;
            owner_renewal_probe_t &probe;
            bool release_on_exit = true;
            ~stop_on_exit_t ()
            {
                if (release_on_exit)
                    probe.release.complete (result_t<void>::success ());
                app.request_stop ();
            }
        } guard{app, *probe};
        const auto ready_by = std::chrono::steady_clock::now () + 5s;
        while (!app.is_ready () && std::chrono::steady_clock::now () < ready_by)
            std::this_thread::yield ();
        ASSERT_TRUE (app.is_ready ());
        probe->armed = true;
        ASSERT_EQ (entered.wait_for (3s), std::future_status::ready);
        auto shutdown = app.shutdown (5s);
        ASSERT_EQ (draining.wait_for (3s), std::future_status::ready);
        // Shutdown must wait for the in-flight renewal instead of handing it off early.
        EXPECT_FALSE (shutdown.result_for (50ms).has_value ());
        EXPECT_EQ (probe->owner_deletes.load (), 0);
        const auto writes_at_stop = probe->renewal_writes.load ();
        // Release the in-flight renewal well before the shutdown deadline.
        probe->release.complete (result_t<void>::success ());
        guard.release_on_exit = false;
        const auto terminal = shutdown.result_for (5s);
        ASSERT_TRUE (terminal.has_value ());
        ASSERT_TRUE (*terminal);
        EXPECT_EQ (terminal->value ().outcome, termination_outcome_t::stopped);
        EXPECT_EQ (terminal->value ().reason, termination_reason_t::none);
        EXPECT_GE (probe->owner_deletes.load (), 1);
        EXPECT_EQ (probe->renewal_writes.load (), writes_at_stop);
        {
            std::lock_guard<std::mutex> lock (probe->events_mutex);
            const auto renewal_it =
              std::find (probe->events.begin (), probe->events.end (), "renewal_completed");
            const auto delete_it =
              std::find (probe->events.begin (), probe->events.end (), "owner_delete_started");
            ASSERT_NE (renewal_it, probe->events.end ());
            ASSERT_NE (delete_it, probe->events.end ());
            EXPECT_LT (renewal_it, delete_it);
        }
        running.join ();
        ASSERT_EQ (disposed.wait_for (2s), std::future_status::ready);
    }
}

TEST (ZLinkFrameworkOpaqueStoreProviders,
      HostShutdownReportsTeardownFailedWhenRenewalExceedsDeadline)
{
    auto probe = std::make_shared<owner_renewal_probe_t> ();
    auto entered = probe->entered.get_future ();
    auto disposed = probe->disposed.get_future ();
    {
        auto app = app_t::create ();
        auto &options = app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_ttl = 30s;
        options.configure_locations ().owner_isolation_timeout = 60s;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (std::make_shared<pending_owner_renewal_store_t> (probe));
        std::jthread running ([&] { app.run (0, nullptr); });
        struct stop_on_exit_t
        {
            app_t &app;
            owner_renewal_probe_t &probe;
            bool release_on_exit = true;
            ~stop_on_exit_t ()
            {
                if (release_on_exit)
                    probe.release.complete (result_t<void>::success ());
                app.request_stop ();
            }
        } guard{app, *probe};
        const auto ready_by = std::chrono::steady_clock::now () + 5s;
        while (!app.is_ready () && std::chrono::steady_clock::now () < ready_by)
            std::this_thread::yield ();
        ASSERT_TRUE (app.is_ready ());
        probe->armed = true;
        ASSERT_EQ (entered.wait_for (3s), std::future_status::ready);
        auto shutdown = app.shutdown (150ms);
        const auto terminal = shutdown.result_for (5s);
        ASSERT_TRUE (terminal.has_value ());
        ASSERT_TRUE (*terminal);
        EXPECT_EQ (terminal->value ().outcome, termination_outcome_t::force_stopped);
        EXPECT_EQ (terminal->value ().reason, termination_reason_t::teardown_failed);
        EXPECT_EQ (probe->owner_deletes.load (), 0);
        running.join ();
        EXPECT_EQ (probe->destroyed.load (), 0);
        probe->release.complete (result_t<void>::success ());
        guard.release_on_exit = false;
        ASSERT_EQ (disposed.wait_for (2s), std::future_status::ready);
        EXPECT_EQ (probe->destroyed.load (), 1);
    }
}
