/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/shutdown_mesh_observation.hpp"
#include "../support/actor_maintenance_join_actors.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "runtime/host/host_relocation_test_probe.hpp"
#include "runtime/host/app_internal.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/actor_maintenance_join_stream_fixture.hpp"
#include "../support/host_lifecycle_wait.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <algorithm>
#include <future>
#include "runtime/host/hosted_service_lifecycle.hpp"
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::test::actor_maintenance_join
{
constexpr std::size_t status_observation_capacity = 32;

class publication_gate_t final : public fw::hosted_service_t,
                                 public fw::runtime::hosted_service_lifecycle_t
{
  public:
    fw::task_t<void> start (fw::service_provider_t &) override { co_return; }
    void stop () noexcept override {}
    bool publish_descriptor_state (fw::framework_runtime_state_t state) noexcept override
    {
        if (state != fw::framework_runtime_state_t::relocating || attempts.fetch_add (1) != 0)
            return true;
        entered.set_value ();
        release.get_future ().wait ();
        return false;
    }

    std::promise<void> entered;
    std::promise<void> release;
    std::atomic<int> attempts{0};
};

void verify_relocation_callback (bool await_inside)
{
    host_t host;
    auto service = std::make_unique<publication_gate_t> ();
    auto &gate = *service;
    host.app.add_hosted_service (std::move (service));
    host.start ();
    ASSERT_TRUE (ready (host));
    const auto request = [&] {
        return host.app.relocate (
          {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    };
    auto first = request ();
    auto entered = gate.entered.get_future ().wait_for (wait_budget);
    std::promise<fw::task_t<fw::relocation_result_t>> next;
    auto follow_up = next.get_future ();
    fw::detail::observe_task_terminal (first, [&] (const auto &result) {
        try {
            EXPECT_EQ (result.value ().outcome, fw::relocation_outcome_t::blocked);
            EXPECT_EQ (result.value ().reason, fw::relocation_reason_t::store_unavailable);
            auto task = request ();
            if (await_inside)
                EXPECT_TRUE (task.result_for (wait_budget).has_value ());
            next.set_value (std::move (task));
        }
        catch (...) {
            next.set_exception (std::current_exception ());
        }
    });
    gate.release.set_value ();
    EXPECT_EQ (entered, std::future_status::ready);
    const auto status = follow_up.wait_for (wait_budget * 2);
    EXPECT_EQ (status, std::future_status::ready);
    const auto moved = follow_up.get ().result_for (wait_budget);
    ASSERT_TRUE (moved && *moved);
    EXPECT_EQ (moved->value ().outcome, fw::relocation_outcome_t::relocated);
    const auto repeated = request ().result_for (wait_budget);
    ASSERT_TRUE (repeated && *repeated);
    EXPECT_EQ (repeated->value ().outcome, moved->value ().outcome);
    EXPECT_EQ (repeated->value ().reason, moved->value ().reason);
    EXPECT_EQ (repeated->value ().mode, moved->value ().mode);
    EXPECT_EQ (repeated->value ().effective_target_application_version,
               moved->value ().effective_target_application_version);
    EXPECT_EQ (gate.attempts.load (), 2);
    EXPECT_EQ (host.app.shutdown (wait_budget).result ().value ().outcome,
               fw::termination_outcome_t::stopped);
}

TEST (ActorMaintenanceJoin, HostRelocationSectionSixCallback)
{
    verify_relocation_callback (false);
}

TEST (ActorMaintenanceJoin, HostRelocationSectionSixCallbackResult)
{
    verify_relocation_callback (true);
}

TEST (ActorMaintenanceJoin, HostRelocationSectionSixWorkers)
{
    fw::detail::app_state_t::relocation_operation_t operation;
    std::promise<void> release;
    auto gate = release.get_future ().share ();
    {
        std::lock_guard lock (operation.mutex);
        operation.start_worker_locked ([gate] { gate.wait (); });
    }
    for (int i = 0; i != 4; ++i) {
        std::future<void> *worker;
        {
            std::lock_guard lock (operation.mutex);
            operation.start_worker_locked ([] {});
            worker = &operation.workers.back ();
        }
        // Only this worker runs the reaper while the original is held.
        if (worker->wait_for (wait_budget) != std::future_status::ready) {
            ADD_FAILURE () << "worker completion must be independent";
            break;
        }
        std::lock_guard lock (operation.mutex);
        EXPECT_EQ (operation.workers.size (), 2u);
    }
    release.set_value ();
    operation.join_workers ();
    EXPECT_TRUE (operation.workers.empty ());
}

enum class policy_subject_t
{
    actor,
    spot,
    member
};

void verify_local_policy (policy_subject_t subject)
{
    auto evidence = std::make_shared<observations_t> ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t source;
    configure (source, evidence, first_rid, store, 1s, 0, subject == policy_subject_t::member);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    if (subject != policy_subject_t::actor)
        ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                       .get_or_create (fw::spot_id_t (local_spot), room_type)
                       .timeout (wait_budget)
                       .async ()
                       .result ());
    if (subject != policy_subject_t::spot) {
        ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                       .get_or_create (fw::actor_id_t (actor_id), actor_type)
                       .timeout (wait_budget)
                       .async ()
                       .result ());
        if (subject == policy_subject_t::member)
            ASSERT_TRUE (
              move_to (services.get_required<fw::actor_client_t> (), *evidence, local_spot, 1));
        const auto state =
          fw::detail::mesh_node_runtime_t::registrations (source.app.advanced ().zlink ())
            .front ()
            ->spot_state;
        state->lane.run_sync ([&] {
            state->actor_factories.at (actor_type).relocation.kind =
              fw::detail::factory_relocation_kind_t::disabled;
        });
    }
    const auto blocked =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (blocked);
    EXPECT_EQ (blocked.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (blocked.value ().reason, fw::relocation_reason_t::relocation_disabled);
    EXPECT_EQ (source.app.runtime_state (), fw::framework_runtime_state_t::serving);
}

TEST (ActorMaintenanceJoin, HostRelocationSectionFourActor)
{
    verify_local_policy (policy_subject_t::actor);
}

TEST (ActorMaintenanceJoin, HostRelocationSectionFourSpot)
{
    verify_local_policy (policy_subject_t::spot);
}

TEST (ActorMaintenanceJoin, HostRelocationSectionFourMember)
{
    verify_local_policy (policy_subject_t::member);
}

class shutdown_order_t final : public fw::hosted_service_t,
                               public fw::runtime::hosted_service_lifecycle_t
{
  public:
    explicit shutdown_order_t (bool expire) : expire (expire) {}
    fw::task_t<void> start (fw::service_provider_t &) override { co_return; }
    void stop () noexcept override {}
    bool wait_for_accepted_callbacks_until (
      std::chrono::steady_clock::time_point deadline) noexcept override
    {
        if (expire)
            std::this_thread::sleep_until (deadline);
        return false;
    }
    void cancel_execution_waits () noexcept override { cancelled.store (true); }
    void wait_for_application_return () noexcept override { observed.store (closed.load ()); }
    const bool expire;
    std::atomic_bool cancelled{false};
    std::atomic_bool closed{false};
    std::atomic_bool observed{false};
};

void verify_shutdown_order (bool expire)
{
    auto evidence = std::make_shared<observations_t> ();
    auto service = std::make_unique<shutdown_order_t> (expire);
    auto &order = *service;
    evidence->closing_hook = [&order] () -> fw::task_t<void> {
        order.closed.store (order.cancelled.load ());
        co_return;
    };
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t host;
    configure (host, evidence, first_rid, store);
    host.app.add_hosted_service (std::move (service));
    host.start ();
    ASSERT_TRUE (ready (host));
    auto services = host.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                   .timeout (wait_budget)
                   .async ()
                   .result ());
    if (expire)
        fw::test::stop_mesh_observation (host.app);
    const auto stopped = host.app.shutdown (expire ? 1s : wait_budget).result ();
    ASSERT_TRUE (stopped);
    EXPECT_EQ (stopped.value ().outcome, fw::termination_outcome_t::force_stopped);
    EXPECT_EQ (stopped.value ().reason, expire ? fw::termination_reason_t::deadline_exceeded
                                               : fw::termination_reason_t::teardown_failed);
    EXPECT_TRUE (order.closed.load ());
    EXPECT_TRUE (order.observed.load ());
    std::lock_guard lock (evidence->mutex);
    ASSERT_EQ (evidence->closings.size (), 1);
    EXPECT_EQ (evidence->closings.front ().first, fw::spot_close_reason_t::host_shutdown);
}

TEST (ActorMaintenanceJoin, HostRelocationSectionFourteenDeadline)
{
    verify_shutdown_order (true);
}

TEST (ActorMaintenanceJoin, HostRelocationSectionFourteenTeardown)
{
    verify_shutdown_order (false);
}

TEST (ActorMaintenanceJoin, HostRelocationSectionFourteenInventory)
{
    auto evidence = std::make_shared<observations_t> ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t host;
    configure (host, evidence, first_rid, store);
    host.start ();
    ASSERT_TRUE (ready (host));
    auto services = host.app.advanced ().services ().build_provider ();
    for (const auto *id : {"one", "two"})
        ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                       .get_or_create (fw::spot_id_t (id), room_type)
                       .timeout (wait_budget)
                       .async ()
                       .result ());
    const auto state =
      fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
        .front ()
        ->spot_state;
    const auto transfers = state->actor_transfer_coordinator;
    ASSERT_TRUE (transfers->try_reserve_source ("other", "tx"));
    ASSERT_TRUE (transfers->try_begin_source_remote ("other", "tx", 1));
    ASSERT_FALSE (transfers->wait_for_source_completions ().await_ready ());
    std::stop_source cleanup;
    cleanup.request_stop ();
    const auto closed = fw::detail::spot_node_runtime_t (state).close_all_spots (
      std::chrono::steady_clock::now (), std::chrono::system_clock::now (), cleanup);
    transfers->cancel_move ("other");
    EXPECT_FALSE (closed);
    // Inspect the shutdown stage before host destruction can close leftover Spots.
    std::lock_guard lock (evidence->mutex);
    ASSERT_EQ (evidence->closings.size (), 2);
    for (const auto &closing : evidence->closings)
        EXPECT_EQ (closing.first, fw::spot_close_reason_t::host_shutdown);
}

TEST (ActorMaintenanceJoin, HostShutdownClosesOccupiedUserSpot)
{
    auto evidence_owner = std::make_shared<observations_t> ();
    auto &evidence = *evidence_owner;
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t host;
    configure (host, evidence_owner, first_rid, store);
    host.start ();
    ASSERT_TRUE (ready (host));
    auto services = host.app.advanced ().services ().build_provider ();
    for (const auto &registration :
         fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())) {
        auto state = registration->spot_state;
        state->lane
          .run ([&] {
              const auto original = state->close_actor_authority;
              state->close_actor_authority = [original, &evidence] (const auto &actor,
                                                                    std::string version) {
                  {
                      std::lock_guard lock (evidence.mutex);
                      ++evidence.destroy_callbacks;
                  }
                  return original (actor, std::move (version));
              };
          })
          .get ();
    }
    const auto created = services.get_required<fw::spot_manager_t> ()
                           .get_or_create (fw::spot_id_t (local_spot), room_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (created);
    ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .timeout (wait_budget)
                   .async ()
                   .result ());
    ASSERT_TRUE (move_to (services.get_required<fw::actor_client_t> (), evidence, local_spot, 1));
    const auto explicit_close =
      services.get_required<fw::spot_manager_t> ().close (created.value ().spot).result ();
    ASSERT_TRUE (explicit_close);
    EXPECT_FALSE (explicit_close.value ());
    fw::runtime::provider_location_repository_t repository (*store);
    const auto before =
      repository.read_authority (fw::runtime::actor_authority_key (actor_id)).result ().value ();
    ASSERT_TRUE (std::holds_alternative<fw::authority_snapshot_t> (before));
    const auto mesh_name = std::get<fw::authority_snapshot_t> (before).allocation.target.mesh_name;
    ASSERT_EQ (1u, repository.list_mesh_nodes (mesh_name).result ().value ().items.size ());
    const auto stopped = host.app.shutdown (wait_budget).result ().value ();
    EXPECT_EQ (stopped.outcome, fw::termination_outcome_t::stopped);
    EXPECT_EQ (stopped.reason, fw::termination_reason_t::none);
    {
        std::lock_guard callback_lock (evidence.mutex);
        EXPECT_EQ (evidence.destroy_callbacks, 0);
    }
    const auto after =
      repository.read_authority (fw::runtime::actor_authority_key (actor_id)).result ().value ();
    EXPECT_TRUE (std::holds_alternative<fw::authority_missing_t> (after));
    EXPECT_TRUE (repository.list_mesh_nodes (mesh_name).result ().value ().items.empty ());
    std::lock_guard lock (evidence.mutex);
    ASSERT_EQ (evidence.closings.size (), 1);
    EXPECT_EQ (evidence.closings.front ().first, fw::spot_close_reason_t::host_shutdown);
    EXPECT_EQ (evidence.closings.front ().second, 0);
    EXPECT_EQ (evidence.destroyed.size (), 1);
    EXPECT_EQ (evidence.destroy_callbacks, 0);
}

TEST (ActorMaintenanceJoin, HostShutdownDrainsAcceptedSpotTurnsBeforeOnClosing)
{
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto original = std::make_shared<observations_t> ();
    auto restored = std::make_shared<observations_t> ();
    auto before = original->ordinary_spot = std::make_shared<ordinary_spot_observation_t> ();
    auto after = restored->ordinary_spot = std::make_shared<ordinary_spot_observation_t> ();
    after->held_value = 2;
    restored->closing_hook = [after] () -> fw::task_t<void> {
        after->handled.push_back (4);
        co_return;
    };
    host_t source, target;
    struct release_t
    {
        std::shared_ptr<ordinary_spot_observation_t> gate;
        ~release_t () { gate->release.complete (fw::result_t<void>::success ()); }
    };
    release_t source_release{before}, target_release{after};
    configure (source, original, first_rid, store, 1s, 0, true);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                   .async ()
                   .result ());
    configure (target, restored, second_rid, store, 1s, 0, true);
    target.start ();
    ASSERT_TRUE (ready (target));
    ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> ()));
    auto queue = [] (host_t &host) {
        const auto state =
          fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
            .front ()
            ->spot_state;
        return state->lane
          .run ([&] {
              return fw::detail::spot_context_access_t::state (
                       state->spot_contexts_by_id.at (local_spot))
                ->serial_queue;
          })
          .get ();
    };
    auto route = source.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    const auto spot = fw::spot_id_t (local_spot);
    auto moving = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] { return source.app.runtime_state () == fw::framework_runtime_state_t::relocating; },
      wait_budget));
    ASSERT_TRUE (route.send_to_spot (spot, ready_t{}).async ().result ());
    ASSERT_TRUE (before->entered.task ().result_for (wait_budget));
    // pending_count includes the running turn on each node.
    auto source_queue = queue (source);
    ASSERT_TRUE (route.send_to_spot (spot, probe_t{2}).async ().result ());
    ASSERT_TRUE (route.send_to_spot (spot, probe_t{3}).async ().result ());
    ASSERT_TRUE (route.send_to_spot (spot, probe_t{5}).async ().result ());
    using lane = fw::runtime::serial_work_lane_t;
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] { return source_queue->pending_count (lane::application) == 4; }, wait_budget));
    before->release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (after->entered.task ().result_for (wait_budget));
    const auto moved = moving.result_for (wait_budget);
    ASSERT_TRUE (moved && *moved);
    ASSERT_EQ (moved->value ().outcome, fw::relocation_outcome_t::relocated);
    auto target_queue = queue (target);
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] { return target_queue->pending_count (lane::application) == 3; }, wait_budget));
    auto stopping = target.app.shutdown (wait_budget);
    ASSERT_EQ (target.app.runtime_state (), fw::framework_runtime_state_t::draining);
    EXPECT_EQ (target_queue->pending_count (lane::lifecycle), 0u);
    after->release.complete (fw::result_t<void>::success ());
    const auto stopped = stopping.result_for (wait_budget);
    ASSERT_TRUE (stopped && *stopped);
    EXPECT_EQ (stopped->value ().outcome, fw::termination_outcome_t::stopped);
    EXPECT_TRUE (std::ranges::find (after->handled, 3) != after->handled.end ());
    EXPECT_TRUE (std::ranges::find (after->handled, 5) != after->handled.end ());
    EXPECT_EQ (after->handled, (std::vector<int>{2, 3, 5, 4}));
}

TEST (ActorMaintenanceJoin, RelocationPublishesSafeToShutdown)
{
    constexpr auto follow_duration = 1s;
    auto evidence_owner = std::make_shared<observations_t> ();
    auto &evidence = *evidence_owner;
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t source, target;
    configure (source, evidence_owner, first_rid, store, follow_duration);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .timeout (wait_budget)
                   .async ()
                   .result ());
    configure (target, evidence_owner, second_rid, store, follow_duration);
    target.start ();
    ASSERT_TRUE (ready (target));
    ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> ()));
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<fw::framework_runtime_status_t> statuses;
    auto &runtime = services.get_required<fw::framework_runtime_t> ();
    const auto initial_callbacks = [&] {
        std::lock_guard lock (evidence.mutex);
        return std::pair{evidence.entry_joined, evidence.entry_left};
    }();
    auto observation = runtime.observe (status_observation_capacity, [&] (const auto &event) {
        {
            std::lock_guard lock (mutex);
            statuses.push_back (event.status);
        }
        changed.notify_all ();
    });
    const auto relocated =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ()
        .value ();
    ASSERT_EQ (relocated.outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.reason);
    std::unique_lock lock (mutex);
    EXPECT_TRUE (changed.wait_for (lock, wait_budget, [&] {
        return std::ranges::any_of (statuses, [] (const auto &status) {
            return status.state == fw::framework_runtime_state_t::relocated
                   && status.safe_to_shutdown;
        });
    }));
    lock.unlock ();
    EXPECT_TRUE (runtime.status ().safe_to_shutdown);
    {
        std::lock_guard status_lock (mutex);
        // A slow host can end Message Follow before this thread reads the status, so the
        // completed relocation that is not yet safe is taken from the published order.
        const auto unsafe = std::ranges::find_if (statuses, [] (const auto &status) {
            return status.state == fw::framework_runtime_state_t::relocated
                   && status.relocation_result && !status.safe_to_shutdown;
        });
        const auto safe = std::ranges::find_if (statuses, [] (const auto &status) {
            return status.state == fw::framework_runtime_state_t::relocated
                   && status.safe_to_shutdown;
        });
        ASSERT_NE (unsafe, statuses.end ());
        ASSERT_NE (safe, statuses.end ());
        EXPECT_LT (unsafe->sequence, safe->sequence);
    }
    observation->close ();
    auto target_services = target.app.advanced ().services ().build_provider ();
    auto &client = target_services.get_required<fw::actor_client_t> ();
    const auto reply = client.request (fw::actor_id_t (actor_id), probe_t{instance_probe})
                         .timeout (wait_budget)
                         .async<probe_t> ()
                         .result ();
    ASSERT_TRUE (reply);
    EXPECT_EQ (reply.value ().value, 2);
    {
        std::lock_guard evidence_lock (evidence.mutex);
        EXPECT_EQ (evidence.entry_joined, initial_callbacks.first);
        EXPECT_EQ (evidence.entry_left, initial_callbacks.second);
    }
}

enum class source_exit_t
{
    lost,
    actor_cleanup,
    spot_cleanup,
    preserve_actor,
    preserve_spot,
    rejected_spot,
    partial,
    shutdown
};

void verify_source_after_relocation (source_exit_t action, bool second_mesh)
{
    using state_t = fw::framework_runtime_state_t;
    auto evidence = std::make_shared<observations_t> ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    const bool preserve =
      action == source_exit_t::preserve_actor || action == source_exit_t::preserve_spot;
    const bool rejected = action == source_exit_t::rejected_spot;
    const bool spot =
      action == source_exit_t::spot_cleanup || action == source_exit_t::preserve_spot || rejected;
    std::atomic<int> cancellations{0};
    std::atomic<int> transfers{0};
    std::atomic<int> retirements{0};
    std::atomic<bool> drained{false};
    struct reset_probes_t
    {
        ~reset_probes_t ()
        {
            fw::runtime::reject_boundary_probe = {};
            fw::runtime::source_authority_lost_probe = {};
            fw::runtime::actor_settlement_probe = {};
            fw::runtime::source_retirement_probe = {};
        }
    } reset;
    host_t source, target;
    constexpr auto other_mesh = "other-actors";
    const auto setup = [&] (host_t &host, const std::string &rid) {
        configure (host, evidence, rid, store, default_follow_duration, 0, true);
        if (second_mesh) {
            host.app.add_zlink_framework ()
              .add_route_mesh (other_mesh)
              .set_object_role (fw::object_role_t::server)
              .set_routing_id (zlink::routing_id_t::from (rid + "-other"))
              .listen ("tcp://127.0.0.1:0")
              .add_entry_spot<entry_t> ([evidence] (fw::entry_spot_context_t context) {
                  return std::make_shared<entry_t> (std::move (context), evidence);
              })
              .add_actor_factory<actor_t, factory_t> (
                actor_type, std::make_shared<factory_t> (evidence),
                [] (auto &factory) { factory.recreate_on_relocation (); });
        }
        host.start ();
    };
    if (action == source_exit_t::lost) {
        fw::runtime::actor_settlement_probe = [] (auto &unit) {
            unit.terminal = fw::runtime::stateful::relocation_terminal_t::data_lost;
            unit.reason = fw::runtime::stateful::relocation_reason_t::authority_conflict;
        };
    }
    if (rejected) {
        evidence->reject_room_restore = true;
        fw::runtime::source_authority_lost_probe = [&] {
            ++cancellations;
            return true;
        };
    }
    if (preserve || action == source_exit_t::partial)
        fw::runtime::reject_boundary_probe = [&] { return ++transfers == (preserve ? 1 : 2); };
    fw::runtime::source_retirement_probe = [&] {
        if (++retirements != 1 || action == source_exit_t::partial)
            return;
        if (action == source_exit_t::shutdown) {
            (void) source.app.shutdown (wait_budget);
            drained = source.app.runtime_state () == state_t::draining;
            return;
        }
        throw std::runtime_error ("Source retirement failed");
    };

    setup (source, first_rid);
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    if (!spot) {
        ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                       .get_or_create (fw::actor_id_t (actor_id), actor_type)
                       .in_mesh (second_mesh ? other_mesh : mesh_name)
                       .timeout (wait_budget)
                       .async ()
                       .result ());
    }
    if (action == source_exit_t::shutdown || action == source_exit_t::partial) {
        ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                       .get_or_create (fw::actor_id_t ("remaining"), actor_type)
                       .in_mesh (mesh_name)
                       .timeout (wait_budget)
                       .async ()
                       .result ());
    }
    if (spot) {
        ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                       .get_or_create (fw::spot_id_t (local_spot), room_type)
                       .in_mesh (mesh_name)
                       .timeout (wait_budget)
                       .async ()
                       .result ());
    }
    setup (target, second_rid);
    ASSERT_TRUE (ready (target));
    auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
    ASSERT_TRUE (peer_ready (routes));
    if (second_mesh)
        ASSERT_TRUE (host_lifecycle::wait_until (
          [&] {
              const auto peers = routes.snapshot (other_mesh);
              return peers && peers->ready_peer_count > 0;
          },
          wait_budget));

    auto moving = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    if (spot) {
        ASSERT_TRUE (host_lifecycle::wait_until (
          [&] { return source.app.runtime_state () == state_t::relocating; }, wait_budget));
        auto client = source.app.advanced ().zlink ().route_client (
          services.get_required<fw::serializer_registry_t> ());
        ASSERT_TRUE (
          client.send_to_spot (fw::spot_id_t (local_spot), ready_t{}).async ().result ());
    }
    const auto result = moving.result_for (wait_budget);
    ASSERT_TRUE (result.has_value ());
    ASSERT_TRUE (*result);
    EXPECT_EQ (result->value ().outcome, fw::relocation_outcome_t::blocked);
    if (preserve || action == source_exit_t::partial) {
        EXPECT_EQ (transfers.load (), preserve ? 1 : 2);
        EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::relocation_failed);
    }
    if (rejected) {
        EXPECT_EQ (cancellations.load (), 1);
        EXPECT_EQ (transfers.load (), 0);
        EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::relocation_failed);
    }
    EXPECT_EQ (retirements.load (), action == source_exit_t::lost || preserve || rejected ? 0 : 1);
    fw::runtime::provider_location_repository_t repository (*store);
    if (action == source_exit_t::shutdown) {
        EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::shutdown_requested);
        EXPECT_TRUE (drained.load ());
        const auto stopped = source.app.shutdown (wait_budget).result ().value ();
        EXPECT_EQ (stopped.outcome, fw::termination_outcome_t::stopped);
        EXPECT_EQ (source.app.runtime_state (), state_t::stopped);
    } else if (preserve) {
        EXPECT_EQ (source.app.runtime_state (), state_t::serving);
    } else {
        EXPECT_EQ (source.app.runtime_state (), state_t::error);
    }
    for (const auto &name : {mesh_name, other_mesh}) {
        const auto descriptors = repository.list_mesh_nodes (name).result ().value ();
        for (const auto &item : descriptors.items) {
            if (item.rid.to_string () == first_rid
                || item.rid.to_string () == std::string (first_rid) + "-other")
                EXPECT_EQ (item.state == state_t::serving, preserve);
        }
        if (!second_mesh)
            break;
    }
}

TEST (ActorMaintenanceJoin, ActorBoundaryPreservesSource)
{
    verify_source_after_relocation (source_exit_t::preserve_actor, false);
}

TEST (ActorMaintenanceJoin, SpotBoundaryPreservesSource)
{
    verify_source_after_relocation (source_exit_t::preserve_spot, false);
}

TEST (ActorMaintenanceJoin, SpotPreparationRequiresSourceAuthority)
{
    verify_source_after_relocation (source_exit_t::rejected_spot, false);
}

TEST (ActorMaintenanceJoin, PartialBoundaryPreservesCommittedOwnership)
{
    verify_source_after_relocation (source_exit_t::partial, false);
}

TEST (ActorMaintenanceJoin, SourceRemainsSealedAfterAuthorityLoss)
{
    verify_source_after_relocation (source_exit_t::lost, false);
}

TEST (ActorMaintenanceJoin, ActorSourceOwnership)
{
    verify_source_after_relocation (source_exit_t::actor_cleanup, false);
}

TEST (ActorMaintenanceJoin, SpotSourceOwnership)
{
    verify_source_after_relocation (source_exit_t::spot_cleanup, false);
}

TEST (ActorMaintenanceJoin, MultipleMeshSourceOwnership)
{
    verify_source_after_relocation (source_exit_t::actor_cleanup, true);
}

TEST (ActorMaintenanceJoin, ShutdownAfterPartialCommit)
{
    verify_source_after_relocation (source_exit_t::shutdown, false);
}

TEST (ActorMaintenanceJoin, MultipleMeshesShutdownAfterPartialCommit)
{
    verify_source_after_relocation (source_exit_t::shutdown, true);
}

TEST (ActorMaintenanceJoin, ApplicationSignaledSpotCaptureCompletes)
{
    auto evidence_owner = std::make_shared<observations_t> ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t source, target;
    configure (source, evidence_owner, first_rid, store, source_follow_duration, 0, true);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                   .timeout (wait_budget)
                   .async ()
                   .result ());
    configure (target, evidence_owner, second_rid, store, source_follow_duration, 0, true);
    target.start ();
    ASSERT_TRUE (ready (target));
    ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> ()));
    auto relocation = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    // A defer() registered before the readiness boundary opens completes as continued
    // (spec 04-spots: not moved). The source publishes relocating only after the boundary.
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] { return source.app.runtime_state () == fw::framework_runtime_state_t::relocating; },
      wait_budget));
    auto client = source.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    ASSERT_TRUE (client.send_to_spot (fw::spot_id_t (local_spot), ready_t{}).async ().result ());
    const auto result = relocation.result_for (wait_budget);
    ASSERT_TRUE (result.has_value ());
    ASSERT_TRUE (*result);
    EXPECT_EQ (result->value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (result->value ().reason);
}

class ActorHostRelocation : public testing::TestWithParam<bool>
{
};

TEST_P (ActorHostRelocation, AfterRemoteActorJoin)
{
    auto evidence_owner = std::make_shared<observations_t> ();
    auto &evidence = *evidence_owner;
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t entry, source, target;
    configure (entry, evidence_owner, first_rid, store, source_follow_duration, 0, true);
    entry.start ();
    ASSERT_TRUE (ready (entry));
    auto entry_services = entry.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (entry_services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    auto &entry_options = entry_services.get_required<fw::route_mesh_runtime_options_t> ();
    const auto entry_weight = entry_options.mesh (mesh_name).placement_weight ();
    ASSERT_TRUE (set_published_placement_weight (entry_services, 0));
    configure (source, evidence_owner, second_rid, store, source_follow_duration, 0, true);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                   .async ()
                   .result ());
    ASSERT_TRUE (peer_ready (entry_services.get_required<fw::route_mesh_runtime_t> ()));
    ASSERT_TRUE (
      move_to (entry_services.get_required<fw::actor_client_t> (), evidence, local_spot, 1));
    {
        std::lock_guard lock (evidence.mutex);
        ASSERT_TRUE (
          std::holds_alternative<fw::actor_join_accepted_t> (evidence.completions.back ()));
        ASSERT_EQ (std::get<fw::actor_join_accepted_t> (evidence.completions.back ())
                     .actor.node_rid ()
                     .value (),
                   second_rid);
    }
    if (GetParam ()) {
        ASSERT_TRUE (set_published_placement_weight (entry_services, entry_weight, &services));
    } else {
        configure (target, evidence_owner, "join-third", store, source_follow_duration, 0, true);
        target.start ();
        ASSERT_TRUE (ready (target));
        ASSERT_TRUE (
          peer_ready (entry_services.get_required<fw::route_mesh_runtime_t> (), third_rid));
    }
    auto relocation = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    auto &runtime = services.get_required<fw::framework_runtime_t> ();
    const auto readiness_deadline = std::chrono::steady_clock::now () + wait_budget;
    while (runtime.status ().state != fw::framework_runtime_state_t::relocating
           && std::chrono::steady_clock::now () < readiness_deadline)
        std::this_thread::yield ();
    ASSERT_EQ (runtime.status ().state, fw::framework_runtime_state_t::relocating);
    auto client = source.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    ASSERT_TRUE (client.send_to_spot (fw::spot_id_t (local_spot), ready_t{}).async ().result ());
    const auto result = relocation.result_for (wait_budget);
    ASSERT_TRUE (result.has_value ());
    ASSERT_TRUE (*result);
    ASSERT_EQ (result->value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (result->value ().reason);
    // Relocation flow §4.6: once the aggregate relocation commits, a request to the
    // relocated Actor reaches the target activation and replies.
    const auto reply = entry_services.get_required<fw::actor_client_t> ()
                         .request (fw::actor_id_t (actor_id), probe_t{instance_probe})
                         .timeout (wait_budget)
                         .async<probe_t> ()
                         .result ();
    ASSERT_TRUE (reply) << "kind=" << static_cast<int> (reply.error_kind ())
                        << " error=" << (reply.error () ? reply.error ()->what () : "none");
    {
        std::lock_guard lock (evidence.mutex);
        EXPECT_EQ (reply.value ().value, evidence.instances);
    }
    // The relocated User Spot stays addressable by its public Id.
    const auto spot = entry_services.get_required<fw::spot_manager_t> ()
                        .get_or_create (fw::spot_id_t (local_spot), room_type)
                        .timeout (wait_budget)
                        .async ()
                        .result ();
    ASSERT_TRUE (spot) << "kind=" << static_cast<int> (spot.error_kind ());
    EXPECT_EQ (spot.value ().state, fw::spot_create_state_t::existing);
}

// Relocation flow §4.6 and Session Actor binding §8.1: after the aggregate
// relocation commits, the Session keeps its physical connection and its bound
// Actor; the next packet on that connection reaches the target activation.
TEST_P (ActorHostRelocation, ExistingSessionRelaysAfterRelocation)
{
    auto evidence_owner = std::make_shared<observations_t> ();
    auto &evidence = *evidence_owner;
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t entry, source, target, session;
    configure (entry, evidence_owner, first_rid, store, source_follow_duration, 0, true);
    entry.start ();
    ASSERT_TRUE (ready (entry));
    auto entry_services = entry.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (entry_services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    auto &entry_options = entry_services.get_required<fw::route_mesh_runtime_options_t> ();
    const auto entry_weight = entry_options.mesh (mesh_name).placement_weight ();
    ASSERT_TRUE (set_published_placement_weight (entry_services, 0));
    configure (source, evidence_owner, second_rid, store, source_follow_duration, 0, true);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                   .async ()
                   .result ());
    configure_session (session, evidence_owner, store);
    session.start ();
    ASSERT_TRUE (ready (session));
    auto session_services = session.app.advanced ().services ().build_provider ();
    auto &session_routes = session_services.get_required<fw::route_mesh_runtime_t> ();
    ASSERT_TRUE (peer_ready (session_routes, first_rid));
    ASSERT_TRUE (peer_ready (session_routes, second_rid));
    ASSERT_TRUE (
      peer_ready (entry_services.get_required<fw::route_mesh_runtime_t> (), session_rid));
    view_client_t client (session_services.get_required<fw::framework_runtime_t> ()
                            .listener_status (fw::listener_kind_t::stream, stream_name)
                            .endpoint);
    ASSERT_TRUE (client.connect ());
    ASSERT_EQ (client.view (), std::optional<int>{1}) << "bound Entry Spot Actor did not reply";
    ASSERT_TRUE (
      move_to (entry_services.get_required<fw::actor_client_t> (), evidence, local_spot, 1));
    int joined_instance = 0;
    {
        std::lock_guard lock (evidence.mutex);
        joined_instance = evidence.instances;
    }
    ASSERT_EQ (client.view (), std::optional<int>{joined_instance})
      << "joined Actor did not reply on the existing Session";
    if (GetParam ()) {
        ASSERT_TRUE (set_published_placement_weight (entry_services, entry_weight, &services));
    } else {
        configure (target, evidence_owner, "join-third", store, source_follow_duration, 0, true);
        target.start ();
        ASSERT_TRUE (ready (target));
        ASSERT_TRUE (peer_ready (session_routes, third_rid));
    }
    auto relocation = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    auto &runtime = services.get_required<fw::framework_runtime_t> ();
    const auto readiness_deadline = std::chrono::steady_clock::now () + wait_budget;
    while (runtime.status ().state != fw::framework_runtime_state_t::relocating
           && std::chrono::steady_clock::now () < readiness_deadline)
        std::this_thread::yield ();
    ASSERT_EQ (runtime.status ().state, fw::framework_runtime_state_t::relocating);
    auto route = source.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    ASSERT_TRUE (route.send_to_spot (fw::spot_id_t (local_spot), ready_t{}).async ().result ());
    const auto result = relocation.result_for (wait_budget);
    ASSERT_TRUE (result.has_value ());
    ASSERT_TRUE (*result);
    ASSERT_EQ (result->value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (result->value ().reason);
    int relocated_instance = 0;
    {
        std::lock_guard lock (evidence.mutex);
        relocated_instance = evidence.instances;
    }
    ASSERT_GT (relocated_instance, joined_instance);
    EXPECT_EQ (client.view (), std::optional<int>{relocated_instance})
      << "relocated Actor did not reply on the existing Session";
}

INSTANTIATE_TEST_SUITE_P (FreshAndPreviousOwner, ActorHostRelocation, testing::Bool ());

// Pauses the first Preparing write and the first authority delete for one key,
// so a test can settle the other side between the two.
class gated_location_store_t final : public fw::location_store_t
{
  public:
    explicit gated_location_store_t (std::string authority_key) :
        _authority_key (std::move (authority_key))
    {
    }

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        return _inner.read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        if (is_preparing_write (request) && !_preparing_gated.exchange (true)) {
            preparing_entered.complete (fw::result_t<void>::success ());
            co_await preparing_release.task ();
        }
        if (is_delete_write (request) && !_delete_gated.exchange (true)) {
            delete_entered.complete (fw::result_t<void>::success ());
            co_await delete_release.task ();
        }
        co_return co_await _inner.write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return _inner.scan (std::move (request));
    }

    void release_all ()
    {
        if (!preparing_release.task ().await_ready ())
            preparing_release.complete (fw::result_t<void>::success ());
        if (!delete_release.task ().await_ready ())
            delete_release.complete (fw::result_t<void>::success ());
    }

    fw::task_completion_source_t<void> preparing_entered;
    fw::task_completion_source_t<void> preparing_release;
    fw::task_completion_source_t<void> delete_entered;
    fw::task_completion_source_t<void> delete_release;

  private:
    bool is_preparing_write (const fw::store_write_request_t &request) const
    {
        for (const auto &entry : request.mutations) {
            const auto *put = std::get_if<fw::store_put_t> (&entry);
            if (!put || put->key.value != _authority_key)
                continue;
            try {
                const auto record = nlohmann::json::parse (put->bytes);
                const auto aggregate = record.find ("aggregate");
                if (aggregate == record.end ())
                    return false;
                const auto relocation = aggregate->find ("relocation");
                return relocation != aggregate->end ()
                       && relocation->value ("phase", "") == "preparing";
            }
            catch (...) {
                return false;
            }
        }
        return false;
    }

    bool is_delete_write (const fw::store_write_request_t &request) const
    {
        for (const auto &entry : request.mutations) {
            const auto *removed = std::get_if<fw::store_delete_t> (&entry);
            if (removed && removed->key.value == _authority_key)
                return true;
        }
        return false;
    }

    std::string _authority_key;
    std::atomic<bool> _preparing_gated{false};
    std::atomic<bool> _delete_gated{false};
    fw::runtime::in_memory_location_store_t _inner;
};

struct gated_store_release_t
{
    gated_location_store_t *store;
    ~gated_store_release_t () { store->release_all (); }
};

TEST (ActorMaintenanceJoin, HostRelocationSectionTwelveActor)
{
    auto evidence_owner = std::make_shared<observations_t> ();
    auto &evidence = *evidence_owner;
    release_callbacks_t release{evidence};
    auto store = std::make_shared<gated_location_store_t> (
      std::string (std::string_view{"authority\0actor\0", sizeof ("authority\0actor\0") - 1})
      + actor_id);
    host_t source, target;
    configure (source, evidence_owner, first_rid, store);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .timeout (wait_budget)
                   .async ()
                   .result ());
    configure (target, evidence_owner, second_rid, store);
    target.start ();
    ASSERT_TRUE (ready (target));
    ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> ()));
    const auto found = services.get_required<fw::actor_manager_t> ()
                         .find (fw::actor_id_t (actor_id))
                         .result ()
                         .value ();
    ASSERT_TRUE (found);
    gated_store_release_t store_release{store.get ()};

    auto moving = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] { return store->preparing_entered.task ().await_ready (); }, wait_budget));
    const auto destroyed = services.get_required<fw::actor_manager_t> ().destroy (*found);
    const auto accepted = destroyed.result_for (wait_budget);
    ASSERT_TRUE (accepted.has_value () && *accepted && accepted->value ());
    // The destroy finish steps need the Actor turn, so the authority delete
    // follows the seal release that the Preparing conflict aborts into.
    store->preparing_release.complete (fw::result_t<void>::success ());
    const auto moved = moving.result_for (wait_budget);
    ASSERT_TRUE (moved.has_value () && *moved);
    EXPECT_EQ (moved->value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved->value ().reason);
    EXPECT_EQ (moved->value ().reason, fw::relocation_reason_t::none);
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] { return store->delete_entered.task ().await_ready (); }, wait_budget));
    auto target_services = target.app.advanced ().services ().build_provider ();
    EXPECT_FALSE (target_services.get_required<fw::actor_manager_t> ()
                    .find (fw::actor_id_t (actor_id))
                    .result ()
                    .value ());
    store->delete_release.complete (fw::result_t<void>::success ());
    fw::runtime::provider_location_repository_t repository (*store);
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] {
          const auto read = repository.read_authority (fw::runtime::actor_authority_key (actor_id))
                              .result ()
                              .value ();
          return std::holds_alternative<fw::authority_missing_t> (read);
      },
      wait_budget));
}

TEST (ActorMaintenanceJoin, HostRelocationSectionTwelveEmptyUserSpot)
{
    auto evidence_owner = std::make_shared<observations_t> ();
    auto &evidence = *evidence_owner;
    release_callbacks_t release{evidence};
    auto store = std::make_shared<gated_location_store_t> (
      std::string (std::string_view{"authority\0spot\0", sizeof ("authority\0spot\0") - 1})
      + local_spot);
    host_t source, target;
    configure (source, evidence_owner, first_rid, store, default_follow_duration, 0, true);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    const auto created = services.get_required<fw::spot_manager_t> ()
                           .get_or_create (fw::spot_id_t (local_spot), room_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (created);
    configure (target, evidence_owner, second_rid, store, default_follow_duration, 0, true);
    target.start ();
    ASSERT_TRUE (ready (target));
    ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> ()));
    auto closing_entered = std::make_shared<fw::task_completion_source_t<void>> ();
    auto closing_release = std::make_shared<fw::task_completion_source_t<void>> ();
    struct closing_release_t
    {
        std::shared_ptr<fw::task_completion_source_t<void>> release;
        ~closing_release_t ()
        {
            if (!release->task ().await_ready ())
                release->complete (fw::result_t<void>::success ());
        }
    } closing_guard{closing_release};
    {
        std::lock_guard lock (evidence.mutex);
        evidence.closing_hook = [closing_entered, closing_release] () -> fw::task_t<void> {
            closing_entered->complete (fw::result_t<void>::success ());
            co_await closing_release->task ();
        };
    }
    gated_store_release_t store_release{store.get ()};

    auto moving = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] { return source.app.runtime_state () == fw::framework_runtime_state_t::relocating; },
      wait_budget));
    auto route = source.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    ASSERT_TRUE (route.send_to_spot (fw::spot_id_t (local_spot), ready_t{}).async ().result ());
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] { return store->preparing_entered.task ().await_ready (); }, wait_budget));
    // Complete a competing authority write independently of the local Close queue.
    fw::runtime::provider_location_repository_t repository (*store);
    const auto key = fw::runtime::spot_authority_key (local_spot);
    const auto snapshot =
      std::get<fw::authority_snapshot_t> (repository.read_authority (key).result ().value ());
    auto payload = fw::runtime::decode_ready_user_spot_authority_payload (snapshot.payload);
    ASSERT_TRUE (payload);
    payload->state = fw::runtime::user_spot_authority_state_t::closing;
    const auto written =
      repository
        .compare_exchange_authority (
          key, snapshot.store_version,
          fw::authority_put_t{fw::runtime::encode_user_spot_authority_payload (*payload)})
        .result ();
    ASSERT_TRUE (written && std::holds_alternative<fw::authority_stored_t> (written.value ()));
    store->preparing_release.complete (fw::result_t<void>::success ());
    const auto moved = moving.result_for (wait_budget);
    ASSERT_TRUE (moved.has_value () && *moved);
    EXPECT_EQ (moved->value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved->value ().reason);
    EXPECT_EQ (moved->value ().reason, fw::relocation_reason_t::none);
    const auto closing = services.get_required<fw::spot_manager_t> ().close (created.value ().spot);
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] { return closing_entered->task ().await_ready (); }, wait_budget));
    closing_release->complete (fw::result_t<void>::success ());
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] { return store->delete_entered.task ().await_ready (); }, wait_budget));
    store->delete_release.complete (fw::result_t<void>::success ());
    const auto closed = closing.result ();
    ASSERT_TRUE (closed);
    ASSERT_TRUE (closed.value ());
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] {
          const auto read = repository.read_authority (fw::runtime::spot_authority_key (local_spot))
                              .result ()
                              .value ();
          return std::holds_alternative<fw::authority_missing_t> (read);
      },
      wait_budget));
}

TEST (ActorMaintenanceJoin, TwoMeshesSameFixedRidSelectByMeshName)
{
    auto evidence = std::make_shared<observations_t> ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    constexpr auto other_mesh = "other-actors";

    host_t host;
    configure (host, evidence, first_rid, store, default_follow_duration, 0, true);
    host.app.add_zlink_framework ()
      .add_route_mesh (other_mesh)
      .set_object_role (fw::object_role_t::server)
      .set_routing_id (zlink::routing_id_t::from (first_rid))
      .listen ("tcp://127.0.0.1:0")
      .add_entry_spot<entry_t> ([evidence] (fw::entry_spot_context_t context) {
          return std::make_shared<entry_t> (std::move (context), evidence);
      })
      .add_actor_factory<actor_t, factory_t> (
        actor_type, std::make_shared<factory_t> (evidence),
        [] (auto &factory) { factory.recreate_on_relocation (); });
    host.start ();
    ASSERT_TRUE (ready (host));

    auto services = host.app.advanced ().services ().build_provider ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    const auto created_first = actors.create (fw::actor_id_t ("actor-first"), actor_type)
                                 .in_mesh (mesh_name)
                                 .timeout (wait_budget)
                                 .async ()
                                 .result ();
    ASSERT_TRUE (created_first);
    ASSERT_TRUE (std::holds_alternative<fw::actor_create_created_t> (created_first.value ()));
    const auto first_actor = std::get<fw::actor_create_created_t> (created_first.value ()).actor;
    EXPECT_EQ (first_actor.mesh_name (), mesh_name);

    const auto created_second = actors.create (fw::actor_id_t ("actor-second"), actor_type)
                                  .in_mesh (other_mesh)
                                  .timeout (wait_budget)
                                  .async ()
                                  .result ();
    ASSERT_TRUE (created_second);
    ASSERT_TRUE (std::holds_alternative<fw::actor_create_created_t> (created_second.value ()));
    const auto second_actor = std::get<fw::actor_create_created_t> (created_second.value ()).actor;
    EXPECT_EQ (second_actor.mesh_name (), other_mesh);
    EXPECT_EQ (first_actor.node_rid ().value (), second_actor.node_rid ().value ());

    const auto destroyed_second = actors.destroy (second_actor).result ();
    ASSERT_TRUE (destroyed_second);
    EXPECT_TRUE (destroyed_second.value ());

    const auto still_first = actors.find (fw::actor_id_t ("actor-first")).result ();
    ASSERT_TRUE (still_first && still_first.value ().has_value ());
    EXPECT_EQ (still_first.value ()->mesh_name (), mesh_name);

    const auto gone_second = actors.find (fw::actor_id_t ("actor-second")).result ();
    ASSERT_TRUE (gone_second && !gone_second.value ().has_value ());
}

TEST (ActorMaintenanceJoin, DestroyAfterCreationWaitsForInitialEntryHandoff)
{
    struct reset_t
    {
        ~reset_t () { fw::runtime::before_initial_entry_handoff = {}; }
    } reset;
    auto evidence = std::make_shared<observations_t> ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    std::promise<fw::task_t<fw::result_t<bool>>> submitted;
    auto pending = submitted.get_future ();
    std::shared_ptr<fw::detail::spot_node_builder_state_t> state;
    evidence->during_creation = [&] (const fw::actor_ref_t &actor) {
        // Observe the callback's request from outside the serial turn.
        auto attempt = fw::detail::spot_node_runtime_t (state).destroy_actor (actor);
        const auto rejection = std::async (std::launch::async, [&attempt] {
                                   return attempt.result_for (wait_budget);
                               }).get ();
        EXPECT_TRUE (rejection && *rejection && !rejection->value ());
        if (rejection && *rejection && !rejection->value ())
            EXPECT_EQ (rejection->value ().error_kind (), fw::framework_error_kind_t::unavailable);
    };
    fw::runtime::before_initial_entry_handoff = [&] (const fw::actor_ref_t &actor) {
        // The Store has committed creation but replay cannot start until this hook returns.
        auto destroy = fw::detail::spot_node_runtime_t (state).destroy_actor (actor);
        EXPECT_FALSE (destroy.await_ready ());
        submitted.set_value (std::move (destroy));
    };
    host_t host;
    configure (host, evidence, first_rid, store, default_follow_duration, 0, true);
    host.start ();
    ASSERT_TRUE (ready (host));
    state = fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
              .front ()
              ->spot_state;
    auto services = host.app.advanced ().services ().build_provider ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    const auto created = actors.create (fw::actor_id_t ("initial-destroy"), actor_type)
                           .in_mesh (mesh_name)
                           .timeout (wait_budget)
                           .async ()
                           .result_for (wait_budget);
    ASSERT_TRUE (created);
    ASSERT_TRUE (*created) << created->error ()->what ();
    ASSERT_EQ (pending.wait_for (wait_budget), std::future_status::ready);
    const auto destroyed = pending.get ().result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    EXPECT_TRUE (destroyed->value ().value ());
}
} // namespace zlink::framework::test::actor_maintenance_join
