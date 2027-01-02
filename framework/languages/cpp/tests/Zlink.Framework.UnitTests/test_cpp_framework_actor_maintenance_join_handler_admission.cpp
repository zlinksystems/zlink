/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_actors.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/actor_maintenance_join_settlement_access.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/spot_node_runtime_test_access.hpp"
#include "../support/stateful_object_runtime_test_access.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/maintenance_runtime.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include "runtime/timers/async_delay.hpp"
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <zlink/framework.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <variant>
#include <vector>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
using namespace std::chrono_literals;

struct handler_hold_t
{
    std::mutex mutex;
    std::condition_variable cv;
    bool entered = false;
    bool released = false;
    ~handler_hold_t () { release (); }
    void enter_and_wait ()
    {
        std::unique_lock lock (mutex);
        entered = true;
        cv.notify_all ();
        cv.wait (lock, [&] { return released; });
    }
    bool wait_entered (std::chrono::milliseconds budget)
    {
        std::unique_lock lock (mutex);
        return cv.wait_for (lock, budget, [&] { return entered; });
    }
    void release ()
    {
        std::lock_guard lock (mutex);
        released = true;
        cv.notify_all ();
    }
};

TEST (ActorMaintenanceJoinSettlementContracts,
      PreAdmittedSameNodeJoinCompletesWhenRelocationSealsDuringHandler)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto hold = std::make_shared<handler_hold_t> ();
    evidence->after_move_deferred = [hold] { hold->enter_and_wait (); };

    host_t source, target;
    struct hold_release_t
    {
        std::shared_ptr<handler_hold_t> h;
        ~hold_release_t () { h->release (); }
    } hold_release{hold};
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));
    configure (target, evidence, second_rid, shared, default_follow_duration, 0, true,
               entry_kind_t::member, 0);
    target.start ();
    ASSERT_TRUE (ready (target));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    auto spot_created = source_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (previous_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    ASSERT_TRUE (set_published_placement_weight (target_services, 10, &source_services));

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{previous_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    ASSERT_TRUE (hold->wait_entered (10s));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->relocation_admission_sealed.load (std::memory_order_acquire); },
      10s));

    hold->release ();
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        ASSERT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]))
          << "expected Accepted for pre-admitted same-node Join";
    }

    ASSERT_TRUE (contract_wait_until (
      [&] {
          return source.app.runtime_state () == fw::framework_runtime_state_t::relocating
                 || reloc_task.await_ready ();
      },
      10s));
    if (source.app.runtime_state () == fw::framework_runtime_state_t::relocating)
        signal_spot_relocation_ready (source, previous_spot);
    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      PreAdmittedCrossNodeJoinCompletesWhenRelocationSealsDuringHandler)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto hold = std::make_shared<handler_hold_t> ();
    evidence->after_move_deferred = [hold] { hold->enter_and_wait (); };

    host_t source, target;
    struct hold_release_t
    {
        std::shared_ptr<handler_hold_t> h;
        ~hold_release_t () { h->release (); }
    } hold_release{hold};
    release_callbacks_t release{*evidence};
    configure (target, evidence, second_rid, shared, default_follow_duration, 0, true,
               entry_kind_t::none, 10);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    auto spot_created = target_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (local_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");

    configure (source, evidence, first_rid, shared, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    ASSERT_TRUE (set_published_placement_weight (target_services, 0, &source_services));
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    ASSERT_TRUE (set_published_placement_weight (target_services, 10, &source_services));

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{local_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    ASSERT_TRUE (hold->wait_entered (10s));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->relocation_admission_sealed.load (std::memory_order_acquire); },
      10s));

    hold->release ();
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        EXPECT_EQ (evidence->completion_owners[0], second_rid);
        ASSERT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]))
          << "expected Accepted for pre-admitted cross-node Join";
    }

    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      PreAdmittedJoinCompletesWhenShutdownOverlapsDuringHandler)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto hold = std::make_shared<handler_hold_t> ();
    evidence->after_move_deferred = [hold] { hold->enter_and_wait (); };

    host_t source;
    struct hold_release_t
    {
        std::shared_ptr<handler_hold_t> h;
        ~hold_release_t () { h->release (); }
    } hold_release{hold};
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto spot_created = source_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (previous_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{previous_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    ASSERT_TRUE (hold->wait_entered (10s));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    auto shutdown_task = source.app.shutdown (5s);
    ASSERT_TRUE (contract_wait_until ([&] { return source_state->host_draining (); }, 10s));

    hold->release ();
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        const auto &completion = evidence->completions[0];
        std::string detail;
        if (const auto *failed = std::get_if<fw::actor_join_failed_t> (&completion)) {
            detail = "Failed(error_kind=" + std::to_string (static_cast<int> (failed->error_kind))
                     + ", op=" + std::to_string (failed->operation_id_high) + ":"
                     + std::to_string (failed->operation_id_low) + ")";
        } else if (const auto *rejected = std::get_if<fw::actor_join_rejected_t> (&completion)) {
            detail = "Rejected(has_reply=" + std::to_string (rejected->reply.has_value ())
                     + ", op=" + std::to_string (rejected->operation_id_high) + ":"
                     + std::to_string (rejected->operation_id_low) + ")";
        } else {
            detail = "variant_index=" + std::to_string (completion.index ());
        }
        ASSERT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (completion))
          << "expected Accepted for pre-admitted Join overlapping Shutdown, got " << detail;
    }
    const auto stopped = shutdown_task.result ();
    ASSERT_TRUE (stopped);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      PreAdmittedJoinCompletesAfterDrainingMarkersPublishedDuringHandler)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto hold = std::make_shared<handler_hold_t> ();
    evidence->after_move_deferred = [hold] { hold->enter_and_wait (); };

    host_t source;
    struct hold_release_t
    {
        std::shared_ptr<handler_hold_t> h;
        ~hold_release_t () { h->release (); }
    } hold_release{hold};
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto spot_created = source_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (previous_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{previous_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    ASSERT_TRUE (hold->wait_entered (10s));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    auto &location_runtime = source_services.get_required<fw::runtime::location_runtime_t> ();
    auto shutdown_task = source.app.shutdown (5s);
    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->host_draining () && location_runtime.draining (); }, 10s));

    hold->release ();
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        const auto &completion = evidence->completions[0];
        std::string detail;
        if (const auto *failed = std::get_if<fw::actor_join_failed_t> (&completion)) {
            detail = "Failed(error_kind=" + std::to_string (static_cast<int> (failed->error_kind))
                     + ", op=" + std::to_string (failed->operation_id_high) + ":"
                     + std::to_string (failed->operation_id_low) + ")";
        } else if (const auto *rejected = std::get_if<fw::actor_join_rejected_t> (&completion)) {
            detail = "Rejected(has_reply=" + std::to_string (rejected->reply.has_value ())
                     + ", op=" + std::to_string (rejected->operation_id_high) + ":"
                     + std::to_string (rejected->operation_id_low) + ")";
        } else {
            detail = "variant_index=" + std::to_string (completion.index ());
        }
        ASSERT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (completion))
          << "expected Accepted for pre-admitted Join after draining markers, got " << detail;
    }
    const auto stopped = shutdown_task.result ();
    ASSERT_TRUE (stopped);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      InTurnLeaveActorCompletesWhenRelocationSealsDuringHandler)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto hold = std::make_shared<handler_hold_t> ();

    host_t source, target;
    struct hold_release_t
    {
        std::shared_ptr<handler_hold_t> h;
        ~hold_release_t () { h->release (); }
    } hold_release{hold};
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));
    configure (target, evidence, second_rid, shared, default_follow_duration, 0, true,
               entry_kind_t::member, 0);
    target.start ();
    ASSERT_TRUE (ready (target));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    auto spot_created = source_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (previous_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    const auto actor_ref = std::get<fw::actor_create_created_t> (actor_created.value ()).actor;

    ASSERT_TRUE (
      move_to (source_services.get_required<fw::actor_client_t> (), *evidence, previous_spot, 1));
    ASSERT_TRUE (set_published_placement_weight (target_services, 10, &source_services));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    std::shared_ptr<fw::detail::spot_context_state_t> room_state;
    source_state->lane
      .run ([&] {
          const auto found = source_state->spot_contexts_by_id.find (fw::spot_id_t (previous_spot));
          if (found != source_state->spot_contexts_by_id.end ())
              room_state = fw::detail::spot_context_access_t::state (found->second);
      })
      .get ();
    ASSERT_NE (room_state, nullptr);

    std::atomic<bool> leave_accepted{false};
    evidence->before_room_probe_reply = [&] () -> fw::task_t<void> {
        auto accepted = co_await spot_context_test_access_t::leave_actor_erased (
          room_state, actor_ref, std::type_index (typeid (actor_t)), nullptr, {});
        leave_accepted.store (!fw::detail::actor_ref_access_t::empty (accepted),
                              std::memory_order_release);
        hold->enter_and_wait ();
        co_return;
    };

    auto probe_task = source_services.get_required<fw::actor_client_t> ()
                        .request (fw::actor_id_t (actor_id), probe_t{64})
                        .timeout (10s)
                        .async<probe_t> ();
    ASSERT_TRUE (hold->wait_entered (10s));
    ASSERT_TRUE (leave_accepted.load (std::memory_order_acquire));

    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->relocation_admission_sealed.load (std::memory_order_acquire); },
      10s));
    EXPECT_FALSE (reloc_task.await_ready ());
    EXPECT_NE (source.app.runtime_state (), fw::framework_runtime_state_t::relocating);

    hold->release ();
    const auto probe = probe_task.result ();
    ASSERT_TRUE (probe) << (probe.error () ? probe.error ()->what () : "");

    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return evidence->leave_entered; }));
    }
    EXPECT_NE (source.app.runtime_state (), fw::framework_runtime_state_t::relocating);

    evidence->release_leave.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (contract_wait_until (
      [&] {
          return source.app.runtime_state () == fw::framework_runtime_state_t::relocating
                 || reloc_task.await_ready ();
      },
      10s));
    if (source.app.runtime_state () == fw::framework_runtime_state_t::relocating)
        signal_spot_relocation_ready (source, previous_spot);

    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);
}

TEST (ActorMaintenanceJoinSettlementContracts, SourcePreservedResumeRunsWhenHookThrows)
{
    namespace st = fw::runtime::stateful;
    struct preserve_authority_t final : public st::authority_relocation_port_t
    {
        fw::task_t<st::source_relocation_settlement_t>
        settle_source_relocation (st::relocation_authority_fence_t,
                                  std::vector<st::object_ref_t>,
                                  bool,
                                  fw::location_store_cancellation_t) override
        {
            co_return st::source_relocation_settlement_t{
              st::relocation_authority_t::source_preserved, {}, false};
        }
        st::authority_publish_result_t publish (const st::object_ref_t &,
                                                const st::object_ref_t &,
                                                fw::location_owner_token_t,
                                                fw::object_creation_target_t,
                                                std::string,
                                                std::uint32_t,
                                                st::inventory_digest_t,
                                                std::string,
                                                fw::runtime::protocol::relocation_id_t,
                                                fw::location_owner_token_t,
                                                const fw::runtime::protocol::relocation_prepare_t *,
                                                const std::optional<st::actor_relocation_spot_t> &,
                                                std::vector<std::byte>,
                                                std::span<const fw::store_put_t>) override
        {
            return {st::authority_publish_status_t::conflict, {}};
        }
        std::optional<st::authority_relocation_reference_t> read (st::object_kind_t,
                                                                  const std::string &) override
        {
            return std::nullopt;
        }
    };

    st::stateful_object_runtime_t objects;
    objects.replace_placement_candidates ({{"mesh", "source", {"member"}, 10, 10, 0, 10, 0}});
    objects.configure_relocation_state (
      [] (const st::object_ref_t &, const std::string &,
          std::stop_token) -> fw::task_t<st::frozen_object_state_t> {
          st::frozen_object_state_t captured;
          captured.application_state = {0x42};
          co_return captured;
      },
      [] (const st::frozen_object_state_t &, const st::object_ref_t &,
          std::stop_token) -> fw::task_t<bool> { co_return true; });
    auto created = objects.begin_create (st::create_request_t{
      .kind = st::object_kind_t::actor,
      .key = "hook-throw-actor",
      .stable_type = "member",
      .mesh_name = "mesh",
    });
    ASSERT_TRUE (created.factory_owner);
    ASSERT_EQ (objects.commit_create (created.attempt), st::stateful_error_t::none);
    const auto actor = created.object;

    auto authority = std::make_shared<preserve_authority_t> ();
    st::maintenance_runtime_t maintenance (objects, authority);

    std::atomic<bool> hook_called{false};
    st::eligible_relocation_unit_t::canonical_wire_context_t wire{
      .relocation = {0x1217, 1},
      .target_attempt_generation = 1,
      .coordinator = {"source-owner", 1, {'s'}, 1, "1"},
      .target_node_routing_id = {'t'},
      .target_node_generation = 1,
      .application_version = 1,
      .prepare_target = [] (const std::vector<st::frozen_object_state_t> &,
                            const st::relocation_payload_manifest_t &)
        -> fw::task_t<st::relocation_prepare_result_t> {
          co_return st::relocation_prepare_result_t{st::relocation_reason_t::none};
      },
      .send_state_chunk = [] (const fw::runtime::protocol::relocation_state_t &)
        -> fw::task_t<bool> { co_return true; },
      .send_relocation_data = [] (const std::vector<fw::runtime::protocol::relocation_data_t> &,
                                  const st::relocation_ingress_batch_t &) -> fw::task_t<bool> {
          co_return true;
      },
      .send_cutover = [] (const fw::runtime::protocol::relocation_cutover_t &) -> fw::task_t<bool> {
          co_return false;
      },
      .restore_deadline = std::chrono::steady_clock::now () + 5s,
      .abort_target_before_cutover = [] { return true; },
      .before_source_preserved_resume =
        [&] (const st::source_relocation_settlement_t &) -> fw::task_t<void> {
          hook_called.store (true, std::memory_order_release);
          throw std::runtime_error ("hook failure");
      }};
    auto result = maintenance
                    .relocate (actor, "target", {"target-owner", 1}, 1024 * 1024,
                               st::inventory_digest_t{}, wire, {}, 0)
                    .result ();
    ASSERT_TRUE (result);
    const auto failed = result.value ();
    EXPECT_EQ (failed.terminal, st::relocation_terminal_t::blocked)
      << "reason=" << static_cast<int> (failed.reason);
    EXPECT_EQ (failed.reason, st::relocation_reason_t::restore_failed);
    EXPECT_TRUE (hook_called.load (std::memory_order_acquire));

    // Source must be unsealed (ready) and able to accept a new application turn.
    auto found =
      objects.find_async (st::object_kind_t::actor, "hook-throw-actor", st::object_state_t::ready)
        .result ();
    ASSERT_TRUE (found);
    EXPECT_TRUE (found.value ().has_value ());
}

TEST (ActorMaintenanceJoinSettlementContracts,
      PreReadyUnknownFailureRecordsFirstCauseAndPostReadyRemainsDeadlineExceeded)
{
    namespace st = fw::runtime::stateful;
    struct preserve_authority_t final : public st::authority_relocation_port_t
    {
        fw::task_t<st::source_relocation_settlement_t>
        settle_source_relocation (st::relocation_authority_fence_t,
                                  std::vector<st::object_ref_t>,
                                  bool,
                                  fw::location_store_cancellation_t) override
        {
            co_return st::source_relocation_settlement_t{
              st::relocation_authority_t::source_preserved, {}, false};
        }
        st::authority_publish_result_t publish (const st::object_ref_t &,
                                                const st::object_ref_t &,
                                                fw::location_owner_token_t,
                                                fw::object_creation_target_t,
                                                std::string,
                                                std::uint32_t,
                                                st::inventory_digest_t,
                                                std::string,
                                                fw::runtime::protocol::relocation_id_t,
                                                fw::location_owner_token_t,
                                                const fw::runtime::protocol::relocation_prepare_t *,
                                                const std::optional<st::actor_relocation_spot_t> &,
                                                std::vector<std::byte>,
                                                std::span<const fw::store_put_t>) override
        {
            return {st::authority_publish_status_t::conflict, {}};
        }
        std::optional<st::authority_relocation_reference_t> read (st::object_kind_t,
                                                                  const std::string &) override
        {
            return std::nullopt;
        }
    };

    auto make_objects = [] (const std::string &key) {
        auto objects = std::make_unique<st::stateful_object_runtime_t> ();
        objects->replace_placement_candidates ({{"mesh", "source", {"member"}, 10, 10, 0, 10, 0}});
        objects->configure_relocation_state (
          [] (const st::object_ref_t &, const std::string &,
              std::stop_token) -> fw::task_t<st::frozen_object_state_t> {
              st::frozen_object_state_t captured;
              captured.application_state = {0x42};
              co_return captured;
          },
          [] (const st::frozen_object_state_t &, const st::object_ref_t &,
              std::stop_token) -> fw::task_t<bool> { co_return true; });
        auto created = objects->begin_create (st::create_request_t{
          .kind = st::object_kind_t::actor,
          .key = key,
          .stable_type = "member",
          .mesh_name = "mesh",
        });
        EXPECT_TRUE (created.factory_owner);
        EXPECT_EQ (objects->commit_create (created.attempt), st::stateful_error_t::none);
        return std::pair{std::move (objects), created.object};
    };

    auto run_case = [&] (std::function<fw::task_t<st::relocation_prepare_result_t> ()> prepare_fn,
                         std::function<fw::task_t<zlink::submit_result_t> ()> chunk_fn,
                         std::chrono::steady_clock::time_point restore_deadline) {
        auto [objects, actor] = make_objects ("pre-ready-kind-actor");
        auto authority = std::make_shared<preserve_authority_t> ();
        st::maintenance_runtime_t maintenance (*objects, authority);

        std::optional<fw::framework_error_kind_t> observed_kind;
        bool observed_set = false;
        st::eligible_relocation_unit_t::canonical_wire_context_t wire{
          .relocation = {0x1218, 1},
          .target_attempt_generation = 1,
          .coordinator = {"source-owner", 1, {'s'}, 1, "1"},
          .target_node_routing_id = {'t'},
          .target_node_generation = 1,
          .application_version = 1,
          .prepare_target =
            [prepare_fn = std::move (prepare_fn)] (const std::vector<st::frozen_object_state_t> &,
                                                   const st::relocation_payload_manifest_t &)
            -> fw::task_t<st::relocation_prepare_result_t> { co_return co_await prepare_fn (); },
          .send_state_chunk = [] (const fw::runtime::protocol::relocation_state_t &)
            -> fw::task_t<bool> { co_return true; },
          .send_state_chunk_result =
            [chunk_fn = std::move (chunk_fn)] (const fw::runtime::protocol::relocation_state_t &)
            -> fw::task_t<zlink::submit_result_t> { co_return co_await chunk_fn (); },
          .send_relocation_data = [] (const std::vector<fw::runtime::protocol::relocation_data_t> &,
                                      const st::relocation_ingress_batch_t &) -> fw::task_t<bool> {
              co_return true;
          },
          .send_cutover = [] (const fw::runtime::protocol::relocation_cutover_t &)
            -> fw::task_t<bool> { co_return false; },
          .restore_deadline = restore_deadline,
          .observe_target_actor_leave =
            [] () -> fw::task_t<std::optional<std::chrono::steady_clock::time_point>> {
              co_return std::nullopt;
          },
          .abort_target_before_cutover = [] { return true; },
          .before_source_preserved_resume =
            [&] (const st::source_relocation_settlement_t &settled) -> fw::task_t<void> {
              observed_set = true;
              observed_kind = settled.preserve_failure_kind;
              co_return;
          }};
        auto settled = maintenance
                         .relocate (actor, "target", {"target-owner", 1}, 1024 * 1024,
                                    st::inventory_digest_t{}, wire, {}, 0)
                         .result ();
        EXPECT_TRUE (settled);
        EXPECT_TRUE (observed_set);
        return observed_kind.value_or (fw::framework_error_kind_t::deadline_exceeded);
    };

    const auto past_deadline = std::chrono::steady_clock::now () - 1s;
    // 1. Pre-ready PREPARE connection loss stays unavailable even if deadline passed during Preserve.
    EXPECT_EQ (
      run_case (
        [] () -> fw::task_t<st::relocation_prepare_result_t> {
            co_return st::relocation_prepare_result_t{st::relocation_reason_t::restore_failed,
                                                      std::nullopt,
                                                      fw::framework_error_kind_t::unavailable};
        },
        [] () -> fw::task_t<zlink::submit_result_t> { co_return zlink::submit_result_t::ok; },
        past_deadline),
      fw::framework_error_kind_t::unavailable);

    // 2. Pre-ready PREPARE deadline expiry stays deadline_exceeded.
    EXPECT_EQ (
      run_case (
        [] () -> fw::task_t<st::relocation_prepare_result_t> {
            co_return st::relocation_prepare_result_t{
              st::relocation_reason_t::restore_failed, std::nullopt,
              fw::framework_error_kind_t::deadline_exceeded};
        },
        [] () -> fw::task_t<zlink::submit_result_t> { co_return zlink::submit_result_t::ok; },
        past_deadline),
      fw::framework_error_kind_t::deadline_exceeded);

    // 3. Pre-ready chunk connection loss first wins over a later PREPARE deadline expiry.
    {
        auto [objects, actor] = make_objects ("pre-ready-chunk-first");
        auto authority = std::make_shared<preserve_authority_t> ();
        st::maintenance_runtime_t maintenance (*objects, authority);
        auto prepare_gate =
          std::make_shared<fw::task_completion_source_t<st::relocation_prepare_result_t>> ();
        std::optional<fw::framework_error_kind_t> observed_kind;
        st::eligible_relocation_unit_t::canonical_wire_context_t wire{
          .relocation = {0x1219, 1},
          .target_attempt_generation = 1,
          .coordinator = {"source-owner", 1, {'s'}, 1, "1"},
          .target_node_routing_id = {'t'},
          .target_node_generation = 1,
          .application_version = 1,
          .prepare_target = [prepare_gate] (const std::vector<st::frozen_object_state_t> &,
                                            const st::relocation_payload_manifest_t &)
            -> fw::task_t<st::relocation_prepare_result_t> {
              co_return co_await prepare_gate->task ();
          },
          .send_state_chunk = [] (const fw::runtime::protocol::relocation_state_t &)
            -> fw::task_t<bool> { co_return true; },
          .send_state_chunk_result = [] (const fw::runtime::protocol::relocation_state_t &)
            -> fw::task_t<zlink::submit_result_t> {
              co_return zlink::submit_result_t::not_connected;
          },
          .send_relocation_data = [] (const std::vector<fw::runtime::protocol::relocation_data_t> &,
                                      const st::relocation_ingress_batch_t &) -> fw::task_t<bool> {
              co_return true;
          },
          .send_cutover = [] (const fw::runtime::protocol::relocation_cutover_t &)
            -> fw::task_t<bool> { co_return false; },
          .restore_deadline = past_deadline,
          .observe_target_actor_leave =
            [] () -> fw::task_t<std::optional<std::chrono::steady_clock::time_point>> {
              co_return std::nullopt;
          },
          .abort_target_before_cutover = [] { return true; },
          .before_source_preserved_resume =
            [&] (const st::source_relocation_settlement_t &settled) -> fw::task_t<void> {
              observed_kind = settled.preserve_failure_kind;
              co_return;
          }};
        auto pending = maintenance.relocate (actor, "target", {"target-owner", 1}, 1024 * 1024,
                                             st::inventory_digest_t{}, wire, {}, 0);
        // Chunk send already failed with not_connected before prepare_gate completes with deadline_exceeded.
        prepare_gate->complete (fw::result_t<st::relocation_prepare_result_t>::success (
          st::relocation_prepare_result_t{st::relocation_reason_t::restore_failed, std::nullopt,
                                          fw::framework_error_kind_t::deadline_exceeded}));
        auto settled = pending.result ();
        ASSERT_TRUE (settled);
        EXPECT_EQ (observed_kind.value_or (fw::framework_error_kind_t::deadline_exceeded),
                   fw::framework_error_kind_t::unavailable);
    }

    // 4. Chunk backpressured/not_admitted is not connection loss and stays deadline_exceeded.
    EXPECT_EQ (run_case (
                 [] () -> fw::task_t<st::relocation_prepare_result_t> {
                     co_return st::relocation_prepare_result_t{
                       st::relocation_reason_t::restore_failed, std::nullopt,
                       fw::framework_error_kind_t::deadline_exceeded};
                 },
                 [] () -> fw::task_t<zlink::submit_result_t> {
                     co_return zlink::submit_result_t::not_admitted;
                 },
                 past_deadline),
               fw::framework_error_kind_t::deadline_exceeded);

    // 5. Post-relay-ready accepted Preserve remains deadline_exceeded.
    EXPECT_EQ (
      run_case (
        [] () -> fw::task_t<st::relocation_prepare_result_t> {
            co_return st::relocation_prepare_result_t{st::relocation_reason_t::none};
        },
        [] () -> fw::task_t<zlink::submit_result_t> { co_return zlink::submit_result_t::ok; },
        past_deadline),
      fw::framework_error_kind_t::deadline_exceeded);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      PreReadyConnectionLossStartsPreserveBeforeDeadlineAndCutoverWaits)
{
    namespace st = fw::runtime::stateful;
    struct gated_preserve_authority_t final : public st::authority_relocation_port_t
    {
        std::atomic<int> poll_reads{0};
        std::atomic<int> preserve_calls{0};
        std::atomic<bool> finish_target_committed{false};
        std::shared_ptr<fw::task_completion_source_t<void>> first_poll_read =
          std::make_shared<fw::task_completion_source_t<void>> ();
        std::shared_ptr<fw::task_completion_source_t<void>> preserve_started =
          std::make_shared<fw::task_completion_source_t<void>> ();
        std::shared_ptr<fw::task_completion_source_t<void>> release_preserve =
          std::make_shared<fw::task_completion_source_t<void>> ();

        fw::task_t<st::source_relocation_settlement_t>
        settle_source_relocation (st::relocation_authority_fence_t,
                                  std::vector<st::object_ref_t>,
                                  bool preserve,
                                  fw::location_store_cancellation_t) override
        {
            if (finish_target_committed.load (std::memory_order_acquire)) {
                co_return st::source_relocation_settlement_t{
                  st::relocation_authority_t::target_committed, {}, false};
            }
            if (!preserve) {
                poll_reads.fetch_add (1, std::memory_order_relaxed);
                first_poll_read->complete (fw::result_t<void>::success ());
                co_return st::source_relocation_settlement_t{
                  st::relocation_authority_t::unsettled, {}, false};
            }
            preserve_calls.fetch_add (1, std::memory_order_relaxed);
            preserve_started->complete (fw::result_t<void>::success ());
            co_await release_preserve->task ();
            co_return st::source_relocation_settlement_t{
              st::relocation_authority_t::source_preserved, {}, false};
        }
        st::authority_publish_result_t publish (const st::object_ref_t &,
                                                const st::object_ref_t &,
                                                fw::location_owner_token_t,
                                                fw::object_creation_target_t,
                                                std::string,
                                                std::uint32_t,
                                                st::inventory_digest_t,
                                                std::string,
                                                fw::runtime::protocol::relocation_id_t,
                                                fw::location_owner_token_t,
                                                const fw::runtime::protocol::relocation_prepare_t *,
                                                const std::optional<st::actor_relocation_spot_t> &,
                                                std::vector<std::byte>,
                                                std::span<const fw::store_put_t>) override
        {
            return {st::authority_publish_status_t::conflict, {}};
        }
        std::optional<st::authority_relocation_reference_t> read (st::object_kind_t,
                                                                  const std::string &) override
        {
            return std::nullopt;
        }
    };

    auto make_objects = [] (const std::string &key) {
        auto objects = std::make_unique<st::stateful_object_runtime_t> ();
        objects->replace_placement_candidates ({{"mesh", "source", {"member"}, 10, 10, 0, 10, 0}});
        objects->configure_relocation_state (
          [] (const st::object_ref_t &, const std::string &,
              std::stop_token) -> fw::task_t<st::frozen_object_state_t> {
              st::frozen_object_state_t captured;
              captured.application_state = {0x42};
              co_return captured;
          },
          [] (const st::frozen_object_state_t &, const st::object_ref_t &,
              std::stop_token) -> fw::task_t<bool> { co_return true; });
        auto created = objects->begin_create (st::create_request_t{
          .kind = st::object_kind_t::actor,
          .key = key,
          .stable_type = "member",
          .mesh_name = "mesh",
        });
        EXPECT_TRUE (created.factory_owner);
        EXPECT_EQ (objects->commit_create (created.attempt), st::stateful_error_t::none);
        return std::pair{std::move (objects), created.object};
    };

    const auto far_deadline = std::chrono::steady_clock::now () + 15s;

    // 1. Pre-ready connection loss starts Preserve immediately before restore_deadline,
    //    keeps source sealed and suppresses Failed while Preserve is undecided, and
    //    resumes source only after Preserve succeeds.
    {
        std::mutex delay_mutex;
        fw::detail::delay_owner_t delays (delay_mutex);
        auto [objects, actor] = make_objects ("pre-ready-immediate-preserve");
        auto authority = std::make_shared<gated_preserve_authority_t> ();
        st::maintenance_runtime_t maintenance (*objects, authority);
        maintenance.bind_delay_owner (delays);
        std::atomic<bool> resume_hook_called{false};
        std::optional<fw::framework_error_kind_t> observed_kind;
        st::eligible_relocation_unit_t::canonical_wire_context_t wire{
          .relocation = {0x1220, 1},
          .target_attempt_generation = 1,
          .coordinator = {"source-owner", 1, {'s'}, 1, "1"},
          .target_node_routing_id = {'t'},
          .target_node_generation = 1,
          .application_version = 1,
          .prepare_target = [] (const std::vector<st::frozen_object_state_t> &,
                                const st::relocation_payload_manifest_t &)
            -> fw::task_t<st::relocation_prepare_result_t> {
              co_return st::relocation_prepare_result_t{st::relocation_reason_t::restore_failed,
                                                        std::nullopt,
                                                        fw::framework_error_kind_t::unavailable};
          },
          .send_state_chunk = [] (const fw::runtime::protocol::relocation_state_t &)
            -> fw::task_t<bool> { co_return true; },
          .send_state_chunk_result = [] (const fw::runtime::protocol::relocation_state_t &)
            -> fw::task_t<zlink::submit_result_t> { co_return zlink::submit_result_t::ok; },
          .send_relocation_data = [] (const std::vector<fw::runtime::protocol::relocation_data_t> &,
                                      const st::relocation_ingress_batch_t &) -> fw::task_t<bool> {
              co_return true;
          },
          .send_cutover = [] (const fw::runtime::protocol::relocation_cutover_t &)
            -> fw::task_t<bool> { co_return false; },
          .restore_deadline = far_deadline,
          .observe_target_actor_leave =
            [] () -> fw::task_t<std::optional<std::chrono::steady_clock::time_point>> {
              co_return std::nullopt;
          },
          .abort_target_before_cutover = [] { return true; },
          .before_source_preserved_resume =
            [&] (const st::source_relocation_settlement_t &settled) -> fw::task_t<void> {
              observed_kind = settled.preserve_failure_kind;
              resume_hook_called.store (true, std::memory_order_release);
              co_return;
          }};

        auto pending = maintenance.relocate (actor, "target", {"target-owner", 1}, 1024 * 1024,
                                             st::inventory_digest_t{}, wire, {}, 0);
        // Preserve must start well before the 15s restore_deadline.
        ASSERT_TRUE (authority->preserve_started->task ().result_for (3s));
        EXPECT_EQ (authority->preserve_calls.load (std::memory_order_relaxed), 1);

        // While Preserve result is undecided, Failed is not delivered and source stays sealed.
        std::this_thread::sleep_for (100ms);
        EXPECT_FALSE (pending.await_ready ());
        EXPECT_FALSE (resume_hook_called.load (std::memory_order_acquire));
        auto ready_while_held =
          objects
            ->find_async (st::object_kind_t::actor, "pre-ready-immediate-preserve",
                          st::object_state_t::ready)
            .result ();
        ASSERT_TRUE (ready_while_held);
        EXPECT_FALSE (ready_while_held.value ().has_value ());

        authority->release_preserve->complete (fw::result_t<void>::success ());
        auto settled = pending.result_for (3s);
        ASSERT_TRUE (settled);
        ASSERT_TRUE (*settled);
        EXPECT_TRUE (resume_hook_called.load (std::memory_order_acquire));
        EXPECT_EQ (observed_kind.value_or (fw::framework_error_kind_t::deadline_exceeded),
                   fw::framework_error_kind_t::unavailable);
        auto ready_after = objects
                             ->find_async (st::object_kind_t::actor, "pre-ready-immediate-preserve",
                                           st::object_state_t::ready)
                             .result ();
        ASSERT_TRUE (ready_after);
        EXPECT_TRUE (ready_after.value ().has_value ());
    }

    // 2. After cutover submission, Preserve must still wait for restore_deadline.
    {
        std::mutex delay_mutex;
        fw::detail::delay_owner_t delays (delay_mutex);
        auto [objects, actor] = make_objects ("post-cutover-waits-for-deadline");
        auto authority = std::make_shared<gated_preserve_authority_t> ();
        st::maintenance_runtime_t maintenance (*objects, authority);
        maintenance.bind_delay_owner (delays);
        st::eligible_relocation_unit_t::canonical_wire_context_t wire{
          .relocation = {0x1221, 1},
          .target_attempt_generation = 1,
          .coordinator = {"source-owner", 1, {'s'}, 1, "1"},
          .target_node_routing_id = {'t'},
          .target_node_generation = 1,
          .application_version = 1,
          .prepare_target = [] (const std::vector<st::frozen_object_state_t> &,
                                const st::relocation_payload_manifest_t &)
            -> fw::task_t<st::relocation_prepare_result_t> {
              co_return st::relocation_prepare_result_t{st::relocation_reason_t::none};
          },
          .send_state_chunk = [] (const fw::runtime::protocol::relocation_state_t &)
            -> fw::task_t<bool> { co_return true; },
          .send_state_chunk_result = [] (const fw::runtime::protocol::relocation_state_t &)
            -> fw::task_t<zlink::submit_result_t> { co_return zlink::submit_result_t::ok; },
          .send_relocation_data = [] (const std::vector<fw::runtime::protocol::relocation_data_t> &,
                                      const st::relocation_ingress_batch_t &) -> fw::task_t<bool> {
              co_return true;
          },
          .send_cutover = [] (const fw::runtime::protocol::relocation_cutover_t &)
            -> fw::task_t<bool> { co_return true; },
          .restore_deadline = far_deadline,
          .observe_target_actor_leave =
            [] () -> fw::task_t<std::optional<std::chrono::steady_clock::time_point>> {
              co_return std::nullopt;
          },
          .abort_target_before_cutover = [] { return true; }};

        auto pending = maintenance.relocate (actor, "target", {"target-owner", 1}, 1024 * 1024,
                                             st::inventory_digest_t{}, wire, {}, 0);
        ASSERT_TRUE (authority->first_poll_read->task ().result_for (3s));
        EXPECT_GT (authority->poll_reads.load (std::memory_order_relaxed), 0);
        EXPECT_EQ (authority->preserve_calls.load (std::memory_order_relaxed), 0);
        authority->finish_target_committed.store (true, std::memory_order_release);
        auto settled = pending.result_for (3s);
        ASSERT_TRUE (settled);
        ASSERT_TRUE (*settled);
        EXPECT_EQ (authority->preserve_calls.load (std::memory_order_relaxed), 0);
    }
}

TEST (ActorMaintenanceJoinSettlementContracts, ReservedActorJoinBarrierBlocksShutdownUntilReleased)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();

    host_t source;
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    const auto actor_ref = std::get<fw::actor_create_created_t> (actor_created.value ()).actor;

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    fw::detail::spot_node_runtime_t source_spots (source_state);
    const auto key = std::string (actor_type) + ":" + std::string (actor_id);
    ASSERT_TRUE (contract_wait_until (
      [&] {
          return source_state->lane
                   .run ([&] { return source_state->actor_spot_ids.contains (key); })
                   .get ()
                 && !source_state->actor_transfer_coordinator->phase (key).has_value ();
      },
      10s));

    auto reserved = source_spots.reserve_actor_join_barrier (actor_ref);
    ASSERT_TRUE (reserved) << (reserved.error () ? reserved.error ()->what () : "");
    auto barrier = reserved.value ();
    ASSERT_NE (barrier, nullptr);
    struct barrier_guard_t
    {
        std::shared_ptr<fw::detail::deferred_barrier_t> b;
        bool active = true;
        ~barrier_guard_t ()
        {
            if (active && b)
                b->cancel ();
        }
    } guard{barrier};

    EXPECT_TRUE (source_spots.reserved_actor_transfer_id (actor_ref).has_value ());
    const auto pending_count =
      source_state->lane.run ([&] { return source_state->pending_join_delivery_work.size (); })
        .get ();
    EXPECT_EQ (pending_count, 1u);

    const auto shutdown_started = std::chrono::steady_clock::now ();
    auto shutdown_task = source.app.shutdown (5s);
    ASSERT_TRUE (contract_wait_until ([&] { return source_state->host_draining (); }, 10s));

    std::this_thread::sleep_for (150ms);
    EXPECT_FALSE (shutdown_task.await_ready ());

    auto rejected_during_shutdown = source_spots.reserve_actor_join_barrier (actor_ref);
    ASSERT_FALSE (rejected_during_shutdown);
    EXPECT_EQ (rejected_during_shutdown.error_kind (), fw::framework_error_kind_t::shutting_down);

    guard.active = false;
    const auto activated = barrier->activate ([] {});
    ASSERT_TRUE (activated) << (activated.error () ? activated.error ()->what () : "");

    const auto stopped = shutdown_task.result ();
    const auto elapsed = std::chrono::steady_clock::now () - shutdown_started;
    ASSERT_TRUE (stopped);
    EXPECT_LT (elapsed, 3s);
    EXPECT_FALSE (source_spots.reserved_actor_transfer_id (actor_ref).has_value ());
}

TEST (ActorMaintenanceJoinSettlementContracts,
      ReservedActorJoinBarrierBlocksExecutorDrainUntilReleased)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();

    host_t source;
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    const auto actor_ref = std::get<fw::actor_create_created_t> (actor_created.value ()).actor;

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    fw::detail::spot_node_runtime_t source_spots (source_state);
    const auto key = std::string (actor_type) + ":" + std::string (actor_id);
    ASSERT_TRUE (contract_wait_until (
      [&] {
          return source_state->lane
                   .run ([&] { return source_state->actor_spot_ids.contains (key); })
                   .get ()
                 && !source_state->actor_transfer_coordinator->phase (key).has_value ();
      },
      10s));

    auto reserved = source_spots.reserve_actor_join_barrier (actor_ref);
    ASSERT_TRUE (reserved) << (reserved.error () ? reserved.error ()->what () : "");
    auto barrier = reserved.value ();
    ASSERT_NE (barrier, nullptr);
    struct barrier_guard_t
    {
        std::shared_ptr<fw::detail::deferred_barrier_t> b;
        bool active = true;
        ~barrier_guard_t ()
        {
            if (active && b)
                b->cancel ();
        }
    } guard{barrier};

    std::atomic<bool> drain_done{false};
    const auto drain_started = std::chrono::steady_clock::now ();
    std::thread drainer ([&] {
        source_spots.cancel_pending_work (std::chrono::steady_clock::now () + 5s);
        drain_done.store (true, std::memory_order_release);
    });
    struct thread_joiner_t
    {
        std::thread &t;
        ~thread_joiner_t ()
        {
            if (t.joinable ())
                t.join ();
        }
    } joiner{drainer};

    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->stopping.load (std::memory_order_acquire); }, 10s));

    std::this_thread::sleep_for (150ms);
    EXPECT_FALSE (drain_done.load (std::memory_order_acquire));

    auto rejected_during_drain = source_spots.reserve_actor_join_barrier (actor_ref);
    ASSERT_FALSE (rejected_during_drain);
    EXPECT_EQ (rejected_during_drain.error_kind (), fw::framework_error_kind_t::shutting_down);

    guard.active = false;
    const auto activated = barrier->activate ([] {});
    ASSERT_TRUE (activated) << (activated.error () ? activated.error ()->what () : "");

    drainer.join ();
    const auto elapsed = std::chrono::steady_clock::now () - drain_started;
    EXPECT_TRUE (drain_done.load (std::memory_order_acquire));
    EXPECT_LT (elapsed, 3s);
    EXPECT_FALSE (source_spots.reserved_actor_transfer_id (actor_ref).has_value ());
    ASSERT_TRUE (source.app.shutdown (5s).result ());
}

} // namespace
} // namespace zlink::framework::test::actor_maintenance_join
