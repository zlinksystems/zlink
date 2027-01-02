/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/owner_lease_options.hpp"

#include <gtest/gtest.h>
#include "../support/host_lifecycle_remote_create_spot.hpp"
#include "../support/host_lifecycle_wait.hpp"
#include <limits>

#include <zlink/framework.hpp>
#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/target_reservation.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/public_host_runtime_authority_shared.hpp"
#include "../support/manual_internal_scheduler.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/state_lane_test_access.hpp"
#include "service-wire-v1.pb.h"

#include <algorithm>
#include <future>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

namespace
{
using namespace std::chrono_literals;
using namespace zlink::framework;
using namespace zlink::framework::runtime;

location_owner_token_t make_owner (std::string id = "owner-1", std::int64_t gen = 1)
{
    return {std::move (id), gen};
}

object_creation_key_t actor_key (std::string id = "actor-1")
{
    return {placement_object_kind_t::actor, std::move (id)};
}

authority_snapshot_t make_creating_snapshot (const std::string &actor_id,
                                             const std::string &reservation_id,
                                             const std::string &store_version = "v1",
                                             std::uint64_t obj_gen = 1,
                                             std::uint64_t owner_gen = 1,
                                             location_owner_token_t owner = make_owner ())
{
    authority_snapshot_t snap;
    snap.store_version = store_version;
    snap.object_generation = obj_gen;
    snap.authority_owner_generation = owner_gen;
    snap.owner = owner;
    snap.allocation.object_kind = placement_object_kind_t::actor;
    snap.allocation.state = placement_allocation_state_t::reserved;
    snap.allocation.stable_type = "player";
    snap.allocation.target = {"mesh", node_rid_t::from_string ("node-1"), 7, owner};
    snap.allocation.capacity_bundle = {.actor_slots = 1};
    snap.pending_creation = pending_object_creation_t{reservation_id};
    (void) actor_id;
    return snap;
}

object_reserve_request_t make_reserve_request (const std::string &actor_id = "actor-1",
                                               location_owner_token_t owner = make_owner ())
{
    object_reserve_request_t req;
    req.key = actor_key (actor_id);
    req.intent = {.stable_type = "player"};
    req.target = {"mesh", node_rid_t::from_string ("node-1"), 7, owner};
    req.capacity_bundle = {.actor_slots = 1};
    return req;
}

creation_operation_identity_t make_operation (std::uint64_t low = 42)
{
    return {node_rid_t::from_string ("source-1"), 3, {1, low}};
}

creation_terminal_record_t make_terminal (const creation_operation_identity_t &op)
{
    return {op, {std::byte{0x08}, std::byte{0x01}}, std::chrono::system_clock::now () + 5min};
}

task_t<void> completed_void ()
{
    co_return;
}

TEST (TargetReservationTest, RenewalCleanupSkipsInFlightReservationUntilProcessingFinishes)
{
    auto tracker = unconfirmed_reservation_tracker_t::create ();
    const auto owner = make_owner ();
    auto handle = tracker->track (actor_key (), actor_authority_key ("actor-1"), "res-1", owner);
    auto write = handle.write_submitted ();
    ASSERT_TRUE (write.has_value ());

    std::vector<std::string> cleaned;
    auto cleanup = [&cleaned] (discarded_reservation_t item) -> task_t<void> {
        cleaned.push_back (item.reservation_id);
        co_return;
    };
    auto current_owner = [owner] () -> std::optional<location_owner_token_t> { return owner; };

    // Live in-flight write must NEVER be cleaned on renewal tick.
    tracker->settle_on_renewal (cleanup, current_owner).result ().value ();
    EXPECT_TRUE (cleaned.empty ());

    // Even after write is marked unanswered, live processing must wait until finish_processing().
    write->unanswered ();
    tracker->settle_on_renewal (cleanup, current_owner).result ().value ();
    EXPECT_TRUE (cleaned.empty ());

    handle.finish_processing ();
    tracker->settle_on_renewal (cleanup, current_owner).result ().value ();
    ASSERT_EQ (cleaned.size (), 1u);
    EXPECT_EQ (cleaned.front (), "res-1");
    EXPECT_EQ (tracker->size (), 0u);
}

TEST (TargetReservationTest, AmbiguousWriteRemainsTrackedAfterRetryConflict)
{
    auto tracker = unconfirmed_reservation_tracker_t::create ();
    const auto owner = make_owner ();
    auto handle = tracker->track (actor_key (), actor_authority_key ("actor-1"), "res-2", owner);

    auto first = handle.write_submitted ();
    ASSERT_TRUE (first.has_value ());
    first->unanswered ();

    // A later retry receives a definitive Conflict answer, which must NOT clear the earlier
    // unanswered write.
    auto second = handle.write_submitted ();
    ASSERT_TRUE (second.has_value ());
    second->answered ();

    handle.finish_processing ();
    EXPECT_EQ (tracker->size (), 1u);

    std::vector<std::string> cleaned;
    tracker
      ->settle_on_renewal (
        [&cleaned] (discarded_reservation_t item) -> task_t<void> {
            cleaned.push_back (item.reservation_id);
            co_return;
        },
        [owner] () -> std::optional<location_owner_token_t> { return owner; })
      .result ()
      .value ();
    ASSERT_EQ (cleaned.size (), 1u);
    EXPECT_EQ (cleaned.front (), "res-2");
}

TEST (TargetReservationTest, PreCallbackAbortDoesNotWriteFailedTerminal)
{
    auto tracker = unconfirmed_reservation_tracker_t::create ();
    const auto owner = make_owner ();
    auto handle = tracker->track (actor_key (), actor_authority_key ("actor-1"), "res-3", owner);
    auto write = handle.write_submitted ();
    ASSERT_TRUE (write.has_value ());
    write->answered ();
    EXPECT_TRUE (handle.try_continue ());

    int abort_calls = 0;
    target_reservation_ops_t ops;
    ops.abort = [&abort_calls] (const object_abort_request_t &) -> task_t<object_abort_result_t> {
        ++abort_calls;
        co_return object_abort_result_t{object_aborted_t{}};
    };
    const auto snap = make_creating_snapshot ("actor-1", "res-3");
    object_reservation_fence_t fence{"res-3",
                                     snap.store_version,
                                     snap.object_generation,
                                     snap.authority_owner_generation,
                                     snap.allocation.target,
                                     snap.allocation.capacity_bundle};
    EXPECT_TRUE (
      abort_reservation_without_terminal (ops, handle, actor_key (), fence).result ().value ());
    EXPECT_EQ (abort_calls, 1);
    EXPECT_EQ (tracker->size (), 0u);
}

TEST (TargetReservationTest, MissingAuthorityAfterReserveFollowsLocationRuntimeSectionSeven)
{
    const auto tracker = unconfirmed_reservation_tracker_t::create ();
    const auto owner = make_owner ();
    auto handle = tracker->track (actor_key (), actor_authority_key ("actor-1"), "res-7", owner);
    auto first = handle.write_submitted ();
    ASSERT_TRUE (first);
    first->unanswered ();
    auto second = handle.write_submitted ();
    ASSERT_TRUE (second);
    second->answered ();
    ASSERT_TRUE (handle.try_continue ());

    target_reservation_ops_t ops;
    ops.abort = [] (const object_abort_request_t &) -> task_t<object_abort_result_t> {
        co_return object_abort_result_t{object_abort_conflict_t{authority_missing_t{}}};
    };
    const auto fence = reservation_fence (make_creating_snapshot ("actor-1", "res-7"));
    ASSERT_TRUE (fence);
    EXPECT_TRUE (
      abort_reservation_without_terminal (ops, handle, actor_key (), *fence).result ().value ());
    ASSERT_EQ (tracker->size (), 1u);
    tracker
      ->settle_on_renewal_checked (
        [] (const discarded_reservation_t &item) -> task_t<bool> {
            EXPECT_EQ ("res-7", item.reservation_id);
            co_return true;
        },
        [owner] { return std::optional{owner}; })
      .result ()
      .value ();
    EXPECT_EQ (tracker->size (), 0u);
}

TEST (TargetReservationTest, ContinuedReservationIsRetriedAfterTokenLossAndCleanupConflict)
{
    auto tracker = unconfirmed_reservation_tracker_t::create ();
    const auto owner = make_owner ();
    auto handle = tracker->track (actor_key (), actor_authority_key ("actor-1"), "res-late", owner);
    auto write = handle.write_submitted ();
    ASSERT_TRUE (write);
    ASSERT_TRUE (handle.try_continue ());
    write->answered ();

    int calls = 0;
    auto cleanup = [&calls] (const discarded_reservation_t &item) -> task_t<bool> {
        EXPECT_EQ (item.reservation_id, "res-late");
        co_return ++calls == 2;
    };
    std::optional<location_owner_token_t> current = owner;
    auto renew = [&] {
        tracker->settle_on_renewal_checked (cleanup, [&] { return current; }).result ().value ();
    };
    renew ();
    EXPECT_EQ (calls, 0);
    current.reset ();
    renew ();
    EXPECT_EQ (calls, 0);
    EXPECT_EQ (tracker->size (), 1u);

    current = make_owner ("owner-1", 2);
    renew ();
    EXPECT_EQ (calls, 1);
    EXPECT_EQ (tracker->size (), 1u);
    renew ();
    EXPECT_EQ (calls, 2);
    EXPECT_EQ (tracker->size (), 0u);
}

TEST (TargetReservationTest, ContinuedCleanupWaitsForCreationAndOutstandingWrites)
{
    for (bool late_reply : {false, true}) {
        auto tracker = unconfirmed_reservation_tracker_t::create ();
        const auto owner = make_owner ();
        auto handle =
          tracker->track (actor_key (), actor_authority_key ("actor-1"), "res-own", owner);
        auto write = handle.write_submitted ();
        ASSERT_TRUE (write);
        if (!late_reply)
            write->unanswered ();
        ASSERT_TRUE (handle.try_continue ());

        int calls = 0;
        auto cleanup = [&calls] (const discarded_reservation_t &item) -> task_t<bool> {
            EXPECT_TRUE (item.stored);
            EXPECT_EQ (item.reservation_id, "res-own");
            co_return ++calls == 2;
        };
        auto renew = [&] {
            tracker->settle_on_renewal_checked (cleanup, [owner] { return std::optional{owner}; })
              .result ()
              .value ();
        };
        renew ();
        EXPECT_EQ (calls, 0);
        handle.finish_processing ();
        if (late_reply) {
            renew ();
            EXPECT_EQ (calls, 0);
            write->answered ();
        }
        renew ();
        EXPECT_EQ (calls, 1);
        EXPECT_EQ (tracker->size (), 1u);
        renew ();
        EXPECT_EQ (calls, 2);
        EXPECT_EQ (tracker->size (), 0u);
    }
}

TEST (TargetReservationTest, ConfirmedReadyDoesNotScheduleRenewalCleanup)
{
    auto tracker = unconfirmed_reservation_tracker_t::create ();
    const auto owner = make_owner ();
    auto handle = tracker->track (actor_key (), actor_authority_key ("actor-1"), "res-4", owner);
    auto write = handle.write_submitted ();
    ASSERT_TRUE (write.has_value ());
    write->answered ();
    EXPECT_TRUE (handle.try_continue ());
    handle.mark_creation_finished ();

    EXPECT_EQ (tracker->size (), 0u);
    int cleanup_calls = 0;
    tracker
      ->settle_on_renewal (
        [&cleanup_calls] (discarded_reservation_t) -> task_t<void> {
            ++cleanup_calls;
            co_return;
        },
        [owner] () -> std::optional<location_owner_token_t> { return owner; })
      .result ()
      .value ();
    EXPECT_EQ (cleanup_calls, 0);
}

TEST (TargetReservationTest, ReserveConflictReadsAuthorityThenTerminal)
{
    std::vector<std::string> sequence;
    target_reservation_ops_t ops;
    ops.new_reservation_id = [] { return std::string ("res-seq"); };
    ops.owns_live = [] { return true; };
    ops.reserve = [&sequence] (const object_reserve_request_t &,
                               const std::string &res_id) -> task_t<target_reserve_result_t> {
        EXPECT_EQ (res_id, "res-seq");
        sequence.push_back ("reserve");
        co_return target_reserve_result_t{object_reserve_conflict_t{authority_missing_t{}}};
    };
    ops.read_authority = [&sequence] (const authority_key_t &) -> task_t<authority_read_result_t> {
        sequence.push_back ("read_authority");
        co_return authority_read_result_t{authority_missing_t{}};
    };
    const auto op = make_operation ();
    ops.read_creation_terminal = [&sequence, op] (const creation_operation_identity_t &)
      -> task_t<std::optional<creation_terminal_record_t>> {
        sequence.push_back ("read_terminal");
        co_return std::make_optional (make_terminal (op));
    };

    const auto outcome = reserve_target_creation ({ops,
                                                   unconfirmed_reservation_tracker_t::create (),
                                                   make_reserve_request (),
                                                   op,
                                                   std::chrono::steady_clock::now () + 5s,
                                                   {}})
                           .result ()
                           .value ();
    EXPECT_TRUE (std::holds_alternative<target_reserve_already_completed_t> (outcome.result));
    ASSERT_EQ (sequence.size (), 3u);
    EXPECT_EQ (sequence[0], "reserve");
    EXPECT_EQ (sequence[1], "read_authority");
    EXPECT_EQ (sequence[2], "read_terminal");
}

TEST (TargetReservationTest, AmbiguousReserveMissingRetriesWithBoundedBackoff)
{
    std::vector<std::chrono::milliseconds> delays;
    std::vector<std::string> ids;
    int attempt = 0;
    const auto base = std::chrono::steady_clock::now ();
    target_reservation_ops_t ops;
    ops.now = [base] { return base; };
    ops.new_reservation_id = [] { return std::string ("res-retry"); };
    ops.owns_live = [] { return true; };
    ops.delay = [&delays] (std::chrono::milliseconds d, std::stop_token) -> task_t<void> {
        delays.push_back (d);
        return completed_void ();
    };
    ops.reserve = [&attempt, &ids] (const object_reserve_request_t &,
                                    const std::string &res_id) -> task_t<target_reserve_result_t> {
        ids.push_back (res_id);
        ++attempt;
        if (attempt <= 3)
            throw framework_exception_t (framework_error_kind_t::unavailable, "lost answer");
        const auto snap = make_creating_snapshot ("actor-1", res_id);
        object_reservation_fence_t fence{res_id,
                                         snap.store_version,
                                         snap.object_generation,
                                         snap.authority_owner_generation,
                                         snap.allocation.target,
                                         snap.allocation.capacity_bundle};
        co_return target_reserve_result_t{object_reserved_t{fence, snap}};
    };
    ops.read_authority = [] (const authority_key_t &) -> task_t<authority_read_result_t> {
        co_return authority_read_result_t{authority_missing_t{}};
    };
    ops.read_creation_terminal = [] (const creation_operation_identity_t &)
      -> task_t<std::optional<creation_terminal_record_t>> { co_return std::nullopt; };

    auto tracker = unconfirmed_reservation_tracker_t::create ();
    const auto outcome =
      reserve_target_creation (
        {ops, tracker, make_reserve_request (), make_operation (), base + 10s, {}})
        .result ()
        .value ();
    ASSERT_TRUE (std::holds_alternative<object_reserved_t> (outcome.result));
    int cleanups = 0;
    auto renew = [&] {
        tracker
          ->settle_on_renewal_checked (
            [&cleanups] (const discarded_reservation_t &item) -> task_t<bool> {
                EXPECT_TRUE (item.stored);
                EXPECT_EQ (item.reservation_id, "res-retry");
                ++cleanups;
                co_return true;
            },
            [] { return std::optional{make_owner ()}; })
          .result ()
          .value ();
    };
    auto fail_creation = [&] {
        unconfirmed_reservation_tracker_t::creation_scope_t creation_scope{outcome.tracked};
        renew ();
        EXPECT_EQ (cleanups, 0);
        throw framework_exception_t (framework_error_kind_t::unavailable, "creation interrupted");
    };
    EXPECT_THROW (fail_creation (), framework_exception_t);
    renew ();
    EXPECT_EQ (cleanups, 1);
    EXPECT_EQ (tracker->size (), 0u);
    ASSERT_EQ (ids.size (), 4u);
    for (const auto &id : ids)
        EXPECT_EQ (id, "res-retry");
    ASSERT_EQ (delays.size (), 3u);
    EXPECT_EQ (delays[0], 10ms);
    EXPECT_EQ (delays[1], 20ms);
    EXPECT_EQ (delays[2], 40ms);
    EXPECT_EQ (next_creation_retry_delay (500ms), 1000ms);
    EXPECT_EQ (next_creation_retry_delay (1000ms), 1000ms);
}

TEST (TargetReservationTest, SettlementRetriesAcrossCapacityConflictWithoutDeadline)
{
    in_memory_location_store_t store;
    const store_key_t capacity{"capacity"};
    const store_key_t authority{"authority"};
    const auto put = [&] (store_key_t key) {
        return store_put_t{key, {std::byte{1}}, std::nullopt};
    };
    const auto version = [&] (store_key_t key) {
        return std::get<store_found_t> (store.read (key).result ().value ()).value.version;
    };
    const auto update = [&] (store_key_t key) {
        EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (
          store.write ({{}, {put (key)}}).result ().value ()));
    };
    update (authority);
    update (capacity);
    const auto original = version (authority);
    auto creating = make_creating_snapshot ("actor-1", "res-settle", original.value);
    std::vector<std::string> versions;
    std::vector<std::chrono::milliseconds> delays;
    target_reservation_ops_t ops;
    ops.delay = [&] (std::chrono::milliseconds d, std::stop_token) {
        delays.push_back (d);
        return completed_void ();
    };
    ops.read_authority = [&] (const authority_key_t &) -> task_t<authority_read_result_t> {
        EXPECT_EQ (version (authority).value, original.value);
        co_return authority_read_result_t{creating};
    };
    ops.read_creation_terminal = [] (const creation_operation_identity_t &)
      -> task_t<std::optional<creation_terminal_record_t>> { co_return std::nullopt; };
    const auto settled =
      settle_target_creation (
        {ops, actor_authority_key ("actor-1"), creating, "res-settle", make_operation (),
         [&] (const authority_snapshot_t &current) -> task_t<bool> {
             EXPECT_EQ (current.store_version, original.value);
             const auto observed = version (capacity);
             versions.push_back (observed.value);
             if (versions.size () < 3)
                 update (capacity);
             store_write_request_t write{
               {store_version_condition_t{authority, {current.store_version}},
                store_version_condition_t{capacity, observed}},
               {put (authority), put (capacity)}};
             const auto outcome = co_await store.write (std::move (write));
             if (versions.size () < 3)
                 EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (outcome));
             co_return std::holds_alternative<store_write_applied_t> (outcome);
         }})
        .result ()
        .value ();
    EXPECT_EQ (settled.outcome, settle_outcome_t::applied);
    ASSERT_EQ (versions.size (), 3u);
    EXPECT_NE (versions[0], versions[1]);
    EXPECT_NE (versions[1], versions[2]);
    EXPECT_EQ (delays.size (), 2u);
}

TEST (TargetReservationTest, HungWriteSettlementExitsImmediatelyOnOwnerLeaseLoss)
{
    std::atomic_bool live{true};
    owner_lease_ended_listener_t fire_lease_loss;
    auto never_completing_write = std::make_shared<task_completion_source_t<bool>> ();

    target_reservation_ops_t ops;
    ops.owns_live = [&live] { return live.load (std::memory_order_acquire); };
    ops.on_owner_lease_ended = [&fire_lease_loss] (owner_lease_ended_listener_t listener) {
        fire_lease_loss = std::move (listener);
        return std::function<void ()>{[] {}};
    };

    auto settling = settle_target_creation (
      {ops, actor_authority_key ("actor-1"), make_creating_snapshot ("actor-1", "res-hung"),
       "res-hung", make_operation (),
       [never_completing_write] (const authority_snapshot_t &) -> task_t<bool> {
           return never_completing_write->task ();
       }});
    EXPECT_FALSE (settling.await_ready ());
    ASSERT_TRUE (static_cast<bool> (fire_lease_loss));

    live.store (false, std::memory_order_release);
    fire_lease_loss ();

    const auto settled = settling.result ().value ();
    EXPECT_EQ (settled.outcome, settle_outcome_t::lease_ended);
}

TEST (TargetReservationTest, AuthorityReadRetainsItsInputsThroughLeaseEnd)
{
    auto pending = std::make_shared<task_completion_source_t<authority_read_result_t>> ();
    auto lifetime = std::make_shared<int> (0);
    std::weak_ptr<int> reading = lifetime;
    std::atomic_bool live{true};
    std::atomic_bool first_read_started{false};
    owner_lease_ended_listener_t end_lease;
    target_reservation_ops_t ops;
    ops.owns_live = [&] { return live.load (); };
    ops.on_owner_lease_ended = [&] (owner_lease_ended_listener_t callback) {
        end_lease = std::move (callback);
        return [] {};
    };
    ops.read_authority = [pending, &first_read_started] (const authority_key_t &) {
        first_read_started = true;
        return pending->task ();
    };
    ops.read_creation_terminal = [lifetime] (const creation_operation_identity_t &)
      -> task_t<std::optional<creation_terminal_record_t>> {
        ++*lifetime;
        co_return std::nullopt;
    };
    lifetime.reset ();
    {
        auto settling = settle_target_creation (
          {std::move (ops), actor_authority_key ("actor-1"),
           make_creating_snapshot ("actor-1", "lease"), "lease", make_operation (),
           [] (const authority_snapshot_t &) -> task_t<bool> { co_return false; }});
        ASSERT_TRUE (
          test::host_lifecycle::wait_until ([&] { return first_read_started.load (); }, 2s));
        ASSERT_FALSE (settling.await_ready ());
        live = false;
        end_lease ();
        ASSERT_TRUE (
          test::host_lifecycle::wait_until ([&] { return settling.await_ready (); }, 2s));
        EXPECT_EQ (settling.result ().value ().outcome, settle_outcome_t::lease_ended);
    }
    ASSERT_FALSE (reading.expired ());
    pending->complete (result_t<authority_read_result_t>::success (authority_missing_t{}));
    EXPECT_TRUE (test::host_lifecycle::wait_until ([&] { return reading.expired (); }, 2s));
}

TEST (TargetReservationTest, ReadCompletingAfterLeaseLossReturnsLeaseEnded)
{
    std::atomic_bool live{true};
    auto op = make_operation ();
    target_reservation_ops_t ops;
    ops.owns_live = [&live] { return live.load (std::memory_order_acquire); };
    ops.read_authority = [] (const authority_key_t &) -> task_t<authority_read_result_t> {
        co_return authority_read_result_t{make_creating_snapshot ("actor-1", "res-read")};
    };
    ops.read_creation_terminal = [&live, op] (const creation_operation_identity_t &)
      -> task_t<std::optional<creation_terminal_record_t>> {
        // Lease ends right before the read returns a found terminal!
        live.store (false, std::memory_order_release);
        co_return std::make_optional (make_terminal (op));
    };

    const auto settled =
      settle_target_creation (
        {ops, actor_authority_key ("actor-1"), make_creating_snapshot ("actor-1", "res-read"),
         "res-read", op, [] (const authority_snapshot_t &) -> task_t<bool> { co_return false; }})
        .result ()
        .value ();
    EXPECT_EQ (settled.outcome, settle_outcome_t::lease_ended);
    EXPECT_FALSE (settled.terminal.has_value ());
}

TEST (StoredCreationTerminalTest, CallerCancelSkipsRead)
{
    std::stop_source cancel;
    cancel.request_stop ();
    int reads = 0;
    const auto res =
      read_stored_creation_terminal_once (
        {[&reads] (const creation_operation_identity_t &)
           -> task_t<std::optional<creation_terminal_record_t>> {
             ++reads;
             co_return std::nullopt;
         },
         make_operation (), std::chrono::steady_clock::now () + 5s, 3000ms, cancel.get_token ()})
        .result ()
        .value ();
    EXPECT_EQ (res.status, stored_terminal_status_t::cancelled);
    EXPECT_EQ (reads, 0);
}

TEST (StoredCreationTerminalTest, CorruptRecordReturnsDataLost)
{
    const auto res = read_stored_creation_terminal_once (
                       {[] (const creation_operation_identity_t &)
                          -> task_t<std::optional<creation_terminal_record_t>> {
                            throw framework_exception_t (framework_error_kind_t::data_lost,
                                                         "corrupt creation terminal");
                        },
                        make_operation (),
                        std::chrono::steady_clock::now () + 5s,
                        3000ms,
                        {}})
                       .result ()
                       .value ();
    EXPECT_EQ (res.status, stored_terminal_status_t::data_lost);
}

TEST (StoredCreationTerminalTest, BoundsReadByRenewTimeoutAndCallerDeadlineSeparately)
{
    auto never =
      std::make_shared<task_completion_source_t<std::optional<creation_terminal_record_t>>> ();
    const auto base = std::chrono::steady_clock::now ();

    // When caller deadline expires before renew_timeout -> deadline_exceeded.
    const auto deadline_first =
      read_stored_creation_terminal_once (
        {[never] (const creation_operation_identity_t &) { return never->task (); },
         make_operation (),
         base + 20ms,
         5000ms,
         {}})
        .result ()
        .value ();
    EXPECT_EQ (deadline_first.status, stored_terminal_status_t::deadline_exceeded);

    // When renew_timeout expires before caller deadline -> renew_timeout.
    const auto renew_first =
      read_stored_creation_terminal_once (
        {[never] (const creation_operation_identity_t &) { return never->task (); },
         make_operation (),
         base + 5000ms,
         20ms,
         {}})
        .result ()
        .value ();
    EXPECT_EQ (renew_first.status, stored_terminal_status_t::renew_timeout);

    // Already-expired caller deadline skips Store read completely.
    int reads = 0;
    const auto expired =
      read_stored_creation_terminal_once ({[&reads] (const creation_operation_identity_t &)
                                             -> task_t<std::optional<creation_terminal_record_t>> {
                                               ++reads;
                                               co_return std::nullopt;
                                           },
                                           make_operation (),
                                           base - 1ms,
                                           3000ms,
                                           {}})
        .result ()
        .value ();
    EXPECT_EQ (expired.status, stored_terminal_status_t::deadline_exceeded);
    EXPECT_EQ (reads, 0);
}

TEST (StoredCreationTerminalTest, FoundTerminalReturnsRecord)
{
    const auto op = make_operation (77);
    const auto expected = make_terminal (op);
    const auto res =
      read_stored_creation_terminal_once (
        {[expected] (const creation_operation_identity_t &)
           -> task_t<std::optional<creation_terminal_record_t>> { co_return expected; },
         op,
         std::chrono::steady_clock::now () + 5s,
         3000ms,
         {}})
        .result ()
        .value ();
    EXPECT_EQ (res.status, stored_terminal_status_t::found);
    ASSERT_TRUE (res.terminal.has_value ());
    EXPECT_EQ (res.terminal->terminal_envelope, expected.terminal_envelope);
}

namespace
{
// Computes a payload size whose serialized CreationOperationTerminalV2 envelope
// lands on exact_envelope_bytes (or returns oversized if payload itself is larger).
std::size_t payload_size_for_exact_terminal_bytes (placement_object_kind_t,
                                                   protocol::actor_create_result_t result_kind,
                                                   const actor_ref_t &identity,
                                                   std::size_t target_envelope_bytes)
{
    // Use 32,768 bytes so the protobuf varint length prefix has the exact same
    // 3-byte width as payloads near 1,048,576 bytes (16,384 <= n < 2,097,152).
    constexpr std::size_t probe_bytes = 32768;
    const protocol::application_payload_t probe{"reply", "application/octet-stream",
                                                std::vector<std::uint8_t> (probe_bytes, 0x42)};
    const auto base = mesh_node_host_service_detail::actor_terminal_envelope (
      service::v1::REQUEST_TERMINAL_RESULT_OK, std::nullopt, result_kind, identity, probe);
    const std::size_t overhead = base.size () - probe_bytes;
    EXPECT_LT (overhead, target_envelope_bytes);
    return target_envelope_bytes - overhead;
}
} // namespace

TEST (CreationTerminalSizeTest, ExactOneMiBSucceedsAndOneByteOverFailsForApprovalAndRejection)
{
    constexpr std::size_t limit = mesh_node_host_service_detail::kMaxCreationTerminalResultBytes;
    EXPECT_EQ (limit, 1024u * 1024u);

    for (const auto kind : {placement_object_kind_t::actor, placement_object_kind_t::user_spot}) {
        const auto id = kind == placement_object_kind_t::actor ? "actor-size" : "spot-size";
        const auto ref = zlink::framework::detail::actor_ref_access_t::make (
          node_rid_t::from_string ("node-1"), "type-a", id, 1, "mesh");
        for (const auto result_kind : {protocol::actor_create_result_t::created,
                                       protocol::actor_create_result_t::rejected}) {
            const auto exact_payload_bytes =
              payload_size_for_exact_terminal_bytes (kind, result_kind, ref, limit);
            protocol::application_payload_t exact_reply{
              "reply", "application/octet-stream",
              std::vector<std::uint8_t> (exact_payload_bytes, 0x41)};
            const auto exact = mesh_node_host_service_detail::prepare_creation_terminal_envelope (
              kind, service::v1::REQUEST_TERMINAL_RESULT_OK, std::nullopt, result_kind, ref,
              exact_reply);
            EXPECT_FALSE (exact.oversized);
            EXPECT_EQ (exact.envelope.size (), limit);

            // One byte over the serialized 1,048,576-byte limit must become typed Failed.
            protocol::application_payload_t oversized_reply{
              "reply", "application/octet-stream",
              std::vector<std::uint8_t> (exact_payload_bytes + 1, 0x41)};
            const auto over = mesh_node_host_service_detail::prepare_creation_terminal_envelope (
              kind, service::v1::REQUEST_TERMINAL_RESULT_OK, std::nullopt, result_kind, ref,
              oversized_reply);
            EXPECT_TRUE (over.oversized);
            service::v1::CreationOperationTerminalV2 decoded;
            ASSERT_TRUE (decoded.ParseFromArray (over.envelope.data (),
                                                 static_cast<int> (over.envelope.size ())));
            EXPECT_EQ (decoded.terminal_result (),
                       service::v1::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR);
            EXPECT_FALSE (decoded.has_creation ());
            const auto expected_code = kind == placement_object_kind_t::user_spot
                                         ? service::v1::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED
                                         : service::v1::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED;
            EXPECT_EQ (decoded.failure_code (), expected_code);
            EXPECT_EQ (user_spot_terminal::map_user_spot_wire_failure (
                         {0, static_cast<std::uint32_t> (decoded.terminal_result ()),
                          static_cast<std::uint32_t> (decoded.failure_code ())},
                         true),
                       framework_error_kind_t::internal_failure);
        }
    }
}

using test::host_lifecycle::wait_until;

TEST (LocalCreationAdmissionTest, MapsRelocatingRelocatedAndDrainingPerSpec)
{
    zlink::framework::detail::spot_node_builder_state_t state ("test-node");
    auto drain = std::make_shared<std::atomic_bool> (false);
    state.drain_flag = drain;
    framework_runtime_state_t phase = framework_runtime_state_t::serving;
    state.host_lifecycle = [&phase] {
        zlink::framework::detail::host_lifecycle_snapshot_t snap;
        snap.phase = phase;
        return snap;
    };

    // Serving and open -> allowed.
    EXPECT_FALSE (state.host_relocation_admission_rejection ().has_value ());

    state.relocation_admission_sealed.store (true);
    EXPECT_EQ (state.host_relocation_admission_rejection (), framework_error_kind_t::unavailable);
    state.relocation_admission_sealed.store (false);

    // Relocating -> Unavailable (even if drain flag is also set).
    phase = framework_runtime_state_t::relocating;
    EXPECT_EQ (state.host_relocation_admission_rejection (), framework_error_kind_t::unavailable);
    drain->store (true, std::memory_order_release);
    EXPECT_EQ (state.host_relocation_admission_rejection (), framework_error_kind_t::unavailable);

    // Relocated -> Unavailable (even if drain flag is also set).
    phase = framework_runtime_state_t::relocated;
    EXPECT_EQ (state.host_relocation_admission_rejection (), framework_error_kind_t::unavailable);

    // Draining -> ShuttingDown.
    drain->store (false, std::memory_order_release);
    phase = framework_runtime_state_t::draining;
    EXPECT_EQ (state.host_relocation_admission_rejection (), framework_error_kind_t::shutting_down);

    // Stopping or drain flag without relocation phase -> ShuttingDown.
    phase = framework_runtime_state_t::serving;
    drain->store (true, std::memory_order_release);
    EXPECT_EQ (state.host_relocation_admission_rejection (), framework_error_kind_t::shutting_down);
    drain->store (false, std::memory_order_release);
    state.stopping.store (true, std::memory_order_release);
    EXPECT_EQ (state.host_relocation_admission_rejection (), framework_error_kind_t::shutting_down);
}

namespace
{
class recording_location_store_t final : public location_store_t
{
  public:
    explicit recording_location_store_t (std::shared_ptr<location_store_t> inner) :
        _inner (std::move (inner))
    {
    }

    task_t<store_read_result_t> read (store_key_t key) override
    {
        read_keys.push_back (key.value);
        return _inner->read (std::move (key));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        last_write_conditions = request.conditions;
        if (auto hook = std::exchange (before_write, std::function<void ()>{}))
            hook ();
        for (const auto &mutation : request.mutations) {
            if (const auto *put = std::get_if<store_put_t> (&mutation)) {
                if (put->key.value.starts_with (std::string ("creation-request") + '\0'))
                    saw_creation_request_write = true;
                if (put->key.value.starts_with (std::string ("creation-terminal") + '\0'))
                    saw_creation_terminal_write = true;
            }
        }
        return _inner->write (std::move (request));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return _inner->scan (std::move (request));
    }

    std::vector<std::string> read_keys;
    std::function<void ()> before_write;
    std::vector<store_condition_t> last_write_conditions;
    bool saw_creation_request_write = false;
    bool saw_creation_terminal_write = false;

  private:
    std::shared_ptr<location_store_t> _inner;
};

mesh_node_descriptor_t
make_node_descriptor (const location_owner_token_t &owner,
                      const std::string &rid_text = "node-1",
                      placement_object_kind_t kind = placement_object_kind_t::user_spot,
                      const std::string &stable_type = "room")
{
    mesh_node_descriptor_t desc;
    desc.mesh_name = "mesh";
    desc.rid = zlink::routing_id_t::from (rid_text);
    desc.lifecycle_generation = 1;
    desc.descriptor_revision = 1;
    desc.endpoint = "tcp://127.0.0.1:1";
    desc.application_version = 1;
    desc.object_capabilities.push_back ({.object_kind = kind,
                                         .stable_type = stable_type,
                                         .policy = maintenance_policy_kind_t::recreate});
    desc.object_role = object_role_t::server;
    desc.capacity.actors = {.limit = 16};
    desc.capacity.spots = {.limit = 16};
    if (kind == placement_object_kind_t::user_spot
        || kind == placement_object_kind_t::instance_spot)
        desc.capacity.spot_types.push_back ({kind, stable_type, {0, 0, 16}});
    desc.state = framework_runtime_state_t::serving;
    desc.security_identity = "test";
    desc.owner_id = owner.owner_id;
    desc.lease_generation = owner.lease_generation;
    return desc;
}

std::vector<std::byte> make_user_spot_payload (user_spot_authority_state_t state,
                                               const std::string &spot_id,
                                               const location_owner_token_t &owner)
{
    return encode_user_spot_authority_payload (
      {.state = state,
       .stable_type = "room",
       .spot_id = spot_id,
       .owner_id = owner.owner_id,
       .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
       .mesh_name = "mesh",
       .node_rid = node_rid_t::from_string ("node-1"),
       .node_generation = 1});
}
} // namespace

class TargetReservationCleanup : public ::testing::Test
{
  protected:
    void check_cleanup (bool before_abort,
                        bool reply = false,
                        bool close_host = false,
                        bool renew_during_read = false)
    {
        auto backing = std::make_shared<in_memory_location_store_t> ();
        auto store = std::make_shared<recording_location_store_t> (backing);
        provider_location_repository_t repo (*store);
        const auto claim = [&] {
            return std::get<owner_lease_claimed_t> (
                     repo.claim_owner_lease ("owner", 30s).result ().value ())
              .token;
        };
        const auto owner = claim ();
        ASSERT_EQ (
          repo.update_mesh_node (make_node_descriptor (owner), location_write_intent_t::new_claim)
            .result ()
            .value ()
            .status,
          location_write_status_t::stored);
        object_reserve_request_t request;
        request.key = {placement_object_kind_t::user_spot, "room-1"};
        request.intent = {.stable_type = "room"};
        request.target = {"mesh", node_rid_t::from_string ("node-1"), 1, owner};
        request.creating_payload =
          make_user_spot_payload (user_spot_authority_state_t::creating, "room-1", owner);
        request.capacity_bundle = {
          0, 1, spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "room", 1}};
        request.operation = make_operation ();
        const auto reserved =
          std::get<object_reserved_t> (repo.reserve (request).result ().value ());
        const auto key = spot_authority_key ("room-1");
        const auto tracker = unconfirmed_reservation_tracker_t::create ();
        auto tracked = tracker->track (request.key, key, reserved.fence.reservation_id, owner);
        auto write = tracked.write_submitted ();
        ASSERT_TRUE (write);
        write->answered ();
        ASSERT_TRUE (tracked.try_continue ());

        bool live = true;
        const auto end = [&] {
            repo.release_owner_lease (owner).result ().value ();
            live = false;
        };
        if (before_abort)
            end ();
        else
            store->before_write = end;
        target_reservation_ops_t ops;
        ops.owns_live = [&] { return live; };
        ops.abort = [&] (const object_abort_request_t &abort) {
            EXPECT_FALSE (before_abort);
            return repo.abort (abort);
        };
        EXPECT_FALSE (abort_reservation_without_terminal (ops, tracked, request.key, reserved.fence)
                        .result ()
                        .value ());
        ASSERT_FALSE (live);
        ASSERT_EQ (1u, tracker->size ());
        ASSERT_TRUE (std::holds_alternative<authority_snapshot_t> (
          repo.read_authority (key).result ().value ()));

        const auto next = claim ();
        ASSERT_NE (owner.lease_generation, next.lease_generation);
        if (reply) {
            std::vector<discarded_reservation_t> watched;
            int reads = 0;
            ops.cleanup_discarded_reservation = [&] (discarded_reservation_t item) {
                watched.push_back (std::move (item));
                return completed_void ();
            };
            task_completion_source_t<void> read_started;
            task_completion_source_t<void> resume_read;
            ops.read_creation_terminal = [&] (const creation_operation_identity_t &operation)
              -> task_t<std::optional<creation_terminal_record_t>> {
                ++reads;
                read_started.complete (result_t<void>::success ());
                co_await resume_read.task ();
                co_return make_terminal (operation);
            };
            bool active = true;
            auto serving = next;
            ops.target_owner = [&] { return active ? std::optional{serving} : std::nullopt; };
            auto pending =
              confirm_remote_abort (ops, tracked, request.key, reserved.fence, make_operation (),
                                    std::chrono::steady_clock::now () + 5s);
            ASSERT_EQ (1u, watched.size ());
            EXPECT_FALSE (pending.await_ready ());
            EXPECT_EQ (0, reads);
            const auto remaining = repo.cleanup_reservations (watched, next).result ().value ();
            ASSERT_TRUE (remaining.empty ());
            const auto started = read_started.task ().result_for (1s);
            EXPECT_TRUE (started && *started);
            EXPECT_EQ (1, reads);
            EXPECT_FALSE (pending.await_ready ());
            active = !close_host;
            if (renew_during_read)
                ++serving.lease_generation;
            resume_read.complete (result_t<void>::success ());
            const auto outcome = pending.result ().value ();
            if (close_host || renew_during_read) {
                EXPECT_FALSE (outcome);
                EXPECT_EQ (0u, tracker->size ());
                return;
            }
            const auto &answer = outcome;
            ASSERT_TRUE (answer);
            ASSERT_TRUE (answer.value ());
            EXPECT_EQ (make_terminal (make_operation ()).terminal_envelope,
                       answer.value ()->terminal_envelope);
            EXPECT_EQ (1, reads);
            EXPECT_EQ (0u, tracker->size ());
            return;
        }
        tracker
          ->settle_on_renewal_checked (
            [&] (const discarded_reservation_t &item) -> task_t<bool> {
                std::vector<discarded_reservation_t> items{item};
                const auto left = co_await repo.cleanup_reservations (std::move (items), next);
                co_return left.empty ();
            },
            [&] { return std::optional{next}; })
          .result ()
          .value ();
        EXPECT_EQ (0u, tracker->size ());
        EXPECT_TRUE (std::holds_alternative<authority_missing_t> (
          repo.read_authority (key).result ().value ()));
    }
};

TEST_F (TargetReservationCleanup, CallerStopDuringSettlementWaitsForCreationExit)
{
    auto backing = std::make_shared<in_memory_location_store_t> ();
    auto store = std::make_shared<recording_location_store_t> (backing);
    provider_location_repository_t repo (*store);
    const auto claim = [&] {
        return std::get<owner_lease_claimed_t> (
                 repo.claim_owner_lease ("owner", 30s).result ().value ())
          .token;
    };
    const auto owner = claim ();
    ASSERT_EQ (
      repo.update_mesh_node (make_node_descriptor (owner), location_write_intent_t::new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);
    object_reserve_request_t request;
    request.key = {placement_object_kind_t::user_spot, "room-1"};
    request.intent = {.stable_type = "room"};
    request.target = {"mesh", node_rid_t::from_string ("node-1"), 1, owner};
    request.creating_payload =
      make_user_spot_payload (user_spot_authority_state_t::creating, "room-1", owner);
    request.capacity_bundle = {
      0, 1, spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "room", 1}};
    request.operation = make_operation ();
    const auto reserved = std::get<object_reserved_t> (repo.reserve (request).result ().value ());
    const auto key = spot_authority_key ("room-1");
    const auto tracker = unconfirmed_reservation_tracker_t::create ();
    auto tracked = tracker->track (request.key, key, reserved.fence.reservation_id, owner);
    auto write = tracked.write_submitted ();
    ASSERT_TRUE (write);
    write->unanswered ();
    ASSERT_TRUE (tracked.try_continue ());
    auto renew = [&] {
        tracker
          ->settle_on_renewal_checked (
            [&] (const discarded_reservation_t &item) -> task_t<bool> {
                std::vector<discarded_reservation_t> items{item};
                const auto left = co_await repo.cleanup_reservations (std::move (items), owner);
                co_return left.empty ();
            },
            [owner] { return std::optional{owner}; })
          .result ()
          .value ();
    };
    std::stop_source caller;
    {
        unconfirmed_reservation_tracker_t::creation_scope_t scope{tracked};
        target_reservation_ops_t ops;
        ops.owns_live = [] { return true; };
        const auto creating =
          std::get<authority_snapshot_t> (repo.read_authority (key).result ().value ());
        const auto settled =
          settle_target_creation ({ops, key, creating, reserved.fence.reservation_id,
                                   make_operation (),
                                   [&] (const authority_snapshot_t &) -> task_t<bool> {
                                       caller.request_stop ();
                                       renew ();
                                       co_return true;
                                   }})
            .result ()
            .value ();
        const auto lookup = read_stored_creation_terminal_once (
                              {[&] (const creation_operation_identity_t &operation) {
                                   return repo.read_creation_terminal (operation);
                               },
                               make_operation (), std::chrono::steady_clock::now () + 5s, 3000ms,
                               caller.get_token ()})
                              .result ()
                              .value ();
        EXPECT_EQ (lookup.status, stored_terminal_status_t::cancelled);
        EXPECT_EQ (settled.outcome, settle_outcome_t::applied);
        EXPECT_TRUE (std::holds_alternative<authority_snapshot_t> (
          repo.read_authority (key).result ().value ()));
        EXPECT_EQ (1u, tracker->size ());
    }
    renew ();
    EXPECT_EQ (0u, tracker->size ());
    EXPECT_TRUE (
      std::holds_alternative<authority_missing_t> (repo.read_authority (key).result ().value ()));
}

TEST_F (TargetReservationCleanup, LocationSectionSeven)
{
    check_cleanup (true, true, true);
    check_cleanup (true, true, false, true);
}

// Cancellation §5: stop after registration, before any renewal can confirm removal.
class TargetShutdown : public ::testing::Test
{
  protected:
    struct repository_t : in_memory_location_repository_t
    {
        task_completion_source_t<void> registered;
        task_t<authority_read_result_t> read_authority_core (authority_key_t,
                                                             location_store_cancellation_t) override
        {
            registered.complete (result_t<void>::success ());
            throw framework_exception_t (framework_error_kind_t::unavailable, "Store is offline");
        }
    };

    void check (placement_object_kind_t kind)
    {
        const bool actor = kind == placement_object_kind_t::actor;
        auto store = std::make_shared<repository_t> ();
        std::weak_ptr<repository_t> lifetime = store;
        auto host = std::make_unique<location_runtime_t> (*store);
        host->start (zlink::routing_id_t::from ("node-1"));
        const object_creation_key_t key{kind, actor ? "actor-1" : "room-1"};
        const auto authority =
          actor ? actor_authority_key (key.global_id) : spot_authority_key (key.global_id);
        const auto prior = make_owner ();
        const auto tracker = unconfirmed_reservation_tracker_t::create ();
        auto tracked = tracker->track (key, authority, "res-1", prior);
        auto submitted = tracked.write_submitted ();
        ASSERT_TRUE (submitted);
        submitted->answered ();
        ASSERT_TRUE (tracked.try_continue ());
        tracked.finish_unconfirmed_cleanup ();
        const object_reservation_fence_t fence{
          "res-1", "v1", 1, 1, {"mesh", node_rid_t::from_string ("node-1"), 1, prior}, {}};
        target_reservation_ops_t ops;
        ops.cleanup_discarded_reservation = host->discarded_reservation_cleanup ();
        ops.read_creation_terminal = [store] (const creation_operation_identity_t &operation) {
            ADD_FAILURE () << "Unconfirmed removal cannot read a terminal";
            return store->read_creation_terminal (operation);
        };
        const auto deadline = std::chrono::steady_clock::now () + 10s;
        auto pending =
          confirm_remote_abort (std::move (ops), tracked, key, fence, make_operation (), deadline);
        const auto accepted = store->registered.task ().result_for (2s);
        ASSERT_TRUE (accepted && *accepted);
        ASSERT_FALSE (pending.await_ready ());
        host->stop ();
        host.reset ();
        store.reset ();
        const auto ended = pending.result_for (1s);
        EXPECT_TRUE (ended && *ended && !ended->value ());
        // The terminal wakes the caller before the completion worker destroys its frame.
        EXPECT_TRUE (test::host_lifecycle::wait_until ([&] { return lifetime.expired (); }, 1s))
          << "Store references still held: " << lifetime.use_count ();
        EXPECT_LT (std::chrono::steady_clock::now (), deadline);
    }
};

TEST_F (TargetShutdown, ActorFollowsCancellationSectionFive)
{
    check (placement_object_kind_t::actor);
}

TEST_F (TargetShutdown, UserSpotFollowsCancellationSectionFive)
{
    check (placement_object_kind_t::user_spot);
}

TEST_F (TargetReservationCleanup, TargetFollowsLocationSectionSeven)
{
    check_cleanup (true, true);
}

TEST_F (TargetReservationCleanup, OwnerLeaseAtAbortAdmission)
{
    check_cleanup (true);
}

TEST_F (TargetReservationCleanup, OwnerLeaseAtAbortCommit)
{
    check_cleanup (false);
}

TEST (RepositoryCreationContractTest, InMemoryReserveChecksTerminalMissingAndOmitsCreationRequest)
{
    EXPECT_FALSE (stores_creation_request_record (placement_object_kind_t::actor));
    EXPECT_FALSE (stores_creation_request_record (placement_object_kind_t::user_spot));
    EXPECT_FALSE (stores_creation_request_record (placement_object_kind_t::instance_spot));

    in_memory_location_repository_t repo;
    repo.configure_release_wait (0ms);
    const auto owner =
      std::get<owner_lease_claimed_t> (repo.claim_owner_lease ("owner-mem", 30s).result ().value ())
        .token;
    ASSERT_EQ (
      repo.update_mesh_node (make_node_descriptor (owner), location_write_intent_t::new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);

    const auto op = make_operation (101);
    object_reserve_request_t req;
    req.key = {placement_object_kind_t::user_spot, "spot-mem-1"};
    req.intent = {.stable_type = "room"};
    req.target = {"mesh", node_rid_t::from_string ("node-1"), 1, owner};
    req.creating_payload =
      make_user_spot_payload (user_spot_authority_state_t::creating, "spot-mem-1", owner);
    req.capacity_bundle = {
      0, 1, spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "room", 1}};
    req.operation = op;
    req.creation_request = {std::byte{0x41}};

    const auto reserved = repo.reserve (req).result ().value ();
    const auto *win = std::get_if<object_reserved_t> (&reserved);
    ASSERT_NE (win, nullptr);
    ASSERT_TRUE (win->creating.pending_creation.has_value ());
    EXPECT_FALSE (
      repo.read_creation_request (*win->creating.pending_creation).result ().value ().has_value ());

    // Complete User Spot creation with Ready payload and terminal record.
    const auto ready_payload =
      make_user_spot_payload (user_spot_authority_state_t::ready, "spot-mem-1", owner);
    const creation_terminal_publication_t pub{
      op, {std::byte{0x08}, std::byte{0x01}}, std::chrono::system_clock::now () + 30s};
    const auto completed =
      repo
        .complete_creation ({req.key, win->fence, object_creation_completed_t{ready_payload, pub}})
        .result ()
        .value ();
    EXPECT_TRUE (std::holds_alternative<object_creation_completed_result_t> (completed));

    // A second Reserve for the same operation identity returns object_already_completed_t.
    auto replay_req = req;
    replay_req.key.global_id = "spot-mem-2";
    const auto replay = repo.reserve (replay_req).result ().value ();
    const auto *already = std::get_if<object_already_completed_t> (&replay);
    ASSERT_NE (already, nullptr);
    EXPECT_EQ (already->terminal.terminal_envelope, pub.terminal_envelope);
}

TEST (RepositoryCreationContractTest, InMemoryCompleteCreationOmitsExpiredTerminalWithoutThrowing)
{
    in_memory_location_repository_t repo;
    repo.configure_release_wait (0ms);
    const auto owner =
      std::get<owner_lease_claimed_t> (repo.claim_owner_lease ("owner-exp", 30s).result ().value ())
        .token;
    ASSERT_EQ (
      repo.update_mesh_node (make_node_descriptor (owner), location_write_intent_t::new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);

    const auto op = make_operation (102);
    object_reserve_request_t req;
    req.key = {placement_object_kind_t::user_spot, "spot-exp"};
    req.intent = {.stable_type = "room"};
    req.target = {"mesh", node_rid_t::from_string ("node-1"), 1, owner};
    req.creating_payload =
      make_user_spot_payload (user_spot_authority_state_t::creating, "spot-exp", owner);
    req.capacity_bundle = {
      0, 1, spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "room", 1}};
    req.operation = op;

    const auto win = std::get<object_reserved_t> (repo.reserve (req).result ().value ());
    // deadline + 5min already elapsed before completion commits.
    const creation_terminal_publication_t expired_pub{
      op, {std::byte{0x08}, std::byte{0x01}}, std::chrono::system_clock::now () - 10min};
    const auto completed =
      repo.complete_creation ({req.key, win.fence, object_creation_rejected_t{expired_pub}})
        .result ()
        .value ();
    EXPECT_TRUE (std::holds_alternative<object_creation_completed_result_t> (completed));
    EXPECT_FALSE (repo.read_creation_terminal (op).result ().value ().has_value ());
    EXPECT_TRUE (std::holds_alternative<authority_missing_t> (
      repo.read_authority (spot_authority_key ("spot-exp")).result ().value ()));
}

TEST (RepositoryCreationContractTest,
      ProviderCompleteCreationReadsAuthorityBeforeTerminalAndOmitsExpired)
{
    auto backing = std::make_shared<in_memory_location_store_t> ();
    auto spy = std::make_shared<recording_location_store_t> (backing);
    provider_location_repository_t repo (*spy);
    const auto owner = std::get<owner_lease_claimed_t> (
                         repo.claim_owner_lease ("owner-prov", 30s).result ().value ())
                         .token;
    ASSERT_EQ (
      repo.update_mesh_node (make_node_descriptor (owner), location_write_intent_t::new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);

    const auto op = make_operation (201);
    object_reserve_request_t req;
    req.key = {placement_object_kind_t::user_spot, "spot-prov"};
    req.intent = {.stable_type = "room"};
    req.target = {"mesh", node_rid_t::from_string ("node-1"), 1, owner};
    req.creating_payload =
      make_user_spot_payload (user_spot_authority_state_t::creating, "spot-prov", owner);
    req.capacity_bundle = {
      0, 1, spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "room", 1}};
    req.operation = op;
    req.creation_request = {std::byte{0x41}};

    spy->saw_creation_request_write = false;
    const auto win = std::get<object_reserved_t> (repo.reserve (req).result ().value ());
    EXPECT_FALSE (spy->saw_creation_request_write);

    const std::string terminal_prefix = std::string ("creation-terminal") + '\0';
    const bool has_terminal_missing_condition =
      std::any_of (spy->last_write_conditions.begin (), spy->last_write_conditions.end (),
                   [&terminal_prefix] (const store_condition_t &condition) {
                       const auto *missing = std::get_if<store_missing_condition_t> (&condition);
                       return missing && missing->key.value.starts_with (terminal_prefix);
                   });
    EXPECT_TRUE (has_terminal_missing_condition);

    spy->read_keys.clear ();
    spy->saw_creation_terminal_write = false;
    const creation_terminal_publication_t expired_pub{
      op, {std::byte{0x08}, std::byte{0x01}}, std::chrono::system_clock::now () - 10min};
    const auto completed =
      repo.complete_creation ({req.key, win.fence, object_creation_rejected_t{expired_pub}})
        .result ()
        .value ();
    EXPECT_TRUE (std::holds_alternative<object_creation_completed_result_t> (completed));
    EXPECT_FALSE (spy->saw_creation_terminal_write);
    ASSERT_GE (spy->read_keys.size (), 2u);
    const auto authority_pos =
      std::find_if (spy->read_keys.begin (), spy->read_keys.end (), [] (const std::string &key) {
          return key.starts_with (std::string ("authority") + '\0');
      });
    const auto terminal_pos = std::find_if (
      spy->read_keys.begin (), spy->read_keys.end (),
      [&terminal_prefix] (const std::string &key) { return key.starts_with (terminal_prefix); });
    ASSERT_NE (authority_pos, spy->read_keys.end ());
    ASSERT_NE (terminal_pos, spy->read_keys.end ());
    EXPECT_LT (authority_pos, terminal_pos);
}

TEST (RepositoryCreationContractTest,
      ProviderReserveChecksTerminalMissingAndReturnsAlreadyCompleted)
{
    auto backing = std::make_shared<in_memory_location_store_t> ();
    provider_location_repository_t repo (*backing);
    const auto owner = std::get<owner_lease_claimed_t> (
                         repo.claim_owner_lease ("owner-prov-2", 30s).result ().value ())
                         .token;
    ASSERT_EQ (
      repo.update_mesh_node (make_node_descriptor (owner), location_write_intent_t::new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);

    const auto op = make_operation (202);
    object_reserve_request_t req;
    req.key = {placement_object_kind_t::user_spot, "spot-prov-a"};
    req.intent = {.stable_type = "room"};
    req.target = {"mesh", node_rid_t::from_string ("node-1"), 1, owner};
    req.creating_payload =
      make_user_spot_payload (user_spot_authority_state_t::creating, "spot-prov-a", owner);
    req.capacity_bundle = {
      0, 1, spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "room", 1}};
    req.operation = op;

    const auto win = std::get<object_reserved_t> (repo.reserve (req).result ().value ());
    const auto ready_payload =
      make_user_spot_payload (user_spot_authority_state_t::ready, "spot-prov-a", owner);
    const creation_terminal_publication_t pub{
      op, {std::byte{0x08}, std::byte{0x01}}, std::chrono::system_clock::now () + 30s};
    ASSERT_TRUE (std::holds_alternative<object_creation_completed_result_t> (
      repo.complete_creation ({req.key, win.fence, object_creation_completed_t{ready_payload, pub}})
        .result ()
        .value ()));

    auto replay_req = req;
    replay_req.key.global_id = "spot-prov-b";
    const auto replay = repo.reserve (replay_req).result ().value ();
    const auto *already = std::get_if<object_already_completed_t> (&replay);
    ASSERT_NE (already, nullptr);
    EXPECT_EQ (already->terminal.terminal_envelope, pub.terminal_envelope);
}

TEST (LocationRuntimeLeaseTest, OnOwnerLeaseEndedFiresOnStopAndUnsubscribeIsSafe)
{
    auto store = std::make_shared<in_memory_location_repository_t> ();
    location_options_t options;
    auto runtime = std::make_shared<location_runtime_t> (*store, options, "lease-test-owner");

    std::atomic_int fired{0};
    auto unsubscribe = runtime->on_owner_lease_ended ([&fired] { ++fired; });
    std::atomic_int unsubscribed_fired{0};
    auto unsubscribe_early =
      runtime->on_owner_lease_ended ([&unsubscribed_fired] { ++unsubscribed_fired; });
    unsubscribe_early ();

    // Teardown fires registered listeners (stop() returns early when never started).
    runtime.reset ();
    EXPECT_EQ (fired.load (), 1);
    EXPECT_EQ (unsubscribed_fired.load (), 0);

    // Unsubscribing after runtime teardown must be safe and idempotent.
    unsubscribe ();
}

TEST (UserSpotCreationContractTest, ReservedObjectsFollowLocationRuntimeSectionFive)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    using namespace runtime::stateful;
    offload_executor_t executor (1);
    for (const auto kind : {object_kind_t::user_spot, object_kind_t::actor}) {
        for (const bool observed : {false, true}) {
            stateful_object_runtime_t objects;
            object_ref_t first{kind, "member", 1, 1, "mesh", "host"};
            auto next = first;
            ++next.object_generation;
            const auto begin = [&] (object_ref_t ref) {
                return objects.begin_reserved_object_async (std::move (ref), "type", {})
                  .result ()
                  .value ();
            };
            const auto original = begin (first);
            ASSERT_TRUE (original.factory_owner);
            ASSERT_EQ (stateful_error_t::none,
                       objects.commit_create_async (original.attempt).result ().value ());
            auto gate = std::make_shared<serial_execution_queue_t> (
              executor, serial_execution_queue_options_t{});
            ASSERT_TRUE (objects.bind_execution_gate (first, gate).result ());
            EXPECT_EQ (stateful_error_t::generation_stale, begin (next).error);
            if (observed) {
                ASSERT_TRUE (objects
                               .discard_location_execution (
                                 [] (const auto &) { return status_t::ownership_lost; })
                               .result ());
                gate.reset ();
            } else {
                gate->cancel_pending (status_t::ownership_lost);
            }
            const auto replacement = begin (next);
            ASSERT_TRUE (replacement.factory_owner);
            EXPECT_EQ (stateful_error_t::generation_stale, begin (first).error);
            ASSERT_EQ (stateful_error_t::none,
                       objects.commit_create_async (replacement.attempt).result ().value ());
            EXPECT_EQ (create_status_t::existing, begin (next).status);
        }
    }
}

TEST (UserSpotCreationContractTest, OnClosingNeverCalledOnFailedCreation)
{
    auto node = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::spot_node_builder_state_t> ("closing-audit-node");
    auto executor = std::make_shared<offload_executor_t> (1);
    auto context = std::make_shared<zlink::framework::detail::spot_context_state_t> ();
    context->node = node;
    context->spot_id = "user-spot-failed";
    context->spot_name = "room";
    context->lifecycle_domain = zlink::framework::detail::spot_lifecycle_domain_t::user ();
    context->spot_instance = std::make_shared<int> (1);
    context->serial_executor = executor;
    context->serial_queue =
      std::make_shared<serial_execution_queue_t> (*executor, serial_execution_queue_options_t{});
    context->spot_serial_executor =
      std::make_shared<zlink::framework::detail::spot_serial_executor_t> (
        executor, node->lane, serial_lane_policy_t::per_actor_spot (), context->serial_queue,
        serial_execution_queue_t::execution_admission_t{});
    std::atomic_int on_closing_count{0};
    context->lifecycle.on_closing = [&on_closing_count] (void *, const spot_closing_context_t &,
                                                         std::stop_token) -> task_t<void> {
        ++on_closing_count;
        co_return;
    };

    const auto preparation = context->spot_serial_executor->begin_preparation ();
    ASSERT_TRUE (preparation);
    context->complete_preparation (false).result ().value ();
    executor->drain ();
    EXPECT_FALSE (context->spot_instance);
    EXPECT_EQ (on_closing_count.load (), 0);
}

namespace
{

class creation_reserve_repository_t : public in_memory_location_repository_t
{
  public:
    bool replay_on_reserve = false;
    std::atomic_bool reserving{false};
    task_completion_source_t<void> release_reserve;

    task_t<object_reserve_result_t> reserve_core (object_reserve_request_t request,
                                                  std::stop_token stop = {}) override
    {
        if (!replay_on_reserve)
            co_return co_await in_memory_location_repository_t::reserve_core (std::move (request),
                                                                              stop);
        auto terminal = make_terminal (request.operation.value ());
        terminal.terminal_envelope =
          mesh_node_host_service_detail::creation_failed_envelope (request.key.kind);
        reserving = true;
        co_await release_reserve.task ();
        co_return object_already_completed_t{std::move (terminal)};
    }
};

class commit_then_lose_response_repository_t final : public creation_reserve_repository_t
{
  public:
    commit_then_lose_response_repository_t () { configure_release_wait (0ms); }

    std::atomic_bool lose_next_completed_write{false};
    std::atomic_int complete_creation_calls{0};
    bool commit_on_terminal_read = false;
    bool gate_recovery = false;
    std::atomic_bool terminal_read_entered{false};
    task_completion_source_t<void> release_terminal_read;
    std::optional<object_complete_creation_request_t> pending;
    bool observed_creating = false;

    task_t<authority_read_result_t>
    read_authority_core (authority_key_t key, location_store_cancellation_t c = {}) override
    {
        auto current =
          co_await in_memory_location_repository_t::read_authority_core (std::move (key), c);
        if (pending) {
            const auto *snapshot = std::get_if<authority_snapshot_t> (&current);
            observed_creating =
              snapshot && snapshot->pending_creation
              && snapshot->pending_creation->reservation_id == pending->fence.reservation_id;
        }
        co_return current;
    }

    task_t<std::optional<creation_terminal_record_t>>
    read_creation_terminal (creation_operation_identity_t op, std::stop_token c = {}) override
    {
        if (pending) {
            auto request = std::exchange (pending, std::nullopt);
            const auto committed =
              co_await in_memory_location_repository_t::complete_creation_core (
                std::move (*request), c);
            EXPECT_TRUE (std::holds_alternative<object_creation_completed_result_t> (committed));
        }
        auto record =
          co_await in_memory_location_repository_t::read_creation_terminal (std::move (op), c);
        if (gate_recovery && record) {
            terminal_read_entered = true;
            co_await release_terminal_read.task ();
        }
        co_return record;
    }

    task_t<object_complete_creation_result_t>
    complete_creation_core (object_complete_creation_request_t req, std::stop_token c = {}) override
    {
        const bool should_lose =
          std::holds_alternative<object_creation_completed_t> (req.completion)
          && lose_next_completed_write.exchange (false, std::memory_order_acq_rel);
        complete_creation_calls.fetch_add (1, std::memory_order_relaxed);
        if (should_lose && commit_on_terminal_read) {
            pending = std::move (req);
            throw framework_exception_t (framework_error_kind_t::unavailable, "Write pending");
        }
        auto committed =
          co_await in_memory_location_repository_t::complete_creation_core (std::move (req), c);
        if (should_lose)
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "simulated lost write response after commit");
        co_return committed;
    }
};

runtime::mesh::service_node_descriptor_t make_host_descriptor (std::string rid_text)
{
    return {"reg-mesh", {rid_text.begin (), rid_text.end ()},          1, 1, "tcp://127.0.0.1:0",
            {},         runtime::mesh::service_node_state_t::preparing};
}

bool host_ready_peer (const runtime::mesh::service_topology_registry_t &topology,
                      const std::vector<std::uint8_t> &routing_id)
{
    const auto peer = topology.peer (routing_id);
    return peer && peer->ready;
}

std::shared_ptr<runtime::host::public_host_runtime_t> make_test_host (std::string rid_text)
{
    return std::make_shared<runtime::host::public_host_runtime_t> (
      runtime::host::host_options_t{test::runtime_failure_options (
        runtime::mesh::raw_mesh_node_options_t{.descriptor = make_host_descriptor (rid_text)})});
}

void connect_test_hosts (const std::shared_ptr<runtime::host::public_host_runtime_t> &source,
                         const std::shared_ptr<runtime::host::public_host_runtime_t> &target)
{
    auto noop = [] (const runtime::host::ready_record_t &, const runtime::host::receive_record_t &,
                    std::vector<zlink::message_t>, auto) {};
    ASSERT_TRUE (
      source->connect_peer (target->status ().local_endpoint (), target->status ().routing_id ()));
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while ((!host_ready_peer (source->transport ().topology (),
                              target->status ().routing_id ().to_bytes ())
            || !host_ready_peer (target->transport ().topology (),
                                 source->status ().routing_id ().to_bytes ()))
           && std::chrono::steady_clock::now () < deadline) {
        (void) source->dispatch_ready (noop);
        (void) target->dispatch_ready (noop);
        std::this_thread::sleep_for (1ms);
    }
    ASSERT_TRUE (host_ready_peer (source->transport ().topology (),
                                  target->status ().routing_id ().to_bytes ()));
}

mesh_node_descriptor_t make_reg_node_descriptor (const location_owner_token_t &owner,
                                                 const std::string &rid_text = "reg-target")
{
    mesh_node_descriptor_t desc;
    desc.mesh_name = "reg-mesh";
    desc.rid = zlink::routing_id_t::from (rid_text);
    desc.lifecycle_generation = 1;
    desc.descriptor_revision = 1;
    desc.endpoint = "tcp://127.0.0.1:1";
    desc.application_version = 1;
    desc.object_capabilities.push_back ({.object_kind = placement_object_kind_t::user_spot,
                                         .stable_type = "room",
                                         .policy = maintenance_policy_kind_t::recreate});
    desc.object_role = object_role_t::server;
    desc.capacity.actors = {.limit = 16};
    desc.capacity.spots = {.limit = 16};
    desc.capacity.spot_types.push_back ({placement_object_kind_t::user_spot, "room", {0, 0, 16}});
    desc.state = framework_runtime_state_t::serving;
    desc.security_identity = "test";
    desc.owner_id = owner.owner_id;
    desc.lease_generation = owner.lease_generation;
    return desc;
}

} // namespace

TEST (TargetReservationTest, CreatedTerminalRequiresExactOperationAndReservation)
{
    auto snap = make_creating_snapshot ("spot-match", "res-match", "v1", 11, 2);
    snap.allocation.object_kind = placement_object_kind_t::user_spot;
    const auto fence = *reservation_fence (snap);
    const auto operation = make_operation ();
    const auto terminal = make_terminal (operation);
    target_settle_result_t result{settle_outcome_t::terminal_found, terminal, snap};
    auto matches = [&] {
        return matches_own_created_terminal (result, operation, terminal.terminal_envelope,
                                             placement_object_kind_t::user_spot, fence);
    };
    EXPECT_TRUE (matches ());
    auto &observed = std::get<authority_snapshot_t> (*result.authority);
    observed.pending_creation->reservation_id = "other";
    EXPECT_FALSE (matches ());
    observed.allocation.state = placement_allocation_state_t::active;
    observed.pending_creation.reset ();
    EXPECT_TRUE (matches ());
    result.terminal->operation = make_operation (43);
    EXPECT_FALSE (matches ());
    result.terminal = terminal;
    result.terminal->terminal_envelope.clear ();
    EXPECT_FALSE (matches ());
    result.terminal = terminal;
    for (auto mismatch :
         {+[] (authority_snapshot_t &s) { ++s.object_generation; },
          +[] (authority_snapshot_t &s) { ++s.authority_owner_generation; },
          +[] (authority_snapshot_t &s) { s.owner.owner_id = "other"; },
          +[] (authority_snapshot_t &s) { ++s.owner.lease_generation; },
          +[] (authority_snapshot_t &s) { ++s.allocation.target.node_lifecycle_generation; },
          +[] (authority_snapshot_t &s) {
              s.allocation.target.node_rid = node_rid_t::from_string ("other");
          },
          +[] (authority_snapshot_t &s) {
              s.allocation.object_kind = placement_object_kind_t::actor;
          }}) {
        auto copy = observed;
        mismatch (observed);
        EXPECT_FALSE (matches ());
        observed = copy;
    }
    result.authority.reset ();
    EXPECT_FALSE (matches ());
}

class initial_read_repository_t final : public creation_reserve_repository_t
{
  public:
    task_completion_source_t<std::optional<creation_terminal_record_t>> read;
    std::atomic_int started{0};
    task_t<std::optional<creation_terminal_record_t>>
    read_creation_terminal (creation_operation_identity_t, std::stop_token = {}) override
    {
        ++started;
        return read.task ();
    }
};

TEST (TargetReservationTest, UserSpotJoinedRequestsRespectTheOriginalOwner)
{
    enum class stage_t
    {
        live,
        initial_read,
        reserve
    };
    for (const auto stage : {stage_t::live, stage_t::initial_read, stage_t::reserve}) {
        SCOPED_TRACE (static_cast<int> (stage));
        auto store = std::make_shared<initial_read_repository_t> ();
        store->replay_on_reserve = stage == stage_t::reserve;
        auto source = make_test_host ("reg-source");
        auto target = make_test_host ("reg-target");
        std::atomic_bool live{true};
        std::atomic_int generation{1};
        target->configure_session_route_owner (
          [&] { return make_owner ("owner-1", generation.load ()); });
        target->configure_target_reservation_hooks (unconfirmed_reservation_tracker_t::create (),
                                                    [&] { return live.load (); }, {}, {});
        target->configure_user_spot_operations (
          store,
          [] (const auto &, const runtime::stateful::object_ref_t &, const std::string &,
              const std::vector<std::byte> &,
              const std::string &) -> task_t<runtime::host::user_spot_materialize_result_t> {
              co_return runtime::host::user_spot_materialize_result_t{true, std::nullopt};
          });
        source->start ();
        target->start ();
        connect_test_hosts (source, target);

        const auto deadline_ms =
          static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                        std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                        .count ());
        protocol::user_spot_create_header_t request{
          1,
          {701, 1},
          source->status ().routing_id ().to_bytes (),
          source->status ().lifecycle_generation (),
          "lost-response-room",
          "room",
          deadline_ms,
          target->status ().routing_id ().to_bytes (),
          target->status ().lifecycle_generation (),
          {std::string (protocol::kCreationRequestPacketName), "application/octet-stream"}};
        const auto key = runtime::host::wire_operation_key (
          request.source_node_routing_id, request.source_node_generation, request.operation);
        std::atomic_int replies[2]{};
        std::atomic_int completions{0};
        for (int i = 0; i < 2; ++i) {
            request.correlation = i + 1;
            ASSERT_TRUE (source
                           ->create_user_spot_remote (
                             target->status ().routing_id (), request, {0x41}, 1s,
                             [&, i] (foundation::operation_terminal_t outcome,
                                     result_t<protocol::user_spot_create_reply_t> reply,
                                     std::optional<protocol::application_payload_t>) {
                                 if (outcome == foundation::operation_terminal_t::completed) {
                                     EXPECT_TRUE (!reply
                                                  || reply.value ().header.terminal_result
                                                       != protocol::pb::REQUEST_TERMINAL_RESULT_OK);
                                     ++replies[i];
                                 }
                                 ++completions;
                             })
                           .result ()
                           .value ());
        }
        auto pump = [&] {
            auto noop = [] (const runtime::host::ready_record_t &,
                            const runtime::host::receive_record_t &, std::vector<zlink::message_t>,
                            auto) {};
            (void) target->dispatch_ready (noop);
            (void) source->dispatch_ready (noop);
        };
        auto waiters = [&] {
            return runtime::host::public_host_runtime_test_access_t::user_spot_create_waiter_count (
              *target, key);
        };
        ASSERT_TRUE (wait_until (
          [&] {
              pump ();
              return store->started == 1 && waiters () == 1u;
          },
          2s));
        live = stage != stage_t::initial_read;
        using read_result_t = result_t<std::optional<creation_terminal_record_t>>;
        if (stage == stage_t::reserve) {
            store->read.complete (read_result_t::success (std::nullopt));
            ASSERT_TRUE (wait_until (
              [&] {
                  pump ();
                  return store->reserving.load ();
              },
              2s));
            ++generation;
            store->release_reserve.complete (result_t<void>::success ());
        } else if (stage == stage_t::live)
            store->read.complete (read_result_t::failure (framework_error_kind_t::unavailable,
                                                          "Location Store unavailable"));
        else
            store->read.complete (read_result_t::success (make_terminal (make_operation ())));
        ASSERT_TRUE (wait_until (
          [&] {
              pump ();
              return !waiters () && completions == 2;
          },
          2s));
        EXPECT_EQ (store->started.load (), 1);
        source->close ();
        target->close ();
        EXPECT_EQ (replies[0].load (), stage == stage_t::live ? 1 : 0);
        EXPECT_EQ (replies[1].load (), stage == stage_t::live ? 1 : 0);
    }
}

TEST (TargetReservationTest, UserSpotApprovedLostWriteResponseRecoversAndServesFirstRequest)
{
    for (bool between_reads : {false, true}) {
        SCOPED_TRACE (between_reads);
        auto store = std::make_shared<commit_then_lose_response_repository_t> ();
        store->commit_on_terminal_read = between_reads;
        const auto claimed = store->claim_owner_lease ("reg-owner-1", 30s).result ().value ();
        const auto owner = std::get<owner_lease_claimed_t> (claimed).token;
        ASSERT_EQ (store
                     ->update_mesh_node (make_reg_node_descriptor (owner),
                                         location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status,
                   location_write_status_t::stored);

        store->lose_next_completed_write.store (true, std::memory_order_release);

        auto source = make_test_host ("reg-source");
        auto target = make_test_host ("reg-target");
        target->configure_session_route_owner ([owner] { return owner; });
        std::atomic_int ready_confirm_calls{0};
        target->configure_location_execution (
          [] { return std::chrono::steady_clock::now (); },
          [&ready_confirm_calls] (const runtime::stateful::object_ref_t &)
            -> task_t<serial_execution_queue_t::ready_confirmation_t> {
              co_return [&ready_confirm_calls] (std::chrono::steady_clock::time_point) {
                  ready_confirm_calls.fetch_add (1, std::memory_order_relaxed);
              };
          });
        target->configure_user_spot_operations (
          store,
          [] (const auto &, const runtime::stateful::object_ref_t &, const std::string &,
              const std::vector<std::byte> &,
              const std::string &) -> task_t<runtime::host::user_spot_materialize_result_t> {
              co_return runtime::host::user_spot_materialize_result_t{true, std::nullopt};
          });
        source->configure_spot_route_fence_resolver (
          [owner, store] (const zlink::routing_id_t &, const std::string &spot_id,
                          std::uint64_t) -> task_t<std::optional<runtime::host::route_fence_t>> {
              const auto read = co_await store->read_authority (spot_authority_key (spot_id));
              const auto *snap = std::get_if<authority_snapshot_t> (&read);
              if (!snap)
                  co_return std::nullopt;
              co_return runtime::host::route_fence_t{
                snap->authority_owner_generation,
                static_cast<std::uint64_t> (owner.lease_generation),
                snap->allocation.target.node_lifecycle_generation};
          });
        source->start ();
        target->start ();
        connect_test_hosts (source, target);

        const auto deadline_ms =
          static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                        std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                        .count ());
        protocol::user_spot_create_header_t request{
          1,
          {701, 1},
          source->status ().routing_id ().to_bytes (),
          source->status ().lifecycle_generation (),
          "lost-response-room",
          "room",
          deadline_ms,
          target->status ().routing_id ().to_bytes (),
          target->status ().lifecycle_generation (),
          {std::string (protocol::kCreationRequestPacketName), "application/octet-stream"}};

        std::atomic_int reply_count{0};
        std::optional<protocol::user_spot_create_reply_t> create_reply;
        ASSERT_TRUE (source
                       ->create_user_spot_remote (
                         target->status ().routing_id (), request, {0x41, 0x42}, 5s,
                         [&] (foundation::operation_terminal_t terminal,
                              result_t<protocol::user_spot_create_reply_t> reply,
                              std::optional<protocol::application_payload_t>) {
                             ASSERT_EQ (terminal, foundation::operation_terminal_t::completed);
                             reply_count.fetch_add (1, std::memory_order_relaxed);
                             create_reply = std::move (reply.value ());
                         })
                       .result ()
                       .value ());

        auto noop = [] (const runtime::host::ready_record_t &,
                        const runtime::host::receive_record_t &, std::vector<zlink::message_t>,
                        auto) {};
        const auto wait_deadline = std::chrono::steady_clock::now () + 5s;
        while (!create_reply && std::chrono::steady_clock::now () < wait_deadline) {
            (void) target->dispatch_ready (noop);
            (void) source->dispatch_ready (noop);
            std::this_thread::sleep_for (1ms);
        }
        ASSERT_TRUE (create_reply.has_value ());
        EXPECT_EQ (reply_count.load (), 1);
        EXPECT_EQ (store->complete_creation_calls.load (), 1);
        EXPECT_EQ (create_reply->header.terminal_result,
                   static_cast<std::uint32_t> (service::v1::REQUEST_TERMINAL_RESULT_OK));
        EXPECT_EQ (create_reply->result, protocol::pb::USER_SPOT_CREATE_RESULT_CREATED);
        EXPECT_EQ (create_reply->spot_id, "lost-response-room");
        EXPECT_GT (create_reply->object_generation, 0u);
        EXPECT_EQ (ready_confirm_calls.load (), 1);

        // Local object must remain committed (NOT aborted) with the exact returned generation.
        const auto found =
          target->objects ()
            .find_async (runtime::stateful::object_kind_t::user_spot, create_reply->spot_id)
            .result ()
            .value ();
        ASSERT_TRUE (found.has_value ());
        EXPECT_EQ (found->object_generation, create_reply->object_generation);

        // First application request using the returned Spot ref must succeed.
        std::atomic_bool app_handler_called{false};
        std::optional<std::string> app_reply_text;
        runtime::host::pending_operation_t app_op;
        const std::vector<zlink::message_t> req_parts{
          zlink::message_t::from (std::string ("ping"))};
        const auto submit =
          source
            ->request_to_spot_from (
              "reg-source-spot", target->status ().routing_id (), create_reply->spot_id,
              create_reply->object_generation, req_parts, app_op, zlink::send_flags_t::none, 5s, {},
              [&app_reply_text] (foundation::operation_terminal_t terminal,
                                 result_t<std::vector<zlink::message_t>> parts) {
                  ASSERT_EQ (terminal, foundation::operation_terminal_t::completed);
                  ASSERT_TRUE (parts);
                  ASSERT_FALSE (parts.value ().empty ());
                  app_reply_text = parts.value ().front ().to_string ();
              })
            .result ()
            .value ();
        ASSERT_EQ (submit, zlink::submit_result_t::ok);

        auto app_dispatch = [&app_handler_called] (const runtime::host::ready_record_t &,
                                                   const runtime::host::receive_record_t &record,
                                                   std::vector<zlink::message_t>, auto) {
            if (record.kind == runtime::host::record_kind_t::spot_request) {
                app_handler_called.store (true, std::memory_order_release);
                EXPECT_EQ (runtime::host::reply (record.reply_token,
                                                 {zlink::message_t::from (std::string ("pong"))}),
                           zlink::submit_result_t::ok);
            }
        };
        const auto app_deadline = std::chrono::steady_clock::now () + 5s;
        while (!app_reply_text && std::chrono::steady_clock::now () < app_deadline) {
            (void) target->dispatch_ready (app_dispatch);
            (void) source->dispatch_ready (noop);
            std::this_thread::sleep_for (1ms);
        }
        EXPECT_TRUE (app_handler_called.load ());
        ASSERT_TRUE (app_reply_text.has_value ());
        EXPECT_EQ (*app_reply_text, "pong");
        EXPECT_EQ (reply_count.load (), 1);

        source->close ();
        target->close ();
        EXPECT_EQ (store->observed_creating, between_reads);
    }
}

TEST (TargetReservationTest, SettleTargetCreationReturnsLeaseEndedBeforeEntryAndAfterSubscribe)
{
    // (a) Already non-live before entering settle_target_creation.
    {
        int submit_calls = 0;
        int subscribe_calls = 0;
        target_reservation_ops_t ops;
        ops.owns_live = [] { return false; };
        ops.on_owner_lease_ended = [&subscribe_calls] (owner_lease_ended_listener_t) {
            ++subscribe_calls;
            return std::function<void ()>{[] {}};
        };
        const auto settled =
          settle_target_creation ({ops, actor_authority_key ("actor-dead-entry"),
                                   make_creating_snapshot ("actor-dead-entry", "res-a"), "res-a",
                                   make_operation (301),
                                   [&submit_calls] (const authority_snapshot_t &) -> task_t<bool> {
                                       ++submit_calls;
                                       co_return true;
                                   }})
            .result ()
            .value ();
        EXPECT_EQ (settled.outcome, settle_outcome_t::lease_ended);
        EXPECT_EQ (submit_calls, 0);
        EXPECT_EQ (subscribe_calls, 0);
    }

    // (b) Becomes non-live immediately upon subscribing to on_owner_lease_ended.
    {
        std::atomic_bool live{true};
        int submit_calls = 0;
        int unsubscribe_calls = 0;
        target_reservation_ops_t ops;
        ops.owns_live = [&live] { return live.load (std::memory_order_acquire); };
        ops.on_owner_lease_ended = [&live, &unsubscribe_calls] (owner_lease_ended_listener_t) {
            live.store (false, std::memory_order_release);
            return std::function<void ()>{[&unsubscribe_calls] { ++unsubscribe_calls; }};
        };
        const auto settled =
          settle_target_creation ({ops, actor_authority_key ("actor-dead-sub"),
                                   make_creating_snapshot ("actor-dead-sub", "res-b"), "res-b",
                                   make_operation (302),
                                   [&submit_calls] (const authority_snapshot_t &) -> task_t<bool> {
                                       ++submit_calls;
                                       co_return true;
                                   }})
            .result ()
            .value ();
        EXPECT_EQ (settled.outcome, settle_outcome_t::lease_ended);
        EXPECT_EQ (submit_calls, 0);
        EXPECT_EQ (unsubscribe_calls, 1);
    }
}

TEST (TargetReservationTest,
      UserSpotCreateSendsZeroRepliesWhenLeaseEndsAtSettlementEntryOrSubscribe)
{
    for (const bool lose_during_subscribe : {false, true}) {
        auto backing = std::make_shared<in_memory_location_repository_t> ();
        backing->configure_release_wait (0ms);
        const auto claimed = backing->claim_owner_lease ("reg-owner-2", 30s).result ().value ();
        const auto owner = std::get<owner_lease_claimed_t> (claimed).token;
        ASSERT_EQ (backing
                     ->update_mesh_node (make_reg_node_descriptor (owner),
                                         location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status,
                   location_write_status_t::stored);

        auto source = make_test_host ("reg-source");
        auto target = make_test_host ("reg-target");
        std::atomic_bool live{true};
        std::atomic_bool settle_entered{false};
        std::atomic_int unsubscribed{0};
        target->configure_session_route_owner ([owner] { return owner; });
        target->configure_target_reservation_hooks (
          unconfirmed_reservation_tracker_t::create (),
          [&live] { return live.load (std::memory_order_acquire); },
          [&live, &unsubscribed,
           lose_during_subscribe] (std::function<void ()>) -> std::function<void ()> {
              if (lose_during_subscribe)
                  live.store (false, std::memory_order_release);
              return [&unsubscribed] { unsubscribed.fetch_add (1, std::memory_order_relaxed); };
          },
          {});
        target->configure_user_spot_operations (
          backing,
          [&live, &settle_entered, lose_during_subscribe] (
            const auto &, const runtime::stateful::object_ref_t &, const std::string &,
            const std::vector<std::byte> &,
            const std::string &) -> task_t<runtime::host::user_spot_materialize_result_t> {
              settle_entered.store (true, std::memory_order_release);
              if (!lose_during_subscribe)
                  live.store (false, std::memory_order_release);
              co_return runtime::host::user_spot_materialize_result_t{true, std::nullopt};
          });
        source->start ();
        target->start ();
        connect_test_hosts (source, target);

        const auto deadline_ms =
          static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                        std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                        .count ());
        protocol::user_spot_create_header_t request{
          1,
          {702, lose_during_subscribe ? 2u : 1u},
          source->status ().routing_id ().to_bytes (),
          source->status ().lifecycle_generation (),
          lose_during_subscribe ? "lease-end-sub" : "lease-end-entry",
          "room",
          deadline_ms,
          target->status ().routing_id ().to_bytes (),
          target->status ().lifecycle_generation (),
          {std::string (protocol::kCreationRequestPacketName), "application/octet-stream"}};

        std::atomic_int completed_replies{0};
        ASSERT_TRUE (source
                       ->create_user_spot_remote (
                         target->status ().routing_id (), request, {0x41, 0x42}, 5s,
                         [&completed_replies] (foundation::operation_terminal_t terminal,
                                               result_t<protocol::user_spot_create_reply_t>,
                                               std::optional<protocol::application_payload_t>) {
                             if (terminal == foundation::operation_terminal_t::completed)
                                 completed_replies.fetch_add (1, std::memory_order_relaxed);
                         })
                       .result ()
                       .value ());

        auto noop = [] (const runtime::host::ready_record_t &,
                        const runtime::host::receive_record_t &, std::vector<zlink::message_t>,
                        auto) {};
        const auto wait_deadline = std::chrono::steady_clock::now () + 5s;
        while (!settle_entered.load (std::memory_order_acquire)
               && std::chrono::steady_clock::now () < wait_deadline) {
            (void) target->dispatch_ready (noop);
            (void) source->dispatch_ready (noop);
            std::this_thread::sleep_for (1ms);
        }
        ASSERT_TRUE (settle_entered.load ());
        // Pump briefly to ensure no suppressed error/stale/moving reply is emitted.
        for (int i = 0; i < 100; ++i) {
            (void) target->dispatch_ready (noop);
            (void) source->dispatch_ready (noop);
            std::this_thread::sleep_for (1ms);
        }
        EXPECT_EQ (completed_replies.load (), 0);
        if (lose_during_subscribe)
            EXPECT_EQ (unsubscribed.load (), 1);

        source->close ();
        target->close ();
    }
}

namespace
{
class reg_test_actor_t final : public zlink::framework::actor_t
{
  public:
    explicit reg_test_actor_t (zlink::framework::actor_context_t context) :
        _context (std::move (context))
    {
    }
    zlink::framework::actor_context_t &context () noexcept override { return _context; }
    const zlink::framework::actor_context_t &context () const noexcept override { return _context; }
    void configure () override {}

  private:
    zlink::framework::actor_context_t _context;
};

class reg_test_actor_factory_t final : public zlink::framework::actor_factory_t<reg_test_actor_t>
{
  public:
    zlink::framework::task_t<std::shared_ptr<reg_test_actor_t>>
    create (zlink::framework::actor_context_t context, std::stop_token) override
    {
        co_return std::make_shared<reg_test_actor_t> (std::move (context));
    }
};

class reg_test_entry_spot_t final : public zlink::framework::entry_spot_t<reg_test_actor_t>
{
  public:
    explicit reg_test_entry_spot_t (zlink::framework::entry_spot_context_t context,
                                    std::function<void ()> on_create_hook = {}) :
        _context (std::move (context)), _on_create_hook (std::move (on_create_hook))
    {
    }
    zlink::framework::entry_spot_context_t &context () noexcept override { return _context; }
    const zlink::framework::entry_spot_context_t &context () const noexcept override
    {
        return _context;
    }
    void configure () override {}
    zlink::framework::task_t<zlink::framework::actor_create_response_t>
    on_create_actor (reg_test_actor_t &, const zlink::framework::message_t &) override
    {
        if (_on_create_hook)
            _on_create_hook ();
        co_return zlink::framework::actor_create_response_t::accept ();
    }
    zlink::framework::task_t<void> on_actor_joined (reg_test_actor_t &) override { co_return; }
    zlink::framework::task_t<void> on_leave_actor (reg_test_actor_t &) override { co_return; }

  private:
    zlink::framework::entry_spot_context_t _context;
    std::function<void ()> _on_create_hook;
};
} // namespace

TEST (TargetReservationTest, CancellationSectionFive)
{
    using lane_access = runtime::state_lane_test_access_t;
    for (const bool joining : {false, true}) {
        auto builder = zlink::framework::test::runtime_failure_builder ();
        builder.add_route_mesh ("entry-mesh")
          .set_object_role (object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from ("entry-target"))
          .listen (0)
          .add_entry_spot<reg_test_entry_spot_t> (
            [] (zlink::framework::entry_spot_context_t context) {
                return std::make_shared<reg_test_entry_spot_t> (std::move (context));
            })
          .add_actor_factory<reg_test_actor_t, reg_test_actor_factory_t> (
            "worker", std::make_shared<reg_test_actor_factory_t> (),
            [] (auto &factory) { factory.recreate_on_relocation (); });
        auto registration =
          zlink::framework::detail::mesh_node_runtime_t::registrations (builder).front ();
        registration->core_context = std::make_shared<zlink::context_t> ();
        auto node = std::make_shared<zlink::framework::detail::mesh_node_runtime_t> (registration);
        node->start ().result ().value ();
        auto &lane = joining ? runtime::host::public_host_runtime_test_access_t::actor_lookup_lane (
                                 node->native_node ())
                             : registration->spot_state->lane;
        auto release = lane_access::hold_lane (lane);
        const auto rid = node_rid_t::from_string ("entry-target");
        const auto actor = zlink::framework::detail::actor_ref_access_t::make (
          rid, "worker", "entry-worker", 1, "entry-mesh");
        runtime::host::pending_operation_t op;
        std::atomic_int callbacks{0};
        const auto wait_for_shutdown = [&] {
            EXPECT_TRUE (lane_access::has_pending_work (lane));
            auto shutdown = std::async (std::launch::async, [node] { node->stop (); });
            const auto until = std::chrono::steady_clock::now () + 2s;
            while (!registration->spot_state->stopping.load ()
                   && std::chrono::steady_clock::now () < until)
                std::this_thread::yield ();
            EXPECT_TRUE (registration->spot_state->stopping.load ());
            release.set_value ();
            return shutdown;
        };
        if (joining) {
            auto pending = node->submit_application_actor_entry_spot_join (
              actor, rid, zlink::message_t::from (std::string ("{}")),
              std::chrono::steady_clock::now () + 5s, op, [&] (auto) { ++callbacks; });
            auto shutdown = wait_for_shutdown ();
            const auto completed = pending.result_for (2s);
            shutdown.get ();
            ASSERT_TRUE (completed && *completed);
            ASSERT_FALSE (completed->value ());
            EXPECT_EQ (framework_error_kind_t::shutting_down, completed->value ().error_kind ());
        } else {
            auto pending = node->create_application_actor_async ("worker", "entry-worker", 1, 1);
            auto shutdown = wait_for_shutdown ();
            const auto completed = pending.result_for (2s);
            shutdown.get ();
            ASSERT_TRUE (completed);
            ASSERT_FALSE (*completed);
            EXPECT_EQ (framework_error_kind_t::shutting_down, completed->error_kind ());
        }
        EXPECT_EQ (0, callbacks.load ());
    }
}

TEST (TargetReservationTest, ActorLocationSectionSeven)
{
    enum class phase_t
    {
        settlement,
        subscription,
        initial_read,
        registration_lane,
        lookup_lane
    };
    for (const auto phase : {phase_t::settlement, phase_t::subscription, phase_t::initial_read,
                             phase_t::registration_lane, phase_t::lookup_lane}) {
        const bool lose_during_subscribe = phase == phase_t::subscription;
        const bool stop = phase == phase_t::initial_read;
        struct repository_t final : in_memory_location_repository_t
        {
            bool defer_reservation = false;
            task_completion_source_t<void> reserved;
            task_t<object_reserve_result_t> reserve_core (object_reserve_request_t request,
                                                          std::stop_token token = {}) override
            {
                auto result = co_await in_memory_location_repository_t::reserve_core (
                  std::move (request), token);
                if (defer_reservation) {
                    reserved.complete (result_t<void>::success ());
                    co_await resume.task ();
                }
                co_return result;
            }
            task_completion_source_t<void> resume;
            bool pause = false;
            bool reading = false;
            task_t<std::optional<creation_terminal_record_t>>
            read_creation_terminal (creation_operation_identity_t op,
                                    std::stop_token c = {}) override
            {
                if (pause) {
                    reading = true;
                    co_await resume.task ();
                }
                co_return co_await in_memory_location_repository_t::read_creation_terminal (
                  std::move (op), c);
            }
        };
        auto backing = std::make_shared<repository_t> ();
        backing->pause = stop;
        backing->defer_reservation =
          phase == phase_t::registration_lane || phase == phase_t::lookup_lane;
        backing->configure_release_wait (0ms);
        const auto claimed = backing->claim_owner_lease ("actor-reg-owner", 30s).result ().value ();
        const auto owner = std::get<owner_lease_claimed_t> (claimed).token;

        mesh_node_descriptor_t desc;
        desc.mesh_name = "actor-reg-mesh";
        desc.rid = zlink::routing_id_t::from ("actor-target");
        desc.lifecycle_generation = 1;
        desc.descriptor_revision = 1;
        desc.endpoint = "tcp://127.0.0.1:1";
        desc.application_version = 1;
        desc.object_capabilities.push_back ({.object_kind = placement_object_kind_t::actor,
                                             .stable_type = "worker",
                                             .policy = maintenance_policy_kind_t::recreate,
                                             .entry_accepted = true});
        desc.object_role = object_role_t::server;
        desc.capacity.actors = {.limit = 16};
        desc.state = framework_runtime_state_t::serving;
        desc.security_identity = "test";
        desc.owner_id = owner.owner_id;
        desc.lease_generation = owner.lease_generation;

        std::atomic_bool live{true};
        std::atomic_int unsubscribed{0};
        std::atomic_bool join_called{false};
        auto builder = zlink::framework::test::runtime_failure_builder ();
        builder.add_route_mesh ("actor-reg-mesh")
          .set_object_role (object_role_t::server)
          .set_routing_id (desc.rid)
          .listen (0)
          .add_entry_spot<reg_test_entry_spot_t> (
            [&live, &join_called,
             lose_during_subscribe] (zlink::framework::entry_spot_context_t context) {
                return std::make_shared<reg_test_entry_spot_t> (
                  std::move (context), [&live, &join_called, lose_during_subscribe] {
                      join_called.store (true, std::memory_order_release);
                      if (!lose_during_subscribe)
                          live.store (false, std::memory_order_release);
                  });
            })
          .add_actor_factory<reg_test_actor_t, reg_test_actor_factory_t> (
            "worker", std::make_shared<reg_test_actor_factory_t> (),
            [] (auto &factory) { factory.recreate_on_relocation (); });
        auto registration =
          zlink::framework::detail::mesh_node_runtime_t::registrations (builder).front ();
        registration->core_context = std::make_shared<zlink::context_t> ();
        auto node = std::make_shared<zlink::framework::detail::mesh_node_runtime_t> (registration);
        node->start ().result ().value ();
        const auto actual_rid = node->status ().routing_id ();
        const auto actual_gen = node->status ().lifecycle_generation ();
        desc.rid = actual_rid;
        desc.lifecycle_generation = actual_gen;
        ASSERT_EQ (backing->update_mesh_node (desc, location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status,
                   location_write_status_t::stored);

        protocol::actor_create_header_t req;
        req.correlation = 1;
        req.operation = {801, lose_during_subscribe ? 2u : 1u};
        req.source_node_routing_id = {'s', 'r', 'c'};
        req.source_node_generation = 1;
        req.actor_id = lose_during_subscribe ? "actor-sub-end" : "actor-entry-end";
        req.stable_type = "worker";
        req.target_node_routing_id = actual_rid.to_bytes ();
        req.target_node_generation = actual_gen;
        req.deadline_unix_ms =
          static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                        std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                        .count ());
        req.payload_descriptor = {std::string (protocol::kCreationRequestPacketName),
                                  "application/octet-stream"};

        std::atomic_int wire_replies{0};
        std::atomic_bool suppressed{false};
        task_completion_source_t<void> target_done;
        std::atomic_bool finished{false};
        zlink::framework::runtime::mesh_node_host_service_detail::
          execute_actor_create_operation_target (
            node, backing, registration, {}, req, {0x01},
            unconfirmed_reservation_tracker_t::create (), [owner] { return owner; },
            [&live] { return live.load (std::memory_order_acquire); },
            [&live, &unsubscribed,
             lose_during_subscribe] (owner_lease_ended_listener_t) -> std::function<void ()> {
                if (lose_during_subscribe)
                    live.store (false, std::memory_order_release);
                return [&unsubscribed] { unsubscribed.fetch_add (1, std::memory_order_relaxed); };
            },
            {},
            [&] (runtime::host::actor_create_operation_result_t result) {
                if (result.suppress_reply)
                    suppressed.store (true, std::memory_order_release);
                else
                    wire_replies.fetch_add (1, std::memory_order_relaxed);
                finished.store (true, std::memory_order_release);
                target_done.complete (result_t<void>::success ());
            });

        if (backing->defer_reservation) {
            using access = runtime::state_lane_test_access_t;
            const auto reserved = backing->reserved.task ().result_for (2s);
            ASSERT_TRUE (reserved && *reserved);
            const auto key = actor_authority_key (req.actor_id);
            const auto before = backing->read_authority (key).result ().value ();
            const auto *snapshot = std::get_if<authority_snapshot_t> (&before);
            ASSERT_TRUE (snapshot && snapshot->pending_creation);
            ASSERT_EQ (placement_allocation_state_t::reserved, snapshot->allocation.state);
            auto &spots = registration->spot_state->lane;
            auto &actors = runtime::host::public_host_runtime_test_access_t::actor_lookup_lane (
              node->native_node ());
            const auto wait_pending = [] (state_lane_t &lane) {
                const auto until = std::chrono::steady_clock::now () + 2s;
                while (!access::has_pending_work (lane)
                       && std::chrono::steady_clock::now () < until)
                    std::this_thread::yield ();
                EXPECT_TRUE (access::has_pending_work (lane));
            };
            auto release = access::hold_lane (spots);
            backing->resume.complete (result_t<void>::success ());
            wait_pending (spots);
            if (phase == phase_t::lookup_lane) {
                // Hold actor publication until registration finishes, then hold tracking
                // until the next Actor lookup can be isolated (§7).
                auto publish = access::hold_lane (actors);
                release.set_value ();
                wait_pending (actors);
                auto tracking = access::hold_lane (spots);
                publish.set_value ();
                wait_pending (spots);
                release = access::hold_lane (actors);
                tracking.set_value ();
                wait_pending (actors);
            }
            auto stopping = std::async (std::launch::async, [node] { node->stop (); });
            const auto until = std::chrono::steady_clock::now () + 2s;
            while (!registration->spot_state->stopping.load ()
                   && std::chrono::steady_clock::now () < until)
                std::this_thread::yield ();
            EXPECT_TRUE (registration->spot_state->stopping.load ());
            release.set_value ();
            const auto done = target_done.task ().result_for (2s);
            stopping.get ();
            ASSERT_TRUE (done && *done);
            EXPECT_TRUE (suppressed.load ());
            EXPECT_EQ (0, wire_replies.load ());
            const auto after = backing->read_authority (key).result ().value ();
            EXPECT_TRUE (std::holds_alternative<authority_missing_t> (after));
            const creation_operation_identity_t operation{node_rid_t::from_string ("src"),
                                                          req.source_node_generation,
                                                          {req.operation.high, req.operation.low}};
            EXPECT_FALSE (backing->read_creation_terminal (operation).result ().value ());
            continue;
        }
        if (stop) {
            EXPECT_TRUE (backing->reading);
            EXPECT_FALSE (finished.load ());
            std::weak_ptr<runtime::host::public_host_runtime_t> pinned =
              node->native_node ().shared_from_this ();
            live = false;
            node->stop ();
            EXPECT_FALSE (pinned.expired ());
            backing->resume.complete (result_t<void>::success ());
            const auto done = target_done.task ().result_for (1s);
            EXPECT_TRUE (done && *done);
            EXPECT_TRUE (finished.load ());
            EXPECT_TRUE (suppressed.load ());
            EXPECT_EQ (wire_replies.load (), 0);
            continue;
        }
        auto dispatch = [&] (const runtime::host::ready_record_t &,
                             const runtime::host::receive_record_t &record,
                             std::vector<zlink::message_t>, auto) {
            if (record.kind == runtime::host::record_kind_t::spot_control) {
                join_called.store (true, std::memory_order_release);
                if (!lose_during_subscribe)
                    live.store (false, std::memory_order_release);
                EXPECT_TRUE (runtime::host::actor_join_reply (
                  record.reply_token,
                  result_t<runtime::host::actor_join_result_t>::success (
                    runtime::host::actor_join_result_t::accepted),
                  {}));
            }
        };
        const auto wait_deadline = std::chrono::steady_clock::now () + 5s;
        while (!finished.load (std::memory_order_acquire)
               && std::chrono::steady_clock::now () < wait_deadline) {
            (void) node->native_node ().dispatch_ready (dispatch);
            std::this_thread::sleep_for (1ms);
        }
        EXPECT_TRUE (join_called.load ());
        EXPECT_TRUE (finished.load ());
        EXPECT_TRUE (suppressed.load ());
        EXPECT_EQ (wire_replies.load (), 0);
        if (lose_during_subscribe)
            EXPECT_EQ (unsubscribed.load (), 1);

        node->stop ();
    }
}

TEST (TargetReservationTest, SettleTargetCreationUnsubscribesImmediatelyAndIgnoresLaterLeaseLoss)
{
    std::mutex mu;
    std::unordered_map<std::uint64_t, owner_lease_ended_listener_t> active_listeners;
    std::uint64_t next_id = 1;
    std::vector<owner_lease_ended_listener_t> snapshotted_listeners;
    std::atomic_int owns_live_calls{0};

    target_reservation_ops_t ops;
    ops.owns_live = [&owns_live_calls] {
        owns_live_calls.fetch_add (1, std::memory_order_relaxed);
        return true;
    };
    ops.on_owner_lease_ended =
      [&] (owner_lease_ended_listener_t listener) -> std::function<void ()> {
        std::uint64_t id = 0;
        {
            std::lock_guard lock (mu);
            id = next_id++;
            active_listeners.emplace (id, listener);
            snapshotted_listeners.push_back (listener);
        }
        return [&, id] {
            std::lock_guard lock (mu);
            active_listeners.erase (id);
        };
    };

    // Successful settlement must immediately remove its subscription.
    const auto applied = settle_target_creation (
                           {ops, actor_authority_key ("actor-unsub-ok"),
                            make_creating_snapshot ("actor-unsub-ok", "res-unsub-ok"),
                            "res-unsub-ok", make_operation (401),
                            [] (const authority_snapshot_t &) -> task_t<bool> { co_return true; }})
                           .result ()
                           .value ();
    EXPECT_EQ (applied.outcome, settle_outcome_t::applied);
    {
        std::lock_guard lock (mu);
        EXPECT_EQ (active_listeners.size (), 0u);
    }

    // Exception settlement path must also remove its subscription immediately.
    EXPECT_THROW ((void) settle_target_creation (
                    {ops, actor_authority_key ("actor-unsub-throw"),
                     make_creating_snapshot ("actor-unsub-throw", "res-unsub-throw"),
                     "res-unsub-throw", make_operation (402),
                     [] (const authority_snapshot_t &) -> task_t<bool> {
                         throw std::invalid_argument ("definitive failure");
                     }})
                    .result ()
                    .value (),
                  std::invalid_argument);
    {
        std::lock_guard lock (mu);
        EXPECT_EQ (active_listeners.size (), 0u);
    }

    // Even if a listener was snapshotted before unsubscribe completed, invoking it after
    // settlement ends must NOT call owns_live (weak_ptr expired).
    owns_live_calls.store (0, std::memory_order_release);
    ASSERT_EQ (snapshotted_listeners.size (), 2u);
    for (const auto &fn : snapshotted_listeners)
        fn ();
    EXPECT_EQ (owns_live_calls.load (), 0);
}

TEST (TargetReservationTest, LocationRuntimeSettleUnsubscribesBeforeTeardown)
{
    auto store = std::make_shared<in_memory_location_repository_t> ();
    location_options_t options;
    auto runtime = std::make_shared<location_runtime_t> (*store, options, "unsub-owner");

    std::atomic_int owns_live_calls{0};
    target_reservation_ops_t ops;
    ops.owns_live = [&owns_live_calls] {
        owns_live_calls.fetch_add (1, std::memory_order_relaxed);
        return true;
    };
    ops.on_owner_lease_ended = [runtime] (owner_lease_ended_listener_t listener) {
        return runtime->on_owner_lease_ended (std::move (listener));
    };

    const auto settled = settle_target_creation (
                           {ops, actor_authority_key ("actor-lr-unsub"),
                            make_creating_snapshot ("actor-lr-unsub", "res-lr-unsub"),
                            "res-lr-unsub", make_operation (403),
                            [] (const authority_snapshot_t &) -> task_t<bool> { co_return true; }})
                           .result ()
                           .value ();
    EXPECT_EQ (settled.outcome, settle_outcome_t::applied);

    owns_live_calls.store (0, std::memory_order_release);
    runtime.reset ();
    EXPECT_EQ (owns_live_calls.load (), 0);
}

TEST (TargetReservationTest, MembershipFollowsHostRelocationSectionFourteen)
{
    zlink::framework::detail::spot_context_state_t::discarded_membership_t retired;
    for (const auto *id : {"first", "second", "third"})
        retired.members.push_back ({zlink::framework::detail::actor_ref_access_t::make (
                                      node_rid_t::from_string ("node-1"), "player", id, 1, "mesh"),
                                    {},
                                    {}});
    std::vector<std::string> calls;
    const auto result =
      retired
        .retire ([&] (const auto &member) -> task_t<result_t<void>> {
            calls.emplace_back (member.actor.actor_id ().value ());
            if (calls.size () == 1)
                co_return result_t<void>::failure (framework_error_kind_t::unavailable, "first");
            if (calls.size () == 2)
                co_return result_t<void>::failure (framework_error_kind_t::internal_failure,
                                                   "second");
            co_return result_t<void>::success ();
        })
        .result ();
    EXPECT_EQ (calls, (std::vector<std::string>{"first", "second", "third"}));
    ASSERT_FALSE (result);
    EXPECT_EQ (result.error_kind (), framework_error_kind_t::unavailable);
    EXPECT_TRUE (retired.members.empty ());
}

TEST (TargetReservationTest, ActorPublicationFollowsLocationSectionSeven)
{
    using access_t = runtime::host::public_host_runtime_test_access_t;
    auto host = make_test_host ("publication-host");
    host->start ();
    const stateful::object_ref_t reserved{
      stateful::object_kind_t::actor, "actor-1", 1, 1, "reg-mesh", "publication-host"};
    auto next = reserved;
    ++next.object_generation;
    ++next.authority_owner_generation;
    ASSERT_TRUE (host->create_reserved_actor_async ("player", reserved).result ());
    access_t::erase_actor_reference (*host, reserved.key);
    EXPECT_FALSE (access_t::publish_reserved (*host, reserved, next).result ());
    EXPECT_FALSE (host->objects ().find_async (reserved.kind, reserved.key).result ().value ());
    EXPECT_EQ (next, access_t::published_actor (*host, reserved.key));
    access_t::erase_actor_reference (*host, reserved.key);
    ASSERT_TRUE (host->create_reserved_actor_async ("player", next).result ());
    EXPECT_FALSE (access_t::publish_reserved (*host, reserved, next).result ());
    EXPECT_EQ (next, host->objects ().find_async (reserved.kind, reserved.key).result ().value ());
    EXPECT_EQ (next, access_t::published_actor (*host, reserved.key));
    host->close ();
}

TEST (TargetReservationTest, StaleUserSpotCreateObserverDoesNotEraseSubsequentAttemptOrWaiters)
{
    auto host = make_test_host ("attempt-guard-host");
    const std::string op_key = "source-1:1:deadbeef";

    // Attempt #1 starts.
    std::uint64_t attempt_1 = 0;
    EXPECT_FALSE (
      runtime::host::public_host_runtime_test_access_t::register_or_join_user_spot_create_attempt (
        *host, op_key, 1000, nullptr, 101, attempt_1));
    EXPECT_NE (attempt_1, 0u);

    // Attempt #1's finish_in_flight erases attempt #1.
    runtime::host::public_host_runtime_test_access_t::user_spot_create_waiters_t waiters_1;
    runtime::host::public_host_runtime_test_access_t::erase_user_spot_create_attempt (
      *host, op_key, attempt_1, &waiters_1);
    EXPECT_TRUE (waiters_1.empty ());
    EXPECT_FALSE (runtime::host::public_host_runtime_test_access_t::user_spot_create_waiter_count (
                    *host, op_key)
                    .has_value ());

    // Before attempt #1's completion observer executes, a retransmission registers attempt #2
    // and a duplicate waiter (corr=202) joins attempt #2.
    std::uint64_t attempt_2 = 0;
    EXPECT_FALSE (
      runtime::host::public_host_runtime_test_access_t::register_or_join_user_spot_create_attempt (
        *host, op_key, 2000, nullptr, 201, attempt_2));
    EXPECT_NE (attempt_2, attempt_1);
    std::uint64_t ignored_attempt = 0;
    EXPECT_TRUE (
      runtime::host::public_host_runtime_test_access_t::register_or_join_user_spot_create_attempt (
        *host, op_key, 2000, nullptr, 202, ignored_attempt));

    // Attempt #1's stale completion observer runs now: it must NOT erase attempt #2 or waiter 202.
    runtime::host::public_host_runtime_test_access_t::erase_user_spot_create_attempt (*host, op_key,
                                                                                      attempt_1);
    EXPECT_EQ (runtime::host::public_host_runtime_test_access_t::user_spot_create_waiter_count (
                 *host, op_key),
               1u);

    // Another duplicate (corr=203) still joins attempt #2 instead of starting a separate attempt.
    EXPECT_TRUE (
      runtime::host::public_host_runtime_test_access_t::register_or_join_user_spot_create_attempt (
        *host, op_key, 2000, nullptr, 203, ignored_attempt));
    EXPECT_EQ (runtime::host::public_host_runtime_test_access_t::user_spot_create_waiter_count (
                 *host, op_key),
               2u);

    // Attempt #2 finishes and collects BOTH waiting correlations {202, 203}.
    runtime::host::public_host_runtime_test_access_t::user_spot_create_waiters_t waiters_2;
    runtime::host::public_host_runtime_test_access_t::erase_user_spot_create_attempt (
      *host, op_key, attempt_2, &waiters_2);
    ASSERT_EQ (waiters_2.size (), 2u);
    EXPECT_EQ (waiters_2[0].second, 202u);
    EXPECT_EQ (waiters_2[1].second, 203u);
    EXPECT_FALSE (runtime::host::public_host_runtime_test_access_t::user_spot_create_waiter_count (
                    *host, op_key)
                    .has_value ());
}

namespace
{
enum class actor_recovery_t
{
    reserve,
    read,
    notification,
    live
};

void check_remote_actor_creation (actor_recovery_t stage)
{
    const bool notify_listener = stage == actor_recovery_t::notification;
    const bool keep_actor = stage == actor_recovery_t::live;
    auto store = std::make_shared<commit_then_lose_response_repository_t> ();
    store->replay_on_reserve = stage == actor_recovery_t::reserve;
    store->lose_next_completed_write = true;
    store->commit_on_terminal_read = keep_actor;
    store->gate_recovery = true;
    const auto claimed1 = store->claim_owner_lease ("actor-reacq-owner", 30s).result ().value ();
    const auto owner1 = std::get<owner_lease_claimed_t> (claimed1).token;
    const location_owner_token_t owner2{owner1.owner_id, owner1.lease_generation + 1};

    mesh_node_descriptor_t desc;
    desc.mesh_name = "actor-reacq-mesh";
    desc.rid = zlink::routing_id_t::from ("actor-reacq-target");
    desc.lifecycle_generation = 1;
    desc.descriptor_revision = 1;
    desc.endpoint = "tcp://127.0.0.1:1";
    desc.application_version = 1;
    desc.object_capabilities.push_back ({.object_kind = placement_object_kind_t::actor,
                                         .stable_type = "worker",
                                         .policy = maintenance_policy_kind_t::recreate,
                                         .entry_accepted = true});
    desc.object_role = object_role_t::server;
    desc.capacity.actors = {.limit = 16};
    desc.state = framework_runtime_state_t::serving;
    desc.security_identity = "test";
    desc.owner_id = owner1.owner_id;
    desc.lease_generation = owner1.lease_generation;

    auto builder = zlink::framework::test::runtime_failure_builder ();
    builder.add_route_mesh ("actor-reacq-mesh")
      .set_object_role (object_role_t::server)
      .set_routing_id (desc.rid)
      .listen (0)
      .add_entry_spot<reg_test_entry_spot_t> ([] (zlink::framework::entry_spot_context_t context) {
          return std::make_shared<reg_test_entry_spot_t> (std::move (context));
      })
      .add_actor_factory<reg_test_actor_t, reg_test_actor_factory_t> (
        "worker", std::make_shared<reg_test_actor_factory_t> (),
        [] (auto &factory) { factory.recreate_on_relocation (); });
    auto registration =
      zlink::framework::detail::mesh_node_runtime_t::registrations (builder).front ();
    registration->core_context = std::make_shared<zlink::context_t> ();
    auto node = std::make_shared<zlink::framework::detail::mesh_node_runtime_t> (registration);
    node->start ().result ().value ();

    std::atomic_int confirms{0};
    if (keep_actor)
        runtime::host::public_host_runtime_test_access_t::observe_store_ready (
          node->native_node (), [&] (std::chrono::steady_clock::time_point) { ++confirms; });
    const auto actual_rid = node->status ().routing_id ();
    const auto actual_gen = node->status ().lifecycle_generation ();
    desc.rid = actual_rid;
    desc.lifecycle_generation = actual_gen;
    ASSERT_EQ (
      store->update_mesh_node (desc, location_write_intent_t::new_claim).result ().value ().status,
      location_write_status_t::stored);

    std::mutex owner_mu;
    location_owner_token_t active_owner = owner1;
    std::vector<owner_lease_ended_listener_t> listeners;

    auto get_owner = [&] () -> std::optional<location_owner_token_t> {
        std::lock_guard lock (owner_mu);
        return active_owner;
    };
    // Mimics location_runtime_t::owner_lease_usable(): true both under owner1 and after
    // the same service acquires a new valid lease (owner2, lease_generation + 1).
    auto lease_usable = [] { return true; };
    auto subscribe = [&] (owner_lease_ended_listener_t listener) -> std::function<void ()> {
        std::lock_guard lock (owner_mu);
        const auto idx = listeners.size ();
        listeners.push_back (std::move (listener));
        return [&, idx] {
            std::lock_guard inner (owner_mu);
            listeners[idx] = {};
        };
    };

    protocol::actor_create_header_t req;
    req.correlation = notify_listener ? 2 : 1;
    req.operation = {901, notify_listener ? 2u : 1u};
    req.source_node_routing_id = {'s', 'r', 'c'};
    req.source_node_generation = 1;
    req.actor_id = notify_listener ? "actor-reacq-notify" : "actor-reacq-postread";
    req.stable_type = "worker";
    req.target_node_routing_id = actual_rid.to_bytes ();
    req.target_node_generation = actual_gen;
    req.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                    .count ());
    req.payload_descriptor = {std::string (protocol::kCreationRequestPacketName),
                              "application/octet-stream"};

    protocol::actor_create_reply_t reply;
    std::atomic_int wire_replies{0};
    std::atomic_bool suppressed{false};
    std::atomic_bool finished{false};
    zlink::framework::runtime::mesh_node_host_service_detail::
      execute_actor_create_operation_target (
        node, store, registration, {}, req, {0x01}, unconfirmed_reservation_tracker_t::create (),
        get_owner, lease_usable, subscribe, {},
        [&] (runtime::host::actor_create_operation_result_t result) {
            reply = result.reply;
            if (result.suppress_reply)
                suppressed.store (true, std::memory_order_release);
            else
                wire_replies.fetch_add (1, std::memory_order_relaxed);
            finished.store (true, std::memory_order_release);
        });

    auto dispatch = [&] (const runtime::host::ready_record_t &,
                         const runtime::host::receive_record_t &record,
                         std::vector<zlink::message_t>, auto) {
        if (record.kind == runtime::host::record_kind_t::spot_control) {
            EXPECT_TRUE (runtime::host::actor_join_reply (
              record.reply_token,
              result_t<runtime::host::actor_join_result_t>::success (
                runtime::host::actor_join_result_t::accepted),
              {}));
        }
    };
    const auto wait_deadline = std::chrono::steady_clock::now () + 5s;
    while (!store->terminal_read_entered && !store->reserving
           && std::chrono::steady_clock::now () < wait_deadline) {
        (void) node->native_node ().dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    ASSERT_TRUE (store->replay_on_reserve ? store->reserving.load ()
                                          : store->terminal_read_entered.load ());

    // Same service ends old lease and already holds a new valid lease (lease_generation + 1).
    std::vector<owner_lease_ended_listener_t> snapshot;
    {
        std::lock_guard lock (owner_mu);
        if (!keep_actor)
            active_owner = owner2;
        if (notify_listener)
            snapshot = listeners;
    }
    for (const auto &fn : snapshot) {
        if (fn)
            fn ();
    }
    if (store->replay_on_reserve)
        store->release_reserve.complete (result_t<void>::success ());
    else if (!notify_listener)
        store->release_terminal_read.complete (result_t<void>::success ());

    const auto finish_deadline = std::chrono::steady_clock::now () + 5s;
    while (!finished.load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < finish_deadline) {
        (void) node->native_node ().dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    if (notify_listener)
        store->release_terminal_read.complete (result_t<void>::success ());

    ASSERT_TRUE (finished.load ());
    if (keep_actor) {
        EXPECT_TRUE (store->observed_creating);
        EXPECT_EQ (store->complete_creation_calls, 1);
        EXPECT_EQ (confirms, 1);
        EXPECT_EQ (wire_replies, 1);
        EXPECT_FALSE (suppressed);
        ASSERT_EQ (reply.result, protocol::actor_create_result_t::created);
        ASSERT_EQ (reply.actor_id, req.actor_id);
        ASSERT_GT (reply.object_generation, 0u);
        const auto actor = zlink::framework::detail::actor_ref_access_t::make (
          node_rid_t::from_string (actual_rid.to_string ()), req.stable_type, reply.actor_id,
          reply.object_generation, desc.mesh_name);
        runtime::host::pending_operation_t op;
        std::vector<zlink::message_t> parts{zlink::message_t::from (std::string ("ping"))};
        ASSERT_EQ (node->native_node ().request_to_actor (actor, parts, op, 5s).result ().value (),
                   zlink::submit_result_t::ok);
        auto response = op.completion->task ();
        ASSERT_TRUE (wait_until (
          [&] {
              (void) node->native_node ().dispatch_ready (
                [&] (const auto &owner, const auto &record, auto, auto) {
                    if (record.kind == runtime::host::record_kind_t::actor_request) {
                        ASSERT_TRUE (owner.actor);
                        EXPECT_EQ (owner.actor->object_generation (), reply.object_generation);
                        EXPECT_EQ (
                          runtime::host::reply (record.reply_token,
                                                {zlink::message_t::from (std::string ("pong"))}),
                          zlink::submit_result_t::ok);
                    }
                });
              return response.await_ready ();
          },
          5s));
        const auto answered = response.result ();
        ASSERT_TRUE (answered);
        ASSERT_EQ (answered.value ().parts.size (), 1u);
        EXPECT_EQ (answered.value ().parts.front ().to_string (), "pong");
        EXPECT_EQ (wire_replies, 1);
        node->stop ();
        return;
    }
    EXPECT_TRUE (suppressed.load ());
    EXPECT_EQ (wire_replies.load (), 0);

    const auto discard_deadline = std::chrono::steady_clock::now () + 2s;
    std::optional<runtime::stateful::object_ref_t> found;
    do {
        found = node->native_node ()
                  .objects ()
                  .find_async (runtime::stateful::object_kind_t::actor, req.actor_id)
                  .result ()
                  .value ();
        if (!found)
            break;
        std::this_thread::sleep_for (1ms);
    } while (std::chrono::steady_clock::now () < discard_deadline);
    EXPECT_FALSE (found.has_value ());

    node->stop ();
}
} // namespace

TEST (TargetReservationTest,
      ActorCreateReturnsLeaseEndedWithoutOpeningOrReplyingWhenNewLeaseAcquiredDuringRecoveryRead)
{
    check_remote_actor_creation (actor_recovery_t::read);
    check_remote_actor_creation (actor_recovery_t::notification);
}

TEST (TargetReservationTest, RemoteActorReserveUsesOriginalOwner)
{
    check_remote_actor_creation (actor_recovery_t::reserve);
}

TEST (TargetReservationTest, RemoteActorServesFirstRequestAfterTerminalConfirmation)
{
    check_remote_actor_creation (actor_recovery_t::live);
}

TEST (TargetReservationTest,
      SettleTargetCreationReturnsLeaseEndedWhenSameServiceAcquiresNextLeaseGeneration)
{
    const auto owner1 = make_owner ("owner-reacq", 1);
    const auto owner2 = make_owner ("owner-reacq", 2);
    const auto op = make_operation (902);
    std::atomic_int64_t current_gen{owner1.lease_generation};
    auto release_read = std::make_shared<task_completion_source_t<void>> ();
    std::atomic_bool read_entered{false};

    target_reservation_ops_t ops;
    ops.owns_live = [&current_gen, owner1] {
        return current_gen.load (std::memory_order_acquire) == owner1.lease_generation;
    };
    ops.read_authority = [owner1] (const authority_key_t &) -> task_t<authority_read_result_t> {
        auto ready = make_creating_snapshot ("actor-reacq-unit", "res-reacq", "v2", 1, 1, owner1);
        ready.allocation.state = placement_allocation_state_t::active;
        ready.pending_creation.reset ();
        co_return authority_read_result_t{ready};
    };
    ops.read_creation_terminal = [op, release_read,
                                  &read_entered] (const creation_operation_identity_t &)
      -> task_t<std::optional<creation_terminal_record_t>> {
        read_entered.store (true, std::memory_order_release);
        co_await release_read->task ();
        co_return std::make_optional (make_terminal (op));
    };

    auto settling = settle_target_creation (
      {ops, actor_authority_key ("actor-reacq-unit"),
       make_creating_snapshot ("actor-reacq-unit", "res-reacq", "v1", 1, 1, owner1), "res-reacq",
       op, [] (const authority_snapshot_t &) -> task_t<bool> { co_return false; }});
    ASSERT_TRUE (read_entered.load (std::memory_order_acquire));

    current_gen.store (owner2.lease_generation, std::memory_order_release);
    release_read->complete (result_t<void>::success ());

    const auto settled = settling.result ().value ();
    EXPECT_EQ (settled.outcome, settle_outcome_t::lease_ended);
    EXPECT_FALSE (settled.terminal.has_value ());
}

TEST (TargetReservationTest,
      SettleOnRenewalSurvivesExternalTrackerAndCallbackDestructionWhileCleanupSuspended)
{
    for (const bool checked_variant : {false, true}) {
        auto tracker = unconfirmed_reservation_tracker_t::create ();
        std::weak_ptr<unconfirmed_reservation_tracker_t> weak_tracker = tracker;
        const auto owner = make_owner ("owner-uaf", 1);

        {
            auto handle =
              tracker->track (actor_key ("actor-uaf"), actor_authority_key ("actor-uaf"),
                              checked_variant ? "res-uaf-checked" : "res-uaf", owner);
            auto write = handle.write_submitted ();
            ASSERT_TRUE (write.has_value ());
            write->unanswered ();
            handle.finish_processing ();
        }

        auto cleanup_entered = std::make_shared<std::atomic_bool> (false);
        auto cleanup_finished = std::make_shared<std::atomic_bool> (false);
        auto resume_cleanup = std::make_shared<task_completion_source_t<void>> ();
        auto settled_done = std::make_shared<task_completion_source_t<void>> ();
        auto settled_task = settled_done->task ();

        // Start renewal cleanup through a callback that owns tracker, attach a non-owning
        // terminal observer, then destroy BOTH the callback and the last external shared_ptr
        // while cleanup(item) is suspended.
        std::function<void ()> renewal_callback = [tracker, owner, cleanup_entered,
                                                   cleanup_finished, resume_cleanup, settled_done,
                                                   checked_variant] {
            if (checked_variant) {
                auto pending = tracker->settle_on_renewal_checked (
                  [cleanup_entered, cleanup_finished,
                   resume_cleanup] (const discarded_reservation_t &) -> task_t<bool> {
                      cleanup_entered->store (true, std::memory_order_release);
                      co_await resume_cleanup->task ();
                      cleanup_finished->store (true, std::memory_order_release);
                      co_return true;
                  },
                  [owner] () -> std::optional<location_owner_token_t> { return owner; });
                zlink::framework::detail::observe_task_terminal (
                  pending, [settled_done] (const auto &) {
                      settled_done->complete (result_t<void>::success ());
                  });
            } else {
                auto pending = tracker->settle_on_renewal (
                  [cleanup_entered, cleanup_finished,
                   resume_cleanup] (discarded_reservation_t) -> task_t<void> {
                      cleanup_entered->store (true, std::memory_order_release);
                      co_await resume_cleanup->task ();
                      cleanup_finished->store (true, std::memory_order_release);
                  },
                  [owner] () -> std::optional<location_owner_token_t> { return owner; });
                zlink::framework::detail::observe_task_terminal (
                  pending, [settled_done] (const auto &) {
                      settled_done->complete (result_t<void>::success ());
                  });
            }
        };

        renewal_callback ();
        ASSERT_TRUE (cleanup_entered->load (std::memory_order_acquire));

        renewal_callback = {};
        tracker.reset ();
        // Coroutine keepalive must still hold the tracker alive while suspended.
        EXPECT_FALSE (weak_tracker.expired ());

        resume_cleanup->complete (result_t<void>::success ());
        const auto wait_result =
          zlink::framework::detail::observe_task_result_for (settled_task, 5s, {});
        ASSERT_TRUE (wait_result.has_value ());
        EXPECT_TRUE (cleanup_finished->load (std::memory_order_acquire));
        // Once cleanup completes, no reference cycle remains and the tracker is destroyed.
        const auto expiry_deadline = std::chrono::steady_clock::now () + 5s;
        while (!weak_tracker.expired () && std::chrono::steady_clock::now () < expiry_deadline)
            std::this_thread::sleep_for (1ms);
        EXPECT_TRUE (weak_tracker.expired ());
    }
}

} // namespace
