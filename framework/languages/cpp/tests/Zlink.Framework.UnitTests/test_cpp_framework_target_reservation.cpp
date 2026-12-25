/* SPDX-License-Identifier: Elastic-2.0 */

#include <gtest/gtest.h>

#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/target_reservation.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "service-wire-v1.pb.h"

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <stop_token>
#include <string>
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
    auto handle =
      tracker->track (actor_key (), actor_authority_key ("actor-1"), "res-1", owner);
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
    auto handle =
      tracker->track (actor_key (), actor_authority_key ("actor-1"), "res-2", owner);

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
    auto handle =
      tracker->track (actor_key (), actor_authority_key ("actor-1"), "res-3", owner);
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
    object_reservation_fence_t fence{
      "res-3", snap.store_version, snap.object_generation, snap.authority_owner_generation,
      snap.allocation.target, snap.allocation.capacity_bundle};
    EXPECT_TRUE (
      abort_reservation_without_terminal (ops, handle, actor_key (), fence).result ().value ());
    EXPECT_EQ (abort_calls, 1);
    EXPECT_EQ (tracker->size (), 0u);
}

TEST (TargetReservationTest, ConfirmedReadyDoesNotScheduleRenewalCleanup)
{
    auto tracker = unconfirmed_reservation_tracker_t::create ();
    const auto owner = make_owner ();
    auto handle =
      tracker->track (actor_key (), actor_authority_key ("actor-1"), "res-4", owner);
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
    ops.read_creation_terminal =
      [&sequence, op] (const creation_operation_identity_t &)
        -> task_t<std::optional<creation_terminal_record_t>> {
        sequence.push_back ("read_terminal");
        co_return std::make_optional (make_terminal (op));
    };

    const auto outcome = reserve_target_creation (
                           {ops, unconfirmed_reservation_tracker_t::create (),
                            make_reserve_request (), op,
                            std::chrono::steady_clock::now () + 5s, {}})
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
        object_reservation_fence_t fence{
          res_id, snap.store_version, snap.object_generation, snap.authority_owner_generation,
          snap.allocation.target, snap.allocation.capacity_bundle};
        co_return target_reserve_result_t{object_reserved_t{fence, snap}};
    };
    ops.read_authority = [] (const authority_key_t &) -> task_t<authority_read_result_t> {
        co_return authority_read_result_t{authority_missing_t{}};
    };
    ops.read_creation_terminal = [] (const creation_operation_identity_t &)
      -> task_t<std::optional<creation_terminal_record_t>> { co_return std::nullopt; };

    const auto outcome =
      reserve_target_creation ({ops, unconfirmed_reservation_tracker_t::create (),
                                make_reserve_request (), make_operation (), base + 10s, {}})
        .result ()
        .value ();
    EXPECT_TRUE (std::holds_alternative<object_reserved_t> (outcome.result));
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
    int submit_calls = 0;
    std::vector<std::string> versions_seen;
    std::vector<std::chrono::milliseconds> delays;
    target_reservation_ops_t ops;
    ops.owns_live = [] { return true; };
    ops.delay = [&delays] (std::chrono::milliseconds d, std::stop_token) -> task_t<void> {
        delays.push_back (d);
        return completed_void ();
    };
    ops.read_authority = [&submit_calls] (const authority_key_t &) -> task_t<authority_read_result_t> {
        co_return authority_read_result_t{
          make_creating_snapshot ("actor-1", "res-settle",
                                  "v" + std::to_string (submit_calls + 1))};
    };
    ops.read_creation_terminal = [] (const creation_operation_identity_t &)
      -> task_t<std::optional<creation_terminal_record_t>> { co_return std::nullopt; };

    const auto settled = settle_target_creation (
                           {ops, actor_authority_key ("actor-1"),
                            make_creating_snapshot ("actor-1", "res-settle", "v1"), "res-settle",
                            make_operation (),
                            [&submit_calls, &versions_seen] (
                              const authority_snapshot_t &refreshed) -> task_t<bool> {
                                ++submit_calls;
                                versions_seen.push_back (refreshed.store_version);
                                co_return submit_calls == 3;
                            }})
                           .result ()
                           .value ();
    EXPECT_EQ (settled.outcome, settle_outcome_t::applied);
    ASSERT_EQ (versions_seen.size (), 3u);
    EXPECT_EQ (versions_seen[0], "v1");
    EXPECT_EQ (versions_seen[1], "v2");
    EXPECT_EQ (versions_seen[2], "v3");
    EXPECT_EQ (delays.size (), 2u);
}

TEST (TargetReservationTest, HungWriteSettlementExitsImmediatelyOnOwnerLeaseLoss)
{
    std::atomic_bool live{true};
    owner_lease_ended_listener_t fire_lease_loss;
    auto never_completing_write =
      std::make_shared<task_completion_source_t<bool>> ();

    target_reservation_ops_t ops;
    ops.owns_live = [&live] { return live.load (std::memory_order_acquire); };
    ops.on_owner_lease_ended = [&fire_lease_loss] (owner_lease_ended_listener_t listener) {
        fire_lease_loss = std::move (listener);
        return std::function<void ()>{[] {}};
    };

    auto settling = settle_target_creation (
      {ops, actor_authority_key ("actor-1"),
       make_creating_snapshot ("actor-1", "res-hung"), "res-hung", make_operation (),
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

TEST (TargetReservationTest, ReadCompletingAfterLeaseLossReturnsLeaseEnded)
{
    std::atomic_bool live{true};
    auto op = make_operation ();
    target_reservation_ops_t ops;
    ops.owns_live = [&live] { return live.load (std::memory_order_acquire); };
    ops.read_authority = [] (const authority_key_t &) -> task_t<authority_read_result_t> {
        co_return authority_read_result_t{make_creating_snapshot ("actor-1", "res-read")};
    };
    ops.read_creation_terminal =
      [&live, op] (const creation_operation_identity_t &)
        -> task_t<std::optional<creation_terminal_record_t>> {
        // Lease ends right before the read returns a found terminal!
        live.store (false, std::memory_order_release);
        co_return std::make_optional (make_terminal (op));
    };

    const auto settled =
      settle_target_creation ({ops, actor_authority_key ("actor-1"),
                               make_creating_snapshot ("actor-1", "res-read"), "res-read", op,
                               [] (const authority_snapshot_t &) -> task_t<bool> { co_return false; }})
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
    const auto res = read_stored_creation_terminal_once (
                       {[&reads] (const creation_operation_identity_t &)
                          -> task_t<std::optional<creation_terminal_record_t>> {
                            ++reads;
                            co_return std::nullopt;
                        },
                        make_operation (), std::chrono::steady_clock::now () + 5s, 3000ms,
                        cancel.get_token ()})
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
                        make_operation (), std::chrono::steady_clock::now () + 5s, 3000ms, {}})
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
    const auto deadline_first = read_stored_creation_terminal_once (
                                  {[never] (const creation_operation_identity_t &) {
                                       return never->task ();
                                   },
                                   make_operation (), base + 20ms, 5000ms, {}})
                                  .result ()
                                  .value ();
    EXPECT_EQ (deadline_first.status, stored_terminal_status_t::deadline_exceeded);

    // When renew_timeout expires before caller deadline -> renew_timeout.
    const auto renew_first = read_stored_creation_terminal_once (
                               {[never] (const creation_operation_identity_t &) {
                                    return never->task ();
                                },
                                make_operation (), base + 5000ms, 20ms, {}})
                               .result ()
                               .value ();
    EXPECT_EQ (renew_first.status, stored_terminal_status_t::renew_timeout);

    // Already-expired caller deadline skips Store read completely.
    int reads = 0;
    const auto expired = read_stored_creation_terminal_once (
                           {[&reads] (const creation_operation_identity_t &)
                              -> task_t<std::optional<creation_terminal_record_t>> {
                                ++reads;
                                co_return std::nullopt;
                            },
                            make_operation (), base - 1ms, 3000ms, {}})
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
         op, std::chrono::steady_clock::now () + 5s, 3000ms, {}})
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
    const protocol::application_payload_t probe{
      "reply", "application/octet-stream", std::vector<std::uint8_t> (probe_bytes, 0x42)};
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
        const auto ref =
          zlink::framework::detail::actor_ref_access_t::make (node_rid_t::from_string ("node-1"),
                                                              "type-a", id, 1);
        for (const auto result_kind :
             {protocol::actor_create_result_t::created,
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
            ASSERT_TRUE (
              decoded.ParseFromArray (over.envelope.data (), static_cast<int> (over.envelope.size ())));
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

TEST (CreationTerminalSizeTest, OversizedResultRecordsFailedOnceReleasesAndAllowsFreshCreate)
{
    for (const auto kind : {placement_object_kind_t::actor, placement_object_kind_t::user_spot}) {
        for (const auto result_kind :
             {protocol::actor_create_result_t::created,
              protocol::actor_create_result_t::rejected}) {
            const std::string id =
              kind == placement_object_kind_t::actor ? "actor-oversized" : "spot-oversized";
            const auto auth_key = kind == placement_object_kind_t::actor ? actor_authority_key (id)
                                                                         : spot_authority_key (id);
            const auto owner = make_owner ();
            const auto op1 = make_operation (10);
            const auto op2 = make_operation (11);

            bool authority_exists = false;
            bool authority_active = false;
            std::uint64_t next_gen = 1;
            std::uint64_t current_gen = 0;
            int pending_capacity = 0;
            int used_capacity = 0;
            int failed_terminal_writes = 0;
            std::optional<creation_terminal_record_t> stored_op1_terminal;

            auto make_snap = [&] (const std::string &res_id, const std::string &ver,
                                  placement_allocation_state_t state) {
                auto snap = make_creating_snapshot (id, res_id, ver, current_gen, 1, owner);
                snap.allocation.object_kind = kind;
                snap.allocation.state = state;
                if (state == placement_allocation_state_t::active)
                    snap.pending_creation.reset ();
                return snap;
            };

            target_reservation_ops_t ops;
            ops.owns_live = [] { return true; };
            ops.new_reservation_id = [&next_gen] {
                return "res-" + std::to_string (next_gen);
            };
            ops.reserve = [&] (const object_reserve_request_t &,
                               const std::string &res_id) -> task_t<target_reserve_result_t> {
                if (authority_exists)
                    co_return target_reserve_result_t{
                      object_reserve_conflict_t{authority_missing_t{}}};
                authority_exists = true;
                authority_active = false;
                current_gen = next_gen++;
                ++pending_capacity;
                auto snap = make_snap (res_id, "v1", placement_allocation_state_t::reserved);
                object_reservation_fence_t fence{res_id, "v1", current_gen, 1,
                                                 snap.allocation.target,
                                                 snap.allocation.capacity_bundle};
                co_return target_reserve_result_t{object_reserved_t{fence, snap}};
            };
            ops.read_authority = [&] (const authority_key_t &) -> task_t<authority_read_result_t> {
                if (!authority_exists)
                    co_return authority_read_result_t{authority_missing_t{}};
                co_return authority_read_result_t{
                  make_snap ("res", "v1",
                             authority_active ? placement_allocation_state_t::active
                                              : placement_allocation_state_t::reserved)};
            };
            ops.read_creation_terminal =
              [&] (const creation_operation_identity_t &op)
                -> task_t<std::optional<creation_terminal_record_t>> {
                if (op.operation_id.low == op1.operation_id.low)
                    co_return stored_op1_terminal;
                co_return std::nullopt;
            };

            // Attempt 1: oversized approval or rejection reply.
            object_reserve_request_t req1 = make_reserve_request (id, owner);
            req1.key = {kind, id};
            const auto reserved1 =
              reserve_target_creation ({ops, unconfirmed_reservation_tracker_t::create (), req1,
                                        op1, std::chrono::steady_clock::now () + 5s, {}})
                .result ()
                .value ();
            const auto *win1 = std::get_if<object_reserved_t> (&reserved1.result);
            ASSERT_NE (win1, nullptr);
            EXPECT_EQ (pending_capacity, 1);

            const auto ref1 = zlink::framework::detail::actor_ref_access_t::make (
              node_rid_t::from_string ("node-1"), "type-a", id, win1->fence.object_generation);
            protocol::application_payload_t huge_reply{
              "reply", "application/octet-stream",
              std::vector<std::uint8_t> (
                mesh_node_host_service_detail::kMaxCreationTerminalResultBytes, 0x55)};
            auto prepared = mesh_node_host_service_detail::prepare_creation_terminal_envelope (
              kind, service::v1::REQUEST_TERMINAL_RESULT_OK, std::nullopt, result_kind, ref1,
              huge_reply);
            ASSERT_TRUE (prepared.oversized);

            const auto settled1 =
              settle_target_creation (
                {ops, auth_key, win1->creating, win1->fence.reservation_id, op1,
                 [&] (const authority_snapshot_t &) -> task_t<bool> {
                     ++failed_terminal_writes;
                     authority_exists = false;
                     authority_active = false;
                     --pending_capacity;
                     stored_op1_terminal = creation_terminal_record_t{
                       op1, prepared.envelope, std::chrono::system_clock::now () + 5min};
                     co_return true;
                 }})
                .result ()
                .value ();
            EXPECT_EQ (settled1.outcome, settle_outcome_t::applied);
            EXPECT_EQ (failed_terminal_writes, 1);
            EXPECT_FALSE (authority_exists);
            EXPECT_EQ (pending_capacity, 0);
            EXPECT_EQ (used_capacity, 0);
            ASSERT_TRUE (stored_op1_terminal.has_value ());

            // Attempt 2: fresh GetOrCreate for the same ID succeeds with a new generation.
            const auto reserved2 =
              reserve_target_creation ({ops, unconfirmed_reservation_tracker_t::create (), req1,
                                        op2, std::chrono::steady_clock::now () + 5s, {}})
                .result ()
                .value ();
            const auto *win2 = std::get_if<object_reserved_t> (&reserved2.result);
            ASSERT_NE (win2, nullptr);
            EXPECT_EQ (win2->fence.object_generation, win1->fence.object_generation + 1);
            const auto ref2 = zlink::framework::detail::actor_ref_access_t::make (
              node_rid_t::from_string ("node-1"), "type-a", id, win2->fence.object_generation);
            auto small_prepared =
              mesh_node_host_service_detail::prepare_creation_terminal_envelope (
                kind, service::v1::REQUEST_TERMINAL_RESULT_OK, std::nullopt,
                protocol::actor_create_result_t::created, ref2, std::nullopt);
            ASSERT_FALSE (small_prepared.oversized);
            const auto settled2 =
              settle_target_creation ({ops, auth_key, win2->creating, win2->fence.reservation_id,
                                       op2, [&] (const authority_snapshot_t &) -> task_t<bool> {
                                           authority_active = true;
                                           --pending_capacity;
                                           ++used_capacity;
                                           co_return true;
                                       }})
                .result ()
                .value ();
            EXPECT_EQ (settled2.outcome, settle_outcome_t::applied);
            EXPECT_TRUE (authority_exists && authority_active);
            EXPECT_EQ (pending_capacity, 0);
            EXPECT_EQ (used_capacity, 1);
        }
    }
}

TEST (CreationTerminalSizeTest, UnencodableAcceptAndRejectBecomeTypedFailedOnceAndAllowRetry)
{
    for (const auto kind : {placement_object_kind_t::actor, placement_object_kind_t::user_spot}) {
        for (const auto result_kind :
             {protocol::actor_create_result_t::created,
              protocol::actor_create_result_t::rejected}) {
            const std::string id =
              kind == placement_object_kind_t::actor ? "actor-unencodable" : "spot-unencodable";
            const auto auth_key = kind == placement_object_kind_t::actor ? actor_authority_key (id)
                                                                         : spot_authority_key (id);
            const auto owner = make_owner ();
            const auto op1 = make_operation (20);
            const auto op2 = make_operation (21);

            bool authority_exists = false;
            bool authority_active = false;
            std::uint64_t next_gen = 1;
            std::uint64_t current_gen = 0;
            int pending_capacity = 0;
            int used_capacity = 0;
            int failed_terminal_writes = 0;
            std::optional<creation_terminal_record_t> stored_op1_terminal;

            auto make_snap = [&] (const std::string &res_id, const std::string &ver,
                                  placement_allocation_state_t state) {
                auto snap = make_creating_snapshot (id, res_id, ver, current_gen, 1, owner);
                snap.allocation.object_kind = kind;
                snap.allocation.state = state;
                if (state == placement_allocation_state_t::active)
                    snap.pending_creation.reset ();
                return snap;
            };

            target_reservation_ops_t ops;
            ops.owns_live = [] { return true; };
            ops.new_reservation_id = [&next_gen] {
                return "res-enc-" + std::to_string (next_gen);
            };
            ops.reserve = [&] (const object_reserve_request_t &,
                               const std::string &res_id) -> task_t<target_reserve_result_t> {
                if (authority_exists)
                    co_return target_reserve_result_t{
                      object_reserve_conflict_t{authority_missing_t{}}};
                authority_exists = true;
                authority_active = false;
                current_gen = next_gen++;
                ++pending_capacity;
                auto snap = make_snap (res_id, "v1", placement_allocation_state_t::reserved);
                object_reservation_fence_t fence{res_id, "v1", current_gen, 1,
                                                 snap.allocation.target,
                                                 snap.allocation.capacity_bundle};
                co_return target_reserve_result_t{object_reserved_t{fence, snap}};
            };
            ops.read_authority = [&] (const authority_key_t &) -> task_t<authority_read_result_t> {
                if (!authority_exists)
                    co_return authority_read_result_t{authority_missing_t{}};
                co_return authority_read_result_t{
                  make_snap ("res", "v1",
                             authority_active ? placement_allocation_state_t::active
                                              : placement_allocation_state_t::reserved)};
            };
            ops.read_creation_terminal =
              [&] (const creation_operation_identity_t &op)
                -> task_t<std::optional<creation_terminal_record_t>> {
                if (op.operation_id.low == op1.operation_id.low)
                    co_return stored_op1_terminal;
                co_return std::nullopt;
            };

            object_reserve_request_t req = make_reserve_request (id, owner);
            req.key = {kind, id};
            const auto reserved1 =
              reserve_target_creation ({ops, unconfirmed_reservation_tracker_t::create (), req, op1,
                                        std::chrono::steady_clock::now () + 5s, {}})
                .result ()
                .value ();
            const auto *win1 = std::get_if<object_reserved_t> (&reserved1.result);
            ASSERT_NE (win1, nullptr);

            const auto ref1 = zlink::framework::detail::actor_ref_access_t::make (
              node_rid_t::from_string ("node-1"), "type-a", id, win1->fence.object_generation);
            // Invalid empty packet_name/content_type triggers terminal validation/encoding failure.
            protocol::application_payload_t unencodable_reply{"", "", {0x01}};
            auto prepared = mesh_node_host_service_detail::prepare_creation_terminal_envelope (
              kind, service::v1::REQUEST_TERMINAL_RESULT_OK, std::nullopt, result_kind, ref1,
              unencodable_reply);
            ASSERT_TRUE (prepared.failed ());
            EXPECT_TRUE (prepared.encode_failed);
            EXPECT_FALSE (prepared.oversized);

            service::v1::CreationOperationTerminalV2 decoded;
            ASSERT_TRUE (decoded.ParseFromArray (prepared.envelope.data (),
                                                 static_cast<int> (prepared.envelope.size ())));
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

            const auto settled1 =
              settle_target_creation (
                {ops, auth_key, win1->creating, win1->fence.reservation_id, op1,
                 [&] (const authority_snapshot_t &) -> task_t<bool> {
                     ++failed_terminal_writes;
                     authority_exists = false;
                     authority_active = false;
                     --pending_capacity;
                     stored_op1_terminal = creation_terminal_record_t{
                       op1, prepared.envelope, std::chrono::system_clock::now () + 5min};
                     co_return true;
                 }})
                .result ()
                .value ();
            EXPECT_EQ (settled1.outcome, settle_outcome_t::applied);
            EXPECT_EQ (failed_terminal_writes, 1);
            EXPECT_FALSE (authority_exists);
            EXPECT_EQ (pending_capacity, 0);
            EXPECT_EQ (used_capacity, 0);

            // Subsequent GetOrCreate creates a fresh object with a new generation.
            const auto reserved2 =
              reserve_target_creation ({ops, unconfirmed_reservation_tracker_t::create (), req, op2,
                                        std::chrono::steady_clock::now () + 5s, {}})
                .result ()
                .value ();
            const auto *win2 = std::get_if<object_reserved_t> (&reserved2.result);
            ASSERT_NE (win2, nullptr);
            EXPECT_EQ (win2->fence.object_generation, win1->fence.object_generation + 1);
            const auto settled2 =
              settle_target_creation ({ops, auth_key, win2->creating, win2->fence.reservation_id,
                                       op2, [&] (const authority_snapshot_t &) -> task_t<bool> {
                                           authority_active = true;
                                           --pending_capacity;
                                           ++used_capacity;
                                           co_return true;
                                       }})
                .result ()
                .value ();
            EXPECT_EQ (settled2.outcome, settle_outcome_t::applied);
            EXPECT_TRUE (authority_exists && authority_active);
            EXPECT_EQ (pending_capacity, 0);
            EXPECT_EQ (used_capacity, 1);
        }
    }
}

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
    EXPECT_FALSE (state.local_creation_admission_error ().has_value ());

    // Relocating -> Unavailable (even if drain flag is also set).
    phase = framework_runtime_state_t::relocating;
    EXPECT_EQ (state.local_creation_admission_error (), framework_error_kind_t::unavailable);
    drain->store (true, std::memory_order_release);
    EXPECT_EQ (state.local_creation_admission_error (), framework_error_kind_t::unavailable);

    // Relocated -> Unavailable (even if drain flag is also set).
    phase = framework_runtime_state_t::relocated;
    EXPECT_EQ (state.local_creation_admission_error (), framework_error_kind_t::unavailable);

    // Draining -> ShuttingDown.
    drain->store (false, std::memory_order_release);
    phase = framework_runtime_state_t::draining;
    EXPECT_EQ (state.local_creation_admission_error (), framework_error_kind_t::shutting_down);

    // Stopping or drain flag without relocation phase -> ShuttingDown.
    phase = framework_runtime_state_t::serving;
    drain->store (true, std::memory_order_release);
    EXPECT_EQ (state.local_creation_admission_error (), framework_error_kind_t::shutting_down);
    drain->store (false, std::memory_order_release);
    state.stopping.store (true, std::memory_order_release);
    EXPECT_EQ (state.local_creation_admission_error (), framework_error_kind_t::shutting_down);
}

TEST (LocalCreationAdmissionTest, EvaluatesAfterArgValidationAndBeforeStoreRead)
{
    zlink::framework::detail::spot_node_builder_state_t state ("test-node");
    framework_runtime_state_t phase = framework_runtime_state_t::relocating;
    state.host_lifecycle = [&phase] {
        zlink::framework::detail::host_lifecycle_snapshot_t snap;
        snap.phase = phase;
        return snap;
    };
    int store_reads = 0;
    auto check_create = [&] (bool valid_args, bool is_instance_spot)
      -> std::optional<framework_error_kind_t> {
        if (!valid_args)
            return framework_error_kind_t::invalid_operation;
        if (!is_instance_spot) {
            if (const auto denied = state.local_creation_admission_error ())
                return denied;
        }
        ++store_reads;
        return std::nullopt;
    };

    // Invalid arguments win over relocation admission check and read 0 Store entries.
    EXPECT_EQ (check_create (false, false), framework_error_kind_t::invalid_operation);
    EXPECT_EQ (store_reads, 0);

    // Relocating blocks Actor/User Spot before any Store read.
    EXPECT_EQ (check_create (true, false), framework_error_kind_t::unavailable);
    EXPECT_EQ (store_reads, 0);

    // Relocated blocks Actor/User Spot before any Store read.
    phase = framework_runtime_state_t::relocated;
    EXPECT_EQ (check_create (true, false), framework_error_kind_t::unavailable);
    EXPECT_EQ (store_reads, 0);

    // Draining returns ShuttingDown before any Store read.
    phase = framework_runtime_state_t::draining;
    EXPECT_EQ (check_create (true, false), framework_error_kind_t::shutting_down);
    EXPECT_EQ (store_reads, 0);

    // Instance Spot message activation is not gated by this rule.
    EXPECT_FALSE (check_create (true, true).has_value ());
    EXPECT_EQ (store_reads, 1);
}

} // namespace
