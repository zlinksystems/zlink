/* SPDX-License-Identifier: Elastic-2.0 */
#include "target_reservation_fixture.hpp"

namespace
{
using namespace zlink::framework::test::target_reservation;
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
} // namespace
