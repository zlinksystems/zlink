/* SPDX-License-Identifier: Elastic-2.0 */

#include "service-wire-v1.pb.h"

#include "../support/m6c_relocation_store_fixture.hpp"
#include "../support/m6c_stateful_fixture.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/raw_stateful_dispatch_test_access.hpp"
#include "../support/relocation_seal_execution_fixture.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/stateful_object_sync.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/stateful/maintenance_runtime.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include "runtime/timers/async_delay.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

namespace zlink::framework
{
namespace
{
using namespace std::chrono_literals;
namespace mesh = runtime::mesh;
namespace messaging = runtime::messaging;
namespace protocol = runtime::protocol;
namespace stateful = runtime::stateful;

class missing_authority_port_t final : public stateful::authority_relocation_port_t
{
  public:
    task_t<std::optional<std::string>>
    begin_source_capture (const std::vector<stateful::object_ref_t> &,
                          const stateful::relocation_authority_fence_t &fence,
                          std::uint64_t) override
    {
        co_return std::optional{fence.expected_store_version};
    }

    task_t<bool> capture_source (const stateful::object_ref_t &, const std::string &) override
    {
        co_return true;
    }

    task_t<stateful::source_relocation_settlement_t>
    settle_source_relocation (stateful::relocation_authority_fence_t,
                              std::vector<stateful::object_ref_t>,
                              bool preserve,
                              location_store_cancellation_t = {}) override
    {
        settle_calls.fetch_add (1, std::memory_order_relaxed);
        if (preserve)
            preserve_calls.fetch_add (1, std::memory_order_relaxed);
        co_return stateful::source_relocation_settlement_t{
          stateful::relocation_authority_t::source_lease_expired, {}, true};
    }

    task_t<stateful::owner_lease_observation_t>
    observe_owner_lease (location_owner_token_t, location_store_cancellation_t = {}) override
    {
        const auto call = lease_calls.fetch_add (1, std::memory_order_relaxed);
        std::lock_guard lock (mutex);
        if (lease_fn)
            co_return lease_fn (call);
        co_return stateful::owner_lease_observation_t{stateful::owner_lease_state_t::live,
                                                      std::chrono::steady_clock::now () + 10s};
    }

    stateful::authority_publish_result_t
    publish (const stateful::object_ref_t &,
             const stateful::object_ref_t &,
             location_owner_token_t,
             object_creation_target_t,
             std::string,
             std::uint32_t,
             stateful::inventory_digest_t,
             std::string,
             protocol::relocation_id_t,
             location_owner_token_t,
             const protocol::relocation_prepare_t *,
             const std::optional<stateful::actor_relocation_spot_t> &,
             std::vector<std::byte>,
             std::span<const store_put_t>) override
    {
        return {};
    }

    std::optional<stateful::authority_relocation_reference_t> read (stateful::object_kind_t,
                                                                    const std::string &) override
    {
        return std::nullopt;
    }

    stateful::relocation_authority_t
    observe_relocation (const stateful::relocation_authority_fence_t &) override
    {
        return observation;
    }
    std::optional<bool> owner_lease_live (const location_owner_token_t &,
                                          location_store_cancellation_t) override
    {
        ++lease_calls;
        if (fail_read)
            throw std::runtime_error ("lease read failed");
        return live;
    }
    stateful::relocation_authority_t observation = stateful::relocation_authority_t::unsettled;
    bool live = true;
    bool fail_read = false;
    std::mutex mutex;
    std::function<stateful::owner_lease_observation_t (int)> lease_fn;
    std::atomic<int> settle_calls{0};
    std::atomic<int> preserve_calls{0};
    std::atomic<int> lease_calls{0};
};

TEST (RelocationMissingAuthority, LocationRuntimeSectionTen)
{
    using access = runtime::host::public_host_runtime_test_access_t;
    using outcome = access::target_outcome_t;
    using observation = stateful::relocation_authority_t;
    auto authority = std::make_shared<missing_authority_port_t> ();
    auto host = std::make_shared<runtime::host::public_host_runtime_t> (
      runtime::host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = framework_relocation_seal_fixture::test_descriptor ("target"),
        .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    stateful::relocation_authority_fence_t fence{};
    fence.expected_store_version = "v1";
    fence.target_owner = {"target", 1};
    const auto observe = [&] { return access::observe_target (*host, authority, fence); };
    EXPECT_EQ (observe (), outcome::retry);
    authority->live = false;
    EXPECT_EQ (observe (), outcome::discard);
    authority->fail_read = true;
    EXPECT_EQ (observe (), outcome::retry);
    EXPECT_EQ (authority->lease_calls.load (), 3);
    authority->fail_read = false;
    authority->observation = observation::target_committed;
    EXPECT_EQ (observe (), outcome::committed);
    EXPECT_EQ (authority->lease_calls.load (), 3);
}

stateful::relocation_result_t run_missing_authority (
  const std::shared_ptr<missing_authority_port_t> &authority,
  std::chrono::steady_clock::time_point restore_deadline,
  std::function<task_t<std::optional<std::chrono::steady_clock::time_point>> ()> observe_leave,
  std::atomic<int> *post_lost_delivered = nullptr,
  std::atomic<int> *post_lost_follow_targets = nullptr,
  bool verify_post_lost_enqueue = false)
{
    stateful::stateful_object_runtime_t objects;
    objects.configure_relocation_state (
      [] (const stateful::object_ref_t &, const std::string &,
          std::stop_token) -> task_t<stateful::frozen_object_state_t> {
          stateful::frozen_object_state_t captured;
          captured.application_state = std::vector<std::uint8_t> (8, 0x33);
          co_return captured;
      },
      [] (const stateful::frozen_object_state_t &, const stateful::object_ref_t &,
          std::stop_token) -> task_t<bool> { co_return true; });
    const auto actor = m6c_test::create_actor (objects, "missing-actor");
    auto roots = std::make_shared<m6c_test::memory_relocation_repository_t> ();

    std::mutex delay_mutex;
    detail::delay_owner_t delays (delay_mutex);
    stateful::maintenance_runtime_t relocation (objects, authority, roots);
    relocation.bind_delay_owner (delays);

    stateful::eligible_relocation_unit_t::canonical_wire_context_t wire{
      .relocation = {0x67, 0x82},
      .target_attempt_generation = 1,
      .coordinator = {"source-owner", 1, {'s', 'r', 'c'}, 3, "authority-v1"},
      .target_node_routing_id = {'d', 's', 't'},
      .target_node_generation = 7,
      .application_version = 1,
      .prepare_target = [] (const std::vector<stateful::frozen_object_state_t> &,
                            const stateful::relocation_payload_manifest_t &)
        -> task_t<stateful::relocation_prepare_result_t> {
          co_return stateful::relocation_reason_t::none;
      },
      .send_state_chunk = [] (const protocol::relocation_state_t &) -> task_t<bool> {
          co_return true;
      },
      .send_relocation_data = [] (const std::vector<protocol::relocation_data_t> &,
                                  const stateful::relocation_ingress_batch_t &) -> task_t<bool> {
          co_return true;
      },
      .send_application =
        [post_lost_delivered, post_lost_follow_targets] (
          const stateful::object_ref_t &, const stateful::turn_record_t &record,
          std::optional<std::uint64_t> follow_generation) {
            if (post_lost_delivered && record.application_record
                && record.application_record->reply_route_id == 99) {
                post_lost_delivered->fetch_add (1, std::memory_order_relaxed);
                if (post_lost_follow_targets && follow_generation.has_value ())
                    post_lost_follow_targets->fetch_add (1, std::memory_order_relaxed);
            }
        },
      .send_cutover = [] (const protocol::relocation_cutover_t &) -> task_t<bool> {
          co_return true;
      },
      .restore_deadline = restore_deadline,
      .observe_target_actor_leave = std::move (observe_leave),
      .abort_target_before_cutover = [] { return true; }};

    auto result = relocation
                    .relocate (actor, "target-node", {"target-owner", 9}, 1024 * 1024,
                               m6c_test::digest_with (0x41), wire)
                    .result ()
                    .value ();

    if (verify_post_lost_enqueue) {
        protocol::frozen_application_record_t post_lost;
        post_lost.kind = protocol::frozen_record_kind_t::actor_request;
        post_lost.source_kind = protocol::frozen_source_kind_t::node;
        post_lost.source = {"source-owner", 1, {'s', 'r', 'c'}, 3};
        post_lost.operation = {0x67, 0x83};
        post_lost.operation_kind =
          ::zlink::framework::service::v1::MESH_OPERATION_KIND_ACTOR_REQUEST;
        post_lost.reply_route_id = 99;
        post_lost.body =
          protocol::frozen_actor_application_body_t{{actor.key,
                                                     actor.object_generation,
                                                     {'s', 'r', 'c'},
                                                     3,
                                                     actor.authority_owner_generation,
                                                     1},
                                                    {"ActorPacket", "application/json", {0x42}}};
        EXPECT_EQ (objects.enqueue (actor, stateful::turn_domain_t::application,
                                    {1, {}, 1, std::move (post_lost)}),
                   stateful::stateful_error_t::none);
        EXPECT_TRUE (
          objects.finalized_relocation_source (actor.kind, actor.key, actor.object_generation));
        const auto [claim_error, claimed] =
          objects.try_claim (actor, stateful::turn_domain_t::application);
        EXPECT_NE (claim_error, stateful::stateful_error_t::none);
        EXPECT_FALSE (claimed.has_value ());
    }
    return result;
}

stateful::relocation_result_t run_missing_authority (
  const std::shared_ptr<missing_authority_port_t> &authority,
  std::chrono::milliseconds restore_window,
  std::function<task_t<std::optional<std::chrono::steady_clock::time_point>> ()> observe_leave,
  std::atomic<int> *post_lost_delivered = nullptr,
  std::atomic<int> *post_lost_follow_targets = nullptr,
  bool verify_post_lost_enqueue = false)
{
    return run_missing_authority (authority, std::chrono::steady_clock::now () + restore_window,
                                  std::move (observe_leave), post_lost_delivered,
                                  post_lost_follow_targets, verify_post_lost_enqueue);
}

TEST (RelocationMissingAuthority, PostLostSettlementRejectsFollowupRequestsImmediately)
{
    for (const auto outcome : {stateful::relocation_authority_t::source_lease_expired,
                               stateful::relocation_authority_t::data_lost}) {
        SCOPED_TRACE (static_cast<int> (outcome));
        stateful::stateful_object_runtime_t objects;
        objects.configure_relocation_state (
          [] (const stateful::object_ref_t &, const std::string &,
              std::stop_token) -> task_t<stateful::frozen_object_state_t> {
              stateful::frozen_object_state_t captured;
              captured.application_state = std::vector<std::uint8_t> (8, 0x33);
              co_return captured;
          },
          [] (const stateful::frozen_object_state_t &, const stateful::object_ref_t &,
              std::stop_token) -> task_t<bool> { co_return true; });
        const auto actor = m6c_test::create_actor (objects, "lost-actor");
        auto roots = std::make_shared<m6c_test::memory_relocation_repository_t> ();
        auto authority = std::make_shared<m6c_test::settlement_authority_t> ();
        authority->observed_authority = outcome;
        authority->settle_after_observes = 1;

        std::mutex delay_mutex;
        detail::delay_owner_t delays (delay_mutex);
        stateful::maintenance_runtime_t relocation (objects, authority, roots);
        relocation.bind_delay_owner (delays);

        std::vector<stateful::object_ref_t> unavailable_owners;
        relocation.attach_unavailable_terminal (
          [&] (const stateful::object_ref_t &owner) { unavailable_owners.push_back (owner); });

        std::atomic<int> post_lost_delivered{0};
        std::atomic<int> post_lost_follow_targets{0};
        stateful::eligible_relocation_unit_t::canonical_wire_context_t wire{
          .relocation = {0x67, 0x80},
          .target_attempt_generation = 1,
          .coordinator = {"source-owner", 1, {'s', 'r', 'c'}, 3, "authority-v1"},
          .target_node_routing_id = {'d', 's', 't'},
          .target_node_generation = 7,
          .application_version = 1,
          .prepare_target = [] (const std::vector<stateful::frozen_object_state_t> &,
                                const stateful::relocation_payload_manifest_t &)
            -> task_t<stateful::relocation_prepare_result_t> {
              co_return stateful::relocation_reason_t::none;
          },
          .send_state_chunk = [] (const protocol::relocation_state_t &) -> task_t<bool> {
              co_return true;
          },
          .send_relocation_data =
            [] (const std::vector<protocol::relocation_data_t> &,
                const stateful::relocation_ingress_batch_t &) -> task_t<bool> { co_return true; },
          .send_application =
            [&] (const stateful::object_ref_t &, const stateful::turn_record_t &record,
                 std::optional<std::uint64_t> follow_generation) {
                if (record.application_record && record.application_record->reply_route_id == 99) {
                    ++post_lost_delivered;
                    if (follow_generation.has_value ())
                        ++post_lost_follow_targets;
                }
            },
          .send_cutover = [] (const protocol::relocation_cutover_t &) -> task_t<bool> {
              co_return true;
          },
          .restore_deadline = std::chrono::steady_clock::now () + 5s,
          .abort_target_before_cutover = [] { return true; }};

        const auto started = std::chrono::steady_clock::now ();
        const auto result = relocation
                              .relocate (actor, "target-node", {"target-owner", 9}, 1024 * 1024,
                                         m6c_test::digest_with (0x41), wire)
                              .result ()
                              .value ();
        const auto expected_terminal = outcome == stateful::relocation_authority_t::data_lost
                                         ? stateful::relocation_terminal_t::data_lost
                                         : stateful::relocation_terminal_t::recovery_required;
        EXPECT_EQ (result.terminal, expected_terminal);
        ASSERT_EQ (unavailable_owners.size (), 1u);
        EXPECT_EQ (unavailable_owners.front (), actor);
        EXPECT_TRUE (
          objects.finalized_relocation_source (actor.kind, actor.key, actor.object_generation));
        EXPECT_TRUE (result.settlement.follow_generations.empty ());

        protocol::frozen_application_record_t post_lost;
        post_lost.kind = protocol::frozen_record_kind_t::actor_request;
        post_lost.source_kind = protocol::frozen_source_kind_t::node;
        post_lost.source = {"source-owner", 1, {'s', 'r', 'c'}, 3};
        post_lost.operation = {0x67, 0x81};
        post_lost.operation_kind =
          ::zlink::framework::service::v1::MESH_OPERATION_KIND_ACTOR_REQUEST;
        post_lost.reply_route_id = 99;
        post_lost.body =
          protocol::frozen_actor_application_body_t{{actor.key,
                                                     actor.object_generation,
                                                     {'s', 'r', 'c'},
                                                     3,
                                                     actor.authority_owner_generation,
                                                     1},
                                                    {"ActorPacket", "application/json", {0x42}}};
        const auto enqueued = objects.enqueue (actor, stateful::turn_domain_t::application,
                                               {1, {}, 1, std::move (post_lost)});
        EXPECT_EQ (enqueued, stateful::stateful_error_t::none);
        EXPECT_EQ (post_lost_delivered.load (), 1);
        EXPECT_EQ (post_lost_follow_targets.load (), 0);
        const auto [claim_error, claimed] =
          objects.try_claim (actor, stateful::turn_domain_t::application);
        EXPECT_NE (claim_error, stateful::stateful_error_t::none);
        EXPECT_FALSE (claimed.has_value ());
        EXPECT_LT (std::chrono::steady_clock::now () - started, 2s);
    }
}

TEST (RelocationMissingAuthority, EarlyActorLeftConfirmsWithoutFollowRoute)
{
    auto authority = std::make_shared<missing_authority_port_t> ();
    const auto arrived = std::chrono::steady_clock::now ();
    std::atomic<int> delivered{0};
    std::atomic<int> follows{0};
    const auto result = run_missing_authority (
      authority, 5s,
      [arrived] () -> task_t<std::optional<std::chrono::steady_clock::time_point>> {
          co_return arrived;
      },
      &delivered, &follows, true);
    EXPECT_EQ (result.terminal, stateful::relocation_terminal_t::completed);
    EXPECT_EQ (result.settlement.outcome, stateful::relocation_authority_t::target_committed);
    EXPECT_TRUE (result.settlement.follow_generations.empty ());
    EXPECT_EQ (authority->settle_calls.load (), 1);
    EXPECT_EQ (authority->preserve_calls.load (), 0);
    EXPECT_EQ (delivered.load (), 1);
    EXPECT_EQ (follows.load (), 0);
}

TEST (RelocationMissingAuthority, TimelyActorLeftConfirmsAfterMissingRead)
{
    auto authority = std::make_shared<missing_authority_port_t> ();
    std::atomic<int> polls{0};
    const auto result = run_missing_authority (
      authority, 5s, [&polls] () -> task_t<std::optional<std::chrono::steady_clock::time_point>> {
          if (polls.fetch_add (1, std::memory_order_relaxed) == 0)
              co_return std::nullopt;
          co_return std::chrono::steady_clock::now ();
      });
    EXPECT_EQ (result.terminal, stateful::relocation_terminal_t::completed);
    EXPECT_EQ (result.settlement.outcome, stateful::relocation_authority_t::target_committed);
    EXPECT_TRUE (result.settlement.follow_generations.empty ());
    EXPECT_EQ (authority->settle_calls.load (), 1);
    EXPECT_EQ (authority->preserve_calls.load (), 0);
    EXPECT_GE (polls.load (), 2);
}

TEST (RelocationMissingAuthority, MissingWithoutActorLeftEndsAtRestoreDeadline)
{
    auto authority = std::make_shared<missing_authority_port_t> ();
    const auto started = std::chrono::steady_clock::now ();
    const auto result = run_missing_authority (
      authority, 120ms, [] () -> task_t<std::optional<std::chrono::steady_clock::time_point>> {
          co_return std::nullopt;
      });
    const auto elapsed = std::chrono::steady_clock::now () - started;
    EXPECT_EQ (result.terminal, stateful::relocation_terminal_t::recovery_required);
    EXPECT_EQ (result.reason, stateful::relocation_reason_t::authority_missing);
    EXPECT_EQ (authority->settle_calls.load (), 1);
    EXPECT_EQ (authority->preserve_calls.load (), 0);
    EXPECT_GE (elapsed, 100ms);
    EXPECT_LT (elapsed, 2s);
}

TEST (RelocationMissingAuthority, MissingWithoutActorLeftEndsAtLeaseExpiry)
{
    auto authority = std::make_shared<missing_authority_port_t> ();
    const auto lease_expiry = std::chrono::steady_clock::now () + 120ms;
    authority->lease_fn = [lease_expiry] (int) {
        return stateful::owner_lease_observation_t{stateful::owner_lease_state_t::live,
                                                   lease_expiry};
    };
    const auto started = std::chrono::steady_clock::now ();
    const auto result = run_missing_authority (
      authority, 5s, [] () -> task_t<std::optional<std::chrono::steady_clock::time_point>> {
          co_return std::nullopt;
      });
    const auto elapsed = std::chrono::steady_clock::now () - started;
    EXPECT_EQ (result.terminal, stateful::relocation_terminal_t::recovery_required);
    EXPECT_EQ (result.reason, stateful::relocation_reason_t::authority_missing);
    EXPECT_EQ (authority->settle_calls.load (), 1);
    EXPECT_EQ (authority->preserve_calls.load (), 0);
    EXPECT_GE (elapsed, 100ms);
    EXPECT_LT (elapsed, 2s);
}

TEST (RelocationMissingAuthority, LateActorLeftAfterLeaseExpiryEndsAsLost)
{
    auto authority = std::make_shared<missing_authority_port_t> ();
    authority->lease_fn = [] (int) {
        return stateful::owner_lease_observation_t{stateful::owner_lease_state_t::expired,
                                                   std::chrono::steady_clock::time_point::min ()};
    };
    std::atomic<int> polls{0};
    const auto result = run_missing_authority (
      authority, 5s, [&polls] () -> task_t<std::optional<std::chrono::steady_clock::time_point>> {
          polls.fetch_add (1, std::memory_order_relaxed);
          co_return std::chrono::steady_clock::now () + 10ms;
      });
    EXPECT_EQ (result.terminal, stateful::relocation_terminal_t::recovery_required);
    EXPECT_EQ (result.reason, stateful::relocation_reason_t::authority_missing);
    EXPECT_EQ (polls.load (), 1);
}

TEST (RelocationMissingAuthority, IndeterminateLeaseAcceptsEarlyActorLeft)
{
    auto authority = std::make_shared<missing_authority_port_t> ();
    authority->lease_fn = [] (int) {
        return stateful::owner_lease_observation_t{stateful::owner_lease_state_t::unknown, {}};
    };
    const auto arrived = std::chrono::steady_clock::now ();
    const auto result = run_missing_authority (
      authority, 5s, [arrived] () -> task_t<std::optional<std::chrono::steady_clock::time_point>> {
          co_return arrived;
      });
    EXPECT_EQ (result.terminal, stateful::relocation_terminal_t::completed);
    EXPECT_EQ (result.settlement.outcome, stateful::relocation_authority_t::target_committed);
    EXPECT_TRUE (result.settlement.follow_generations.empty ());
}

TEST (RelocationMissingAuthority, FirstUnknownLeaseUsesRestoreDeadlineForTimelyAndLateActorLeft)
{
    struct case_t
    {
        const char *name;
        std::chrono::milliseconds offset;
        bool expect_committed;
    };
    for (const auto &item :
         {case_t{"before_deadline", -1ms, true}, case_t{"at_deadline", 0ms, false},
          case_t{"after_deadline", 1ms, false}}) {
        SCOPED_TRACE (item.name);
        auto authority = std::make_shared<missing_authority_port_t> ();
        const auto restore_deadline = std::chrono::steady_clock::now () + 200ms;
        const auto arrived = restore_deadline + item.offset;
        std::chrono::steady_clock::time_point lease_entered{};
        authority->lease_fn = [restore_deadline, &lease_entered] (int) {
            lease_entered = std::chrono::steady_clock::now ();
            std::this_thread::sleep_until (restore_deadline + 20ms);
            return stateful::owner_lease_observation_t{stateful::owner_lease_state_t::unknown, {}};
        };
        std::atomic<int> polls{0};
        const auto result = run_missing_authority (
          authority, restore_deadline,
          [arrived, &polls] () -> task_t<std::optional<std::chrono::steady_clock::time_point>> {
              polls.fetch_add (1, std::memory_order_relaxed);
              co_return arrived;
          });
        ASSERT_LT (lease_entered, restore_deadline - 1ms);
        EXPECT_EQ (polls.load (), 1);
        EXPECT_EQ (authority->settle_calls.load (), 1);
        EXPECT_EQ (authority->preserve_calls.load (), 0);
        if (item.expect_committed) {
            EXPECT_EQ (result.terminal, stateful::relocation_terminal_t::completed);
            EXPECT_EQ (result.settlement.outcome,
                       stateful::relocation_authority_t::target_committed);
            EXPECT_TRUE (result.settlement.follow_generations.empty ());
        } else {
            EXPECT_EQ (result.terminal, stateful::relocation_terminal_t::recovery_required);
            EXPECT_EQ (result.reason, stateful::relocation_reason_t::authority_missing);
        }
    }
}

TEST (RelocationMissingAuthority, IndeterminateLeasePreservesPriorLiveExpiry)
{
    auto authority = std::make_shared<missing_authority_port_t> ();
    const auto restore_deadline = std::chrono::steady_clock::now () + 5s;
    const auto live_expiry = std::chrono::steady_clock::now () + 200ms;
    authority->lease_fn = [live_expiry] (int call) {
        if (call == 0)
            return stateful::owner_lease_observation_t{stateful::owner_lease_state_t::live,
                                                       live_expiry};
        return stateful::owner_lease_observation_t{stateful::owner_lease_state_t::unknown, {}};
    };
    const auto started = std::chrono::steady_clock::now ();
    const auto result =
      run_missing_authority (authority, restore_deadline,
                             [] () -> task_t<std::optional<std::chrono::steady_clock::time_point>> {
                                 co_return std::nullopt;
                             });
    const auto elapsed = std::chrono::steady_clock::now () - started;
    EXPECT_EQ (result.terminal, stateful::relocation_terminal_t::recovery_required);
    EXPECT_EQ (result.reason, stateful::relocation_reason_t::authority_missing);
    EXPECT_GE (authority->lease_calls.load (), 2);
    EXPECT_GE (elapsed, 180ms);
    EXPECT_LT (elapsed, 2s);
}

TEST (RelocationMissingAuthority, MissingWithoutLeaveObserverEndsImmediatelyAsLost)
{
    auto authority = std::make_shared<missing_authority_port_t> ();
    const auto started = std::chrono::steady_clock::now ();
    const auto result = run_missing_authority (authority, 5s, nullptr);
    EXPECT_EQ (result.terminal, stateful::relocation_terminal_t::recovery_required);
    EXPECT_EQ (result.reason, stateful::relocation_reason_t::authority_missing);
    EXPECT_EQ (authority->lease_calls.load (), 0);
    EXPECT_LT (std::chrono::steady_clock::now () - started, 1s);
}

TEST (RelocationMissingAuthority, ObserveTargetActorLeaveValidatesAllFenceFields)
{
    using namespace detail;
    auto node = test::runtime_failure_fixture<spot_node_builder_state_t> ("source");
    spot_node_runtime_t spots (node);
    const auto actor =
      actor_ref_access_t::make (node_rid_t::from_string ("source"), "member", "actor-1", 5, {});
    const auto target_rid = zlink::routing_id_t::from ("target").to_bytes ();
    const auto other_rid = zlink::routing_id_t::from ("other").to_bytes ();
    node->lane
      .run ([&] {
          node->actor_instances.emplace ("member:actor-1", std::make_shared<int> (1));
          node->actor_spot_ids.emplace ("member:actor-1", spot_id_t ("spot-a"));
          node->actor_types_by_id.emplace ("actor-1", "member");
      })
      .get ();
    ASSERT_TRUE (node->actor_transfer_coordinator->try_begin_source_remote ("member:actor-1",
                                                                            "transfer-1", 10));

    const auto observe = [&] (std::string transfer_id = "transfer-1", spot_id_t spot_id = "spot-a",
                              std::uint64_t spot_gen = 3, std::uint64_t prev_owner_gen = 10,
                              std::optional<std::vector<std::uint8_t>> target = std::nullopt,
                              std::uint64_t target_gen = 2) {
        return spots
          .observe_target_actor_leave (actor, std::move (transfer_id), std::move (spot_id),
                                       spot_gen, prev_owner_gen,
                                       target ? std::move (*target) : target_rid, target_gen)
          .result ()
          .value ();
    };

    const auto receive = [&] (runtime::protocol::actor_left_command_t command,
                              std::vector<std::uint8_t> sender, std::uint64_t sender_gen) {
        spots.receive_actor_left (std::move (command), std::move (sender), sender_gen)
          .result ()
          .value ();
    };

    // Wrong sender RID, sender generation, actor ID, object generation,
    // previous spot ID, previous spot generation, and non-advanced owner generation.
    receive ({"actor-1", 5, "spot-a", 3, 11}, other_rid, 2);
    receive ({"actor-1", 5, "spot-a", 3, 11}, target_rid, 9);
    receive ({"other", 5, "spot-a", 3, 11}, target_rid, 2);
    receive ({"actor-1", 9, "spot-a", 3, 11}, target_rid, 2);
    receive ({"actor-1", 5, "spot-b", 3, 11}, target_rid, 2);
    receive ({"actor-1", 5, "spot-a", 9, 11}, target_rid, 2);
    receive ({"actor-1", 5, "spot-a", 3, 10}, target_rid, 2);
    EXPECT_FALSE (observe ().has_value ());

    const auto before_match = std::chrono::steady_clock::now ();
    receive ({"actor-1", 5, "spot-a", 3, 11}, target_rid, 2);
    const auto after_match = std::chrono::steady_clock::now ();

    const auto matched = observe ();
    ASSERT_TRUE (matched.has_value ());
    EXPECT_GE (*matched, before_match);
    EXPECT_LE (*matched, after_match);

    const auto unused_rid = zlink::routing_id_t::from ("unused").to_bytes ();
    EXPECT_FALSE (observe ("other-transfer").has_value ());
    EXPECT_FALSE (observe ("transfer-1", "spot-b").has_value ());
    EXPECT_FALSE (observe ("transfer-1", "spot-a", 99).has_value ());
    EXPECT_FALSE (observe ("transfer-1", "spot-a", 3, 11).has_value ());
    EXPECT_FALSE (observe ("transfer-1", "spot-a", 3, 10, unused_rid).has_value ());
    EXPECT_FALSE (observe ("transfer-1", "spot-a", 3, 10, target_rid, 99).has_value ());
}

TEST (RelocationMissingAuthority, ThrowingLocalFailureCallbackStillReleasesClaimsAndOwner)
{
    mesh::raw_mesh_node_owner_t transport (mesh::raw_mesh_node_options_t{
      .descriptor = framework_relocation_seal_fixture::test_descriptor ("throwing-local-failure"),
      .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()});
    stateful::stateful_object_runtime_t objects;
    const stateful::object_ref_t owner{
      stateful::object_kind_t::actor, "actor-throw", 1, 1, "mesh", "source"};
    const auto created = test::begin_reserved_object (objects, owner, "actor", {});
    ASSERT_EQ (created.error, stateful::stateful_error_t::none);
    ASSERT_EQ (objects.commit_create (created.attempt), stateful::stateful_error_t::none);
    stateful::raw_stateful_dispatch_t dispatch (objects, transport);

    const auto enqueue_and_accept =
      [&] (std::uint64_t sequence, std::uint64_t correlation,
           stateful::raw_stateful_dispatch_t::relocated_failure_t failure_terminal) {
          const auto mailbox_owner = "owner-" + std::to_string (correlation);
          std::vector<zlink::message_t> parts;
          const std::vector<std::uint8_t> payload{1};
          parts.push_back (zlink::message_t::from (payload));
          EXPECT_TRUE (transport.mailbox ().try_enqueue (
            mesh::service_mailbox_record_t::from_parts (mailbox_owner,
                                                        mesh::service_mailbox_domain_t::application,
                                                        std::move (parts), {}, correlation)));
          auto claim = transport.mailbox ().try_claim_owner (
            mesh::service_mailbox_domain_t::application, mailbox_owner, 1, 1024);
          EXPECT_TRUE (claim && claim->claimed_messages == 1);
          auto taken = transport.mailbox ().take ({claim, 0});
          EXPECT_TRUE (taken.has_value ());
          auto settlement = std::exchange (taken->transferred, {});

          protocol::actor_message_header_t header;
          header.target = {owner.key, 1, {1}, 1, 1, 1};
          header.operation = {77, correlation};
          header.correlation = correlation;
          auto accepted = std::make_shared<runtime::serial_application_record_t> ();
          accepted->payload ().emplace ();
          accepted->payload ()->application_record = stateful::accepted_actor_record (
            header, {"producer", 1, {1}, 1}, {"payload", "application/json", {1}}, true);
          std::optional<mesh::service_mailbox_record_t> taken_original;
          EXPECT_EQ (dispatch
                       .accept_local (owner, accepted, mesh::service_mailbox_record_t{},
                                      taken_original, {}, nullptr, std::move (failure_terminal))
                       .result ()
                       .value (),
                     stateful::stateful_error_t::none);
          EXPECT_TRUE (stateful::raw_stateful_dispatch_test_access_t::set_pending_claim (
            dispatch, owner, sequence, settlement));
          return std::pair{claim, settlement};
      };

    int first_calls = 0;
    int second_calls = 0;
    std::uint32_t second_terminal = 0;
    std::uint32_t second_code = 0;
    auto [claim1, settlement1] =
      enqueue_and_accept (1, 101, [&] (std::uint32_t, std::uint32_t) -> bool {
          ++first_calls;
          throw std::runtime_error ("failure callback threw");
      });
    auto [claim2, settlement2] =
      enqueue_and_accept (2, 102, [&] (std::uint32_t terminal_result, std::uint32_t failure_code) {
          ++second_calls;
          second_terminal = terminal_result;
          second_code = failure_code;
          return true;
      });

    ASSERT_EQ (claim1->outstanding (), 1u);
    ASSERT_EQ (claim2->outstanding (), 1u);

    const auto expected = messaging::request_failure_mapper_t{}
                            .target_failure_reply (framework_error_kind_t::unavailable)
                            .value ();
    EXPECT_EQ (dispatch.fail_pending_unavailable (owner), stateful::stateful_error_t::none);
    EXPECT_EQ (first_calls, 1);
    EXPECT_EQ (second_calls, 1);
    EXPECT_EQ (second_terminal, expected.terminal_result);
    EXPECT_EQ (second_code, expected.failure_code);
    EXPECT_EQ (claim1->outstanding (), 0u);
    EXPECT_EQ (claim2->outstanding (), 0u);
    EXPECT_FALSE (settlement1 ());
    EXPECT_FALSE (settlement2 ());
    EXPECT_EQ (dispatch.fail_pending_unavailable (owner), stateful::stateful_error_t::none);
}

} // namespace
} // namespace zlink::framework
