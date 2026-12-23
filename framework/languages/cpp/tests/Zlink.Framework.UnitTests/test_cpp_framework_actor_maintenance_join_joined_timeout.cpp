/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_access.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_location_store_fixtures.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/stateful_object_lane_test_access.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/host/app_internal.hpp"
#include "runtime/host/app_test_access.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_record_fields.hpp"
#include "runtime/locations/location_repository.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/spot_address_resolvers.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <variant>

namespace zlink::framework::detail
{
runtime::mesh_node_host_service_t *app_test_access_t::mesh_host (app_t &app)
{
    for (const auto &service : app._state->hosted_services) {
        if (auto *mesh = dynamic_cast<runtime::mesh_node_host_service_t *> (service.get ()))
            return mesh;
    }
    return nullptr;
}
} // namespace zlink::framework::detail

// Spot-Actor membership §4: Accepted means the membership is committed. The commit takes the
// operation from its registry, so exactly one side ends a Join: the deadline before the claim,
// the commit after it.
namespace zlink::framework::test::actor_maintenance_join
{
using namespace std::chrono_literals;

namespace
{
constexpr auto settle_budget = 15s;
constexpr auto distant_deadline = 10min;
constexpr auto short_deadline = 5s;
constexpr auto handler_deadline = 100ms;
constexpr auto registration_wait = 100ms;
constexpr auto forced_stop_deadline = 2s;

enum class path_t
{
    user_spot,
    entry_return
};
enum class point_t
{
    // The commit is reading the Actor authority; it has not taken the operation.
    before_claim,
    // The commit took the operation and has not written the membership.
    after_claim,
    // The membership is committed and OnJoinedActor is running.
    joined
};

struct join_gate_t
{
    fw::task_completion_source_t<void> entered;
    fw::task_completion_source_t<void> release;
    std::atomic<std::size_t> pending_operations{0};

    void open () { release.complete (fw::result_t<void>::success ()); }
    bool reached ()
    {
        const auto result = entered.task ().result_for (settle_budget);
        return result && *result;
    }
};

template <typename Ready> bool eventually (Ready ready)
{
    const auto limit = std::chrono::steady_clock::now () + settle_budget;
    while (!ready ()) {
        if (std::chrono::steady_clock::now () >= limit)
            return false;
        std::this_thread::sleep_for (1ms);
    }
    return true;
}

// One host with the Actor `member` and the User Spot `local`. An Entry return starts with the
// Actor already in `local`.
struct local_join_fixture_t
{
    local_join_fixture_t (path_t selected, std::chrono::milliseconds timeout) : path (selected)
    {
        evidence->join_timeout = distant_deadline;
        configure (host, evidence, first_rid, store,
                   std::make_shared<fw::runtime::in_memory_relocation_store_t> ());
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          host.app.add_zlink_framework ().configure_dispatch (),
          [failures = joined_failures] (const fw::message_dispatch_error_event_t &event) {
              if (event.reason == fw::dispatch_error_reason_t::handler_exception
                  && event.packet_name == "JoinSpot" && event.actor_id == actor_id)
                  ++*failures;
          });
        host.start ();
        if (!ready (host))
            return;
        services.emplace (host.app.advanced ().services ().build_provider ());
        const auto spot = services->get_required<fw::spot_manager_t> ()
                            .get_or_create (fw::spot_id_t (local_spot), room_type)
                            .async ()
                            .result ();
        const auto actor = services->get_required<fw::actor_manager_t> ()
                             .get_or_create (fw::actor_id_t (actor_id), actor_type)
                             .async ()
                             .result ();
        if (!spot || !actor)
            return;
        state = fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
                  .front ()
                  ->spot_state;
        native = state->native_node.lock ();
        if (!native)
            return;
        if (path == path_t::entry_return) {
            send_move (local_spot);
            if (!completed (1) || !eventually ([this] { return move_closed (); }))
                return;
            earlier_completions = 1;
        }
        evidence->join_timeout = timeout;
        started = true;
    }
    // The callbacks use this fixture, so the host stops before any member is destroyed.
    ~local_join_fixture_t ()
    {
        fail_membership_writes = false;
        gate->open ();
        host.app.request_stop ();
        if (host.thread.joinable ())
            host.thread.join ();
    }

    const char *target () const { return path == path_t::entry_return ? entry_target : local_spot; }

    bool move_closed () const { return !state->actor_transfer_coordinator->phase (move_key); }

    void send_move (const char *spot)
    {
        ASSERT_TRUE (services->get_required<fw::actor_client_t> ()
                       .send (fw::actor_id_t (actor_id), move_t{spot})
                       .async ()
                       .result ());
    }

    void enter_gate ()
    {
        gate->pending_operations = native->transport ().pending_operation_count ();
        gate->entered.complete (fw::result_t<void>::success ());
    }

    // Holds the next read of the Actor authority made while the move is in `phase` and the
    // registry has `pending` operations. The claim is what takes the Join out of the registry.
    void hold_read (fw::detail::actor_move_phase_t phase, std::size_t pending)
    {
        store->after_next_read (authority_row, [this, phase, pending] () -> fw::task_t<void> {
            if (state->actor_transfer_coordinator->phase (move_key) != phase
                || native->transport ().pending_operation_count () != pending) {
                hold_read (phase, pending);
                co_return;
            }
            enter_gate ();
            co_await gate->release.task ();
        });
    }

    void hold (point_t point)
    {
        if (point == point_t::joined)
            evidence->joined_view = [this] (fw::actor_id_t) -> fw::task_t<void> {
                enter_gate ();
                co_await gate->release.task ();
            };
        else
            hold_read (fw::detail::actor_move_phase_t::local,
                       point == point_t::before_claim ? 1 : 0);
    }

    // Runs `action` when the Join's next membership write reaches the provider. A throw is a
    // lost provider reply; otherwise the write is applied after `action` returns.
    void
    before_membership_write (std::function<fw::task_t<void> (fw::store_write_request_t)> action)
    {
        auto selected = std::make_shared<fw::store_write_request_t> ();
        store->before_next_write_when (
          [this, selected] (const fw::store_write_request_t &request) -> fw::task_t<bool> {
              const bool membership =
                std::ranges::any_of (request.mutations,
                                     [this] (const auto &mutation) {
                                         const auto *put = std::get_if<fw::store_put_t> (&mutation);
                                         return put && put->key.value == authority_row;
                                     })
                && state->actor_transfer_coordinator->phase (move_key)
                     == fw::detail::actor_move_phase_t::local;
              if (membership)
                  *selected = request;
              co_return membership;
          },
          [selected, action = std::move (action)] { return action (*selected); });
    }

    // Every later membership write loses its reply and is not applied.
    void reject_membership_writes ()
    {
        before_membership_write ([this] (fw::store_write_request_t) -> fw::task_t<void> {
            if (!fail_membership_writes)
                co_return;
            reject_membership_writes ();
            throw std::runtime_error ("Store connection was lost");
        });
    }

    // The Spot that the stored Actor authority names.
    std::string stored_spot () const
    {
        fw::runtime::provider_location_repository_t repository (*store);
        const auto read =
          repository.read_authority (fw::runtime::actor_authority_key (actor_id)).result ();
        const auto *stored =
          read ? std::get_if<fw::authority_snapshot_t> (&read.value ()) : nullptr;
        const auto member = stored
                              ? fw::runtime::decode_direct_actor_authority_payload (stored->payload)
                              : std::nullopt;
        return member ? member->current_spot_id : std::string{};
    }

    // Lets the held Join and the host end. Either the commit's result arrived once, or the forced
    // stop dropped it. A cancelled wait never becomes a result.
    void expect_commit_result_after_stop (bool committed)
    {
        gate->open ();
        host.app.request_stop ();
        if (host.thread.joinable ())
            host.thread.join ();
        std::lock_guard lock (evidence->mutex);
        if (evidence->completions.size () == earlier_completions) {
            EXPECT_TRUE (forced_stop) << "the Join reported no completion";
            return;
        }
        ASSERT_EQ (evidence->completions.size (), earlier_completions + 1);
        EXPECT_EQ (
          std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions.back ()),
          committed);
    }

    // Counts every later membership write and applies it.
    void count_membership_writes ()
    {
        before_membership_write ([this] (fw::store_write_request_t) -> fw::task_t<void> {
            ++membership_writes;
            count_membership_writes ();
            co_return;
        });
    }

    // This host's record of the Actor authority is the stored one.
    void expect_confirmed_authority ()
    {
        const auto read = services->get_required<fw::location_repository_t> ()
                            .read_authority (fw::runtime::actor_authority_key (actor_id))
                            .result ();
        ASSERT_TRUE (read);
        const auto *stored = std::get_if<fw::authority_snapshot_t> (&read.value ());
        ASSERT_NE (stored, nullptr);
        const auto object =
          native->objects ().find (fw::runtime::stateful::object_kind_t::actor, actor_id);
        ASSERT_TRUE (object);
        const auto confirmed =
          fw::runtime::stateful::stateful_object_runtime_test_access_t::confirmed_version (
            native->objects (), *object);
        ASSERT_TRUE (confirmed);
        EXPECT_EQ (*confirmed, stored->store_version);
    }

    // One expiry visit has a time budget, so visit until no registered operation is left.
    std::size_t expire_deadlines ()
    {
        std::size_t expired = 0;
        EXPECT_TRUE (eventually ([&] {
            expired += native->transport ()
                         .expire_requests (std::chrono::steady_clock::now () + 2 * distant_deadline)
                         .result ()
                         .value ();
            return native->transport ().pending_operation_count () == 0;
        }));
        return expired;
    }

    bool completed (std::size_t count)
    {
        std::unique_lock lock (evidence->mutex);
        return evidence->changed.wait_for (lock, settle_budget,
                                           [&] { return evidence->completions.size () >= count; });
    }

    // Exactly one completion followed the earlier ones.
    void expect_one_completion (std::optional<fw::framework_error_kind_t> failure)
    {
        ASSERT_TRUE (completed (earlier_completions + 1)) << "the Join reported no completion";
        std::lock_guard lock (evidence->mutex);
        ASSERT_EQ (evidence->completions.size (), earlier_completions + 1);
        const auto &completion = evidence->completions.back ();
        const auto *failed = std::get_if<fw::actor_join_failed_t> (&completion);
        if (failure) {
            ASSERT_NE (failed, nullptr) << "completion variant=" << completion.index ();
            EXPECT_EQ (failed->error_kind, *failure);
        } else {
            EXPECT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (completion))
              << "failed kind=" << (failed ? static_cast<int> (failed->error_kind) : -1);
        }
    }

    // The move is closed, the Actor answers, and the stored membership is where it belongs.
    void expect_actor_continues (bool moved)
    {
        ASSERT_TRUE (eventually ([this] { return move_closed (); }))
          << "the Join left its move open";
        const auto reply = services->get_required<fw::actor_client_t> ()
                             .request (fw::actor_id_t (actor_id), probe_t{7})
                             .timeout (settle_budget)
                             .async<probe_t> ()
                             .result ();
        ASSERT_TRUE (reply) << (reply ? "" : reply.error ()->what ());
        const auto spot = services->get_required<fw::actor_manager_t> ()
                            .find_spot (fw::actor_id_t (actor_id))
                            .result ();
        ASSERT_TRUE (spot);
        ASSERT_TRUE (spot.value ());
        const bool in_room = spot.value ()->spot_id () == local_spot;
        EXPECT_EQ (in_room, (path == path_t::user_spot) == moved);
    }

    void expect_stopped (std::optional<fw::task_t<fw::termination_result_t>> stopping = {})
    {
        if (!stopping)
            stopping.emplace (host.app.shutdown (settle_budget));
        const auto terminal = stopping->result ();
        ASSERT_TRUE (terminal);
        EXPECT_EQ (terminal.value ().outcome, fw::termination_outcome_t::stopped)
          << "reason=" << static_cast<int> (terminal.value ().reason);
    }

    // The Join is still held, so shutdown ends at its own deadline and does not wait for it.
    void expect_forced_stop ()
    {
        auto stopping = host.app.shutdown (forced_stop_deadline);
        const auto terminal = stopping.result_for (settle_budget);
        ASSERT_TRUE (terminal && *terminal) << "shutdown did not return";
        EXPECT_NE (terminal->value ().outcome, fw::termination_outcome_t::stopped);
        forced_stop = true;
    }

    const path_t path;
    std::shared_ptr<observations_t> evidence = std::make_shared<observations_t> ();
    std::shared_ptr<observed_location_store_t> store =
      std::make_shared<observed_location_store_t> ();
    std::shared_ptr<join_gate_t> gate = std::make_shared<join_gate_t> ();
    std::atomic_bool fail_membership_writes{true};
    std::atomic_int membership_writes{0};
    std::shared_ptr<std::atomic_int> joined_failures = std::make_shared<std::atomic_int> (0);
    const std::string authority_row = std::string ("authority\0actor\0", 16) + actor_id;
    const std::string move_key = std::string (actor_type) + ":" + actor_id;
    host_t host;
    std::optional<fw::service_provider_t> services;
    std::shared_ptr<fw::detail::spot_node_builder_state_t> state;
    std::shared_ptr<fw::runtime::host::mesh_node_t> native;
    std::size_t earlier_completions = 0;
    bool started = false;
    bool forced_stop = false;
};

std::string path_name (path_t path)
{
    return path == path_t::user_spot ? "UserSpot" : "EntryReturn";
}

using deadline_case_t = std::tuple<path_t, point_t, bool>;
class LocalJoinDeadline : public testing::TestWithParam<deadline_case_t>
{
};
class LocalJoinCommit : public testing::TestWithParam<path_t>
{
};

std::string deadline_case_name (const testing::TestParamInfo<deadline_case_t> &info)
{
    const auto point = std::get<1> (info.param);
    const char *name = point == point_t::before_claim  ? "BeforeClaim"
                       : point == point_t::after_claim ? "AfterClaim"
                                                       : "Joined";
    return path_name (std::get<0> (info.param)) + name
           + (std::get<2> (info.param) ? "Stopping" : "");
}

std::string commit_case_name (const testing::TestParamInfo<path_t> &info)
{
    return path_name (info.param);
}
} // namespace

INSTANTIATE_TEST_SUITE_P (
  ActorMaintenanceJoin,
  LocalJoinDeadline,
  testing::Combine (testing::Values (path_t::user_spot, path_t::entry_return),
                    testing::Values (point_t::before_claim, point_t::after_claim, point_t::joined),
                    testing::Bool ()),
  deadline_case_name);
INSTANTIATE_TEST_SUITE_P (ActorMaintenanceJoin,
                          LocalJoinCommit,
                          testing::Values (path_t::user_spot, path_t::entry_return),
                          commit_case_name);

TEST_P (LocalJoinDeadline, OneSideEndsTheJoin)
{
    const auto [path, point, stop] = GetParam ();
    local_join_fixture_t join (path, distant_deadline);
    ASSERT_TRUE (join.started);
    join.hold (point);
    join.send_move (join.target ());
    ASSERT_TRUE (join.gate->reached ());
    const bool claimed = point != point_t::before_claim;
    EXPECT_EQ (join.gate->pending_operations.load (), claimed ? 0u : 1u);
    EXPECT_EQ (join.expire_deadlines (), claimed ? 0u : 1u);
    std::optional<fw::task_t<fw::termination_result_t>> stopping;
    if (stop) {
        stopping.emplace (join.host.app.shutdown (settle_budget));
        ASSERT_TRUE (eventually ([&] { return join.state->host_draining (); }));
    }
    join.gate->open ();
    std::optional<fw::framework_error_kind_t> failure;
    if (!claimed)
        failure = fw::framework_error_kind_t::deadline_exceeded;
    join.expect_one_completion (failure);
    if (HasFatalFailure ())
        return;
    if (!stop) {
        join.expect_actor_continues (claimed);
        if (!claimed) {
            // The expired Join released its reservation: the same Join now commits.
            ++join.earlier_completions;
            failure.reset ();
            join.send_move (join.target ());
            join.expect_one_completion (failure);
            join.expect_actor_continues (true);
        }
    }
    join.expect_stopped (std::move (stopping));
    join.expect_one_completion (failure);
}

TEST_P (LocalJoinCommit, StopBeforeTheClaimKeepsAnAcceptedJoin)
{
    local_join_fixture_t join (GetParam (), distant_deadline);
    ASSERT_TRUE (join.started);
    join.hold (point_t::before_claim);
    join.send_move (join.target ());
    ASSERT_TRUE (join.gate->reached ());
    auto stopping = join.host.app.shutdown (settle_budget);
    ASSERT_TRUE (eventually ([&] { return join.state->host_draining (); }));
    join.gate->open ();
    join.expect_one_completion (std::nullopt);
    join.expect_stopped (std::move (stopping));
}

// The deadline passes while the source still reads the Actor authority, before the Join is
// registered.
TEST_P (LocalJoinCommit, DeadlineBeforeSubmissionReportsFailure)
{
    local_join_fixture_t join (GetParam (), short_deadline);
    ASSERT_TRUE (join.started);
    join.hold_read (fw::detail::actor_move_phase_t::source_reserved, 0);
    join.send_move (join.target ());
    ASSERT_TRUE (join.gate->reached ());
    join.expect_one_completion (fw::framework_error_kind_t::deadline_exceeded);
    if (HasFatalFailure ())
        return;
    join.gate->open ();
    join.expect_actor_continues (false);
    join.expect_stopped ();
    join.expect_one_completion (fw::framework_error_kind_t::deadline_exceeded);
}

// The lookup of the target Spot is still held when the Join deadline passes.
TEST (ActorMaintenanceJoin, LocalJoinDeadlineDuringTheTargetLookupReportsFailure)
{
    local_join_fixture_t join (path_t::user_spot, short_deadline);
    ASSERT_TRUE (join.started);
    join.services->get_required<fw::runtime::spot_address_resolver_t> ().invalidate_spot_address (
      local_spot);
    join.store->after_next_read (std::string ("authority\0spot\0", 15) + local_spot,
                                 [&join] () -> fw::task_t<void> {
                                     join.enter_gate ();
                                     co_await join.gate->release.task ();
                                 });
    join.send_move (join.target ());
    ASSERT_TRUE (join.gate->reached ());
    join.expect_one_completion (fw::framework_error_kind_t::deadline_exceeded);
    join.gate->open ();
    if (HasFatalFailure ())
        return;
    join.expect_actor_continues (false);
    join.expect_stopped ();
    join.expect_one_completion (fw::framework_error_kind_t::deadline_exceeded);
}

// A forced stop cancels the source's waits before the node is stopping. Here that happens while
// the Join is being submitted.
TEST_P (LocalJoinCommit, CancelledWaitIsNotTheJoinResult)
{
    using access_t = fw::runtime::host::public_host_runtime_test_access_t;
    local_join_fixture_t join (GetParam (), distant_deadline);
    ASSERT_TRUE (join.started);
    std::promise<void> dispatch;
    std::promise<void> deferred;
    auto deferred_at = deferred.get_future ();
    join.evidence->after_move_deferred = [&] {
        dispatch = access_t::hold_dispatch (*join.native);
        deferred.set_value ();
    };
    join.send_move (join.target ());
    ASSERT_EQ (deferred_at.wait_for (settle_budget), std::future_status::ready);
    const bool registered =
      eventually ([&] { return join.native->transport ().pending_operation_count () == 1; });
    fw::detail::spot_node_runtime_t (join.state).cancel_dispatch_waits ();
    EXPECT_FALSE (join.state->stopping.load ());
    dispatch.set_value ();
    ASSERT_TRUE (registered);
    EXPECT_TRUE (
      eventually ([&] { return join.native->transport ().pending_operation_count () == 0; }))
      << "the submitted Join did not end";
    // A result of the cancelled wait would reach the callback before the move closes.
    (void) eventually ([&] { return join.move_closed (); });
    std::lock_guard lock (join.evidence->mutex);
    ASSERT_LE (join.evidence->completions.size (), join.earlier_completions + 1);
    if (join.evidence->completions.size () > join.earlier_completions) {
        const auto *failed =
          std::get_if<fw::actor_join_failed_t> (&join.evidence->completions.back ());
        EXPECT_TRUE (!failed || failed->error_kind != fw::framework_error_kind_t::shutting_down)
          << "the cancelled wait was reported as the Join result";
    }
}

// The bound Session lookup fails before the Join is registered.
TEST_P (LocalJoinCommit, SessionLookupFailureIsTheJoinResult)
{
    local_join_fixture_t join (GetParam (), distant_deadline);
    ASSERT_TRUE (join.started);
    auto *mesh_host = fw::detail::app_test_access_t::mesh_host (join.host.app);
    ASSERT_NE (mesh_host, nullptr);
    const auto mesh = mesh_host->nodes ().front ();
    const auto generation =
      join.state->lane.run ([&] { return join.state->actor_generations.at (join.move_key); })
        .get ();
    const auto actor = fw::detail::actor_ref_access_t::make (
      fw::node_rid_t::from_string (first_rid), actor_type, actor_id, generation);
    const auto lookup =
      fw::result_t<std::optional<fw::detail::actor_bound_session_route_t>>::failure (
        fw::framework_error_kind_t::unavailable, "Session lookup failed");
    const auto deadline = std::chrono::steady_clock::now () + distant_deadline;
    if (join.path == path_t::user_spot) {
        const std::shared_ptr<fw::runtime::spot_address_resolver_t> resolver (
          std::shared_ptr<void>{},
          &join.services->get_required<fw::runtime::spot_address_resolver_t> ());
        EXPECT_FALSE (mesh
                        ->join_application_actor_to_spot (actor, fw::spot_id_t (local_spot),
                                                          resolver, zlink::message_t{}, deadline,
                                                          lookup)
                        .result ());
    } else {
        fw::mesh_node_descriptor_t target;
        target.rid = join.native->status ().routing_id ();
        EXPECT_FALSE (mesh
                        ->join_application_actor_to_entry_spot (
                          actor, fw::result_t<fw::mesh_node_descriptor_t>::success (target),
                          zlink::message_t{}, deadline, true, lookup)
                        .result ());
    }
    join.expect_one_completion (fw::framework_error_kind_t::unavailable);
    if (HasFatalFailure ())
        return;
    join.expect_actor_continues (false);
    join.expect_stopped ();
    join.expect_one_completion (fw::framework_error_kind_t::unavailable);
}

TEST_P (LocalJoinCommit, DeadlineAfterTheClaimStopsAnUnwrittenCommit)
{
    local_join_fixture_t join (GetParam (), short_deadline);
    ASSERT_TRUE (join.started);
    join.hold (point_t::after_claim);
    join.send_move (join.target ());
    ASSERT_TRUE (join.gate->reached ());
    // The Join deadline was fixed before this point, so it has passed at this instant.
    std::this_thread::sleep_until (std::chrono::steady_clock::now () + short_deadline);
    join.gate->open ();
    join.expect_one_completion (fw::framework_error_kind_t::deadline_exceeded);
    if (HasFatalFailure ())
        return;
    join.expect_actor_continues (false);
    join.expect_stopped ();
    join.expect_one_completion (fw::framework_error_kind_t::deadline_exceeded);
}

TEST_P (LocalJoinCommit, LostReplyOfAnAppliedWriteIsAccepted)
{
    local_join_fixture_t join (GetParam (), distant_deadline);
    ASSERT_TRUE (join.started);
    std::atomic_int lost{0};
    join.before_membership_write (
      [&join, &lost] (fw::store_write_request_t request) -> fw::task_t<void> {
          (void) co_await join.store->write (std::move (request));
          ++lost;
          throw std::runtime_error ("Store connection was lost");
      });
    join.send_move (join.target ());
    join.expect_one_completion (std::nullopt);
    if (HasFatalFailure ())
        return;
    EXPECT_EQ (lost.load (), 1);
    join.expect_actor_continues (true);
    join.expect_stopped ();
    join.expect_one_completion (std::nullopt);
}

// The reply is lost and the Join deadline passes before the outcome is read.
TEST_P (LocalJoinCommit, LostReplyPastTheDeadlineOfAnAppliedWriteIsAccepted)
{
    local_join_fixture_t join (GetParam (), short_deadline);
    ASSERT_TRUE (join.started);
    join.before_membership_write ([&join] (fw::store_write_request_t request) -> fw::task_t<void> {
        (void) co_await join.store->write (std::move (request));
        join.enter_gate ();
        co_await join.gate->release.task ();
        throw std::runtime_error ("Store connection was lost");
    });
    join.send_move (join.target ());
    ASSERT_TRUE (join.gate->reached ());
    // The Join deadline was fixed before this point, so it has passed at this instant.
    std::this_thread::sleep_until (std::chrono::steady_clock::now () + short_deadline);
    join.gate->open ();
    join.expect_one_completion (std::nullopt);
    if (HasFatalFailure ())
        return;
    join.expect_actor_continues (true);
    join.expect_confirmed_authority ();
    join.expect_stopped ();
    join.expect_one_completion (std::nullopt);
}

TEST_P (LocalJoinCommit, LostReplyPastTheDeadlineOfAnUnappliedWriteFails)
{
    local_join_fixture_t join (GetParam (), short_deadline);
    ASSERT_TRUE (join.started);
    join.before_membership_write ([&join] (fw::store_write_request_t) -> fw::task_t<void> {
        join.enter_gate ();
        co_await join.gate->release.task ();
        join.count_membership_writes ();
        throw std::runtime_error ("Store connection was lost");
    });
    join.send_move (join.target ());
    ASSERT_TRUE (join.gate->reached ());
    // The Join deadline was fixed before this point, so it has passed at this instant.
    std::this_thread::sleep_until (std::chrono::steady_clock::now () + short_deadline);
    join.gate->open ();
    join.expect_one_completion (fw::framework_error_kind_t::deadline_exceeded);
    if (HasFatalFailure ())
        return;
    EXPECT_EQ (join.membership_writes.load (), 0) << "an expired Join wrote again";
    join.expect_actor_continues (false);
    join.expect_stopped ();
    join.expect_one_completion (fw::framework_error_kind_t::deadline_exceeded);
}

// OnJoinedActor runs after the commit, so its failure is reported and the Join stays Accepted.
TEST_P (LocalJoinCommit, JoinedCallbackFailureKeepsAccepted)
{
    local_join_fixture_t join (GetParam (), distant_deadline);
    ASSERT_TRUE (join.started);
    join.evidence->joined_view = [] (fw::actor_id_t) {
        return fw::task_t<void> (fw::result_t<void>::failure (
          fw::framework_error_kind_t::internal_failure, "OnJoinedActor failed"));
    };
    join.send_move (join.target ());
    join.expect_one_completion (std::nullopt);
    if (HasFatalFailure ())
        return;
    join.evidence->joined_view = {};
    EXPECT_TRUE (eventually ([&] { return join.joined_failures->load () == 1; }))
      << "reported " << join.joined_failures->load ();
    if (join.path == path_t::user_spot) {
        std::unique_lock lock (join.evidence->mutex);
        EXPECT_TRUE (join.evidence->changed.wait_for (
          lock, settle_budget, [&] { return join.evidence->entry_left == 1; }))
          << "the source OnLeaveActor did not run";
    }
    join.expect_actor_continues (true);
    join.expect_stopped ();
    join.expect_one_completion (std::nullopt);
    EXPECT_EQ (join.joined_failures->load (), 1);
}

// The Join waits between its last deadline check and its registration. The registered operation
// still ends at the deadline that the call fixed.
TEST_P (LocalJoinCommit, WaitBeforeRegistrationKeepsTheDeadline)
{
    using access_t = fw::runtime::host::public_host_runtime_test_access_t;
    local_join_fixture_t join (GetParam (), distant_deadline);
    ASSERT_TRUE (join.started);
    join.hold (point_t::before_claim);
    std::promise<void> index;
    std::promise<std::chrono::steady_clock::time_point> deferred;
    auto deferred_at = deferred.get_future ();
    join.evidence->after_move_deferred = [&] {
        const auto now = std::chrono::steady_clock::now ();
        index = access_t::hold_actor_index (*join.native);
        deferred.set_value (now);
    };
    join.send_move (join.target ());
    ASSERT_EQ (deferred_at.wait_for (settle_budget), std::future_status::ready);
    const auto latest_deadline = deferred_at.get () + distant_deadline;
    const bool waits = eventually ([&] { return access_t::actor_index_waits (*join.native); });
    // Make the wait longer than the distance between defer() and the clock read after it.
    std::this_thread::sleep_until (std::chrono::steady_clock::now () + registration_wait);
    index.set_value ();
    ASSERT_TRUE (waits);
    ASSERT_TRUE (join.gate->reached ());
    EXPECT_TRUE (eventually ([&] {
        return join.native->transport ().expire_requests (latest_deadline).result ().value () == 1;
    }))
      << "the registered deadline is later than the one the call fixed";
    join.gate->open ();
    join.expect_one_completion (fw::framework_error_kind_t::deadline_exceeded);
    if (HasFatalFailure ())
        return;
    join.expect_actor_continues (false);
    join.expect_stopped ();
}

// Another write put the Actor in the same Spot under a different authority owner generation, so
// the conflicting record is not the one this Join wrote.
TEST_P (LocalJoinCommit, ConflictWithAnotherWriteToTheSameSpotFails)
{
    local_join_fixture_t join (GetParam (), distant_deadline);
    ASSERT_TRUE (join.started);
    std::atomic_bool replaced{false};
    join.before_membership_write (
      [&join, &replaced] (fw::store_write_request_t request) -> fw::task_t<void> {
          for (auto &mutation : request.mutations) {
              auto *put = std::get_if<fw::store_put_t> (&mutation);
              if (!put || put->key.value != join.authority_row)
                  continue;
              auto record = nlohmann::ordered_json::parse (
                reinterpret_cast<const char *> (put->bytes.data ()),
                reinterpret_cast<const char *> (put->bytes.data () + put->bytes.size ()));
              auto &generation =
                record.at (fw::runtime::location_record_fields::authorityOwnerGeneration);
              generation = std::to_string (std::stoull (generation.get<std::string> ()) + 1);
              const auto text = record.dump ();
              const auto bytes = std::as_bytes (std::span (text));
              put->bytes.assign (bytes.begin (), bytes.end ());
              replaced = true;
          }
          (void) co_await join.store->write (std::move (request));
          throw std::runtime_error ("Store connection was lost");
      });
    join.send_move (join.target ());
    join.expect_one_completion (fw::framework_error_kind_t::unavailable);
    EXPECT_TRUE (replaced.load ());
}

// The first read of the outcome fails too, so the resubmitted write meets its own first write.
TEST_P (LocalJoinCommit, ConflictWithItsOwnAppliedWriteIsAccepted)
{
    local_join_fixture_t join (GetParam (), distant_deadline);
    ASSERT_TRUE (join.started);
    const char *next = join.path == path_t::user_spot ? current_spot : local_spot;
    ASSERT_TRUE (join.services->get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (next), room_type)
                   .async ()
                   .result ());
    std::atomic_int failed_reads{0};
    join.before_membership_write (
      [&join, &failed_reads] (fw::store_write_request_t request) -> fw::task_t<void> {
          (void) co_await join.store->write (std::move (request));
          join.store->after_next_read (join.authority_row, [&failed_reads] {
              ++failed_reads;
              return fw::task_t<void> (fw::result_t<void>::failure (
                fw::framework_error_kind_t::unavailable, "Store connection was lost"));
          });
          join.count_membership_writes ();
          throw std::runtime_error ("Store connection was lost");
      });
    join.send_move (join.target ());
    join.expect_one_completion (std::nullopt);
    if (HasFatalFailure ())
        return;
    EXPECT_EQ (failed_reads.load (), 1);
    EXPECT_EQ (join.membership_writes.load (), 1) << "the write was not resubmitted once";
    join.expect_actor_continues (true);
    join.expect_confirmed_authority ();
    if (HasFatalFailure ())
        return;

    join.membership_writes = 0;
    ++join.earlier_completions;
    join.send_move (next);
    join.expect_one_completion (std::nullopt);
    if (HasFatalFailure ())
        return;
    ASSERT_TRUE (eventually ([&] { return join.move_closed (); }));
    EXPECT_EQ (join.membership_writes.load (), 1);
    join.expect_confirmed_authority ();
    join.expect_stopped ();
    join.expect_one_completion (std::nullopt);
}

// The handler keeps its turn until the deadline of the Join it deferred has passed.
TEST_P (LocalJoinCommit, DeadlineBeforeActivationReportsFailure)
{
    local_join_fixture_t join (GetParam (), handler_deadline);
    ASSERT_TRUE (join.started);
    join.count_membership_writes ();
    join.evidence->after_move_deferred = [] {
        std::this_thread::sleep_until (std::chrono::steady_clock::now () + handler_deadline);
    };
    join.send_move (join.target ());
    join.expect_one_completion (fw::framework_error_kind_t::deadline_exceeded);
    if (HasFatalFailure ())
        return;
    EXPECT_EQ (join.membership_writes.load (), 0);
    join.expect_actor_continues (false);
    join.expect_stopped ();
    join.expect_one_completion (fw::framework_error_kind_t::deadline_exceeded);
}

TEST (ActorMaintenanceJoin, EntryReturnWithoutATargetNodeReportsFailure)
{
    local_join_fixture_t join (path_t::entry_return, distant_deadline);
    ASSERT_TRUE (join.started);
    ASSERT_TRUE (set_published_placement_weight (*join.services, 0));
    join.send_move (join.target ());
    join.expect_one_completion (fw::framework_error_kind_t::unavailable);
    if (HasFatalFailure ())
        return;
    join.expect_actor_continues (false);
    join.expect_stopped ();
    join.expect_one_completion (fw::framework_error_kind_t::unavailable);
}

TEST_P (LocalJoinCommit, WriteThatWasNeverAppliedFails)
{
    local_join_fixture_t join (GetParam (), distant_deadline);
    ASSERT_TRUE (join.started);
    join.reject_membership_writes ();
    join.send_move (join.target ());
    join.expect_one_completion (fw::framework_error_kind_t::unavailable);
    if (HasFatalFailure ())
        return;
    join.fail_membership_writes = false;
    join.expect_actor_continues (false);
    join.expect_stopped ();
    join.expect_one_completion (fw::framework_error_kind_t::unavailable);
}

// The registry deadline cannot end a claimed Join. The failure of its Store call does.
TEST_P (LocalJoinCommit, FailedStoreCallEndsAClaimedJoin)
{
    local_join_fixture_t join (GetParam (), distant_deadline);
    ASSERT_TRUE (join.started);
    join.before_membership_write ([&join] (fw::store_write_request_t) -> fw::task_t<void> {
        join.enter_gate ();
        co_await join.gate->release.task ();
        join.reject_membership_writes ();
        throw std::runtime_error ("Store call failed");
    });
    join.send_move (join.target ());
    ASSERT_TRUE (join.gate->reached ());
    EXPECT_EQ (join.expire_deadlines (), 0u);
    {
        std::lock_guard lock (join.evidence->mutex);
        EXPECT_EQ (join.evidence->completions.size (), join.earlier_completions);
    }
    join.gate->open ();
    join.expect_one_completion (fw::framework_error_kind_t::unavailable);
    if (HasFatalFailure ())
        return;
    join.fail_membership_writes = false;
    join.expect_actor_continues (false);
    join.expect_stopped ();
    join.expect_one_completion (fw::framework_error_kind_t::unavailable);
}

TEST_P (LocalJoinCommit, UnfinishedStoreWriteDoesNotHoldAForcedStop)
{
    local_join_fixture_t join (GetParam (), distant_deadline);
    ASSERT_TRUE (join.started);
    join.before_membership_write ([&join] (fw::store_write_request_t) -> fw::task_t<void> {
        join.enter_gate ();
        co_await join.gate->release.task ();
    });
    const auto source = join.stored_spot ();
    join.send_move (join.target ());
    ASSERT_TRUE (join.gate->reached ());
    join.expect_forced_stop ();
    // The write did not reach the Store before the stop ended its call.
    EXPECT_EQ (join.stored_spot (), source);
    join.expect_commit_result_after_stop (false);
}

TEST_P (LocalJoinCommit, UnfinishedJoinedCallbackDoesNotHoldAForcedStop)
{
    local_join_fixture_t join (GetParam (), distant_deadline);
    ASSERT_TRUE (join.started);
    join.hold (point_t::joined);
    const auto source = join.stored_spot ();
    join.send_move (join.target ());
    ASSERT_TRUE (join.gate->reached ());
    const auto committed = join.stored_spot ();
    EXPECT_NE (committed, source);
    EXPECT_EQ (committed == local_spot, join.path == path_t::user_spot);
    join.expect_forced_stop ();
    EXPECT_EQ (join.stored_spot (), committed);
    join.expect_commit_result_after_stop (true);
}

// A Join to another node already ends with its commit; its result stays the same.
TEST (ActorMaintenanceJoin, RemoteJoinedCallbackPastJoinDeadlineIsAccepted)
{
    auto evidence = std::make_shared<observations_t> ();
    evidence->join_timeout = short_deadline;
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto gate = std::make_shared<join_gate_t> ();
    evidence->joined_view = [gate] (fw::actor_id_t) -> fw::task_t<void> {
        gate->entered.complete (fw::result_t<void>::success ());
        co_await gate->release.task ();
    };
    host_t source, target;
    struct open_gate_t
    {
        std::shared_ptr<join_gate_t> gate;
        ~open_gate_t () { gate->open (); }
    } open_gate{gate};
    configure (source, evidence, first_rid, store, relocations);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    auto &client = services.get_required<fw::actor_client_t> ();
    ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    configure (target, evidence, second_rid, store, relocations);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
    ASSERT_TRUE (set_published_placement_weight (services, 0, &target_services));
    ASSERT_TRUE (target_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                   .async ()
                   .result ());
    ASSERT_TRUE (client.send (fw::actor_id_t (actor_id), move_t{local_spot}).async ().result ());
    ASSERT_TRUE (gate->reached ());
    std::this_thread::sleep_until (std::chrono::steady_clock::now () + short_deadline);
    gate->open ();
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (evidence->changed.wait_for (lock, settle_budget,
                                                 [&] { return !evidence->completions.empty (); }));
        EXPECT_TRUE (
          std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions.front ()));
    }
    EXPECT_TRUE (client.request (fw::actor_id_t (actor_id), probe_t{7})
                   .timeout (settle_budget)
                   .async<probe_t> ()
                   .result ());
    for (auto *stopping : {&target, &source}) {
        const auto terminal = stopping->app.shutdown (settle_budget).result ();
        ASSERT_TRUE (terminal);
        EXPECT_EQ (terminal.value ().outcome, fw::termination_outcome_t::stopped);
    }
    EXPECT_EQ (evidence->completions.size (), 1u);
}
} // namespace zlink::framework::test::actor_maintenance_join
