/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/location_runtime_outage_fixture.hpp"
#include "../support/stateful_object_runtime_test_access.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/framework.hpp>

#include <atomic>
#include <chrono>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
namespace rt = fw::runtime;
using namespace std::chrono_literals;

std::string actor_provider_authority_key (std::string_view id)
{
    std::string key;
    key.reserve (16 + id.size ());
    key.append ("authority\0actor\0", 16);
    key.append (id);
    return key;
}

class gated_location_store_t final : public fw::location_store_t
{
  public:
    explicit gated_location_store_t (std::shared_ptr<rt::in_memory_location_store_t> inner) :
        _inner (std::move (inner))
    {
    }

    std::atomic_bool unavailable = false;

    void hold_read (std::string key, std::function<bool ()> predicate = {})
    {
        std::lock_guard lock (_mutex);
        _hold_read_key = std::move (key);
        _hold_read_predicate = std::move (predicate);
        _read_entered = fw::task_completion_source_t<void> ();
        _read_release = fw::task_completion_source_t<void> ();
    }

    fw::task_t<void> read_entered ()
    {
        std::lock_guard lock (_mutex);
        return _read_entered.task ();
    }

    void release_read ()
    {
        std::lock_guard lock (_mutex);
        _read_release.complete (fw::result_t<void>::success ());
    }

    void hold_scan (std::function<bool ()> predicate = {})
    {
        std::lock_guard lock (_mutex);
        _hold_scan = true;
        _hold_scan_predicate = std::move (predicate);
        _scan_entered = fw::task_completion_source_t<void> ();
        _scan_release = fw::task_completion_source_t<void> ();
    }

    fw::task_t<void> scan_entered ()
    {
        std::lock_guard lock (_mutex);
        return _scan_entered.task ();
    }

    void release_scan ()
    {
        std::lock_guard lock (_mutex);
        _scan_release.complete (fw::result_t<void>::success ());
    }

    void release_all ()
    {
        unavailable = false;
        release_read ();
        release_scan ();
    }

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        std::optional<fw::task_t<void>> wait_release;
        {
            std::lock_guard lock (_mutex);
            if (_hold_read_key && key.value == *_hold_read_key
                && (!_hold_read_predicate || _hold_read_predicate ())) {
                _hold_read_key.reset ();
                _hold_read_predicate = {};
                _read_entered.complete (fw::result_t<void>::success ());
                wait_release = _read_release.task ();
            }
        }
        if (wait_release)
            co_await std::move (*wait_release);
        if (unavailable.load ())
            co_return co_await fw::task_t<fw::store_read_result_t> (
              fw::result_t<fw::store_read_result_t>::failure (
                fw::framework_error_kind_t::unavailable, "injected store failure"));
        co_return co_await _inner->read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        if (unavailable.load ())
            co_return co_await fw::task_t<fw::store_write_result_t> (
              fw::result_t<fw::store_write_result_t>::failure (
                fw::framework_error_kind_t::unavailable, "injected store failure"));
        co_return co_await _inner->write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        std::optional<fw::task_t<void>> wait_release;
        {
            std::lock_guard lock (_mutex);
            if (_hold_scan && (!_hold_scan_predicate || _hold_scan_predicate ())) {
                _hold_scan = false;
                _hold_scan_predicate = {};
                _scan_entered.complete (fw::result_t<void>::success ());
                wait_release = _scan_release.task ();
            }
        }
        if (wait_release)
            co_await std::move (*wait_release);
        if (unavailable.load ())
            co_return co_await fw::task_t<fw::store_scan_result_t> (
              fw::result_t<fw::store_scan_result_t>::failure (
                fw::framework_error_kind_t::unavailable, "injected store failure"));
        co_return co_await _inner->scan (std::move (request));
    }

  private:
    std::shared_ptr<rt::in_memory_location_store_t> _inner;
    std::mutex _mutex;
    std::optional<std::string> _hold_read_key;
    std::function<bool ()> _hold_read_predicate;
    fw::task_completion_source_t<void> _read_entered;
    fw::task_completion_source_t<void> _read_release;
    bool _hold_scan = false;
    std::function<bool ()> _hold_scan_predicate;
    fw::task_completion_source_t<void> _scan_entered;
    fw::task_completion_source_t<void> _scan_release;
};

class RelocationDiscardedObjectTest : public testing::Test
{
  protected:
    std::shared_ptr<observations_t> source_evidence = std::make_shared<observations_t> ();
    std::shared_ptr<observations_t> target_evidence = std::make_shared<observations_t> ();
    fw::location_reclaim_test_access_t store_clock;
    std::shared_ptr<rt::in_memory_location_store_t> raw_store =
      std::make_shared<rt::in_memory_location_store_t> ();
    std::shared_ptr<gated_location_store_t> source_store =
      std::make_shared<gated_location_store_t> (raw_store);
    rt::provider_location_repository_t repository{*raw_store};
    host_t source;
    host_t target;

    void SetUp () override { store_clock.bind (*raw_store); }

    void TearDown () override { source_store->release_all (); }

    void start_cluster_with_actors_on_source (const std::vector<std::string> &ids,
                                              bool with_spot = false)
    {
        const bool create_spot = with_spot || ids.empty ();
        // Start source first and create actors while source is the sole server.
        configure (source, source_evidence, first_rid, source_store, source_follow_duration, 0,
                   create_spot, entry_kind_t::member, std::nullopt, std::chrono::hours (1));
        source.start ();
        ASSERT_TRUE (ready_with_manual_lease_renewal (source));

        auto source_services = source.app.advanced ().services ().build_provider ();
        if (create_spot) {
            ASSERT_TRUE (source_services.get_required<fw::spot_manager_t> ()
                           .get_or_create (fw::spot_id_t (local_spot), room_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ());
        }
        auto &actors = source_services.get_required<fw::actor_manager_t> ();
        for (const auto &id : ids) {
            ASSERT_TRUE (actors.get_or_create (fw::actor_id_t (id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ());
        }

        configure (target, target_evidence, second_rid, raw_store, source_follow_duration, 0,
                   create_spot, entry_kind_t::member, std::nullopt, std::chrono::hours (1));
        target.start ();
        ASSERT_TRUE (ready_with_manual_lease_renewal (target));

        ASSERT_TRUE (
          peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
        auto target_services = target.app.advanced ().services ().build_provider ();
        ASSERT_TRUE (
          peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
    }

    void start_cluster_with_actor_on_source ()
    {
        start_cluster_with_actors_on_source ({std::string (actor_id)});
    }

    std::function<bool ()> while_source_relocating (fw::service_provider_t &source_services)
    {
        auto &runtime = source_services.get_required<fw::framework_runtime_t> ();
        return [&runtime] {
            return runtime.status ().state == fw::framework_runtime_state_t::relocating;
        };
    }

    void trigger_solo_isolation_discard_with_valid_lease (
      fw::service_provider_t &source_services,
      rt::location_runtime_t &location,
      std::atomic<std::chrono::steady_clock::rep> &mono_ticks,
      const fw::location_owner_token_t &owner_before,
      std::size_t expected_remaining_local_actors = 0,
      bool expect_spot_discard = false)
    {
        source_store->unavailable = true;
        target.app.request_stop ();
        if (target.thread.joinable ())
            target.thread.join ();

        ASSERT_TRUE (rt::eventually ([&] {
            return !peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (),
                                second_rid, 1);
        }));

        for (int step = 0; step < 4; ++step) {
            const auto next = std::chrono::steady_clock::time_point (
                                std::chrono::steady_clock::duration (mono_ticks.load ()))
                              + 2h;
            mono_ticks.store (next.time_since_epoch ().count ());
            rt::lease_access::heartbeat (location, next);
            rt::lease_access::decide (location);
            const auto spot =
              fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
            if (spot && spot->local_actor_count () == expected_remaining_local_actors
                && (!expect_spot_discard || spot->active_user_spot_count () == 0))
                break;
        }

        ASSERT_TRUE (rt::eventually ([&] {
            const auto spot =
              fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
            return spot && spot->local_actor_count () == expected_remaining_local_actors
                   && (!expect_spot_discard || spot->active_user_spot_count () == 0);
        }));

        // Store recovers while store_clock is frozen -> renewal succeeds with the same lease token.
        source_store->unavailable = false;
        const auto recover_now = std::chrono::steady_clock::time_point (
          std::chrono::steady_clock::duration (mono_ticks.load ()));
        rt::lease_access::heartbeat (location, recover_now);
        const auto owner_after = location.current_owner_token ();
        ASSERT_TRUE (owner_after.has_value ());
        EXPECT_EQ (owner_before.owner_id, owner_after->owner_id);
        EXPECT_EQ (owner_before.lease_generation, owner_after->lease_generation);
        EXPECT_TRUE (location.owner_lease_usable ());
    }
};

// ZL-252 Case 3 (control): app destroy succeeding in Closing CAS still exits as Relocated/None.
TEST_F (RelocationDiscardedObjectTest, Case3ControlAppDestroyClosingCasReturnsRelocatedNone)
{
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actor_on_source ());
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto &actors = source_services.get_required<fw::actor_manager_t> ();
    auto found = actors.find (fw::actor_id_t (actor_id)).result ();
    ASSERT_TRUE (found && found.value ().has_value ());

    source_store->hold_read (actor_provider_authority_key (actor_id),
                             while_source_relocating (source_services));
    auto relocating = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    ASSERT_TRUE (source_store->read_entered ().result_for (wait_budget));

    auto destroyed = actors.destroy (found.value ().value ()).result ();
    ASSERT_TRUE (destroyed && destroyed.value ());

    source_store->release_read ();
    auto result = relocating.result_for (wait_budget);
    ASSERT_TRUE (result && *result);
    const auto host_state =
      source_services.get_required<fw::framework_runtime_t> ().status ().state;

    EXPECT_EQ (result->value ().outcome, fw::relocation_outcome_t::relocated);
    EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::none);
    EXPECT_EQ (host_state, fw::framework_runtime_state_t::relocated);
}

// ZL-252 Case 1: actor discarded by owner lease loss during relocation must return
// Blocked/RelocationFailed and transition host to Error (Host relocation §13 expired-owner row).
TEST_F (RelocationDiscardedObjectTest,
        Case1OwnerLeaseLossDiscardMustReturnBlockedRelocationFailedAndError)
{
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actor_on_source ());
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto &location = source_services.get_required<rt::location_runtime_t> ();

    source_store->hold_read (actor_provider_authority_key (actor_id),
                             while_source_relocating (source_services));
    auto relocating = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    ASSERT_TRUE (source_store->read_entered ().result_for (wait_budget));

    const auto owner = location.current_owner_token ();
    ASSERT_TRUE (owner.has_value ());
    ASSERT_TRUE (repository.release_owner_lease (*owner).result ());
    rt::lease_access::heartbeat (location, std::chrono::steady_clock::now ());

    ASSERT_TRUE (rt::eventually ([&] {
        const auto spot =
          fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
        return spot && spot->local_actor_count () == 0;
    }));

    source_store->release_read ();
    auto result = relocating.result_for (wait_budget);
    ASSERT_TRUE (result && *result);
    const auto host_state =
      source_services.get_required<fw::framework_runtime_t> ().status ().state;

    EXPECT_EQ (result->value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::relocation_failed);
    EXPECT_EQ (host_state, fw::framework_runtime_state_t::error);
}

// ZL-252 Case 2: actor discarded by solo isolation (Location runtime §5.1 Rule 3) while owner lease
// remains valid and no unit was committed returns Blocked/RelocationFailed and Serving.
TEST_F (RelocationDiscardedObjectTest,
        Case2SoloIsolationRule3DiscardWithValidLeaseReturnsBlockedRelocationFailedAndServing)
{
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actor_on_source ());
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto &location = source_services.get_required<rt::location_runtime_t> ();
    const auto owner_before = location.current_owner_token ();
    ASSERT_TRUE (owner_before.has_value ());

    std::atomic<std::chrono::steady_clock::rep> mono_ticks{
      std::chrono::steady_clock::now ().time_since_epoch ().count ()};
    rt::lease_access::clock (location, [&] {
        return std::chrono::steady_clock::time_point (
          std::chrono::steady_clock::duration (mono_ticks.load ()));
    });
    rt::lease_access::heartbeat (location,
                                 std::chrono::steady_clock::time_point (
                                   std::chrono::steady_clock::duration (mono_ticks.load ())));

    source_store->hold_read (actor_provider_authority_key (actor_id),
                             while_source_relocating (source_services));
    auto relocating =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 5min});
    ASSERT_TRUE (source_store->read_entered ().result_for (wait_budget));

    ASSERT_NO_FATAL_FAILURE (trigger_solo_isolation_discard_with_valid_lease (
      source_services, location, mono_ticks, *owner_before));

    source_store->release_read ();
    auto result = relocating.result_for (wait_budget);
    ASSERT_TRUE (result && *result);
    const auto host_state =
      source_services.get_required<fw::framework_runtime_t> ().status ().state;

    EXPECT_EQ (result->value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::relocation_failed);
    EXPECT_EQ (host_state, fw::framework_runtime_state_t::serving);
}

// ZL-252 Case 3b: after a first actor commits to target, a second actor discarded with a valid
// owner lease must still transition the source host to Error.
TEST_F (RelocationDiscardedObjectTest,
        Case3bCommittedUnitThenSecondActorDiscardedWithValidLeaseReturnsError)
{
    const std::string first_actor = "actor-1";
    const std::string second_actor = "actor-2";
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actors_on_source ({first_actor, second_actor}));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto &location = source_services.get_required<rt::location_runtime_t> ();
    const auto owner_before = location.current_owner_token ();
    ASSERT_TRUE (owner_before.has_value ());

    std::atomic<std::chrono::steady_clock::rep> mono_ticks{
      std::chrono::steady_clock::now ().time_since_epoch ().count ()};
    rt::lease_access::clock (location, [&] {
        return std::chrono::steady_clock::time_point (
          std::chrono::steady_clock::duration (mono_ticks.load ()));
    });
    rt::lease_access::heartbeat (location,
                                 std::chrono::steady_clock::time_point (
                                   std::chrono::steady_clock::duration (mono_ticks.load ())));

    source_store->hold_read (actor_provider_authority_key (second_actor),
                             while_source_relocating (source_services));
    auto relocating =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 5min});
    ASSERT_TRUE (source_store->read_entered ().result_for (wait_budget));

    ASSERT_NO_FATAL_FAILURE (trigger_solo_isolation_discard_with_valid_lease (
      source_services, location, mono_ticks, *owner_before));

    source_store->release_read ();
    auto result = relocating.result_for (wait_budget);
    ASSERT_TRUE (result && *result);
    const auto host_state =
      source_services.get_required<fw::framework_runtime_t> ().status ().state;

    EXPECT_EQ (result->value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::relocation_failed);
    EXPECT_EQ (host_state, fw::framework_runtime_state_t::error);
}

// ZL-252 Case 4: an actor discarded before another actor removes its authority still follows
// the discard row (Blocked/RelocationFailed, Serving when lease stays valid).
TEST_F (RelocationDiscardedObjectTest, Case4DiscardedBeforeAuthorityDeletedByOtherFollowsDiscardRow)
{
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actor_on_source ());
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto &location = source_services.get_required<rt::location_runtime_t> ();
    const auto owner_before = location.current_owner_token ();
    ASSERT_TRUE (owner_before.has_value ());

    std::atomic<std::chrono::steady_clock::rep> mono_ticks{
      std::chrono::steady_clock::now ().time_since_epoch ().count ()};
    rt::lease_access::clock (location, [&] {
        return std::chrono::steady_clock::time_point (
          std::chrono::steady_clock::duration (mono_ticks.load ()));
    });
    rt::lease_access::heartbeat (location,
                                 std::chrono::steady_clock::time_point (
                                   std::chrono::steady_clock::duration (mono_ticks.load ())));

    source_store->hold_read (actor_provider_authority_key (actor_id),
                             while_source_relocating (source_services));
    auto relocating =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 5min});
    ASSERT_TRUE (source_store->read_entered ().result_for (wait_budget));

    ASSERT_NO_FATAL_FAILURE (trigger_solo_isolation_discard_with_valid_lease (
      source_services, location, mono_ticks, *owner_before));

    // Remove the authority directly in the store before relocation resumes.
    fw::store_write_request_t remove_authority;
    remove_authority.mutations.push_back (
      fw::store_delete_t{fw::store_key_t{actor_provider_authority_key (actor_id)}});
    ASSERT_TRUE (raw_store->write (std::move (remove_authority)).result ());

    source_store->release_read ();
    auto result = relocating.result_for (wait_budget);
    ASSERT_TRUE (result && *result);
    const auto host_state =
      source_services.get_required<fw::framework_runtime_t> ().status ().state;

    EXPECT_EQ (result->value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::relocation_failed);
    EXPECT_EQ (host_state, fw::framework_runtime_state_t::serving);
}

// ZL-252 Case 5: a discarded actor is not resurrected after rollback to Serving and can be
// recreated cleanly as a new incarnation.
TEST_F (RelocationDiscardedObjectTest, Case5DiscardedActorIsNotResurrectedAfterServingRollback)
{
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actor_on_source ());
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto &location = source_services.get_required<rt::location_runtime_t> ();
    const auto owner_before = location.current_owner_token ();
    ASSERT_TRUE (owner_before.has_value ());

    std::atomic<std::chrono::steady_clock::rep> mono_ticks{
      std::chrono::steady_clock::now ().time_since_epoch ().count ()};
    rt::lease_access::clock (location, [&] {
        return std::chrono::steady_clock::time_point (
          std::chrono::steady_clock::duration (mono_ticks.load ()));
    });
    rt::lease_access::heartbeat (location,
                                 std::chrono::steady_clock::time_point (
                                   std::chrono::steady_clock::duration (mono_ticks.load ())));

    source_store->hold_read (actor_provider_authority_key (actor_id),
                             while_source_relocating (source_services));
    auto relocating =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 5min});
    ASSERT_TRUE (source_store->read_entered ().result_for (wait_budget));

    ASSERT_NO_FATAL_FAILURE (trigger_solo_isolation_discard_with_valid_lease (
      source_services, location, mono_ticks, *owner_before));

    source_store->release_read ();
    auto result = relocating.result_for (wait_budget);
    ASSERT_TRUE (result && *result);
    ASSERT_EQ (result->value ().outcome, fw::relocation_outcome_t::blocked);
    ASSERT_EQ (result->value ().reason, fw::relocation_reason_t::relocation_failed);
    ASSERT_EQ (source_services.get_required<fw::framework_runtime_t> ().status ().state,
               fw::framework_runtime_state_t::serving);

    // Discarded actor must remain absent locally (not resurrected).
    const auto spot =
      fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (spot);
    EXPECT_EQ (spot->local_actor_count (), 0u);
    // Local discard precedes repository cleanup after Store recovery (Location runtime §5.1).
    ASSERT_TRUE (rt::eventually ([&] {
        const auto record =
          raw_store->read (fw::store_key_t{actor_provider_authority_key (actor_id)}).result ();
        return record && std::holds_alternative<fw::store_missing_t> (record.value ());
    }));
    const auto old_resolved = source_services.get_required<fw::actor_manager_t> ()
                                .find (fw::actor_id_t (actor_id))
                                .result ();
    ASSERT_TRUE (old_resolved);
    EXPECT_FALSE (old_resolved.value ().has_value ());
}

// ZL-252 Case 6: actor discarded while relocation is waiting before inventory re-collection must
// not be lost when inventory is re-collected as empty; relocation must end Blocked/RelocationFailed
// and Error.
TEST_F (RelocationDiscardedObjectTest,
        Case6DiscardedBeforeInventoryRecollectionReturnsBlockedRelocationFailed)
{
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actor_on_source ());
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto &location = source_services.get_required<rt::location_runtime_t> ();
    const auto spot =
      fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (spot);

    // Pause the post-seal preflight scan after relocation discard tracking has begun.
    source_store->hold_scan ([&] { return spot->relocation_discard_tracking_active (); });

    auto relocating =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 5min});
    ASSERT_TRUE (source_store->scan_entered ().result_for (wait_budget));

    // Stop target while post-seal scan is held so post-seal preflight sees target_unavailable,
    // releases seals, and loops to re-collect inventory after preflight wait.
    target.app.request_stop ();
    if (target.thread.joinable ())
        target.thread.join ();
    ASSERT_TRUE (rt::eventually ([&] {
        return !peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid,
                            1);
    }));
    // Lose owner lease while post-seal scan is paused so the standalone actor is discarded
    // before post-seal completes and before inventory can be re-collected.
    const auto owner = location.current_owner_token ();
    ASSERT_TRUE (owner.has_value ());
    ASSERT_TRUE (repository.release_owner_lease (*owner).result ());
    rt::lease_access::heartbeat (location, std::chrono::steady_clock::now ());

    ASSERT_TRUE (rt::eventually ([&] { return spot->local_actor_count () == 0; }));
    source_store->release_scan ();

    auto result = relocating.result_for (wait_budget);
    ASSERT_TRUE (result && *result);
    const auto host_state =
      source_services.get_required<fw::framework_runtime_t> ().status ().state;

    EXPECT_EQ (result->value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::relocation_failed);
    EXPECT_EQ (host_state, fw::framework_runtime_state_t::error);
}

TEST_F (RelocationDiscardedObjectTest, SpotDiscardedBeforeInventoryRecollectionFailsRelocation)
{
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actors_on_source ({}));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto &location = source_services.get_required<rt::location_runtime_t> ();
    const auto spot =
      fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (spot);

    // Pause the post-seal preflight scan after relocation discard tracking has begun.
    source_store->hold_scan ([&] { return spot->relocation_discard_tracking_active (); });

    auto relocating =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 5min});
    ASSERT_TRUE (source_store->scan_entered ().result_for (wait_budget));

    // Stop target while post-seal scan is held so post-seal preflight sees target_unavailable,
    // releases seals, and loops to re-collect inventory after preflight wait.
    target.app.request_stop ();
    if (target.thread.joinable ())
        target.thread.join ();
    ASSERT_TRUE (rt::eventually ([&] {
        return !peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid,
                            1);
    }));
    // Lose owner lease while post-seal scan is paused so the Spot is discarded
    // before post-seal completes and before inventory can be re-collected.
    const auto owner = location.current_owner_token ();
    ASSERT_TRUE (owner.has_value ());
    ASSERT_TRUE (repository.release_owner_lease (*owner).result ());
    rt::lease_access::heartbeat (location, std::chrono::steady_clock::now ());

    ASSERT_TRUE (rt::eventually ([&] { return spot->active_user_spot_count () == 0; }));
    source_store->release_scan ();

    auto result = relocating.result_for (wait_budget);
    ASSERT_TRUE (result && *result);
    const auto host_state =
      source_services.get_required<fw::framework_runtime_t> ().status ().state;

    EXPECT_EQ (result->value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::relocation_failed);
    EXPECT_EQ (host_state, fw::framework_runtime_state_t::error);
}

TEST_F (RelocationDiscardedObjectTest,
        SpotDiscardedDuringAuthorityReadWithValidLeaseFailsRelocation)
{
    auto gate = source_evidence->ordinary_spot = std::make_shared<ordinary_spot_observation_t> ();
    struct release_t
    {
        std::shared_ptr<ordinary_spot_observation_t> gate;
        ~release_t () { gate->release.complete (fw::result_t<void>::success ()); }
    } release{gate};
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actors_on_source ({}));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto &location = source_services.get_required<rt::location_runtime_t> ();
    const auto owner_before = location.current_owner_token ();
    ASSERT_TRUE (owner_before.has_value ());

    std::atomic<std::chrono::steady_clock::rep> mono_ticks{
      std::chrono::steady_clock::now ().time_since_epoch ().count ()};
    rt::lease_access::clock (location, [&] {
        return std::chrono::steady_clock::time_point (
          std::chrono::steady_clock::duration (mono_ticks.load ()));
    });
    rt::lease_access::heartbeat (location,
                                 std::chrono::steady_clock::time_point (
                                   std::chrono::steady_clock::duration (mono_ticks.load ())));

    auto relocating =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 5min});
    ASSERT_TRUE (rt::eventually (while_source_relocating (source_services)));
    auto client = source.app.advanced ().zlink ().route_client (
      source_services.get_required<fw::serializer_registry_t> ());
    auto sent =
      client.send_to_spot (fw::spot_id_t (local_spot), ready_t{}).async ().result_for (wait_budget);
    ASSERT_TRUE (sent && *sent);
    ASSERT_TRUE (gate->entered.task ().result_for (wait_budget));
    source_store->hold_read (std::string ("authority\0spot\0", 15) + local_spot,
                             while_source_relocating (source_services));
    gate->release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (source_store->read_entered ().result_for (wait_budget));

    ASSERT_NO_FATAL_FAILURE (trigger_solo_isolation_discard_with_valid_lease (
      source_services, location, mono_ticks, *owner_before, 0, true));

    source_store->release_read ();
    auto result = relocating.result_for (wait_budget);
    ASSERT_TRUE (result && *result);
    const auto host_state =
      source_services.get_required<fw::framework_runtime_t> ().status ().state;

    EXPECT_EQ (result->value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::relocation_failed);
    EXPECT_EQ (host_state, fw::framework_runtime_state_t::serving);
}

TEST_F (RelocationDiscardedObjectTest, SpotDiscardedAfterActorCommitBlocksSettlement)
{
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actors_on_source ({std::string (actor_id)}, true));
    auto services = source.app.advanced ().services ().build_provider ();
    auto node = fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (node);
    const auto state =
      fw::detail::mesh_node_runtime_t::registrations (source.app.advanced ().zlink ())
        .front ()
        ->spot_state;
    const auto queue = state->lane
                         .run ([&] {
                             return fw::detail::spot_context_access_t::state (
                                      state->spot_contexts_by_id.at (local_spot))
                               ->serial_queue;
                         })
                         .get ();
    ASSERT_TRUE (queue);
    auto relocating = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    // The application has not signaled Spot readiness. Source retirement proves the Actor committed.
    ASSERT_TRUE (rt::eventually ([&] { return node->local_actor_count () == 0; }));
    using status_t = rt::serial_execution_queue_t::execution_status_t;
    auto discarded = node->request_location_execution_discard ([queue] (const auto &gate) {
        return &gate == queue.get () ? status_t::ownership_lost : status_t::allowed;
    });
    ASSERT_TRUE (discarded.result_for (wait_budget));
    auto result = relocating.result_for (wait_budget);
    ASSERT_TRUE (result && *result);
    EXPECT_EQ (result->value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::relocation_failed);
    EXPECT_EQ (services.get_required<fw::framework_runtime_t> ().status ().state,
               fw::framework_runtime_state_t::error);
}

} // namespace
} // namespace zlink::framework::test::actor_maintenance_join
