/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/location_runtime_outage_fixture.hpp"
#include "../support/stateful_object_runtime_test_access.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include <zlink/framework.hpp>

#include <atomic>
#include <chrono>
#include <mutex>
#include <optional>
#include <string>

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
    explicit gated_location_store_t (std::shared_ptr<rt::in_memory_location_store_t> inner)
        : _inner (std::move (inner))
    {
    }

    std::atomic_bool unavailable = false;

    void hold_read (std::string key)
    {
        std::lock_guard lock (_mutex);
        _hold_read_key = std::move (key);
        _read_entered = rt::task_completion_source_t<void> ();
        _read_release = rt::task_completion_source_t<void> ();
    }

    fw::task_t<void> read_entered ()
    {
        std::lock_guard lock (_mutex);
        return _read_entered.task ();
    }

    void release_read ()
    {
        std::lock_guard lock (_mutex);
        _read_release.try_set_value ();
    }

    void release_all ()
    {
        unavailable = false;
        release_read ();
    }

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        std::optional<fw::task_t<void>> wait_release;
        {
            std::lock_guard lock (_mutex);
            if (_hold_read_key && key.value == *_hold_read_key) {
                _hold_read_key.reset ();
                _read_entered.try_set_value ();
                wait_release = _read_release.task ();
            }
        }
        if (wait_release)
            co_await std::move (*wait_release);
        if (unavailable.load ())
            co_return rt::failure_result<fw::store_read_result_t> (
              fw::framework_error_kind_t::unavailable);
        co_return co_await _inner->read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        if (unavailable.load ())
            co_return rt::failure_result<fw::store_write_result_t> (
              fw::framework_error_kind_t::unavailable);
        co_return co_await _inner->write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        if (unavailable.load ())
            co_return rt::failure_result<fw::store_scan_result_t> (
              fw::framework_error_kind_t::unavailable);
        co_return co_await _inner->scan (std::move (request));
    }

  private:
    std::shared_ptr<rt::in_memory_location_store_t> _inner;
    std::mutex _mutex;
    std::optional<std::string> _hold_read_key;
    rt::task_completion_source_t<void> _read_entered;
    rt::task_completion_source_t<void> _read_release;
};

class RelocationDiscardedObjectTest : public testing::Test
{
  protected:
    std::shared_ptr<observations_t> source_evidence = std::make_shared<observations_t> ();
    std::shared_ptr<observations_t> target_evidence = std::make_shared<observations_t> ();
    rt::location_reclaim_clock_t store_clock;
    std::shared_ptr<rt::in_memory_location_store_t> raw_store =
      std::make_shared<rt::in_memory_location_store_t> ();
    std::shared_ptr<gated_location_store_t> source_store =
      std::make_shared<gated_location_store_t> (raw_store);
    rt::provider_location_repository_t repository{*raw_store};
    host_t source;
    host_t target;

    void SetUp () override { store_clock.bind (*raw_store); }

    void TearDown () override { source_store->release_all (); }

    void start_cluster_with_actor_on_source ()
    {
        // Start source first and create the actor while source is the sole server.
        configure (source, source_evidence, first_rid, source_store, source_follow_duration, 0,
                   false, entry_kind_t::member, std::nullopt, std::chrono::hours (1));
        source.start ();
        ASSERT_TRUE (ready_with_manual_lease_renewal (source));

        auto source_services = source.app.advanced ().services ().build_provider ();
        ASSERT_TRUE (source_services.get_required<fw::actor_manager_t> ()
                       .get_or_create (fw::actor_id_t (actor_id), actor_type)
                       .timeout (wait_budget)
                       .async ()
                       .result ());

        configure (target, target_evidence, second_rid, raw_store, source_follow_duration, 0,
                   false, entry_kind_t::member, std::nullopt, std::chrono::hours (1));
        target.start ();
        ASSERT_TRUE (ready_with_manual_lease_renewal (target));

        ASSERT_TRUE (
          peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
        auto target_services = target.app.advanced ().services ().build_provider ();
        ASSERT_TRUE (
          peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
    }
};

// ZL-252 Case 3 (control): app destroy succeeding in Closing CAS before seal still exits cleanly.
TEST_F (RelocationDiscardedObjectTest, Case3ControlAppDestroyClosingCasReturnsRelocatedNone)
{
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actor_on_source ());
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto &actors = source_services.get_required<fw::actor_manager_t> ();
    auto found = actors.find (fw::actor_id_t (actor_id)).result ();
    ASSERT_TRUE (found && found->has_value ());

    source_store->hold_read (actor_provider_authority_key (actor_id));
    auto relocating = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    ASSERT_TRUE (source_store->read_entered ().result_for (wait_budget));

    auto destroyed = actors.destroy (**found).result ();
    ASSERT_TRUE (destroyed && *destroyed);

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
TEST_F (RelocationDiscardedObjectTest, Case1OwnerLeaseLossDiscardMustReturnBlockedRelocationFailedAndError)
{
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actor_on_source ());
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto &location = source_services.get_required<rt::location_runtime_t> ();

    source_store->hold_read (actor_provider_authority_key (actor_id));
    auto relocating = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    ASSERT_TRUE (source_store->read_entered ().result_for (wait_budget));

    const auto owner = location.current_owner_token ();
    ASSERT_TRUE (owner.has_value ());
    ASSERT_TRUE (repository.release_owner_lease (*owner).result ());
    rt::lease_access::heartbeat (location, std::chrono::steady_clock::now ());

    ASSERT_TRUE (rt::eventually ([&] {
        return !stateful_object_runtime_test_access_t::has_local_actor (source.app, actor_id);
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
// remains valid (store clock frozen) and is subsequently renewed with the same owner token.
TEST_F (RelocationDiscardedObjectTest, Case2SoloIsolationRule3DiscardWithValidLeaseMustReturnBlockedRelocationFailed)
{
    ASSERT_NO_FATAL_FAILURE (start_cluster_with_actor_on_source ());
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto &location = source_services.get_required<rt::location_runtime_t> ();
    const auto owner_before = location.current_owner_token ();
    ASSERT_TRUE (owner_before.has_value ());

    auto mono_now = std::chrono::steady_clock::now ();
    rt::lease_access::heartbeat (location, mono_now);

    source_store->hold_read (actor_provider_authority_key (actor_id));
    auto relocating = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 5min});
    ASSERT_TRUE (source_store->read_entered ().result_for (wait_budget));

    // Store temporarily unreachable (store_clock frozen -> lease remains valid) + target stopped.
    source_store->unavailable = true;
    target.app.request_stop ();
    if (target.thread.joinable ())
        target.thread.join ();

    ASSERT_TRUE (rt::eventually ([&] {
        return !peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid, 1);
    }));

    for (int step = 0; step < 20; ++step) {
        mono_now += 5s;
        rt::lease_access::heartbeat (location, mono_now);
    }

    ASSERT_TRUE (rt::eventually ([&] {
        return !stateful_object_runtime_test_access_t::has_local_actor (source.app, actor_id);
    }));

    // Store recovers while lease is still valid; renewal succeeds with the exact same token.
    source_store->unavailable = false;
    rt::lease_access::heartbeat (location, mono_now);
    const auto owner_after = location.current_owner_token ();
    ASSERT_TRUE (owner_after.has_value ());
    EXPECT_EQ (owner_before->owner_id, owner_after->owner_id);
    EXPECT_EQ (owner_before->lease_generation, owner_after->lease_generation);
    EXPECT_TRUE (location.owner_lease_usable ());

    source_store->release_read ();
    auto result = relocating.result_for (wait_budget);
    ASSERT_TRUE (result && *result);

    EXPECT_EQ (result->value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (result->value ().reason, fw::relocation_reason_t::relocation_failed);
}
} // namespace
} // namespace zlink::framework::test::actor_maintenance_join
