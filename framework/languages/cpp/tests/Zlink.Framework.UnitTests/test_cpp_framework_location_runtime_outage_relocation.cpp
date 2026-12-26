/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/location_runtime_outage_fixture.hpp"
#include "../support/stateful_object_runtime_test_access.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/framework.hpp>

#include <functional>
#include <optional>
#include <string>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
namespace rt = fw::runtime;
enum class origin_t
{
    local,
    moved,
    joined,
    returned
};

bool same_owner (const std::optional<fw::location_owner_token_t> &left,
                 const fw::location_owner_token_t &right)
{
    return left && left->owner_id == right.owner_id
           && left->lease_generation == right.lease_generation;
}

class LocationOutageAfterRelocation : public testing::Test
{
  protected:
    std::shared_ptr<observations_t> evidence = std::make_shared<observations_t> ();
    std::shared_ptr<rt::in_memory_location_store_t> store =
      std::make_shared<rt::in_memory_location_store_t> ();
    std::shared_ptr<rt::in_memory_relocation_store_t> relocations =
      std::make_shared<rt::in_memory_relocation_store_t> ();
    rt::provider_location_repository_t repository{*store};
    host_t source, target, observer;

    void start (host_t &host, const std::string &rid, std::shared_ptr<observations_t> observations)
    {
        // No scheduled renewal may run beside the renewals that the test drives.
        configure (host, observations, rid, store, relocations, source_follow_duration, 0, true,
                   entry_kind_t::member, std::nullopt, std::chrono::hours (1));
        host.start ();
        ASSERT_TRUE (ready_with_manual_lease_renewal (host));
    }

    static void renew (rt::location_runtime_t &runtime)
    {
        rt::lease_access::heartbeat (runtime, std::chrono::steady_clock::now ());
    }

    // The next renewal finds no lease, and the host claims a new one with the same owner ID.
    void lose_lease (rt::location_runtime_t &runtime)
    {
        const auto lost = runtime.current_owner_token ();
        ASSERT_TRUE (lost);
        ASSERT_TRUE (repository.release_owner_lease (*lost).result ());
        renew (runtime);
        const auto claimed = runtime.current_owner_token ();
        ASSERT_TRUE (claimed);
        EXPECT_EQ (lost->owner_id, claimed->owner_id);
        EXPECT_NE (lost->lease_generation, claimed->lease_generation);
        EXPECT_TRUE (runtime.owner_lease_usable ());
    }

    std::optional<fw::authority_snapshot_t> read (const fw::authority_key_t &key)
    {
        const auto row = repository.read_authority (key).result ().value ();
        const auto *snapshot = std::get_if<fw::authority_snapshot_t> (&row);
        return snapshot ? std::optional (*snapshot) : std::nullopt;
    }

    // Each turn of the loop is one renewal, which repeats an unfinished cleanup.
    static bool renew_until (rt::location_runtime_t &runtime,
                             const std::function<bool ()> &observed)
    {
        const auto deadline = std::chrono::steady_clock::now () + wait_budget;
        while (!observed ()) {
            if (std::chrono::steady_clock::now () >= deadline)
                return false;
            renew (runtime);
            std::this_thread::yield ();
        }
        return true;
    }

    static fw::result_t<fw::spot_create_result_t> create_room (fw::service_provider_t &services,
                                                               const std::string &id)
    {
        return services.get_required<fw::spot_manager_t> ()
          .get_or_create (fw::spot_id_t (id), room_type)
          .timeout (wait_budget)
          .async ()
          .result ();
    }

    void check (origin_t origin, const std::function<void (rt::location_runtime_t &)> &discard = {})
    {
        ASSERT_NO_FATAL_FAILURE (start (source, first_rid, evidence));
        auto source_services = source.app.advanced ().services ().build_provider ();
        const bool actor = origin == origin_t::joined;
        if (actor) {
            ASSERT_TRUE (source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ());
            ASSERT_TRUE (set_published_placement_weight (source_services, 0));
        }
        auto target_evidence = actor ? evidence : std::make_shared<observations_t> ();
        if (origin == origin_t::returned)
            target_evidence->reject_room_restore = true;

        auto *owner = &source;
        if (origin != origin_t::joined) {
            const auto created = source_services.get_required<fw::spot_manager_t> ()
                                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                                   .timeout (wait_budget)
                                   .async ()
                                   .result ();
            ASSERT_TRUE (created);
            ASSERT_EQ (created.value ().spot.node_rid ().value (), first_rid);
        }
        if (origin != origin_t::local) {
            ASSERT_NO_FATAL_FAILURE (start (target, second_rid, target_evidence));
            ASSERT_TRUE (
              peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
            auto target_services = target.app.advanced ().services ().build_provider ();
            if (actor) {
                const auto created = target_services.get_required<fw::spot_manager_t> ()
                                       .get_or_create (fw::spot_id_t (local_spot), room_type)
                                       .timeout (wait_budget)
                                       .async ()
                                       .result ();
                ASSERT_TRUE (created);
                ASSERT_EQ (created.value ().spot.node_rid ().value (), second_rid);
                ASSERT_TRUE (move_to (source_services.get_required<fw::actor_client_t> (),
                                      *evidence, local_spot, 1));
                {
                    std::lock_guard lock (evidence->mutex);
                    ASSERT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (
                      evidence->completions.back ()));
                }
            } else {
                auto relocating = source.app.relocate (
                  {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
                auto &runtime = source_services.get_required<fw::framework_runtime_t> ();
                const auto deadline = std::chrono::steady_clock::now () + wait_budget;
                while (runtime.status ().state != fw::framework_runtime_state_t::relocating
                       && !relocating.await_ready ()
                       && std::chrono::steady_clock::now () < deadline)
                    std::this_thread::yield ();
                ASSERT_EQ (runtime.status ().state, fw::framework_runtime_state_t::relocating);
                auto route = source.app.advanced ().zlink ().route_client (
                  source_services.get_required<fw::serializer_registry_t> ());
                ASSERT_TRUE (
                  route.send_to_spot (fw::spot_id_t (local_spot), ready_t{}).async ().result ());
                auto result = relocating.result_for (wait_budget);
                ASSERT_TRUE (result && *result);
                if (origin == origin_t::returned) {
                    ASSERT_EQ (result->value ().outcome, fw::relocation_outcome_t::blocked);
                    ASSERT_TRUE (target_evidence->room_restore_rejected.task ().await_ready ());
                } else {
                    ASSERT_EQ (result->value ().outcome, fw::relocation_outcome_t::relocated)
                      << static_cast<int> (result->value ().reason);
                }
            }
            if (origin != origin_t::returned)
                owner = &target;
        }

        ASSERT_NO_FATAL_FAILURE (start (observer, third_rid, std::make_shared<observations_t> ()));
        auto caller = observer.app.advanced ().services ().build_provider ();
        const auto expected_rid = owner == &source ? first_rid : second_rid;
        ASSERT_TRUE (peer_ready (caller.get_required<fw::route_mesh_runtime_t> (), expected_rid));
        auto route = observer.app.advanced ().zlink ().route_client (
          caller.get_required<fw::serializer_registry_t> ());
        const auto call = [&] {
            if (actor)
                return caller.get_required<fw::actor_client_t> ()
                  .request (fw::actor_id_t (actor_id), probe_t{17})
                  .timeout (wait_budget)
                  .async<probe_t> ()
                  .result ();
            return route.request_to_spot (fw::spot_id_t (local_spot), probe_t{17})
              .timeout (wait_budget)
              .async<probe_t> ()
              .result ();
        };
        const auto key =
          actor ? rt::actor_authority_key (actor_id) : rt::spot_authority_key (local_spot);
        auto services = owner->app.advanced ().services ().build_provider ();
        auto &runtime = services.get_required<rt::location_runtime_t> ();
        const auto before = read (key);
        ASSERT_TRUE (before);
        ASSERT_EQ (before->allocation.target.node_rid.value (), expected_rid);
        ASSERT_TRUE (same_owner (runtime.current_owner_token (), before->owner));
        const auto baseline = call ();
        ASSERT_TRUE (baseline) << (baseline.error () ? baseline.error ()->what () : "");
        ASSERT_EQ (baseline.value ().value, 17);

        if (discard) {
            ASSERT_NO_FATAL_FAILURE (discard (runtime));
        } else {
            ASSERT_NO_FATAL_FAILURE (lose_lease (runtime));
        }

        // The new lease never takes over the object, however it had come to this host.
        bool taken_over = false;
        EXPECT_TRUE (renew_until (runtime,
                                  [&] {
                                      const auto row = read (key);
                                      taken_over =
                                        taken_over
                                        || (row && !same_owner (row->owner, before->owner));
                                      return !row;
                                  }))
          << "the authority of the discarded object must be removed";
        EXPECT_FALSE (taken_over);
        EXPECT_FALSE (call ());

        // Only a newly created object answers under the same ID.
        if (actor)
            ASSERT_TRUE (caller.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ());
        else
            ASSERT_TRUE (create_room (caller, local_spot));
        const auto after = read (key);
        ASSERT_TRUE (after);
        EXPECT_FALSE (same_owner (after->owner, before->owner));
        const auto reply = call ();
        ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
        EXPECT_EQ (reply.value ().value, 17);
    }
};

TEST_F (LocationOutageAfterRelocation, LocallyCreatedSpot)
{
    check (origin_t::local);
}
TEST_F (LocationOutageAfterRelocation, SpotTarget)
{
    check (origin_t::moved);
}
TEST_F (LocationOutageAfterRelocation, RemoteJoinTarget)
{
    check (origin_t::joined);
}
TEST_F (LocationOutageAfterRelocation, ReturnedSource)
{
    check (origin_t::returned);
}

TEST_F (LocationOutageAfterRelocation, LeaseLostMemberActorCleanup)
{
    const auto spot = rt::spot_authority_key (local_spot);
    const auto discard = [&] (rt::location_runtime_t &runtime) {
        ASSERT_TRUE (read (spot));
        const auto &registrations =
          fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ());
        ASSERT_FALSE (registrations.empty ());
        const auto state = registrations.front ()->spot_state;
        ASSERT_TRUE (state);
        const auto native = fw::detail::spot_node_runtime_t (state).native_node ();
        ASSERT_TRUE (native);
        const auto executor = state->lane.run_sync ([&] {
            return fw::detail::spot_context_access_t::state (
                     state->spot_contexts_by_id.at (local_spot))
              ->spot_serial_executor;
        });
        ASSERT_TRUE (executor);
        ASSERT_EQ (executor->actor_queues ().size (), 1u);
        using access_t = rt::stateful::stateful_object_runtime_test_access_t;
        ASSERT_TRUE (access_t::has_actor_location_fence (native->objects (), actor_id));
        auto release = access_t::hold_lane (native->objects ());
        ASSERT_NO_FATAL_FAILURE (lose_lease (runtime));
        ASSERT_TRUE (rt::eventually (
          [&] { return state->lane.run_sync ([&] { return executor->actor_queues ().empty (); }); },
          wait_budget));
        const auto ended =
          executor->spot_queue ()->started_handlers_ended ().result_for (wait_budget);
        ASSERT_TRUE (ended && *ended);
        release.set_value ();
    };
    ASSERT_NO_FATAL_FAILURE (check (origin_t::joined, discard));
    auto services = target.app.advanced ().services ().build_provider ();
    auto &runtime = services.get_required<rt::location_runtime_t> ();
    EXPECT_TRUE (renew_until (runtime, [&] { return !read (spot); }));
}

TEST_F (LocationOutageAfterRelocation, UnfinishedDiscardDelaysNoOtherObject)
{
    // The first closing callback does not end before the test ends it.
    struct gate_t
    {
        std::atomic<int> entries{0};
        fw::task_completion_source_t<void> released;
        void release () { released.complete (fw::result_t<void>::success ()); }
    };
    const auto gate = std::make_shared<gate_t> ();
    evidence->closing_hook = [gate] {
        return gate->entries.fetch_add (1) == 0 ? gate->released.task ()
                                                : fw::task_t<void> (fw::result_t<void>::success ());
    };
    // The host cannot stop before the callback ends.
    struct release_gate_t
    {
        gate_t &gate;
        ~release_gate_t () { gate.release (); }
    } release_gate{*gate};

    ASSERT_NO_FATAL_FAILURE (start (source, first_rid, evidence));
    auto services = source.app.advanced ().services ().build_provider ();
    auto &runtime = services.get_required<rt::location_runtime_t> ();
    ASSERT_TRUE (create_room (services, local_spot));
    ASSERT_TRUE (create_room (services, current_spot));
    ASSERT_NO_FATAL_FAILURE (lose_lease (runtime));

    const auto kept = [&] {
        return (read (rt::spot_authority_key (local_spot)) ? 1 : 0)
               + (read (rt::spot_authority_key (current_spot)) ? 1 : 0);
    };
    EXPECT_TRUE (renew_until (runtime, [&] { return kept () < 2; }))
      << "one unfinished callback must not hold up the other object";
    EXPECT_EQ (kept (), 1);
    const auto created = create_room (services, maintenance_spot);
    EXPECT_TRUE (created) << (created.error () ? created.error ()->what () : "");

    gate->release ();
    EXPECT_TRUE (renew_until (runtime, [&] { return kept () == 0; }));
}

TEST_F (LocationOutageAfterRelocation, FailedLocalDiscardStillRemovesTheAuthority)
{
    ASSERT_NO_FATAL_FAILURE (start (source, first_rid, evidence));
    auto services = source.app.advanced ().services ().build_provider ();
    auto &runtime = services.get_required<rt::location_runtime_t> ();
    ASSERT_TRUE (create_room (services, local_spot));
    const auto key = rt::spot_authority_key (local_spot);
    const auto authority = read (key);
    ASSERT_TRUE (authority);
    runtime
      .discarded_authority_cleanup () (
        key, *authority,
        fw::task_t<void> (fw::result_t<void>::failure (fw::framework_error_kind_t::internal_failure,
                                                       "local discard failed")))
      .result ()
      .value ();
    EXPECT_TRUE (renew_until (runtime, [&] { return !read (key); }));
}
} // namespace
} // namespace zlink::framework::test::actor_maintenance_join
