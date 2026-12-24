/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/location_runtime_outage_fixture.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include <zlink/framework.hpp>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
namespace rt = fw::runtime;
enum class origin_t { local, moved, joined, returned };

bool same_owner (const std::optional<rt::location_owner_token_t> &left,
                 const rt::location_owner_token_t &right)
{
    return left && left->owner_id == right.owner_id
           && left->lease_generation == right.lease_generation;
}

class LocationOutageAfterRelocation : public testing::Test
{
  protected:
    std::shared_ptr<observations_t> evidence = std::make_shared<observations_t>();
    std::shared_ptr<rt::in_memory_location_store_t> store =
      std::make_shared<rt::in_memory_location_store_t>();
    std::shared_ptr<rt::in_memory_relocation_store_t> relocations =
      std::make_shared<rt::in_memory_relocation_store_t>();
    rt::provider_location_repository_t repository{*store};
    host_t source, target, observer;

    fw::location_options_t start (host_t &host, const std::string &rid,
                                  std::shared_ptr<observations_t> observations)
    {
        configure (host, observations, rid, store, relocations, source_follow_duration, 0, true,
                   entry_kind_t::member, std::nullopt, fw::detail::default_owner_lease_ttl ());
        auto &options = host.app.add_zlink_framework ().configure_locations ();
        options.store_outage_retention = true;
        options.owner_lease_fencing_margin = options.owner_lease_renew_timeout * 2;
        const auto applied = options;
        host.start ();
        return applied;
    }

    void recover (rt::location_runtime_t &runtime, const fw::location_options_t &options)
    {
        auto now = std::make_shared<std::atomic<rt::monotonic_time>> (
          std::chrono::steady_clock::now ());
        rt::lease_access::clock (runtime, [now] { return now->load (); });
        const auto before = rt::lease_access::snapshot (runtime);
        ASSERT_TRUE (before->token && before->last_successful_lease);
        rt::lease_access::communication_failure (runtime);
        const auto episode = rt::lease_access::snapshot (runtime)->outage;
        ASSERT_TRUE (episode);
        ASSERT_TRUE (repository.release_owner_lease (*before->token).result ());
        const auto claim_at = before->last_successful_lease->started_at
                              + options.owner_lease_ttl + options.owner_lease_fencing_margin;
        ASSERT_LE (claim_at + options.owner_lease_renew_timeout, episode->cutoff);
        now->store (claim_at);
        rt::lease_access::heartbeat (runtime, claim_at);
        ASSERT_TRUE (rt::lease_access::recovery_terminal (runtime, episode, wait_budget));
        const auto after = rt::lease_access::snapshot (runtime);
        ASSERT_FALSE (after->outage);
        ASSERT_TRUE (after->token);
        ASSERT_EQ (before->token->owner_id, after->token->owner_id);
        ASSERT_NE (before->token->lease_generation, after->token->lease_generation);
    }

    void check (origin_t origin)
    {
        const auto source_options = start (source, first_rid, evidence);
        ASSERT_TRUE (ready (source));
        auto source_services = source.app.advanced ().services ().build_provider ();
        const bool actor = origin == origin_t::joined;
        if (actor) {
            ASSERT_TRUE (source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget).async ().result ());
            ASSERT_TRUE (set_published_placement_weight (source_services, 0));
        }
        auto target_evidence = actor ? evidence : std::make_shared<observations_t> ();
        if (origin == origin_t::returned)
            target_evidence->reject_room_restore = true;

        auto *owner = &source;
        auto options = source_options;
        if (origin != origin_t::joined) {
            const auto created = source_services.get_required<fw::spot_manager_t> ()
                                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                                   .timeout (wait_budget).async ().result ();
            ASSERT_TRUE (created);
            ASSERT_EQ (created.value ().spot.node_rid ().value (), first_rid);
        }
        if (origin != origin_t::local) {
            const auto target_options = start (target, second_rid, target_evidence);
            ASSERT_TRUE (ready (target));
            ASSERT_TRUE (peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (),
                                     second_rid));
            auto target_services = target.app.advanced ().services ().build_provider ();
            if (actor) {
                const auto created = target_services.get_required<fw::spot_manager_t> ()
                                       .get_or_create (fw::spot_id_t (local_spot), room_type)
                                       .timeout (wait_budget).async ().result ();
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
                       && !relocating.await_ready () && std::chrono::steady_clock::now () < deadline)
                    std::this_thread::yield ();
                ASSERT_EQ (runtime.status ().state, fw::framework_runtime_state_t::relocating);
                auto route = source.app.advanced ().zlink ().route_client (
                  source_services.get_required<fw::serializer_registry_t> ());
                ASSERT_TRUE (route.send_to_spot (fw::spot_id_t (local_spot), ready_t{})
                               .async ().result ());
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
            if (origin != origin_t::returned) {
                owner = &target;
                options = target_options;
            }
        }

        start (observer, third_rid, std::make_shared<observations_t> ());
        ASSERT_TRUE (ready (observer));
        auto caller = observer.app.advanced ().services ().build_provider ();
        const auto expected_rid = owner == &source ? first_rid : second_rid;
        ASSERT_TRUE (peer_ready (caller.get_required<fw::route_mesh_runtime_t> (), expected_rid));
        auto route = observer.app.advanced ().zlink ().route_client (
          caller.get_required<fw::serializer_registry_t> ());
        const auto call = [&] {
            if (actor)
                return caller.get_required<fw::actor_client_t> ()
                  .request (fw::actor_id_t (actor_id), probe_t{17})
                  .timeout (wait_budget).async<probe_t> ().result ();
            return route.request_to_spot (fw::spot_id_t (local_spot), probe_t{17})
              .timeout (wait_budget).async<probe_t> ().result ();
        };
        const auto key = actor ? rt::actor_authority_key (actor_id)
                               : rt::spot_authority_key (local_spot);
        auto services = owner->app.advanced ().services ().build_provider ();
        auto &runtime = services.get_required<rt::location_runtime_t> ();
        const auto before = repository.read_authority (key).result ().value ();
        const auto *old_row = std::get_if<fw::authority_snapshot_t> (&before);
        ASSERT_NE (old_row, nullptr);
        ASSERT_EQ (old_row->allocation.target.node_rid.value (), expected_rid);
        ASSERT_TRUE (same_owner (runtime.current_owner_token (), old_row->owner));
        const auto baseline = call ();
        ASSERT_TRUE (baseline) << (baseline.error () ? baseline.error ()->what () : "");
        ASSERT_EQ (baseline.value ().value, 17);

        ASSERT_NO_FATAL_FAILURE (recover (runtime, options));

        const auto after = repository.read_authority (key).result ().value ();
        const auto *row = std::get_if<fw::authority_snapshot_t> (&after);
        EXPECT_TRUE (row && same_owner (runtime.current_owner_token (), row->owner))
          << "authority must carry the reclaimed owner token";
        const auto reply = call ();
        EXPECT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
        if (reply)
            EXPECT_EQ (reply.value ().value, 17);
    }
};

TEST_F (LocationOutageAfterRelocation, LocallyCreatedSpot) { check (origin_t::local); }
TEST_F (LocationOutageAfterRelocation, SpotTarget) { check (origin_t::moved); }
TEST_F (LocationOutageAfterRelocation, RemoteJoinTarget) { check (origin_t::joined); }
TEST_F (LocationOutageAfterRelocation, ReturnedSource) { check (origin_t::returned); }
} // namespace
} // namespace zlink::framework::test::actor_maintenance_join

