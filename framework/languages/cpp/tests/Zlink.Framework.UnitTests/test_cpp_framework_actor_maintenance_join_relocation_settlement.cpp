/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_destroy_end.hpp"
#include "../support/scope_exit.hpp"
#include "runtime/spots/join_settlement_test_probe.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/actor_maintenance_join_location_store_fixtures.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/stateful_object_sync.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/telemetry_observation.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/provider_relocation_repository.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/timers/async_delay.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::test::actor_maintenance_join
{
using zlink::framework::test::begin_reserved_object;

TEST (ActorMaintenanceJoin, TargetRestoreFailureKindSurvivesJoinSettlement)
{
    const auto explicit_not_found = fw::detail::classify_remote_actor_join_target_failure (
      fw::runtime::protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_ROUTE_NOT_FOUND);
    EXPECT_EQ (explicit_not_found, fw::framework_error_kind_t::not_found);
    EXPECT_EQ (fw::detail::classify_remote_actor_join_target_failure (std::nullopt),
               fw::framework_error_kind_t::internal_failure);
}

TEST (ActorMaintenanceJoin, HostRelocationSectionTwelveSettlement)
{
    using namespace fw::runtime::stateful;
    enum class release_t
    {
        inventory,
        abort,
        stop,
        commit
    };
    for (const auto outcome :
         {release_t::inventory, release_t::abort, release_t::stop, release_t::commit}) {
        stateful_object_runtime_t objects;
        const object_ref_t actor{object_kind_t::actor, actor_id, 1, 1, mesh_name, first_rid};
        const auto reserved = begin_reserved_object (objects, actor, actor_type, {});
        ASSERT_EQ (reserved.error, stateful_error_t::none);
        ASSERT_EQ (objects.commit_create (reserved.attempt), stateful_error_t::none);
        objects.replace_placement_candidates (
          {{.mesh_name = mesh_name, .node_id = first_rid, .active_count = 1}});
        std::uint64_t token = 0;
        if (outcome == release_t::inventory) {
            ASSERT_TRUE (objects.try_begin_maintenance_inventory ().result ().value ());
        } else {
            const auto sealed = objects.try_seal_relocation_aggregate ({actor}).result ().value ();
            ASSERT_EQ (sealed.error, stateful_error_t::none);
            token = sealed.seal.token;
        }
        std::stop_source deadline;
        auto closing = objects.destroy_actor_async (
          actor, stateful_object_runtime_t::destroy_mode_t::finish_closing, deadline.get_token ());
        ASSERT_EQ (objects.destroy_actor (actor), stateful_error_t::moving);
        EXPECT_FALSE (closing.await_ready ());
        if (outcome == release_t::inventory)
            objects.end_maintenance_inventory ().result ().value ();
        else if (outcome == release_t::stop) {
            deadline.request_stop ();
            const auto interrupted = closing.result_for (wait_budget);
            ASSERT_TRUE (interrupted && *interrupted);
            EXPECT_EQ (interrupted->value (), stateful_error_t::moving);
            EXPECT_EQ (objects.destroy_actor (actor), stateful_error_t::moving);
            ASSERT_EQ (objects.abort_relocation_before_cutover (token).result ().value (),
                       stateful_error_t::none);
            continue;
        } else if (outcome == release_t::abort)
            ASSERT_EQ (objects.abort_relocation_before_cutover (token).result ().value (),
                       stateful_error_t::none);
        else {
            ASSERT_EQ (objects.begin_relocation_boundary (token).first, stateful_error_t::none);
            ASSERT_EQ (objects.finalize_relocation_cutover (token).result ().value (),
                       stateful_error_t::none);
        }
        const auto result = closing.result_for (wait_budget);
        ASSERT_TRUE (result && *result);
        EXPECT_EQ (result->value (), outcome == release_t::commit ? stateful_error_t::moving
                                                                  : stateful_error_t::none);
    }
}

TEST (ActorMaintenanceJoin, ActiveInventoryExcludesCreatingRecoveringAndFinalizedSource)
{
    namespace stateful = fw::runtime::stateful;
    const auto make_node = [] (std::string rid) {
        const std::vector<std::uint8_t> routing_bytes (rid.begin (), rid.end ());
        fw::runtime::mesh::service_node_descriptor_t descriptor{
          mesh_name,
          routing_bytes,
          1,
          1,
          "tcp://127.0.0.1:0",
          {},
          fw::runtime::mesh::service_node_state_t::preparing};
        auto native = std::make_shared<fw::runtime::host::public_host_runtime_t> (
          fw::runtime::host::host_options_t{fw::test::runtime_failure_options (
            fw::runtime::mesh::raw_mesh_node_options_t{.descriptor = std::move (descriptor)})});
        auto state =
          fw::test::runtime_failure_fixture<fw::detail::spot_node_builder_state_t> (mesh_name);
        state->snapshot.name = mesh_name;
        state->snapshot.routing_id = zlink::routing_id_t::from (rid);
        state->native_node = native;
        return std::pair{std::move (native), std::move (state)};
    };
    auto [source_native, source_state] = make_node (first_rid);
    auto &source = source_native->objects ();
    const fw::detail::spot_node_runtime_t source_runtime (source_state);
    const stateful::object_ref_t owner{
      stateful::object_kind_t::actor, actor_id, 1, 1, mesh_name, first_rid};
    const auto materialized_key = std::string (actor_type) + ":" + actor_id;
    const auto reserved = begin_reserved_object (source, owner, actor_type, {});
    ASSERT_EQ (reserved.error, stateful::stateful_error_t::none);
    source_state->lane
      .run (
        [&] { source_state->actor_instances.emplace (materialized_key, std::make_shared<int> ()); })
      .get ();
    EXPECT_TRUE (source_runtime.local_actor_refs ().empty ());
    EXPECT_EQ (source_runtime.monitoring_counts_async ().result ().value ().first, 0u);
    source_state->lane.run ([&] { source_state->actor_instances.erase (materialized_key); }).get ();
    ASSERT_EQ (source.commit_create (reserved.attempt), stateful::stateful_error_t::none);
    EXPECT_TRUE (source_runtime.local_actor_refs ().empty ());
    source_state->lane
      .run (
        [&] { source_state->actor_instances.emplace (materialized_key, std::make_shared<int> ()); })
      .get ();
    const auto active = source_runtime.local_actor_refs ();
    ASSERT_EQ (active.size (), 1u);
    EXPECT_EQ (fw::detail::actor_ref_access_t::actor_type (active.front ()), actor_type);
    EXPECT_EQ (active.front ().object_generation (), owner.object_generation);
    EXPECT_EQ (active.front ().actor_id ().value (), owner.key);
    EXPECT_EQ (source.inventory_async ().result ().value ().front ().owner, owner);
    EXPECT_EQ (active.front ().node_rid ().value (), owner.node_id);
    EXPECT_EQ (source_runtime.monitoring_counts_async ().result ().value ().first, 1u);

    {
        auto [remote_native, remote_state] = make_node (first_rid);
        auto &remote_objects = remote_native->objects ();
        const fw::detail::spot_node_runtime_t remote_runtime (remote_state);
        const stateful::object_ref_t remote{
          stateful::object_kind_t::actor, "remote-inventory", 1, 1, mesh_name, second_rid};
        const auto remote_reserved = begin_reserved_object (remote_objects, remote, actor_type, {});
        ASSERT_EQ (remote_reserved.error, stateful::stateful_error_t::none);
        ASSERT_EQ (remote_objects.commit_create (remote_reserved.attempt),
                   stateful::stateful_error_t::none);
        const auto remote_key = std::string (actor_type) + ":" + remote.key;
        remote_state->lane
          .run (
            [&] { remote_state->actor_instances.emplace (remote_key, std::make_shared<int> ()); })
          .get ();
        EXPECT_EQ (remote_objects.inventory_async ().result ().value ().front ().owner, remote);
        EXPECT_TRUE (remote_runtime.local_actor_refs ().empty ());
        EXPECT_EQ (remote_runtime.monitoring_counts_async ().result ().value ().first, 0u);
    }

    const stateful::object_ref_t destination{
      stateful::object_kind_t::user_spot, local_spot, 1, 1, mesh_name, second_rid};
    const auto move =
      source.begin_remote_membership_move_async (owner, destination).result ().value ();
    ASSERT_EQ (move.first, stateful::stateful_error_t::none);
    EXPECT_EQ (source_runtime.local_actor_refs ().size (), 1u);
    ASSERT_EQ (source.abort_membership_move_async (move.second).result ().value (),
               stateful::stateful_error_t::none);

    const auto sealed = source.try_seal_relocation_aggregate ({owner}).result ().value ();
    ASSERT_EQ (sealed.error, stateful::stateful_error_t::none);
    EXPECT_EQ (source_runtime.local_actor_refs ().size (), 1u);
    ASSERT_EQ (source.begin_relocation_boundary (sealed.seal.token).first,
               stateful::stateful_error_t::none);
    ASSERT_EQ (source.finalize_relocation_cutover (sealed.seal.token).result ().value (),
               stateful::stateful_error_t::none);
    ASSERT_EQ (source.inventory_async ().result ().value ().size (), 1u);
    EXPECT_TRUE (
      source.finalized_relocation_source (owner.kind, owner.key, owner.object_generation));
    EXPECT_TRUE (source_runtime.local_actor_refs ().empty ());
    EXPECT_EQ (source_runtime.monitoring_counts_async ().result ().value ().first, 0u);

    auto [target_native, target_state] = make_node (second_rid);
    auto &target = target_native->objects ();
    const fw::detail::spot_node_runtime_t target_runtime (target_state);
    EXPECT_TRUE (target_runtime.local_actor_refs ().empty ());
    auto relocated = owner;
    relocated.node_id = second_rid;
    ++relocated.authority_owner_generation;
    const stateful::relocation_restore_identity_t identity{"active-inventory-relocation"};
    ASSERT_EQ (target.restore_relocation (sealed.seal.participants.front (), relocated, identity)
                 .result ()
                 .value (),
               stateful::stateful_error_t::none);
    const auto staged = target.inventory_async ().result ().value ();
    ASSERT_EQ (staged.size (), 1u);
    EXPECT_EQ (staged.front ().owner, relocated);
    EXPECT_EQ (staged.front ().state, stateful::object_state_t::recovering);
    target_state->lane
      .run (
        [&] { target_state->actor_instances.emplace (materialized_key, std::make_shared<int> ()); })
      .get ();
    EXPECT_TRUE (target_runtime.local_actor_refs ().empty ());
    EXPECT_EQ (target_runtime.monitoring_counts_async ().result ().value ().first, 0u);
    ASSERT_EQ (target.commit_relocation_restore (relocated, identity),
               stateful::stateful_error_t::none);
    const auto committed = target_runtime.local_actor_refs ();
    ASSERT_EQ (committed.size (), 1u);
    EXPECT_EQ (fw::detail::actor_ref_access_t::actor_type (committed.front ()), actor_type);
    EXPECT_EQ (committed.front ().object_generation (), relocated.object_generation);
    EXPECT_EQ (committed.front ().actor_id ().value (), relocated.key);
    EXPECT_EQ (target.inventory_async ().result ().value ().front ().owner, relocated);
    EXPECT_EQ (committed.front ().node_rid ().value (), relocated.node_id);
    EXPECT_EQ (target_runtime.monitoring_counts_async ().result ().value ().first, 1u);
    EXPECT_TRUE (source_runtime.local_actor_refs ().empty ());
}

class join_settlement_store_t final : public fw::location_store_t
{
  public:
    explicit join_settlement_store_t (std::shared_ptr<fw::location_store_t> inner,
                                      bool withhold_authority) :
        inner (std::move (inner)), withhold_authority (withhold_authority)
    {
    }
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        const auto actor_authority =
          cleanup_started.task ().await_ready () && key.value == authority_key.value;
        if (actor_authority) {
            record_authority_call ();
            if (withhold_authority)
                throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                 "source cannot read relocation authority");
        }
        auto result = co_await inner->read (std::move (key));
        if (actor_authority && std::holds_alternative<fw::store_missing_t> (result))
            missing.complete (fw::result_t<void>::success ());
        co_return result;
    }
    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        if (cleanup_started.task ().await_ready ()
            && std::ranges::any_of (request.mutations, [this] (const auto &mutation) {
                   return std::visit (
                     [this] (const auto &value) { return value.key.value == authority_key.value; },
                     mutation);
               }))
            record_authority_call ();
        return inner->write (std::move (request));
    }
    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return inner->scan (std::move (request));
    }
    std::shared_ptr<fw::location_store_t> inner;
    const bool withhold_authority;
    fw::store_key_t authority_key;
    fw::detail::delay_owner_t *delays = nullptr;
    std::atomic<unsigned> authority_calls_after_deadline{0};
    fw::task_completion_source_t<void> cleanup_started;
    fw::task_completion_source_t<void> preserve_started;
    fw::task_completion_source_t<void> release;
    fw::task_completion_source_t<void> missing;

  private:
    void record_authority_call ()
    {
        const auto called_at = std::chrono::steady_clock::now ();
        const auto deadline = delays->stop_deadline ();
        if (deadline && called_at >= *deadline)
            ++authority_calls_after_deadline;
    }
};

// Pause the source decision at its owner, after boundary/cutover can progress.
// Every authority operation still delegates to the production Store adapter.
class join_settlement_authority_t final : public fw::runtime::stateful::authority_relocation_port_t
{
    using object = fw::runtime::stateful::object_ref_t;
    using kind = fw::runtime::stateful::object_kind_t;
    using fence = fw::runtime::stateful::relocation_authority_fence_t;
    using authority = fw::runtime::stateful::relocation_authority_t;
    using published = fw::runtime::stateful::authority_publish_result_t;
    using reference = fw::runtime::stateful::authority_relocation_reference_t;
    using digest = fw::runtime::stateful::inventory_digest_t;
    using actor_spot = fw::runtime::stateful::actor_relocation_spot_t;

  public:
    join_settlement_authority_t (fw::location_repository_t &repository,
                                 std::shared_ptr<join_settlement_store_t> control) :
        _inner (repository), _control (std::move (control))
    {
    }
    fw::task_t<std::optional<std::string>>
    begin_source_capture (const std::vector<object> &participants,
                          const fence &value,
                          std::uint64_t application_version) override
    {
        return _inner.begin_source_capture (participants, value, application_version);
    }
    fw::task_t<void> verify_target_restore_source (
      const object &source, const fw::runtime::protocol::relocation_prepare_t &prepare) override
    {
        return _inner.verify_target_restore_source (source, prepare);
    }
    fw::task_t<bool> capture_source (const object &primary,
                                     const std::string &preparing_version) override
    {
        return _inner.capture_source (primary, preparing_version);
    }
    authority observe_relocation (const fence &value) override
    {
        return _inner.observe_relocation (value);
    }
    fw::task_t<fw::runtime::stateful::source_relocation_settlement_t> settle_source_relocation (
      fence value,
      std::vector<object> participants,
      bool preserve,
      zlink::framework::location_store_cancellation_t cancellation = {}) override
    {
        _control->cleanup_started.complete (fw::result_t<void>::success ());
        co_await _control->release.task ();
        if (preserve)
            _control->preserve_started.complete (fw::result_t<void>::success ());
        co_return co_await _inner.settle_source_relocation (value, participants, preserve,
                                                            cancellation);
    }
    std::optional<bool>
    owner_lease_live (const fw::location_owner_token_t &owner,
                      zlink::framework::location_store_cancellation_t cancellation = {}) override
    {
        if (fail_lease_read) {
            ++lease_reads;
            throw std::runtime_error ("Owner lease observation failed");
        }
        return _inner.owner_lease_live (owner, cancellation);
    }
    bool fail_lease_read = false;
    int lease_reads = 0;
    fw::task_t<fw::runtime::stateful::owner_lease_observation_t>
    observe_owner_lease (fw::location_owner_token_t owner,
                         zlink::framework::location_store_cancellation_t cancellation = {}) override
    {
        co_return co_await _inner.observe_owner_lease (owner, cancellation);
    }
    std::optional<std::vector<fw::runtime::stateful::relocation_participant_identity_t>>
    list_participant_identities () override
    {
        return _inner.list_participant_identities ();
    }
    published publish (const object &source,
                       const object &target,
                       fw::location_owner_token_t owner,
                       fw::object_creation_target_t placement,
                       std::string relocation_reference,
                       std::uint32_t checksum,
                       digest inventory,
                       std::string version,
                       fw::runtime::protocol::relocation_id_t relocation,
                       fw::location_owner_token_t source_owner,
                       const fw::runtime::protocol::relocation_prepare_t *prepare,
                       const std::optional<actor_spot> &spot,
                       std::vector<std::byte> payload,
                       std::span<const zlink::framework::store_put_t> replies) override
    {
        return _inner.publish (source, target, std::move (owner), std::move (placement),
                               std::move (relocation_reference), checksum, inventory,
                               std::move (version), relocation, std::move (source_owner), prepare,
                               spot, std::move (payload), replies);
    }
    bool finish_relocation (const object &target,
                            const fw::runtime::protocol::relocation_prepare_t &prepare) override
    {
        if (fail_lease_read)
            throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                             "Target publication is unavailable");
        return _inner.finish_relocation (target, prepare);
    }
    std::optional<reference> read (kind type, const std::string &key) override
    {
        return _inner.read (type, key);
    }
    fw::runtime::relocation_completion::repository_t *relocation_replies () noexcept override
    {
        return _inner.relocation_replies ();
    }


  private:
    fw::runtime::stateful::public_authority_store_adapter_t _inner;
    std::shared_ptr<join_settlement_store_t> _control;
};

// Observe the real deferred Join terminal without replacing its execution gate.
class observed_join_barrier_t final : public fw::detail::deferred_barrier_t
{
  public:
    observed_join_barrier_t (
      std::shared_ptr<fw::detail::deferred_barrier_t> inner,
      std::shared_ptr<fw::task_completion_source_t<fw::result_t<void>>> result) :
        _inner (std::move (inner)), _result (std::move (result))
    {
    }
    fw::result_t<void> activate (std::function<void ()> work) override
    {
        return _inner->activate (std::move (work));
    }
    fw::result_t<void> activate_async (async_work_t work) override
    {
        return _inner->activate_async ([work = std::move (work),
                                        result = _result] (auto complete) mutable {
            work ([result, complete = std::move (complete)] (fw::result_t<void> terminal) mutable {
                result->complete (fw::result_t<fw::result_t<void>>::success (terminal));
                complete (std::move (terminal));
            });
        });
    }
    fw::task_t<void> run (std::function<fw::task_t<void> ()> work) override
    {
        return _inner->run (std::move (work));
    }
    fw::task_t<void> terminal () override { return _inner->terminal (); }
    void cancel () noexcept override { _inner->cancel (); }

  private:
    std::shared_ptr<fw::detail::deferred_barrier_t> _inner;
    std::shared_ptr<fw::task_completion_source_t<fw::result_t<void>>> _result;
};

TEST (ActorMaintenanceJoin, TargetNormalizationPending)
{
    namespace host = fw::runtime::host;
    namespace stateful = fw::runtime::stateful;
    fw::runtime::in_memory_location_repository_t store;
    fw::runtime::in_memory_relocation_store_t payloads;
    auto authority = std::make_shared<join_settlement_authority_t> (store, nullptr);
    authority->fail_lease_read = true;
    const std::string rid = second_rid;
    auto node = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      fw::test::runtime_failure_options (fw::runtime::mesh::raw_mesh_node_options_t{
        .descriptor = {mesh_name,
                       {rid.begin (), rid.end ()},
                       1,
                       1,
                       "tcp://127.0.0.1:0",
                       {},
                       fw::runtime::mesh::service_node_state_t::preparing}})});
    node->configure_relocation (
      authority, std::make_shared<stateful::public_relocation_store_adapter_t> (
                   std::make_shared<fw::runtime::provider_relocation_repository_t> (payloads)));
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, actor_id, 1, 2, mesh_name, rid};
    const auto finished = host::public_host_runtime_test_access_t::finish_relocation_target (
      *node, actor, {"target", 1});
    ASSERT_TRUE (finished);
    EXPECT_FALSE (finished.value ());
    EXPECT_EQ (authority->lease_reads, 1);
    node->close ();
}

TEST (ActorMaintenanceJoin, RelayedSourceCleanupFailureDoesNotFailDeferredJoin)
{
    for (const auto kind :
         {fw::framework_error_kind_t::internal_failure, fw::framework_error_kind_t::data_lost}) {
        SCOPED_TRACE (static_cast<int> (kind));
        fw::runtime::offload_executor_t executor (1, "join-cleanup-contract");
        fw::runtime::serial_execution_queue_t caller (executor), owner (executor);
        fw::detail::actor_gateway_runtime_t gateway;
        const auto source = fw::detail::actor_ref_access_t::make (
          fw::node_rid_t::from_string ("cleanup-source"), "member", "cleanup-actor", 1);
        const auto target = fw::detail::actor_ref_access_t::make (
          fw::node_rid_t::from_string ("cleanup-target"), "member", "cleanup-actor", 1);
        auto terminal = std::make_shared<fw::task_completion_source_t<fw::result_t<void>>> ();
        gateway.on_join_barrier ([&] (const fw::actor_ref_t &) {
            auto reserved = owner.reserve_barrier_next ("join-cleanup", true);
            if (!reserved)
                return reserved;
            return fw::result_t<std::shared_ptr<fw::detail::deferred_barrier_t>>::success (
              std::make_shared<observed_join_barrier_t> (reserved.value (), terminal));
        });
        gateway.on_join_spot ([target, kind] (const auto &, auto, const auto &, auto,
                                              auto) -> fw::task_t<fw::detail::actor_join_reply_t> {
            co_return fw::detail::actor_join_reply_t{
              fw::detail::actor_join_reply_t::relayed, target, {}, [kind] {
                  return [] (fw::framework_error_kind_t failure) -> fw::task_t<void> {
                      throw fw::framework_exception_t (failure,
                                                       "source settlement did not complete");
                      co_return;
                  }(kind);
              }};
        });
        auto context = gateway.actor_context (source);
        caller.run ("join-handler", [&] { context.join_spot ("target-spot").defer (); });
        const auto completed = terminal->task ().result_for (wait_budget);
        ASSERT_TRUE (completed);
        ASSERT_TRUE (*completed);
        EXPECT_TRUE (completed->value ());
        EXPECT_EQ (context.actor_ref ().node_rid ().value (), source.node_rid ().value ());
        caller.drain ();
        owner.drain ();
    }
}

void settlement_after_target_destroy (bool drain)
{
    using namespace std::chrono_literals;
    auto evidence_owner = std::make_shared<observations_t> ();
    auto &evidence = *evidence_owner;
    auto store = std::make_shared<observed_location_store_t> ();
    auto source_store = std::make_shared<join_settlement_store_t> (store, drain);
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    // Make the deadline decision first. The completion can only run once
    // shutdown has reached the wait for this Actor's outstanding Join.
    auto release_delivery = std::make_shared<fw::task_completion_source_t<void>> ();
    auto delivery_started = std::make_shared<fw::task_completion_source_t<void>> ();
    auto waiting = std::make_shared<fw::task_completion_source_t<fw::spot_id_t>> ();
    if (drain) {
        fw::detail::before_unsettled_join_delivery = [release_delivery, delivery_started] {
            delivery_started->complete (fw::result_t<void>::success ());
            return release_delivery->task ();
        };
        fw::detail::host_close_waiting_for_callbacks = [waiting] (const fw::spot_id_t &id) {
            waiting->complete (fw::result_t<fw::spot_id_t>::success (id));
        };
    }
    fw::test::scope_exit_t reset_probe ([] {
        fw::detail::before_unsettled_join_delivery = {};
        fw::detail::host_close_waiting_for_callbacks = {};
    });
#endif
    host_t source, target;
    struct release_store_t
    {
        std::shared_ptr<join_settlement_store_t> store;
        ~release_store_t () { store->release.complete (fw::result_t<void>::success ()); }
    } release_store{source_store};
    release_callbacks_t release{evidence};
    configure (source, evidence_owner, first_rid, source_store, relocations,
               default_follow_duration, 0, true, entry_kind_t::member, std::nullopt,
               drain ? 30s : 10ms);
    source.app.advanced ()
      .services ()
      .add_factory<fw::runtime::stateful::authority_relocation_port_t> (
        [source_store] (fw::service_provider_t &provider) {
            return std::unique_ptr<fw::runtime::stateful::authority_relocation_port_t> (
              std::make_unique<join_settlement_authority_t> (
                provider.get_required<fw::location_repository_t> (), source_store));
        },
        fw::service_lifetime_t::singleton);
    source.start ();
    ASSERT_TRUE (drain ? ready_with_manual_lease_renewal (source) : ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    source_store->delays = &services.get_required<fw::detail::delay_owner_t> ();
    auto join_terminal = std::make_shared<fw::task_completion_source_t<fw::result_t<void>>> ();
    auto infrastructure_failure =
      std::make_shared<fw::task_completion_source_t<std::exception_ptr>> ();
    auto &gateway = services.get_required<fw::detail::actor_gateway_runtime_t> ();
    const auto reserve = gateway.weak_state ().lock ()->join_barrier_reserver;
    gateway.on_join_barrier ([reserve, join_terminal] (const fw::actor_ref_t &actor) {
        auto reserved = reserve (actor);
        if (!reserved)
            return reserved;
        return fw::result_t<std::shared_ptr<fw::detail::deferred_barrier_t>>::success (
          std::make_shared<observed_join_barrier_t> (reserved.value (), join_terminal));
    });
    const auto spot_state =
      fw::detail::mesh_node_runtime_t::registrations (source.app.advanced ().zlink ())
        .front ()
        ->spot_state;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    fw::test::scope_exit_t unblock (
      [release_delivery] { release_delivery->complete (fw::result_t<void>::success ()); });
#endif
    spot_state->runtime_failures ()->bind_runtime_reporter (
      [infrastructure_failure] (std::exception_ptr failure) {
          infrastructure_failure->complete (fw::result_t<std::exception_ptr>::success (failure));
      });
    ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    const auto key = fw::runtime::actor_authority_key (actor_id);
    const auto authority = std::get<fw::authority_snapshot_t> (
      services.get_required<fw::location_repository_t> ().read_authority (key).result ().value ());
    const auto page =
      std::get<fw::store_scan_page_t> (store->scan ({"", std::nullopt, 100}).result ().value ());
    for (const auto &item : page.items)
        if (item.value.version.value == authority.store_version)
            source_store->authority_key = item.key;
    ASSERT_FALSE (source_store->authority_key.value.empty ());
    ASSERT_TRUE (set_published_placement_weight (services, 0));
    configure (target, evidence_owner, second_rid, store, relocations, default_follow_duration, 0,
               true);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (target_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                   .async ()
                   .result ());
    ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (move_to (services.get_required<fw::actor_client_t> (), evidence, local_spot, 1));
    ASSERT_TRUE (source_store->cleanup_started.task ().result_for (wait_budget));
    ASSERT_TRUE (
      move_to (target_services.get_required<fw::actor_client_t> (), evidence, entry_target, 2));
    const auto entry_ready = target_services.get_required<fw::actor_client_t> ()
                               .request (fw::actor_id_t (actor_id), probe_t{instance_probe})
                               .async<probe_t> ()
                               .result ();
    ASSERT_TRUE (entry_ready);
    EXPECT_GT (entry_ready.value ().value, 0);
    std::optional<fw::actor_ref_t> current;
    {
        std::lock_guard lock (evidence.mutex);
        current = std::get<fw::actor_join_accepted_t> (evidence.completions.back ()).actor;
    }
    ASSERT_TRUE (
      target_services.get_required<fw::actor_manager_t> ().destroy (*current).result ().value ());
    ASSERT_TRUE (destroy_completed (
      fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ())
        .front ()
        ->spot_state,
      *current, wait_budget));
    ASSERT_TRUE (std::holds_alternative<fw::authority_missing_t> (
      target_services.get_required<fw::location_repository_t> ()
        .read_authority (key)
        .result ()
        .value ()));
    std::optional<fw::task_t<fw::termination_result_t>> stopping;
    const auto actor_key = std::string (actor_type) + ":" + actor_id;
    if (drain) {
        evidence.release_leave.complete (fw::result_t<void>::success ());
        const auto target_stopped = target.app.shutdown (wait_budget).result ();
        ASSERT_TRUE (target_stopped);
        ASSERT_EQ (target_stopped.value ().outcome, fw::termination_outcome_t::stopped);
        fw::detail::handoff_packet_t request;
        request.packet_name = probe_t::packet_name;
        request.is_request = true;
        ASSERT_EQ (spot_state->actor_transfer_coordinator->try_append_backlog (actor_key,
                                                                               std::move (request)),
                   fw::detail::handoff_append_result_t::appended);
        stopping.emplace (source.app.shutdown (400ms));
    }
    source_store->release.complete (fw::result_t<void>::success ());
    if (drain)
        ASSERT_TRUE (source_store->preserve_started.task ().result_for (wait_budget));
    else
        ASSERT_TRUE (source_store->missing.task ().result_for (wait_budget));
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (drain) {
        ASSERT_TRUE (delivery_started->task ().result_for (wait_budget));
        const auto pending = waiting->task ().result_for (wait_budget);
        ASSERT_TRUE (pending && *pending);
        EXPECT_TRUE (spot_state->lane
                       .run ([&] {
                           const auto found = spot_state->actor_spot_ids.find (actor_key);
                           return found != spot_state->actor_spot_ids.end ()
                                  && found->second == pending->value ()
                                  && spot_state->actor_instances.contains (actor_key);
                       })
                       .get ());
        release_delivery->complete (fw::result_t<void>::success ());
    }
#endif
    const auto public_result = join_terminal->task ().result_for (wait_budget);
    ASSERT_TRUE (public_result);
    ASSERT_TRUE (*public_result);
    const auto &barrier_result = public_result->value ();
    // Cancellation and shutdown §5.1 allows force stop to end the registered wait.
    if (drain && !barrier_result)
        EXPECT_EQ (barrier_result.error_kind (), fw::framework_error_kind_t::shutting_down);
    else
        EXPECT_TRUE (barrier_result)
          << (barrier_result.error () ? barrier_result.error ()->what () : "");
    if (!drain) {
        // Location runtime §10: the matching actorLeft (29) sent by target after
        // commit confirms the Join even when authority is already Missing.
        evidence.release_leave.complete (fw::result_t<void>::success ());
        {
            std::unique_lock lock (evidence.mutex);
            ASSERT_TRUE (evidence.changed.wait_for (lock, wait_budget,
                                                    [&] { return evidence.entry_left == 1; }))
              << "Source Entry Spot OnLeaveActor did not fire after actorLeft confirmed Missing";
        }
        EXPECT_FALSE (infrastructure_failure->task ().await_ready ());
        const auto late_started = std::chrono::steady_clock::now ();
        const auto late = services.get_required<fw::actor_client_t> ()
                            .request (fw::actor_id_t (actor_id), probe_t{instance_probe})
                            .timeout (wait_budget)
                            .async<probe_t> ()
                            .result ();
        const auto late_elapsed = std::chrono::steady_clock::now () - late_started;
        ASSERT_FALSE (late);
        EXPECT_LT (late_elapsed, 2s);
        EXPECT_EQ (late.error_kind (), fw::framework_error_kind_t::unavailable)
          << (late.error () ? late.error ()->what () : "");
    }
    evidence.release_leave.complete (fw::result_t<void>::success ());
    if (drain) {
        const auto backlog = spot_state->actor_transfer_coordinator->take_backlog (actor_key);
        ASSERT_EQ (backlog.size (), 1u);
        EXPECT_TRUE (backlog.front ().is_request);
        EXPECT_TRUE (std::holds_alternative<fw::store_missing_t> (
          store->read (source_store->authority_key).result ().value ()));
    }
    if (!stopping)
        stopping.emplace (source.app.shutdown (wait_budget));
    const auto terminal = stopping->result_for (wait_budget);
    ASSERT_TRUE (terminal);
    const auto &stopped = *terminal;
    ASSERT_TRUE (stopped);
    EXPECT_EQ (stopped.value ().outcome, drain ? fw::termination_outcome_t::force_stopped
                                               : fw::termination_outcome_t::stopped);
    EXPECT_EQ (stopped.value ().reason, drain ? fw::termination_reason_t::deadline_exceeded
                                              : fw::termination_reason_t::none);
    if (!drain) {
        EXPECT_FALSE (infrastructure_failure->task ().await_ready ());
        std::lock_guard lock (evidence.mutex);
        EXPECT_EQ (evidence.entry_left, 1);
    }
    const fw::log_record_t *drain_log = nullptr;
    if (drain) {
        source.thread.join ();
        EXPECT_EQ (source.exit_code, 0);
        EXPECT_EQ (source.app.runtime_state (), fw::framework_runtime_state_t::stopped);
        fw::test::acknowledge_delivery (std::chrono::steady_clock::now () + 3s);
        const auto has_field = [] (const fw::log_record_t &record, std::string_view key,
                                   std::string_view value) {
            return std::ranges::any_of (record.fields, [&] (const fw::log_field_t &field) {
                return field.key == key && field.value == value;
            });
        };
        std::size_t failed_joins = 0;
        std::size_t deadline_diagnostics = 0;
        for (const auto &record : source.app.logging ().captured_records ()) {
            if (record.message == "message flow" && has_field (record, "packet", "JoinSpot")
                && has_field (record, "actor", actor_id)
                && has_field (record, "outcome", "failed")) {
                ++failed_joins;
                if (has_field (record, "error_message",
                               "Actor Join authority unsettled at stop deadline"))
                    ++deadline_diagnostics;
            }
            if (record.message == "zlink.runtime.spot.join_drain_unfinished") {
                EXPECT_EQ (drain_log, nullptr);
                drain_log = &record;
            }
        }
        EXPECT_EQ (deadline_diagnostics, 1u) << "Source Actor Join stop deadline diagnostics";
        EXPECT_EQ (failed_joins, deadline_diagnostics) << "Duplicate Source Actor Join failure";
    }
    std::lock_guard lock (evidence.mutex);
    EXPECT_EQ (std::ranges::count (evidence.completion_owners, second_rid), 2);
    if (drain) {
        EXPECT_EQ (source_store->authority_calls_after_deadline.load (), 0u);
        // Host relocation §14 (05-host-relocation-flow.ko.md:820): the Unavailable Join terminal
        // leaves one diagnostic record carrying the unit and the reason.
        ASSERT_TRUE (infrastructure_failure->task ().await_ready ());
        const auto diagnostic = infrastructure_failure->task ().result_for (wait_budget);
        ASSERT_TRUE (diagnostic);
        ASSERT_TRUE (*diagnostic);
        ASSERT_NE (diagnostic->value (), nullptr);
        try {
            std::rethrow_exception (diagnostic->value ());
        }
        catch (const fw::framework_exception_t &error) {
            const std::string_view what = error.what ();
            EXPECT_EQ (error.kind (), fw::framework_error_kind_t::unavailable) << what;
            EXPECT_NE (what.find ("authority unsettled at stop deadline"), std::string_view::npos)
              << what;
            EXPECT_NE (what.find (actor_id), std::string_view::npos) << what;
        }
        catch (...) {
            ADD_FAILURE () << "stop-deadline diagnostic is not a framework exception";
        }
        ASSERT_EQ (std::ranges::count (evidence.completion_owners, first_rid), 1)
          << "Source Actor did not receive exactly one deferred Join completion";
        const auto source_completion = std::ranges::find (evidence.completion_owners, first_rid);
        const auto index =
          static_cast<std::size_t> (source_completion - evidence.completion_owners.begin ());
        const auto *failed = std::get_if<fw::actor_join_failed_t> (&evidence.completions[index]);
        ASSERT_NE (failed, nullptr);
        EXPECT_EQ (failed->error_kind, fw::framework_error_kind_t::unavailable);
        const auto &accepted = std::get<fw::actor_join_accepted_t> (evidence.completions.front ());
        EXPECT_EQ ((std::pair{failed->operation_id_high, failed->operation_id_low}),
                   (std::pair{accepted.operation_id_high, accepted.operation_id_low}));
        if (drain_log) {
            ASSERT_EQ (drain_log->fields.size (), 2u);
            EXPECT_EQ (drain_log->fields[0].value, "1");
            const auto expected_delivery =
              "operation_id=" + std::to_string (failed->operation_id_high) + ":"
              + std::to_string (failed->operation_id_low) + " waiting=";
            EXPECT_TRUE (drain_log->fields[1].value.starts_with (expected_delivery));
        }
    }
    EXPECT_EQ (evidence.completions.size (), drain ? 3u : 2u);
}

TEST (ActorMaintenanceJoin, ActorLeftConfirmsMissingAfterTargetCommitAndDestroy)
{
    settlement_after_target_destroy (false);
}

TEST (ActorMaintenanceJoin, UnsettledSourceAtStopDeadlineRetainsBacklog)
{
    settlement_after_target_destroy (true);
}
} // namespace zlink::framework::test::actor_maintenance_join
