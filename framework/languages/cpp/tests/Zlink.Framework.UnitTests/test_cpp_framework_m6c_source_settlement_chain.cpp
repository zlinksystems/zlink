/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/m6c_public_authority_fixture.hpp"
#include "../support/m6c_relocation_store_fixture.hpp"
#include "../support/m6c_runtime_cases.hpp"
#include "../support/m6c_stateful_fixture.hpp"
#include "../support/m6c_task.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/runtime_metric_contract.hpp"
#include "metric_test_reader.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/timers/async_delay.hpp"

#include <zlink/framework/contracts/configuration/logging.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace m6c_test
{

using namespace zlink::framework::runtime::stateful;

/* Scripted Location Store reading of one relocation unit (01 §6.1, §10). */
void test_source_settlement_preserve_and_members (test_context_t &test)
{
    namespace framework = zlink::framework;
    using outcome = relocation_authority_t;
    const auto now = std::chrono::system_clock::time_point{std::chrono::seconds{100}};
    const object_ref_t actor{object_kind_t::actor, "settlement-actor", 7, 11, "mesh", "a"};
    const relocation_authority_fence_t fence{actor.kind,          actor.key,           "1",
                                             {"source-owner", 1}, {"target-owner", 2}, {0x1878, 2}};
    public_memory_authority_store_t store;
    public_authority_store_adapter_t adapter (store);
    store.snapshot = framework::authority_snapshot_t{"2", {}, 7, 11, {"source-owner", 1}, now};
    store.owner_lease_read =
      framework::owner_lease_found_t{{"source-owner", 1}, now + std::chrono::seconds{1}, now};
    test.require (
      adapter.settle_source_relocation (fence, {actor}, false).result ().value ().outcome
        == outcome::source_preserved,
      "changed source StoreVersion requires a live lease before resuming");
    store.owner_lease_read = framework::owner_lease_missing_t{};
    test.require (
      adapter.settle_source_relocation (fence, {actor}, false).result ().value ().outcome
        == outcome::source_lease_expired,
      "changed source StoreVersion cannot reopen an expired source");
    store.fail_owner_lease_read = true;
    test.require (
      adapter.settle_source_relocation (fence, {actor}, false).result ().value ().outcome
        == outcome::unsettled,
      "indeterminate source lease must keep dispatch sealed");
    store.fail_owner_lease_read = false;
    store.owner_lease_read =
      framework::owner_lease_found_t{{"source-owner", 1}, now + std::chrono::seconds{1}, now};
    store.snapshot->store_version = "1";
    store.remaining_authority_conflicts = 1;
    store.conflict_snapshot =
      framework::authority_snapshot_t{"3", {}, 7, 29, {"next-owner", 3}, now};
    const auto conflict =
      adapter.settle_source_relocation (fence, {actor}, true).result ().value ();
    test.require (
      conflict.outcome == outcome::target_committed && conflict.follow_generations.empty (),
      "Preserve conflict must confirm a later owner without inventing first-target Follow");
    const object_ref_t spot{object_kind_t::user_spot, "settlement-spot", 9, 13, "mesh", "a"};
    const relocation_authority_fence_t whole{
      spot.kind, spot.key, "1", {"source-owner", 1}, {"target-owner", 2}, {0x1878, 3}};
    store.authority_rows.emplace (
      framework::runtime::spot_authority_key (spot.key).value,
      framework::authority_snapshot_t{"4", {}, 9, 31, {"target-owner", 2}, now});
    store.authority_rows.emplace (
      framework::runtime::actor_authority_key (actor.key).value,
      framework::authority_snapshot_t{"5", {}, 7, 37, {"next-owner", 3}, now});
    const auto aggregate =
      adapter.settle_source_relocation (whole, {actor, spot}, false).result ().value ();
    test.require (aggregate.outcome == outcome::target_committed
                    && aggregate.follow_generations.size () == 1
                    && aggregate.follow_generations.at ({spot.kind, spot.key}) == 31,
                  "whole-unit primary confirms commit while each member retains only its own "
                  "current first-target Follow");
}

namespace
{
namespace fw = zlink::framework;
namespace rt = fw::runtime;

struct held_inventory_read_t
{
    fw::task_completion_source_t<fw::store_read_result_t> completion;
    std::promise<std::optional<fw::store_read_result_t>> started;
    bool issued = false;
};

class settlement_deadline_provider_t final : public fw::location_store_t
{
  public:
    using clock = std::chrono::steady_clock;

    explicit settlement_deadline_provider_t (fw::detail::delay_owner_t &delays) : delays (delays) {}

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        const bool inventory = key.value.starts_with ("zlink:v11:aggregate:");
        const bool lease =
          key.value.starts_with (std::string_view{"owner-lease\0", sizeof ("owner-lease")});
        const bool isolation = key.value.starts_with (
          std::string_view{"authority-isolation\0", sizeof ("authority-isolation")});
        record (inventory ? "inventory-read" : lease ? "lease" : isolation ? "isolation" : "read");
        auto result = co_await store.read (std::move (key));
        if (observing && inventory && held_read) {
            auto pending = held_read->completion.task ();
            held_read->issued = true;
            held_read->started.set_value (std::move (result));
            co_return co_await pending;
        }
        co_return result;
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        record ("write");
        if (conflict_next_write) {
            conflict_next_write = false;
            co_return fw::store_write_conflict_t{};
        }
        co_return co_await store.write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        record ("scan");
        co_return co_await store.scan (std::move (request));
    }

    void record (std::string_view call)
    {
        if (!observing)
            return;
        calls.push_back (call);
        if (expire_after && calls.size () == *expire_after) {
            if (final_join)
                delays.stop_and_join ();
            else
                delays.request_stop (clock::time_point::min ());
        }
    }

    void observe (std::optional<std::size_t> expire, bool conflict, bool join)
    {
        observing = true;
        conflict_next_write = conflict;
        expire_after = expire;
        final_join = join;
        if (final_join)
            delays.request_stop (clock::time_point::max ());
        if (expire_after == 0)
            delays.request_stop (clock::time_point::min ());
    }

    fw::detail::delay_owner_t &delays;
    rt::in_memory_location_store_t store;
    held_inventory_read_t *held_read = nullptr;
    std::vector<std::string_view> calls;
    std::optional<std::size_t> expire_after;
    bool observing = false;
    bool conflict_next_write = false;
    bool final_join = false;
};

fw::authority_snapshot_t seed_settlement_source (test_context_t &test,
                                                 rt::provider_location_repository_t &repository,
                                                 fw::placement_object_kind_t kind,
                                                 const std::string &key)
{
    using namespace std::chrono_literals;
    const auto owner = std::get<fw::owner_lease_claimed_t> (
                         await_task (repository.claim_owner_lease ("source-owner", 1h)))
                         .token;
    const bool actor = kind == fw::placement_object_kind_t::actor;
    const std::string stable_type = actor ? "player" : "room";
    fw::mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = "deadline-mesh";
    descriptor.rid = zlink::routing_id_t::from (std::string ("source"));
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7001";
    descriptor.owner_id = owner.owner_id;
    descriptor.lease_generation = owner.lease_generation;
    descriptor.object_role = fw::object_role_t::server;
    descriptor.state = fw::framework_runtime_state_t::serving;
    descriptor.object_capabilities = {
      {kind, stable_type, fw::maintenance_policy_kind_t::recreate, false, 0}};
    descriptor.capacity.actors.limit = 8;
    descriptor.capacity.spots.limit = 8;
    if (!actor)
        descriptor.capacity.spot_types.push_back ({kind, stable_type, {0, 0, 8}});
    descriptor.application_version = 1;
    descriptor.security_identity = "source";
    descriptor.activation_concurrency.limit = 8;
    test.require (
      await_task (repository.update_mesh_node (descriptor, fw::location_write_intent_t::new_claim))
          .status
        == fw::location_write_status_t::stored,
      "deadline fixture must publish the source descriptor");

    fw::object_reserve_request_t request;
    request.key = {kind, key};
    request.creating_payload = {std::byte{1}};
    request.intent.stable_type = stable_type;
    request.target = {descriptor.mesh_name, fw::node_rid_t::from_string ("source"), 1, owner};
    if (actor)
        request.capacity_bundle.actor_slots = 1;
    else {
        request.capacity_bundle = {0, 1, fw::spot_type_capacity_delta_t{kind, stable_type, 1}};
        request.creating_payload = rt::encode_instance_spot_authority_payload (
          {.state = rt::instance_spot_authority_state_t::cold_activating,
           .stable_type = stable_type,
           .spot_id = key,
           .owner_id = owner.owner_id,
           .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
           .mesh_name = descriptor.mesh_name,
           .node_rid = request.target.node_rid,
           .node_generation = 1});
    }
    const auto reserved =
      std::get<fw::object_reserved_t> (await_task (repository.reserve (request)));
    const auto lease = static_cast<std::uint64_t> (owner.lease_generation);
    const auto payload =
      actor ? rt::encode_actor_authority_payload (
                {.stable_type = stable_type,
                 .actor_id = key,
                 .current_spot_id = "entry",
                 .current_spot_generation = 101,
                 .current_spot_kind = rt::actor_authority_spot_kind_t::entry,
                 .owner_id = owner.owner_id,
                 .owner_lease_generation = lease,
                 .mesh_name = descriptor.mesh_name,
                 .node_rid = request.target.node_rid,
                 .node_generation = 1})
            : rt::encode_instance_spot_authority_payload ({.stable_type = stable_type,
                                                           .spot_id = key,
                                                           .owner_id = owner.owner_id,
                                                           .owner_lease_generation = lease,
                                                           .mesh_name = descriptor.mesh_name,
                                                           .node_rid = request.target.node_rid,
                                                           .node_generation = 1});
    return std::get<fw::object_committed_t> (
             await_task (repository.commit ({request.key, reserved.fence, payload})))
      .ready;
}
} // namespace

void test_source_settlement_stop_deadline (test_context_t &test)
{
    namespace protocol = rt::protocol;
    using calls_t = std::vector<std::string_view>;
    struct scenario_t
    {
        std::optional<std::size_t> expire_after;
        calls_t expected;
        bool applied = false;
        bool conflict = false;
        bool spot = false;
        bool hold_inventory_read = false;
        bool final_join = false;
        relocation_authority_t expected_outcome = relocation_authority_t::source_preserved;
    };
    const auto run = [&] (const scenario_t &scenario) {
        const auto &[expire_after, expected, applied, conflict, spot, hold_inventory_read,
                     final_join, expected_outcome] = scenario;
        std::mutex delay_mutex;
        fw::detail::delay_owner_t delays (delay_mutex);
        held_inventory_read_t held_read;
        settlement_deadline_provider_t provider (delays);
        if (hold_inventory_read)
            provider.held_read = &held_read;
        rt::provider_location_repository_t repository (provider);
        const std::string key = spot ? "deadline-room" : "deadline-actor";
        const auto kind =
          spot ? fw::placement_object_kind_t::instance_spot : fw::placement_object_kind_t::actor;
        const auto snapshot = seed_settlement_source (test, repository, kind, key);
        const auto authority_key =
          spot ? rt::spot_authority_key (key) : rt::actor_authority_key (key);
        const object_ref_t source{spot ? object_kind_t::instance_spot : object_kind_t::actor,
                                  key,
                                  snapshot.object_generation,
                                  snapshot.authority_owner_generation,
                                  "deadline-mesh",
                                  "source"};
        stateful_object_runtime_t objects;
        objects.configure_relocation_state (
          [] (const object_ref_t &, const std::string &,
              std::stop_token) -> fw::task_t<frozen_object_state_t> {
              frozen_object_state_t captured;
              captured.application_state = std::vector<std::uint8_t>{0x41};
              co_return captured;
          },
          [] (const frozen_object_state_t &, const object_ref_t &,
              std::stop_token) -> fw::task_t<bool> { co_return true; });
        const auto created =
          await_task (objects.begin_reserved_object_async (source, spot ? "room" : "player", {}));
        test.require (created.status == create_status_t::reserved
                        && objects.commit_create (created.attempt) == stateful_error_t::none,
                      "deadline fixture must register the committed source locally");

        fw::logging_builder_t logging;
        auto adapter = std::make_shared<public_authority_store_adapter_t> (
          repository, logging.create_logger ("source-settlement-deadline"));
        maintenance_runtime_t relocation (objects, adapter,
                                          std::make_shared<memory_relocation_repository_t> ());
        relocation.bind_delay_owner (delays);
        const fw::location_owner_token_t target{"target-owner", 2};
        std::optional<std::string> captured_version;
        eligible_relocation_unit_t::canonical_wire_context_t wire{
          .relocation = {0x1878, 4},
          .target_attempt_generation = 1,
          .coordinator = {snapshot.owner.owner_id,
                          static_cast<std::uint64_t> (snapshot.owner.lease_generation),
                          {'s', 'o', 'u', 'r', 'c', 'e'},
                          1,
                          snapshot.store_version},
          .target_node_routing_id = {'t'},
          .target_node_generation = 1,
          .application_version = 1,
          .prepare_target = [] (const std::vector<frozen_object_state_t> &,
                                const relocation_payload_manifest_t &)
            -> fw::task_t<relocation_prepare_result_t> { co_return relocation_reason_t::none; },
          .send_state_chunk = [] (const protocol::relocation_state_t &) -> fw::task_t<bool> {
              co_return true;
          },
          .send_relocation_data = [] (const std::vector<protocol::relocation_data_t> &,
                                      const relocation_ingress_batch_t &) -> fw::task_t<bool> {
              co_return true;
          },
          .send_cutover = [&] (const protocol::relocation_cutover_t &) -> fw::task_t<bool> {
              const auto current = co_await repository.read_authority (authority_key);
              captured_version = std::get<fw::authority_snapshot_t> (current).store_version;
              provider.observe (expire_after, conflict, final_join);
              co_return true;
          },
          // Preserve is eligible as soon as Cutover completes.
          .restore_deadline = settlement_deadline_provider_t::clock::time_point::min (),
          .abort_target_before_cutover = [] { return true; }};
        wire.monitoring = fw::test::runtime_failure_monitoring ();
        wire.mesh_name = source.mesh_name;
        wire.policy = fw::detail::factory_relocation_kind_t::recreate;
        const auto move_source = [&] {
            return await_task (relocation.relocate (source, "target", target, 1024 * 1024,
                                                    digest_with (0x41), wire));
        };
        const auto settled = [&] {
            if (!hold_inventory_read)
                return move_source ();
            auto started = held_read.started.get_future ();
            auto moving = std::async (std::launch::async, [&] {
                // A fixture failure before inventory read must also release the observer.
                try {
                    auto result = move_source ();
                    if (!held_read.issued)
                        held_read.started.set_value (std::nullopt);
                    return result;
                }
                catch (...) {
                    if (!held_read.issued)
                        held_read.started.set_value (std::nullopt);
                    throw;
                }
            });
            if (auto read = started.get ()) {
                test.require (moving.wait_for (std::chrono::seconds{0})
                                != std::future_status::ready,
                              "inventory cleanup must suspend at its first provider read");
                delays.request_stop (settlement_deadline_provider_t::clock::time_point::min ());
                held_read.completion.complete (
                  fw::result_t<fw::store_read_result_t>::success (std::move (*read)));
            } else
                test.require (false, "inventory cleanup must submit its first provider read");
            return moving.get ();
        }();

        test.require (captured_version.has_value (), "deadline fixture must reach Cutover");
        if (provider.calls != expected) {
            std::cerr << "source settlement after " << expected.size () << " allowed calls"
                      << " (conflict=" << conflict << ", spot=" << spot << "):";
            for (const auto call : provider.calls)
                std::cerr << ' ' << call;
            std::cerr << '\n';
        }
        test.require (provider.calls == expected,
                      "Stop deadline must suppress subsequent provider submissions");
        test.require (settled.settlement.outcome == expected_outcome,
                      "only an on-time Preserve may settle the source");
        if (expected_outcome == relocation_authority_t::unsettled)
            test.require (settled.terminal == relocation_terminal_t::blocked
                            && settled.reason == relocation_reason_t::authority_unsettled_at_stop,
                          "an unsettled source must reach the Stop terminal");

        provider.observing = false;
        const auto after = std::get<fw::authority_snapshot_t> (
          await_task (repository.read_authority (authority_key)));
        test.require (captured_version && (after.store_version != *captured_version) == applied,
                      "an already submitted Preserve write must retain its Store completion");
        if (hold_inventory_read)
            test.require (std::ranges::any_of (
                            logging.captured_records (),
                            [] (const auto &log) {
                                return log.message == "relocation_inventory_delete_failed"
                                       && std::ranges::any_of (log.fields, [] (const auto &field) {
                                              return field.key == "error"
                                                     && field.value.find (
                                                          "location store operation was cancelled")
                                                          != std::string::npos;
                                          });
                            }),
                          "inventory cleanup must report cancellation");
        delays.stop_and_join ();
    };

    // Both the projection and the CAS read must establish visibility (§3.5).
    // Stop applies between the raw read and its marker read as well.
    const calls_t preserve{"read", "isolation", "lease", "read", "isolation", "lease", "write"};
    for (std::size_t allowed = 0; allowed <= preserve.size (); ++allowed)
        run ({.expire_after = allowed,
              .expected = {preserve.begin (), preserve.begin () + allowed},
              .applied = allowed == preserve.size (),
              .expected_outcome = relocation_authority_t::unsettled});
    run ({.expected = preserve, .applied = true});
    run ({.expire_after = preserve.size (),
          .expected = preserve,
          .applied = true,
          .final_join = true,
          .expected_outcome = relocation_authority_t::unsettled});

    auto retry = preserve;
    // Conflict qualification reads the raw version and lease. The next CAS projects anew.
    retry.insert (retry.end (), {"read", "lease", "read", "isolation", "lease", "write"});
    for (std::size_t allowed = preserve.size (); allowed <= preserve.size () + 2; ++allowed)
        run ({.expire_after = allowed,
              .expected = {retry.begin (), retry.begin () + allowed},
              .conflict = true,
              .expected_outcome = relocation_authority_t::unsettled});
    run ({.expected = retry, .applied = true, .conflict = true});

    // Singleton Spot Preserve removes relocation progress and releases the sealed inventory.
    run ({.expire_after = preserve.size (),
          .expected = preserve,
          .applied = true,
          .spot = true,
          .expected_outcome = relocation_authority_t::unsettled});
    // Preserve has settled before either inventory operation reaches the Stop deadline.
    auto inventory = preserve;
    inventory.push_back ("inventory-read");
    run ({.expected = inventory, .applied = true, .spot = true, .hold_inventory_read = true});
    // The cleanup read itself can also finish at the cutoff. The CAS was
    // acknowledged on time, and no subsequent scan may start.
    run ({.expire_after = inventory.size (), .expected = inventory, .applied = true, .spot = true});
    inventory.push_back ("scan");
    run ({.expire_after = inventory.size (), .expected = inventory, .applied = true, .spot = true});
    // A singleton inventory has payload, membership, page and root records.
    inventory.insert (inventory.end (), 4, "write");
    run ({.expected = inventory, .applied = true, .spot = true});
}

void test_source_settlement_after_subsequent_moves (test_context_t &test)
{
    namespace framework = zlink::framework;
    namespace protocol = framework::runtime::protocol;
    for (const std::string_view scenario :
         {"target", "target-normalized", "chain", "chain-normalized", "return-target",
          "source-restarted", "target-restarted", "different-object", "same-generation",
          "lower-generation", "source-owner", "target-same-generation",
          "target-different-object"}) {
        const bool target_current =
          scenario == "target" || scenario == "target-normalized" || scenario == "return-target";
        const bool invalid = scenario == "different-object" || scenario == "same-generation"
                             || scenario == "lower-generation" || scenario == "source-owner"
                             || scenario == "target-same-generation"
                             || scenario == "target-different-object";
        metric_test::provider_t metric_provider;
        stateful_object_runtime_t objects;
        objects.configure_relocation_state (
          [] (const object_ref_t &, const std::string &, std::stop_token)
            -> zlink::framework::task_t<
              zlink::framework::runtime::stateful::frozen_object_state_t> {
              frozen_object_state_t captured;
              captured.application_state = std::vector<std::uint8_t>{0x41};
              co_return captured;
          },
          [] (const frozen_object_state_t &, const object_ref_t &,
              std::stop_token) -> zlink::framework::task_t<bool> { co_return true; });
        const auto actor = create_actor (objects, "chain-actor");
        public_memory_authority_store_t store;
        store.snapshot = source_relocation_authority (actor, "settlement-metric-mesh",
                                                      std::chrono::system_clock::now ());
        store.retarget_authority_generation_advance = 9;
        auto authority = std::make_shared<public_authority_store_adapter_t> (store);
        auto roots = std::make_shared<memory_relocation_repository_t> ();
        std::mutex delay_mutex;
        framework::detail::delay_owner_t delays (delay_mutex);
        maintenance_runtime_t relocation (objects, authority, roots);
        relocation.bind_delay_owner (delays);
        relocation.configure_metrics (
          std::make_shared<framework::runtime::relocation_metrics_t> (metric_provider.api ()));
        int committed = 0;
        int unavailable = 0;
        int cutover_calls = 0;
        std::vector<std::uint64_t> forwarded_generations;
        relocation.attach_committed_terminal (
          [&] (const object_ref_t &, const auto &) { ++committed; });
        relocation.attach_unavailable_terminal ([&] (const object_ref_t &) { ++unavailable; });
        eligible_relocation_unit_t::canonical_wire_context_t wire{
          .relocation = {0x1878, 1},
          .target_attempt_generation = 1,
          .coordinator = {"source-owner", 1, {'s'}, 1, "1"},
          .target_node_routing_id = {'b'},
          .target_node_generation = 1,
          .application_version = 1,
          .prepare_target = [] (const std::vector<frozen_object_state_t> &,
                                const relocation_payload_manifest_t &)
            -> framework::task_t<relocation_prepare_result_t> {
              co_return relocation_reason_t::none;
          },
          .send_state_chunk = [] (const protocol::relocation_state_t &) -> framework::task_t<bool> {
              co_return true;
          },
          .send_relocation_data =
            [] (const std::vector<protocol::relocation_data_t> &,
                const relocation_ingress_batch_t &) -> framework::task_t<bool> { co_return true; },
          .send_application =
            [&] (const object_ref_t &, const turn_record_t &,
                 std::optional<std::uint64_t> generation) {
                if (generation)
                    forwarded_generations.push_back (*generation);
            },
          .send_cutover = [&] (const protocol::relocation_cutover_t &) -> framework::task_t<bool> {
              ++cutover_calls;
              // Complete A->B->C before the source's first authority read.
              // Provider CAS terminals, rather than elapsed time, establish the order.
              std::vector<framework::location_owner_token_t> owners{{"target-owner", 2}};
              if (!target_current || scenario == "return-target")
                  owners.push_back (scenario == "source-restarted"
                                      ? framework::location_owner_token_t{"source-owner", 4}
                                    : scenario == "target-restarted"
                                      ? framework::location_owner_token_t{"target-owner", 4}
                                      : framework::location_owner_token_t{"next-owner", 3});
              if (scenario == "return-target")
                  owners.push_back ({"target-owner", 2});
              for (const auto &owner : owners) {
                  const auto exchanged = await_task (store.compare_exchange_authority (
                    framework::runtime::actor_authority_key (actor.key),
                    store.snapshot->store_version,
                    framework::authority_retarget_t{
                      {}, {"mesh", framework::node_rid_t::from_string (owner.owner_id), 1, owner}},
                    {}));
                  test.require (std::holds_alternative<framework::authority_stored_t> (exchanged),
                                "chain fixture must commit each owner transition");
              }
              if (scenario == "target-normalized" || scenario == "chain-normalized") {
                  const auto normalized = await_task (store.compare_exchange_authority (
                    framework::runtime::actor_authority_key (actor.key),
                    store.snapshot->store_version, framework::authority_put_t{{}}, {}));
                  test.require (std::holds_alternative<framework::authority_stored_t> (normalized),
                                "chain fixture must normalize authority before source read");
              }
              if (scenario == "different-object")
                  ++store.snapshot->object_generation;
              if (scenario == "same-generation")
                  store.snapshot->authority_owner_generation = actor.authority_owner_generation;
              if (scenario == "lower-generation")
                  store.snapshot->authority_owner_generation = 0;
              if (scenario == "source-owner")
                  store.snapshot->owner = {"source-owner", 1};
              if (scenario == "target-same-generation" || scenario == "target-different-object") {
                  store.snapshot->owner = {"target-owner", 2};
                  if (scenario == "target-same-generation")
                      store.snapshot->authority_owner_generation = actor.authority_owner_generation;
                  else
                      ++store.snapshot->object_generation;
              }
              co_return true;
          },
          .restore_deadline = std::chrono::steady_clock::time_point::max (),
          .abort_target_before_cutover = [] { return true; }};
        wire.monitoring = zlink::framework::test::runtime_failure_monitoring ();
        wire.mesh_name = "settlement-metric-mesh";
        wire.policy = framework::detail::factory_relocation_kind_t::preserve_state;
        const auto result = await_task (relocation.relocate (
          actor, "target-owner", {"target-owner", 2}, 1024 * 1024, digest_with (0x41), wire));
        std::cerr << "source-settlement " << scenario
                  << " terminal=" << static_cast<int> (result.terminal)
                  << " committed=" << committed << " unavailable=" << unavailable
                  << " cutovers=" << cutover_calls
                  << " observed-owner=" << store.snapshot->owner.owner_id << '/'
                  << store.snapshot->owner.lease_generation
                  << " object-generation=" << store.snapshot->object_generation
                  << " source-authority=" << actor.authority_owner_generation
                  << " observed-authority=" << store.snapshot->authority_owner_generation << '\n';
        test.require (cutover_calls == 1 && store.snapshot->store_version != "1",
                      "source settlement fixture must reach the completed target CAS chain");
        test.require (
          result.terminal
            == (invalid ? relocation_terminal_t::data_lost : relocation_terminal_t::completed),
          "source settlement must confirm a chain and reject an invalid tenure");
        test.require (committed == (invalid ? 0 : 1) && unavailable == (invalid ? 1 : 0),
                      "source settlement must apply exactly one committed or failed cleanup");
        const auto metric_data = metric_provider.collect ();
        metric_test::validate_metric_contract (metric_data);
        bool terminal_recorded = false;
        bool interruption_recorded = false;
        for (const auto &metric : metric_data) {
            for (const auto &point : metric.point_data_attr_) {
                if (metric.instrument_descriptor.name_ == "zlink.relocation.completed") {
                    const auto &sum =
                      opentelemetry::nostd::get<metric_test::sdk::SumPointData> (point.point_data);
                    terminal_recorded =
                      opentelemetry::nostd::get<double> (sum.value_) == 1
                      && opentelemetry::nostd::get<std::string> (point.attributes.at ("outcome"))
                           == (invalid ? "failed" : "completed");
                }
                if (metric.instrument_descriptor.name_ == "zlink.relocation.interruption") {
                    const auto &histogram =
                      opentelemetry::nostd::get<metric_test::sdk::HistogramPointData> (
                        point.point_data);
                    interruption_recorded =
                      histogram.count_ == 1
                      && opentelemetry::nostd::get<double> (histogram.sum_) >= 0;
                }
            }
        }
        test.require (terminal_recorded && interruption_recorded,
                      "settlement and cutover must record their own single terminal metric");
        (void) objects.enqueue (actor, turn_domain_t::application, {1, {0x42}});
        const auto claim = objects.try_claim (actor, turn_domain_t::application);
        test.require (claim.first != stateful_error_t::none || !claim.second,
                      "a subsequent owner move must never reopen source dispatch");
        if (claim.second)
            (void) objects.complete_claim (actor, turn_domain_t::application);
        if (!invalid) {
            test.require (forwarded_generations.size () == (target_current ? 1u : 0u),
                          "only the first target's current owner tenure may receive Follow");
            if (target_current && !forwarded_generations.empty ())
                test.require (forwarded_generations.front ()
                                == store.snapshot->authority_owner_generation,
                              "Follow must use the observed current target generation");
        }
        delays.stop_and_join ();
    }
}

} // namespace m6c_test
