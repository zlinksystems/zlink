/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/owner_lease_options.hpp"
#include "../support/spot_host_relocation_fixture.hpp"
#include "../support/aggregate_page_read_fixture.hpp"
#include <zlink/json.hpp>
#include <zlink/framework.hpp>
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/relocation_authority_payload.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include "runtime/host/host_relocation_test_probe.hpp"
#endif
#include <gtest/gtest.h>
#include <chrono>
#include <atomic>
#include <condition_variable>
#include <future>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string_view>
#include <thread>

namespace
{
struct enter_t
{
    static constexpr const char *packet_name = "spotwide-enter";
    std::string spot;
};
}

template <> struct zlink::json::dto_traits<enter_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("spot", &enter_t::spot)};
};

namespace
{

struct where_t
{
    static constexpr const char *packet_name = "spotwide-where";
    std::string spot;
    std::string node;
    std::string handler;
    std::size_t turns = 0;
};
}

template <> struct zlink::json::dto_traits<where_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("spot", &where_t::spot),
                                              zlink::json::field ("node", &where_t::node),
                                              zlink::json::field ("handler", &where_t::handler),
                                              zlink::json::field ("turns", &where_t::turns)};
};

namespace
{

struct prefix_t
{
    static constexpr const char *packet_name = "spot-abort-prefix";
    int value;
};
}

template <> struct zlink::json::dto_traits<prefix_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &prefix_t::value)};
};

namespace
{
namespace unity_spotwide_host_relocation
{
namespace fw = zlink::framework;
using namespace std::chrono_literals;
using fw::test::spot_host_relocation::host_t;
using fw::test::spot_host_relocation::observe;
using fw::test::spot_host_relocation::wait_budget;
constexpr auto mesh_name = "spotwide-relocation";
constexpr auto actor_type = "member";
constexpr auto room_type = "room";
constexpr auto room_id = "relocated-room";
constexpr auto source_rid = "spotwide-source";
constexpr auto target_rid = "spotwide-target";
constexpr auto second_target_rid = "spotwide-target-c";
inline std::function<void (std::string_view)> member_capture_probe;

struct joins_t
{
    std::mutex mutex;
    std::condition_variable changed;
    std::size_t accepted = 0;
    std::size_t spot_admissions = 0;
    std::size_t spot_joins = 0;
    std::size_t spot_leaves = 0;
    std::set<std::string> reject_restore_actor_ids;
};
class member_t final : public fw::actor_t
{
  public:
    member_t (fw::actor_context_t context, joins_t &joins) :
        _context (std::move (context)), _joins (joins)
    {
    }
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }
    std::size_t turns = 0;
    bool reject_restore = false;
    fw::task_t<void> on_join_completed (const fw::actor_join_completion_t &completion) override
    {
        {
            std::lock_guard lock (_joins.mutex);
            if (std::holds_alternative<fw::actor_join_accepted_t> (completion))
                ++_joins.accepted;
        }
        _joins.changed.notify_all ();
        co_return;
    }

  private:
    fw::actor_context_t _context;
    joins_t &_joins;
};
class member_factory_t final : public fw::actor_factory_t<member_t>
{
  public:
    explicit member_factory_t (joins_t &joins) : _joins (joins) {}
    fw::task_t<std::shared_ptr<member_t>> create (fw::actor_context_t context,
                                                  std::stop_token) override
    {
        const auto id = std::string (context.actor_ref ().actor_id ().value ());
        bool reject_restore = false;
        {
            std::lock_guard lock (_joins.mutex);
            reject_restore = _joins.reject_restore_actor_ids.contains (id);
        }
        auto actor = std::make_shared<member_t> (std::move (context), _joins);
        actor->reject_restore = reject_restore;
        co_return actor;
    }

  private:
    joins_t &_joins;
};
class member_state_adapter_t final : public fw::actor_relocation_adapter_t<member_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (member_t &actor, std::stop_token) override
    {
        if (member_capture_probe)
            member_capture_probe (actor.context ().actor_ref ().actor_id ().value ());
        co_return std::vector<std::byte>{static_cast<std::byte> (actor.turns)};
    }
    fw::task_t<void>
    restore (member_t &actor, std::vector<std::byte> state, std::stop_token) override
    {
        if (actor.reject_restore)
            throw std::runtime_error ("restore");
        if (!state.empty ())
            actor.turns = std::to_integer<std::size_t> (state.front ());
        co_return;
    }
};
class entry_t final : public fw::entry_spot_t<member_t>
{
  public:
    explicit entry_t (fw::entry_spot_context_t context) : _context (std::move (context)) {}
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_send<&entry_t::enter> ();
        _context.handlers ().add_actor_request<&entry_t::where> ();
    }
    void enter (member_t &actor, fw::message_context_t &, const enter_t &request)
    {
        actor.context ().join_spot (fw::spot_id_t (request.spot)).defer ();
    }
    where_t where (member_t &actor, fw::message_context_t &, const where_t &)
    {
        return {std::string (_context.spot_id ()),
                std::string (actor.context ().actor_ref ().node_rid ().value ()), "Entry",
                ++actor.turns};
    }
    fw::task_t<fw::actor_create_response_t> on_create_actor (member_t &,
                                                             const fw::message_t &) override
    {
        co_return fw::actor_create_response_t::accept ();
    }
    fw::task_t<void> on_actor_joined (member_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (member_t &) override { co_return; }

  private:
    fw::entry_spot_context_t _context;
};
class room_t final : public fw::spot_t<member_t>
{
  public:
    explicit room_t (fw::spot_context_t context, joins_t *events = nullptr) :
        _context (std::move (context)), _events (events)
    {
    }
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_request<&room_t::where> ();
        _context.handlers ().add_handler<&room_t::prefix> ();
        _context.handlers ().add_handler<&room_t::probe> ();
    }
    void prefix (fw::message_context_t &, const prefix_t &message)
    {
        if (received)
            received (message.value);
    }
    std::function<void (int)> received;
    std::function<void ()> requested;
    std::function<fw::task_t<std::vector<std::byte>> ()> capture;
    std::function<void ()> initialize;

    where_t probe (fw::message_context_t &, const where_t &)
    {
        if (requested)
            requested ();
        return {std::string (_context.spot_id ()), {}, room_type};
    }

    where_t where (member_t &actor, fw::message_context_t &, const where_t &)
    {
        return {std::string (_context.spot_id ()),
                std::string (actor.context ().actor_ref ().node_rid ().value ()), room_type,
                ++actor.turns};
    }
    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &) override
    {
        co_return fw::spot_create_response_t::accept ();
    }
    fw::task_t<void> on_initialize () override
    {
        if (initialize)
            initialize ();
        co_return;
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        if (_events) {
            std::lock_guard lock (_events->mutex);
            ++_events->spot_admissions;
        }
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (member_t &) override
    {
        if (_events) {
            std::lock_guard lock (_events->mutex);
            ++_events->spot_joins;
        }
        co_return;
    }
    fw::task_t<void> on_leave_actor (member_t &) override
    {
        if (_events) {
            std::lock_guard lock (_events->mutex);
            ++_events->spot_leaves;
        }
        co_return;
    }

  private:
    fw::spot_context_t _context;
    joins_t *_events;
};
class room_capture_adapter_t final : public fw::spot_relocation_adapter_t<room_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (room_t &spot, std::stop_token) override
    {
        co_return co_await spot.capture ();
    }
    fw::task_t<void> restore (room_t &, std::vector<std::byte>, std::stop_token) override
    {
        co_return;
    }
};
TEST (SpotRequestAdmission, NewHostRequestsExistingSpotImmediatelyAfterReady)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    std::atomic<unsigned> requests = 0;
    const auto configure = [&] (host_t &host, const char *rid) {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
        host.app.logging ().use_file (std::string (rid) + "-first-request.flow");
        options.add_route_mesh ("request-admission")
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_spot_factory<room_t> (
            room_type,
            [&] (fw::spot_context_t context) {
                auto spot = std::make_shared<room_t> (std::move (context));
                spot->requested = [&] { ++requests; };
                return spot;
            },
            [] (auto &factory) { factory.recreate_on_relocation (); });
    };
    host_t owner, requester;
    configure (owner, "first-request-owner");
    ASSERT_TRUE (owner.start ("spotwide-relocation"));
    auto owner_services = owner.app.advanced ().services ().build_provider ();
    const auto created = owner_services.get_required<fw::spot_manager_t> ()
                           .get_or_create (fw::spot_id_t (room_id), room_type)
                           .async ()
                           .result ();
    ASSERT_TRUE (created);
    ASSERT_EQ (created.value ().state, fw::spot_create_state_t::created);

    configure (requester, "first-request-caller");
    ASSERT_TRUE (requester.start ("spotwide-relocation"));
    auto services = requester.app.advanced ().services ().build_provider ();
    const auto existing = services.get_required<fw::spot_manager_t> ()
                            .get_or_create (fw::spot_id_t (room_id), room_type)
                            .async ()
                            .result ();
    ASSERT_TRUE (existing);
    ASSERT_EQ (existing.value ().state, fw::spot_create_state_t::existing);
    ASSERT_EQ (existing.value ().spot.node_rid ().value (), "first-request-owner");
    auto route = requester.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    const auto reply = route.request_to_spot (fw::spot_id_t (room_id), where_t{})
                         .timeout (wait_budget)
                         .async<where_t> ()
                         .result ();
    ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
    EXPECT_EQ (reply.value ().spot, room_id);
    EXPECT_EQ (requests.load (), 1u);
}

TEST (SpotWideHostRelocation, TargetRejectsChangedCoordinatorFenceBeforeAggregatePrepare)
{
    namespace stateful = fw::runtime::stateful;
    for (const auto changed : {"none", "owner", "lease", "baseline", "attempt"}) {
        SCOPED_TRACE (changed);
        joins_t joins;
        fw::runtime::in_memory_location_store_t store;
        auto locations = std::make_shared<fw::test::paused_aggregate_commit_store_t> (store);
        auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
        const auto configure = [&] (host_t &host, const char *rid) {
            auto &options = host.app.add_zlink_framework ();
            options.configure_locations ().owner_lease_renew_interval =
              std::chrono::milliseconds (10);
            options.configure_locations ().owner_lease_fencing_margin =
              zlink::framework::test::short_owner_lease_fencing_margin;
            options.add_location_store (locations);
            options.add_relocation_store (relocations);
            options.add_route_mesh (mesh_name)
              .set_object_role (fw::object_role_t::server)
              .set_routing_id (zlink::routing_id_t::from (rid))
              .listen ("tcp://127.0.0.1:0")
              .add_entry_spot<entry_t> ([] (fw::entry_spot_context_t context) {
                  return std::make_shared<entry_t> (std::move (context));
              })
              .add_actor_factory<member_t, member_factory_t> (
                actor_type, std::make_shared<member_factory_t> (joins),
                [] (auto &factory) { factory.recreate_on_relocation (); })
              .add_spot_factory<room_t> (
                room_type,
                [] (fw::spot_context_t context) {
                    return std::make_shared<room_t> (std::move (context));
                },
                [] (auto &factory) { factory.recreate_on_relocation (); });
        };
        host_t source, target;
        configure (source, source_rid);
        ASSERT_TRUE (source.start ("spotwide-relocation"));
        auto services = source.app.advanced ().services ().build_provider ();
        ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                       .get_or_create (fw::spot_id_t (room_id), room_type)
                       .async ()
                       .result ());
        ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                       .get_or_create (fw::actor_id_t ("fenced-member"), actor_type)
                       .async ()
                       .result ());
        ASSERT_TRUE (services.get_required<fw::actor_client_t> ()
                       .send (fw::actor_id_t ("fenced-member"), enter_t{room_id})
                       .async ()
                       .result ());
        {
            std::unique_lock lock (joins.mutex);
            ASSERT_TRUE (
              joins.changed.wait_for (lock, wait_budget, [&] { return joins.accepted == 1; }));
        }
        configure (target, target_rid);
        ASSERT_TRUE (target.start ("spotwide-relocation"));
        auto &repository = services.get_required<fw::location_repository_t> ();
        const auto spot = std::get<fw::authority_snapshot_t> (
          repository.read_authority (fw::runtime::spot_authority_key (room_id)).result ().value ());
        const auto actor = std::get<fw::authority_snapshot_t> (
          repository.read_authority (fw::runtime::actor_authority_key ("fenced-member"))
            .result ()
            .value ());
        const auto nodes = repository.list_mesh_nodes (mesh_name).result ().value ();
        const auto destination =
          std::find_if (nodes.items.begin (), nodes.items.end (),
                        [] (const auto &node) { return node.rid.to_string () == target_rid; });
        ASSERT_NE (destination, nodes.items.end ());
        const fw::location_owner_token_t target_owner{destination->owner_id,
                                                      destination->lease_generation};
        const std::vector<stateful::object_ref_t> participants{
          {stateful::object_kind_t::user_spot, room_id, spot.object_generation,
           spot.authority_owner_generation, mesh_name, source_rid},
          {stateful::object_kind_t::actor, "fenced-member", actor.object_generation,
           actor.authority_owner_generation, mesh_name, source_rid}};
        const auto source_generation = spot.allocation.target.node_lifecycle_generation;
        const auto source_node = zlink::routing_id_t::from (source_rid).to_bytes ();
        const fw::runtime::protocol::relocation_prepare_t prepare{
          .relocation = {4718, 2},
          .target_attempt_generation = 1,
          .coordinator = {spot.owner.owner_id,
                          static_cast<std::uint64_t> (spot.owner.lease_generation), source_node,
                          source_generation, spot.store_version},
          .target = {destination->rid.to_bytes (), destination->lifecycle_generation,
                     target_owner.owner_id,
                     static_cast<std::uint64_t> (target_owner.lease_generation)},
          .source_node_routing_id = source_node,
          .source_node_generation = source_generation,
          .application_version = 1};
        auto fence =
          stateful::relocation_authority_fence_t::from_prepare (participants.front (), prepare);
        stateful::public_authority_store_adapter_t authority (repository);
        const auto preparing =
          authority.begin_source_capture (participants, fence, 1).result ().value ();
        ASSERT_TRUE (preparing);
        ASSERT_TRUE (
          authority.capture_source (participants.front (), *preparing).result ().value ());
        ASSERT_TRUE (
          authority.record_target_prepared (participants.front (), prepare).result ().value ());
        if (std::string_view (changed) == "owner")
            fence.source_owner.owner_id += "-other";
        if (std::string_view (changed) == "lease")
            ++fence.source_owner.lease_generation;
        if (std::string_view (changed) == "baseline")
            fence.expected_store_version += "-other";
        stateful::public_aggregate_authority_adapter_t adapter (repository);
        const auto prepared =
          adapter.prepare (participants, target_rid, target_owner, "fenced-unit", 1, {}, fence);
        if (std::string_view (changed) == "attempt") {
            ASSERT_EQ (prepared.status, stateful::aggregate_publish_status_t::prepared);
            const auto spot_key = fw::runtime::spot_authority_key (room_id);
            const auto representative = [&] {
                return std::get<fw::authority_snapshot_t> (
                  repository.read_authority (spot_key).result ().value ());
            };
            const auto inventory_prefix =
              "zlink:v11:aggregate-inventory:"
              + fw::runtime::aggregate_inventory::key_suffix (prepared.fence.durable_fence) + ":";
            const auto inventory_rows = [&] {
                auto page = store.scan ({inventory_prefix, {}, 50}).result ().value ();
                return std::get<fw::store_scan_page_t> (std::move (page)).items;
            };
            const auto inventory = inventory_rows ();
            ASSERT_FALSE (inventory.empty ());
            auto stale_commit = repository.commit_aggregate (prepared.fence.durable_fence);
            fw::test::scope_exit_t release_commit (
              [&] { locations->release.complete (fw::result_t<void>::success ()); });
            ASSERT_TRUE (
              observe ([&] { return locations->commit_waiting.task ().await_ready (); }));
            const auto commit_key = locations->commit_waiting.task ().result ().value ();
            ASSERT_TRUE (commit_key);
            const auto aggregate =
              std::get<fw::store_found_t> (store.read (*commit_key).result ().value ()).value;
            const auto original = representative ();
            auto next = prepare;
            ++next.target_attempt_generation;
            auto other_target = next;
            ++other_target.target.target_node_generation;
            EXPECT_FALSE (authority.record_target_prepared (participants.front (), other_target)
                            .result ()
                            .value ());
            auto skipped = next;
            ++skipped.target_attempt_generation;
            EXPECT_FALSE (
              authority.record_target_prepared (participants.front (), skipped).result ().value ());
            ASSERT_TRUE (
              authority.record_target_prepared (participants.front (), next).result ().value ());
            const auto replacement = representative ();
            EXPECT_EQ (replacement.store_version, original.store_version);
            ASSERT_TRUE (replacement.aggregate && replacement.aggregate->relocation);
            EXPECT_EQ (replacement.aggregate->encoded.at ("relocation")
                         .at ("target")
                         .at ("attemptGeneration"),
                       std::to_string (next.target_attempt_generation));
            EXPECT_TRUE (
              authority.record_target_prepared (participants.front (), next).result ().value ());
            EXPECT_FALSE (
              authority.record_target_prepared (participants.front (), prepare).result ().value ());
            const auto next_fence =
              stateful::relocation_authority_fence_t::from_prepare (participants.front (), next);
            const auto retried = adapter.prepare (participants, target_rid, target_owner,
                                                  "fenced-unit", 1, {}, next_fence);
            ASSERT_EQ (retried.status, stateful::aggregate_publish_status_t::prepared);
            EXPECT_EQ (retried.fence.durable_fence.aggregate_id.value,
                       prepared.fence.durable_fence.aggregate_id.value);
            release_commit.run ();
            EXPECT_EQ (stale_commit.result ().value (), fw::aggregate_commit_result_t::stale);
            EXPECT_FALSE (locations->commit_applied.task ().result ().value ());
            EXPECT_EQ (adapter.commit (prepared.fence).status,
                       stateful::aggregate_publish_status_t::conflict);
            adapter.abort (prepared.fence);
            const auto after =
              std::get<fw::store_found_t> (store.read (*commit_key).result ().value ()).value;
            EXPECT_EQ (after.version.value, aggregate.version.value);
            EXPECT_EQ (after.bytes, aggregate.bytes);
            const auto retained = inventory_rows ();
            ASSERT_EQ (retained.size (), inventory.size ());
            for (std::size_t i = 0; i < inventory.size (); ++i) {
                EXPECT_EQ (retained[i].key.value, inventory[i].key.value);
                EXPECT_EQ (retained[i].value.version.value, inventory[i].value.version.value);
                EXPECT_EQ (retained[i].value.bytes, inventory[i].value.bytes);
            }
            EXPECT_EQ (representative ().owner.owner_id, spot.owner.owner_id);
            EXPECT_EQ (adapter.commit (retried.fence).status,
                       stateful::aggregate_publish_status_t::committed);
            EXPECT_EQ (representative ().owner.owner_id, target_owner.owner_id);
            continue;
        }
        const bool accepted = std::string_view (changed) == "none";
        EXPECT_EQ (prepared.status, accepted ? stateful::aggregate_publish_status_t::prepared
                                             : stateful::aggregate_publish_status_t::conflict);
        if (prepared.status == stateful::aggregate_publish_status_t::prepared)
            adapter.abort (prepared.fence);
        for (const auto &entry : participants) {
            const auto key = entry.kind == stateful::object_kind_t::actor
                               ? fw::runtime::actor_authority_key (entry.key)
                               : fw::runtime::spot_authority_key (entry.key);
            const auto current = std::get<fw::authority_snapshot_t> (
              repository.read_authority (key).result ().value ());
            EXPECT_EQ (current.owner.owner_id, spot.owner.owner_id);
            EXPECT_EQ (current.owner.lease_generation, spot.owner.lease_generation);
            EXPECT_EQ (current.authority_owner_generation, entry.authority_owner_generation);
        }
    }
}

TEST (SpotWideHostRelocation, FrameworkManagedMembersKeepUserSpotHandler)
{
    joins_t joins;
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    std::atomic<bool> actor_committed_before_spot_capture = false;
    fw::location_repository_t *repository = nullptr;
    const auto configure = [&] (host_t &host, const char *rid) {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
        host.app.logging ().use_file (std::string (rid) + ".flow");
        auto mesh = options.add_route_mesh (mesh_name);
        mesh.set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<entry_t> ([] (fw::entry_spot_context_t context) {
              return std::make_shared<entry_t> (std::move (context));
          })
          .add_actor_factory<member_t, member_factory_t> (
            actor_type, std::make_shared<member_factory_t> (joins),
            [] (auto &factory) { factory.recreate_on_relocation (); })
          .add_spot_factory<room_t> (
            room_type,
            [&] (fw::spot_context_t context) {
                auto spot = std::make_shared<room_t> (std::move (context));
                spot->capture = [&] () -> fw::task_t<std::vector<std::byte>> {
                    const auto read = co_await repository->read_authority (
                      fw::runtime::actor_authority_key ("entry-member"));
                    const auto *actor = std::get_if<fw::authority_snapshot_t> (&read);
                    actor_committed_before_spot_capture =
                      actor && actor->allocation.target.node_rid.value () == target_rid;
                    co_return std::vector<std::byte>{};
                };
                return spot;
            },
            [] (auto &factory) {
                factory.template preserve_state_with<room_capture_adapter_t> ();
            });
    };
    host_t source, target;
    configure (source, source_rid);
    ASSERT_TRUE (source.start ("spotwide-relocation"));
    auto services = source.app.advanced ().services ().build_provider ();
    repository = &services.get_required<fw::location_repository_t> ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    auto &client = services.get_required<fw::actor_client_t> ();
    ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (room_id), room_type)
                   .async ()
                   .result ());
    const auto created =
      actors.get_or_create (fw::actor_id_t ("wide-member-2"), actor_type).async ().result ();
    ASSERT_TRUE (created);
    const auto *returning = std::get_if<fw::actor_create_created_t> (&created.value ());
    ASSERT_NE (returning, nullptr);
    ASSERT_EQ (returning->actor.node_rid ().value (), source_rid);
    for (const auto *id : {"wide-member-1", "entry-member"})
        ASSERT_TRUE (actors.get_or_create (fw::actor_id_t (id), actor_type).async ().result ());
    for (const auto *id : {"wide-member-1", "wide-member-2"})
        ASSERT_TRUE (client.send (fw::actor_id_t (id), enter_t{room_id}).async ().result ());
    {
        std::unique_lock lock (joins.mutex);
        ASSERT_TRUE (
          joins.changed.wait_for (lock, wait_budget, [&] { return joins.accepted == 2; }));
    }
    for (const auto *id : {"wide-member-1", "wide-member-2"}) {
        const auto before = client.request (fw::actor_id_t (id), where_t{})
                              .timeout (wait_budget)
                              .async<where_t> ()
                              .result ();
        ASSERT_TRUE (before);
        ASSERT_EQ (before.value ().spot, room_id);
        ASSERT_EQ (before.value ().handler, room_type);
        ASSERT_EQ (before.value ().node, source_rid);
    }
    configure (target, target_rid);
    ASSERT_TRUE (target.start ("spotwide-relocation"));
    fw::detail::spot_node_runtime_t target_spots (
      fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ())
        .front ()
        ->spot_state);
    // The Actor previously left this node for an intermediate host and has since moved again.
    target_spots.record_actor_route (returning->actor,
                                     {fw::node_rid_t::from_string ("intermediate-host"),
                                      fw::spot_id_t ("previous-room"), room_type});
    auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
    ASSERT_TRUE (observe ([&] { return routes.snapshot (mesh_name)->ready_peer_count == 1; }));
    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);
    EXPECT_TRUE (actor_committed_before_spot_capture.load ());
    auto target_services = target.app.advanced ().services ().build_provider ();
    auto &target_client = target_services.get_required<fw::actor_client_t> ();
    const auto target_spot_authority = std::get<fw::authority_snapshot_t> (
      repository->read_authority (fw::runtime::spot_authority_key (room_id)).result ().value ());
    ASSERT_EQ (target_spot_authority.allocation.target.node_rid.value (), target_rid);
    ASSERT_NE (target_spot_authority.object_generation, 0u);
    for (const auto *id : {"wide-member-1", "wide-member-2", "entry-member"}) {
        const auto after = target_client.request (fw::actor_id_t (id), where_t{})
                             .timeout (wait_budget)
                             .async<where_t> ()
                             .result ();
        ASSERT_TRUE (after) << id;
        EXPECT_EQ (after.value ().node, target_rid) << id;
        const auto actor_authority = std::get<fw::authority_snapshot_t> (
          repository->read_authority (fw::runtime::actor_authority_key (id)).result ().value ());
        const auto actor_payload = fw::runtime::decode_actor_authority_payload (
          actor_authority.payload, actor_authority.object_generation, id);
        ASSERT_TRUE (actor_payload) << id;
        if (std::string_view (id) == "entry-member") {
            EXPECT_EQ (after.value ().handler, "Entry");
            EXPECT_NE (after.value ().spot, room_id);
            EXPECT_EQ (actor_payload->spot_id, after.value ().spot);
            EXPECT_NE (actor_payload->spot_generation, 0u);
            EXPECT_EQ (actor_payload->spot_kind, fw::runtime::actor_authority_spot_kind_t::entry);
        } else {
            EXPECT_EQ (after.value ().handler, room_type) << id;
            EXPECT_EQ (after.value ().spot, room_id) << id;
            EXPECT_EQ (actor_payload->spot_id, room_id) << id;
            EXPECT_EQ (actor_payload->spot_generation, target_spot_authority.object_generation)
              << id;
            EXPECT_EQ (actor_payload->spot_kind, fw::runtime::actor_authority_spot_kind_t::user)
              << id;
        }
    }
    std::lock_guard lock (joins.mutex);
    EXPECT_EQ (joins.accepted, 2u);
}
TEST (SpotWideHostRelocation, GetOrCreateReturnsExistingRelocationTarget)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    std::atomic<unsigned> factory_calls = 0;
    const auto configure = [&] (host_t &host, const char *rid) {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
        host.app.logging ().use_file (std::string (rid) + "-existing.flow");
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_spot_factory<room_t> (
            room_type,
            [&] (fw::spot_context_t context) {
                ++factory_calls;
                return std::make_shared<room_t> (std::move (context));
            },
            [] (auto &factory) { factory.recreate_on_relocation (); });
    };
    host_t source, target;
    configure (source, source_rid);
    ASSERT_TRUE (source.start ("spotwide-relocation"));
    auto services = source.app.advanced ().services ().build_provider ();
    const auto created = services.get_required<fw::spot_manager_t> ()
                           .get_or_create (fw::spot_id_t (room_id), room_type)
                           .async ()
                           .result ();
    ASSERT_TRUE (created);
    ASSERT_EQ (created.value ().state, fw::spot_create_state_t::created);
    ASSERT_EQ (created.value ().spot.node_rid ().value (), source_rid);
    configure (target, target_rid);
    ASSERT_TRUE (target.start ("spotwide-relocation"));
    ASSERT_TRUE (observe ([&] {
        return services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->ready_peer_count
               == 1;
    }));
    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated);
    const auto read = services.get_required<fw::location_repository_t> ()
                        .read_authority (fw::runtime::spot_authority_key (fw::spot_id_t (room_id)))
                        .result ();
    ASSERT_TRUE (read);
    const auto *current = std::get_if<fw::authority_snapshot_t> (&read.value ());
    ASSERT_NE (current, nullptr);
    ASSERT_EQ (current->allocation.state, fw::placement_allocation_state_t::active);
    ASSERT_EQ (current->allocation.target.node_rid.value (), target_rid);
    EXPECT_FALSE (fw::runtime::stateful::authority_relocation_payload_codec_t::decode (*current));
    const auto ready = fw::runtime::decode_direct_user_spot_authority_payload (current->payload);
    ASSERT_TRUE (ready);
    ASSERT_EQ (ready->state, fw::runtime::user_spot_authority_state_t::ready);
    ASSERT_EQ (ready->node_rid.value (), current->allocation.target.node_rid.value ());
    const auto calls_after_relocation = factory_calls.load ();
    ASSERT_EQ (calls_after_relocation, 2u);
    auto target_services = target.app.advanced ().services ().build_provider ();
    const auto existing = target_services.get_required<fw::spot_manager_t> ()
                            .get_or_create (fw::spot_id_t (room_id), room_type)
                            .async ()
                            .result ();
    ASSERT_TRUE (existing) << (existing.error () ? existing.error ()->what () : "");
    EXPECT_EQ (existing.value ().state, fw::spot_create_state_t::existing);
    EXPECT_EQ (existing.value ().spot.spot_id (), fw::spot_id_t (room_id));
    EXPECT_EQ (existing.value ().spot.mesh_name (), current->allocation.target.mesh_name);
    EXPECT_EQ (existing.value ().spot.node_rid ().value (),
               current->allocation.target.node_rid.value ());
    EXPECT_EQ (existing.value ().spot.object_generation (), current->object_generation);
    EXPECT_EQ (current->object_generation, created.value ().spot.object_generation ());
    EXPECT_EQ (factory_calls.load (), calls_after_relocation);
}

TEST (SpotWideHostRelocation, RestoreDeadlinePreservesSourceWhileAggregateCommitIsHeld)
{
    using namespace fw::runtime;
    joins_t joins;
    in_memory_location_store_t store;
    auto locations = std::make_shared<fw::test::paused_aggregate_commit_store_t> (store);
    auto relocations = std::make_shared<in_memory_relocation_store_t> ();
    const auto configure = [&] (host_t &host, const char *rid) {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
        host.app.logging ().use_file (std::string (rid) + "-preserve.flow");
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<entry_t> ([] (fw::entry_spot_context_t context) {
              return std::make_shared<entry_t> (std::move (context));
          })
          .add_actor_factory<member_t, member_factory_t> (
            actor_type, std::make_shared<member_factory_t> (joins),
            [] (auto &factory) { factory.recreate_on_relocation (); })
          .add_spot_factory<room_t> (
            room_type,
            [] (fw::spot_context_t context) {
                return std::make_shared<room_t> (std::move (context));
            },
            [] (auto &factory) { factory.recreate_on_relocation (); });
    };
    host_t source, target;
    fw::test::scope_exit_t release_commit (
      [&] { locations->release.complete (fw::result_t<void>::success ()); });
    configure (source, source_rid);
    source.start ();
    ASSERT_TRUE (observe ([&] { return source.app.is_ready (); }));
    auto services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (room_id), room_type)
                   .async ()
                   .result ());
    const fw::actor_id_t actor_id ("preserved-member");
    ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                   .get_or_create (actor_id, actor_type)
                   .async ()
                   .result ());
    ASSERT_TRUE (services.get_required<fw::actor_client_t> ()
                   .send (actor_id, enter_t{room_id})
                   .async ()
                   .result ());
    {
        std::unique_lock lock (joins.mutex);
        ASSERT_TRUE (
          joins.changed.wait_for (lock, wait_budget, [&] { return joins.accepted == 1; }));
    }
    configure (target, target_rid);
    target.start ();
    ASSERT_TRUE (observe ([&] { return target.app.is_ready (); }));
    auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
    ASSERT_TRUE (observe ([&] { return routes.snapshot (mesh_name)->ready_peer_count == 1; }));

    const auto key = spot_authority_key (room_id);
    provider_location_repository_t repository (*locations);
    const auto read_authority = [&] {
        return std::get<fw::authority_snapshot_t> (
          repository.read_authority (key).result ().value ());
    };
    // The observation window includes the source's first settlement poll after Restore expires.
    auto moving =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 1s});
    ASSERT_TRUE (observe ([&] { return locations->commit_waiting.task ().await_ready (); }))
      << "Target did not submit the aggregate commit";
    const auto marker = *locations->commit_waiting.task ().result ().value ();
    const auto read_record = [&] (const fw::store_key_t &record_key) {
        const auto read = store.read (record_key).result ().value ();
        return nlohmann::json::parse (std::get<fw::store_found_t> (read).value.bytes);
    };
    const auto read_capacity = [&] (const char *rid) -> std::optional<fw::placement_capacity_t> {
        const auto page = repository.list_mesh_nodes (mesh_name).result ().value ();
        const auto descriptor = std::ranges::find (page.items, zlink::routing_id_t::from (rid),
                                                   &fw::mesh_node_descriptor_t::rid);
        if (descriptor == page.items.end ())
            return std::nullopt;
        return descriptor->capacity;
    };
    const auto before = read_authority ();
    ASSERT_TRUE (before.aggregate && before.aggregate->relocation);
    ASSERT_EQ (before.aggregate->relocation->phase, "prepared");
    ASSERT_EQ (read_record (marker).at ("state"), "prepared");
    const auto actor = std::get<fw::authority_snapshot_t> (
      repository.read_authority (actor_authority_key (actor_id.value ())).result ().value ());
    const auto suffix = before.aggregate->relocation->relocation_id + ":1";
    const auto read_sealed_payload = [&] (const fw::authority_snapshot_t &participant) {
        const auto index = participant.aggregate->encoded.at ("index").get<std::size_t> ();
        const auto read = store
                            .read ({"zlink:v11:aggregate-inventory:" + suffix + ":participant:"
                                    + std::to_string (index) + ":authorityPayload"})
                            .result ()
                            .value ();
        return std::get<fw::store_found_t> (read).value.bytes;
    };
    ASSERT_TRUE (actor.aggregate);
    EXPECT_EQ (read_sealed_payload (before), before.payload) << "sealed Spot source bytes";
    EXPECT_EQ (read_sealed_payload (actor), actor.payload) << "sealed Actor source bytes";
    const auto target_before = read_capacity (target_rid);
    ASSERT_TRUE (target_before);
    ASSERT_EQ (target_before->spots.reserved, 1);
    ASSERT_EQ (target_before->actors.reserved, 1);
    const auto source_before = read_capacity (source_rid);
    ASSERT_TRUE (source_before);

    ASSERT_TRUE (observe ([&] { return read_record (marker).at ("state") == "aborted"; }))
      << "Source Preserve did not abort the aggregate at the Restore deadline";
    const auto after = read_authority ();
    ASSERT_TRUE (after.aggregate && after.aggregate->relocation);
    EXPECT_EQ (after.aggregate->relocation->phase, "aborted");
    EXPECT_NE (after.store_version, before.store_version);
    EXPECT_EQ (after.owner.owner_id, before.owner.owner_id);
    EXPECT_EQ (after.owner.lease_generation, before.owner.lease_generation);
    EXPECT_EQ (after.object_generation, before.object_generation);
    EXPECT_EQ (after.authority_owner_generation, before.authority_owner_generation);
    EXPECT_EQ (after.payload, before.payload);
    const auto source_after = read_capacity (source_rid);
    ASSERT_TRUE (source_after);
    EXPECT_EQ (source_after->spots.reserved, source_before->spots.reserved);
    EXPECT_EQ (source_after->spots.active, source_before->spots.active);
    EXPECT_EQ (source_after->actors.reserved, source_before->actors.reserved);
    EXPECT_EQ (source_after->actors.active, source_before->actors.active);
    ASSERT_EQ (source_after->spot_types.size (), source_before->spot_types.size ());
    for (std::size_t index = 0; index < source_after->spot_types.size (); ++index) {
        const auto &before_type = source_before->spot_types[index];
        const auto &after_type = source_after->spot_types[index];
        EXPECT_EQ (after_type.stable_type, before_type.stable_type);
        EXPECT_EQ (after_type.object_kind, before_type.object_kind);
        EXPECT_EQ (after_type.usage.reserved, before_type.usage.reserved);
        EXPECT_EQ (after_type.usage.active, before_type.usage.active);
        EXPECT_EQ (after_type.usage.limit, before_type.usage.limit);
    }
    EXPECT_EQ (source_after->spots.limit, source_before->spots.limit);
    EXPECT_EQ (source_after->actors.limit, source_before->actors.limit);
    const auto target_after = read_capacity (target_rid);
    ASSERT_TRUE (target_after);
    EXPECT_EQ (target_after->spots.reserved, 0);
    EXPECT_EQ (target_after->spots.active, 0);
    EXPECT_EQ (target_after->actors.reserved, 0);
    EXPECT_EQ (target_after->actors.active, 0);
    release_commit.run ();
    ASSERT_TRUE (observe ([&] { return locations->commit_applied.task ().await_ready (); }));
    EXPECT_FALSE (locations->commit_applied.task ().result ().value ());
    ASSERT_TRUE (observe ([&] { return moving.await_ready (); }));
    EXPECT_EQ (read_authority ().store_version, after.store_version);
}

TEST (SpotWideHostRelocation, AbortRunsAcceptedSpotPrefixWithoutNewIngress)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    fw::task_completion_source_t<void> capturing, release;
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<int> executed;
    const auto capture = [&] () -> fw::task_t<std::vector<std::byte>> {
        capturing.complete (fw::result_t<void>::success ());
        co_await release.task ();
        throw std::runtime_error ("intentional source capture failure");
        co_return std::vector<std::byte>{};
    };
    const auto configure = [&] (host_t &host, const char *rid) {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::detailed);
        host.app.logging ().use_file (std::string (rid) + "-abort.flow");
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_spot_factory<room_t> (
            room_type,
            [&] (fw::spot_context_t context) {
                auto spot = std::make_shared<room_t> (std::move (context));
                spot->capture = capture;
                spot->received = [&] (int value) {
                    std::lock_guard lock (mutex);
                    executed.push_back (value);
                    changed.notify_all ();
                };
                return spot;
            },
            [] (auto &factory) {
                factory.template preserve_state_with<room_capture_adapter_t> ();
            });
    };
    host_t source, target;
    struct release_capture_t
    {
        fw::task_completion_source_t<void> &release;
        ~release_capture_t ()
        {
            if (!release.task ().await_ready ())
                release.complete (fw::result_t<void>::success ());
        }
    } release_capture{release};
    configure (source, "abort-source");
    ASSERT_TRUE (source.start ("spotwide-relocation"));
    auto services = source.app.advanced ().services ().build_provider ();
    const auto created = services.get_required<fw::spot_manager_t> ()
                           .get_or_create (fw::spot_id_t (room_id), room_type)
                           .async ()
                           .result ();
    ASSERT_TRUE (created);
    ASSERT_EQ (created.value ().spot.node_rid ().value (), "abort-source");
    configure (target, "abort-target");
    ASSERT_TRUE (target.start ("spotwide-relocation"));
    ASSERT_TRUE (observe ([&] {
        return services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->ready_peer_count
               == 1;
    }));
    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (source.app.advanced ().zlink ()).front ();
    const auto gate = fw::detail::spot_node_runtime_t (registration->spot_state)
                        .spot_execution_queue (room_id)
                        .result ()
                        .value ();
    ASSERT_TRUE (gate);
    gate->set_application_start_policy ([] (const auto &) { return false; });
    auto client = source.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    for (int value : {1, 2}) {
        const auto sent =
          client.send_to_spot (fw::spot_id_t (room_id), prefix_t{value}).async ().result ();
        ASSERT_TRUE (sent) << static_cast<int> (sent.error_kind ()) << " "
                           << (sent.error () ? sent.error ()->what () : "");
    }
    ASSERT_TRUE (observe (
      [&] { return gate->pending_count (fw::runtime::serial_work_lane_t::application) == 2; }));
    auto moving = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    ASSERT_TRUE (observe ([&] { return capturing.task ().await_ready (); }));
    gate->set_application_start_policy ([] (const auto &) { return true; });
    release.complete (fw::result_t<void>::success ());
    const auto result = moving.result ();
    ASSERT_TRUE (result);
    EXPECT_EQ (result.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (result.value ().reason, fw::relocation_reason_t::relocation_failed);
    std::unique_lock lock (mutex);
    ASSERT_TRUE (changed.wait_for (lock, wait_budget, [&] { return executed.size () == 2; }));
    EXPECT_EQ (executed, (std::vector<int>{1, 2}));
}

TEST (SpotWideHostRelocation, SourceNodeReachesUserSpotRightAfterRelocation)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    std::atomic<unsigned> source_requests = 0;
    std::atomic<unsigned> target_requests = 0;
    const auto configure = [&] (host_t &host, const char *rid) {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.configure_locations ().route_cache_max_age = 15s;
        options.configure_locations ().message_follow_duration = 30s;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_spot_factory<room_t> (
            room_type,
            [&, rid = std::string (rid)] (fw::spot_context_t context) {
                auto spot = std::make_shared<room_t> (std::move (context));
                spot->requested = [&, rid] {
                    if (rid == source_rid)
                        ++source_requests;
                    else
                        ++target_requests;
                };
                return spot;
            },
            [] (auto &factory) { factory.recreate_on_relocation (); });
    };
    host_t source, target;
    configure (source, source_rid);
    ASSERT_TRUE (source.start ("spotwide-relocation"));
    auto source_services = source.app.advanced ().services ().build_provider ();
    const auto created = source_services.get_required<fw::spot_manager_t> ()
                           .get_or_create (fw::spot_id_t (room_id), room_type)
                           .async ()
                           .result ();
    ASSERT_TRUE (created);
    ASSERT_EQ (created.value ().state, fw::spot_create_state_t::created);
    auto source_client = source.app.advanced ().zlink ().route_client (
      source_services.get_required<fw::serializer_registry_t> ());
    // Populate source's positive route cache before relocation.
    const auto before = source_client.request_to_spot (fw::spot_id_t (room_id), where_t{})
                          .timeout (wait_budget)
                          .async<where_t> ()
                          .result ();
    ASSERT_TRUE (before) << (before.error () ? before.error ()->what () : "");
    ASSERT_EQ (source_requests.load (), 1u);

    configure (target, target_rid);
    ASSERT_TRUE (target.start ("spotwide-relocation"));
    ASSERT_TRUE (observe ([&] {
        return source_services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->ready_peer_count
               == 1;
    }));
    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);

    const auto first = source_client.request_to_spot (fw::spot_id_t (room_id), where_t{})
                         .timeout (wait_budget)
                         .async<where_t> ()
                         .result ();
    ASSERT_TRUE (first) << (first.error () ? first.error ()->what () : "");
    EXPECT_EQ (first.value ().spot, room_id);
    EXPECT_EQ (source_requests.load (), 1u);
    EXPECT_EQ (target_requests.load (), 1u);

    auto &source_resolver =
      source_services.get_required<fw::runtime::store_location_resolvers_t> ();
    ASSERT_TRUE (observe ([&] {
        const auto resolved = source_resolver.resolve_spot_address ({}, room_id).result ();
        return resolved && resolved.value ()
               && resolved.value ()->node_rid.to_string () == target_rid;
    }));
    const auto second = source_client.request_to_spot (fw::spot_id_t (room_id), where_t{})
                          .timeout (wait_budget)
                          .async<where_t> ()
                          .result ();
    ASSERT_TRUE (second) << (second.error () ? second.error ()->what () : "");
    EXPECT_EQ (second.value ().spot, room_id);
    EXPECT_EQ (source_requests.load (), 1u);
    EXPECT_EQ (target_requests.load (), 2u);
}

TEST (SpotWideHostRelocation, ObserverFollowsRelocatedUserSpotAndInvalidatesRouteCache)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    std::atomic<unsigned> source_requests = 0;
    std::atomic<unsigned> target_requests = 0;
    const auto configure = [&] (host_t &host, const char *rid) {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.configure_locations ().route_cache_max_age = 15s;
        options.configure_locations ().message_follow_duration = 30s;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        if (std::string_view (rid) == "spotwide-observer") {
            options.add_route_mesh (mesh_name)
              .set_object_role (fw::object_role_t::client)
              .set_routing_id (zlink::routing_id_t::from (rid))
              .listen ("tcp://127.0.0.1:0");
            return;
        }
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_spot_factory<room_t> (
            room_type,
            [&, rid = std::string (rid)] (fw::spot_context_t context) {
                auto spot = std::make_shared<room_t> (std::move (context));
                spot->requested = [&, rid] {
                    if (rid == source_rid)
                        ++source_requests;
                    else if (rid == target_rid)
                        ++target_requests;
                };
                return spot;
            },
            [] (auto &factory) { factory.recreate_on_relocation (); });
    };
    host_t source, target, observer;
    configure (source, source_rid);
    ASSERT_TRUE (source.start ("spotwide-relocation"));
    auto source_services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (source_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (room_id), room_type)
                   .async ()
                   .result ());
    configure (observer, "spotwide-observer");
    ASSERT_TRUE (observer.start ("spotwide-relocation"));
    auto observer_services = observer.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (observe ([&] {
        return observer_services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->ready_peer_count
               == 1;
    }));
    auto observer_spot =
      fw::detail::spot_node_runtime_t::from (observer.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (observer_spot);
    auto &observer_authority =
      observer_services.get_required<fw::runtime::store_location_resolvers_t> ();
    struct invalidation_spy_t final : fw::runtime::spot_address_resolver_t
    {
        explicit invalidation_spy_t (fw::runtime::spot_address_resolver_t &inner) : inner (inner) {}
        fw::task_t<std::optional<fw::runtime::spot_address_t>>
        resolve_spot_address (std::string mesh, std::string spot) override
        {
            return resolve_spot_address (std::move (mesh), std::move (spot), false);
        }
        fw::task_t<std::optional<fw::runtime::spot_address_t>>
        resolve_spot_address (std::string mesh, std::string spot, bool instance_intent) override
        {
            auto resolved = co_await inner.resolve_spot_address (std::move (mesh), std::move (spot),
                                                                 instance_intent);
            if (resolved) {
                std::lock_guard lock (mutex);
                resolved_targets.push_back (resolved->node_rid.to_string ());
            }
            co_return resolved;
        }
        void invalidate_spot_address (std::string_view spot) override
        {
            inner.invalidate_spot_address (spot);
        }
        bool
        invalidate_spot_address_if_matches (std::string_view spot,
                                            const fw::runtime::spot_address_t &expected) override
        {
            const bool removed = inner.invalidate_spot_address_if_matches (spot, expected);
            if (removed) {
                std::lock_guard lock (mutex);
                invalidated.push_back (expected);
                changed.notify_all ();
            }
            return removed;
        }
        void invalidate_all_routes_after_store_recovery () override
        {
            inner.invalidate_all_routes_after_store_recovery ();
        }

        fw::runtime::spot_address_resolver_t &inner;
        std::mutex mutex;
        std::condition_variable changed;
        std::vector<fw::runtime::spot_address_t> invalidated;
        std::vector<std::string> resolved_targets;
    };
    auto spy = std::make_shared<invalidation_spy_t> (observer_authority);
    observer_spot->bind_spot_location_resolver (spy);
    auto observer_native = observer_spot->native_node ();
    ASSERT_TRUE (observer_native);
    std::mutex notices_mutex;
    std::condition_variable notices_changed;
    std::vector<fw::runtime::protocol::message_follow_notice_t> notices;
    observer_native->configure_message_follow_handler (
      [&, observer_spot] (const fw::runtime::protocol::message_follow_notice_t &notice) mutable {
          {
              std::lock_guard lock (notices_mutex);
              notices.push_back (notice);
              notices_changed.notify_all ();
          }
          observer_spot->invalidate_message_follow_route (notice);
      });
    fw::test::scope_exit_t reset_notice_handler ([observer_native, observer_spot] {
        observer_native->configure_message_follow_handler (
          [observer_spot] (const fw::runtime::protocol::message_follow_notice_t &notice) mutable {
              observer_spot->invalidate_message_follow_route (notice);
          });
    });
    auto observer_channel =
      fw::detail::channel_runtime_t::from (observer.app.advanced ().zlink ().message_bus ());
    observer_channel.bind_spot_address_resolver (spy);
    auto observer_client = observer.app.advanced ().zlink ().route_client (
      observer_services.get_required<fw::serializer_registry_t> ());
    const auto before = observer_client.request_to_spot (fw::spot_id_t (room_id), where_t{})
                          .timeout (wait_budget)
                          .async<where_t> ()
                          .result ();
    ASSERT_TRUE (before) << (before.error () ? before.error ()->what () : "");
    ASSERT_EQ (source_requests.load (), 1u);

    configure (target, target_rid);
    ASSERT_TRUE (target.start ("spotwide-relocation"));
    ASSERT_TRUE (observe ([&] {
        return source_services.get_required<fw::route_mesh_runtime_t> ()
                   .snapshot (mesh_name)
                   ->ready_peer_count
                 == 2
               && observer_services.get_required<fw::route_mesh_runtime_t> ()
                      .snapshot (mesh_name)
                      ->ready_peer_count
                    == 2;
    }));
    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);

    const auto first = observer_client.request_to_spot (fw::spot_id_t (room_id), where_t{})
                         .timeout (wait_budget)
                         .async<where_t> ()
                         .result ();
    ASSERT_TRUE (first) << (first.error () ? first.error ()->what () : "");
    EXPECT_EQ (source_requests.load (), 1u);
    EXPECT_EQ (target_requests.load (), 1u);
    {
        std::unique_lock lock (notices_mutex);
        ASSERT_TRUE (
          notices_changed.wait_for (lock, wait_budget, [&] { return !notices.empty (); }));
        const auto &notice = notices.front ();
        const auto *source_fence =
          std::get_if<fw::runtime::protocol::spot_route_fence_t> (&notice.source);
        const auto *target_fence =
          std::get_if<fw::runtime::protocol::spot_route_fence_t> (&notice.target);
        ASSERT_NE (source_fence, nullptr);
        ASSERT_NE (target_fence, nullptr);
        EXPECT_EQ (source_fence->spot_id, room_id);
        EXPECT_EQ (source_fence->target_node_routing_id,
                   zlink::routing_id_t::from (source_rid).to_bytes ());
        EXPECT_NE (source_fence->object_generation, 0u);
        EXPECT_NE (source_fence->target_node_generation, 0u);
        EXPECT_NE (source_fence->authority_owner_generation, 0u);
        EXPECT_NE (source_fence->owner_lease_generation, 0u);
        EXPECT_EQ (target_fence->spot_id, room_id);
        EXPECT_EQ (target_fence->object_generation, source_fence->object_generation);
        EXPECT_EQ (target_fence->target_node_routing_id,
                   zlink::routing_id_t::from (target_rid).to_bytes ());
        EXPECT_NE (target_fence->target_node_generation, 0u);
        EXPECT_GT (target_fence->authority_owner_generation,
                   source_fence->authority_owner_generation);
        EXPECT_NE (target_fence->owner_lease_generation, 0u);
        EXPECT_EQ (notice.hop_count, 1u);
        EXPECT_EQ (notice.queued_messages, 1u);
        EXPECT_GT (notice.queued_bytes, 0u);
        EXPECT_TRUE (notice.original_operation.high != 0 || notice.original_operation.low != 0);
        EXPECT_NE (notice.original_reply_route_id, 0u);
    }
    {
        std::unique_lock lock (spy->mutex);
        ASSERT_TRUE (
          spy->changed.wait_for (lock, wait_budget, [&] { return !spy->invalidated.empty (); }));
        const auto &expected = spy->invalidated.front ();
        EXPECT_EQ (expected.spot_id, room_id);
        EXPECT_EQ (expected.node_rid.to_string (), source_rid);
        EXPECT_NE (expected.node_generation, 0u);
        EXPECT_NE (expected.object_generation, 0u);
        EXPECT_NE (expected.authority_owner_generation, 0u);
        EXPECT_GT (expected.owner.lease_generation, 0);
    }

    const auto second = observer_client.request_to_spot (fw::spot_id_t (room_id), where_t{})
                          .timeout (wait_budget)
                          .async<where_t> ()
                          .result ();
    ASSERT_TRUE (second) << (second.error () ? second.error ()->what () : "");
    EXPECT_EQ (target_requests.load (), 2u);
    {
        std::lock_guard lock (spy->mutex);
        ASSERT_GE (spy->resolved_targets.size (), 3u);
        EXPECT_EQ (spy->resolved_targets[0], source_rid);
        EXPECT_EQ (spy->resolved_targets[1], source_rid);
        EXPECT_EQ (spy->resolved_targets[2], target_rid);
    }
}

TEST (PerActorHostRelocation, HostRelocationKeepsMembersAndApplicationState)
{
    joins_t joins;
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    const auto configure = [&] (host_t &host, const char *rid) {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<entry_t> ([] (fw::entry_spot_context_t context) {
              return std::make_shared<entry_t> (std::move (context));
          })
          .add_actor_factory<member_t, member_factory_t> (
            actor_type, std::make_shared<member_factory_t> (joins),
            [] (auto &factory) { factory.template preserve_state_with<member_state_adapter_t> (); })
          .add_spot_factory<room_t> (
            room_type,
            [&] (fw::spot_context_t context) {
                return std::make_shared<room_t> (std::move (context), &joins);
            },
            [] (auto &factory) {
                factory.set_execution_mode (fw::user_spot_execution_mode_t::per_actor);
                factory.recreate_on_relocation ();
            });
    };
    host_t source, target, second_target;
    configure (source, source_rid);
    ASSERT_TRUE (source.start (mesh_name));
    auto services = source.app.advanced ().services ().build_provider ();
    auto &spots = services.get_required<fw::spot_manager_t> ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    auto &client = services.get_required<fw::actor_client_t> ();
    ASSERT_TRUE (spots.get_or_create (fw::spot_id_t (room_id), room_type).async ().result ());
    for (const auto *id : {"per-actor-a", "per-actor-b"}) {
        ASSERT_TRUE (actors.get_or_create (fw::actor_id_t (id), actor_type).async ().result ());
        ASSERT_TRUE (client.send (fw::actor_id_t (id), enter_t{room_id}).async ().result ());
    }
    {
        std::unique_lock lock (joins.mutex);
        ASSERT_TRUE (
          joins.changed.wait_for (lock, wait_budget, [&] { return joins.accepted == 2; }));
    }
    for (const auto *id : {"per-actor-a", "per-actor-b"}) {
        const auto before = client.request (fw::actor_id_t (id), where_t{})
                              .timeout (wait_budget)
                              .async<where_t> ()
                              .result ();
        ASSERT_TRUE (before);
        ASSERT_EQ (before.value ().spot, room_id);
        ASSERT_EQ (before.value ().handler, room_type);
        ASSERT_EQ (before.value ().turns, 1u);
    }
    configure (target, target_rid);
    ASSERT_TRUE (target.start (mesh_name));
    configure (second_target, second_target_rid);
    ASSERT_TRUE (second_target.start (mesh_name));
    ASSERT_TRUE (observe ([&] {
        return services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->ready_peer_count
               == 2;
    }));
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    std::mutex probe_mutex;
    std::condition_variable probe_changed;
    bool actor_settled = false;
    bool continue_relocation = false;
    fw::runtime::actor_settlement_probe = [&] (auto &) {
        std::unique_lock lock (probe_mutex);
        if (actor_settled)
            return;
        actor_settled = true;
        probe_changed.notify_all ();
        probe_changed.wait (lock, [&] { return continue_relocation; });
    };
    std::optional<fw::result_t<fw::relocation_result_t>> relocation_result;
    auto moving = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    std::thread relocation_thread ([&] { relocation_result.emplace (moving.result ()); });
    fw::test::scope_exit_t release_relocation ([&] {
        {
            std::lock_guard lock (probe_mutex);
            continue_relocation = true;
        }
        probe_changed.notify_all ();
        if (relocation_thread.joinable ())
            relocation_thread.join ();
        fw::runtime::actor_settlement_probe = {};
    });
    {
        std::unique_lock lock (probe_mutex);
        ASSERT_TRUE (probe_changed.wait_for (lock, wait_budget, [&] { return actor_settled; }));
    }
    const auto spot_in_flight = std::get<fw::authority_snapshot_t> (
      services.get_required<fw::location_repository_t> ()
        .read_authority (fw::runtime::spot_authority_key (room_id))
        .result ()
        .value ());
    const auto shell_target_in_flight = spot_in_flight.allocation.target.node_rid.value ();
    ASSERT_TRUE (shell_target_in_flight == target_rid
                 || shell_target_in_flight == second_target_rid);
    const auto actor_owner = [&] (const char *id) {
        return std::get<fw::authority_snapshot_t> (
                 services.get_required<fw::location_repository_t> ()
                   .read_authority (fw::runtime::actor_authority_key (id))
                   .result ()
                   .value ())
          .allocation.target.node_rid.value ();
    };
    const char *target_actor = actor_owner ("per-actor-a") == shell_target_in_flight ? "per-actor-a"
                               : actor_owner ("per-actor-b") == shell_target_in_flight
                                 ? "per-actor-b"
                                 : nullptr;
    ASSERT_NE (target_actor, nullptr);
    const char *source_actor =
      std::string_view (target_actor) == "per-actor-a" ? "per-actor-b" : "per-actor-a";
    const auto target_request = client.request (fw::actor_id_t (target_actor), where_t{})
                                  .timeout (wait_budget)
                                  .async<where_t> ()
                                  .result ();
    const auto source_request = client.request (fw::actor_id_t (source_actor), where_t{})
                                  .timeout (wait_budget)
                                  .async<where_t> ()
                                  .result ();
    ASSERT_TRUE (target_request);
    ASSERT_TRUE (source_request);
    EXPECT_EQ (target_request.value ().node, shell_target_in_flight);
    EXPECT_EQ (source_request.value ().node, source_rid);
    EXPECT_EQ (target_request.value ().turns, 2u);
    EXPECT_EQ (source_request.value ().turns, 2u);
    {
        std::lock_guard lock (probe_mutex);
        continue_relocation = true;
    }
    probe_changed.notify_all ();
    relocation_thread.join ();
    ASSERT_TRUE (relocation_result && *relocation_result);
    const auto &moved = *relocation_result;
#else
    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
#endif
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated);
    const std::string shell_target (std::get<fw::authority_snapshot_t> (
                                      services.get_required<fw::location_repository_t> ()
                                        .read_authority (fw::runtime::spot_authority_key (room_id))
                                        .result ()
                                        .value ())
                                      .allocation.target.node_rid.value ());
    ASSERT_TRUE (shell_target == target_rid || shell_target == second_target_rid);
    const auto target_spot_authority = std::get<fw::authority_snapshot_t> (
      services.get_required<fw::location_repository_t> ()
        .read_authority (fw::runtime::spot_authority_key (room_id))
        .result ()
        .value ());
    ASSERT_EQ (target_spot_authority.allocation.target.node_rid.value (), shell_target);
    ASSERT_NE (target_spot_authority.object_generation, 0u);
    auto target_services = target.app.advanced ().services ().build_provider ();
    auto &target_client = target_services.get_required<fw::actor_client_t> ();
    for (const auto *id : {"per-actor-a", "per-actor-b"}) {
        const auto after = target_client.request (fw::actor_id_t (id), where_t{})
                             .timeout (wait_budget)
                             .async<where_t> ()
                             .result ();
        ASSERT_TRUE (after);
        EXPECT_EQ (after.value ().node, shell_target);
        EXPECT_EQ (after.value ().spot, room_id);
        EXPECT_EQ (after.value ().handler, room_type);
        const auto actor_authority = std::get<fw::authority_snapshot_t> (
          services.get_required<fw::location_repository_t> ()
            .read_authority (fw::runtime::actor_authority_key (id))
            .result ()
            .value ());
        const auto actor_payload = fw::runtime::decode_actor_authority_payload (
          actor_authority.payload, actor_authority.object_generation, id);
        ASSERT_TRUE (actor_payload);
        EXPECT_EQ (actor_payload->spot_id, room_id);
        EXPECT_EQ (actor_payload->spot_generation, target_spot_authority.object_generation);
        EXPECT_EQ (actor_payload->spot_kind, fw::runtime::actor_authority_spot_kind_t::user);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        EXPECT_EQ (after.value ().turns, 3u);
#else
        EXPECT_EQ (after.value ().turns, 2u);
#endif
    }
    std::lock_guard lock (joins.mutex);
    EXPECT_EQ (joins.spot_admissions, 2u);
    EXPECT_EQ (joins.spot_joins, 2u);
    EXPECT_EQ (joins.spot_leaves, 0u);
}

TEST (PerActorHostRelocation, InFlightRequestBeforeCutoverCompletesOnTarget)
{
    joins_t joins;
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    const auto configure = [&] (host_t &host, const char *rid) {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<entry_t> ([] (fw::entry_spot_context_t context) {
              return std::make_shared<entry_t> (std::move (context));
          })
          .add_actor_factory<member_t, member_factory_t> (
            actor_type, std::make_shared<member_factory_t> (joins),
            [] (auto &factory) { factory.template preserve_state_with<member_state_adapter_t> (); })
          .add_spot_factory<room_t> (
            room_type,
            [&] (fw::spot_context_t context) {
                return std::make_shared<room_t> (std::move (context), &joins);
            },
            [] (auto &factory) {
                factory.set_execution_mode (fw::user_spot_execution_mode_t::per_actor);
                factory.recreate_on_relocation ();
            });
    };
    host_t source, target;
    configure (source, source_rid);
    ASSERT_TRUE (source.start (mesh_name));
    auto services = source.app.advanced ().services ().build_provider ();
    auto &spots = services.get_required<fw::spot_manager_t> ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    auto &client = services.get_required<fw::actor_client_t> ();
    auto &repository = services.get_required<fw::location_repository_t> ();
    ASSERT_TRUE (spots.get_or_create (fw::spot_id_t (room_id), room_type).async ().result ());
    constexpr auto actor_id = "in-flight-member";
    ASSERT_TRUE (actors.get_or_create (fw::actor_id_t (actor_id), actor_type).async ().result ());
    ASSERT_TRUE (client.send (fw::actor_id_t (actor_id), enter_t{room_id}).async ().result ());
    {
        std::unique_lock lock (joins.mutex);
        ASSERT_TRUE (
          joins.changed.wait_for (lock, wait_budget, [&] { return joins.accepted == 1; }));
    }
    configure (target, target_rid);
    ASSERT_TRUE (target.start (mesh_name));
    ASSERT_TRUE (observe ([&] {
        return services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->ready_peer_count
               == 1;
    }));

    std::mutex capture_mutex;
    std::condition_variable capture_changed;
    bool capture_started = false;
    bool continue_capture = false;
    member_capture_probe = [&] (std::string_view captured_actor) {
        std::unique_lock lock (capture_mutex);
        if (captured_actor != actor_id)
            return;
        capture_started = true;
        capture_changed.notify_all ();
        capture_changed.wait (lock, [&] { return continue_capture; });
    };
    auto moving = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    std::optional<fw::result_t<fw::relocation_result_t>> relocation_result;
    std::thread relocation_thread ([&] { relocation_result.emplace (moving.result ()); });
    fw::test::scope_exit_t release_relocation ([&] {
        {
            std::lock_guard lock (capture_mutex);
            continue_capture = true;
        }
        capture_changed.notify_all ();
        member_capture_probe = {};
        if (relocation_thread.joinable ())
            relocation_thread.join ();
    });
    {
        std::unique_lock lock (capture_mutex);
        ASSERT_TRUE (capture_changed.wait_for (lock, wait_budget, [&] { return capture_started; }));
    }
    const auto actor_before_cutover = std::get<fw::authority_snapshot_t> (
      repository.read_authority (fw::runtime::actor_authority_key (actor_id)).result ().value ());
    ASSERT_EQ (actor_before_cutover.allocation.target.node_rid.value (), source_rid);
    auto in_flight_request = std::async (std::launch::async, [&] {
        return client.request (fw::actor_id_t (actor_id), where_t{})
          .timeout (wait_budget)
          .async<where_t> ()
          .result ();
    });
    EXPECT_EQ (in_flight_request.wait_for (std::chrono::milliseconds (100)),
               std::future_status::timeout);
    {
        std::lock_guard lock (capture_mutex);
        continue_capture = true;
    }
    capture_changed.notify_all ();
    ASSERT_EQ (in_flight_request.wait_for (wait_budget), std::future_status::ready);
    const auto in_flight_reply = in_flight_request.get ();
    ASSERT_TRUE (in_flight_reply);
    EXPECT_EQ (in_flight_reply.value ().node, target_rid);
    EXPECT_EQ (in_flight_reply.value ().spot, room_id);
    relocation_thread.join ();
    ASSERT_TRUE (relocation_result && *relocation_result);
    EXPECT_EQ (relocation_result->value ().outcome, fw::relocation_outcome_t::relocated);
}

TEST (PerActorHostRelocation, HostRelocationSettlesEachMemberIndependently)
{
    joins_t joins;
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    const auto configure_source = [&] (host_t &host) {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (source_rid))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<entry_t> ([] (fw::entry_spot_context_t context) {
              return std::make_shared<entry_t> (std::move (context));
          })
          .add_actor_factory<member_t, member_factory_t> (
            actor_type, std::make_shared<member_factory_t> (joins),
            [] (auto &factory) { factory.template preserve_state_with<member_state_adapter_t> (); })
          .add_spot_factory<room_t> (
            room_type,
            [&] (fw::spot_context_t context) {
                return std::make_shared<room_t> (std::move (context), &joins);
            },
            [] (auto &factory) {
                factory.set_execution_mode (fw::user_spot_execution_mode_t::per_actor);
                factory.recreate_on_relocation ();
            });
    };
    host_t source, target;
    configure_source (source);
    ASSERT_TRUE (source.start (mesh_name));
    auto services = source.app.advanced ().services ().build_provider ();
    auto &spots = services.get_required<fw::spot_manager_t> ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    auto &client = services.get_required<fw::actor_client_t> ();
    auto &repository = services.get_required<fw::location_repository_t> ();
    ASSERT_TRUE (spots.get_or_create (fw::spot_id_t (room_id), room_type).async ().result ());
    for (const auto *id : {"a-reject-member", "z-moves-member"}) {
        ASSERT_TRUE (actors.get_or_create (fw::actor_id_t (id), actor_type).async ().result ());
        ASSERT_TRUE (client.send (fw::actor_id_t (id), enter_t{room_id}).async ().result ());
    }
    {
        std::unique_lock lock (joins.mutex);
        ASSERT_TRUE (
          joins.changed.wait_for (lock, wait_budget, [&] { return joins.accepted == 2; }));
    }
    auto &target_options = target.app.add_zlink_framework ();
    target_options.configure_locations ().owner_lease_renew_interval =
      std::chrono::milliseconds (10);
    target_options.configure_locations ().owner_lease_fencing_margin =
      zlink::framework::test::short_owner_lease_fencing_margin;
    target_options.add_location_store (locations);
    target_options.add_relocation_store (relocations);
    target_options.add_route_mesh (mesh_name)
      .set_object_role (fw::object_role_t::server)
      .set_routing_id (zlink::routing_id_t::from (target_rid))
      .listen ("tcp://127.0.0.1:0")
      .add_entry_spot<entry_t> ([] (fw::entry_spot_context_t context) {
          return std::make_shared<entry_t> (std::move (context));
      })
      .add_actor_factory<member_t, member_factory_t> (
        actor_type, std::make_shared<member_factory_t> (joins),
        [] (auto &factory) { factory.template preserve_state_with<member_state_adapter_t> (); })
      .add_spot_factory<room_t> (
        room_type,
        [&] (fw::spot_context_t context) {
            return std::make_shared<room_t> (std::move (context), &joins);
        },
        [] (auto &factory) {
            factory.set_execution_mode (fw::user_spot_execution_mode_t::per_actor);
            factory.recreate_on_relocation ();
        });
    ASSERT_TRUE (target.start (mesh_name));
    ASSERT_TRUE (observe ([&] {
        return services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->ready_peer_count
               == 1;
    }));
    for (const auto *id : {"a-reject-member", "z-moves-member"}) {
        const auto ready = client.request (fw::actor_id_t (id), where_t{})
                             .timeout (wait_budget)
                             .async<where_t> ()
                             .result ();
        ASSERT_TRUE (ready);
        EXPECT_EQ (ready.value ().node, source_rid);
        EXPECT_EQ (ready.value ().spot, room_id);
    }
    {
        std::lock_guard lock (joins.mutex);
        joins.reject_restore_actor_ids.insert ("a-reject-member");
    }
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    std::atomic<std::size_t> source_retirements{0};
    std::vector<fw::runtime::stateful::relocation_result_t> actor_settlements;
    fw::runtime::actor_settlement_probe = [&] (auto &settlement) {
        actor_settlements.push_back (settlement);
    };
    fw::test::scope_exit_t clear_actor_settlement_probe (
      [&] { fw::runtime::actor_settlement_probe = {}; });
    fw::runtime::source_retirement_probe = [&] { source_retirements.fetch_add (1); };
    fw::test::scope_exit_t clear_source_retirement_probe (
      [&] { fw::runtime::source_retirement_probe = {}; });
#endif
    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    EXPECT_NE (moved.value ().outcome, fw::relocation_outcome_t::relocated);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    ASSERT_EQ (actor_settlements.size (), 2u);
    EXPECT_EQ (actor_settlements[0].settlement.outcome,
               fw::runtime::stateful::relocation_authority_t::source_preserved);
    EXPECT_EQ (actor_settlements[0].terminal,
               fw::runtime::stateful::relocation_terminal_t::blocked);
    EXPECT_EQ (actor_settlements[0].reason,
               fw::runtime::stateful::relocation_reason_t::restore_failed);
    EXPECT_EQ (actor_settlements[1].settlement.outcome,
               fw::runtime::stateful::relocation_authority_t::target_committed);
#endif
    const auto spot = std::get<fw::authority_snapshot_t> (
      repository.read_authority (fw::runtime::spot_authority_key (room_id)).result ().value ());
    const auto moved_actor = std::get<fw::authority_snapshot_t> (
      repository.read_authority (fw::runtime::actor_authority_key ("z-moves-member"))
        .result ()
        .value ());
    const auto rejected_actor = std::get<fw::authority_snapshot_t> (
      repository.read_authority (fw::runtime::actor_authority_key ("a-reject-member"))
        .result ()
        .value ());
    EXPECT_EQ (spot.allocation.target.node_rid.value (), target_rid);
    EXPECT_EQ (std::string (moved_actor.allocation.target.node_rid.value ()),
               std::string (spot.allocation.target.node_rid.value ()));
    EXPECT_EQ (rejected_actor.allocation.target.node_rid.value (), source_rid);
    const auto moved_reply = client.request (fw::actor_id_t ("z-moves-member"), where_t{})
                               .timeout (wait_budget)
                               .async<where_t> ()
                               .result ();
    ASSERT_TRUE (moved_reply);
    EXPECT_EQ (moved_reply.value ().node, moved_actor.allocation.target.node_rid.value ());
    EXPECT_EQ (moved_reply.value ().spot, room_id);
    const auto rejected_reply = client.request (fw::actor_id_t ("a-reject-member"), where_t{})
                                  .timeout (wait_budget)
                                  .async<where_t> ()
                                  .result ();
    ASSERT_TRUE (rejected_reply);
    EXPECT_EQ (rejected_reply.value ().node, source_rid);
    EXPECT_EQ (rejected_reply.value ().spot, room_id);
    std::lock_guard lock (joins.mutex);
    EXPECT_EQ (joins.spot_joins, 2u);
    EXPECT_EQ (joins.spot_leaves, 0u);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    EXPECT_EQ (source_retirements.load (), 1u);
#endif
}

TEST (PerActorHostRelocation, HostRelocationPreservesTheSourceWhenShellPreparationFails)
{
    joins_t joins;
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t source, target;
    auto &source_options = source.app.add_zlink_framework ();
    source_options.configure_locations ().owner_lease_renew_interval =
      std::chrono::milliseconds (10);
    source_options.configure_locations ().owner_lease_fencing_margin =
      zlink::framework::test::short_owner_lease_fencing_margin;
    source_options.add_location_store (locations);
    source_options.add_relocation_store (relocations);
    source_options.add_route_mesh (mesh_name)
      .set_object_role (fw::object_role_t::server)
      .set_routing_id (zlink::routing_id_t::from (source_rid))
      .listen ("tcp://127.0.0.1:0")
      .add_entry_spot<entry_t> ([] (fw::entry_spot_context_t context) {
          return std::make_shared<entry_t> (std::move (context));
      })
      .add_actor_factory<member_t, member_factory_t> (
        actor_type, std::make_shared<member_factory_t> (joins),
        [] (auto &factory) { factory.template preserve_state_with<member_state_adapter_t> (); })
      .add_spot_factory<room_t> (
        room_type,
        [&] (fw::spot_context_t context) {
            return std::make_shared<room_t> (std::move (context), &joins);
        },
        [] (auto &factory) {
            factory.set_execution_mode (fw::user_spot_execution_mode_t::per_actor);
            factory.recreate_on_relocation ();
        });
    ASSERT_TRUE (source.start (mesh_name));
    auto services = source.app.advanced ().services ().build_provider ();
    auto &spots = services.get_required<fw::spot_manager_t> ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    auto &client = services.get_required<fw::actor_client_t> ();
    auto &repository = services.get_required<fw::location_repository_t> ();
    ASSERT_TRUE (spots.get_or_create (fw::spot_id_t (room_id), room_type).async ().result ());
    ASSERT_TRUE (
      actors.get_or_create (fw::actor_id_t ("shell-member"), actor_type).async ().result ());
    ASSERT_TRUE (
      client.send (fw::actor_id_t ("shell-member"), enter_t{room_id}).async ().result ());
    {
        std::unique_lock lock (joins.mutex);
        ASSERT_TRUE (
          joins.changed.wait_for (lock, wait_budget, [&] { return joins.accepted == 1; }));
    }
    auto &target_options = target.app.add_zlink_framework ();
    target_options.configure_locations ().owner_lease_renew_interval =
      std::chrono::milliseconds (10);
    target_options.configure_locations ().owner_lease_fencing_margin =
      zlink::framework::test::short_owner_lease_fencing_margin;
    target_options.add_location_store (locations);
    target_options.add_relocation_store (relocations);
    target_options.add_route_mesh (mesh_name)
      .set_object_role (fw::object_role_t::server)
      .set_routing_id (zlink::routing_id_t::from (target_rid))
      .listen ("tcp://127.0.0.1:0")
      .add_spot_factory<room_t> (
        room_type,
        [&] (fw::spot_context_t context) {
            auto spot = std::make_shared<room_t> (std::move (context), &joins);
            spot->initialize = [] { throw std::runtime_error ("target initialization rejected"); };
            return spot;
        },
        [] (auto &factory) {
            factory.set_execution_mode (fw::user_spot_execution_mode_t::per_actor);
            factory.recreate_on_relocation ();
        });
    ASSERT_TRUE (target.start (mesh_name));
    ASSERT_TRUE (observe ([&] {
        return services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->ready_peer_count
               == 1;
    }));
    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    EXPECT_NE (moved.value ().outcome, fw::relocation_outcome_t::relocated);
    const auto spot = std::get<fw::authority_snapshot_t> (
      repository.read_authority (fw::runtime::spot_authority_key (room_id)).result ().value ());
    const auto actor = std::get<fw::authority_snapshot_t> (
      repository.read_authority (fw::runtime::actor_authority_key ("shell-member"))
        .result ()
        .value ());
    EXPECT_EQ (spot.allocation.target.node_rid.value (), source_rid);
    EXPECT_EQ (actor.allocation.target.node_rid.value (), source_rid);
    const auto reply = client.request (fw::actor_id_t ("shell-member"), where_t{})
                         .timeout (wait_budget)
                         .async<where_t> ()
                         .result ();
    ASSERT_TRUE (reply);
    EXPECT_EQ (reply.value ().node, source_rid);
    EXPECT_EQ (reply.value ().spot, room_id);
    std::lock_guard lock (joins.mutex);
    EXPECT_EQ (joins.spot_joins, 1u);
    EXPECT_EQ (joins.spot_leaves, 0u);
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
TEST (SpotWideHostRelocation, HostRelocationValidatesParticipantsByExecutionMode)
{
    joins_t joins;
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    const auto configure = [&] (host_t &host, const char *rid) {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<entry_t> ([] (fw::entry_spot_context_t context) {
              return std::make_shared<entry_t> (std::move (context));
          })
          .add_actor_factory<member_t, member_factory_t> (
            actor_type, std::make_shared<member_factory_t> (joins),
            [] (auto &factory) { factory.template preserve_state_with<member_state_adapter_t> (); })
          .add_spot_factory<room_t> (
            room_type,
            [&] (fw::spot_context_t context) {
                return std::make_shared<room_t> (std::move (context), &joins);
            },
            [] (auto &factory) { factory.recreate_on_relocation (); });
    };
    host_t source, target;
    configure (source, source_rid);
    ASSERT_TRUE (source.start (mesh_name));
    auto services = source.app.advanced ().services ().build_provider ();
    auto &spots = services.get_required<fw::spot_manager_t> ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    auto &client = services.get_required<fw::actor_client_t> ();
    auto &repository = services.get_required<fw::location_repository_t> ();
    ASSERT_TRUE (spots.get_or_create (fw::spot_id_t (room_id), room_type).async ().result ());
    for (const auto *id : {"wide-member-a", "wide-member-b"}) {
        ASSERT_TRUE (actors.get_or_create (fw::actor_id_t (id), actor_type).async ().result ());
        ASSERT_TRUE (client.send (fw::actor_id_t (id), enter_t{room_id}).async ().result ());
    }
    {
        std::unique_lock lock (joins.mutex);
        ASSERT_TRUE (
          joins.changed.wait_for (lock, wait_budget, [&] { return joins.accepted == 2; }));
    }
    configure (target, target_rid);
    ASSERT_TRUE (target.start (mesh_name));
    ASSERT_TRUE (observe ([&] {
        return services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->ready_peer_count
               == 1;
    }));
    std::atomic<bool> omitted = false;
    fw::runtime::relocation_envelope_probe = [&] (auto &envelope) {
        if (envelope.object.object_id == room_id && envelope.application_states.size () == 3) {
            envelope.application_states.resize (1);
            omitted.store (true, std::memory_order_release);
        }
    };
    fw::test::scope_exit_t clear_probe ([] { fw::runtime::relocation_envelope_probe = {}; });
    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    EXPECT_EQ (moved.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_TRUE (omitted.load (std::memory_order_acquire));
    EXPECT_EQ (source.app.runtime_state (), fw::framework_runtime_state_t::serving);
    const auto spot = std::get<fw::authority_snapshot_t> (
      repository.read_authority (fw::runtime::spot_authority_key (room_id)).result ().value ());
    EXPECT_EQ (spot.allocation.target.node_rid.value (), source_rid);
    EXPECT_EQ (joins.spot_admissions, 2u);
    EXPECT_EQ (joins.spot_leaves, 0u);
}
#endif
} // namespace
} // namespace
