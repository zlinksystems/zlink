/* SPDX-License-Identifier: Elastic-2.0 */

// Relocation flow §4.2, §4.4, §5.2 and §10 on two hosts: every message and request accepted for
// one Spot runs once on the relocation target in accepted order, each request is answered to its
// sender, and the source starts none of them after the Location Store holds the target's commit.
// Both relocation coordination modes follow the same rule.

#include "../support/channel_messaging_route_fixture.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "../support/aggregate_page_read_fixture.hpp"
#include "../support/scope_exit.hpp"
#include "../support/relocated_spot_initialization.hpp"
#include "../support/spot_host_relocation_fixture.hpp"
#include "../support/state_lane_test_access.hpp"
#include "../support/stateful_object_runtime_test_access.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include <gtest/gtest.h>
#include <zlink/framework.hpp>
#include <zlink/json.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <stop_token>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace zlink::framework::runtime::mesh
{
struct service_mailbox_test_access_t
{
    // Keep the accepted packet in its real mailbox. Only defer the notification
    // that allows the application consumer to take it.
    static auto hold_next (service_mailbox_t &mailbox, std::string owner)
    {
        auto pending = std::make_shared<std::promise<std::function<void ()>>> ();
        auto held = std::make_shared<std::atomic_bool> (false);
        std::lock_guard lock (mailbox._state->mutex);
        auto &ready = mailbox._state->application_ready;
        ready = [notify = ready, owner = std::move (owner), pending, held] (const auto &key) {
            if (key == owner && !held->exchange (true))
                pending->set_value ([notify, key] { notify (key); });
            else
                notify (key);
        };
        return pending->get_future ();
    }
};
} // namespace zlink::framework::runtime::mesh

namespace
{
struct enter_t
{
    static constexpr const char *packet_name = "single-execution-enter";
    std::string spot;
};
struct ready_t
{
    static constexpr const char *packet_name = "single-execution-ready";
    int value = 0;
};
struct sent_t
{
    static constexpr const char *packet_name = "single-execution-sent";
    int item = 0;
};
struct asked_t
{
    static constexpr const char *packet_name = "single-execution-asked";
    int item = 0;
};
}

template <> struct zlink::json::dto_traits<enter_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("spot", &enter_t::spot)};
};
template <> struct zlink::json::dto_traits<ready_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &ready_t::value)};
};
template <> struct zlink::json::dto_traits<sent_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("item", &sent_t::item)};
};
template <> struct zlink::json::dto_traits<asked_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("item", &asked_t::item)};
};

namespace
{
namespace fw = zlink::framework;
using namespace std::chrono_literals;
using fw::runtime::serial_work_lane_t;
using fw::test::spot_host_relocation::host_t;
using fw::test::spot_host_relocation::observe;
using coordination_t = fw::spot_relocation_coordination_mode_t;

constexpr auto mesh_name = "single-execution";
constexpr auto room_type = "room";
constexpr auto room_id = "single-execution-room";
constexpr auto actor_type = "member";
constexpr auto member_id = "single-execution-member";
constexpr auto source_rid = "single-execution-source";
constexpr auto target_rid = "single-execution-target";
constexpr auto relocation_budget = 30s;
// The fence follows every other item.
constexpr int fence = 1000;

enum class kind_t
{
    spot_send,
    spot_request
};

enum class node_t
{
    source,
    target
};

class executions_t
{
  public:
    void add (int item, node_t node, bool committed)
    {
        std::lock_guard lock (_mutex);
        auto &counts = _items[item];
        if (node == node_t::target) {
            ++counts.target;
            _target_order.push_back (item);
        } else if (committed)
            ++counts.source_after_commit;
        else
            ++counts.source_before_commit;
    }

    int total (int item) const
    {
        std::lock_guard lock (_mutex);
        const auto found = _items.find (item);
        return found == _items.end ()
                 ? 0
                 : found->second.source_before_commit + found->second.source_after_commit
                     + found->second.target;
    }

    int on_target (int item) const
    {
        std::lock_guard lock (_mutex);
        const auto found = _items.find (item);
        return found == _items.end () ? 0 : found->second.target;
    }

    std::vector<int> target_order () const
    {
        std::lock_guard lock (_mutex);
        return _target_order;
    }

    std::string describe () const
    {
        std::lock_guard lock (_mutex);
        std::ostringstream text;
        text << "executions per item (" << fence << " is the fence):";
        for (const auto &[item, counts] : _items)
            text << "\n  item " << item << ": source before commit=" << counts.source_before_commit
                 << ", source after commit=" << counts.source_after_commit
                 << ", target=" << counts.target;
        return text.str ();
    }

  private:
    struct counts_t
    {
        int source_before_commit = 0;
        int source_after_commit = 0;
        int target = 0;
    };
    mutable std::mutex _mutex;
    std::map<int, counts_t> _items;
    std::vector<int> _target_order;
};

// Everything the two hosts' application objects share with the test.
struct scenario_t
{
    using signal_t = fw::task_completion_source_t<void>;

    void record (int item, node_t node) { executions.add (item, node, committed ()); }
    bool committed () const
    {
        const auto applied = locations->commit_applied.task ();
        return applied.await_ready () && applied.result ().value ();
    }
    static void raise (signal_t &signal)
    {
        (void) signal.complete (fw::result_t<void>::success ());
    }

    fw::runtime::in_memory_location_store_t store;
    std::shared_ptr<fw::test::paused_aggregate_commit_store_t> locations =
      std::make_shared<fw::test::paused_aggregate_commit_store_t> (store);
    executions_t executions;
    std::atomic_int accepted_joins{0};
    signal_t source_closing, source_closed;
    std::optional<signal_t> allow_source_close;
    std::atomic_int source_close_count{0};
    std::atomic_bool source_closed_after_commit{false};

    void expect_source_close ()
    {
        ASSERT_TRUE (observe ([&] { return source_closed.task ().await_ready (); }));
        EXPECT_TRUE (source_closed_after_commit.load ());
    }
    std::atomic_int source_leaves{0};
    std::optional<fw::test::relocated_spot_initialization_t> initialization;
    signal_t ready_entered, ready_release;
    signal_t capturing, capture_release;
    // Runs in the source turn that declares readiness, just before it does.
    std::function<void ()> before_defer;
};

class member_t final : public fw::actor_t
{
  public:
    member_t (fw::actor_context_t context, scenario_t &scenario) :
        _context (std::move (context)), _scenario (scenario)
    {
    }
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }
    fw::task_t<void> on_join_completed (const fw::actor_join_completion_t &completion) override
    {
        if (std::holds_alternative<fw::actor_join_accepted_t> (completion))
            ++_scenario.accepted_joins;
        co_return;
    }

  private:
    fw::actor_context_t _context;
    scenario_t &_scenario;
};

class member_factory_t final : public fw::actor_factory_t<member_t>
{
  public:
    explicit member_factory_t (scenario_t &scenario) : _scenario (scenario) {}
    fw::task_t<std::shared_ptr<member_t>> create (fw::actor_context_t context,
                                                  std::stop_token) override
    {
        co_return std::make_shared<member_t> (std::move (context), _scenario);
    }

  private:
    scenario_t &_scenario;
};

class entry_t final : public fw::entry_spot_t<member_t>
{
  public:
    explicit entry_t (fw::entry_spot_context_t context) : _context (std::move (context)) {}
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override { _context.handlers ().add_actor_send<&entry_t::enter> (); }
    void enter (member_t &actor, fw::message_context_t &, const enter_t &request)
    {
        actor.context ().join_spot (fw::spot_id_t (request.spot)).defer ();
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
    room_t (fw::spot_context_t context, scenario_t &shared, node_t host) :
        scenario (shared), node (host), _context (std::move (context))
    {
    }
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_handler<&room_t::ready> ();
        _context.handlers ().add_handler<&room_t::sent> ();
        _context.handlers ().add_handler<&room_t::asked> ();
    }

    fw::task_t<void> ready (const ready_t &)
    {
        scenario_t::raise (scenario.ready_entered);
        co_await scenario.ready_release.task ();
        scenario.before_defer ();
        _context.relocation_ready ().defer ();
    }
    void sent (const sent_t &message)
    {
        if (scenario.initialization)
            value = value * 10 + message.item;
        scenario.record (message.item, node);
    }
    asked_t asked (const asked_t &request)
    {
        scenario.record (request.item, node);
        return scenario.initialization ? asked_t{value} : request;
    }

    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &) override
    {
        co_return fw::spot_create_response_t::accept ();
    }
    fw::task_t<void> on_initialize () override
    {
        if (node == node_t::target && scenario.initialization)
            scenario.initialization->initialize ();
        co_return;
    }
    fw::task_t<void> on_closing (const fw::spot_closing_context_t &context,
                                 std::stop_token) override
    {
        if (node == node_t::source && context.reason == fw::spot_close_reason_t::relocation_out) {
            const bool committed = scenario.committed ();
            ++scenario.source_close_count;
            scenario_t::raise (scenario.source_closing);
            if (scenario.allow_source_close)
                co_await scenario.allow_source_close->task ();
            scenario.source_closed_after_commit = committed;
            scenario_t::raise (scenario.source_closed);
        }
        co_return;
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (member_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (member_t &) override
    {
        if (node == node_t::source)
            ++scenario.source_leaves;
        co_return;
    }

    scenario_t &scenario;
    const node_t node;
    int value = 0;

  private:
    fw::spot_context_t _context;
};

// The capture callback runs after the source is sealed, so it marks that step for the test.
class room_adapter_t final : public fw::spot_relocation_adapter_t<room_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (room_t &room, std::stop_token) override
    {
        scenario_t::raise (room.scenario.capturing);
        co_await room.scenario.capture_release.task ();
        co_return std::vector<std::byte>{static_cast<std::byte> (room.value)};
    }
    fw::task_t<void> restore (room_t &room, std::vector<std::byte> state, std::stop_token) override
    {
        room.value = std::to_integer<int> (state.at (0));
        co_return;
    }
};

// Two hosts of one mesh. The source owns the Spot and its one member when start () returns.
class two_hosts_t
{
  public:
    two_hosts_t (scenario_t &scenario, coordination_t coordination) :
        _scenario (scenario), _coordination (coordination)
    {
    }

    void start ()
    {
        configure (source, source_rid, node_t::source);
        ASSERT_TRUE (source.start (mesh_name));
        auto services = source.app.advanced ().services ().build_provider ();
        const auto created = services.get_required<fw::spot_manager_t> ()
                               .get_or_create (fw::spot_id_t (room_id), room_type)
                               .async ()
                               .result ();
        ASSERT_TRUE (created);
        ASSERT_EQ (created.value ().spot.node_rid ().value (), source_rid);
        _generation = created.value ().spot.object_generation ();
        // A member makes the unit an aggregate, whose commit the store fixture can hold.
        ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                       .get_or_create (fw::actor_id_t (member_id), actor_type)
                       .async ()
                       .result ());
        ASSERT_TRUE (services.get_required<fw::actor_client_t> ()
                       .send (fw::actor_id_t (member_id), enter_t{room_id})
                       .async ()
                       .result ());
        ASSERT_TRUE (observe ([&] { return _scenario.accepted_joins.load () == 1; }));

        configure (target, target_rid, node_t::target);
        ASSERT_TRUE (target.start (mesh_name));
        target_services.emplace (target.app.advanced ().services ().build_provider ());
        for (auto *provider : {&services, &*target_services})
            ASSERT_TRUE (observe ([&] {
                return provider->get_required<fw::route_mesh_runtime_t> ()
                         .snapshot (mesh_name)
                         ->ready_peer_count
                       == 1;
            }));
        // Every item comes from the other host, which knows the Spot only by its address.
        route.emplace (target.app.advanced ().zlink ().route_client (
          target_services->get_required<fw::serializer_registry_t> ()));

        const auto state =
          fw::detail::mesh_node_runtime_t::registrations (source.app.advanced ().zlink ())
            .front ()
            ->spot_state;
        const fw::detail::spot_node_runtime_t runtime (state);
        spots = state;
        gate = runtime.spot_execution_queue (room_id).result ().value ();
        ASSERT_FALSE (gate.expired ());
        _native = state->lane.run ([&] { return state->native_node.lock (); }).get ();
        ASSERT_FALSE (_native.expired ());
    }

    void start_items (bool allowed) const
    {
        if (const auto queue = gate.lock ())
            queue->set_application_start_policy ([allowed] (const auto &) { return allowed; });
    }

    bool send (int item)
    {
        return static_cast<bool> (
          route->send_to_spot (fw::spot_id_t (room_id), sent_t{item}).async ().result ());
    }

    auto relocate ()
    {
        return source.app.relocate (
          {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = relocation_budget});
    }

    // The source has learned that the target owns the Spot.
    bool source_knows_commit () const
    {
        const auto native = _native.lock ();
        return native
               && native->objects ().finalized_relocation_source (
                 fw::runtime::stateful::object_kind_t::user_spot, room_id, _generation);
    }

    host_t source, target;
    std::optional<fw::service_provider_t> target_services;
    std::optional<fw::route_client_t> route;
    // The source host alone decides how long its own objects live.
    std::weak_ptr<fw::detail::spot_node_builder_state_t> spots;
    std::weak_ptr<fw::runtime::serial_execution_queue_t> gate;

  private:
    void configure (host_t &host, const char *rid, node_t node)
    {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (_scenario.locations);
        if (node == node_t::target && _scenario.initialization) {
            fw::detail::dispatch_options_access_t::set_observer_for_tests (
              options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal),
              [&scenario = _scenario] (const auto &event) {
                  scenario.initialization->observe (event, room_id);
              });
        }
        options.add_relocation_store (_relocations);
        auto mesh = options.add_route_mesh (mesh_name);
        mesh.set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<entry_t> ([] (fw::entry_spot_context_t context) {
              return std::make_shared<entry_t> (std::move (context));
          })
          .add_actor_factory<member_t, member_factory_t> (
            actor_type, std::make_shared<member_factory_t> (_scenario),
            [] (auto &factory) { factory.recreate_on_relocation (); })
          .add_spot_factory<room_t> (
            room_type,
            [&scenario = _scenario, node] (fw::spot_context_t context) {
                return std::make_shared<room_t> (std::move (context), scenario, node);
            },
            [coordination = _coordination] (auto &factory) {
                factory.set_execution_mode (fw::user_spot_execution_mode_t::spot_wide);
                factory.set_relocation_coordination_mode (coordination);
                factory.template preserve_state_with<room_adapter_t> ();
            });
    }

    scenario_t &_scenario;
    coordination_t _coordination;
    std::shared_ptr<fw::runtime::in_memory_relocation_store_t> _relocations =
      std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    std::weak_ptr<fw::runtime::host::public_host_runtime_t> _native;
    std::uint64_t _generation = 0;
};

// Ends every wait of the scenario, so that a failed assertion leaves no host behind.
void release_steps_of (scenario_t &scenario)
{
    if (scenario.allow_source_close)
        scenario_t::raise (*scenario.allow_source_close);
    scenario_t::raise (scenario.ready_release);
    scenario_t::raise (scenario.capture_release);
    scenario_t::raise (scenario.locations->release);
}

TEST (UserSpotInitialization, PreservesStateAndAcceptedWork)
{
    scenario_t scenario;
    auto &probe = scenario.initialization.emplace ();
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    const auto gate = hosts.gate.lock ();
    ASSERT_TRUE (gate);
    ASSERT_TRUE (hosts.send (7));
    ASSERT_TRUE (observe ([&] { return scenario.executions.total (7) == 1; }));
    hosts.start_items (false);
    ASSERT_TRUE (hosts.send (1));
    ASSERT_TRUE (hosts.send (2));
    ASSERT_TRUE (
      observe ([&] { return gate->pending_count (serial_work_lane_t::application) == 2; }));
    auto moving = hosts.relocate ();
    ASSERT_TRUE (observe ([&] { return scenario.capturing.task ().await_ready (); }));
    hosts.start_items (true);
    release_steps.run ();
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated);
    const auto read = hosts.route->request_to_spot (fw::spot_id_t (room_id), asked_t{8})
                        .timeout (relocation_budget)
                        .async<asked_t> ()
                        .result ();
    ASSERT_TRUE (read);
    EXPECT_EQ (read.value ().item, 712);
    EXPECT_EQ (scenario.executions.target_order (), (std::vector<int>{1, 2, 8}));
    EXPECT_EQ (probe.calls.load (), 1);
    ASSERT_TRUE (observe ([&] { return probe.diagnostics.load () == 1; }));
    const auto runtime =
      fw::detail::spot_node_runtime_t::from (hosts.target.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (runtime);
    namespace sf = fw::runtime::stateful;
    EXPECT_TRUE (runtime->native_node ()->objects ().find (sf::object_kind_t::user_spot, room_id,
                                                           sf::object_state_t::ready));
}

TEST (UserSpotRouting, ResolvedSendAndRequestFollowTheSameOwner)
{
    scenario_t scenario;
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    auto &resolver =
      hosts.target_services->get_required<fw::runtime::store_location_resolvers_t> ();
    const auto original = resolver.resolve_spot_address (mesh_name, room_id).result ().value ();
    ASSERT_TRUE (original);
    ASSERT_EQ (original->node_rid.to_string (), source_rid);
    auto cached =
      std::make_shared<framework_channel_messaging_fixture::test_spot_address_resolver_t> ();
    cached->set (room_id, *original);
    release_steps.run ();
    const auto moved = hosts.relocate ().result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated);
    const auto current = resolver.resolve_spot_address (mesh_name, room_id).result ().value ();
    ASSERT_TRUE (current);
    ASSERT_EQ (current->node_rid.to_string (), target_rid);

    // The transport still has its live resolver. These calls already selected
    // the previous Ready route, which is within the Message Follow window.
    auto channel =
      fw::detail::channel_runtime_t::from (hosts.target.app.advanced ().zlink ().message_bus ());
    channel.bind_spot_address_resolver (cached);
    auto runtime =
      fw::detail::spot_node_runtime_t::from (hosts.target.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (runtime);
    const auto lookups =
      fw::runtime::host::public_host_runtime_test_access_t::count_spot_fence_lookups (
        *runtime->native_node ());
    ASSERT_TRUE (hosts.send (5));
    ASSERT_TRUE (observe ([&] { return scenario.executions.on_target (5) == 1; }));
    const auto reply = hosts.route->request_to_spot (room_id, asked_t{6})
                         .timeout (relocation_budget)
                         .async<asked_t> ()
                         .result ();
    ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
    EXPECT_EQ (reply.value ().item, 6);
    EXPECT_EQ (cached->resolve_count.load (), 2);
    EXPECT_EQ (lookups->load (), 0u);
    EXPECT_EQ (scenario.executions.target_order (), (std::vector<int>{5, 6}));
    const auto missing = hosts.route->send_to_spot ("missing", sent_t{7}).async ().result ();
    ASSERT_FALSE (missing);
    EXPECT_EQ (missing.error_kind (), fw::framework_error_kind_t::not_found);
}

enum class admission_time_t
{
    captured_by_cut,
    before_commit,
    after_commit
};

void verify_prepared_source_admission (bool requested, admission_time_t timing)
{
    scenario_t scenario;
    // Verify the final count after both hosts have drained detached relocation work.
    fw::test::scope_exit_t verify_close_count (
      [&] { EXPECT_EQ (scenario.source_close_count.load (), 1); });
    scenario.allow_source_close.emplace ();
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    auto prepared = std::make_shared<scenario_t::signal_t> ();
    auto release = std::make_shared<scenario_t::signal_t> ();
    auto committed = std::make_shared<scenario_t::signal_t> ();
    auto cleanup = std::make_shared<scenario_t::signal_t> ();
    fw::test::scope_exit_t release_steps ([&] {
        scenario_t::raise (*release);
        scenario_t::raise (*cleanup);
        release_steps_of (scenario);
    });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    auto runtime =
      fw::detail::spot_node_runtime_t::from (hosts.source.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (runtime);
    auto gate = hosts.gate.lock ();
    ASSERT_TRUE (gate);
    hosts.start_items (false);
    for (int item : {1, 2}) {
        ASSERT_TRUE (hosts.send (item));
        ASSERT_TRUE (observe ([&] {
            return gate->pending_count (serial_work_lane_t::application)
                   == static_cast<std::size_t> (item);
        }));
    }
    std::optional<fw::request_task_t<asked_t>> reply;
    const auto prepare_third = [&] {
        // Hold the actual source object selected before queue admission.
        fw::runtime::host::public_host_runtime_test_access_t::hold_spot_admission (
          *runtime->native_node (), prepared, release);
        if (requested)
            reply.emplace (hosts.route->request_to_spot (room_id, asked_t{3})
                             .timeout (relocation_budget)
                             .async<asked_t> ());
        else
            ASSERT_TRUE (hosts.send (3));
        ASSERT_TRUE (observe ([&] { return prepared->task ().await_ready (); }));
    };
    if (timing == admission_time_t::captured_by_cut)
        ASSERT_NO_FATAL_FAILURE (prepare_third ());
    auto moving = hosts.relocate ();
    ASSERT_TRUE (observe ([&] { return scenario.capturing.task ().await_ready (); }));
    hosts.start_items (true);
    if (timing != admission_time_t::captured_by_cut)
        ASSERT_NO_FATAL_FAILURE (prepare_third ());
    scenario_t::raise (scenario.capture_release);
    ASSERT_TRUE (
      observe ([&] { return scenario.locations->commit_waiting.task ().await_ready (); }));
    ASSERT_FALSE (scenario.committed ());
    ASSERT_EQ (scenario.executions.total (3), 0);
    if (timing != admission_time_t::after_commit) {
        // A successful send alone says nothing about the target's temporary queue.
        namespace sf = fw::runtime::stateful;
        const auto target =
          fw::detail::spot_node_runtime_t::from (hosts.target.app.advanced ().zlink (), mesh_name);
        ASSERT_TRUE (target);
        auto &objects = target->native_node ()->objects ();
        const auto room =
          objects.find (sf::object_kind_t::user_spot, room_id, sf::object_state_t::recovering);
        ASSERT_TRUE (room);
        // A pre-cut mailbox original has already been saved. A post-cut
        // original must still be relayed before the Store may commit.
        EXPECT_EQ (objects.pending (*room, sf::turn_domain_t::application),
                   timing == admission_time_t::captured_by_cut ? 3u : 2u);
        scenario_t::raise (*release);
        ASSERT_TRUE (
          observe ([&] { return objects.pending (*room, sf::turn_domain_t::application) == 3; }));
        ASSERT_FALSE (scenario.committed ());
        EXPECT_EQ (scenario.executions.total (3), 0);
        scenario_t::raise (scenario.locations->release);
    } else {
        // Let the source settle its seal, keeping the original Spot alive until delivery.
        ASSERT_TRUE (
          fw::runtime::stateful::stateful_object_runtime_test_access_t::hold_after_source_commit (
            runtime->native_node ()->objects (), committed, cleanup));
        scenario_t::raise (scenario.locations->release);
        ASSERT_TRUE (observe ([&] { return committed->task ().await_ready (); }));
        ASSERT_TRUE (hosts.source_knows_commit ());
        ASSERT_TRUE (scenario.committed ());
        ASSERT_EQ (scenario.executions.total (3), 0);
        scenario_t::raise (*release);
    }
    ASSERT_TRUE (observe ([&] { return scenario.executions.total (3) != 0; }));
    scenario_t::raise (*cleanup);
    const bool close_first = timing == admission_time_t::before_commit;
    if (close_first) {
        scenario_t::raise (*scenario.allow_source_close);
        ASSERT_NO_FATAL_FAILURE (scenario.expect_source_close ());
    }
    ASSERT_TRUE (observe ([&] { return moving.await_ready (); }));
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated);
    // Host relocation §10.5 moves the Spot without changing membership.
    EXPECT_EQ (scenario.source_leaves.load (), 0);
    if (!close_first) {
        scenario_t::raise (*scenario.allow_source_close);
        ASSERT_NO_FATAL_FAILURE (scenario.expect_source_close ());
    }
    EXPECT_EQ (scenario.executions.on_target (3), 1) << scenario.executions.describe ();
    EXPECT_EQ (scenario.executions.target_order (), (std::vector<int>{1, 2, 3}));
    for (int item : {1, 2, 3})
        EXPECT_EQ (scenario.executions.total (item), 1);
    if (reply) {
        ASSERT_TRUE (observe ([&] { return reply->await_ready (); }));
        const auto answer = reply->result ();
        ASSERT_TRUE (answer);
        EXPECT_EQ (answer.value ().item, 3);
    }
    for (auto *host : {&hosts.target, &hosts.source}) {
        const auto stopped = host->app.shutdown ().result ();
        ASSERT_TRUE (stopped);
        EXPECT_EQ (stopped.value ().outcome, fw::termination_outcome_t::stopped);
    }
}

TEST (UserSpotRouting, PreparedSourceAdmissionKeepsCapturedSend)
{
    verify_prepared_source_admission (false, admission_time_t::captured_by_cut);
}

TEST (UserSpotRouting, PreparedSourceAdmissionKeepsCapturedRequest)
{
    verify_prepared_source_admission (true, admission_time_t::captured_by_cut);
}

TEST (UserSpotRouting, PreparedSourceAdmissionRelaysBeforeCommit)
{
    verify_prepared_source_admission (false, admission_time_t::before_commit);
}

TEST (UserSpotRouting, PreparedSourceAdmissionReturnsTheRelayedReply)
{
    verify_prepared_source_admission (true, admission_time_t::before_commit);
}

TEST (UserSpotRouting, PreparedSourceAdmissionFollowsAfterCommit)
{
    verify_prepared_source_admission (false, admission_time_t::after_commit);
}

TEST (UserSpotRouting, PreparedSourceAdmissionReturnsTheTargetReply)
{
    verify_prepared_source_admission (true, admission_time_t::after_commit);
}

TEST (UserSpotRouting, AcceptedSendFollowsTheCommittedOwner)
{
    namespace mesh = fw::runtime::mesh;
    scenario_t scenario;
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    auto runtime =
      fw::detail::spot_node_runtime_t::from (hosts.source.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (runtime);
    auto moving = hosts.relocate ();
    scenario_t::raise (scenario.capture_release);
    ASSERT_TRUE (
      observe ([&] { return scenario.locations->commit_waiting.task ().await_ready (); }));
    auto pending = mesh::service_mailbox_test_access_t::hold_next (
      runtime->native_node ()->transport ().mailbox (),
      mesh::service_mailbox_t::application_owner (fw::runtime::host::owner_kind_t::spot, room_id));
    ASSERT_TRUE (hosts.send (5));
    ASSERT_EQ (pending.wait_for (relocation_budget), std::future_status::ready);
    fw::test::scope_exit_t deliver (pending.get ());
    ASSERT_FALSE (scenario.committed ());
    release_steps.run ();
    ASSERT_TRUE (observe ([&] { return hosts.source_knows_commit (); }));
    EXPECT_EQ (scenario.executions.total (5), 0);
    deliver.run ();
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated);
    ASSERT_TRUE (observe ([&] { return scenario.executions.on_target (5) == 1; }));
    EXPECT_EQ (scenario.executions.total (5), 1);
}

class SpotRelocationSingleExecution
    : public testing::TestWithParam<std::tuple<coordination_t, kind_t>>
{
};

TEST_P (SpotRelocationSingleExecution, AcceptedItemsRunOnceInOrderOnTheTarget)
{
    const auto [coordination, kind] = GetParam ();
    const bool signaled = coordination == coordination_t::application_signaled;
    const bool requested = kind == kind_t::spot_request;
    scenario_t scenario;
    // Verify the final count after both hosts have drained detached relocation work.
    fw::test::scope_exit_t verify_close_count (
      [&] { EXPECT_EQ (scenario.source_close_count.load (), 1); });
    scenario.allow_source_close.emplace ();
    two_hosts_t hosts (scenario, coordination);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    const auto spots = hosts.spots.lock ();
    const auto gate = hosts.gate.lock ();
    ASSERT_TRUE (spots && gate);

    std::vector<int> items;
    std::map<int, fw::request_task_t<asked_t>> requests;
    const auto submit = [&] (int item) {
        items.push_back (item);
        if (!requested) {
            ASSERT_TRUE (hosts.send (item)) << "item " << item;
            return;
        }
        requests.emplace (item,
                          hosts.route->request_to_spot (fw::spot_id_t (room_id), asked_t{item})
                            .timeout (relocation_budget)
                            .async<asked_t> ());
    };
    fw::test::scope_exit_t settle_requests ([&] {
        release_steps.run ();
        for (auto &entry : requests)
            (void) observe ([&] { return entry.second.await_ready (); });
    });

    // Step 1: items 1 and 2 are accepted by the source queue and not started.
    if (signaled) {
        // The declaring turn holds the Spot's queue until the items are in it.
        scenario.before_defer = [&hosts] { hosts.start_items (false); };
        ASSERT_TRUE (
          hosts.route->send_to_spot (fw::spot_id_t (room_id), ready_t{}).async ().result ());
        ASSERT_TRUE (observe ([&] { return scenario.ready_entered.task ().await_ready (); }));
    } else {
        hosts.start_items (false);
    }
    // The queue also counts the declaring turn while that turn runs.
    const std::size_t running = signaled ? 1 : 0;
    for (const int item : {1, 2}) {
        ASSERT_NO_FATAL_FAILURE (submit (item));
        ASSERT_TRUE (observe ([&] {
            return gate->pending_count (serial_work_lane_t::application) == running + items.size ();
        }))
          << "the source queue must accept item " << item;
    }
    auto moving = hosts.relocate ();
    if (signaled) {
        ASSERT_TRUE (observe ([&] {
            return hosts.source.app.runtime_state () == fw::framework_runtime_state_t::relocating;
        }));
        scenario_t::raise (scenario.ready_release);
    }

    // Step 2: the source is sealed. Its own start policy no longer holds anything back, and
    // item 3 arrives while the source captures.
    ASSERT_TRUE (observe ([&] { return scenario.capturing.task ().await_ready (); }))
      << scenario.executions.describe ();
    for (const int item : items)
        ASSERT_EQ (scenario.executions.total (item), 0)
          << "item " << item << " must be unstarted when the source is sealed\n"
          << scenario.executions.describe ();
    hosts.start_items (true);
    ASSERT_NO_FATAL_FAILURE (submit (3));
    scenario_t::raise (scenario.capture_release);

    // Step 3: the target is prepared and its commit waits at the Location Store.
    ASSERT_TRUE (
      observe ([&] { return scenario.locations->commit_waiting.task ().await_ready (); }))
      << scenario.executions.describe ();
    if (!requested) {
        ASSERT_NO_FATAL_FAILURE (submit (4));
        // A send confirms submission only. Observe the target's acceptance before
        // allowing the next message to take the direct route (relocation flow §5.1).
        namespace sf = fw::runtime::stateful;
        const auto target =
          fw::detail::spot_node_runtime_t::from (hosts.target.app.advanced ().zlink (), mesh_name);
        ASSERT_TRUE (target);
        auto &objects = target->native_node ()->objects ();
        const auto room =
          objects.find (sf::object_kind_t::user_spot, room_id, sf::object_state_t::recovering);
        ASSERT_TRUE (room);
        ASSERT_TRUE (observe ([&] {
            return objects.pending (*room, sf::turn_domain_t::application) == items.size ();
        }));
    }
    ASSERT_FALSE (scenario.committed ());

    // Step 4: the commit is final and the source Spot is not closed yet. Its cleanup needs the
    // node's state lane, so holding the lane keeps a framework-managed source in that interval.
    // An application-signaled source needs the lane to complete its boundary first.
    std::optional<std::promise<void>> held_lane;
    fw::test::scope_exit_t release_lane ([&] {
        if (held_lane)
            held_lane->set_value ();
    });
    if (!signaled)
        held_lane.emplace (fw::runtime::state_lane_test_access_t::hold_lane (spots->lane));
    scenario_t::raise (scenario.locations->release);
    ASSERT_TRUE (observe ([&] { return scenario.committed (); }));
    if (!signaled) {
        ASSERT_TRUE (observe ([&] { return hosts.source_knows_commit (); }))
          << "the source must observe the target's commit";
        ASSERT_FALSE (scenario.source_closing.task ().await_ready ());
        ASSERT_FALSE (gate->closed ());
    }
    if (!requested)
        ASSERT_NO_FATAL_FAILURE (submit (5));
    release_lane.run ();

    ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); },
                                                       relocation_budget))
      << "relocation did not finish\n"
      << scenario.executions.describe ();
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);
    scenario_t::raise (*scenario.allow_source_close);
    ASSERT_NO_FATAL_FAILURE (scenario.expect_source_close ());

    // The source Spot is closed, so only the target can still run an item. The fence follows
    // the items in the target's queue; a second execution there precedes it.
    (void) observe ([&] {
        return std::ranges::all_of (
          items, [&] (int item) { return scenario.executions.total (item) != 0; });
    });
    ASSERT_NO_FATAL_FAILURE (submit (fence));
    ASSERT_TRUE (observe ([&] { return scenario.executions.on_target (fence) != 0; }))
      << scenario.executions.describe ();
    for (const int item : items) {
        EXPECT_EQ (scenario.executions.total (item), 1)
          << "item " << item << " must run exactly once\n"
          << scenario.executions.describe ();
        EXPECT_EQ (scenario.executions.on_target (item), 1)
          << "item " << item << " must run on the target\n"
          << scenario.executions.describe ();
    }
    EXPECT_EQ (scenario.executions.target_order (), items);
    for (auto &entry : requests) {
        const int item = entry.first;
        ASSERT_TRUE (observe ([&] { return entry.second.await_ready (); }))
          << "request " << item << " must be answered";
        const auto answer = entry.second.result ();
        ASSERT_TRUE (answer) << "request " << item << ": "
                             << (answer.error () ? answer.error ()->what () : "");
        EXPECT_EQ (answer.value ().item, item) << "each sender must receive its own reply";
    }

    for (auto *host : {&hosts.target, &hosts.source}) {
        SCOPED_TRACE (host == &hosts.target ? "target" : "source");
        const auto stopped = host->app.shutdown ().result ();
        ASSERT_TRUE (stopped);
        EXPECT_EQ (stopped.value ().outcome, fw::termination_outcome_t::stopped);
    }
}

std::string case_name (const testing::TestParamInfo<std::tuple<coordination_t, kind_t>> &info)
{
    const auto [coordination, kind] = info.param;
    return std::string (coordination == coordination_t::application_signaled ? "ApplicationSignaled"
                                                                             : "FrameworkManaged")
           + (kind == kind_t::spot_send ? "SpotSend" : "SpotRequest");
}

INSTANTIATE_TEST_SUITE_P (Modes,
                          SpotRelocationSingleExecution,
                          testing::Combine (testing::Values (coordination_t::framework_managed,
                                                             coordination_t::application_signaled),
                                            testing::Values (kind_t::spot_send,
                                                             kind_t::spot_request)),
                          case_name);
} // namespace
