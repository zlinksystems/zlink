/* SPDX-License-Identifier: Elastic-2.0 */

// Relocation flow §4.2, §4.4 and §10 on two hosts: every numbered item accepted for one Spot
// runs once, and the source starts no application turn after the Location Store holds the
// target's commit. Both relocation coordination modes follow the same rule, and so does a
// source that stops while its relocation is being decided (§9, Location runtime §10). A timer
// continues its schedule on the target (Host relocation §12, Spot timer §1).

#include "../support/aggregate_page_read_fixture.hpp"
#include "../support/scope_exit.hpp"
#include "../support/spot_host_relocation_fixture.hpp"
#include "../support/state_lane_test_access.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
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
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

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
struct published_t
{
    static constexpr const char *packet_name = "single-execution-published";
    int item = 0;
};
struct actor_sent_t
{
    static constexpr const char *packet_name = "single-execution-actor-sent";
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
template <> struct zlink::json::dto_traits<published_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("item", &published_t::item)};
};
template <> struct zlink::json::dto_traits<actor_sent_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("item", &actor_sent_t::item)};
};

namespace
{
namespace fw = zlink::framework;
using namespace std::chrono_literals;
using fw::runtime::serial_work_lane_t;
using fw::test::spot_host_relocation::host_t;
using fw::test::spot_host_relocation::observe;
using fw::test::spot_host_relocation::wait_budget;
using coordination_t = fw::spot_relocation_coordination_mode_t;

constexpr auto mesh_name = "single-execution";
constexpr auto channel_name = "single-execution-events";
constexpr auto topic = "items";
constexpr auto room_type = "room";
constexpr auto room_id = "single-execution-room";
constexpr auto actor_type = "member";
constexpr auto member_id = "single-execution-member";
constexpr auto source_rid = "single-execution-source";
constexpr auto target_rid = "single-execution-target";
// How long the source is observed between the commit and the close of its Spot.
constexpr auto observation_budget = 1s;
constexpr auto relocation_budget = 30s;
constexpr auto stop_budget = 15s;
// Timer ticks are unnumbered; the fence follows every other item of its kind.
constexpr int tick = 0;
constexpr int fence = 1000;

enum class kind_t
{
    spot_send,
    spot_request,
    actor_send,
    queued_event,
    arriving_event,
    timer_tick
};

enum class node_t
{
    source,
    target
};

enum class timer_plan_t
{
    none,
    source_only,
    every_node
};

struct tick_record_t
{
    node_t node;
    std::uint64_t delivery = 0;
    std::uint64_t scheduled = 0;
    std::uint64_t skipped = 0;
    std::chrono::steady_clock::time_point at;
};

// The source host's view of the shared Location Store. Only its reads can be refused.
class source_store_view_t final : public fw::location_store_t
{
  public:
    explicit source_store_view_t (std::shared_ptr<fw::location_store_t> inner) :
        _inner (std::move (inner))
    {
    }
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        if (unreadable) {
            if (key.value.starts_with (std::string_view ("authority\0", 10)))
                ++refused_authorities;
            return refusal<fw::store_read_result_t> ();
        }
        return _inner->read (std::move (key));
    }
    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        if (unreadable)
            return refusal<fw::store_scan_result_t> ();
        return _inner->scan (std::move (request));
    }
    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        return _inner->write (std::move (request));
    }
    std::atomic_bool unreadable{false};
    std::atomic_size_t refused_authorities{0};

  private:
    template <typename T> static fw::task_t<T> refusal ()
    {
        return fw::task_t<T> (fw::result_t<T>::failure (fw::framework_error_kind_t::unavailable,
                                                        "Location Store read is unavailable"));
    }
    std::shared_ptr<fw::location_store_t> _inner;
};

class executions_t
{
  public:
    void add (int item, node_t node, bool committed)
    {
        std::lock_guard lock (_mutex);
        auto &counts = _items[item];
        if (node == node_t::target)
            ++counts.target;
        else if (committed)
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

    int on_source_after_commit () const
    {
        std::lock_guard lock (_mutex);
        int count = 0;
        for (const auto &[_, counts] : _items)
            count += counts.source_after_commit;
        return count;
    }

    std::string describe () const
    {
        std::lock_guard lock (_mutex);
        std::ostringstream text;
        text << "executions per item (0 is the timer, " << fence << " is the fence):";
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
    std::vector<tick_record_t> ticks_on (node_t node) const
    {
        std::lock_guard lock (tick_mutex);
        std::vector<tick_record_t> found;
        for (const auto &tick : ticks)
            if (tick.node == node)
                found.push_back (tick);
        return found;
    }
    static void raise (signal_t &signal)
    {
        (void) signal.complete (fw::result_t<void>::success ());
    }

    fw::runtime::in_memory_location_store_t store;
    std::shared_ptr<fw::test::paused_aggregate_commit_store_t> locations =
      std::make_shared<fw::test::paused_aggregate_commit_store_t> (store);
    std::shared_ptr<source_store_view_t> source_view =
      std::make_shared<source_store_view_t> (locations);
    executions_t executions;
    timer_plan_t timer = timer_plan_t::none;
    std::chrono::milliseconds timer_period = 5ms;
    std::chrono::steady_clock::time_point timer_registered_at;
    mutable std::mutex tick_mutex;
    std::vector<tick_record_t> ticks;
    std::atomic_int accepted_joins{0};
    std::atomic_bool source_closed_after_commit{false};
    signal_t ready_entered, ready_release;
    signal_t capturing, capture_release;
    std::atomic<std::size_t> lifecycle_turns{0};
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
    struct pulse_t
    {
        void handle (room_t &room, const fw::timer_tick_t &due)
        {
            room.scenario.record (tick, room.node);
            std::lock_guard lock (room.scenario.tick_mutex);
            room.scenario.ticks.push_back ({room.node, due.delivery_index, due.scheduled_index,
                                            due.skipped_ticks, std::chrono::steady_clock::now ()});
        }
    };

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
        _context.handlers ().add_actor_send<&room_t::actor_sent> ();
        _context.handlers ().add_subscribe<&room_t::published> (channel_name, topic);
    }

    fw::task_t<void> ready (const ready_t &)
    {
        scenario_t::raise (scenario.ready_entered);
        co_await scenario.ready_release.task ();
        scenario.before_defer ();
        _context.relocation_ready ().defer ();
    }
    void sent (const sent_t &message) { scenario.record (message.item, node); }
    asked_t asked (const asked_t &request)
    {
        scenario.record (request.item, node);
        return request;
    }
    void published (const published_t &event) { scenario.record (event.item, node); }
    void actor_sent (member_t &, fw::message_context_t &, const actor_sent_t &message)
    {
        scenario.record (message.item, node);
    }

    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &) override
    {
        co_return fw::spot_create_response_t::accept ();
    }
    fw::task_t<void> on_initialize () override
    {
        if (scenario.timer == timer_plan_t::every_node
            || (scenario.timer == timer_plan_t::source_only && node == node_t::source)) {
            if (node == node_t::source)
                scenario.timer_registered_at = std::chrono::steady_clock::now ();
            (void) _context.add_timer<pulse_t> ("pulse", scenario.timer_period);
        }
        co_return;
    }
    fw::task_t<void> on_closing (const fw::spot_closing_context_t &context,
                                 std::stop_token) override
    {
        if (node == node_t::source && context.reason == fw::spot_close_reason_t::relocation_out)
            scenario.source_closed_after_commit = scenario.committed ();
        co_return;
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (member_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (member_t &) override { co_return; }

    scenario_t &scenario;
    const node_t node;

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
        co_return std::vector<std::byte>{};
    }
    fw::task_t<void> restore (room_t &, std::vector<std::byte>, std::stop_token) override
    {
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
        configure (source, source_rid, node_t::source, _scenario.source_view);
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

        configure (target, target_rid, node_t::target, _scenario.locations);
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
        member_queue = runtime.actor_application_queue (member_id).result ().value ();
        ASSERT_FALSE (member_queue.expired ());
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
    std::weak_ptr<fw::runtime::serial_execution_queue_t> member_queue;

  private:
    void configure (host_t &host,
                    const char *rid,
                    node_t node,
                    std::shared_ptr<fw::location_store_t> locations)
    {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin = 1ms;
        options.add_location_store (std::move (locations));
        options.add_relocation_store (_relocations);
        auto mesh = options.add_route_mesh (mesh_name);
        mesh.channel_name (channel_name).server ();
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
    scenario.source_view->unreadable = false;
    scenario_t::raise (scenario.ready_release);
    scenario_t::raise (scenario.capture_release);
    scenario_t::raise (scenario.locations->release);
}

class SpotRelocationSingleExecution
    : public testing::TestWithParam<std::tuple<coordination_t, kind_t>>
{
};

TEST_P (SpotRelocationSingleExecution, EachItemRunsOnceAndNoneOnTheCommittedSource)
{
    const auto coordination = std::get<0> (GetParam ());
    const auto kind = std::get<1> (GetParam ());
    const bool signaled = coordination == coordination_t::application_signaled;
    scenario_t scenario;
    if (kind == kind_t::timer_tick)
        scenario.timer = timer_plan_t::every_node;
    two_hosts_t hosts (scenario, coordination);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    const auto spots = hosts.spots.lock ();
    const auto gate = hosts.gate.lock ();
    const auto member_queue = hosts.member_queue.lock ();
    ASSERT_TRUE (spots && gate && member_queue);

    std::vector<fw::request_task_t<asked_t>> requests;
    const auto submit = [&] (int item) {
        switch (kind) {
            case kind_t::spot_request:
                requests.push_back (
                  hosts.route->request_to_spot (fw::spot_id_t (room_id), asked_t{item})
                    .timeout (relocation_budget)
                    .async<asked_t> ());
                return true;
            case kind_t::actor_send:
                return static_cast<bool> (hosts.target_services->get_required<fw::actor_client_t> ()
                                            .send (fw::actor_id_t (member_id), actor_sent_t{item})
                                            .async ()
                                            .result ());
            case kind_t::queued_event:
            case kind_t::arriving_event:
                return static_cast<bool> (
                  hosts.target_services->get_required<fw::spot_publisher_client_t> ()
                    .publish (channel_name, topic, published_t{item})
                    .async ()
                    .result ());
            case kind_t::spot_send:
            case kind_t::timer_tick:
                break;
        }
        return hosts.send (item);
    };
    fw::test::scope_exit_t settle_requests ([&] {
        release_steps.run ();
        for (auto &request : requests)
            (void) observe ([&] { return request.await_ready (); });
    });

    // Step 1: items the source queue accepted but did not start before the relocation.
    const auto waiting = [&] {
        return (kind == kind_t::actor_send ? member_queue : gate)
          ->pending_count (serial_work_lane_t::application);
    };
    // The queue also counts the declaring turn while that turn runs.
    const std::size_t running = signaled && kind != kind_t::actor_send ? 1 : 0;
    std::vector<int> items;
    if (signaled) {
        // The declaring turn holds the Spot's queue until the items are in it.
        scenario.before_defer = [&scenario, owner = std::weak_ptr (gate)] {
            const auto queue = owner.lock ();
            if (!queue)
                return;
            queue->set_application_start_policy ([] (const auto &) { return false; });
            // After this many lifecycle turns the queue selects application work first, so the
            // turn after the readiness boundary is an application turn when one may start.
            for (std::size_t turn = 1; turn != fw::runtime::dispatch_limits::lifecycle_burst_limit;
                 ++turn) {
                fw::runtime::serial_work_options_t options;
                options.lane = serial_work_lane_t::lifecycle;
                if (!queue->try_post (
                      "lifecycle-turn", [&scenario] { ++scenario.lifecycle_turns; },
                      std::move (options)))
                    throw std::runtime_error ("lifecycle turn was not accepted");
            }
        };
        ASSERT_TRUE (
          hosts.route->send_to_spot (fw::spot_id_t (room_id), ready_t{}).async ().result ());
        ASSERT_TRUE (observe ([&] { return scenario.ready_entered.task ().await_ready (); }));
    } else {
        hosts.start_items (false);
    }
    if (kind == kind_t::timer_tick) {
        ASSERT_TRUE (observe ([&] { return waiting () == running + 1; }))
          << "a due tick must wait in the source queue";
    } else if (kind != kind_t::arriving_event) {
        for (const int item : {1, 2}) {
            ASSERT_TRUE (submit (item)) << "item " << item;
            items.push_back (item);
        }
        ASSERT_TRUE (observe ([&] { return waiting () == running + items.size (); }))
          << "waiting=" << waiting ();
    }

    auto moving = hosts.relocate ();
    if (signaled) {
        ASSERT_TRUE (observe ([&] {
            return hosts.source.app.runtime_state () == fw::framework_runtime_state_t::relocating;
        }));
        scenario_t::raise (scenario.ready_release);
    }

    // Step 2: the source is sealed. Its own start policy no longer holds anything back.
    ASSERT_TRUE (observe ([&] { return scenario.capturing.task ().await_ready (); }))
      << scenario.executions.describe ();
    for (const int item : items)
        ASSERT_EQ (scenario.executions.total (item), 0)
          << "item " << item << " must be unstarted when the source is sealed\n"
          << scenario.executions.describe ();
    hosts.start_items (true);
    const auto submit_arriving = [&] (int item) {
        ASSERT_TRUE (submit (item)) << "item " << item;
        items.push_back (item);
    };
    const bool addressed =
      kind == kind_t::spot_send || kind == kind_t::spot_request || kind == kind_t::actor_send;
    if (addressed)
        ASSERT_NO_FATAL_FAILURE (submit_arriving (3));
    scenario_t::raise (scenario.capture_release);

    // Step 3: the target is prepared and its commit waits at the Location Store.
    ASSERT_TRUE (
      observe ([&] { return scenario.locations->commit_waiting.task ().await_ready (); }))
      << scenario.executions.describe ();
    if (kind == kind_t::spot_send || kind == kind_t::actor_send)
        ASSERT_NO_FATAL_FAILURE (submit_arriving (4));
    if (kind == kind_t::arriving_event) {
        const auto before = waiting ();
        ASSERT_NO_FATAL_FAILURE (submit_arriving (4));
        // Lets the event reach the source before the commit; the source may also refuse it.
        (void) fw::test::host_lifecycle::wait_until ([&] { return waiting () > before; },
                                                     observation_budget);
    }
    ASSERT_FALSE (scenario.committed ());

    // Step 4: the commit is final and the source Spot is not closed yet. Its cleanup needs the
    // node's state lane, so holding the lane keeps the source in that interval. An
    // application-signaled source needs the lane to complete its boundary first; the lifecycle
    // turns above fix the order of its next turn instead.
    std::optional<std::promise<void>> held_lane;
    fw::test::scope_exit_t release_lane ([&] {
        if (held_lane)
            held_lane->set_value ();
    });
    if (!signaled)
        held_lane.emplace (fw::runtime::state_lane_test_access_t::hold_lane (spots->lane));
    scenario_t::raise (scenario.locations->release);
    ASSERT_TRUE (observe ([&] { return scenario.committed (); }));
    ASSERT_TRUE (scenario.locations->commit_applied.task ().result ().value ());
    if (!signaled) {
        ASSERT_TRUE (observe ([&] { return hosts.source_knows_commit (); }))
          << "the source must observe the target's commit";
        ASSERT_FALSE (scenario.source_closed_after_commit.load ());
        ASSERT_FALSE (gate->closed ());
    }
    if (kind == kind_t::spot_send || kind == kind_t::actor_send)
        ASSERT_NO_FATAL_FAILURE (submit_arriving (5));
    if (!signaled)
        (void) fw::test::host_lifecycle::wait_until (
          [&] { return scenario.executions.on_source_after_commit () != 0; }, observation_budget);
    release_lane.run ();

    ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); },
                                                       relocation_budget))
      << "relocation did not finish\n"
      << scenario.executions.describe ();
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);
    ASSERT_TRUE (scenario.source_closed_after_commit.load ())
      << "the source Spot must close after the commit";
    if (signaled)
        ASSERT_EQ (scenario.lifecycle_turns.load (),
                   fw::runtime::dispatch_limits::lifecycle_burst_limit - 1);

    // The source Spot is closed, so only the target can still run an item. The fence follows
    // the items in the target's queue; a second execution there precedes it.
    (void) observe ([&] {
        return std::ranges::all_of (
          items, [&] (int item) { return scenario.executions.total (item) != 0; });
    });
    ASSERT_TRUE (submit (fence));
    ASSERT_TRUE (observe ([&] { return scenario.executions.on_target (fence) != 0; }))
      << scenario.executions.describe ();
    if (kind == kind_t::timer_tick)
        EXPECT_TRUE (observe ([&] { return scenario.executions.on_target (tick) != 0; }))
          << "the timer must continue on the target\n"
          << scenario.executions.describe ();
    for (const int item : items)
        EXPECT_EQ (scenario.executions.total (item), 1)
          << "item " << item << " must run exactly once\n"
          << scenario.executions.describe ();
    EXPECT_EQ (scenario.executions.on_source_after_commit (), 0)
      << "the source must start no item after the commit\n"
      << scenario.executions.describe ();
}

std::string case_name (const testing::TestParamInfo<std::tuple<coordination_t, kind_t>> &info)
{
    const auto [coordination, kind] = info.param;
    const std::string mode = coordination == coordination_t::application_signaled
                               ? "ApplicationSignaled"
                               : "FrameworkManaged";
    switch (kind) {
        case kind_t::spot_send:
            return mode + "SpotSend";
        case kind_t::spot_request:
            return mode + "SpotRequest";
        case kind_t::actor_send:
            return mode + "ActorSend";
        case kind_t::queued_event:
            return mode + "QueuedEvent";
        case kind_t::arriving_event:
            return mode + "ArrivingEvent";
        case kind_t::timer_tick:
            return mode + "TimerTick";
    }
    return mode;
}

INSTANTIATE_TEST_SUITE_P (Modes,
                          SpotRelocationSingleExecution,
                          testing::Combine (testing::Values (coordination_t::framework_managed,
                                                             coordination_t::application_signaled),
                                            testing::Values (kind_t::spot_send,
                                                             kind_t::spot_request,
                                                             kind_t::actor_send,
                                                             kind_t::queued_event,
                                                             kind_t::arriving_event,
                                                             kind_t::timer_tick)),
                          case_name);

// How the source's relocation stands when the source host is asked to stop.
enum class decision_t
{
    committed,
    uncommitted,
    committed_unread,
    uncommitted_unread
};

class SpotRelocationSourceStop : public testing::TestWithParam<decision_t>
{
};

TEST_P (SpotRelocationSourceStop, StoredOwnerAloneRunsTheAcceptedItems)
{
    const auto decision = GetParam ();
    const bool commits_first =
      decision == decision_t::committed || decision == decision_t::committed_unread;
    const bool unread =
      decision == decision_t::committed_unread || decision == decision_t::uncommitted_unread;
    scenario_t scenario;
    auto &view = *scenario.source_view;
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());

    // Items 1 and 2 wait in the source queue, 3 arrives after the source is sealed and 4
    // while the target's commit waits at the Location Store.
    hosts.start_items (false);
    for (const int item : {1, 2})
        ASSERT_TRUE (hosts.send (item)) << "item " << item;
    ASSERT_TRUE (observe ([&] {
        const auto gate = hosts.gate.lock ();
        return gate && gate->pending_count (serial_work_lane_t::application) == 2;
    }))
      << "the source queue must hold items 1 and 2";
    auto moving = hosts.relocate ();
    ASSERT_TRUE (observe ([&] { return scenario.capturing.task ().await_ready (); }));
    hosts.start_items (true);
    ASSERT_TRUE (hosts.send (3));
    scenario_t::raise (scenario.capture_release);
    ASSERT_TRUE (
      observe ([&] { return scenario.locations->commit_waiting.task ().await_ready (); }));
    ASSERT_TRUE (hosts.send (4));
    const std::vector<int> items{1, 2, 3, 4};
    for (const int item : items)
        ASSERT_EQ (scenario.executions.total (item), 0)
          << "item " << item << " must be unstarted before the decision\n"
          << scenario.executions.describe ();

    // The source cannot learn the decision before it is asked to stop.
    view.unreadable = decision != decision_t::uncommitted;
    if (commits_first) {
        scenario_t::raise (scenario.locations->release);
        ASSERT_TRUE (observe ([&] { return scenario.committed (); }));
        ASSERT_FALSE (hosts.source_knows_commit ());
    }
    ASSERT_FALSE (moving.await_ready ());
    auto stopping = hosts.source.app.shutdown (unread ? 3s : 10s);
    const auto refused = view.refused_authorities.load ();
    if (unread)
        ASSERT_TRUE (observe ([&] { return view.refused_authorities.load () > refused; }))
          << "the stopping source must try to read the decision";
    else
        view.unreadable = false;

    ASSERT_TRUE (
      fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); }, stop_budget))
      << "the relocation call must end with the source\n"
      << scenario.executions.describe ();
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    EXPECT_EQ (moved.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (moved.value ().reason, fw::relocation_reason_t::shutdown_requested);
    ASSERT_TRUE (
      fw::test::host_lifecycle::wait_until ([&] { return stopping.await_ready (); }, stop_budget))
      << "the source must stop\n"
      << scenario.executions.describe ();
    if (!commits_first) {
        // The target's delayed commit reaches the Store after the source has stopped.
        scenario_t::raise (scenario.locations->release);
        ASSERT_TRUE (
          observe ([&] { return scenario.locations->commit_applied.task ().await_ready (); }));
    }
    if (decision == decision_t::uncommitted)
        ASSERT_FALSE (scenario.committed ()) << "the source must have kept the Spot";

    if (scenario.committed ()) {
        // The fence follows every item in the target's queue.
        (void) observe ([&] {
            return std::ranges::all_of (
              items, [&] (int item) { return scenario.executions.total (item) != 0; });
        });
        ASSERT_TRUE (hosts.send (fence));
        ASSERT_TRUE (observe ([&] { return scenario.executions.on_target (fence) != 0; }))
          << scenario.executions.describe ();
    }
    for (const int item : items) {
        if (unread)
            EXPECT_LE (scenario.executions.total (item), 1)
              << "item " << item << " must run at most once\n"
              << scenario.executions.describe ();
        else
            EXPECT_EQ (scenario.executions.total (item), 1)
              << "item " << item << " must run exactly once\n"
              << scenario.executions.describe ();
    }
    EXPECT_EQ (scenario.executions.on_source_after_commit (), 0)
      << "the source must start no item after the commit\n"
      << scenario.executions.describe ();
}

std::string decision_name (const testing::TestParamInfo<decision_t> &info)
{
    switch (info.param) {
        case decision_t::committed:
            return "Committed";
        case decision_t::uncommitted:
            return "Uncommitted";
        case decision_t::committed_unread:
            return "CommittedUnread";
        case decision_t::uncommitted_unread:
            return "UncommittedUnread";
    }
    return "Unknown";
}

INSTANTIATE_TEST_SUITE_P (Decisions,
                          SpotRelocationSourceStop,
                          testing::Values (decision_t::committed,
                                           decision_t::uncommitted,
                                           decision_t::committed_unread,
                                           decision_t::uncommitted_unread),
                          decision_name);

class SpotRelocationTimerSchedule : public testing::TestWithParam<timer_plan_t>
{
};

TEST_P (SpotRelocationTimerSchedule, NextTickOnTheTargetFollowsTheSourceSchedule)
{
    // A tick may run up to one period late, so the period is the allowance for a loaded
    // machine; a relocation itself takes a fraction of it.
    constexpr auto period = 2s;
    // The schedule crosses hosts in whole wall-clock milliseconds, and the two clocks differ.
    constexpr auto clock_tolerance = 100ms;
    scenario_t scenario;
    scenario.timer = GetParam ();
    scenario.timer_period = period;
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    ASSERT_TRUE (fw::test::host_lifecycle::wait_until (
      [&] { return !scenario.ticks_on (node_t::source).empty (); }, 3 * period))
      << "the timer must run on the source first";

    // Nothing in this case needs the held capture or the held commit.
    scenario_t::raise (scenario.capture_release);
    scenario_t::raise (scenario.locations->release);
    auto moving = hosts.relocate ();
    ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); },
                                                       relocation_budget));
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);

    ASSERT_TRUE (fw::test::host_lifecycle::wait_until (
      [&] { return !scenario.ticks_on (node_t::target).empty (); }, 3 * period))
      << "the timer must continue on the target\n"
      << scenario.executions.describe ();
    const auto last = scenario.ticks_on (node_t::source).back ();
    const auto next = scenario.ticks_on (node_t::target).front ();
    std::ostringstream ticks;
    for (const auto &[name, tick] :
         {std::pair{"last source tick", last}, std::pair{"first target tick", next}})
        ticks << "\n  " << name << ": delivery=" << tick.delivery
              << ", scheduled=" << tick.scheduled << ", skipped=" << tick.skipped
              << ", after registration="
              << std::chrono::duration_cast<std::chrono::milliseconds> (
                   tick.at - scenario.timer_registered_at)
                   .count ()
              << "ms";
    EXPECT_EQ (next.delivery, last.delivery + 1)
      << "the delivery index must continue" << ticks.str ();
    EXPECT_GT (next.scheduled, last.scheduled)
      << "the scheduled index must continue" << ticks.str ();
    EXPECT_EQ (next.skipped, next.scheduled - last.scheduled - 1)
      << "skipped ticks must match the scheduled index" << ticks.str ();
    const auto due =
      scenario.timer_registered_at + period * static_cast<std::int64_t> (next.scheduled);
    EXPECT_GE (next.at, due - clock_tolerance)
      << "the tick must not run before its scheduled time" << ticks.str ();
    EXPECT_LT (next.at, due + period)
      << "the tick must run within one period of its scheduled time" << ticks.str ();
    EXPECT_EQ (scenario.executions.on_source_after_commit (), 0)
      << "the source must start no tick after the commit" << ticks.str ();
}

INSTANTIATE_TEST_SUITE_P (Registrations,
                          SpotRelocationTimerSchedule,
                          testing::Values (timer_plan_t::source_only, timer_plan_t::every_node),
                          [] (const auto &info) {
                              return std::string (info.param == timer_plan_t::source_only
                                                    ? "RegisteredOnce"
                                                    : "RegisteredAgainOnTarget");
                          });
} // namespace
