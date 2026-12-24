/* SPDX-License-Identifier: Elastic-2.0 */

// Relocation flow §4.2, §4.4, §5.2, §10 and §13 on two hosts: every item accepted for
// a Spot and its Actors runs once in accepted order, each request is answered to its sender, and
// the source starts no application work after the Location Store holds the target's commit. Both
// relocation coordination modes and both execution modes follow the same rule. A source that
// keeps its owner runs what it accepted, also while it stops (Host relocation §14).

#include "../support/aggregate_page_read_fixture.hpp"
#include "../support/scope_exit.hpp"
#include "../support/spot_host_relocation_fixture.hpp"
#include "../support/state_lane_test_access.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/execution/serial_application_record.hpp"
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
struct changed_t
{
    static constexpr const char *packet_name = "single-execution-changed";
    int value = 0;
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
template <> struct zlink::json::dto_traits<changed_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &changed_t::value)};
};

namespace
{
namespace fw = zlink::framework;
using namespace std::chrono_literals;
using fw::runtime::serial_work_lane_t;
using fw::test::spot_host_relocation::host_t;
using fw::test::spot_host_relocation::observe;
using coordination_t = fw::spot_relocation_coordination_mode_t;
using execution_t = fw::user_spot_execution_mode_t;

constexpr auto mesh_name = "single-execution";
constexpr auto channel_name = "single-execution-events";
constexpr auto topic = "items";
constexpr auto room_type = "room";
constexpr auto room_id = "single-execution-room";
constexpr auto actor_type = "member";
constexpr const char *member_ids[] = {"single-execution-member", "single-execution-member-b"};
constexpr auto source_rid = "single-execution-source";
constexpr auto target_rid = "single-execution-target";
// How long a source that must not go on is observed.
constexpr auto observation_budget = 1s;
constexpr auto relocation_budget = 30s;
constexpr auto stop_budget = 15s;
// Timer ticks are unnumbered. The fence follows every other item of its queue.
constexpr int tick = 0;
constexpr int fence = 1000;

enum class kind_t
{
    spot_send,
    spot_request,
    actor_send,
    timer_tick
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
        (node == node_t::target ? _target_order : _source_order).push_back (item);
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
        for (const auto &entry : _items)
            count += entry.second.source_after_commit;
        return count;
    }

    // The runs of the given items on one node, in the order they ran.
    std::vector<int> order_of (const std::vector<int> &items, node_t node) const
    {
        std::lock_guard lock (_mutex);
        auto order = node == node_t::target ? _target_order : _source_order;
        std::erase_if (order, [&] (int item) { return std::ranges::count (items, item) == 0; });
        return order;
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
    std::vector<int> _source_order, _target_order;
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

// What the handler of an Actor's item found.
struct arrival_t
{
    bool in_room = false;
    int value = 0;
    bool change_ended = false;
};

// Everything the two hosts' application objects share with the test.
struct scenario_t
{
    using signal_t = fw::task_completion_source_t<void>;

    void record (int item, node_t node) { executions.add (item, node, committed ()); }
    void record_member (int item, node_t node, bool in_room, int value)
    {
        {
            std::lock_guard lock (_arrivals_mutex);
            _arrivals[item] = {in_room, value, change_ended.load ()};
        }
        record (item, node);
    }
    arrival_t arrival (int item) const
    {
        std::lock_guard lock (_arrivals_mutex);
        const auto found = _arrivals.find (item);
        return found == _arrivals.end () ? arrival_t{} : found->second;
    }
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
    std::shared_ptr<source_store_view_t> source_view =
      std::make_shared<source_store_view_t> (locations);
    executions_t executions;
    std::size_t members = 1;
    // Members stay in the Entry Spot unless they join the room.
    bool members_join = true;
    execution_t execution = execution_t::spot_wide;
    bool timer = false;
    // The source's capture fails, so the relocation ends before the target owns anything.
    bool capture_fails = false;
    bool room_keeps_state = true;
    bool members_keep_state = false;
    std::atomic_int accepted_joins{0};
    std::atomic_bool source_closed_after_commit{false};
    std::atomic_bool sealed_work_reported{false};
    signal_t ready_entered, ready_release;
    signal_t capturing, capture_release;
    // A member's handler changes the member's value after this release.
    signal_t change_entered, change_release;
    std::atomic_bool change_ended{false};
    std::atomic_int captured_members{0}, captured_before_change_ended{0};
    // The source's timer callback ends after this release.
    std::atomic_bool pulse_waits{false}, pulse_ended{false};
    std::atomic_int overlapping_pulses{0};
    signal_t pulse_entered, pulse_release;
    std::atomic<std::size_t> lifecycle_turns{0};
    // Runs in the source turn that declares readiness, just before it does.
    std::function<void ()> before_defer;

  private:
    mutable std::mutex _arrivals_mutex;
    std::map<int, arrival_t> _arrivals;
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
    fw::task_t<void> change (int to)
    {
        scenario_t::raise (_scenario.change_entered);
        co_await _scenario.change_release.task ();
        value = to;
        _scenario.change_ended = true;
    }
    scenario_t &scenario () noexcept { return _scenario; }

    int value = 0;

  private:
    fw::actor_context_t _context;
    scenario_t &_scenario;
};

class member_adapter_t final : public fw::actor_relocation_adapter_t<member_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (member_t &member, std::stop_token) override
    {
        auto &scenario = member.scenario ();
        if (!scenario.change_ended)
            ++scenario.captured_before_change_ended;
        std::vector<std::byte> state{static_cast<std::byte> (member.value)};
        ++scenario.captured_members;
        co_return state;
    }
    fw::task_t<void>
    restore (member_t &member, std::vector<std::byte> state, std::stop_token) override
    {
        member.value = std::to_integer<int> (state.at (0));
        co_return;
    }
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
    entry_t (fw::entry_spot_context_t context, scenario_t &scenario, node_t node) :
        _context (std::move (context)), _scenario (scenario), _node (node)
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_send<&entry_t::enter> ();
        _context.handlers ().add_actor_send<&entry_t::actor_sent> ();
        _context.handlers ().add_actor_send<&entry_t::changed> ();
    }
    void actor_sent (member_t &member, fw::message_context_t &, const actor_sent_t &message)
    {
        _scenario.record_member (message.item, _node, false, member.value);
    }
    fw::task_t<void> changed (member_t &member, fw::message_context_t &, const changed_t &message)
    {
        return member.change (message.value);
    }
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
    scenario_t &_scenario;
    const node_t _node;
};

class room_t final : public fw::spot_t<member_t>
{
  public:
    struct pulse_t
    {
        fw::task_t<void> handle (room_t &room, const fw::timer_tick_t &)
        {
            auto &scenario = room.scenario;
            const bool waits = scenario.pulse_waits;
            scenario.record (tick, room.node);
            if (waits && room.node == node_t::target && !scenario.pulse_ended)
                ++scenario.overlapping_pulses;
            if (!waits || room.node == node_t::target)
                co_return;
            scenario_t::raise (scenario.pulse_entered);
            co_await scenario.pulse_release.task ();
            scenario.pulse_ended = true;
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
        _context.handlers ().add_actor_send<&room_t::changed> ();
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
    void published (const published_t &event) { scenario.record (event.item, node); }
    asked_t asked (const asked_t &request)
    {
        scenario.record (request.item, node);
        return request;
    }
    void actor_sent (member_t &member, fw::message_context_t &, const actor_sent_t &message)
    {
        scenario.record_member (message.item, node, true, member.value);
    }
    fw::task_t<void> changed (member_t &member, fw::message_context_t &, const changed_t &message)
    {
        return member.change (message.value);
    }

    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &) override
    {
        co_return fw::spot_create_response_t::accept ();
    }
    fw::task_t<void> on_initialize () override
    {
        if (scenario.timer)
            (void) _context.add_timer<pulse_t> ("pulse", 5ms);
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
        if (room.scenario.capture_fails)
            throw std::runtime_error ("intentional source capture failure");
        co_return std::vector<std::byte>{};
    }
    fw::task_t<void> restore (room_t &, std::vector<std::byte>, std::stop_token) override
    {
        co_return;
    }
};

// Two hosts of one mesh. The source owns the Spot and its members when start () returns.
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
        auto &services =
          source_services.emplace (source.app.advanced ().services ().build_provider ());
        const auto created = services.get_required<fw::spot_manager_t> ()
                               .get_or_create (fw::spot_id_t (room_id), room_type)
                               .async ()
                               .result ();
        ASSERT_TRUE (created);
        ASSERT_EQ (created.value ().spot.node_rid ().value (), source_rid);
        _generation = created.value ().spot.object_generation ();
        // A member makes the unit an aggregate, whose commit the store fixture can hold.
        for (std::size_t member = 0; member != _scenario.members; ++member) {
            const fw::actor_id_t id (member_ids[member]);
            ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                           .get_or_create (id, actor_type)
                           .async ()
                           .result ());
            if (!_scenario.members_join)
                continue;
            ASSERT_TRUE (services.get_required<fw::actor_client_t> ()
                           .send (id, enter_t{room_id})
                           .async ()
                           .result ());
            ASSERT_TRUE (observe (
              [&] { return _scenario.accepted_joins.load () == static_cast<int> (member) + 1; }));
        }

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

        const auto spot_state = [] (host_t &host) {
            return fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
              .front ()
              ->spot_state;
        };
        const auto native = [] (const auto &state) {
            return state->lane.run ([&] { return state->native_node.lock (); }).get ();
        };
        const auto state = spot_state (source);
        const fw::detail::spot_node_runtime_t runtime (state);
        spots = state;
        gate = runtime.spot_execution_queue (room_id).result ().value ();
        ASSERT_FALSE (gate.expired ());
        for (std::size_t member = 0; member != _scenario.members; ++member) {
            member_queues.push_back (
              runtime.actor_application_queue (member_ids[member]).result ().value ());
            ASSERT_FALSE (member_queues.back ().expired ());
        }
        _native = native (state);
        _target_native = native (spot_state (target));
        ASSERT_FALSE (_native.expired () || _target_native.expired ());
    }

    // A SpotWide member starts through the Spot's queue. Any other Actor has only its own.
    void start_items (bool allowed) const
    {
        const auto apply = [allowed] (const auto &owner) {
            if (const auto queue = owner.lock ())
                queue->set_application_start_policy ([allowed] (const auto &) { return allowed; });
        };
        apply (gate);
        if (_scenario.execution == execution_t::per_actor || !_scenario.members_join)
            std::ranges::for_each (member_queues, apply);
    }

    bool send (int item)
    {
        return static_cast<bool> (
          route->send_to_spot (fw::spot_id_t (room_id), sent_t{item}).async ().result ());
    }

    // The source host publishes to its own Spots and to the other host's.
    bool publish (int item)
    {
        return static_cast<bool> (source_services->get_required<fw::spot_publisher_client_t> ()
                                    .publish (channel_name, topic, published_t{item})
                                    .async ()
                                    .result ());
    }

    bool send_to_member (std::size_t member, int item)
    {
        return static_cast<bool> (target_services->get_required<fw::actor_client_t> ()
                                    .send (fw::actor_id_t (member_ids[member]), actor_sent_t{item})
                                    .async ()
                                    .result ());
    }

    bool change_member (std::size_t member, int value)
    {
        return static_cast<bool> (target_services->get_required<fw::actor_client_t> ()
                                    .send (fw::actor_id_t (member_ids[member]), changed_t{value})
                                    .async ()
                                    .result ());
    }

    // The Spot that the Location Store names for the member.
    std::optional<std::string> stored_spot_of (std::size_t member)
    {
        const auto found = target_services->get_required<fw::actor_manager_t> ()
                             .find_spot (fw::actor_id_t (member_ids[member]))
                             .result ();
        if (!found || !found.value ())
            return std::nullopt;
        return std::string (found.value ()->spot_id ());
    }

    // Whether a relocation has stopped new application work of the Spot or of the member.
    bool sealed_spot () const
    {
        const auto queue = gate.lock ();
        return queue && queue->relocation_sealed ();
    }
    bool sealed_member (std::size_t member) const
    {
        const auto queue = member_queues[member].lock ();
        return queue && queue->relocation_sealed ();
    }

    // Application work the source holds unstarted for the Spot and for its members.
    std::size_t waiting_in_spot () const { return waiting_in (gate); }
    std::size_t waiting_in_member (std::size_t member) const
    {
        return waiting_in (member_queues[member]);
    }

    // Items that a relocating node keeps for the Spot: the source's saved work and ingress hold,
    // or the queue of the Spot that the target restores.
    std::size_t kept_by (node_t node) const
    {
        namespace sf = fw::runtime::stateful;
        const auto native = (node == node_t::source ? _native : _target_native).lock ();
        if (!native)
            return 0;
        const auto spot =
          native->objects ().find (sf::object_kind_t::user_spot, room_id, std::nullopt);
        return spot ? native->objects ().pending (*spot, sf::turn_domain_t::application) : 0;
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
    std::optional<fw::service_provider_t> source_services, target_services;
    std::optional<fw::route_client_t> route;
    // The source host alone decides how long its own objects live.
    std::weak_ptr<fw::detail::spot_node_builder_state_t> spots;
    std::weak_ptr<fw::runtime::serial_execution_queue_t> gate;
    std::vector<std::weak_ptr<fw::runtime::serial_execution_queue_t>> member_queues;

  private:
    static std::size_t
    waiting_in (const std::weak_ptr<fw::runtime::serial_execution_queue_t> &owner)
    {
        const auto queue = owner.lock ();
        return queue ? queue->pending_count (serial_work_lane_t::application) : 0;
    }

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
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
        if (node == node_t::source)
            fw::detail::dispatch_options_access_t::set_observer_for_tests (
              options.configure_dispatch (),
              [&reported = _scenario.sealed_work_reported] (const fw::message_flow_event_t &event) {
                  if (event.detail_result == "sealed_application_cancelled")
                      reported = true;
              });
        auto mesh = options.add_route_mesh (mesh_name);
        mesh.channel_name (channel_name).server ();
        mesh.set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<entry_t> (
            [&scenario = _scenario, node] (fw::entry_spot_context_t context) {
                return std::make_shared<entry_t> (std::move (context), scenario, node);
            })
          .add_actor_factory<member_t, member_factory_t> (
            actor_type, std::make_shared<member_factory_t> (_scenario),
            [keeps_state = _scenario.members_keep_state] (auto &factory) {
                if (keeps_state)
                    factory.template preserve_state_with<member_adapter_t> ();
                else
                    factory.recreate_on_relocation ();
            })
          .add_spot_factory<room_t> (
            room_type,
            [&scenario = _scenario, node] (fw::spot_context_t context) {
                return std::make_shared<room_t> (std::move (context), scenario, node);
            },
            [coordination = _coordination, execution = _scenario.execution,
             keeps_state = _scenario.room_keeps_state] (auto &factory) {
                factory.set_execution_mode (execution);
                factory.set_relocation_coordination_mode (coordination);
                if (execution == execution_t::per_actor || !keeps_state)
                    factory.recreate_on_relocation ();
                else
                    factory.template preserve_state_with<room_adapter_t> ();
            });
    }

    scenario_t &_scenario;
    coordination_t _coordination;
    std::shared_ptr<fw::runtime::in_memory_relocation_store_t> _relocations =
      std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    std::weak_ptr<fw::runtime::host::public_host_runtime_t> _native, _target_native;
    std::uint64_t _generation = 0;
};

// Ends every wait of the scenario, so that a failed assertion leaves no host behind.
void release_steps_of (scenario_t &scenario)
{
    scenario.source_view->unreadable = false;
    scenario_t::raise (scenario.ready_release);
    scenario_t::raise (scenario.capture_release);
    scenario_t::raise (scenario.change_release);
    scenario_t::raise (scenario.pulse_release);
    scenario_t::raise (scenario.locations->release);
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
    const bool to_member = kind == kind_t::actor_send;
    const bool ticking = kind == kind_t::timer_tick;
    scenario_t scenario;
    scenario.timer = ticking;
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
            ASSERT_TRUE (to_member ? hosts.send_to_member (0, item) : hosts.send (item))
              << "item " << item;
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

    // Step 1: items 1 and 2, or a due tick, are accepted by the source queue and not started.
    if (signaled) {
        // The declaring turn holds the Spot's queue until the items are in it. After the
        // lifecycle turns the queue prefers application work, so an open source would start an
        // item between its readiness boundary and its close.
        scenario.before_defer = [&scenario, &hosts, owner = std::weak_ptr (gate)] {
            hosts.start_items (false);
            const auto queue = owner.lock ();
            for (std::size_t turn = 1;
                 queue && turn != fw::runtime::dispatch_limits::lifecycle_burst_limit; ++turn) {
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
    // The Spot's queue also counts the declaring turn while that turn runs.
    const std::size_t running = signaled && !to_member ? 1 : 0;
    const auto waiting = [&] {
        return to_member ? hosts.waiting_in_member (0) : hosts.waiting_in_spot ();
    };
    if (ticking) {
        ASSERT_TRUE (observe ([&] { return waiting () == running + 1; }))
          << "a due tick must wait in the source queue";
    } else {
        for (const int item : {1, 2}) {
            ASSERT_NO_FATAL_FAILURE (submit (item));
            ASSERT_TRUE (observe ([&] { return waiting () == running + items.size (); }))
              << "the source queue must accept item " << item;
        }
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
    if (!ticking)
        ASSERT_NO_FATAL_FAILURE (submit (3));
    scenario_t::raise (scenario.capture_release);

    // Step 3: the target is prepared and its commit waits at the Location Store.
    ASSERT_TRUE (
      observe ([&] { return scenario.locations->commit_waiting.task ().await_ready (); }))
      << scenario.executions.describe ();
    if (!requested && !ticking)
        ASSERT_NO_FATAL_FAILURE (submit (4));
    ASSERT_FALSE (scenario.committed ());

    // Step 4: the commit is final and the source Spot is not closed yet. Its cleanup needs the
    // node's state lane, so holding the lane keeps a framework-managed source in that interval.
    // An application-signaled source needs the lane to complete its boundary first; the
    // lifecycle turns above fix the order of its next turn instead.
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
        ASSERT_FALSE (scenario.source_closed_after_commit.load ());
        ASSERT_FALSE (gate->closed ());
        ASSERT_TRUE (gate->relocation_sealed ());
    }
    if (!requested && !ticking)
        ASSERT_NO_FATAL_FAILURE (submit (5));
    if (!signaled && (to_member || ticking))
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
    ASSERT_NO_FATAL_FAILURE (submit (fence));
    ASSERT_TRUE (observe ([&] { return scenario.executions.on_target (fence) != 0; }))
      << scenario.executions.describe ();
    if (ticking)
        EXPECT_TRUE (observe ([&] { return scenario.executions.on_target (tick) != 0; }))
          << "the timer must continue on the target\n"
          << scenario.executions.describe ();
    for (const int item : items) {
        EXPECT_EQ (scenario.executions.total (item), 1)
          << "item " << item << " must run exactly once\n"
          << scenario.executions.describe ();
        EXPECT_EQ (scenario.executions.on_target (item), 1)
          << "item " << item << " must run on the target\n"
          << scenario.executions.describe ();
    }
    EXPECT_EQ (scenario.executions.on_source_after_commit (), 0)
      << "the source must start no item after the commit\n"
      << scenario.executions.describe ();
    // The saved queue precedes the items the source held while it was sealed.
    if (!ticking)
        EXPECT_EQ (scenario.executions.order_of ({1, 2, 3}, node_t::target),
                   (std::vector<int>{1, 2, 3}));
    for (auto &entry : requests) {
        const int item = entry.first;
        ASSERT_TRUE (observe ([&] { return entry.second.await_ready (); }))
          << "request " << item << " must be answered";
        const auto answer = entry.second.result ();
        ASSERT_TRUE (answer) << "request " << item << ": "
                             << (answer.error () ? answer.error ()->what () : "");
        EXPECT_EQ (answer.value ().item, item) << "each sender must receive its own reply";
    }
}

std::string case_name (const testing::TestParamInfo<std::tuple<coordination_t, kind_t>> &info)
{
    const auto [coordination, kind] = info.param;
    return std::string (coordination == coordination_t::application_signaled ? "ApplicationSignaled"
                                                                             : "FrameworkManaged")
           + (kind == kind_t::spot_send      ? "SpotSend"
              : kind == kind_t::spot_request ? "SpotRequest"
              : kind == kind_t::actor_send   ? "ActorSend"
                                             : "TimerTick");
}

INSTANTIATE_TEST_SUITE_P (Modes,
                          SpotRelocationSingleExecution,
                          testing::Combine (testing::Values (coordination_t::framework_managed,
                                                             coordination_t::application_signaled),
                                            testing::Values (kind_t::spot_send,
                                                             kind_t::spot_request,
                                                             kind_t::actor_send,
                                                             kind_t::timer_tick)),
                          case_name);

// The items of one Spot and of two Actors. The first two of each wait in the source queue when
// the source is sealed, and the third arrives while the source captures.
const std::vector<int> spot_items{1, 2, 3};
const std::vector<std::vector<int>> member_items{{11, 12, 13}, {21, 22, 23}};

void send_round (two_hosts_t &hosts, std::size_t round)
{
    ASSERT_TRUE (hosts.send (spot_items[round]));
    for (std::size_t member = 0; member != member_items.size (); ++member)
        ASSERT_TRUE (hosts.send_to_member (member, member_items[member][round]));
}

// Each owner runs its own items once and in accepted order. Items of different owners have no
// common order (Spot model §3.1).
void expect_each_item_once (const scenario_t &scenario, node_t node, std::size_t rounds)
{
    const auto expect = [&] (std::vector<int> items) {
        items.resize (rounds);
        (void) observe ([&] {
            return std::ranges::all_of (
              items, [&] (int item) { return scenario.executions.total (item) != 0; });
        });
        for (const int item : items)
            EXPECT_EQ (scenario.executions.total (item), 1)
              << "item " << item << " must run exactly once\n"
              << scenario.executions.describe ();
        EXPECT_EQ (scenario.executions.order_of (items, node), items)
          << scenario.executions.describe ();
    };
    expect (spot_items);
    for (const auto &items : member_items)
        expect (items);
}

class SpotRelocationMixedItems : public testing::TestWithParam<bool>
{
};

TEST_P (SpotRelocationMixedItems, OwnerRunsItsItemsOnceInOrder)
{
    const bool moves = GetParam ();
    scenario_t scenario;
    scenario.members = member_items.size ();
    scenario.timer = true;
    scenario.capture_fails = !moves;
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());

    hosts.start_items (false);
    ASSERT_TRUE (observe ([&] { return hosts.waiting_in_spot () == 1; }))
      << "a due tick must wait in the source queue";
    ASSERT_NO_FATAL_FAILURE (send_round (hosts, 0));
    ASSERT_NO_FATAL_FAILURE (send_round (hosts, 1));
    // The Spot's queue holds the tick, two items and one place for each Actor.
    ASSERT_TRUE (observe ([&] {
        return hosts.waiting_in_spot () == 5 && hosts.waiting_in_member (0) == 2
               && hosts.waiting_in_member (1) == 2;
    }));
    const int ticks = scenario.executions.total (tick);
    auto moving = hosts.relocate ();
    ASSERT_TRUE (observe ([&] { return scenario.capturing.task ().await_ready (); }));
    hosts.start_items (true);
    ASSERT_NO_FATAL_FAILURE (send_round (hosts, 2));
    ASSERT_EQ (scenario.executions.total (tick), ticks) << "a sealed source must start no tick";
    scenario_t::raise (scenario.capture_release);
    scenario_t::raise (scenario.locations->release);
    ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); },
                                                       relocation_budget))
      << scenario.executions.describe ();
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome,
               moves ? fw::relocation_outcome_t::relocated : fw::relocation_outcome_t::blocked)
      << "reason=" << static_cast<int> (moved.value ().reason);

    const auto owner = moves ? node_t::target : node_t::source;
    expect_each_item_once (scenario, owner, 3);
    const auto due = scenario.executions.order_of ({tick}, owner).size ();
    EXPECT_TRUE (
      observe ([&] { return scenario.executions.order_of ({tick}, owner).size () > due; }))
      << "the owner's timer must continue\n"
      << scenario.executions.describe ();
    EXPECT_EQ (scenario.executions.on_source_after_commit (), 0) << scenario.executions.describe ();
    if (!moves)
        EXPECT_TRUE (scenario.executions.order_of ({tick}, node_t::target).empty ());
}

INSTANTIATE_TEST_SUITE_P (Outcomes,
                          SpotRelocationMixedItems,
                          testing::Bool (),
                          [] (const auto &info) {
                              return std::string (info.param ? "Relocated" : "SourceKeepsOwner");
                          });

// Actors that move alone: members of the Entry Spot, and members of a PerActor User Spot.
class SpotRelocationLoneActors : public testing::TestWithParam<bool>
{
  protected:
    static void place_actors (scenario_t &scenario)
    {
        scenario.members = member_items.size ();
        if (GetParam ())
            scenario.execution = execution_t::per_actor;
        else
            scenario.members_join = false;
        // Nothing in these cases needs the held capture or the held commit.
        scenario_t::raise (scenario.capture_release);
        scenario_t::raise (scenario.locations->release);
    }
    static bool holds_two_rounds (const two_hosts_t &hosts, std::size_t extra = 0)
    {
        return hosts.waiting_in_spot () == 2 && hosts.waiting_in_member (0) == 2 + extra
               && hosts.waiting_in_member (1) == 2;
    }
};

TEST_P (SpotRelocationLoneActors, EachItemMovesOnceInOrder)
{
    scenario_t scenario;
    place_actors (scenario);
    // A PerActor timer runs beside the Spot's queue.
    scenario.timer = scenario.execution == execution_t::per_actor;
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    hosts.start_items (false);
    ASSERT_NO_FATAL_FAILURE (send_round (hosts, 0));
    ASSERT_NO_FATAL_FAILURE (send_round (hosts, 1));
    ASSERT_TRUE (observe ([&] { return holds_two_rounds (hosts); }));

    auto moving = hosts.relocate ();
    ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); },
                                                       relocation_budget))
      << scenario.executions.describe ();
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);
    const auto ticks = scenario.executions.order_of ({tick}, node_t::source).size ();
    expect_each_item_once (scenario, node_t::target, 2);
    if (scenario.timer) {
        EXPECT_TRUE (observe ([&] { return scenario.executions.on_target (tick) > 1; }))
          << "the timer must continue on the target";
        EXPECT_EQ (scenario.executions.order_of ({tick}, node_t::source).size (), ticks)
          << "a retired source must start no tick";
    }
}

TEST_P (SpotRelocationLoneActors, SourceKeepsAnActorWhoseWorkCannotLeave)
{
    scenario_t scenario;
    place_actors (scenario);
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    hosts.start_items (false);
    ASSERT_NO_FATAL_FAILURE (send_round (hosts, 0));
    ASSERT_TRUE (observe ([&] { return hosts.waiting_in_member (0) == 1; }));
    const auto queue = hosts.member_queues.front ().lock ();
    ASSERT_TRUE (queue);
    constexpr int bound = 19;
    ASSERT_TRUE (queue->try_post ("bound", [&] { scenario.record (bound, node_t::source); }));
    ASSERT_NO_FATAL_FAILURE (send_round (hosts, 1));
    ASSERT_TRUE (observe ([&] { return holds_two_rounds (hosts, 1); }));

    auto moving = hosts.relocate ();
    ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); },
                                                       relocation_budget));
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::blocked);
    hosts.start_items (true);
    ASSERT_TRUE (observe ([&] { return scenario.executions.total (12) != 0; }))
      << scenario.executions.describe ();
    EXPECT_EQ (scenario.executions.order_of ({11, bound, 12}, node_t::source),
               (std::vector<int>{11, bound, 12}));
    expect_each_item_once (scenario, node_t::source, 2);
}

INSTANTIATE_TEST_SUITE_P (Owners,
                          SpotRelocationLoneActors,
                          testing::Bool (),
                          [] (const auto &info) {
                              return std::string (info.param ? "PerActorSpot" : "EntrySpot");
                          });

// A source stops after the handler that runs in it (§4.2). The member's handler waits, so the
// relocation reaches a member whose turn has not ended.
struct running_member_t
{
    const char *name;
    bool in_room;
    execution_t execution = execution_t::spot_wide;
    coordination_t coordination = coordination_t::framework_managed;
    bool room_keeps_state = true;
    bool member_keeps_state = true;
    bool handler_waits = true;
};

class SpotRelocationRunningMember : public testing::TestWithParam<running_member_t>
{
};

TEST_P (SpotRelocationRunningMember, HandlerEndsBeforeItsActorMoves)
{
    const auto &param = GetParam ();
    const bool signaled = param.coordination == coordination_t::application_signaled;
    // The declaring turn of an application-signaled Spot waits for the member's turn itself.
    const bool item_waits = param.handler_waits && !signaled;
    constexpr int value = 7, item = 1;
    scenario_t scenario;
    scenario.members_join = param.in_room;
    scenario.execution = param.execution;
    scenario.room_keeps_state = param.room_keeps_state;
    scenario.members_keep_state = param.member_keeps_state;
    scenario.before_defer = [] {};
    scenario_t::raise (scenario.capture_release);
    scenario_t::raise (scenario.locations->release);
    two_hosts_t hosts (scenario, param.coordination);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());

    if (!param.handler_waits)
        scenario_t::raise (scenario.change_release);
    ASSERT_TRUE (hosts.change_member (0, value));
    ASSERT_TRUE (observe ([&] { return scenario.change_entered.task ().await_ready (); }));
    if (!param.handler_waits)
        ASSERT_TRUE (observe ([&] { return scenario.change_ended.load (); }));
    if (item_waits)
        ASSERT_TRUE (hosts.send_to_member (0, item));
    if (signaled)
        ASSERT_TRUE (
          hosts.route->send_to_spot (fw::spot_id_t (room_id), ready_t{}).async ().result ());

    auto moving = hosts.relocate ();
    if (signaled) {
        ASSERT_TRUE (observe ([&] {
            return hosts.source.app.runtime_state () == fw::framework_runtime_state_t::relocating;
        }));
        scenario_t::raise (scenario.ready_release);
    } else if (item_waits) {
        ASSERT_TRUE (observe ([&] { return hosts.sealed_member (0); }));
        // Nothing may follow the seal while the handler waits.
        (void) fw::test::host_lifecycle::wait_until (
          [&] {
              return scenario.captured_members.load () != 0
                     || scenario.executions.total (item) != 0;
          },
          observation_budget);
    }
    if (param.handler_waits) {
        EXPECT_EQ (scenario.captured_members.load (), 0)
          << "a member must not be captured while its handler runs";
        EXPECT_EQ (scenario.executions.total (item), 0)
          << "a member's next item must wait for its running handler\n"
          << scenario.executions.describe ();
    }
    scenario_t::raise (scenario.change_release);
    ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); },
                                                       relocation_budget))
      << "the relocation must end after the handler\n"
      << scenario.executions.describe ();
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);

    if (!item_waits)
        ASSERT_TRUE (hosts.send_to_member (0, item));
    ASSERT_TRUE (observe ([&] { return scenario.executions.on_target (item) != 0; }))
      << scenario.executions.describe ();
    EXPECT_EQ (scenario.executions.total (item), 1) << scenario.executions.describe ();
    EXPECT_TRUE (scenario.arrival (item).change_ended) << "a member must run one handler at a time";
    EXPECT_EQ (scenario.captured_members.load (), param.member_keeps_state ? 1 : 0);
    EXPECT_EQ (scenario.captured_before_change_ended.load (), 0)
      << "a member must be captured after its running handler";
    if (param.member_keeps_state)
        EXPECT_EQ (scenario.arrival (item).value, value)
          << "the target must hold what the source's last handler stored";
}

INSTANTIATE_TEST_SUITE_P (
  Places,
  SpotRelocationRunningMember,
  testing::Values (
    running_member_t{.name = "EntrySpot", .in_room = false},
    running_member_t{.name = "EntrySpotHandlerEnded", .in_room = false, .handler_waits = false},
    running_member_t{
      .name = "EntrySpotRecreatedMember", .in_room = false, .member_keeps_state = false},
    running_member_t{.name = "PerActorSpot", .in_room = true, .execution = execution_t::per_actor},
    running_member_t{.name = "SpotWideSpot", .in_room = true},
    running_member_t{.name = "SpotWideRecreatedSpot", .in_room = true, .room_keeps_state = false},
    running_member_t{.name = "ApplicationSignaledSpot",
                     .in_room = true,
                     .coordination = coordination_t::application_signaled}),
  [] (const auto &info) { return std::string (info.param.name); });

// A timer callback ends on the source before its Spot moves (§4.2). A PerActor Spot runs each
// timer beside its own queue.
class SpotRelocationRunningTimer : public testing::TestWithParam<execution_t>
{
};

TEST_P (SpotRelocationRunningTimer, CallbackEndsBeforeItsSpotMoves)
{
    scenario_t scenario;
    scenario.execution = GetParam ();
    scenario.timer = true;
    scenario_t::raise (scenario.capture_release);
    scenario_t::raise (scenario.locations->release);
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    scenario.pulse_waits = true;
    ASSERT_TRUE (observe ([&] { return scenario.pulse_entered.task ().await_ready (); }));

    auto moving = hosts.relocate ();
    ASSERT_TRUE (observe ([&] { return hosts.sealed_spot (); }));
    // Nothing may follow the seal while the callback waits.
    (void) fw::test::host_lifecycle::wait_until (
      [&] { return scenario.executions.on_target (tick) != 0; }, observation_budget);
    EXPECT_EQ (scenario.executions.on_target (tick), 0)
      << "a timer must not run on the target while its callback runs on the source";
    scenario_t::raise (scenario.pulse_release);
    ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); },
                                                       relocation_budget))
      << "the relocation must end after the callback";
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);
    EXPECT_TRUE (observe ([&] { return scenario.executions.on_target (tick) != 0; }))
      << "the timer must continue on the target\n"
      << scenario.executions.describe ();
    EXPECT_EQ (scenario.overlapping_pulses.load (), 0) << "a timer must run one callback at a time";
}

INSTANTIATE_TEST_SUITE_P (Modes,
                          SpotRelocationRunningTimer,
                          testing::Values (execution_t::per_actor, execution_t::spot_wide),
                          [] (const auto &info) {
                              return std::string (info.param == execution_t::per_actor
                                                    ? "PerActorSpot"
                                                    : "SpotWideSpot");
                          });

// An Actor stays a member of its User Spot when both move (Host relocation §10.2, §10.3). A
// member of the Entry Spot joins the Entry Spot of the target (§10.1).
enum class membership_t
{
    entry_spot,
    per_actor_spot,
    spot_wide_spot
};

class SpotRelocationMembership : public testing::TestWithParam<membership_t>
{
};

TEST_P (SpotRelocationMembership, EachActorKeepsItsSpot)
{
    const bool in_room = GetParam () != membership_t::entry_spot;
    scenario_t scenario;
    scenario.members = member_items.size ();
    scenario.members_join = in_room;
    if (GetParam () == membership_t::per_actor_spot)
        scenario.execution = execution_t::per_actor;
    scenario_t::raise (scenario.capture_release);
    scenario_t::raise (scenario.locations->release);
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    for (std::size_t member = 0; member != scenario.members; ++member)
        ASSERT_EQ (hosts.stored_spot_of (member) == room_id, in_room) << member_ids[member];

    auto moving = hosts.relocate ();
    ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); },
                                                       relocation_budget));
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);

    ASSERT_NO_FATAL_FAILURE (send_round (hosts, 0));
    EXPECT_TRUE (observe ([&] { return scenario.executions.on_target (spot_items.front ()) == 1; }))
      << "the target's Spot must receive its messages";
    for (std::size_t member = 0; member != scenario.members; ++member) {
        const int item = member_items[member].front ();
        ASSERT_TRUE (observe ([&] { return scenario.executions.on_target (item) == 1; }))
          << scenario.executions.describe ();
        EXPECT_EQ (scenario.arrival (item).in_room, in_room)
          << member_ids[member] << " must be handled by the Spot it is a member of";
        const auto stored = hosts.stored_spot_of (member);
        ASSERT_TRUE (stored) << member_ids[member];
        EXPECT_EQ (*stored == room_id, in_room)
          << member_ids[member] << " must keep its membership, found " << *stored;
    }
}

INSTANTIATE_TEST_SUITE_P (Owners,
                          SpotRelocationMembership,
                          testing::Values (membership_t::entry_spot,
                                           membership_t::per_actor_spot,
                                           membership_t::spot_wide_spot),
                          [] (const auto &info) {
                              switch (info.param) {
                                  case membership_t::entry_spot:
                                      return std::string ("EntrySpot");
                                  case membership_t::per_actor_spot:
                                      return std::string ("PerActorSpot");
                                  case membership_t::spot_wide_spot:
                                      return std::string ("SpotWideSpot");
                              }
                              return std::string ("Unknown");
                          });

// Publishes and messages of one Spot (§4.4, §13). Every publish matches the Spot on one node.
class SpotRelocationPublish : public testing::Test
{
  protected:
    // Even items are publishes, odd items are messages.
    bool submit (int item) { return item % 2 == 0 ? hosts.publish (item) : hosts.send (item); }

    // Items 1 to saved wait in the source queue when the source stops, and the rest arrive before
    // its boundary.
    void accept_items (int saved, int accepted)
    {
        ASSERT_NO_FATAL_FAILURE (hosts.start ());
        hosts.start_items (false);
        for (int item = 1; item <= saved; ++item) {
            ASSERT_TRUE (submit (item));
            ASSERT_TRUE (
              observe ([&] { return hosts.waiting_in_spot () == static_cast<std::size_t> (item); }))
              << "the source queue must accept item " << item;
        }
        moving.emplace (hosts.relocate ());
        ASSERT_TRUE (observe ([&] { return scenario.capturing.task ().await_ready (); }));
        hosts.start_items (true);
        for (int item = saved + 1; item <= accepted; ++item) {
            ASSERT_TRUE (submit (item));
            ASSERT_TRUE (observe (
              [&] { return hosts.kept_by (node_t::source) == static_cast<std::size_t> (item); }))
              << "the sealed source must keep item " << item;
        }
        scenario_t::raise (scenario.capture_release);
    }

    // Publishes one more item while the target's commit waits at the Location Store.
    void publish_before_commit (int item)
    {
        ASSERT_TRUE (
          observe ([&] { return scenario.locations->commit_waiting.task ().await_ready (); }))
          << scenario.executions.describe ();
        const auto kept = hosts.kept_by (node_t::source);
        const auto restored = static_cast<std::size_t> (item) - 1;
        ASSERT_EQ (hosts.kept_by (node_t::target), restored)
          << "the target must hold every item accepted before the boundary";
        ASSERT_TRUE (hosts.publish (item));
        ASSERT_TRUE (observe ([&] { return hosts.kept_by (node_t::target) == restored + 1; }))
          << "the target must match the publish after its cutover is verified";
        EXPECT_EQ (hosts.kept_by (node_t::source), kept)
          << "the source must match no publish after its boundary";
        EXPECT_EQ (scenario.executions.total (item), 0)
          << "the target must start nothing before its commit";
    }

    void finish (fw::relocation_outcome_t outcome)
    {
        ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving->await_ready (); },
                                                           relocation_budget))
          << scenario.executions.describe ();
        const auto moved = moving->result ();
        ASSERT_TRUE (moved);
        ASSERT_EQ (moved.value ().outcome, outcome)
          << "reason=" << static_cast<int> (moved.value ().reason);
    }

    void expect_order (std::vector<int> items, node_t node)
    {
        (void) observe ([&] { return scenario.executions.total (items.back ()) != 0; });
        EXPECT_EQ (scenario.executions.order_of (items, node), items)
          << scenario.executions.describe ();
        for (const int item : items)
            EXPECT_EQ (scenario.executions.total (item), 1)
              << "item " << item << " must run exactly once\n"
              << scenario.executions.describe ();
    }

    scenario_t scenario;
    two_hosts_t hosts{scenario, coordination_t::framework_managed};
    std::optional<decltype (std::declval<two_hosts_t &> ().relocate ())> moving;
    fw::test::scope_exit_t release_steps{[this] { release_steps_of (scenario); }};
};

TEST_F (SpotRelocationPublish, AcceptedPublishesRunOnceOnTheTarget)
{
    ASSERT_NO_FATAL_FAILURE (accept_items (4, 7));
    scenario_t::raise (scenario.locations->release);
    ASSERT_NO_FATAL_FAILURE (finish (fw::relocation_outcome_t::relocated));
    // The fence follows every item in the target's queue.
    ASSERT_TRUE (hosts.send (fence));
    expect_order ({1, 2, 3, 4, 5, 6, 7, fence}, node_t::target);
}

TEST_F (SpotRelocationPublish, AcceptedPublishesRunOnceOnTheSourceThatKeepsTheSpot)
{
    scenario.capture_fails = true;
    ASSERT_NO_FATAL_FAILURE (accept_items (4, 7));
    ASSERT_NO_FATAL_FAILURE (finish (fw::relocation_outcome_t::blocked));
    ASSERT_TRUE (observe ([&] { return scenario.executions.total (7) != 0; }))
      << scenario.executions.describe ();
    // The source still matches publishes, and the next one follows the returned work.
    ASSERT_TRUE (hosts.publish (8));
    expect_order ({1, 2, 3, 4, 5, 6, 7, 8}, node_t::source);
}

TEST_F (SpotRelocationPublish, TargetAloneMatchesAfterTheBoundary)
{
    ASSERT_NO_FATAL_FAILURE (accept_items (2, 5));
    ASSERT_NO_FATAL_FAILURE (publish_before_commit (6));
    scenario_t::raise (scenario.locations->release);
    ASSERT_NO_FATAL_FAILURE (finish (fw::relocation_outcome_t::relocated));
    ASSERT_TRUE (hosts.send (fence));
    expect_order ({1, 2, 3, 4, 5, 6, fence}, node_t::target);
}

TEST_F (SpotRelocationPublish, SourceThatKeepsTheSpotEndsWhatTheTargetMatched)
{
    ASSERT_NO_FATAL_FAILURE (accept_items (2, 5));
    ASSERT_NO_FATAL_FAILURE (publish_before_commit (6));
    auto stopping = hosts.source.app.shutdown (10s);
    ASSERT_NO_FATAL_FAILURE (finish (fw::relocation_outcome_t::blocked));
    ASSERT_TRUE (
      fw::test::host_lifecycle::wait_until ([&] { return stopping.await_ready (); }, stop_budget))
      << scenario.executions.describe ();
    // The target's delayed commit reaches the Store after the source has kept the Spot.
    scenario_t::raise (scenario.locations->release);
    ASSERT_TRUE (
      observe ([&] { return scenario.locations->commit_applied.task ().await_ready (); }));
    ASSERT_FALSE (scenario.committed ());
    expect_order ({1, 2, 3, 4, 5}, node_t::source);
    EXPECT_TRUE (observe ([&] { return hosts.kept_by (node_t::target) == 0; }))
      << "the target must discard the Spot that its source keeps";
    EXPECT_EQ (scenario.executions.total (6), 0) << scenario.executions.describe ();
}

TEST (SpotRelocationSealedSource, CloseEndsWhatTheQueueStillHolds)
{
    scenario_t scenario;
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    auto moving = hosts.relocate ();
    ASSERT_TRUE (observe ([&] { return scenario.capturing.task ().await_ready (); }));

    // A sealed queue takes no work but the records that a relocation returns to it.
    const auto queue = hosts.gate.lock ();
    ASSERT_TRUE (queue);
    constexpr int bound = 9;
    ASSERT_FALSE (queue->try_post ("bound", [&] { scenario.record (bound, node_t::source); }));
    std::atomic_int refused{0};
    fw::runtime::serial_work_options_t options;
    options.application_record = std::make_shared<fw::runtime::serial_application_record_t> ();
    options.completion = [&refused] (fw::result_t<void> ended) {
        if (!ended)
            ++refused;
    };
    ASSERT_TRUE (queue->try_post (
      "returned", [&] { scenario.record (bound, node_t::source); }, std::move (options)));
    scenario_t::raise (scenario.capture_release);
    scenario_t::raise (scenario.locations->release);
    ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); },
                                                       relocation_budget))
      << "the source must finish closing";
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);
    EXPECT_TRUE (scenario.source_closed_after_commit.load ());
    EXPECT_TRUE (observe ([&] { return refused.load () == 1 && queue->pending_count () == 0; }));
    EXPECT_TRUE (scenario.sealed_work_reported.load ()) << "the ended item must be reported";
    EXPECT_EQ (scenario.executions.total (bound), 0);
}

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
    scenario.members = member_items.size ();
    auto &view = *scenario.source_view;
    two_hosts_t hosts (scenario, coordination_t::framework_managed);
    fw::test::scope_exit_t release_steps ([&] { release_steps_of (scenario); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());

    // The first two rounds wait in the source queues, and the third arrives after the source is
    // sealed. The last items arrive while the target's commit waits at the Location Store.
    constexpr int last_to_spot = 4, last_to_member = 14;
    hosts.start_items (false);
    ASSERT_NO_FATAL_FAILURE (send_round (hosts, 0));
    ASSERT_NO_FATAL_FAILURE (send_round (hosts, 1));
    ASSERT_TRUE (observe ([&] {
        return hosts.waiting_in_spot () == 4 && hosts.waiting_in_member (0) == 2
               && hosts.waiting_in_member (1) == 2;
    }))
      << "the source queues must hold two rounds";
    auto moving = hosts.relocate ();
    ASSERT_TRUE (observe ([&] { return scenario.capturing.task ().await_ready (); }));
    hosts.start_items (true);
    ASSERT_NO_FATAL_FAILURE (send_round (hosts, 2));
    scenario_t::raise (scenario.capture_release);
    ASSERT_TRUE (
      observe ([&] { return scenario.locations->commit_waiting.task ().await_ready (); }));
    ASSERT_TRUE (hosts.send (last_to_spot));
    ASSERT_TRUE (hosts.send_to_member (0, last_to_member));
    std::vector<int> items{last_to_spot, last_to_member};
    items.insert (items.end (), spot_items.begin (), spot_items.end ());
    for (const auto &member : member_items)
        items.insert (items.end (), member.begin (), member.end ());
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
        // Each fence follows every item in its target queue.
        (void) observe ([&] {
            return std::ranges::all_of (
              items, [&] (int item) { return scenario.executions.total (item) != 0; });
        });
        constexpr int member_fence = fence + 1;
        ASSERT_TRUE (hosts.send (fence));
        ASSERT_TRUE (hosts.send_to_member (0, member_fence));
        ASSERT_TRUE (observe ([&] {
            return scenario.executions.on_target (fence) != 0
                   && scenario.executions.on_target (member_fence) != 0;
        }))
          << scenario.executions.describe ();
    }
    if (unread) {
        for (const int item : items)
            EXPECT_LE (scenario.executions.total (item), 1)
              << "item " << item << " must run at most once\n"
              << scenario.executions.describe ();
    } else {
        for (const int item : {last_to_spot, last_to_member})
            EXPECT_EQ (scenario.executions.total (item), 1)
              << "item " << item << " must run exactly once\n"
              << scenario.executions.describe ();
        expect_each_item_once (scenario, commits_first ? node_t::target : node_t::source, 3);
    }
    EXPECT_EQ (scenario.executions.on_source_after_commit (), 0)
      << "the source must start no item after the commit\n"
      << scenario.executions.describe ();
}

INSTANTIATE_TEST_SUITE_P (Decisions,
                          SpotRelocationSourceStop,
                          testing::Values (decision_t::committed,
                                           decision_t::uncommitted,
                                           decision_t::committed_unread,
                                           decision_t::uncommitted_unread),
                          [] (const auto &info) {
                              switch (info.param) {
                                  case decision_t::committed:
                                      return std::string ("Committed");
                                  case decision_t::uncommitted:
                                      return std::string ("Uncommitted");
                                  case decision_t::committed_unread:
                                      return std::string ("CommittedUnread");
                                  case decision_t::uncommitted_unread:
                                      return std::string ("UncommittedUnread");
                              }
                              return std::string ("Unknown");
                          });
} // namespace
