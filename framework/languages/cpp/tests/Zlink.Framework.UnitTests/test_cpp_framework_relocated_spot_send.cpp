/* SPDX-License-Identifier: Elastic-2.0 */

// Relocation flow §4.4 and Location §7.3 on real hosts: a message that reaches the target of a
// move with the source's owner generation, or with the committed one before the target has
// applied it, runs once on the target in the order its sender sent it. Every step waits for a
// signal of the step before it, so no case depends on timing.

#include "../support/public_host_runtime_test_access.hpp"
#include "../support/scope_exit.hpp"
#include "../support/spot_host_relocation_fixture.hpp"
#include "../support/state_lane_test_access.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <gtest/gtest.h>
#include <zlink/framework.hpp>
#include <zlink/json.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

// Named: every test file is linked into one program, where the handler registry's templates
// for equally named types of two files' anonymous namespaces are one instance.
namespace relocated_send_test
{
struct enter_t
{
    static constexpr const char *packet_name = "relocated-send-enter";
    std::string spot;
};
struct ready_t
{
    static constexpr const char *packet_name = "relocated-send-ready";
    int item = 0;
};
struct sent_t
{
    static constexpr const char *packet_name = "relocated-send-sent";
    int item = 0;
};
struct asked_t
{
    static constexpr const char *packet_name = "relocated-send-asked";
    int item = 0;
};
struct told_t
{
    static constexpr const char *packet_name = "relocated-send-told";
    int item = 0;
};
}

template <> struct zlink::json::dto_traits<relocated_send_test::enter_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("spot", &relocated_send_test::enter_t::spot)};
};
template <> struct zlink::json::dto_traits<relocated_send_test::ready_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("item", &relocated_send_test::ready_t::item)};
};
template <> struct zlink::json::dto_traits<relocated_send_test::sent_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("item", &relocated_send_test::sent_t::item)};
};
template <> struct zlink::json::dto_traits<relocated_send_test::asked_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("item", &relocated_send_test::asked_t::item)};
};
template <> struct zlink::json::dto_traits<relocated_send_test::told_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("item", &relocated_send_test::told_t::item)};
};

namespace relocated_send_test
{
namespace fw = zlink::framework;
namespace rt = fw::runtime;
namespace host = rt::host;
namespace sf = rt::stateful;
namespace wire = rt::protocol;
using namespace std::chrono_literals;
using access_t = host::public_host_runtime_test_access_t;
using coordination_t = fw::spot_relocation_coordination_mode_t;
using fw::test::spot_host_relocation::host_t;
using fw::test::spot_host_relocation::observe;
using signal_t = fw::task_completion_source_t<void>;

constexpr auto mesh_name = "relocated-send";
constexpr auto room_type = "room";
constexpr auto room_id = "relocated-send-room";
constexpr auto actor_type = "member";
constexpr auto member_id = "relocated-send-member";
// The Store key of the member's authority row.
const auto member_row = std::string ("authority") + '\0' + "actor" + '\0' + member_id;
constexpr auto caller_spot = "relocated-send-caller";
constexpr auto relocation_budget = 30s;
constexpr std::size_t maximum_moves = 2;
// A fence follows every item its sender sent before it.
constexpr int fence = 1000;
// The Spot's handler of this item keeps its turn until the test releases it.
constexpr int held = 500;

void raise (signal_t &signal)
{
    (void) signal.complete (fw::result_t<void>::success ());
}

bool raised (signal_t &signal)
{
    return signal.task ().await_ready ();
}

// Holds the commit of a relocation on both sides of its Store write.
class held_commit_store_t final : public fw::location_store_t
{
  public:
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        return _inner.read (std::move (key));
    }
    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return _inner.scan (std::move (request));
    }
    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        const bool committing = std::ranges::any_of (request.mutations, [] (const auto &mutation) {
            const auto *put = std::get_if<fw::store_put_t> (&mutation);
            if (!put)
                return false;
            if (put->key.value.starts_with ("zlink:v11:aggregate:"))
                return nlohmann::json::parse (put->bytes).at ("state") == "committed";
            // One object commits in its own authority row.
            if (put->key.value != member_row)
                return false;
            const auto row = nlohmann::json::parse (put->bytes);
            const auto aggregate = row.find ("aggregate");
            if (aggregate == row.end () || !aggregate->is_object ())
                return false;
            const auto relocation = aggregate->find ("relocation");
            return relocation != aggregate->end ()
                   && relocation->value ("phase", "") == "committed";
        });
        if (committing) {
            raise (waiting);
            co_await allowed.task ();
        }
        auto written = co_await _inner.write (std::move (request));
        if (committing) {
            raise (applied);
            co_await answered.task ();
        }
        co_return written;
    }

    signal_t waiting, allowed, applied, answered;

  private:
    rt::in_memory_location_store_t _inner;
};

// Everything the hosts' application objects share with the test.
struct scenario_t
{
    void record (int item)
    {
        std::lock_guard lock (_mutex);
        _executed.push_back (item);
    }
    std::vector<int> executed () const
    {
        std::lock_guard lock (_mutex);
        return _executed;
    }
    std::ptrdiff_t count (int item) const { return std::ranges::count (executed (), item); }
    void release_everything ()
    {
        for (auto &signal : ready_release)
            raise (signal);
        raise (held_release);
        raise (locations->allowed);
        raise (locations->answered);
    }

    std::shared_ptr<held_commit_store_t> locations = std::make_shared<held_commit_store_t> ();
    std::atomic_int joined{0};
    std::atomic_int captures{0};
    std::array<signal_t, maximum_moves> ready_entered, ready_release;
    signal_t held_release;

  private:
    mutable std::mutex _mutex;
    std::vector<int> _executed;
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
            ++_scenario.joined;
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
    entry_t (fw::entry_spot_context_t context, scenario_t &scenario) :
        _context (std::move (context)), _scenario (scenario)
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_send<&entry_t::enter> ();
        _context.handlers ().add_actor_send<&entry_t::told> ();
        _context.handlers ().add_actor_request<&entry_t::asked> ();
    }
    void enter (member_t &actor, fw::message_context_t &, const enter_t &request)
    {
        actor.context ().join_spot (fw::spot_id_t (request.spot)).defer ();
    }
    void told (member_t &, fw::message_context_t &, const told_t &message)
    {
        _scenario.record (message.item);
    }
    asked_t asked (member_t &, fw::message_context_t &, const asked_t &request)
    {
        _scenario.record (request.item);
        return request;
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
};

class room_t final : public fw::spot_t<member_t>
{
  public:
    room_t (fw::spot_context_t context, scenario_t &shared) :
        scenario (shared), _context (std::move (context))
    {
    }
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_handler<&room_t::ready> ();
        _context.handlers ().add_handler<&room_t::sent> ();
        _context.handlers ().add_handler<&room_t::asked> ();
        _context.handlers ().add_actor_send<&room_t::told> ();
        _context.handlers ().add_actor_request<&room_t::member_asked> ();
    }

    // item is the index of the move this declaration belongs to.
    fw::task_t<void> ready (const ready_t &message)
    {
        const auto move = static_cast<std::size_t> (message.item);
        raise (scenario.ready_entered.at (move));
        co_await scenario.ready_release.at (move).task ();
        _context.relocation_ready ().defer ();
    }
    fw::task_t<void> sent (const sent_t &message)
    {
        scenario.record (message.item);
        if (message.item == held)
            co_await scenario.held_release.task ();
    }
    asked_t asked (const asked_t &request)
    {
        scenario.record (request.item);
        return request;
    }
    void told (member_t &, fw::message_context_t &, const told_t &message)
    {
        scenario.record (message.item);
    }
    asked_t member_asked (member_t &, fw::message_context_t &, const asked_t &request)
    {
        scenario.record (request.item);
        return request;
    }

    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &) override
    {
        co_return fw::spot_create_response_t::accept ();
    }
    fw::task_t<void> on_initialize () override { co_return; }
    fw::task_t<void> on_closing (const fw::spot_closing_context_t &, std::stop_token) override
    {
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

  private:
    fw::spot_context_t _context;
};

class room_adapter_t final : public fw::spot_relocation_adapter_t<room_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (room_t &room, std::stop_token) override
    {
        ++room.scenario.captures;
        co_return std::vector<std::byte>{};
    }
    fw::task_t<void> restore (room_t &, std::vector<std::byte>, std::stop_token) override
    {
        co_return;
    }
};

// Stops one ingress of a target between two of its steps.
struct ingress_probe_t
{
    std::atomic_bool stop_after_authority{false};
    std::atomic_bool stop_after_target{false};
    signal_t stopped, resume;

    fw::task_t<void> pass (std::atomic_bool &stop)
    {
        if (!stop.exchange (false))
            co_return;
        raise (stopped);
        co_await resume.task ();
    }
};

std::shared_ptr<ingress_probe_t> probe_ingress (host::public_host_runtime_t &node)
{
    auto probe = std::make_shared<ingress_probe_t> ();
    access_t::wrap_native_spot_target (node, [probe] (auto prepare) {
        return
          [probe, prepare = std::move (prepare)] (
            auto... arguments) -> fw::task_t<std::shared_ptr<rt::serial_application_target_t>> {
              std::shared_ptr<rt::serial_application_target_t> target;
              std::exception_ptr refused;
              try {
                  target = co_await prepare (std::move (arguments)...);
              }
              catch (...) {
                  refused = std::current_exception ();
              }
              co_await probe->pass (probe->stop_after_target);
              if (refused)
                  std::rethrow_exception (refused);
              co_return target;
          };
    });
    sf::raw_stateful_dispatch_test_access_t::wrap_authority_resolver (
      access_t::stateful_dispatch (node), [probe] (auto resolve) {
          return [probe, resolve =
                           std::move (resolve)] (const sf::accepted_record_authority_query_t &query)
                   -> fw::task_t<std::optional<sf::accepted_record_authority_t>> {
              auto authority = co_await resolve (query);
              co_await probe->pass (probe->stop_after_authority);
              co_return authority;
          };
      });
    return probe;
}

// The unit that host 0 owns when hosts_t::start () returns.
enum class unit_t
{
    room,       // a User Spot and its one member
    entry_actor // the member alone, in the Entry Spot
};

// Hosts of one mesh.
class hosts_t
{
  public:
    hosts_t (scenario_t &scenario, coordination_t coordination, std::size_t count) :
        _scenario (scenario), _coordination (coordination)
    {
        for (std::size_t index = 0; index != count; ++index)
            _hosts.push_back (std::make_unique<host_t> ());
    }

    void start (std::chrono::milliseconds follow = 30s, unit_t unit = unit_t::room)
    {
        _principal = unit == unit_t::room ? spot_kind : sf::object_kind_t::actor;
        configure (0, follow);
        ASSERT_TRUE (_hosts[0]->start (mesh_name));
        auto services = _hosts[0]->app.advanced ().services ().build_provider ();
        if (unit == unit_t::room)
            ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                           .get_or_create (fw::spot_id_t (room_id), room_type)
                           .async ()
                           .result ());
        // A member makes the unit an aggregate, whose commit the store can hold.
        ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                       .get_or_create (fw::actor_id_t (member_id), actor_type)
                       .async ()
                       .result ());
        if (unit == unit_t::room) {
            ASSERT_TRUE (services.get_required<fw::actor_client_t> ()
                           .send (fw::actor_id_t (member_id), enter_t{room_id})
                           .async ()
                           .result ());
            ASSERT_TRUE (observe ([&] { return _scenario.joined.load () == 1; }));
        }
        for (std::size_t index = 1; index != _hosts.size (); ++index) {
            configure (index, follow);
            ASSERT_TRUE (_hosts[index]->start (mesh_name));
        }
        for (auto &entry : _hosts) {
            auto provider = entry->app.advanced ().services ().build_provider ();
            ASSERT_TRUE (observe ([&] {
                return provider.get_required<fw::route_mesh_runtime_t> ()
                         .snapshot (mesh_name)
                         ->ready_peer_count
                       == _hosts.size () - 1;
            }));
        }
        for (std::size_t index = 0; index != _hosts.size (); ++index) {
            const auto state = spots (index);
            ASSERT_TRUE (state);
            _nodes.push_back (state->lane.run ([&] { return state->native_node.lock (); }).get ());
            ASSERT_TRUE (_nodes.back ());
        }
    }

    host::public_host_runtime_t &node (std::size_t index) { return *_nodes.at (index); }

    std::shared_ptr<fw::detail::spot_node_builder_state_t> spots (std::size_t index)
    {
        return fw::detail::mesh_node_runtime_t::registrations (
                 _hosts[index]->app.advanced ().zlink ())
          .front ()
          ->spot_state;
    }

    std::shared_ptr<rt::serial_execution_queue_t> gate (std::size_t index)
    {
        return fw::detail::spot_node_runtime_t (spots (index))
          .spot_execution_queue (room_id)
          .result ()
          .value ();
    }

    // The object as the node at index knows it.
    sf::object_ref_t object (std::size_t index, sf::object_kind_t kind = spot_kind)
    {
        return node (index)
          .objects ()
          .find (kind, kind == spot_kind ? room_id : member_id, std::nullopt)
          .value_or (sf::object_ref_t{});
    }

    // Messages the node at index has accepted for the object and not started.
    std::size_t waiting (std::size_t index, sf::object_kind_t kind = spot_kind)
    {
        return node (index).objects ().pending (object (index, kind),
                                                sf::turn_domain_t::application);
    }

    // The object as the Location Store holds it.
    sf::object_ref_t committed (sf::object_kind_t kind = spot_kind)
    {
        return access_t::relocation_authority (node (0))
          .read (kind, kind == spot_kind ? room_id : member_id)
          .value ()
          .target;
    }

    std::size_t owner ()
    {
        const auto current = committed (_principal);
        std::size_t index = 0;
        while (index != _hosts.size () && rid (index) != current.node_id)
            ++index;
        return index;
    }

    wire::spot_route_fence_t route (std::size_t to, const sf::object_ref_t &spot)
    {
        const auto local = node (to).transport ().topology ().local_descriptor ();
        return {spot.key,
                spot.object_generation,
                local.node_routing_id,
                local.lifecycle_generation,
                spot.authority_owner_generation,
                static_cast<std::uint64_t> (access_t::owner_lease (node (to)).lease_generation)};
    }

    bool send (std::size_t from, const wire::spot_route_fence_t &target, int item)
    {
        return send_packet (from, target, sent_t::packet_name, item);
    }

    struct answers_t
    {
        std::atomic_int terminals{0};
        std::atomic_int replies{0};
    };

    std::shared_ptr<answers_t>
    request (std::size_t from, const wire::spot_route_fence_t &target, int item)
    {
        auto answers = std::make_shared<answers_t> ();
        const auto payload =
          application (rt::messaging::message_kind_t::request, asked_t::packet_name, item);
        const auto submitted =
          node (from)
            .transport ()
            .request_to_spot (target.target_node_routing_id, caller_spot, target, payload,
                              relocation_budget, count (answers))
            .result ();
        EXPECT_TRUE (submitted && submitted.value ());
        return answers;
    }

    bool tell_member (std::size_t from, std::size_t to, const sf::object_ref_t &actor, int item)
    {
        const auto target = member_route (to, actor);
        const auto submitted =
          node (from)
            .transport ()
            .send_to_actor (target.target_node_routing_id, std::nullopt, target,
                            member_application (rt::messaging::message_kind_t::command,
                                                told_t::packet_name, item))
            .result ();
        return submitted && submitted.value ();
    }

    std::shared_ptr<answers_t>
    ask_member (std::size_t from, std::size_t to, const sf::object_ref_t &actor, int item)
    {
        auto answers = std::make_shared<answers_t> ();
        const auto target = member_route (to, actor);
        const auto payload =
          member_application (rt::messaging::message_kind_t::request, asked_t::packet_name, item);
        const auto submitted =
          node (from)
            .transport ()
            .request_to_actor (target.target_node_routing_id, std::nullopt, target, payload,
                               relocation_budget, count (answers))
            .result ();
        EXPECT_TRUE (submitted && submitted.value ());
        return answers;
    }

    // Starts the move of the Spot away from the host at index. An application-signaled Spot
    // declares its readiness once the host is relocating.
    auto begin_move (std::size_t index, std::size_t move = 0)
    {
        const bool signaled = _coordination == coordination_t::application_signaled;
        const std::size_t other = index == 0 ? 1 : 0;
        if (signaled) {
            EXPECT_TRUE (send_packet (other, route (index, object (index)), ready_t::packet_name,
                                      static_cast<int> (move)));
            EXPECT_TRUE (observe ([&] { return raised (_scenario.ready_entered.at (move)); }));
        }
        auto moving = _hosts[index]->app.relocate (
          {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = relocation_budget});
        if (signaled) {
            EXPECT_TRUE (observe ([&] {
                return _hosts[index]->app.runtime_state ()
                       == fw::framework_runtime_state_t::relocating;
            }));
            raise (_scenario.ready_release.at (move));
        }
        return moving;
    }

    // The source ends its move by the owner in the Store, not by the target's own steps (host
    // relocation flow §13). Returns once the target has taken the commit and opened dispatch.
    template <typename Moving> void finish_move (Moving &moving)
    {
        ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); },
                                                           relocation_budget));
        const auto moved = moving.result ();
        ASSERT_TRUE (moved);
        ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
          << "reason=" << static_cast<int> (moved.value ().reason);
        const auto target = owner ();
        ASSERT_LT (target, _hosts.size ());
        ASSERT_TRUE (observe ([&] {
            return node (target).objects ().find (_principal,
                                                  _principal == spot_kind ? room_id : member_id)
                     == committed (_principal)
                   && access_t::relocation_targets_finished (node (target));
        }));
    }

    static std::string rid (std::size_t index)
    {
        return "relocated-send-" + std::to_string (index);
    }

    static constexpr auto spot_kind = sf::object_kind_t::user_spot;

  private:
    static zlink::message_t body (int item)
    {
        return zlink::message_t::from ("{\"item\":" + std::to_string (item) + "}");
    }

    static rt::foundation::completion_sink_t count (std::shared_ptr<answers_t> answers)
    {
        return rt::foundation::completion_sink_t::with_reply (
          [answers = std::move (answers)] (rt::foundation::operation_terminal_t terminal,
                                           rt::foundation::completion_payload_t reply) {
              if (terminal == rt::foundation::operation_terminal_t::completed
                  && reply.application ())
                  ++answers->replies;
              ++answers->terminals;
          });
    }

    wire::actor_route_fence_t member_route (std::size_t to, const sf::object_ref_t &actor)
    {
        const auto address = route (to, actor);
        return {actor.key,
                actor.object_generation,
                address.target_node_routing_id,
                address.target_node_generation,
                actor.authority_owner_generation,
                address.owner_lease_generation};
    }

    static wire::application_payload_t
    member_application (rt::messaging::message_kind_t kind, const char *packet, int item)
    {
        const auto header = rt::messaging::client_call_codec_t{}.create_envelope (
          kind, fw::detail::actor_message_channel_name, packet);
        const auto parts = fw::detail::encode_actor_packet (header, body (item));
        return wire::application_payload_t::from_parts (parts.items ());
    }

    static wire::application_payload_t
    application (rt::messaging::message_kind_t kind, const char *packet, int item)
    {
        std::vector<zlink::message_t> parts;
        parts.push_back (rt::messaging::envelope_codec_t{}.encode_header (
          rt::messaging::client_call_codec_t{}.create_envelope (kind, mesh_name, packet)));
        parts.push_back (body (item));
        return wire::application_payload_t::from_parts (std::move (parts));
    }

    // The transport call the relocation source relays with.
    bool send_packet (std::size_t from,
                      const wire::spot_route_fence_t &target,
                      const char *packet,
                      int item)
    {
        const auto submitted =
          node (from)
            .transport ()
            .send_to_spot (target.target_node_routing_id, caller_spot, target,
                           application (rt::messaging::message_kind_t::command, packet, item))
            .result ();
        return submitted && submitted.value ();
    }

    void configure (std::size_t index, std::chrono::milliseconds follow)
    {
        auto &options = _hosts[index]->app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin = 1ms;
        options.set_message_follow_duration (follow);
        options.add_location_store (_scenario.locations);
        options.add_relocation_store (_relocations);
        auto mesh = options.add_route_mesh (mesh_name);
        mesh.set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid (index)))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<entry_t> ([&scenario = _scenario] (fw::entry_spot_context_t context) {
              return std::make_shared<entry_t> (std::move (context), scenario);
          })
          .add_actor_factory<member_t, member_factory_t> (
            actor_type, std::make_shared<member_factory_t> (_scenario),
            [] (auto &factory) { factory.recreate_on_relocation (); })
          .add_spot_factory<room_t> (
            room_type,
            [&scenario = _scenario] (fw::spot_context_t context) {
                return std::make_shared<room_t> (std::move (context), scenario);
            },
            [coordination = _coordination] (auto &factory) {
                factory.set_execution_mode (fw::user_spot_execution_mode_t::spot_wide);
                factory.set_relocation_coordination_mode (coordination);
                factory.template preserve_state_with<room_adapter_t> ();
            });
    }

    scenario_t &_scenario;
    coordination_t _coordination;
    sf::object_kind_t _principal = spot_kind;
    std::shared_ptr<rt::in_memory_relocation_store_t> _relocations =
      std::make_shared<rt::in_memory_relocation_store_t> ();
    std::vector<std::unique_ptr<host_t>> _hosts;
    std::vector<std::shared_ptr<host::public_host_runtime_t>> _nodes;
};

std::string name_of (coordination_t coordination)
{
    return coordination == coordination_t::application_signaled ? "ApplicationSignaled"
                                                                : "FrameworkManaged";
}

const auto both_modes =
  testing::Values (coordination_t::framework_managed, coordination_t::application_signaled);

enum class kind_t
{
    send,
    request
};

class RelocatedSpotMessage : public testing::TestWithParam<std::tuple<coordination_t, kind_t>>
{
};

TEST_P (RelocatedSpotMessage, SourceRouteThatArrivesAfterTheCommitRunsOnce)
{
    const auto [coordination, kind] = GetParam ();
    scenario_t scenario;
    hosts_t hosts (scenario, coordination, 2);
    fw::test::scope_exit_t release ([&] { scenario.release_everything (); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    raise (scenario.locations->allowed);
    raise (scenario.locations->answered);
    const auto source = hosts.object (0);
    auto moving = hosts.begin_move (0);
    ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    const auto target = hosts.committed ();
    ASSERT_GT (target.authority_owner_generation, source.authority_owner_generation);

    std::shared_ptr<hosts_t::answers_t> answers;
    if (kind == kind_t::send)
        ASSERT_TRUE (hosts.send (0, hosts.route (1, source), 1));
    else
        answers = hosts.request (0, hosts.route (1, source), 1);
    ASSERT_TRUE (hosts.send (0, hosts.route (1, target), fence));
    ASSERT_TRUE (observe ([&] { return scenario.count (fence) == 1; }));
    EXPECT_EQ (scenario.executed (), (std::vector<int>{1, fence}));
    if (answers) {
        ASSERT_TRUE (observe ([&] { return answers->terminals.load () != 0; }));
        EXPECT_EQ (answers->terminals.load (), 1);
        EXPECT_EQ (answers->replies.load (), 1);
    }
}

INSTANTIATE_TEST_SUITE_P (Modes,
                          RelocatedSpotMessage,
                          testing::Combine (both_modes,
                                            testing::Values (kind_t::send, kind_t::request)),
                          [] (const auto &info) {
                              return name_of (std::get<0> (info.param))
                                     + (std::get<1> (info.param) == kind_t::send ? "Send"
                                                                                 : "Request");
                          });

// Where the target's own step stands when the message is placed.
enum class moment_t
{
    store_committed,     // the Store holds the commit, the target still has the staged number
    generation_replaced, // the object has the committed number, its execution gate still holds
    gate_open            // the target's commit has ended
};
enum class number_t
{
    source,
    committed
};

class SpotMessageDuringCommit
    : public testing::TestWithParam<std::tuple<coordination_t, number_t, moment_t>>
{
};

TEST_P (SpotMessageDuringCommit, RunsOnceOnTheTarget)
{
    const auto [coordination, number, moment] = GetParam ();
    scenario_t scenario;
    hosts_t hosts (scenario, coordination, 2);
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    const auto probe = probe_ingress (hosts.node (1));
    fw::test::scope_exit_t release ([&] {
        raise (probe->resume);
        scenario.release_everything ();
    });
    const auto source = hosts.object (0);
    auto moving = hosts.begin_move (0);
    ASSERT_TRUE (observe ([&] { return raised (scenario.locations->waiting); }));
    raise (scenario.locations->allowed);
    ASSERT_TRUE (observe ([&] { return raised (scenario.locations->applied); }));

    // The Store holds the commit and has not answered the target yet.
    const auto committed = hosts.committed ();
    const auto staged = hosts.object (1);
    ASSERT_EQ (staged.authority_owner_generation, source.authority_owner_generation);
    ASSERT_GT (committed.authority_owner_generation, source.authority_owner_generation);
    probe->stop_after_target = moment != moment_t::store_committed;
    ASSERT_TRUE (
      hosts.send (0, hosts.route (1, number == number_t::source ? source : committed), 1));

    const auto placed = [&] { return hosts.waiting (1) == 1; };
    if (moment == moment_t::store_committed) {
        ASSERT_TRUE (observe (placed));
        raise (scenario.locations->answered);
    } else {
        ASSERT_TRUE (observe ([&] { return raised (probe->stopped); }));
        std::optional<std::promise<void>> held_lane;
        const auto spots = hosts.spots (1);
        fw::test::scope_exit_t release_lane ([&] {
            if (held_lane)
                held_lane->set_value ();
        });
        // The Spot runtime applies the commit on this lane before the gate opens.
        if (moment == moment_t::generation_replaced)
            held_lane.emplace (rt::state_lane_test_access_t::hold_lane (spots->lane));
        raise (scenario.locations->answered);
        ASSERT_TRUE (observe ([&] { return hosts.object (1) == committed; }));
        if (moment == moment_t::generation_replaced) {
            raise (probe->resume);
            // The Spot refused the committed number, so that ingress looks its gate up on the
            // held lane, where the target's commit waits as well.
            ASSERT_TRUE (observe ([&] {
                return number == number_t::source
                         ? placed ()
                         : rt::state_lane_test_access_t::pending_work (spots->lane) >= 2;
            }));
        } else {
            ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
            raise (probe->resume);
        }
        release_lane.run ();
    }
    if (moment != moment_t::gate_open)
        ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    ASSERT_TRUE (hosts.send (0, hosts.route (1, committed), fence));
    ASSERT_TRUE (observe ([&] { return scenario.count (fence) == 1; }));
    EXPECT_EQ (scenario.executed (), (std::vector<int>{1, fence}));
}

INSTANTIATE_TEST_SUITE_P (Moments,
                          SpotMessageDuringCommit,
                          testing::Combine (both_modes,
                                            testing::Values (number_t::source, number_t::committed),
                                            testing::Values (moment_t::store_committed,
                                                             moment_t::generation_replaced,
                                                             moment_t::gate_open)),
                          [] (const auto &info) {
                              const auto coordination = std::get<0> (info.param);
                              const auto number = std::get<1> (info.param);
                              const auto moment = std::get<2> (info.param);
                              return name_of (coordination)
                                     + (number == number_t::source ? "SourceNumber"
                                                                   : "CommittedNumber")
                                     + (moment == moment_t::store_committed ? "StoreCommitted"
                                        : moment == moment_t::generation_replaced
                                          ? "GenerationReplaced"
                                          : "GateOpen");
                          });

// The Store has accepted the commit and the target still has the staged number, while a sender,
// or the source that read the commit, already uses the committed one.
enum class way_t
{
    direct,
    through_source
};
enum class receiver_t
{
    spot,
    member,
    entry_actor
};

class CommittedRouteBeforeAdoption
    : public testing::TestWithParam<std::tuple<way_t, receiver_t, kind_t>>
{
};

TEST_P (CommittedRouteBeforeAdoption, RunsOnceOnTheTarget)
{
    const auto [way, receiver, kind] = GetParam ();
    const auto unit = receiver == receiver_t::entry_actor ? unit_t::entry_actor : unit_t::room;
    const auto object =
      receiver == receiver_t::spot ? hosts_t::spot_kind : sf::object_kind_t::actor;
    scenario_t scenario;
    hosts_t hosts (scenario, coordination_t::framework_managed, 3);
    fw::test::scope_exit_t release ([&] { scenario.release_everything (); });
    ASSERT_NO_FATAL_FAILURE (hosts.start (30s, unit));
    const auto source = hosts.object (0, object);
    auto moving = hosts.begin_move (0);
    ASSERT_TRUE (observe ([&] { return raised (scenario.locations->waiting); }));
    raise (scenario.locations->allowed);
    ASSERT_TRUE (observe ([&] { return raised (scenario.locations->applied); }));
    const auto target = hosts.owner ();
    ASSERT_TRUE (target == 1 || target == 2);
    const std::size_t sender = 3 - target;
    const auto committed = hosts.committed (object);
    ASSERT_GT (committed.authority_owner_generation, source.authority_owner_generation);
    const auto adopted = [&] { return hosts.object (target, object) == committed; };
    ASSERT_FALSE (adopted ());
    const bool relayed = way == way_t::through_source;
    if (relayed)
        ASSERT_TRUE (observe ([&] {
            return hosts.node (0).objects ().finalized_relocation_source (source.kind, source.key,
                                                                          source.object_generation);
        }));

    const std::size_t to = relayed ? 0 : target;
    const auto &reference = relayed ? source : committed;
    std::shared_ptr<hosts_t::answers_t> answers;
    if (receiver == receiver_t::spot) {
        if (kind == kind_t::send)
            ASSERT_TRUE (hosts.send (sender, hosts.route (to, reference), 1));
        else
            answers = hosts.request (sender, hosts.route (to, reference), 1);
    } else if (kind == kind_t::send)
        ASSERT_TRUE (hosts.tell_member (sender, to, reference, 1));
    else
        answers = hosts.ask_member (sender, to, reference, 1);
    EXPECT_TRUE (observe ([&] { return hosts.waiting (target, object) == 1; }));
    ASSERT_FALSE (adopted ());
    raise (scenario.locations->answered);
    ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    EXPECT_TRUE (adopted ());
    if (answers) {
        ASSERT_TRUE (observe ([&] { return answers->terminals.load () != 0; }));
        EXPECT_EQ (answers->terminals.load (), 1);
        EXPECT_EQ (answers->replies.load (), 1);
    }
    EXPECT_TRUE (observe ([&] { return scenario.count (1) == 1; }));
    if (receiver == receiver_t::spot)
        ASSERT_TRUE (hosts.send (sender, hosts.route (target, committed), fence));
    else
        ASSERT_TRUE (hosts.tell_member (sender, target, committed, fence));
    ASSERT_TRUE (observe ([&] { return scenario.count (fence) == 1; }));
    EXPECT_EQ (scenario.executed (), (std::vector<int>{1, fence}));
}

INSTANTIATE_TEST_SUITE_P (
  Ways,
  CommittedRouteBeforeAdoption,
  testing::Combine (testing::Values (way_t::direct, way_t::through_source),
                    testing::Values (receiver_t::spot, receiver_t::member, receiver_t::entry_actor),
                    testing::Values (kind_t::send, kind_t::request)),
  [] (const auto &info) {
      const auto way = std::get<0> (info.param);
      const auto receiver = std::get<1> (info.param);
      const auto kind = std::get<2> (info.param);
      return std::string (way == way_t::direct ? "Direct" : "ThroughSource")
             + (receiver == receiver_t::spot     ? "Spot"
                : receiver == receiver_t::member ? "Member"
                                                 : "EntryActor")
             + (kind == kind_t::send ? "Send" : "Request");
  });

class RelocatedActorMessage : public testing::TestWithParam<std::pair<coordination_t, unit_t>>
{
};

TEST_P (RelocatedActorMessage, SourceRouteReadBeforeTheCommitIsPlacedAfterIt)
{
    scenario_t scenario;
    const auto [coordination, unit] = GetParam ();
    hosts_t hosts (scenario, coordination, 2);
    ASSERT_NO_FATAL_FAILURE (hosts.start (30s, unit));
    const auto probe = probe_ingress (hosts.node (1));
    fw::test::scope_exit_t release ([&] {
        raise (probe->resume);
        scenario.release_everything ();
    });
    constexpr auto actor = sf::object_kind_t::actor;
    const auto source = hosts.object (0, actor);
    auto moving = hosts.begin_move (0);
    ASSERT_TRUE (observe ([&] { return raised (scenario.locations->waiting); }));
    ASSERT_EQ (hosts.object (1, actor).authority_owner_generation,
               source.authority_owner_generation);
    probe->stop_after_authority = true;
    ASSERT_TRUE (hosts.tell_member (0, 1, source, 1));
    ASSERT_TRUE (observe ([&] { return raised (probe->stopped); }));
    raise (scenario.locations->allowed);
    raise (scenario.locations->answered);
    ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    const auto committed = hosts.committed (actor);
    ASSERT_EQ (hosts.object (1, actor), committed);
    ASSERT_GT (committed.authority_owner_generation, source.authority_owner_generation);
    raise (probe->resume);

    ASSERT_TRUE (hosts.tell_member (0, 1, source, 2));
    ASSERT_TRUE (hosts.tell_member (0, 1, committed, fence));
    ASSERT_TRUE (observe ([&] { return scenario.count (fence) == 1; }));
    EXPECT_EQ (scenario.executed (), (std::vector<int>{1, 2, fence}));
}

INSTANTIATE_TEST_SUITE_P (
  Units,
  RelocatedActorMessage,
  testing::Values (std::pair{coordination_t::framework_managed, unit_t::room},
                   std::pair{coordination_t::application_signaled, unit_t::room},
                   std::pair{coordination_t::framework_managed, unit_t::entry_actor}),
  [] (const auto &info) {
      return info.param.second == unit_t::entry_actor ? std::string ("EntryActor")
                                                      : "Member" + name_of (info.param.first);
  });

class RelocatedMessageModes : public testing::TestWithParam<coordination_t>
{
};

TEST_P (RelocatedMessageModes, SourceOrderIsKeptAcrossTheCommit)
{
    scenario_t scenario;
    hosts_t hosts (scenario, GetParam (), 2);
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    fw::test::scope_exit_t release ([&] { scenario.release_everything (); });
    const auto source = hosts.object (0);
    auto moving = hosts.begin_move (0);
    ASSERT_TRUE (observe ([&] { return raised (scenario.locations->waiting); }));
    for (const int item : {1, 2})
        ASSERT_TRUE (hosts.send (0, hosts.route (1, source), item));
    ASSERT_TRUE (observe ([&] { return hosts.waiting (1) == 2; }));
    raise (scenario.locations->allowed);
    raise (scenario.locations->answered);
    ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    for (const int item : {3, 4})
        ASSERT_TRUE (hosts.send (0, hosts.route (1, source), item));
    ASSERT_TRUE (hosts.send (0, hosts.route (1, hosts.committed ()), fence));
    ASSERT_TRUE (observe ([&] { return scenario.count (fence) == 1; }));
    EXPECT_EQ (scenario.executed (), (std::vector<int>{1, 2, 3, 4, fence}));
}

INSTANTIATE_TEST_SUITE_P (Modes, RelocatedMessageModes, both_modes, [] (const auto &info) {
    return name_of (info.param);
});

TEST (RelocatedSpotRoute, OnlyTheMovesOwnSourceRouteIsAccepted)
{
    scenario_t scenario;
    hosts_t hosts (scenario, coordination_t::framework_managed, 3);
    fw::test::scope_exit_t release ([&] { scenario.release_everything (); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    raise (scenario.locations->allowed);
    raise (scenario.locations->answered);
    const auto source = hosts.object (0);
    auto moving = hosts.begin_move (0);
    ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    const auto target = hosts.owner ();
    ASSERT_TRUE (target == 1 || target == 2);
    const std::size_t other = 3 - target;

    auto lease = hosts.route (target, source);
    ++lease.owner_lease_generation;
    auto object = hosts.route (target, source);
    ++object.object_generation;
    ASSERT_TRUE (hosts.send (other, hosts.route (target, source), 1));
    const auto refused = hosts.request (other, hosts.route (target, source), 2);
    ASSERT_TRUE (hosts.send (0, lease, 3));
    ASSERT_TRUE (hosts.send (0, object, 4));
    ASSERT_TRUE (hosts.send (0, hosts.route (target, source), 5));
    const auto committed = hosts.route (target, hosts.committed ());
    ASSERT_TRUE (hosts.send (other, committed, fence));
    ASSERT_TRUE (hosts.send (0, committed, fence + 1));
    ASSERT_TRUE (
      observe ([&] { return scenario.count (fence) == 1 && scenario.count (fence + 1) == 1; }));
    for (const int item : {1, 2, 3, 4})
        EXPECT_EQ (scenario.count (item), 0) << "item " << item;
    EXPECT_EQ (scenario.count (5), 1);
    ASSERT_TRUE (observe ([&] { return refused->terminals.load () != 0; }));
    EXPECT_EQ (refused->terminals.load (), 1);
}

TEST (RelocatedSpotRoute, FirstMovesSourceRouteFollowsTheSecondMove)
{
    scenario_t scenario;
    hosts_t hosts (scenario, coordination_t::framework_managed, 3);
    fw::test::scope_exit_t release ([&] { scenario.release_everything (); });
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    raise (scenario.locations->allowed);
    raise (scenario.locations->answered);
    const auto first = hosts.object (0);
    const auto member = hosts.object (0, sf::object_kind_t::actor);
    auto moving = hosts.begin_move (0);
    ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    const auto middle = hosts.owner ();
    ASSERT_TRUE (middle == 1 || middle == 2);
    const std::size_t last = 3 - middle;
    const auto second = hosts.committed ();

    // The middle host accepts a late message of the first source and moves on with it unstarted.
    const auto gate = hosts.gate (middle);
    ASSERT_TRUE (gate);
    gate->set_application_start_policy ([] (const auto &) { return false; });
    ASSERT_TRUE (hosts.send (0, hosts.route (middle, first), 1));
    ASSERT_TRUE (
      observe ([&] { return gate->pending_count (rt::serial_work_lane_t::application) == 1; }));
    moving = hosts.begin_move (middle, 1);
    ASSERT_TRUE (observe ([&] { return scenario.captures.load () == 2; }));
    gate->set_application_start_policy ([] (const auto &) { return true; });
    ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    ASSERT_EQ (hosts.owner (), last);

    // What the first source relayed before its commit reaches the middle host only now. The
    // middle host forwards it with its own route; the last host knows only that one.
    const auto relayed = hosts.request (0, hosts.route (middle, first), 2);
    ASSERT_TRUE (hosts.tell_member (0, middle, member, 6));
    ASSERT_TRUE (observe ([&] { return relayed->terminals.load () != 0; }));
    EXPECT_EQ (relayed->replies.load (), 1);
    ASSERT_TRUE (observe ([&] { return scenario.count (6) == 1; }));
    ASSERT_TRUE (hosts.send (0, hosts.route (last, first), 3));
    ASSERT_TRUE (hosts.send (middle, hosts.route (last, first), 4));
    ASSERT_TRUE (hosts.send (middle, hosts.route (last, second), 5));
    const auto committed = hosts.route (last, hosts.committed ());
    ASSERT_TRUE (hosts.send (0, committed, fence));
    ASSERT_TRUE (hosts.send (middle, committed, fence + 1));
    ASSERT_TRUE (
      observe ([&] { return scenario.count (fence) == 1 && scenario.count (fence + 1) == 1; }));
    for (const int item : {1, 2, 5, 6})
        EXPECT_EQ (scenario.count (item), 1) << "item " << item;
    for (const int item : {3, 4})
        EXPECT_EQ (scenario.count (item), 0) << "item " << item;
    EXPECT_EQ (relayed->terminals.load (), 1);
}

// The first target accepts the message between its object's new number and its open gate, and
// moves on with it unstarted: the message before it still runs when the gate opens.
TEST (RelocatedSpotRoute, MessageAcceptedDuringTheCommitFollowsTheSecondMove)
{
    scenario_t scenario;
    hosts_t hosts (scenario, coordination_t::framework_managed, 3);
    ASSERT_NO_FATAL_FAILURE (hosts.start ());
    const std::array probes{probe_ingress (hosts.node (1)), probe_ingress (hosts.node (2))};
    fw::test::scope_exit_t release ([&] {
        for (const auto &probe : probes)
            raise (probe->resume);
        scenario.release_everything ();
    });
    const auto source = hosts.object (0);
    auto moving = hosts.begin_move (0);
    ASSERT_TRUE (observe ([&] { return raised (scenario.locations->waiting); }));
    raise (scenario.locations->allowed);
    ASSERT_TRUE (observe ([&] { return raised (scenario.locations->applied); }));
    const auto middle = hosts.owner ();
    ASSERT_TRUE (middle == 1 || middle == 2);
    const std::size_t last = 3 - middle;
    const auto committed = hosts.committed ();
    ASSERT_TRUE (hosts.send (0, hosts.route (middle, source), held));
    ASSERT_TRUE (observe ([&] { return hosts.waiting (middle) == 1; }));
    const auto &probe = probes.at (middle - 1);
    probe->stop_after_target = true;
    ASSERT_TRUE (hosts.send (0, hosts.route (middle, source), 1));
    ASSERT_TRUE (observe ([&] { return raised (probe->stopped); }));
    {
        const auto spots = hosts.spots (middle);
        auto held_lane = rt::state_lane_test_access_t::hold_lane (spots->lane);
        fw::test::scope_exit_t release_lane ([&] { held_lane.set_value (); });
        raise (scenario.locations->answered);
        ASSERT_TRUE (observe ([&] { return hosts.object (middle) == committed; }));
        raise (probe->resume);
        ASSERT_TRUE (observe ([&] { return hosts.waiting (middle) == 2; }));
    }
    ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    const auto gate = hosts.gate (middle);
    ASSERT_TRUE (gate);
    ASSERT_TRUE (observe ([&] {
        return scenario.count (held) == 1
               && gate->pending_count (rt::serial_work_lane_t::application) == 1;
    }));
    // The commit has set the gate's own start policy, so this one stays.
    gate->set_application_start_policy ([] (const auto &) { return false; });
    raise (scenario.held_release);

    moving = hosts.begin_move (middle, 1);
    ASSERT_TRUE (observe ([&] { return scenario.captures.load () == 2; }));
    gate->set_application_start_policy ([] (const auto &) { return true; });
    ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    ASSERT_EQ (hosts.owner (), last);
    ASSERT_TRUE (hosts.send (0, hosts.route (last, hosts.committed ()), fence));
    ASSERT_TRUE (observe ([&] { return scenario.count (fence) == 1; }));
    EXPECT_EQ (scenario.executed (), (std::vector<int>{held, 1, fence}));
}

// Messages sent to the first host after both moves, within the Message Follow period and after it.
class RelocatedMessageFollow : public testing::TestWithParam<bool>
{
};

TEST_P (RelocatedMessageFollow, MessageToTheFirstHostFollowsBothMoves)
{
    const bool within = GetParam ();
    scenario_t scenario;
    hosts_t hosts (scenario, coordination_t::framework_managed, 3);
    fw::test::scope_exit_t release ([&] { scenario.release_everything (); });
    ASSERT_NO_FATAL_FAILURE (hosts.start (within ? 30s : 0ms));
    raise (scenario.locations->allowed);
    raise (scenario.locations->answered);
    const auto first = hosts.object (0);
    const auto member = hosts.object (0, sf::object_kind_t::actor);
    auto moving = hosts.begin_move (0);
    ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    const auto middle = hosts.owner ();
    ASSERT_TRUE (middle == 1 || middle == 2);
    const std::size_t last = 3 - middle;
    moving = hosts.begin_move (middle, 1);
    ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    ASSERT_EQ (hosts.owner (), last);

    ASSERT_TRUE (hosts.tell_member (last, 0, member, 1));
    ASSERT_TRUE (hosts.send (last, hosts.route (0, first), 2));
    const auto answers = hosts.request (last, hosts.route (0, first), 3);
    ASSERT_TRUE (observe ([&] { return answers->terminals.load () != 0; }));
    if (within) {
        ASSERT_TRUE (observe ([&] { return scenario.executed ().size () >= 3; }));
        // The same ways once more: nothing sent before these is still on its way.
        ASSERT_TRUE (hosts.tell_member (last, 0, member, fence));
        ASSERT_TRUE (hosts.send (last, hosts.route (0, first), fence + 1));
    } else {
        ASSERT_TRUE (hosts.send (middle, hosts.route (last, hosts.committed ()), fence));
        ASSERT_TRUE (hosts.send (middle, hosts.route (last, hosts.committed ()), fence + 1));
    }
    ASSERT_TRUE (
      observe ([&] { return scenario.count (fence) == 1 && scenario.count (fence + 1) == 1; }));
    for (const int item : {1, 2, 3})
        EXPECT_EQ (scenario.count (item), within ? 1 : 0) << "item " << item;
    EXPECT_EQ (answers->terminals.load (), 1);
    EXPECT_EQ (answers->replies.load (), within ? 1 : 0);
}

INSTANTIATE_TEST_SUITE_P (Periods, RelocatedMessageFollow, testing::Bool (), [] (const auto &info) {
    return info.param ? "WithinThePeriod" : "AfterThePeriod";
});

// The period limits what the previous owner forwards. What it relayed as the source of the move
// runs on the target without one.
TEST (RelocatedSpotRoute, MessageRelayedDuringTheMoveRunsOnceWithoutMessageFollow)
{
    scenario_t scenario;
    hosts_t hosts (scenario, coordination_t::framework_managed, 2);
    fw::test::scope_exit_t release ([&] { scenario.release_everything (); });
    ASSERT_NO_FATAL_FAILURE (hosts.start (0ms));
    raise (scenario.locations->allowed);
    raise (scenario.locations->answered);
    const auto source = hosts.object (0);
    auto moving = hosts.begin_move (0);
    ASSERT_NO_FATAL_FAILURE (hosts.finish_move (moving));
    ASSERT_TRUE (hosts.send (0, hosts.route (1, source), 1));
    ASSERT_TRUE (hosts.send (0, hosts.route (1, hosts.committed ()), fence));
    ASSERT_TRUE (observe ([&] { return scenario.count (fence) == 1; }));
    EXPECT_EQ (scenario.executed (), (std::vector<int>{1, fence}));
}
} // namespace relocated_send_test
