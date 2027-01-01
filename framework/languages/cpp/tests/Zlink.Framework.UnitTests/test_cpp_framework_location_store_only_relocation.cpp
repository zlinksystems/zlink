/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/public_host_runtime_test_access.hpp"
#include "../support/route_mesh_runtime_service_test_access.hpp"
#include "../support/spot_host_relocation_fixture.hpp"
#include "metric_test_reader.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <gtest/gtest.h>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>
#include <zlink/framework.hpp>
#include <zlink/json.hpp>
#include <zlink/stream_connector.hpp>

namespace zlink::framework::detail
{
struct spot_node_runtime_test_access_t
{
    static std::shared_ptr<spot_context_state_t>
    find_spot_context (const spot_node_runtime_t &runtime, std::string_view spot_id)
    {
        return runtime._state->lane
          .run ([&] () -> std::shared_ptr<spot_context_state_t> {
              const auto found = runtime._state->spot_contexts_by_id.find (std::string (spot_id));
              return found == runtime._state->spot_contexts_by_id.end ()
                       ? std::shared_ptr<spot_context_state_t>{}
                       : spot_context_access_t::state (found->second);
          })
          .get ();
    }
};

struct mesh_node_runtime_session_relocation_test_access_t
{
    static void before_session_seal (mesh_node_runtime_t &mesh, std::function<void ()> before)
    {
        auto resolve = std::move (mesh._bound_session_relocation_resolver);
        mesh._bound_session_relocation_resolver =
          [resolve = std::move (resolve),
           before = std::move (before)] (const runtime::stateful::object_ref_t &source)
          -> task_t<std::optional<bound_session_relocation_route_t>> {
            auto route = co_await resolve (source);
            if (route)
                before ();
            co_return route;
        };
    }

    static mesh_node_runtime_t::session_relocation_checkpoint_t
    make_checkpoint (const runtime::stateful::object_ref_t &source,
                     const bound_session_relocation_route_t &session,
                     const runtime::host::session_relocation_seal_result_t &seal)
    {
        return {source, session, seal};
    }

    static runtime::protocol::session_relocation_route_t
    make_abort_route (const mesh_node_runtime_t &mesh,
                      const mesh_node_runtime_t::session_relocation_checkpoint_t &checkpoint)
    {
        return mesh.make_session_relocation_abort (checkpoint);
    }

    static bool abort_relocation_session_routes_with (
      mesh_node_runtime_t &mesh,
      std::shared_ptr<runtime::host::public_host_runtime_t> native,
      std::vector<mesh_node_runtime_t::session_relocation_checkpoint_t> checkpoints,
      std::function<task_t<bool> (const zlink::routing_id_t &,
                                  const runtime::protocol::session_relocation_route_t &)>
        send_route)
    {
        struct node_guard_t
        {
            mesh_node_runtime_t &mesh;
            std::shared_ptr<runtime::host::public_host_runtime_t> previous;
            ~node_guard_t () { mesh._node = std::move (previous); }
        } guard{mesh, std::exchange (mesh._node, std::move (native))};
        mesh_node_runtime_t::session_relocation_seal_outcome_t outcome;
        outcome.completed = true;
        outcome.checkpoints = std::move (checkpoints);
        auto pending = std::exchange (outcome.checkpoints, {});
        if (!mesh.abort_bound_sessions_with (std::move (pending), std::move (send_route))
               .result ()
               .value ())
            outcome.recovery_required = true;
        return outcome.recovery_required;
    }
};
} // namespace zlink::framework::detail

namespace
{
namespace fw = zlink::framework;
using namespace std::chrono_literals;
using fw::test::spot_host_relocation::host_t;
using fw::test::spot_host_relocation::observe;
using fw::test::spot_host_relocation::wait_budget;

constexpr auto mesh_name = "location-store-only";
constexpr auto stream_name = "location-store-only-gateway";
constexpr auto actor_type = "player";
constexpr auto room_type = "room";
constexpr auto instance_type = "quest";
constexpr auto object_id = "moving-object";
constexpr auto state_text = "written on the source";
constexpr auto source_rid = "store-source";
constexpr auto target_rid = "store-target";
constexpr auto gateway_rid = "store-gateway";

struct write_t
{
    static constexpr const char *packet_name = "location-only-write";
    std::string state;
};

struct held_t
{
    static constexpr const char *packet_name = "location-only-held";
    std::string node;
    std::string state;
};

struct join_t
{
    static constexpr const char *packet_name = "location-only-join";
    std::string spot;
};
} // namespace

template <> struct zlink::json::dto_traits<write_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("state", &write_t::state)};
};

template <> struct zlink::json::dto_traits<held_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("node", &held_t::node),
                                              zlink::json::field ("state", &held_t::state)};
};

template <> struct zlink::json::dto_traits<join_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("spot", &join_t::spot)};
};

namespace
{
std::vector<std::byte> to_bytes (std::string_view text)
{
    std::vector<std::byte> bytes;
    bytes.reserve (text.size ());
    for (const char ch : text)
        bytes.push_back (static_cast<std::byte> (ch));
    return bytes;
}

std::string from_bytes (const std::vector<std::byte> &bytes)
{
    std::string text;
    text.reserve (bytes.size ());
    for (const std::byte byte : bytes)
        text.push_back (static_cast<char> (byte));
    return text;
}

struct join_signal_t
{
    std::mutex mutex;
    std::condition_variable changed;
    std::size_t accepted = 0;

    bool wait_accepted (std::size_t count)
    {
        std::unique_lock lock (mutex);
        return changed.wait_for (lock, wait_budget, [&] { return accepted >= count; });
    }
};

struct restore_hook_t
{
    std::function<void (std::stop_token)> on_restore;
};

class player_t final : public fw::actor_t
{
  public:
    player_t (fw::actor_context_t context,
              std::shared_ptr<join_signal_t> joins,
              std::shared_ptr<restore_hook_t> restore_hook) :
        _context (std::move (context)),
        _joins (std::move (joins)),
        _restore_hook (std::move (restore_hook))
    {
    }

    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }

    fw::task_t<void> on_join_completed (const fw::actor_join_completion_t &completion) override
    {
        if (_joins && std::holds_alternative<fw::actor_join_accepted_t> (completion)) {
            {
                std::lock_guard lock (_joins->mutex);
                ++_joins->accepted;
            }
            _joins->changed.notify_all ();
        }
        co_return;
    }

    held_t apply (const write_t &request)
    {
        if (!request.state.empty ())
            state = request.state;
        return {std::string (_context.actor_ref ().node_rid ().value ()), state};
    }

    void before_restore (std::stop_token cancellation) const
    {
        if (_restore_hook && _restore_hook->on_restore)
            _restore_hook->on_restore (cancellation);
    }

    std::string state;

  private:
    fw::actor_context_t _context;
    std::shared_ptr<join_signal_t> _joins;
    std::shared_ptr<restore_hook_t> _restore_hook;
};

class player_factory_t final : public fw::actor_factory_t<player_t>
{
  public:
    player_factory_t (std::shared_ptr<join_signal_t> joins,
                      std::shared_ptr<restore_hook_t> restore_hook = {}) :
        _joins (std::move (joins)), _restore_hook (std::move (restore_hook))
    {
    }

    fw::task_t<std::shared_ptr<player_t>> create (fw::actor_context_t context,
                                                  std::stop_token) override
    {
        co_return std::make_shared<player_t> (std::move (context), _joins, _restore_hook);
    }

  private:
    std::shared_ptr<join_signal_t> _joins;
    std::shared_ptr<restore_hook_t> _restore_hook;
};

class player_state_t final : public fw::actor_relocation_adapter_t<player_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (player_t &actor, std::stop_token) override
    {
        co_return to_bytes (actor.state);
    }

    fw::task_t<void>
    restore (player_t &actor, std::vector<std::byte> payload, std::stop_token cancellation) override
    {
        actor.before_restore (cancellation);
        actor.state = from_bytes (payload);
        co_return;
    }
};

class lobby_t final : public fw::entry_spot_t<player_t>
{
  public:
    explicit lobby_t (fw::entry_spot_context_t context) : _context (std::move (context)) {}

    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }

    void configure () override
    {
        _context.handlers ().add_actor_request<&lobby_t::write> ();
        _context.handlers ().add_actor_send<&lobby_t::join> ();
    }

    held_t write (player_t &actor, fw::message_context_t &, const write_t &request)
    {
        return actor.apply (request);
    }

    void join (player_t &actor, fw::message_context_t &, const join_t &request)
    {
        actor.context ().join_spot (fw::spot_id_t (request.spot)).defer ();
    }

    fw::task_t<fw::actor_create_response_t> on_create_actor (player_t &,
                                                             const fw::message_t &) override
    {
        co_return fw::actor_create_response_t::accept ();
    }
    fw::task_t<void> on_actor_joined (player_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (player_t &) override { co_return; }

  private:
    fw::entry_spot_context_t _context;
};

class room_t final : public fw::spot_t<player_t>
{
  public:
    explicit room_t (fw::spot_context_t context) : _context (std::move (context)) {}

    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }

    void configure () override
    {
        _context.handlers ().add_handler<&room_t::write> ();
        _context.handlers ().add_actor_request<&room_t::actor_write> ();
    }

    held_t write (fw::message_context_t &, const write_t &request)
    {
        if (!request.state.empty ())
            state = request.state;
        return {std::string (_context.node_rid ().value ()), state};
    }

    held_t actor_write (player_t &actor, fw::message_context_t &, const write_t &request)
    {
        return actor.apply (request);
    }

    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &) override
    {
        co_return fw::spot_create_response_t::accept ();
    }
    fw::task_t<void> on_initialize () override { co_return; }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (player_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (player_t &) override { co_return; }

    std::string state;
    std::function<void ()> on_restore;

  private:
    fw::spot_context_t _context;
};

class room_state_t final : public fw::spot_relocation_adapter_t<room_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (room_t &spot, std::stop_token) override
    {
        co_return to_bytes (spot.state);
    }

    fw::task_t<void>
    restore (room_t &spot, std::vector<std::byte> payload, std::stop_token) override
    {
        spot.state = from_bytes (payload);
        if (spot.on_restore)
            spot.on_restore ();
        co_return;
    }
};

class quest_spot_t final : public fw::instance_spot_t
{
  public:
    explicit quest_spot_t (fw::instance_spot_context_t context) : _context (std::move (context)) {}

    fw::instance_spot_context_t &context () noexcept override { return _context; }
    const fw::instance_spot_context_t &context () const noexcept override { return _context; }

    void configure () override { _context.handlers ().add_handler<&quest_spot_t::write> (); }

    held_t write (fw::message_context_t &, const write_t &request)
    {
        if (!request.state.empty ())
            state = request.state;
        return {std::string (_context.node_rid ().value ()), state};
    }

    std::string state;

  private:
    fw::instance_spot_context_t _context;
};

class quest_state_t final : public fw::spot_relocation_adapter_t<quest_spot_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (quest_spot_t &spot, std::stop_token) override
    {
        co_return to_bytes (spot.state);
    }

    fw::task_t<void>
    restore (quest_spot_t &spot, std::vector<std::byte> payload, std::stop_token) override
    {
        spot.state = from_bytes (payload);
        co_return;
    }
};

class bound_session_t final : public fw::packet_stream_session_t
{
  public:
    explicit bound_session_t (fw::actor_manager_t &actors) : _actors (actors) {}

    fw::task_t<void> on_connected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }

    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &dispatch,
                                const fw::message_t &payload) override
    {
        auto bound = stream.actors ().bound ();
        if (bound.empty ()) {
            const auto ensured =
              co_await _actors.get_or_create (fw::actor_id_t (object_id), actor_type)
                .in_mesh (mesh_name)
                .async ();
            const auto ref = std::visit (
              [] (const auto &result) -> fw::actor_ref_t {
                  if constexpr (requires { result.actor; })
                      return result.actor;
                  else
                      throw std::runtime_error ("Actor creation rejected");
              },
              ensured);
            co_await stream.actors ().bind_or_get (ref).async ();
            bound = stream.actors ().bound ();
        }
        if (dispatch.can_reply) {
            const auto reply = co_await bound.front ()
                                 .relay_request (std::string (dispatch.packet_name), payload)
                                 .async ();
            co_await stream.reply_packet (reply).async ();
        } else {
            co_await bound.front ().relay (std::string (dispatch.packet_name), payload);
        }
    }

  private:
    fw::actor_manager_t &_actors;
};

void configure_location_only_server (host_t &host,
                                     const char *rid,
                                     std::shared_ptr<fw::location_store_t> locations,
                                     std::shared_ptr<join_signal_t> joins = {},
                                     std::shared_ptr<restore_hook_t> restore_hook = {},
                                     std::function<void ()> on_room_restore = {})
{
    auto &options = host.app.add_zlink_framework ();
    options.add_location_store (std::move (locations));
    options.add_route_mesh (mesh_name)
      .set_object_role (fw::object_role_t::server)
      .set_routing_id (zlink::routing_id_t::from (rid))
      .listen ("tcp://127.0.0.1:0")
      .add_entry_spot<lobby_t> ([] (fw::entry_spot_context_t context) {
          return std::make_shared<lobby_t> (std::move (context));
      })
      .add_actor_factory<player_t, player_factory_t> (
        actor_type,
        std::make_shared<player_factory_t> (std::move (joins), std::move (restore_hook)),
        [] (auto &factory) { factory.template preserve_state_with<player_state_t> (); })
      .add_spot_factory<room_t> (
        room_type,
        [on_room_restore = std::move (on_room_restore)] (fw::spot_context_t context) {
            auto room = std::make_shared<room_t> (std::move (context));
            room->on_restore = on_room_restore;
            return room;
        },
        [] (auto &factory) { factory.template preserve_state_with<room_state_t> (); })
      .add_instance_spot_factory<quest_spot_t> (
        instance_type,
        [] (fw::instance_spot_context_t context) {
            return std::make_shared<quest_spot_t> (std::move (context));
        },
        [] (auto &factory) { factory.template preserve_state_with<quest_state_t> (); });
}

void configure_location_only_gateway (host_t &host, std::shared_ptr<fw::location_store_t> locations)
{
    host.app.advanced ().services ().add_factory<bound_session_t> (
      [] (fw::service_provider_t &provider) {
          return std::make_unique<bound_session_t> (provider.get_required<fw::actor_manager_t> ());
      },
      fw::service_lifetime_t::scoped);
    auto &options = host.app.add_zlink_framework ();
    options.add_location_store (std::move (locations));
    options.add_route_mesh (mesh_name)
      .set_object_role (fw::object_role_t::client)
      .set_routing_id (zlink::routing_id_t::from (gateway_rid))
      .listen ("tcp://127.0.0.1:0");
    options.add_stream_node (stream_name)
      .bind ("tcp://127.0.0.1:0")
      .register_session<bound_session_t> ();
}

bool wait_peers (host_t &host, std::uint32_t expected)
{
    auto services = host.app.advanced ().services ().build_provider ();
    auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
    return observe ([&] {
        const auto snapshot = routes.snapshot (mesh_name);
        return snapshot && snapshot->is_ready && snapshot->ready_peer_count >= expected;
    });
}

std::size_t session_journal_terminals (host_t &host)
{
    const auto spot_runtime =
      fw::detail::spot_node_runtime_t::from (host.app.advanced ().zlink (), mesh_name);
    if (!spot_runtime)
        throw std::runtime_error ("missing spot runtime");
    const auto native = spot_runtime->native_node ();
    if (!native)
        throw std::runtime_error ("missing native node");
    return fw::runtime::host::public_host_runtime_test_access_t::session_journal_terminal_count (
      *native);
}

zlink::stream_connector::connector_t open_client (host_t &gateway)
{
    auto services = gateway.app.advanced ().services ().build_provider ();
    const auto endpoint = services.get_required<fw::framework_runtime_t> ()
                            .listener_status (fw::listener_kind_t::stream, stream_name)
                            .endpoint;
    zlink::stream_connector::connector_options_t options;
    options.endpoint = endpoint;
    options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
    options.reconnect.enabled = false;
    return zlink::stream_connector::connector_factory_t::create (options);
}

TEST (LocationStoreOnlyRelocation, MovesActorWithStateUsingLocationStore)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t source, target;
    configure_location_only_server (source, source_rid, locations);
    ASSERT_TRUE (source.start ());

    auto source_services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (source_services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (object_id), actor_type)
                   .async ()
                   .result ());
    const auto before = source_services.get_required<fw::actor_client_t> ()
                          .request (fw::actor_id_t (object_id), write_t{state_text})
                          .timeout (wait_budget)
                          .async<held_t> ()
                          .result ();
    ASSERT_TRUE (before);
    EXPECT_EQ (before.value ().node, source_rid);
    EXPECT_EQ (before.value ().state, state_text);

    configure_location_only_server (target, target_rid, locations);
    ASSERT_TRUE (target.start ());
    ASSERT_TRUE (wait_peers (source, 1));
    ASSERT_TRUE (wait_peers (target, 1));

    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);
    EXPECT_EQ (source_services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->placement.active_actor_count,
               0u);

    auto target_services = target.app.advanced ().services ().build_provider ();
    const auto on_target = target_services.get_required<fw::actor_client_t> ()
                             .request (fw::actor_id_t (object_id), write_t{})
                             .timeout (wait_budget)
                             .async<held_t> ()
                             .result ();
    ASSERT_TRUE (on_target);
    EXPECT_EQ (on_target.value ().node, target_rid);
    EXPECT_EQ (on_target.value ().state, state_text);

    const auto via_source = source_services.get_required<fw::actor_client_t> ()
                              .request (fw::actor_id_t (object_id), write_t{})
                              .timeout (wait_budget)
                              .async<held_t> ()
                              .result ();
    ASSERT_TRUE (via_source);
    EXPECT_EQ (via_source.value ().node, target_rid);
    EXPECT_EQ (via_source.value ().state, state_text);
}

TEST (LocationStoreOnlyRelocation, MovesSpotWideUserSpotWithStateUsingLocationStore)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto joins = std::make_shared<join_signal_t> ();
    host_t source, target;
    configure_location_only_server (source, source_rid, locations, joins);
    ASSERT_TRUE (source.start ());

    auto source_services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (source_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (object_id), room_type)
                   .async ()
                   .result ());
    ASSERT_TRUE (source_services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (object_id), actor_type)
                   .async ()
                   .result ());
    ASSERT_TRUE (source_services.get_required<fw::actor_client_t> ()
                   .send (fw::actor_id_t (object_id), join_t{object_id})
                   .async ()
                   .result ());
    ASSERT_TRUE (joins->wait_accepted (1));

    auto source_route = source.app.advanced ().zlink ().route_client (
      source_services.get_required<fw::serializer_registry_t> ());
    const auto spot_before =
      source_route.request_to_spot (fw::spot_id_t (object_id), write_t{state_text})
        .timeout (wait_budget)
        .async<held_t> ()
        .result ();
    ASSERT_TRUE (spot_before);
    EXPECT_EQ (spot_before.value ().node, source_rid);
    EXPECT_EQ (spot_before.value ().state, state_text);

    const auto actor_before = source_services.get_required<fw::actor_client_t> ()
                                .request (fw::actor_id_t (object_id), write_t{"actor-state"})
                                .timeout (wait_budget)
                                .async<held_t> ()
                                .result ();
    ASSERT_TRUE (actor_before);
    EXPECT_EQ (actor_before.value ().node, source_rid);
    EXPECT_EQ (actor_before.value ().state, "actor-state");

    configure_location_only_server (target, target_rid, locations, joins);
    ASSERT_TRUE (target.start ());
    ASSERT_TRUE (wait_peers (source, 1));
    ASSERT_TRUE (wait_peers (target, 1));

    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);
    const auto source_placement =
      source_services.get_required<fw::route_mesh_runtime_t> ().snapshot (mesh_name)->placement;
    EXPECT_EQ (source_placement.active_spot_count, 0u);
    EXPECT_EQ (source_placement.active_actor_count, 0u);

    auto target_services = target.app.advanced ().services ().build_provider ();
    auto target_route = target.app.advanced ().zlink ().route_client (
      target_services.get_required<fw::serializer_registry_t> ());
    const auto spot_after = target_route.request_to_spot (fw::spot_id_t (object_id), write_t{})
                              .timeout (wait_budget)
                              .async<held_t> ()
                              .result ();
    ASSERT_TRUE (spot_after);
    EXPECT_EQ (spot_after.value ().node, target_rid);
    EXPECT_EQ (spot_after.value ().state, state_text);

    const auto actor_after = target_services.get_required<fw::actor_client_t> ()
                               .request (fw::actor_id_t (object_id), write_t{})
                               .timeout (wait_budget)
                               .async<held_t> ()
                               .result ();
    ASSERT_TRUE (actor_after);
    EXPECT_EQ (actor_after.value ().node, target_rid);
    EXPECT_EQ (actor_after.value ().state, "actor-state");
}

TEST (LocationStoreOnlyRelocation, MovesInstanceSpotWithStateUsingLocationStore)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t source, target;
    configure_location_only_server (source, source_rid, locations);
    ASSERT_TRUE (source.start ());

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto source_route = source.app.advanced ().zlink ().route_client (
      source_services.get_required<fw::serializer_registry_t> ());
    const auto before = source_route.request_to_spot (object_id, write_t{state_text})
                          .instance_spot (instance_type)
                          .timeout (wait_budget)
                          .async<held_t> ()
                          .result ();
    ASSERT_TRUE (before);
    EXPECT_EQ (before.value ().node, source_rid);
    EXPECT_EQ (before.value ().state, state_text);

    configure_location_only_server (target, target_rid, locations);
    ASSERT_TRUE (target.start ());
    ASSERT_TRUE (wait_peers (source, 1));
    ASSERT_TRUE (wait_peers (target, 1));

    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);

    auto target_services = target.app.advanced ().services ().build_provider ();
    auto target_route = target.app.advanced ().zlink ().route_client (
      target_services.get_required<fw::serializer_registry_t> ());
    const auto after = target_route.request_to_spot (object_id, write_t{})
                         .instance_spot (instance_type)
                         .timeout (wait_budget)
                         .async<held_t> ()
                         .result ();
    ASSERT_TRUE (after);
    EXPECT_EQ (after.value ().node, target_rid);
    EXPECT_EQ (after.value ().state, state_text);
}

void move_session_bound_actor (bool shutdown_before_seal)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    metric_test::provider_t metrics (false);
    std::atomic_size_t restore_calls{0};
    std::atomic_size_t sealed_journals{0};
    host_t source, target, gateway;
    if (shutdown_before_seal)
        source.app.use_metric_provider (metrics.api ());
    configure_location_only_server (source, source_rid, locations);
    ASSERT_TRUE (source.start ());
    configure_location_only_gateway (gateway, locations);
    ASSERT_TRUE (gateway.start ());
    ASSERT_TRUE (wait_peers (source, 1));
    ASSERT_TRUE (wait_peers (gateway, 1));

    auto client = open_client (gateway);
    ASSERT_TRUE (static_cast<bool> (client.connect ()));
    const auto before =
      client.request (write_t{state_text}).timeout (wait_budget).submit<held_t> ();
    ASSERT_TRUE (before);
    EXPECT_EQ (before.value ().node, source_rid);
    EXPECT_EQ (before.value ().state, state_text);

    auto target_restore = std::make_shared<restore_hook_t> ();
    target_restore->on_restore = [&] (std::stop_token) {
        ++restore_calls;
        sealed_journals = session_journal_terminals (source);
    };
    configure_location_only_server (target, target_rid, locations, {}, target_restore);
    ASSERT_TRUE (target.start ());
    ASSERT_TRUE (wait_peers (source, 2));
    ASSERT_TRUE (wait_peers (gateway, 2));
    ASSERT_TRUE (wait_peers (target, 2));

    std::optional<fw::task_t<fw::termination_result_t>> shutdown;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (shutdown_before_seal) {
        auto source_services = source.app.advanced ().services ().build_provider ();
        auto &route_mesh = dynamic_cast<fw::runtime::route_mesh_runtime_service_t &> (
          source_services.get_required<fw::route_mesh_runtime_t> ());
        auto mesh =
          fw::runtime::route_mesh_runtime_service_test_access_t::node (route_mesh, mesh_name);
        ASSERT_TRUE (mesh);
        // The unit owns the bound route, but neither seal nor prepare has been submitted.
        fw::detail::mesh_node_runtime_session_relocation_test_access_t::before_session_seal (
          *mesh, [&] { shutdown.emplace (source.app.shutdown (wait_budget)); });
    }
#endif
    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (restore_calls.load (), 1u);
    ASSERT_EQ (sealed_journals.load (), 1u);
    if (shutdown_before_seal) {
        ASSERT_TRUE (shutdown);
        EXPECT_EQ (moved.value ().outcome, fw::relocation_outcome_t::blocked);
        EXPECT_EQ (moved.value ().reason, fw::relocation_reason_t::shutdown_requested);
        const auto stopped = shutdown->result ();
        ASSERT_TRUE (stopped);
        ASSERT_EQ (stopped.value ().outcome, fw::termination_outcome_t::stopped)
          << "reason=" << static_cast<int> (stopped.value ().reason);
        const auto terminals = metrics.collect_fields ("zlink.relocation.completed");
        ASSERT_EQ (terminals.size (), 1u);
        ASSERT_EQ (std::stod (terminals.front ().at ("value")), 1.0);
        const auto &outcome = terminals.front ().at ("outcome");
        // Host relocation §14 permits source Preserve during drain. Only a target
        // commit leaves the bound Actor reachable after the source stops.
        if (outcome == "aborted") {
            (void) client.close ();
            return;
        }
        ASSERT_EQ (outcome, "completed");
    } else {
        ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
          << "reason=" << static_cast<int> (moved.value ().reason);
        EXPECT_EQ (session_journal_terminals (source), 0u);
    }

    const auto after = client.request (write_t{}).timeout (wait_budget).submit<held_t> ();
    ASSERT_TRUE (after);
    EXPECT_EQ (after.value ().node, target_rid);
    EXPECT_EQ (after.value ().state, state_text);
    (void) client.close ();
}

TEST (LocationStoreOnlyRelocation, MovesSessionBoundActorUsingLocationStore)
{
    move_session_bound_actor (false);
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
TEST (LocationStoreOnlyRelocation, ShutdownBeforeSessionSealFinishesAcceptedUnit)
{
    move_session_bound_actor (true);
}
#endif

TEST (LocationStoreOnlyRelocation, TargetRejectionAfterSessionSealRestoresSourceAndClearsTerminals)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto rejected = std::make_shared<std::atomic_bool> (false);
    auto target_restore = std::make_shared<restore_hook_t> ();
    target_restore->on_restore = [rejected] (std::stop_token) {
        rejected->store (true, std::memory_order_release);
        throw std::runtime_error ("target rejected restore");
    };
    host_t source, target, gateway;
    configure_location_only_server (source, source_rid, locations);
    ASSERT_TRUE (source.start ());
    configure_location_only_gateway (gateway, locations);
    ASSERT_TRUE (gateway.start ());
    ASSERT_TRUE (wait_peers (source, 1));
    ASSERT_TRUE (wait_peers (gateway, 1));

    auto client = open_client (gateway);
    ASSERT_TRUE (static_cast<bool> (client.connect ()));
    const auto before =
      client.request (write_t{state_text}).timeout (wait_budget).submit<held_t> ();
    ASSERT_TRUE (before);
    EXPECT_EQ (before.value ().node, source_rid);
    EXPECT_EQ (before.value ().state, state_text);

    configure_location_only_server (target, target_rid, locations, {}, target_restore);
    ASSERT_TRUE (target.start ());
    ASSERT_TRUE (wait_peers (source, 2));
    ASSERT_TRUE (wait_peers (gateway, 2));
    ASSERT_TRUE (wait_peers (target, 2));

    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    EXPECT_TRUE (rejected->load (std::memory_order_acquire));
    EXPECT_EQ (moved.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (source.app.runtime_state (), fw::framework_runtime_state_t::serving);
    EXPECT_EQ (session_journal_terminals (source), 0u);

    auto source_services = source.app.advanced ().services ().build_provider ();
    const auto still_on_source = source_services.get_required<fw::actor_client_t> ()
                                   .request (fw::actor_id_t (object_id), write_t{})
                                   .timeout (wait_budget)
                                   .async<held_t> ()
                                   .result ();
    ASSERT_TRUE (still_on_source);
    EXPECT_EQ (still_on_source.value ().node, source_rid);
    EXPECT_EQ (still_on_source.value ().state, state_text);
    (void) client.close ();
}

TEST (LocationStoreOnlyRelocation, TargetShutdownAfterSessionSealRestoresSourceAndClearsTerminals)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto restore_entered = std::make_shared<fw::task_completion_source_t<void>> ();
    auto target_restore = std::make_shared<restore_hook_t> ();
    target_restore->on_restore = [restore_entered] (std::stop_token cancellation) {
        restore_entered->complete (fw::result_t<void>::success ());
        const auto deadline = std::chrono::steady_clock::now () + wait_budget;
        while (!cancellation.stop_requested () && std::chrono::steady_clock::now () < deadline)
            std::this_thread::sleep_for (5ms);
        throw std::runtime_error ("target shutting down during restore");
    };
    host_t source, target, gateway;
    configure_location_only_server (source, source_rid, locations);
    ASSERT_TRUE (source.start ());
    configure_location_only_gateway (gateway, locations);
    ASSERT_TRUE (gateway.start ());
    ASSERT_TRUE (wait_peers (source, 1));
    ASSERT_TRUE (wait_peers (gateway, 1));

    auto client = open_client (gateway);
    ASSERT_TRUE (static_cast<bool> (client.connect ()));
    const auto before =
      client.request (write_t{state_text}).timeout (wait_budget).submit<held_t> ();
    ASSERT_TRUE (before);
    EXPECT_EQ (before.value ().node, source_rid);
    EXPECT_EQ (before.value ().state, state_text);

    configure_location_only_server (target, target_rid, locations, {}, target_restore);
    ASSERT_TRUE (target.start ());
    ASSERT_TRUE (wait_peers (source, 2));
    ASSERT_TRUE (wait_peers (gateway, 2));
    ASSERT_TRUE (wait_peers (target, 2));

    auto relocating = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    ASSERT_TRUE (observe ([&] { return restore_entered->task ().await_ready (); }));
    target.app.request_stop ();

    const auto moved = relocating.result ();
    ASSERT_TRUE (moved);
    EXPECT_EQ (moved.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (source.app.runtime_state (), fw::framework_runtime_state_t::serving);
    EXPECT_EQ (session_journal_terminals (source), 0u);

    auto source_services = source.app.advanced ().services ().build_provider ();
    const auto still_on_source = source_services.get_required<fw::actor_client_t> ()
                                   .request (fw::actor_id_t (object_id), write_t{})
                                   .timeout (wait_budget)
                                   .async<held_t> ()
                                   .result ();
    ASSERT_TRUE (still_on_source);
    EXPECT_EQ (still_on_source.value ().node, source_rid);
    EXPECT_EQ (still_on_source.value ().state, state_text);
    (void) client.close ();
}

fw::task_t<bool> record_abort_route (std::shared_ptr<std::vector<std::string>> attempted,
                                     bool fail_first,
                                     bool throw_first,
                                     const zlink::routing_id_t &,
                                     const fw::runtime::protocol::session_relocation_route_t &route)
{
    const bool first = attempted->empty ();
    attempted->push_back (route.actor.actor_id);
    if (first && throw_first)
        throw std::runtime_error ("abort send threw");
    co_return !(first && fail_first);
}

auto seed_checkpoint (fw::runtime::host::public_host_runtime_t &native,
                      const std::string &actor_id,
                      std::uint64_t reloc_low,
                      const zlink::routing_id_t &owner_rid)
{
    const auto status = native.status ();
    const fw::runtime::protocol::relocation_id_t relocation{71, reloc_low};
    const fw::runtime::protocol::relocation_coordinator_fence_t coordinator{
      "source-owner", 7, status.routing_id ().to_bytes (), status.lifecycle_generation (),
      "store-v1"};
    const fw::runtime::protocol::actor_route_fence_t actor_fence{
      actor_id, 1, status.routing_id ().to_bytes (), status.lifecycle_generation (), 2, 7};
    const auto session_rid = zlink::routing_id_t::from ("session-" + actor_id);
    const fw::runtime::protocol::session_relocation_seal_t seal{
      relocation,
      coordinator,
      fw::runtime::protocol::pb::RELOCATION_ROLE_SOURCE,
      actor_fence,
      owner_rid.to_bytes (),
      1,
      "session-owner",
      19,
      session_rid.to_bytes (),
      1,
      zlink::routing_id_t::from (target_rid).to_bytes (),
      1};
    const fw::runtime::protocol::session_relocation_sealed_t sealed{
      relocation,  coordinator,
      actor_fence, owner_rid.to_bytes (),
      1,           "session-owner",
      19,          session_rid.to_bytes (),
      1,           fw::runtime::protocol::pb::SESSION_SEAL_RESULT_SEALED};
    const fw::runtime::host::session_relocation_seal_result_t result{sealed};
    fw::runtime::host::public_host_runtime_test_access_t::seed_session_journal_terminal (
      native, seal, result);
    const fw::runtime::stateful::object_ref_t source_ref{
      fw::runtime::stateful::object_kind_t::actor, actor_id, 1, 2, mesh_name, source_rid};
    const fw::detail::bound_session_relocation_route_t route{
      owner_rid, 1, {"session-owner", 19}, session_rid, 1};
    return fw::detail::mesh_node_runtime_session_relocation_test_access_t::make_checkpoint (
      source_ref, route, result);
}

TEST (LocationStoreOnlyRelocation,
      MultiSessionAbortContinuesAndClearsTerminalsWhenFirstSendReturnsFalse)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t source;
    configure_location_only_server (source, source_rid, locations);
    ASSERT_TRUE (source.start ());

    const auto mesh =
      fw::detail::mesh_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    const auto spot_runtime =
      fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (mesh);
    ASSERT_TRUE (spot_runtime);
    const auto native = spot_runtime->native_node ();
    ASSERT_TRUE (native);
    const auto owner_rid = native->status ().routing_id ();

    const auto first = seed_checkpoint (*native, "actor-1", 101, owner_rid);
    const auto second = seed_checkpoint (*native, "actor-2", 102, owner_rid);
    ASSERT_EQ (session_journal_terminals (source), 2u);

    auto attempted = std::make_shared<std::vector<std::string>> ();
    const bool recovery_required = fw::detail::mesh_node_runtime_session_relocation_test_access_t::
      abort_relocation_session_routes_with (
        *mesh, native, {first, second},
        [attempted] (const zlink::routing_id_t &owner,
                     const fw::runtime::protocol::session_relocation_route_t &route) {
            return record_abort_route (attempted, true, false, owner, route);
        });

    EXPECT_TRUE (recovery_required);
    EXPECT_EQ (*attempted, (std::vector<std::string>{"actor-1", "actor-2"}));
    EXPECT_EQ (session_journal_terminals (source), 0u);
}

TEST (LocationStoreOnlyRelocation, MultiSessionAbortContinuesAndClearsTerminalsWhenFirstSendThrows)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t source;
    configure_location_only_server (source, source_rid, locations);
    ASSERT_TRUE (source.start ());

    const auto mesh =
      fw::detail::mesh_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    const auto spot_runtime =
      fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (mesh);
    ASSERT_TRUE (spot_runtime);
    const auto native = spot_runtime->native_node ();
    ASSERT_TRUE (native);
    const auto owner_rid = native->status ().routing_id ();

    const auto first = seed_checkpoint (*native, "actor-1", 201, owner_rid);
    const auto second = seed_checkpoint (*native, "actor-2", 202, owner_rid);
    ASSERT_EQ (session_journal_terminals (source), 2u);

    auto attempted = std::make_shared<std::vector<std::string>> ();
    const bool recovery_required = fw::detail::mesh_node_runtime_session_relocation_test_access_t::
      abort_relocation_session_routes_with (
        *mesh, native, {first, second},
        [attempted] (const zlink::routing_id_t &owner,
                     const fw::runtime::protocol::session_relocation_route_t &route) {
            return record_abort_route (attempted, false, true, owner, route);
        });

    EXPECT_TRUE (recovery_required);
    EXPECT_EQ (*attempted, (std::vector<std::string>{"actor-1", "actor-2"}));
    EXPECT_EQ (session_journal_terminals (source), 0u);
}

TEST (LocationStoreOnlyRelocation, RouteSessionRemoteClearsAbortTerminalWhenSendFailsOrThrows)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t source;
    configure_location_only_server (source, source_rid, locations);
    ASSERT_TRUE (source.start ());

    const auto mesh =
      fw::detail::mesh_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    const auto spot_runtime =
      fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (mesh);
    ASSERT_TRUE (spot_runtime);
    const auto native = spot_runtime->native_node ();
    ASSERT_TRUE (native);
    const auto owner_rid = native->status ().routing_id ();

    const auto first = seed_checkpoint (*native, "actor-1", 301, owner_rid);
    const auto second = seed_checkpoint (*native, "actor-2", 302, owner_rid);
    ASSERT_EQ (session_journal_terminals (source), 2u);

    const auto abort_first =
      fw::detail::mesh_node_runtime_session_relocation_test_access_t::make_abort_route (*mesh,
                                                                                        first);
    EXPECT_FALSE (
      native
        ->route_session_remote (zlink::routing_id_t::from ("missing-session-owner"), abort_first)
        .result ()
        .value ());
    EXPECT_EQ (session_journal_terminals (source), 1u);

    auto abort_second =
      fw::detail::mesh_node_runtime_session_relocation_test_access_t::make_abort_route (*mesh,
                                                                                        second);
    abort_second.sender_role = fw::runtime::protocol::pb::RELOCATION_ROLE_TARGET;
    EXPECT_THROW ((void) native->route_session_remote (owner_rid, abort_second).result ().value (),
                  std::exception);
    EXPECT_EQ (session_journal_terminals (source), 0u);
}

struct close_gate_t
{
    std::promise<void> begin_entered;
    std::future<void> begin_entered_future = begin_entered.get_future ();
    std::promise<void> release_begin;
    std::shared_future<void> release_begin_future = release_begin.get_future ().share ();
    std::promise<fw::result_t<bool>> close_done;
    std::future<fw::result_t<bool>> close_done_future = close_done.get_future ();
    std::atomic_bool entered_set{false};
    std::atomic_bool released{false};
    std::atomic_bool done_set{false};

    void mark_entered ()
    {
        if (!entered_set.exchange (true))
            begin_entered.set_value ();
    }

    void release ()
    {
        if (!released.exchange (true))
            release_begin.set_value ();
    }

    void complete (fw::result_t<bool> result)
    {
        if (!done_set.exchange (true))
            close_done.set_value (std::move (result));
    }
};

struct close_gate_guard_t
{
    std::shared_ptr<close_gate_t> gate;
    ~close_gate_guard_t ()
    {
        if (gate)
            gate->release ();
    }
};

TEST (LocationStoreOnlyRelocation,
      RelocationMarksSourceSpotInactiveBeforeRelocationOutCloseReserves)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    host_t source;
    host_t target;
    configure_location_only_server (source, source_rid, locations);
    ASSERT_TRUE (source.start ());

    auto source_services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (source_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (object_id), room_type)
                   .async ()
                   .result ());
    ASSERT_EQ (source_services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->placement.active_spot_count,
               1u);

    const auto spot_runtime =
      fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (spot_runtime);
    const auto source_context =
      fw::detail::spot_node_runtime_test_access_t::find_spot_context (*spot_runtime, object_id);
    ASSERT_TRUE (source_context);
    ASSERT_TRUE (source_context->serial_queue);

    struct hold_gate_t
    {
        std::mutex mutex;
        std::promise<void> entered;
        std::future<void> entered_future = entered.get_future ();
        std::shared_ptr<fw::task_completion_source_t<void>> release =
          std::make_shared<fw::task_completion_source_t<void>> ();
        std::shared_ptr<fw::detail::deferred_barrier_t> barrier;
        std::shared_ptr<fw::task_t<void>> running;
        std::atomic_bool entered_set{false};
        std::atomic_bool released{false};
        std::atomic_bool installed{false};

        void mark_entered ()
        {
            if (!entered_set.exchange (true))
                entered.set_value ();
        }

        void complete_release ()
        {
            if (!released.exchange (true))
                release->complete (fw::result_t<void>::success ());
        }

        void release_barrier (bool cancel_if_pending)
        {
            std::shared_ptr<fw::detail::deferred_barrier_t> held;
            {
                std::lock_guard lock (mutex);
                held = std::move (barrier);
            }
            if (!held)
                return;
            if (cancel_if_pending)
                held->cancel ();
            else
                (void) held->activate ([] {});
        }
    };
    struct hold_gate_guard_t
    {
        std::shared_ptr<hold_gate_t> gate;
        ~hold_gate_guard_t ()
        {
            if (gate) {
                gate->complete_release ();
                gate->release_barrier (true);
            }
        }
    };

    auto hold = std::make_shared<hold_gate_t> ();
    hold_gate_guard_t hold_guard{hold};

    configure_location_only_server (
      target, target_rid, locations, {}, {}, [source_context, hold] () {
          if (hold->installed.exchange (true))
              return;
          const auto reserved =
            source_context->serial_queue->reserve_barrier_next ("hold-before-relocation-out-close");
          if (!reserved)
              return;
          const auto barrier = reserved.value ();
          {
              std::lock_guard lock (hold->mutex);
              hold->barrier = barrier;
              hold->running = std::make_shared<fw::task_t<void>> (barrier->run ([hold] {
                  hold->mark_entered ();
                  return hold->release->task ();
              }));
          }
      });
    ASSERT_TRUE (target.start ());
    ASSERT_TRUE (wait_peers (source, 1));
    ASSERT_TRUE (wait_peers (target, 1));

    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);
    ASSERT_TRUE (hold->installed.load ());
    ASSERT_EQ (hold->entered_future.wait_for (wait_budget), std::future_status::ready);

    // Relocation completed while the relocation_out Close is still blocked ahead of
    // reserve_close_core; monitoring must already report 0 active spots on source.
    EXPECT_EQ (source_services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->placement.active_spot_count,
               0u);

    hold->complete_release ();
    std::shared_ptr<fw::task_t<void>> running;
    {
        std::lock_guard lock (hold->mutex);
        running = hold->running;
    }
    if (running)
        ASSERT_TRUE (running->result ());
    hold->release_barrier (false);
}

TEST (LocationStoreOnlyRelocation,
      RelocationOutSpotActiveCountIsZeroBeforeCloseFinishesAndStaysZeroOnFailure)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto joins = std::make_shared<join_signal_t> ();
    host_t source;
    configure_location_only_server (source, source_rid, locations, joins);
    ASSERT_TRUE (source.start ());

    auto source_services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (source_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (object_id), room_type)
                   .async ()
                   .result ());
    ASSERT_EQ (source_services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->placement.active_spot_count,
               1u);

    const auto spot_runtime =
      fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (spot_runtime);
    const auto context =
      fw::detail::spot_node_runtime_test_access_t::find_spot_context (*spot_runtime, object_id);
    ASSERT_TRUE (context);

    auto gate = std::make_shared<close_gate_t> ();
    close_gate_guard_t guard{gate};

    context->request_close (
      [gate] () -> fw::task_t<fw::runtime::host::spot_close_commit_t> {
          gate->mark_entered ();
          gate->release_begin_future.wait ();
          return fw::task_t<fw::runtime::host::spot_close_commit_t> (
            fw::result_t<fw::runtime::host::spot_close_commit_t>::failure (
              fw::framework_error_kind_t::unavailable, "simulated relocation_out close failure"));
      },
      [gate] (fw::result_t<bool> result) { gate->complete (std::move (result)); },
      fw::spot_close_reason_t::relocation_out);

    ASSERT_EQ (gate->begin_entered_future.wait_for (wait_budget), std::future_status::ready);

    // Before closed = reason or OnClosing(RelocationOut) runs, monitoring active_spot_count must be 0.
    EXPECT_EQ (source_services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->placement.active_spot_count,
               0u);

    // Failing the relocation_out close clears close_reservation (spot_runtime.cpp:1629),
    // yet active_spot_count must remain 0.
    gate->release ();
    ASSERT_EQ (gate->close_done_future.wait_for (wait_budget), std::future_status::ready);
    EXPECT_FALSE (gate->close_done_future.get ());
    EXPECT_EQ (source_services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->placement.active_spot_count,
               0u);
}

TEST (LocationStoreOnlyRelocation, ShutdownDoesNotSucceedWhileRelocationOutSpotRemainsUnclosed)
{
    auto locations = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto joins = std::make_shared<join_signal_t> ();
    host_t source;
    configure_location_only_server (source, source_rid, locations, joins);
    ASSERT_TRUE (source.start ());

    auto source_services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (source_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (object_id), room_type)
                   .async ()
                   .result ());

    auto spot_runtime =
      fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (spot_runtime);
    const auto context =
      fw::detail::spot_node_runtime_test_access_t::find_spot_context (*spot_runtime, object_id);
    ASSERT_TRUE (context);

    auto gate = std::make_shared<close_gate_t> ();
    close_gate_guard_t guard{gate};

    context->request_close (
      [gate] () -> fw::task_t<fw::runtime::host::spot_close_commit_t> {
          gate->mark_entered ();
          gate->release_begin_future.wait ();
          return fw::task_t<fw::runtime::host::spot_close_commit_t> (
            fw::result_t<fw::runtime::host::spot_close_commit_t>::failure (
              fw::framework_error_kind_t::unavailable, "simulated relocation_out close failure"));
      },
      [gate] (fw::result_t<bool> result) { gate->complete (std::move (result)); },
      fw::spot_close_reason_t::relocation_out);

    ASSERT_EQ (gate->begin_entered_future.wait_for (wait_budget), std::future_status::ready);

    // Monitoring count is 0 as soon as relocation_out begins, while shutdown still sees 1 remaining Spot.
    EXPECT_EQ (spot_runtime->active_user_spot_count (), 0u);
    EXPECT_EQ (spot_runtime->remaining_user_spot_count (), 1u);

    std::stop_source stop_source;
    const auto now_steady = std::chrono::steady_clock::now ();
    const auto now_sys = std::chrono::system_clock::now ();
    auto wait_shutdown = spot_runtime->begin_close_all_spots (
      now_steady + wait_budget, now_sys + wait_budget, stop_source, {});

    gate->release ();
    ASSERT_EQ (gate->close_done_future.wait_for (wait_budget), std::future_status::ready);
    EXPECT_FALSE (gate->close_done_future.get ());

    // Even though active_user_spot_count is 0, the Spot failed to close and remains unclosed,
    // so remaining_user_spot_count is still 1 and shutdown must not report success.
    EXPECT_FALSE (wait_shutdown ());
    EXPECT_EQ (spot_runtime->active_user_spot_count (), 0u);
    EXPECT_EQ (spot_runtime->remaining_user_spot_count (), 1u);

    // A subsequent host_shutdown close with a fresh deadline closes the remaining Spot and succeeds.
    const auto retry_steady = std::chrono::steady_clock::now ();
    const auto retry_sys = std::chrono::system_clock::now ();
    EXPECT_TRUE (spot_runtime->close_all_spots (retry_steady + wait_budget, retry_sys + wait_budget,
                                                stop_source, {}));
    EXPECT_EQ (spot_runtime->remaining_user_spot_count (), 0u);
}
} // namespace
