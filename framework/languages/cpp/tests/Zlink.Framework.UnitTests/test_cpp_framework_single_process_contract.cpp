/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>
#include "../support/host_readiness.hpp"
#include <atomic>
#include <future>
#include <iostream>
#include <thread>

namespace fw = zlink::framework;
namespace client = zlink::stream_connector;
using namespace std::chrono_literals;
struct Connect
{
    static constexpr const char *packet_name = "Connect";
    std::string value;
};
template <> struct zlink::json::dto_traits<Connect>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &Connect::value)};
};
struct JoinRoom
{
    static constexpr const char *packet_name = "JoinRoom";
    std::string value;
};
template <> struct zlink::json::dto_traits<JoinRoom>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &JoinRoom::value)};
};
struct FetchProfile
{
    static constexpr const char *packet_name = "FetchProfile";
    std::string value;
};
template <> struct zlink::json::dto_traits<FetchProfile>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &FetchProfile::value)};
};
struct LeaveRoom
{
    static constexpr const char *packet_name = "LeaveRoom";
    std::string value;
};
template <> struct zlink::json::dto_traits<LeaveRoom>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &LeaveRoom::value)};
};
struct ProfileApi
{
    static constexpr const char *packet_name = "ProfileApi";
    std::string value;
};
template <> struct zlink::json::dto_traits<ProfileApi>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &ProfileApi::value)};
};
struct Reply
{
    static constexpr const char *packet_name = "Reply";
    std::string value;
};
template <> struct zlink::json::dto_traits<Reply>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &Reply::value)};
};
struct Joined
{
    static constexpr const char *packet_name = "Joined";
    std::string value;
};
template <> struct zlink::json::dto_traits<Joined>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &Joined::value)};
};
struct Left
{
    static constexpr const char *packet_name = "Left";
    std::string value;
};
template <> struct zlink::json::dto_traits<Left>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &Left::value)};
};

namespace
{
struct Lifecycle
{
    std::promise<void> room_left;
    std::promise<void> actor_disconnected;
    std::promise<void> session_disconnected;
};

struct ProfileHandler
{
    using request_type = ProfileApi;
    using reply_type = Reply;
    Reply handle (const ProfileApi &request) { return Reply{"hello:" + request.value}; }
};

void require (bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error (message);
}
class Player final : public fw::actor_t
{
    fw::actor_context_t _context;

  public:
    explicit Player (fw::actor_context_t context) : _context (std::move (context)) {}
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }

    std::string previous_room;
};
class Factory final : public fw::actor_factory_t<Player>
{
  public:
    fw::task_t<std::shared_ptr<Player>> create (fw::actor_context_t context,
                                                std::stop_token) override
    {
        co_return std::make_shared<Player> (std::move (context));
    }
};

class Entry final : public fw::entry_spot_t<Player>
{
    fw::entry_spot_context_t _context;
    Lifecycle &events;

  public:
    Entry (fw::entry_spot_context_t context, Lifecycle &state) :
        _context (std::move (context)), events (state)
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override { _context.handlers ().add_actor_request<&Entry::join> (); }
    fw::task_t<Reply> join (Player &player, fw::message_context_t &, const JoinRoom &request)
    {
        co_await _context.manager ()
          .get_or_create (fw::spot_id_t (request.value), "room")
          .in_mesh ("game")
          .async ();
        player.context ().join_spot (fw::spot_id_t (request.value)).defer ();
        co_return Reply{request.value};
    }
    fw::task_t<void> on_actor_joined (Player &player) override
    {
        if (!player.previous_room.empty ())
            co_await player.context ().bound_session ().send (Left{player.previous_room}).async ();
    }
    fw::task_t<void> on_leave_actor (Player &) override { co_return; }
    fw::task_t<void> on_disconnect_actor (Player &) override
    {
        events.actor_disconnected.set_value ();
        co_return;
    }
};

class Room final : public fw::spot_t<Player>
{
    fw::spot_context_t _context;
    Lifecycle &events;
    int members = 0;

  public:
    Room (fw::spot_context_t context, Lifecycle &state) :
        _context (std::move (context)), events (state)
    {
    }
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_request<&Room::fetch> ();
        _context.handlers ().add_actor_request<&Room::leave> ();
    }
    fw::task_t<Reply> fetch (Player &, fw::message_context_t &, const FetchProfile &request)
    {
        auto api = _context.outbound ();
        ProfileApi query{request.value + "@" + std::string (_context.spot_id ())};
        co_return co_await api.request_to_channel ("api", query).async<Reply> ();
    }
    fw::task_t<Reply> leave (Player &player, fw::message_context_t &, const LeaveRoom &request)
    {
        player.previous_room = _context.spot_id ();
        player.context ().join_entry_spot ().defer ();
        co_return Reply{request.value};
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (Player &player) override
    {
        ++members;
        Joined notice{std::string (_context.spot_id ()) + ":" + std::to_string (members)};
        co_await player.context ().bound_session ().send (notice).async ();
    }
    fw::task_t<void> on_leave_actor (Player &) override
    {
        if (--members == 0)
            events.room_left.set_value ();
        co_return;
    }
    fw::task_t<void> on_disconnect_actor (Player &) override { co_return; }
};

class Session final : public fw::packet_stream_session_t
{
    fw::actor_manager_t &actors;
    Lifecycle &events;

  public:
    Session (fw::actor_manager_t &manager, Lifecycle &state) : actors (manager), events (state) {}
    fw::task_t<void> on_connected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_disconnected (fw::stream_t &) override
    {
        events.session_disconnected.set_value ();
        co_return;
    }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }
    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &dispatch,
                                const fw::message_t &payload) override
    {
        if (dispatch.packet_name == Connect::packet_name) {
            const auto request = payload.decode<Connect> ();
            const auto created =
              co_await actors.get_or_create (fw::actor_id_t (request.value), "player")
                .in_mesh ("game")
                .async ();
            const auto ref = std::visit (
              [] (const auto &result) -> fw::actor_ref_t {
                  if constexpr (requires { result.actor; })
                      return result.actor;
                  else
                      throw std::runtime_error ("player creation failed");
              },
              created);
            co_await stream.actors ().bind (ref).async ();

            const auto reply = fw::message_t::from (Reply{request.value});
            co_await stream.reply_packet (reply).async ();
            co_return;
        }
        require (dispatch.actor && dispatch.can_reply, "expected a bound actor request");
        const auto reply =
          co_await dispatch.actor->relay_request (std::string (dispatch.packet_name), payload)
            .async ();
        co_await stream.reply_packet (reply).async ();
    }
};
class Observer final : public fw::hosted_service_t
{
  public:
    std::promise<void> started;
    fw::service_provider_t *services = nullptr;
    fw::framework_runtime_t *runtime = nullptr;
    fw::task_t<void> start (fw::service_provider_t &services) override
    {
        runtime = &services.get_required<fw::framework_runtime_t> ();
        this->services = &services;
        started.set_value ();
        co_return;
    }
    void stop () noexcept override {}
};
struct Host
{
    fw::app_t app = fw::app_t::create ();
    Observer *observer;
    std::thread thread;

    Host ()
    {
        auto service = std::make_unique<Observer> ();
        observer = service.get ();
        auto started = observer->started.get_future ();
        app.add_hosted_service (std::move (service));
        app.advanced ().services ().add_singleton<Lifecycle> ();
        app.advanced ().services ().add_factory<Session> (
          [] (fw::service_provider_t &provider) {
              return std::make_unique<Session> (provider.get_required<fw::actor_manager_t> (),
                                                provider.get_required<Lifecycle> ());
          },
          fw::service_lifetime_t::scoped);
        auto &options = app.add_zlink_framework ();
        options.add_location_store (std::make_shared<fw::in_memory_location_store_t> ());
        auto mesh = options.add_route_mesh ("game").listen ("tcp://127.0.0.1:0");
        mesh.objects ()
          .server ()
          .add_entry_spot<Entry, Lifecycle> ()
          .add_actor_factory<Player, Factory> ("player")
          .disable_relocation ();
        mesh.objects ().server ().add_spot_factory<Room, Lifecycle> ("room").disable_relocation ();
        options.handlers ().group ("profiles").add<ProfileHandler> ();
        auto api = options.add_client_server_channel ("api");
        api.server ().listen ().set_weight (100).add_handler_group ("profiles");
        api.client ();
        options.add_stream_node ("players")
          .bind ("tcp://127.0.0.1:0")
          .enable_actor_dispatch ()
          .register_session<Session> ();
        thread = std::thread ([this] {
            char name[] = "single-process-contract";
            char *args[] = {name, nullptr};
            app.run (1, args);
        });
        if (started.wait_for (10s) != std::future_status::ready) {
            app.stop ();
            thread.join ();
            throw std::runtime_error ("host startup deadline");
        }
        try {
            fw::test::wait_for_serving (*observer->services);
        }
        catch (...) {
            app.stop ();
            thread.join ();
            throw;
        }
    }
    ~Host ()
    {
        app.stop ();
        if (thread.joinable ())
            thread.join ();
    }
};

template <typename T> T receive (std::future<T> future, const char *stage)
{
    require (future.wait_for (10s) == std::future_status::ready, stage);
    return future.get ();
}
}

int main (int, char **)
{
    try {
        fw::completion_owner_t completion;
        Host host;
        auto &events = host.observer->services->get_required<Lifecycle> ();
        auto &api = host.observer->services->get_required<fw::client_server_runtime_t> ();
        const auto deadline = std::chrono::steady_clock::now () + 10s;
        while (!api.is_ready ("api")) {
            require (std::chrono::steady_clock::now () < deadline, "API readiness");
            std::this_thread::yield ();
        }
        client::connector_options_t options;
        options.endpoint =
          host.observer->runtime->listener_status (fw::listener_kind_t::stream, "players").endpoint;
        options.dispatch_mode = client::dispatch_mode_t::immediate;
        options.reconnect.enabled = false;
        auto connector = client::connector_factory_t::create (options);
        std::promise<std::shared_ptr<client::actor_t>> bound;
        auto binding =
          connector.on_actor_bound ([&] (const auto &actor) { bound.set_value (actor); });
        require (static_cast<bool> (connector.connect ()), "connect");
        auto connected = connector.request (Connect{"player-1"}).timeout (10s).submit<Reply> ();
        require (connected && connected.value ().value == "player-1", "connect reply");
        auto actor = receive (bound.get_future (), "actor binding");
        std::promise<std::string> joined, left;
        auto join_notice = actor->on<Joined> (
          [&] (const auto &message) { joined.set_value (message.payload.value); });
        auto leave_notice =
          actor->on<Left> ([&] (const auto &message) { left.set_value (message.payload.value); });
        auto join = actor->request (JoinRoom{"room-1"}).timeout (10s).submit<Reply> ();
        require (join && join.value ().value == "room-1", "join reply");
        require (receive (joined.get_future (), "join notice") == "room-1:1", "room membership");
        auto profile = actor->request (FetchProfile{"player-1"}).timeout (10s).submit<Reply> ();
        require (profile && profile.value ().value == "hello:player-1@room-1", "profile API");
        auto leave = actor->request (LeaveRoom{"room-1"}).timeout (10s).submit<Reply> ();
        require (leave && leave.value ().value == "room-1", "leave reply");
        require (receive (left.get_future (), "leave notice") == "room-1", "returned to entry");
        receive (events.room_left.get_future (), "room empty");
        (void) connector.close ();
        receive (events.actor_disconnected.get_future (), "actor disconnected");
        receive (events.session_disconnected.get_future (), "session disconnected");
        return 0;
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << std::endl;
        return 1;
    }
}
