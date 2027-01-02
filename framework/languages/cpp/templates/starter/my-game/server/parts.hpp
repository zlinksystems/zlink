#pragma once
#include "session/session.hpp"
#include "shared/hosting.hpp"
#include <zlink/json.hpp>

namespace MyGame
{
struct PingRequest
{
    static constexpr auto packet_name = "PingRequest";
    std::string message;
};
struct PingResponse
{
    static constexpr auto packet_name = "PingResponse";
    std::string message;
};
struct PingHandler
{
    using request_type = PingRequest;
    using reply_type = PingResponse;
    fx::task_t<PingResponse> handle (const PingRequest &request)
    {
        co_return PingResponse{request.message};
    }
};
}

namespace zlink::json
{
template <> struct dto_traits<::MyGame::PingRequest>
{
    static constexpr auto fields = std::tuple{field ("message", &::MyGame::PingRequest::message)};
};
template <> struct dto_traits<::MyGame::PingResponse>
{
    static constexpr auto fields = std::tuple{field ("message", &::MyGame::PingResponse::message)};
};
}

namespace MyGame
{
struct Parts
{
    fx::zlink_framework_options_t &options;
    Startup &startup;

    void use_store (std::shared_ptr<fx::location_store_t> store, const char *kind)
    {
        startup.store = kind;
        options.add_location_store (std::move (store));
    }

    void rooms (const std::string &host, int port)
    {
        startup.add_role ("rooms");
        mesh (host, port).objects ().server ();
    }

    void room_calls (const std::string &host, int port)
    {
        startup.add_role ("room-calls");
        mesh (host, port).objects ().client ();
    }

    void players (const std::string &bind)
    {
        startup.add_role ("players");
        startup.listeners.emplace_back (fx::listener_kind_t::stream, Names::stream);
        options.add_stream_node (Names::stream).bind (bind).register_session<Session> ();
    }

    void api (const std::string &host, std::uint16_t port)
    {
        startup.add_role ("api");
        startup.listeners.emplace_back (fx::listener_kind_t::client_server, Names::api);
        options.services ().add_scoped<PingHandler> ();
        options.add_client_server_channel (Names::api)
          .server ()
          .listen (port)
          .set_bind_host (host)
          .set_advertise_host (host)
          .add_request_handler<PingHandler, PingRequest, PingResponse> ();
    }

    void api_calls ()
    {
        startup.add_role ("api-calls");
        options.add_client_server_channel (Names::api).client ();
    }

  private:
    fx::mesh_node_builder_t mesh (const std::string &host, int port)
    {
        startup.listeners.emplace_back (fx::listener_kind_t::route_mesh, Names::mesh);
        auto builder = options.add_route_mesh (Names::mesh);
        builder.set_automatic_routing_id_prefix (startup.layout)
          .listen ("tcp://" + host + ":" + std::to_string (port));
        return builder;
    }
};
}
