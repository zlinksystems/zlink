#include "parts.hpp"
#include <zlink/locations/etcd.hpp>
#include <cstdlib>

namespace
{
std::string env (const char *name, const char *fallback = nullptr)
{
    const auto *value = std::getenv (name);
    if (value && *value)
        return value;
    if (fallback)
        return fallback;
    throw std::invalid_argument (std::string (name) + " is required.");
}

auto shared_store ()
{
    namespace fx = zlink::framework;
    return std::make_shared<fx::etcd::etcd_location_store_t> (fx::etcd::etcd_location_options_t{
      .endpoints = {env ("ETCD_ENDPOINT", "http://127.0.0.1:2379")}, .key_namespace = "zlink"});
}
}

int main (int argc, char **argv)
{
    try {
        if (argc > 2)
            throw std::invalid_argument ("Usage: my-game-server [single|session|room|api]");
        const std::string layout = argc == 2 ? argv[1] : "single";
        const auto bind = env ("STREAM_BIND", "ws://0.0.0.0:7000");
        auto app = MyGame::fx::app_t::create ();
        MyGame::Startup startup{layout, {}, {}, {}};
        MyGame::Parts game{MyGame::configure_host (app), startup};
        if (layout == "single") {
            game.use_store (std::make_shared<MyGame::fx::in_memory_location_store_t> (), "in-memory");
            game.rooms ("127.0.0.1", 0);
            game.api ("127.0.0.1", 0);
            game.api_calls ();
            game.players (bind);
        } else if (layout == "session") {
            game.use_store (shared_store (), "etcd");
            game.room_calls (env ("HOST_IP"), 7102);
            game.api_calls ();
            game.players (bind);
        } else if (layout == "room") {
            game.use_store (shared_store (), "etcd");
            game.rooms (env ("HOST_IP"), 7101);
            game.api_calls ();
        } else if (layout == "api") {
            game.use_store (shared_store (), "etcd");
            game.api (env ("HOST_IP"), 7201);
        } else {
            throw std::invalid_argument ("Unknown layout: " + layout + ". Expected: single, session, room, api.");
        }
        return MyGame::run_host (app, startup, 1, argv);
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << std::endl;
        return 1;
    }
}
