#include "match/spots.hpp"
#include "session/session.hpp"
#include "server/shared/hosting.hpp"
int main (int argc, char **argv)
{
    try {
        if (argc > 2)
            throw std::invalid_argument ("Usage: my-game-server [single|session|match]");
        const std::string layout = argc == 2 ? argv[1] : "single";
        if (layout != "single" && layout != "session" && layout != "match")
            throw std::invalid_argument ("Unknown layout: " + layout);
        const auto config = MyGame::NodeConfig::load (layout);
        auto app = MyGame::fx::app_t::create ();
        auto &options = MyGame::configure_host (app, config);
        auto mesh = options.add_route_mesh (MyGame::Names::mesh);
        mesh.set_automatic_routing_id_prefix (config.Id).listen (config.MeshEndpoint);
        if (config.StreamEndpoint) {
            options.add_stream_node (MyGame::Names::stream)
              .bind (*config.StreamEndpoint)
              .register_session<MyGame::Session> ();
        }
        if (layout == "session") {
            mesh.objects ().client ();
        } else {
            auto objects = mesh.objects ().server ();
            objects.add_entry_spot<MyGame::Entry> ();
            mesh.add_actor_factory<MyGame::Player, MyGame::PlayerFactory> (
              MyGame::Names::player, std::make_shared<MyGame::PlayerFactory> (),
              [] (auto &factory) {
                  factory.template preserve_state_with<MyGame::PlayerRelocation> ();
              });
            objects
              .add_spot_factory<MyGame::Matchmaking, MyGame::fx::spot_manager_t,
                                MyGame::fx::actor_client_t> (MyGame::Names::matchmaking)
              .set_execution_mode (MyGame::fx::user_spot_execution_mode_t::spot_wide)
              .preserve_state_with<MyGame::MatchmakingRelocation> ();
            objects
              .add_spot_factory<MyGame::Room, const MyGame::NodeConfig,
                                MyGame::fx::actor_client_t> (MyGame::Names::room)
              .set_stable_type_limit (config.RoomCapacity)
              .set_execution_mode (MyGame::fx::user_spot_execution_mode_t::spot_wide)
              .preserve_state_with<MyGame::RoomRelocation> ();
        }
        return MyGame::run_host (app, config, layout != "session", 1, argv);
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << std::endl;
        return 1;
    }
}
