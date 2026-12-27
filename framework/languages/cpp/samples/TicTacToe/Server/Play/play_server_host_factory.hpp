/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include "../Configuration/sample_configuration.hpp"
#include "../Configuration/sample_names.hpp"
#include "../Configuration/sample_topology.hpp"
#include "../../Shared/Contracts/messages.hpp"
#include "../host_support.hpp"
#include "../sample_log_dir.hpp"
#include "Infrastructure/ZLink/Sessions/play_session.hpp"
#include "Infrastructure/ZLink/Actors/player_actor_relocation_adapter.hpp"
#include "Infrastructure/ZLink/Spots/EntrySpot/tictactoe_entry_spot.hpp"
#include "Infrastructure/ZLink/Spots/TicTacToeGameSpot/tictactoe_game_spot.hpp"

#include <zlink/locations/etcd.hpp>

#include <memory>
#include <optional>
#include <string>

namespace zlink::samples::tictactoe
{

using namespace framework;

class play_server_host_factory_t
{
  public:
    static app_t build (const sample_topology_t &topology)
    {
        auto app = app_t::create ();
        configure (app, topology);
        return app;
    }

    static app_t &configure (app_t &app, const sample_topology_t &topology)
    {
        app.logging ().use_file (flow_log_path (topology.log_dir, "play-" + topology.play_node));
        auto &options = app.add_zlink_framework ();
        // --8<-- [start:doc-monitoring-flow]
        options.configure_dispatch ().message_flow (message_flow_log_mode_t::normal);
        // --8<-- [end:doc-monitoring-flow]
        options.services ().add_singleton<sample_topology_t> (
          std::make_unique<sample_topology_t> (topology));
        options.services ().add_scoped<authenticate_play_session_handler_t, channel_client_t> ();
        options.add_location_store (
          std::make_shared<zlink::framework::etcd::etcd_location_store_t> (
            zlink::framework::etcd::etcd_location_options_t{
              .endpoints = {topology.location_endpoint},
              .key_namespace = topology.location_namespace}));
        // --8<-- [start:doc-ttt-play-register]
        /* 수동 endpoint scale-out(공통 sample spec §6/§18): API 두 노드를 직접 연결한다. */
        auto api_peers = options.add_client_server_channel (sample_names_t::api_channel);
        auto api_client = api_peers.client ();
        for (const auto &endpoint : topology.all_api_endpoints ()) {
            api_client.connect (endpoint);
        }
        auto game_spot = options.add_route_mesh (sample_names_t::game_spot_node);
        game_spot.set_routing_id (zlink::routing_id_t::from (
          topology.play_node == "b" ? sample_names_t::play_b_rid : sample_names_t::play_a_rid));
        if (topology.play_node == "a") {
            game_spot.peer_connections ().connect (
              zlink::routing_id_t::from (sample_names_t::play_b_rid),
              topology.play_b_route_endpoint);
        }
        game_spot.listen (topology.selected_play_route_endpoint ());
        game_spot.channel (sample_names_t::game_spot_node).server ();
        game_spot.objects ()
          .server ()
          .add_entry_spot<tictactoe_entry_spot_t> ()
          .add_spot_factory<tictactoe_game_spot_t> (sample_names_t::match_spot)
          .disable_relocation ()
          .add_actor_factory<player_actor_t, player_actor_factory_t> (sample_names_t::actor_type)
          .preserve_state_with<player_actor_relocation_adapter_t> ();
        options.add_stream_node (sample_names_t::stream_name)
          .bind (topology.selected_stream_endpoint ())
          .enable_actor_dispatch ()
          .register_session<play_session_t> ();
        // --8<-- [end:doc-ttt-play-register]
        app.add_hosted_service (std::make_unique<play_route_readiness_service_t> (
          sample_names_t::game_spot_node,
          "play-" + topology.play_node,
          topology.play_node == "a" ? sample_names_t::play_b_rid : sample_names_t::play_a_rid));
        return app;
    }
};

} // namespace zlink::samples::tictactoe
