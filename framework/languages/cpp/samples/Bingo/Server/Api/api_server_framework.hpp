/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include "../Configuration/sample_names.hpp"
#include "../Configuration/sample_topology.hpp"
#include "../sample_log_dir.hpp"
#include "../../Shared/Contracts/messages.hpp"
#include "Handlers/authenticate_player_handler.hpp"
#include "Handlers/get_player_record_handler.hpp"
#include "Handlers/match_bingo_handler.hpp"
#include "Handlers/report_bingo_result_handler.hpp"

#include <zlink/locations/redis.hpp>

namespace zlink::samples::bingo
{

using namespace framework;

inline app_t &add_bingo_api_server (app_t &app, const sample_topology_t &topology)
{
    app.logging ().use_file (flow_log_path (topology.log_dir, "api-" + topology.api_node));
    auto &options = app.add_zlink_framework ();
    options.configure_dispatch ().message_flow (topology.diagnostics_level);
    options.add_location_store<redis::redis_location_store_t> ()
      .set_connection_string (topology.redis_endpoint)
      .set_key_prefix (topology.redis_key_prefix + "location:");
    options.add_relocation_store<redis::redis_relocation_store_t> ()
      .set_connection_string (topology.redis_endpoint)
      .set_key_prefix (topology.redis_key_prefix + "relocation:");
    options.services ().add_singleton<bingo_player_record_store_t> ();

    options.add_client_server_channel (sample_names_t::api_channel)
      .server ()
      .set_bind_host (host_from_tcp_endpoint (topology.selected_api_channel_endpoint ()))
      .set_advertise_host (host_from_tcp_endpoint (topology.selected_api_channel_endpoint ()))
      .listen (port_from_tcp_endpoint (topology.selected_api_channel_endpoint ()))
      .add_handler_group ("api");

    auto matchmaking_mesh = options.add_route_mesh (sample_names_t::matchmaking_mesh);
    matchmaking_mesh
      .set_routing_id (
        zlink::routing_id_t::from ("bingo-api-" + topology.api_node + "-matchmaking"))
      .listen (topology.selected_api_matchmaking_route_endpoint ());
    matchmaking_mesh.objects ().client ();
    matchmaking_mesh.channel (sample_names_t::matchmaking_mesh).client ();
    auto room_mesh = options.add_route_mesh (sample_names_t::room_spot_mesh);
    room_mesh
      .set_routing_id (zlink::routing_id_t::from ("bingo-api-" + topology.api_node + "-room"))
      .listen (topology.selected_api_play_route_endpoint ());
    room_mesh.objects ().client ();
    room_mesh.channel (sample_names_t::room_spot_mesh).client ();

    options.handlers ()
      .group ("api")
      .add<authenticate_player_handler_t> ()
      .add<match_bingo_api_handler_t> ()
      .add<get_player_record_handler_t> ()
      .add<report_bingo_result_handler_t> ();
    return app;
}

} // namespace zlink::samples::bingo
