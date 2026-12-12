/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include "../Configuration/sample_configuration.hpp"
#include "../Configuration/sample_names.hpp"
#include "../Configuration/sample_topology.hpp"
#include "../sample_log_dir.hpp"
#include "../../Shared/Contracts/messages.hpp"
#include "../host_support.hpp"
#include "Sessions/bingo_session.hpp"

#include <zlink/locations/redis.hpp>

namespace zlink::samples::bingo
{

using namespace framework;

class session_server_host_factory_t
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
        app.logging ().use_console ().set_min_level (log_level_t::info);
        app.logging ().use_file (
          flow_log_path (topology.log_dir, "session-" + topology.session_node));
        auto &options = app.add_zlink_framework ();
        options.configure_dispatch ().message_flow (topology.diagnostics_level);
        options.services ().add_scoped<authenticate_session_handler_t, channel_client_t> ();
        options.add_location_store<redis::redis_location_store_t> ()
          .set_connection_string (topology.redis_endpoint)
          .set_key_prefix (topology.redis_key_prefix + "location:");
        options.add_relocation_store<redis::redis_relocation_store_t> ()
          .set_connection_string (topology.redis_endpoint)
          .set_key_prefix (topology.redis_key_prefix + "relocation:");
        // --8<-- [start:doc-bingo-session-register]
        options.add_client_server_channel (sample_names_t::api_channel).client ();
        auto room_mesh = options.add_route_mesh (sample_names_t::room_spot_mesh);
        room_mesh.set_automatic_routing_id_prefix ("bingo-session")
          .listen (topology.selected_session_route_endpoint ());
        room_mesh.objects ().client ();
        room_mesh.channel (sample_names_t::room_spot_mesh).client ();
        options.add_stream_node (sample_names_t::stream_node)
          .bind (topology.selected_stream_endpoint ())
          .register_session<bingo_session_t> ();
        // --8<-- [end:doc-bingo-session-register]
        app.add_hosted_service (std::make_unique<route_mesh_readiness_service_t> (
          "session-" + topology.session_node,
          sample_names_t::room_spot_mesh,
          "room",
          std::vector<std::string>{sample_names_t::play_a_rid, sample_names_t::play_b_rid}));
        return app;
    }
};

} // namespace zlink::samples::bingo
