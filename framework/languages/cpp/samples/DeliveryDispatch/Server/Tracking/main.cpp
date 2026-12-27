/* SPDX-License-Identifier: Apache-2.0 */

#include "../Configuration/evidence_store.hpp"
#include "../Configuration/sample_names.hpp"
#include "../Configuration/sample_readiness.hpp"
#include "../Configuration/sample_configuration.hpp"
#include "Handlers/tracking_handlers.hpp"

#include <memory>
#include <zlink/framework.hpp>
#include <zlink/locations/etcd.hpp>

int main (int argc, char **argv)
{
    using namespace zlink::framework;
    using namespace zlink::samples::deliverydispatch;

    auto app = app_t::create ();
    const auto configuration = load_sample_configuration (app, argc, argv);
    const auto &topology = configuration.topology;
    app.logging ().use_file (configuration.flow_log_path ());
    auto &options = app.add_zlink_framework ();
    options.configure_dispatch ().message_flow (message_flow_log_mode_t::normal);
    options.services ().add_singleton<evidence_store_t> (
      std::make_unique<evidence_store_t> (configuration.evidence_path ()));
    options.add_location_store (std::make_shared<zlink::framework::etcd::etcd_location_store_t> (
      zlink::framework::etcd::etcd_location_options_t{
        .endpoints = {topology.location_endpoint}, .key_namespace = topology.location_namespace}));
    options.add_client_server_channel (sample_names_t::tracking_route_channel)
      .server ()
      .set_bind_host (host_from_tcp_endpoint (topology.tracking_route_endpoint))
      .listen (port_from_http_url (topology.tracking_route_endpoint))
      .add_handler_group ("tracking");
    auto customer_mesh = options.add_route_mesh (sample_names_t::customer_actor_discovery);
    customer_mesh.set_routing_id (zlink::routing_id_t::from (sample_names_t::tracking_route_node));
    customer_mesh.listen (topology.tracking_spot_router_endpoint)
      .channel (sample_names_t::customer_actor_discovery)
      .client ();
    customer_mesh.objects ().client ();
    options.handlers ().group ("tracking").add<delivery_status_changed_handler_t> ();
    app.add_hosted_service (std::make_unique<route_readiness_service_t> (
      sample_names_t::tracking_node,
      sample_names_t::customer_actor_discovery,
      std::vector<std::string>{sample_names_t::customer_gateway_route_node}));
    return app.run (argc, argv);
}
