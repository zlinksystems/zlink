/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <zlink/framework.hpp>

#include <cstdint>
#include <stdexcept>
#include <string>

namespace zlink::samples::supportchat
{

struct sample_topology_t
{
    std::string location_endpoint;
    std::string location_namespace;
    std::string api_route_endpoint;
    std::string api_spot_route_endpoint;
    std::string support_route_endpoint;
    std::string support_spot_router_endpoint;
    std::string support_spot_endpoint;
    std::string support_http_url;
    std::string support_actor_route_endpoint;
    std::string session_stream_endpoint;
    std::string session_spot_router_endpoint;
    std::string session_spot_endpoint;
    std::string session_actor_route_endpoint;

    static sample_topology_t bind (const zlink::framework::configuration_section_t &section)
    {
        sample_topology_t topology;
        topology.location_endpoint = section.require ("locationEndpoint");
        topology.location_namespace = section.require ("locationNamespace");
        topology.api_route_endpoint = section.require ("apiRouteEndpoint");
        topology.api_spot_route_endpoint = section.require ("apiSpotRouteEndpoint");
        topology.support_route_endpoint = section.require ("supportRouteEndpoint");
        topology.support_spot_router_endpoint = section.require ("supportSpotRouterEndpoint");
        topology.support_spot_endpoint = section.require ("supportSpotEndpoint");
        topology.support_http_url = section.require ("supportHttpUrl");
        topology.support_actor_route_endpoint = section.require ("supportActorRouteEndpoint");
        topology.session_stream_endpoint = section.require ("sessionStreamEndpoint");
        topology.session_spot_router_endpoint = section.require ("sessionSpotRouterEndpoint");
        topology.session_spot_endpoint = section.require ("sessionSpotEndpoint");
        topology.session_actor_route_endpoint = section.require ("sessionActorRouteEndpoint");
        return topology;
    }
};

inline std::string host_from_tcp_endpoint (const std::string &endpoint)
{
    const auto start = endpoint.rfind ("tcp://", 0) == 0 ? 6U : 0U;
    const auto colon = endpoint.rfind (':');
    if (colon == std::string::npos || colon <= start) {
        throw std::runtime_error ("TCP endpoint must use tcp://host:port");
    }
    return endpoint.substr (start, colon - start);
}

inline std::uint16_t port_from_tcp_endpoint (const std::string &endpoint)
{
    const auto colon = endpoint.rfind (':');
    if (colon == std::string::npos || colon + 1 >= endpoint.size ()) {
        throw std::runtime_error ("TCP endpoint must use tcp://host:port");
    }
    const auto port = std::stoul (endpoint.substr (colon + 1));
    if (port > 65535U) {
        throw std::runtime_error ("TCP endpoint port exceeds 65535");
    }
    return static_cast<std::uint16_t> (port);
}

} // namespace zlink::samples::supportchat
