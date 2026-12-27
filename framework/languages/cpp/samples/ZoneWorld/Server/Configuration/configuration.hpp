/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <zlink/framework.hpp>

#include <stdexcept>
#include <optional>
#include <string>

namespace zlink::samples::zoneworld
{

struct configuration_t
{
    std::string location_endpoint;
    std::string location_namespace;
    std::string redis_endpoint;
    std::string redis_key_prefix;
    std::string node_id;
    std::string mesh_endpoint;
    std::string stream_endpoint;
    std::string broadcast_endpoint;
    std::string bootstrap_http_endpoint;
    std::string log_dir;
    int zone_capacity = 0;
    bool subscriber_only = false;
    bool disable_bots = false;
    bool allow_empty_zone_set = false;
    std::optional<std::string> fault_tick_zone;

    static configuration_t bind (const zlink::framework::configuration_section_t &section)
    {
        return {section.require ("locationEndpoint"),
                section.require ("locationNamespace"),
                section.require ("redisEndpoint"),
                section.require ("redisKeyPrefix"),
                section.require ("nodeId"),
                section.require ("meshEndpoint"),
                section.require ("streamEndpoint"),
                section.require ("broadcastEndpoint"),
                section.require ("bootstrapHttpEndpoint"),
                section.require ("logDir"),
                std::stoi (section.get ("zoneCapacity").value_or ("0")),
                section.get ("subscriberOnly").value_or ("false") == "true",
                section.get ("disableBots").value_or ("false") == "true",
                section.get ("allowEmptyZoneSet").value_or ("false") == "true",
                section.get ("faultTickZone")};
    }
};

inline configuration_t load_configuration (zlink::framework::app_t &app, int argc, char **argv)
{
    app.config ().load_cli (argc, argv);
    const auto path = app.config ().model ().get ("config");
    if (!path) {
        throw std::runtime_error ("ZoneWorld role requires --config=<path>");
    }
    app.config ().load_json (*path);
    return app.config ().bind_required<configuration_t> ("sample.zoneworld");
}

} // namespace zlink::samples::zoneworld
