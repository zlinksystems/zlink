#pragma once
#include "contracts.hpp"
#include <fstream>
#include <filesystem>
#include <optional>

namespace MyGame
{
inline nlohmann::json read_json (const std::filesystem::path &path)
{
    std::ifstream input (path);
    if (!input)
        throw std::runtime_error ("Cannot read " + path.string ());
    return nlohmann::json::parse (input);
}
struct NodeConfig
{
    std::string Id, WorldId, RedisEndpoint, KeyPrefix, EtcdEndpoint, LocationNamespace,
      MeshEndpoint;
    std::optional<std::string> StreamEndpoint;
    std::vector<std::string> ZoneIds;
    int ZoneCapacity = 0;
    static NodeConfig load (const std::filesystem::path &path)
    {
        const auto j = read_json (path);
        NodeConfig c;
        c.Id = j.at ("Id");
        c.WorldId = j.at ("WorldId");
        c.RedisEndpoint = j.at ("RedisEndpoint");
        c.KeyPrefix = j.at ("KeyPrefix");
        c.EtcdEndpoint = j.at ("EtcdEndpoint");
        c.LocationNamespace = j.at ("LocationNamespace");
        c.MeshEndpoint = j.at ("MeshEndpoint");
        if (j.contains ("StreamEndpoint") && !j.at ("StreamEndpoint").is_null ())
            c.StreamEndpoint = j.at ("StreamEndpoint").get<std::string> ();
        c.ZoneIds = j.value ("ZoneIds", std::vector<std::string>{});
        c.ZoneCapacity = j.value ("ZoneCapacity", 0);
        if (c.Id.empty () || c.RedisEndpoint.empty () || c.KeyPrefix.empty ()
            || c.EtcdEndpoint.empty () || c.LocationNamespace.empty () || c.MeshEndpoint.empty ())
            throw std::invalid_argument ("Node configuration fields must be nonempty");
        (void) Names::mesh (c.WorldId);
        for (const auto &id : c.ZoneIds)
            (void) Names::channel_of (id);
        return c;
    }
};
}
