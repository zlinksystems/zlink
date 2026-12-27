#pragma once
#include "contracts.hpp"
#include <fstream>
#include <filesystem>
#include <nlohmann/json.hpp>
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
    std::string Id, EtcdEndpoint, LocationNamespace, MeshEndpoint;
    std::optional<std::string> StreamEndpoint;
    bool BootstrapMatchmaking = false;
    int RoomCapacity = 0;
    static NodeConfig load (const std::filesystem::path &path)
    {
        const auto j = read_json (path);
        NodeConfig c;
        c.Id = j.at ("Id");
        c.EtcdEndpoint = j.at ("EtcdEndpoint");
        c.LocationNamespace = j.at ("LocationNamespace");
        c.MeshEndpoint = j.at ("MeshEndpoint");
        if (j.contains ("StreamEndpoint") && !j.at ("StreamEndpoint").is_null ())
            c.StreamEndpoint = j.at ("StreamEndpoint").get<std::string> ();
        c.BootstrapMatchmaking = j.value ("BootstrapMatchmaking", false);
        c.RoomCapacity = j.value ("RoomCapacity", 0);
        if (c.Id.empty () || c.EtcdEndpoint.empty () || c.LocationNamespace.empty ()
            || c.MeshEndpoint.empty ())
            throw std::invalid_argument ("Node configuration fields must be nonempty");
        return c;
    }
};
}
