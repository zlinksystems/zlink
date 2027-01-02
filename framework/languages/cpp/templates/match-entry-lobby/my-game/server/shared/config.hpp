#pragma once
#include "contracts.hpp"
#include <fstream>
#include <cstdlib>
#include <limits>
#include <charconv>
#include <string_view>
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
    std::string Id, EtcdEndpoint, LocationNamespace, MeshEndpoint;
    std::optional<std::string> StreamEndpoint;
    bool BootstrapMatchmaking = false;
    int RoomCapacity = 0;
    static std::string env (const char *key, const char *fallback = nullptr)
    {
        const auto *value = std::getenv (key);
        if (value && *value)
            return value;
        if (fallback)
            return fallback;
        throw std::invalid_argument (std::string (key) + " is required.");
    }

    static int number (const char *key, int fallback, int minimum, int maximum)
    {
        const auto *raw = std::getenv (key);
        if (!raw || !*raw)
            return fallback;
        const std::string_view input (raw);
        int value = 0;
        const auto result = std::from_chars (input.data (), input.data () + input.size (), value);
        if (result.ec != std::errc{} || result.ptr != input.data () + input.size ()
            || value < minimum || value > maximum)
            throw std::invalid_argument (std::string ("Invalid ") + key);
        return value;
    }

    static NodeConfig load (const std::string &layout)
    {
        NodeConfig c;
        c.Id = env ("NODE_ID", layout.c_str ());
        c.LocationNamespace = "zlink";
        if (layout == "single") {
            c.MeshEndpoint = "tcp://127.0.0.1:0";
        } else {
            c.EtcdEndpoint = env ("ETCD_ENDPOINT", "http://127.0.0.1:2379");
            const int port = number ("MESH_PORT", layout == "match" ? 7101 : 7102, 0, 65535);
            c.MeshEndpoint = "tcp://" + env ("HOST_IP") + ":" + std::to_string (port);
        }
        if (layout != "match")
            c.StreamEndpoint = env ("STREAM_BIND", "ws://0.0.0.0:7000");
        auto bootstrap = env ("BOOTSTRAP_MATCHMAKING", "true");
        for (auto &ch : bootstrap)
            if (ch >= 'A' && ch <= 'Z')
                ch = static_cast<char> (ch - 'A' + 'a');
        if (bootstrap != "true" && bootstrap != "false")
            throw std::invalid_argument ("Invalid BOOTSTRAP_MATCHMAKING");
        c.BootstrapMatchmaking = layout == "single" || (layout == "match" && bootstrap == "true");
        constexpr auto limit = std::numeric_limits<int>::max ();
        c.RoomCapacity = number ("ROOM_CAPACITY", limit, 1, limit);
        return c;
    }
};
}
