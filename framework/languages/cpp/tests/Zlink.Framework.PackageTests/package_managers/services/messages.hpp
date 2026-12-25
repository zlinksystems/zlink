#pragma once

#include <zlink/json.hpp>

#include <string>
#include <tuple>

// Exchanged by connector_client and stream_server.
struct ping_t
{
    static constexpr const char *packet_name = "Ping";
    std::string text;
};

struct pong_t
{
    static constexpr const char *packet_name = "Pong";
    std::string text;
};

template <> struct zlink::json::dto_traits<ping_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("text", &ping_t::text)};
};

template <> struct zlink::json::dto_traits<pong_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("text", &pong_t::text)};
};
