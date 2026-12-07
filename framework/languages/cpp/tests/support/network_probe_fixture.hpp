/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/json.hpp>

#include <cstdint>
#include <string_view>
#include <tuple>
#include <vector>

namespace zlink::framework::test
{

inline std::vector<std::uint8_t> bytes (std::string_view value)
{
    return {value.begin (), value.end ()};
}

struct network_probe_message_t
{
    static constexpr const char *packet_name = "metadata.send";
};

struct network_probe_handler_t
{
    using message_type = network_probe_message_t;

    void handle (const network_probe_message_t &) {}
};

} // namespace zlink::framework::test

template <> struct zlink::json::dto_traits<zlink::framework::test::network_probe_message_t>
{
    static constexpr auto fields = std::tuple{};
};
