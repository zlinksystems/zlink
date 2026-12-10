/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/transport/websocket_connection.hpp"

#include <iostream>

int main ()
{
    namespace detail = zlink::stream_connector::detail;
    const auto ipv6 = detail::parse_websocket_secure_endpoint ("wss://[::1]:9443/stream");
    if (!ipv6 || ipv6->host != "::1" || ipv6->authority != "[::1]:9443" || ipv6->port != "9443"
        || ipv6->target != "/stream") {
        std::cerr << "IPv6 WSS requires a bare resolver host and a bracketed HTTP authority\n";
        return 1;
    }

    const auto dns = detail::parse_websocket_endpoint ("ws://localhost:8080");
    if (!dns || dns->host != "localhost" || dns->authority != "localhost:8080"
        || dns->port != "8080" || dns->target != "/") {
        std::cerr << "WS requires the DNS resolver host, port and default path\n";
        return 1;
    }
}
