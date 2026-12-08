// SPDX-License-Identifier: MPL-2.0
#pragma once

#include "zlink_udp_client.h"
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/context.hpp>
#include <array>
#include <chrono>
#include <functional>
#include <optional>
#include <string>
#include <unordered_map>

namespace zlink_udp::fallback {

using Clock = std::chrono::steady_clock;
using Token = std::array<uint8_t, ZLINK_UDP_CONNECT_TOKEN_BYTES>;

enum class Path { udp, tls };
enum class Outcome { connected, udp_denied, auth_denied, timeout, transport_error, invalid_endpoint };

struct Config {
    std::chrono::milliseconds fallback_delay{1500};
    std::chrono::milliseconds connect_timeout{5000};
    std::chrono::milliseconds memory_ttl{std::chrono::hours(24)};
};

struct Target {
    uint64_t protocol;
    uint64_t client;
    std::string network;
    std::string fallback_scheme;
    boost::asio::ip::tcp::endpoint fallback_endpoint;
};

struct PathTimes {
    std::optional<Clock::time_point> started;
    std::optional<Clock::time_point> connected;
    std::optional<Clock::time_point> closed;
};

struct Result {
    Outcome outcome = Outcome::transport_error;
    std::optional<Path> winner;
    PathTimes udp;
    PathTimes tls;
    Clock::time_point started;
    Clock::time_point deadline;
    Clock::time_point finished;
    std::optional<Clock::time_point> auth_started;
    bool memory_updated = false;
};

class Coordinator {
public:
    // The caller supplies the TLS trust store and a stable ID for its current network.
    explicit Coordinator(boost::asio::ssl::context &tls_context, Config config = {});

    // Acquire a fresh token before the first dial starts the deadline. The prototype
    // authenticates and closes the winner before returning. Calls are single-threaded
    // and non-reentrant.
    Result connect(const Target &target, const std::function<Token()> &issue_token);

private:
    boost::asio::ssl::context &tls_context_;
    Config config_;
    std::unordered_map<std::string, Clock::time_point> udp_failure_until_;
};

} // namespace zlink_udp::fallback
