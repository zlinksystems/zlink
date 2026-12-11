/* SPDX-License-Identifier: MPL-2.0 */

#pragma once

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <thread>
#include <vector>

#include "zlink_quic_client.h"

namespace test {

inline std::atomic<int> &Failures() {
    static std::atomic<int> failures{0};
    return failures;
}

#define CHECK(condition)                                                                   \
    do {                                                                                   \
        if (!(condition)) {                                                                \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #condition); \
            ::test::Failures().fetch_add(1);                                               \
        }                                                                                  \
    } while (0)

inline int Result(const char *name) {
    const int failures = Failures().load();
    std::fprintf(stderr, "%s: %s (%d failed checks)\n", name, failures ? "FAILED" : "passed", failures);
    return failures ? 1 : 0;
}

inline zlink_quic_client_options Options(uint16_t port, const char *host = "127.0.0.1") {
    zlink_quic_client_options options{};
    options.struct_size = sizeof options;
    options.host = host;
    options.port = port;
    options.server_name = nullptr;
    options.skip_server_certificate_validation = 1;
    return options;
}

// A localhost UDP port nobody listens on: the kernel answers a datagram with ICMP port unreachable.
inline uint16_t UnusedUdpPort() {
    const int fd = socket(AF_INET, SOCK_DGRAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    CHECK(fd >= 0);
    if (fd < 0) return 0;
    CHECK(bind(fd, reinterpret_cast<sockaddr *>(&address), sizeof address) == 0);
    socklen_t length = sizeof address;
    getsockname(fd, reinterpret_cast<sockaddr *>(&address), &length);
    close(fd);
    return ntohs(address.sin_port);
}

// A bound UDP socket nobody reads: datagrams are accepted and never answered, no ICMP error.
class SilentUdpPort {
public:
    SilentUdpPort() {
        fd_ = socket(AF_INET, SOCK_DGRAM, 0);
        CHECK(fd_ >= 0);
        if (fd_ < 0) return;
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        CHECK(bind(fd_, reinterpret_cast<sockaddr *>(&address), sizeof address) == 0);
        socklen_t length = sizeof address;
        getsockname(fd_, reinterpret_cast<sockaddr *>(&address), &length);
        port_ = ntohs(address.sin_port);
    }
    ~SilentUdpPort() { close(fd_); }
    SilentUdpPort(const SilentUdpPort &) = delete;
    SilentUdpPort &operator=(const SilentUdpPort &) = delete;
    uint16_t port() const { return port_; }

private:
    int fd_ = -1;
    uint16_t port_ = 0;
};

struct Seen {
    int connected = 0;
    int disconnected = 0;
    int messages = 0;
    zlink_quic_reason reason = ZLINK_QUIC_REASON_NONE;
    int fallback_allowed = -1;
};

inline void Collect(zlink_quic_client_t client, Seen &seen) {
    zlink_quic_packet_event events[16];
    for (;;) {
        const size_t count = zlink_quic_client_poll(client, events, 16);
        if (count == 0) return;
        for (size_t i = 0; i < count; ++i) {
            switch (events[i].event.type) {
            case ZLINK_QUIC_CONNECTED: ++seen.connected; break;
            case ZLINK_QUIC_DISCONNECTED:
                ++seen.disconnected;
                seen.reason = events[i].event.reason;
                seen.fallback_allowed = events[i].event.fallback_allowed;
                break;
            case ZLINK_QUIC_MESSAGE: ++seen.messages; break;
            }
            zlink_quic_event_release(&events[i].event);
        }
    }
}

// Polls until the first DISCONNECTED or the timeout.
inline bool WaitDisconnected(zlink_quic_client_t client, Seen &seen, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        Collect(client, seen);
        if (seen.disconnected) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    Collect(client, seen);
    return seen.disconnected != 0;
}

}  // namespace test
