// SPDX-License-Identifier: MPL-2.0
#include "zlink_udp_client.h"
#include <array>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

int main(int argc, char **argv) {
    if (argc != 4) return 64;
    std::array<uint8_t, ZLINK_UDP_CONNECT_TOKEN_BYTES> token;
    std::ifstream input(argv[3], std::ios::binary);
    if (!input.read(reinterpret_cast<char *>(token.data()), token.size())) return 65;
    std::unique_ptr<zlink_udp_client, decltype(&zlink_udp_client_destroy)> client(
        zlink_udp_client_create(std::stoull(argv[1]), std::stoull(argv[2])), zlink_udp_client_destroy);
    auto *c = client.get();
    if (!c || zlink_udp_client_connect(c, token.data(), token.size()) != 0) return 66;

    using Clock = std::chrono::steady_clock;
    const auto start = Clock::now();
    auto now = [&] { return 100.0 + std::chrono::duration<double>(Clock::now() - start).count(); };
    zlink_udp_event event{};
    bool connected = false;
    while (!connected && Clock::now() - start < std::chrono::seconds(3)) {
        if (zlink_udp_client_update(c, now()) != 0) return 67;
        while (zlink_udp_client_poll(c, &event, 1)) {
            connected |= event.type == ZLINK_UDP_CONNECTED;
            zlink_udp_event_release(&event);
        }
        if (!connected) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (!connected) return 68;

    std::puts("CONNECTED; waiting for server to stop");
    std::fflush(stdout);
    if (std::getchar() != '\n') return 69;
    const double before_timeout = now();
    // Consume datagrams already in the socket before advancing past the token's 10 s timeout.
    if (zlink_udp_client_update(c, before_timeout) != 0) return 70;
    const uint8_t payload[] = {1, 2, 3};
    if (zlink_udp_client_send_unreliable(c, 1, 0, 1, payload, sizeof payload) != ZLINK_UDP_SUBMIT_OK ||
        zlink_udp_client_send_unreliable(c, 1, 0, 1, payload, sizeof payload - 1) != ZLINK_UDP_SUBMIT_OK) return 71;
    const double after_timeout = before_timeout + 11.0;
    if (zlink_udp_client_update(c, after_timeout) != 0) return 72;
    if (zlink_udp_client_poll(c, &event, 1) != 1) return 73;
    const int reason = event.reason;
    const bool timed_out = event.type == ZLINK_UDP_DISCONNECTED && !event.denied &&
        std::string_view(zlink_udp_client_disconnect_reason_string(reason)) == "connection timed out";
    zlink_udp_event_release(&event);
    if (!timed_out) return 74;

    if (zlink_udp_client_update(c, after_timeout + 1.0) != 0 ||
        zlink_udp_client_send(c, 0, payload, sizeof payload) != -1 ||
        zlink_udp_client_send_unreliable(c, 1, 0, 1, payload, sizeof payload) != ZLINK_UDP_SUBMIT_NOT_CONNECTED ||
        zlink_udp_client_poll(c, &event, 1) != 0) return 75;
    std::printf("DISCONNECTED reason=%d; subsequent update=0, send=-1, poll=0\n", reason);
}
