#include "zlink_udp_client.h"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <thread>
#include <vector>

int main(int argc, char **argv) {
    if (argc != 6 && argc != 7) return 64;
    const auto protocol = std::strtoull(argv[1], nullptr, 0);
    const auto client_id = std::strtoull(argv[2], nullptr, 0);
    std::vector<uint8_t> token(ZLINK_UDP_CONNECT_TOKEN_BYTES);
    std::ifstream token_file(argv[3], std::ios::binary);
    token_file.read(reinterpret_cast<char *>(token.data()), static_cast<std::streamsize>(token.size()));
    if (!token_file || token_file.gcount() != static_cast<std::streamsize>(token.size())) return 65;

    auto *client = zlink_udp_client_create(protocol, client_id);
    if (!client) return 66;
    auto finish = [&](int result) { zlink_udp_client_destroy(client); return result; };
    if (zlink_udp_client_connect(client, token.data(), token.size()) != 0) return finish(67);

    const auto started = std::chrono::steady_clock::now();
    const auto deadline = started + std::chrono::seconds(10);
    bool connected = false;
    bool sent = false;
    bool echoed = false;
    while (std::chrono::steady_clock::now() < deadline) {
        const auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();
        if (zlink_udp_client_update(client, 100.0 + elapsed) != 0) return finish(68);
        zlink_udp_event event{};
        while (zlink_udp_client_poll(client, &event, 1)) {
            if (event.type == ZLINK_UDP_CONNECTED) {
                connected = true;
                if (std::ofstream ready(argv[4]); ready) ready.put('1');
                static const uint8_t payload[] = {'r', 'l'};
                if (zlink_udp_client_send(client, 0, payload, sizeof(payload)) != 0) {
                    zlink_udp_event_release(&event);
                    return finish(69);
                }
                sent = true;
            } else if (event.type == ZLINK_UDP_DISCONNECTED) {
                std::fprintf(stderr, "%s\n", zlink_udp_client_disconnect_reason_string(event.reason));
                zlink_udp_event_release(&event);
                return finish(70);
            } else if (event.type == ZLINK_UDP_MESSAGE && event.channel == 0 && event.len == 2 &&
                       event.data && event.data[0] == 'r' && event.data[1] == 'l') {
                echoed = true;
                if (std::ofstream result(argv[5]); result) result.put('1');
            }
            zlink_udp_event_release(&event);
        }
        if (echoed) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (!connected || !sent || !echoed) return finish(71);

    // Hold the slot until the test signals completion, or until the process is stopped.
    while (argc == 6 || !std::ifstream(argv[6])) {
        const auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();
        if (zlink_udp_client_update(client, 100.0 + elapsed) != 0) return finish(72);
        zlink_udp_event event{};
        while (zlink_udp_client_poll(client, &event, 1)) {
            const bool disconnected = event.type == ZLINK_UDP_DISCONNECTED;
            zlink_udp_event_release(&event);
            if (disconnected) return finish(73);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return finish(0);
}
