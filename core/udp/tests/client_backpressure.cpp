// A full event queue must hold reliable messages back in yojimbo (none lost, order kept)
// and must never drop CONNECTED/DISCONNECTED. Run with ZLINK_UDP_MAX_EVENTS=3.
#include "zlink_udp_client.h"
#include <chrono>
#include <cstdio>
#include <fstream>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

static std::vector<uint8_t> token(const char *path) {
    std::vector<uint8_t> bytes(ZLINK_UDP_CONNECT_TOKEN_BYTES);
    std::ifstream input(path, std::ios::binary);
    input.read(reinterpret_cast<char *>(bytes.data()), bytes.size());
    if (!input) return {};
    return bytes;
}

int main(int argc, char **argv) {
    if (argc != 6) return 64;  // protocol client_id token ready_file go_file
    const auto protocol = std::stoull(argv[1], nullptr, 0);
    auto t = token(argv[3]);
    if (t.empty()) return 65;
    auto *c = zlink_udp_client_create(protocol, std::stoull(argv[2], nullptr, 0));
    if (!c || zlink_udp_client_connect(c, t.data(), t.size()) != 0) return 66;
    const auto start = std::chrono::steady_clock::now();
    auto now = [&] { return 100.0 + std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count(); };
    auto pump = [&](double seconds) {
        const double end = now() + seconds;
        while (now() < end) {
            if (zlink_udp_client_update(c, now()) != 0) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return true;
    };
    zlink_udp_event e{};
    bool connected = false;
    for (int i = 0; i < 3000 && !connected; ++i) {
        if (zlink_udp_client_update(c, now()) != 0) return 67;
        while (zlink_udp_client_poll(c, &e, 1)) { connected |= e.type == ZLINK_UDP_CONNECTED; zlink_udp_event_release(&e); }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (!connected) return 68;

    // 10 reliable echoes arrive while nobody polls; the queue holds 3.
    const int Count = 10;
    for (int i = 0; i < Count; ++i) {
        const std::string m = "m" + std::to_string(i);
        if (zlink_udp_client_send(c, 0, reinterpret_cast<const uint8_t *>(m.data()), m.size()) != 0) return 69;
    }
    if (!pump(1.0)) return 70;
    int next = 0;
    const double deadline = now() + 3.0;
    while (next < Count && now() < deadline) {
        if (zlink_udp_client_update(c, now()) != 0) return 71;
        while (zlink_udp_client_poll(c, &e, 1)) {
            if (e.type == ZLINK_UDP_MESSAGE && e.channel == 0) {
                const std::string got(reinterpret_cast<char *>(e.data), e.len), want = "m" + std::to_string(next);
                if (got != want) { std::fprintf(stderr, "FAIL order: got %s want %s\n", got.c_str(), want.c_str()); return 72; }
                ++next;
            }
            zlink_udp_event_release(&e);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (next != Count) { std::fprintf(stderr, "FAIL reliable messages received %d/%d\n", next, Count); return 73; }

    // Fill the queue again, then time the connection out by advancing client time.
    for (int i = 0; i < 5; ++i) if (zlink_udp_client_send(c, 0, reinterpret_cast<const uint8_t *>("f"), 1) != 0) return 74;
    if (!pump(0.5)) return 75;
    // Hand over to the harness: it kills the server, then creates the go file.
    { std::ofstream ready(argv[4]); ready.put('1'); }
    for (int i = 0; i < 5000 && !std::filesystem::exists(argv[5]); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    if (!std::filesystem::exists(argv[5])) return 77;
    if (!pump(0.2)) return 79;  // absorb packets the server sent before it died
    const double later = now() + 60.0;  // past the 10 s token timeout; nothing can arrive now
    for (int i = 0; i < 10; ++i) if (zlink_udp_client_update(c, later + i * 0.1) != 0) return 78;
    bool disconnected = false; int messages = 0;
    while (zlink_udp_client_poll(c, &e, 1)) {
        disconnected |= e.type == ZLINK_UDP_DISCONNECTED;
        messages += e.type == ZLINK_UDP_MESSAGE;
        zlink_udp_event_release(&e);
    }
    zlink_udp_client_destroy(c);
    if (!disconnected) { std::fprintf(stderr, "FAIL DISCONNECTED dropped (queued messages=%d)\n", messages); return 76; }
    std::printf("backpressure ok: reliable=%d/%d in order, disconnected kept with %d queued messages\n", next, Count, messages);
    return 0;
}
