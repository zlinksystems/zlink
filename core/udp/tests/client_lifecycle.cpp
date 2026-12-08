#include "zlink_udp_client.h"
#include <chrono>
#include <fstream>
#include <thread>
#include <vector>
#include <string>

static std::vector<uint8_t> token(const char *path) {
    std::vector<uint8_t> bytes(ZLINK_UDP_CONNECT_TOKEN_BYTES);
    std::ifstream input(path, std::ios::binary);
    input.read(reinterpret_cast<char *>(bytes.data()), bytes.size());
    if (!input) return {};
    return bytes;
}
static bool update(zlink_udp_client *c, double time, bool *connected, bool *echo) {
    if (zlink_udp_client_update(c, time) != 0) return false;
    zlink_udp_event event{};
    while (zlink_udp_client_poll(c, &event, 1)) {
        if (event.type == ZLINK_UDP_CONNECTED) *connected = true;
        if (event.type == ZLINK_UDP_MESSAGE && event.channel == 0 && event.len == 4 &&
            event.data && std::string(reinterpret_cast<char *>(event.data), 4) == "life") *echo = true;
        zlink_udp_event_release(&event);
    }
    return true;
}
int main(int argc, char **argv) {
    if (argc != 7) return 64;
    const auto protocol = std::stoull(argv[3], nullptr, 0);
    auto a = token(argv[5]), b = token(argv[6]);
    if (a.empty() || b.empty()) return 65;
    auto *first = zlink_udp_client_create(protocol, std::stoull(argv[4], nullptr, 0));
    auto *second = zlink_udp_client_create(protocol, std::stoull(argv[4], nullptr, 0) + 1);
    if (!first || !second) { zlink_udp_client_destroy(first); zlink_udp_client_destroy(second); return 66; }
    if (zlink_udp_client_send(first, 0, reinterpret_cast<const uint8_t *>("x"), 1) == 0 ||
        zlink_udp_client_send(second, 0, reinterpret_cast<const uint8_t *>("x"), 1) == 0 ||
        zlink_udp_client_connect(first, a.data(), a.size()) != 0 ||
        zlink_udp_client_connect(second, b.data(), b.size()) != 0) return 67;
    auto start = std::chrono::steady_clock::now(); bool first_connected=false, second_connected=false, echo=false;
    for (int i=0; i<3000 && (!first_connected || !second_connected); ++i) {
        double now=100.0+std::chrono::duration<double>(std::chrono::steady_clock::now()-start).count();
        if (!update(first,now,&first_connected,&echo)||!update(second,now,&second_connected,&echo)) return 68;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (!first_connected || !second_connected) return 69;
    const uint8_t payload[]={'l','i','f','e'};
    if (zlink_udp_client_send(second,0,payload,sizeof payload)!=0) return 70;
    zlink_udp_client_destroy(first);
    first=nullptr;
    for (int i=0; i<2000 && !echo; ++i) {
        double now=100.0+std::chrono::duration<double>(std::chrono::steady_clock::now()-start).count();
        if (!update(second,now,&second_connected,&echo)) return 71;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    zlink_udp_client_destroy(second);
    if (!echo) return 72;
    return 0;
}
