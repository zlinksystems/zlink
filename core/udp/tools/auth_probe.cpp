#include "zlink_udp_client.h"
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

int main(int argc, char **argv) {
    if (argc != 8 && argc != 9) return 64;
    const bool hold_connected = argc == 9 && std::string(argv[8]) == "--hold";
    const bool expected = argv[6][0] == '1';
    std::vector<uint8_t> token(ZLINK_UDP_CONNECT_TOKEN_BYTES);
    std::ifstream f(argv[5], std::ios::binary); f.read(reinterpret_cast<char *>(token.data()), token.size());
    if (!f) return 65;
    auto *c = zlink_udp_client_create(std::stoull(argv[3], nullptr, 0), std::stoull(argv[4], nullptr, 0));
    if (!c) return 66;
    if (zlink_udp_client_send(c, 0, reinterpret_cast<const uint8_t *>("x"), 1) == 0) {
        zlink_udp_client_destroy(c); return 67;
    }
    int rc = zlink_udp_client_connect(c, token.data(), token.size());
    if (rc == 0) {
        auto start = std::chrono::steady_clock::now(); bool connected = false, rejected = false, dropped = false;
        const auto duration = std::chrono::milliseconds(std::stoi(argv[7]));
        bool sent = false; unsigned received_mask = 0, heartbeat_echoes = 0;
        auto next_heartbeat = start;
        while (std::chrono::steady_clock::now() - start < duration) {
            zlink_udp_client_update_now(c);
            zlink_udp_packet_event packet{};
            while (zlink_udp_client_poll_packet(c, &packet, 1)) {
                auto &event = packet.event;
                if (event.type == ZLINK_UDP_CONNECTED) {
                    if (const char *ready_path = std::getenv("ZLINK_UDP_AUTH_READY_FILE")) {
                        std::ofstream ready(ready_path, std::ios::binary);
                        ready.put('1');
                    }
                    connected = true;
                    if (!sent) {
                        uint8_t reliable[]={'r','l'}, unreliable[]={'u','n'};
                        if (zlink_udp_client_send(c,0,reliable,sizeof reliable)!=0 || zlink_udp_client_send_unreliable(c,1,0,1,unreliable,sizeof unreliable)!=ZLINK_UDP_SUBMIT_OK) { zlink_udp_event_release(&event); rc=4; goto done; }
                        reliable[0]=unreliable[0]=0xff; sent=true;
                    }
                }
                if (event.type == ZLINK_UDP_DISCONNECTED) { dropped = true; if (!connected) rejected = true; }
                if (event.type == ZLINK_UDP_MESSAGE && event.len==2 && event.data) {
                    if(event.channel==0&&event.data[0]=='r'&&event.data[1]=='l') received_mask|=1;
                    if(event.channel==0&&event.data[0]=='h'&&event.data[1]=='b') {
                        ++heartbeat_echoes;
                        if (const char *path=std::getenv("ZLINK_UDP_AUTH_ECHO_FILE")) {
                            std::string temporary=std::string(path)+".tmp";
                            { std::ofstream output(temporary); output << heartbeat_echoes; }
                            std::rename(temporary.c_str(),path);
                        }
                    }
                }
                const uint8_t expected_packet[] = {0, 1, 0, 0, 0, 1, 'u', 'n'};
                if (event.type == ZLINK_UDP_MESSAGE && packet.info.unreliable &&
                    packet.info.channel == 1 && event.len == sizeof expected_packet &&
                    std::memcmp(event.data, expected_packet, sizeof expected_packet) == 0)
                    received_mask |= 2;
                zlink_udp_event_release(&event);
            }
            if (hold_connected && connected && std::chrono::steady_clock::now() >= next_heartbeat) {
                static const uint8_t heartbeat[]={'h','b'};
                zlink_udp_client_send(c,0,heartbeat,sizeof heartbeat);
                next_heartbeat=std::chrono::steady_clock::now()+std::chrono::milliseconds(100);
            }
            if (connected && expected && sent && received_mask==3 && !hold_connected) break;
            if (rejected) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        rc = expected ? (connected && !dropped && sent && received_mask==3 ? 0 : 1) : (!connected ? 0 : 2);
    } else rc = expected ? 3 : 0;
done:
    zlink_udp_client_destroy(c);
    return rc;
}
