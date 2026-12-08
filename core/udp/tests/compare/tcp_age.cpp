// SPDX-License-Identifier: MPL-2.0
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <thread>
#include <atomic>

using Clock = std::chrono::steady_clock;
uint64_t micros() { return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now().time_since_epoch()).count(); }
bool exact(int fd, void *data, size_t size) {
    auto *p = static_cast<unsigned char *>(data);
    while (size) { const auto n = recv(fd, p, size, 0); if (n <= 0) return false; p += n; size -= static_cast<size_t>(n); }
    return true;
}
int socket_to(const char *host, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0); if (fd < 0) return -1;
    int one = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(port); inet_pton(AF_INET, host, &a.sin_addr);
    if (connect(fd, reinterpret_cast<sockaddr *>(&a), sizeof a) != 0) { close(fd); return -1; } return fd;
}
int main(int argc, char **argv) {
    if (argc != 5) return 64;
    const char *mode = argv[1], *host = argv[2], *path = argv[4]; const int port = std::atoi(argv[3]);
    if (std::strcmp(mode, "server") == 0) {
        int listener = socket(AF_INET, SOCK_STREAM, 0); if (listener < 0) return 2;
        int one = 1; setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
        sockaddr_in a{}; a.sin_family = AF_INET; a.sin_addr.s_addr = htonl(INADDR_ANY); a.sin_port = htons(port);
        if (bind(listener, reinterpret_cast<sockaddr *>(&a), sizeof a) || listen(listener, 1)) return 2;
        const int fd = accept(listener, nullptr, nullptr); if (fd < 0) return 2;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
        std::array<unsigned char, 68> frame{}; std::atomic<uint64_t> latest{0}; std::atomic<bool> active{true};
        std::thread reader([&] {
            while (true) {
                uint32_t length = 0; if (!exact(fd, &length, sizeof length)) break;
                length = ntohl(length); if (length != 64 || !exact(fd, frame.data(), length)) break;
                uint64_t sent = 0; std::memcpy(&sent, frame.data(), sizeof sent); latest = sent;
            }
            active = false;
            shutdown(fd, SHUT_RD);
        });
        std::ofstream csv(path); csv << "elapsed_s,monotonic_s,state_age_us\n";
        const auto start = Clock::now();
        while (active) {
            const auto now = Clock::now(); if (now - start > std::chrono::seconds(65)) break;
            const auto sent = latest.load(); if (sent) csv << std::chrono::duration<double>(now-start).count() << ',' << micros()/1e6 << ',' << (micros()-sent) << '\n';
            std::this_thread::sleep_until(now + std::chrono::milliseconds(1000/60));
        }
        shutdown(fd, SHUT_RDWR); close(fd); close(listener); reader.join(); return 0;
    }
    if (std::strcmp(mode, "client") != 0) return 64;
    const int fd = socket_to(host, port); if (fd < 0) return 3;
    std::array<unsigned char, 64> payload{}; const uint32_t length = htonl(payload.size());
    const auto run_end = Clock::now() + std::chrono::seconds(60); auto next = Clock::now();
    while (Clock::now() < run_end) {
        const auto sent = micros(); std::memcpy(payload.data(), &sent, sizeof sent);
        if (send(fd, &length, sizeof length, MSG_NOSIGNAL) != sizeof length || send(fd, payload.data(), payload.size(), MSG_NOSIGNAL) != static_cast<ssize_t>(payload.size())) break;
        next += std::chrono::microseconds(16667); std::this_thread::sleep_until(next);
    }
    const auto end_us = micros(); std::ofstream end_time(path); end_time << end_us << '\n'; end_time.close();
    shutdown(fd, SHUT_WR); close(fd); return 0;
}
