/* SPDX-License-Identifier: MPL-2.0 */

// Lifetime races (run under ASan and TSan): destroy while other threads send, send_unreliable and
// poll; destroy while connecting; thousands of create/destroy cycles with slot reuse.

#include <atomic>
#include <cerrno>
#include <chrono>
#include <thread>
#include <vector>

#include "test_support.hpp"

using namespace test;

namespace {

void SendersAgainstDestroy() {
    for (int round = 0; round < 20; ++round) {
        SilentUdpPort silent;
        auto options = Options(silent.port());
        const zlink_quic_client_t client = zlink_quic_client_create(&options);
        CHECK(zlink_quic_client_connect(client) == 0);

        std::atomic<bool> destroyed{false};
        std::atomic<bool> stop{false};
        std::vector<std::thread> threads;
        for (int t = 0; t < 4; ++t) {
            threads.emplace_back([&, t] {
                const uint8_t body[64] = {1};
                while (!stop.load()) {
                    const bool was_destroyed = destroyed.load();
                    const auto sent = zlink_quic_client_send(client, body, sizeof body);
                    const auto unreliable = zlink_quic_client_send_unreliable(client, uint8_t(t), 0, 1, body, sizeof body);
                    CHECK(sent == -1);  // never connected
                    if (was_destroyed) CHECK(unreliable == ZLINK_QUIC_SUBMIT_INVALID_HANDLE);
                    else CHECK(unreliable == ZLINK_QUIC_SUBMIT_NOT_CONNECTED || unreliable == ZLINK_QUIC_SUBMIT_INVALID_HANDLE);
                    zlink_quic_client_get_stats(client);
                }
            });
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20 + round));
        zlink_quic_client_destroy(client);
        destroyed.store(true);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        stop.store(true);
        for (auto &thread : threads) thread.join();
    }
}

void PollAgainstDestroy() {
    for (int round = 0; round < 20; ++round) {
        auto options = Options(UnusedUdpPort());
        const zlink_quic_client_t client = zlink_quic_client_create(&options);
        CHECK(zlink_quic_client_connect(client) == 0);
        std::atomic<bool> destroyed{false};
        std::atomic<bool> stop{false};
        std::thread poller([&] {
            zlink_quic_packet_event events[8];
            while (!stop.load()) {
                const bool was_destroyed = destroyed.load();
                const size_t count = zlink_quic_client_poll(client, events, 8);
                if (was_destroyed) CHECK(count == 0);
                for (size_t i = 0; i < count; ++i) zlink_quic_event_release(&events[i].event);
            }
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(round % 5));
        zlink_quic_client_destroy(client);
        destroyed.store(true);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        stop.store(true);
        poller.join();
    }
}

void DestroyWhileConnecting() {
    SilentUdpPort silent;
    for (int round = 0; round < 40; ++round) {
        auto options = Options(silent.port());
        const zlink_quic_client_t client = zlink_quic_client_create(&options);
        CHECK(zlink_quic_client_connect(client) == 0);
        std::this_thread::sleep_for(std::chrono::milliseconds(round % 7));
        const auto begin = std::chrono::steady_clock::now();
        zlink_quic_client_destroy(client);
        // The I/O thread is stopped by the wake-up, not by waiting for the handshake deadline.
        CHECK(std::chrono::steady_clock::now() - begin < std::chrono::seconds(2));
        zlink_quic_packet_event event{};
        CHECK(zlink_quic_client_poll(client, &event, 1) == 0);
    }
}

void ManyHandles() {
    auto options = Options(4433);
    std::vector<zlink_quic_client_t> old;
    for (int i = 0; i < 5000; ++i) {
        const zlink_quic_client_t handle = zlink_quic_client_create(&options);
        CHECK(handle != 0);
        old.push_back(handle);
        if (i % 3 != 0) {
            zlink_quic_client_destroy(handle);
        }
        // Churn: every few rounds free an older live one too.
        if (i % 50 == 0 && i) zlink_quic_client_destroy(old[size_t(i) / 2]);
    }
    // Handles that are still live work; destroyed or reused slots refuse old values.
    const uint8_t data[2] = {1, 2};
    size_t live = 0;
    for (size_t i = 0; i < old.size(); ++i) {
        const auto result = zlink_quic_client_send_unreliable(old[i], 0, 0, 1, data, sizeof data);
        if (result == ZLINK_QUIC_SUBMIT_NOT_CONNECTED) ++live;
        else CHECK(result == ZLINK_QUIC_SUBMIT_INVALID_HANDLE);
    }
    CHECK(live > 1000);
    for (auto handle : old) zlink_quic_client_destroy(handle);
    for (auto handle : old)
        CHECK(zlink_quic_client_send_unreliable(handle, 0, 0, 1, data, sizeof data) == ZLINK_QUIC_SUBMIT_INVALID_HANDLE);
}

void ConnectingHandlesChurn() {
    for (int round = 0; round < 200; ++round) {
        auto options = Options(UnusedUdpPort());
        const zlink_quic_client_t client = zlink_quic_client_create(&options);
        CHECK(zlink_quic_client_connect(client) == 0);
        if (round % 2) zlink_quic_client_close(client);
        zlink_quic_client_destroy(client);
    }
}

}  // namespace

int main() {
    SendersAgainstDestroy();
    PollAgainstDestroy();
    DestroyWhileConnecting();
    ManyHandles();
    ConnectingHandlesChurn();
    return Result("race_test");
}
