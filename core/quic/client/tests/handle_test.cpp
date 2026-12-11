/* SPDX-License-Identifier: MPL-2.0 */

// Handle lifetime: a freed, reused or forged handle is refused with no memory access, destroy and
// close are safe to repeat.

#include <cerrno>
#include <chrono>
#include <thread>

#include "test_support.hpp"

using namespace test;

namespace {

void ExpectRefused(zlink_quic_client_t handle) {
    const uint8_t data[4] = {1, 2, 3, 4};
    errno = 0;
    CHECK(zlink_quic_client_connect(handle) == -1);
    CHECK(errno == EFAULT);
    errno = 0;
    CHECK(zlink_quic_client_send(handle, data, sizeof data) == -1);
    CHECK(errno == EFAULT);
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(handle, 0, 0, 1, data, sizeof data) == ZLINK_QUIC_SUBMIT_INVALID_HANDLE);
    CHECK(errno == EFAULT);
    zlink_quic_packet_event event{};
    CHECK(zlink_quic_client_poll(handle, &event, 1) == 0);
    const zlink_quic_stats stats = zlink_quic_client_get_stats(handle);
    CHECK(stats.udp_sent == 0 && stats.datagram_accepted == 0 && stats.unreliable_replaced == 0);
    zlink_quic_client_close(handle);
    zlink_quic_client_destroy(handle);
}

void FreedHandle() {
    auto options = Options(UnusedUdpPort());
    const zlink_quic_client_t handle = zlink_quic_client_create(&options);
    CHECK(handle != 0);
    zlink_quic_client_destroy(handle);
    ExpectRefused(handle);
    zlink_quic_client_destroy(handle);  // twice
}

void ReusedSlot() {
    auto options = Options(UnusedUdpPort());
    const zlink_quic_client_t first = zlink_quic_client_create(&options);
    zlink_quic_client_destroy(first);
    const zlink_quic_client_t second = zlink_quic_client_create(&options);
    CHECK(second != 0 && second != first);
    // The slot is reused (same low half) but the generation differs.
    CHECK((first & 0xffffffffu) == (second & 0xffffffffu));
    CHECK((first >> 32) != (second >> 32));
    ExpectRefused(first);
    const uint8_t data[2] = {1, 2};
    // The new handle is alive: not connected, but not an invalid handle.
    CHECK(zlink_quic_client_send_unreliable(second, 0, 0, 1, data, sizeof data) == ZLINK_QUIC_SUBMIT_NOT_CONNECTED);
    zlink_quic_client_destroy(second);
    ExpectRefused(second);
}

void ForgedHandles() {
    ExpectRefused(0);
    ExpectRefused(1);
    ExpectRefused(0xdeadbeefdeadbeefull);
    ExpectRefused(~0ull);
    ExpectRefused(0x100000001ull);
}

void CloseAndDestroyTwice() {
    const uint16_t port = UnusedUdpPort();
    auto options = Options(port);
    const zlink_quic_client_t handle = zlink_quic_client_create(&options);
    zlink_quic_client_close(handle);  // never connected: nothing happens
    CHECK(zlink_quic_client_connect(handle) == 0);
    zlink_quic_client_close(handle);
    zlink_quic_client_close(handle);  // twice
    Seen seen;
    CHECK(WaitDisconnected(handle, seen, std::chrono::seconds(10)));
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    Collect(handle, seen);
    CHECK(seen.disconnected == 1);
    CHECK(seen.connected == 0);
    zlink_quic_client_destroy(handle);
    zlink_quic_client_destroy(handle);  // twice
    ExpectRefused(handle);
}

}  // namespace

int main() {
    FreedHandle();
    ReusedSlot();
    ForgedHandles();
    CloseAndDestroyTwice();
    return Result("handle_test");
}
