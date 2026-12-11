/* SPDX-License-Identifier: MPL-2.0 */

// DISCONNECTED exactly once, with the right reason and fallback flag, and never a CONNECTED, when
// nothing answers: an unreachable port, a silent port, a name that does not resolve.

#include <cerrno>
#include <chrono>
#include <thread>

#include "test_support.hpp"

using namespace test;

namespace {

void ExpectOnceAfter(zlink_quic_client_t client, Seen &seen) {
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    Collect(client, seen);
    CHECK(seen.disconnected == 1);
    CHECK(seen.connected == 0);
    CHECK(seen.messages == 0);
    // After DISCONNECTED the connection is gone for every send.
    const uint8_t data[2] = {1, 2};
    errno = 0;
    CHECK(zlink_quic_client_send(client, data, sizeof data) == -1);
    CHECK(errno == ENOTCONN);
    CHECK(zlink_quic_client_send_unreliable(client, 0, 0, 1, data, sizeof data) == ZLINK_QUIC_SUBMIT_NOT_CONNECTED);
}

void UnreachablePort() {
    auto options = Options(UnusedUdpPort());
    const zlink_quic_client_t client = zlink_quic_client_create(&options);
    CHECK(zlink_quic_client_connect(client) == 0);
    Seen seen;
    CHECK(WaitDisconnected(client, seen, std::chrono::seconds(15)));
    CHECK(seen.fallback_allowed == 1);
    CHECK(seen.reason == ZLINK_QUIC_NETWORK_UNREACHABLE || seen.reason == ZLINK_QUIC_HANDSHAKE_TIMEOUT ||
          seen.reason == ZLINK_QUIC_SOCKET_ERROR);
    ExpectOnceAfter(client, seen);
    zlink_quic_client_destroy(client);
}

void SilentPort() {
    SilentUdpPort silent;
    auto options = Options(silent.port());
    const zlink_quic_client_t client = zlink_quic_client_create(&options);
    CHECK(zlink_quic_client_connect(client) == 0);
    Seen seen;
    // The module's handshake deadline is 10 s; no ICMP error comes from a bound socket.
    CHECK(WaitDisconnected(client, seen, std::chrono::seconds(30)));
    CHECK(seen.reason == ZLINK_QUIC_HANDSHAKE_TIMEOUT);
    CHECK(seen.fallback_allowed == 1);
    ExpectOnceAfter(client, seen);
    zlink_quic_client_destroy(client);
}

void UnresolvableHost() {
    auto options = Options(4433, "no-such-host.invalid");
    const zlink_quic_client_t client = zlink_quic_client_create(&options);
    CHECK(zlink_quic_client_connect(client) == 0);
    Seen seen;
    CHECK(WaitDisconnected(client, seen, std::chrono::seconds(30)));
    CHECK(seen.reason == ZLINK_QUIC_RESOLVE_FAILED);
    CHECK(seen.fallback_allowed == 1);
    ExpectOnceAfter(client, seen);
    zlink_quic_client_destroy(client);
}

void CloseWhileConnecting() {
    SilentUdpPort silent;
    auto options = Options(silent.port());
    const zlink_quic_client_t client = zlink_quic_client_create(&options);
    CHECK(zlink_quic_client_connect(client) == 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    zlink_quic_client_close(client);
    Seen seen;
    // Closing period is three PTO from now; bounded well under the handshake timeout.
    CHECK(WaitDisconnected(client, seen, std::chrono::seconds(15)));
    CHECK(seen.reason == ZLINK_QUIC_LOCAL_CLOSE);
    CHECK(seen.fallback_allowed == 0);
    ExpectOnceAfter(client, seen);
    zlink_quic_client_destroy(client);
}

}  // namespace

int main() {
    UnreachablePort();
    UnresolvableHost();
    CloseWhileConnecting();
    SilentPort();
    return Result("disconnect_test");
}
