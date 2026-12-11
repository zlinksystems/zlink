/* SPDX-License-Identifier: MPL-2.0 */

// Argument and state errors, with no server: before connect, send and send_unreliable report
// NOT_CONNECTED / ENOTCONN, and the argument table of spec 08-stream 4.1 holds.

#include <cerrno>
#include <vector>

#include "runtime/sockets/stream/unreliable_channel_queue.hpp"
#include "test_support.hpp"

using namespace test;

namespace {

void CreateArguments() {
    auto good = Options(4433);
    zlink_quic_client_t handle = zlink_quic_client_create(&good);
    CHECK(handle != 0);
    zlink_quic_client_destroy(handle);

    CHECK(zlink_quic_client_create(nullptr) == 0);
    auto no_host = good;
    no_host.host = nullptr;
    CHECK(zlink_quic_client_create(&no_host) == 0);
    auto empty_host = good;
    empty_host.host = "";
    CHECK(zlink_quic_client_create(&empty_host) == 0);
    auto no_port = good;
    no_port.port = 0;
    CHECK(zlink_quic_client_create(&no_port) == 0);
    auto short_struct = good;
    short_struct.struct_size = 8;
    CHECK(zlink_quic_client_create(&short_struct) == 0);
}

void BeforeConnect() {
    auto options = Options(UnusedUdpPort());
    const zlink_quic_client_t handle = zlink_quic_client_create(&options);
    std::vector<uint8_t> body(zlink::unreliable::MaxPayloadBytes + 1, 7);

    errno = 0;
    CHECK(zlink_quic_client_send(handle, body.data(), 10) == -1);
    CHECK(errno == ENOTCONN);
    errno = 0;
    CHECK(zlink_quic_client_send(handle, nullptr, 10) == -1);
    CHECK(errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_send(handle, body.data(), 64 * 1024 + 1) == -1);
    CHECK(errno == EMSGSIZE);

    // A valid unreliable submit before the connection exists.
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(handle, 3, 0, 1, body.data(), 890) == ZLINK_QUIC_SUBMIT_NOT_CONNECTED);
    CHECK(errno == ENOTCONN);

    // Table rows of spec 08-stream 4.1.
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(handle, 0, 0, 1, body.data(), zlink::unreliable::MaxPayloadBytes + 1) == ZLINK_QUIC_SUBMIT_MESSAGE_TOO_LARGE);
    CHECK(errno == EMSGSIZE);
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(handle, 0, 0, 1, nullptr, 10) == ZLINK_QUIC_SUBMIT_INVALID_ARGUMENT);
    CHECK(errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(handle, 0, 0, 1, body.data(), 0) == ZLINK_QUIC_SUBMIT_INVALID_ARGUMENT);
    CHECK(errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(handle, 0, 0, 0, body.data(), 10) == ZLINK_QUIC_SUBMIT_INVALID_ARGUMENT);
    CHECK(errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(handle, 0, 0, 11, body.data(), 10) == ZLINK_QUIC_SUBMIT_INVALID_ARGUMENT);
    CHECK(errno == EINVAL);
    // header_length == body_size is allowed (empty payload); only the connection state refuses it.
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(handle, 0, 0, 10, body.data(), 10) == ZLINK_QUIC_SUBMIT_NOT_CONNECTED);
    CHECK(errno == ENOTCONN);

    zlink_quic_client_destroy(handle);
}

void ConnectTwice() {
    auto options = Options(UnusedUdpPort());
    const zlink_quic_client_t handle = zlink_quic_client_create(&options);
    CHECK(zlink_quic_client_connect(handle) == 0);
    CHECK(zlink_quic_client_connect(handle) == -1);
    zlink_quic_client_destroy(handle);
}

}  // namespace

int main() {
    CreateArguments();
    BeforeConnect();
    ConnectTwice();
    return Result("argument_test");
}
