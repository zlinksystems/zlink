/* SPDX-License-Identifier: MPL-2.0 */

#include <zlink.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

static void expect (bool ok_, const char *operation_)
{
    if (!ok_) {
        const int error = zlink_errno ();
        std::fprintf (stderr, "%s failed (zlink_errno=%d: %s)\n", operation_,
                      error, zlink_strerror (error));
        std::exit (EXIT_FAILURE);
    }
}

static void *open_listener (void *context_, const char *cert_, const char *key_)
{
    void *socket = zlink_socket (context_, ZLINK_SOCKET_STREAM);
    expect (socket != nullptr, "STREAM socket");
    const auto mode = ZLINK_STREAM_RECV_MODE_PACKET;
    expect (zlink_set_stream_option (socket, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode)
              == ZLINK_CONFIG_OK,
            "set STREAM packet mode");
    const int linger = 0;
    expect (zlink_set_option (socket, ZLINK_OPT_LINGER, &linger, sizeof linger)
              == ZLINK_CONFIG_OK,
            "set linger");
    expect (zlink_set_option (socket, ZLINK_OPT_TLS_CERT, cert_, std::strlen (cert_))
              == ZLINK_CONFIG_OK,
            "set PEM certificate path");
    expect (zlink_set_option (socket, ZLINK_OPT_TLS_KEY, key_, std::strlen (key_))
              == ZLINK_CONFIG_OK,
            "set PEM private key path");
    return socket;
}

#if defined _WIN32
static void check_unassigned_address (void *socket_)
{
    zlink_socket_monitor_open_options_t options = {};
    options.events = ZLINK_EVENT_BIND_FAILED;
    void *monitor = zlink_socket_monitor_open (socket_, &options);
    expect (monitor != nullptr, "open bind failure monitor");
    expect (zlink_bind (socket_, "udp://192.0.2.1:*") == ZLINK_BIND_INTERNAL_ERROR,
            "unassigned address result");

    zlink_socket_monitor_event_t event = {};
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (2);
    auto result = zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
    while (result == ZLINK_RECV_NO_DATA && std::chrono::steady_clock::now () < deadline) {
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
        result = zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
    }
    expect (result == ZLINK_RECV_OK && event.event == ZLINK_EVENT_BIND_FAILED
              && event.value == EADDRNOTAVAIL,
            "unassigned address monitor errno");
    expect (zlink_monitor_close (&monitor) == ZLINK_CLOSE_OK, "close bind failure monitor");
}
#endif

int main (int argc_, char *argv_[])
{
    if (argc_ != 4) {
        std::fprintf (stderr, "usage: %s server.crt server.key invalid.crt\n", argv_[0]);
        return EXIT_FAILURE;
    }

    void *context = zlink_ctx_new ();
    expect (context != nullptr, "create context");
    void *listener = open_listener (context, argv_[1], argv_[2]);
    expect (zlink_bind (listener, "udp://127.0.0.1:*") == ZLINK_BIND_OK, "PEM bind");

    char endpoint[128] = {};
    size_t size = sizeof endpoint;
    expect (zlink_get_option (listener, ZLINK_OPT_LAST_ENDPOINT, endpoint, &size)
              == ZLINK_CONFIG_OK,
            "read bound endpoint");
    const char prefix[] = "udp://127.0.0.1:";
    expect (std::strncmp (endpoint, prefix, sizeof prefix - 1) == 0,
            "loopback endpoint");
    char *end = nullptr;
    const long port = std::strtol (endpoint + sizeof prefix - 1, &end, 10);
    expect (*end == '\0' && port > 0 && port <= 65535, "ephemeral port");

    void *contender = open_listener (context, argv_[1], argv_[2]);
    expect (zlink_bind (contender, endpoint) == ZLINK_BIND_ADDR_IN_USE,
            "duplicate bind result");
#if defined _WIN32
    check_unassigned_address (contender);
#endif
    expect (zlink_close (contender) == ZLINK_CLOSE_OK, "close contender");

    void *invalid = open_listener (context, argv_[3], argv_[2]);
    expect (zlink_bind (invalid, "udp://127.0.0.1:*") == ZLINK_BIND_INVALID_ARGUMENT,
            "reject malformed PEM");
    expect (zlink_close (invalid) == ZLINK_CLOSE_OK, "close invalid PEM socket");
    expect (zlink_close (listener) == ZLINK_CLOSE_OK, "close listener");
    expect (zlink_ctx_term (context) == ZLINK_CLOSE_OK, "terminate context");

    context = zlink_ctx_new ();
    expect (context != nullptr, "create fresh context");
    listener = open_listener (context, argv_[1], argv_[2]);
    expect (zlink_bind (listener, endpoint) == ZLINK_BIND_OK, "rebind released endpoint");
    expect (zlink_close (listener) == ZLINK_CLOSE_OK, "close rebound listener");
    expect (zlink_ctx_term (context) == ZLINK_CLOSE_OK, "terminate fresh context");
    std::puts ("PASS QUIC installed consumer PEM bind and rebind");
    return EXIT_SUCCESS;
}
