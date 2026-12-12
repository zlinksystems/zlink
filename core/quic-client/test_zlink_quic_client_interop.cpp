/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink_quic_client.h"
#include "stream_quic_listener_fixture.hpp"

#include <msquic.h>

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <cstdlib>

namespace
{
constexpr int wait_ms = 3000;
using clock_type = std::chrono::steady_clock;
using token_t = std::array<uint8_t, ZLINK_QUIC_CONNECT_TOKEN_BYTES>;

tls_test_files_t certificates;
void *context;
void *server;
void *monitor;
zlink_quic_client *client;
zlink_quic_client *other_client;
const QUIC_API_TABLE *api;
HQUIC registration;
HQUIC configuration;
HQUIC listener;

zlink_quic_event next_client_event ()
{
    const auto end = clock_type::now () + std::chrono::milliseconds (wait_ms);
    zlink_quic_event event = {};
    do {
        size_t count = zlink_quic_client_poll (client, &event, 1);
        TEST_ASSERT_NOT_EQUAL ((size_t) -1, count);
        if (count == 1)
            return event;
        msleep (1);
    } while (clock_type::now () < end);
    TEST_FAIL_MESSAGE ("Expected client status event");
    return event;
}

void expect_client_event (zlink_quic_event_type type_, int reason_ = 0)
{
    auto event = next_client_event ();
    TEST_ASSERT_EQUAL_INT (type_, event.type);
    TEST_ASSERT_EQUAL_INT (reason_, event.reason);
    zlink_quic_event_release (&event);
}

zlink_monitor_event_t next_server_event (uint64_t expected_)
{
    const auto end = clock_type::now () + std::chrono::milliseconds (wait_ms);
    zlink_monitor_event_t event = {};
    do {
        const auto result = zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
        if (result == ZLINK_RECV_OK) {
            TEST_ASSERT_EQUAL_UINT64 (expected_, event.event);
            return event;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, result);
        msleep (1);
    } while (clock_type::now () < end);
    TEST_FAIL_MESSAGE ("Expected S1 STREAM monitor event");
    return event;
}

uint16_t bind_core_listener (int cap_ = 0)
{
    open_stream_quic_test_listener (context, server, monitor, certificates, wait_ms);
    if (cap_)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
          server, ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS, &cap_, sizeof cap_));
    char endpoint[MAX_SOCKET_STRING];
    test_bind (server, "udp://127.0.0.1:*", endpoint, sizeof endpoint);
    return static_cast<uint16_t> (atoi (strrchr (endpoint, ':') + 1));
}

void connect_client (uint16_t port_, const char *name_, const char *ca_, const token_t &token_)
{
    const zlink_quic_client_config config = {sizeof config, "127.0.0.1", port_, name_, ca_};
    client = zlink_quic_client_create (&config);
    TEST_ASSERT_NOT_NULL (client);
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_connect (client, token_.data (), token_.size ()));
}

void test_first_packet ()
{
    const uint16_t port = bind_core_listener ();
    token_t submitted;
    for (size_t i = 0; i < submitted.size (); ++i)
        submitted[i] = static_cast<uint8_t> (i * 7 + i / 256);
    const auto expected = submitted;
    connect_client (port, nullptr, certificates.ca_cert.c_str (), submitted);
    submitted.fill (0);

    next_server_event (ZLINK_EVENT_ACCEPTED);
    const auto rid = next_server_event (ZLINK_EVENT_CONNECTION_READY).routing_id;
    zlink_msg_t header, body;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&header));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&body));
    const zlink_routing_id_t *source = nullptr;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_stream_recv_packet (
      server, &source, &header, &body, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (rid.size, source->size);
    TEST_ASSERT_EQUAL_MEMORY (rid.data, source->data, rid.size);
    TEST_ASSERT_EQUAL_UINT64 (0, zlink_msg_size (&header));
    TEST_ASSERT_EQUAL_UINT64 (expected.size (), zlink_msg_size (&body));
    TEST_ASSERT_EQUAL_MEMORY (expected.data (), zlink_msg_data (&body), expected.size ());
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&header));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&body));
    expect_client_event (ZLINK_QUIC_CONNECTED);

    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    next_server_event (ZLINK_EVENT_DISCONNECTED);
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CLOSED_BY_APP);
    zlink_quic_event event;
    TEST_ASSERT_EQUAL_UINT (0, zlink_quic_client_poll (client, &event, 1));
}

void test_peer_close ()
{
    connect_client (bind_core_listener (), nullptr, certificates.ca_cert.c_str (), {});
    next_server_event (ZLINK_EVENT_ACCEPTED);
    const auto ready = next_server_event (ZLINK_EVENT_CONNECTION_READY);
    expect_client_event (ZLINK_QUIC_CONNECTED);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect_rid (server, &ready.routing_id));
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CLOSED_BY_PEER);
}

void test_refused ()
{
    const uint16_t port = bind_core_listener (1);
    connect_client (port, nullptr, certificates.ca_cert.c_str (), {});
    expect_client_event (ZLINK_QUIC_CONNECTED);
    other_client = client;
    connect_client (port, nullptr, certificates.ca_cert.c_str (), {});
    auto event = next_client_event ();
    TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_DISCONNECTED, event.type);
    TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_REFUSED, event.reason);
    TEST_ASSERT_EQUAL_UINT (1, event.denied);
    zlink_quic_event_release (&event);
}

void test_system_trust ()
{
    // This case runs last. Set the default trust file before starting its workers.
    TEST_ASSERT_EQUAL_INT (0, setenv ("SSL_CERT_FILE", certificates.ca_cert.c_str (), 1));
    connect_client (bind_core_listener (), "localhost", nullptr, {});
    next_server_event (ZLINK_EVENT_ACCEPTED);
    next_server_event (ZLINK_EVENT_CONNECTION_READY);
    expect_client_event (ZLINK_QUIC_CONNECTED);
    zlink_quic_client_destroy (&client);
    TEST_ASSERT_NULL (client);
    next_server_event (ZLINK_EVENT_DISCONNECTED);
}

void test_wrong_ca ()
{
    // The fixture leaf is a valid PEM with a different trust identity from the issuer.
    connect_client (bind_core_listener (), "localhost", certificates.server_cert.c_str (), {});
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CERT_VERIFY_FAILED);
}

void test_wrong_name ()
{
    connect_client (bind_core_listener (), "wrong.example", certificates.ca_cert.c_str (), {});
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CERT_VERIFY_FAILED);
}

QUIC_STATUS QUIC_API on_connection (HQUIC handle_, void *, QUIC_CONNECTION_EVENT *event_)
{
    if (event_->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE)
        api->ConnectionClose (handle_);
    return QUIC_STATUS_SUCCESS;
}

QUIC_STATUS QUIC_API on_listener (HQUIC, void *, QUIC_LISTENER_EVENT *event_)
{
    if (event_->Type != QUIC_LISTENER_EVENT_NEW_CONNECTION)
        return QUIC_STATUS_SUCCESS;
    const HQUIC handle = event_->NEW_CONNECTION.Connection;
    api->SetCallbackHandler (handle, reinterpret_cast<void *> (on_connection), nullptr);
    return api->ConnectionSetConfiguration (handle, configuration);
}

uint16_t start_raw_listener (const char *alpn_, bool datagram_)
{
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, MsQuicOpen2 (&api));
    const QUIC_REGISTRATION_CONFIG config = {"zlink-quic-interop", QUIC_EXECUTION_PROFILE_LOW_LATENCY};
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->RegistrationOpen (&config, &registration));
    QUIC_SETTINGS settings = {};
    settings.IsSet.DatagramReceiveEnabled = TRUE;
    settings.DatagramReceiveEnabled = datagram_;
    const QUIC_BUFFER protocol = {static_cast<uint32_t> (strlen (alpn_)),
                                  reinterpret_cast<uint8_t *> (const_cast<char *> (alpn_))};
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConfigurationOpen (
      registration, &protocol, 1, &settings, sizeof settings, nullptr, &configuration));
    QUIC_CERTIFICATE_FILE files = {certificates.server_key.c_str (), certificates.server_cert.c_str ()};
    QUIC_CREDENTIAL_CONFIG credentials = {};
    credentials.Type = QUIC_CREDENTIAL_TYPE_CERTIFICATE_FILE;
    credentials.CertificateFile = &files;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConfigurationLoadCredential (
      configuration, &credentials));
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ListenerOpen (
      registration, on_listener, nullptr, &listener));
    QUIC_ADDR address = {};
    QuicAddrSetFamily (&address, QUIC_ADDRESS_FAMILY_INET);
    QuicAddrSetToLoopback (&address);
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ListenerStart (listener, &protocol, 1, &address));
    uint32_t length = sizeof address;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->GetParam (
      listener, QUIC_PARAM_LISTENER_LOCAL_ADDRESS, &length, &address));
    return QuicAddrGetPort (&address);
}

void test_wrong_alpn ()
{
    connect_client (start_raw_listener ("different-protocol", true), nullptr,
                    certificates.ca_cert.c_str (), {});
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_ALPN_MISMATCH);
}

void test_no_datagram ()
{
    connect_client (start_raw_listener ("zlink-stream/1", false), nullptr,
                    certificates.ca_cert.c_str (), {});
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_NO_DATAGRAM);
}

void test_closed_port ()
{
    const int fd = socket (AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    TEST_ASSERT_GREATER_OR_EQUAL (0, fd);
    sockaddr_in address = {};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    TEST_ASSERT_EQUAL_INT (0, bind (fd, reinterpret_cast<sockaddr *> (&address), sizeof address));
    socklen_t length = sizeof address;
    TEST_ASSERT_EQUAL_INT (0, getsockname (fd, reinterpret_cast<sockaddr *> (&address), &length));
    TEST_ASSERT_EQUAL_INT (0, close (fd));
    connect_client (ntohs (address.sin_port), nullptr, certificates.ca_cert.c_str (), {});
    // Linux delivers loopback ICMP port unreachable to the connected UDP socket.
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_NETWORK_ERROR);
}
}

void setUp ()
{
    certificates = make_tls_test_files ();
}

void tearDown ()
{
    zlink_quic_client_destroy (&client);
    zlink_quic_client_destroy (&other_client);
    if (listener)
        api->ListenerClose (listener);
    if (configuration)
        api->ConfigurationClose (configuration);
    if (registration) {
        api->RegistrationShutdown (registration, QUIC_CONNECTION_SHUTDOWN_FLAG_SILENT, 0);
        api->RegistrationClose (registration);
    }
    if (api)
        MsQuicClose (api);
    listener = configuration = registration = nullptr;
    api = nullptr;
    if (monitor)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    if (server)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (server));
    if (context)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (context));
    monitor = server = context = nullptr;
    cleanup_tls_test_files (certificates);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_first_packet);
    RUN_TEST (test_peer_close);
    RUN_TEST (test_refused);
    RUN_TEST (test_wrong_ca);
    RUN_TEST (test_wrong_name);
    RUN_TEST (test_wrong_alpn);
    RUN_TEST (test_no_datagram);
    RUN_TEST (test_closed_port);
    RUN_TEST (test_system_trust);
    return UNITY_END ();
}
