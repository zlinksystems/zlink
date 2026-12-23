/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"

#define QUIC_API_ENABLE_PREVIEW_FEATURES 1
#include <msquic.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <functional>
#include <string>
#include <vector>

namespace
{
using clock_type = std::chrono::steady_clock;
const char alpn[] = "zlink-stream/1";
const char bind_address[] = "udp://127.0.0.1:*";
constexpr int wait_ms = 3000;
// Send keepalive PINGs every 5 s, one sixth of MsQuic's 30 s default idle
// (core/third_party/msquic/src/core/quicdef.h:330), during sequential fill and drain.
constexpr uint32_t limit_keepalive_ms = 5000;

enum class idle_probe_t { off, with_keepalive, without_keepalive };

QUIC_BUFFER protocol (const char *name_)
{
    return {static_cast<uint32_t> (strlen (name_)),
            reinterpret_cast<uint8_t *> (const_cast<char *> (name_))};
}

void wait_until (const std::function<bool ()> &ready_)
{
    const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    do {
        if (ready_ ())
            return;
        msleep (1);
    } while (clock_type::now () < deadline);
    TEST_FAIL_MESSAGE ("Timed out waiting for QUIC or monitor progress");
}

struct client_t
{
    HQUIC configuration = nullptr;
    HQUIC connection = nullptr;
    HQUIC stream = nullptr;
    std::atomic<bool> connected{false};
    std::atomic<bool> stopped{false};
    QUIC_STATUS transport_error = QUIC_STATUS_SUCCESS;
    bool close_on_connect = false;
    std::atomic<unsigned> acknowledged{0};

    static QUIC_STATUS QUIC_API on_connection (
      HQUIC handle_, void *context_, QUIC_CONNECTION_EVENT *event_);

    static QUIC_STATUS QUIC_API on_stream (
      HQUIC, void *context_, QUIC_STREAM_EVENT *event_)
    {
        auto &self = *static_cast<client_t *> (context_);
        if (event_->Type == QUIC_STREAM_EVENT_SEND_COMPLETE
            && !event_->SEND_COMPLETE.Canceled)
            ++self.acknowledged;
        return QUIC_STATUS_SUCCESS;
    }
};

void *context;
void *server;
void *monitor;
const QUIC_API_TABLE *quic;
HQUIC registration;
client_t clients[2];
std::deque<client_t> limit_clients;
int connection_limit = 32;
idle_probe_t idle_probe = idle_probe_t::off;
tls_test_files_t tls_files;
uint16_t port;
fd_t relay;

QUIC_STATUS QUIC_API client_t::on_connection (
  HQUIC handle_, void *context_, QUIC_CONNECTION_EVENT *event_)
{
    auto &self = *static_cast<client_t *> (context_);
    if (event_->Type == QUIC_CONNECTION_EVENT_CONNECTED) {
        self.connected = true;
        if (self.close_on_connect)
            quic->ConnectionShutdown (handle_, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 0);
    }
    if (event_->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_TRANSPORT)
        self.transport_error = event_->SHUTDOWN_INITIATED_BY_TRANSPORT.Status;
    if (event_->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE)
        self.stopped = true;
    return QUIC_STATUS_SUCCESS;
}

void reset_client (client_t &client_)
{
    if (client_.stream)
        quic->StreamClose (client_.stream);
    if (client_.connection)
        quic->ConnectionClose (client_.connection);
    if (client_.configuration)
        quic->ConfigurationClose (client_.configuration);
    client_.stream = client_.connection = client_.configuration = nullptr;
    client_.connected = client_.stopped = false;
    client_.transport_error = QUIC_STATUS_SUCCESS;
    client_.close_on_connect = false;
    client_.acknowledged = 0;
}

void close_server ()
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (server));
    server = nullptr;
}

void terminate_context ()
{
    if (monitor)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (context));
    context = nullptr;
}

void open_client_configuration (client_t &client_, const char *alpn_,
                                bool datagrams_, uint32_t version_,
                                QUIC_SETTINGS settings_ = {})
{
    auto name = protocol (alpn_);
    settings_.IsSet.DatagramReceiveEnabled = TRUE;
    settings_.DatagramReceiveEnabled = datagrams_;
    settings_.IsSet.SendBufferingEnabled = TRUE;
    settings_.SendBufferingEnabled = FALSE;
    TEST_ASSERT_EQUAL_UINT (
      QUIC_STATUS_SUCCESS,
      quic->ConfigurationOpen (registration, &name, 1, &settings_, sizeof settings_,
                               nullptr, &client_.configuration));
    if (version_) {
        const QUIC_VERSION_SETTINGS versions = {
          &version_, &version_, &version_, 1, 1, 1};
        TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, quic->SetParam (
          client_.configuration, QUIC_PARAM_CONFIGURATION_VERSION_SETTINGS,
          sizeof versions, &versions));
    }
    QUIC_CREDENTIAL_CONFIG credentials = {};
    credentials.Flags = QUIC_CREDENTIAL_FLAG_CLIENT
                        | QUIC_CREDENTIAL_FLAG_NO_CERTIFICATE_VALIDATION;
    TEST_ASSERT_EQUAL_UINT (
      QUIC_STATUS_SUCCESS,
      quic->ConfigurationLoadCredential (client_.configuration, &credentials));
}

void start_client_connection (client_t &client_, HQUIC configuration_, uint16_t port_)
{
    TEST_ASSERT_EQUAL_UINT (
      QUIC_STATUS_SUCCESS,
      quic->ConnectionOpen (registration, client_t::on_connection, &client_,
                            &client_.connection));
    TEST_ASSERT_TRUE (QUIC_SUCCEEDED (
      quic->ConnectionStart (client_.connection, configuration_,
                             QUIC_ADDRESS_FAMILY_INET, "127.0.0.1",
                             port_ ? port_ : port)));
}

void start_client (client_t &client_, const char *alpn_ = alpn,
                   bool datagrams_ = true, uint16_t port_ = 0,
                   uint32_t version_ = 0)
{
    open_client_configuration (client_, alpn_, datagrams_, version_);
    start_client_connection (client_, client_.configuration, port_);
}

void bind_server (int linger_ = 0, int cap_ = 0, bool client_cert_ = false)
{
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server, ZLINK_OPT_LINGER, &linger_, sizeof linger_));
    if (cap_)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
          server, ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS, &cap_, sizeof cap_));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_TLS_CERT, tls_files.server_cert.data (), tls_files.server_cert.size ()));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_TLS_KEY, tls_files.server_key.data (), tls_files.server_key.size ()));

    if (client_cert_) {
        const int required = 1;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          server, ZLINK_OPT_TLS_REQUIRE_CLIENT_CERT, &required, sizeof required));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          server, ZLINK_OPT_TLS_CA, tls_files.ca_cert.data (), tls_files.ca_cert.size ()));
    }
    zlink_socket_monitor_open_options_t options = {};
    options.events = ZLINK_EVENT_ACCEPTED | ZLINK_EVENT_CONNECTION_READY
                     | ZLINK_EVENT_HANDSHAKE_FAILED_NO_DETAIL
                     | ZLINK_EVENT_HANDSHAKE_FAILED_AUTH
                     | ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL | ZLINK_EVENT_DISCONNECTED;
    monitor = zlink_socket_monitor_open (server, &options);
    TEST_ASSERT_NOT_NULL (monitor);
    char endpoint[MAX_SOCKET_STRING];
    test_bind (server, bind_address, endpoint, sizeof endpoint);
    port = static_cast<uint16_t> (atoi (strrchr (endpoint, ':') + 1));
    TEST_ASSERT_NOT_EQUAL (0, port);
}

zlink_monitor_event_t next_event ()
{
    zlink_monitor_event_t event = {};
    wait_until ([&] {
        const auto rc = zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
        if (rc == ZLINK_RECV_NO_DATA)
            return false;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
        return true;
    });
    return event;
}

zlink_monitor_event_t expect_event (uint64_t type_)
{
    const auto event = next_event ();
    TEST_ASSERT_EQUAL_UINT (type_, event.event);
    return event;
}

void expect_quiet ()
{
    const auto deadline = clock_type::now () + std::chrono::milliseconds (150);
    do {
        zlink_monitor_event_t event = {};
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_NO_DATA,
          zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT));
        msleep (1);
    } while (clock_type::now () < deadline);
}

zlink_routing_id_t check_ready (const zlink_monitor_event_t &accepted,
                                const zlink_monitor_event_t &ready,
                                uint64_t count_ = 1)
{
    TEST_ASSERT_EQUAL_UINT (ZLINK_EVENT_CONNECTION_READY, ready.event);
    TEST_ASSERT_NOT_EQUAL (0, accepted.connection_id);
    TEST_ASSERT_EQUAL_UINT64 (accepted.connection_id, ready.connection_id);
    TEST_ASSERT_EQUAL_UINT64 (count_, ready.value);
    TEST_ASSERT_TRUE (ready.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE);
    TEST_ASSERT_EQUAL_UINT (4, ready.routing_id.size);
    return ready.routing_id;
}

zlink_routing_id_t expect_ready (uint64_t count_ = 1)
{
    const auto accepted = expect_event (ZLINK_EVENT_ACCEPTED);
    TEST_ASSERT_EQUAL_UINT (0, accepted.routing_id.size);
    return check_ready (accepted, expect_event (ZLINK_EVENT_CONNECTION_READY), count_);
}

void check_ready_count_zero (const zlink_monitor_event_t &ready)
{
    TEST_ASSERT_EQUAL_UINT (ZLINK_EVENT_CONNECTION_READY, ready.event);
    TEST_ASSERT_EQUAL_UINT64 (0, ready.value);
    TEST_ASSERT_FALSE (ready.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE);
}

void expect_ready_count_zero ()
{
    // A close by the peer ends the connection before its route: DISCONNECTED comes first and the
    // new ready-peer count follows once.
    check_ready_count_zero (next_event ());
}

void expect_failure ()
{
    const auto failed = expect_event (ZLINK_EVENT_HANDSHAKE_FAILED_NO_DETAIL);
    TEST_ASSERT_EQUAL_UINT (EPROTO, failed.value);
    TEST_ASSERT_EQUAL_UINT (0, failed.routing_id.size);
    expect_quiet ();
}

void test_ready_and_disconnect ()
{
    bind_server ();
    start_client (clients[0]);
    const auto rid = expect_ready ();
    uint32_t version = 0;
    uint32_t size = sizeof version;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, quic->GetParam (
      clients[0].connection, QUIC_PARAM_CONN_QUIC_VERSION, &size, &version));
    TEST_ASSERT_EQUAL_UINT32 (1, version);
    QUIC_HANDSHAKE_INFO handshake = {};
    size = sizeof handshake;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, quic->GetParam (
      clients[0].connection, QUIC_PARAM_TLS_HANDSHAKE_INFO, &size, &handshake));
    TEST_ASSERT_EQUAL_UINT (QUIC_TLS_PROTOCOL_1_3, handshake.TlsProtocolVersion);
    quic->ConnectionShutdown (clients[0].connection, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 0);
    const auto disconnected = expect_event (ZLINK_EVENT_DISCONNECTED);
    TEST_ASSERT_EQUAL_UINT (rid.size, disconnected.routing_id.size);
    TEST_ASSERT_EQUAL_MEMORY (rid.data, disconnected.routing_id.data, rid.size);
    expect_ready_count_zero ();
    zlink_msg_t message;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&message, 1));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, zlink_send_rid (
      server, &rid, &message, 1, ZLINK_SEND_FLAGS_DONTWAIT, nullptr, nullptr));
    TEST_ASSERT_EQUAL_INT (EHOSTUNREACH, zlink_errno ());
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&message));

    const unsigned char body[] = {0};
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, zlink_stream_send_unreliable (
      server, &rid, 0, 0, sizeof body, body, sizeof body));
    TEST_ASSERT_EQUAL_INT (ENOTCONN, zlink_errno ());
    expect_quiet ();
}

void test_unbind_closes_connection_and_releases_port ()
{
    // With a zero LINGER the listener ends its connections without telling the client.
    bind_server (1000);
    start_client (clients[0]);
    const auto rid = expect_ready ();
    const auto endpoint = "udp://127.0.0.1:" + std::to_string (port);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_unbind (server, endpoint.c_str ()));
    // socket/README.ko.md, zlink_unbind: the same address can be bound as soon as the call returns.
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (server, endpoint.c_str ()));

    wait_until ([] { return clients[0].stopped.load (); });

    // Both the end of the route and the end of the connection report the ready-peer count, so a
    // local close reports it once or twice, before or after DISCONNECTED. 06-monitoring.ko.md sets
    // neither the number of these reports nor their order.
    start_client (clients[1]);
    unsigned disconnected = 0;
    auto event = next_event ();
    for (; event.event != ZLINK_EVENT_ACCEPTED; event = next_event ()) {
        if (event.event != ZLINK_EVENT_DISCONNECTED) {
            check_ready_count_zero (event);
            continue;
        }
        ++disconnected;
        TEST_ASSERT_EQUAL_UINT (rid.size, event.routing_id.size);
        TEST_ASSERT_EQUAL_MEMORY (rid.data, event.routing_id.data, rid.size);
    }
    TEST_ASSERT_EQUAL_UINT (1, disconnected);
    check_ready (event, expect_event (ZLINK_EVENT_CONNECTION_READY));
    TEST_ASSERT_FALSE (clients[1].stopped);

    const unsigned char body[] = {0};
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, zlink_stream_send_unreliable (
      server, &rid, 0, 0, sizeof body, body, sizeof body));
    TEST_ASSERT_EQUAL_INT (ENOTCONN, zlink_errno ());
}

void test_alpn_mismatch ()
{
    bind_server ();
    start_client (clients[0], "other/1");
    wait_until ([] { return clients[0].stopped.load (); });
    TEST_ASSERT_FALSE (clients[0].connected);
    expect_quiet ();
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_ALPN_NEG_FAILURE, clients[0].transport_error);
}

void test_reject_non_v1 ()
{
    bind_server ();
    const uint32_t versions[] = {0x6b3343cf, 0xff00001d}; // QUIC v2 and draft-29.
    for (size_t i = 0; i < 2; ++i) {
        start_client (clients[i], alpn, true, 0, versions[i]);
        wait_until ([i] { return clients[i].stopped.load () || clients[i].connected.load (); });
        TEST_ASSERT_FALSE (clients[i].connected);
        TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_VER_NEG_ERROR, clients[i].transport_error);
    }
    expect_quiet ();
}

// With a limit of one connection, a new client is admitted only after the
// closed connection has released its slot. The listener releases it after it
// queued the route's disconnect command, so every event of the closed
// connection is already in the monitor when the probe becomes ready.
void connect_when_slot_is_free (client_t &probe_)
{
    const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    do {
        start_client (probe_);
        wait_until ([&] { return probe_.stopped.load () || probe_.connected.load (); });
        if (probe_.connected)
            return;
        reset_client (probe_);
    } while (clock_type::now () < deadline);
    TEST_FAIL_MESSAGE ("The closed QUIC connection never released its slot");
}

std::string local_endpoint (const client_t &client_)
{
    QUIC_ADDR address = {};
    uint32_t size = sizeof address;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, quic->GetParam (
      client_.connection, QUIC_PARAM_CONN_LOCAL_ADDRESS, &size, &address));
    return "udp://127.0.0.1:" + std::to_string (ntohs (address.Ipv4.sin_port));
}

void test_close_on_connect ()
{
    bind_server (0, 1);
    clients[0].close_on_connect = true;
    start_client (clients[0]);
    wait_until ([] { return clients[0].stopped.load (); });
    TEST_ASSERT_TRUE (clients[0].connected);

    auto &probe = clients[1];
    connect_when_slot_is_free (probe);
    const auto probe_endpoint = local_endpoint (probe);
    std::vector<zlink_monitor_event_t> closed;
    zlink_monitor_event_t probe_accepted = next_event ();
    while (probe_accepted.event != ZLINK_EVENT_ACCEPTED
           || probe_endpoint != probe_accepted.remote_addr) {
        closed.push_back (probe_accepted);
        probe_accepted = next_event ();
    }
    check_ready (probe_accepted, expect_event (ZLINK_EVENT_CONNECTION_READY));
    expect_quiet ();

    // ACCEPTED precedes socket admission. A connection closed before the
    // socket assigns a RID reports nothing more; one that got a RID reports
    // READY, DISCONNECTED for the same RID and the ready count 0. A READY
    // without the matching DISCONNECTED is a failure.
    if (closed.empty ())
        return;
    TEST_ASSERT_EQUAL_UINT (ZLINK_EVENT_ACCEPTED, closed[0].event);
    TEST_ASSERT_EQUAL_UINT (0, closed[0].routing_id.size);
    if (closed.size () == 1)
        return;
    TEST_ASSERT_EQUAL_UINT_MESSAGE (4, closed.size (),
                                    "closed connection reported a partial event set");
    const auto rid = check_ready (closed[0], closed[1]);
    TEST_ASSERT_EQUAL_UINT (ZLINK_EVENT_DISCONNECTED, closed[2].event);
    TEST_ASSERT_EQUAL_UINT (rid.size, closed[2].routing_id.size);
    TEST_ASSERT_EQUAL_MEMORY (rid.data, closed[2].routing_id.data, rid.size);
    TEST_ASSERT_EQUAL_UINT (ZLINK_EVENT_CONNECTION_READY, closed[3].event);
    TEST_ASSERT_EQUAL_UINT64 (0, closed[3].value);
    TEST_ASSERT_FALSE (closed[3].flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE);
}

void test_datagram_required ()
{
    bind_server ();
    start_client (clients[0], alpn, false);
    wait_until ([] { return clients[0].stopped.load (); });
    expect_failure ();
}

void test_missing_client_certificate ()
{
    bind_server (0, 0, true);
    start_client (clients[0]);
    const auto failed = expect_event (ZLINK_EVENT_HANDSHAKE_FAILED_AUTH);
    TEST_ASSERT_EQUAL_UINT (EACCES, failed.value);
    TEST_ASSERT_EQUAL_UINT (0, failed.routing_id.size);
    expect_quiet ();
}

// Embedded Linux MsQuic exposes only the fixture client's counters here; the
// shared Windows library counts the server's connections as well.
#ifdef ZLINK_MSQUIC_SHARED_LIBRARY
constexpr unsigned counted_endpoints_per_connection = 2;
#else
constexpr unsigned counted_endpoints_per_connection = 1;
#endif

uint64_t active_msquic_connections ()
{
    uint64_t counters[QUIC_PERF_COUNTER_MAX] = {};
    uint32_t size = sizeof counters;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, quic->GetParam (
      nullptr, QUIC_PARAM_GLOBAL_PERF_COUNTERS, &size, counters));
    return counters[QUIC_PERF_COUNTER_CONN_ACTIVE];
}

// MsQuic closes datapath sockets on its own thread after a wave's
// connections close. Windows run 49143708758 saw 253 handles at the moment
// the connection counter reached 0 and 252 one 250 ms sample later.
constexpr int handle_settle_ms = 250;

size_t settled_handle_count ()
{
    size_t previous = test_process_handle_count ();
    const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    while (clock_type::now () < deadline) {
        msleep (handle_settle_ms);
        const size_t current = test_process_handle_count ();
        if (current == previous)
            return current;
        previous = current;
    }
    TEST_FAIL_MESSAGE ("Timed out waiting for the process handle count to settle");
    return previous;
}

void test_connection_limit_reclaims_resources ()
{
    bind_server (0, connection_limit);
    auto &configuration = clients[0].configuration;
    QUIC_SETTINGS settings = {};
    settings.IsSet.KeepAliveIntervalMs = TRUE;
    settings.KeepAliveIntervalMs =
      idle_probe == idle_probe_t::without_keepalive ? 0 : limit_keepalive_ms;
    open_client_configuration (clients[0], alpn, true, 0, settings);
    limit_clients.resize (connection_limit);
    std::vector<zlink_routing_id_t> routes (limit_clients.size ());
    const size_t cold_handles = test_process_handle_count ();
    size_t idle_handles = cold_handles;
    const auto idle_kib = test_process_resident_kib ();
    TEST_ASSERT_EQUAL_UINT64 (0, active_msquic_connections ());

    // Wave 0 is a warm-up through the same path. The first concurrent wave
    // lets MsQuic create resources it keeps for the process (Windows run
    // 49143708758: 243 handles before it, 252 after every later wave), so the
    // baseline is taken after it. A resource leaked per connection still
    // shows up as a measured wave that does not return to that baseline.
    // Refilling the same listener verifies that every slot from the previous
    // wave was returned, including the last slot needed in the next wave.
    for (int wave = 0; wave <= 2; ++wave) {
        for (size_t i = 0; i < limit_clients.size (); ++i) {
            start_client_connection (limit_clients[i], configuration, port);
            routes[i] = expect_ready (i + 1);
        }
        const auto open_kib = test_process_resident_kib ();
        const size_t open_handles = test_process_handle_count ();
        TEST_ASSERT_EQUAL_UINT64 (counted_endpoints_per_connection * limit_clients.size (),
                                  active_msquic_connections ());

        auto &overflow = clients[1];
        start_client_connection (overflow, configuration, port);
        wait_until ([&] { return overflow.stopped.load () || overflow.connected.load (); });
        // 08-stream.ko.md:148-149 fixes only that the extra connection does
        // not complete and emits no Core event, not the transport status.
        TEST_ASSERT_FALSE (overflow.connected);
        expect_quiet ();
        reset_client (overflow);

        if (wave == 0 && idle_probe != idle_probe_t::off) {
            // Leave the full cohort idle past the 30 s default before draining.
            constexpr int probe_delay_ms = 35000;
            msleep (probe_delay_ms);
            const auto &first = limit_clients.front ();
            const bool stopped = first.stopped.load ();
            printf ("QUIC idle probe wave=0 delay_ms=%d keepalive_ms=%u "
                    "first_stopped=%d first_transport_status=0x%08x\n",
                    probe_delay_ms,
                    static_cast<unsigned> (settings.KeepAliveIntervalMs), stopped,
                    static_cast<unsigned> (stopped ? first.transport_error
                                                     : QUIC_STATUS_SUCCESS));
        }

        for (size_t i = 0; i < limit_clients.size (); ++i) {
            TEST_ASSERT_FALSE (limit_clients[i].stopped);
            quic->ConnectionShutdown (limit_clients[i].connection,
                                      QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 0);
            const auto disconnected = expect_event (ZLINK_EVENT_DISCONNECTED);
            TEST_ASSERT_EQUAL_UINT (routes[i].size, disconnected.routing_id.size);
            TEST_ASSERT_EQUAL_MEMORY (routes[i].data, disconnected.routing_id.data, routes[i].size);
            const auto ready = expect_event (ZLINK_EVENT_CONNECTION_READY);
            TEST_ASSERT_EQUAL_UINT64 (limit_clients.size () - i - 1, ready.value);
        }
        for (auto &client : limit_clients) {
            wait_until ([&] { return client.stopped.load (); });
            reset_client (client);
        }
        wait_until ([] { return active_msquic_connections () == 0; });
        if (wave == 0) {
            idle_handles = settled_handle_count ();
            printf ("QUIC limit warm-up %s before=%zu baseline=%zu\n",
                    test_process_handle_metric (), cold_handles, idle_handles);
            continue;
        }
        // MsQuic closes datapath sockets on its own thread after the
        // connection counters drop, so wait for the OS resources themselves.
        wait_until ([&] { return test_process_handle_count () == idle_handles; });
        const size_t closed_handles = test_process_handle_count ();
        const auto closed_kib = test_process_resident_kib ();
        printf ("QUIC limit=%d wave=%d %s idle=%zu open=%zu closed=%zu "
                "%s idle=%zu open=%zu closed=%zu active_msquic_connections_closed=0\n",
                connection_limit, wave, test_process_resident_metric (),
                idle_kib, open_kib, closed_kib, test_process_handle_metric (),
                idle_handles, open_handles, closed_handles);
        TEST_ASSERT_EQUAL_UINT64 (idle_handles, closed_handles);
    }
}

void test_options_and_bind ()
{
    int cap = 0;
    size_t size = sizeof cap;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_get_stream_option (
      server, ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS, &cap, &size));
    TEST_ASSERT_EQUAL_INT (10000, cap);
    const int invalid[] = {0, -1};
    for (int value : invalid) {
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_INVALID_ARGUMENT, zlink_set_stream_option (
          server, ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS, &value, sizeof value));
        TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_INVALID_ARGUMENT, zlink_bind (server, bind_address));
    TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
    auto mode = ZLINK_STREAM_RECV_MODE_RAW;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
      server, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_NOT_SUPPORTED, zlink_bind (server, bind_address));
    TEST_ASSERT_EQUAL_INT (ENOTSUP, zlink_errno ());
    mode = ZLINK_STREAM_RECV_MODE_PACKET;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
      server, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode));
    bind_server (0, 2);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_get_stream_option (
      server, ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS, &cap, &size));
    TEST_ASSERT_EQUAL_INT (2, cap);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_INVALID_STATE, zlink_set_stream_option (
      server, ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS, &cap, sizeof cap));
    TEST_ASSERT_EQUAL_INT (EBUSY, zlink_errno ());
}

void test_close_during_handshake ()
{
    bind_server (100);
    // Forward the client's Initial and withhold the server's answer.
    relay = socket (AF_INET, SOCK_DGRAM, 0);
    TEST_ASSERT_TRUE (relay != retired_fd);
    sockaddr_in address = {};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    TEST_ASSERT_EQUAL_INT (0, bind (relay, reinterpret_cast<sockaddr *> (&address),
                                  sizeof address));
    socklen_t size = sizeof address;
    TEST_ASSERT_EQUAL_INT (
      0, getsockname (relay, reinterpret_cast<sockaddr *> (&address), &size));
    start_client (clients[0], alpn, true, ntohs (address.sin_port));
    const auto receive = [] (char *buffer_, int capacity_, sockaddr_in *source_) {
        wait_for_test_socket_readable (relay, wait_ms);
        socklen_t length = sizeof *source_;
        return static_cast<int> (recvfrom (
          relay, buffer_, capacity_, 0, reinterpret_cast<sockaddr *> (source_), &length));
    };
    char buffer[2048];
    sockaddr_in source = {};
    const auto initial_size = receive (buffer, sizeof buffer, &source);
    TEST_ASSERT_TRUE (initial_size > 0);
    address.sin_port = htons (port);
    TEST_ASSERT_EQUAL_INT (initial_size, sendto (
      relay, buffer, initial_size, 0, reinterpret_cast<sockaddr *> (&address), sizeof address));
    do {
        TEST_ASSERT_TRUE (receive (buffer, sizeof buffer, &source) > 0);
    } while (source.sin_port != address.sin_port);

    close_server ();
    terminate_context ();
    TEST_ASSERT_FALSE (clients[0].connected);
}

void check_context_term_with_live_connection (int linger_)
{
    bind_server (linger_);
    start_client (clients[0]);
    expect_ready ();
    const auto start = clock_type::now ();
    close_server ();
    TEST_ASSERT_TRUE (clock_type::now () - start < std::chrono::milliseconds (wait_ms));
    terminate_context ();
    TEST_ASSERT_TRUE (clock_type::now () - start < std::chrono::milliseconds (wait_ms));
}

void test_context_term_with_zero_linger ()
{
    check_context_term_with_live_connection (0);
}

void test_context_term_with_finite_linger ()
{
    check_context_term_with_live_connection (100);
}

void open_server ()
{
    context = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (context);
    server = zlink_socket (context, ZLINK_SOCKET_STREAM);
    TEST_ASSERT_NOT_NULL (server);
    const auto mode = ZLINK_STREAM_RECV_MODE_PACKET;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
      server, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode));
}

void test_version_negotiation_after_reopen ()
{
    for (int i = 0; i < 2; ++i) {
        bind_server ();
        close_server ();
        terminate_context ();
        open_server ();
    }
    bind_server ();

    relay = socket (AF_INET, SOCK_DGRAM, 0);
    TEST_ASSERT_TRUE (relay != retired_fd);
    sockaddr_in address = {};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    address.sin_port = htons (port);
    TEST_ASSERT_EQUAL_INT (0, connect (relay, reinterpret_cast<sockaddr *> (&address),
                                      sizeof address));
    // A padded QUIC v2 Initial invariant header with eight-byte CIDs.
    const uint8_t initial[1200] = {
      0xd0, 0x6b, 0x33, 0x43, 0xcf,
      8, 1, 2, 3, 4, 5, 6, 7, 8,
      8, 9, 10, 11, 12, 13, 14, 15, 16};
    TEST_ASSERT_EQUAL_INT (sizeof initial, send (
      relay, reinterpret_cast<const char *> (initial), sizeof initial, 0));
    wait_for_test_socket_readable (relay, wait_ms);
    uint8_t reply[sizeof initial];
    constexpr size_t version_size = 4;
    constexpr size_t cid_field_size = 1 + 8;
    constexpr size_t first_cid = 1 + version_size;
    constexpr size_t second_cid = first_cid + cid_field_size;
    constexpr size_t header_size = second_cid + cid_field_size;
    TEST_ASSERT_EQUAL_INT (header_size + 2 * version_size,
                           recv (relay, reinterpret_cast<char *> (reply), sizeof reply, 0));
    TEST_ASSERT_TRUE (reply[0] & 0x80);
    const uint8_t vn_version[version_size] = {};
    TEST_ASSERT_EQUAL_MEMORY (vn_version, reply + 1, version_size);
    TEST_ASSERT_EQUAL_MEMORY (initial + second_cid, reply + first_cid, cid_field_size);
    TEST_ASSERT_EQUAL_MEMORY (initial + first_cid, reply + second_cid, cid_field_size);
    // msquic advertises one reserved version followed by its supported list.
    for (size_t i = 0; i < version_size; ++i)
        TEST_ASSERT_EQUAL_UINT (0x0a, reply[header_size + i] & 0x0f);
    const uint8_t v1[] = {0, 0, 0, 1};
    TEST_ASSERT_EQUAL_MEMORY (v1, reply + header_size + version_size, version_size);
}

const char exit_child_arg[] = "--exit-with-live-quic-connection";

void exit_with_live_quic_connection ()
{
    bind_server ();
    start_client (clients[0]);
    expect_ready ();
    cleanup_tls_test_files (tls_files);
    // Keep both endpoints and the Core context active through static teardown.
    std::exit (0);
}

void test_exit_without_context_term ()
{
    int handshake_ivl = 0;
    size_t size = sizeof handshake_ivl;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_get_option (
      server, ZLINK_OPT_HANDSHAKE_IVL, &handshake_ivl, &size));
    TEST_ASSERT_EQUAL_INT (0, run_test_child (exit_child_arg, handshake_ivl));
}

// The 128 KiB receive window was chosen in #85 and is not a spec number: the
// window must hold at least
// two maximum frames of 65,536 B. The zero bytes below decode as empty PACKET
// frames (header_size 0, body_size 0 are valid, 08-stream.ko.md:254-255), so
// the server keeps the connection and only flow control is under test.
void test_receive_window ()
{
    bind_server ();
    auto &client = clients[0];
    start_client (client);
    expect_ready ();
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, quic->StreamOpen (
      client.connection, QUIC_STREAM_OPEN_FLAG_NONE, client_t::on_stream, &client, &client.stream));
    TEST_ASSERT_TRUE (QUIC_SUCCEEDED (
      quic->StreamStart (client.stream, QUIC_STREAM_START_FLAG_NONE)));
    static uint8_t first[33] = {};
    static uint8_t second[65536] = {};
    QUIC_BUFFER buffers[] = {{sizeof first, first}, {sizeof second, second}};
    for (unsigned i = 0; i != 2; ++i) {
        TEST_ASSERT_TRUE (QUIC_SUCCEEDED (quic->StreamSend (
          client.stream, &buffers[i], 1, QUIC_SEND_FLAG_NONE, nullptr)));
        wait_until ([&] { return client.acknowledged == i + 1; });
    }
    QUIC_STREAM_STATISTICS stats = {};
    uint32_t size = sizeof stats;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, quic->GetParam (
      client.stream, QUIC_PARAM_STREAM_STATISTICS, &size, &stats));
    TEST_ASSERT_EQUAL_UINT64 (0, stats.StreamBlockedByFlowControlUs);
    TEST_ASSERT_EQUAL_UINT64 (0, stats.ConnBlockedByFlowControlUs);
    TEST_ASSERT_FALSE (client.stopped);
    expect_quiet ();
}
}

void setUp ()
{
    port = 0;
    relay = retired_fd;
    open_server ();
    tls_files = make_tls_test_files ();
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, MsQuicOpen2 (&quic));
    const QUIC_REGISTRATION_CONFIG config = {"zlink-quic-test", QUIC_EXECUTION_PROFILE_LOW_LATENCY};
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, quic->RegistrationOpen (&config, &registration));
}

void tearDown ()
{
    if (monitor)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    if (server)
        close_server ();
    if (context)
        terminate_context ();
    for (auto &client : clients)
        reset_client (client);
    for (auto &client : limit_clients)
        reset_client (client);
    limit_clients.clear ();
    if (registration)
        quic->RegistrationClose (registration);
    registration = nullptr;
    if (quic)
        MsQuicClose (quic);
    quic = nullptr;
    if (relay != retired_fd)
        close (relay);
    cleanup_tls_test_files (tls_files);
}

int main (int argc_, char **argv_)
{
    setup_test_environment ();
    UNITY_BEGIN ();
    if (argc_ == 2 && strcmp (argv_[1], exit_child_arg) == 0) {
        RUN_TEST (exit_with_live_quic_connection);
        return UNITY_END ();
    }
    if (argc_ >= 2 && strcmp (argv_[1], "--connection-limit-1000") == 0) {
        if (argc_ == 3 && strcmp (argv_[2], "--idle-probe") == 0)
            idle_probe = idle_probe_t::with_keepalive;
        else if (argc_ == 3 && strcmp (argv_[2], "--idle-probe-no-keepalive") == 0)
            idle_probe = idle_probe_t::without_keepalive;
        else if (argc_ != 2) {
            fprintf (stderr, "Expected --idle-probe or --idle-probe-no-keepalive\n");
            return EXIT_FAILURE;
        }
        connection_limit = 1000;
        const auto initial_kib = test_process_resident_kib ();
        RUN_TEST (test_connection_limit_reclaims_resources);
        printf ("QUIC fixture %s before_setup=%zu after_teardown=%zu\n",
                test_process_resident_metric (), initial_kib, test_process_resident_kib ());
        // Report allocator-retained pages separately when the heap can be trimmed.
        if (trim_test_process_heap ())
            printf ("QUIC fixture %s after_malloc_trim=%zu\n",
                    test_process_resident_metric (), test_process_resident_kib ());
        return UNITY_END ();
    }
    RUN_TEST (test_exit_without_context_term);
    RUN_TEST (test_version_negotiation_after_reopen);
    RUN_TEST (test_options_and_bind);
    RUN_TEST (test_ready_and_disconnect);
    RUN_TEST (test_unbind_closes_connection_and_releases_port);
    RUN_TEST (test_alpn_mismatch);
    RUN_TEST (test_reject_non_v1);
    RUN_TEST (test_close_on_connect);
    RUN_TEST (test_datagram_required);
    RUN_TEST (test_missing_client_certificate);
    RUN_TEST (test_connection_limit_reclaims_resources);
    RUN_TEST (test_close_during_handshake);
    RUN_TEST (test_context_term_with_zero_linger);
    RUN_TEST (test_context_term_with_finite_linger);
    RUN_TEST (test_receive_window);
    return UNITY_END ();
}
