/* SPDX-License-Identifier: MPL-2.0 */

#pragma once

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include <msquic.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

namespace
{
using clock_type = std::chrono::steady_clock;
constexpr int wait_ms = 3000;
constexpr size_t frame_size = 65536;
constexpr uint32_t client_window = 4096;
constexpr unsigned receive_frame_count = 8;
using bytes_t = std::vector<uint8_t>;

void *context;
void *server;
void *monitor;
const QUIC_API_TABLE *api;
HQUIC registration;
HQUIC configuration;
HQUIC connection;
HQUIC stream;
HQUIC additional_stream;
tls_test_files_t certificates;
std::atomic<unsigned> sent;
std::atomic<size_t> received;
std::atomic<uint64_t> pending_receive;
std::atomic<bool> pause_receive;
std::atomic<bool> stopped;
bool connection_started;
std::atomic<bool> received_fin;
std::atomic<QUIC_STATUS> start_status;
std::mutex incoming_mutex;
bytes_t incoming;
bytes_t outgoing;
std::vector<bytes_t> datagrams;

template <typename Predicate>
void wait_until (Predicate ready_, const char *description_)
{
    const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    while (!ready_ ()) {
        if (clock_type::now () >= deadline)
            TEST_FAIL_MESSAGE (description_);
        std::this_thread::yield ();
    }
}

QUIC_STATUS QUIC_API on_connection (HQUIC, void *, QUIC_CONNECTION_EVENT *event_)
{
    if (event_->Type == QUIC_CONNECTION_EVENT_DATAGRAM_RECEIVED) {
        const auto &buffer = *event_->DATAGRAM_RECEIVED.Buffer;
        const std::lock_guard<std::mutex> lock (incoming_mutex);
        datagrams.emplace_back (buffer.Buffer, buffer.Buffer + buffer.Length);
    }
    if (event_->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE)
        stopped = true;
    return QUIC_STATUS_SUCCESS;
}

QUIC_STATUS QUIC_API on_stream (HQUIC, void *, QUIC_STREAM_EVENT *event_)
{
    switch (event_->Type) {
        case QUIC_STREAM_EVENT_START_COMPLETE:
            start_status = event_->START_COMPLETE.Status;
            break;
        case QUIC_STREAM_EVENT_SEND_COMPLETE:
            if (!event_->SEND_COMPLETE.Canceled)
                ++sent;
            break;
        case QUIC_STREAM_EVENT_RECEIVE: {
            const std::lock_guard<std::mutex> lock (incoming_mutex);
            const auto &receive = event_->RECEIVE;
            for (uint32_t i = 0; i < receive.BufferCount; ++i) {
                const auto &buffer = receive.Buffers[i];
                incoming.insert (incoming.end (), buffer.Buffer,
                                 buffer.Buffer + buffer.Length);
            }
            received.store (incoming.size ());
            if (pause_receive.load ()) {
                pending_receive.store (receive.TotalBufferLength);
                return QUIC_STATUS_PENDING;
            }
            break;
        }
        case QUIC_STREAM_EVENT_PEER_SEND_SHUTDOWN:
            received_fin = true;
            break;
        default:
            break;
    }
    return QUIC_STATUS_SUCCESS;
}

void open_stream (HQUIC &stream_, QUIC_STREAM_OPEN_FLAGS open_flags_,
                  QUIC_STATUS expected_status_ = QUIC_STATUS_SUCCESS)
{
    start_status = QUIC_STATUS_PENDING;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS,
      api->StreamOpen (connection, open_flags_, on_stream, nullptr, &stream_));
    TEST_ASSERT_TRUE (QUIC_SUCCEEDED (api->StreamStart (
      stream_, QUIC_STREAM_START_FLAG_IMMEDIATE | QUIC_STREAM_START_FLAG_FAIL_BLOCKED)));
    wait_until ([] { return start_status != QUIC_STATUS_PENDING; },
                "Expected QUIC START_COMPLETE");
    TEST_ASSERT_EQUAL_UINT (expected_status_, start_status.load ());
}

zlink_monitor_event_t read_event (uint64_t event_)
{
    zlink_monitor_event_t event = {};
    wait_until ([&] {
        const auto result = zlink_socket_monitor_recv (
          monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
        if (result == ZLINK_RECV_NO_DATA)
            return false;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, result);
        return true;
    }, "Expected STREAM monitor event");
    TEST_ASSERT_EQUAL_UINT (event_, event.event);
    return event;
}

void start_quic_client (uint16_t port_)
{
    TEST_ASSERT_TRUE (QUIC_SUCCEEDED (api->ConnectionStart (
      connection, configuration, QUIC_ADDRESS_FAMILY_INET, "127.0.0.1", port_)));
    connection_started = true;
}

zlink_routing_id_t start (uint64_t send_hwm_ = 0, uint64_t receive_hwm_ = 0,
                         bool open_stream_ = true)
{
    if (send_hwm_)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          server, ZLINK_OPT_SNDHWM, &send_hwm_, sizeof send_hwm_));
    if (receive_hwm_)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          server, ZLINK_OPT_RCVHWM, &receive_hwm_, sizeof receive_hwm_));
    char endpoint[MAX_SOCKET_STRING];
    test_bind (server, "udp://127.0.0.1:*", endpoint, sizeof endpoint);
    const auto port = static_cast<uint16_t> (atoi (strrchr (endpoint, ':') + 1));
    start_quic_client (port);
    read_event (ZLINK_EVENT_ACCEPTED);
    const auto rid = read_event (ZLINK_EVENT_CONNECTION_READY).routing_id;
    if (open_stream_)
        open_stream (stream, QUIC_STREAM_OPEN_FLAG_NONE);
    return rid;
}

bytes_t packet (uint16_t header_size_, uint32_t body_size_, uint8_t seed_)
{
    bytes_t wire (6 + static_cast<size_t> (header_size_) + body_size_);
    wire[0] = static_cast<uint8_t> (header_size_ >> 8);
    wire[1] = static_cast<uint8_t> (header_size_);
    wire[2] = static_cast<uint8_t> (body_size_ >> 24);
    wire[3] = static_cast<uint8_t> (body_size_ >> 16);
    wire[4] = static_cast<uint8_t> (body_size_ >> 8);
    wire[5] = static_cast<uint8_t> (body_size_);
    for (size_t i = 6; i < wire.size (); ++i)
        wire[i] = static_cast<uint8_t> (seed_ + i);
    return wire;
}

struct send_result_t
{
    zlink_submit_result_t result;
    int error;
};

send_result_t send_from_server (const zlink_routing_id_t &rid_,
                                const bytes_t &wire_,
                                zlink_completion_id_t *id_ = nullptr)
{
    zlink_msg_t message;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&message, wire_.size ()));
    memcpy (zlink_msg_data (&message), wire_.data (), wire_.size ());
    const auto result = zlink_send_rid (
      server, &rid_, &message, 1, ZLINK_SEND_FLAGS_DONTWAIT, nullptr, id_);
    const int error = zlink_errno ();
    TEST_ASSERT_EQUAL_UINT64 (0, zlink_msg_size (&message));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&message));
    return {result, error};
}

}

void setUp ()
{
    sent = 0;
    received = 0;
    pending_receive = 0;
    pause_receive = false;
    stopped = false;
    connection_started = false;
    received_fin = false;
    context = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (context);
    server = zlink_socket (context, ZLINK_SOCKET_STREAM);
    TEST_ASSERT_NOT_NULL (server);
    const auto mode = ZLINK_STREAM_RECV_MODE_PACKET;
    const int linger = 0;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
      server, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_LINGER, &linger, sizeof linger));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_RCVTIMEO, &wait_ms, sizeof wait_ms));
    certificates = make_tls_test_files ();
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_TLS_CERT, certificates.server_cert.data (),
      certificates.server_cert.size ()));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_TLS_KEY, certificates.server_key.data (),
      certificates.server_key.size ()));
    zlink_socket_monitor_open_options_t monitor_options = {};
    monitor_options.events =
      ZLINK_EVENT_ACCEPTED | ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
    monitor = zlink_socket_monitor_open (server, &monitor_options);
    TEST_ASSERT_NOT_NULL (monitor);

    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, MsQuicOpen2 (&api));
    const QUIC_REGISTRATION_CONFIG config = {
      "zlink-quic-packet-test", QUIC_EXECUTION_PROFILE_LOW_LATENCY};
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->RegistrationOpen (&config, &registration));
    QUIC_SETTINGS settings = {};
    settings.IsSet.DatagramReceiveEnabled = TRUE;
    settings.DatagramReceiveEnabled = TRUE;
    settings.IsSet.SendBufferingEnabled = TRUE;
    settings.SendBufferingEnabled = FALSE;
    settings.IsSet.StreamRecvWindowDefault = TRUE;
    settings.StreamRecvWindowDefault = client_window;
    uint8_t alpn[] = "zlink-stream/1";
    const QUIC_BUFFER protocol = {sizeof alpn - 1, alpn};
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConfigurationOpen (
      registration, &protocol, 1, &settings, sizeof settings, nullptr, &configuration));
    QUIC_CREDENTIAL_CONFIG credentials = {};
    credentials.Flags = QUIC_CREDENTIAL_FLAG_CLIENT | QUIC_CREDENTIAL_FLAG_NO_CERTIFICATE_VALIDATION;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConfigurationLoadCredential (
      configuration, &credentials));
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConnectionOpen (
      registration, on_connection, nullptr, &connection));
}

void close_quic_fixture (void (*close_server_handles_) () = nullptr)
{
    if (connection_started && !stopped) {
        api->ConnectionShutdown (connection, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 0);
        wait_until ([] { return stopped.load (); }, "Expected client shutdown in tearDown");
    }
    if (additional_stream)
        api->StreamClose (additional_stream);
    if (stream)
        api->StreamClose (stream);
    if (connection)
        api->ConnectionClose (connection);
    if (close_server_handles_)
        close_server_handles_ ();
    if (configuration)
        api->ConfigurationClose (configuration);
    if (registration)
        api->RegistrationClose (registration);
    if (api)
        MsQuicClose (api);
    additional_stream = stream = connection = configuration = registration = nullptr;
    api = nullptr;
    incoming.clear ();
    datagrams.clear ();
    outgoing.clear ();
    if (monitor)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    if (server)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (server));
    if (context)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (context));
    server = context = nullptr;
    cleanup_tls_test_files (certificates);
}
