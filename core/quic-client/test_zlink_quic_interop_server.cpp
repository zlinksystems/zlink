/* SPDX-License-Identifier: MPL-2.0 */
#include "quic_interop_vector.h"
#include "stream_quic_listener_fixture.hpp"

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

namespace
{
void *context;
void *server;
void *monitor;
unsigned trial;
bool reconnect;
const char *ready_path;
tls_test_files_t certificates;

void publish_ready_port (const std::string &path_, const char *port_)
{
    const std::string pending_path = path_ + ".tmp";
    FILE *ready = std::fopen (pending_path.c_str (), "w");
    TEST_ASSERT_NOT_NULL (ready);
    const int written = std::fprintf (ready, "%s\n", port_);
    TEST_ASSERT_SUCCESS_ERRNO (std::fclose (ready));
    TEST_ASSERT_GREATER_THAN_INT (0, written);
    TEST_ASSERT_SUCCESS_ERRNO (std::rename (pending_path.c_str (), path_.c_str ()));
}

void exchange_with_client ()
{
    wait_for_server_event (monitor, ZLINK_EVENT_ACCEPTED, interop_wait_ms);
    const auto rid =
      wait_for_server_event (monitor, ZLINK_EVENT_CONNECTION_READY, interop_wait_ms).routing_id;
    for (unsigned exchange = 0; exchange <= interop_exchange_count; ++exchange) {
        const zlink_routing_id_t *source = nullptr;
        zlink_msg_t header, body;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&header));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&body));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_stream_recv_packet (server, &source, &header, &body, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_NOT_NULL (source);
        TEST_ASSERT_EQUAL_UINT (rid.size, source->size);
        TEST_ASSERT_EQUAL_MEMORY (rid.data, source->data, rid.size);

        if (exchange == 0) {
            uint8_t token[interop_token_bytes];
            interop_fill (token, sizeof token, trial);
            TEST_ASSERT_EQUAL_UINT (0, zlink_msg_size (&header));
            TEST_ASSERT_EQUAL_UINT (sizeof token, zlink_msg_size (&body));
            TEST_ASSERT_TRUE_MESSAGE (std::memcmp (token, zlink_msg_data (&body), sizeof token)
                                        == 0,
                                      "Connect token bytes differ");
        } else {
            uint8_t frame[interop_packet_prefix + interop_max_payload];
            const size_t frame_size = interop_packet (frame, trial, exchange);
            const auto *payload = frame + interop_packet_prefix;
            const size_t payload_size = frame_size - interop_packet_prefix;
            const size_t body_size = payload_size - interop_header_size;
            TEST_ASSERT_EQUAL_UINT (interop_header_size, zlink_msg_size (&header));
            TEST_ASSERT_EQUAL_UINT (body_size, zlink_msg_size (&body));
            TEST_ASSERT_EQUAL_MEMORY (payload, zlink_msg_data (&header), interop_header_size);
            TEST_ASSERT_EQUAL_MEMORY (payload + interop_header_size, zlink_msg_data (&body),
                                      body_size);
            if (exchange == 1) {
                zlink_msg_t reply;
                TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&reply, frame_size));
                std::memcpy (zlink_msg_data (&reply), frame, frame_size);
                TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_send_rid (server, &rid, &reply, 1,
                                                                        ZLINK_SEND_FLAGS_DONTWAIT,
                                                                        nullptr, nullptr));
                TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&reply));
            } else {
                zlink_stream_udp_message_info_t info = {};
                info.size = sizeof info;
                TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                                       zlink_stream_get_udp_message_info (&header, &info));
                TEST_ASSERT_EQUAL_UINT (1, info.unreliable);
                TEST_ASSERT_EQUAL_UINT (interop_channel, info.channel);
                TEST_ASSERT_EQUAL_UINT (interop_generation, info.binding_generation);
                TEST_ASSERT_EQUAL_UINT32 (exchange - 2, info.sequence);
                TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                                       zlink_stream_send_unreliable (
                                         server, &rid, interop_channel, interop_generation,
                                         interop_header_size, payload, payload_size));
            }
        }
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&header));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&body));
    }
    wait_for_server_event (monitor, ZLINK_EVENT_DISCONNECTED, interop_wait_ms);
    const auto ready_count =
      wait_for_server_event (monitor, ZLINK_EVENT_CONNECTION_READY, interop_wait_ms);
    TEST_ASSERT_EQUAL_UINT64 (0, ready_count.value);
    TEST_ASSERT_FALSE (ready_count.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE);
    zlink_monitor_event_t event = {};
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA,
                           zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT));
    msleep (interop_disconnect_settle_ms);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA,
                           zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT));
}

void test_cross_platform_interop ()
{
    open_stream_quic_test_listener (context, server, monitor, certificates, interop_wait_ms);
    char endpoint[MAX_SOCKET_STRING];
    test_bind (server, "udp://0.0.0.0:*", endpoint, sizeof endpoint);
    const char *port = std::strrchr (endpoint, ':');
    TEST_ASSERT_NOT_NULL (port);
    TEST_ASSERT_GREATER_THAN_INT (0, std::atoi (port + 1));
    std::printf ("Core listening on %s (trial %u)\n", endpoint, trial);

    publish_ready_port (ready_path, port + 1);
    exchange_with_client ();
    if (reconnect) {
        // Start the second client after the first disconnect and quiet check.
        publish_ready_port (std::string (ready_path) + ".reconnect", port + 1);
        exchange_with_client ();
    }
}
}

void setUp ()
{
}

void tearDown ()
{
    if (monitor)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    if (server)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (server));
    if (context)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (context));
}

int main (int argc_, char **argv_)
{
    if (argc_ == 6 && std::strcmp (argv_[5], "--reconnect") == 0)
        reconnect = true;
    else if (argc_ != 5)
        return 2;
    trial = std::strtoul (argv_[1], nullptr, 10);
    certificates.server_cert = argv_[2];
    certificates.server_key = argv_[3];
    ready_path = argv_[4];
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_cross_platform_interop);
    return UNITY_END ();
}
