/* SPDX-License-Identifier: MPL-2.0 */
#include "quic_v2_vector.h"
#include "unity.h"

#include <windows.h>
#include <stdio.h>
#include <stdlib.h>

static unsigned trial;
static zlink_quic_client_config config;
static zlink_quic_client *client;

static zlink_quic_packet_event expect_client_event (zlink_quic_event_type expected_)
{
    const ULONGLONG deadline = GetTickCount64 () + v2_wait_ms;
    zlink_quic_packet_event packet = {0};
    do {
        const size_t count = zlink_quic_client_poll_packet (client, &packet, 1);
        if (count == 1) {
            char reason[48];
            snprintf (reason, sizeof reason, "Client event reason %d", packet.event.reason);
            TEST_ASSERT_EQUAL_INT_MESSAGE (expected_, packet.event.type, reason);
            return packet;
        }
        TEST_ASSERT_EQUAL_UINT (0, count);
        Sleep (1);
    } while (GetTickCount64 () < deadline);
    TEST_FAIL_MESSAGE ("Timed out waiting for native client event");
    return packet;
}

static void test_cross_platform_v2 (void)
{
    client = zlink_quic_client_create (&config);
    TEST_ASSERT_NOT_NULL (client);
    uint8_t token[ZLINK_QUIC_CONNECT_TOKEN_BYTES];
    v2_fill (token, sizeof token, trial);
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_connect (client, token, sizeof token));
    zlink_quic_packet_event packet = expect_client_event (ZLINK_QUIC_CONNECTED);
    zlink_quic_event_release (&packet.event);

    for (unsigned exchange = 1; exchange <= v2_exchange_count; ++exchange) {
        uint8_t frame[v2_packet_prefix + v2_max_payload];
        const size_t frame_size = v2_packet (frame, trial, exchange);
        if (exchange == 1) {
            TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_send (client, frame, frame_size));
        } else {
            TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_SUBMIT_OK,
                                   zlink_quic_client_send_unreliable (
                                     client, v2_channel, v2_generation, v2_header_size,
                                     frame + v2_packet_prefix, frame_size - v2_packet_prefix));
        }
        packet = expect_client_event (ZLINK_QUIC_MESSAGE);
        TEST_ASSERT_EQUAL_UINT (frame_size, packet.event.len);
        TEST_ASSERT_EQUAL_MEMORY (frame, packet.event.data, frame_size);
        const int unreliable = exchange != 1;
        TEST_ASSERT_EQUAL_UINT (unreliable, packet.event.channel);
        TEST_ASSERT_EQUAL_UINT (unreliable, packet.info.unreliable);
        TEST_ASSERT_EQUAL_UINT (unreliable ? v2_channel : 0, packet.info.channel);
        TEST_ASSERT_EQUAL_UINT (unreliable ? v2_generation : 0, packet.info.binding_generation);
        TEST_ASSERT_EQUAL_UINT32 (unreliable ? exchange - 2 : 0, packet.info.sequence);
        zlink_quic_event_release (&packet.event);
    }

    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    packet = expect_client_event (ZLINK_QUIC_DISCONNECTED);
    TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_CLOSED_BY_APP, packet.event.reason);
    zlink_quic_event_release (&packet.event);
    TEST_ASSERT_EQUAL_UINT (0, zlink_quic_client_poll_packet (client, &packet, 1));
    zlink_quic_client_destroy (&client);
    TEST_ASSERT_NULL (client);
}

void setUp (void)
{
}

void tearDown (void)
{
    if (client)
        zlink_quic_client_destroy (&client);
}

int main (int argc_, char **argv_)
{
    if (argc_ != 5)
        return 2;
    trial = strtoul (argv_[1], NULL, 10);
    config.size = sizeof config;
    config.host = argv_[2];
    config.port = (uint16_t) strtoul (argv_[3], NULL, 10);
    config.server_name = "localhost";
    config.ca_file = argv_[4];
    UNITY_BEGIN ();
    RUN_TEST (test_cross_platform_v2);
    return UNITY_END ();
}
