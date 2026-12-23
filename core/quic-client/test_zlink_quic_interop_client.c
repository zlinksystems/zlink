/* SPDX-License-Identifier: MPL-2.0 */
#include "quic_client_test_events.h"
#include "quic_interop_vector.h"
#include <stdio.h>
#include <stdlib.h>

static unsigned trial;
static zlink_quic_client_config config;
static zlink_quic_client *client;

static zlink_quic_packet_event expect_client_event (zlink_quic_event_type expected_)
{
    zlink_quic_packet_event packet = wait_for_client_event (client, interop_wait_ms, true);
    char reason[48];
    snprintf (reason, sizeof reason, "Client event reason %d", packet.event.reason);
    TEST_ASSERT_EQUAL_INT_MESSAGE (expected_, packet.event.type, reason);
    return packet;
}

static void test_cross_platform_interop (void)
{
    client = zlink_quic_client_create (&config);
    TEST_ASSERT_NOT_NULL (client);
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_connect (client));
    zlink_quic_packet_event packet = expect_client_event (ZLINK_QUIC_CONNECTED);
    zlink_quic_event_release (&packet.event);

    uint8_t auth[interop_packet_prefix + interop_token_bytes] = {
      0, 0, 0, 0, interop_token_bytes >> 8, 0};
    interop_fill (auth + interop_packet_prefix, interop_token_bytes, trial);
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_send (client, auth, sizeof auth));

    for (unsigned exchange = 1; exchange <= interop_exchange_count; ++exchange) {
        uint8_t frame[interop_packet_prefix + interop_max_payload];
        const size_t frame_size = interop_packet (frame, trial, exchange);
        if (exchange == 1) {
            TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_send (client, frame, frame_size));
        } else {
            TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_SUBMIT_OK,
                                   zlink_quic_client_send_unreliable (
                                     client, interop_channel, interop_generation,
                                     interop_header_size, frame + interop_packet_prefix,
                                     frame_size - interop_packet_prefix));
        }
        packet = expect_client_event (ZLINK_QUIC_MESSAGE);
        TEST_ASSERT_EQUAL_UINT (frame_size, packet.event.len);
        TEST_ASSERT_EQUAL_MEMORY (frame, packet.event.data, frame_size);
        const int unreliable = exchange != 1;
        TEST_ASSERT_EQUAL_UINT (unreliable, packet.event.channel);
        TEST_ASSERT_EQUAL_UINT (unreliable, packet.info.unreliable);
        TEST_ASSERT_EQUAL_UINT (unreliable ? interop_channel : 0, packet.info.channel);
        TEST_ASSERT_EQUAL_UINT (unreliable ? interop_generation : 0,
                                packet.info.binding_generation);
        TEST_ASSERT_EQUAL_UINT32 (unreliable ? exchange - 2 : 0, packet.info.sequence);
        zlink_quic_event_release (&packet.event);
    }

    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    packet = expect_client_event (ZLINK_QUIC_DISCONNECTED);
    TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_CLOSED_BY_APP, packet.event.reason);
    zlink_quic_event_release (&packet.event);
    TEST_ASSERT_EQUAL_UINT (0, zlink_quic_client_poll_packet (client, &packet, 1));
    client_event_sleep_ms (interop_disconnect_settle_ms);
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
    if (argc_ != 5 && argc_ != 6)
        return 2;
    trial = strtoul (argv_[1], NULL, 10);
    config.size = sizeof config;
    config.host = argv_[2];
    config.port = (uint16_t) strtoul (argv_[3], NULL, 10);
    config.server_name = argc_ == 6 ? argv_[5] : "localhost";
    config.ca_file = argv_[4];
    UNITY_BEGIN ();
    RUN_TEST (test_cross_platform_interop);
    return UNITY_END ();
}
