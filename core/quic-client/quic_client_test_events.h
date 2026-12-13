/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_QUIC_CLIENT_TEST_EVENTS_H
#define ZLINK_QUIC_CLIENT_TEST_EVENTS_H

#include "zlink_quic_client.h"
#include "unity.h"

#include <stdbool.h>
#include <string.h>

#ifdef _WIN32
#include <windows.h>
#else
#include <time.h>
#endif

static inline uint64_t client_event_clock_ms (void)
{
#ifdef _WIN32
    return GetTickCount64 ();
#else
    struct timespec now;
    clock_gettime (CLOCK_MONOTONIC, &now);
    return (uint64_t) now.tv_sec * 1000 + now.tv_nsec / 1000000;
#endif
}

static inline void client_event_sleep_ms (unsigned ms_)
{
#ifdef _WIN32
    Sleep (ms_);
#else
    const struct timespec delay = {ms_ / 1000, (ms_ % 1000) * 1000000L};
    nanosleep (&delay, NULL);
#endif
}

static inline zlink_quic_packet_event
wait_for_client_event (zlink_quic_client *client_, unsigned wait_ms_, bool use_packet_)
{
    const uint64_t deadline = client_event_clock_ms () + wait_ms_;
    zlink_quic_packet_event packet;
    memset (&packet, use_packet_ ? 0xff : 0, sizeof packet);
    do {
        const size_t count = use_packet_ ? zlink_quic_client_poll_packet (client_, &packet, 1)
                                         : zlink_quic_client_poll (client_, &packet.event, 1);
        if (count == 1)
            return packet;
        TEST_ASSERT_EQUAL_UINT (0, count);
        client_event_sleep_ms (1);
    } while (client_event_clock_ms () < deadline);
    TEST_FAIL_MESSAGE ("Timed out waiting for native client event");
    return packet;
}

#endif
