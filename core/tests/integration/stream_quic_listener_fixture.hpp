/* SPDX-License-Identifier: MPL-2.0 */

#pragma once

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include <chrono>

inline void open_stream_quic_test_listener (void *&context_, void *&server_, void *&monitor_,
                                            const tls_test_files_t &certs_, int wait_ms_)
{
    context_ = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (context_);
    server_ = zlink_socket (context_, ZLINK_SOCKET_STREAM);
    TEST_ASSERT_NOT_NULL (server_);
    const auto mode = ZLINK_STREAM_RECV_MODE_PACKET;
    const int linger = 0;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
      server_, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server_, ZLINK_OPT_LINGER, &linger, sizeof linger));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server_, ZLINK_OPT_RCVTIMEO, &wait_ms_, sizeof wait_ms_));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server_, ZLINK_OPT_TLS_CERT, certs_.server_cert.data (), certs_.server_cert.size ()));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server_, ZLINK_OPT_TLS_KEY, certs_.server_key.data (), certs_.server_key.size ()));
    zlink_socket_monitor_open_options_t options = {};
    options.events = ZLINK_EVENT_ACCEPTED | ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
    monitor_ = zlink_socket_monitor_open (server_, &options);
    TEST_ASSERT_NOT_NULL (monitor_);
}

inline zlink_monitor_event_t wait_for_server_event (void *monitor_,
                                                    uint64_t expected_,
                                                    int wait_ms_,
                                                    bool skip_other_events_ = false)
{
    using clock = std::chrono::steady_clock;
    const auto end = clock::now () + std::chrono::milliseconds (wait_ms_);
    zlink_monitor_event_t event = {};
    do {
        const auto result = zlink_socket_monitor_recv (monitor_, &event, ZLINK_RECV_FLAGS_DONTWAIT);
        if (result == ZLINK_RECV_OK) {
            if (skip_other_events_ && event.event != expected_)
                continue;
            TEST_ASSERT_EQUAL_UINT64 (expected_, event.event);
            return event;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, result);
        msleep (1);
    } while (clock::now () < end);
    TEST_FAIL_MESSAGE ("Expected Core STREAM monitor event");
    return event;
}
