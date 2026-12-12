/* SPDX-License-Identifier: MPL-2.0 */

#pragma once

#include "testutil.hpp"
#include "testutil_unity.hpp"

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
