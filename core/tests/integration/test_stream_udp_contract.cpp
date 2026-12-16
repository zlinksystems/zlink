/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
const uint8_t body[] = {'H', 'P'};
const zlink_routing_id_t absent_rid = {4, {0, 0, 0, 1}};
#ifndef ZLINK_WITH_QUIC_SERVER
const char endpoint[] = "udp://127.0.0.1:*";
#endif

void assert_submit (zlink_submit_result_t expected_, int error_, void *stream_,
                    const zlink_routing_id_t *rid_ = &absent_rid,
                    uint16_t header_length_ = 1, const void *body_ = body,
                    size_t body_size_ = sizeof body)
{
    const auto result = zlink_stream_send_unreliable (
      stream_, rid_, 0, 0, header_length_, body_, body_size_);
    const int error = zlink_errno ();
    TEST_ASSERT_EQUAL_INT (expected_, result);
    TEST_ASSERT_EQUAL_INT (error_, error);
}

void test_wrong_socket_type ()
{
    void *socket = test_context_socket (ZLINK_SOCKET_PAIR);
    assert_submit (ZLINK_SUBMIT_INVALID_HANDLE, EFAULT, socket);
    test_context_socket_close_zero_linger (socket);
}

void test_closed_stream ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_add (poller, stream, NULL, ZLINK_POLLIN));
    test_context_socket_close_zero_linger (stream);
    const auto result = zlink_stream_send_unreliable (
      stream, &absent_rid, 0, 0, 1, body, sizeof body);
    const int error = zlink_errno ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_poller_remove (poller, stream));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_poller_destroy (&poller));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_HANDLE, result);
    TEST_ASSERT_EQUAL_INT (EFAULT, error);
}

void test_udp_message_info_size ()
{
    zlink_msg_t header;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&header));

    zlink_stream_udp_message_info_t small = {sizeof small - 1, 1, 2, 3, 4};
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_INVALID_ARGUMENT,
                           zlink_stream_get_udp_message_info (&header, &small));
    TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
    TEST_ASSERT_EQUAL_UINT32 (sizeof small - 1, small.size);
    TEST_ASSERT_EQUAL_UINT32 (1, small.sequence);
    TEST_ASSERT_EQUAL_UINT (2, small.binding_generation);
    TEST_ASSERT_EQUAL_UINT (3, small.channel);
    TEST_ASSERT_EQUAL_UINT (4, small.unreliable);

    struct extended_info_t
    {
        zlink_stream_udp_message_info_t info;
        uint32_t sentinel;
    } extended = {{sizeof extended, 1, 2, 3, 4}, 0x12345678};
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_stream_get_udp_message_info (&header, &extended.info));
    TEST_ASSERT_EQUAL_UINT32 (sizeof extended, extended.info.size);
    TEST_ASSERT_EQUAL_UINT32 (0, extended.info.sequence);
    TEST_ASSERT_EQUAL_UINT (0, extended.info.binding_generation);
    TEST_ASSERT_EQUAL_UINT (0, extended.info.channel);
    TEST_ASSERT_EQUAL_UINT (0, extended.info.unreliable);
    TEST_ASSERT_EQUAL_UINT32 (0x12345678, extended.sentinel);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&header));
}

void test_terminated_context ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_shutdown (get_test_context ()));
    assert_submit (ZLINK_SUBMIT_TERMINATED, ETERM, stream);
    test_context_socket_close (stream);
}

#ifndef ZLINK_WITH_QUIC_SERVER
void test_udp_max_connections_unavailable ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    int max_connections = 10000;
    size_t size = sizeof max_connections;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_NOT_SUPPORTED,
      zlink_set_stream_option (stream, ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS,
                               &max_connections, sizeof max_connections));
    TEST_ASSERT_EQUAL_INT (ENOTSUP, zlink_errno ());
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_NOT_SUPPORTED,
      zlink_get_stream_option (stream, ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS,
                               &max_connections, &size));
    TEST_ASSERT_EQUAL_INT (ENOTSUP, zlink_errno ());
    uint32_t max_body = 0;
    size = sizeof max_body;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_NOT_SUPPORTED,
      zlink_get_stream_option (stream, ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY,
                               &max_body, &size));
    TEST_ASSERT_EQUAL_INT (ENOTSUP, zlink_errno ());
    test_context_socket_close_zero_linger (stream);
}

void test_disabled_udp_bind ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_NOT_SUPPORTED, zlink_bind (stream, endpoint));
    TEST_ASSERT_EQUAL_INT (EPROTONOSUPPORT, zlink_errno ());
    test_context_socket_close_zero_linger (stream);
}

#endif

//  #6860: without UDP the call still serves tcp/tls/ws/wss/ipc STREAM routes,
//  so an absent or NULL route reports NOT_CONNECTED as it does with UDP.
void test_disabled_udp_send ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    const zlink_routing_id_t empty = {};
    assert_submit (ZLINK_SUBMIT_NOT_CONNECTED, ENOTCONN, stream, &empty);
    assert_submit (ZLINK_SUBMIT_NOT_CONNECTED, ENOTCONN, stream);
    assert_submit (ZLINK_SUBMIT_NOT_CONNECTED, ENOTCONN, stream, NULL, 0, NULL, 0);
    test_context_socket_close_zero_linger (stream);
}

//  #85 S6: the 0.36.0 UDP options were removed from the public enum. Their
//  former numbers are unknown STREAM options in every build: set and get fail
//  with INVALID_ARGUMENT even when errno was 0 before the call.
void test_removed_udp_options ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    const int removed[] = {0x3503, 0x3504, 0x3505, 0x3507};
    for (const int option : removed) {
        uint8_t value[32] = {};
        size_t size = sizeof value;
        errno = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_INVALID_ARGUMENT,
          zlink_set_stream_option (stream, static_cast<zlink_stream_option_t> (option),
                                   value, sizeof value));
        TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
        errno = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_INVALID_ARGUMENT,
          zlink_get_stream_option (stream, static_cast<zlink_stream_option_t> (option),
                                   value, &size));
        TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
    }
    test_context_socket_close_zero_linger (stream);
}

#ifdef ZLINK_WITH_QUIC_SERVER
//  08-stream.ko.md:182: a QUIC server build reports the public maximum, 890.
void test_quic_max_unreliable_body ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    uint32_t max_body = 0;
    size_t size = sizeof max_body;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_get_stream_option (
      stream, ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY, &max_body, &size));
    TEST_ASSERT_EQUAL_UINT32 (890, max_body);
    test_context_socket_close_zero_linger (stream);
}
#endif
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_wrong_socket_type);
    RUN_TEST (test_closed_stream);
    RUN_TEST (test_udp_message_info_size);
    RUN_TEST (test_terminated_context);
#ifndef ZLINK_WITH_QUIC_SERVER
    RUN_TEST (test_udp_max_connections_unavailable);
    RUN_TEST (test_disabled_udp_bind);
#endif
    RUN_TEST (test_disabled_udp_send);
    RUN_TEST (test_removed_udp_options);
#ifdef ZLINK_WITH_QUIC_SERVER
    RUN_TEST (test_quic_max_unreliable_body);
#endif
    return UNITY_END ();
}
