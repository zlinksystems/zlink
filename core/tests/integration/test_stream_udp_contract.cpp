/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
const uint8_t body[] = {'H', 'P'};
const uint8_t key[32] = {42};
const uint64_t protocol_id = 0x6533;
const zlink_routing_id_t absent_rid = {4, {0, 0, 0, 1}};
const char endpoint[] = "udp://127.0.0.1:*";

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

#ifdef ZLINK_HAVE_UDP
void test_missing_routing_id ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    const zlink_routing_id_t empty = {};
    assert_submit (ZLINK_SUBMIT_NOT_CONNECTED, ENOTCONN, stream, &empty);
    assert_submit (ZLINK_SUBMIT_NOT_CONNECTED, ENOTCONN, stream, NULL);
    assert_submit (ZLINK_SUBMIT_NOT_CONNECTED, ENOTCONN, stream);
    test_context_socket_close_zero_linger (stream);
}

void test_terminated_context ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_shutdown (get_test_context ()));
    assert_submit (ZLINK_SUBMIT_TERMINATED, ETERM, stream);
    test_context_socket_close (stream);
}

void test_raw_and_incomplete_udp_bind ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    zlink_stream_recv_mode_t mode = ZLINK_STREAM_RECV_MODE_RAW;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_stream_option (
      stream, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_NOT_SUPPORTED, zlink_bind (stream, endpoint));
    TEST_ASSERT_EQUAL_INT (ENOTSUP, zlink_errno ());

    mode = ZLINK_STREAM_RECV_MODE_PACKET;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_stream_option (
      stream, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_stream_option (
      stream, ZLINK_STREAM_OPT_UDP_PROTOCOL_ID, &protocol_id, sizeof protocol_id));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_INVALID_ARGUMENT, zlink_bind (stream, endpoint));
    TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
    test_context_socket_close_zero_linger (stream);

    stream = test_context_socket (ZLINK_SOCKET_STREAM);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_stream_option (
      stream, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_stream_option (
      stream, ZLINK_STREAM_OPT_UDP_PRIVATE_KEY, key, sizeof key));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_INVALID_ARGUMENT, zlink_bind (stream, endpoint));
    TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
    test_context_socket_close_zero_linger (stream);
}

void test_udp_keys_are_write_only ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    const zlink_stream_option_t key_options[] = {
      ZLINK_STREAM_OPT_UDP_PRIVATE_KEY, ZLINK_STREAM_OPT_UDP_PREVIOUS_PRIVATE_KEY};
    for (auto option : key_options) {
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_INVALID_ARGUMENT,
                               zlink_set_stream_option (stream, option, key, sizeof key - 1));
        TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_INVALID_ARGUMENT,
                               zlink_set_stream_option (stream, option, NULL, sizeof (int)));
        TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_set_stream_option (stream, option, key, sizeof key));
        uint8_t output[sizeof key] = {};
        const uint8_t zero[sizeof key] = {};
        size_t size = sizeof output;
        TEST_ASSERT_NOT_EQUAL (ZLINK_CONFIG_OK,
                               zlink_get_stream_option (stream, option, output, &size));
        TEST_ASSERT_EQUAL_UINT (sizeof output, size);
        TEST_ASSERT_EQUAL_MEMORY (zero, output, size);
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_stream_option (
      stream, ZLINK_STREAM_OPT_UDP_PREVIOUS_PRIVATE_KEY, NULL, 0));
    test_context_socket_close_zero_linger (stream);
}
#endif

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
    test_context_socket_close_zero_linger (stream);
}

#endif

#ifndef ZLINK_HAVE_UDP
const zlink_stream_option_t udp_options[] = {
  ZLINK_STREAM_OPT_UDP_PRIVATE_KEY,
  ZLINK_STREAM_OPT_UDP_PREVIOUS_PRIVATE_KEY,
  ZLINK_STREAM_OPT_UDP_PROTOCOL_ID,
  ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY,
  ZLINK_STREAM_OPT_UDP_PUBLIC_ADDRESS,
};

#ifndef ZLINK_WITH_QUIC_SERVER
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
    assert_submit (ZLINK_SUBMIT_NOT_CONNECTED, ENOTCONN, stream);
    assert_submit (ZLINK_SUBMIT_NOT_CONNECTED, ENOTCONN, stream, NULL, 0, NULL, 0);
    test_context_socket_close_zero_linger (stream);
}

void test_disabled_udp_option_set ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    for (auto option : udp_options) {
#ifdef ZLINK_WITH_QUIC_SERVER
        if (option == ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY)
            continue; // Readable in a QUIC build (08-stream.ko.md:182).
#endif
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_NOT_SUPPORTED,
                               zlink_set_stream_option (stream, option, key, sizeof key));
        TEST_ASSERT_EQUAL_INT (ENOTSUP, zlink_errno ());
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

void test_disabled_udp_option_get ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    for (auto option : udp_options) {
#ifdef ZLINK_WITH_QUIC_SERVER
        if (option == ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY)
            continue;
#endif
        uint8_t output[sizeof key] = {};
        size_t size = sizeof output;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_NOT_SUPPORTED,
                               zlink_get_stream_option (stream, option, output, &size));
        TEST_ASSERT_EQUAL_INT (ENOTSUP, zlink_errno ());
    }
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
#ifndef ZLINK_WITH_QUIC_SERVER
    RUN_TEST (test_udp_max_connections_unavailable);
#endif
#ifdef ZLINK_HAVE_UDP
    RUN_TEST (test_missing_routing_id);
    RUN_TEST (test_terminated_context);
    RUN_TEST (test_raw_and_incomplete_udp_bind);
    RUN_TEST (test_udp_keys_are_write_only);
#else
#ifndef ZLINK_WITH_QUIC_SERVER
    RUN_TEST (test_disabled_udp_bind);
#endif
    RUN_TEST (test_disabled_udp_send);
    RUN_TEST (test_disabled_udp_option_set);
    RUN_TEST (test_disabled_udp_option_get);
#ifdef ZLINK_WITH_QUIC_SERVER
    RUN_TEST (test_quic_max_unreliable_body);
#endif
#endif
    return UNITY_END ();
}
