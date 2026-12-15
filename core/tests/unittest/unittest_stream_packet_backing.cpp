/* SPDX-License-Identifier: MPL-2.0 */

#include "contract_socket_pair_fixture.hpp"
#include "protocol/wire.hpp"

#include <algorithm>
#include <string>

void setUp () { setup_test_context (); }
void tearDown () { teardown_test_context (); }

namespace
{
void write_fragment (contract_socket_pair_t &pair_, const char *bytes_, size_t size_)
{
    zlink::msg_t raw;
    TEST_ASSERT_SUCCESS_ERRNO (raw.init_buffer (bytes_, size_));
    TEST_ASSERT_TRUE (pair_.application[0]->write_and_flush (&raw));
    pair_.pump ();
}

void check_fragmented_packet (size_t header_size_)
{
    const uint64_t hwm = 4096;
    const int64_t limit = 256 * 1024;
    void *writer = test_context_socket (ZLINK_SOCKET_PAIR);
    void *reader = test_context_socket (ZLINK_SOCKET_STREAM);
    const zlink_stream_recv_mode_t mode = ZLINK_STREAM_RECV_MODE_PACKET;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_stream_option (
      reader, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof (mode)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (
      reader, ZLINK_OPT_RCVHWM, &hwm, sizeof (hwm)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (
      reader, ZLINK_OPT_MAXMSGSIZE, &limit, sizeof (limit)));
    contract_socket_pair_t pair (writer, reader, 1, 1, true, hwm);

    const std::string header_bytes (header_size_, 'h');
    std::string body_bytes (limit - header_size_, 'b');
    for (size_t i = 0; i < body_bytes.size (); ++i)
        body_bytes[i] = static_cast<char> (i % 251);
    const std::string payload = header_bytes + body_bytes;
    char prefix[6];
    zlink::put_uint16 (reinterpret_cast<unsigned char *> (prefix), header_size_);
    zlink::put_uint32 (reinterpret_cast<unsigned char *> (prefix + 2), body_bytes.size ());

    zlink_msg_t header, body;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&header));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&body));
    const zlink_routing_id_t *rid = NULL;
    const auto read = [&] {
        return zlink_stream_recv_packet (
          reader, &rid, &header, &body, ZLINK_RECV_FLAGS_DONTWAIT);
    };
    const auto &state = pair.application[1]->stream_packet_state ();
    const auto check_backing = [&] (size_t arrived_) {
        const size_t backing = state.header.size () + state.body.size ();
        TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (arrived_, backing);
        TEST_ASSERT_LESS_OR_EQUAL_UINT64 (arrived_ + arrived_ / 2, backing);
    };

    write_fragment (pair, prefix, sizeof (prefix));
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, read ());
    check_backing (0);
    for (size_t sent = 0; sent < payload.size ();) {
        const size_t chunk = std::min (size_t (3001), payload.size () - sent);
        write_fragment (pair, payload.data () + sent, chunk);
        sent += chunk;
        if (sent < payload.size ()) {
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, read ());
            check_backing (sent);
        } else {
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, read ());
        }
    }

    TEST_ASSERT_NOT_NULL (rid);
    TEST_ASSERT_EQUAL_UINT64 (header_size_, zlink_msg_size (&header));
    TEST_ASSERT_EQUAL_UINT64 (body_bytes.size (), zlink_msg_size (&body));
    if (header_size_)
        TEST_ASSERT_EQUAL_MEMORY (header_bytes.data (), zlink_msg_data (&header),
                                  header_size_);
    TEST_ASSERT_EQUAL_MEMORY (body_bytes.data (), zlink_msg_data (&body),
                              body_bytes.size ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&header));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&body));
    test_context_socket_close_zero_linger (writer);
    test_context_socket_close_zero_linger (reader);
}

void test_split_body_at_limit () { check_fragmented_packet (0); }
void test_split_header_and_body_at_limit () { check_fragmented_packet (8192); }
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_split_body_at_limit);
    RUN_TEST (test_split_header_and_body_at_limit);
    return UNITY_END ();
}
