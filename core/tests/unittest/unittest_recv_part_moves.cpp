/* SPDX-License-Identifier: MPL-2.0 */

// Counts how often a received part changes its msg_t between the pipe and the
// caller. The linker wraps the two functions that move a msg_t (see
// CMakeLists.txt), so production Core carries no counter.
//
// A delivered part is written by the pipe dequeue straight into the caller's
// slot; only the first part stops once in between, while its record is
// admitted.
// Neither step goes through these functions, so any counted move is an
// additional stop on the way.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include "recv_record_peer_fixture.hpp"

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
thread_local bool counting = false;
thread_local size_t moves = 0;
}

extern "C" {
int __real__ZN5zlink5msg_t4moveERS0_ (zlink::msg_t *, zlink::msg_t &);
int __wrap__ZN5zlink5msg_t4moveERS0_ (zlink::msg_t *self_, zlink::msg_t &src_)
{
    if (counting)
        ++moves;
    return __real__ZN5zlink5msg_t4moveERS0_ (self_, src_);
}

zlink_config_result_t __real_zlink_msg_adopt (zlink_msg_t *, zlink_msg_t *);
zlink_config_result_t __wrap_zlink_msg_adopt (zlink_msg_t *dest_,
                                              zlink_msg_t *src_)
{
    if (counting)
        ++moves;
    return __real_zlink_msg_adopt (dest_, src_);
}
}

namespace
{
const int receivers[] = {ZLINK_CORE_SOCKET_ROUTER, ZLINK_CORE_SOCKET_DEALER};
const size_t part_counts[] = {1, 2, 10};

size_t count_receive_moves (recv_record_peer_t *peer_, zlink_msg_t *slots_,
                            size_t capacity_, zlink_recv_result_t expected_)
{
    size_t count = 0;
    moves = 0;
    counting = true;
    const zlink_recv_result_t rc =
      peer_->receive (slots_, capacity_, &count, ZLINK_RECV_FLAGS_NONE);
    counting = false;
    TEST_ASSERT_EQUAL_INT (expected_, rc);
    return moves;
}
}

void test_wrapped_moves_are_counted ()
{
    zlink_msg_t from;
    zlink_msg_t to;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&from));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&to));
    moves = 0;
    counting = true;
    zlink_msg_move (&to, &from);
    zlink_msg_adopt (&from, &to);
    counting = false;
    TEST_ASSERT_EQUAL_UINT64 (2, moves);
    zlink_msg_close (&from);
    zlink_msg_close (&to);
}

void test_delivered_part_makes_no_extra_move ()
{
    for (int receiver : receivers)
        for (size_t part_count : part_counts) {
            recv_record_peer_t peer (receiver);
            peer.send_text_record ("part", part_count);
            std::vector<zlink_msg_t> slots (part_count);
            const size_t extra = count_receive_moves (
              &peer, &slots[0], part_count, ZLINK_RECV_OK);
            assert_text_record (&slots[0], part_count, "part", part_count);
            zlink_multipart_close (&slots[0], part_count);
            TEST_ASSERT_EQUAL_UINT64 (0, extra);
        }
}

void test_short_capacity_moves_each_part_into_and_out_of_staging ()
{
    for (int receiver : receivers)
        for (size_t part_count : part_counts) {
            recv_record_peer_t peer (receiver);
            peer.send_text_record ("part", part_count);
            std::vector<zlink_msg_t> slots (part_count);
            const size_t staging = count_receive_moves (
              &peer, &slots[0], part_count - 1, ZLINK_RECV_BUFFER_TOO_SMALL);
            const size_t taking = count_receive_moves (
              &peer, &slots[0], part_count, ZLINK_RECV_OK);
            assert_text_record (&slots[0], part_count, "part", part_count);
            zlink_multipart_close (&slots[0], part_count);
            TEST_ASSERT_EQUAL_UINT64 (part_count, staging);
            TEST_ASSERT_EQUAL_UINT64 (part_count, taking);
        }
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_wrapped_moves_are_counted);
    RUN_TEST (test_delivered_part_makes_no_extra_move);
    RUN_TEST (test_short_capacity_moves_each_part_into_and_out_of_staging);
    return UNITY_END ();
}
