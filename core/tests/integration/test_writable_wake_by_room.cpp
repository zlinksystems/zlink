/* SPDX-License-Identifier: MPL-2.0 */
// WRITABLE wake budget: one credit edge wakes only the FIFO head tokens that
// fit the target's room, and woken tokens a caller abandons never stall the
// rest (05-polling §3, #56).
#include "testutil.hpp"
#include "testutil_unity.hpp"

#include <vector>

void setUp () { setup_test_context (); }
void tearDown () { teardown_test_context (); }

namespace
{
const size_t payload_size = 1024;
const uint64_t hwm_bytes = 16 * 1024;
const int receive_timeout_ms = 3000;

zlink_submit_result_t send_payload (void *dealer_, void *context_,
                                    zlink_completion_id_t *id_)
{
    zlink_msg_t part;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&part, payload_size));
    memset (zlink_msg_data (&part), 0x5a, payload_size);
    const zlink_submit_result_t rc = zlink_send (
      dealer_, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, context_, id_);
    zlink_msg_close (&part);
    return rc;
}

void receive_payload (void *router_)
{
    zlink_msg_t part;
    const zlink_routing_id_t *rid = NULL;
    zlink_reply_token_t token = 0;
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK, zlink_router_recv (router_, &rid, &token, &part, 1,
                                        &count, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT64 (1, count);
    TEST_ASSERT_EQUAL_UINT64 (payload_size, zlink_msg_size (&part));
    zlink_msg_close (&part);
}

struct pair_t
{
    void *router;
    void *dealer;
};

pair_t connect_pair (const char *endpoint_)
{
    pair_t pair;
    pair.router = test_context_socket (ZLINK_SOCKET_ROUTER);
    pair.dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_set_option (pair.dealer, ZLINK_OPT_SNDHWM,
                                         &hwm_bytes, sizeof (hwm_bytes)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_set_option (pair.router, ZLINK_OPT_RCVHWM,
                                         &hwm_bytes, sizeof (hwm_bytes)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (pair.router, ZLINK_OPT_RCVTIMEO, &receive_timeout_ms,
                        sizeof (receive_timeout_ms)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (pair.dealer, ZLINK_OPT_RCVTIMEO, &receive_timeout_ms,
                        sizeof (receive_timeout_ms)));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (pair.router, endpoint_));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (pair.dealer, endpoint_));
    return pair;
}

// Fills the pipe with token-free sends and returns how many messages it held.
int fill (void *dealer_)
{
    int filled = 0;
    for (;;) {
        const zlink_submit_result_t rc = send_payload (dealer_, NULL, NULL);
        if (rc == ZLINK_SUBMIT_BACKPRESSURED)
            return filled;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
        ++filled;
        TEST_ASSERT_LESS_THAN_INT (100000, filled);
    }
}

void register_waiters (void *dealer_, std::vector<int> *contexts_)
{
    for (size_t i = 0; i != contexts_->size (); ++i) {
        zlink_completion_id_t id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               send_payload (dealer_, &(*contexts_)[i], &id));
        TEST_ASSERT_NOT_EQUAL (0, id);
    }
}

// Waits for the first record, then drains to NO_DATA. Returns the woken
// contexts in delivery order.
std::vector<void *> drain_writable (void *dealer_)
{
    std::vector<void *> woken;
    zlink_recv_flags_t flags = ZLINK_RECV_FLAGS_NONE;
    for (;;) {
        zlink_completion_t completion;
        memset (&completion, 0, sizeof (completion));
        completion.struct_size = sizeof (completion);
        const zlink_recv_result_t rc =
          zlink_completion_recv (dealer_, &completion, flags);
        if (rc == ZLINK_RECV_NO_DATA)
            return woken;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, completion.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, completion.send_result);
        woken.push_back (completion.user_context);
        zlink_completion_close (&completion);
        flags = ZLINK_RECV_FLAGS_DONTWAIT;
    }
}
}

// One credit edge wakes the FIFO head that fits the room, not every waiter.
void test_credit_wakes_only_room_in_fifo_order ()
{
    pair_t pair = connect_pair ("inproc://writable-wake-room");
    const int filled = fill (pair.dealer);
    TEST_ASSERT_GREATER_THAN_INT (1, filled);
    std::vector<int> contexts (static_cast<size_t> (filled) * 4);
    register_waiters (pair.dealer, &contexts);

    for (int i = 0; i != filled; ++i)
        receive_payload (pair.router);

    const std::vector<void *> woken = drain_writable (pair.dealer);
    TEST_ASSERT_GREATER_THAN_UINT64 (0, woken.size ());
    // The room is `filled` messages (+1 for the admission rule that admits
    // while in-flight bytes stay below HWM).
    TEST_ASSERT_LESS_OR_EQUAL_UINT64 (static_cast<size_t> (filled) + 1,
                                      woken.size ());
    for (size_t i = 0; i != woken.size (); ++i)
        TEST_ASSERT_EQUAL_PTR (&contexts[i], woken[i]);
}

// A caller that drains woken records and never resubmits still lets every
// later token wake while the room stays free.
void test_abandoned_wake_does_not_stall_later_tokens ()
{
    pair_t pair = connect_pair ("inproc://writable-wake-abandon");
    const int filled = fill (pair.dealer);
    std::vector<int> contexts (static_cast<size_t> (filled) * 4);
    register_waiters (pair.dealer, &contexts);
    for (int i = 0; i != filled; ++i)
        receive_payload (pair.router);

    size_t woken_total = 0;
    for (int round = 0; woken_total < contexts.size (); ++round) {
        TEST_ASSERT_LESS_THAN_INT (static_cast<int> (contexts.size ()) + 2,
                                   round);
        const std::vector<void *> woken = drain_writable (pair.dealer);
        TEST_ASSERT_GREATER_THAN_UINT64 (0, woken.size ());
        for (size_t i = 0; i != woken.size (); ++i)
            TEST_ASSERT_EQUAL_PTR (&contexts[woken_total + i], woken[i]);
        woken_total += woken.size ();
    }
    TEST_ASSERT_EQUAL_UINT64 (contexts.size (), woken_total);
}

// Woken callers that resubmit in order get admitted; tokens beyond the room
// keep waiting and the whole backlog is delivered without loss.
void test_resubmit_cycle_delivers_every_message ()
{
    pair_t pair = connect_pair ("inproc://writable-wake-cycle");
    const int filled = fill (pair.dealer);
    std::vector<int> contexts (static_cast<size_t> (filled) * 4);
    register_waiters (pair.dealer, &contexts);

    size_t delivered = 0;
    size_t admitted = 0;
    size_t woken_total = 0;
    const size_t backlog = static_cast<size_t> (filled) + contexts.size ();
    while (admitted < contexts.size ()) {
        while (delivered < backlog && delivered < admitted + filled) {
            receive_payload (pair.router);
            ++delivered;
        }
        const std::vector<void *> woken = drain_writable (pair.dealer);
        woken_total += woken.size ();
        TEST_ASSERT_LESS_THAN_UINT64 (contexts.size () * 3, woken_total);
        for (size_t i = 0; i != woken.size (); ++i) {
            zlink_completion_id_t id = 0;
            const zlink_submit_result_t rc =
              send_payload (pair.dealer, woken[i], &id);
            if (rc == ZLINK_SUBMIT_OK)
                ++admitted;
            else
                TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, rc);
        }
    }
    while (delivered < backlog) {
        receive_payload (pair.router);
        ++delivered;
    }
}

namespace
{
zlink_submit_result_t send_to (void *router_, const zlink_routing_id_t *rid_,
                               void *context_)
{
    zlink_msg_t part;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&part, payload_size));
    memset (zlink_msg_data (&part), 0x5a, payload_size);
    zlink_completion_id_t id = 0;
    const zlink_submit_result_t rc = zlink_send_rid (
      router_, rid_, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, context_,
      context_ ? &id : NULL);
    zlink_msg_close (&part);
    return rc;
}

void receive_on_dealer (void *dealer_)
{
    zlink_msg_t part;
    const zlink_routing_id_t *rid = NULL;
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (dealer_, &rid, &part, 1, &count, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT64 (payload_size, zlink_msg_size (&part));
    zlink_msg_close (&part);
}
}

// ROUTER keeps one budget per RID: credit at one peer wakes only that RID's
// FIFO head, and the other RID's tokens stay asleep.
void test_router_budget_is_per_rid ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_SNDHWM, &hwm_bytes, sizeof (hwm_bytes)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_RCVTIMEO, &receive_timeout_ms,
                        sizeof (receive_timeout_ms)));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router, "inproc://writable-wake-rid"));
    void *dealers[2];
    zlink_routing_id_t rids[2];
    const char *names[2] = {"PEER-A", "PEER-B"};
    for (int i = 0; i != 2; ++i) {
        dealers[i] = test_context_socket (ZLINK_SOCKET_DEALER);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK, zlink_set_option (dealers[i], ZLINK_OPT_RCVHWM,
                                             &hwm_bytes, sizeof (hwm_bytes)));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (dealers[i], ZLINK_OPT_RCVTIMEO, &receive_timeout_ms,
                            sizeof (receive_timeout_ms)));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_routing_id (dealers[i], names[i], strlen (names[i])));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                               zlink_connect (dealers[i], "inproc://writable-wake-rid"));
        // One hello teaches the ROUTER the route.
        zlink_completion_id_t id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               send_payload (dealers[i], NULL, &id));
        receive_payload (router);
        memset (&rids[i], 0, sizeof (rids[i]));
        rids[i].size = static_cast<uint8_t> (strlen (names[i]));
        memcpy (rids[i].data, names[i], rids[i].size);
    }

    int filled[2] = {0, 0};
    for (int i = 0; i != 2; ++i) {
        for (;;) {
            const zlink_submit_result_t rc = send_to (router, &rids[i], NULL);
            if (rc == ZLINK_SUBMIT_BACKPRESSURED)
                break;
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
            TEST_ASSERT_LESS_THAN_INT (100000, ++filled[i]);
        }
    }
    const size_t per_rid = static_cast<size_t> (filled[0]) * 4;
    std::vector<int> contexts (per_rid * 2);
    for (size_t i = 0; i != per_rid; ++i)
        for (int r = 0; r != 2; ++r)
            TEST_ASSERT_EQUAL_INT (
              ZLINK_SUBMIT_BACKPRESSURED,
              send_to (router, &rids[r], &contexts[i * 2 + r]));

    for (int i = 0; i != filled[0]; ++i)
        receive_on_dealer (dealers[0]);

    const std::vector<void *> woken = drain_writable (router);
    TEST_ASSERT_GREATER_THAN_UINT64 (0, woken.size ());
    TEST_ASSERT_LESS_OR_EQUAL_UINT64 (static_cast<size_t> (filled[0]) + 1,
                                      woken.size ());
    for (size_t i = 0; i != woken.size (); ++i)
        TEST_ASSERT_EQUAL_PTR (&contexts[i * 2], woken[i]);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_credit_wakes_only_room_in_fifo_order);
    RUN_TEST (test_abandoned_wake_does_not_stall_later_tokens);
    RUN_TEST (test_resubmit_cycle_delivers_every_message);
    RUN_TEST (test_router_budget_is_per_rid);
    return UNITY_END ();
}
