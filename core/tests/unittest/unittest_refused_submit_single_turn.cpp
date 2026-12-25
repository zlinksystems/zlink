/* SPDX-License-Identifier: MPL-2.0 */
// A refused DONTWAIT submit registers its WRITABLE wait token in the socket
// turn of its own admission attempt: the refusal takes the public-API sync no
// more often than an admitted submit of the same shape (#56). Registration
// and the readiness recheck stay in that one turn, so a credit or correlation
// release that races the refusal never loses the wake (05-polling §3).

#include "../testutil.hpp"
#include "../testutil_unity.hpp"
#include "runtime/core/pipe.hpp"
#include "runtime/sockets/common/socket_runtime.hpp"

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <string.h>
#include <thread>
#include <unity.h>

void setUp ()
{
    setup_test_context ();
}

void tearDown ()
{
    teardown_test_context ();
}

namespace
{
const uint64_t hwm_bytes = 16 * 1024;
const size_t payload_size = 1024;
const size_t correlation_payload_size = 65536;
const int receive_timeout_ms = 3000;
const int request_timeout_ms = 5000;

uint64_t turns ()
{
    return zlink::socket_lifecycle_coordinator_t::
      test_current_thread_sync_acquisitions ();
}

void set_int (void *socket_, zlink_option_t option_, int value_)
{
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, option_, &value_, sizeof (value_)));
}

void set_hwm (void *socket_, zlink_option_t option_)
{
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, option_, &hwm_bytes, sizeof (hwm_bytes)));
}

struct pair_t
{
    void *router;
    void *dealer;
};

const char peer_name[] = "PEER";

// small_hwm_ refuses on credit; the default HWM lets a large request reach
// the correlation budget first.
pair_t connect_pair (const char *endpoint_, bool small_hwm_ = true)
{
    pair_t pair;
    pair.router = test_context_socket (ZLINK_SOCKET_ROUTER);
    pair.dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    if (small_hwm_) {
        set_hwm (pair.dealer, ZLINK_OPT_SNDHWM);
        set_hwm (pair.dealer, ZLINK_OPT_RCVHWM);
        set_hwm (pair.router, ZLINK_OPT_SNDHWM);
        set_hwm (pair.router, ZLINK_OPT_RCVHWM);
    }
    set_int (pair.router, ZLINK_OPT_RCVTIMEO, receive_timeout_ms);
    set_int (pair.dealer, ZLINK_OPT_RCVTIMEO, receive_timeout_ms);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_routing_id (pair.dealer, peer_name, strlen (peer_name)));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (pair.router, endpoint_));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (pair.dealer, endpoint_));
    return pair;
}

void close_pair (const pair_t &pair_)
{
    test_context_socket_close_zero_linger (pair_.dealer);
    test_context_socket_close_zero_linger (pair_.router);
}

zlink_routing_id_t peer_rid ()
{
    zlink_routing_id_t rid;
    memset (&rid, 0, sizeof (rid));
    rid.size = static_cast<uint8_t> (strlen (peer_name));
    memcpy (rid.data, peer_name, rid.size);
    return rid;
}

void init_parts (zlink_msg_t *parts_, size_t part_count_, size_t size_)
{
    for (size_t i = 0; i != part_count_; ++i) {
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_msg_init_size (&parts_[i], size_));
        if (size_ != 0)
            memset (zlink_msg_data (&parts_[i]), 0x5a, size_);
    }
}

enum submit_kind_t
{
    submit_send,
    submit_send_rid,
    submit_request
};

struct attempt_t
{
    zlink_submit_result_t result;
    zlink_completion_id_t id;
    uint64_t turns;
};

// One DONTWAIT submit; counts the socket turns the calling thread took.
attempt_t submit (submit_kind_t kind_, void *socket_, size_t part_count_,
                  size_t size_, void *context_)
{
    zlink_msg_t parts[2];
    init_parts (parts, part_count_, size_);
    const zlink_routing_id_t rid = peer_rid ();
    attempt_t attempt;
    attempt.id = 0;
    const uint64_t before = turns ();
    if (kind_ == submit_send)
        attempt.result =
          zlink_send (socket_, parts, part_count_, ZLINK_SEND_FLAGS_DONTWAIT,
                      context_, context_ ? &attempt.id : NULL);
    else if (kind_ == submit_send_rid)
        attempt.result = zlink_send_rid (
          socket_, &rid, parts, part_count_, ZLINK_SEND_FLAGS_DONTWAIT,
          context_, context_ ? &attempt.id : NULL);
    else
        attempt.result = zlink_request (
          socket_, NULL, parts, part_count_, ZLINK_SEND_FLAGS_DONTWAIT,
          request_timeout_ms, context_, &attempt.id);
    attempt.turns = turns () - before;
    zlink_multipart_close (parts, part_count_);
    return attempt;
}

// Fills the target with admitted submits until the first refusal, which
// registers a token. Both the last admitted submit (no token waits yet, so no
// admission recheck) and the refusal take exactly one socket turn: the
// refusal registers its token inside its admission attempt's turn.
void check_refusal_turns (submit_kind_t kind_, void *socket_,
                          size_t part_count_, size_t size_)
{
    int context = 0;
    uint64_t admitted_turns = 0;
    int admitted = 0;
    for (;;) {
        const attempt_t attempt =
          submit (kind_, socket_, part_count_, size_, &context);
        if (attempt.result == ZLINK_SUBMIT_BACKPRESSURED) {
            TEST_ASSERT_GREATER_THAN_INT (0, admitted);
            TEST_ASSERT_NOT_EQUAL (0, attempt.id);
            printf ("kind=%d parts=%zu admitted_turns=%llu "
                    "refused_turns=%llu\n",
                    static_cast<int> (kind_), part_count_,
                    static_cast<unsigned long long> (admitted_turns),
                    static_cast<unsigned long long> (attempt.turns));
            // A socket's first request also starts its completion owner.
            if (admitted > 1)
                TEST_ASSERT_EQUAL_UINT64 (1, admitted_turns);
            TEST_ASSERT_EQUAL_UINT64 (1, attempt.turns);
            return;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, attempt.result);
        admitted_turns = attempt.turns;
        ++admitted;
        TEST_ASSERT_LESS_THAN_INT (100000, admitted);
    }
}
}

void test_send_refusal_takes_one_turn ()
{
    const pair_t pair = connect_pair ("inproc://refused-single-turn-send");
    check_refusal_turns (submit_send, pair.dealer, 1, payload_size);
    close_pair (pair);
}

void test_multipart_send_refusal_takes_one_turn ()
{
    const pair_t pair = connect_pair ("inproc://refused-single-turn-multi");
    check_refusal_turns (submit_send, pair.dealer, 2, payload_size);
    close_pair (pair);
}

void test_send_rid_refusal_takes_one_turn ()
{
    const pair_t pair = connect_pair ("inproc://refused-single-turn-rid");
    // One hello teaches the ROUTER the route.
    attempt_t hello = submit (submit_send, pair.dealer, 1, payload_size, NULL);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, hello.result);
    zlink_msg_t part;
    const zlink_routing_id_t *source = NULL;
    zlink_reply_token_t token = 0;
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK, zlink_router_recv (pair.router, &source, &token, &part, 1,
                                        &count, ZLINK_RECV_FLAGS_NONE));
    zlink_msg_close (&part);
    check_refusal_turns (submit_send_rid, pair.router, 1, payload_size);
    close_pair (pair);
}

void test_request_credit_refusal_takes_one_turn ()
{
    const pair_t pair = connect_pair ("inproc://refused-single-turn-credit");
    check_refusal_turns (submit_request, pair.dealer, 2, payload_size);
    close_pair (pair);
}

void test_request_correlation_refusal_takes_one_turn ()
{
    const pair_t pair =
      connect_pair ("inproc://refused-single-turn-correlation", false);
    check_refusal_turns (submit_request, pair.dealer, 2,
                         correlation_payload_size);
    close_pair (pair);
}

namespace
{
const int race_messages = 20000;
const int race_round = 1000;

// How fast the peer drains is up to the scheduler: a peer that keeps up leaves
// the sender without a single refusal. So the peer stops in front of every
// race_round-th message until the sender runs into the full queue. In even
// rounds it goes on once a refusal is waiting for its wake, which makes at
// least one refusal per even round certain. In odd rounds it goes on as soon as
// the refused attempt announces that it waits for credit, so its reads race the
// token registration. Between the stops both sides run freely.
class race_gate_t
{
  public:
    race_gate_t () : _armed (false), _refused (false), _finished (false) {}

    // Peer: returns once the sender cannot go on without it.
    void stop (int message_)
    {
        if (message_ % race_round != 0)
            return;
        const bool early = message_ / race_round % 2 != 0;
        std::unique_lock<std::mutex> lock (_sync);
        _armed = false;
        _changed.wait (lock, [&] {
            return _refused || _finished || (early && _armed);
        });
    }

    // Sender thread, inside its admission attempt.
    static void credit_wait_armed (void *gate_)
    {
        race_gate_t *const gate = static_cast<race_gate_t *> (gate_);
        gate->set (&gate->_armed, true);
    }
    void set_refused (bool refused_) { set (&_refused, refused_); }
    void finish () { set (&_finished, true); }

  private:
    void set (bool *flag_, bool value_)
    {
        {
            std::lock_guard<std::mutex> lock (_sync);
            *flag_ = value_;
        }
        _changed.notify_one ();
    }

    std::mutex _sync;
    std::condition_variable _changed;
    bool _armed;
    bool _refused;
    bool _finished;
};

// Waits for the WRITABLE wake of one refused token. REQUEST completions that
// arrive meanwhile are counted. A lost wake times out and fails.
bool wait_writable (void *dealer_, void *context_, int *request_completions_)
{
    for (;;) {
        zlink_completion_t completion;
        memset (&completion, 0, sizeof (completion));
        completion.struct_size = sizeof (completion);
        if (zlink_completion_recv (dealer_, &completion, ZLINK_RECV_FLAGS_NONE)
            != ZLINK_RECV_OK)
            return false;
        const zlink_completion_kind_t kind = completion.kind;
        void *const context = completion.user_context;
        const bool request_ok =
          kind == ZLINK_COMPLETION_REQUEST
          && completion.request_result == ZLINK_REQUEST_OK;
        zlink_completion_close (&completion);
        if (kind == ZLINK_COMPLETION_WRITABLE && context == context_)
            return true;
        if (!request_ok)
            return false;
        ++*request_completions_;
    }
}

// The peer drains on its own thread while the sender runs into refusals, so
// credit (and, for REQUEST, correlation) recovery races their registration.
void run_refusal_race (submit_kind_t kind_, const char *endpoint_)
{
    const pair_t pair = connect_pair (endpoint_);
    std::atomic<int> received (0);
    race_gate_t gate;
    std::thread peer ([&] {
        for (int i = 0; i != race_messages; ++i) {
            gate.stop (i);
            zlink_msg_t parts[2];
            const zlink_routing_id_t *source = NULL;
            zlink_reply_token_t token = 0;
            size_t count = 0;
            if (zlink_router_recv (pair.router, &source, &token, parts, 2,
                                   &count, ZLINK_RECV_FLAGS_NONE)
                != ZLINK_RECV_OK)
                return;
            const zlink_routing_id_t rid = *source;
            zlink_multipart_close (parts, count);
            if (kind_ == submit_request) {
                zlink_msg_t reply;
                zlink_msg_init (&reply);
                if (zlink_reply (pair.router, &rid, token, &reply, 1)
                    != ZLINK_SUBMIT_OK)
                    return;
                zlink_msg_close (&reply);
            }
            received.fetch_add (1, std::memory_order_relaxed);
        }
    });

    // Assertions wait for the peer: a lost wake times the receives out.
    int context = 0;
    int sent = 0;
    int refusals = 0;
    int request_completions = 0;
    bool woken = true;
    zlink_submit_result_t unexpected = ZLINK_SUBMIT_OK;
    zlink::test_set_pipe_credit_wait_hook (&race_gate_t::credit_wait_armed,
                                           &gate);
    while (sent != race_messages && woken
           && unexpected == ZLINK_SUBMIT_OK) {
        const attempt_t attempt =
          submit (kind_, pair.dealer, kind_ == submit_request ? 2 : 1,
                  payload_size, &context);
        if (attempt.result == ZLINK_SUBMIT_OK)
            ++sent;
        else if (attempt.result != ZLINK_SUBMIT_BACKPRESSURED)
            unexpected = attempt.result;
        else {
            ++refusals;
            gate.set_refused (true);
            woken = wait_writable (pair.dealer, &context,
                                   &request_completions);
            gate.set_refused (false);
        }
    }
    zlink::test_set_pipe_credit_wait_hook (NULL, NULL);
    gate.finish ();
    bool completed = true;
    while (woken && kind_ == submit_request
           && request_completions != sent && completed) {
        zlink_completion_t completion;
        memset (&completion, 0, sizeof (completion));
        completion.struct_size = sizeof (completion);
        completed = zlink_completion_recv (pair.dealer, &completion,
                                           ZLINK_RECV_FLAGS_NONE)
                      == ZLINK_RECV_OK
                    && completion.kind == ZLINK_COMPLETION_REQUEST
                    && completion.request_result == ZLINK_REQUEST_OK;
        if (completed) {
            zlink_completion_close (&completion);
            ++request_completions;
        }
    }
    peer.join ();
    printf ("kind=%d messages=%d refusals=%d\n", static_cast<int> (kind_),
            sent, refusals);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, unexpected);
    TEST_ASSERT_TRUE_MESSAGE (woken, "WRITABLE wake lost after a refusal");
    TEST_ASSERT_TRUE (completed);
    TEST_ASSERT_EQUAL_INT (race_messages, sent);
    TEST_ASSERT_EQUAL_INT (race_messages, received.load ());
    // One per even round at least; without them the test saw nothing.
    TEST_ASSERT_GREATER_OR_EQUAL_INT (race_messages / race_round / 2, refusals);
    close_pair (pair);
}
}

void test_send_refusal_racing_credit_loses_no_wake ()
{
    run_refusal_race (submit_send, "inproc://refused-race-send");
}

void test_request_refusal_racing_release_loses_no_wake ()
{
    run_refusal_race (submit_request, "inproc://refused-race-request");
}

int main ()
{
    setup_test_environment ();

    UNITY_BEGIN ();
    RUN_TEST (test_send_refusal_takes_one_turn);
    RUN_TEST (test_multipart_send_refusal_takes_one_turn);
    RUN_TEST (test_send_rid_refusal_takes_one_turn);
    RUN_TEST (test_request_credit_refusal_takes_one_turn);
    RUN_TEST (test_request_correlation_refusal_takes_one_turn);
    RUN_TEST (test_send_refusal_racing_credit_loses_no_wake);
    RUN_TEST (test_request_refusal_racing_release_loses_no_wake);
    return UNITY_END ();
}
