/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "api/socket/socket_api_internal.hpp"
#include "core/session_base.hpp"
#include "sockets/common/socket_base.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>

namespace zlink
{
class session_termination_test_access_t
{
  public:
    struct snapshot_t
    {
        uint32_t refs;
        bool active;
        bool quiesce_pending;
        bool pending_term_acks;
        size_t pipes;
    };

    static snapshot_t read (socket_base_t *socket_)
    {
        snapshot_t state;
        {
            scoped_lock_t lock (socket_->_transport_pair_owner_progress_sync);
            state.refs = socket_->_transport_pair_owner_progress_refs;
            state.active = socket_->lifecycle_coordinator ().is_async_mailbox_active ();
            state.quiesce_pending = socket_->lifecycle_coordinator ().is_async_quiesce_pending ();
        }
        state.pending_term_acks = socket_->has_pending_term_acks ();
        {
            scoped_lock_t lock (socket_->monitor_runtime ().sync);
            state.pipes = socket_->endpoint_runtime ().attached_pipe_count ();
        }
        return state;
    }
};
}

namespace
{
using zlink::accepted_progress_test_stage_t;
typedef zlink::session_termination_test_access_t test_access_t;

const int progress_timeout_ms = 3000;
const int close_timeout_ms = 5000;
const int peer_close_timeout_ms = 500;
const int reconnect_delay_ms = 60000;
const int hook_hold_timeout_ms = 2500;
const int second_lane_timeout_ms = 1000;
const int handover_timeout_ms = 1500;
const int handover_join_timeout_ms = 12000;
const int router_pair_lanes = 2;

zlink::socket_base_t *core_socket (void *socket_)
{
    zlink::socket_base_t *const core = as_socket_handle (socket_).socket;
    TEST_ASSERT_NOT_NULL (core);
    return core;
}

void set_int (void *socket_, zlink_option_t option_, int value_)
{
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (socket_, option_, &value_, sizeof (value_)));
}

void *make_peer (void *ctx_, zlink_socket_type_t type_, const char *rid_)
{
    void *const peer = zlink_socket (ctx_, type_);
    TEST_ASSERT_NOT_NULL (peer);
    if (rid_)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (peer, rid_, strlen (rid_)));
    set_int (peer, ZLINK_OPT_RCVTIMEO, progress_timeout_ms);
    set_int (peer, ZLINK_OPT_SNDTIMEO, progress_timeout_ms);
    set_int (peer, ZLINK_OPT_LINGER, 0);
    set_int (peer, ZLINK_OPT_RECONNECT_IVL, reconnect_delay_ms);
    return peer;
}

void *make_probe_router (void *ctx_, bool handover_)
{
    void *const router = make_peer (ctx_, ZLINK_SOCKET_ROUTER, "R");
    if (handover_)
        set_int (router, ZLINK_OPT_RID_DUPLICATE_POLICY, ZLINK_RID_DUPLICATE_HANDOVER);
    const int probe = 1;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_router_option (router, ZLINK_ROUTER_OPT_PROBE, &probe, sizeof (probe)));
    return router;
}

void *register_completion_poller (void *router_)
{
    void *const poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_add (poller, router_, router_, ZLINK_POLLCOMPLETION));
    return poller;
}

void unregister_completion_poller (void **poller_, void *router_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_poller_remove (*poller_, router_));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (poller_));
}

test_access_t::snapshot_t wait_for_detached_owner (zlink::socket_base_t *router_)
{
    test_access_t::snapshot_t state;
    const bool detached = zlink_test_wait_until (progress_timeout_ms, [&] {
        state = test_access_t::read (router_);
        return state.refs == 0 && !state.active && !state.quiesce_pending
               && !state.pending_term_acks;
    });
    printf ("Before peer event: refs=%u active=%d quiesce=%d pending_acks=%d pipes=%zu\n",
            state.refs, state.active, state.quiesce_pending, state.pending_term_acks, state.pipes);
    TEST_ASSERT_TRUE_MESSAGE (detached, "ROUTER command executor still active");
    return state;
}

void close_and_term (void *ctx_, void *first_, void *second_ = NULL)
{
    std::atomic<bool> finished (false);
    int first_rc = ZLINK_CLOSE_OK;
    int second_rc = ZLINK_CLOSE_OK;
    int term_rc = 0;
    std::thread closer ([&] {
        first_rc = zlink_close (first_);
        if (second_)
            second_rc = zlink_close (second_);
        term_rc = zlink_ctx_term (ctx_);
        finished.store (true);
    });
    if (!zlink_test_wait_until_step (close_timeout_ms, 1, [&] { return finished.load (); })) {
        fprintf (stderr, "Socket close and context termination exceeded %d ms\n", close_timeout_ms);
        std::abort ();
    }
    closer.join ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, first_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, second_rc);
    TEST_ASSERT_EQUAL_INT (0, term_rc);
}

int receive_probe (void *peer_)
{
    char buffer[16];
    const int rc = zlink_recv (peer_, buffer, sizeof (buffer), 0);
    printf ("DEALER probe receive: rc=%d errno=%d\n", rc, rc < 0 ? errno : 0);
    return rc;
}

void round_trip (void *router_, void *dealer_, const char *rid_)
{
    send_string_expect_success (dealer_, "ping", 0);
    char buffer[16];
    zlink_routing_id_t source;
    TEST_ASSERT_EQUAL_INT (4, test_recv_router (router_, buffer, sizeof (buffer), 0, &source));
    TEST_ASSERT_EQUAL_STRING_LEN ("ping", buffer, 4);
    if (rid_) {
        TEST_ASSERT_EQUAL_UINT8 (strlen (rid_), source.size);
        TEST_ASSERT_EQUAL_MEMORY (rid_, source.data, source.size);
    }
    zlink_msg_t reply;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&reply, 4));
    memcpy (zlink_msg_data (&reply), "pong", 4);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_send_rid (router_, &source, &reply, 1,
                                                            ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    recv_string_expect_success (dealer_, "pong", 0);
}

enum peer_event_t
{
    late_reconnect,
    same_routing_id_handover,
    peer_close
};

void check_peer_event (const char *bind_address_, peer_event_t event_)
{
    void *const ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *const router = make_probe_router (ctx, event_ == same_routing_id_handover);
    zlink::socket_base_t *const core = core_socket (router);
    char endpoint[MAX_SOCKET_STRING];
    test_bind (router, bind_address_, endpoint, sizeof (endpoint));

    const char *const rid = event_ == late_reconnect ? NULL : "P";
    void *peer = make_peer (ctx, ZLINK_SOCKET_DEALER, rid);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (peer, endpoint));
    TEST_ASSERT_EQUAL_INT (0, receive_probe (peer));
    TEST_ASSERT_TRUE (zlink_test_wait_until (progress_timeout_ms,
                                             [&] { return test_access_t::read (core).refs == 0; }));

    // The public poller stops the idle command executor before the peer event.
    // Leave it registered without waiting on it through the probe or pipe check.
    void *poller = register_completion_poller (router);
    const test_access_t::snapshot_t before = wait_for_detached_owner (core);
    TEST_ASSERT_EQUAL_UINT (1, before.pipes);

    if (event_ == peer_close) {
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (peer));
        test_access_t::snapshot_t after;
        const bool cleaned = zlink_test_wait_until (peer_close_timeout_ms, [&] {
            after = test_access_t::read (core);
            return after.pipes == 0 && !after.pending_term_acks;
        });
        printf ("Peer close: pipes=%zu pending_acks=%d\n", after.pipes, after.pending_term_acks);
        unregister_completion_poller (&poller, router);
        close_and_term (ctx, router);
        TEST_ASSERT_TRUE_MESSAGE (cleaned, "peer pipe still attached after 500 ms");
        return;
    }

    void *old_peer = NULL;
    if (event_ == late_reconnect) {
        TEST_ASSERT_SUCCESS_ERRNO (zlink_disconnect (peer, endpoint));
        msleep (100);
        wait_for_detached_owner (core);
    } else {
        old_peer = peer;
        peer = make_peer (ctx, ZLINK_SOCKET_DEALER, rid);
    }
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (peer, endpoint));
    const int probe_rc = receive_probe (peer);
    bool cleaned = true;
    if (old_peer) {
        // Keep the original peer connected until its replacement receives the
        // probe. The old pipe remains attached while its transport is alive.
        if (probe_rc == 0) {
            TEST_ASSERT_EQUAL_UINT (before.pipes + 1, test_access_t::read (core).pipes);
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (old_peer));
        if (probe_rc == 0) {
            test_access_t::snapshot_t after;
            cleaned = zlink_test_wait_until (progress_timeout_ms, [&] {
                after = test_access_t::read (core);
                return after.pipes == before.pipes && !after.pending_term_acks;
            });
            printf ("Handover cleanup: pipes=%zu pending_acks=%d\n", after.pipes,
                    after.pending_term_acks);
        }
    }
    if (probe_rc == 0 && cleaned)
        round_trip (router, peer, rid);

    unregister_completion_poller (&poller, router);
    close_and_term (ctx, peer, router);
    TEST_ASSERT_EQUAL_INT_MESSAGE (0, probe_rc, "late peer did not receive the probe");
    TEST_ASSERT_TRUE_MESSAGE (cleaned, "old pipe or term ACK remains after handover");
}

void test_tcp_late_reconnect ()
{
    check_peer_event ("tcp://127.0.0.1:*", late_reconnect);
}

void test_tcp_same_routing_id_handover ()
{
    check_peer_event ("tcp://127.0.0.1:*", same_routing_id_handover);
}

void test_tcp_peer_close ()
{
    check_peer_event ("tcp://127.0.0.1:*", peer_close);
}

void test_ipc_late_reconnect ()
{
    if (!zlink_has ("ipc"))
        TEST_IGNORE_MESSAGE ("IPC transport is unavailable");
    check_peer_event ("ipc://*", late_reconnect);
}

void test_ipc_same_routing_id_handover ()
{
    if (!zlink_has ("ipc"))
        TEST_IGNORE_MESSAGE ("IPC transport is unavailable");
    check_peer_event ("ipc://*", same_routing_id_handover);
}

struct handover_gate_t
{
    zlink::socket_base_t *router = NULL;
    accepted_progress_test_stage_t stage = zlink::accepted_progress_test_disabled;
    std::mutex mutex;
    std::condition_variable changed;
    int held = 0;
    bool released = false;
    bool timed_out = false;
};

handover_gate_t handover_gate;

void hold_accepted_session (accepted_progress_test_stage_t stage_, zlink::socket_base_t *socket_)
{
    handover_gate_t &gate = handover_gate;
    std::unique_lock<std::mutex> lock (gate.mutex);
    if (socket_ != gate.router || stage_ != gate.stage || gate.released)
        return;

    ++gate.held;
    gate.changed.notify_all ();
    if (!gate.changed.wait_for (lock, std::chrono::milliseconds (hook_hold_timeout_ms),
                                [&] { return gate.released; }))
        gate.timed_out = true;
    --gate.held;
    gate.changed.notify_all ();
}

void transfer_poller (handover_gate_t &gate_, void *router_, void *first_, void *second_)
{
    std::unique_lock<std::mutex> lock (gate_.mutex);
    const bool reached = gate_.changed.wait_for (
      lock, std::chrono::milliseconds (progress_timeout_ms), [&] { return gate_.held > 0; });
    const bool both_lanes =
      reached
      && gate_.changed.wait_for (lock, std::chrono::milliseconds (second_lane_timeout_ms),
                                 [&] { return gate_.held == router_pair_lanes; });

    bool transfer_done = false;
    int remove_rc = ZLINK_CONFIG_OK;
    int add_rc = ZLINK_CONFIG_OK;
    std::thread transfer ([&] {
        remove_rc = zlink_poller_remove (first_, router_);
        add_rc = zlink_poller_add (second_, router_, router_, ZLINK_POLLCOMPLETION);
        std::lock_guard<std::mutex> guard (gate_.mutex);
        transfer_done = true;
        gate_.changed.notify_all ();
    });

    const bool finished_while_held =
      gate_.changed.wait_for (lock, std::chrono::milliseconds (handover_timeout_ms),
                              [&] { return transfer_done; })
      && gate_.held == router_pair_lanes;
    const bool timed_out = gate_.timed_out;
    printf ("Poller handover: stage=%d held_sessions=%d handover_in_hold=%d hold_timeout=%d\n",
            gate_.stage, gate_.held, finished_while_held, timed_out);
    gate_.released = true;
    gate_.changed.notify_all ();
    if (!gate_.changed.wait_for (lock, std::chrono::milliseconds (handover_join_timeout_ms),
                                 [&] { return transfer_done; })) {
        fprintf (stderr, "Completion poller handover did not finish\n");
        std::abort ();
    }
    const bool released = gate_.changed.wait_for (
      lock, std::chrono::milliseconds (hook_hold_timeout_ms), [&] { return gate_.held == 0; });
    lock.unlock ();
    transfer.join ();
    TEST_ASSERT_TRUE_MESSAGE (released, "accepted sessions did not leave the hook");
    TEST_ASSERT_TRUE_MESSAGE (reached, "accepted HELLO or READY hook not reached");
    TEST_ASSERT_TRUE_MESSAGE (both_lanes, "both accepted lanes must be held");
    TEST_ASSERT_FALSE_MESSAGE (timed_out, "accepted session hold timed out");
    TEST_ASSERT_TRUE_MESSAGE (finished_while_held,
                              "poller handover did not finish during the hold");
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, remove_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, add_rc);
}

void check_request_completion (void *router_, void *peer_, void *owner_)
{
    zlink_routing_id_t target = {};
    target.size = 1;
    target.data[0] = 'N';
    zlink_msg_t part;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&part, 4));
    memcpy (zlink_msg_data (&part), "ping", 4);
    zlink_completion_id_t id = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           zlink_request (router_, &target, &part, 1, ZLINK_SEND_FLAGS_NONE,
                                          progress_timeout_ms, router_, &id));
    TEST_ASSERT_NOT_EQUAL (0, id);
    zlink_msg_close (&part);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&part));
    const zlink_routing_id_t *source = NULL;
    zlink_reply_token_t token = 0;
    size_t more = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_router_recv (peer_, &source, &token, &part, 1,
                                                             &more, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_NOT_EQUAL (0, token);
    TEST_ASSERT_EQUAL_UINT (4, zlink_msg_size (&part));
    TEST_ASSERT_EQUAL_MEMORY ("ping", zlink_msg_data (&part), 4);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_reply (peer_, source, token, &part, 1));
    zlink_msg_close (&part);

    zlink_poller_event_t event = {};
    TEST_ASSERT_EQUAL_INT (1, zlink_poller_wait (owner_, &event, 1, progress_timeout_ms, NULL));
    TEST_ASSERT_BITS_HIGH (ZLINK_POLLCOMPLETION, event.events);
    zlink_completion_t completion = {};
    completion.struct_size = sizeof (completion);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_completion_recv (router_, &completion, ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, completion.kind);
    TEST_ASSERT_EQUAL_UINT64 (id, completion.completion_id);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
    TEST_ASSERT_EQUAL_UINT (1, completion.reply_part_count);
    TEST_ASSERT_EQUAL_UINT (4, zlink_msg_size (&completion.reply_parts[0]));
    TEST_ASSERT_EQUAL_MEMORY ("ping", zlink_msg_data (&completion.reply_parts[0]), 4);
    zlink_completion_close (&completion);
}

void check_completion_poller (accepted_progress_test_stage_t stage_)
{
    void *const ctx = zlink_ctx_new ();
    void *const peer_ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    TEST_ASSERT_NOT_NULL (peer_ctx);
    void *const router = make_probe_router (ctx, false);
    zlink::socket_base_t *const core = core_socket (router);
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (router, endpoint, sizeof (endpoint));

    void *first = register_completion_poller (router);
    const test_access_t::snapshot_t before = wait_for_detached_owner (core);
    TEST_ASSERT_EQUAL_UINT (0, before.pipes);

    const bool handover = stage_ != zlink::accepted_progress_test_disabled;
    void *second = NULL;
    if (handover) {
        second = zlink_poller_new ();
        TEST_ASSERT_NOT_NULL (second);
        {
            std::lock_guard<std::mutex> lock (handover_gate.mutex);
            handover_gate.router = core;
            handover_gate.stage = stage_;
            handover_gate.released = false;
            handover_gate.timed_out = false;
        }
        zlink::test_set_accepted_progress_hook (hold_accepted_session);
    }

    void *const peer = make_peer (peer_ctx, ZLINK_SOCKET_ROUTER, "N");
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (peer, endpoint));
    if (handover)
        transfer_poller (handover_gate, router, first, second);

    test_access_t::snapshot_t after;
    const bool bound = zlink_test_wait_until (progress_timeout_ms, [&] {
        after = test_access_t::read (core);
        return after.pipes > before.pipes;
    });
    char buffer[16];
    zlink_routing_id_t source = {};
    const int rc = test_recv_router (peer, buffer, sizeof (buffer), 0, &source);
    printf ("Bind and probe: pipes=%zu probe_rc=%d probe_errno=%d source_size=%u\n", after.pipes,
            rc, rc < 0 ? errno : 0, static_cast<unsigned> (source.size));
    const bool probe_received = rc == 0 && source.size == 1 && source.data[0] == 'R';

    if (bound && probe_received)
        check_request_completion (router, peer, handover ? second : first);

    if (handover) {
        zlink::test_set_accepted_progress_hook (NULL);
        unregister_completion_poller (&second, router);
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&first));
    } else {
        unregister_completion_poller (&first, router);
    }
    close_and_term (ctx, router);
    close_and_term (peer_ctx, peer);

    TEST_ASSERT_TRUE_MESSAGE (bound, "accepted bind did not reach the ROUTER");
    TEST_ASSERT_TRUE_MESSAGE (probe_received, "peer did not receive the ROUTER probe");
}

void test_completion_poller_control ()
{
    check_completion_poller (zlink::accepted_progress_test_disabled);
}

void test_handover_before_hello_acquire ()
{
    check_completion_poller (zlink::accepted_progress_test_hello_before_acquire);
}

void test_handover_after_hello_acquire ()
{
    check_completion_poller (zlink::accepted_progress_test_hello_after_acquire);
}

void test_handover_before_ready_release ()
{
    check_completion_poller (zlink::accepted_progress_test_ready_before_release);
}

void test_handover_after_ready_release ()
{
    check_completion_poller (zlink::accepted_progress_test_ready_after_release);
}
}

void setUp ()
{
}

void tearDown ()
{
    zlink::test_set_accepted_progress_hook (NULL);
}

int main ()
{
    setup_test_environment ();
    const char *const selected = getenv ("ZLINK_TEST_CASE");

    UNITY_BEGIN ();
#define RUN_SELECTED_TEST(test)                                                                    \
    if (!selected || strcmp (selected, #test) == 0)                                                \
    RUN_TEST (test)
    RUN_SELECTED_TEST (test_tcp_late_reconnect);
    RUN_SELECTED_TEST (test_tcp_same_routing_id_handover);
    RUN_SELECTED_TEST (test_tcp_peer_close);
    RUN_SELECTED_TEST (test_ipc_late_reconnect);
    RUN_SELECTED_TEST (test_ipc_same_routing_id_handover);
    RUN_SELECTED_TEST (test_completion_poller_control);
    RUN_SELECTED_TEST (test_handover_before_hello_acquire);
    RUN_SELECTED_TEST (test_handover_after_hello_acquire);
    RUN_SELECTED_TEST (test_handover_before_ready_release);
    RUN_SELECTED_TEST (test_handover_after_ready_release);
#undef RUN_SELECTED_TEST
    if (Unity.NumberOfTests == 0) {
        fprintf (stderr, "Unknown ZLINK_TEST_CASE: %s\n", selected);
        return EXIT_FAILURE;
    }
    return UNITY_END ();
}
