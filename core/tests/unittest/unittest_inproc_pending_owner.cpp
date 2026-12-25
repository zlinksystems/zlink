/* SPDX-License-Identifier: MPL-2.0 */

//  An inproc connection that no binder has taken has one end that no socket
//  owns. Closing the connector ends it, whatever the context is doing.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/ctx.hpp"

#include <atomic>
#include <chrono>
#include <thread>

namespace
{
const char endpoint[] = "inproc://pending-owner";
const int removal_wait_ms = 5000;

void *pending_connector (void *ctx_, zlink_socket_type_t type_)
{
    void *const socket = zlink_socket (ctx_, type_);
    TEST_ASSERT_NOT_NULL (socket);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (socket, endpoint));
    return socket;
}

//  True once every socket has ended without help from zlink_ctx_term.
bool all_sockets_ended (void *ctx_)
{
    return static_cast<zlink::ctx_t *> (ctx_)->wait_for_socket_count_at_most (0, removal_wait_ms)
           == 0;
}

//  Runs both calls at the same time and returns when both have ended.
template <typename First, typename Second> void run_together (First first_, Second second_)
{
    std::atomic<int> ready (0);
    const auto meet = [&ready] () {
        ready.fetch_add (1);
        while (ready.load () != 2)
            std::this_thread::yield ();
    };
    std::thread other ([&] () {
        meet ();
        second_ ();
    });
    meet ();
    first_ ();
    other.join ();
}
}

void setUp ()
{
}

void tearDown ()
{
}

void test_close_after_shutdown_ends_the_pending_connection ()
{
    const zlink_socket_type_t types[] = {ZLINK_SOCKET_PAIR, ZLINK_SOCKET_DEALER,
                                         ZLINK_SOCKET_ROUTER, ZLINK_SOCKET_SUB};
    for (size_t i = 0; i != sizeof (types) / sizeof (types[0]); ++i) {
        void *const ctx = zlink_ctx_new ();
        TEST_ASSERT_NOT_NULL (ctx);
        void *const connector = pending_connector (ctx, types[i]);
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_shutdown (ctx));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (connector));
        TEST_ASSERT_TRUE_MESSAGE (all_sockets_ended (ctx), "the closed connector still waits");
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
    }
}

void test_close_needs_no_free_socket_slot ()
{
    void *const ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_ctx_set (ctx, ZLINK_MAX_SOCKETS, 1));
    void *const connector = pending_connector (ctx, ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NULL (zlink_socket (ctx, ZLINK_SOCKET_DEALER));
    TEST_ASSERT_EQUAL_INT (EMFILE, zlink_errno ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (connector));
    TEST_ASSERT_TRUE_MESSAGE (all_sockets_ended (ctx), "the closed connector still waits");
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}

void test_disconnect_after_rid_disconnect_ends_the_pending_connection ()
{
    void *const ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *const connector = zlink_socket (ctx, ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_NOT_NULL (connector);
    zlink_routing_id_t alias = {};
    alias.size = 1;
    alias.data[0] = 'p';
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_router_option (connector, ZLINK_ROUTER_OPT_CONNECT_ROUTING_ID,
                                                    alias.data, alias.size));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (connector, endpoint));
    //  The connector's half is already terminating when its other half finds
    //  the thread that ends it.
    (void) zlink_disconnect_rid (connector, &alias);
    (void) zlink_disconnect (connector, endpoint);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (connector));
    TEST_ASSERT_TRUE_MESSAGE (all_sockets_ended (ctx), "the closed connector still waits");
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}

void test_binder_of_another_type_ends_the_pending_connection ()
{
    void *const ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *const connector = pending_connector (ctx, ZLINK_SOCKET_DEALER);
    void *const binder = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (binder);
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (binder, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (connector));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (binder));
    TEST_ASSERT_TRUE_MESSAGE (all_sockets_ended (ctx), "a closed socket still waits");
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}

void close_while_binding (zlink_socket_type_t connector_type_, zlink_socket_type_t binder_type_)
{
    void *const ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *const connector = pending_connector (ctx, connector_type_);
    void *const binder = zlink_socket (ctx, binder_type_);
    TEST_ASSERT_NOT_NULL (binder);
    zlink_bind_result_t bound = ZLINK_BIND_OK;
    zlink_close_result_t closed = ZLINK_CLOSE_OK;
    run_together ([&] () { closed = zlink_close (connector); },
                  [&] () { bound = zlink_bind (binder, endpoint); });
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, bound);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, closed);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (binder));
    TEST_ASSERT_TRUE_MESSAGE (all_sockets_ended (ctx), "a closed socket still waits");
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}

void bind_and_close_order (zlink_socket_type_t connector_type_,
                           zlink_socket_type_t binder_type_,
                           bool with_monitor_)
{
    void *const ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *const connector = pending_connector (ctx, connector_type_);
    void *const binder = zlink_socket (ctx, binder_type_);
    TEST_ASSERT_NOT_NULL (binder);
    void *connector_monitor = NULL;
    void *binder_monitor = NULL;
    if (with_monitor_) {
        zlink_socket_monitor_open_options_t opts = {};
        opts.events = ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
        connector_monitor = zlink_socket_monitor_open (connector, &opts);
        binder_monitor = zlink_socket_monitor_open (binder, &opts);
        TEST_ASSERT_NOT_NULL (connector_monitor);
        TEST_ASSERT_NOT_NULL (binder_monitor);
    }
    zlink_bind_result_t bound = ZLINK_BIND_OK;
    zlink_close_result_t closed = ZLINK_CLOSE_OK;
    run_together ([&] () { closed = zlink_close (connector); },
                  [&] () { bound = zlink_bind (binder, endpoint); });
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, bound);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, closed);
    if (connector_monitor)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&connector_monitor));
    if (binder_monitor)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&binder_monitor));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (binder));
    TEST_ASSERT_TRUE_MESSAGE (all_sockets_ended (ctx), "a closed socket still waits");
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}

void connect_and_binder_close_order (zlink_socket_type_t connector_type_,
                                     zlink_socket_type_t binder_type_)
{
    void *const ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *const binder = zlink_socket (ctx, binder_type_);
    TEST_ASSERT_NOT_NULL (binder);
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (binder, endpoint));
    void *const connector = zlink_socket (ctx, connector_type_);
    TEST_ASSERT_NOT_NULL (connector);
    zlink_socket_monitor_open_options_t opts = {};
    opts.events = ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
    void *binder_monitor = zlink_socket_monitor_open (binder, &opts);
    void *connector_monitor = zlink_socket_monitor_open (connector, &opts);
    TEST_ASSERT_NOT_NULL (binder_monitor);
    TEST_ASSERT_NOT_NULL (connector_monitor);
    zlink_connect_result_t connected = ZLINK_CONNECT_OK;
    zlink_close_result_t closed = ZLINK_CLOSE_OK;
    run_together ([&] () { connected = zlink_connect (connector, endpoint); },
                  [&] () { closed = zlink_close (binder); });
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, connected);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, closed);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&binder_monitor));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&connector_monitor));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (connector));
    TEST_ASSERT_TRUE_MESSAGE (all_sockets_ended (ctx), "a closed socket still waits");
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}

void test_inproc_peer_bind_and_close_order ()
{
    const struct
    {
        zlink_socket_type_t connector;
        zlink_socket_type_t binder;
    } pairs[] = {
      {ZLINK_SOCKET_PAIR, ZLINK_SOCKET_PAIR},
      {ZLINK_SOCKET_SUB, ZLINK_SOCKET_PUB},
      {ZLINK_SOCKET_XSUB, ZLINK_SOCKET_XPUB},
      {ZLINK_SOCKET_ROUTER, ZLINK_SOCKET_ROUTER},
    };
    for (int round = 0; round != 50; ++round) {
        const bool with_monitor = (round % 2) != 0;
        for (size_t i = 0; i != sizeof (pairs) / sizeof (pairs[0]); ++i)
            bind_and_close_order (pairs[i].connector, pairs[i].binder, with_monitor);
    }
}

void test_inproc_peer_message_size_limit ()
{
    const int64_t large_limit = 1024;
    const int64_t small_limit = 16;
    for (int round = 0; round != 50; ++round) {
        void *const ctx = zlink_ctx_new ();
        TEST_ASSERT_NOT_NULL (ctx);
        void *const connector = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
        void *const binder = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
        TEST_ASSERT_NOT_NULL (connector);
        TEST_ASSERT_NOT_NULL (binder);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (connector, ZLINK_OPT_MAXMSGSIZE, &large_limit, sizeof (large_limit)));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (binder, ZLINK_OPT_MAXMSGSIZE, &small_limit, sizeof (small_limit)));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (connector, endpoint));
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (binder, endpoint));

        zlink_msg_t oversize;
        TEST_ASSERT_EQUAL_INT (0, zlink_msg_init_size (&oversize, 64));
        memset (zlink_msg_data (&oversize), 'x', 64);
        const zlink_submit_result_t rc =
          zlink_send (connector, &oversize, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT, rc);
        TEST_ASSERT_EQUAL_INT (EMSGSIZE, errno);
        TEST_ASSERT_EQUAL_INT (0, zlink_msg_close (&oversize));

        zlink_msg_t valid;
        TEST_ASSERT_EQUAL_INT (0, zlink_msg_init_size (&valid, 8));
        memset (zlink_msg_data (&valid), 'v', 8);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (connector, &valid, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));

        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (connector));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (binder));
        TEST_ASSERT_TRUE_MESSAGE (all_sockets_ended (ctx), "a closed socket still waits");
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
    }
}

void test_inproc_connect_and_binder_close_order ()
{
    for (int round = 0; round != 50; ++round) {
        connect_and_binder_close_order (ZLINK_SOCKET_PAIR, ZLINK_SOCKET_PAIR);
        connect_and_binder_close_order (ZLINK_SOCKET_SUB, ZLINK_SOCKET_PUB);
        connect_and_binder_close_order (ZLINK_SOCKET_ROUTER, ZLINK_SOCKET_ROUTER);
    }
}

void test_inproc_idle_connector_becomes_ready ()
{
    const struct
    {
        zlink_socket_type_t connector;
        zlink_socket_type_t binder;
    } pairs[] = {
      {ZLINK_SOCKET_PAIR, ZLINK_SOCKET_PAIR},
      {ZLINK_SOCKET_SUB, ZLINK_SOCKET_PUB},
      {ZLINK_SOCKET_PUB, ZLINK_SOCKET_SUB},
      {ZLINK_SOCKET_XSUB, ZLINK_SOCKET_XPUB},
      {ZLINK_SOCKET_XPUB, ZLINK_SOCKET_XSUB},
      {ZLINK_SOCKET_DEALER, ZLINK_SOCKET_DEALER},
      {ZLINK_SOCKET_DEALER, ZLINK_SOCKET_ROUTER},
      {ZLINK_SOCKET_ROUTER, ZLINK_SOCKET_DEALER},
      {ZLINK_SOCKET_ROUTER, ZLINK_SOCKET_ROUTER},
    };
    for (size_t i = 0; i != sizeof (pairs) / sizeof (pairs[0]); ++i) {
        void *const ctx = zlink_ctx_new ();
        TEST_ASSERT_NOT_NULL (ctx);
        void *const connector = zlink_socket (ctx, pairs[i].connector);
        void *const binder = zlink_socket (ctx, pairs[i].binder);
        TEST_ASSERT_NOT_NULL (connector);
        TEST_ASSERT_NOT_NULL (binder);
        zlink_socket_monitor_open_options_t opts = {};
        opts.events = ZLINK_EVENT_CONNECTION_READY;
        void *monitor = zlink_socket_monitor_open (connector, &opts);
        TEST_ASSERT_NOT_NULL (monitor);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (connector, endpoint));
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (binder, endpoint));
        zlink_monitor_event_t ev = {};
        zlink_recv_result_t rc = ZLINK_RECV_NO_DATA;
        for (int ms = 0; ms != 3000 && rc == ZLINK_RECV_NO_DATA; ++ms) {
            rc = zlink_socket_monitor_recv (monitor, &ev, ZLINK_RECV_FLAGS_DONTWAIT);
            if (rc == ZLINK_RECV_NO_DATA)
                msleep (1);
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
        TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_CONNECTION_READY, ev.event);
        TEST_ASSERT_TRUE ((ev.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE) != 0);
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&monitor));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (connector));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (binder));
        TEST_ASSERT_TRUE_MESSAGE (all_sockets_ended (ctx), "a closed socket still waits");
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
    }
}

void test_inproc_pending_request_wakes_on_bind ()
{
    void *const ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *const dealer = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
    void *const router = zlink_socket (ctx, ZLINK_SOCKET_ROUTER);

    const int send_timeout_ms = 5000;
    const int recv_timeout_ms = 3000;
    const zlink_config_result_t dealer_snd_rc =
      dealer ? zlink_set_option (dealer, ZLINK_OPT_SNDTIMEO, &send_timeout_ms,
                                 sizeof (send_timeout_ms))
             : ZLINK_CONFIG_INVALID_HANDLE;
    const zlink_config_result_t dealer_rcv_rc =
      dealer ? zlink_set_option (dealer, ZLINK_OPT_RCVTIMEO, &recv_timeout_ms,
                                 sizeof (recv_timeout_ms))
             : ZLINK_CONFIG_INVALID_HANDLE;
    const zlink_config_result_t router_rcv_rc =
      router ? zlink_set_option (router, ZLINK_OPT_RCVTIMEO, &recv_timeout_ms,
                                 sizeof (recv_timeout_ms))
             : ZLINK_CONFIG_INVALID_HANDLE;
    const zlink_connect_result_t connect_rc =
      (dealer && router && dealer_snd_rc == ZLINK_CONFIG_OK
       && dealer_rcv_rc == ZLINK_CONFIG_OK && router_rcv_rc == ZLINK_CONFIG_OK)
        ? zlink_connect (dealer, endpoint)
        : ZLINK_CONNECT_INVALID_HANDLE;
    const bool setup_ok =
      dealer != NULL && router != NULL && dealer_snd_rc == ZLINK_CONFIG_OK
      && dealer_rcv_rc == ZLINK_CONFIG_OK && router_rcv_rc == ZLINK_CONFIG_OK
      && connect_rc == ZLINK_CONNECT_OK;

    zlink_submit_result_t submit_rc = ZLINK_SUBMIT_BACKPRESSURED;
    zlink_completion_id_t req_id = 0;
    bool req_msg_ok = false;
    bool sleeping = false;
    zlink_bind_result_t bind_rc = ZLINK_BIND_INVALID_HANDLE;
    zlink_recv_result_t router_recv_rc = ZLINK_RECV_NO_DATA;
    zlink_submit_result_t reply_rc = ZLINK_SUBMIT_INTERNAL_ERROR;
    bool incoming_ok = false;
    bool source_ok = false;
    bool payload_ok = false;
    zlink_recv_result_t comp_recv_rc = ZLINK_RECV_NO_DATA;
    zlink_completion_kind_t comp_kind = ZLINK_COMPLETION_REQUEST;
    zlink_completion_id_t comp_id = 0;
    zlink_request_result_t comp_req_result = ZLINK_REQUEST_TIMED_OUT;
    std::chrono::steady_clock::time_point bound_at;
    std::chrono::steady_clock::time_point submit_done_at;

    if (setup_ok) {
        std::thread requester ([&] () {
            zlink_msg_t req;
            req_msg_ok = zlink_msg_init_size (&req, 4) == 0;
            if (!req_msg_ok)
                return;
            memcpy (zlink_msg_data (&req), "ping", 4);
            submit_rc = zlink_request (dealer, NULL, &req, 1, ZLINK_SEND_FLAGS_NONE,
                                       send_timeout_ms, NULL, &req_id);
            submit_done_at = std::chrono::steady_clock::now ();
            if (submit_rc != ZLINK_SUBMIT_OK)
                (void) zlink_msg_close (&req);
        });

        zlink::socket_base_t *const dealer_core = as_socket_handle (dealer).socket;
        sleeping = zlink_test_wait_until_step (2000, 1, [&] () {
            return dealer_core->test_command_waiter_count () != 0
                   || dealer_core->test_submit_progress_sleeper_count () != 0;
        });

        bound_at = std::chrono::steady_clock::now ();
        bind_rc = zlink_bind (router, endpoint);

        if (bind_rc == ZLINK_BIND_OK) {
            zlink_msg_t incoming;
            incoming_ok = zlink_msg_init (&incoming) == 0;
            if (incoming_ok) {
                const zlink_routing_id_t *source = NULL;
                zlink_reply_token_t token = 0;
                size_t more = 0;
                router_recv_rc = zlink_router_recv (
                  router, &source, &token, &incoming, 1, &more, ZLINK_RECV_FLAGS_NONE);
                source_ok = source != NULL;
                if (router_recv_rc == ZLINK_RECV_OK && source_ok) {
                    payload_ok = zlink_msg_size (&incoming) == 4
                                 && memcmp (zlink_msg_data (&incoming), "ping", 4) == 0;
                    reply_rc = zlink_reply (router, source, token, &incoming, 1);
                }
                (void) zlink_msg_close (&incoming);
            }
        }

        requester.join ();

        zlink_completion_t completion;
        memset (&completion, 0, sizeof (completion));
        completion.struct_size = sizeof (completion);
        if (submit_rc == ZLINK_SUBMIT_OK && reply_rc == ZLINK_SUBMIT_OK)
            comp_recv_rc = zlink_completion_recv (dealer, &completion, ZLINK_RECV_FLAGS_NONE);
        comp_kind = completion.kind;
        comp_id = completion.completion_id;
        comp_req_result = completion.request_result;
        if (comp_recv_rc == ZLINK_RECV_OK)
            zlink_completion_close (&completion);
    }

    const zlink_close_result_t dealer_close_rc =
      dealer ? zlink_close (dealer) : ZLINK_CLOSE_OK;
    const zlink_close_result_t router_close_rc =
      router ? zlink_close (router) : ZLINK_CLOSE_OK;
    const bool ended = all_sockets_ended (ctx);
    const zlink_close_result_t term_rc = zlink_ctx_term (ctx);

    TEST_ASSERT_NOT_NULL (dealer);
    TEST_ASSERT_NOT_NULL (router);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, dealer_snd_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, dealer_rcv_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, router_rcv_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, connect_rc);
    TEST_ASSERT_TRUE (req_msg_ok);
    TEST_ASSERT_TRUE_MESSAGE (sleeping, "request did not enter wait");
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, bind_rc);
    TEST_ASSERT_TRUE (incoming_ok);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, router_recv_rc);
    TEST_ASSERT_TRUE (source_ok);
    TEST_ASSERT_TRUE (payload_ok);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, submit_rc);
    TEST_ASSERT_NOT_EQUAL (0, req_id);
    const auto elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds> (submit_done_at - bound_at).count ();
    TEST_ASSERT_LESS_THAN_INT64_MESSAGE (1000, elapsed_ms, "request woke too slowly after bind");
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, comp_recv_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp_kind);
    TEST_ASSERT_EQUAL_UINT64 (req_id, comp_id);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp_req_result);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, dealer_close_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, router_close_rc);
    TEST_ASSERT_TRUE_MESSAGE (ended, "a closed socket still waits");
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, term_rc);
}

void test_connector_closes_while_the_peer_binds ()
{
    for (int round = 0; round != 50; ++round) {
        close_while_binding (ZLINK_SOCKET_DEALER, ZLINK_SOCKET_ROUTER);
        close_while_binding (ZLINK_SOCKET_PAIR, ZLINK_SOCKET_PAIR);
    }
}

void test_connector_closes_while_another_type_binds ()
{
    for (int round = 0; round != 100; ++round)
        close_while_binding (ZLINK_SOCKET_DEALER, ZLINK_SOCKET_PAIR);
}

void test_connector_closes_while_the_context_terminates ()
{
    for (int round = 0; round != 100; ++round) {
        void *const ctx = zlink_ctx_new ();
        TEST_ASSERT_NOT_NULL (ctx);
        void *const connector = pending_connector (ctx, ZLINK_SOCKET_DEALER);
        //  Odd rounds take the order close, then term, with the closed
        //  connector still ending on its own thread.
        if (round % 2 != 0) {
            TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_shutdown (ctx));
        }
        zlink_close_result_t closed = ZLINK_CLOSE_OK;
        zlink_close_result_t terminated = ZLINK_CLOSE_OK;
        run_together ([&] () { closed = zlink_close (connector); },
                      [&] () { terminated = zlink_ctx_term (ctx); });
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, closed);
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, terminated);
    }
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
#define RUN_SELECTED(test_) \
    do { \
        const char *const selected = getenv ("ZLINK_TEST_CASE"); \
        if (!selected || !*selected || strcmp (selected, #test_) == 0) \
            RUN_TEST (test_); \
    } while (false)
    RUN_SELECTED (test_close_after_shutdown_ends_the_pending_connection);
    RUN_SELECTED (test_close_needs_no_free_socket_slot);
    RUN_SELECTED (test_disconnect_after_rid_disconnect_ends_the_pending_connection);
    RUN_SELECTED (test_binder_of_another_type_ends_the_pending_connection);
    RUN_SELECTED (test_connector_closes_while_the_peer_binds);
    RUN_SELECTED (test_connector_closes_while_another_type_binds);
    RUN_SELECTED (test_connector_closes_while_the_context_terminates);
    RUN_SELECTED (test_inproc_peer_bind_and_close_order);
    RUN_SELECTED (test_inproc_peer_message_size_limit);
    RUN_SELECTED (test_inproc_connect_and_binder_close_order);
    RUN_SELECTED (test_inproc_idle_connector_becomes_ready);
    RUN_SELECTED (test_inproc_pending_request_wakes_on_bind);
#undef RUN_SELECTED
    return UNITY_END ();
}
