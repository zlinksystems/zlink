/* SPDX-License-Identifier: MPL-2.0 */

//  An inproc connection that no binder has taken has one end that no socket
//  owns. Closing the connector ends it, whatever the context is doing.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include "core/ctx.hpp"

#include <atomic>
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
#undef RUN_SELECTED
    return UNITY_END ();
}
