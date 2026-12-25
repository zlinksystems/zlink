/* SPDX-License-Identifier: MPL-2.0 */

// A connection dials again for as long as the application keeps the connect
// registration.

#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "testutil_zmp_proxy.hpp"
#include "api/socket/socket_api_internal.hpp"
#include "core/session_base.hpp"

#include <chrono>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <thread>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
typedef std::chrono::steady_clock clock_type;
const int wait_ms = 10000;
// More than the send and receive buffers of a loopback connection hold.
const size_t block_size = 24 * 1024 * 1024;

bool eventually (const std::function<bool ()> &condition_, int timeout_ms_ = wait_ms)
{
    const clock_type::time_point end = clock_type::now () + std::chrono::milliseconds (timeout_ms_);
    do {
        if (condition_ ())
            return true;
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    } while (clock_type::now () < end);
    return condition_ ();
}

void *open_router (const char *routing_id_, int linger_)
{
    void *const socket = test_context_socket (ZLINK_SOCKET_ROUTER);
    const int reconnect_ivl = 20;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket, ZLINK_OPT_LINGER, &linger_, sizeof linger_));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket, ZLINK_OPT_RECONNECT_IVL, &reconnect_ivl, sizeof reconnect_ivl));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (socket, routing_id_, strlen (routing_id_)));
    return socket;
}

zlink_submit_result_t send_to (void *router_, const char *peer_, const std::string &body_)
{
    zlink_routing_id_t peer;
    memset (&peer, 0, sizeof peer);
    peer.size = static_cast<uint8_t> (strlen (peer_));
    memcpy (peer.data, peer_, peer.size);
    zlink_msg_t message;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&message, body_.size ()));
    memcpy (zlink_msg_data (&message), body_.data (), body_.size ());
    const zlink_submit_result_t result =
      zlink_send_rid (router_, &peer, &message, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&message));
    return result;
}

// Receives what is there, and tells whether body_ was in it.
bool received (void *router_, const std::string &body_)
{
    bool found = false;
    for (;;) {
        zlink_msg_t message;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&message));
        const zlink_routing_id_t *source = NULL;
        zlink_reply_token_t token = 0;
        size_t parts = 0;
        const bool ok = zlink_router_recv (router_, &source, &token, &message, 1, &parts,
                                           ZLINK_RECV_FLAGS_DONTWAIT)
                        == ZLINK_RECV_OK;
        if (ok && zlink_msg_size (&message) == body_.size ()
            && memcmp (zlink_msg_data (&message), body_.data (), body_.size ()) == 0)
            found = true;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&message));
        if (!ok)
            return found;
    }
}

// A client whose connection is ending. Its Application lane stays as it is
// until release_application_lane ().
struct half_ended_t
{
    explicit half_ended_t (int linger_) : half_ended_t (linger_, linger_) {}

    // The client connects with linger_ and has later_linger_ when its connection ends.
    // Unless finish_handshakes_, the connections it dials after that stay in their handshake.
    half_ended_t (int linger_, int later_linger_, bool finish_handshakes_ = true) :
        server (open_router ("server", 0)), client (open_router ("client", linger_))
    {
        char endpoint[MAX_SOCKET_STRING];
        bind_loopback_ipv4 (server, endpoint, sizeof endpoint);
        proxy.reset (new zmp_proxy_t (atoi (strrchr (endpoint, ':') + 1)));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, proxy->endpoint ()));
        TEST_ASSERT_TRUE_MESSAGE (eventually ([&] {
                                      (void) send_to (client, "server", "first");
                                      return received (server, "first");
                                  }),
                                  "no first connection");
        TEST_ASSERT_EQUAL_UINT (2, proxy->links ());
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_set_option (client, ZLINK_OPT_LINGER, &later_linger_, sizeof later_linger_));
        application = proxy->lane (0) == 0 ? 0 : 1;
        proxy->stall_at_frame_over (application, block_size / 2);
        // The block is larger than the HWM, so it waits for the messages before it to leave.
        const std::string block (block_size, 'b');
        TEST_ASSERT_TRUE_MESSAGE (
          eventually ([&] { return send_to (client, "server", block) == ZLINK_SUBMIT_OK; }),
          "the block was not accepted");
        TEST_ASSERT_TRUE (
          eventually ([&] { return proxy->stalled (application, zmp_proxy_t::to_server); }));
        if (!finish_handshakes_) {
            proxy->hold_ready (zmp_proxy_t::to_server, 3);
            // Keep the server side open so the pending block can be received
            // once the application lane is released.
            proxy->cut_client (1 - application);
        } else {
            proxy->cut (1 - application);
        }
        // Do not send here: it would change what the test sets up.
        TEST_ASSERT_TRUE_MESSAGE (eventually ([&] {
                                      (void) received (client, "none");
                                      return proxy->links () > 2;
                                  }),
                                  "the Completion lane did not dial again");
        serve_for (100);
    }

    // The client handles the end of its connections only inside calls.
    void serve_for (int ms_)
    {
        (void) eventually ([&] { return received (client, "none"); }, ms_);
    }

    void release_application_lane ()
    {
        proxy->stall (application, zmp_proxy_t::to_server, false);
        proxy->stall (application, zmp_proxy_t::to_client, false);
    }

    // How often the Application lane has dialed again and announced itself.
    size_t application_dials ()
    {
        size_t dials = 0;
        for (size_t i = 2; i < proxy->links (); ++i)
            dials += proxy->lane (i) == 0;
        return dials;
    }

    bool client_is_back ()
    {
        return eventually ([&] {
            (void) send_to (client, "server", "again");
            return received (server, "again");
        });
    }

    void close ()
    {
        test_context_socket_close_zero_linger (client);
        test_context_socket_close_zero_linger (server);
    }

    void *server;
    void *client;
    std::unique_ptr<zmp_proxy_t> proxy;
    size_t application = 0;
};

void assert_dials_while_output_is_stuck (int linger_)
{
    half_ended_t peers (linger_);
    TEST_ASSERT_TRUE_MESSAGE (eventually ([&] {
                                  (void) received (peers.client, "none");
                                  return peers.application_dials () != 0;
                              }),
                              "the Application lane did not dial again");
    peers.release_application_lane ();
    TEST_ASSERT_TRUE_MESSAGE (peers.client_is_back (), "the client did not come back");
    peers.close ();
}

void test_dials_again_without_linger ()
{
    assert_dials_while_output_is_stuck (0);
}

void test_dials_again_when_linger_ends ()
{
    assert_dials_while_output_is_stuck (300);
}

// An option set after the connect counts too.
void test_dials_again_with_a_later_linger ()
{
    half_ended_t peers (-1, 0);
    TEST_ASSERT_TRUE_MESSAGE (eventually ([&] {
                                  (void) received (peers.client, "none");
                                  return peers.application_dials () != 0;
                              }),
                              "the Application lane did not dial again");
    peers.close ();
}

void test_dials_again_after_output_drains ()
{
    half_ended_t peers (-1);
    TEST_ASSERT_EQUAL_UINT (0, peers.application_dials ());
    peers.release_application_lane ();
    TEST_ASSERT_TRUE_MESSAGE (peers.client_is_back (), "the client did not come back");
    peers.close ();
}

enum ending_t
{
    by_disconnect,
    by_close
};

// Ends the connect registration of a half ended client, and checks that no
// connect starts after the registration has been retired.
// linger_ applies when the connection ends, last_linger_ when the registration does.
void assert_ends_the_dialing (ending_t ending_, int linger_, int last_linger_, bool release_)
{
    half_ended_t peers (linger_, linger_, false);
    // Without linger the Application lane has dialed again as well.
    const size_t first_new = 2;
    const size_t dials = linger_ == 0 ? 4 : 3;
    TEST_ASSERT_TRUE_MESSAGE (eventually ([&] {
                                  (void) received (peers.client, "none");
                                  if (peers.proxy->links () < dials)
                                      return false;
                                  for (size_t i = first_new; i != dials; ++i)
                                      if (peers.proxy->lane (i) < 0)
                                          return false;
                                  return true;
                              }),
                              "a lane did not dial again");

    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (peers.client, ZLINK_OPT_LINGER, &last_linger_, sizeof last_linger_));
    zlink::test_reset_retired_connect_starts ();
    if (ending_ == by_disconnect)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_disconnect (peers.client, peers.proxy->endpoint ()));
    else
        // Keeps the linger of the client, unlike peers.close ().
        test_context_socket_close (peers.client);
    // The registration is gone for certain once the client ends the handshakes.
    TEST_ASSERT_TRUE_MESSAGE (eventually ([&] {
                                  const size_t total = peers.proxy->links ();
                                  for (size_t i = first_new; i != total; ++i)
                                      if (!peers.proxy->closed (i))
                                          return false;
                                  return true;
                              }),
                              "a connection outlived its registration");
    if (ending_ == by_disconnect) {
        TEST_ASSERT_NOT_EQUAL (ZLINK_SUBMIT_OK, send_to (peers.client, "server", "again"));
    }
    if (release_) {
        peers.release_application_lane ();
        const std::string block (block_size, 'b');
        TEST_ASSERT_TRUE_MESSAGE (eventually ([&] { return received (peers.server, block); }),
                                  "the pending block was not received");
    }
    if (ending_ == by_disconnect) {
        test_context_socket_close (peers.client);
    }
    test_context_socket_close_zero_linger (peers.server);
    const clock_type::time_point start = clock_type::now ();
    // Returns after the last session has ended, so no dial can start later.
    teardown_test_context ();
    TEST_ASSERT_TRUE (clock_type::now () - start < std::chrono::milliseconds (wait_ms));
    TEST_ASSERT_EQUAL_UINT (0, zlink::test_retired_connect_starts ());
    setup_test_context ();
}

void assert_ends_the_dialing (ending_t ending_)
{
    // Both lanes have dialed again.
    assert_ends_the_dialing (ending_, 0, 0, false);
    // The output stays stuck until the linger period is over.
    assert_ends_the_dialing (ending_, -1, 300, false);
    // The output drains.
    assert_ends_the_dialing (ending_, -1, -1, true);
    // The linger period of the ended connection is still running. It is longer
    // than any wait of this test, so only the drain can end the session.
    assert_ends_the_dialing (ending_, 6 * wait_ms, 6 * wait_ms, true);
}

void test_disconnect_ends_the_dialing ()
{
    assert_ends_the_dialing (by_disconnect);
}

void test_close_ends_the_dialing ()
{
    assert_ends_the_dialing (by_close);
}
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_dials_again_without_linger);
    RUN_TEST (test_dials_again_when_linger_ends);
    RUN_TEST (test_dials_again_with_a_later_linger);
    RUN_TEST (test_dials_again_after_output_drains);
    RUN_TEST (test_disconnect_ends_the_dialing);
    RUN_TEST (test_close_ends_the_dialing);
    return UNITY_END ();
}
