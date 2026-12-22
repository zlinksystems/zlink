/* SPDX-License-Identifier: MPL-2.0 */

// A reply goes only to the transport pair that carried its REQUEST. It waits
// while that pair is alive but blocked, and its token ends with the pair.

#include "testutil.hpp"
#include "testutil_monitoring.hpp"
#include "testutil_unity.hpp"
#include "testutil_zmp_proxy.hpp"

#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
typedef std::chrono::steady_clock clock_type;
const int wait_ms = 10000;
const int send_timeout_ms = 5000;
// A reply that does not wait returns far below SNDTIMEO, even on a busy host.
const int prompt_ms = send_timeout_ms / 2;

struct token_t
{
    zlink_routing_id_t source;
    zlink_reply_token_t value;
};

struct reply_result_t
{
    zlink_submit_result_t result;
    int error;
    double elapsed_ms;
};

double elapsed_ms (clock_type::time_point since_)
{
    return std::chrono::duration<double, std::milli> (clock_type::now () - since_).count ();
}

bool eventually (const std::function<bool ()> &condition_, int timeout_ms_ = wait_ms)
{
    const clock_type::time_point started = clock_type::now ();
    do {
        if (condition_ ())
            return true;
        std::this_thread::sleep_for (std::chrono::microseconds (200));
    } while (elapsed_ms (started) < timeout_ms_);
    return condition_ ();
}

void set_int (void *socket_, zlink_option_t option_, int value_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (socket_, option_, &value_, sizeof value_));
}

void *open_socket (zlink_socket_type_t type_,
                   const char *routing_id_,
                   int reconnect_ivl_ = -1,
                   int duplicate_policy_ = ZLINK_RID_DUPLICATE_HANDOVER)
{
    void *const socket = test_context_socket (type_);
    set_int (socket, ZLINK_OPT_LINGER, 0);
    set_int (socket, ZLINK_OPT_RECONNECT_IVL, reconnect_ivl_);
    set_int (socket, ZLINK_OPT_SNDTIMEO, send_timeout_ms);
    set_int (socket, ZLINK_OPT_RID_DUPLICATE_POLICY, duplicate_policy_);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (socket, routing_id_, strlen (routing_id_)));
    return socket;
}

void connect_to (void *socket_,
                 zlink_socket_type_t type_,
                 const char *endpoint_,
                 const char *peer_ = "S")
{
    if (type_ == ZLINK_SOCKET_ROUTER)
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK, zlink_set_router_option (socket_, ZLINK_ROUTER_OPT_CONNECT_ROUTING_ID,
                                                    peer_, strlen (peer_)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (socket_, endpoint_));
}

int port_of (const char *endpoint_)
{
    return atoi (strrchr (endpoint_, ':') + 1);
}

zlink_routing_id_t routing_id (const char *text_)
{
    zlink_routing_id_t value;
    memset (&value, 0, sizeof value);
    value.size = static_cast<uint8_t> (strlen (text_));
    memcpy (value.data, text_, value.size);
    return value;
}

short ready_events (void *socket_, short mask_)
{
    zlink_pollitem_t item = {socket_, 0, mask_, 0};
    zlink_config_result_t error = ZLINK_CONFIG_INTERNAL_ERROR;
    TEST_ASSERT_TRUE (zlink_poll (&item, 1, 0, &error) >= 0);
    return item.revents;
}

// Generation of the selected route, or 0 without one.
uint64_t route (void *router_, const char *peer_)
{
    (void) ready_events (router_, ZLINK_POLLIN);
    zlink_router_route_t rows[8] = {};
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_router_routes_snapshot (router_, rows, 8, &count));
    const zlink_routing_id_t peer = routing_id (peer_);
    for (size_t i = 0; i != count; ++i)
        if (rows[i].rid.size == peer.size && memcmp (rows[i].rid.data, peer.data, peer.size) == 0)
            return rows[i].route_generation;
    return 0;
}

uint64_t wait_route_change (void *router_, const char *peer_, uint64_t old_, void *peer_socket_)
{
    uint64_t current = 0;
    TEST_ASSERT_TRUE_MESSAGE (eventually ([&] {
                                  (void) ready_events (peer_socket_, ZLINK_POLLIN);
                                  current = route (router_, peer_);
                                  return current != 0 && current != old_;
                              }),
                              "route did not change");
    return current;
}

zlink_completion_id_t request (void *socket_, zlink_socket_type_t type_, uint32_t timeout_ms_)
{
    const zlink_routing_id_t target = routing_id ("S");
    zlink_completion_id_t id = 0;
    TEST_ASSERT_TRUE (eventually ([&] {
        zlink_msg_t part;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&part, 1));
        const zlink_submit_result_t result =
          zlink_request (socket_, type_ == ZLINK_SOCKET_ROUTER ? &target : NULL, &part, 1,
                         ZLINK_SEND_FLAGS_NONE, timeout_ms_, NULL, &id);
        zlink_msg_close (&part);
        return result == ZLINK_SUBMIT_OK;
    }));
    return id;
}

bool try_receive_request (void *router_, token_t *out_, int timeout_ms_)
{
    return eventually (
      [&] {
          const zlink_routing_id_t *source = NULL;
          zlink_reply_token_t token = 0;
          size_t count = 1;
          zlink_msg_t part;
          zlink_msg_init (&part);
          const zlink_recv_result_t result = zlink_router_recv (router_, &source, &token, &part, 1,
                                                                &count, ZLINK_RECV_FLAGS_DONTWAIT);
          zlink_msg_close (&part);
          if (result != ZLINK_RECV_OK || token == 0)
              return false;
          out_->source = *source;
          out_->value = token;
          return true;
      },
      timeout_ms_);
}

token_t receive_request (void *router_)
{
    token_t token;
    TEST_ASSERT_TRUE_MESSAGE (try_receive_request (router_, &token, wait_ms), "no REQUEST");
    return token;
}

reply_result_t reply (void *router_, const token_t &token_, const char *body_, size_t size_ = 0)
{
    zlink_msg_t part;
    const size_t size = size_ ? size_ : strlen (body_);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&part, size));
    memset (zlink_msg_data (&part), 0, size);
    memcpy (zlink_msg_data (&part), body_, strlen (body_));
    const clock_type::time_point started = clock_type::now ();
    reply_result_t out;
    out.result = zlink_reply (router_, &token_.source, token_.value, &part, 1);
    out.error = zlink_errno ();
    out.elapsed_ms = elapsed_ms (started);
    zlink_msg_close (&part);
    return out;
}

// The submit in progress reports the end of its pair.
void assert_not_connected (const reply_result_t &reply_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, reply_.result);
    TEST_ASSERT_EQUAL_INT (ENOTCONN, reply_.error);
    TEST_ASSERT_TRUE_MESSAGE (reply_.elapsed_ms < prompt_ms, "reply waited");
}

void assert_not_found (const reply_result_t &reply_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_FOUND, reply_.result);
    TEST_ASSERT_EQUAL_INT (ENOENT, reply_.error);
    TEST_ASSERT_TRUE_MESSAGE (reply_.elapsed_ms < prompt_ms, "reply waited");
}

// The route of a pair ends just before its tokens do, so a reply submitted
// between the two still reports the pair instead of the token.
void assert_pair_ended (const reply_result_t &reply_)
{
    if (reply_.result == ZLINK_SUBMIT_NOT_CONNECTED)
        assert_not_connected (reply_);
    else
        assert_not_found (reply_);
}

void assert_completion (void *socket_,
                        zlink_completion_id_t id_,
                        zlink_request_result_t result_,
                        const char *body_ = "")
{
    zlink_completion_t completion;
    TEST_ASSERT_TRUE_MESSAGE (eventually ([&] {
                                  memset (&completion, 0, sizeof completion);
                                  completion.struct_size = sizeof completion;
                                  return zlink_completion_recv (socket_, &completion,
                                                                ZLINK_RECV_FLAGS_DONTWAIT)
                                         == ZLINK_RECV_OK;
                              }),
                              "no completion");
    TEST_ASSERT_EQUAL_INT (result_, completion.request_result);
    TEST_ASSERT_EQUAL_UINT64 (id_, completion.completion_id);
    if (*body_) {
        TEST_ASSERT_EQUAL_UINT64 (1, completion.reply_part_count);
        TEST_ASSERT_EQUAL_MEMORY (body_, zlink_msg_data (&completion.reply_parts[0]),
                                  strlen (body_));
    }
    zlink_completion_close (&completion);
}

void assert_no_completion (void *socket_)
{
    std::this_thread::sleep_for (std::chrono::milliseconds (50));
    zlink_completion_t completion;
    memset (&completion, 0, sizeof completion);
    completion.struct_size = sizeof completion;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA,
                           zlink_completion_recv (socket_, &completion, ZLINK_RECV_FLAGS_DONTWAIT));
}

enum transport_t
{
    tcp,
    inproc
};

// A responder "S", and a way to cut its connections: through the proxy for
// tcp, by disconnecting the requester for inproc.
struct fixture_t
{
    explicit fixture_t (transport_t transport_ = tcp,
                        int duplicate_policy_ = ZLINK_RID_DUPLICATE_HANDOVER) :
        responder (open_socket (ZLINK_SOCKET_ROUTER, "S", -1, duplicate_policy_)), server_port (0)
    {
        if (transport_ == inproc) {
            static int serial = 0;
            endpoint = "inproc://reply-pair-" + std::to_string (++serial);
            TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (responder, endpoint.c_str ()));
            return;
        }
        char bound[MAX_SOCKET_STRING];
        bind_loopback_ipv4 (responder, bound, sizeof bound);
        direct_endpoint = bound;
        server_port = port_of (bound);
        proxy.reset (new zmp_proxy_t (server_port));
        endpoint = proxy->endpoint ();
    }

    void *connect (zlink_socket_type_t type_, const char *name_, int reconnect_ivl_ = -1)
    {
        void *const socket = open_socket (type_, name_, reconnect_ivl_);
        const uint64_t old = route (responder, name_);
        connect_to (socket, type_, endpoint.c_str ());
        (void) wait_route_change (responder, name_, old, socket);
        return socket;
    }

    void cut (void *requester_)
    {
        if (proxy)
            proxy->cut_all ();
        else
            TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                                   zlink_disconnect (requester_, endpoint.c_str ()));
    }

    void wait_route_end ()
    {
        TEST_ASSERT_TRUE (eventually ([&] { return route (responder, "Q") == 0; }));
    }

    void close (void *requester_)
    {
        test_context_socket_close_zero_linger (requester_);
        test_context_socket_close_zero_linger (responder);
    }

    void *responder;
    std::string endpoint;
    std::string direct_endpoint;
    int server_port;
    std::unique_ptr<zmp_proxy_t> proxy;
};

const zlink_socket_type_t requester_types[] = {ZLINK_SOCKET_DEALER, ZLINK_SOCKET_ROUTER};
const transport_t transports[] = {tcp, inproc};

void check_ended_pair (zlink_socket_type_t type_, transport_t transport_)
{
    fixture_t f (transport_);
    void *const requester = f.connect (type_, "Q");
    const zlink_completion_id_t id = request (requester, type_, wait_ms);
    const token_t token = receive_request (f.responder);
    f.cut (requester);
    f.wait_route_end ();
    assert_pair_ended (reply (f.responder, token, "late"));
    // An explicit disconnect removes the endpoint of an inproc request.
    assert_completion (requester, id,
                       transport_ == tcp ? ZLINK_REQUEST_NOT_CONNECTED : ZLINK_REQUEST_NOT_FOUND);
    assert_no_completion (requester);
    f.close (requester);
}

void test_ended_pair_fails_without_waiting ()
{
    for (zlink_socket_type_t type : requester_types)
        for (transport_t transport : transports)
            check_ended_pair (type, transport);
}

// All tokens of a pair end in one step, so the first missing one shows that
// the untouched rest has ended as well.
void test_token_ends_with_its_pair ()
{
    for (zlink_socket_type_t type : requester_types)
        for (transport_t transport : transports) {
            fixture_t f (transport);
            void *const requester = f.connect (type, "Q");
            std::vector<token_t> tokens;
            for (int i = 0; i != 32; ++i) {
                (void) request (requester, type, wait_ms);
                tokens.push_back (receive_request (f.responder));
            }
            f.cut (requester);
            f.wait_route_end ();
            reply_result_t first = {ZLINK_SUBMIT_OK, 0, 0};
            while (tokens.size () > 1 && first.result != ZLINK_SUBMIT_NOT_FOUND) {
                std::this_thread::sleep_for (
                  std::chrono::milliseconds (tokens.size () == 32 ? 0 : 50));
                first = reply (f.responder, tokens.back (), "late");
                tokens.pop_back ();
                assert_pair_ended (first);
            }
            assert_not_found (first);
            for (const token_t &token : tokens)
                assert_not_found (reply (f.responder, token, "late"));
            f.close (requester);
        }
}

void check_reconnected_socket (zlink_socket_type_t type_, transport_t transport_)
{
    fixture_t f (transport_);
    void *const requester = f.connect (type_, "Q", 20);
    const uint64_t first = route (f.responder, "Q");
    const zlink_completion_id_t id = request (requester, type_, wait_ms);
    const token_t token = receive_request (f.responder);
    f.cut (requester);
    if (transport_ == inproc) {
        f.wait_route_end ();
        connect_to (requester, type_, f.endpoint.c_str ());
    }
    (void) wait_route_change (f.responder, "Q", first, requester);
    assert_completion (requester, id,
                       transport_ == tcp ? ZLINK_REQUEST_NOT_CONNECTED : ZLINK_REQUEST_NOT_FOUND);
    assert_pair_ended (reply (f.responder, token, "first"));

    const zlink_completion_id_t next = request (requester, type_, wait_ms);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           reply (f.responder, receive_request (f.responder), "second").result);
    assert_completion (requester, next, ZLINK_REQUEST_OK, "second");
    assert_no_completion (requester);
    f.close (requester);
}

void test_reply_does_not_follow_reconnect ()
{
    for (zlink_socket_type_t type : requester_types)
        for (transport_t transport : transports)
            check_reconnected_socket (type, transport);
}

// The responder owns the connect intent here, so its session replaces the
// pipe of each lost connection.
void check_connecting_responder (zlink_socket_type_t type_, int immediate_)
{
    void *const requester = open_socket (type_, "Q");
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (requester, endpoint, sizeof endpoint);
    zmp_proxy_t proxy (port_of (endpoint));
    void *const responder = open_socket (ZLINK_SOCKET_ROUTER, "S", 20);
    set_int (responder, ZLINK_OPT_IMMEDIATE, immediate_);
    connect_to (responder, ZLINK_SOCKET_ROUTER, proxy.endpoint (), "Q");
    const uint64_t first = wait_route_change (responder, "Q", 0, requester);
    const zlink_completion_id_t id = request (requester, type_, wait_ms);
    const token_t token = receive_request (responder);

    proxy.cut_all ();
    (void) wait_route_change (responder, "Q", first, requester);
    assert_completion (requester, id, ZLINK_REQUEST_NOT_CONNECTED);
    assert_pair_ended (reply (responder, token, "first"));
    const zlink_completion_id_t next = request (requester, type_, wait_ms);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           reply (responder, receive_request (responder), "second").result);
    assert_completion (requester, next, ZLINK_REQUEST_OK, "second");
    assert_no_completion (requester);
    test_context_socket_close_zero_linger (requester);
    test_context_socket_close_zero_linger (responder);
}

void test_reply_does_not_follow_responder_reconnect ()
{
    for (zlink_socket_type_t type : requester_types)
        for (int immediate = 0; immediate != 2; ++immediate)
            check_connecting_responder (type, immediate);
}

void check_new_socket (zlink_socket_type_t type_, transport_t transport_)
{
    fixture_t f (transport_);
    void *requester = f.connect (type_, "Q");
    (void) request (requester, type_, wait_ms);
    const token_t first = receive_request (f.responder);
    test_context_socket_close_zero_linger (requester);
    f.wait_route_end ();

    requester = f.connect (type_, "Q");
    const zlink_completion_id_t id = request (requester, type_, wait_ms);
    const token_t second = receive_request (f.responder);
    assert_pair_ended (reply (f.responder, first, "first"));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (f.responder, second, "second").result);
    assert_completion (requester, id, ZLINK_REQUEST_OK, "second");
    f.close (requester);
}

void test_reply_does_not_follow_rid_to_new_socket ()
{
    for (zlink_socket_type_t type : requester_types)
        for (transport_t transport : transports)
            check_new_socket (type, transport);
}

// Two sockets share a RID while the first one's REQUEST is being handled.
void check_handover (zlink_socket_type_t type_, transport_t transport_)
{
    fixture_t f (transport_, ZLINK_RID_DUPLICATE_HANDOVER);
    void *const first = f.connect (type_, "Q");
    const zlink_completion_id_t first_id = request (first, type_, wait_ms);
    const token_t first_token = receive_request (f.responder);
    void *const second = f.connect (type_, "Q");
    const zlink_completion_id_t second_id = request (second, type_, wait_ms);
    const token_t second_token = receive_request (f.responder);

    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (f.responder, first_token, "first").result);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (f.responder, second_token, "second").result);
    assert_completion (first, first_id, ZLINK_REQUEST_OK, "first");
    assert_completion (second, second_id, ZLINK_REQUEST_OK, "second");
    test_context_socket_close_zero_linger (first);
    f.close (second);
}

void check_reject (zlink_socket_type_t type_, transport_t transport_)
{
    fixture_t f (transport_, ZLINK_RID_DUPLICATE_REJECT);
    void *const first = f.connect (type_, "Q");
    const uint64_t first_route = route (f.responder, "Q");
    const zlink_completion_id_t first_id = request (first, type_, wait_ms);
    const token_t first_token = receive_request (f.responder);
    (void) request (first, type_, wait_ms);
    const token_t unanswered = receive_request (f.responder);

    void *const second = open_socket (type_, "Q", 20);
    test_monitor_probe_t probe;
    void *monitor = open_test_monitor_probe (second, ZLINK_EVENT_DISCONNECTED, &probe);
    connect_to (second, type_, f.endpoint.c_str ());
    const bool rejected = eventually ([&] {
        (void) ready_events (f.responder, ZLINK_POLLIN);
        (void) ready_events (second, ZLINK_POLLIN);
        return test_monitor_probe_count (&probe) != 0;
    });
    close_test_monitor_probe (&monitor, &probe);
    TEST_ASSERT_TRUE_MESSAGE (rejected, "the second connection was not rejected");
    TEST_ASSERT_EQUAL_UINT64 (first_route, route (f.responder, "Q"));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (f.responder, first_token, "first").result);
    assert_completion (first, first_id, ZLINK_REQUEST_OK, "first");

    // Once the first socket is gone, the second one is admitted.
    test_context_socket_close_zero_linger (first);
    (void) wait_route_change (f.responder, "Q", first_route, second);
    const zlink_completion_id_t second_id = request (second, type_, wait_ms);
    const token_t second_token = receive_request (f.responder);
    assert_pair_ended (reply (f.responder, unanswered, "first"));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (f.responder, second_token, "second").result);
    assert_completion (second, second_id, ZLINK_REQUEST_OK, "second");
    f.close (second);
}

void test_reply_keeps_its_pair_under_handover_policy ()
{
    for (zlink_socket_type_t type : requester_types)
        for (transport_t transport : transports)
            check_handover (type, transport);
}

void test_reply_keeps_its_pair_under_reject_policy ()
{
    for (zlink_socket_type_t type : requester_types)
        for (transport_t transport : transports)
            check_reject (type, transport);
}

// The responder already selected a newer pair, but the requester has not
// finished that handshake: its REQUEST is alive on the first pair.
void test_live_request_on_unselected_router_pair_completes ()
{
    fixture_t f;
    void *const requester = f.connect (ZLINK_SOCKET_ROUTER, "Q");
    const uint64_t first = route (f.responder, "Q");
    uint64_t requester_route = 0;
    TEST_ASSERT_TRUE (eventually ([&] { return (requester_route = route (requester, "S")) != 0; }));
    const zlink_completion_id_t id = request (requester, ZLINK_SOCKET_ROUTER, 5000);
    const token_t token = receive_request (f.responder);

    zmp_proxy_t second (f.server_port);
    second.hold_ready (zmp_proxy_t::to_client, 3);
    connect_to (requester, ZLINK_SOCKET_ROUTER, second.endpoint ());
    (void) wait_route_change (f.responder, "Q", first, requester);
    TEST_ASSERT_EQUAL_UINT64 (requester_route, route (requester, "S"));

    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (f.responder, token, "alive").result);
    assert_completion (requester, id, ZLINK_REQUEST_OK, "alive");
    f.close (requester);
}

// A DEALER keeps both of its connections, whichever one the ROUTER selects.
void test_live_request_on_unselected_dealer_pair_completes ()
{
    fixture_t f;
    void *const requester = f.connect (ZLINK_SOCKET_DEALER, "Q");
    const uint64_t first = route (f.responder, "Q");
    const zlink_completion_id_t id = request (requester, ZLINK_SOCKET_DEALER, 5000);
    const token_t token = receive_request (f.responder);
    zmp_proxy_t second (f.server_port);
    connect_to (requester, ZLINK_SOCKET_DEALER, second.endpoint ());
    (void) wait_route_change (f.responder, "Q", first, requester);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (f.responder, token, "alive").result);
    assert_completion (requester, id, ZLINK_REQUEST_OK, "alive");
    f.close (requester);
}

// A REQUEST can reach the socket before its Completion connection is ready,
// but it is not received until a reply has a way back.
void test_request_waits_for_completion_connection ()
{
    void *const requester = open_socket (ZLINK_SOCKET_ROUTER, "Q");
    void *const responder = open_socket (ZLINK_SOCKET_ROUTER, "S");
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (requester, endpoint, sizeof endpoint);
    zmp_proxy_t proxy (port_of (endpoint));
    // The responder connects, so the requester finishes its handshake first.
    proxy.hold_ready (zmp_proxy_t::to_client, 1u << 1);
    connect_to (responder, ZLINK_SOCKET_ROUTER, proxy.endpoint (), "Q");
    TEST_ASSERT_TRUE (eventually ([&] { return route (requester, "S") != 0; }));
    const zlink_completion_id_t id = request (requester, ZLINK_SOCKET_ROUTER, wait_ms);
    const size_t application = proxy.lane (0) == 0 ? 0 : 1;
    TEST_ASSERT_TRUE (
      eventually ([&] { return proxy.requests (application, zmp_proxy_t::to_client) == 1; }));
    token_t token;
    TEST_ASSERT_FALSE (try_receive_request (responder, &token, 200));

    proxy.hold_ready (zmp_proxy_t::to_client, 0);
    proxy.hold (1 - application, zmp_proxy_t::to_client, false);
    token = receive_request (responder);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (responder, token, "ready").result);
    assert_completion (requester, id, ZLINK_REQUEST_OK, "ready");
    test_context_socket_close_zero_linger (requester);
    test_context_socket_close_zero_linger (responder);
}

void test_lost_completion_connection_ends_pair ()
{
    fixture_t f;
    void *const requester = f.connect (ZLINK_SOCKET_ROUTER, "Q");
    const zlink_completion_id_t id = request (requester, ZLINK_SOCKET_ROUTER, wait_ms);
    const token_t token = receive_request (f.responder);
    TEST_ASSERT_EQUAL_UINT64 (2, f.proxy->links ());
    f.proxy->cut (f.proxy->lane (0) == 1 ? 0 : 1);
    assert_completion (requester, id, ZLINK_REQUEST_NOT_CONNECTED);
    f.wait_route_end ();
    assert_pair_ended (reply (f.responder, token, "late"));
    f.close (requester);
}

// Sets the receive state of the requester and waits until the responder has
// applied it as the given number of paused connections.
void set_flow_state (const fixture_t &f_,
                     void *requester_,
                     zlink_receive_flow_state_t state_,
                     uint64_t paused_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_socket_set_receive_flow_state (requester_, state_));
    zlink_socket_monitor_open_options_t options;
    memset (&options, 0, sizeof options);
    void *monitor = zlink_socket_monitor_open (f_.responder, &options);
    TEST_ASSERT_NOT_NULL (monitor);
    TEST_ASSERT_TRUE (eventually ([&] {
        (void) ready_events (requester_, ZLINK_POLLIN);
        (void) ready_events (f_.responder, ZLINK_POLLIN);
        zlink_monitor_status_t status;
        memset (&status, 0, sizeof status);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (monitor, &status));
        return status.flow_paused_connections == paused_;
    }));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&monitor));
}

void pause_requester (const fixture_t &f_, void *requester_, uint64_t paused_ = 1)
{
    set_flow_state (f_, requester_, ZLINK_RECEIVE_FLOW_PAUSED, paused_);
}

void test_paused_live_requester_is_waited_for ()
{
    fixture_t f;
    void *const requester = f.connect (ZLINK_SOCKET_DEALER, "Q");
    const zlink_completion_id_t id = request (requester, ZLINK_SOCKET_DEALER, wait_ms);
    const token_t token = receive_request (f.responder);
    pause_requester (f, requester);
    const int short_timeout_ms = 200;
    set_int (f.responder, ZLINK_OPT_SNDTIMEO, short_timeout_ms);
    const reply_result_t blocked = reply (f.responder, token, "blocked");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, blocked.result);
    TEST_ASSERT_TRUE (blocked.elapsed_ms >= short_timeout_ms - 20);
    set_int (f.responder, ZLINK_OPT_SNDTIMEO, send_timeout_ms);

    std::thread resume ([&] {
        std::this_thread::sleep_for (std::chrono::milliseconds (100));
        (void) zlink_socket_set_receive_flow_state (requester, ZLINK_RECEIVE_FLOW_RUNNING);
    });
    const reply_result_t resumed = reply (f.responder, token, "resumed");
    resume.join ();
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, resumed.result);
    assert_completion (requester, id, ZLINK_REQUEST_OK, "resumed");
    f.close (requester);
}

// Two submissions of one token: a submission gives up its socket turn only
// while it waits, so the second one can report the first as in progress only
// when the first one is waiting.
struct waiting_reply_t
{
    waiting_reply_t (void *router_, const token_t &token_) : finished (0)
    {
        for (int i = 0; i != 2; ++i)
            threads[i] = std::thread ([this, i, router_, token_] {
                results[i] = reply (router_, token_, "waiting", 32768);
                returned[i] = clock_type::now ();
                finished |= 1 << i;
            });
        waiting = eventually ([&] { return finished != 0; }) && finished != 3;
        waiter = finished == 1 ? 1 : 0;
    }

    void join ()
    {
        for (int i = 0; i != 2; ++i)
            threads[i].join ();
    }

    std::thread threads[2];
    reply_result_t results[2];
    clock_type::time_point returned[2];
    std::atomic<int> finished;
    bool waiting;
    int waiter;
};

void check_waiting_reply_ends_with_pair (bool paused_)
{
    fixture_t f (paused_ ? tcp : inproc);
    const uint64_t hwm = 65536;
    if (!paused_)
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_set_option (f.responder, ZLINK_OPT_SNDHWM, &hwm, sizeof hwm));
    void *const requester = f.connect (ZLINK_SOCKET_DEALER, "Q");
    const size_t count = paused_ ? 1 : 200;
    std::vector<token_t> tokens;
    for (size_t i = 0; i != count; ++i) {
        (void) request (requester, ZLINK_SOCKET_DEALER, 20000);
        tokens.push_back (receive_request (f.responder));
    }
    size_t blocked = 0;
    if (paused_)
        pause_requester (f, requester);
    else {
        // Replies stay behind this unread record, so the queue fills and
        // stays full.
        const zlink_routing_id_t target = routing_id ("Q");
        zlink_msg_t unread;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&unread, 1));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_send_rid (f.responder, &target, &unread, 1,
                                                                ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        set_int (f.responder, ZLINK_OPT_SNDTIMEO, 0);
        while (blocked != count
               && reply (f.responder, tokens[blocked], "fill", 32768).result == ZLINK_SUBMIT_OK)
            ++blocked;
        TEST_ASSERT_TRUE_MESSAGE (blocked != count, "the queue never filled");
        set_int (f.responder, ZLINK_OPT_SNDTIMEO, send_timeout_ms);
    }

    waiting_reply_t replies (f.responder, tokens[blocked]);
    const clock_type::time_point cut = clock_type::now ();
    f.cut (requester);
    replies.join ();
    TEST_ASSERT_TRUE_MESSAGE (replies.waiting, "no reply waited");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_STATE, replies.results[1 - replies.waiter].result);
    const reply_result_t &ended = replies.results[replies.waiter];
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, ended.result);
    TEST_ASSERT_EQUAL_INT (ENOTCONN, ended.error);
    TEST_ASSERT_TRUE_MESSAGE (replies.returned[replies.waiter] - cut
                                < std::chrono::milliseconds (prompt_ms),
                              "reply kept waiting");
    assert_not_found (reply (f.responder, tokens[blocked], "again"));
    f.close (requester);
}

void test_waiting_reply_ends_with_pair ()
{
    check_waiting_reply_ends_with_pair (true);
    check_waiting_reply_ends_with_pair (false);
}

void test_replies_to_ended_pair_leave_other_peers_running ()
{
    fixture_t f;
    void *const live = open_socket (ZLINK_SOCKET_DEALER, "L");
    connect_to (live, ZLINK_SOCKET_DEALER, f.direct_endpoint.c_str ());
    (void) wait_route_change (f.responder, "L", 0, live);
    void *const lost = f.connect (ZLINK_SOCKET_DEALER, "Q");
    std::vector<token_t> tokens;
    for (int i = 0; i != 8; ++i) {
        (void) request (lost, ZLINK_SOCKET_DEALER, wait_ms);
        tokens.push_back (receive_request (f.responder));
    }
    const zlink_completion_id_t id = request (live, ZLINK_SOCKET_DEALER, 10000);
    const token_t current = receive_request (f.responder);
    f.cut (lost);
    f.wait_route_end ();

    const clock_type::time_point started = clock_type::now ();
    for (size_t i = 0; i != tokens.size (); ++i)
        assert_pair_ended (reply (f.responder, tokens[i], "late"));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (f.responder, current, "alive").result);
    TEST_ASSERT_TRUE (elapsed_ms (started) < prompt_ms);
    assert_completion (live, id, ZLINK_REQUEST_OK, "alive");
    test_context_socket_close_zero_linger (lost);
    f.close (live);
}

bool writable (void *router_)
{
    return (ready_events (router_, ZLINK_POLLOUT) & ZLINK_POLLOUT) != 0;
}

// Resumes the requester and waits for the signal it owes to a blocked reply.
void assert_resume_raises_pollout (void *router_, void *requester_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (
                                              requester_, ZLINK_RECEIVE_FLOW_RUNNING));
    TEST_ASSERT_TRUE_MESSAGE (eventually ([&] {
                                  (void) ready_events (requester_, ZLINK_POLLIN);
                                  return writable (router_);
                              }),
                              "no POLLOUT");
}

void assert_blocked (void *router_, const token_t &token_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, reply (router_, token_, "blocked").result);
}

// POLLOUT follows the pair of the blocked reply, not the selected one.
void test_blocked_reply_waits_for_its_unselected_pair ()
{
    fixture_t f;
    set_int (f.responder, ZLINK_OPT_SNDTIMEO, 0);
    void *const first = f.connect (ZLINK_SOCKET_DEALER, "Q");
    const zlink_completion_id_t id = request (first, ZLINK_SOCKET_DEALER, wait_ms);
    const token_t token = receive_request (f.responder);
    void *const second = f.connect (ZLINK_SOCKET_DEALER, "Q");
    pause_requester (f, first);

    assert_blocked (f.responder, token);
    TEST_ASSERT_FALSE_MESSAGE (writable (f.responder), "POLLOUT without recovery");
    assert_resume_raises_pollout (f.responder, first);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (f.responder, token, "resumed").result);
    assert_completion (first, id, ZLINK_REQUEST_OK, "resumed");
    test_context_socket_close_zero_linger (first);
    f.close (second);
}

// The Completion connection of a ROUTER requester ignores PAUSED.
void test_paused_router_requester_never_blocks_reply ()
{
    fixture_t f;
    set_int (f.responder, ZLINK_OPT_SNDTIMEO, 0);
    void *const first = f.connect (ZLINK_SOCKET_ROUTER, "Q");
    const zlink_completion_id_t id = request (first, ZLINK_SOCKET_ROUTER, wait_ms);
    const token_t token = receive_request (f.responder);
    void *const second = f.connect (ZLINK_SOCKET_ROUTER, "Q");
    pause_requester (f, first);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (f.responder, token, "alive").result);
    TEST_ASSERT_FALSE (writable (f.responder));
    assert_completion (first, id, ZLINK_REQUEST_OK, "alive");
    test_context_socket_close_zero_linger (first);
    f.close (second);
}

void test_pair_end_raises_pollout_until_blocked_reply_retries ()
{
    fixture_t f;
    set_int (f.responder, ZLINK_OPT_SNDTIMEO, 0);
    void *const requester = f.connect (ZLINK_SOCKET_DEALER, "Q");
    (void) request (requester, ZLINK_SOCKET_DEALER, wait_ms);
    const token_t token = receive_request (f.responder);
    pause_requester (f, requester);
    assert_blocked (f.responder, token);
    TEST_ASSERT_FALSE (writable (f.responder));

    f.cut (requester);
    TEST_ASSERT_TRUE_MESSAGE (eventually ([&] { return writable (f.responder); }),
                              "the end of the pair raised no POLLOUT");
    assert_pair_ended (reply (f.responder, token, "late"));
    TEST_ASSERT_FALSE_MESSAGE (writable (f.responder), "POLLOUT without a reply to retry");
    f.close (requester);
}

zlink_submit_result_t send_to (void *router_, const char *peer_)
{
    const zlink_routing_id_t target = routing_id (peer_);
    zlink_msg_t part;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&part, 1));
    const zlink_submit_result_t result =
      zlink_send_rid (router_, &target, &part, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
    zlink_msg_close (&part);
    return result;
}

// An ended reply lowers only the signal that the end of a pair raised.
void test_ended_reply_keeps_signal_of_recovered_send ()
{
    fixture_t f;
    set_int (f.responder, ZLINK_OPT_SNDTIMEO, 0);
    void *const lost = f.connect (ZLINK_SOCKET_DEALER, "Q");
    (void) request (lost, ZLINK_SOCKET_DEALER, wait_ms);
    const token_t token = receive_request (f.responder);
    void *const live = open_socket (ZLINK_SOCKET_DEALER, "L");
    connect_to (live, ZLINK_SOCKET_DEALER, f.direct_endpoint.c_str ());
    (void) wait_route_change (f.responder, "L", 0, live);
    f.cut (lost);
    f.wait_route_end ();

    pause_requester (f, live);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, send_to (f.responder, "L"));
    set_flow_state (f, live, ZLINK_RECEIVE_FLOW_RUNNING, 0);
    TEST_ASSERT_TRUE_MESSAGE (writable (f.responder), "the send recovered without POLLOUT");
    assert_pair_ended (reply (f.responder, token, "late"));
    TEST_ASSERT_TRUE_MESSAGE (writable (f.responder), "the ended reply took the signal");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, send_to (f.responder, "L"));
    test_context_socket_close_zero_linger (lost);
    f.close (live);
}

void test_ended_reply_keeps_signal_of_recovered_reply ()
{
    fixture_t f;
    set_int (f.responder, ZLINK_OPT_SNDTIMEO, 0);
    void *const lost = f.connect (ZLINK_SOCKET_DEALER, "Q");
    (void) request (lost, ZLINK_SOCKET_DEALER, wait_ms);
    const token_t lost_token = receive_request (f.responder);
    void *const live = open_socket (ZLINK_SOCKET_DEALER, "L");
    connect_to (live, ZLINK_SOCKET_DEALER, f.direct_endpoint.c_str ());
    (void) wait_route_change (f.responder, "L", 0, live);
    const zlink_completion_id_t id = request (live, ZLINK_SOCKET_DEALER, wait_ms);
    const token_t live_token = receive_request (f.responder);
    pause_requester (f, lost, 1);
    pause_requester (f, live, 2);
    assert_blocked (f.responder, lost_token);
    assert_blocked (f.responder, live_token);

    f.cut (lost);
    TEST_ASSERT_TRUE_MESSAGE (eventually ([&] { return writable (f.responder); }),
                              "the end of the pair raised no POLLOUT");
    assert_blocked (f.responder, live_token);
    assert_resume_raises_pollout (f.responder, live);
    assert_pair_ended (reply (f.responder, lost_token, "late"));
    TEST_ASSERT_TRUE_MESSAGE (writable (f.responder), "the ended reply took the signal");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (f.responder, live_token, "resumed").result);
    assert_completion (live, id, ZLINK_REQUEST_OK, "resumed");
    test_context_socket_close_zero_linger (lost);
    f.close (live);
}

// The end of one pair neither consumes nor hides the signal of another.
void check_two_blocked_replies (bool ended_first_)
{
    fixture_t f;
    set_int (f.responder, ZLINK_OPT_SNDTIMEO, 0);
    void *const lost = f.connect (ZLINK_SOCKET_DEALER, "Q");
    (void) request (lost, ZLINK_SOCKET_DEALER, wait_ms);
    const token_t lost_token = receive_request (f.responder);
    void *const live = open_socket (ZLINK_SOCKET_DEALER, "L");
    connect_to (live, ZLINK_SOCKET_DEALER, f.direct_endpoint.c_str ());
    (void) wait_route_change (f.responder, "L", 0, live);
    const zlink_completion_id_t id = request (live, ZLINK_SOCKET_DEALER, wait_ms);
    const token_t live_token = receive_request (f.responder);
    pause_requester (f, lost, 1);
    pause_requester (f, live, 2);
    assert_blocked (f.responder, lost_token);
    assert_blocked (f.responder, live_token);
    TEST_ASSERT_FALSE (writable (f.responder));

    f.cut (lost);
    TEST_ASSERT_TRUE_MESSAGE (eventually ([&] { return writable (f.responder); }),
                              "the end of the pair raised no POLLOUT");
    if (!ended_first_)
        assert_blocked (f.responder, live_token);
    assert_pair_ended (reply (f.responder, lost_token, "late"));
    if (ended_first_)
        assert_blocked (f.responder, live_token);
    TEST_ASSERT_FALSE (writable (f.responder));
    assert_resume_raises_pollout (f.responder, live);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, reply (f.responder, live_token, "resumed").result);
    assert_completion (live, id, ZLINK_REQUEST_OK, "resumed");
    test_context_socket_close_zero_linger (lost);
    f.close (live);
}

void test_pair_end_keeps_signal_of_other_blocked_reply ()
{
    check_two_blocked_replies (true);
    check_two_blocked_replies (false);
}

// POLLOUT is one signal for the whole socket, so the end of one reply can take
// it back before it was seen. An application that holds more blocked replies
// retries all of them on POLLOUT, and at an interval of its own. Each retry of
// an ended one then reports its end.
void test_blocked_reply_retried_after_other_reply_ended_reports_its_end ()
{
    fixture_t f;
    set_int (f.responder, ZLINK_OPT_SNDTIMEO, 0);
    void *const first = f.connect (ZLINK_SOCKET_DEALER, "Q");
    (void) request (first, ZLINK_SOCKET_DEALER, wait_ms);
    const token_t first_token = receive_request (f.responder);
    void *const second = open_socket (ZLINK_SOCKET_DEALER, "L");
    connect_to (second, ZLINK_SOCKET_DEALER, f.direct_endpoint.c_str ());
    (void) wait_route_change (f.responder, "L", 0, second);
    (void) request (second, ZLINK_SOCKET_DEALER, wait_ms);
    const token_t second_token = receive_request (f.responder);
    pause_requester (f, first, 1);
    pause_requester (f, second, 2);
    assert_blocked (f.responder, first_token);
    assert_blocked (f.responder, second_token);

    f.cut (first);
    f.wait_route_end ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_disconnect (second, f.direct_endpoint.c_str ()));
    TEST_ASSERT_TRUE (eventually ([&] {
        (void) ready_events (second, ZLINK_POLLIN);
        return route (f.responder, "L") == 0;
    }));

    // Nobody has looked at POLLOUT yet.
    assert_pair_ended (reply (f.responder, first_token, "late"));
    assert_pair_ended (reply (f.responder, second_token, "late"));
    TEST_ASSERT_FALSE_MESSAGE (writable (f.responder), "POLLOUT without a reply to retry");
    test_context_socket_close_zero_linger (first);
    f.close (second);
}

void test_reply_racing_disconnect_never_waits ()
{
    void *const responder = open_socket (ZLINK_SOCKET_ROUTER, "S");
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (responder, endpoint, sizeof endpoint);
    int sent = 0;
    int refused = 0;
    for (int i = 0; i != 1000; ++i) {
        const zlink_socket_type_t type = i % 2 == 0 ? ZLINK_SOCKET_DEALER : ZLINK_SOCKET_ROUTER;
        const std::string name = "R" + std::to_string (i);
        void *const requester = open_socket (type, name.c_str ());
        connect_to (requester, type, endpoint);
        (void) request (requester, type, wait_ms);
        const token_t token = receive_request (responder);
        std::atomic<bool> go (false);
        std::thread disconnect ([&] {
            while (!go)
                std::this_thread::yield ();
            (void) zlink_disconnect (requester, endpoint);
        });
        go = true;
        std::this_thread::sleep_for (std::chrono::microseconds (i % 10 * 60));
        const reply_result_t result = reply (responder, token, "race");
        disconnect.join ();
        TEST_ASSERT_TRUE_MESSAGE (result.elapsed_ms < prompt_ms, "reply waited");
        if (result.result != ZLINK_SUBMIT_OK)
            assert_pair_ended (result);
        ++(result.result == ZLINK_SUBMIT_OK ? sent : refused);
        test_context_socket_close_zero_linger (requester);
    }
    printf ("race: OK=%d ended=%d\n", sent, refused);
    test_context_socket_close_zero_linger (responder);
}
}

// Runs only the test named by -n, or all of them.
#define RUN_SELECTED_TEST(test)                                                                    \
    do {                                                                                           \
        Unity.CurrentTestName = #test;                                                             \
        if (UnityTestMatches ())                                                                   \
            RUN_TEST (test);                                                                       \
    } while (false)

int main (int argc_, char **argv_)
{
    setup_test_environment (120);
    UNITY_BEGIN ();
    if (UnityParseOptions (argc_, argv_) != 0)
        return 1;
    RUN_SELECTED_TEST (test_ended_pair_fails_without_waiting);
    RUN_SELECTED_TEST (test_token_ends_with_its_pair);
    RUN_SELECTED_TEST (test_reply_does_not_follow_reconnect);
    RUN_SELECTED_TEST (test_reply_does_not_follow_responder_reconnect);
    RUN_SELECTED_TEST (test_reply_does_not_follow_rid_to_new_socket);
    RUN_SELECTED_TEST (test_reply_keeps_its_pair_under_handover_policy);
    RUN_SELECTED_TEST (test_reply_keeps_its_pair_under_reject_policy);
    RUN_SELECTED_TEST (test_live_request_on_unselected_router_pair_completes);
    RUN_SELECTED_TEST (test_live_request_on_unselected_dealer_pair_completes);
    RUN_SELECTED_TEST (test_request_waits_for_completion_connection);
    RUN_SELECTED_TEST (test_lost_completion_connection_ends_pair);
    RUN_SELECTED_TEST (test_paused_live_requester_is_waited_for);
    RUN_SELECTED_TEST (test_waiting_reply_ends_with_pair);
    RUN_SELECTED_TEST (test_replies_to_ended_pair_leave_other_peers_running);
    RUN_SELECTED_TEST (test_blocked_reply_waits_for_its_unselected_pair);
    RUN_SELECTED_TEST (test_paused_router_requester_never_blocks_reply);
    RUN_SELECTED_TEST (test_pair_end_raises_pollout_until_blocked_reply_retries);
    RUN_SELECTED_TEST (test_ended_reply_keeps_signal_of_recovered_send);
    RUN_SELECTED_TEST (test_ended_reply_keeps_signal_of_recovered_reply);
    RUN_SELECTED_TEST (test_pair_end_keeps_signal_of_other_blocked_reply);
    RUN_SELECTED_TEST (test_blocked_reply_retried_after_other_reply_ended_reports_its_end);
    RUN_SELECTED_TEST (test_reply_racing_disconnect_never_waits);
    return UNITY_END ();
}
