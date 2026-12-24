/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "contract_zmp_engine_fixture.hpp"
#include "transports/tcp/asio_tcp_connecter.hpp"
#if defined ZLINK_HAVE_IPC
#include "transports/ipc/asio_ipc_connecter.hpp"
#endif
#if defined ZLINK_HAVE_TLS && defined ZLINK_HAVE_ASIO_SSL
#include "transports/tls/asio_tls_connecter.hpp"
#endif
#if defined ZLINK_HAVE_WS
#include "transports/ws/asio_ws_connecter.hpp"
#endif

#include <boost/asio.hpp>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <memory>
#include <string>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
namespace net = boost::asio;

class owner_access_t : public zlink::own_t
{
  public:
    static void launch (zlink::own_t *owner_, zlink::own_t *child_)
    {
        const auto launch_child = &owner_access_t::launch_child;
        (owner_->*launch_child) (child_);
    }
};

class timer_access_t : public zlink::poller_base_t
{
  public:
    static bool run_due (zlink::poller_t *poller_)
    {
        const auto delay = &timer_access_t::next_timer_delay_ms;
        const auto execute = &timer_access_t::execute_one_timer;
        if ((poller_->*delay) () != 0)
            return false;
        (poller_->*execute) ();
        return true;
    }
};

//  A listening peer that completes connections and never answers.
template <typename Protocol> struct peer_t
{
    explicit peer_t (const typename Protocol::endpoint &endpoint_) : acceptor (io, endpoint_) {}
    //  Returns once the kernel has established the connection on both ends.
    void accept () { acceptor.accept (connections.emplace_back (io)); }
    net::io_context io;
    typename Protocol::acceptor acceptor;
    std::deque<typename Protocol::socket> connections;
};

struct tcp_peer_t : peer_t<net::ip::tcp>
{
    tcp_peer_t () : peer_t (net::ip::tcp::endpoint (net::ip::address_v4::loopback (), 0)) {}
    std::string address () const
    {
        return "127.0.0.1:" + std::to_string (acceptor.local_endpoint ().port ());
    }
};

struct tcp_case_t : tcp_peer_t
{
    typedef zlink::asio_tcp_connecter_t connecter_t;
    static const char *protocol () { return zlink::protocol_name::tcp; }
};

#if defined ZLINK_HAVE_IPC
struct ipc_case_t : peer_t<net::local::stream_protocol>
{
    typedef zlink::asio_ipc_connecter_t connecter_t;
    static const char *protocol () { return zlink::protocol_name::ipc; }
    ipc_case_t () : ipc_case_t (make_random_ipc_path ()) {}
    ~ipc_case_t () { std::remove (path.c_str ()); }
    std::string address () const { return path; }
    const std::string path;

  private:
    explicit ipc_case_t (const std::string &path_) : peer_t (path_), path (path_) {}
};
#endif

#if defined ZLINK_HAVE_TLS && defined ZLINK_HAVE_ASIO_SSL
struct tls_case_t : tcp_peer_t
{
    typedef zlink::asio_tls_connecter_t connecter_t;
    static const char *protocol () { return zlink::protocol_name::tls; }
};
#endif

#if defined ZLINK_HAVE_WS
struct ws_case_t : tcp_peer_t
{
    typedef zlink::asio_ws_connecter_t connecter_t;
    static const char *protocol () { return zlink::protocol_name::ws; }
    std::string address () const { return tcp_peer_t::address () + "/"; }
};
#endif

//  A real connecter owned by a session on an I/O thread that never starts. Its
//  io_context is stopped outside deliver(), so a completion that the OS has not
//  delivered yet stays outstanding, also across a nested poll().
template <typename Case> struct connecter_fixture_t
{
    explicit connecter_fixture_t (void *socket_) :
        address (Case::protocol (), peer.address (), as_socket_handle (socket_).socket->get_ctx ()),
        core (as_socket_handle (socket_).socket),
        io (zlink::ctx_termination_test_access_t::make_fixture_io (core->get_ctx ())),
        monitor (socket_,
                 ZLINK_EVENT_CONNECTED | ZLINK_EVENT_CONNECT_DELAYED | ZLINK_EVENT_CONNECT_RETRIED
                   | ZLINK_EVENT_CLOSED),
        alive (false),
        connected (0),
        delayed (0),
        retried (0),
        closed (0)
    {
        zlink::options_t options = zlink::session_termination_test_access_t::options_for (core);
        options.connect_timeout = 1;
        options.reconnect_ivl = 1;
        options.handshake_ivl = 0;
        options.tls_verify = 0;
        context ().stop ();
        session = new contract_zmp_session_t (io.get (), core, options, &alive);
        zlink::session_termination_test_access_t::adopt_child (core, session);
        owner_access_t::launch (
          session, new typename Case::connecter_t (io.get (), session, options, &address, false));
        run_commands ();
        TEST_ASSERT_EQUAL_UINT (1, delayed);
    }
    net::io_context &context () { return io->get_io_context (); }

    //  Process queued commands without running any completion.
    void run_commands ()
    {
        for (int round = 0; round != 3; ++round) {
            contract_socket_pair_t::pump_owner (core);
            io->in_event ();
        }
        zlink::socket_monitor_event_record_t record;
        while (monitor.next (&record)) {
            connected += record.event == ZLINK_EVENT_CONNECTED;
            delayed += record.event == ZLINK_EVENT_CONNECT_DELAYED;
            retried += record.event == ZLINK_EVENT_CONNECT_RETRIED;
            closed += record.event == ZLINK_EVENT_CLOSED;
        }
    }
    void deliver ()
    {
        context ().restart ();
        context ().poll ();
        context ().stop ();
        run_commands ();
    }
    //  Deliver until the expected state is reached. The OS may deliver the
    //  completion of a closed socket later than close() returns (Windows IOCP).
    template <typename Predicate> void deliver_until (Predicate expected_)
    {
        TEST_ASSERT_TRUE (zlink_test_wait_until (delivery_timeout_ms, [&] {
            deliver ();
            return expected_ ();
        }));
    }
    //  Let the connect succeed, but leave its successful completion queued.
    void succeed_without_delivery ()
    {
        peer.accept ();
#if defined ZLINK_HAVE_WINDOWS
        //  The kernel queues the decided success in the completion port, so
        //  running any handler here would deliver it.
#else
        //  A local-socket connect succeeds, and queues its completion, at once.
        if (std::string (Case::protocol ()) == "ipc")
            return;
        //  Run one reactor pass. kqueue queues the decided success behind this
        //  loop's handler. epoll decides it on delivery, so close() cancels it.
        bool queued = false;
        context ().restart ();
        net::post (context (), [&] { queued = true; });
        while (!queued)
            TEST_ASSERT_EQUAL_UINT (1, context ().poll_one ());
        context ().stop ();
        run_commands ();
        TEST_ASSERT_EQUAL_UINT (0, connected);
#endif
    }
    void run_timer ()
    {
        TEST_ASSERT_TRUE (zlink_test_wait_until (
          3000, [&] { return timer_access_t::run_due (io->get_poller ()); }));
        run_commands ();
    }
    //  The session is deleted only after its connecter, so alive also tells
    //  whether the connecter still exists.
    void terminate ()
    {
        session->stop ();
        run_commands ();
    }

    static constexpr int delivery_timeout_ms = 3000;
    Case peer;
    zlink::address_t address;
    zlink::socket_base_t *core;
    zlink::ctx_termination_test_access_t::fixture_io_t io;
    contract_zmp_monitor_t monitor;
    bool alive;
    size_t connected, delayed, retried, closed;
    contract_zmp_session_t *session;
};

template <typename Case> void check (void (*scenario_) (connecter_fixture_t<Case> &))
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    {
        connecter_fixture_t<Case> fixture (dealer);
        scenario_ (fixture);
        TEST_ASSERT_FALSE (fixture.alive);
        //  Nothing may be left that still refers to the deleted connecter.
        fixture.deliver ();
    }
    test_context_socket_close_zero_linger (dealer);
}

template <typename Fixture> void terminate_with_connect_outstanding (Fixture &fixture_)
{
    const size_t closed = fixture_.closed;
    fixture_.terminate ();
    TEST_ASSERT_EQUAL_UINT (closed + 1, fixture_.closed);
    TEST_ASSERT_TRUE (fixture_.alive);
    fixture_.deliver_until ([&] { return !fixture_.alive; });
}

template <typename Case> void connecting (connecter_fixture_t<Case> &fixture_)
{
    terminate_with_connect_outstanding (fixture_);
}

template <typename Case> void after_timeout (connecter_fixture_t<Case> &fixture_)
{
    fixture_.run_timer ();
    TEST_ASSERT_EQUAL_UINT (1, fixture_.closed);
    fixture_.terminate ();
    TEST_ASSERT_TRUE (fixture_.alive);
    fixture_.deliver_until ([&] { return !fixture_.alive; });
    TEST_ASSERT_EQUAL_UINT (0, fixture_.retried);
}

//  A timed-out attempt ends with its completion, also a successful one. Only
//  then the retry is scheduled, so the old completion cannot reach the new attempt.
template <typename Case> void reconnecting (connecter_fixture_t<Case> &fixture_)
{
    fixture_.succeed_without_delivery ();
    fixture_.run_timer ();
    TEST_ASSERT_EQUAL_UINT (1, fixture_.closed);
    TEST_ASSERT_EQUAL_UINT (0, fixture_.retried);
    fixture_.deliver_until ([&] { return fixture_.retried != 0; });
    TEST_ASSERT_EQUAL_UINT (0, fixture_.connected);
    TEST_ASSERT_EQUAL_UINT (1, fixture_.retried);
    fixture_.run_timer ();
    TEST_ASSERT_EQUAL_UINT (2, fixture_.delayed);
    terminate_with_connect_outstanding (fixture_);
    TEST_ASSERT_EQUAL_UINT (1, fixture_.retried);
}

template <typename Case> void connected (connecter_fixture_t<Case> &fixture_)
{
    fixture_.succeed_without_delivery ();
    fixture_.deliver_until ([&] { return fixture_.connected != 0; });
    TEST_ASSERT_EQUAL_UINT (1, fixture_.connected);
    TEST_ASSERT_EQUAL_UINT (0, fixture_.closed);
    fixture_.terminate ();
    fixture_.deliver_until ([&] { return !fixture_.alive; });
}
}

#define CONNECTER_TESTS(name)                                                                      \
    void test_##name##_terminate_while_connecting ()                                               \
    {                                                                                              \
        check<name##_case_t> (connecting);                                                         \
    }                                                                                              \
    void test_##name##_terminate_after_connect_timeout ()                                          \
    {                                                                                              \
        check<name##_case_t> (after_timeout);                                                      \
    }                                                                                              \
    void test_##name##_terminate_while_reconnecting ()                                             \
    {                                                                                              \
        check<name##_case_t> (reconnecting);                                                       \
    }                                                                                              \
    void test_##name##_terminate_after_connected ()                                                \
    {                                                                                              \
        check<name##_case_t> (connected);                                                          \
    }
#define RUN_SELECTED(name)                                                                         \
    if (!selected || std::strcmp (selected, #name) == 0)                                           \
    RUN_TEST (name)
#define RUN_CONNECTER_TESTS(name)                                                                  \
    RUN_SELECTED (test_##name##_terminate_while_connecting);                                       \
    RUN_SELECTED (test_##name##_terminate_after_connect_timeout);                                  \
    RUN_SELECTED (test_##name##_terminate_while_reconnecting);                                     \
    RUN_SELECTED (test_##name##_terminate_after_connected)

CONNECTER_TESTS (tcp)
#if defined ZLINK_HAVE_IPC
CONNECTER_TESTS (ipc)
#endif
#if defined ZLINK_HAVE_TLS && defined ZLINK_HAVE_ASIO_SSL
CONNECTER_TESTS (tls)
#endif
#if defined ZLINK_HAVE_WS
CONNECTER_TESTS (ws)
#endif

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    const char *selected = std::getenv ("ZLINK_TEST_CASE");
    RUN_CONNECTER_TESTS (tcp);
#if defined ZLINK_HAVE_IPC
    RUN_CONNECTER_TESTS (ipc);
#endif
#if defined ZLINK_HAVE_TLS && defined ZLINK_HAVE_ASIO_SSL
    RUN_CONNECTER_TESTS (tls);
#endif
#if defined ZLINK_HAVE_WS
    RUN_CONNECTER_TESTS (ws);
#endif
    const bool matched = !selected || Unity.NumberOfTests == 1;
    const int result = UNITY_END ();
    return matched ? result : 1;
}
