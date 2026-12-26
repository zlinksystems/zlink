/* SPDX-License-Identifier: MPL-2.0 */
#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "contract_zmp_engine_fixture.hpp"
#include "core/ctx.hpp"
#include "transports/tcp/asio_tcp_connecter.hpp"
SETUP_TEARDOWN_TESTCONTEXT

// Expose protected base lifecycle operations through ordinary C++ member
// pointers. No object is cast to a fabricated derived instance.
class worker_access_t : public zlink::worker_poller_base_t
{
  public:
    static void join (zlink::worker_poller_base_t *worker_)
    {
        const auto stop = &worker_access_t::stop_worker;
        (worker_->*stop) ();
    }
};
class timer_access_t : public zlink::asio_engine_t
{
  public:
    static void expire (zlink::asio_engine_t *engine_)
    {
        const auto timer = &timer_access_t::on_timer;
        (engine_->*timer) (handshake_timer_id, boost::system::error_code ());
    }
};
struct active_driver_t
{
    struct peer_t
    {
        std::shared_ptr<contract_zmp_transport_state_t> transport;
        zlink::asio_zmp_engine_t *engine;
        zlink::session_base_t *session;
        zlink::fd_t descriptor;
    };
    explicit active_driver_t (void *socket_) : core (as_socket_handle (socket_).socket)
    {
        // Stop both actual context IO workers before any connect intent exists.
        // Their registered mailboxes and normal affinity selection are retained.
        for (size_t i = 0; i != 2; ++i) {
            zlink::io_thread_t *io = core->get_ctx ()->choose_io_thread (uint64_t (1) << i);
            TEST_ASSERT_NOT_NULL (io);
            io->stop ();
            worker_access_t::join (io->get_poller ());
            io->get_io_context ().restart ();
            ios.push_back (io);
        }
        TEST_ASSERT_NOT_EQUAL (ios[0], ios[1]);
    }
    ~active_driver_t ()
    {
        for (size_t i = 0; i != peers.size (); ++i) {
            TEST_ASSERT_FALSE (peers[i].transport->opened);
            close (peers[i].descriptor);
        }
        // All sessions were disconnected and drained while the socket was
        // alive. Context teardown destroys the already joined IO workers.
    }
    size_t drain_mailboxes ()
    {
        size_t work = 0;
        size_t turn;
        do {
            turn = 0;
            for (size_t i = 0; i != ios.size (); ++i) {
                zlink::command_t command;
                while (ios[i]->get_mailbox ()->recv (&command, 0) == 0) {
                    ++work;
                    ++turn;
                    zlink::asio_tcp_connecter_t *connector =
                      command.type == zlink::command_t::plug
                        ? dynamic_cast<zlink::asio_tcp_connecter_t *> (command.destination)
                        : NULL;
                    if (connector) {
                        // Substitute only the connector's transport result. Normal
                        // connect/session/child ownership and the reserved plug
                        // seqnum remain in the real Core.
                        zlink::session_base_t *session = static_cast<zlink::session_base_t *> (
                          zlink::session_termination_test_access_t::owner_of (connector));
                        zlink::session_termination_test_access_t::finish_plug (connector);
                        attach (session);
                        zlink::session_termination_test_access_t::terminate (connector);
                    } else
                        command.destination->process_command (command);
                }
            }
        } while (turn);
        return work;
    }
    void pump ()
    {
        size_t work;
        do {
            work = 0;
            for (size_t i = 0; i != ios.size (); ++i) {
                // Every handler can create a connector on either context.
                // Consume its plug before running another mailbox callback.
                work += contract_socket_pair_t::pump_owner (core);
                work += drain_mailboxes ();
                ios[i]->get_io_context ().restart ();
                work += ios[i]->get_io_context ().poll_one ();
            }
        } while (work);
    }
    void attach (zlink::session_base_t *session_)
    {
        peer_t peer;
        peer.session = session_;
        peer.transport.reset (new contract_zmp_transport_state_t (false, false));
        peer.descriptor = zlink::open_socket (AF_INET, SOCK_STREAM, IPPROTO_TCP);
        zlink::options_t options = zlink::session_termination_test_access_t::options_for (session_);
        options.handshake_ivl = 0;
        std::unique_ptr<zlink::i_asio_transport> transport (
          new contract_zmp_transport_t (peer.transport));
        peer.engine = new zlink::asio_zmp_engine_t (
          peer.descriptor, options,
          zlink::make_unconnected_connect_endpoint_pair ("tcp://127.0.0.1:1"),
          std::move (transport));
        zlink::command_t command = {};
        command.destination = session_;
        command.type = zlink::command_t::attach;
        command.args.attach.engine = peer.engine;
        session_->inc_seqnum ();
        session_->process_command (command);
        peers.push_back (peer);
    }
    void hello (size_t index_)
    {
        std::vector<unsigned char> hello;
        hello.push_back (1);
        hello.push_back (test_zmp_wire::socket_router);
        const char rid[] = "owner-timeout-peer";
        hello.push_back (sizeof (rid) - 1);
        hello.insert (hello.end (), rid, rid + sizeof (rid) - 1);
        peers[index_].transport->feed (test_zmp_wire::control_frame (hello));
        pump ();
    }
    zlink::socket_base_t *core;
    std::vector<zlink::io_thread_t *> ios;
    std::vector<peer_t> peers;
};

struct owner_after_claim_gate_t
{
    owner_after_claim_gate_t () : entered (false), connection (0), pair (0), generation (0) {}
    bool entered;
    uint64_t connection, pair, generation;
};
bool defer_first_owner_after_claim (uint64_t connection_,
                                    uint64_t pair_,
                                    uint64_t generation_,
                                    void *data_)
{
    owner_after_claim_gate_t *gate = static_cast<owner_after_claim_gate_t *> (data_);
    if (gate->entered)
        return false;
    gate->entered = true;
    gate->connection = connection_;
    gate->pair = pair_;
    gate->generation = generation_;
    return true;
}

void assert_hello (active_driver_t::peer_t &peer_)
{
    const std::vector<contract_zmp_wire_frame_t> frames =
      contract_zmp_take_output (*peer_.transport);
    TEST_ASSERT_EQUAL_UINT (1, frames.size ());
    TEST_ASSERT_TRUE ((frames[0].flags & test_zmp_wire::zmp_flag_control) != 0);
    TEST_ASSERT_FALSE (frames[0].body.empty ());
    TEST_ASSERT_EQUAL_UINT8 (test_zmp_wire::zmp_control_hello, frames[0].body[0]);
}

unsigned char ready_lane (active_driver_t::peer_t &peer_)
{
    const std::vector<contract_zmp_wire_frame_t> frames =
      contract_zmp_take_output (*peer_.transport);
    for (size_t i = 0; i != frames.size (); ++i) {
        if (!(frames[i].flags & test_zmp_wire::zmp_flag_control) || frames[i].body.empty ()
            || frames[i].body[0] != test_zmp_wire::zmp_control_ready)
            continue;
        test_zmp_wire::zmp_metadata::properties_t properties;
        TEST_ASSERT_SUCCESS_ERRNO (test_zmp_wire::zmp_metadata::parse (
          &frames[i].body[1], frames[i].body.size () - 1, properties));
        TEST_ASSERT_EQUAL_UINT (1, properties["Zlink-Lane-Count"].size ());
        TEST_ASSERT_EQUAL_UINT (1, properties["Zlink-Lane"].size ());
        TEST_ASSERT_EQUAL_UINT8 (2, properties["Zlink-Lane-Count"][0]);
        return static_cast<unsigned char> (properties["Zlink-Lane"][0]);
    }
    TEST_FAIL_MESSAGE ("READY reply was not emitted");
    return 0xff;
}

void send_ready (active_driver_t &driver_, size_t index_, unsigned char lane_)
{
    std::vector<unsigned char> body (1, test_zmp_wire::zmp_control_ready);
    const char rid[] = "owner-timeout-peer";
    const unsigned char lanes = 2;
    test_zmp_wire::zmp_metadata::append_property (body, "Socket-Type", "ROUTER", 6);
    test_zmp_wire::zmp_metadata::append_property (body, "Routing-Id", rid, sizeof (rid) - 1);
    test_zmp_wire::zmp_metadata::append_property (body, "Zlink-Lane-Count", &lanes, 1);
    test_zmp_wire::zmp_metadata::append_property (body, "Zlink-Lane", &lane_, 1);
    driver_.peers[index_].transport->feed (test_zmp_wire::control_frame (body));
    driver_.pump ();
}

void test_owner_timeout_before_commit_leaves_no_stale_completion_child ()
{
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_set (get_test_context (), ZLINK_IO_THREADS, 2));
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    const int zero = 0;
    const int handshake_ivl = 1000;
    const int reconnect_ivl = 10;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (router, ZLINK_OPT_LINGER, &zero, sizeof (zero)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_HANDSHAKE_IVL, &handshake_ivl, sizeof (handshake_ivl)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_RECONNECT_IVL, &reconnect_ivl, sizeof (reconnect_ivl)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router, "owner-timeout-local",
                                                                  strlen ("owner-timeout-local")));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_router_option (
                                              router, ZLINK_ROUTER_OPT_CONNECT_ROUTING_ID,
                                              "owner-timeout-peer", strlen ("owner-timeout-peer")));
    {
        active_driver_t driver (router);
        contract_zmp_monitor_t monitor (router, ZLINK_EVENT_CONNECTION_READY);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (router, "tcp://127.0.0.1:1"));
        driver.pump ();
        TEST_ASSERT_EQUAL_UINT (1, driver.peers.size ());
        assert_hello (driver.peers[0]);
        owner_after_claim_gate_t gate;
        zlink::test_set_transport_pair_owner_after_claim_hook (&defer_first_owner_after_claim,
                                                               &gate);
        driver.hello (0);
        TEST_ASSERT_TRUE (gate.entered);
        TEST_ASSERT_EQUAL_UINT64 (gate.connection,
                                  driver.peers[0].engine->get_endpoint ().connection_id.load ());
        TEST_ASSERT_EQUAL_UINT64 (gate.pair, driver.peers[0].session->transport_pair_id ());
        TEST_ASSERT_EQUAL_UINT64 (gate.generation,
                                  driver.peers[0].session->transport_pair_generation ());
        // Invoke the real expiry callback at the exact after-claim/before-commit
        // boundary. The connector result is then supplied by the same fixture.
        timer_access_t::expire (driver.peers[0].engine);
        driver.pump ();
        TEST_ASSERT_FALSE (driver.peers[0].transport->opened);
        TEST_ASSERT_EQUAL_UINT (2, driver.peers.size ());
        TEST_ASSERT_TRUE (driver.core->test_resume_deferred_transport_pair_owner_request ());
        zlink::test_set_transport_pair_owner_after_claim_hook (NULL, NULL);
        driver.pump ();
        // With the replacement HELLO unanswered, an extra connector here could
        // only belong to the canceled generation's stale Completion child.
        TEST_ASSERT_EQUAL_UINT (2, driver.peers.size ());
        assert_hello (driver.peers[1]);
        driver.hello (1);
        TEST_ASSERT_EQUAL_UINT (3, driver.peers.size ());
        assert_hello (driver.peers[2]);
        driver.hello (2);
        const unsigned char application_lane = ready_lane (driver.peers[1]);
        const unsigned char completion_lane = ready_lane (driver.peers[2]);
        TEST_ASSERT_TRUE ((application_lane == 0 && completion_lane == 1)
                          || (application_lane == 1 && completion_lane == 0));
        send_ready (driver, 1, application_lane);
        send_ready (driver, 2, completion_lane);
        zlink::socket_monitor_event_record_t ready;
        TEST_ASSERT_TRUE (monitor.next (&ready));
        TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_CONNECTION_READY, ready.event);
        TEST_ASSERT_EQUAL_UINT (3, driver.peers.size ());
        TEST_ASSERT_TRUE (
          zlink::session_termination_test_access_t::attached_pipe_connection_ids_are_live (
            driver.core, 2));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_disconnect (router, "tcp://127.0.0.1:1"));
        driver.pump ();
    }
    test_context_socket_close_zero_linger (router);
}

size_t selected_route_count (void *router_)
{
    // A zero-capacity snapshot reports the selected route count; with a route
    // it is BUFFER_TOO_SMALL and leaves POLLROUTE readiness unchanged.
    size_t count = 0;
    const zlink_config_result_t rc =
      zlink_router_routes_snapshot (router_, NULL, 0, &count);
    TEST_ASSERT_TRUE (rc == ZLINK_CONFIG_OK || rc == ZLINK_CONFIG_BUFFER_TOO_SMALL);
    return count;
}

// A completion poller registered while a temporary transport owner holds its
// lease must not detach that owner's executor. The handshake, pair READY and
// attach commands that follow belong to Core progress, and the application
// neither waits on the poller nor calls another command-draining API here.
void test_completion_poller_registration_keeps_transport_owner_progress ()
{
    void *server = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *client = test_context_socket (ZLINK_SOCKET_ROUTER);
    const int zero = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (server, ZLINK_OPT_LINGER, &zero, sizeof (zero)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (client, ZLINK_OPT_LINGER, &zero, sizeof (zero)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (server, "held-server", strlen ("held-server")));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (client, "held-client", strlen ("held-client")));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_router_option (client, ZLINK_ROUTER_OPT_CONNECT_ROUTING_ID,
                                                    "held-server", strlen ("held-server")));
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (server, endpoint, sizeof endpoint);

    // Hold the same lease a session holds from its owner request until its
    // pipe is admitted, then register the completion poller under it.
    zlink::socket_base_t *const core = as_socket_handle (client).socket;
    TEST_ASSERT_EQUAL_INT (0, core->acquire_transport_pair_owner_progress ());
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_add (poller, client, NULL, ZLINK_POLLCOMPLETION));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (client, endpoint));

    // Only the route snapshot, which drains no commands, observes progress.
    size_t routes = 0;
    for (int waited_ms = 0; waited_ms < 2000 && routes == 0; waited_ms += 5) {
        routes = selected_route_count (client);
        if (routes == 0)
            msleep (5);
    }
    core->release_transport_pair_owner_progress ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    TEST_ASSERT_EQUAL_UINT (1, routes);

    test_context_socket_close_zero_linger (client);
    test_context_socket_close_zero_linger (server);
}

zlink_connection_attempt_t attempt_snapshot (void *socket_)
{
    zlink_connection_attempt_t row = {};
    size_t count = 0, bytes = 0;
    char endpoint[128];
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_socket_connection_attempts_snapshot (
                             socket_, &row, 1, &count, endpoint, sizeof endpoint, &bytes));
    TEST_ASSERT_EQUAL_UINT (1, count);
    return row;
}

void test_attempt_owner_aggregates_lanes_and_rejects_retired_results ()
{
    void *socket = test_context_socket (ZLINK_SOCKET_PAIR);
    const char *endpoint = "inproc://attempt-owner-results";
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (socket, endpoint));
    zlink::socket_base_t *core = as_socket_handle (socket).socket;
    zlink::options_t application =
      zlink::session_termination_test_access_t::attempt_options (core, endpoint);
    application.transport_pair_state.reset (new zlink::transport_pair_state_t);
    application.transport_pair_id = 1;
    application.transport_pair_generation = 1;
    TEST_ASSERT_TRUE (application.transport_pair_state->set_expected_lane_count (2));
    zlink::options_t completion = application;
    completion.transport_lane = zlink::transport_lane_completion;
    core->report_connection_attempt (application.connection_attempt_context (), false, ECONNREFUSED,
                                     ZLINK_CONNECTION_STAGE_TRANSPORT);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECTION_CONNECTING, attempt_snapshot (socket).state);
    completion.transport_pair_state->mark_ready (completion.transport_lane,
                                                 completion.transport_pair_generation);
    core->report_connection_attempt (completion.connection_attempt_context (), true, 0,
                                     ZLINK_CONNECTION_STAGE_NONE);
    const auto failure = attempt_snapshot (socket);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECTION_ATTEMPT_FAILED, failure.state);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECTION_FAILURE_REFUSED, failure.last_failure.kind);
    core->report_connection_attempt (completion.connection_attempt_context (), true, 0,
                                     ZLINK_CONNECTION_STAGE_NONE);
    TEST_ASSERT_EQUAL_UINT64 (failure.last_failure_id, attempt_snapshot (socket).last_failure_id);
    application.transport_pair_state->mark_ready (application.transport_lane,
                                                  application.transport_pair_generation);
    core->report_connection_attempt (application.connection_attempt_context (), true, 0,
                                     ZLINK_CONNECTION_STAGE_NONE);
    const auto success = attempt_snapshot (socket);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECTION_CONNECTED, success.state);
    TEST_ASSERT_EQUAL_UINT64 (failure.last_failure_id, success.last_failure_id);
    TEST_ASSERT_NOT_EQUAL (failure.revision, success.revision);
    // A replacement's failure cannot revoke an existing usable connection.
    core->report_connection_attempt (completion.connection_attempt_context (), false, ECONNREFUSED,
                                     ZLINK_CONNECTION_STAGE_TRANSPORT);
    TEST_ASSERT_EQUAL_UINT64 (success.revision, attempt_snapshot (socket).revision);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect (socket, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (socket, endpoint));
    const auto replacement = attempt_snapshot (socket);
    core->report_connection_attempt (application.connection_attempt_context (), true, 0,
                                     ZLINK_CONNECTION_STAGE_NONE);
    core->report_connection_attempt (completion.connection_attempt_context (), false, ECONNREFUSED,
                                     ZLINK_CONNECTION_STAGE_TRANSPORT);
    // A delayed physical retirement command is fenced by the old intent too.
    zlink::command_t retired = {};
    retired.destination = core;
    retired.type = zlink::command_t::term_endpoint;
    retired.args.term_endpoint.endpoint = new std::string (endpoint);
    retired.args.term_endpoint.intent_id = success.intent_id;
    core->process_command (retired);
    const auto after_late_result = attempt_snapshot (socket);
    TEST_ASSERT_NOT_EQUAL (success.intent_id, replacement.intent_id);
    TEST_ASSERT_EQUAL_UINT64 (replacement.revision, after_late_result.revision);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECTION_CONNECTING, after_late_result.state);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect (socket, endpoint));
    test_context_socket_close_zero_linger (socket);
}

void test_failed_connect_retained_null_entries_lifecycle ()
{
    for (int mode = 0; mode != 3; ++mode) {
        void *context = zlink_ctx_new ();
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_ctx_set (context, ZLINK_IO_THREADS, 2));
        void *socket = zlink_socket (context, ZLINK_SOCKET_ROUTER);
        const int no_reconnect = -1, zero = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (socket, ZLINK_OPT_RECONNECT_IVL, &no_reconnect, sizeof no_reconnect));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_set_option (socket, ZLINK_OPT_LINGER, &zero, sizeof zero));
        {
            active_driver_t driver (socket);
            TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (socket, "tcp://127.0.0.1:1"));
            driver.pump ();
            TEST_ASSERT_EQUAL_UINT (1, driver.peers.size ());
            timer_access_t::expire (driver.peers[0].engine);
            driver.pump ();
            TEST_ASSERT_EQUAL_INT (ZLINK_CONNECTION_ATTEMPT_FAILED,
                                   attempt_snapshot (socket).state);
            TEST_ASSERT_EQUAL_UINT64 (
              1, zlink::session_termination_test_access_t::retained_connect_count (driver.core));
            if (mode == 0) {
                TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                                       zlink_disconnect (socket, "tcp://127.0.0.1:1"));
                driver.pump ();
                size_t count, bytes;
                TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                                       zlink_socket_connection_attempts_snapshot (
                                         socket, NULL, 0, &count, NULL, 0, &bytes));
                TEST_ASSERT_EQUAL_UINT64 (0, count);
            }
        }
        if (mode == 2) {
            int term_result = -1;
            std::thread terminate_context ([&] { term_result = zlink_ctx_term (context); });
            bool shutdown_observed = false;
            const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (3);
            while (std::chrono::steady_clock::now () < deadline) {
                size_t count, bytes;
                const auto result = zlink_socket_connection_attempts_snapshot (
                  socket, NULL, 0, &count, NULL, 0, &bytes);
                if (result == ZLINK_CONFIG_INTERNAL_ERROR && errno == ETERM) {
                    shutdown_observed = true;
                    break;
                }
                std::this_thread::yield ();
            }
            const auto close_result = zlink_close (socket);
            terminate_context.join ();
            TEST_ASSERT_TRUE (shutdown_observed);
            TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_result);
            TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, term_result);
        } else {
            TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (socket));
            TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (context));
        }
    }
}

// A dialing ROUTER and an accepting ROUTER joined by links the test moves by
// hand. Link i carries the i-th dialed lane. Nothing crosses a link, neither
// bytes nor a close, until the test moves it, so each test states one order of
// the events that race on real connections. A dialed lane never waits for its
// reconnect interval here: the driver attaches it as soon as Core plugs it.
struct lane_links_t
{
    // Each side has its own context: the driver runs the dialer's I/O threads,
    // while the acceptor's keep running. A router closes after its engines.
    struct router_t
    {
        explicit router_t (const char *rid_) :
            context (zlink_ctx_new ()), socket (make_router (context, rid_))
        {
        }
        ~router_t ()
        {
            zlink_close (socket);
            zlink_ctx_term (context);
        }
        void *const context;
        void *const socket;
    };
    lane_links_t () :
        dialer_owner ("dialer"),
        acceptor_owner ("acceptor"),
        dialer (dialer_owner.socket),
        acceptor (acceptor_owner.socket),
        driver (dialer),
        connected (false)
    {
    }
    ~lane_links_t ()
    {
        disconnect ();
        accepted.clear ();
    }
    static void *make_router (void *context_, const char *rid_)
    {
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_ctx_set (context_, ZLINK_IO_THREADS, 2));
        void *const socket = zlink_socket (context_, ZLINK_SOCKET_ROUTER);
        const int zero = 0, reconnect_ivl = 1;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_set_option (socket, ZLINK_OPT_LINGER, &zero, sizeof zero));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (socket, ZLINK_OPT_RECONNECT_IVL, &reconnect_ivl, sizeof reconnect_ivl));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (socket, rid_, strlen (rid_)));
        return socket;
    }
    // Returns the link of the new Application lane.
    size_t connect ()
    {
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dialer, endpoint));
        driver.pump ();
        connected = true;
        return driver.peers.size () - 1;
    }
    void disconnect ()
    {
        if (!connected)
            return;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect (dialer, endpoint));
        driver.pump ();
        connected = false;
    }
    contract_zmp_transport_state_t &dialed (size_t link_) { return *driver.peers[link_].transport; }
    contract_zmp_engine_t &accept (size_t link_)
    {
        if (accepted.size () <= link_)
            accepted.resize (link_ + 1);
        if (!accepted[link_])
            accepted[link_].reset (new contract_zmp_engine_t (acceptor));
        return *accepted[link_];
    }
    void pump ()
    {
        driver.pump ();
        for (size_t i = 0; i != accepted.size (); ++i)
            if (accepted[i])
                accepted[i]->pump ();
    }
    template <typename Predicate> bool wait (Predicate applied_)
    {
        return zlink_test_wait_until (contract_zmp_engine_t::applied_timeout_ms, [&] {
            pump ();
            return applied_ ();
        });
    }
    static void carry (contract_zmp_transport_state_t &from_, contract_zmp_transport_state_t &to_)
    {
        for (; !from_.outgoing.empty (); from_.outgoing.pop_front ())
            if (to_.opened)
                to_.feed (from_.outgoing.front ());
    }
    // The next output of one side reaches the other.
    void to_acceptor (size_t link_)
    {
        TEST_ASSERT_TRUE_MESSAGE (wait ([&] { return !dialed (link_).outgoing.empty (); }),
                                  "dialer sent nothing");
        carry (dialed (link_), *accept (link_).state);
        pump ();
    }
    void to_dialer (size_t link_)
    {
        TEST_ASSERT_TRUE_MESSAGE (wait ([&] { return !accept (link_).state->outgoing.empty (); }),
                                  "acceptor sent nothing");
        carry (*accept (link_).state, dialed (link_));
        pump ();
    }
    static void lose (contract_zmp_transport_state_t &state_)
    {
        if (!state_.opened || !state_.read_handler)
            return;
        zlink::i_asio_transport::completion_handler_t handler = state_.read_handler;
        state_.read_handler = zlink::i_asio_transport::completion_handler_t ();
        // Simulate an abrupt connection loss (distinct from clean peer EOF).
        boost::asio::post (*state_.io,
                           [handler] { handler (boost::asio::error::connection_reset, 0); });
    }
    // The other side's close arrives.
    void close_at_acceptor (size_t link_)
    {
        lose (*accept (link_).state);
        TEST_ASSERT_TRUE (wait ([&] { return !accept (link_).state->opened; }));
    }
    void close_at_dialer (size_t link_)
    {
        lose (dialed (link_));
        TEST_ASSERT_TRUE (wait ([&] { return !dialed (link_).opened; }));
    }
    void exchange_hello (size_t link_)
    {
        to_acceptor (link_);
        to_dialer (link_);
        TEST_ASSERT_TRUE (
          wait ([&] { return !dialed (link_).opened || !dialed (link_).outgoing.empty (); }));
    }
    // The network without further delay: every byte and every close arrives.
    void settle_once ()
    {
        for (size_t i = 0; i != driver.peers.size (); ++i) {
            if (!dialed (i).opened && (accepted.size () <= i || !accepted[i]))
                continue;
            contract_zmp_transport_state_t &peer = *accept (i).state;
            carry (dialed (i), peer);
            carry (peer, dialed (i));
            pump ();
            if (!dialed (i).opened)
                lose (peer);
            if (!peer.opened)
                lose (dialed (i));
            pump ();
        }
    }
    static bool holds_lanes (void *socket_, size_t expected_)
    {
        return zlink::session_termination_test_access_t::attached_pipe_connection_ids_are_live (
          as_socket_handle (socket_).socket, expected_);
    }
    bool wait_lanes (void *socket_, size_t expected_)
    {
        return wait ([&] { return holds_lanes (socket_, expected_); });
    }
    void assert_converges ()
    {
        // Attempts can collide a few times, but one intent must settle.
        const bool converged = wait ([&] {
            settle_once ();
            return holds_lanes (dialer, 2) && holds_lanes (acceptor, 2)
                   && selected_route_count (dialer) == 1 && selected_route_count (acceptor) == 1;
        });
        TEST_ASSERT_TRUE_MESSAGE (converged, "the one remaining intent never connected");
    }
    static constexpr const char *endpoint = "tcp://127.0.0.1:1";
    const router_t dialer_owner, acceptor_owner;
    void *const dialer, *const acceptor;
    active_driver_t driver;
    std::vector<std::unique_ptr<contract_zmp_engine_t>> accepted;
    bool connected;
};

size_t protocol_failures (contract_zmp_monitor_t &monitor_)
{
    size_t count = 0;
    zlink::socket_monitor_event_record_t record;
    while (monitor_.next (&record))
        count += record.event == ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL;
    return count;
}

// The old Application lane is registered at the acceptor and its close is
// still on the way when the new one arrives: two lanes 0 in one set.
struct colliding_attempts_t
{
    explicit colliding_attempts_t (lane_links_t &links_)
    {
        contract_zmp_monitor_t monitor (links_.acceptor, ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL);
        old_application = links_.connect ();
        links_.exchange_hello (old_application);
        links_.to_acceptor (old_application);
        TEST_ASSERT_TRUE (links_.wait_lanes (links_.acceptor, 1));
        links_.disconnect ();
        new_application = links_.connect ();
        links_.exchange_hello (new_application);
        new_completion = new_application + 1;
        TEST_ASSERT_EQUAL_UINT (new_completion + 1, links_.driver.peers.size ());
        links_.to_acceptor (new_application);
        TEST_ASSERT_TRUE (links_.wait ([&] {
            return !links_.accept (old_application).state->opened
                   && !links_.accept (new_application).state->opened;
        }));
        // A real collision is a READY protocol error of both connections.
        TEST_ASSERT_EQUAL_UINT (2, protocol_failures (monitor));
    }
    size_t old_application, new_application, new_completion;
};

void test_lane_refused_after_its_sibling_failed_is_retried ()
{
    lane_links_t links;
    const colliding_attempts_t lanes (links);
    // Lane 0 starts the next generation before lane 1 learns the topology.
    links.close_at_dialer (lanes.new_application);
    links.exchange_hello (lanes.new_completion);
    TEST_ASSERT_FALSE (links.dialed (lanes.new_completion).opened);
    links.assert_converges ();
}

void test_lane_ready_after_its_sibling_failed_is_closed ()
{
    lane_links_t links;
    const colliding_attempts_t lanes (links);
    links.exchange_hello (lanes.new_completion);
    links.to_acceptor (lanes.new_completion);
    links.close_at_dialer (lanes.new_application);
    contract_zmp_monitor_t monitor (links.dialer, ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL);
    links.to_dialer (lanes.new_completion);
    TEST_ASSERT_TRUE_MESSAGE (
      links.wait ([&] { return !links.dialed (lanes.new_completion).opened; }),
      "lane 1 outlived its set");
    TEST_ASSERT_EQUAL_UINT (0, protocol_failures (monitor));
    links.assert_converges ();
}

void test_lane_started_after_its_sibling_failed_converges ()
{
    lane_links_t links;
    const size_t application = links.connect ();
    links.to_acceptor (application);
    TEST_ASSERT_TRUE (
      links.wait ([&] { return !links.accept (application).state->outgoing.empty (); }));
    // The socket creates lane 1, and lane 0 fails before lane 1 starts to dial.
    lane_links_t::carry (*links.accept (application).state, links.dialed (application));
    // One callback at a time, so that the I/O mailbox still holds the new
    // lane's plug when its endpoint appears.
    const auto lane_created = [&] {
        return zlink::session_termination_test_access_t::endpoint_count (links.driver.core) == 2;
    };
    for (int turn = 0; turn != 100 && !lane_created (); ++turn) {
        zlink::io_thread_t *const io = links.driver.ios[turn % 2];
        io->get_io_context ().restart ();
        io->get_io_context ().poll_one ();
        if (!lane_created ())
            contract_socket_pair_t::pump_owner (links.driver.core);
    }
    TEST_ASSERT_TRUE (lane_created ());
    TEST_ASSERT_EQUAL_UINT (1, links.driver.peers.size ());
    timer_access_t::expire (links.driver.peers[application].engine);
    links.driver.pump ();
    TEST_ASSERT_EQUAL_UINT (3, links.driver.peers.size ());
    links.assert_converges ();
}

// Both tests below start with old lane 1 on the way to the acceptor while the
// new Application lane is already registered there.
struct late_completion_t
{
    explicit late_completion_t (lane_links_t &links_)
    {
        old_application = links_.connect ();
        links_.exchange_hello (old_application);
        old_completion = old_application + 1;
        links_.exchange_hello (old_completion);
        links_.disconnect ();
        links_.close_at_acceptor (old_application);
        new_application = links_.connect ();
        links_.exchange_hello (new_application);
        new_completion = new_application + 1;
        links_.to_acceptor (new_application);
        TEST_ASSERT_TRUE (links_.wait_lanes (links_.acceptor, 1));
    }
    size_t old_application, old_completion, new_application, new_completion;
};

void test_set_survives_a_lane_that_ends_before_registration ()
{
    lane_links_t links;
    const late_completion_t lanes (links);
    // The acceptor reads old lane 1's READY but cannot write its own.
    links.accept (lanes.old_completion).state->hold_writes = true;
    links.to_acceptor (lanes.old_completion);
    TEST_ASSERT_TRUE (
      links.wait ([&] { return !links.accept (lanes.old_completion).state->outgoing.empty (); }));
    TEST_ASSERT_TRUE (lane_links_t::holds_lanes (links.acceptor, 1));
    links.close_at_acceptor (lanes.old_completion);
    const size_t dialed = links.driver.peers.size ();
    links.assert_converges ();
    TEST_ASSERT_EQUAL_UINT_MESSAGE (dialed, links.driver.peers.size (), "a lane was dialed again");
}

void test_old_completion_lane_in_the_new_set_converges ()
{
    lane_links_t links;
    const late_completion_t lanes (links);
    links.to_acceptor (lanes.old_completion);
    TEST_ASSERT_TRUE (links.wait_lanes (links.acceptor, 2));
    links.close_at_acceptor (lanes.old_completion);
    TEST_ASSERT_TRUE (
      links.wait ([&] { return !links.accept (lanes.new_application).state->opened; }));
    links.exchange_hello (lanes.new_completion);
    links.to_acceptor (lanes.new_completion);
    links.close_at_dialer (lanes.new_application);
    links.assert_converges ();
}

void test_accepted_lane_registered_after_its_set_ended_is_closed ()
{
    lane_links_t links;
    const size_t old_application = links.connect ();
    links.exchange_hello (old_application);
    links.to_acceptor (old_application);
    TEST_ASSERT_TRUE (links.wait_lanes (links.acceptor, 1));
    links.disconnect ();
    // New lane 1 joins the old set, which ends before the lane is registered.
    const size_t new_completion = links.connect () + 1;
    links.exchange_hello (new_completion - 1);
    links.exchange_hello (new_completion);
    contract_zmp_transport_state_t &peer = *links.accept (new_completion).state;
    peer.hold_writes = true;
    links.to_acceptor (new_completion);
    TEST_ASSERT_TRUE (links.wait ([&] { return !peer.outgoing.empty (); }));
    links.close_at_acceptor (old_application);
    TEST_ASSERT_TRUE (links.wait_lanes (links.acceptor, 0));
    peer.hold_writes = false;
    peer.drain_writes ();
    TEST_ASSERT_TRUE_MESSAGE (links.wait ([&] { return !peer.opened; }), "lane 1 outlived its set");
    links.assert_converges ();
}

void test_late_duplicate_lane_of_a_ready_set_is_a_protocol_error ()
{
    lane_links_t links;
    const size_t ready_application = links.connect ();
    links.exchange_hello (ready_application);
    links.exchange_hello (ready_application + 1);
    links.to_acceptor (ready_application);
    TEST_ASSERT_TRUE (links.wait_lanes (links.acceptor, 1));
    links.disconnect ();
    // A second lane 0 joins the set while it still waits for lane 1.
    const size_t duplicate = links.connect ();
    links.exchange_hello (duplicate);
    contract_zmp_transport_state_t &late = *links.accept (duplicate).state;
    late.hold_writes = true;
    links.to_acceptor (duplicate);
    TEST_ASSERT_TRUE (links.wait ([&] { return !late.outgoing.empty (); }));
    links.to_acceptor (ready_application + 1);
    TEST_ASSERT_TRUE (links.wait ([&] {
        return lane_links_t::holds_lanes (links.acceptor, 2)
               && selected_route_count (links.acceptor) == 1;
    }));
    links.disconnect ();
    // The set is ready, so the next lane 0 starts a new set under the same RID.
    const size_t next_application = links.connect ();
    links.exchange_hello (next_application);
    links.to_acceptor (next_application);
    TEST_ASSERT_TRUE (links.wait_lanes (links.acceptor, 3));
    contract_zmp_monitor_t monitor (links.acceptor, ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL);
    late.hold_writes = false;
    late.drain_writes ();
    TEST_ASSERT_TRUE (links.wait ([&] {
        return !late.opened && !links.accept (ready_application).state->opened
               && !links.accept (ready_application + 1).state->opened;
    }));
    TEST_ASSERT_EQUAL_UINT (3, protocol_failures (monitor));
    TEST_ASSERT_TRUE (links.accept (next_application).state->opened);
    links.assert_converges ();
}

void test_single_lane_peer_keeps_a_waiting_set_of_the_same_rid ()
{
    void *socket = test_context_socket (ZLINK_SOCKET_ROUTER);
    const int policy = ZLINK_RID_DUPLICATE_HANDOVER;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket, ZLINK_OPT_RID_DUPLICATE_POLICY, &policy, sizeof policy));
    {
        contract_zmp_monitor_t monitor (socket, ZLINK_EVENT_CONNECTION_READY);
        contract_zmp_engine_t application (socket), dealer (socket), completion (socket);
        application.handshake (test_zmp_wire::socket_router, "same-rid", 2, 0);
        dealer.handshake (test_zmp_wire::socket_dealer, "same-rid", 1, 0);
        completion.handshake (test_zmp_wire::socket_router, "same-rid", 2, 1);
        const uint64_t connection = application.engine->get_endpoint ().connection_id;
        TEST_ASSERT_TRUE_MESSAGE (completion.wait_applied ([&] {
            application.pump ();
            dealer.pump ();
            zlink::socket_monitor_event_record_t record;
            while (monitor.next (&record))
                if (record.endpoint_uri_pair.connection_id == connection)
                    return true;
            return false;
        }),
                                  "the waiting set lost its lane");
    }
    test_context_socket_close_zero_linger (socket);
}

// Two lanes 0 of one set are refused together, and the first one ends late.
// Lanes that arrive in between must not lose their registration to it.
void check_refused_lanes_end_apart (int policy_)
{
    void *socket = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket, ZLINK_OPT_RID_DUPLICATE_POLICY, &policy_, sizeof policy_));
    const auto lanes = [&] (size_t count_) {
        return zlink::session_termination_test_access_t::attached_pipe_connection_ids_are_live (
          as_socket_handle (socket).socket, count_);
    };
    {
        contract_zmp_engine_t first (socket), second (socket);
        first.handshake (test_zmp_wire::socket_router, "same-rid", 2, 0);
        TEST_ASSERT_TRUE (first.wait_applied ([&] { return lanes (1); }));
        second.handshake (test_zmp_wire::socket_router, "same-rid", 2, 0);
        // Only the second connection's thread runs until its pipe is gone.
        TEST_ASSERT_TRUE (second.wait_applied ([&] { return !second.alive; }));
        TEST_ASSERT_TRUE (first.alive);
        {
            contract_zmp_engine_t application (socket), completion (socket);
            application.handshake (test_zmp_wire::socket_router, "same-rid", 2, 0);
            completion.handshake (test_zmp_wire::socket_router, "same-rid", 2, 1);
            TEST_ASSERT_TRUE (first.wait_applied ([&] { return !first.alive; }));
        }
    }
    contract_socket_pair_t::pump_owner (as_socket_handle (socket).socket);
    TEST_ASSERT_TRUE (lanes (0));
    {
        // The RID is free again and its next connection is received from.
        contract_zmp_engine_t application (socket), completion (socket);
        application.handshake (test_zmp_wire::socket_router, "same-rid", 2, 0);
        completion.handshake (test_zmp_wire::socket_router, "same-rid", 2, 1);
        TEST_ASSERT_TRUE (application.wait_applied ([&] {
            completion.pump ();
            return selected_route_count (socket) == 1;
        }));
    }
    test_context_socket_close_zero_linger (socket);
}

void test_refused_lanes_that_end_apart_reject ()
{
    check_refused_lanes_end_apart (ZLINK_RID_DUPLICATE_REJECT);
}

void test_refused_lanes_that_end_apart_handover ()
{
    check_refused_lanes_end_apart (ZLINK_RID_DUPLICATE_HANDOVER);
}

void test_abandoned_attempts_leave_no_pipe ()
{
    lane_links_t links;
    for (int round = 0; round != 8; ++round) {
        const size_t application = links.connect ();
        links.exchange_hello (application);
        links.to_acceptor (application);
        links.to_dialer (application);
        TEST_ASSERT_TRUE (links.wait_lanes (links.acceptor, 1));
        links.disconnect ();
        links.close_at_acceptor (application);
        TEST_ASSERT_TRUE_MESSAGE (links.wait_lanes (links.acceptor, 0), "acceptor kept a pipe");
        TEST_ASSERT_TRUE_MESSAGE (links.wait_lanes (links.dialer, 0), "dialer kept a pipe");
    }
    // The dialer's own half set ends the same way when the peer closes it.
    const size_t application = links.connect ();
    links.exchange_hello (application);
    links.to_acceptor (application);
    links.to_dialer (application);
    links.close_at_dialer (application);
    TEST_ASSERT_TRUE_MESSAGE (links.wait_lanes (links.dialer, 0), "dialer kept a pipe");
}

void test_removed_intent_is_not_retried ()
{
    lane_links_t links;
    const colliding_attempts_t lanes (links);
    links.disconnect ();
    const size_t dialed = links.driver.peers.size ();
    TEST_ASSERT_TRUE (links.wait ([&] {
        links.settle_once ();
        return lane_links_t::holds_lanes (links.dialer, 0)
               && lane_links_t::holds_lanes (links.acceptor, 0);
    }));
    TEST_ASSERT_EQUAL_UINT (dialed, links.driver.peers.size ());
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
#define RUN_SELECTED(test_)                                                                        \
    do {                                                                                           \
        const char *selected = getenv ("ZLINK_TEST_CASE");                                         \
        if (!selected || !*selected || strcmp (selected, #test_) == 0)                             \
            RUN_TEST (test_);                                                                      \
    } while (false)
    RUN_SELECTED (test_owner_timeout_before_commit_leaves_no_stale_completion_child);
    RUN_SELECTED (test_completion_poller_registration_keeps_transport_owner_progress);
    RUN_SELECTED (test_attempt_owner_aggregates_lanes_and_rejects_retired_results);
    RUN_SELECTED (test_failed_connect_retained_null_entries_lifecycle);
    RUN_SELECTED (test_lane_refused_after_its_sibling_failed_is_retried);
    RUN_SELECTED (test_lane_ready_after_its_sibling_failed_is_closed);
    RUN_SELECTED (test_lane_started_after_its_sibling_failed_converges);
    RUN_SELECTED (test_set_survives_a_lane_that_ends_before_registration);
    RUN_SELECTED (test_old_completion_lane_in_the_new_set_converges);
    RUN_SELECTED (test_accepted_lane_registered_after_its_set_ended_is_closed);
    RUN_SELECTED (test_late_duplicate_lane_of_a_ready_set_is_a_protocol_error);
    RUN_SELECTED (test_single_lane_peer_keeps_a_waiting_set_of_the_same_rid);
    RUN_SELECTED (test_refused_lanes_that_end_apart_reject);
    RUN_SELECTED (test_refused_lanes_that_end_apart_handover);
    RUN_SELECTED (test_abandoned_attempts_leave_no_pipe);
    RUN_SELECTED (test_removed_intent_is_not_retried);
#undef RUN_SELECTED
    return UNITY_END ();
}
