/* SPDX-License-Identifier: MPL-2.0 */
#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "contract_zmp_engine_fixture.hpp"
#include "api/socket/socket_request_reply_internal.hpp"
#include "sockets/dealer/dealer.hpp"
#include "sockets/router/router.hpp"
#include "transports/ws/ws_batch_policy.hpp"

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
using test_zmp_wire::append_wire_frame;
using test_zmp_wire::make_zmp_wire_frame;

class handshake_timer_access_t : public zlink::asio_engine_t
{
  public:
    static void expire (zlink::asio_engine_t *engine_)
    {
        const auto timer = &handshake_timer_access_t::on_timer;
        (engine_->*timer) (handshake_timer_id, boost::system::error_code ());
    }
    static bool pending (zlink::asio_engine_t *engine_)
    {
        const auto check = &handshake_timer_access_t::terminal_error_pending;
        return (engine_->*check) ();
    }
    static bool handshaking (zlink::asio_engine_t *engine_)
    {
        const auto check = &handshake_timer_access_t::is_handshaking;
        return (engine_->*check) ();
    }
    static void arm (zlink::asio_engine_t *engine_)
    {
        const auto arm_timer = &handshake_timer_access_t::set_handshake_timer;
        (engine_->*arm_timer) ();
    }
};

uint64_t request_sequence (contract_zmp_engine_t &engine_)
{
    engine_.pump ();
    const std::vector<contract_zmp_wire_frame_t> frames = contract_zmp_take_output (*engine_.state);
    for (size_t i = 0; i != frames.size (); ++i) {
        const contract_zmp_wire_frame_t &frame = frames[i];
        if (frame.kind == test_zmp_wire::zmp_kind_request
            && !(frame.flags
                 & (test_zmp_wire::zmp_flag_control | test_zmp_wire::zmp_flag_identity))) {
            TEST_ASSERT_TRUE (frame.sequence != 0);
            return frame.sequence;
        }
    }
    TEST_FAIL_MESSAGE ("request metadata was not emitted");
    return 0;
}

void assert_ready_reply (contract_zmp_engine_t &engine_)
{
    engine_.pump ();
    const std::vector<contract_zmp_wire_frame_t> frames = contract_zmp_take_output (*engine_.state);
    bool ready = false;
    for (size_t i = 0; i != frames.size (); ++i)
        if ((frames[i].flags & test_zmp_wire::zmp_flag_control) && !frames[i].body.empty ()
            && frames[i].body[0] == test_zmp_wire::zmp_control_ready)
            ready = true;
    TEST_ASSERT_TRUE (ready);
}

zlink::pipe_t *application_pipe (contract_zmp_engine_t &engine_, bool ready_)
{
    TEST_ASSERT_TRUE (engine_.alive);
    const uint64_t pair = engine_.session->transport_pair_id ();
    const uint64_t generation = engine_.session->transport_pair_generation ();
    TEST_ASSERT_TRUE (pair != 0);
    TEST_ASSERT_TRUE (generation != 0);
    //  The pair bind and READY are applied by the socket command executor, not
    //  inside the call that queued them; observe the applied state before
    //  judging it (the bind may land later than the call on any platform).
    engine_.wait_applied ([&] {
        return engine_.core->test_pair_pipe (pair, generation, false) != NULL
               && (!ready_ || engine_.core->test_pair_is_ready (pair, generation));
    });
    TEST_ASSERT_EQUAL_INT (ready_, engine_.core->test_pair_is_ready (pair, generation));
    zlink::pipe_t *pipe = engine_.core->test_pair_pipe (pair, generation, false);
    TEST_ASSERT_NOT_NULL (pipe);
    return pipe;
}

void assert_no_payload (void *socket_)
{
    unsigned char data[16];
    TEST_ASSERT_EQUAL_INT (-1, zlink_recv (socket_, data, sizeof (data), ZLINK_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
}

zlink_completion_t completion_now (void *socket_)
{
    zlink::socket_base_t *core = as_socket_handle (socket_).socket;
    zlink::socket_reqrep_internal::completion_discard_t discard;
    {
        zlink::completion_drain_scope_t owner (core, &discard);
        core->process_ready_completion_pipes ();
    }
    zlink::socket_reqrep_internal::release_completion_discard (&discard);
    zlink_completion_t completion = {};
    completion.struct_size = sizeof (completion);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_completion_recv (socket_, &completion, ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, completion.kind);
    return completion;
}

void assert_no_completion (void *socket_)
{
    zlink::socket_base_t *core = as_socket_handle (socket_).socket;
    zlink::socket_reqrep_internal::completion_discard_t discard;
    {
        zlink::completion_drain_scope_t owner (core, &discard);
        core->process_ready_completion_pipes ();
    }
    zlink::socket_reqrep_internal::release_completion_discard (&discard);
    zlink_completion_t completion = {};
    completion.struct_size = sizeof (completion);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA,
                           zlink_completion_recv (socket_, &completion, ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    zlink_completion_close (&completion);
}

void assert_ws_batch_operations (const std::vector<size_t> &body_sizes_,
                                 const std::vector<size_t> &buffer_counts_)
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    {
        contract_zmp_engine_t application (
          dealer, true, false, zlink::ws_batch_policy::zmp_send_batch_size ());
        application.handshake (test_zmp_wire::socket_router, "bounded-batch-router");
        assert_ready_reply (application);
        application_pipe (application, true);
        application.session->test_output_enabled = true;

        application.engine->test_set_stream_encoder_write_target_size (
          zlink::ws_batch_policy::zmp_send_batch_max_size ());
        TEST_ASSERT_EQUAL_UINT64 (
          128 * 1024,
          application.engine->stream_encoder_write_target_size ());
        application.state->outgoing.clear ();
        application.state->outgoing_buffer_counts.clear ();
        application.state->hold_writes = true;

        for (size_t i = 0; i != body_sizes_.size (); ++i) {
            zlink::msg_t message;
            TEST_ASSERT_SUCCESS_ERRNO (message.init_size (body_sizes_[i]));
            if (body_sizes_[i] != 0)
                memset (message.data (), static_cast<int> ('a' + i), body_sizes_[i]);
            if (i + 1 != body_sizes_.size ())
                message.set_flags (zlink::msg_t::more);
            application.session->queue_test_output (message);
            TEST_ASSERT_SUCCESS_ERRNO (message.close ());
        }
        application.engine->restart_output ();
        application.pump ();

        size_t completion_rounds = 0;
        while (!application.state->writes.empty ()) {
            TEST_ASSERT_LESS_THAN_UINT (body_sizes_.size () + 3,
                                        ++completion_rounds);
            application.state->drain_writes ();
            application.pump ();
        }

        TEST_ASSERT_EQUAL_UINT (buffer_counts_.size (),
                                application.state->outgoing.size ());
        TEST_ASSERT_EQUAL_UINT (buffer_counts_.size (),
                                application.state->outgoing_buffer_counts.size ());
        for (size_t i = 0; i != buffer_counts_.size (); ++i)
            TEST_ASSERT_EQUAL_UINT (buffer_counts_[i],
                                    application.state->outgoing_buffer_counts[i]);

        const std::vector<contract_zmp_wire_frame_t> frames =
          contract_zmp_take_output (*application.state);
        TEST_ASSERT_EQUAL_UINT (body_sizes_.size (), frames.size ());
        for (size_t i = 0; i != body_sizes_.size (); ++i) {
            TEST_ASSERT_EQUAL_UINT (body_sizes_[i], frames[i].body.size ());
            if (body_sizes_[i] != 0) {
                TEST_ASSERT_EQUAL_UINT8 (static_cast<unsigned char> ('a' + i),
                                         frames[i].body.front ());
                TEST_ASSERT_EQUAL_UINT8 (static_cast<unsigned char> ('a' + i),
                                         frames[i].body.back ());
            }
        }
    }
    test_context_socket_close_zero_linger (dealer);
}
}

void test_ws_batch_64k_then_small_is_one_three_buffer_write ()
{
    assert_ws_batch_operations ({64 * 1024, 64}, {3});
}

void test_ws_batch_small_64k_small_is_one_three_buffer_write ()
{
    assert_ws_batch_operations ({64, 64 * 1024, 64}, {3});
}

void test_ws_batch_over_max_uses_two_encoder_writes ()
{
    assert_ws_batch_operations (
      {64, zlink::ws_batch_policy::zmp_send_batch_max_size ()}, {1, 1});
}

void test_ws_batch_two_pointer_bodies_use_two_writes ()
{
    assert_ws_batch_operations ({64 * 1024, 64 * 1024}, {2, 2});
}

//  A message body that counts its release. The memory outlives the message, so
//  a buffer that is released too early reads as 'x' instead of crashing.
struct tracked_body_t
{
    tracked_body_t (size_t size_, unsigned char fill_) : bytes (size_, fill_), released (0) {}
    static void release (void *, void *hint_)
    {
        tracked_body_t *const self = static_cast<tracked_body_t *> (hint_);
        ++self->released;
        std::fill (self->bytes.begin (), self->bytes.end (), 'x');
    }
    //  The transport still references this body, and the body is intact.
    bool is_written_from (const std::vector<boost::asio::const_buffer> &buffers_,
                          unsigned char fill_) const
    {
        for (size_t i = 0; i != buffers_.size (); ++i)
            if (buffers_[i].data () == &bytes[0])
                return buffers_[i].size () == bytes.size () && bytes.front () == fill_
                       && bytes.back () == fill_;
        return false;
    }
    std::vector<unsigned char> bytes;
    size_t released;
};

void test_gather_body_is_released_when_its_own_write_completes ()
{
    const size_t body_size = 64 * 1024;
    tracked_body_t first (body_size, 'a'), second (body_size, 'b');
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    {
        contract_zmp_engine_t application (
          dealer, true, false, zlink::ws_batch_policy::zmp_send_batch_size ());
        application.handshake (test_zmp_wire::socket_router, "gather-body-router");
        assert_ready_reply (application);
        application_pipe (application, true);
        application.session->test_output_enabled = true;
        contract_zmp_transport_state_t &state = *application.state;
        state.hold_writes = true;

        tracked_body_t *const bodies[] = {&first, &second};
        for (size_t i = 0; i != 2; ++i) {
            zlink::msg_t message;
            TEST_ASSERT_SUCCESS_ERRNO (message.init_data (
              &bodies[i]->bytes[0], body_size, &tracked_body_t::release, bodies[i]));
            application.session->queue_test_output (message);
            TEST_ASSERT_SUCCESS_ERRNO (message.close ());
        }
        application.engine->restart_output ();
        application.pump ();

        TEST_ASSERT_EQUAL_UINT (1, state.writes.size ());
        TEST_ASSERT_TRUE (first.is_written_from (state.writev_buffers, 'a'));
        TEST_ASSERT_EQUAL_UINT (0, first.released);
        TEST_ASSERT_EQUAL_UINT (0, second.released);

        state.drain_writes ();
        application.pump ();
        TEST_ASSERT_EQUAL_UINT (1, first.released);
        TEST_ASSERT_EQUAL_UINT (1, state.writes.size ());
        TEST_ASSERT_TRUE (second.is_written_from (state.writev_buffers, 'b'));
        TEST_ASSERT_EQUAL_UINT (0, second.released);

        //  Nothing follows the second body, so only its completion can release it.
        state.drain_writes ();
        application.pump ();
        TEST_ASSERT_TRUE (state.writes.empty ());
        TEST_ASSERT_EQUAL_UINT (1, second.released);
    }
    TEST_ASSERT_EQUAL_UINT (1, first.released);
    TEST_ASSERT_EQUAL_UINT (1, second.released);
    test_context_socket_close_zero_linger (dealer);
}

void test_terminated_pipe_input_does_not_send_error_frame ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    {
        contract_zmp_engine_t application (dealer);
        application.handshake (test_zmp_wire::socket_router, "terminated-peer");
        assert_ready_reply (application);
        application.state->outgoing.clear ();
        const unsigned char payload[] = {'d', 'a', 't', 'a'};
        const std::vector<unsigned char> frame =
          make_zmp_wire_frame (0, test_zmp_wire::zmp_kind_data, 0, payload, sizeof (payload));
        application.feed (std::vector<unsigned char> (
          frame.begin (), frame.begin () + test_zmp_wire::zmp_header_size));
        application_pipe (application, true)->get_peer ()->terminate (false);
        // Deliver the already received payload before the queued pipe-term
        // command reaches the engine. The pipe itself is already inactive.
        const zlink::i_asio_transport::completion_callback_t read_handler =
          application.state->read_handler;
        TEST_ASSERT_TRUE (bool (read_handler));
        memcpy (application.state->read_buffer, payload, sizeof (payload));
        application.state->read_handler = zlink::i_asio_transport::completion_callback_t ();
        read_handler (boost::system::error_code (), sizeof (payload));
        application.pump ();
        TEST_ASSERT_FALSE (application.state->opened);
        TEST_ASSERT_EQUAL_UINT (0, application.state->sync_write_attempts);
    }
    test_context_socket_close_zero_linger (dealer);
}

void test_malformed_input_waits_for_pending_write_before_error_frame ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    {
        contract_zmp_engine_t application (dealer, true);
        application.handshake (test_zmp_wire::socket_router, "malformed-peer");
        assert_ready_reply (application);
        application.state->outgoing.clear ();
        application.state->hold_writes = true;
        application.session->test_output_enabled = true;
        zlink::msg_t message;
        TEST_ASSERT_SUCCESS_ERRNO (message.init_size (65536));
        application.session->queue_test_output (message);
        TEST_ASSERT_SUCCESS_ERRNO (message.close ());
        application.engine->restart_output ();
        application.pump ();
        TEST_ASSERT_FALSE (application.state->writes.empty ());

        std::vector<unsigned char> malformed =
          make_zmp_wire_frame (0, test_zmp_wire::zmp_kind_data, 0, NULL, 0);
        malformed[0] = 0;
        application.feed (malformed);
        TEST_ASSERT_EQUAL_UINT (0, application.state->sync_write_attempts);
        TEST_ASSERT_TRUE (application.state->opened);
        application.state->drain_writes ();
        application.pump ();
        TEST_ASSERT_FALSE (application.state->opened);
        TEST_ASSERT_EQUAL_UINT (1, application.state->sync_write_attempts);
    }
    test_context_socket_close_zero_linger (dealer);
}

void test_handshake_timeout_closes_pending_error_without_error_frame ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    {
        contract_zmp_engine_t application (dealer, true, false, 0, true);
        TEST_ASSERT_FALSE (application.state->writes.empty ());
        TEST_ASSERT_TRUE (handshake_timer_access_t::handshaking (application.engine));

        std::vector<unsigned char> malformed = test_zmp_wire::control_frame (
          {test_zmp_wire::zmp_control_hello, test_zmp_wire::socket_router, 0});
        malformed[0] = 0;
        application.feed (malformed);
        TEST_ASSERT_TRUE (handshake_timer_access_t::pending (application.engine));
        TEST_ASSERT_TRUE (application.state->opened);
        TEST_ASSERT_EQUAL_UINT (0, application.state->sync_write_attempts);

        const size_t writes_before_timeout = application.state->outgoing.size ();
        handshake_timer_access_t::expire (application.engine);
        application.pump ();
        TEST_ASSERT_FALSE (application.state->opened);
        TEST_ASSERT_EQUAL_UINT (writes_before_timeout, application.state->outgoing.size ());
        TEST_ASSERT_EQUAL_UINT (0, application.state->sync_write_attempts);
    }
    test_context_socket_close_zero_linger (dealer);
}

void test_malformed_input_without_pending_write_sends_error_frame ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    {
        contract_zmp_engine_t application (dealer);
        application.handshake (test_zmp_wire::socket_router, "idle-malformed-peer");
        assert_ready_reply (application);
        application.state->outgoing.clear ();
        std::vector<unsigned char> malformed =
          make_zmp_wire_frame (0, test_zmp_wire::zmp_kind_data, 0, NULL, 0);
        malformed[0] = 0;
        application.feed (malformed);
        TEST_ASSERT_FALSE (application.state->opened);
        TEST_ASSERT_EQUAL_UINT (1, application.state->sync_write_attempts);
    }
    test_context_socket_close_zero_linger (dealer);
}

void test_pending_error_closes_when_output_is_aborted ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    {
        contract_zmp_engine_t application (dealer, true);
        application.handshake (test_zmp_wire::socket_router, "aborted-output-peer");
        assert_ready_reply (application);
        application.state->hold_writes = true;
        application.session->test_output_enabled = true;
        zlink::msg_t message;
        TEST_ASSERT_SUCCESS_ERRNO (message.init_size (65536));
        application.session->queue_test_output (message);
        TEST_ASSERT_SUCCESS_ERRNO (message.close ());
        application.engine->restart_output ();
        application.pump ();
        TEST_ASSERT_FALSE (application.state->writes.empty ());

        std::vector<unsigned char> malformed =
          make_zmp_wire_frame (0, test_zmp_wire::zmp_kind_data, 0, NULL, 0);
        malformed[0] = 0;
        application.feed (malformed);
        TEST_ASSERT_EQUAL_UINT (0, application.state->sync_write_attempts);

        const zlink::i_asio_transport::completion_callback_t completion =
          application.state->writes.front ().first;
        application.state->writes.pop_front ();
        boost::asio::post (application.io->get_io_context (),
                           [completion] { completion (boost::asio::error::operation_aborted, 0); });
        application.pump ();
        TEST_ASSERT_FALSE (application.state->opened);
        TEST_ASSERT_EQUAL_UINT (0, application.state->sync_write_attempts);
    }
    test_context_socket_close_zero_linger (dealer);
}

void test_raw_wire_peer_weight_bypasses_application_limit_and_consumes_malformed ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    const int64_t max_message_size = 1;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (dealer, ZLINK_OPT_MAXMSGSIZE, &max_message_size,
                                                 sizeof (max_message_size)));
    {
        contract_zmp_engine_t application (dealer);
        application.handshake (test_zmp_wire::socket_router, "raw-weight-limit-router");
        assert_ready_reply (application);
        zlink::pipe_t *pipe = application_pipe (application, true);
        zlink::dealer_t *owner = static_cast<zlink::dealer_t *> (application.core);
        TEST_ASSERT_EQUAL_UINT32 (100, owner->test_peer_weight (pipe));
        const unsigned char malformed[] = {'W', 'E', 'I', 'G', 'H', 'T'};
        application.feed (test_zmp_wire::control_frame (
          std::vector<unsigned char> (malformed, malformed + sizeof (malformed))));
        const unsigned char barrier[] = {'x'};
        application.feed (
          make_zmp_wire_frame (0, test_zmp_wire::zmp_kind_data, 0, barrier, sizeof (barrier)));
        unsigned char received[4];
        TEST_ASSERT_EQUAL_INT (1, zlink_recv (dealer, received, sizeof (received), ZLINK_DONTWAIT));
        TEST_ASSERT_EQUAL_UINT8 ('x', received[0]);
        TEST_ASSERT_EQUAL_UINT32 (100, owner->test_peer_weight (pipe));
        assert_no_payload (dealer);
        const unsigned char valid[] = {'W', 'E', 'I', 'G', 'H', 'T', 0, 0, 0, 7};
        application.feed (test_zmp_wire::control_frame (
          std::vector<unsigned char> (valid, valid + sizeof (valid))));
        application.feed (
          make_zmp_wire_frame (0, test_zmp_wire::zmp_kind_data, 0, barrier, sizeof (barrier)));
        TEST_ASSERT_EQUAL_INT (1, zlink_recv (dealer, received, sizeof (received), ZLINK_DONTWAIT));
        TEST_ASSERT_EQUAL_UINT8 ('x', received[0]);
        TEST_ASSERT_EQUAL_UINT32 (7, owner->test_peer_weight (pipe));
        assert_no_payload (dealer);
    }
    test_context_socket_close_zero_linger (dealer);
}

void test_raw_wire_peer_weight_waits_for_exact_pair_readiness ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    {
        contract_zmp_monitor_t monitor (router, ZLINK_EVENT_PEER_WEIGHT_CHANGED);
        contract_zmp_engine_t application (router);
        application.handshake (test_zmp_wire::socket_router, "raw-weight-gated-router", 2, 0);
        assert_ready_reply (application);
        const unsigned char valid[] = {'W', 'E', 'I', 'G', 'H', 'T', 0, 0, 0, 41};
        application.feed (test_zmp_wire::control_frame (
          std::vector<unsigned char> (valid, valid + sizeof (valid))));
        zlink::pipe_t *pipe = application_pipe (application, false);
        uint32_t cached_weight = 0;
        application.wait_applied ([&] { return pipe->peer_weight (&cached_weight); });
        TEST_ASSERT_TRUE (pipe->peer_weight (&cached_weight));
        TEST_ASSERT_EQUAL_UINT32 (41, cached_weight);
        zlink::router_t *owner = static_cast<zlink::router_t *> (application.core);
        TEST_ASSERT_EQUAL_UINT32 (0, owner->test_peer_weight (pipe));
        zlink::socket_monitor_event_record_t record;
        TEST_ASSERT_FALSE (monitor.next (&record));
        contract_zmp_engine_t completion (router);
        completion.handshake (test_zmp_wire::socket_router, "raw-weight-gated-router", 2, 1);
        assert_ready_reply (completion);
        application.pump ();
        application.wait_applied ([&] {
            return application.core->test_pair_is_ready (
                     application.session->transport_pair_id (),
                     application.session->transport_pair_generation ())
                   && owner->test_peer_weight (pipe) == 41;
        });
        TEST_ASSERT_EQUAL_PTR (pipe, application_pipe (application, true));
        TEST_ASSERT_EQUAL_UINT32 (41, owner->test_peer_weight (pipe));
        //  Applying the cached value at readiness is the actual change
        //  (ROUTER §5 rule 3, D-137): exactly one event, then nothing more.
        TEST_ASSERT_TRUE (application.wait_applied ([&] { return monitor.next (&record); }));
        TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_PEER_WEIGHT_CHANGED, record.event);
        TEST_ASSERT_EQUAL_UINT64 (41, record.values[0]);
        TEST_ASSERT_FALSE (monitor.next (&record));
        const zlink_routing_id_t *rid = NULL;
        uint64_t sequence = 0;
        zlink_msg_t part;
        size_t part_count = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA,
                               zlink_router_recv (router, &rid, &sequence,
                                                  &part, 1, &part_count,
                                                  ZLINK_RECV_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
    }
    test_context_socket_close_zero_linger (router);
}

void test_stale_application_connection_cannot_complete_reconnected_request ()
{
    void *server = test_context_socket (ZLINK_SOCKET_DEALER);
    {
        contract_zmp_engine_t old_application (server);
        old_application.handshake (test_zmp_wire::socket_router, "raw-reconnect-peer");
        assert_ready_reply (old_application);
        TEST_ASSERT_TRUE (old_application.core->acquire_completion_poller (&old_application));
        zlink::pipe_t *old_pipe = application_pipe (old_application, true);
        const uint64_t old_pair = old_application.session->transport_pair_id ();
        const uint64_t old_generation = old_application.session->transport_pair_generation ();
        zlink_msg_t first_request;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&first_request, 1));
        zlink_completion_id_t first_id = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_request (server, NULL, &first_request, 1,
                         ZLINK_SEND_FLAGS_NONE, 250, NULL, &first_id));
        TEST_ASSERT_TRUE (first_id != 0);
        TEST_ASSERT_TRUE (request_sequence (old_application) != 0);
        // Keep the already installed read callback to deliver the stale result
        // after terminate(). The old engine and its input buffer stay alive
        // until this pending read completes.
        old_application.state->defer_read_abort = true;
        zlink::i_asio_transport::completion_callback_t stale_read =
          old_application.state->read_handler;
        TEST_ASSERT_TRUE (bool (stale_read));
        old_pipe->terminate (false);
        old_application.pump ();
        zlink_completion_t first = completion_now (server);
        TEST_ASSERT_EQUAL_UINT64 (first_id, first.completion_id);
        zlink_completion_close (&first);
        TEST_ASSERT_FALSE (old_application.state->opened);
        contract_zmp_engine_t application (server);
        application.handshake (test_zmp_wire::socket_router, "raw-reconnect-peer");
        assert_ready_reply (application);
        application_pipe (application, true);
        TEST_ASSERT_TRUE (application.session->transport_pair_id () != old_pair
                          || application.session->transport_pair_generation () != old_generation);
        zlink_msg_t second_request;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&second_request, 1));
        zlink_completion_id_t second_id = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_request (server, NULL, &second_request, 1,
                         ZLINK_SEND_FLAGS_NONE, 5000, NULL, &second_id));
        TEST_ASSERT_TRUE (second_id != 0);
        const uint64_t sequence = request_sequence (application);
        // finish_async_operation() must reject even a successful old read
        // completion before it reaches protocol code.
        stale_read (boost::system::error_code (), 16);
        old_application.pump ();
        assert_no_completion (server);
        application.feed (
          make_zmp_wire_frame (0, test_zmp_wire::zmp_kind_reply, sequence, NULL, 0));
        zlink_completion_t second = completion_now (server);
        TEST_ASSERT_EQUAL_UINT64 (second_id, second.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, second.request_result);
        zlink_completion_close (&second);
        old_application.core->release_completion_poller (&old_application);
    }
    test_context_socket_close_zero_linger (server);
}

void test_stamped_records_are_dropped_after_transport_replacement ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    {
        contract_zmp_engine_t application (dealer);
        application.handshake (test_zmp_wire::socket_router, "stamped-record-replacement");
        assert_ready_reply (application);
        zlink::pipe_t *const pipe = application_pipe (application, true);
        std::optional<zlink::socket_public_send_scope_t> turn;
        TEST_ASSERT_TRUE (application.core->begin_complete_send_scope (&turn));
        const uint64_t old_connection = pipe->get_transport_connection_id ();
        TEST_ASSERT_TRUE (old_connection != 0);
        const uint64_t new_connection =
          old_connection == UINT64_MAX ? 1 : old_connection + 1;

        zlink::msg_t stale_single;
        TEST_ASSERT_SUCCESS_ERRNO (stale_single.init_buffer ("stale-single", 12));
        stale_single.set_transport_connection_id (old_connection);
        TEST_ASSERT_TRUE (pipe->write (&stale_single));
        TEST_ASSERT_SUCCESS_ERRNO (stale_single.close ());

        //  The record is staged with the old stamp. Replacing the shared
        //  connection identity before publication must make session pull drop it.
        pipe->set_transport_connection_id (new_connection);
        pipe->flush ();
        turn.reset ();
        application.pump ();
        TEST_ASSERT_TRUE (contract_zmp_take_output (*application.state).empty ());

        TEST_ASSERT_TRUE (application.core->begin_complete_send_scope (&turn));
        zlink::msg_t stale_prefix;
        TEST_ASSERT_SUCCESS_ERRNO (stale_prefix.init_buffer ("stale-prefix", 12));
        stale_prefix.set_flags (zlink::msg_t::more);
        stale_prefix.set_transport_connection_id (old_connection);
        TEST_ASSERT_TRUE (pipe->write (&stale_prefix));
        TEST_ASSERT_SUCCESS_ERRNO (stale_prefix.close ());

        //  Let the final part carry the replacement stamp. Once the prefix is
        //  recognized as stale, the existing multipart drop window consumes this
        //  final part too, so no fragment of the old record reaches the wire.
        zlink::msg_t stale_final;
        TEST_ASSERT_SUCCESS_ERRNO (stale_final.init_buffer ("stale-final", 11));
        stale_final.set_transport_connection_id (new_connection);
        TEST_ASSERT_TRUE (pipe->write (&stale_final));
        TEST_ASSERT_SUCCESS_ERRNO (stale_final.close ());
        pipe->flush ();
        turn.reset ();
        application.pump ();
        TEST_ASSERT_TRUE (contract_zmp_take_output (*application.state).empty ());

        TEST_ASSERT_TRUE (application.core->begin_complete_send_scope (&turn));
        zlink::msg_t fresh;
        TEST_ASSERT_SUCCESS_ERRNO (fresh.init_buffer ("fresh", 5));
        fresh.set_transport_connection_id (new_connection);
        TEST_ASSERT_TRUE (pipe->write (&fresh));
        TEST_ASSERT_SUCCESS_ERRNO (fresh.close ());
        pipe->flush ();
        turn.reset ();
        application.pump ();

        const std::vector<contract_zmp_wire_frame_t> frames =
          contract_zmp_take_output (*application.state);
        TEST_ASSERT_EQUAL_UINT (1, frames.size ());
        TEST_ASSERT_EQUAL_UINT8 (test_zmp_wire::zmp_kind_data, frames[0].kind);
        TEST_ASSERT_EQUAL_UINT (5, frames[0].body.size ());
        TEST_ASSERT_EQUAL_MEMORY ("fresh", frames[0].body.data (), 5);
    }
    test_context_socket_close_zero_linger (dealer);
}

void test_error_reply_payload_export_allocation_failure_is_payloadless ()
{
    void *server = test_context_socket (ZLINK_SOCKET_DEALER);
    {
        contract_zmp_engine_t application (server);
        application.handshake (test_zmp_wire::socket_router, "raw-error-reply");
        assert_ready_reply (application);
        application_pipe (application, true);
        TEST_ASSERT_TRUE (application.core->acquire_completion_poller (&application));
        zlink_msg_t request;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&request, 1));
        *static_cast<unsigned char *> (zlink_msg_data (&request)) = 'q';
        int user_context = 17;
        zlink_completion_id_t id = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_request (server, NULL, &request, 1, ZLINK_SEND_FLAGS_NONE,
                         5000, &user_context, &id));
        TEST_ASSERT_TRUE (id != 0);
        const uint64_t sequence = request_sequence (application);
        unsigned char error[4];
        test_zmp_wire::put_uint32 (error, EACCES);
        std::vector<unsigned char> record =
          make_zmp_wire_frame (test_zmp_wire::zmp_flag_more, test_zmp_wire::zmp_kind_error_reply,
                               sequence, error, sizeof (error));
        append_wire_frame (
          &record, make_zmp_wire_frame (test_zmp_wire::zmp_flag_more, test_zmp_wire::zmp_kind_data,
                                        0, reinterpret_cast<const unsigned char *> ("detail"), 6));
        append_wire_frame (
          &record, make_zmp_wire_frame (0, test_zmp_wire::zmp_kind_data, 0,
                                        reinterpret_cast<const unsigned char *> ("context"), 7));
        zlink::socket_reqrep_internal::test_set_request_reply_allocation_failpoint (
          zlink::socket_reqrep_internal::request_reply_allocation_payload_export);
        application.feed (record);
        zlink_completion_t result = completion_now (server);
        TEST_ASSERT_EQUAL_UINT64 (id, result.completion_id);
        TEST_ASSERT_EQUAL_PTR (&user_context, result.user_context);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_INTERNAL_ERROR, result.request_result);
        TEST_ASSERT_EQUAL_UINT64 (0, result.reply_part_count);
        TEST_ASSERT_NULL (result.reply_parts);
        zlink_completion_close (&result);
        zlink_completion_close (&result);
        assert_no_completion (server);
        application.core->release_completion_poller (&application);
    }
    test_context_socket_close_zero_linger (server);
}

//  Far beyond any wait of these tests: the pair-readiness timer that a paired
//  lane arms after READY never expires here, only cancellation completes it.
const int in_flight_handshake_ivl_ms = 10 * 60 * 1000;

//  Leave a read, a write and the handshake timer in flight. The test delivers
//  the read completion itself.
void start_read_write_timer (contract_zmp_engine_t &application_)
{
    application_.handshake (test_zmp_wire::socket_router, "in-flight-term-peer");
    assert_ready_reply (application_);
    application_pipe (application_, true);
    application_.state->hold_writes = true;
    application_.state->defer_read_abort = true;
    application_.session->test_output_enabled = true;
    zlink::msg_t message;
    TEST_ASSERT_SUCCESS_ERRNO (message.init_size (65536));
    application_.session->queue_test_output (message);
    TEST_ASSERT_SUCCESS_ERRNO (message.close ());
    application_.engine->restart_output ();
    application_.pump ();

    TEST_ASSERT_TRUE (application_.state->read_handler);
    TEST_ASSERT_EQUAL_UINT (1, application_.state->writes.size ());
    TEST_ASSERT_EQUAL_UINT32 (3, application_.engine->test_in_flight_ops ());
}

void test_terminate_waits_for_in_flight_read_write_before_destroy ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    std::shared_ptr<contract_zmp_transport_state_t> state;
    {
        contract_zmp_engine_t application (dealer, true, false, 0, false,
                                           in_flight_handshake_ivl_ms);
        state = application.state;
        start_read_write_timer (application);

        const zlink::i_asio_transport::completion_callback_t pending_read =
          application.state->read_handler;
        application_pipe (application, true)->terminate (false);
        application.pump ();
        //  Session termination waits for the pending write before calling
        //  engine->terminate(). Drain the write while keeping the read deferred.
        TEST_ASSERT_TRUE (application.state->opened);
        TEST_ASSERT_EQUAL_UINT32 (3, application.engine->test_in_flight_ops ());

        application.state->drain_writes ();
        TEST_ASSERT_TRUE (application.wait_applied ([&] { return !application.state->opened; }));
        TEST_ASSERT_FALSE (application.state->opened);
        TEST_ASSERT_EQUAL_UINT32 (1, application.engine->test_in_flight_ops ());
        TEST_ASSERT_FALSE (application.engine->test_destroy_posted ());
        TEST_ASSERT_EQUAL_UINT (0, state->destroyed);

        pending_read (boost::asio::error::operation_aborted, 0);
        TEST_ASSERT_EQUAL_UINT32 (0, application.engine->test_in_flight_ops ());
        TEST_ASSERT_TRUE (application.engine->test_destroy_posted ());

        //  The deletion is already queued. An operation started now would
        //  complete on a deleted engine, so it must not start at all.
        handshake_timer_access_t::arm (application.engine);
        TEST_ASSERT_EQUAL_UINT32 (0, application.engine->test_in_flight_ops ());
        TEST_ASSERT_EQUAL_UINT (0, state->destroyed);
        application.pump ();
        TEST_ASSERT_EQUAL_UINT (1, state->destroyed);
    }
    TEST_ASSERT_EQUAL_UINT (1, state->destroyed);
    test_context_socket_close_zero_linger (dealer);
}

//  Terminate the session by force while all three operations are in flight. The
//  timer completes either before the other two or after them.
void assert_forced_terminate_destroys_once (bool timer_last_)
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    //  The owner passes its linger to the session. With zero, the session does
    //  not wait for the pending write.
    const int linger = 0;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (dealer, ZLINK_OPT_LINGER, &linger, sizeof (linger)));
    std::shared_ptr<contract_zmp_transport_state_t> state;
    {
        contract_zmp_engine_t application (dealer, true, false, 0, false,
                                           in_flight_handshake_ivl_ms);
        state = application.state;
        start_read_write_timer (application);
        zlink::asio_engine_t *const engine = application.engine;
        const zlink::i_asio_transport::completion_callback_t pending_read = state->read_handler;
        //  Take the write from the transport, so that close() cannot complete it.
        const zlink::i_asio_transport::completion_callback_t pending_write =
          state->writes.front ().first;
        state->writes.clear ();

        //  Run one handler at a time, so that the completion of the timer that
        //  the termination cancels is still queued when close() is observed.
        application.session->stop ();
        boost::asio::io_context &io = application.io->get_io_context ();
        TEST_ASSERT_TRUE (zlink_test_wait_until (contract_zmp_engine_t::applied_timeout_ms, [&] {
            contract_socket_pair_t::pump_owner (application.core);
            io.restart ();
            io.poll_one ();
            return !state->opened;
        }));
        TEST_ASSERT_EQUAL_UINT32 (3, engine->test_in_flight_ops ());
        if (!timer_last_) {
            application.pump ();
            TEST_ASSERT_EQUAL_UINT32 (2, engine->test_in_flight_ops ());
        }
        TEST_ASSERT_EQUAL_UINT (0, state->destroyed);
        pending_write (boost::asio::error::operation_aborted, 0);
        TEST_ASSERT_FALSE (engine->test_destroy_posted ());
        pending_read (boost::asio::error::operation_aborted, 0);
        TEST_ASSERT_EQUAL_UINT32 (timer_last_ ? 1 : 0, engine->test_in_flight_ops ());
        TEST_ASSERT_EQUAL (!timer_last_, engine->test_destroy_posted ());
        TEST_ASSERT_EQUAL_UINT (0, state->destroyed);
        application.pump ();
        TEST_ASSERT_EQUAL_UINT (1, state->destroyed);
    }
    TEST_ASSERT_EQUAL_UINT (1, state->destroyed);
    test_context_socket_close_zero_linger (dealer);
}

void test_forced_terminate_destroys_once_when_read_completes_last ()
{
    assert_forced_terminate_destroys_once (false);
}

void test_forced_terminate_destroys_once_when_timer_completes_last ()
{
    assert_forced_terminate_destroys_once (true);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_raw_wire_peer_weight_bypasses_application_limit_and_consumes_malformed);
    RUN_TEST (test_raw_wire_peer_weight_waits_for_exact_pair_readiness);
    RUN_TEST (test_stale_application_connection_cannot_complete_reconnected_request);
    RUN_TEST (test_stamped_records_are_dropped_after_transport_replacement);
    RUN_TEST (test_error_reply_payload_export_allocation_failure_is_payloadless);
    RUN_TEST (test_ws_batch_64k_then_small_is_one_three_buffer_write);
    RUN_TEST (test_ws_batch_small_64k_small_is_one_three_buffer_write);
    RUN_TEST (test_ws_batch_over_max_uses_two_encoder_writes);
    RUN_TEST (test_ws_batch_two_pointer_bodies_use_two_writes);
    RUN_TEST (test_gather_body_is_released_when_its_own_write_completes);
    RUN_TEST (test_terminated_pipe_input_does_not_send_error_frame);
    RUN_TEST (test_malformed_input_waits_for_pending_write_before_error_frame);
    RUN_TEST (test_handshake_timeout_closes_pending_error_without_error_frame);
    RUN_TEST (test_malformed_input_without_pending_write_sends_error_frame);
    RUN_TEST (test_pending_error_closes_when_output_is_aborted);
    RUN_TEST (test_terminate_waits_for_in_flight_read_write_before_destroy);
    RUN_TEST (test_forced_terminate_destroys_once_when_read_completes_last);
    RUN_TEST (test_forced_terminate_destroys_once_when_timer_completes_last);
    return UNITY_END ();
}
