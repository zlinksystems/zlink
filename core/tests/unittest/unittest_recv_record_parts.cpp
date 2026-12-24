/* SPDX-License-Identifier: MPL-2.0 */

// Whole-record receive of ROUTER and DEALER: who owns each part, and what the
// caller's slots hold, on success and on every kind of failure.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include "contract_socket_pair_fixture.hpp"
#include "pipe_credit_hook_guard.hpp"
#include "recv_record_peer_fixture.hpp"
#include "sockets/router/router.hpp"
#include "utils/config.hpp"

#include <memory>
#include <thread>

SETUP_TEARDOWN_TESTCONTEXT

namespace zlink
{
class session_termination_test_access_t
{
  public:
    static bool term_ack_sent (const pipe_t *pipe_)
    {
        return pipe_->_state.load () == pipe_t::term_ack_sent;
    }
    static bool term_req_sent2 (const pipe_t *pipe_)
    {
        return pipe_->_state.load () == pipe_t::term_req_sent2;
    }
};
}

namespace
{
const size_t large_part_size = 4096;

struct free_probe_t
{
    free_probe_t () : calls (0) {}
    std::vector<unsigned char> body;
    std::atomic<int> calls;
};

void count_free (void *, void *hint_)
{
    static_cast<free_probe_t *> (hint_)->calls.fetch_add (1);
}

void init_large_part (zlink_msg_t *part_, free_probe_t *probe_,
                      unsigned char fill_)
{
    probe_->body.assign (large_part_size, fill_);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_msg_init_data (part_, &probe_->body[0], probe_->body.size (),
                           count_free, probe_));
}

// Slots filled with marker bytes, so that any write into them shows.
struct marked_slots_t
{
    explicit marked_slots_t (size_t count_) : slots (count_)
    {
        memset (&slots[0], marker, bytes ());
    }

    void assert_untouched () const
    {
        const unsigned char *const raw =
          reinterpret_cast<const unsigned char *> (&slots[0]);
        for (size_t i = 0; i < bytes (); ++i)
            TEST_ASSERT_EQUAL_HEX8 (marker, raw[i]);
    }

    size_t bytes () const { return slots.size () * sizeof (zlink_msg_t); }

    enum
    {
        marker = 0xa5
    };
    std::vector<zlink_msg_t> slots;
};

void assert_no_record (recv_record_peer_t *peer_)
{
    marked_slots_t none (1);
    size_t count = 77;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      peer_->receive (&none.slots[0], 1, &count, ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_UINT64 (77, count);
    none.assert_untouched ();
}

void run_short_capacity (int receiver_type_, size_t part_count_,
                         size_t capacity_)
{
    recv_record_peer_t peer (receiver_type_);
    peer.send_text_record ("short", part_count_);
    peer.send_text_record ("next", 1);

    marked_slots_t slots (part_count_);
    size_t count = 0;
    // Repeating the short call must not consume or change the record either.
    for (int attempt = 0; attempt < 2; ++attempt) {
        count = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_BUFFER_TOO_SMALL,
          peer.receive (&slots.slots[0], capacity_, &count,
                        ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_INT (ENOBUFS, zlink_errno ());
        TEST_ASSERT_EQUAL_UINT64 (part_count_, count);
        slots.assert_untouched ();
        peer.assert_metadata_outputs_untouched ();
    }

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK, peer.receive (&slots.slots[0], part_count_, &count,
                                   ZLINK_RECV_FLAGS_NONE));
    assert_text_record (&slots.slots[0], count, "short", part_count_);
    zlink_multipart_close (&slots.slots[0], count);

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK, peer.receive (&slots.slots[0], part_count_, &count,
                                   ZLINK_RECV_FLAGS_NONE));
    assert_text_record (&slots.slots[0], count, "next", 1);
    zlink_multipart_close (&slots.slots[0], count);
    assert_no_record (&peer);
}

void run_uninitialized_slots (int receiver_type_, size_t part_count_)
{
    recv_record_peer_t peer (receiver_type_);

    // Marker bytes: not a valid message.
    peer.send_text_record ("marked", part_count_);
    marked_slots_t slots (part_count_ + 1);
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK, peer.receive (&slots.slots[0], slots.slots.size (),
                                   &count, ZLINK_RECV_FLAGS_NONE));
    assert_text_record (&slots.slots[0], count, "marked", part_count_);
    zlink_multipart_close (&slots.slots[0], count);
    // The slot behind the record is not part of it.
    const unsigned char *const behind =
      reinterpret_cast<const unsigned char *> (&slots.slots[part_count_]);
    for (size_t i = 0; i < sizeof (zlink_msg_t); ++i)
        TEST_ASSERT_EQUAL_HEX8 (marked_slots_t::marker, behind[i]);

    // Stale bytes that look like a live message: Core overwrites them and must
    // not close the message they were copied from.
    free_probe_t probe;
    zlink_msg_t live;
    init_large_part (&live, &probe, 'L');
    for (size_t i = 0; i < slots.slots.size (); ++i)
        slots.slots[i] = live;
    peer.send_text_record ("stale", part_count_);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK, peer.receive (&slots.slots[0], part_count_, &count,
                                   ZLINK_RECV_FLAGS_NONE));
    assert_text_record (&slots.slots[0], count, "stale", part_count_);
    zlink_multipart_close (&slots.slots[0], count);
    TEST_ASSERT_EQUAL_INT (0, probe.calls.load ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&live));
    TEST_ASSERT_EQUAL_INT (1, probe.calls.load ());
}

void run_metadata_behind_first_part (int receiver_type_)
{
    recv_record_peer_t peer (receiver_type_);
    zlink::pipe_t *const inbound = peer.receiver_pipe ();
    TEST_ASSERT_TRUE (inbound->retain_lifetime_ref ());

    free_probe_t probes[4];
    for (size_t i = 0; i < 4; ++i) {
        zlink_msg_t part;
        init_large_part (&part, &probes[i], static_cast<unsigned char> (i));
        zlink::msg_t *const msg = reinterpret_cast<zlink::msg_t *> (&part);
        if (i + 1 < 4)
            msg->set_flags (zlink::msg_t::more);
        if (i == 2)
            TEST_ASSERT_SUCCESS_ERRNO (msg->set_request_reply_metadata (
              zlink::request_reply::request_type, 41));
        // A successful write takes the message over.
        TEST_ASSERT_TRUE (peer.sender_pipe ()->write (msg));
    }
    peer.sender_pipe ()->flush ();
    peer.pump ();

    marked_slots_t slots (4);
    size_t count = 77;
    TEST_ASSERT_NOT_EQUAL (
      ZLINK_RECV_OK, peer.receive (&slots.slots[0], 4, &count,
                                   ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (EPROTO, zlink_errno ());
    TEST_ASSERT_EQUAL_UINT64 (77, count);
    slots.assert_untouched ();
    peer.assert_metadata_outputs_untouched ();
    // The whole record is dropped and the connection that sent it is closed.
    for (size_t i = 0; i < 4; ++i)
        TEST_ASSERT_EQUAL_INT (1, probes[i].calls.load ());
    TEST_ASSERT_FALSE (inbound->is_lifecycle_active ());
    inbound->release_lifetime_ref ();
}

void run_spill_allocation_failure (int receiver_type_)
{
    const size_t part_count =
      zlink::socket_reqrep_internal::inline_request_reply_frame_capacity + 3;
    recv_record_peer_t peer (receiver_type_);

    std::vector<free_probe_t> probes (part_count);
    std::vector<zlink_msg_t> parts (part_count);
    for (size_t i = 0; i < part_count; ++i)
        init_large_part (&parts[i], &probes[i], static_cast<unsigned char> (i));
    peer.send (&parts[0], part_count);
    peer.send_text_record ("next", 2);

    zlink::socket_reqrep_internal::test_set_request_reply_allocation_failpoint (
      zlink::socket_reqrep_internal::request_reply_allocation_receive_spill);
    // Only a record that does not fit the caller's slots is buffered.
    marked_slots_t slots (part_count);
    size_t count = 77;
    TEST_ASSERT_NOT_EQUAL (
      ZLINK_RECV_OK, peer.receive (&slots.slots[0], part_count - 1, &count,
                                   ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (ENOMEM, zlink_errno ());
    TEST_ASSERT_EQUAL_UINT64 (77, count);
    slots.assert_untouched ();
    peer.assert_metadata_outputs_untouched ();
    for (size_t i = 0; i < part_count; ++i)
        TEST_ASSERT_EQUAL_INT (1, probes[i].calls.load ());

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK, peer.receive (&slots.slots[0], part_count, &count,
                                   ZLINK_RECV_FLAGS_NONE));
    assert_text_record (&slots.slots[0], count, "next", 2);
    zlink_multipart_close (&slots.slots[0], count);
    assert_no_record (&peer);
}

void run_large_part_single_owner (int receiver_type_, size_t part_count_,
                                  bool stage_first_)
{
    recv_record_peer_t peer (receiver_type_);
    std::vector<free_probe_t> probes (part_count_);
    std::vector<zlink_msg_t> parts (part_count_);
    for (size_t i = 0; i < part_count_; ++i)
        init_large_part (&parts[i], &probes[i],
                         static_cast<unsigned char> ('a' + i));
    peer.send (&parts[0], part_count_);

    marked_slots_t slots (part_count_);
    size_t count = 0;
    if (stage_first_)
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_BUFFER_TOO_SMALL,
          peer.receive (&slots.slots[0], part_count_ - 1, &count,
                        ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK, peer.receive (&slots.slots[0], part_count_, &count,
                                   ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT64 (part_count_, count);
    for (size_t i = 0; i < part_count_; ++i) {
        // The body itself arrived, and the slot is its only owner.
        TEST_ASSERT_EQUAL_PTR (&probes[i].body[0],
                               zlink_msg_data (&slots.slots[i]));
        TEST_ASSERT_EQUAL_UINT32 (
          1, reinterpret_cast<zlink::msg_t *> (&slots.slots[i])
               ->refcnt_value ());
        TEST_ASSERT_EQUAL_INT (0, probes[i].calls.load ());
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_msg_close (&slots.slots[i]));
        TEST_ASSERT_EQUAL_INT (1, probes[i].calls.load ());
    }
}

// A first part and count_ - 1 further parts written into the pipe, the last one
// without more only when the record is to be complete.
void write_parts (zlink::pipe_t *pipe_, const char *prefix_, size_t count_,
                  bool complete_)
{
    for (size_t i = 0; i < count_; ++i) {
        const std::string text = recv_record_peer_t::part_text (prefix_, i);
        zlink::msg_t part;
        TEST_ASSERT_SUCCESS_ERRNO (
          part.init_buffer (text.data (), text.size ()));
        if (!complete_ || i + 1 < count_)
            part.set_flags (zlink::msg_t::more);
        TEST_ASSERT_TRUE (pipe_->write (&part));
    }
    pipe_->flush ();
}

void run_incomplete_record_stays_invisible (int receiver_type_)
{
    recv_record_peer_t peer (receiver_type_);
    write_parts (peer.sender_pipe (), "partial", 3, false);
    peer.pump ();
    assert_no_record (&peer);

    // Rolled back, the prefix never joins the record written after it.
    peer.sender_pipe ()->rollback ();
    peer.send_text_record ("whole", 3);
    marked_slots_t slots (3);
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      peer.receive (&slots.slots[0], 3, &count, ZLINK_RECV_FLAGS_NONE));
    assert_text_record (&slots.slots[0], count, "whole", 3);
    zlink_multipart_close (&slots.slots[0], count);

    // Cut off by its sender, it is dropped, and the complete record in front of
    // it is still received once.
    peer.send_text_record ("last", 2);
    write_parts (peer.sender_pipe (), "partial", 2, false);
    peer.sender_pipe ()->terminate (true);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      peer.receive (&slots.slots[0], 3, &count, ZLINK_RECV_FLAGS_DONTWAIT));
    assert_text_record (&slots.slots[0], count, "last", 2);
    zlink_multipart_close (&slots.slots[0], count);
    assert_no_record (&peer);
}

void terminate_source_pipe (void *pipe_)
{
    static_cast<zlink::pipe_t *> (pipe_)->terminate (false);
}

void run_source_ends_inside_the_receive (int receiver_type_, size_t capacity_)
{
    recv_record_peer_t peer (receiver_type_);
    peer.send_text_record ("whole", 3);
    // The hook runs inside the receive call, once it holds the record turn.
    peer.receiver ()->test_set_receive_record_hooks (
      &terminate_source_pipe, NULL, peer.receiver_pipe ());
    marked_slots_t slots (3);
    size_t count = 0;
    const zlink_recv_result_t rc = peer.receive (
      &slots.slots[0], capacity_, &count, ZLINK_RECV_FLAGS_DONTWAIT);
    peer.receiver ()->test_set_receive_record_hooks (NULL, NULL, NULL);
    // All parts were queued with the first one, so none can be missing.
    TEST_ASSERT_EQUAL_UINT64 (3, count);
    if (capacity_ < 3) {
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_BUFFER_TOO_SMALL, rc);
        slots.assert_untouched ();
        return;
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
    assert_text_record (&slots.slots[0], count, "whole", 3);
    zlink_multipart_close (&slots.slots[0], count);
    assert_no_record (&peer);
}

struct ended_sender_t
{
    ended_sender_t () : peer (NULL), touched (0) {}
    recv_record_peer_t *peer;
    int touched;
};

// The reader is about to wake its peer pipe. Let the sender finish its close
// right here, as its own thread may at any time once its termination was
// acknowledged: this frees the peer pipe. Asserts nothing, as a hook must not
// leave the receive it runs in.
void finish_sender_close (zlink::pipe_t *,
                          zlink::pipe_decoder_credit_test_point_t point_,
                          void *userdata_)
{
    if (point_ != zlink::pipe_decoder_before_activate_write)
        return;
    ended_sender_t *const ended = static_cast<ended_sender_t *> (userdata_);
    ++ended->touched;
    (void) ended->peer->sender ()->test_process_commands_only ();
}

// A readiness check takes the first part, then the sender's pipe ends and this
// side acknowledges it. The record is still received whole, but its credit has
// no writer left to go to: the peer pipe may already be freed.
void run_receive_after_acknowledged_end (bool both_sides_end_)
{
    recv_record_peer_t peer (ZLINK_CORE_SOCKET_ROUTER);
    // Room for one record, so the refused second one leaves a waiting writer
    // that the read of the first record would wake.
    peer.sender_pipe ()->set_hwms (700, 700);
    peer.receiver_pipe ()->set_hwms (700, 700);
    const size_t part_size = 200;
    for (int attempt = 0; attempt < 2; ++attempt) {
        zlink_msg_t parts[2];
        for (int i = 0; i < 2; ++i) {
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                                   zlink_msg_init_size (&parts[i], part_size));
            memset (zlink_msg_data (&parts[i]), 'a' + i, part_size);
        }
        zlink_completion_id_t wait_id = 0;
        const zlink_submit_result_t sent =
          zlink_send (peer.sender_handle (), parts, 2,
                      ZLINK_SEND_FLAGS_DONTWAIT, NULL, &wait_id);
        zlink_multipart_close (parts, 2);
        TEST_ASSERT_EQUAL_INT (
          attempt == 0 ? ZLINK_SUBMIT_OK : ZLINK_SUBMIT_BACKPRESSURED, sent);
    }

    peer.pump ();

    zlink::pipe_t *const inbound = peer.receiver_pipe ();
    TEST_ASSERT_TRUE (inbound->retain_lifetime_ref ());
    TEST_ASSERT_TRUE (
      static_cast<zlink::router_t *> (peer.receiver ())->xhas_in ());
    // What zlink_disconnect does to an inproc pipe. The fixture's pipes are
    // already nodelay, so the queued part does not hold the acknowledgement.
    if (both_sides_end_)
        inbound->terminate (false);
    peer.sender_pipe ()->terminate (false);
    contract_socket_pair_t::pump_owner (peer.receiver ());
    TEST_ASSERT_TRUE (
      both_sides_end_
        ? zlink::session_termination_test_access_t::term_req_sent2 (inbound)
        : zlink::session_termination_test_access_t::term_ack_sent (inbound));

    ended_sender_t ended;
    ended.peer = &peer;
    marked_slots_t slots (2);
    size_t count = 0;
    zlink_recv_result_t rc;
    {
        const pipe_credit_hook_guard_t hook (&finish_sender_close, &ended);
        rc = peer.receive (&slots.slots[0], 2, &count,
                           ZLINK_RECV_FLAGS_DONTWAIT);
    }
    TEST_ASSERT_EQUAL_INT (0, ended.touched);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
    TEST_ASSERT_EQUAL_UINT64 (2, count);
    for (size_t i = 0; i < 2; ++i) {
        TEST_ASSERT_EQUAL_UINT64 (part_size, zlink_msg_size (&slots.slots[i]));
        TEST_ASSERT_EACH_EQUAL_HEX8 ('a' + i, zlink_msg_data (&slots.slots[i]),
                                     part_size);
    }
    zlink_multipart_close (&slots.slots[0], count);
    inbound->release_lifetime_ref ();
    peer.pump ();
    assert_no_record (&peer);
}

// Sizes on both sides of the inline message limit, parts that fit a transport
// read block and parts several times as large, next to each other in either
// order.
size_t mixed_part_size (size_t record_, size_t part_)
{
    static const size_t sizes[] = {3,    70000, 0, 1000,  29,  30,
                                   9000, 2000,  1, 20000, 4000};
    return sizes[(record_ * 3 + part_) % (sizeof (sizes) / sizeof (sizes[0]))];
}

// Single-part records alternate with multiparts.
size_t mixed_part_count (size_t record_)
{
    return record_ % 3 == 0 ? 1 : 2 + record_ % 5;
}

unsigned char mixed_byte (size_t record_, size_t part_, size_t offset_)
{
    return static_cast<unsigned char> (record_ * 31 + part_ * 7 + offset_);
}

// Asserts nothing: a sending thread uses it too.
bool build_mixed_record (size_t record_, std::vector<zlink_msg_t> *parts_)
{
    parts_->resize (mixed_part_count (record_));
    for (size_t part = 0; part < parts_->size (); ++part) {
        const size_t size = mixed_part_size (record_, part);
        if (zlink_msg_init_size (&(*parts_)[part], size) != ZLINK_CONFIG_OK) {
            zlink_multipart_close (&(*parts_)[0], part);
            return false;
        }
        unsigned char *const data =
          static_cast<unsigned char *> (zlink_msg_data (&(*parts_)[part]));
        for (size_t i = 0; i < size; ++i)
            data[i] = mixed_byte (record_, part, i);
    }
    return true;
}

void assert_mixed_record (zlink_msg_t *parts_, size_t part_count_,
                          size_t record_)
{
    TEST_ASSERT_EQUAL_UINT64 (mixed_part_count (record_), part_count_);
    for (size_t part = 0; part < part_count_; ++part) {
        const size_t size = mixed_part_size (record_, part);
        TEST_ASSERT_EQUAL_UINT64 (size, zlink_msg_size (&parts_[part]));
        const unsigned char *const data =
          static_cast<const unsigned char *> (zlink_msg_data (&parts_[part]));
        bool same = true;
        for (size_t i = 0; i < size && same; ++i)
            same = data[i] == mixed_byte (record_, part, i);
        TEST_ASSERT_TRUE (same);
    }
}

void read_until_empty (zlink::pipe_t *pipe_)
{
    for (;;) {
        zlink::msg_t part;
        TEST_ASSERT_SUCCESS_ERRNO (part.init ());
        if (!pipe_->read_for_route_discard (&part))
            return;
        TEST_ASSERT_SUCCESS_ERRNO (part.close ());
    }
}

// A pipe can still be listed for a completion drain after its reply is gone.
// When it ends between the readiness check that took a first part and the
// receive, that drain takes it out of the receive order and leaves the first
// part behind alone. The receive then has no record to give; it drops the part
// and neither stops the process nor joins the next record to it.
void test_first_part_without_its_pipe_is_dropped ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *ending = test_context_socket (ZLINK_SOCKET_DEALER);
    void *others[3];
    contract_socket_pair_t pair (router, ending, 1);
    std::vector<std::unique_ptr<contract_socket_pair_t> > other_pairs;
    for (size_t i = 0; i < 3; ++i) {
        others[i] = test_context_socket (ZLINK_SOCKET_DEALER);
        other_pairs.push_back (std::unique_ptr<contract_socket_pair_t> (
          new contract_socket_pair_t (router, others[i], 2 + i)));
    }
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, router, router, ZLINK_POLLCOMPLETION));
    zlink::pipe_t *const inbound = pair.application[0];
    zlink::pipe_t *const outbound = pair.application[1];
    TEST_ASSERT_TRUE (inbound->retain_lifetime_ref ());

    // A reply nobody asked for lists the pipe for the completion drain. A route
    // change then discards its records; the listing stays.
    zlink::msg_t reply;
    TEST_ASSERT_SUCCESS_ERRNO (reply.init_size (1));
    TEST_ASSERT_SUCCESS_ERRNO (
      reply.set_request_reply_metadata (zlink::zmp_kind_reply, 41));
    TEST_ASSERT_TRUE (outbound->write (&reply));
    outbound->flush ();
    pair.pump ();
    TEST_ASSERT_FALSE (inbound->public_receive_active_cached ());
    read_until_empty (inbound);

    free_probe_t probes[2];
    zlink_msg_t parts[2];
    for (size_t i = 0; i < 2; ++i)
        init_large_part (&parts[i], &probes[i], static_cast<unsigned char> (i));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (ending, parts, 2, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    pair.pump ();
    TEST_ASSERT_TRUE (inbound->public_receive_active_cached ());
    TEST_ASSERT_TRUE (
      static_cast<zlink::router_t *> (pair.cores[0])->xhas_in ());

    // Three more peers become readable in this order, with two records each.
    const char *const prefixes[3][2] = {{"a0", "a1"}, {"b0", "b1"}, {"c0", "c1"}};
    for (size_t peer = 0; peer < 3; ++peer) {
        for (size_t record = 0; record < 2; ++record) {
            for (size_t i = 0; i < 2; ++i)
                init_text_part (&parts[i], recv_record_peer_t::part_text (
                                             prefixes[peer][record], i));
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                                   zlink_send (others[peer], parts, 2,
                                               ZLINK_SEND_FLAGS_NONE, NULL,
                                               NULL));
        }
        other_pairs[peer]->pump ();
    }

    inbound->terminate (false);
    zlink_poller_event_t event;
    memset (&event, 0, sizeof (event));
    zlink_config_result_t poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
    TEST_ASSERT_EQUAL_INT (
      0, zlink_poller_wait (poller, &event, 1, 0, &poll_error));
    // The drain took the pipe out of the receive order.
    TEST_ASSERT_FALSE (inbound->public_receive_active_cached ());
    TEST_ASSERT_EQUAL_INT (0, probes[0].calls.load ());

    const zlink_routing_id_t untouched_source = zlink_routing_id_t ();
    const zlink_reply_token_t untouched_token = 0x5eed;
    const zlink_routing_id_t *source = &untouched_source;
    zlink_reply_token_t token = untouched_token;
    marked_slots_t slots (2);
    size_t count = 77;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_router_recv (router, &source, &token, &slots.slots[0], 2, &count,
                         ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_UINT64 (77, count);
    TEST_ASSERT_EQUAL_PTR (&untouched_source, source);
    TEST_ASSERT_EQUAL_UINT64 (untouched_token, token);
    slots.assert_untouched ();
    TEST_ASSERT_EQUAL_INT (1, probes[0].calls.load ());

    // The abort is spent and cost one turn, that of the ending peer. Taking its
    // pipe out moved the last peer into the freed place, so that peer is next
    // and the others follow in order. One more step anywhere would start with
    // the first peer instead.
    const size_t order[] = {2, 0, 1};
    for (size_t turn = 0; turn < 6; ++turn) {
        const size_t peer = order[turn % 3];
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &source, &token, &slots.slots[0], 2,
                             &count, ZLINK_RECV_FLAGS_DONTWAIT));
        assert_text_record (&slots.slots[0], count, prefixes[peer][turn / 3], 2);
        const zlink_routing_id_t &rid = other_pairs[peer]->rids[1];
        TEST_ASSERT_EQUAL_UINT8 (rid.size, source->size);
        TEST_ASSERT_EQUAL_MEMORY (rid.data, source->data, rid.size);
        TEST_ASSERT_EQUAL_UINT64 (0, token);
        zlink_multipart_close (&slots.slots[0], count);
    }
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_router_recv (router, &source, &token, &slots.slots[0], 2, &count,
                         ZLINK_RECV_FLAGS_DONTWAIT));

    // The part still queued goes with the pipe.
    pair.pump ();
    TEST_ASSERT_EQUAL_INT (1, probes[1].calls.load ());
    inbound->release_lifetime_ref ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_remove (poller, router));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    test_context_socket_close_zero_linger (ending);
    for (size_t i = 0; i < 3; ++i)
        test_context_socket_close_zero_linger (others[i]);
    test_context_socket_close_zero_linger (router);
}

const int receivers[] = {ZLINK_CORE_SOCKET_ROUTER, ZLINK_CORE_SOCKET_DEALER};
// One part, the common multipart, as many parts as the buffer keeps inline, and
// more than that.
const size_t part_counts[] = {
  1, 2, zlink::socket_reqrep_internal::inline_request_reply_frame_capacity, 10};
}

void test_short_capacity_keeps_slots_and_record ()
{
    for (int receiver : receivers)
        for (size_t part_count : part_counts)
            run_short_capacity (receiver, part_count, part_count - 1);
}

void test_receive_into_uninitialized_slots ()
{
    for (int receiver : receivers)
        for (size_t part_count : part_counts)
            run_uninitialized_slots (receiver, part_count);
}

void test_metadata_behind_first_part_closes_the_connection ()
{
    for (int receiver : receivers)
        run_metadata_behind_first_part (receiver);
}

void test_spill_allocation_failure_drops_exactly_one_record ()
{
    for (int receiver : receivers)
        run_spill_allocation_failure (receiver);
}

void test_large_part_has_one_owner_after_receive ()
{
    for (int receiver : receivers)
        for (size_t part_count : part_counts) {
            run_large_part_single_owner (receiver, part_count, false);
            run_large_part_single_owner (receiver, part_count, true);
        }
}

void test_records_across_queue_chunks ()
{
    // Three-part records start at every position of a 256-element queue chunk,
    // so some of them continue in the next chunk. The queued backlog also makes
    // the reader count parts far from the end of its prefetched range.
    for (int receiver : receivers) {
        recv_record_peer_t peer (receiver);
        const size_t record_count = 3 * zlink::message_pipe_granularity;
        for (size_t i = 0; i < record_count; ++i)
            peer.send_text_record (std::to_string (i).c_str (), 3);
        marked_slots_t slots (3);
        for (size_t i = 0; i < record_count; ++i) {
            size_t count = 0;
            TEST_ASSERT_EQUAL_INT (
              ZLINK_RECV_OK, peer.receive (&slots.slots[0], 3, &count,
                                           ZLINK_RECV_FLAGS_DONTWAIT));
            assert_text_record (&slots.slots[0], count,
                                std::to_string (i).c_str (), 3);
            zlink_multipart_close (&slots.slots[0], count);
        }
        assert_no_record (&peer);
    }
}

void test_record_longer_than_queue_chunks ()
{
    const size_t part_count = 2 * zlink::message_pipe_granularity + 7;
    for (int receiver : receivers) {
        run_short_capacity (receiver, part_count, part_count - 1);
        run_uninitialized_slots (receiver, part_count);
    }
}

void test_incomplete_record_stays_invisible ()
{
    for (int receiver : receivers)
        run_incomplete_record_stays_invisible (receiver);
}

void test_record_completes_when_source_ends_inside_the_receive ()
{
    for (int receiver : receivers) {
        run_source_ends_inside_the_receive (receiver, 3);
        run_source_ends_inside_the_receive (receiver, 2);
    }
}

void test_receive_after_the_sender_end_was_acknowledged ()
{
    run_receive_after_acknowledged_end (false);
    run_receive_after_acknowledged_end (true);
}

// The same order through the public API, with the sender's close running on
// other threads. When its last command wins, the prefetched record is dropped
// with the pipe; otherwise it is received whole.
void test_polled_record_races_inproc_disconnect ()
{
    const char *const endpoint = "inproc://polled-disconnect";
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    const int timeout_ms = 5000;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (router, ZLINK_OPT_RCVTIMEO,
                                             &timeout_ms, sizeof (timeout_ms)));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router, endpoint));
    for (int round = 0; round < 200; ++round) {
        void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
        const std::string rid = "D" + std::to_string (round);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_routing_id (dealer, rid.data (), rid.size ()));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                               zlink_connect (dealer, endpoint));
        zlink_msg_t parts[2];
        init_text_part (&parts[0], recv_record_peer_t::part_text ("p", 0));
        init_text_part (&parts[1], recv_record_peer_t::part_text ("p", 1));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (dealer, parts, 2, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        int events = 0;
        size_t events_size = sizeof (events);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_get_option (router, ZLINK_OPT_EVENTS,
                                                 &events, &events_size));
        TEST_ASSERT_TRUE ((events & ZLINK_POLLIN) != 0);
        TEST_ASSERT_EQUAL_INT (0, zlink_disconnect (dealer, endpoint));

        const zlink_routing_id_t *source = NULL;
        zlink_reply_token_t token = 0;
        zlink_msg_t slots[2];
        size_t count = 0;
        const zlink_recv_result_t rc =
          zlink_router_recv (router, &source, &token, slots, 2, &count,
                             ZLINK_RECV_FLAGS_DONTWAIT);
        if (rc == ZLINK_RECV_OK) {
            assert_text_record (slots, count, "p", 2);
            zlink_multipart_close (slots, count);
        } else
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, rc);
        test_context_socket_close_zero_linger (dealer);
    }
    test_context_socket_close_zero_linger (router);
}

void test_mixed_sizes_keep_order_and_content ()
{
    const size_t record_count = 120;
    for (int receiver : receivers) {
        recv_record_peer_t peer (receiver);
        std::vector<zlink_msg_t> parts;
        for (size_t record = 0; record < record_count; ++record) {
            // Keep a few records queued, within the default queue limit.
            const size_t batch = 6;
            for (size_t i = 0; record % batch == 0 && i < batch; ++i) {
                TEST_ASSERT_TRUE (build_mixed_record (record + i, &parts));
                peer.send (&parts[0], parts.size ());
            }
            marked_slots_t slots (8);
            size_t count = 0;
            TEST_ASSERT_EQUAL_INT (
              ZLINK_RECV_OK, peer.receive (&slots.slots[0], 8, &count,
                                           ZLINK_RECV_FLAGS_DONTWAIT));
            assert_mixed_record (&slots.slots[0], count, record);
            zlink_multipart_close (&slots.slots[0], count);
        }
        assert_no_record (&peer);
    }
}

// Over TCP the parts of 1000 to 4000 bytes may share one read block of the
// decoder; larger ones, from half that block on, are allocated on their own.
void test_mixed_sizes_keep_order_and_content_over_tcp ()
{
    const size_t record_count = 120;
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    const int timeout_ms = 5000;
    void *const sockets[] = {router, dealer};
    for (void *socket : sockets) {
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK, zlink_set_option (socket, ZLINK_OPT_RCVTIMEO,
                                             &timeout_ms, sizeof (timeout_ms)));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK, zlink_set_option (socket, ZLINK_OPT_SNDTIMEO,
                                             &timeout_ms, sizeof (timeout_ms)));
    }
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (router, endpoint, sizeof (endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint));

    // The ROUTER echoes every record, so both sockets receive all of them.
    std::thread sending ([&] {
        std::vector<zlink_msg_t> parts;
        for (size_t record = 0; record < record_count; ++record) {
            if (!build_mixed_record (record, &parts)
                || zlink_send (dealer, &parts[0], parts.size (),
                               ZLINK_SEND_FLAGS_NONE, NULL, NULL)
                     != ZLINK_SUBMIT_OK)
                return;
        }
    });
    std::thread echoing ([&] {
        for (size_t record = 0; record < record_count; ++record) {
            const zlink_routing_id_t *source = NULL;
            zlink_reply_token_t token = 0;
            zlink_msg_t slots[8];
            size_t count = 0;
            if (zlink_router_recv (router, &source, &token, slots, 8, &count,
                                   ZLINK_RECV_FLAGS_NONE)
                != ZLINK_RECV_OK)
                return;
            const zlink_routing_id_t target = *source;
            if (zlink_send_rid (router, &target, slots, count,
                                ZLINK_SEND_FLAGS_NONE, NULL, NULL)
                != ZLINK_SUBMIT_OK)
                return;
        }
    });
    size_t received = 0;
    std::vector<std::vector<zlink_msg_t> > records (record_count);
    for (; received < record_count; ++received) {
        records[received].resize (8);
        size_t count = 0;
        if (zlink_recv (dealer, NULL, &records[received][0], 8, &count,
                        ZLINK_RECV_FLAGS_NONE)
            != ZLINK_RECV_OK)
            break;
        records[received].resize (count);
    }
    sending.join ();
    echoing.join ();
    TEST_ASSERT_EQUAL_UINT64 (record_count, received);
    for (size_t record = 0; record < record_count; ++record) {
        assert_mixed_record (&records[record][0], records[record].size (),
                             record);
        zlink_multipart_close (&records[record][0], records[record].size ());
    }
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

void test_blocked_sender_wakes_while_multipart_records_drain ()
{
    // Room for about two records, so the sender blocks again and again and only
    // the credit of a completely read record lets it go on.
    const size_t record_count = 3000;
    // static: MSVC does not take a captured constant as an array bound.
    static const size_t part_count = 5;
    const size_t part_size = 200;
    const uint64_t hwm = 3000;
    const int timeout_ms = 8000;
    void *receiver = test_context_socket (ZLINK_SOCKET_DEALER);
    void *sender = test_context_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (receiver, ZLINK_OPT_RCVHWM, &hwm,
                                             sizeof (hwm)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (sender, ZLINK_OPT_SNDHWM, &hwm,
                                             sizeof (hwm)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (sender, ZLINK_OPT_SNDTIMEO,
                                             &timeout_ms, sizeof (timeout_ms)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (receiver, ZLINK_OPT_RCVTIMEO,
                                             &timeout_ms, sizeof (timeout_ms)));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (receiver, "inproc://multipart-credit"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK, zlink_connect (sender, "inproc://multipart-credit"));

    // More than the queue holds is refused, so the limit is really in force.
    size_t queued = 0;
    for (;; ++queued) {
        zlink_msg_t parts[part_count];
        for (size_t i = 0; i < part_count; ++i)
            zlink_msg_init_size (&parts[i], part_size);
        if (zlink_send (sender, parts, part_count, ZLINK_SEND_FLAGS_DONTWAIT,
                        NULL, NULL)
            != ZLINK_SUBMIT_OK)
            break;
        TEST_ASSERT_TRUE (queued < 16);
    }
    TEST_ASSERT_TRUE (queued > 0);

    std::atomic<size_t> sent (0);
    std::thread sending ([&] {
        for (; sent.load () < record_count; ++sent) {
            zlink_msg_t parts[part_count];
            for (size_t i = 0; i < part_count; ++i)
                zlink_msg_init_size (&parts[i], part_size);
            if (zlink_send (sender, parts, part_count, ZLINK_SEND_FLAGS_NONE,
                            NULL, NULL)
                != ZLINK_SUBMIT_OK)
                break;
        }
    });
    size_t received = 0;
    for (; received < record_count + queued; ++received) {
        zlink_msg_t slots[part_count];
        size_t count = 0;
        if (zlink_recv (receiver, NULL, slots, part_count, &count,
                        ZLINK_RECV_FLAGS_NONE)
              != ZLINK_RECV_OK
            || count != part_count)
            break;
        zlink_multipart_close (slots, count);
    }
    sending.join ();
    TEST_ASSERT_EQUAL_UINT64 (record_count, sent.load ());
    TEST_ASSERT_EQUAL_UINT64 (record_count + queued, received);
    test_context_socket_close_zero_linger (sender);
    test_context_socket_close_zero_linger (receiver);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_short_capacity_keeps_slots_and_record);
    RUN_TEST (test_receive_into_uninitialized_slots);
    RUN_TEST (test_metadata_behind_first_part_closes_the_connection);
    RUN_TEST (test_spill_allocation_failure_drops_exactly_one_record);
    RUN_TEST (test_large_part_has_one_owner_after_receive);
    RUN_TEST (test_records_across_queue_chunks);
    RUN_TEST (test_record_longer_than_queue_chunks);
    RUN_TEST (test_incomplete_record_stays_invisible);
    RUN_TEST (test_record_completes_when_source_ends_inside_the_receive);
    RUN_TEST (test_receive_after_the_sender_end_was_acknowledged);
    RUN_TEST (test_first_part_without_its_pipe_is_dropped);
    RUN_TEST (test_polled_record_races_inproc_disconnect);
    RUN_TEST (test_mixed_sizes_keep_order_and_content);
    RUN_TEST (test_mixed_sizes_keep_order_and_content_over_tcp);
    RUN_TEST (test_blocked_sender_wakes_while_multipart_records_drain);
    return UNITY_END ();
}
