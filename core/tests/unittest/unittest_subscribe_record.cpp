/* SPDX-License-Identifier: MPL-2.0 */

// Whole-publication receive of SUB: one receive turn for the topic and every
// payload part, and what the caller's outputs hold on success and on failure.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include "contract_socket_pair_fixture.hpp"
#include "recv_record_peer_fixture.hpp"
#include "sockets/internal/fq.hpp"
#include "sockets/pubsub/xsub.hpp"

#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

namespace zlink
{
class session_termination_test_access_t
{
  public:
    static bool has_in (socket_base_t *sub_)
    {
        return static_cast<xsub_t *> (sub_)->xhas_in ();
    }
};
}

namespace
{
const unsigned char slot_marker = 0xa5;
const size_t topic_capacity = 32;

uint64_t turns_taken ()
{
    return zlink::socket_lifecycle_coordinator_t::
      test_current_thread_sync_acquisitions ();
}

// A SUB and the PUB it is attached to, without a transport.
struct publication_peer_t
{
    explicit publication_peer_t (uint64_t hwm_ = 0) :
        pub (test_context_socket (ZLINK_SOCKET_PUB)),
        sub (test_context_socket (ZLINK_SOCKET_SUB)),
        pair (pub, sub, 1, 1, true, hwm_)
    {
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_subscription (sub, ""));
        pair.pump ();
    }

    ~publication_peer_t ()
    {
        test_context_socket_close_zero_linger (sub);
        test_context_socket_close_zero_linger (pub);
    }

    void publish (const char *topic_, zlink_msg_t *parts_, size_t count_)
    {
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_publish (pub, topic_, parts_, count_, ZLINK_SEND_FLAGS_NONE));
        pair.pump ();
    }

    void publish_text (const char *topic_, const char *prefix_, size_t count_)
    {
        std::vector<zlink_msg_t> parts (count_);
        for (size_t i = 0; i < count_; ++i)
            init_text_part (&parts[i],
                            recv_record_peer_t::part_text (prefix_, i));
        publish (topic_, &parts[0], count_);
    }

    zlink::socket_base_t *receiver () { return pair.cores[1]; }

    void *const pub;
    void *const sub;
    contract_socket_pair_t pair;
};

// Outputs filled with marker bytes, so that any write into them shows.
struct marked_outputs_t
{
    explicit marked_outputs_t (size_t slot_count_) :
        slots (slot_count_), topic_len (untouched), count (untouched)
    {
        memset (&slots[0], slot_marker, slot_bytes ());
        memset (topic, slot_marker, sizeof (topic));
    }

    zlink_recv_result_t receive (void *sub_, size_t topic_capacity_,
                                 size_t parts_capacity_,
                                 zlink_recv_flags_t flags_)
    {
        return zlink_subscribe (sub_, NULL, topic, topic_capacity_, &topic_len,
                                &slots[0], parts_capacity_, &count, flags_);
    }

    void assert_slots_untouched () const
    {
        const unsigned char *const raw =
          reinterpret_cast<const unsigned char *> (&slots[0]);
        for (size_t i = 0; i < slot_bytes (); ++i)
            TEST_ASSERT_EQUAL_HEX8 (slot_marker, raw[i]);
    }

    void assert_topic_untouched () const
    {
        for (size_t i = 0; i < sizeof (topic); ++i)
            TEST_ASSERT_EQUAL_HEX8 (slot_marker,
                                    static_cast<unsigned char> (topic[i]));
    }

    void assert_nothing_received () const
    {
        assert_slots_untouched ();
        assert_topic_untouched ();
        TEST_ASSERT_EQUAL_UINT64 (untouched, topic_len);
        TEST_ASSERT_EQUAL_UINT64 (untouched, count);
    }

    void assert_publication (const char *topic_, const char *prefix_,
                             size_t expected_count_)
    {
        TEST_ASSERT_EQUAL_UINT64 (strlen (topic_), topic_len);
        TEST_ASSERT_EQUAL_MEMORY (topic_, topic, topic_len);
        assert_text_record (&slots[0], count, prefix_, expected_count_);
        zlink_multipart_close (&slots[0], count);
    }

    size_t slot_bytes () const { return slots.size () * sizeof (zlink_msg_t); }

    enum
    {
        untouched = 77
    };
    std::vector<zlink_msg_t> slots;
    char topic[topic_capacity];
    size_t topic_len;
    size_t count;
};

void assert_no_publication (publication_peer_t *peer_)
{
    marked_outputs_t none (1);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA,
                           none.receive (peer_->sub, topic_capacity, 1,
                                         ZLINK_RECV_FLAGS_DONTWAIT));
    none.assert_nothing_received ();
}

// The topic and all payload parts are taken in the receive turn that found the
// topic, whatever the number of parts.
void test_publication_takes_one_receive_turn ()
{
    const size_t part_counts[] = {1, 2, 5};
    for (size_t i = 0; i != sizeof (part_counts) / sizeof (part_counts[0]);
         ++i) {
        publication_peer_t peer;
        peer.publish_text ("topic", "whole", part_counts[i]);
        marked_outputs_t out (part_counts[i]);
        const uint64_t before = turns_taken ();
        const zlink_recv_result_t rc = out.receive (
          peer.sub, topic_capacity, part_counts[i], ZLINK_RECV_FLAGS_NONE);
        const uint64_t turns = turns_taken () - before;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
        TEST_ASSERT_EQUAL_UINT64 (1, turns);
        out.assert_publication ("topic", "whole", part_counts[i]);
        assert_no_publication (&peer);
    }
}

// Too few slots: nothing but the needed sizes is written, and the same
// publication comes back once the outputs are large enough.
void run_short_outputs (size_t part_count_, size_t topic_capacity_,
                        size_t parts_capacity_)
{
    publication_peer_t peer;
    peer.publish_text ("held-topic", "held", part_count_);
    peer.publish_text ("next-topic", "next", 1);

    marked_outputs_t out (part_count_);
    // Repeating the short call must not consume or change the publication.
    for (int attempt = 0; attempt < 2; ++attempt) {
        out.topic_len = marked_outputs_t::untouched;
        out.count = marked_outputs_t::untouched;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_BUFFER_TOO_SMALL,
                               out.receive (peer.sub, topic_capacity_,
                                            parts_capacity_,
                                            ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_INT (ENOBUFS, zlink_errno ());
        TEST_ASSERT_EQUAL_UINT64 (strlen ("held-topic"), out.topic_len);
        TEST_ASSERT_EQUAL_UINT64 (part_count_, out.count);
        out.assert_slots_untouched ();
        out.assert_topic_untouched ();
    }

    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           out.receive (peer.sub, topic_capacity, part_count_,
                                        ZLINK_RECV_FLAGS_NONE));
    out.assert_publication ("held-topic", "held", part_count_);

    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           out.receive (peer.sub, topic_capacity, part_count_,
                                        ZLINK_RECV_FLAGS_NONE));
    out.assert_publication ("next-topic", "next", 1);
    assert_no_publication (&peer);
}

void test_short_slots_keep_the_publication ()
{
    run_short_outputs (1, topic_capacity, 0);
    run_short_outputs (3, topic_capacity, 2);
    run_short_outputs (5, topic_capacity, 1);
}

void test_short_topic_buffer_keeps_the_publication ()
{
    run_short_outputs (1, 0, 1);
    run_short_outputs (3, strlen ("held-topic") - 1, 3);
}

void test_short_topic_buffer_and_slots_keep_the_publication ()
{
    run_short_outputs (3, 2, 1);
}

// A payload part that carries request/reply metadata makes the publication
// malformed: it is dropped whole and its connection ends, so that what the
// same peer queued behind it is not delivered either.
void run_malformed_publication (size_t part_count_, size_t bad_part_,
                                size_t parts_capacity_)
{
    publication_peer_t peer;
    std::vector<zlink_msg_t> parts (part_count_);
    for (size_t i = 0; i < part_count_; ++i)
        init_text_part (&parts[i], recv_record_peer_t::part_text ("bad", i));
    TEST_ASSERT_SUCCESS_ERRNO (
      reinterpret_cast<zlink::msg_t *> (&parts[bad_part_])
        ->set_request_reply_metadata (zlink::request_reply::request_type, 77));
    peer.publish ("topic", &parts[0], part_count_);
    peer.publish_text ("topic", "behind", 1);

    marked_outputs_t out (part_count_);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_INTERNAL_ERROR,
                           out.receive (peer.sub, topic_capacity,
                                        parts_capacity_,
                                        ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (EPROTO, zlink_errno ());
    out.assert_nothing_received ();

    peer.pair.pump ();
    assert_no_publication (&peer);
}

void test_malformed_publication_ends_its_connection ()
{
    run_malformed_publication (1, 0, 1);
    run_malformed_publication (3, 1, 3);
    run_malformed_publication (3, 2, 3);
    // Malformed wins over too few slots: the publication is not kept.
    run_malformed_publication (3, 2, 1);
}

// A readiness check takes the topic out of the queue. The receive that follows
// still delivers the whole publication, in one turn, and the next one after it.
void test_receive_after_readiness_check_took_the_topic ()
{
    publication_peer_t peer;
    peer.publish_text ("first-topic", "first", 3);
    peer.publish_text ("second-topic", "second", 2);
    TEST_ASSERT_TRUE (
      zlink::session_termination_test_access_t::has_in (peer.receiver ()));

    marked_outputs_t out (3);
    const uint64_t before = turns_taken ();
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           out.receive (peer.sub, topic_capacity, 3,
                                        ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_UINT64 (1, turns_taken () - before);
    out.assert_publication ("first-topic", "first", 3);

    TEST_ASSERT_TRUE (
      zlink::session_termination_test_access_t::has_in (peer.receiver ()));
    // Too few slots after a readiness check: kept, then delivered.
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_BUFFER_TOO_SMALL,
                           out.receive (peer.sub, topic_capacity, 1,
                                        ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_UINT64 (2, out.count);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           out.receive (peer.sub, topic_capacity, 3,
                                        ZLINK_RECV_FLAGS_DONTWAIT));
    out.assert_publication ("second-topic", "second", 2);
    assert_no_publication (&peer);
}

// A readiness check takes the topic, then the connection ends before the
// receive. Nothing of the publication is left to deliver: the receive reports
// no data, writes nothing and leaves no half publication behind.
void test_source_ends_after_readiness_check_took_the_topic ()
{
    publication_peer_t peer;
    peer.publish_text ("topic", "lost", 3);
    TEST_ASSERT_TRUE (
      zlink::session_termination_test_access_t::has_in (peer.receiver ()));
    peer.pair.application[1]->terminate (false);
    peer.pair.pump ();

    marked_outputs_t out (3);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA,
                           out.receive (peer.sub, topic_capacity, 3,
                                        ZLINK_RECV_FLAGS_DONTWAIT));
    out.assert_nothing_received ();
    assert_no_publication (&peer);
}

// The inbound byte ledger is returned for the topic and every payload part.
// The queue holds one publication but not two, so a part that was read without
// being returned to the ledger would leave no room after a few rounds.
void test_received_publication_returns_its_queue_room ()
{
    const size_t part_size = 200;
    const uint64_t hwm = 4 * sizeof (zlink_msg_t) + 2 * part_size + 64;
    publication_peer_t peer (hwm);
    for (int round = 0; round < 32; ++round) {
        zlink_msg_t parts[2];
        for (int i = 0; i < 2; ++i) {
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                                   zlink_msg_init_size (&parts[i], part_size));
            memset (zlink_msg_data (&parts[i]), 'a' + i, part_size);
        }
        peer.publish ("t", parts, 2);

        marked_outputs_t out (2);
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                               out.receive (peer.sub, topic_capacity, 2,
                                            ZLINK_RECV_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_UINT64 (2, out.count);
        for (int i = 0; i < 2; ++i) {
            TEST_ASSERT_EQUAL_UINT64 (part_size,
                                      zlink_msg_size (&out.slots[i]));
            TEST_ASSERT_EQUAL_HEX8 (
              'a' + i,
              *static_cast<const unsigned char *> (
                zlink_msg_data (&out.slots[i])));
        }
        zlink_multipart_close (&out.slots[0], out.count);
        peer.pair.pump ();
    }
    assert_no_publication (&peer);
}

struct receive_gate_t
{
    receive_gate_t () :
        reads (0),
        other_done (false),
        finished_inside (false),
        run_other (NULL),
        handle (NULL),
        close_rc (ZLINK_CLOSE_OK),
        other_out (NULL),
        other_rc (ZLINK_RECV_OK),
        other_errno (0)
    {
    }

    std::atomic<int> reads;
    std::thread other;
    std::atomic<bool> other_done;
    bool finished_inside;
    void (*run_other) (receive_gate_t *gate_);

    void *handle;
    zlink_close_result_t close_rc;
    marked_outputs_t *other_out;
    zlink_recv_result_t other_rc;
    int other_errno;
};

// Runs inside the receive call, in the turn that is about to read the topic.
// Lets another thread make its call on the same socket and waits until that
// call has returned. Asserts nothing, as a hook must not leave the receive it
// runs in.
bool run_other_inside_first_read (zlink::fq_t *, zlink::pipe_t *,
                                  void *userdata_)
{
    receive_gate_t *const gate = static_cast<receive_gate_t *> (userdata_);
    if (gate->reads.fetch_add (1) != 0)
        return true;
    gate->other = std::thread ([gate] {
        gate->run_other (gate);
        gate->other_done.store (true);
    });
    // The other call is refused, so it returns without waiting for this one.
    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now () + std::chrono::seconds (10);
    while (!gate->other_done.load ()
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    gate->finished_inside = gate->other_done.load ();
    return true;
}

void close_socket (receive_gate_t *gate_)
{
    gate_->close_rc = zlink_close (gate_->handle);
}

// Close is asked for while a receive holds the turn that took the topic. The
// receive keeps its admission for the whole publication, so close is refused
// as busy and the publication is delivered whole. Close succeeds afterwards.
void test_close_inside_the_receive_is_refused ()
{
    void *const ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *const pub = zlink_socket (ctx, ZLINK_SOCKET_PUB);
    void *const sub = zlink_socket (ctx, ZLINK_SOCKET_SUB);
    TEST_ASSERT_NOT_NULL (pub);
    TEST_ASSERT_NOT_NULL (sub);

    marked_outputs_t out (3);
    receive_gate_t gate;
    {
        contract_socket_pair_t pair (pub, sub);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_subscription (sub, ""));
        pair.pump ();
        std::vector<zlink_msg_t> parts (3);
        for (size_t i = 0; i < 3; ++i)
            init_text_part (&parts[i],
                            recv_record_peer_t::part_text ("whole", i));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_publish (pub, "topic", &parts[0], 3, ZLINK_SEND_FLAGS_NONE));
        pair.pump ();
    }

    gate.handle = sub;
    gate.run_other = &close_socket;
    zlink::fq_t::set_recv_test_hook (&run_other_inside_first_read, &gate);
    const zlink_recv_result_t rc =
      out.receive (sub, topic_capacity, 3, ZLINK_RECV_FLAGS_DONTWAIT);
    zlink::fq_t::set_recv_test_hook (NULL, NULL);
    if (gate.other.joinable ())
        gate.other.join ();

    const zlink_close_result_t sub_close_rc = zlink_close (sub);
    const zlink_close_result_t pub_close_rc = zlink_close (pub);
    const zlink_close_result_t ctx_close_rc = zlink_ctx_term (ctx);

    TEST_ASSERT_TRUE (gate.finished_inside);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_BUSY, gate.close_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
    // Only the topic goes through the scheduler; the payload parts follow it
    // out of the same pipe in the same turn.
    TEST_ASSERT_EQUAL_INT (1, gate.reads.load ());
    out.assert_publication ("topic", "whole", 3);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, sub_close_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, pub_close_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, ctx_close_rc);
}

void receive_on_other_thread (receive_gate_t *gate_)
{
    gate_->other_rc = gate_->other_out->receive (
      gate_->handle, topic_capacity, 3, ZLINK_RECV_FLAGS_DONTWAIT);
    gate_->other_errno = zlink_errno ();
}

// A second thread asks for a publication while the first one holds the topic
// of the publication in front. The second call is refused as busy and takes
// nothing; each publication is then delivered whole, in order.
void test_second_receiving_thread_is_refused_and_takes_nothing ()
{
    publication_peer_t peer;
    peer.publish_text ("first-topic", "first", 3);
    peer.publish_text ("second-topic", "second", 3);

    marked_outputs_t first (3);
    marked_outputs_t refused (3);
    receive_gate_t gate;
    gate.handle = peer.sub;
    gate.other_out = &refused;
    gate.run_other = &receive_on_other_thread;
    zlink::fq_t::set_recv_test_hook (&run_other_inside_first_read, &gate);
    const zlink_recv_result_t first_rc = first.receive (
      peer.sub, topic_capacity, 3, ZLINK_RECV_FLAGS_DONTWAIT);
    if (gate.other.joinable ())
        gate.other.join ();

    // The other thread asks again, now alone on the socket.
    marked_outputs_t second (3);
    zlink_recv_result_t second_rc = ZLINK_RECV_INTERNAL_ERROR;
    std::thread later ([&] {
        second_rc = second.receive (peer.sub, topic_capacity, 3,
                                    ZLINK_RECV_FLAGS_DONTWAIT);
    });
    later.join ();
    zlink::fq_t::set_recv_test_hook (NULL, NULL);

    TEST_ASSERT_TRUE (gate.finished_inside);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_BUSY, gate.other_rc);
    TEST_ASSERT_EQUAL_INT (EBUSY, gate.other_errno);
    refused.assert_nothing_received ();
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, first_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, second_rc);
    // One scheduler read for each topic.
    TEST_ASSERT_EQUAL_INT (2, gate.reads.load ());
    first.assert_publication ("first-topic", "first", 3);
    second.assert_publication ("second-topic", "second", 3);
    assert_no_publication (&peer);
}
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_publication_takes_one_receive_turn);
    RUN_TEST (test_short_slots_keep_the_publication);
    RUN_TEST (test_short_topic_buffer_keeps_the_publication);
    RUN_TEST (test_short_topic_buffer_and_slots_keep_the_publication);
    RUN_TEST (test_malformed_publication_ends_its_connection);
    RUN_TEST (test_receive_after_readiness_check_took_the_topic);
    RUN_TEST (test_source_ends_after_readiness_check_took_the_topic);
    RUN_TEST (test_received_publication_returns_its_queue_room);
    RUN_TEST (test_close_inside_the_receive_is_refused);
    RUN_TEST (test_second_receiving_thread_is_refused_and_takes_nothing);
    return UNITY_END ();
}
