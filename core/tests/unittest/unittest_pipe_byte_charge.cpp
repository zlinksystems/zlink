/* SPDX-License-Identifier: MPL-2.0 */

//  Byte-HWM contract tests for per-frame charge, low water marks and credit
//  wakeups. Arithmetic and pipe mailbox behavior are checked independently
//  of transport timing.

#include "../testutil_unity.hpp"

#include "core/msg.hpp"
#include "core/pipe.hpp"
#include "core/command.hpp"
#include "api/socket/socket_api_internal.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <vector>

void setUp ()
{
}

void tearDown ()
{
}

namespace
{
const uint64_t k_metadata_bytes = static_cast<uint64_t> (sizeof (zlink::msg_t));

uint64_t charge_of_sized_frame (size_t payload_bytes_)
{
    zlink::msg_t msg;
    TEST_ASSERT_EQUAL_INT (0, msg.init_size (payload_bytes_));
    const uint64_t charge = zlink::pipe_t::test_frame_accounted_bytes (&msg);
    TEST_ASSERT_EQUAL_INT (0, msg.close ());
    return charge;
}

/* ------------------------------------------------------------------ */
/*  §3.1 frame charge                                                 */
/* ------------------------------------------------------------------ */

//  normal frame charge = payload bytes + sizeof (msg_t), for every size
//  including an empty payload.
void test_normal_frame_charges_payload_plus_metadata ()
{
    const size_t sizes[] = {0, 1, 7, 100, 4096};
    for (size_t i = 0; i < sizeof (sizes) / sizeof (sizes[0]); ++i) {
        const uint64_t expected =
          static_cast<uint64_t> (sizes[i]) + k_metadata_bytes;
        TEST_ASSERT_EQUAL_UINT64 (expected, charge_of_sized_frame (sizes[i]));
    }
}

//  Delimiters add no payload: metadata only, whatever the frame would
//  otherwise have carried.
void test_delimiter_charges_metadata_only ()
{
    zlink::msg_t delimiter;
    TEST_ASSERT_EQUAL_INT (0, delimiter.init_delimiter ());
    TEST_ASSERT_TRUE (delimiter.is_delimiter ());
    TEST_ASSERT_EQUAL_UINT64 (
      k_metadata_bytes, zlink::pipe_t::test_frame_accounted_bytes (&delimiter));
    TEST_ASSERT_EQUAL_INT (0, delimiter.close ());
}

//  Routing ID and credential frames are ordinary charged frames: §3.1 keeps
//  their bytes in the accounting even though they are not application
//  messages.
void test_routing_id_and_credential_frames_charge_their_payload ()
{
    zlink::msg_t routing_id;
    TEST_ASSERT_EQUAL_INT (0, routing_id.init_size (5));
    routing_id.set_flags (zlink::msg_t::routing_id);
    TEST_ASSERT_EQUAL_UINT64 (
      5 + k_metadata_bytes,
      zlink::pipe_t::test_frame_accounted_bytes (&routing_id));
    TEST_ASSERT_EQUAL_INT (0, routing_id.close ());

    zlink::msg_t credential;
    TEST_ASSERT_EQUAL_INT (0, credential.init_size (9));
    credential.set_flags (zlink::msg_t::credential);
    TEST_ASSERT_EQUAL_UINT64 (
      9 + k_metadata_bytes,
      zlink::pipe_t::test_frame_accounted_bytes (&credential));
    TEST_ASSERT_EQUAL_INT (0, credential.close ());
}

/* ------------------------------------------------------------------ */
/*  §3.2 default LWM and hint                                         */
/* ------------------------------------------------------------------ */

//  default byte LWM = ceil (HWM / 2), so an odd HWM rounds up rather than
//  truncating.
void test_default_lwm_is_ceil_half_of_hwm ()
{
    TEST_ASSERT_EQUAL_UINT64 (0, zlink::pipe_t::test_compute_lwm (0));
    TEST_ASSERT_EQUAL_UINT64 (1, zlink::pipe_t::test_compute_lwm (1));
    TEST_ASSERT_EQUAL_UINT64 (1, zlink::pipe_t::test_compute_lwm (2));
    TEST_ASSERT_EQUAL_UINT64 (2, zlink::pipe_t::test_compute_lwm (3));
    TEST_ASSERT_EQUAL_UINT64 (3, zlink::pipe_t::test_compute_lwm (5));
    TEST_ASSERT_EQUAL_UINT64 (512, zlink::pipe_t::test_compute_lwm (1023));
    TEST_ASSERT_EQUAL_UINT64 (512, zlink::pipe_t::test_compute_lwm (1024));
    TEST_ASSERT_EQUAL_UINT64 (513, zlink::pipe_t::test_compute_lwm (1025));
}

//  A positive hint below the default becomes the actual LWM; a hint at or
//  above the default leaves the default in place, because the actual LWM is
//  the smaller of the two.
void test_positive_hint_below_default_is_used ()
{
    const uint64_t hwm = 1000;
    const uint64_t lwm = zlink::pipe_t::test_compute_lwm (hwm);
    TEST_ASSERT_EQUAL_UINT64 (500, lwm);

    TEST_ASSERT_EQUAL_UINT64 (
      64, zlink::pipe_t::test_apply_lwm_hint (hwm, lwm, 64));
    TEST_ASSERT_EQUAL_UINT64 (
      499, zlink::pipe_t::test_apply_lwm_hint (hwm, lwm, 499));
    //  Equal to the default: the default stands.
    TEST_ASSERT_EQUAL_UINT64 (
      500, zlink::pipe_t::test_apply_lwm_hint (hwm, lwm, 500));
    //  Above the default but below the HWM: still the default.
    TEST_ASSERT_EQUAL_UINT64 (
      500, zlink::pipe_t::test_apply_lwm_hint (hwm, lwm, 900));
}

//  A hint of zero means "no hint" and leaves the default untouched, and an
//  unlimited HWM has no LWM to constrain.
void test_absent_hint_and_unlimited_hwm_leave_the_default ()
{
    const uint64_t hwm = 1000;
    const uint64_t lwm = zlink::pipe_t::test_compute_lwm (hwm);
    TEST_ASSERT_EQUAL_UINT64 (lwm,
                              zlink::pipe_t::test_apply_lwm_hint (hwm, lwm, 0));
    TEST_ASSERT_EQUAL_UINT64 (0, zlink::pipe_t::test_apply_lwm_hint (0, 0, 64));
}

//  A hint at or above the HWM is clamped to HWM - 1, and the clamp never
//  produces a zero LWM: the floor is one byte.
void test_hint_at_or_above_hwm_clamps_and_keeps_a_floor_of_one ()
{
    //  HWM 4, default LWM 2. A hint of 4 or 9 clamps to 3, which is above the
    //  default, so the default still wins.
    TEST_ASSERT_EQUAL_UINT64 (
      2, zlink::pipe_t::test_apply_lwm_hint (4, 2, 4));
    TEST_ASSERT_EQUAL_UINT64 (
      2, zlink::pipe_t::test_apply_lwm_hint (4, 2, 9));

    //  HWM 2, default LWM 1: the clamp lands on 1 and the result is 1.
    TEST_ASSERT_EQUAL_UINT64 (
      1, zlink::pipe_t::test_apply_lwm_hint (2, 1, 2));

    //  HWM 1: the clamp would land on 0, so the floor of one byte applies.
    TEST_ASSERT_EQUAL_UINT64 (
      1, zlink::pipe_t::test_apply_lwm_hint (1, 1, 1));
    TEST_ASSERT_EQUAL_UINT64 (
      1, zlink::pipe_t::test_apply_lwm_hint (1, 1, 50));
}

struct credit_pipe_sink_t : zlink::i_pipe_events
{
    int writes = 0;
    int credit_recoveries = 0;
    int terminated = 0;
    void read_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void write_activated (zlink::pipe_t *pipe_) ZLINK_OVERRIDE
    {
        ++writes;
        // The socket owner consumes this marker to publish send recovery.
        if (pipe_->take_hwm_credit_recovery ())
            ++credit_recoveries;
    }
    void hiccuped (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void pipe_peer_terminated (zlink::pipe_t *, bool) ZLINK_OVERRIDE {}
    void pipe_terminated (zlink::pipe_t *) ZLINK_OVERRIDE { ++terminated; }
};

int drain_credit_commands (zlink::socket_base_t *socket_)
{
    int activations = 0;
    zlink::command_t command;
    while (socket_->get_mailbox ()->recv (&command, 0) == 0) {
        if (command.type == zlink::command_t::activate_write)
            ++activations;
        command.destination->process_command (command);
    }
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    return activations;
}

void test_dequeue_notifies_only_a_writer_waiting_for_credit ()
{
    setup_test_context ();
    void *writer = test_context_socket (ZLINK_SOCKET_PAIR);
    void *reader = test_context_socket (ZLINK_SOCKET_PAIR);
    zlink::socket_base_t *writer_core = as_socket_handle (writer).socket;
    zlink::socket_base_t *reader_core = as_socket_handle (reader).socket;
    // Distinct socket mailboxes make every credit command observable before
    // its owner processes it. No transport timing is involved.
    zlink::object_t *parents[] = {writer_core, reader_core};
    zlink::pipe_t *pipes[2];
    const uint64_t charge = sizeof (zlink::msg_t) + 64;
    const uint64_t hwms[] = {2 * charge, 2 * charge};
    const bool conflates[] = {false, false};
    zlink::pipepair_options_t pipe_options;
    pipe_options.session_pipe = true;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflates, pipe_options));
    credit_pipe_sink_t sink;
    pipes[0]->set_event_sink (&sink);
    pipes[1]->set_event_sink (&sink);

    const auto write_frame = [&] () {
        zlink::msg_t frame;
        TEST_ASSERT_SUCCESS_ERRNO (frame.init_size (64));
        TEST_ASSERT_TRUE (pipes[0]->write_and_flush (&frame));
        drain_credit_commands (reader_core);
    };
    const auto read_frame = [&] () {
        zlink::msg_t frame;
        TEST_ASSERT_SUCCESS_ERRNO (frame.init ());
        TEST_ASSERT_TRUE (pipes[1]->read (&frame));
        TEST_ASSERT_SUCCESS_ERRNO (frame.close ());
    };

    int active_writer_commands = 0;
    // Cross several LWM and cached-HWM boundaries without ever parking.
    for (int i = 0; i != 8; ++i) {
        write_frame ();
        read_frame ();
        active_writer_commands += drain_credit_commands (writer_core);
    }

    write_frame ();
    write_frame ();
    TEST_ASSERT_FALSE (pipes[0]->check_write ());
    read_frame ();
    const int waiting_writer_commands = drain_credit_commands (writer_core);
    const int resumed_writers = sink.writes;
    const int credit_recoveries = sink.credit_recoveries;
    TEST_ASSERT_TRUE (pipes[0]->check_write ());
    read_frame ();
    const int resumed_writer_commands = drain_credit_commands (writer_core);

    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    drain_credit_commands (reader_core);
    drain_credit_commands (writer_core);
    drain_credit_commands (reader_core);
    TEST_ASSERT_EQUAL_INT (2, sink.terminated);
    test_context_socket_close_zero_linger (reader);
    test_context_socket_close_zero_linger (writer);
    teardown_test_context ();

    TEST_ASSERT_EQUAL_INT (0, active_writer_commands);
    TEST_ASSERT_EQUAL_INT (1, waiting_writer_commands);
    TEST_ASSERT_EQUAL_INT (1, resumed_writers);
    TEST_ASSERT_EQUAL_INT (1, credit_recoveries);
    TEST_ASSERT_EQUAL_INT (0, resumed_writer_commands);
}

void test_conflate_decoder_replacement_releases_record_charge ()
{
    const zlink::physical_queue_class_t classes[] = {
      zlink::physical_queue_class_application,
      zlink::physical_queue_class_completion};
    for (size_t mode = 0; mode != 2; ++mode) {
        setup_test_context ();
        void *writer = test_context_socket (ZLINK_SOCKET_PAIR);
        void *reader = test_context_socket (ZLINK_SOCKET_PAIR);
        zlink::socket_base_t *writer_core = as_socket_handle (writer).socket;
        zlink::socket_base_t *reader_core = as_socket_handle (reader).socket;
        zlink::object_t *parents[] = {writer_core, reader_core};
        zlink::pipe_t *pipes[2];
        const uint64_t hwms[] = {0, 0};
        const bool conflates[] = {true, true};
        zlink::pipepair_options_t options;
        options.session_pipe = true;
        options.session_owner_index = 0;
        options.queue_class = classes[mode];
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink::pipepair (parents, pipes, hwms, conflates, options));
        credit_pipe_sink_t sink;
        pipes[0]->set_event_sink (&sink);
        pipes[1]->set_event_sink (&sink);

        const char frames[] = {'A', '1', 'B', '2', 'A', '3'};
        for (size_t i = 0; i != sizeof (frames); ++i) {
            zlink::msg_t msg;
            TEST_ASSERT_SUCCESS_ERRNO (msg.init_size (1));
            *static_cast<char *> (msg.data ()) = frames[i];
            if (i % 2 == 0)
                msg.set_flags (zlink::msg_t::more);
            zlink::decoder_frame_reservation_t storage;
            zlink::decoder_frame_reservation_t *reservation = NULL;
            TEST_ASSERT_SUCCESS_ERRNO (pipes[0]->reserve_inbound_decoder_frame (
              1, msg.flags (), &storage, &reservation));
            TEST_ASSERT_SUCCESS_ERRNO (
              pipes[0]->write_reserved_decoder_frame (&msg, &reservation));
            TEST_ASSERT_SUCCESS_ERRNO (msg.init ());
        }
        pipes[0]->flush ();
        drain_credit_commands (reader_core);
        TEST_ASSERT_EQUAL_UINT64 (2, pipes[0]->get_snd_pending_msgs ());
        TEST_ASSERT_EQUAL_UINT64 (4 * (k_metadata_bytes + 1),
                                  pipes[0]->get_snd_queue_accounted_bytes ());
        // A3 replaces the unread A1 and keeps its position.
        const char expected[] = {'A', '3', 'B', '2'};
        for (size_t i = 0; i != sizeof (expected); ++i) {
            zlink::msg_t msg;
            TEST_ASSERT_TRUE (pipes[1]->read (&msg));
            TEST_ASSERT_EQUAL_INT (expected[i],
                                    *static_cast<char *> (msg.data ()));
            TEST_ASSERT_SUCCESS_ERRNO (msg.close ());
        }
        // An unlimited, active writer receives no credit wakeup. Its cached
        // peer count is intentionally stale; inspect the published ledgers
        // and the receiver's pending snapshot after the completed reads.
        TEST_ASSERT_EQUAL_UINT64 (2, pipes[0]->get_msgs_written ());
        TEST_ASSERT_EQUAL_UINT64 (2, pipes[1]->get_msgs_read ());
        TEST_ASSERT_EQUAL_UINT64 (0, pipes[1]->get_rcv_pending_msgs_approx ());
        TEST_ASSERT_EQUAL_UINT64 (0,
                                  pipes[0]->get_snd_queue_accounted_bytes ());
        pipes[0]->terminate (false);
        pipes[1]->terminate (false);
        drain_credit_commands (reader_core);
        drain_credit_commands (writer_core);
        drain_credit_commands (reader_core);
        TEST_ASSERT_EQUAL_INT (2, sink.terminated);
        test_context_socket_close_zero_linger (reader);
        test_context_socket_close_zero_linger (writer);
        teardown_test_context ();
    }
}

}

namespace
{
void write_conflate_decoder_frame (zlink::pipe_t *pipe_, char value_,
                                   bool more_)
{
    zlink::msg_t msg;
    TEST_ASSERT_SUCCESS_ERRNO (msg.init_size (1));
    *static_cast<char *> (msg.data ()) = value_;
    if (more_)
        msg.set_flags (zlink::msg_t::more);
    zlink::decoder_frame_reservation_t storage;
    zlink::decoder_frame_reservation_t *reservation = NULL;
    TEST_ASSERT_SUCCESS_ERRNO (pipe_->reserve_inbound_decoder_frame (
      1, msg.flags (), &storage, &reservation));
    TEST_ASSERT_SUCCESS_ERRNO (
      pipe_->write_reserved_decoder_frame (&msg, &reservation));
    TEST_ASSERT_SUCCESS_ERRNO (msg.init ());
}

//  Publishes A2 while the reader holds A1 inside record admission, then
//  rejects A1, so A1 is superseded without having been replaced.
int publish_replacement_and_reject (zlink::pipe_t *, const zlink::msg_t &,
                                    void *userdata_)
{
    zlink::pipe_t *const writer = static_cast<zlink::pipe_t *> (userdata_);
    write_conflate_decoder_frame (writer, 'A', true);
    write_conflate_decoder_frame (writer, '2', false);
    errno = EAGAIN;
    return -1;
}
}

//  The superseded record's charge is returned by whichever frame the writer
//  publishes next, including a delimiter, and it leaves the written ledger.
void test_conflate_superseded_record_leaves_ledger_on_control_write ()
{
    setup_test_context ();
    void *writer = test_context_socket (ZLINK_SOCKET_PAIR);
    void *reader = test_context_socket (ZLINK_SOCKET_PAIR);
    zlink::socket_base_t *writer_core = as_socket_handle (writer).socket;
    zlink::socket_base_t *reader_core = as_socket_handle (reader).socket;
    zlink::object_t *parents[] = {writer_core, reader_core};
    zlink::pipe_t *pipes[2];
    const uint64_t hwms[] = {0, 0};
    const bool conflates[] = {true, true};
    zlink::pipepair_options_t options;
    options.session_pipe = true;
    options.session_owner_index = 0;
    options.queue_class = zlink::physical_queue_class_application;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflates, options));
    credit_pipe_sink_t sink;
    pipes[0]->set_event_sink (&sink);
    pipes[1]->set_event_sink (&sink);

    write_conflate_decoder_frame (pipes[0], 'A', true);
    write_conflate_decoder_frame (pipes[0], '1', false);
    write_conflate_decoder_frame (pipes[0], 'B', true);
    write_conflate_decoder_frame (pipes[0], '1', false);
    pipes[0]->flush ();
    drain_credit_commands (reader_core);

    zlink::msg_t msg;
    TEST_ASSERT_SUCCESS_ERRNO (msg.init ());
    bool admission_failed = false;
    bool admission_consumed = false;
    TEST_ASSERT_FALSE (pipes[1]->read_with_record_admission (
      &msg, &publish_replacement_and_reject, pipes[0], &admission_failed,
      &admission_consumed));
    TEST_ASSERT_TRUE (admission_failed);
    TEST_ASSERT_FALSE (admission_consumed);
    // A1 waits for the writer's next frame to return its charge.
    TEST_ASSERT_EQUAL_UINT64 (3, pipes[0]->get_snd_pending_msgs ());

    pipes[0]->terminate (false);
    const uint64_t record_bytes = 2 * (k_metadata_bytes + 1);
    TEST_ASSERT_EQUAL_UINT64 (2, pipes[0]->get_snd_pending_msgs ());
    TEST_ASSERT_EQUAL_UINT64 (2 * record_bytes,
                              pipes[0]->get_snd_pending_bytes ());
    TEST_ASSERT_EQUAL_UINT64 (2 * record_bytes,
                              pipes[0]->get_snd_queue_accounted_bytes ());
    TEST_ASSERT_SUCCESS_ERRNO (msg.close ());

    pipes[1]->terminate (false);
    drain_credit_commands (reader_core);
    drain_credit_commands (writer_core);
    drain_credit_commands (reader_core);
    TEST_ASSERT_EQUAL_INT (2, sink.terminated);
    test_context_socket_close_zero_linger (reader);
    test_context_socket_close_zero_linger (writer);
    teardown_test_context ();
}

//  One decoder step: admits one frame and, when admitted, queues it.
bool decode_frame (zlink::pipe_t *pipe_, size_t payload_bytes_, bool more_)
{
    const unsigned char flags = more_ ? zlink::msg_t::more : 0;
    zlink::decoder_frame_reservation_t storage;
    zlink::decoder_frame_reservation_t *reservation = NULL;
    if (pipe_->reserve_inbound_decoder_frame (payload_bytes_, flags, &storage,
                                              &reservation)
        != 0) {
        TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
        TEST_ASSERT_NULL (reservation);
        return false;
    }
    zlink::msg_t msg;
    TEST_ASSERT_SUCCESS_ERRNO (msg.init_size (payload_bytes_));
    msg.set_flags (flags);
    TEST_ASSERT_SUCCESS_ERRNO (
      pipe_->write_reserved_decoder_frame (&msg, &reservation));
    TEST_ASSERT_SUCCESS_ERRNO (msg.init ());
    pipe_->flush ();
    return true;
}

void read_frame_of_size (zlink::pipe_t *pipe_, size_t payload_bytes_, bool more_)
{
    zlink::msg_t msg;
    TEST_ASSERT_SUCCESS_ERRNO (msg.init ());
    TEST_ASSERT_TRUE (pipe_->read (&msg));
    TEST_ASSERT_EQUAL_UINT64 (payload_bytes_, msg.size ());
    TEST_ASSERT_EQUAL_INT (more_, (msg.flags () & zlink::msg_t::more) != 0);
    TEST_ASSERT_SUCCESS_ERRNO (msg.close ());
}

//  The writer and reader ends of one session pipe, driven without a transport.
//  Distinct socket mailboxes keep every wake command observable.
class decoder_pipe_t
{
  public:
    explicit decoder_pipe_t (uint64_t hwm_)
    {
        setup_test_context ();
        writer_socket = test_context_socket (ZLINK_SOCKET_PAIR);
        reader_socket = test_context_socket (ZLINK_SOCKET_PAIR);
        writer_core = as_socket_handle (writer_socket).socket;
        reader_core = as_socket_handle (reader_socket).socket;
        zlink::object_t *parents[] = {writer_core, reader_core};
        const uint64_t hwms[] = {hwm_, hwm_};
        const bool conflates[] = {false, false};
        zlink::pipepair_options_t options;
        options.session_pipe = true;
        options.session_owner_index = 0;
        zlink::pipe_t *pipes[2];
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink::pipepair (parents, pipes, hwms, conflates, options));
        writer = pipes[0];
        reader = pipes[1];
        writer->set_event_sink (&sink);
        reader->set_event_sink (&sink);
    }

    void close ()
    {
        writer->terminate (false);
        reader->terminate (false);
        drain_credit_commands (reader_core);
        drain_credit_commands (writer_core);
        drain_credit_commands (reader_core);
        TEST_ASSERT_EQUAL_INT (2, sink.terminated);
        test_context_socket_close_zero_linger (reader_socket);
        test_context_socket_close_zero_linger (writer_socket);
        teardown_test_context ();
    }

    //  Processes the writer's mailbox and expects one wake of the decoder.
    void expect_one_wake ()
    {
        const int writes_before = sink.writes;
        TEST_ASSERT_EQUAL_INT (1, drain_credit_commands (writer_core));
        TEST_ASSERT_EQUAL_INT (writes_before + 1, sink.writes);
    }

    void change_hwm (uint64_t hwm_)
    {
        writer->set_hwms (0, hwm_);
        drain_credit_commands (writer_core);
    }

    zlink::pipe_t *writer;
    zlink::pipe_t *reader;
    zlink::socket_base_t *writer_core;
    zlink::socket_base_t *reader_core;
    void *writer_socket;
    void *reader_socket;
    credit_pipe_sink_t sink;
};

const uint64_t k_small_charge = k_metadata_bytes + 1;

//  Reading each earlier message wakes the decoder. The last frame still waits
//  after the first one and enters after the second.
void test_decoder_last_frame_waits_until_every_earlier_message_is_read ()
{
    const uint64_t hwm = 8 * k_small_charge;
    const size_t half_hwm_payload = static_cast<size_t> (hwm / 2 - k_metadata_bytes);
    const size_t large = static_cast<size_t> (2 * hwm);
    decoder_pipe_t pipe (hwm);
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, half_hwm_payload, false));
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, 1, false));
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, 1, true));
    TEST_ASSERT_FALSE (decode_frame (pipe.writer, large, false));

    read_frame_of_size (pipe.reader, half_hwm_payload, false);
    pipe.expect_one_wake ();
    TEST_ASSERT_FALSE (decode_frame (pipe.writer, large, false));
    TEST_ASSERT_EQUAL_UINT64 (2 * k_small_charge,
                              pipe.writer->get_snd_queue_accounted_bytes ());

    read_frame_of_size (pipe.reader, 1, false);
    pipe.expect_one_wake ();
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, large, false));
    TEST_ASSERT_EQUAL_UINT64 (1, pipe.writer->get_oversize_message_admission_count ());
    read_frame_of_size (pipe.reader, 1, true);
    read_frame_of_size (pipe.reader, large, false);
    pipe.close ();
}

//  The first frame nearly fills the HWM and a small last frame crosses it.
void test_decoder_small_last_frame_crosses_hwm_behind_large_first_frame ()
{
    const uint64_t hwm = 8 * k_small_charge;
    const size_t head = static_cast<size_t> (hwm - k_small_charge - k_metadata_bytes);
    decoder_pipe_t pipe (hwm);
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, 1, false));
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, head, true));
    TEST_ASSERT_FALSE (decode_frame (pipe.writer, 2, false));
    TEST_ASSERT_EQUAL_UINT64 (hwm, pipe.writer->get_snd_queue_accounted_bytes ());

    read_frame_of_size (pipe.reader, 1, false);
    pipe.expect_one_wake ();
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, 2, false));
    TEST_ASSERT_EQUAL_UINT64 (1, pipe.writer->get_oversize_message_admission_count ());
    read_frame_of_size (pipe.reader, head, true);
    read_frame_of_size (pipe.reader, 2, false);
    pipe.close ();
}

//  A waiting last frame is judged by the HWM and the queue of that moment.
void test_decoder_last_frame_follows_hwm_changes_while_waiting ()
{
    const uint64_t hwm = 4 * k_small_charge;
    const size_t large = static_cast<size_t> (2 * hwm);
    const uint64_t record_charge = k_small_charge + large + k_metadata_bytes;
    decoder_pipe_t pipe (hwm);
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, 1, false));
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, 1, true));
    TEST_ASSERT_FALSE (decode_frame (pipe.writer, large, false));
    //  Below the bytes already held, then higher but still too small.
    pipe.change_hwm (1);
    TEST_ASSERT_FALSE (decode_frame (pipe.writer, large, false));
    pipe.change_hwm (k_small_charge + record_charge - 1);
    TEST_ASSERT_FALSE (decode_frame (pipe.writer, large, false));
    pipe.change_hwm (1);
    TEST_ASSERT_FALSE (decode_frame (pipe.writer, large, false));

    read_frame_of_size (pipe.reader, 1, false);
    pipe.expect_one_wake ();
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, large, false));
    read_frame_of_size (pipe.reader, 1, true);
    read_frame_of_size (pipe.reader, large, false);
    drain_credit_commands (pipe.writer_core);

    //  An HWM that fits both messages lets the frame in without a read.
    pipe.change_hwm (hwm);
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, 1, false));
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, 1, true));
    TEST_ASSERT_FALSE (decode_frame (pipe.writer, large, false));
    pipe.writer->set_hwms (0, k_small_charge + record_charge);
    pipe.expect_one_wake ();
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, large, false));
    TEST_ASSERT_EQUAL_UINT64 (1, pipe.writer->get_oversize_message_admission_count ());
    read_frame_of_size (pipe.reader, 1, false);
    read_frame_of_size (pipe.reader, 1, true);
    read_frame_of_size (pipe.reader, large, false);
    pipe.close ();
}

//  Only one record at a time crosses the HWM: the messages behind it wait
//  until it is read.
void test_decoder_admits_one_record_over_hwm_at_a_time ()
{
    const uint64_t hwm = 4 * k_small_charge;
    const size_t large = static_cast<size_t> (2 * hwm);
    const uint64_t record_charge = k_small_charge + large + k_metadata_bytes;
    decoder_pipe_t pipe (hwm);
    for (uint64_t admitted = 1; admitted != 4; ++admitted) {
        TEST_ASSERT_TRUE (decode_frame (pipe.writer, 1, true));
        TEST_ASSERT_TRUE (decode_frame (pipe.writer, large, false));
        TEST_ASSERT_EQUAL_UINT64 (admitted,
                                  pipe.writer->get_oversize_message_admission_count ());
        //  Neither a one-part message nor the first part of another record.
        TEST_ASSERT_FALSE (decode_frame (pipe.writer, 1, false));
        TEST_ASSERT_FALSE (decode_frame (pipe.writer, large, false));
        TEST_ASSERT_FALSE (decode_frame (pipe.writer, 1, true));
        TEST_ASSERT_EQUAL_UINT64 (record_charge,
                                  pipe.writer->get_snd_queue_accounted_bytes ());
        read_frame_of_size (pipe.reader, 1, true);
        read_frame_of_size (pipe.reader, large, false);
        pipe.expect_one_wake ();
    }
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, large, false));
    TEST_ASSERT_FALSE (decode_frame (pipe.writer, 1, false));
    read_frame_of_size (pipe.reader, large, false);
    TEST_ASSERT_TRUE (decode_frame (pipe.writer, 1, false));
    read_frame_of_size (pipe.reader, 1, false);
    TEST_ASSERT_EQUAL_UINT64 (0, pipe.writer->get_snd_queue_accounted_bytes ());
    pipe.close ();
}


struct routing_id_read_gate_t
{
    std::mutex sync;
    std::condition_variable cv;
    std::thread::id owner_thread;
    std::thread::id connect_thread;
    bool gated_once;
    zlink::pipe_t *gated_pipe;
    bool entered;
    bool allow_read;
    bool completed;
    bool timed_out;
    std::atomic<int> activate_write_count;

    routing_id_read_gate_t () :
        owner_thread (std::this_thread::get_id ()),
        gated_once (false),
        gated_pipe (NULL),
        entered (false),
        allow_read (false),
        completed (false),
        timed_out (false),
        activate_write_count (0)
    {
    }

    void reset ()
    {
        std::lock_guard<std::mutex> lock (sync);
        connect_thread = std::thread::id ();
        gated_once = false;
        gated_pipe = NULL;
        entered = false;
        allow_read = false;
        completed = false;
        timed_out = false;
        activate_write_count.store (0, std::memory_order_release);
    }

    static void on_routing_id_read (zlink::pipe_t *pipe_,
                                    bool before_account_,
                                    void *userdata_)
    {
        routing_id_read_gate_t *const gate =
          static_cast<routing_id_read_gate_t *> (userdata_);
        std::unique_lock<std::mutex> lock (gate->sync);
        const std::thread::id self = std::this_thread::get_id ();
        if (self == gate->owner_thread || self == gate->connect_thread)
            return;
        if (before_account_) {
            if (gate->gated_once)
                return;
            gate->gated_once = true;
            gate->gated_pipe = pipe_;
            gate->entered = true;
            gate->cv.notify_all ();
            const bool allowed = gate->cv.wait_for (
              lock, std::chrono::seconds (30),
              [gate] () { return gate->allow_read; });
            if (!allowed)
                gate->timed_out = true;
        } else if (pipe_ == gate->gated_pipe) {
            gate->completed = true;
            gate->cv.notify_all ();
        }
    }

    static void on_decoder_credit (zlink::pipe_t *,
                                   zlink::pipe_decoder_credit_test_point_t point_,
                                   void *userdata_)
    {
        if (point_ == zlink::pipe_decoder_before_activate_write) {
            routing_id_read_gate_t *const gate =
              static_cast<routing_id_read_gate_t *> (userdata_);
            gate->activate_write_count.fetch_add (1, std::memory_order_acq_rel);
        }
    }
};

void test_inproc_dealer_router_first_oversize_send_before_routing_id_read ()
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    const uint64_t hwm = 1;
    const int linger = 0;
    const int rcvtimeo = 2000;

    void *router = NULL;
    void *dealer = NULL;
    routing_id_read_gate_t gate;
    std::thread connect_thread;

    auto release_hooks = [&] () {
        {
            std::lock_guard<std::mutex> lock (gate.sync);
            gate.allow_read = true;
            gate.cv.notify_all ();
        }
        zlink::test_set_pipe_routing_id_read_hook (NULL, NULL);
        zlink::test_set_pipe_decoder_credit_hook (NULL, NULL);
    };
    auto require_with_hook_cleanup = [&] (bool condition_,
                                          const char *message_) {
        if (condition_)
            return;
        release_hooks ();
        if (connect_thread.joinable ())
            connect_thread.join ();
        if (dealer) {
            zlink_close (dealer);
            dealer = NULL;
        }
        if (router) {
            zlink_close (router);
            router = NULL;
        }
        if (ctx) {
            zlink_ctx_term (ctx);
            ctx = NULL;
        }
        TEST_FAIL_MESSAGE (message_);
    };
    auto require_routing_id_still_gated = [&] (const char *message_) {
        bool completed = false;
        bool timed_out = false;
        {
            std::lock_guard<std::mutex> lock (gate.sync);
            completed = gate.completed;
            timed_out = gate.timed_out;
        }
        require_with_hook_cleanup (!completed && !timed_out, message_);
    };

    bool paused_after_connect = false;
    for (int attempt = 0; attempt < 16 && !paused_after_connect; ++attempt) {
        gate.reset ();
        router = zlink_socket (ctx, ZLINK_SOCKET_ROUTER);
        dealer = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
        require_with_hook_cleanup (router != NULL,
                                   "router socket creation failed");
        require_with_hook_cleanup (dealer != NULL,
                                   "dealer socket creation failed");
        require_with_hook_cleanup (
          zlink_set_option (router, ZLINK_OPT_RCVHWM, &hwm, sizeof (hwm))
            == ZLINK_CONFIG_OK,
          "router RCVHWM failed");
        require_with_hook_cleanup (
          zlink_set_option (router, ZLINK_OPT_LINGER, &linger, sizeof (linger))
            == ZLINK_CONFIG_OK,
          "router LINGER failed");
        require_with_hook_cleanup (
          zlink_set_option (router, ZLINK_OPT_RCVTIMEO, &rcvtimeo,
                            sizeof (rcvtimeo))
            == ZLINK_CONFIG_OK,
          "router RCVTIMEO failed");
        require_with_hook_cleanup (
          zlink_set_option (dealer, ZLINK_OPT_SNDHWM, &hwm, sizeof (hwm))
            == ZLINK_CONFIG_OK,
          "dealer SNDHWM failed");
        require_with_hook_cleanup (
          zlink_set_option (dealer, ZLINK_OPT_LINGER, &linger, sizeof (linger))
            == ZLINK_CONFIG_OK,
          "dealer LINGER failed");
        require_with_hook_cleanup (
          zlink_set_routing_id (dealer, "dealer-zl505", 12) == ZLINK_CONFIG_OK,
          "dealer routing_id failed");

        char endpoint[64];
        snprintf (endpoint, sizeof (endpoint),
                  "inproc://zl505-first-oversize-send-%d", attempt);
        require_with_hook_cleanup (
          zlink_bind (router, endpoint) == ZLINK_BIND_OK,
          "zlink_bind failed");

        zlink::test_set_pipe_routing_id_read_hook (
          &routing_id_read_gate_t::on_routing_id_read, &gate);
        zlink::test_set_pipe_decoder_credit_hook (
          &routing_id_read_gate_t::on_decoder_credit, &gate);

        zlink_connect_result_t connect_rc = ZLINK_CONNECT_INVALID_ARGUMENT;
        bool connect_done = false;
        connect_thread = std::thread ([&] () {
            {
                std::lock_guard<std::mutex> lock (gate.sync);
                gate.connect_thread = std::this_thread::get_id ();
            }
            const zlink_connect_result_t rc = zlink_connect (dealer, endpoint);
            {
                std::lock_guard<std::mutex> lock (gate.sync);
                connect_rc = rc;
                connect_done = true;
                gate.cv.notify_all ();
            }
        });

        // Wait for router async bind/identify_peer to pause right before
        // accounting the internal routing_id preamble.
        bool entered = false;
        {
            std::unique_lock<std::mutex> lock (gate.sync);
            entered = gate.cv.wait_for (
              lock, std::chrono::seconds (10),
              [&gate] () { return gate.entered; });
        }
        require_with_hook_cleanup (
          entered, "timed out waiting for routing_id read gate entry");

        // On inproc, router xattach_pipe holds pipe->transport_sync() around
        // identify_peer. If router won that lock before dealer's zlink_connect
        // finished apply_recorded_peer_weight(), zlink_connect waits on it.
        // Release and retry with a fresh pair so zlink_connect completes while
        // router is paused before reading routing_id.
        bool connected_while_gated = false;
        {
            std::unique_lock<std::mutex> lock (gate.sync);
            connected_while_gated = gate.cv.wait_for (
              lock, std::chrono::milliseconds (50),
              [&connect_done] () { return connect_done; });
        }
        if (connected_while_gated) {
            connect_thread.join ();
            require_with_hook_cleanup (
              connect_rc == ZLINK_CONNECT_OK, "zlink_connect failed");
            paused_after_connect = true;
            break;
        }

        release_hooks ();
        connect_thread.join ();
        require_with_hook_cleanup (
          zlink_close (dealer) == ZLINK_CLOSE_OK, "dealer close failed");
        dealer = NULL;
        require_with_hook_cleanup (
          zlink_close (router) == ZLINK_CLOSE_OK, "router close failed");
        router = NULL;
    }
    require_with_hook_cleanup (
      paused_after_connect,
      "failed to pause router routing_id read after dealer zlink_connect");

    const size_t payload_size = 64 * 1024;
    std::vector<unsigned char> payload (payload_size, 0x5Au);

    auto try_send_64k = [&] (zlink_completion_id_t *id_out_) {
        zlink_msg_t msg;
        require_with_hook_cleanup (
          zlink_msg_init_size (&msg, payload_size) == ZLINK_CONFIG_OK,
          "zlink_msg_init_size failed");
        memcpy (zlink_msg_data (&msg), payload.data (), payload_size);
        const zlink_submit_result_t rc = zlink_send (
          dealer, &msg, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, id_out_);
        require_with_hook_cleanup (zlink_msg_close (&msg) == ZLINK_CONFIG_OK,
                                   "zlink_msg_close failed");
        return rc;
    };

    // 1. First 64KiB send must succeed immediately even while routing_id is
    //    not yet consumed by router.
    zlink_completion_id_t comp_id = 0;
    require_with_hook_cleanup (
      try_send_64k (&comp_id) == ZLINK_SUBMIT_OK,
      "first 64KiB send was rejected while routing_id was unread");
    require_routing_id_still_gated (
      "routing_id read finished or timed out before first send assertion");

    // 2. Second 64KiB send must be rejected (pipe holds first oversize app msg).
    zlink_completion_id_t second_id = 0;
    require_with_hook_cleanup (
      try_send_64k (&second_id) == ZLINK_SUBMIT_BACKPRESSURED,
      "second 64KiB send was not backpressured");
    require_with_hook_cleanup (zlink_errno () == EAGAIN,
                               "second 64KiB send did not set EAGAIN");
    require_with_hook_cleanup (second_id != 0,
                               "second 64KiB send did not return completion id");
    require_routing_id_still_gated (
      "routing_id read finished or timed out before second send assertion");

    // 3. Allow router to consume ONLY the internal routing_id frame (no app recv).
    {
        bool completed = false;
        bool timed_out = false;
        {
            std::unique_lock<std::mutex> lock (gate.sync);
            gate.allow_read = true;
            gate.cv.notify_all ();
            completed = gate.cv.wait_for (
              lock, std::chrono::seconds (10),
              [&gate] () { return gate.completed; });
            timed_out = gate.timed_out;
        }
        require_with_hook_cleanup (
          completed, "timed out waiting for routing_id read completion");
        require_with_hook_cleanup (
          !timed_out, "routing_id read gate timed out before allow_read");
    }

    // Reading only the internal routing_id must NOT trigger activate_write or
    // reopen sending.
    require_with_hook_cleanup (
      gate.activate_write_count.load (std::memory_order_acquire) == 0,
      "routing_id read unexpectedly triggered activate_write");
    zlink_completion_id_t third_id = 0;
    require_with_hook_cleanup (
      try_send_64k (&third_id) == ZLINK_SUBMIT_BACKPRESSURED,
      "third 64KiB send was not backpressured after routing_id read");
    require_with_hook_cleanup (zlink_errno () == EAGAIN,
                               "third 64KiB send did not set EAGAIN");

    release_hooks ();

    // 4. After router receives the first app message, sending reopens.
    zlink_msg_t recv_msg;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&recv_msg));
    const zlink_routing_id_t *rid = NULL;
    zlink_reply_token_t token = 0;
    size_t more = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &rid, &token, &recv_msg, 1, &more,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_NOT_NULL (rid);
    TEST_ASSERT_EQUAL_UINT64 (12, rid->size);
    TEST_ASSERT_EQUAL_MEMORY ("dealer-zl505", rid->data, 12);
    TEST_ASSERT_EQUAL_UINT64 (payload_size, zlink_msg_size (&recv_msg));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&recv_msg));

    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, dealer, NULL, ZLINK_POLLCOMPLETION));
    zlink_poller_event_t ev = {};
    TEST_ASSERT_EQUAL_INT (1, zlink_poller_wait (poller, &ev, 1, 2000, NULL));
    zlink_completion_t completion = {};
    completion.struct_size = sizeof (completion);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (dealer, &completion, ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, completion.kind);
    zlink_completion_close (&completion);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_poller_destroy (&poller));

    zlink_completion_id_t reopened_id = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, try_send_64k (&reopened_id));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&recv_msg));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &rid, &token, &recv_msg, 1, &more,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT64 (payload_size, zlink_msg_size (&recv_msg));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&recv_msg));

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (dealer));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (router));

    // 5. After closing the connection, snapshot accounted bytes return to 0.
    zlink_auto_hwm_budget_snapshot_t snap = {};
    snap.abi_version = ZLINK_AUTO_HWM_BUDGET_SNAPSHOT_ABI_V1;
    snap.struct_size = sizeof (snap);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_ctx_get_auto_hwm_budget_snapshot (ctx, &snap));
    TEST_ASSERT_EQUAL_UINT64 (0, snap.current_accounted_bytes);
    TEST_ASSERT_EQUAL_UINT64 (0, snap.provisional_accounted_bytes);

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}

int main ()
{
    UNITY_BEGIN ();
    RUN_TEST (test_normal_frame_charges_payload_plus_metadata);
    RUN_TEST (test_delimiter_charges_metadata_only);
    RUN_TEST (test_routing_id_and_credential_frames_charge_their_payload);
    RUN_TEST (test_default_lwm_is_ceil_half_of_hwm);
    RUN_TEST (test_positive_hint_below_default_is_used);
    RUN_TEST (test_absent_hint_and_unlimited_hwm_leave_the_default);
    RUN_TEST (test_hint_at_or_above_hwm_clamps_and_keeps_a_floor_of_one);
    RUN_TEST (test_dequeue_notifies_only_a_writer_waiting_for_credit);
    RUN_TEST (test_conflate_decoder_replacement_releases_record_charge);
    RUN_TEST (test_conflate_superseded_record_leaves_ledger_on_control_write);
    RUN_TEST (test_decoder_last_frame_waits_until_every_earlier_message_is_read);
    RUN_TEST (test_decoder_small_last_frame_crosses_hwm_behind_large_first_frame);
    RUN_TEST (test_decoder_last_frame_follows_hwm_changes_while_waiting);
    RUN_TEST (test_decoder_admits_one_record_over_hwm_at_a_time);
    RUN_TEST (test_inproc_dealer_router_first_oversize_send_before_routing_id_read);
    return UNITY_END ();
}
