/* SPDX-License-Identifier: MPL-2.0 */

//  Pins the transport-neutral latest-per-channel unreliable queue (#6860).
//  It builds without WITH_UDP: the queue must not depend on UDP-only headers.

#include "../testutil.hpp"

#include "runtime/sockets/stream/unreliable_channel_queue.hpp"

#include <unity.h>

#include <cstdint>
#include <functional>
#include <vector>

namespace
{
typedef zlink::unreliable::ChannelLayer queue_t;
typedef std::function<bool (std::vector<uint8_t> &)> next_t;

struct decoded_t
{
    uint8_t version;
    uint8_t channel;
    uint32_t sequence;
    uint16_t binding_generation;
    uint16_t header_length;
    std::vector<uint8_t> body;
};

decoded_t decode (const std::vector<uint8_t> &wire_)
{
    TEST_ASSERT_TRUE (wire_.size () >= queue_t::PrefixBytes);
    decoded_t out;
    out.version = wire_[0];
    out.channel = wire_[1];
    out.sequence = uint32_t (wire_[2]) << 24 | uint32_t (wire_[3]) << 16
                   | uint32_t (wire_[4]) << 8 | wire_[5];
    out.binding_generation = uint16_t (uint16_t (wire_[6]) << 8 | wire_[7]);
    out.header_length = uint16_t (uint16_t (wire_[8]) << 8 | wire_[9]);
    out.body.assign (wire_.begin () + queue_t::PrefixBytes, wire_.end ());
    return out;
}

bool queue (queue_t &q_,
            uint8_t channel_,
            uint8_t fill_,
            size_t size_,
            uint16_t header_length_ = 1,
            uint16_t binding_ = 7)
{
    const std::vector<uint8_t> body (size_, fill_);
    return q_.QueueUnreliable (channel_, binding_, header_length_,
                               size_ ? body.data () : NULL, size_);
}

//  Serializes up to accept_ candidates and returns what the builder saw.
std::vector<decoded_t> take (queue_t &q_, size_t accept_)
{
    std::vector<decoded_t> seen;
    const size_t committed = q_.SendFromPending ([&] (const next_t &next) {
        size_t accepted = 0;
        std::vector<uint8_t> wire;
        while (accepted < accept_ && next (wire)) {
            seen.push_back (decode (wire));
            ++accepted;
        }
        return accepted;
    });
    TEST_ASSERT_EQUAL_UINT (seen.size (), committed);
    return seen;
}

void test_wire_prefix_is_big_endian_v1 ()
{
    queue_t q;
    const uint8_t body[] = {0xAA, 0xBB, 0xCC};
    TEST_ASSERT_TRUE (q.QueueUnreliable (0x42, 0x1234, 2, body, sizeof body));
    std::vector<uint8_t> wire;
    const size_t committed =
      q.SendFromPending ([&] (const next_t &next) { return next (wire) ? 1u : 0u; });
    TEST_ASSERT_EQUAL_UINT (1, committed);
    const uint8_t expected[] = {1,    0x42, 0,    0,    0,    0,   0x12,
                                0x34, 0,    2,    0xAA, 0xBB, 0xCC};
    TEST_ASSERT_EQUAL_UINT (sizeof expected, wire.size ());
    TEST_ASSERT_EQUAL_UINT8_ARRAY (expected, wire.data (), sizeof expected);
}

void test_replace_keeps_latest_and_counts_replaced ()
{
    queue_t q;
    TEST_ASSERT_TRUE (queue (q, 3, 0x01, 10));
    TEST_ASSERT_TRUE (queue (q, 3, 0x02, 20));
    TEST_ASSERT_TRUE (queue (q, 3, 0x03, 5));
    TEST_ASSERT_EQUAL_UINT64 (2, q.Metrics ().replaced);
    TEST_ASSERT_EQUAL_UINT (1, q.PendingCount ());
    TEST_ASSERT_EQUAL_UINT (5, q.PendingBytes ());

    const std::vector<decoded_t> sent = take (q, 8);
    TEST_ASSERT_EQUAL_UINT (1, sent.size ());
    TEST_ASSERT_EQUAL_UINT8 (3, sent[0].channel);
    //  The replaced submits consumed sequences 0 and 1.
    TEST_ASSERT_EQUAL_UINT32 (2, sent[0].sequence);
    TEST_ASSERT_EQUAL_UINT (5, sent[0].body.size ());
    TEST_ASSERT_EQUAL_UINT8 (0x03, sent[0].body[0]);
    TEST_ASSERT_EQUAL_UINT (0, q.PendingCount ());
}

void test_sequence_is_per_channel ()
{
    queue_t q;
    TEST_ASSERT_TRUE (queue (q, 1, 0, 1));
    TEST_ASSERT_TRUE (queue (q, 2, 0, 1));
    std::vector<decoded_t> sent = take (q, 8);
    TEST_ASSERT_EQUAL_UINT (2, sent.size ());
    TEST_ASSERT_EQUAL_UINT32 (0, sent[0].sequence);
    TEST_ASSERT_EQUAL_UINT32 (0, sent[1].sequence);

    TEST_ASSERT_TRUE (queue (q, 1, 0, 1));
    sent = take (q, 8);
    TEST_ASSERT_EQUAL_UINT (1, sent.size ());
    TEST_ASSERT_EQUAL_UINT8 (1, sent[0].channel);
    TEST_ASSERT_EQUAL_UINT32 (1, sent[0].sequence);

    TEST_ASSERT_TRUE (queue (q, 2, 0, 1));
    sent = take (q, 8);
    TEST_ASSERT_EQUAL_UINT8 (2, sent[0].channel);
    TEST_ASSERT_EQUAL_UINT32 (1, sent[0].sequence);
}

void test_partial_commit_keeps_the_rest_replaceable ()
{
    queue_t q;
    TEST_ASSERT_TRUE (queue (q, 1, 0x11, 4));
    TEST_ASSERT_TRUE (queue (q, 2, 0x21, 4));
    TEST_ASSERT_TRUE (queue (q, 3, 0x31, 4));

    std::vector<decoded_t> sent = take (q, 1);
    TEST_ASSERT_EQUAL_UINT (1, sent.size ());
    TEST_ASSERT_EQUAL_UINT8 (1, sent[0].channel);
    TEST_ASSERT_EQUAL_UINT (2, q.PendingCount ());
    TEST_ASSERT_EQUAL_UINT (8, q.PendingBytes ());

    //  Not yet handed to the transport, so channel 2 is still replaceable.
    TEST_ASSERT_TRUE (queue (q, 2, 0x22, 6));
    TEST_ASSERT_EQUAL_UINT64 (1, q.Metrics ().replaced);
    TEST_ASSERT_EQUAL_UINT (10, q.PendingBytes ());

    sent = take (q, 8);
    TEST_ASSERT_EQUAL_UINT (2, sent.size ());
    TEST_ASSERT_EQUAL_UINT8 (2, sent[0].channel);
    TEST_ASSERT_EQUAL_UINT8 (0x22, sent[0].body[0]);
    TEST_ASSERT_EQUAL_UINT32 (1, sent[0].sequence);
    TEST_ASSERT_EQUAL_UINT8 (3, sent[1].channel);
    TEST_ASSERT_EQUAL_UINT (0, q.PendingCount ());
}

void test_round_robin_starts_after_last_sent_channel ()
{
    queue_t q;
    TEST_ASSERT_TRUE (queue (q, 0, 0, 1));
    TEST_ASSERT_TRUE (queue (q, 10, 0, 1));
    TEST_ASSERT_TRUE (queue (q, 255, 0, 1));

    std::vector<decoded_t> sent = take (q, 1);
    TEST_ASSERT_EQUAL_UINT8 (0, sent[0].channel);

    //  Channel 0 returns, but the next packet starts after channel 0.
    TEST_ASSERT_TRUE (queue (q, 0, 0, 1));
    sent = take (q, 2);
    TEST_ASSERT_EQUAL_UINT (2, sent.size ());
    TEST_ASSERT_EQUAL_UINT8 (10, sent[0].channel);
    TEST_ASSERT_EQUAL_UINT8 (255, sent[1].channel);

    //  After channel 255 the start wraps to channel 0.
    TEST_ASSERT_TRUE (queue (q, 10, 0, 1));
    sent = take (q, 8);
    TEST_ASSERT_EQUAL_UINT (2, sent.size ());
    TEST_ASSERT_EQUAL_UINT8 (0, sent[0].channel);
    TEST_ASSERT_EQUAL_UINT8 (10, sent[1].channel);
}

void test_builder_that_takes_nothing_commits_nothing ()
{
    queue_t q;
    TEST_ASSERT_TRUE (queue (q, 5, 0, 3));
    TEST_ASSERT_EQUAL_UINT (0, take (q, 0).size ());
    TEST_ASSERT_EQUAL_UINT (1, q.PendingCount ());
    TEST_ASSERT_EQUAL_UINT (3, q.PendingBytes ());
    //  An empty queue never calls the builder.
    queue_t empty;
    bool called = false;
    TEST_ASSERT_EQUAL_UINT (0, empty.SendFromPending ([&] (const next_t &) {
        called = true;
        return size_t (0);
    }));
    TEST_ASSERT_FALSE (called);
}

void test_all_256_channels_are_independent ()
{
    queue_t q;
    for (unsigned channel = 0; channel < 256; ++channel)
        TEST_ASSERT_TRUE (queue (q, uint8_t (channel), uint8_t (channel), 890));
    TEST_ASSERT_EQUAL_UINT (256, q.PendingCount ());
    TEST_ASSERT_EQUAL_UINT (256u * 890u, q.PendingBytes ());
    TEST_ASSERT_EQUAL_UINT64 (0, q.Metrics ().replaced);
    const std::vector<decoded_t> sent = take (q, 1000);
    TEST_ASSERT_EQUAL_UINT (256, sent.size ());
    for (unsigned i = 0; i < 256; ++i) {
        TEST_ASSERT_EQUAL_UINT8 (i, sent[i].channel);
        TEST_ASSERT_EQUAL_UINT8 (i, sent[i].body[0]);
    }
    TEST_ASSERT_EQUAL_UINT (0, q.PendingBytes ());
}

void test_clear_pending_drops_frames_but_not_sequences ()
{
    queue_t q;
    TEST_ASSERT_TRUE (queue (q, 4, 0, 7));
    TEST_ASSERT_TRUE (queue (q, 9, 0, 2));
    q.ClearPending ();
    TEST_ASSERT_EQUAL_UINT (0, q.PendingCount ());
    TEST_ASSERT_EQUAL_UINT (0, q.PendingBytes ());
    TEST_ASSERT_EQUAL_UINT (0, take (q, 8).size ());

    TEST_ASSERT_TRUE (queue (q, 4, 0, 1));
    const std::vector<decoded_t> sent = take (q, 8);
    TEST_ASSERT_EQUAL_UINT32 (1, sent[0].sequence);
}

void test_invalid_frames_are_rejected_without_queueing ()
{
    queue_t q;
    const uint8_t body[4] = {0};
    TEST_ASSERT_FALSE (q.QueueUnreliable (1, 0, 5, body, 4));
    TEST_ASSERT_FALSE (q.QueueUnreliable (1, 0, 0, NULL, 4));
    TEST_ASSERT_FALSE (
      queue (q, 1, 0, zlink::unreliable::MaxPayloadBytes + 1, 0));
    TEST_ASSERT_EQUAL_UINT (0, q.PendingCount ());
    TEST_ASSERT_TRUE (queue (q, 1, 0, zlink::unreliable::MaxPayloadBytes, 0));
    TEST_ASSERT_TRUE (q.QueueUnreliable (2, 0, 0, NULL, 0));
    TEST_ASSERT_EQUAL_UINT (2, q.PendingCount ());
    TEST_ASSERT_EQUAL_UINT (zlink::unreliable::MaxPayloadBytes,
                            q.PendingBytes ());
}

void test_lifetime_expires_only_with_a_clock ()
{
    uint64_t now = 1000;
    queue_t q ([&] { return now; }, 100);
    TEST_ASSERT_TRUE (queue (q, 1, 0, 3));
    TEST_ASSERT_TRUE (queue (q, 2, 0, 3));
    now = 1050;
    TEST_ASSERT_TRUE (queue (q, 2, 0, 3));
    now = 1101;

    std::vector<std::vector<uint8_t> > sent;
    TEST_ASSERT_EQUAL_UINT (
      1, q.SendPending ([&] (const std::vector<uint8_t> &w) { sent.push_back (w); }));
    TEST_ASSERT_EQUAL_UINT (1, sent.size ());
    TEST_ASSERT_EQUAL_UINT8 (2, decode (sent[0]).channel);
    TEST_ASSERT_EQUAL_UINT64 (1, q.Metrics ().expired);
    TEST_ASSERT_EQUAL_UINT (0, q.PendingCount ());

    //  The default queue has no lifetime: frames wait until sent or replaced.
    queue_t forever;
    TEST_ASSERT_TRUE (queue (forever, 1, 0, 3));
    TEST_ASSERT_EQUAL_UINT (
      1, forever.SendPending ([] (const std::vector<uint8_t> &) {}));
    TEST_ASSERT_EQUAL_UINT64 (0, forever.Metrics ().expired);
}

void test_receive_round_trip_drops_stale_sequence ()
{
    queue_t sender;
    queue_t receiver;
    TEST_ASSERT_TRUE (queue (sender, 6, 0x5A, 4, 2, 9));
    std::vector<uint8_t> first;
    sender.SendFromPending ([&] (const next_t &next) { return next (first) ? 1u : 0u; });

    zlink::unreliable::UnreliableFrame frame;
    TEST_ASSERT_TRUE (receiver.ReceiveUnreliable (first.data (), first.size (), frame));
    TEST_ASSERT_EQUAL_UINT8 (6, frame.channel);
    TEST_ASSERT_EQUAL_UINT16 (9, frame.binding_generation);
    TEST_ASSERT_EQUAL_UINT16 (2, frame.header_length);
    TEST_ASSERT_EQUAL_UINT (4, frame.body.size ());
    TEST_ASSERT_FALSE (receiver.ReceiveUnreliable (first.data (), first.size (), frame));
    TEST_ASSERT_EQUAL_UINT64 (1, receiver.Metrics ().stale_sequence);
}
} // namespace

// MSVC has no weak symbols, so Unity does not provide these there.
void setUp () {}
void tearDown () {}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_wire_prefix_is_big_endian_v1);
    RUN_TEST (test_replace_keeps_latest_and_counts_replaced);
    RUN_TEST (test_sequence_is_per_channel);
    RUN_TEST (test_partial_commit_keeps_the_rest_replaceable);
    RUN_TEST (test_round_robin_starts_after_last_sent_channel);
    RUN_TEST (test_builder_that_takes_nothing_commits_nothing);
    RUN_TEST (test_all_256_channels_are_independent);
    RUN_TEST (test_clear_pending_drops_frames_but_not_sequences);
    RUN_TEST (test_invalid_frames_are_rejected_without_queueing);
    RUN_TEST (test_lifetime_expires_only_with_a_clock);
    RUN_TEST (test_receive_round_trip_drops_stale_sequence);
    return UNITY_END ();
}
