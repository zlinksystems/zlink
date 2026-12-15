/* SPDX-License-Identifier: MPL-2.0 */

//  Pins the per-connection unreliable outbox that serves
//  zlink_stream_send_unreliable on tcp/tls/ws/wss/ipc STREAM routes (#6860):
//  the STREAM PACKET it emits, the park/wake handshake with the raw engine,
//  allocation-failure retention and close. Builds without ZLINK_WITH_QUIC_SERVER.

#include "../testutil.hpp"

#include "core/msg.hpp"
#include "sockets/stream/stream_unreliable_outbox.hpp"

#include <unity.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <thread>
#include <vector>

namespace
{
typedef zlink::stream_unreliable_outbox_t outbox_t;

struct packet_t
{
    uint16_t header_length;
    uint32_t body_length;
    std::vector<uint8_t> bytes; // header followed by body
};

//  Takes one slot and decodes the STREAM PACKET; asserts the framing.
bool take_packet (outbox_t &outbox_, bool park_, packet_t *out_)
{
    zlink::msg_t msg;
    TEST_ASSERT_EQUAL_INT (0, msg.init ());
    const bool taken = outbox_.take (&msg, park_);
    if (taken) {
        const uint8_t *data = static_cast<const uint8_t *> (msg.data ());
        TEST_ASSERT_TRUE (msg.size () >= outbox_t::packet_prefix_bytes);
        out_->header_length = uint16_t (uint16_t (data[0]) << 8 | data[1]);
        out_->body_length = uint32_t (data[2]) << 24 | uint32_t (data[3]) << 16
                            | uint32_t (data[4]) << 8 | data[5];
        out_->bytes.assign (data + outbox_t::packet_prefix_bytes, data + msg.size ());
        TEST_ASSERT_EQUAL_UINT (out_->header_length + out_->body_length,
                                out_->bytes.size ());
    }
    TEST_ASSERT_EQUAL_INT (0, msg.close ());
    return taken;
}

//  Thread-safe variant for the consumer thread: Unity asserts stay on main.
bool take_bytes (outbox_t &outbox_, std::vector<uint8_t> *bytes_)
{
    zlink::msg_t msg;
    if (msg.init () != 0)
        return false;
    const bool taken = outbox_.take (&msg, true);
    if (taken) {
        const uint8_t *data = static_cast<const uint8_t *> (msg.data ());
        bytes_->assign (data, data + msg.size ());
    }
    msg.close ();
    return taken;
}

void test_take_emits_plain_stream_packet_without_unreliable_prefix ()
{
    outbox_t outbox;
    const uint8_t body[] = {'h', 'd', 'r', 'p', 'a', 'y'};
    TEST_ASSERT_EQUAL_INT (0, outbox.submit (7, 0x1234, 3, body, sizeof body));

    zlink::msg_t msg;
    TEST_ASSERT_EQUAL_INT (0, msg.init ());
    TEST_ASSERT_TRUE (outbox.take (&msg, false));
    const uint8_t expected[] = {0, 3, 0, 0, 0, 3, 'h', 'd', 'r', 'p', 'a', 'y'};
    TEST_ASSERT_EQUAL_UINT (sizeof expected, msg.size ());
    TEST_ASSERT_EQUAL_MEMORY (expected, msg.data (), sizeof expected);
    TEST_ASSERT_EQUAL_INT (0, msg.close ());
    TEST_ASSERT_EQUAL_UINT (0, outbox.pending_count ());
}

void test_submit_validation_order ()
{
    outbox_t outbox;
    std::vector<uint8_t> big (outbox_t::max_body + 1, 1);
    errno = 0;
    TEST_ASSERT_EQUAL_INT (-1, outbox.submit (0, 0, 1, big.data (), big.size ()));
    TEST_ASSERT_EQUAL_INT (EMSGSIZE, errno);
    //  Oversize wins over an invalid header, as on UDP.
    TEST_ASSERT_EQUAL_INT (-1, outbox.submit (0, 0, 0, big.data (), big.size ()));
    TEST_ASSERT_EQUAL_INT (EMSGSIZE, errno);
    TEST_ASSERT_EQUAL_INT (0, outbox.submit (0, 0, 1, big.data (), outbox_t::max_body));

    const uint8_t body[] = {1, 2};
    TEST_ASSERT_EQUAL_INT (-1, outbox.submit (0, 0, 0, body, sizeof body));
    TEST_ASSERT_EQUAL_INT (EINVAL, errno);
    TEST_ASSERT_EQUAL_INT (-1, outbox.submit (0, 0, 3, body, sizeof body));
    TEST_ASSERT_EQUAL_INT (EINVAL, errno);
    TEST_ASSERT_EQUAL_INT (-1, outbox.submit (0, 0, 1, NULL, sizeof body));
    TEST_ASSERT_EQUAL_INT (EINVAL, errno);
    TEST_ASSERT_EQUAL_INT (-1, outbox.submit (0, 0, 1, body, 0));
    TEST_ASSERT_EQUAL_INT (EINVAL, errno);

    outbox.close ();
    //  A closed outbox answers ENOTCONN before any argument check.
    TEST_ASSERT_EQUAL_INT (-1, outbox.submit (0, 0, 1, big.data (), big.size ()));
    TEST_ASSERT_EQUAL_INT (ENOTCONN, errno);
    TEST_ASSERT_EQUAL_INT (-1, outbox.submit (0, 0, 1, body, sizeof body));
    TEST_ASSERT_EQUAL_INT (ENOTCONN, errno);
}

void test_latest_per_channel_and_round_robin ()
{
    outbox_t outbox;
    for (uint8_t value = 0; value < 10; ++value) {
        const uint8_t a[] = {'A', value};
        const uint8_t b[] = {'B', value};
        TEST_ASSERT_EQUAL_INT (0, outbox.submit (1, 0, 1, a, sizeof a));
        TEST_ASSERT_EQUAL_INT (0, outbox.submit (2, 0, 1, b, sizeof b));
    }
    TEST_ASSERT_EQUAL_UINT (2, outbox.pending_count ());
    packet_t first, second, none;
    TEST_ASSERT_TRUE (take_packet (outbox, false, &first));
    TEST_ASSERT_TRUE (take_packet (outbox, false, &second));
    TEST_ASSERT_FALSE (take_packet (outbox, false, &none));
    TEST_ASSERT_EQUAL_UINT8 ('A', first.bytes[0]);
    TEST_ASSERT_EQUAL_UINT8 (9, first.bytes[1]);
    TEST_ASSERT_EQUAL_UINT8 ('B', second.bytes[0]);
    TEST_ASSERT_EQUAL_UINT8 (9, second.bytes[1]);
}

void test_datagram_queue_replacement_and_shrunk_path ()
{
    struct observable_outbox_t : outbox_t
    {
        const zlink::unreliable::ChannelMetrics &metrics () const
        {
            return _outgoing.Metrics ();
        }
    };

    observable_outbox_t outbox;
    const uint8_t old[] = {1, 2};
    const uint8_t latest[] = {3, 4};
    const uint8_t oversized[] = {5, 6, 7};
    TEST_ASSERT_EQUAL_INT (0, outbox.submit (7, 0x1234, 1, old, sizeof old));
    TEST_ASSERT_EQUAL_INT (0, outbox.submit (7, 0x2345, 2, latest, sizeof latest));
    std::vector<uint8_t> wire;
    TEST_ASSERT_TRUE (outbox.take_datagram (wire));
    const uint8_t expected[] = {0x23, 0x45, 0, 2, 3, 4};
    const size_t generation_offset = 6;
    TEST_ASSERT_EQUAL_UINT (generation_offset + sizeof expected, wire.size ());
    TEST_ASSERT_EQUAL_UINT8 (7, wire[1]);
    TEST_ASSERT_EQUAL_MEMORY (expected, wire.data () + generation_offset, sizeof expected);
    TEST_ASSERT_EQUAL_UINT64 (1, outbox.metrics ().replaced);
    TEST_ASSERT_EQUAL_UINT (0, outbox.pending_count ());

    TEST_ASSERT_EQUAL_INT (0, outbox.submit (9, 0, 1, oversized, sizeof oversized));
    outbox.set_datagram_limit (zlink::unreliable::ChannelLayer::PrefixBytes + sizeof latest);
    TEST_ASSERT_TRUE (outbox.take_datagram (wire));
    TEST_ASSERT_TRUE (wire.empty ());
    TEST_ASSERT_EQUAL_UINT64 (1, outbox.metrics ().discarded);

    TEST_ASSERT_EQUAL_INT (0, outbox.submit (7, 0, 1, latest, sizeof latest));
    outbox.close ();
    TEST_ASSERT_EQUAL_UINT64 (2, outbox.metrics ().discarded);
    TEST_ASSERT_FALSE (outbox.take_datagram (wire));
    TEST_ASSERT_EQUAL_INT (-1, outbox.submit (7, 0, 1, latest, sizeof latest));
    TEST_ASSERT_EQUAL_INT (ENOTCONN, errno);
}

void test_allocation_failure_keeps_the_slot ()
{
    outbox_t outbox;
    const uint8_t body[] = {'x', 'y', 'z'};
    TEST_ASSERT_EQUAL_INT (0, outbox.submit (3, 0, 1, body, sizeof body));

    zlink::msg_t msg;
    TEST_ASSERT_EQUAL_INT (0, msg.init ());
    int attempts = 0;
    TEST_ASSERT_FALSE (outbox.take_with (&msg, true, [&] (zlink::msg_t *, size_t) {
        ++attempts;
        errno = ENOMEM;
        return -1;
    }));
    TEST_ASSERT_EQUAL_INT (1, attempts);
    TEST_ASSERT_EQUAL_UINT (1, outbox.pending_count ());

    //  The failed take did not park: the slot is still there, so a later
    //  submit must not ask for a wake the engine does not need.
    bool wake = true;
    TEST_ASSERT_EQUAL_INT (0, outbox.submit (4, 0, 1, body, sizeof body, &wake));
    TEST_ASSERT_FALSE (wake);

    packet_t packet;
    TEST_ASSERT_TRUE (take_packet (outbox, false, &packet));
    TEST_ASSERT_EQUAL_UINT16 (1, packet.header_length);
    TEST_ASSERT_EQUAL_MEMORY (body, packet.bytes.data (), sizeof body);
    TEST_ASSERT_EQUAL_INT (0, msg.close ());
}

void test_park_and_wake_handshake ()
{
    outbox_t outbox;
    const uint8_t body[] = {'p', 'k'};
    bool wake = true;

    //  An engine that has not parked gets no wake.
    TEST_ASSERT_EQUAL_INT (0, outbox.submit (0, 0, 1, body, sizeof body, &wake));
    TEST_ASSERT_FALSE (wake);

    //  An alternate-turn take (park=false) on an empty queue never parks.
    packet_t packet;
    TEST_ASSERT_TRUE (take_packet (outbox, false, &packet));
    TEST_ASSERT_FALSE (take_packet (outbox, false, &packet));
    TEST_ASSERT_EQUAL_INT (0, outbox.submit (0, 0, 1, body, sizeof body, &wake));
    TEST_ASSERT_FALSE (wake);

    //  A take that returns a slot clears park; the empty one after it parks.
    TEST_ASSERT_TRUE (take_packet (outbox, true, &packet));
    TEST_ASSERT_FALSE (take_packet (outbox, true, &packet));
    //  Exactly one submit after a park asks for the wake.
    TEST_ASSERT_EQUAL_INT (0, outbox.submit (0, 0, 1, body, sizeof body, &wake));
    TEST_ASSERT_TRUE (wake);
    TEST_ASSERT_EQUAL_INT (0, outbox.submit (1, 0, 1, body, sizeof body, &wake));
    TEST_ASSERT_FALSE (wake);

    //  A rejected submit never consumes the parked mark.
    TEST_ASSERT_TRUE (take_packet (outbox, true, &packet));
    TEST_ASSERT_TRUE (take_packet (outbox, true, &packet));
    TEST_ASSERT_FALSE (take_packet (outbox, true, &packet));
    TEST_ASSERT_EQUAL_INT (-1, outbox.submit (0, 0, 0, body, sizeof body, &wake));
    TEST_ASSERT_FALSE (wake);
    TEST_ASSERT_EQUAL_INT (0, outbox.submit (0, 0, 1, body, sizeof body, &wake));
    TEST_ASSERT_TRUE (wake);
}

void test_close_drops_pending_slots ()
{
    outbox_t outbox;
    const uint8_t body[] = {'o', 'l', 'd'};
    for (uint8_t channel = 0; channel < 8; ++channel)
        TEST_ASSERT_EQUAL_INT (0, outbox.submit (channel, 0, 1, body, sizeof body));
    outbox.close ();
    TEST_ASSERT_EQUAL_UINT (0, outbox.pending_count ());
    packet_t packet;
    TEST_ASSERT_FALSE (take_packet (outbox, true, &packet));
    bool wake = true;
    TEST_ASSERT_EQUAL_INT (-1, outbox.submit (0, 0, 1, body, sizeof body, &wake));
    TEST_ASSERT_EQUAL_INT (ENOTCONN, errno);
    TEST_ASSERT_FALSE (wake);
}

//  Models the engine: it parks after an empty take and sleeps until the
//  producer reports a wake. A lost wake leaves the consumer asleep with a
//  queued slot, which the deadline turns into a failure.
void test_two_thread_park_wake_never_loses_a_slot ()
{
    outbox_t outbox;
    const int channels = 4;
    const uint32_t per_channel = 20000;
    std::mutex mutex;
    std::condition_variable cv;
    uint64_t wakes = 0;
    std::vector<uint32_t> last_seen (channels, 0);
    std::vector<bool> seen_any (channels, false);
    bool ordered = true;
    bool timed_out = false;
    uint64_t taken = 0;
    uint64_t parks = 0;

    std::thread consumer ([&] {
        uint64_t consumed_wakes = 0;
        for (;;) {
            std::vector<uint8_t> bytes;
            if (take_bytes (outbox, &bytes)) {
                ++taken;
                //  6-byte PACKET prefix, 1-byte header 'S', then body.
                if (bytes.size () != outbox_t::packet_prefix_bytes + 6
                    || bytes[outbox_t::packet_prefix_bytes] != 'S') {
                    ordered = false;
                    return;
                }
                const uint8_t *p = &bytes[outbox_t::packet_prefix_bytes];
                const uint8_t channel = p[1];
                const uint32_t value = uint32_t (p[2]) << 24 | uint32_t (p[3]) << 16
                                       | uint32_t (p[4]) << 8 | p[5];
                if (channel >= channels) {
                    ordered = false;
                    return;
                }
                if (seen_any[channel] && value <= last_seen[channel])
                    ordered = false;
                seen_any[channel] = true;
                last_seen[channel] = value;
                bool all_last = true;
                for (int c = 0; c < channels; ++c)
                    all_last = all_last && seen_any[c] && last_seen[c] == per_channel - 1;
                if (all_last)
                    return;
                continue;
            }
            ++parks;
            std::unique_lock<std::mutex> lock (mutex);
            if (!cv.wait_for (lock, std::chrono::seconds (10),
                              [&] { return wakes != consumed_wakes; })) {
                timed_out = true;
                return;
            }
            consumed_wakes = wakes;
        }
    });

    for (uint32_t value = 0; value < per_channel; ++value) {
        for (int channel = 0; channel < channels; ++channel) {
            const uint8_t body[] = {'S',
                                    uint8_t (channel),
                                    uint8_t (value >> 24),
                                    uint8_t (value >> 16),
                                    uint8_t (value >> 8),
                                    uint8_t (value)};
            bool wake = false;
            TEST_ASSERT_EQUAL_INT (
              0, outbox.submit (uint8_t (channel), 0, 1, body, sizeof body, &wake));
            if (wake) {
                std::lock_guard<std::mutex> lock (mutex);
                ++wakes;
                cv.notify_one ();
            }
        }
        if ((value & 1023) == 0)
            std::this_thread::yield ();
    }
    consumer.join ();

    TEST_ASSERT_FALSE_MESSAGE (timed_out, "a parked consumer missed its wake");
    TEST_ASSERT_TRUE (ordered);
    TEST_ASSERT_TRUE (taken >= channels);
    TEST_ASSERT_TRUE (taken <= uint64_t (channels) * per_channel);
    TEST_ASSERT_TRUE (parks > 0 || taken == uint64_t (channels) * per_channel);
    for (int channel = 0; channel < channels; ++channel)
        TEST_ASSERT_EQUAL_UINT32 (per_channel - 1, last_seen[channel]);
}
} // namespace

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_take_emits_plain_stream_packet_without_unreliable_prefix);
    RUN_TEST (test_submit_validation_order);
    RUN_TEST (test_latest_per_channel_and_round_robin);
    RUN_TEST (test_datagram_queue_replacement_and_shrunk_path);
    RUN_TEST (test_allocation_failure_keeps_the_slot);
    RUN_TEST (test_park_and_wake_handshake);
    RUN_TEST (test_close_drops_pending_slots);
    RUN_TEST (test_two_thread_park_wake_never_loses_a_slot);
    return UNITY_END ();
}
