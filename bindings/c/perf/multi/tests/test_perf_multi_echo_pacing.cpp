#include "perf_common.hpp"
#include "perf_multi_measurement.hpp"

#ifdef NDEBUG
#undef NDEBUG
#endif
#include <cassert>
#include <deque>

namespace
{
using perf_multi_measurement::max_burst_per_sender;

struct echo_fixture_t
{
    perf_multi_measurement::schedule_t schedule {1e9, 0};
    std::deque<std::vector<char>> replies;
    zlink_poller_event_t ready {};
    size_t received = 0;
    std::vector<size_t> send_positions;
    bool check_drain = false;
    bool delayed = false;
    uint64_t first_active_ns = 0;
    size_t fence_sends = 0;
    size_t fence_replies = 0;
    bool paced_before_fence = false;
    size_t late_active = 0;
    bool paced = false;
};

echo_fixture_t fixture;

zlink_config_result_t add_echo_socket (void *, void *socket, void *user_data, short)
{
    fixture.ready.socket = socket;
    fixture.ready.user_data = user_data;
    fixture.ready.events = ZLINK_POLLIN;
    return ZLINK_CONFIG_OK;
}

int poll_echo_socket (void *, zlink_poller_event_t *events, int, long timeout,
                      zlink_config_result_t *)
{
    if (fixture.check_drain && !fixture.delayed && fixture.first_active_ns != 0
        && perf_multi_metric::now_ns () >= fixture.first_active_ns + 800000000ULL) {
        fixture.delayed = true;
        std::this_thread::sleep_for (std::chrono::milliseconds (900));
    }
    // Accumulate three bursts before exposing the first readable event.
    if (!fixture.replies.empty ()
        && (fixture.check_drain || fixture.received != 0
            || fixture.replies.size () >= 3 * max_burst_per_sender)) {
        events[0] = fixture.ready;
        return 1;
    }
    if (timeout > 0)
        std::this_thread::sleep_for (std::chrono::milliseconds (timeout));
    return 0;
}

zlink_submit_result_t send_echo_request (void *, zlink_msg_t *parts, size_t part_count,
                                        zlink_send_flags_t, void *, zlink_completion_id_t *)
{
    const char *data = static_cast<const char *> (zlink_msg_data (&parts[0]));
    fixture.replies.emplace_back (data, data + zlink_msg_size (&parts[0]));
    zlink_multipart_close (parts, part_count);
    if (fixture.check_drain) {
        perf_multi_metric::header_t header{};
        const auto &request = fixture.replies.back ();
        assert (
          perf_multi_metric::decode_payload_header (request.data (), request.size (), &header));
        if (header.phase == perf_multi_metric::phase_active) {
            if (fixture.first_active_ns == 0)
                fixture.first_active_ns = perf_multi_metric::now_ns ();
            std::this_thread::sleep_for (std::chrono::milliseconds (1));
        } else if (header.phase == perf_multi_metric::phase_latency) {
            if (!fixture.paced) {
                fixture.paced = true;
                fixture.paced_before_fence = fixture.fence_replies == 0;
            }
        } else {
            assert (header.phase == perf_multi_metric::phase_drain_fence);
            ++fixture.fence_sends;
        }
    } else if (fixture.received != 0) {
        fixture.send_positions.push_back (fixture.received);
        // Give each receive interval one due send without depending on wall-clock timing.
        fixture.schedule.epoch_ns = perf_multi_metric::now_ns () + 10000000000ULL;
    }
    return ZLINK_SUBMIT_OK;
}

int receive_echo_reply (void *, const zlink_routing_id_t **source, zlink_msg_t *parts,
                        size_t, size_t *part_count, zlink_recv_flags_t)
{
    if (fixture.replies.empty ()) {
        errno = EAGAIN;
        return -1;
    }

    const std::vector<char> &reply = fixture.replies.front ();
    if (fixture.check_drain) {
        perf_multi_metric::header_t header{};
        assert (perf_multi_metric::decode_payload_header (reply.data (), reply.size (), &header));
        if (header.phase == perf_multi_metric::phase_drain_fence)
            ++fixture.fence_replies;
        if (header.phase == perf_multi_metric::phase_active && fixture.paced)
            ++fixture.late_active;
    }
    assert (zlink_msg_init_size (&parts[0], reply.size ()) == 0);
    std::memcpy (zlink_msg_data (&parts[0]), reply.data (), reply.size ());
    fixture.replies.pop_front ();
    *source = NULL;
    *part_count = perf_measurement_part_count ();
    if (*part_count == 2)
        assert (zlink_msg_init (&parts[1]) == 0);

    ++fixture.received;
    if (fixture.received == 1 || fixture.received == max_burst_per_sender + 1)
        fixture.schedule.epoch_ns = 0;
    return 0;
}
}

// Exercise the production loop with a scripted readable socket and real message records.
#define zlink_poller_add add_echo_socket
#define zlink_poller_wait poll_echo_socket
#define zlink_send send_echo_request
#define zlink_recv receive_echo_reply
#include "perf_multi_client_helpers.hpp"
#undef zlink_recv
#undef zlink_send
#undef zlink_poller_wait
#undef zlink_poller_add

int main (int argc, char **)
{
    const std::vector<void *> sockets (1, &fixture);
    multi_bench_settings_t settings {};
    settings.duration_seconds = 1;
    settings.latency_duration_seconds = 1;
    std::vector<char> payload (64);
    if (argc > 1) {
        fixture.check_drain = true;
        double throughput = 0;
        bench_latency_stats_t latency{};
        assert (perf_multi_client::run_echo_duration (sockets, settings, payload, payload.size (),
                                                      payload.size (), payload.size (), "", false,
                                                      false, 1, &throughput, &latency));
        std::cout << "900 ms delay: paced admission=" << fixture.paced
                  << ", late active echoes=" << fixture.late_active
                  << ", fence sends=" << fixture.fence_sends
                  << ", fence replies=" << fixture.fence_replies << std::endl;
        assert (fixture.delayed && fixture.paced && fixture.late_active == 0);
        assert (fixture.fence_sends == 1 && fixture.fence_replies == 1
                && !fixture.paced_before_fence);
        return 0;
    }
    assert (perf_multi_client::run_echo_window_round_robin (
      sockets, settings, payload, payload.size (), payload.size (), "", false, 1,
      perf_multi_metric::phase_latency, payload.size (), 0.25, true, false, false,
      NULL, NULL, NULL, NULL, NULL, NULL, &fixture.schedule));

    const std::vector<size_t> expected {max_burst_per_sender, 2 * max_burst_per_sender};
    std::cout << "Expected send positions " << expected[0] << ' ' << expected[1]
              << ". Observed";
    for (size_t position : fixture.send_positions)
        std::cout << ' ' << position;
    std::cout << std::endl;
    assert (fixture.send_positions == expected);
    assert (fixture.received == 3 * max_burst_per_sender + expected.size ());
}
