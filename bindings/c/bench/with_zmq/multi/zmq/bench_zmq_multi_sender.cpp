#include "bench_zmq_setup.hpp"
#include "perf_multi_handshake.hpp"
#include "perf_multi_measurement.hpp"
#include "bench_zmq_parts.hpp"
#include "bench_zmq_poller.hpp"
#include "bench_multi_start_delay.hpp"

#include <chrono>
#include <memory>
#include <thread>
#include <vector>

using namespace bench_zmq;

namespace
{

namespace metric = perf_multi_metric;
namespace measure = perf_multi_measurement;

using clock_t = std::chrono::steady_clock;
constexpr bool echo = BENCH_ECHO;
constexpr bool router = BENCH_ROUTED_CLIENT;
constexpr short read_events = echo ? ZMQ_POLLIN : 0;
constexpr char server_id[] = "SERVER";
constexpr const char *pattern = router ? "ROUTER_ROUTER_SENDSEND"
                                : echo ? "DEALER_ROUTER_SENDSEND"
                                       : "DEALER_DEALER";

struct slot_t
{
    bench_zmq::parts_t output;
    size_t replies = 0;
    bool pending = false;
    bool writable = false;
};

struct counts_t
{
    uint64_t accepted = 0;
    uint64_t received = 0;
    uint64_t paced_received = 0;
    bench_latency_sampler_t samples;
};

bool run_window (const std::vector<void *> &sockets,
                 const bench_settings_t &settings,
                 const std::vector<unsigned char> &payload,
                 uint32_t run_id,
                 size_t size,
                 metric::phase_t phase,
                 uint64_t &sequence,
                 counts_t &counts,
                 measure::schedule_t *schedule = nullptr)
{
    const bool multipart = multipart_measurement ();
    const double duration =
      schedule ? 0.5 + settings.latency_duration_seconds : std::max (1, settings.duration_seconds);
    const uint64_t end =
      (schedule ? schedule->epoch_ns : metric::now_ns ()) + static_cast<uint64_t> (duration * 1e9);
    const auto deadline = clock_t::time_point (std::chrono::nanoseconds (end));

    std::vector<slot_t> slots (sockets.size ());
    bench_zmq::poller_t poller (sockets, read_events);
    if (!poller.valid ())
        return false;
    bench_zmq::parts_t incoming;
    size_t pending = 0;
    size_t replies = 0;

    const auto submit = [&] (size_t index, bool count) -> bool {
        slot_t &slot = slots[index];
        if (slot.output.send (sockets[index], router ? server_id : nullptr, sizeof (server_id) - 1,
                              multipart, ZMQ_DONTWAIT)
            < 0) {
            if (zmq_errno () != EAGAIN && zmq_errno () != EINTR)
                return false;
            slot.writable = false;
            return poller.modify (index, read_events | ZMQ_POLLOUT);
        }

        slot.pending = false;
        --pending;
        if constexpr (echo) {
            ++slot.replies;
            ++replies;
        }
        const uint64_t accepted_at = metric::now_ns ();
        if (count && accepted_at < end)
            ++counts.accepted;
        if (schedule)
            schedule->accepted (accepted_at);
        return poller.modify (index, read_events);
    };

    const auto prepare = [&] (size_t index, metric::phase_t frame_phase, uint64_t now) {
        auto &slot = slots[index];
        if (!slot.output.body.resize (payload.size ()))
            return false;
        std::memcpy (slot.output.body.data (), payload.data (), payload.size ());
        if (!metric::stamp_payload (slot.output.body.data (), payload.size (), run_id, frame_phase,
                                    size, sequence++, now))
            return false;
        slot.pending = true;
        slot.writable = true;
        ++pending;
        return true;
    };

    measure::sender_rotation_t rotation (sockets.size ());
    const auto submit_due = [&] (bool &productive) {
        for (size_t visited = 0; visited < slots.size ();) {
            if (perf_stop_requested ().load (std::memory_order_acquire))
                break;
            const auto now = metric::now_ns ();
            if (now >= end || (schedule && !schedule->due (now)))
                break;
            const size_t index = rotation.index ();
            auto &slot = slots[index];
            auto frame_phase = phase;
            if (!echo && schedule
                && !measure::latency_sample (now, schedule->epoch_ns, duration - 0.5))
                frame_phase = metric::phase_warmup;
            if (!slot.pending && !prepare (index, frame_phase, now))
                return false;
            if (slot.writable && !submit (index, true))
                return false;
            if (slot.pending) {
                rotation.advance ();
                ++visited;
            } else {
                productive = true;
                if (rotation.accepted ())
                    ++visited;
            }
        }
        return true;
    };

    const auto service = [&] (int timeout, bool count, bool draining) {
        size_t since_submit = 0;
        return poller.wait (timeout, [&] (size_t index, short events) {
            auto &slot = slots[index];
            if ((events & ZMQ_POLLOUT) && slot.pending) {
                slot.writable = true;
                if (draining || !schedule || schedule->due (metric::now_ns ())) {
                    if (!submit (index, count))
                        return false;
                } else if (!poller.modify (index, read_events))
                    return false;
            }
            if ((events & ZMQ_POLLIN) == 0)
                return true;
            for (;;) {
                if (schedule && count && since_submit >= measure::max_burst_per_sender) {
                    bool productive = false;
                    if (!submit_due (productive))
                        return false;
                    since_submit = 0;
                }
                if (incoming.receive<router> (sockets[index]) < 0)
                    return zmq_errno () == EAGAIN || zmq_errno () == EINTR;
                ++since_submit;
                if (!incoming.valid (multipart))
                    return false;
                metric::header_t header;
                if (!metric::decode_payload_header (incoming.body.data (), incoming.body.size (),
                                                    &header)
                    || !metric::is_expected (header, run_id, phase, size))
                    continue;
                if (slot.replies == 0) {
                    errno = EPROTO;
                    return false;
                }
                --slot.replies;
                --replies;
                const auto now = metric::now_ns ();
                if (!schedule) {
                    if (count && now < end)
                        ++counts.received;
                    continue;
                }
                if (measure::latency_sample (now, schedule->epoch_ns,
                                             settings.latency_duration_seconds))
                    ++counts.paced_received;
                if (measure::latency_sample (header.sent_ts_ns, schedule->epoch_ns,
                                             settings.latency_duration_seconds)
                    && now >= header.sent_ts_ns) {
                    const double ns = (now - header.sent_ts_ns) * 0.5;
                    counts.samples.add (ns);
                }
            }
        });
    };

    while (!perf_stop_requested ().load (std::memory_order_acquire) && metric::now_ns () < end) {
        bool productive = false;
        if (!submit_due (productive))
            return false;
        const auto now = metric::now_ns ();
        if (now >= end)
            break;
        const int wait = productive && (echo || !schedule) ? 0
                         : schedule
                           ? schedule->wait_ms (now, end)
                           : std::min (measure::max_wait_ms, remaining_poll_timeout_ms (deadline));
        if ((echo || pending || wait > 0) && !service (wait, true, false))
            return false;
    }
    if (perf_stop_requested ().load (std::memory_order_acquire))
        return false;

    const int paced_drain_ms =
      std::max (resolve_multi_int_env ("PERF_MULTI_SEND_DRAIN_TIMEOUT_MS", 5000, 1),
                std::max (1, settings.duration_seconds) * 3000);
    const auto drain_deadline =
      echo && !schedule
        ? deadline + std::chrono::milliseconds (measure::phase_drain_limit_ms)
        : clock_t::now () + std::chrono::milliseconds (echo ? paced_drain_ms : 5000);
    const auto drain = [&] () {
        while (pending || replies) {
            const int time_left = remaining_poll_timeout_ms (drain_deadline);
            if (time_left <= 0) {
                errno = ETIMEDOUT;
                return false;
            }
            for (size_t i = 0; i < slots.size (); ++i) {
                if (slots[i].pending && slots[i].writable && !submit (i, false))
                    return false;
            }
            if ((pending || replies)
                && !service (std::min (time_left, measure::max_wait_ms), false, true))
                return false;
        }
        return true;
    };
    if (!drain ())
        return false;
    if (echo && !schedule) {
        phase = metric::phase_drain_fence;
        for (size_t i = 0; i < sockets.size (); ++i) {
            const auto now = metric::now_ns ();
            if (clock_t::now () >= drain_deadline || !prepare (i, phase, now) || !submit (i, false))
                return false;
        }
        return drain ();
    }
    return true;
}

bool send_markers (const std::vector<void *> &sockets)
{
    const size_t size = std::strlen (k_stop_token);
    for (void *socket : sockets) {
        if (!send_stop_token_bounded (socket, [size] (void *target) {
                if (zmq_send (target, k_stop_token, size, 0) >= 0)
                    return perf_stop_submit_ok;
                const int err = zmq_errno ();
                return err == EAGAIN || err == EINTR || err == ETIMEDOUT ? perf_stop_submit_retry
                                                                         : perf_stop_submit_fatal;
            }))
            return false;
    }
    return true;
}

bool run_case (const std::vector<void *> &sockets,
               const bench_settings_t &settings,
               const std::string &lib,
               const std::string &transport,
               uint32_t run_id,
               size_t size)
{
    const double duration = std::max (1, settings.duration_seconds);
    const std::vector<unsigned char> payload (std::max (size, metric::header_size ()),
                                              echo ? 'c' : 0);
    counts_t active, paced;
    uint64_t sequence = 1;
    if (!run_window (sockets, settings, payload, run_id, size, metric::phase_active, sequence,
                     active))
        return false;
    size_t received = active.received;
    if (!echo
        && (!send_markers (sockets)
            || !perf_multi_handshake::wait_for_start_from_stdin (size, "PHASE_PACED,", &received)))
        return false;
    if (received == 0)
        return false;
    measure::schedule_t schedule (measure::target_rate (received, duration), metric::now_ns ());
    if constexpr (echo)
        sequence = 1;
    if (!run_window (sockets, settings, payload, run_id, size, metric::phase_latency, sequence,
                     paced, &schedule))
        return false;
    size_t paced_received = paced.paced_received;
    if (!echo
        && (!send_markers (sockets)
            || !perf_multi_handshake::wait_for_start_from_stdin (size, "PHASE_COMPLETE,",
                                                                 &paced_received)))
        return false;
    measure::print_diagnostic (pattern, size, active.accepted, duration, schedule, received,
                               paced_received
                                 / static_cast<double> (settings.latency_duration_seconds));
    if constexpr (echo) {
        print_result (lib, pattern, transport, size, received / duration,
                      paced.samples.snapshot ());
    }
    return true;
}

} // namespace

int main (int argc, char **argv)
{
    if (argc < 4 || !multi_perf_validate_recv_mode_for_pattern (pattern))
        return 1;
    const std::string lib = argv[1];
    const std::string transport = argv[2];
    const auto fallback = std::strtoull (argv[3], nullptr, 10);
    set_perf_multi_pattern_env (pattern);
    if (!is_supported_transport (transport)) {
        std::cout << "UNSUPPORTED," << lib << "," << pattern << "," << transport << std::endl;
        return 0;
    }
    std::string endpoint;
    if (!fallback || !parse_endpoint_arg (argc, argv, &endpoint))
        return 1;

    ctx_guard_t ctx;
    if (!ctx.valid ())
        return 1;
    install_perf_signal_handlers ();
    const auto settings = resolve_bench_settings ();
    const auto sizes = resolve_bench_msg_sizes (fallback);
    connections_t reused;
    if (!echo && !reused.connect (ctx, endpoint, settings, ZMQ_DEALER))
        return 1;
    uint32_t run_id = 0;
    for (size_t size : sizes) {
        connections_t fresh;
        if constexpr (echo) {
            if (!fresh.connect (ctx, endpoint, settings, router ? ZMQ_ROUTER : ZMQ_DEALER))
                return 1;
            std::this_thread::sleep_for (sendsend_start_delay);
            ++run_id;
        } else {
            ++run_id;
            std::cout << "CLIENT_READY," << size << std::endl;
            if (!perf_multi_handshake::wait_for_start_from_stdin (size))
                return 1;
        }

        if (!run_case (echo ? fresh.sockets : reused.sockets, settings, lib, transport, run_id,
                       size)) {
            std::cerr << "[multi-sender] " << pattern << " " << size
                      << "B: " << zmq_strerror (zmq_errno ()) << std::endl;
            return 1;
        }
        if constexpr (!echo)
            std::cout << "CLIENT_DONE," << size << std::endl;
    }
    return 0;
}
