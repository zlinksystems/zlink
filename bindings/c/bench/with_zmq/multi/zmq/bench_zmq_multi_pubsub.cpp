#include "bench_zmq_setup.hpp"
#include "perf_multi_handshake.hpp"
#include "perf_multi_measurement.hpp"
#include "bench_zmq_parts.hpp"
#include "bench_zmq_poller.hpp"

#include <chrono>
#include <iostream>
#include <memory>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

using namespace bench_zmq;

namespace
{

namespace handshake = perf_multi_handshake;
namespace measure = perf_multi_measurement;
namespace metric = perf_multi_metric;
using clock_t = std::chrono::steady_clock;
constexpr char pattern[] = "PUBSUB";
constexpr char topic[] = "bench";
constexpr size_t topic_size = sizeof (topic) - 1;

using control_ptr = std::shared_ptr<handshake::start_signal_state_t>;

control_ptr start_control_reader ()
{
    auto control = std::make_shared<handshake::start_signal_state_t> ();
    std::thread ([control] {
        std::string line;
        while (std::getline (std::cin, line)) {
            size_t size = 0;
            size_t count = 0;
            metric::phase_t phase;
            if (handshake::parse_size_command_line (line, "START,", &size))
                handshake::signal_start (control.get (), size);
            else if (handshake::parse_phase_done_line (line, &size, &phase))
                handshake::signal_start (control.get (), size, phase);
            else if (handshake::parse_size_count_command_line (line, "PHASE_PACED,", &size, &count))
                handshake::signal_start (control.get (), size, metric::phase_active, count);
            else if (handshake::parse_size_count_command_line (line, "PHASE_COMPLETE,", &size,
                                                               &count, true))
                handshake::signal_start (control.get (), size, metric::phase_latency, count);
            else if (line == "STOP" || line == "QUIT" || line.compare (0, 6, "PHASE_") == 0)
                break;
        }
        perf_stop_requested ().store (true, std::memory_order_release);
        handshake::signal_stop (control.get ());
    }).detach ();
    return control;
}

void wait_for_stop (const control_ptr &control)
{
    const auto timeout =
      std::chrono::milliseconds (perf_stop_send_timeout_ms () * perf_stop_send_max_attempts ());
    std::unique_lock<std::mutex> lock (control->mutex);
    control->cv.wait_for (lock, timeout, [&] { return control->stopped; });
}

bool publish_window (void *socket,
                     const std::vector<unsigned char> &payload,
                     uint32_t run_id,
                     size_t size,
                     uint64_t &sequence,
                     uint64_t &accepted,
                     uint64_t end,
                     double latency_seconds,
                     measure::schedule_t *schedule = nullptr)
{
    const bool multipart = multipart_measurement ();
    bench_zmq::parts_t record;
    for (;;) {
        const auto now = metric::now_ns ();
        if (now >= end)
            return true;
        if (perf_stop_requested ().load (std::memory_order_acquire))
            return false;
        if (schedule && !schedule->due (now)) {
            const int wait = schedule->wait_ms (now, end);
            if (wait > 0 && zmq_poll (nullptr, 0, wait) < 0 && zmq_errno () != EINTR)
                return false;
            continue;
        }
        const auto phase = !schedule ? metric::phase_active
                           : measure::latency_sample (now, schedule->epoch_ns, latency_seconds)
                             ? metric::phase_latency
                             : metric::phase_warmup;
        if (!record.body.resize (size))
            return false;
        std::memcpy (record.body.data (), payload.data (), size);
        if (!metric::stamp_payload (record.body.data (), size, run_id, phase, size, sequence++,
                                    now))
            return false;
        while (record.send (socket, topic, topic_size, multipart, ZMQ_DONTWAIT) < 0) {
            if ((zmq_errno () != EAGAIN && zmq_errno () != EINTR)
                || perf_stop_requested ().load (std::memory_order_acquire)
                || !bench_zmq::wait_for_event (socket, ZMQ_POLLOUT, perf_aux_poll_wait_ms ()))
                return false;
        }
        const auto sent = metric::now_ns ();
        if (schedule)
            schedule->accepted (sent);
        else if (sent < end)
            ++accepted;
    }
}

bool publish_marker (void *socket, uint32_t run_id, size_t size, metric::phase_t phase)
{
    bench_zmq::parts_t record;
    const bool multipart = multipart_measurement ();
    if (!record.body.resize (metric::header_size ())
        || !metric::stamp_payload (record.body.data (), record.body.size (), run_id, phase, size, 0,
                                   0)
        || !send_stop_token_bounded (socket, [&] (void *target) {
               if (record.send (target, topic, topic_size, multipart, 0) == 0)
                   return perf_stop_submit_ok;
               const int err = zmq_errno ();
               return err == EAGAIN || err == EINTR || err == ETIMEDOUT ? perf_stop_submit_retry
                                                                        : perf_stop_submit_fatal;
           }))
        return false;
    std::cout << "PHASE_DONE," << size << ',' << phase << std::endl;
    return true;
}

int publisher (ctx_guard_t &ctx,
               const std::string &lib,
               const std::string &transport,
               const bench_settings_t &settings)
{
    socket_guard_t socket (ctx.get (), ZMQ_PUB);
    if (!socket.valid ())
        return 1;
    void *server = socket.get ();
    const int nodrop = resolve_multi_int_env ("PERF_MULTI_PUBSUB_XPUB_NODROP", 0, 0);
    if (nodrop > 1 || zmq_setsockopt (server, ZMQ_XPUB_NODROP, &nodrop, sizeof (nodrop)) != 0
        || !configure_socket (server, settings, false, true))
        return 1;
    const auto endpoint = bind_server_endpoint (server, transport, lib + "_pubsub_server");
    if (endpoint.empty ())
        return 1;
    const auto control = start_control_reader ();
    std::cout << "READY," << endpoint << std::endl;
    const auto sizes = resolve_bench_msg_sizes (64);
    const std::vector<unsigned char> payload (*std::max_element (sizes.begin (), sizes.end ()),
                                              's');
    const double seconds = std::max (1, settings.duration_seconds);
    uint32_t run_id = 0;
    for (size_t size : sizes) {
        ++run_id;
        if (!handshake::wait_for_start (control.get (), size, settings.connect_ready_timeout_ms))
            return 1;
        uint64_t sequence = 1;
        uint64_t accepted = 0;
        const auto end = metric::now_ns () + static_cast<uint64_t> (seconds * 1e9);
        const int phase_timeout = measure::phase_drain_limit_ms + settings.connect_ready_timeout_ms;
        size_t received = 0;
        if (!publish_window (server, payload, run_id, size, sequence, accepted, end, 0.0)
            || !publish_marker (server, run_id, size, metric::phase_active)
            || !handshake::wait_for_start (control.get (), size, phase_timeout,
                                           metric::phase_active, &received))
            return 1;
        measure::schedule_t schedule (measure::target_rate (received, seconds), metric::now_ns ());
        const auto paced_end =
          schedule.epoch_ns + measure::settle_ns
          + static_cast<uint64_t> (settings.latency_duration_seconds) * 1000000000ULL;
        size_t paced_received = 0;
        if (schedule.rate <= 0.0
            || !publish_window (server, payload, run_id, size, sequence, accepted, paced_end,
                                settings.latency_duration_seconds, &schedule)
            || !publish_marker (server, run_id, size, metric::phase_latency)
            || !handshake::wait_for_start (control.get (), size,
                                           phase_timeout + settings.latency_duration_seconds * 1000,
                                           metric::phase_latency, &paced_received))
            return 1;
        measure::print_diagnostic (pattern, size, accepted, seconds, schedule, received,
                                   paced_received
                                     / static_cast<double> (settings.latency_duration_seconds));
        print_sender_late_result (lib, pattern, transport, size, schedule.late_count);
    }
    wait_for_stop (control);
    return 0;
}

struct samples_t
{
    bench_latency_sampler_t histogram;
};

enum class drain_t
{
    complete,
    capped,
    failed
};

drain_t receive_phase (const std::vector<void *> &sockets,
                       bench_zmq::poller_t &poller,
                       const control_ptr &control,
                       uint32_t run_id,
                       size_t size,
                       metric::phase_t phase,
                       double seconds,
                       std::vector<uint64_t> &received,
                       samples_t &samples)
{
    const auto deadline =
      clock_t::now ()
      + std::chrono::duration_cast<clock_t::duration> (std::chrono::duration<double> (seconds));
    const auto drain_deadline =
      deadline + std::chrono::milliseconds (measure::phase_drain_limit_ms);
    auto last_payload = clock_t::now ();
    size_t stopped = 0;
    std::vector<unsigned char> markers (sockets.size (), 0);
    bench_zmq::parts_t record;
    const bool active = phase == metric::phase_active;
    const bool multipart = multipart_measurement ();
    while (!perf_stop_requested ().load (std::memory_order_acquire)) {
        const auto now = clock_t::now ();
        clock_t::time_point done;
        if (handshake::query_start (control.get (), size, phase, &done) && done < drain_deadline
            && (stopped == sockets.size ()
                || ((!active || now >= deadline)
                    && std::min (now, drain_deadline) - std::max (last_payload, done)
                         >= std::chrono::milliseconds (50)))) {
            return handshake::wait_for_start (control.get (), size, 1, phase) ? drain_t::complete
                                                                              : drain_t::failed;
        }
        if (now >= drain_deadline)
            return drain_t::capped;

        if (!poller.wait (10, [&] (size_t index, short events) {
                if ((events & ZMQ_POLLIN) == 0)
                    return true;
                for (size_t i = 0; i < measure::max_burst_per_sender; ++i) {
                    if (record.receive<true> (sockets[index]) < 0)
                        return zmq_errno () == EAGAIN || zmq_errno () == EINTR;
                    const auto received_at = clock_t::now ();
                    if (received_at >= drain_deadline)
                        break;
                    last_payload = received_at;
                    if (record.envelope.size () != topic_size)
                        continue;
                    if (!record.valid (multipart))
                        return false;
                    metric::header_t header;
                    if (!metric::decode_payload_header (record.body.data (), record.body.size (),
                                                        &header)
                        || !metric::is_expected (header, run_id, phase, size))
                        continue;
                    if (handshake::is_phase_end_marker (header, run_id, phase, size)) {
                        if (!markers[index]) {
                            markers[index] = 1;
                            ++stopped;
                        }
                        continue;
                    }
                    if (active) {
                        if (received_at < deadline)
                            ++received[index];
                    } else if (header.sent_ts_ns > 0) {
                        const auto now_ns = metric::now_ns ();
                        if (now_ns >= header.sent_ts_ns) {
                            ++received[index];
                            const double sample = now_ns - header.sent_ts_ns;
                            samples.histogram.add (sample);
                        }
                    }
                }
                return true;
            }))
            return drain_t::failed;
    }
    return drain_t::failed;
}

int subscriber (ctx_guard_t &ctx,
                const std::string &lib,
                const std::string &transport,
                const bench_settings_t &settings,
                int argc,
                char **argv)
{
    std::string endpoint;
    const auto fallback = argc >= 4 ? std::strtoull (argv[3], nullptr, 10) : 0;
    if (!fallback || !parse_endpoint_arg (argc, argv, &endpoint))
        return 1;
    const auto sizes = resolve_bench_msg_sizes (fallback);
    connections_t connections;
    if (!connections.connect (ctx, endpoint, settings, ZMQ_SUB))
        return 1;
    const auto &sockets = connections.sockets;

    bench_zmq::poller_t poller (sockets, ZMQ_POLLIN);
    if (!poller.valid ())
        return 1;
    const auto control = start_control_reader ();
    const double active = std::max (1, settings.duration_seconds);
    uint32_t run_id = 0;
    for (size_t size : sizes) {
        ++run_id;
        std::cout << "CLIENT_READY," << size << std::endl;
        if (!handshake::wait_for_start (control.get (), size, settings.connect_ready_timeout_ms))
            return 1;
        std::vector<uint64_t> received (sockets.size (), 0);
        samples_t samples;
        if (receive_phase (sockets, poller, control, run_id, size, metric::phase_active, active,
                           received, samples)
            != drain_t::complete)
            return 1;
        const uint64_t minimum = *std::min_element (received.begin (), received.end ());
        if (!minimum)
            return 1;
        const auto total = std::accumulate (received.begin (), received.end (), uint64_t (0));
        std::cout << "PHASE_DRAINED," << size << ',' << minimum << std::endl;
        std::fill (received.begin (), received.end (), 0);
        const double paced = settings.latency_duration_seconds + measure::settle_ns / 1e9;
        const auto status = receive_phase (sockets, poller, control, run_id, size,
                                           metric::phase_latency, paced, received, samples);
        if (status == drain_t::failed)
            return 1;
        std::cout << "PHASE_COMPLETE," << size << ','
                  << *std::min_element (received.begin (), received.end ()) << std::endl;
        const auto latency = samples.histogram.snapshot ();
        print_result (lib, pattern, transport, size, total / active, latency,
                      status == drain_t::capped ? "paced_drain_timeout" : nullptr);
        if (status == drain_t::complete && latency.sample_count > 0)
            std::cout << "PUBSUB_LATENCY_DIAG," << size << ",latency_p50_ms," << std::fixed
                      << std::setprecision (6) << latency.p50_ns / 1e6 << std::endl;
        std::cout << "CLIENT_DONE," << size << std::endl;
    }
    wait_for_stop (control);
    return 0;
}

} // namespace

int main (int argc, char **argv)
{
    if (argc < 3 || !multi_perf_validate_recv_mode_for_pattern (pattern))
        return 1;
    const std::string lib = argv[1];
    const std::string transport = argv[2];
    set_perf_multi_pattern_env (pattern);
    if (!is_supported_transport (transport)) {
        std::cout << "UNSUPPORTED," << lib << "," << pattern << "," << transport << std::endl;
        return 0;
    }
    ctx_guard_t ctx;
    if (!ctx.valid ())
        return 1;
    install_perf_signal_handlers ();
    const auto settings = resolve_bench_settings ();
    if constexpr (BENCH_PUBLISHER)
        return publisher (ctx, lib, transport, settings);
    return subscriber (ctx, lib, transport, settings, argc, argv);
}
