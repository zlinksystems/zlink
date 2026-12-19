#include "bench_zmq_setup.hpp"
#include "perf_multi_handshake.hpp"
#include "bench_zmq_parts.hpp"

#include <chrono>
#include <iostream>
#include <future>
#include <memory>
#include <thread>

using namespace bench_zmq;

namespace
{

namespace metric = perf_multi_metric;
using clock_t = std::chrono::steady_clock;
constexpr char pattern[] = "DEALER_DEALER";

struct samples_t
{
    long count = 0;
    double sum = 0;
    bench_latency_sampler_t histogram;
};

bool receive_window (void *socket,
                     size_t clients,
                     size_t size,
                     uint32_t run_id,
                     metric::phase_t phase,
                     double seconds,
                     uint64_t &count,
                     samples_t &samples)
{
    const bool active = phase == metric::phase_active;
    const bool multipart = multipart_measurement ();
    const auto epoch = clock_t::now ();
    const auto end = epoch + std::chrono::duration<double> (seconds);
    const double drain = size >= 65536 ? std::max (10.0, 2.0 * seconds) : std::max (2.0, seconds);
    const auto drain_end = end + std::chrono::duration<double> (drain);
    const auto begin = active ? epoch : epoch + std::chrono::milliseconds (500);
    bench_zmq::parts_t record;
    size_t markers = 0;
    while (!perf_stop_requested ().load (std::memory_order_acquire)) {
        const auto now = clock_t::now ();
        if (now >= drain_end) {
            errno = ETIMEDOUT;
            return false;
        }
        if (record.receive<false> (socket) < 0) {
            if (zmq_errno () != EAGAIN && zmq_errno () != EINTR)
                return false;
            if (!bench_zmq::wait_for_event (socket, ZMQ_POLLIN, 10))
                return false;
            continue;
        }
        if (is_stop_token (record.body.data (), record.body.size ())) {
            if (!record.valid (false))
                return false;
            if (++markers == clients)
                return true;
            continue;
        }
        if (!record.valid (multipart))
            return false;
        metric::header_t header;
        if (!metric::decode_payload_header (record.body.data (), record.body.size (), &header))
            continue;
        const bool matched = metric::is_expected (header, run_id, phase, size);
        const bool warmup =
          !active && metric::is_expected (header, run_id, metric::phase_warmup, size);
        if ((matched || warmup) && now < end && clock_t::now () >= begin)
            ++count;
        if (!active && matched && header.sent_ts_ns > 0) {
            const auto received = metric::now_ns ();
            if (received >= header.sent_ts_ns) {
                const double sample = received - header.sent_ts_ns;
                samples.histogram.add (sample);
            }
        }
    }
    return false;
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
    const auto settings = resolve_bench_settings ();
    ctx_guard_t ctx;
    if (!ctx.valid ())
        return 1;
    socket_guard_t socket (ctx.get (), ZMQ_DEALER);
    if (!socket.valid ())
        return 1;
    void *server = socket.get ();
    if (!configure_socket (server, settings, true, true))
        return 1;
    const auto endpoint = bind_server_endpoint (server, transport, lib + "_dealer_dealer_server");
    if (endpoint.empty ())
        return 1;
    install_perf_signal_handlers ();
    std::cout << "READY," << endpoint << std::endl;
    uint32_t run_id = 0;
    const double active = std::max (1, settings.duration_seconds);
    for (size_t size : resolve_bench_msg_sizes (64)) {
        ++run_id;
        uint64_t received = 0;
        uint64_t paced_received = 0;
        samples_t samples;
        if (!perf_multi_handshake::wait_for_start_from_stdin (size)
            || !receive_window (server, settings.clients, size, run_id, metric::phase_active,
                                active, received, samples)
            || received == 0)
            return 1;
        std::cout << "PHASE_DRAINED," << size << ',' << received << std::endl;
        if (!receive_window (server, settings.clients, size, run_id, metric::phase_latency,
                             settings.latency_duration_seconds + 0.5, paced_received, samples))
            return 1;
        print_result (lib, pattern, transport, size, received / active,
                      samples.histogram.snapshot ());
        std::cout << "PHASE_COMPLETE," << size << ',' << paced_received << std::endl;
    }
    // Keep the socket open for the runner's STOP after it sees CLIENT_DONE.
    const auto stopped = std::make_shared<std::promise<void>> ();
    auto future = stopped->get_future ();
    std::thread watcher ([stopped] {
        std::string line;
        while (std::getline (std::cin, line) && line != "STOP" && line != "QUIT") {
        }
        stopped->set_value ();
    });
    const auto wait_ms = perf_stop_send_timeout_ms () * perf_stop_send_max_attempts ();
    if (future.wait_for (std::chrono::milliseconds (wait_ms)) == std::future_status::ready)
        watcher.join ();
    else
        watcher.detach ();
    return 0;
}
