// PUBSUB multi server benchmark: one-way publisher source.
// Topology: server PUB(bind, 1) -> client SUB(connect, N)
// Measurement role: stamp payload phases and publish continuously.

#include "../common/perf_common.hpp"
#include "../common/perf_entry.hpp"

#include "../common/perf_multi_measurement.hpp"

#include <algorithm>
#include <chrono>
#include <cerrno>
#include <csignal>
#include <cstring>
#include <atomic>
#include <thread>
#include <vector>

namespace
{

static const char *k_topic = "bench";
static volatile std::sig_atomic_t g_stop_requested = 0;

void on_signal (int)
{
    g_stop_requested = 1;
}

void install_signal_handlers ()
{
    std::signal (SIGINT, on_signal);
    std::signal (SIGTERM, on_signal);
}

bool wait_for_start_signal (size_t msg_size)
{
    return perf::multi::wait_for_start_from_stdin (msg_size);
}

bool publish_record (::perf::socket_t &publisher, const std::vector<uint8_t> &buffer,
                     zlink::send_flags_t flags)
{
    while (!g_stop_requested) {
        auto part = zlink::message_t::from (buffer);
        int rc;
        if (perf::multi::measurement_part_count () == 2) {
            auto tail = perf::multi::measurement_empty_part ();
            rc = publisher.publish (k_topic, part, tail, static_cast<int> (flags));
        } else {
            rc = publisher.publish (k_topic, part, static_cast<int> (flags));
        }
        if (rc == 0)
            return true;
        if (errno == EINTR)
            continue;
        if (errno != EAGAIN && errno != EWOULDBLOCK)
            return false;
        zlink::poller_t writable;
        publisher.poller_add (writable, zlink::poll_event_flag_t::pollout);
        zlink::poll_event_t event;
        while (!g_stop_requested) {
            try {
                if (writable.wait (&event, 1, std::chrono::milliseconds (100))
                    && perf::poll_event_has (event.revents, zlink::poll_event_flag_t::pollout))
                    break;
            }
            catch (const zlink::binding_error_t &error) {
                if (error.internal_errno () != EINTR)
                    throw;
            }
        }
    }
    return false;
}

bool publish_stop_token (::perf::socket_t &publisher, size_t size, uint32_t run,
                         perf_metric::phase_t phase)
{
    std::vector<uint8_t> marker (perf_metric::header_size ());
    return perf_metric::stamp_payload (marker.data (), marker.size (), run, phase, size, 0, 0)
           && publish_record (publisher, marker, zlink::send_flags_t::none);
}

bool run_phase (::perf::socket_t &publisher,
                size_t msg_size,
                uint32_t run_id,
                uint64_t &seq,
                perf_metric::phase_t phase,
                std::chrono::steady_clock::duration duration,
                bool send_active,
                uint64_t *active_sends = NULL,
                perf_multi_measurement::schedule_t *schedule = NULL,
                const std::atomic<uint64_t> *caught_up_ns = NULL)
{
    if (duration <= std::chrono::steady_clock::duration::zero ())
        return true;

    if (!send_active)
        return true;

    try {
        const size_t send_size = std::max<size_t> (static_cast<size_t> (1), msg_size);
        std::vector<uint8_t> buffer (send_size, 's');
        const auto duration_ns = static_cast<uint64_t> (
          std::chrono::duration_cast<std::chrono::nanoseconds> (duration).count ());
        const uint64_t deadline_ns = (schedule ? schedule->epoch_ns : perf_metric::now_ns ()) + duration_ns;
        for (;;) {
            const uint64_t now_ns = static_cast<uint64_t> (perf_metric::now_ns ());
            const uint64_t caught_up =
              caught_up_ns ? caught_up_ns->load (std::memory_order_acquire) : 0;
            const uint64_t end_ns =
              caught_up != 0 ? std::min (deadline_ns, caught_up + duration_ns / 2) : deadline_ns;
            if (now_ns >= end_ns)
                break;
            if (schedule && !schedule->due (now_ns)) {
                const auto wait = schedule->wait_until_due_ms (now_ns, end_ns);
                try {
                    if (wait.count ())
                        zlink::poll (nullptr, 0, wait);
                }
                catch (const zlink::binding_error_t &error) {
                    if (error.internal_errno () != EINTR)
                        throw;
                }
                continue;
            }
            const perf_metric::phase_t message_phase =
              schedule && (!caught_up || now_ns < caught_up) ? perf_metric::phase_warmup : phase;
            if (!perf_metric::stamp_payload (buffer.data (), send_size, run_id, message_phase,
                                             msg_size, seq++, perf_metric::now_ns ()))
                return false;
            if (!publish_record (publisher, buffer, zlink::send_flags_t::dontwait))
                return false;
            if (schedule)
                schedule->accepted (static_cast<uint64_t> (perf_metric::now_ns ()));
            else if (active_sends)
                ++*active_sends;
        }

        return true;
    }
    catch (const zlink::binding_error_t &) {
        return false;
    }
}

} // namespace

bool perf_pubsub_server (const std::string &lib_name, const std::string &transport, size_t msg_size)
{
    perf::multi::set_perf_pattern_env ("PUBSUB");

    if (!perf::multi::is_supported_transport (transport)) {
        std::cout << "UNSUPPORTED," << lib_name << ",PUBSUB," << transport << std::endl;
        return true;
    }

    const perf::multi::multi_bench_settings_t settings =
      perf::multi::resolve_multi_bench_settings ();

    perf::multi::ctx_guard_t ctx;
    perf::multi::socket_guard_t publisher (ctx, zlink::socket_type::pub);
    if (!publisher.valid ())
        return false;

    perf::multi::apply_benchmark_socket_options (publisher.sock (), settings, transport);
    const auto nodrop = perf::multi::parse_positive_env ("PERF_MULTI_PUBSUB_XPUB_NODROP", 0);
    if (publisher.sock ().set (perf::pub_option_key_t<int> (perf::pub_option::nodrop), nodrop) != 0)
        return false;
    if (!perf::multi::setup_tls_server (publisher.sock (), transport))
        return false;

    const std::string endpoint = perf::multi::bind_and_resolve_endpoint (
      publisher.sock (), transport, "cpp_multi_pubsub", settings.server_bind_port);
    if (endpoint.empty ())
        return false;

    perf::multi::print_ready (endpoint);

    if (!wait_for_start_signal (msg_size)) {
        std::cerr << "PUBSUB_SERVER_FAIL,stage=start_signal,transport=" << transport
                  << ",size=" << msg_size << std::endl;
        return false;
    }

    perf::multi::apply_benchmark_hwm (publisher.sock (), settings.hwm, settings.hwm);
    if (!perf::multi::recalculate_auto_hwm (ctx))
        return false;
    perf::multi::emit_auto_hwm_detail (publisher.sock (), "server", "server", transport, msg_size,
                                       "pub");

    const uint32_t run_id = 1U;
    uint64_t seq = 1;
    uint64_t active_sends = 0;

    if (!run_phase (publisher.sock (), msg_size, run_id, seq, perf_metric::phase_active,
                    std::chrono::seconds (std::max (1, settings.duration_seconds)), true,
                    &active_sends))
        return false;

    if (!publish_stop_token (publisher.sock (), msg_size, run_id, perf_metric::phase_active))
        return false;

    std::cout << "PHASE_DONE," << msg_size << ',' << static_cast<int> (perf_metric::phase_active)
              << std::endl;
    size_t active_received = 0;
    if (!perf::multi::wait_for_size_count_from_stdin (msg_size, "PHASE_PACED,", &active_received))
        return false;
    const uint64_t epoch = static_cast<uint64_t> (perf_metric::now_ns ());
    perf_multi_measurement::schedule_t schedule (
      perf_multi_measurement::target_rate (active_received,
                                           static_cast<double> (settings.duration_seconds)),
      epoch);
    if (schedule.rate <= 0.0)
        return false;
    std::atomic<uint64_t> caught_up_ns (0);
    std::atomic<uint64_t> paced_received (0);
    std::thread phase_input ([&] {
        std::string line;
        while (std::getline (std::cin, line)) {
            size_t size = 0;
            size_t count = 0;
            if (perf::multi::parse_size_command_line (line, "PHASE_CATCHUP,", &size)
                && size == msg_size) {
                const uint64_t now = static_cast<uint64_t> (perf_metric::now_ns ());
                if (now <= epoch
                             + static_cast<uint64_t> (settings.latency_duration_seconds)
                                 * 1000000000ULL)
                    caught_up_ns.store (now, std::memory_order_release);
            } else if (perf::multi::parse_size_count_command_line (line, "PHASE_COMPLETE,", &size,
                                                                   &count, true)
                       && size == msg_size) {
                paced_received.store (count, std::memory_order_release);
                break;
            } else if (line == "STOP" || line == "QUIT")
                break;
        }
    });
    const bool paced_ok =
      run_phase (publisher.sock (), msg_size, run_id, seq, perf_metric::phase_latency,
                 std::chrono::seconds (2 * settings.latency_duration_seconds), true, NULL,
                 &schedule, &caught_up_ns);
    const bool stop_ok = paced_ok && publish_stop_token (publisher.sock (), msg_size, run_id, perf_metric::phase_latency);
    std::cout << "PHASE_DONE," << msg_size << ',' << static_cast<int> (perf_metric::phase_latency)
              << std::endl;
    phase_input.join ();
    perf_multi_measurement::print_diagnostic (
      "PUBSUB", msg_size, active_sends, settings.duration_seconds, schedule, active_received,
      paced_received.load () / static_cast<double> (settings.latency_duration_seconds),
      caught_up_ns.load () != 0,
      caught_up_ns.load () != 0 ? (caught_up_ns.load () - epoch) / 1e9 : -1.0);
    std::cout << "REFERENCE," << lib_name << ",PUBSUB," << transport << ',' << msg_size
              << ",sender_late," << schedule.late_count << std::endl;
    return paced_ok && stop_ok;
}

int main (int argc, char **argv)
{
    if (argc < 4) {
        std::cerr << "usage: <lib_name> <transport> <size>" << std::endl;
        return 1;
    }

    const std::string lib_name = argv[1];
    const std::string transport = argv[2];
    const size_t size = static_cast<size_t> (std::strtoull (argv[3], NULL, 10));
    if (size == 0)
        return 1;

    install_signal_handlers ();
    return perf_pubsub_server (lib_name, transport, size) ? 0 : 1;
}
