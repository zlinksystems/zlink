#include "../common/perf_common.hpp"
#include "../common/perf_common_multi.hpp"
#include "../common/perf_multi_client_helpers.hpp"
#include "../common/perf_multi_handshake.hpp"
#include "../common/perf_multi_metric_header.hpp"
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <mutex>
#include <set>
#include <string>
#include <vector>

namespace
{

static const char *k_pattern = "DEALER_DEALER";
static const char *k_token = "dealer_dealer";
static const zlink_socket_type_t k_server_socket_type = ZLINK_SOCKET_DEALER;

using perf_multi_client::normalize_latency_stats;

enum recv_result_t
{
    recv_ok = 0,
    recv_none = 1,
    recv_fatal = 2,
    recv_stop = 3
};

inline bool decode_and_match_header (const zlink_msg_t *msg,
                                     size_t expected_msg_size,
                                     uint32_t expected_run_id,
                                     perf_multi_metric::phase_t expected_phase,
                                     perf_multi_metric::header_t *header_out)
{
    if (!msg || !header_out)
        return false;

    if (!perf_multi_metric::decode_payload_header (zlink_msg_data (const_cast<zlink_msg_t *> (msg)),
                                                   zlink_msg_size (const_cast<zlink_msg_t *> (msg)),
                                                   header_out)) {
        return false;
    }

    return header_out->magic == perf_multi_metric::k_magic && header_out->run_id == expected_run_id
           && header_out->phase == static_cast<uint32_t> (expected_phase)
           && header_out->msg_size == static_cast<uint32_t> (expected_msg_size);
}

inline recv_result_t receive_one_message (void *server,
                                          int flags,
                                          size_t expected_msg_size,
                                          uint32_t expected_run_id,
                                          perf_multi_metric::phase_t expected_phase,
                                          bool *detail_emitted,
                                          const std::string *transport,
                                          bool count_message,
                                          bool collect_latency,
                                          long *message_count,
                                          double *lat_sum,
                                          long *lat_count,
                                          bench_latency_sampler_t *lat_samples)
{
    if (!server)
        return recv_fatal;

    const zlink_routing_id_t *source_rid = NULL;
    zlink_msg_t parts[2];
    size_t part_count = 0;
    const int rc = zlink_recv (server, &source_rid, parts, 2u, &part_count,
                               static_cast<zlink_recv_flags_t> (flags));
    if (rc != 0) {
        const int err = zlink_errno ();
        if (err == EAGAIN || err == EINTR || err == ETIMEDOUT)
            return recv_none;
        if (bench_transition_debug_enabled ()) {
            std::cerr << "[multi-dealer-dealer-server] recv fatal err=" << err
                      << " size=" << expected_msg_size << " run=" << expected_run_id
                      << " phase=" << static_cast<unsigned int> (expected_phase) << std::endl;
        }
        return recv_fatal;
    }
    zlink_msg_t &part = parts[0];

    if (source_rid) {
        if (bench_transition_debug_enabled ()) {
            std::cerr << "[multi-dealer-dealer-server] unexpected recv metadata"
                      << " rid=" << (source_rid ? 1 : 0)
                      << " part_count=" << part_count
                      << " size=" << expected_msg_size << " run=" << expected_run_id
                      << " phase=" << static_cast<unsigned int> (expected_phase) << std::endl;
        }
        zlink_multipart_close (parts, part_count);
        return recv_fatal;
    }

    if (is_stop_token_message (part)) {
        if (part_count != 1u) {
            zlink_multipart_close (parts, part_count);
            return recv_fatal;
        }
        zlink_multipart_close (parts, part_count);
        return recv_stop;
    }
    if (!perf_zlink_measurement_parts_valid (parts, part_count)) {
        zlink_multipart_close (parts, part_count);
        return recv_fatal;
    }

    perf_multi_metric::header_t header = {};
    const bool matched =
      decode_and_match_header (&part, expected_msg_size, expected_run_id, expected_phase, &header);

    if (!matched && bench_debug_enabled ()) {
        std::cerr << "[multi-dealer-dealer-server] header mismatch expected_size="
                  << expected_msg_size << " expected_run=" << expected_run_id
                  << " expected_phase=" << static_cast<unsigned int> (expected_phase)
                  << " got_magic=" << header.magic << " got_run=" << header.run_id
                  << " got_phase=" << static_cast<unsigned int> (header.phase)
                  << " got_size=" << header.msg_size << std::endl;
    }
    const bool paced_warmup =
      expected_phase == perf_multi_metric::phase_latency
      && perf_multi_metric::is_expected (header, expected_run_id, perf_multi_metric::phase_warmup,
                                         expected_msg_size);
    if ((matched || paced_warmup) && count_message && message_count)
        (*message_count)++;
    if (matched && detail_emitted && !*detail_emitted && transport) {
        perf_print_auto_hwm_snapshot (server, false, "server", *transport, true, expected_msg_size,
                                      k_server_socket_type);
        *detail_emitted = true;
    }

    if (matched && collect_latency && lat_sum && lat_count) {
        const uint64_t now_ns = perf_multi_metric::now_ns ();
        if (header.sent_ts_ns > 0 && now_ns >= header.sent_ts_ns) {
            const double sample_ns = static_cast<double> (now_ns - header.sent_ts_ns);
            *lat_sum += sample_ns;
            (*lat_count)++;
            if (lat_samples)
                lat_samples->add (sample_ns);
        }
    }

    zlink_multipart_close (parts, part_count);
    return recv_ok;
}

inline bool run_receive_window (void *server,
                                size_t expected_msg_size,
                                uint32_t expected_run_id,
                                perf_multi_metric::phase_t expected_phase,
                                bool *detail_emitted,
                                const std::string *transport,
                                double measure_seconds,
                                bool count_message,
                                bool collect_latency,
                                long *message_count,
                                double *lat_sum,
                                long *lat_count,
                                bench_latency_sampler_t *lat_samples,
                                size_t expected_stop_count,
                                uint64_t *paced_received = NULL)
{
    if (!server)
        return false;
    if (measure_seconds <= 0.0)
        return true;

    const auto deadline = std::chrono::steady_clock::now ()
                          + std::chrono::duration_cast<std::chrono::steady_clock::duration> (
                            std::chrono::duration<double> (measure_seconds));
    const double drain_seconds = expected_msg_size >= 65536 ? std::max (10.0, measure_seconds * 2.0)
                                                            : std::max (2.0, measure_seconds);
    const auto drain_deadline = deadline
                                + std::chrono::duration_cast<std::chrono::steady_clock::duration> (
                                  std::chrono::duration<double> (drain_seconds));
    const auto sample_start = deadline - std::chrono::duration<double> (measure_seconds - 0.5);
    size_t stop_count = 0;
    while (!perf_stop_requested ().load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < drain_deadline) {
        const bool in_window = std::chrono::steady_clock::now () < deadline;
        long window_received = 0;
        const recv_result_t status = receive_one_message (
          server, ZLINK_DONTWAIT, expected_msg_size, expected_run_id, expected_phase,
          detail_emitted, transport, in_window && (count_message || paced_received),
          collect_latency, &window_received, lat_sum, lat_count, lat_samples);
        if (message_count)
            *message_count += window_received;
        if (paced_received && std::chrono::steady_clock::now () >= sample_start)
            *paced_received += window_received;
        if (status == recv_fatal)
            return false;
        if (status == recv_stop && ++stop_count == expected_stop_count)
            return true;
        if (status == recv_none) {
            zlink_pollitem_t item = {server, 0, ZLINK_POLLIN, 0};
            if (perf_socket_poll (&item, 1, 10) < 0 && zlink_errno () != EINTR)
                return false;
        }
    }
    errno = ETIMEDOUT;
    return false;
}

inline bool run_one_size_benchmark (void *server,
                                    const multi_bench_settings_t &settings,
                                    size_t msg_size,
                                    uint32_t run_id,
                                    const std::string &lib_name,
                                    const std::string &transport)
{
    const double active_s = static_cast<double> (std::max (1, settings.duration_seconds));

    long recv_count = 0;
    double lat_sum = 0.0;
    long lat_count = 0;
    bench_latency_sampler_t lat_samples;
    bool detail_emitted = false;
    const bool active_ok = run_receive_window (
      server, msg_size, run_id, perf_multi_metric::phase_active, &detail_emitted, &transport,
      active_s, true, false, &recv_count, &lat_sum, &lat_count, &lat_samples, settings.clients);
    if (!active_ok || recv_count <= 0) {
        if (bench_transition_debug_enabled ()) {
            std::cerr << "[multi-dealer-dealer-server] active failed size=" << msg_size
                      << " run=" << run_id << std::endl;
        }
        return false;
    }

    std::cout << "PHASE_DRAINED," << msg_size << ',' << recv_count << std::endl;
    lat_sum = 0.0;
    lat_count = 0;
    lat_samples.reset ();
    uint64_t paced_received = 0;
    if (!run_receive_window (server, msg_size, run_id, perf_multi_metric::phase_latency,
                             &detail_emitted, &transport, settings.latency_duration_seconds + 0.5,
                             false, true, NULL, &lat_sum, &lat_count, &lat_samples,
                             settings.clients, &paced_received))
        return false;

    bench_latency_stats_t latency;
    normalize_latency_stats (lat_sum, lat_count, &lat_samples, &latency);

    const double throughput = static_cast<double> (recv_count)
                              / static_cast<double> (std::max (1, settings.duration_seconds));

    print_result (lib_name, k_pattern, transport, msg_size, throughput, latency);
    std::cout << "PHASE_COMPLETE," << msg_size << ',' << paced_received << std::endl;

    return true;
}

struct runner_stop_wait_state_t
{
    runner_stop_wait_state_t () : done (false) {}

    std::mutex lock;
    std::condition_variable changed;
    bool done;
};

inline void wait_for_runner_stop_or_eof_bounded ()
{
    const std::shared_ptr<runner_stop_wait_state_t> state (
      new runner_stop_wait_state_t ());
    std::thread watcher ([state] () {
        std::string line;
        while (std::getline (std::cin, line)) {
            if (line == "STOP" || line == "QUIT")
                break;
        }
        {
            std::lock_guard<std::mutex> guard (state->lock);
            state->done = true;
        }
        state->changed.notify_one ();
    });

    const int wait_ms = perf_stop_send_timeout_ms () * perf_stop_send_max_attempts ();
    std::unique_lock<std::mutex> guard (state->lock);
    const bool done = state->changed.wait_for (
      guard, std::chrono::milliseconds (wait_ms), [state] () { return state->done; });
    guard.unlock ();
    if (done)
        watcher.join ();
    else
        watcher.detach ();
}

inline int run_server_benchmark (const std::string &lib_name, const std::string &transport)
{
    set_perf_multi_pattern_env (k_pattern);

    if (!is_supported_transport (transport)) {
        std::cout << "UNSUPPORTED," << lib_name << "," << k_pattern << "," << transport
                  << std::endl;
        return 0;
    }

    if (!transport_available (transport)) {
        std::cerr << "transport unavailable: " << transport << std::endl;
        return 1;
    }

    ctx_guard_t ctx;
    if (!ctx.valid ())
        return 1;

    void *server = zlink_socket (ctx.get (), k_server_socket_type);
    if (!server)
        return 1;

    const multi_bench_settings_t settings = resolve_multi_bench_settings ();
    apply_benchmark_socket_options (server, settings.hwm, transport, k_server_socket_type, 0,
                                    false);

    if (!setup_tls_server (server, transport)) {
        zlink_close (server);
        return 1;
    }

    const std::string endpoint =
      bind_server_endpoint (server, transport, lib_name + std::string ("_") + k_token + "_server");
    if (endpoint.empty ()) {
        zlink_close (server);
        return 1;
    }

    perf_stop_requested ().store (false, std::memory_order_release);
    install_perf_signal_handlers ();

    std::vector<size_t> sizes = resolve_bench_msg_sizes (64);
    if (sizes.empty ())
        sizes.push_back (64);
    std::cout << "READY," << endpoint << std::endl;

    bool ok = true;
    for (size_t si = 0; si < sizes.size (); ++si) {
        if (perf_stop_requested ().load (std::memory_order_acquire)) {
            ok = false;
            break;
        }

        if (bench_transition_debug_enabled ()) {
            std::cerr << "[multi-dealer-dealer-server] wait start size=" << sizes[si] << std::endl;
        }
        apply_benchmark_hwm (server, settings.hwm);
        if (!perf_multi_handshake::wait_for_start_from_stdin (sizes[si])) {
            if (bench_transition_debug_enabled ()) {
                std::cerr << "[multi-dealer-dealer-server] start gate failed size=" << sizes[si]
                          << std::endl;
            }
            ok = false;
            break;
        }
        if (zlink_ctx_auto_hwm_recalculate (ctx.get ()) != ZLINK_CONFIG_OK) {
            if (bench_debug_enabled ()) {
                std::cerr << "[multi-dealer-dealer-server] ctx auto-hwm recalc failed err="
                          << zlink_errno () << std::endl;
            }
            ok = false;
            break;
        }
        if (bench_transition_debug_enabled ()) {
            std::cerr << "[multi-dealer-dealer-server] start size=" << sizes[si] << std::endl;
        }

        const uint32_t run_id = static_cast<uint32_t> (si + 1);
        if (!run_one_size_benchmark (server, settings, sizes[si], run_id, lib_name, transport)) {
            ok = false;
            break;
        }
    }

    if (ok)
        wait_for_runner_stop_or_eof_bounded ();

    perf_stop_requested ().store (true, std::memory_order_release);
    zlink_close (server);

    return ok ? 0 : 1;
}

} // namespace

int main (int argc, char **argv)
{
    if (argc < 3)
        return 1;
    if (!multi_perf_validate_recv_mode_for_pattern (k_pattern))
        return 1;

    const std::string lib_name = argv[1];
    const std::string transport = argv[2];
    return run_server_benchmark (lib_name, transport);
}
