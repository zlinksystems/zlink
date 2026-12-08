#include "bench_zlink_multi.hpp"
#include "perf_multi_metric_header.hpp"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace
{

static const char *k_pattern = "MULTI_DEALER_DEALER";
static const int k_client_socket_type = ZLINK_SOCKET_DEALER;

static std::atomic<bool> g_stop_requested (false);

namespace client = perf_multi_client;

inline void on_signal (int)
{
    g_stop_requested.store (true, std::memory_order_release);
}

inline void install_signal_handlers ()
{
    std::signal (SIGINT, on_signal);
#if defined(SIGTERM)
    std::signal (SIGTERM, on_signal);
#endif
}

bool submit_one_part (client::send_wait_tracker_t &tracker, client::send_wait_slot_t &slot)
{
    zlink_msg_t part;
    if (zlink_msg_init_size (&part, slot.retained_payload.size ()) != 0)
        return false;
    std::memcpy (zlink_msg_data (&part), slot.retained_payload.data (),
                 slot.retained_payload.size ());

    const bool was_retained = slot.retained;
    const zlink_submit_result_t rc =
      zlink_send (slot.socket, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, slot.socket, &slot.wait_token);
    const client::send_status_t status = client::classify_send_result (rc, zlink_errno (), slot.wait_token);
    if (status == client::send_error)
        return false;
    if (status == client::send_ok) {
        client::clear_retained_send (&slot);
    } else {
        slot.retained = true;
        slot.retry_ready = false;
        slot.pollout_suppressed = false;
    }
    return (!was_retained && !slot.retained)
           || client::update_tracker_slot_events (&tracker, &slot);
}

bool run_send_window (client::send_wait_tracker_t &tracker,
                      size_t payload_size,
                      uint32_t run_id,
                      perf_multi_metric::phase_t phase,
                      size_t msg_size,
                      int duration_seconds,
                      uint64_t *seq)
{
    const auto deadline = std::chrono::steady_clock::now ()
                          + std::chrono::seconds (duration_seconds);
    while (!g_stop_requested.load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < deadline) {
        bool has_unblocked_sender = false;
        for (client::send_wait_slot_t &slot : tracker.slots) {
            if (slot.retained && !slot.retry_ready)
                continue;
            if (!slot.retained) {
                slot.retained_payload.resize (payload_size);
                if (!perf_multi_metric::stamp_payload (
                      slot.retained_payload.data (), payload_size, run_id, phase, msg_size,
                      (*seq)++, perf_multi_metric::now_ns ())) {
                    return false;
                }
            }
            if (!submit_one_part (tracker, slot))
                return false;
            has_unblocked_sender |= !slot.retained;
        }

        const int timeout_ms = has_unblocked_sender ? 0 : client::remaining_poll_timeout_ms (deadline);
        const int event_count = zlink_poller_wait (tracker.poller, tracker.events.data (),
                                                   static_cast<int> (tracker.events.size ()),
                                                   timeout_ms, NULL);
        if (event_count < 0 && zlink_errno () != EAGAIN && zlink_errno () != EINTR)
            return false;
        for (int i = 0; i < event_count; ++i) {
            client::send_wait_slot_t *slot = client::tracker_event_slot (tracker.events[i]);
            if (!slot || !client::drain_writable_completions (slot, true)
                || !client::update_tracker_slot_events (&tracker, slot)) {
                return false;
            }
        }
    }
    return !g_stop_requested.load (std::memory_order_acquire);
}

inline bool run_single_size_case (const std::vector<void *> &sockets,
                                  const multi_bench_settings_t &settings,
                                  size_t msg_size,
                                  uint32_t run_id,
                                  bench_multi_resource_metrics_t *metrics)
{
    const size_t payload_size = std::max<size_t> (msg_size, perf_multi_metric::header_size ());
    const int warmup_s = resolve_comparison_warmup_seconds ();
    const int active_s = settings.duration_seconds;

    client::send_wait_tracker_t tracker;
    if (!client::create_send_wait_tracker (sockets, 0, &tracker))
        return false;

    uint64_t seq = 1;
    if (!run_send_window (tracker, payload_size, run_id, perf_multi_metric::phase_warmup, msg_size,
                          warmup_s, &seq)) {
        return false;
    }

    const bench_multi_cpu_sample_t sample_start = bench_multi_capture_cpu_sample ();
    if (!run_send_window (tracker, payload_size, run_id, perf_multi_metric::phase_active, msg_size,
                          active_s, &seq)) {
        return false;
    }

    *metrics = bench_multi_finish_resource_probe (sample_start);
    return true;
}

inline int run_client_benchmark (const std::string &lib_name,
                                 const std::string &transport,
                                 const std::string &endpoint,
                                 size_t fallback_size)
{
    set_perf_multi_pattern_env (k_pattern);

    if (!perf_multi_client::is_supported_transport (transport)) {
        std::cout << "UNSUPPORTED," << lib_name << "," << k_pattern << "," << transport
                  << std::endl;
        return 0;
    }

    if (!transport_available (transport)) {
        std::cerr << "transport unavailable: " << transport << std::endl;
        return 1;
    }

    const multi_bench_settings_t settings = resolve_multi_bench_settings ();
    const std::vector<size_t> msg_sizes = client::resolve_case_msg_sizes (fallback_size);

    ctx_guard_t ctx;
    if (!ctx.valid ())
        return 1;

    std::vector<void *> sockets;
    if (!create_connected_comparison_clients (ctx, transport, endpoint, settings,
                                               k_client_socket_type, fallback_size, &sockets,
                                               true)) {
        if (bench_debug_enabled ())
            std::cerr << "[multi-dealer-dealer-client] create sockets failed" << std::endl;
        client::close_client_sockets (&sockets);
        return 1;
    }

    g_stop_requested.store (false, std::memory_order_release);
    install_signal_handlers ();

    for (size_t si = 0; si < msg_sizes.size (); ++si) {
        if (g_stop_requested.load (std::memory_order_acquire)) {
            client::close_client_sockets (&sockets);
            return 1;
        }

        const uint32_t run_id = static_cast<uint32_t> (si + 1);
        std::cout << "CLIENT_READY," << msg_sizes[si] << std::endl;
        bench_multi_resource_metrics_t metrics;
        if (!run_single_size_case (sockets, settings, msg_sizes[si], run_id, &metrics)) {
            if (bench_debug_enabled ())
                std::cerr << "[multi-dealer-dealer-client] size case failed size=" << msg_sizes[si]
                          << std::endl;
            client::close_client_sockets (&sockets);
            return 1;
        }
        print_comparison_client_resources (lib_name, k_pattern, transport, msg_sizes[si], metrics);
        std::cout << "CLIENT_DONE," << msg_sizes[si] << std::endl;
    }

    client::close_client_sockets (&sockets);
    return 0;
}

} // namespace

int main (int argc, char **argv)
{
    if (argc < 4)
        return 1;
    if (!multi_perf_validate_recv_mode_for_pattern (k_pattern))
        return 1;

    const std::string lib_name = argv[1];
    const std::string transport = argv[2];
    const size_t fallback_size = static_cast<size_t> (std::strtoull (argv[3], NULL, 10));

    std::string endpoint;
    if (!client::parse_endpoint_arg (argc, argv, &endpoint)) {
        std::cerr << "missing --endpoint" << std::endl;
        return 1;
    }

    return run_client_benchmark (lib_name, transport, endpoint, fallback_size);
}
