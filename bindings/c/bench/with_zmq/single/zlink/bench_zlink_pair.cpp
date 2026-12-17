#include "../common/bench_common_zlink.hpp"
#include "../common/bench_single_window.hpp"
#include <algorithm>
#include <vector>

namespace
{

inline bool run_oneway_phase (void *sender,
                              void *receiver,
                              std::vector<char> *payload,
                              size_t payload_size,
                              size_t msg_size,
                              uint32_t run_id,
                              uint64_t *seq,
                              perf_single_metric::phase_t phase,
                              int warmup_s,
                              int duration_s,
                              unsigned long long *out_received,
                              latency_stats_t *out_latency)
{
    if (!sender || !receiver || !payload || !seq || !out_received)
        return false;

    const bool active_phase = phase == perf_single_metric::phase_active;
    auto send = [&] {
        zlink_msg_t part;
        if (bench_msg_init_copy (&part, payload->data (), payload_size) != 0)
            return false;
        return bench_send_single_part (sender, &part, ZLINK_SEND_FLAGS_NONE) >= 0;
    };
    auto receive = [&] (perf_single_metric::header_t *header, bool *valid) {
        return recv_single_part_header_flags (receiver, payload_size, 0, header, valid);
    };
    const size_t batch_size = single_batch_size (
      payload_size, resolve_single_socket_hwm (true), resolve_single_socket_hwm (false));
    return run_bench_oneway_window<latency_stats_builder_t> (
      *payload, msg_size, run_id, *seq, phase, active_phase ? duration_s : warmup_s,
      batch_size, send, receive, *out_received, out_latency);
}

} // namespace

bool run_pair (const std::string &transport, size_t msg_size, const std::string &lib_name)
{
    if (!transport_available (transport))
        return false;

    ctx_guard_t ctx;
    if (!ctx.valid ()) {
        return false;
    }

    socket_guard_t s_bind (ctx.get (), ZLINK_SOCKET_PAIR);
    socket_guard_t s_conn (ctx.get (), ZLINK_SOCKET_PAIR);
    if (!s_bind.valid () || !s_conn.valid ()) {
        return false;
    }

    int nodelay = 1;
    set_sockopt_int (s_bind.get (), ZLINK_OPT_TCP_NODELAY, nodelay, "ZLINK_OPT_TCP_NODELAY");
    set_sockopt_int (s_conn.get (), ZLINK_OPT_TCP_NODELAY, nodelay, "ZLINK_OPT_TCP_NODELAY");

    if (!setup_connected_pair (s_bind.get (), s_conn.get (), transport, lib_name + "_pair", msg_size)) {
        return false;
    }

    const int recv_timeout_ms = resolve_single_recv_timeout_ms ();
    set_sockopt_int (s_bind.get (), ZLINK_OPT_RCVTIMEO, recv_timeout_ms, "ZLINK_OPT_RCVTIMEO");
    set_sockopt_int (s_conn.get (), ZLINK_OPT_RCVTIMEO, recv_timeout_ms, "ZLINK_OPT_RCVTIMEO");

    const size_t payload_size = std::max<size_t> (msg_size, perf_single_metric::header_size ());
    std::vector<char> payload (payload_size, 'a');

    const uint32_t run_id = static_cast<uint32_t> (perf_single_metric::now_us ());
    uint64_t seq = 1;

    unsigned long long warmup_received = 0;
    const int warmup_s = resolve_single_warmup_seconds ();
    if (!run_oneway_phase (s_conn.get (), s_bind.get (), &payload, payload_size, msg_size, run_id,
                           &seq, perf_single_metric::phase_warmup, warmup_s, 0,
                           &warmup_received, NULL)) {
        return false;
    }

    const int duration_s = std::max (1, resolve_single_duration_seconds ());
    unsigned long long received = 0;
    latency_stats_t latency_stats;
    if (!run_oneway_phase (s_conn.get (), s_bind.get (), &payload, payload_size, msg_size, run_id,
                           &seq, perf_single_metric::phase_active, 0, duration_s,
                           &received, &latency_stats)) {
        return false;
    }

    const double throughput = static_cast<double> (received) / static_cast<double> (duration_s);

    print_result (lib_name, "PAIR", transport, msg_size, throughput, latency_stats.mean_us,
                  latency_stats.p95_us, latency_stats.p99_us);
    return true;
}

int main (int argc, char **argv)
{
    return run_standard_bench_main (argc, argv, run_pair);
}
