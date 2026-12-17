#include "../common/bench_common_zlink.hpp"
#include "../common/bench_single_window.hpp"
#include <algorithm>
#include <vector>

namespace
{

inline int recv_router_header_flags (void *router,
                                     size_t payload_size,
                                     int flags,
                                     perf_single_metric::header_t *header_out,
                                     bool *header_ok_out)
{
    if (!router)
        return -1;

    if (header_ok_out)
        *header_ok_out = false;

    zlink_routing_id_t source_rid;
    zlink_msg_t part;
    if (bench_recv_single_part_routed (router, &part, &source_rid, flags) < 0) {
        const int err = zlink_errno ();
        return err == EAGAIN || err == EINTR ? 0 : -1;
    }

    const size_t actual_size = zlink_msg_size (&part);
    const bool size_ok = actual_size == payload_size;
    bool header_ok = false;

    if (size_ok) {
        if (header_out) {
            header_ok = perf_single_metric::decode_payload_header (zlink_msg_data (&part),
                                                                   actual_size, header_out);
        } else {
            header_ok = true;
        }
    }

    ::zlink_msg_close (&part);

    if (!size_ok)
        return -1;

    if (header_ok_out)
        *header_ok_out = header_ok;

    return 1;
}

inline bool setup_dealer_router_session (void *router,
                                         void *dealer,
                                         const std::string &transport,
                                         const std::string &pair_id,
                                         size_t msg_size)
{
    if (!router || !dealer)
        return false;

    zlink_set_routing_id (dealer, "CLIENT", 6);
    if (!setup_connected_pair (router, dealer, transport, pair_id, msg_size))
        return false;

    const int timeout_ms = resolve_single_recv_timeout_ms ();
    set_sockopt_int (router, ZLINK_OPT_RCVTIMEO, timeout_ms, "ZLINK_OPT_RCVTIMEO");
    set_sockopt_int (dealer, ZLINK_OPT_RCVTIMEO, timeout_ms, "ZLINK_OPT_RCVTIMEO");
    return true;
}

inline bool run_oneway_phase (void *dealer,
                              void *router,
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
    if (!dealer || !router || !payload || !seq || !out_received)
        return false;

    const bool active_phase = phase == perf_single_metric::phase_active;
    auto send = [&] {
        zlink_msg_t part;
        if (bench_msg_init_copy (&part, payload->data (), payload_size) != 0)
            return false;
        return bench_send_single_part (dealer, &part, ZLINK_SEND_FLAGS_NONE) >= 0;
    };
    auto receive = [&] (perf_single_metric::header_t *header, bool *valid) {
        return recv_router_header_flags (router, payload_size, 0, header, valid);
    };
    const size_t batch_size = single_batch_size (
      payload_size, resolve_single_socket_hwm (true), resolve_single_socket_hwm (false));
    return run_bench_oneway_window<latency_stats_builder_t> (
      *payload, msg_size, run_id, *seq, phase, active_phase ? duration_s : warmup_s,
      batch_size, send, receive, *out_received, out_latency);
}

} // namespace

bool run_dealer_router (const std::string &transport, size_t msg_size, const std::string &lib_name)
{
    if (!transport_available (transport))
        return false;

    ctx_guard_t ctx;
    if (!ctx.valid ()) {
        return false;
    }

    socket_guard_t router (ctx.get (), ZLINK_SOCKET_ROUTER);
    socket_guard_t dealer (ctx.get (), ZLINK_SOCKET_DEALER);
    if (!router.valid () || !dealer.valid ()) {
        return false;
    }

    if (!setup_dealer_router_session (router.get (), dealer.get (), transport,
                                      lib_name + "_dealer_router", msg_size)) {
        return false;
    }

    const size_t payload_size = std::max<size_t> (msg_size, perf_single_metric::header_size ());
    std::vector<char> payload (payload_size, 'a');

    const uint32_t run_id = static_cast<uint32_t> (perf_single_metric::now_us ());
    uint64_t seq = 1;

    unsigned long long warmup_received = 0;
    const int warmup_s = resolve_single_warmup_seconds ();
    if (!run_oneway_phase (dealer.get (), router.get (), &payload, payload_size, msg_size, run_id,
                           &seq, perf_single_metric::phase_warmup, warmup_s, 0,
                           &warmup_received, NULL)) {
        return false;
    }

    const int duration_s = std::max (1, resolve_single_duration_seconds ());
    unsigned long long received = 0;
    latency_stats_t latency_stats;
    if (!run_oneway_phase (dealer.get (), router.get (), &payload, payload_size, msg_size, run_id,
                           &seq, perf_single_metric::phase_active, 0, duration_s,
                           &received, &latency_stats)) {
        return false;
    }

    const double throughput = static_cast<double> (received) / static_cast<double> (duration_s);

    print_result (lib_name, "DEALER_ROUTER", transport, msg_size, throughput, latency_stats.mean_us,
                  latency_stats.p95_us, latency_stats.p99_us);
    return true;
}

int main (int argc, char **argv)
{
    return run_standard_bench_main (argc, argv, run_dealer_router);
}
