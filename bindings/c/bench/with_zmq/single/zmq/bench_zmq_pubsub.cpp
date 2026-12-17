#include "../common/bench_common.hpp"
#include "../common/bench_single_window.hpp"
#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <vector>

namespace
{

inline int resolve_pubsub_xpub_nodrop_opt ()
{
    const char *env = std::getenv ("PERF_SINGLE_PUBSUB_XPUB_NODROP");
    if (!env || !*env)
        return 1;

    if (std::strcmp (env, "1") == 0 || std::strcmp (env, "true") == 0
        || std::strcmp (env, "TRUE") == 0 || std::strcmp (env, "on") == 0
        || std::strcmp (env, "ON") == 0) {
        return 1;
    }
    if (std::strcmp (env, "0") == 0 || std::strcmp (env, "false") == 0
        || std::strcmp (env, "FALSE") == 0 || std::strcmp (env, "off") == 0
        || std::strcmp (env, "OFF") == 0) {
        return 0;
    }
    return 1;
}

inline int recv_single_part_header_flags (void *socket,
                                          size_t expected_size,
                                          int flags,
                                          perf_single_metric::header_t *header_out,
                                          bool *header_ok_out)
{
    if (!socket)
        return -1;

    if (header_ok_out)
        *header_ok_out = false;

    zlink_msg_t msg;
    if (zlink_msg_init (&msg) != 0)
        return -1;

    char topic_id[256];
    size_t topic_len = 0;
    const int rc = bench_recv_pubsub_single_part (socket, &msg, topic_id, &topic_len, flags);
    if (rc < 0) {
        const int err = zlink_errno ();
        zlink_msg_close (&msg);
        if (err == EAGAIN || err == EINTR)
            return 0;
        return -1;
    }

    const bool topic_ok = topic_len == 5 && std::memcmp (topic_id, "bench", topic_len) == 0;
    const size_t actual_size = zlink_msg_size (&msg);
    const bool size_ok = actual_size == expected_size;
    const bool has_more = bench_msg_has_more (msg);
    bool header_ok = false;

    if (topic_ok && size_ok && !has_more) {
        if (header_out) {
            header_ok = perf_single_metric::decode_payload_header (zlink_msg_data (&msg),
                                                                   actual_size, header_out);
        } else {
            header_ok = true;
        }
    }

    zlink_msg_close (&msg);

    if (!topic_ok || !size_ok || has_more)
        return -1;

    if (header_ok_out)
        *header_ok_out = header_ok;

    return 1;
}

inline bool run_oneway_phase (void *pub_socket,
                              void *sub_socket,
                              std::vector<char> *payload,
                              size_t payload_size,
                              size_t msg_size,
                              uint32_t run_id,
                              uint64_t *seq,
                              perf_single_metric::phase_t phase,
                              int warmup_s,
                              int duration_s,
                              queue_probe_t *queue_probe,
                              unsigned long long *out_received,
                              latency_stats_t *out_latency)
{
    if (!pub_socket || !sub_socket || !payload || !seq || !out_received)
        return false;

    const bool active_phase = phase == perf_single_metric::phase_active;
    queue_probe_t *probe = active_phase ? queue_probe : nullptr;
    if (probe) {
        probe->force_sample_send ();
        probe->force_sample_recv ();
    }
    auto send = [&] {
        zlink_msg_t part;
        if (bench_msg_init_copy (&part, payload->data (), payload_size) != 0)
            return false;
        if (bench_send_pubsub_single_part (pub_socket, "bench", &part, 0) < 0) {
            zlink_msg_close (&part);
            return false;
        }
        if (probe)
            probe->sample_send_if_due ();
        return true;
    };
    auto receive = [&] (perf_single_metric::header_t *header, bool *valid) {
        const int rc = recv_single_part_header_flags (sub_socket, payload_size, 0, header, valid);
        if (rc > 0 && probe)
            probe->sample_recv_if_due ();
        return rc;
    };
    const size_t batch_size = single_batch_size (
      payload_size, resolve_single_socket_hwm (true), resolve_single_socket_hwm (false));
    const bool ok = run_bench_oneway_window<latency_stats_builder_t> (
      *payload, msg_size, run_id, *seq, phase, active_phase ? duration_s : warmup_s,
      batch_size, send, receive, *out_received, out_latency);
    if (probe) {
        probe->force_sample_send ();
        probe->force_sample_recv ();
    }
    return ok;
}

} // namespace

bool run_pubsub (const std::string &transport, size_t msg_size, const std::string &lib_name)
{
    if (!transport_available (transport))
        return false;

    auto print_fail_no_queue = [&] () {
        print_fail_result (lib_name, "PUBSUB", transport, msg_size);
    };

    ctx_guard_t ctx;
    if (!ctx.valid ()) {
        print_fail_no_queue ();
        return false;
    }

    socket_guard_t pub (ctx.get (), ZLINK_SOCKET_PUB);
    socket_guard_t sub (ctx.get (), ZLINK_SOCKET_SUB);
    if (!pub.valid () || !sub.valid ()) {
        print_fail_no_queue ();
        return false;
    }

    const int xpub_nodrop_opt = resolve_pubsub_xpub_nodrop_opt ();
    set_sockopt_int (pub.get (), ZLINK_XPUB_NODROP, xpub_nodrop_opt, "ZLINK_XPUB_NODROP");

    zlink_set_subscription (sub.get (), "");
    if (!setup_connected_pair (pub.get (), sub.get (), transport, lib_name + "_pubsub")) {
        print_fail_no_queue ();
        return false;
    }

    const int recv_timeout_ms = resolve_single_pubsub_recv_timeout_ms ();
    set_sockopt_int (sub.get (), ZLINK_RCVTIMEO, recv_timeout_ms, "ZLINK_RCVTIMEO");

    const size_t payload_size = std::max<size_t> (msg_size, perf_single_metric::header_size ());
    std::vector<char> payload (payload_size, 'a');
    queue_probe_t queue_probe (pub.get (), sub.get ());

    auto print_fail_with_queue = [&] () {
        print_fail_result (lib_name, "PUBSUB", transport, msg_size, &queue_probe);
    };

    const uint32_t run_id = static_cast<uint32_t> (perf_single_metric::now_us ());
    uint64_t seq = 1;

    unsigned long long warmup_received = 0;
    const int warmup_s = resolve_single_warmup_seconds ();
    if (!run_oneway_phase (pub.get (), sub.get (), &payload, payload_size, msg_size, run_id, &seq,
                           perf_single_metric::phase_warmup, warmup_s, 0, NULL,
                           &warmup_received, NULL)) {
        print_fail_with_queue ();
        return false;
    }

    const int duration_s = std::max (1, resolve_single_duration_seconds ());
    unsigned long long received = 0;
    latency_stats_t latency_stats;
    if (!run_oneway_phase (pub.get (), sub.get (), &payload, payload_size, msg_size, run_id, &seq,
                           perf_single_metric::phase_active, 0, duration_s,
                           &queue_probe, &received, &latency_stats)) {
        print_fail_with_queue ();
        return false;
    }

    const double throughput = static_cast<double> (received) / static_cast<double> (duration_s);
    const queue_stats_t queue_stats = queue_probe.snapshot ();

    print_result (lib_name, "PUBSUB", transport, msg_size, throughput, latency_stats.mean_us,
                  latency_stats.p95_us, latency_stats.p99_us, queue_stats);
    return true;
}

int main (int argc, char **argv)
{
    return run_standard_bench_main (argc, argv, run_pubsub);
}
