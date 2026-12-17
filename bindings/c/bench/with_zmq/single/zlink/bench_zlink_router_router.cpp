#include "../common/bench_common_zlink.hpp"
#include "../common/bench_single_window.hpp"
#include <algorithm>
#include <thread>
#include <vector>

namespace
{

inline void debug_router_router (const char *message_)
{
    if (bench_debug_enabled ())
        std::cerr << "[bench-router-router] " << message_ << std::endl;
}

inline void assign_routing_id (zlink_routing_id_t *rid_out, const char *data, size_t size)
{
    if (!rid_out)
        return;

    std::memset (rid_out, 0, sizeof (*rid_out));
    rid_out->size = static_cast<uint8_t> (size);
    if (size > 0)
        std::memcpy (rid_out->data, data, size);
}

inline bool perform_router_router_handshake (void *router1, void *router2)
{
    bool connected = false;
    zlink_routing_id_t source_rid;
    source_rid.size = 0;
    zlink_routing_id_t target_rid;
    assign_routing_id (&target_rid, "ROUTER1", 7);

    const int handshake_timeout_ms = resolve_bench_count ("PERF_ROUTER_HANDSHAKE_TIMEOUT_MS", 3000);
    const auto deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (handshake_timeout_ms > 0 ? handshake_timeout_ms : 3000);

    while (!connected && std::chrono::steady_clock::now () < deadline) {
        zlink_msg_t ping_msg;
        if (bench_msg_init_copy (&ping_msg, "PING", 4) != 0)
            return false;
        const int send_rc = bench_send_single_part_routed (
          router2, &target_rid, &ping_msg, static_cast<zlink_send_flags_t> (ZLINK_DONTWAIT));
        if (send_rc < 0) {
            const int err = zlink_errno ();
            if (err != EAGAIN && err != EINTR)
                return false;
        } else {
            zlink_msg_t recv_msg;
            const int recv_rc = bench_recv_single_part_routed (
              router1, &recv_msg, &source_rid, ZLINK_RECV_FLAGS_DONTWAIT);
            if (recv_rc >= 0) {
                const bool payload_ok =
                  ::zlink_msg_size (&recv_msg) == 4
                  && std::memcmp (::zlink_msg_data (&recv_msg), "PING", 4) == 0;
                ::zlink_msg_close (&recv_msg);
                if (payload_ok)
                    connected = true;
            } else {
                const int err = zlink_errno ();
                if (err != EAGAIN && err != EINTR)
                    return false;
            }
        }

        if (!connected)
            std::this_thread::sleep_for (std::chrono::milliseconds (10));
    }

    if (!connected)
        return false;

    assign_routing_id (&target_rid, "ROUTER2", 7);
    zlink_msg_t pong_msg;
    if (bench_msg_init_copy (&pong_msg, "PONG", 4) != 0)
        return false;
    if (bench_send_single_part_routed (router1, &target_rid, &pong_msg,
                                       static_cast<zlink_send_flags_t> (0))
        < 0) {
        return false;
    }

    zlink_msg_t recv_msg;
    const int recv_rc = bench_recv_single_part_routed (router2, &recv_msg, &source_rid,
                                                       ZLINK_RECV_FLAGS_NONE);
    if (recv_rc < 0)
        return false;

    const bool ok = ::zlink_msg_size (&recv_msg) == 4
                    && std::memcmp (::zlink_msg_data (&recv_msg), "PONG", 4) == 0;
    ::zlink_msg_close (&recv_msg);
    return ok;
}

inline void drain_router_socket (void *socket_)
{
    if (!socket_)
        return;

    while (true) {
        zlink_routing_id_t source_rid;
        source_rid.size = 0;
        zlink_msg_t msg;

        const int rc = bench_recv_single_part_routed (
          socket_, &msg, &source_rid, ZLINK_RECV_FLAGS_DONTWAIT);
        if (rc < 0)
            return;

        ::zlink_msg_close (&msg);
    }
}

inline bool send_router_payload_flags (
  void *socket, const char *target_rid, size_t target_rid_size, zlink_msg_t *msg, int flags)
{
    if (!socket || !target_rid || !msg)
        return false;

    zlink_routing_id_t routing_id;
    assign_routing_id (&routing_id, target_rid, target_rid_size);

    const int rc = bench_send_single_part_routed (socket, &routing_id, msg,
                                                  static_cast<zlink_send_flags_t> (flags));
    return rc == 0;
}

inline bool send_router_payload (void *socket,
                                 const char *target_rid,
                                 size_t target_rid_size,
                                 const void *payload_data,
                                 size_t payload_size)
{
    zlink_msg_t msg;
    if (bench_msg_init_copy (&msg, payload_data, payload_size) != 0)
        return false;

    return send_router_payload_flags (socket, target_rid, target_rid_size, &msg, 0);
}

inline int recv_router_header_flags (void *socket,
                                     size_t payload_size,
                                     int flags,
                                     perf_single_metric::header_t *header_out,
                                     bool *header_ok_out)
{
    if (!socket)
        return -1;

    if (header_ok_out)
        *header_ok_out = false;

    zlink_routing_id_t source_rid;
    source_rid.size = 0;
    zlink_msg_t payload;

    const int id_rc = bench_recv_single_part_routed (socket, &payload, &source_rid,
                                                     flags);
    if (id_rc < 0) {
        const int err = zlink_errno ();
        if (err == EAGAIN || err == EINTR)
            return 0;
        if (bench_debug_enabled ()) {
            std::cerr << "[bench-router-router] recv error" << " errno=" << err << " ("
                      << zlink_strerror (err) << ")" << std::endl;
        }
        return -1;
    }

    const size_t actual_size = zlink_msg_size (&payload);
    const bool size_ok = actual_size == payload_size;
    bool header_ok = false;
    if (source_rid.size > 0 && size_ok) {
        if (header_out) {
            header_ok = perf_single_metric::decode_payload_header (zlink_msg_data (&payload),
                                                                   actual_size, header_out);
        } else {
            header_ok = true;
        }
    } else if (bench_debug_enabled ()) {
        std::cerr << "[bench-router-router] recv ignored shape"
                  << " rid_size=" << static_cast<int> (source_rid.size)
                  << " payload_size=" << actual_size << " expected=" << payload_size << std::endl;
    }

    ::zlink_msg_close (&payload);
    if (!size_ok)
        return -1;
    if (header_ok_out)
        *header_ok_out = header_ok;
    return 1;
}

inline bool setup_router_router_session (void *router1,
                                         void *router2,
                                         const std::string &transport,
                                         const std::string &pair_id,
                                         size_t msg_size)
{
    if (!router1 || !router2)
        return false;

    zlink_set_routing_id (router1, "ROUTER1", 7);
    zlink_set_routing_id (router2, "ROUTER2", 7);
    int mandatory = 1;
    zlink_set_router_option (router1, ZLINK_ROUTER_OPT_MANDATORY, &mandatory, sizeof (mandatory));
    zlink_set_router_option (router2, ZLINK_ROUTER_OPT_MANDATORY, &mandatory, sizeof (mandatory));

    if (!setup_connected_pair (router1, router2, transport, pair_id, msg_size)
        || !perform_router_router_handshake (router1, router2)) {
        return false;
    }

    drain_router_socket (router1);
    drain_router_socket (router2);

    const int timeout_ms = resolve_single_recv_timeout_ms ();
    set_sockopt_int (router1, ZLINK_OPT_RCVTIMEO, timeout_ms, "ZLINK_OPT_RCVTIMEO");
    set_sockopt_int (router2, ZLINK_OPT_RCVTIMEO, timeout_ms, "ZLINK_OPT_RCVTIMEO");
    return true;
}

inline bool run_oneway_phase (void *router1,
                              void *router2,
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
    if (!router1 || !router2 || !payload || !seq || !out_received)
        return false;

    const bool active_phase = phase == perf_single_metric::phase_active;
    auto send = [&] {
        return send_router_payload (router2, "ROUTER1", 7, payload->data (), payload_size);
    };
    auto receive = [&] (perf_single_metric::header_t *header, bool *valid) {
        return recv_router_header_flags (router1, payload_size, 0, header, valid);
    };
    const size_t batch_size = single_batch_size (
      payload_size, resolve_single_socket_hwm (true), resolve_single_socket_hwm (false));
    return run_bench_oneway_window<latency_stats_builder_t> (
      *payload, msg_size, run_id, *seq, phase, active_phase ? duration_s : warmup_s,
      batch_size, send, receive, *out_received, out_latency);
}

} // namespace

bool run_router_router (const std::string &transport, size_t msg_size, const std::string &lib_name)
{
    if (!transport_available (transport))
        return false;

    ctx_guard_t ctx;
    if (!ctx.valid ()) {
        return false;
    }

    socket_guard_t router1 (ctx.get (), ZLINK_SOCKET_ROUTER);
    socket_guard_t router2 (ctx.get (), ZLINK_SOCKET_ROUTER);
    if (!router1.valid () || !router2.valid ()) {
        return false;
    }

    if (!setup_router_router_session (router1.get (), router2.get (), transport,
                                      lib_name + "_router_router", msg_size)) {
        debug_router_router ("session setup failed");
        return false;
    }

    const size_t payload_size = std::max<size_t> (msg_size, perf_single_metric::header_size ());
    std::vector<char> payload (payload_size, 'a');

    const uint32_t run_id = static_cast<uint32_t> (perf_single_metric::now_us ());
    uint64_t seq = 1;

    unsigned long long warmup_received = 0;
    const int warmup_s = resolve_single_warmup_seconds ();
    if (!run_oneway_phase (router1.get (), router2.get (), &payload, payload_size, msg_size, run_id,
                           &seq, perf_single_metric::phase_warmup, warmup_s, 0,
                           &warmup_received, NULL)) {
        debug_router_router ("warmup failed");
        return false;
    }

    const int duration_s = std::max (1, resolve_single_duration_seconds ());
    unsigned long long received = 0;
    latency_stats_t latency_stats;
    if (!run_oneway_phase (router1.get (), router2.get (), &payload, payload_size, msg_size, run_id,
                           &seq, perf_single_metric::phase_active, 0, duration_s,
                           &received, &latency_stats)) {
        debug_router_router ("active failed");
        return false;
    }

    const double throughput = static_cast<double> (received) / static_cast<double> (duration_s);

    print_result (lib_name, "ROUTER_ROUTER", transport, msg_size, throughput, latency_stats.mean_us,
                  latency_stats.p95_us, latency_stats.p99_us);
    return true;
}

int main (int argc, char **argv)
{
    return run_standard_bench_main (argc, argv, run_router_router);
}
