#ifndef BENCH_ZLINK_MULTI_HPP
#define BENCH_ZLINK_MULTI_HPP

#include "perf_multi_client_helpers.hpp"
#include "bench_multi_resource.hpp"

// Same warmup source as the libzmq comparison side (common/bench_common_multi.hpp:50).
inline int resolve_comparison_warmup_seconds ()
{
    return resolve_multi_int_env ("BENCH_MULTI_WARMUP_SECONDS", 3, 0);
}

inline bool create_connected_comparison_clients (ctx_guard_t &ctx_,
                                                 const std::string &transport_,
                                                 const std::string &endpoint_,
                                                 const multi_bench_settings_t &settings_,
                                                 int socket_type_,
                                                 size_t msg_size_,
                                                 std::vector<void *> *sockets_,
                                                 bool print_auto_hwm_snapshot_)
{
    std::vector<ready_monitor_t> monitors;
    const bool ready = perf_multi_client::create_client_sockets (
                         ctx_, transport_, endpoint_, settings_, socket_type_, msg_size_,
                         sockets_, &monitors, print_auto_hwm_snapshot_)
                       && perf_multi_client::wait_client_connect_ready_all (
                         monitors, settings_.connect_ready_timeout_ms);
    perf_multi_client::close_client_monitors (&monitors);
    return ready;
}

inline bool set_comparison_recv_timeout (void *socket_)
{
    const int timeout_ms = bench_timeout_ms_from_env ("PERF_RCVTIMEO_MS", 200);
    return set_sockopt_int (socket_, ZLINK_OPT_RCVTIMEO, timeout_ms, "ZLINK_OPT_RCVTIMEO");
}

inline void print_comparison_client_resources (const std::string &lib_name_,
                                               const char *pattern_,
                                               const std::string &transport_,
                                               size_t size_,
                                               const bench_multi_resource_metrics_t &metrics_)
{
    if (metrics_.has_cpu_pct) {
        std::cout << "RESULT," << lib_name_ << "," << pattern_ << "," << transport_ << ","
                  << size_ << ",client_cpu_pct," << std::fixed << std::setprecision (2)
                  << metrics_.cpu_pct << std::endl;
    }
    if (metrics_.has_mem_mb) {
        std::cout << "RESULT," << lib_name_ << "," << pattern_ << "," << transport_ << ","
                  << size_ << ",client_mem_mb," << std::fixed << std::setprecision (2)
                  << metrics_.mem_mb << std::endl;
    }
}

template <typename Slot>
inline perf_multi_client::send_status_t submit_comparison_echo (
  Slot &slot_, const zlink_routing_id_t *target_rid_)
{
    using namespace perf_multi_client;

    if (slot_.wait_token != 0)
        return send_blocked;

    const size_t payload_size = std::max (slot_.msg_size, perf_multi_metric::header_size ());
    if (!slot_.send_pending
        && !perf_multi_metric::stamp_payload (
          slot_.payload.data (), payload_size, slot_.run_id, slot_.phase, slot_.msg_size,
          (static_cast<uint64_t> (slot_.slot_index) << 48) | slot_.next_seq,
          perf_multi_metric::now_ns ())) {
        return send_error;
    }

    zlink_msg_t part;
    if (zlink_msg_init_size (&part, payload_size) != ZLINK_CONFIG_OK)
        return send_error;
    std::memcpy (zlink_msg_data (&part), slot_.payload.data (), payload_size);

    const zlink_submit_result_t rc = target_rid_
      ? zlink_send_rid (slot_.socket, target_rid_, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                         slot_.socket, &slot_.wait_token)
      : zlink_send (slot_.socket, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, slot_.socket,
                     &slot_.wait_token);
    const send_status_t status = classify_send_result (rc, zlink_errno (), slot_.wait_token);
    slot_.send_pending = status == send_blocked;
    if (status == send_ok) {
        slot_.inflight = true;
        ++slot_.next_seq;
    }
    return status;
}

template <typename Slot> inline bool take_comparison_echo_credit (Slot &slot_)
{
    zlink_completion_t completion = {};
    completion.struct_size = sizeof (completion);
    const zlink_recv_result_t rc =
      zlink_completion_recv (slot_.socket, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
    if (rc != ZLINK_RECV_OK)
        return false;

    const bool matches =
      completion.kind == ZLINK_COMPLETION_WRITABLE && completion.user_context == slot_.socket
      && slot_.wait_token != 0 && completion.completion_id == slot_.wait_token;
    const bool writable = matches
                          && perf_multi_client::classify_writable_outcome (
                            completion.send_result, completion.send_terminal_errno)
                               == perf_multi_client::writable_retry;
    const int err = matches ? completion.send_terminal_errno : EPROTO;
    zlink_completion_close (&completion);
    slot_.wait_token = 0;
    if (!writable)
        errno = err ? err : EIO;
    return writable;
}

template <typename Slot>
inline bool collect_comparison_echo_latency (const std::vector<Slot> &slots_,
                                             bench_latency_stats_t *latency_,
                                             unsigned long long *count_)
{
    bench_latency_sampler_t combined;
    for (const Slot &slot : slots_)
        combined.merge (slot.latency);
    *count_ = combined.count ();
    *latency_ = combined.snapshot ();
    return *count_ > 0;
}

inline bool relay_router_once (void *server_)
{
    const zlink_routing_id_t *source_rid = NULL;
    zlink_reply_token_t reply_token = 0;
    zlink_msg_t parts[64];
    size_t part_count = 0;
    const zlink_recv_result_t rc =
      zlink_router_recv (server_, &source_rid, &reply_token, parts, 64, &part_count,
                         ZLINK_RECV_FLAGS_NONE);
    if (rc != ZLINK_RECV_OK)
        return rc == ZLINK_RECV_NO_DATA || zlink_errno () == EINTR;

    if (!source_rid || reply_token != 0) {
        zlink_multipart_close (parts, part_count);
        return false;
    }

    // Send before the next receive invalidates the borrowed source RID.
    const zlink_submit_result_t send_rc =
      zlink_send_rid (server_, source_rid, parts, part_count, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
    return send_rc == ZLINK_SUBMIT_OK || send_rc == ZLINK_SUBMIT_NOT_CONNECTED
           || zlink_errno () == EAGAIN || zlink_errno () == EINTR;
}

#endif
