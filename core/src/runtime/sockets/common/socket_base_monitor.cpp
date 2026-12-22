/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "api/monitoring/monitor_api_internal.hpp"
#include "core/c_api_copy_internal.hpp"
#include "core/ctx.hpp"
#include "core/send_internal.hpp"
#include "core/scoped_msg.hpp"
#include "core/control_runtime.hpp"
#include "core/pipe.hpp"
#include "protocol/wire.hpp"
#include "sockets/common/socket_base.hpp"
#include "utils/debug_log.hpp"
#include "zlink.h"

namespace
{
uint32_t compute_blocked_ratio_ppm_local (uint64_t attempts_, uint64_t blocked_)
{
    if (attempts_ == 0 || blocked_ == 0)
        return 0u;
    const uint64_t scaled = (blocked_ * 1000000ull) / attempts_;
    return scaled > 0xffffffffull ? 0xffffffffu : static_cast<uint32_t> (scaled);
}

bool add_snapshot_counter (uint64_t *value_, uint64_t delta_)
{
    if (!value_ || UINT64_MAX - *value_ < delta_) {
        errno = EOVERFLOW;
        return false;
    }
    *value_ += delta_;
    return true;
}

uint64_t add_saturating (uint64_t value_, uint64_t delta_)
{
    return UINT64_MAX - value_ < delta_ ? UINT64_MAX : value_ + delta_;
}

bool accumulate_single_pipe_oversize (const zlink::pipe_t *pipe_,
                                      uint64_t *count_,
                                      uint64_t *max_bytes_,
                                      bool saturating_)
{
    const uint64_t pipe_count = pipe_->get_oversize_message_admission_count ();
    if (saturating_)
        *count_ = add_saturating (*count_, pipe_count);
    else if (!add_snapshot_counter (count_, pipe_count))
        return false;
    *max_bytes_ =
      std::max (*max_bytes_, pipe_->get_oversize_message_admission_max_bytes ());
    return true;
}

bool accumulate_pipe_oversize_metrics (const zlink::pipe_t *pipe_,
                                       uint64_t *count_,
                                       uint64_t *max_bytes_,
                                       bool saturating_)
{
    if (!accumulate_single_pipe_oversize (pipe_, count_, max_bytes_,
                                          saturating_))
        return false;
    // Session-backed receive oversize is recorded by the I/O thread on the
    // session-owned peer pipe. Non-session (inproc) peers belong to another
    // socket and must never be folded into this socket's counters.
    if (pipe_->is_session_pipe ()) {
        zlink::pipe_t *const peer = pipe_->retain_peer_snapshot ();
        if (peer) {
            const bool ok =
              !peer->is_session_io_writer ()
              || accumulate_single_pipe_oversize (peer, count_, max_bytes_,
                                                  saturating_);
            peer->release_lifetime_ref ();
            if (!ok)
                return false;
        }
    }
    return true;
}

void reset_pipe_oversize_metrics (zlink::pipe_t *pipe_)
{
    pipe_->reset_oversize_message_admission_metrics ();
    if (pipe_->is_session_pipe ()) {
        zlink::pipe_t *const peer = pipe_->retain_peer_snapshot ();
        if (peer) {
            if (peer->is_session_io_writer ())
                peer->reset_oversize_message_admission_metrics ();
            peer->release_lifetime_ref ();
        }
    }
}

}

int zlink::socket_base_t::monitor_snapshot (zlink_monitor_status_t *out_)
{
    if (!out_) {
        errno = EINVAL;
        return -1;
    }

    process_commands (0, false);
    scoped_lock_t auto_hwm_lock (_auto_hwm_sync);
    memset (out_, 0, sizeof (*out_));
    out_->abi_version = ZLINK_MONITOR_STATUS_ABI_VERSION;
    out_->struct_size = static_cast<uint32_t> (sizeof (*out_));
    out_->source_kind = ZLINK_MONITOR_SOURCE_SOCKET;
    out_->detail_flags =
      ZLINK_MONITOR_STATUS_DETAIL_SND_PENDING_MSGS | ZLINK_MONITOR_STATUS_DETAIL_RCV_PENDING_MSGS
      | ZLINK_MONITOR_STATUS_DETAIL_AUTO_HWM_BUDGET | ZLINK_MONITOR_STATUS_DETAIL_AUTO_HWM_BUFFERS;
    out_->auto_hwm_deferred_sndhwm_bytes = 0;
    out_->auto_hwm_deferred_rcvhwm_bytes = 0;
    out_->auto_hwm_deferred_sndhwm_valid = 0;
    out_->auto_hwm_deferred_rcvhwm_valid = 0;
    bool application_pipe_seen = false;
    {
        scoped_lock_t lock (monitor_runtime ().sync);
        if (monitor_runtime ().ready_count () > 0)
            out_->state_flags |= ZLINK_MONITOR_STATE_READY;

        for (size_t i = 0, size = endpoint_runtime ().attached_pipe_count (); i != size; ++i) {
            pipe_t *pipe = endpoint_runtime ().attached_pipe (i);
            if (!pipe || pipe->uses_registry_accounting ())
                continue;
            application_pipe_seen = true;
            uint64_t snd_pending_msgs;
            uint64_t rcv_pending_msgs;
            uint64_t snd_pending_bytes;
            uint64_t rcv_pending_bytes;
            pipe->get_pending_snapshot (
              &snd_pending_msgs, &rcv_pending_msgs, &snd_pending_bytes,
              &rcv_pending_bytes);
            if (!add_snapshot_counter (
                  &out_->snd_pending_msgs, snd_pending_msgs)
                || !add_snapshot_counter (
                  &out_->rcv_pending_msgs, rcv_pending_msgs)
                || !add_snapshot_counter (
                  &out_->snd_bytes_in_flight, snd_pending_bytes)
                || !add_snapshot_counter (
                  &out_->rcv_bytes_in_flight, rcv_pending_bytes)
                || !accumulate_pipe_oversize_metrics (
                  pipe, &out_->oversize_message_admission_count,
                  &out_->oversize_message_admission_max_bytes, false)) {
                return -1;
            }

            const uint64_t planned_send = pipe->planned_out_hwm ();
            const uint64_t planned_receive = pipe->planned_in_hwm ();
            const uint64_t applied_send = pipe->applied_out_hwm ();
            const uint64_t applied_receive = pipe->applied_in_hwm ();
            out_->auto_hwm_planned_sndhwm_bytes = std::max (
              out_->auto_hwm_planned_sndhwm_bytes, planned_send);
            out_->auto_hwm_planned_rcvhwm_bytes = std::max (
              out_->auto_hwm_planned_rcvhwm_bytes, planned_receive);
            out_->auto_hwm_applied_sndhwm_bytes = std::max (
              out_->auto_hwm_applied_sndhwm_bytes, applied_send);
            out_->auto_hwm_applied_rcvhwm_bytes = std::max (
              out_->auto_hwm_applied_rcvhwm_bytes, applied_receive);
            if (planned_send != applied_send) {
                out_->auto_hwm_deferred_sndhwm_valid = 1;
                out_->auto_hwm_deferred_sndhwm_bytes =
                  out_->auto_hwm_deferred_sndhwm_bytes == 0
                    ? planned_send
                    : std::min (out_->auto_hwm_deferred_sndhwm_bytes,
                                planned_send);
            }
            if (planned_receive != applied_receive) {
                out_->auto_hwm_deferred_rcvhwm_valid = 1;
                out_->auto_hwm_deferred_rcvhwm_bytes =
                  out_->auto_hwm_deferred_rcvhwm_bytes == 0
                    ? planned_receive
                    : std::min (out_->auto_hwm_deferred_rcvhwm_bytes,
                                planned_receive);
            }
        }
    }
    out_->auto_hwm_enabled = _auto_hwm_context_plan.enabled ? 1u : 0u;
    out_->auto_hwm_profile = static_cast<uint32_t> (_auto_hwm_context_plan.profile);
    out_->auto_hwm_role = static_cast<uint32_t> (_auto_hwm_socket_plan.role);
    out_->auto_hwm_policy_class = static_cast<uint32_t> (_auto_hwm_socket_plan.policy_class);
    if (!application_pipe_seen) {
        out_->auto_hwm_planned_sndhwm_bytes = _auto_hwm_socket_plan.sndhwm;
        out_->auto_hwm_planned_rcvhwm_bytes = _auto_hwm_socket_plan.rcvhwm;
        out_->auto_hwm_applied_sndhwm_bytes = options.sndhwm;
        out_->auto_hwm_applied_rcvhwm_bytes = options.rcvhwm;
    }
    out_->auto_hwm_effective_sndbuf = options.sndbuf;
    out_->auto_hwm_effective_rcvbuf = options.rcvbuf;
    out_->auto_hwm_last_recalc_ms = _auto_hwm_last_recalc_ms;
    out_->auto_hwm_last_recalc_reason = _auto_hwm_last_recalc_reason;
    out_->auto_hwm_send_blocked_ratio_ppm = compute_blocked_ratio_ppm_local (
      _auto_hwm_send_attempts.load (std::memory_order_relaxed),
      _auto_hwm_send_blocked_attempts.load (std::memory_order_relaxed));
    out_->minimum_core_message_charge_bytes = sizeof (msg_t);
    out_->snd_pending_bytes = out_->snd_bytes_in_flight;
    out_->rcv_pending_bytes = out_->rcv_bytes_in_flight;

    if (socket_type_supports_receive_flow_state (options.type)) {
        out_->detail_flags |= ZLINK_MONITOR_STATUS_DETAIL_FLOW_STATE;
        flow_state_metrics (
          &out_->flow_paused_connections, &out_->flow_pause_applied_total,
          &out_->flow_resume_applied_total, &out_->flow_state_stale_total,
          &out_->flow_pause_duration_ms);
    }

    return 0;
}

void zlink::socket_base_t::auto_hwm_admission_counters (
  uint64_t *attempts_, uint64_t *blocked_) const
{
    if (attempts_)
        *attempts_ = _auto_hwm_send_attempts.load (std::memory_order_relaxed);
    if (blocked_)
        *blocked_ =
          _auto_hwm_send_blocked_attempts.load (std::memory_order_relaxed);
}

void zlink::socket_base_t::auto_hwm_queue_counters (
  uint64_t *current_bytes_, uint64_t *oversize_count_,
  uint64_t *oversize_max_bytes_) const
{
    uint64_t current = 0;
    uint64_t oversize_count = 0;
    uint64_t oversize_max = 0;
    scoped_lock_t lock (monitor_runtime ().sync);
    for (size_t i = 0, size = endpoint_runtime ().attached_pipe_count ();
         i != size; ++i) {
        const pipe_t *pipe = endpoint_runtime ().attached_pipe (i);
        if (!pipe || pipe->uses_registry_accounting ())
            continue;
        const uint64_t send = pipe->get_snd_pending_bytes ();
        current = add_saturating (current, send);
        (void) accumulate_pipe_oversize_metrics (pipe, &oversize_count,
                                                 &oversize_max, true);
    }
    if (current_bytes_)
        *current_bytes_ = current;
    if (oversize_count_)
        *oversize_count_ = oversize_count;
    if (oversize_max_bytes_)
        *oversize_max_bytes_ = oversize_max;
}

void zlink::socket_base_t::reset_auto_hwm_admission_counters ()
{
    _auto_hwm_send_attempts.store (0, std::memory_order_relaxed);
    _auto_hwm_send_blocked_attempts.store (0, std::memory_order_relaxed);
    scoped_lock_t lock (monitor_runtime ().sync);
    for (size_t i = 0, size = endpoint_runtime ().attached_pipe_count ();
        i != size; ++i) {
        pipe_t *pipe = endpoint_runtime ().attached_pipe (i);
        if (pipe)
            reset_pipe_oversize_metrics (pipe);
    }
}

#ifdef ZLINK_BUILD_TESTS
uint32_t zlink::socket_base_t::test_monitor_ready_count () const
{
    scoped_lock_t lock (monitor_runtime ().sync);
    return monitor_runtime ().ready_count ();
}
#endif

void zlink::socket_base_t::snapshot_attached_pipes (std::vector<pipe_t *> *out_)
{
    if (!out_)
        return;

    // Callers own command progress. A snapshot must not re-enter endpoint
    // teardown and invalidate the caller's endpoint iterators or route choice.
    out_->clear ();
    scoped_lock_t lock (monitor_runtime ().sync);
    out_->reserve (endpoint_runtime ().attached_pipe_count ());
    for (size_t i = 0, size = endpoint_runtime ().attached_pipe_count (); i != size; ++i)
        out_->push_back (endpoint_runtime ().attached_pipe (i));
}

int zlink::socket_base_t::monitor (const char *endpoint_,
                                   uint64_t events_,
                                   int event_version_,
                                   int type_,
                                   uint64_t monitor_hwm_bytes_)
{
    monitor_runtime_t &monitor = monitor_runtime ();
    scoped_lock_t operation_lock (monitor.operation_sync);

    if (unlikely (_ctx_terminated)) {
        errno = ETERM;
        return -1;
    }

    if (endpoint_ == NULL) {
        stop_monitor ();
        return 0;
    }

    std::string protocol;
    std::string address;
    if (parse_uri (endpoint_, protocol, address) || check_protocol (protocol))
        return -1;

    if (protocol != protocol_name::inproc) {
        errno = EPROTONOSUPPORT;
        return -1;
    }

    bool has_monitor = false;
    {
        scoped_lock_t monitor_lock (monitor.sync);
        has_monitor = monitor.socket != NULL;
    }
    if (has_monitor) {
        errno = EBUSY;
        return -1;
    }

    switch (type_) {
        case ZLINK_CORE_SOCKET_PAIR:
        case ZLINK_CORE_SOCKET_PUB:
            break;
        default:
            errno = EINVAL;
            return -1;
    }

    socket_base_t *monitor_socket = get_ctx ()->create_socket (type_);
    if (!monitor_socket)
        return -1;

    int rc =
      monitor_socket->configure_internal_monitor_queue (monitor_hwm_bytes_);
    if (rc == -1) {
        monitor_socket->close ();
        return -1;
    }

    int linger = 0;
    rc = monitor_socket->setsockopt (ZLINK_INTERNAL_OPT_LINGER, &linger,
                                     sizeof (linger));
    if (rc == -1) {
        monitor_socket->close ();
        return -1;
    }

    // The monitor worker retries non-lossy deliveries in user space. Keep the
    // underlying PAIR socket non-blocking so shutdown can stop the worker even
    // if the peer disappears mid-send.
    const int sndtimeo = 0;
    rc = monitor_socket->setsockopt (ZLINK_INTERNAL_OPT_SNDTIMEO, &sndtimeo,
                                     sizeof (sndtimeo));
    if (rc == -1) {
        monitor_socket->close ();
        return -1;
    }

    rc = monitor_socket->bind (endpoint_);
    if (rc == -1) {
        monitor_socket->close ();
        return -1;
    }

    monitor.reset_worker_state (monitor_hwm_bytes_,
                                socket_monitor_event_accounted_bytes ());

    // A raw monitor is an independent consumer. Establish or reserve command
    // ownership without monitor.sync held: process_stop() owns the command
    // mutex before it detaches a monitor, so the inverse nesting would be a
    // real deadlock.
    if (acquire_monitor_async_command_processing () != 0) {
        monitor_socket->close ();
        return -1;
    }

    const auto release_monitor_owner = [&] () {
        release_monitor_async_command_processing ();
    };

    control_runtime_t *runtime = get_ctx ()->control_runtime ();
    if (!runtime) {
        const int saved_errno = errno;
        release_monitor_owner ();
        monitor_socket->close ();
        errno = saved_errno;
        return -1;
    }

    bool published = false;
    int publish_errno = EBUSY;
    {
        scoped_lock_t monitor_lock (monitor.sync);
        // Context stop may have won while async ownership was being handed
        // over. Publish only if this source is still live and no other
        // internal monitor appeared in the meantime.
        if (_ctx_terminated)
            publish_errno = ETERM;
        else if (monitor.socket == NULL) {
            monitor.events = events_;
            monitor.lossy.store (event_version_ <= 3, std::memory_order_release);
            monitor.socket = static_cast<void *> (monitor_socket);
            // Publish the worker-visible socket before adding the task. The
            // control-runtime mutex then carries that initialization to the
            // first callback without requiring the callback to take
            // monitor.sync. Detach keeps this socket published until
            // remove_task() has waited for an active callback to return.
            const uint64_t task_id =
              runtime->add_periodic_task (&socket_base_t::monitor_task_main, this, 0, false);
            if (task_id != 0) {
                monitor.start_task (task_id);
                monitor.events_atomic.store (monitor.events,
                                             std::memory_order_release);
                published = true;
            } else {
                publish_errno = errno != 0 ? errno : EFAULT;
                monitor.socket = NULL;
                monitor.events = 0;
                monitor.lossy.store (true, std::memory_order_release);
            }
        }
    }
    if (!published) {
        release_monitor_owner ();
        monitor_socket->close ();
        errno = publish_errno;
        return -1;
    }
    return 0;
}

void zlink::socket_base_t::event_connected (
  const endpoint_uri_pair_t &endpoint_uri_pair_,
  zlink::fd_t fd_,
  transport_lane_t transport_lane_,
  uint64_t transport_pair_id_,
  uint64_t transport_pair_generation_)
{
    uint64_t values[1] = {static_cast<uint64_t> (fd_)};
    event (endpoint_uri_pair_, NULL, 0, values, 1, ZLINK_EVENT_CONNECTED, 0,
           transport_lane_, transport_pair_id_, transport_pair_generation_);
}

//  Shared emitter for the single-scalar monitor events. Each named wrapper
//  below differs only in its event constant and the scalar it reports; the
//  payload built here (one value, no routing id, default lane/pair fields) is
//  identical to what the wrappers built individually.
void zlink::socket_base_t::event_scalar (
  const endpoint_uri_pair_t &endpoint_uri_pair_, uint64_t type_, uint64_t value_)
{
    uint64_t values[1] = {value_};
    event (endpoint_uri_pair_, NULL, 0, values, 1, type_);
}

void zlink::socket_base_t::event_connect_delayed (const endpoint_uri_pair_t &endpoint_uri_pair_,
                                                  int err_)
{
    event_scalar (endpoint_uri_pair_, ZLINK_EVENT_CONNECT_DELAYED, static_cast<uint64_t> (err_));
}

void zlink::socket_base_t::event_connect_retried (const endpoint_uri_pair_t &endpoint_uri_pair_,
                                                  int interval_)
{
    event_scalar (endpoint_uri_pair_, ZLINK_EVENT_CONNECT_RETRIED, static_cast<uint64_t> (interval_));
}

void zlink::socket_base_t::event_listening (const endpoint_uri_pair_t &endpoint_uri_pair_,
                                            zlink::fd_t fd_)
{
    event_scalar (endpoint_uri_pair_, ZLINK_EVENT_LISTENING, static_cast<uint64_t> (fd_));
}

void zlink::socket_base_t::event_bind_failed (const endpoint_uri_pair_t &endpoint_uri_pair_,
                                              int err_)
{
    event_scalar (endpoint_uri_pair_, ZLINK_EVENT_BIND_FAILED, static_cast<uint64_t> (err_));
}

void zlink::socket_base_t::event_accepted (const endpoint_uri_pair_t &endpoint_uri_pair_,
                                           zlink::fd_t fd_)
{
    event_scalar (endpoint_uri_pair_, ZLINK_EVENT_ACCEPTED, static_cast<uint64_t> (fd_));
}

#ifdef ZLINK_WITH_QUIC_SERVER
void zlink::socket_base_t::process_quic_disconnected (pipe_t *pipe_, uint64_t reason_)
{
    const uint32_t rid = pipe_->get_server_socket_routing_id ();
    const auto &endpoint = pipe_->get_endpoint_pair ();
    if (rid != 0 && pipe_->try_claim_transport_disconnected_event (endpoint.connection_id)) {
        unsigned char bytes[sizeof rid];
        put_uint32 (bytes, rid);
        event_disconnected (endpoint, reason_, bytes, sizeof bytes);
    }
    pipe_->release_lifetime_ref ();
}
#endif

void zlink::socket_base_t::event_accept_failed (const endpoint_uri_pair_t &endpoint_uri_pair_,
                                                int err_)
{
    event_scalar (endpoint_uri_pair_, ZLINK_EVENT_ACCEPT_FAILED, static_cast<uint64_t> (err_));
}

void zlink::socket_base_t::event_closed (const endpoint_uri_pair_t &endpoint_uri_pair_,
                                         zlink::fd_t fd_)
{
    event_scalar (endpoint_uri_pair_, ZLINK_EVENT_CLOSED, static_cast<uint64_t> (fd_));
}

void zlink::socket_base_t::event_close_failed (const endpoint_uri_pair_t &endpoint_uri_pair_,
                                               int err_)
{
    event_scalar (endpoint_uri_pair_, ZLINK_EVENT_CLOSE_FAILED, static_cast<uint64_t> (err_));
}

void zlink::socket_base_t::event_disconnected (const endpoint_uri_pair_t &endpoint_uri_pair_,
                                               uint64_t reason_,
                                               const unsigned char *routing_id_,
                                               size_t routing_id_size_,
                                               transport_lane_t transport_lane_,
                                               uint64_t transport_pair_id_,
                                               uint64_t transport_pair_generation_)
{
    uint32_t ready_count = 0;
    bool enqueue_disconnected = false;
    bool enqueue_ready_count = false;
    monitor_event_record_t disconnected_record;
    monitor_event_record_t ready_count_record;
    {
        scoped_lock_t lock (monitor_runtime ().sync);
        (void) monitor_runtime ().erase_transport_pair_readiness (
          endpoint_uri_pair_, transport_pair_id_,
          transport_pair_generation_);
        const uint64_t events = monitor_runtime ().events;
        if (events & ZLINK_EVENT_DISCONNECTED) {
            uint64_t values[1] = {reason_};
            enqueue_disconnected = build_monitor_event_record (
              &disconnected_record, ZLINK_EVENT_DISCONNECTED, values, 1,
              routing_id_, routing_id_size_, endpoint_uri_pair_);
            if (enqueue_disconnected) {
                disconnected_record.transport_lane = transport_lane_;
                disconnected_record.transport_pair_id = transport_pair_id_;
                disconnected_record.transport_pair_generation =
                  transport_pair_generation_;
            }
        }

        if (!monitor_runtime ().erase_ready_connection (
          endpoint_uri_pair_, routing_id_, routing_id_size_, &ready_count,
          transport_pair_id_, transport_pair_generation_))
            ready_count = monitor_runtime ().ready_count ();

        if (events & ZLINK_EVENT_CONNECTION_READY) {
            uint64_t ready_values[1] = {ready_count};
            enqueue_ready_count = build_monitor_event_record (
              &ready_count_record, ZLINK_EVENT_CONNECTION_READY, ready_values,
              1, routing_id_, routing_id_size_, endpoint_uri_pair_);
            if (enqueue_ready_count) {
                // CONNECTION_READY is a logical peer aggregate even when this
                // edge-less ready-count snapshot accompanies a physical
                // Completion-lane disconnect.
                ready_count_record.transport_lane = transport_lane_application;
                ready_count_record.transport_pair_id = transport_pair_id_;
                ready_count_record.transport_pair_generation =
                  transport_pair_generation_;
            }
        }
    }
    //  Reliable internal monitors may apply queue backpressure. Never wait for
    //  that capacity while holding monitor.sync, which shutdown also needs.
    if (enqueue_disconnected)
        enqueue_monitor_event (disconnected_record);
    if (enqueue_ready_count)
        enqueue_monitor_event (ready_count_record);
}

void zlink::socket_base_t::event_handshake_failed_no_detail (
  const endpoint_uri_pair_t &endpoint_uri_pair_, int err_)
{
    event_scalar (endpoint_uri_pair_, ZLINK_EVENT_HANDSHAKE_FAILED_NO_DETAIL, static_cast<uint64_t> (err_));
}

void zlink::socket_base_t::event_handshake_failed_auth (
  const endpoint_uri_pair_t &endpoint_uri_pair_, int err_)
{
    event_scalar (endpoint_uri_pair_, ZLINK_EVENT_HANDSHAKE_FAILED_AUTH,
                  static_cast<uint64_t> (err_));
}

void zlink::socket_base_t::event_handshake_failed_protocol (
  const endpoint_uri_pair_t &endpoint_uri_pair_, int err_)
{
    event_scalar (endpoint_uri_pair_, ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL, static_cast<uint64_t> (err_));
}

void zlink::socket_base_t::event_connection_ready_changed (
  const endpoint_uri_pair_t &endpoint_uri_pair_,
  const unsigned char *routing_id_,
  size_t routing_id_size_,
  transport_lane_t transport_lane_,
  uint64_t transport_pair_id_,
  uint64_t transport_pair_generation_)
{
    uint32_t ready_count = 0;
    bool changed = false;
    {
        scoped_lock_t lock (monitor_runtime ().sync);
        changed = monitor_runtime ().mark_ready_connection (
          endpoint_uri_pair_, routing_id_, routing_id_size_, &ready_count,
          transport_pair_id_, transport_pair_generation_);
    }
    if (!changed)
        return;

    uint64_t values[1] = {ready_count};
    event (endpoint_uri_pair_, routing_id_, routing_id_size_, values, 1,
           ZLINK_EVENT_CONNECTION_READY,
           socket_monitor_internal_connection_ready_edge,
           transport_lane_, transport_pair_id_, transport_pair_generation_);
}

void zlink::socket_base_t::event_transport_pair_lane_ready (
  const endpoint_uri_pair_t &endpoint_uri_pair_,
  const unsigned char *routing_id_,
  size_t routing_id_size_,
  transport_lane_t lane_,
  uint64_t pair_id_,
  uint64_t generation_)
{
    LIBZLINK_UNUSED (routing_id_);
    LIBZLINK_UNUSED (routing_id_size_);
    bool pair_ready = false;
    {
        scoped_lock_t lock (monitor_runtime ().sync);
        pair_ready = monitor_runtime ().mark_transport_pair_lane_ready (
          endpoint_uri_pair_, lane_, pair_id_, generation_);
    }
    if (!pair_ready)
        return;

    // CONNECTION_READY is a logical peer edge. The lane that happens to
    // complete a count-two R/R pair may be Completion, but that physical lane
    // must never own the logical event identity. Resolve and retain the
    // admitted Application pipe after dropping monitor.sync, then publish the
    // edge with its endpoint, RID, connection ID and lane.
    pipe_t *application = NULL;
    {
        scoped_lock_t lock (_transport_pairs_sync);
        const transport_pairs_t::const_iterator it = _transport_pairs.find (
          transport_pair_key_t (pair_id_, generation_));
        if (it != _transport_pairs.end () && it->second.ready
            && it->second.application
            && it->second.application->retain_lifetime_ref ())
            application = it->second.application;
    }
    if (!application)
        return;

    endpoint_uri_pair_t endpoint_pair = application->get_endpoint_pair ();
    endpoint_pair.connection_id = application->get_transport_connection_id ();
    blob_t public_routing_id;
    application->snapshot_routing_id (&public_routing_id);
    application->release_lifetime_ref ();
    event_connection_ready_changed (
      endpoint_pair,
      public_routing_id.size () > 0 ? public_routing_id.data () : NULL,
      public_routing_id.size (), transport_lane_application, pair_id_,
      generation_);
}

bool zlink::socket_base_t::xreports_pipe_ready () const
{
    return true;
}

void zlink::socket_base_t::emit_inproc_connection_ready (pipe_t *pipe_)
{
    if (!pipe_ || !xreports_pipe_ready ())
        return;

    if (!pipe_->mark_connection_ready_event_emitted ())
        return;

    const endpoint_uri_pair_t &endpoint_pair = pipe_->get_endpoint_pair ();
    blob_t routing_id;
    pipe_->snapshot_routing_id (&routing_id);
    const unsigned char *routing_id_data = routing_id.size () > 0 ? routing_id.data () : NULL;
    const uint64_t pair_id = pipe_->get_transport_pair_id ();
    if (pair_id != 0) {
        const bool local_paired_type =
          socket_type () == ZLINK_CORE_SOCKET_DEALER
          || socket_type () == ZLINK_CORE_SOCKET_ROUTER;
        const int peer_type = pipe_->get_peer_socket_type ();
        const bool peer_paired_type = peer_type == ZLINK_CORE_SOCKET_DEALER
                                      || peer_type == ZLINK_CORE_SOCKET_ROUTER;
        // Closing a connect-before-bind endpoint can materialize its pending
        // pipe through an internal PAIR solely to finish termination. That is
        // not a negotiated logical peer and must not publish readiness.
        if (!local_paired_type || !peer_paired_type)
            return;

        // Inproc has no engine handshake, so the socket reports readiness at
        // the pipe admission boundary. Count-one pairs are complete when the
        // Application pipe is ready; only count-two ROUTER-ROUTER pairs need
        // the per-lane accumulator.
        const unsigned char lane_count = pipe_->get_transport_lane_count ();
        if (lane_count == 1u) {
            if (pipe_->get_transport_lane () != transport_lane_application)
                return;
            event_connection_ready_changed (
              endpoint_pair, routing_id_data, routing_id.size (),
              transport_lane_application, pair_id,
              pipe_->get_transport_pair_generation ());
        } else if (lane_count == 2u) {
            event_transport_pair_lane_ready (
              endpoint_pair, routing_id_data, routing_id.size (),
              pipe_->get_transport_lane (), pair_id,
              pipe_->get_transport_pair_generation ());
        }
        return;
    }
    event_connection_ready_changed (endpoint_pair, routing_id_data, routing_id.size ());
}

void zlink::socket_base_t::validate_inproc_connection (pipe_t *pipe_)
{
    if (!pipe_)
        return;

    // Pending inproc pipes enter the socket before a bind peer exists. Repeat
    // pair admission only after the registry has assigned the immutable peer
    // instance identity to this lane.
    attach_pipe (pipe_, false, true, true);
}

void zlink::socket_base_t::emit_peer_weight_changed (
  pipe_t *pipe_, uint32_t weight_, const blob_t *public_routing_id_)
{
    if (!pipe_)
        return;

    blob_t snapshot_rid;
    const blob_t *routing_id_ptr = public_routing_id_;
    if (!routing_id_ptr) {
        pipe_->snapshot_routing_id (&snapshot_rid);
        routing_id_ptr = &snapshot_rid;
    }
    const blob_t &routing_id = *routing_id_ptr;
    const unsigned char *routing_id_data = routing_id.size () > 0 ? routing_id.data () : NULL;
    endpoint_uri_pair_t endpoint_pair = pipe_->get_endpoint_pair ();
    endpoint_pair.connection_id = pipe_->get_transport_connection_id ();
    uint64_t values[1] = {static_cast<uint64_t> (weight_)};
    event (endpoint_pair, routing_id_data, routing_id.size (), values, 1,
           ZLINK_EVENT_PEER_WEIGHT_CHANGED, 0, pipe_->get_transport_lane (),
           pipe_->get_transport_pair_id (),
           pipe_->get_transport_pair_generation ());
}

void zlink::socket_base_t::event (const endpoint_uri_pair_t &endpoint_uri_pair_,
                                  const unsigned char *routing_id_,
                                  size_t routing_id_size_,
                                  uint64_t values_[],
                                  uint64_t values_count_,
                                  uint64_t type_,
                                  uint32_t internal_flags_,
                                  transport_lane_t transport_lane_,
                                  uint64_t transport_pair_id_,
                                  uint64_t transport_pair_generation_)
{
    if (monitor_runtime ().events_atomic.load (std::memory_order_acquire) == 0)
        return;

    bool enqueue = false;
    monitor_event_record_t record;
    {
        scoped_lock_t lock (monitor_runtime ().sync);
        if (monitor_runtime ().events & type_) {
            enqueue = build_monitor_event_record (
              &record, type_, values_, values_count_, routing_id_,
              routing_id_size_, endpoint_uri_pair_);
            if (enqueue)
                record.internal_flags = internal_flags_;
            if (enqueue) {
                record.transport_lane = transport_lane_;
                record.transport_pair_id = transport_pair_id_;
                record.transport_pair_generation = transport_pair_generation_;
            }
        }
    }
    //  A reliable internal monitor waits for its bounded queue. Keep the
    //  monitor lifecycle lock out of that wait so stop_monitor can wake it.
    if (enqueue)
        enqueue_monitor_event (record);
}

void zlink::socket_base_t::monitor_task_main (void *arg_)
{
    static_cast<socket_base_t *> (arg_)->pump_monitor_events ();
}

void zlink::socket_base_t::pump_monitor_events ()
{
    monitor_runtime_t &monitor = monitor_runtime ();
    control_runtime_t *runtime = get_ctx ()->control_runtime_if_started ();
    void *monitor_socket = monitor.socket;
    monitor_event_record_t record;
    if (debug_env_enabled ("ZLINK_MONITOR_TASK_DIAG"))
        fprintf (stderr, "raw-monitor-task source-socket=%p\n", static_cast<void *> (this));
    try {
        while (true) {
            if (!monitor.copy_worker_event (&record))
                return;
            if (monitor_socket && !dispatch_monitor_event (monitor_socket, record)) {
                break;
            }
            monitor.complete_worker_event ();
        }
    }
    catch (const std::bad_alloc &) {
        // The admitted front record survives allocation failure. The queue
        // owner below uses the same pending-work deadline as a failed send.
    }
    monitor.retry_worker_events (runtime);
}

void zlink::socket_base_t::enqueue_monitor_event (const monitor_event_record_t &record_)
{
    monitor_runtime ().enqueue_worker_event (record_, get_ctx ()->control_runtime_if_started ());
}

bool zlink::socket_base_t::build_monitor_event_record (
  monitor_event_record_t *out_,
  uint64_t event_,
  const uint64_t values_[],
  uint64_t values_count_,
  const unsigned char *routing_id_,
  size_t routing_id_size_,
  const endpoint_uri_pair_t &endpoint_uri_pair_) const
{
    if (!out_ || values_count_ > monitor_max_values
        || routing_id_size_ > sizeof (out_->routing_id.data))
        return false;

    out_->event = event_;
    out_->values_count = values_count_;
    memset (out_->values, 0, sizeof (out_->values));
    for (uint64_t i = 0; i < values_count_; ++i)
        out_->values[i] = values_[i];
    memset (&out_->routing_id, 0, sizeof (out_->routing_id));
    out_->routing_id.size = static_cast<uint8_t> (routing_id_size_);
    if (routing_id_size_ > 0 && routing_id_)
        memcpy (out_->routing_id.data, routing_id_, routing_id_size_);
    out_->endpoint_uri_pair = endpoint_uri_pair_;
    return true;
}

bool zlink::socket_base_t::dispatch_monitor_event (void *monitor_socket_,
                                                   const monitor_event_record_t &record_) const
{
    if (!monitor_socket_)
        return false;

    socket_monitor_internal_event_t wire_event;
    memset (&wire_event, 0, sizeof (wire_event));
    wire_event.event.event = record_.event;
    if (record_.values_count > 0)
        wire_event.event.value = record_.values[0];
    wire_event.event.routing_id = record_.routing_id;
    wire_event.event.connection_id = record_.endpoint_uri_pair.connection_id;
    wire_event.event.transport_lane = static_cast<uint32_t> (record_.transport_lane);
    wire_event.event.flags = record_.internal_flags;
    wire_event.connection_id = record_.endpoint_uri_pair.connection_id;
    wire_event.transport_pair_id = record_.transport_pair_id;
    wire_event.transport_pair_generation = record_.transport_pair_generation;
    wire_event.transport_lane = static_cast<uint32_t> (record_.transport_lane);
    wire_event.internal_flags = record_.internal_flags;

    zlink::copy_fixed_c_string_from_bytes (wire_event.event.local_addr,
                                           sizeof (wire_event.event.local_addr),
                                           record_.endpoint_uri_pair.local.data (),
                                           record_.endpoint_uri_pair.local.size ());
    zlink::copy_fixed_c_string_from_bytes (wire_event.event.remote_addr,
                                           sizeof (wire_event.event.remote_addr),
                                           record_.endpoint_uri_pair.remote.data (),
                                           record_.endpoint_uri_pair.remote.size ());

    scoped_msg_t msg;
    if (zlink_msg_init_size (msg.get (), sizeof (wire_event)) != ZLINK_CONFIG_OK) {
        // init_size invalidates its output on allocation failure. Restore an
        // empty valid frame for the existing scoped owner to release.
        zlink_msg_init (msg.get ());
        return false;
    }
    memcpy (zlink_msg_data (msg.get ()), &wire_event, sizeof (wire_event));
    const int send_flags =
      monitor_runtime ().lossy.load (std::memory_order_acquire) ? ZLINK_DONTWAIT : 0;
    return zlink::send_msg_internal (monitor_socket_, msg.get (), send_flags) != -1;
}

void zlink::socket_base_t::stop_monitor (bool send_monitor_stopped_event_)
{
    socket_base_t *monitor_socket = detach_monitor_socket (send_monitor_stopped_event_);
    if (monitor_socket)
        monitor_socket->close ();
}

zlink::socket_base_t *
zlink::socket_base_t::detach_monitor_socket (bool send_monitor_stopped_event_)
{
    monitor_runtime_t &monitor = monitor_runtime ();
    scoped_lock_t operation_lock (monitor.operation_sync);
    socket_base_t *monitor_socket = NULL;
    uint64_t task_id = 0;
    uint64_t events = 0;
    bool release_async_owner = false;
    {
        scoped_lock_t lock (monitor.sync);
        if (!monitor.socket)
            return NULL;

        monitor.events_atomic.store (0, std::memory_order_release);
        monitor_socket = static_cast<socket_base_t *> (monitor.socket);
        task_id = monitor.retire_task ();
        events = monitor.events;
    }

    // Do not retain monitor.sync while processing the foreign PAIR or waiting
    // for its control task. The operation lock prevents a replacement from
    // publishing a different monitor until this retiring worker is gone.
    bool can_emit_monitor_stopped = false;
    if ((events & ZLINK_EVENT_MONITOR_STOPPED) && send_monitor_stopped_event_) {
        monitor_socket->process_commands (0, false);
        scoped_lock_t pipes_lock (monitor_socket->monitor_runtime ().sync);
        can_emit_monitor_stopped = monitor_socket->endpoint_runtime ().has_attached_pipes ();
    }

    if (task_id != 0) {
        control_runtime_t *runtime = get_ctx ()->control_runtime_if_started ();
        if (runtime)
            (void) runtime->remove_task (task_id);
    }

    if (can_emit_monitor_stopped) {
        uint64_t values[1] = {0};
        monitor_event_record_t record;
        if (build_monitor_event_record (&record, ZLINK_EVENT_MONITOR_STOPPED, values, 1, NULL, 0,
                                        endpoint_uri_pair_t ()))
            dispatch_monitor_event (monitor_socket, record);
    }

    {
        scoped_lock_t lock (monitor.sync);
        // pump_monitor_events() reads monitor.socket without monitor.sync.
        // remove_task() above is the worker boundary, so clear it only now.
        monitor.stop_task ();
        monitor.socket = NULL;
        monitor.events = 0;
        monitor.lossy.store (true, std::memory_order_release);
        release_async_owner =
          monitor.owns_async_command_processing.load (
            std::memory_order_acquire);
    }

    if (release_async_owner)
        release_monitor_async_command_processing ();
    return monitor_socket;
}
