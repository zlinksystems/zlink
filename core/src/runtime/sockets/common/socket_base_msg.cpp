/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "sockets/common/socket_base.hpp"
#include "sockets/common/blocking_receive_test_hook.hpp"
#include "core/ctx.hpp"
#include "core/ctx_physical_queue_registry.hpp"
#include "sockets/common/socket_submit_retry_fault_injection.hpp"
#include "utils/err.hpp"
#include "utils/likely.hpp"

#include <atomic>
#include <limits>

namespace
{
#ifdef ZLINK_BUILD_TESTS
thread_local zlink::blocking_receive_test_hook_t blocking_receive_hook = NULL;
thread_local void *blocking_receive_hook_data = NULL;
#endif

void prepare_direct_send_message (zlink::msg_t *msg_, int flags_)
{
    msg_->reset_flags (zlink::msg_t::more);
    if (flags_ & ZLINK_SNDMORE)
        msg_->set_flags (zlink::msg_t::more);
}

bool is_submit_retry_errno (int err_)
{
    return err_ == ENOTCONN || err_ == EHOSTUNREACH || err_ == ECONNREFUSED;
}

bool submit_retry_enabled (const zlink::options_t &options_, int flags_)
{
    return (flags_ & ZLINK_DONTWAIT) == 0
           && options_.submit_retry_mode == ZLINK_SUBMIT_RETRY_LOCAL_FAILURE
           && options_.submit_retry_timeout > 0 && options_.submit_retry_attempts > 0
           && options_.reconnect_ivl > 0;
}

int effective_submit_retry_timeout (const zlink::options_t &options_)
{
    const int sndtimeo = options_.sndtimeo.load ();
    if (sndtimeo <= 0)
        return options_.submit_retry_timeout;
    return options_.submit_retry_timeout < sndtimeo ? options_.submit_retry_timeout
                                                    : sndtimeo;
}

int submit_retry_wait_ms (int remaining_ms_)
{
    if (remaining_ms_ <= 0)
        return 0;
    return remaining_ms_ < 20 ? remaining_ms_ : 20;
}

template <typename PreReceive, typename Receive>
int receive_once_guarded_with_pre (
  zlink::socket_receive_runtime_t &runtime_,
  const PreReceive &pre_receive_,
  const Receive &receive_,
  uint64_t *observed_epoch_out_,
  zlink::socket_receive_record_scope_t *record_scope_ = NULL,
  bool defer_record_scope_ = false)
{
    zlink::socket_receive_attempt_scope_t entry (runtime_);
    if (unlikely (!entry.admitted ()))
        return -1;
    // Run periodic in-turn command polling before recording observed_epoch and
    // before prepare_receive_attempt() arms the public delivery hold. If
    // process_commands() ran while the hold was active and unbound, an
    // activate_read for another count-1 TCP pipe Pk would be suppressed by
    // completion_blocked_by_public_delivery(Pk) and then overwritten when
    // bind_public_part_receive_delivery_hold(Pj) binds to the actually-read
    // pipe Pj, permanently stalling Pk.
    if (unlikely (pre_receive_ () != 0))
        return -1;
    if (observed_epoch_out_)
        *observed_epoch_out_ = runtime_.progress_epoch.load (std::memory_order_acquire);
    if (record_scope_ && !defer_record_scope_
        && record_scope_->prepare_receive_attempt () != 0)
        return -1;
    if (record_scope_ && defer_record_scope_)
        record_scope_->begin_deferred_attempt (&runtime_);
    const int rc = receive_ ();
    if (record_scope_ && defer_record_scope_)
        record_scope_->end_deferred_attempt ();
    if (record_scope_
        && (!defer_record_scope_ || record_scope_->owns (&runtime_))) {
        if (rc == 0)
            record_scope_->adopt (&runtime_, entry.release ());
        else {
            record_scope_->rollback_receive_attempt ();
            record_scope_->release ();
        }
    }
    return rc;
}

template <typename Receive>
int receive_once_guarded (zlink::socket_receive_runtime_t &runtime_,
                          const Receive &receive_,
                          uint64_t *observed_epoch_out_,
                          zlink::socket_receive_record_scope_t *record_scope_ = NULL,
                          bool defer_record_scope_ = false)
{
    return receive_once_guarded_with_pre (
      runtime_, [] () -> int { return 0; }, receive_, observed_epoch_out_,
      record_scope_, defer_record_scope_);
}

bool receive_multipart_abort_as_no_data (int rc_,
                                         bool *multipart_aborted_out_)
{
    if (rc_ == 0 || errno != ECONNABORTED)
        return false;

    // fq_t uses ECONNABORTED as an internal record-boundary marker when the
    // pipe that supplied an exposed multipart prefix disappears.  Return one
    // transient miss to the public caller without retrying into another
    // pipe's message.
    if (multipart_aborted_out_)
        *multipart_aborted_out_ = true;
    errno = EAGAIN;
    return true;
}
}

#ifdef ZLINK_BUILD_TESTS
void zlink::test_set_blocking_receive_hook (blocking_receive_test_hook_t hook_,
                                           void *data_)
{
    blocking_receive_hook = hook_;
    blocking_receive_hook_data = data_;
}

void zlink::test_blocking_receive_phase (blocking_receive_test_phase_t phase_)
{
    if (blocking_receive_hook)
        blocking_receive_hook (phase_, blocking_receive_hook_data);
}
#endif


bool zlink::socket_base_t::retain_received_source_pipe_ref (pipe_t *pipe_) const
{
    if (!pipe_)
        return false;
    return pipe_->retain_lifetime_ref ();
}

void zlink::socket_base_t::resolve_received_source_pipe_pin (
  const msg_t &msg_,
  socket_receive_record_scope_t *record_scope_,
  bool defer_record_scope_,
  bool pin_source_pipe_out_,
  bool pin_terminal_source_pipe_out_,
  pipe_t **source_pipe_out_,
  bool *source_pipe_pinned_out_) const
{
    if (!pin_source_pipe_out_ || !source_pipe_out_ || !*source_pipe_out_)
        return;

    // Unified pin rule for DEALER (recv_common/recv_pipe) and ROUTER
    // (recv_routed): pin only when the source pipe may outlive the retained
    // receive turn. All three pipe destruction paths (D1 term-ack at
    // pipe_transport.cpp:357, D2 final release after terminal at pipe.cpp:484,
    // D3 inbound queue cleanup at pipe_transport.cpp:349) run inside command
    // drain under the socket turn (socket_base_lifecycle.cpp:479-487) or
    // strictly after D1. A terminal single-frame record finished inside a
    // retained receive turn therefore needs no lifetime ref.
    const bool source_outlives_turn =
      pin_terminal_source_pipe_out_ || (msg_.flags () & msg_t::more) != 0;
    if (source_outlives_turn) {
        if (retain_received_source_pipe_ref (*source_pipe_out_)) {
            if (source_pipe_pinned_out_)
                *source_pipe_pinned_out_ = true;
#ifdef ZLINK_BUILD_TESTS
            _test_received_source_pipe_pin_count.fetch_add (
              1, std::memory_order_release);
#endif
        } else {
            *source_pipe_out_ = NULL;
        }
        return;
    }

    const bool turn_retained =
      record_scope_ != NULL
      && (!defer_record_scope_
          || record_scope_->owns (
            const_cast<receive_runtime_t *> (&_runtime.receive_runtime)));
    if (!turn_retained)
        *source_pipe_out_ = NULL;
}

int zlink::socket_base_t::send (msg_t *msg_, int flags_)
{
    // Hot path: every public single-part send pays this steady-state cost.
    // Keep lifecycle/backpressure logic correct, but avoid thickening the
    // success path with new work that is not contract-critical.
    socket_public_send_scope_t send_scope (lifecycle_coordinator (), true);
    if (!send_scope.acquired ())
        return -1;

    return send_scoped (msg_, flags_, send_scope);
}

void zlink::socket_base_t::drain_send_fc_queue ()
{
    static const size_t send_fc_max_per_turn = 64;
    size_t total_processed = 0;

    while (total_processed < send_fc_max_per_turn) {
        send_fc_node_t *head =
          _send_fc_head.exchange (NULL, std::memory_order_acq_rel);
        if (!head)
            break;

        // Reverse LIFO Treiber stack into FIFO submission order.
        send_fc_node_t *fifo = NULL;
        size_t batch_size = 0;
        while (head) {
            send_fc_node_t *const next = head->next;
            head->next = fifo;
            fifo = head;
            head = next;
            ++batch_size;
        }

#ifdef ZLINK_BUILD_TESTS
        _test_send_fc_batch_count.fetch_add (1, std::memory_order_relaxed);
        _test_send_fc_combined_count.fetch_add (batch_size,
                                                std::memory_order_relaxed);
        uint64_t prev_max =
          _test_send_fc_max_batch_size.load (std::memory_order_relaxed);
        while (batch_size > prev_max
               && !_test_send_fc_max_batch_size.compare_exchange_weak (
                 prev_max, batch_size, std::memory_order_relaxed,
                 std::memory_order_relaxed)) {
        }
#endif

        if (unlikely (_ctx_terminated)) {
            while (fifo) {
                send_fc_node_t *const next = fifo->next;
                fifo->rc = -1;
                fifo->err = ETERM;
                fifo->fallback = false;
                fifo->done.store (1, std::memory_order_release);
                fifo = next;
            }
            total_processed += batch_size;
            continue;
        }

        // One throttled command drain per combined batch.
        const int cmd_rc = process_commands (0, true);
        if (unlikely (cmd_rc != 0)) {
            const int cmd_err = errno;
            while (fifo) {
                send_fc_node_t *const next = fifo->next;
                if (fifo->manage_public_send_recovery)
                    dispatch_runtime ().clear_send_recovery_pending ();
                fifo->rc = -1;
                fifo->err = cmd_err;
                fifo->fallback = false;
                fifo->done.store (1, std::memory_order_release);
                fifo = next;
            }
            total_processed += batch_size;
            continue;
        }

        while (fifo) {
            send_fc_node_t *const node = fifo;
            send_fc_node_t *const next = node->next;
            int rc = -1;
            int err = 0;
            bool fallback = false;

            if (unlikely (!node->msg || !node->msg->check ())) {
                err = EFAULT;
            } else if (node->kind == send_fc_kind_selected_pipe) {
                pipe_t *selected = NULL;
                if (xselect_routed_submit_pipe (&selected, false) != 0
                    || !selected) {
                    fallback = true;
                } else {
                    rc = xsend_selected_pipe (
                      selected, node->msg, ZLINK_DONTWAIT, false, NULL, NULL,
                      NULL, pipe_write_complete_record);
                    err = rc == 0 ? 0 : errno;
                    if (rc != 0
                        && (err == EAGAIN || err == ENOTCONN
                            || err == EHOSTUNREACH))
                        fallback = true;
                }
            } else if (unlikely (node->kind == send_fc_kind_routed
                                 && !node->target_rid)) {
                err = EFAULT;
            } else if (unlikely (options.type != ZLINK_CORE_SOCKET_STREAM
                                 && node->msg->size ()
                                      > static_cast<size_t> (
                                        std::numeric_limits<
                                          uint32_t>::max ()))) {
                err = EMSGSIZE;
            } else {
                prepare_direct_send_message (node->msg, node->flags);
                _auto_hwm_send_attempts.fetch_add (1,
                                                   std::memory_order_relaxed);
                pipe_message_admission_t first_admission =
                  pipe_message_admission_invalid;
                rc = node->kind == send_fc_kind_routed
                       ? xsend_routed (node->target_rid, node->msg, NULL, 0,
                                       NULL, 0, 0, &first_admission, NULL,
                                       NULL, NULL, 0, false,
                                       pipe_write_complete_record)
                       : xsend_pipe (node->msg, NULL, &first_admission, NULL,
                                     NULL, pipe_write_complete_record);
                err = rc == 0 ? 0 : errno;
                if (rc == 0) {
                    if (node->manage_public_send_recovery)
                        clear_public_send_recovery_state ();
                } else if (unlikely (rc == -2)) {
                    fallback = true;
                } else {
                    if (first_admission == pipe_message_admission_hwm_full)
                        _auto_hwm_send_blocked_attempts.fetch_add (
                          1, std::memory_order_relaxed);
                    if (unlikely (first_admission
                                  == pipe_message_admission_request_full)) {
                        if (node->manage_public_send_recovery) {
                            const bool was_pending =
                              dispatch_runtime ().send_recovery_pending ();
                            dispatch_runtime ().mark_send_recovery_pending ();
                            if (!was_pending)
                                static_cast<mailbox_t *> (_mailbox)->signal ();
                        }
                        rc = -1;
                        err = EAGAIN;
                    } else if ((node->flags & ZLINK_DONTWAIT) == 0
                               && (err == EAGAIN || err == ENOTCONN
                                   || err == EHOSTUNREACH
                                   || err == ECONNREFUSED)) {
                        // Never block the combiner on a single waiter's retry.
                        fallback = true;
                    } else {
                        const bool retryable =
                          err == EAGAIN || is_submit_retry_errno (err);
                        if (node->manage_public_send_recovery) {
                            if (retryable)
                                arm_send_recovery_after_backpressure ();
                            else
                                dispatch_runtime ()
                                  .clear_send_recovery_pending ();
                        }
                        rc = -1;
                    }
                }
            }

            node->rc = rc;
            node->err = err;
            node->fallback = fallback;
            // Release-store done last: waiter may destroy stack node right after.
            node->done.store (1, std::memory_order_release);
            fifo = next;
        }

        total_processed += batch_size;
    }
}

void zlink::socket_base_t::finish_send_fc_unlock (bool leave_complete_)
{
    socket_lifecycle_coordinator_t &lifecycle = lifecycle_coordinator ();
    if (_send_fc_head.load (std::memory_order_relaxed) != NULL)
        drain_send_fc_queue ();

    // Do not touch `this` after releasing `public_api_inflight`: a concurrent
    // zlink_close() may destroy the socket once inflight reaches zero. Any
    // waiter that pushed concurrently holds its own enter_public_api() and
    // self-promotes via try_lock_public_api_sync() in submit_via_send_fc().
    if (leave_complete_)
        lifecycle.leave_public_send (true, false);
    else
        lifecycle.unlock_public_api_sync ();
}

void zlink::socket_base_t::submit_via_send_fc (
  send_fc_kind_t kind_,
  const zlink_routing_id_t *target_rid_,
  msg_t *msg_,
  int flags_,
  bool manage_public_send_recovery_,
  send_fc_node_t *node_)
{
    socket_lifecycle_coordinator_t &lifecycle = lifecycle_coordinator ();
    if (!lifecycle.enter_public_send (false, false, NULL, NULL)) {
        node_->rc = -1;
        node_->err = errno;
        node_->fallback = false;
        return;
    }

    node_->next = NULL;
    node_->kind = kind_;
    node_->target_rid = target_rid_;
    node_->msg = msg_;
    node_->flags = flags_;
    node_->manage_public_send_recovery = manage_public_send_recovery_;
    node_->done.store (0, std::memory_order_relaxed);
    node_->fallback = false;
    node_->rc = -1;
    node_->err = 0;

    // Push onto lock-free MPSC Treiber stack.
    send_fc_node_t *old_head = _send_fc_head.load (std::memory_order_relaxed);
    do {
        node_->next = old_head;
    } while (!_send_fc_head.compare_exchange_weak (
      old_head, node_, std::memory_order_seq_cst, std::memory_order_relaxed));

#ifdef ZLINK_BUILD_TESTS
    _test_send_fc_enqueued_count.fetch_add (1, std::memory_order_relaxed);
#endif

    // Lost-wakeup prevention: paired with seq_cst unlock + seq_cst head load
    // in finish_send_fc_unlock(). Also re-check on each backoff iteration so a
    // non-FC holder of public_api_sync_bit (e.g. setsockopt, recv, multipart
    // send) can never strand a queued waiter.
    unsigned int attempt = 0;
    while (node_->done.load (std::memory_order_acquire) == 0) {
        if (!lifecycle.public_api_sync_held ()
            && lifecycle.try_lock_public_api_sync ()) {
            drain_send_fc_queue ();
            lifecycle.unlock_public_api_sync ();
            continue;
        }
        socket_lifecycle_coordinator_t::sync_backoff (attempt);
        if (attempt < socket_lifecycle_coordinator_t::sync_yield_limit ())
            ++attempt;
    }

    lifecycle.leave_public_send (false, false);
}

int zlink::socket_base_t::send_complete_record (
  msg_t *msg_, int flags_, bool manage_public_send_recovery_,
  std::optional<socket_public_send_scope_t> *hold_scope_)
{
    if (hold_scope_)
        return begin_complete_send_scope (hold_scope_)
                 ? send_scoped (msg_, flags_, **hold_scope_, NULL, false, NULL,
                                NULL, manage_public_send_recovery_)
                 : -1;

    socket_lifecycle_coordinator_t &lifecycle = lifecycle_coordinator ();
    const socket_lifecycle_coordinator_t::public_send_fast_enter_result_t
      enter = lifecycle.try_enter_public_send_fast ();
    if (enter == socket_lifecycle_coordinator_t::public_send_fast_closed)
        return -1;

    if (enter == socket_lifecycle_coordinator_t::public_send_fast_contended) {
        send_fc_node_t node;
        submit_via_send_fc (send_fc_kind_plain, NULL, msg_, flags_,
                            manage_public_send_recovery_, &node);
        if (!node.fallback) {
            errno = node.err;
            return node.rc;
        }
    } else if (enter
               == socket_lifecycle_coordinator_t::public_send_fast_entered) {
        socket_public_send_scope_t send_scope (
          lifecycle, socket_public_send_fast_adopt_tag_t ());
        const int rc = send_scoped (msg_, flags_, send_scope, NULL, false, NULL,
                                    NULL, manage_public_send_recovery_);
        const int saved_errno = errno;
        if (send_scope.sync_locked ()) {
            send_scope.detach_for_fc_unlock ();
            finish_send_fc_unlock (true);
        }
        errno = saved_errno;
        return rc;
    }

    socket_public_send_scope_t send_scope (
      lifecycle, true, socket_send_admission_complete);
    if (!send_scope.acquired ())
        return -1;

    return send_scoped (msg_, flags_, send_scope, NULL, false, NULL, NULL,
                        manage_public_send_recovery_);
}

int zlink::socket_base_t::send_scoped (msg_t *msg_,
                                       int flags_,
                                       socket_public_send_scope_t &send_scope,
                                       pipe_t **pipe_out_,
                                       bool report_multipart_abort_,
                                       pipe_write_observer_fn observer_,
                                       void *observer_userdata_,
                                       bool manage_public_send_recovery_)
{
    return send_direct_with_retry (NULL, msg_, flags_, send_scope,
                                   report_multipart_abort_, pipe_out_, 0, 0,
                                   true, false, observer_, observer_userdata_,
                                   0, manage_public_send_recovery_);
}

int zlink::socket_base_t::send_routed (const zlink_routing_id_t *target_rid_,
                                       msg_t *msg_,
                                       int flags_)
{
    socket_public_send_scope_t send_scope (lifecycle_coordinator (), true);
    if (!send_scope.acquired ())
        return -1;

    return send_routed_scoped (target_rid_, msg_, flags_, send_scope);
}

int zlink::socket_base_t::send_routed_complete_record (
  const zlink_routing_id_t *target_rid_, msg_t *msg_, int flags_,
  bool manage_public_send_recovery_,
  std::optional<socket_public_send_scope_t> *hold_scope_)
{
    if (hold_scope_)
        return begin_complete_send_scope (hold_scope_)
                 ? send_routed_scoped (target_rid_, msg_, flags_,
                                       **hold_scope_,
                                       manage_public_send_recovery_)
                 : -1;

    if (unlikely (!target_rid_)) {
        errno = EFAULT;
        return -1;
    }

    socket_lifecycle_coordinator_t &lifecycle = lifecycle_coordinator ();
    const socket_lifecycle_coordinator_t::public_send_fast_enter_result_t
      enter = lifecycle.try_enter_public_send_fast ();
    if (enter == socket_lifecycle_coordinator_t::public_send_fast_closed)
        return -1;

    if (enter == socket_lifecycle_coordinator_t::public_send_fast_contended) {
        send_fc_node_t node;
        submit_via_send_fc (send_fc_kind_routed, target_rid_, msg_, flags_,
                            manage_public_send_recovery_, &node);
        if (!node.fallback) {
            errno = node.err;
            return node.rc;
        }
    } else if (enter
               == socket_lifecycle_coordinator_t::public_send_fast_entered) {
        socket_public_send_scope_t send_scope (
          lifecycle, socket_public_send_fast_adopt_tag_t ());
        const int rc =
          send_routed_scoped (target_rid_, msg_, flags_, send_scope,
                              manage_public_send_recovery_);
        const int saved_errno = errno;
        if (send_scope.sync_locked ()) {
            send_scope.detach_for_fc_unlock ();
            finish_send_fc_unlock (true);
        }
        errno = saved_errno;
        return rc;
    }

    socket_public_send_scope_t send_scope (
      lifecycle, true, socket_send_admission_complete);
    if (!send_scope.acquired ())
        return -1;

    return send_routed_scoped (target_rid_, msg_, flags_, send_scope,
                               manage_public_send_recovery_);
}

int zlink::socket_base_t::select_routed_submit_target (
  const zlink_routing_id_t *router_rid_or_null_,
  zlink_routed_submit_target_t *target_out_)
{
    if (!target_out_) {
        errno = EFAULT;
        return -1;
    }
    memset (target_out_, 0, sizeof (*target_out_));

    socket_public_send_scope_t send_scope (lifecycle_coordinator (), true);
    if (!send_scope.acquired ())
        return -1;
    if (unlikely (_ctx_terminated)) {
        errno = ETERM;
        return -1;
    }
    if (process_commands (0, true) != 0)
        return -1;

    return xselect_routed_submit_target (router_rid_or_null_, target_out_);
}

int zlink::socket_base_t::send_routed_scoped (const zlink_routing_id_t *target_rid_,
                                              msg_t *msg_,
                                              int flags_,
                                              socket_public_send_scope_t &send_scope,
                                              bool manage_public_send_recovery_)
{
    //  The one rule this frame owns.
    if (unlikely (!target_rid_)) {
        errno = EFAULT;
        return -1;
    }

    return send_direct_with_retry (target_rid_, msg_, flags_, send_scope, false,
                                   NULL, 0, 0, true, false, NULL, NULL, 0,
                                   manage_public_send_recovery_);
}

bool zlink::socket_base_t::begin_public_send_scope (
  std::optional<socket_public_send_scope_t> *scope_out_)
{
    if (!scope_out_) {
        errno = EFAULT;
        return false;
    }

    // Incremental multipart owns pipe-local staged state across public calls;
    // every socket send also fences socket-owned pipe selection/lifetime.
    scope_out_->emplace (lifecycle_coordinator (), true,
                         socket_send_admission_multipart);
    if (!(*scope_out_)->acquired ()) {
        scope_out_->reset ();
        return false;
    }
    return true;
}

bool zlink::socket_base_t::begin_public_api_scope (
  std::optional<socket_public_api_scope_t> *scope_out_)
{
    if (!scope_out_) {
        errno = EFAULT;
        return false;
    }
    scope_out_->emplace (lifecycle_coordinator ());
    if (!(*scope_out_)->acquired ()) {
        scope_out_->reset ();
        return false;
    }
    return true;
}

bool zlink::socket_base_t::begin_complete_send_scope (
  std::optional<socket_public_send_scope_t> *scope_out_)
{
    if (!scope_out_) {
        errno = EFAULT;
        return false;
    }

    scope_out_->emplace (lifecycle_coordinator (), true,
                         socket_send_admission_complete);
    if (!(*scope_out_)->acquired ()) {
        scope_out_->reset ();
        return false;
    }
    return true;
}

bool zlink::socket_base_t::xsubmit_retry_allowed (const zlink_routing_id_t *target_rid_,
                                                  int err_) const
{
    LIBZLINK_UNUSED (target_rid_);
    LIBZLINK_UNUSED (err_);
    return true;
}

int zlink::socket_base_t::send_direct_with_retry (const zlink_routing_id_t *target_rid_,
                                                  msg_t *msg_,
                                                  int flags_,
                                                  socket_public_send_scope_t &send_scope,
                                                  bool report_multipart_abort_,
                                                  pipe_t **pipe_out_,
                                                  uint64_t expected_transport_pair_id_,
                                                  uint64_t expected_transport_pair_generation_,
                                                  bool record_context_admission_,
                                                  bool commands_already_processed_,
                                                  pipe_write_observer_fn observer_,
                                                  void *observer_userdata_,
                                                  uint64_t
                                                    expected_route_incarnation_id_,
                                                  bool
                                                    manage_public_send_recovery_,
                                                  bool request_only_)
{
    zlink_assert (send_scope.acquired ());
    if (pipe_out_)
        *pipe_out_ = NULL;

    if (unlikely (_ctx_terminated)) {
        errno = ETERM;
        return -1;
    }

    if (unlikely (!msg_ || !msg_->check ())) {
        errno = EFAULT;
        return -1;
    }

    const auto finish_multipart_abort = [&] () -> int {
        // xsend has already rolled back the staged prefix. Never retry only
        // the failed continuation. Preserve its cause (for example EMSGSIZE,
        // EAGAIN or EHOSTUNREACH) for the public result mapper.
        if (manage_public_send_recovery_)
            dispatch_runtime ().clear_send_recovery_pending ();
        if (report_multipart_abort_ || (flags_ & ZLINK_DONTWAIT)
            || options.sndtimeo.load () == 0)
            return -1;

        // Legacy internal callers that do not request an abort report keep
        // the historical blocking-drop behavior.
        int abort_rc = msg_->close ();
        errno_assert (abort_rc == 0);
        abort_rc = msg_->init ();
        errno_assert (abort_rc == 0);
        return 0;
    };
    if (unlikely (options.type != ZLINK_CORE_SOCKET_STREAM
                  && msg_->size ()
                       > static_cast<size_t> (
                         std::numeric_limits<uint32_t>::max ()))) {
        errno = EMSGSIZE;
        return -1;
    }

    int rc = 0;
    if (!commands_already_processed_) {
        rc = process_commands (0, true);
        if (unlikely (rc != 0)) {
            if (manage_public_send_recovery_)
                dispatch_runtime ().clear_send_recovery_pending ();
            return -1;
        }
    }

    prepare_direct_send_message (msg_, flags_);

    if (record_context_admission_)
        _auto_hwm_send_attempts.fetch_add (1, std::memory_order_relaxed);
    pipe_message_admission_t first_admission =
      pipe_message_admission_invalid;
#ifdef ZLINK_BUILD_TESTS
    int injected_errno = 0;
    bool submit_failure_was_injected = false;
    if (zlink::socket_submit_retry_fault::consume (&injected_errno)) {
        submit_failure_was_injected = true;
        rc = -1;
        errno = injected_errno;
    } else
#endif
        rc = target_rid_
               ? xsend_routed (target_rid_, msg_, NULL, 0, pipe_out_,
                               expected_transport_pair_id_,
                               expected_transport_pair_generation_,
                               &first_admission, observer_, observer_userdata_,
                               NULL, expected_route_incarnation_id_,
                               request_only_, send_scope.write_mode ())
               : xsend_pipe (msg_, pipe_out_, &first_admission, observer_,
                             observer_userdata_, send_scope.write_mode ());
    if (record_context_admission_ && rc != 0
        && first_admission == pipe_message_admission_hwm_full)
        _auto_hwm_send_blocked_attempts.fetch_add (
          1, std::memory_order_relaxed);
    if (rc == 0) {
        if (manage_public_send_recovery_)
            clear_public_send_recovery_state ();
        return 0;
    }
    if (unlikely (rc == -2))
        return finish_multipart_abort ();
    if (unlikely (first_admission == pipe_message_admission_request_full)) {
        // Request-correlation capacity is returned only when the application
        // drains a terminal reply or timeout completion. A blocking retry here
        // would keep that same application thread inside submit until SNDTIMEO
        // and prevent it from making the progress that releases the capacity.
        // Publish the normal recovery edge, but return backpressure immediately
        // regardless of the ordinary send flags.
        // Correlation capacity is independent of pipe writability.  Do not
        // reconcile this edge with transport_has_out(): a writable pipe can
        // still be request-full and would otherwise publish false POLLOUT.
        if (manage_public_send_recovery_) {
            const bool was_pending =
              dispatch_runtime ().send_recovery_pending ();
            dispatch_runtime ().mark_send_recovery_pending ();
            if (!was_pending)
                static_cast<mailbox_t *> (_mailbox)->signal ();
        }
        errno = EAGAIN;
        return -1;
    }
    if (
#ifdef ZLINK_BUILD_TESTS
        !submit_failure_was_injected
        &&
#endif
        errno != EAGAIN && is_submit_retry_errno (errno)
        && (options.type == ZLINK_CORE_SOCKET_DEALER
            || options.type == ZLINK_CORE_SOCKET_ROUTER)) {
        // Application-first connect-before-bind keeps its count-unknown pipe
        // out of FQ/LB until the binder resolves the peer type. Preserve the
        // established public admission result for that live, held intent:
        // DONTWAIT reports temporary backpressure, not a refused peer. A test
        // fault represents the already-classified public failure and must not
        // be reclassified by unrelated staged state. This is an error-only
        // scan, so it does not thicken the steady-state send path.
        bool staged_pair_intent = false;
        {
            scoped_lock_t lock (monitor_runtime ().sync);
            const size_t count = endpoint_runtime ().attached_pipe_count ();
            for (size_t i = 0; i != count; ++i) {
                pipe_t *const pipe = endpoint_runtime ().attached_pipe (i);
                if (pipe && pipe->get_transport_pair_id () != 0
                    && pipe->get_transport_lane ()
                         == transport_lane_application
                    && pipe->get_transport_lane_count () == 0u) {
                    staged_pair_intent = true;
                    break;
                }
            }
        }
        if (staged_pair_intent)
            errno = EAGAIN;
    }
    if (errno != EAGAIN && (flags_ & ZLINK_DONTWAIT) == 0
        && options.sndtimeo.load () != 0 && !submit_retry_enabled (options, flags_)
        && is_submit_retry_errno (errno)
        && socket_has_manual_connect_endpoints ()
        && xsubmit_retry_allowed (target_rid_, errno)) {
        // Paired transports expose no application pipe until both lanes have
        // validated their handshake. A blocking send to a locally initiated
        // endpoint waits for that attach just as it waits for HWM credit.
        errno = EAGAIN;
    }
    if (manage_public_send_recovery_ && unlikely (errno != EAGAIN)
        && submit_retry_enabled (options, flags_)
        && is_submit_retry_errno (errno) && xsubmit_retry_allowed (target_rid_, errno)) {
        const uint64_t end = _clock.now_ms () + effective_submit_retry_timeout (options);
        int attempts_left = options.submit_retry_attempts;
        int last_errno = errno;
        if (manage_public_send_recovery_)
            arm_send_recovery_after_backpressure ();
        while (attempts_left > 0) {
            const uint64_t now = _clock.now_ms ();
            if (now >= end)
                break;
            int remaining = static_cast<int> (end - now);
            if (remaining <= 0)
                break;

            const int wait_ms = submit_retry_wait_ms (remaining);
            const uint64_t attempt_at =
              now + static_cast<uint64_t> (wait_ms);
            do {
                const uint64_t before_wait = _clock.now_ms ();
                if (before_wait >= attempt_at)
                    break;
                rc = process_commands (
                  static_cast<int> (attempt_at - before_wait), false);
                if (unlikely (rc != 0)) {
                    if (manage_public_send_recovery_)
                        dispatch_runtime ().clear_send_recovery_pending ();
                    return -1;
                }
            } while (_clock.now_ms () < attempt_at);
            if (_clock.now_ms () >= end)
                break;
            if (!dispatch_runtime ().send_recovery_ready ())
                continue;
            dispatch_runtime ().clear_send_recovery_ready ();
            --attempts_left;

            prepare_direct_send_message (msg_, flags_);
#ifdef ZLINK_BUILD_TESTS
            if (zlink::socket_submit_retry_fault::consume (&injected_errno)) {
                rc = -1;
                errno = injected_errno;
            } else
#endif
                rc = target_rid_
                       ? xsend_routed (target_rid_, msg_, NULL, 0, pipe_out_,
                                       expected_transport_pair_id_,
                                       expected_transport_pair_generation_, NULL,
                                       observer_, observer_userdata_, NULL,
                                       expected_route_incarnation_id_,
                                       request_only_, send_scope.write_mode ())
                       : xsend_pipe (msg_, pipe_out_, NULL, observer_,
                                     observer_userdata_, send_scope.write_mode ());
            if (unlikely (rc == -2))
                return finish_multipart_abort ();
            if (rc == 0) {
                if (manage_public_send_recovery_)
                    clear_public_send_recovery_state ();
                return 0;
            }
            if (errno != EAGAIN)
                last_errno = errno;
            if (errno != EAGAIN && !is_submit_retry_errno (errno))
                break;
            if (!xsubmit_retry_allowed (target_rid_, errno))
                break;
        }
        errno = last_errno;
    }
    if (unlikely (errno != EAGAIN)) {
        const int failure_errno = errno;
        const bool async_retryable =
          ((flags_ & ZLINK_DONTWAIT) || options.sndtimeo.load () == 0)
          && is_submit_retry_errno (failure_errno)
          && xsubmit_retry_allowed (target_rid_, failure_errno);
        if (async_retryable) {
            // A binding-owned async submit treats local connection admission
            // exactly like HWM recovery: retain the failed result for the
            // caller, but keep the recovery edge armed until an application
            // pipe attaches or becomes writable.  Clearing the pending bit
            // here loses the first-target wake after ECONNREFUSED.
            if (manage_public_send_recovery_)
                arm_send_recovery_after_backpressure ();
        } else {
            if (manage_public_send_recovery_)
                dispatch_runtime ().clear_send_recovery_pending ();
        }
        errno = failure_errno;
        return -1;
    }
    const int sndtimeo = options.sndtimeo.load ();
    if ((flags_ & ZLINK_DONTWAIT) || sndtimeo == 0) {
        if (manage_public_send_recovery_)
            arm_send_recovery_after_backpressure ();
        return -1;
    }

    int timeout = sndtimeo;
    const uint64_t end = timeout < 0 ? 0 : (_clock.now_ms () + timeout);
    // A mailbox-owned command path re-enters this socket to release byte
    // credit, so a blocking public send must let that command make progress.
    // A paired connector starts its temporary mailbox owner only after HELLO
    // reveals the peer type. A first blocking send can reach this wait while
    // the Application pipe is still held, before that handoff is visible. If
    // it keeps the lifecycle sync here, the session I/O callback cannot acquire
    // the same sync to request the lane-count owner decision and the send waits
    // until SNDTIMEO. Manual DEALER/ROUTER connects are paired transports, so
    // release the sync for their pre-owner handshake window as well as for an
    // owner that is already active.
    const bool paired_connect_owner_may_start =
      (options.type == ZLINK_CORE_SOCKET_DEALER
       || options.type == ZLINK_CORE_SOCKET_ROUTER)
      && socket_has_manual_connect_endpoints ();
    const bool retry_progress_owner_active =
      async_mailbox_owns_commands () || paired_connect_owner_may_start;
    const bool hold_sync_during_retry =
      send_scope.should_hold_sync_during_retry (retry_progress_owner_active);

    if (!hold_sync_during_retry)
        send_scope.release_sync_for_retry ();

    while (true) {
        rc = process_commands (timeout, false);
        if (unlikely (rc != 0)) {
            if (manage_public_send_recovery_)
                dispatch_runtime ().clear_send_recovery_pending ();
            return -1;
        }
        if (!hold_sync_during_retry)
            send_scope.reacquire_sync_after_retry ();
        rc = target_rid_
               ? xsend_routed (target_rid_, msg_, NULL, 0, pipe_out_,
                               expected_transport_pair_id_,
                               expected_transport_pair_generation_, NULL,
                               observer_, observer_userdata_, NULL,
                               expected_route_incarnation_id_,
                               request_only_, send_scope.write_mode ())
               : xsend_pipe (msg_, pipe_out_, NULL, observer_,
                             observer_userdata_, send_scope.write_mode ());
        if (unlikely (rc == -2))
            return finish_multipart_abort ();
        if (rc == 0) {
            if (manage_public_send_recovery_)
                clear_public_send_recovery_state ();
            break;
        }
        if (errno != EAGAIN && is_submit_retry_errno (errno)
            && socket_has_manual_connect_endpoints ()
            && xsubmit_retry_allowed (target_rid_, errno)) {
            // Pair admission can advance one mailbox command at a time.  A
            // later retry may therefore observe a newly attached but not yet
            // admitted lane and must keep waiting just like the first try.
            errno = EAGAIN;
        }
        if (!hold_sync_during_retry)
            send_scope.release_sync_for_retry ();
        if (unlikely (errno != EAGAIN)) {
            if (manage_public_send_recovery_)
                dispatch_runtime ().clear_send_recovery_pending ();
            return -1;
        }
        if (manage_public_send_recovery_)
            arm_send_recovery_after_backpressure ();
        if (timeout > 0) {
            timeout = static_cast<int> (end - _clock.now_ms ());
            if (timeout <= 0) {
                errno = EAGAIN;
                return -1;
            }
        }
    }

    return 0;
}

int zlink::socket_base_t::rollback ()
{
    socket_lifecycle_coordinator_t &lifecycle = lifecycle_coordinator ();
    socket_public_api_scope_t admission (lifecycle);
    if (!admission.acquired ())
        return -1;

    if (unlikely (_ctx_terminated)) {
        errno = ETERM;
        return -1;
    }

    socket_public_api_lock_scope_t guard (lifecycle);
    const int rc = xrollback ();
    return rc;
}

int zlink::socket_base_t::rollback_scoped (socket_public_send_scope_t &scope_)
{
    zlink_assert (
      scope_.acquired ()
      || (lifecycle_coordinator ().public_close_requested ()
          && scope_.close_cleanup_ready ()));
    // A blocking send releases the lifecycle sync while its async command
    // owner makes progress. process_commands() can then fail or time out
    // before the retry path reacquires it. Rollback is socket-state mutation,
    // so centralize the hand-back here rather than relying on every caller.
    scope_.relock_sync ();
    const int rc = xrollback ();
    return rc;
}

int zlink::socket_base_t::poll_receive_tick_in_turn ()
{
    if (command_runtime ().tick_recv_in_turn (inbound_poll_rate)
        && unlikely (process_commands (0, false) != 0))
        return -1;
    return 0;
}

int zlink::socket_base_t::recv (msg_t *msg_, int flags_,
                                bool *multipart_aborted_out_)
{
    // Plain public receive is the dominant data-plane role. Keep its state
    // machine explicit instead of routing every frame through the routed
    // receive policy branch in recv_common(). The guarded receive
    // operation still owns the public/async reader handoff.
    if (multipart_aborted_out_)
        *multipart_aborted_out_ = false;
    if (unlikely (_ctx_terminated)) {
        errno = ETERM;
        return -1;
    }
    if (unlikely (!msg_ || !msg_->check ())) {
        errno = EFAULT;
        return -1;
    }

    const auto poll_tick_once = [this] () -> int { return poll_receive_tick_in_turn (); };
    const auto recv_once = [&] () -> int { return xrecv (msg_); };
    uint64_t observed_epoch = 0;
    int rc = receive_once_guarded_with_pre (
      receive_runtime (), poll_tick_once, recv_once, &observed_epoch);
    if (unlikely (receive_multipart_abort_as_no_data (
          rc, multipart_aborted_out_)))
        return -1;
    if (unlikely (rc != 0 && errno != EAGAIN))
        return -1;
    if (rc == 0) {
        extract_flags (msg_);
        return 0;
    }

    int timeout = (flags_ & ZLINK_DONTWAIT) ? 0 : receive_timeout_ms ();
    if (timeout == 0) {
        if (unlikely (process_commands (0, false) != 0))
            return -1;
        command_runtime ().reset_recv_ticks ();
        rc = receive_once_guarded (receive_runtime (), recv_once,
                                   &observed_epoch);
        if (unlikely (receive_multipart_abort_as_no_data (
              rc, multipart_aborted_out_)))
            return -1;
        if (rc < 0)
            return rc;
        extract_flags (msg_);
        return 0;
    }

    const uint64_t end = timeout < 0 ? 0 : (_clock.now_ms () + timeout);
    bool block = command_runtime ().should_block_on_recv ();
    while (true) {
        //  stop() publishes termination before it queues the administrative
        //  command. A receive already inside this loop must observe the same
        //  ETERM that the entry check gives a receive starting one
        //  instruction later, exactly as the blocking send loop does.
        if (unlikely (_ctx_terminated)) {
            errno = ETERM;
            return -1;
        }
        const int progress_rc =
          wait_blocking_receive (observed_epoch, block ? timeout : 0);
        if (unlikely (progress_rc != 0))
            return -1;
        rc = receive_once_guarded (receive_runtime (), recv_once,
                                   &observed_epoch);
        if (unlikely (receive_multipart_abort_as_no_data (
              rc, multipart_aborted_out_)))
            return -1;
        if (rc == 0) {
            command_runtime ().reset_recv_ticks ();
            break;
        }
        if (unlikely (errno != EAGAIN))
            return -1;
        block = true;
        if (timeout > 0) {
            timeout = static_cast<int> (end - _clock.now_ms ());
            if (timeout <= 0) {
                errno = EAGAIN;
                return -1;
            }
        }
    }

    extract_flags (msg_);
    return 0;
}

int zlink::socket_base_t::recv_common (
  msg_t *msg_, int flags_,
  receive_runtime_t::mode_t mode_, pipe_t **pipe_out_,
  zlink_routing_id_t *source_rid_out_,
  uint64_t *connection_id_out_, bool pin_pipe_out_,
  socket_receive_record_scope_t *record_scope_,
  bool pin_terminal_pipe_out_,
  bool *pipe_pinned_out_)
{
    if (pipe_pinned_out_)
        *pipe_pinned_out_ = false;
    if (pipe_out_)
        *pipe_out_ = NULL;
    if (source_rid_out_)
        source_rid_out_->size = 0;
    if (connection_id_out_)
        *connection_id_out_ = 0;
    if (unlikely (_ctx_terminated)) {
        errno = ETERM;
        return -1;
    }
    if (unlikely (!msg_ || !msg_->check ())) {
        errno = EFAULT;
        return -1;
    }

    const auto poll_tick_once = [this] () -> int { return poll_receive_tick_in_turn (); };
    const auto recv_once = [&] () -> int {
        int rc = 0;
        if (mode_ == receive_runtime_t::mode_pipe)
            rc = xrecv_pipe (msg_, pipe_out_);
        else if (mode_ == receive_runtime_t::mode_routed)
            rc = xrecv_routed (
              msg_, source_rid_out_, connection_id_out_, pipe_out_, NULL,
              NULL, NULL);
        else
            rc = xrecv (msg_);
        // Socket-specific readers may expose the pipe they attempted before
        // discovering that no frame was available. The public helper only
        // transfers a lifetime pin with a consumed frame, so never let a
        // failure path look pinned to its caller.
        if (rc != 0 && pipe_out_)
            *pipe_out_ = NULL;
        if (rc == 0)
            resolve_received_source_pipe_pin (
              *msg_, record_scope_, false, pin_pipe_out_,
              pin_terminal_pipe_out_, pipe_out_, pipe_pinned_out_);
        return rc;
    };

    uint64_t observed_epoch = 0;
    int rc = receive_once_guarded_with_pre (
      receive_runtime (), poll_tick_once, recv_once, &observed_epoch,
      record_scope_);
    if (record_scope_ && record_scope_->admission_failed ())
        return -1;
    if (unlikely (receive_multipart_abort_as_no_data (rc, NULL)))
        return -1;
    if (unlikely (rc != 0 && errno != EAGAIN))
        return -1;
    if (rc == 0) {
        extract_flags (msg_);
        return 0;
    }

    int timeout = (flags_ & ZLINK_DONTWAIT) ? 0 : receive_timeout_ms ();
    if (timeout == 0) {
        if (unlikely (process_commands (0, false) != 0))
            return -1;
        command_runtime ().reset_recv_ticks ();
        rc = receive_once_guarded (receive_runtime (), recv_once,
                                   &observed_epoch, record_scope_);
        if (record_scope_ && record_scope_->admission_failed ())
            return -1;
        if (unlikely (receive_multipart_abort_as_no_data (rc, NULL)))
            return -1;
        if (rc < 0)
            return rc;
        extract_flags (msg_);
        return 0;
    }

    const uint64_t end = timeout < 0 ? 0 : (_clock.now_ms () + timeout);
    bool block = command_runtime ().should_block_on_recv ();
    while (true) {
        //  stop() publishes termination before it queues the administrative
        //  command. A receive already inside this loop must observe the same
        //  ETERM that the entry check gives a receive starting one
        //  instruction later, exactly as the blocking send loop does.
        if (unlikely (_ctx_terminated)) {
            errno = ETERM;
            return -1;
        }
        const int progress_rc =
          wait_blocking_receive (observed_epoch, block ? timeout : 0);
        if (unlikely (progress_rc != 0))
            return -1;
        rc = receive_once_guarded (receive_runtime (), recv_once,
                                   &observed_epoch, record_scope_);
        if (record_scope_ && record_scope_->admission_failed ())
            return -1;
        if (unlikely (receive_multipart_abort_as_no_data (rc, NULL)))
            return -1;
        if (rc == 0) {
            command_runtime ().reset_recv_ticks ();
            break;
        }
        if (unlikely (errno != EAGAIN))
            return -1;
        block = true;
        if (timeout > 0) {
            timeout = static_cast<int> (end - _clock.now_ms ());
            if (timeout <= 0) {
                errno = EAGAIN;
                return -1;
            }
        }
    }

    extract_flags (msg_);
    return 0;
}

int zlink::socket_base_t::recv_pipe (msg_t *msg_, pipe_t **pipe_out_, int flags_,
                                     bool pin_pipe_out_,
                                     socket_receive_record_scope_t *record_scope_,
                                     bool pin_terminal_pipe_out_,
                                     bool *pipe_pinned_out_)
{
    return recv_common (msg_, flags_, receive_runtime_t::mode_pipe,
                        pipe_out_, NULL, NULL, pin_pipe_out_, record_scope_,
                        pin_terminal_pipe_out_, pipe_pinned_out_);
}

int zlink::socket_base_t::recv_routed (msg_t *msg_,
                                      zlink_routing_id_t *source_rid_out_,
                                      int flags_,
                                      uint64_t *connection_id_out_,
                                      pipe_t **source_pipe_out_,
                                      bool pin_source_pipe_out_,
                                      uint64_t *transport_pair_id_out_,
                                      uint64_t *transport_pair_generation_out_,
                                      uint64_t *route_binding_token_out_,
                                      socket_receive_record_scope_t *record_scope_,
                                      pipe_t::read_admission_fn *admission_,
                                      void *admission_userdata_,
                                      bool pin_terminal_source_pipe_out_,
                                      bool *source_pipe_pinned_out_)
{
    if (source_pipe_pinned_out_)
        *source_pipe_pinned_out_ = false;
    if (source_rid_out_)
        source_rid_out_->size = 0;
    if (connection_id_out_)
        *connection_id_out_ = 0;
    if (source_pipe_out_)
        *source_pipe_out_ = NULL;
    if (transport_pair_id_out_)
        *transport_pair_id_out_ = 0;
    if (transport_pair_generation_out_)
        *transport_pair_generation_out_ = 0;
    if (route_binding_token_out_)
        *route_binding_token_out_ = 0;
    if (unlikely (_ctx_terminated)) {
        errno = ETERM;
        return -1;
    }
    if (unlikely (!msg_ || !msg_->check ())) {
        errno = EFAULT;
        return -1;
    }

    const auto poll_tick_once = [this] () -> int { return poll_receive_tick_in_turn (); };
    const auto recv_once = [&] () -> int {
        const int rc = xrecv_routed (msg_, source_rid_out_, connection_id_out_,
                                     source_pipe_out_, admission_,
                                     admission_userdata_,
                                     route_binding_token_out_);
        if (rc != 0 && source_pipe_out_)
            *source_pipe_out_ = NULL;
        if (rc == 0 && source_pipe_out_ && *source_pipe_out_) {
            if (transport_pair_id_out_)
                *transport_pair_id_out_ =
                  (*source_pipe_out_)->get_transport_pair_id ();
            if (transport_pair_generation_out_)
                *transport_pair_generation_out_ =
                  (*source_pipe_out_)->get_transport_pair_generation ();
        }
        if (rc == 0)
            resolve_received_source_pipe_pin (
              *msg_, record_scope_, admission_ != NULL, pin_source_pipe_out_,
              pin_terminal_source_pipe_out_, source_pipe_out_,
              source_pipe_pinned_out_);
        return rc;
    };
    uint64_t observed_epoch = 0;
    int rc = receive_once_guarded_with_pre (
      receive_runtime (), poll_tick_once, recv_once, &observed_epoch,
      record_scope_, admission_ != NULL);
    if (record_scope_ && record_scope_->admission_failed ())
        return -1;
    if (unlikely (receive_multipart_abort_as_no_data (rc, NULL)))
        return -1;
    if (unlikely (rc != 0 && errno != EAGAIN))
        return -1;
    if (rc == 0) {
        extract_flags (msg_);
        return 0;
    }

    int timeout = (flags_ & ZLINK_DONTWAIT) ? 0 : receive_timeout_ms ();
    if (timeout == 0) {
        if (unlikely (process_commands (0, false) != 0))
            return -1;
        command_runtime ().reset_recv_ticks ();
        rc = receive_once_guarded (receive_runtime (), recv_once,
                                   &observed_epoch, record_scope_, admission_ != NULL);
        if (record_scope_ && record_scope_->admission_failed ())
            return -1;
        if (unlikely (receive_multipart_abort_as_no_data (rc, NULL)))
            return -1;
        if (rc < 0)
            return rc;
        extract_flags (msg_);
        return 0;
    }

#ifdef ZLINK_BUILD_TESTS
    test_blocking_receive_phase (blocking_receive_test_phase_t::after_first_miss);
#endif
    const uint64_t end = timeout < 0 ? 0 : (_clock.now_ms () + timeout);
    bool block = command_runtime ().should_block_on_recv ();
    while (true) {
        //  stop() publishes termination before it queues the administrative
        //  command. A receive already inside this loop must observe the same
        //  ETERM that the entry check gives a receive starting one
        //  instruction later, exactly as the blocking send loop does.
        if (unlikely (_ctx_terminated)) {
            errno = ETERM;
            return -1;
        }
        const int progress_rc =
          wait_blocking_receive (observed_epoch, block ? timeout : 0);
        if (unlikely (progress_rc != 0))
            return -1;
        rc = receive_once_guarded (receive_runtime (), recv_once,
                                   &observed_epoch, record_scope_, admission_ != NULL);
        if (record_scope_ && record_scope_->admission_failed ())
            return -1;
        if (unlikely (receive_multipart_abort_as_no_data (rc, NULL)))
            return -1;
        if (rc == 0) {
            command_runtime ().reset_recv_ticks ();
            break;
        }
        if (unlikely (errno != EAGAIN))
            return -1;
        block = true;
        if (timeout > 0) {
            timeout = static_cast<int> (end - _clock.now_ms ());
            if (timeout <= 0) {
                errno = EAGAIN;
                return -1;
            }
        }
    }

    extract_flags (msg_);
    return 0;
}

int zlink::socket_base_t::recv_record_continuation (
  msg_t *msg_, socket_receive_record_scope_t &record_scope_)
{
    if (unlikely (_ctx_terminated)) {
        errno = ETERM;
        return -1;
    }
    if (unlikely (!msg_ || !msg_->check ())
        || unlikely (!record_scope_.owns (&receive_runtime ()))) {
        errno = EFAULT;
        return -1;
    }

    const int rc = xrecv (msg_);
    if (unlikely (receive_multipart_abort_as_no_data (rc, NULL)))
        return -1;
    if (rc != 0)
        return -1;
    extract_flags (msg_);
    return 0;
}

void zlink::socket_base_t::extract_flags (const msg_t *msg_)
{
    if (unlikely (msg_->flags () & msg_t::routing_id))
        zlink_assert (options.recv_routing_id);
}
