/* SPDX-License-Identifier: MPL-2.0 */

// Shared physical admission and payload-free WRITABLE wait helpers.

#include "utils/precompiled.hpp"

#include "core/c_api_copy_internal.hpp"
#include "core/mailbox.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/common/socket_submit_retry_fault_injection.hpp"
#include "utils/err.hpp"
#include "utils/likely.hpp"
#include "utils/macros.hpp"
#include "utils/routing_id.hpp"

#include <atomic>

namespace
{
void fail_blocking_send_wait_state (
  zlink::blocking_send_wait_state_t *state_, int terminal_errno_)
{
    zlink_assert (state_);
    ++state_->epoch;
    if (state_->epoch == 0)
        ++state_->epoch;
    state_->terminal_errno = terminal_errno_ != 0 ? terminal_errno_ : EIO;
}

}

int zlink::send_terminal_errno (zlink_send_complete_result_t result_)
{
    switch (result_) {
        case ZLINK_SEND_NOT_FOUND:
            return ENOENT;
        case ZLINK_SEND_NOT_CONNECTED:
            return ENOTCONN;
        default:
            zlink_assert (false);
            return EINVAL;
    }
}

bool zlink::socket_type_supports_completion_pull (int type_)
{
    return type_ == ZLINK_CORE_SOCKET_PAIR || type_ == ZLINK_CORE_SOCKET_DEALER
           || type_ == ZLINK_CORE_SOCKET_ROUTER
           || type_ == ZLINK_CORE_SOCKET_STREAM;
}

bool zlink::socket_base_t::has_send_writable_wait () const
{
    return socket_completion::has_writable_wait (
      const_cast<socket_completion::queue_state_t *> (&completion_runtime ()));
}

bool zlink::socket_base_t::has_send_credit_wait () const
{
    return socket_completion::has_credit_writable_wait (
      const_cast<socket_completion::queue_state_t *> (&completion_runtime ()));
}

bool zlink::socket_base_t::has_send_correlation_wait () const
{
    return socket_completion::has_correlation_writable_wait (
      const_cast<socket_completion::queue_state_t *> (&completion_runtime ()));
}

bool zlink::socket_base_t::has_send_correlation_wait_for_other_pipe (
  const pipe_t *pipe_) const
{
    return socket_completion::has_correlation_writable_wait_for_other_pipe (
      const_cast<socket_completion::queue_state_t *> (&completion_runtime ()),
      pipe_);
}

bool zlink::socket_base_t::has_send_correlation_wait_for_route (
  const pipe_t *pipe_) const
{
    return socket_completion::has_correlation_writable_wait_for_route (
      const_cast<socket_completion::queue_state_t *> (&completion_runtime ()),
      pipe_);
}

uint64_t zlink::socket_base_t::xsend_writable_target_room (
  const zlink_routing_id_t *target_rid_or_null_)
{
    if (target_rid_or_null_)
        return 0;
    return xhas_out () ? UINT64_MAX : 0;
}

uint64_t zlink::socket_base_t::xsend_writable_request_pipe_room (
  pipe_t *pipe_, socket_completion::correlation_room_t *corr_room_out_)
{
    LIBZLINK_UNUSED (pipe_);
    LIBZLINK_UNUSED (corr_room_out_);
    return 0;
}

void zlink::socket_base_t::xwake_send_writable_correlation_other_pipes ()
{
}

bool zlink::socket_base_t::xsend_writable_target_known (
  const zlink_routing_id_t *target_rid_or_null_)
{
    return target_rid_or_null_ == NULL;
}

bool zlink::socket_base_t::xsend_writable_target_for_pipe (
  pipe_t *pipe_, zlink_routing_id_t *target_rid_out_)
{
    LIBZLINK_UNUSED (pipe_);
    LIBZLINK_UNUSED (target_rid_out_);
    return false;
}

void zlink::socket_base_t::notify_send_writable_completion ()
{
    // The completion command supplies async-owner progress and
    // POLLCOMPLETION. signal() is deliberately unconditional here: an
    // older unread REQUEST completion may already own the coalescing bit,
    // while this new WRITABLE batch must still wake a POLLOUT-only poller.
    notify_request_completion ();
    static_cast<mailbox_t *> (_mailbox)->signal ();
}

void zlink::socket_base_t::publish_send_writable_target (
  const zlink_routing_id_t *target_rid_or_null_, uint64_t room_bytes_)
{
    const int saved_errno = errno;
    const int published = socket_completion::publish_writable_waiters (
      &completion_runtime (), target_rid_or_null_, ZLINK_SEND_ADMITTED, 0,
      false, room_bytes_);
    if (published > 0)
        notify_send_writable_completion ();
    errno = saved_errno;
}

void zlink::socket_base_t::wake_send_writable_by_room (
  const zlink_routing_id_t *target_rid_or_null_)
{
    // Route/pipe locks are acquired and released inside the room query before
    // the completion mutex is taken by publish_send_writable_target().
    const uint64_t room = xsend_writable_target_room (target_rid_or_null_);
    if (room != 0)
        publish_send_writable_target (target_rid_or_null_, room);
}

void zlink::socket_base_t::recheck_send_writable_after_receive ()
{
    std::vector<zlink_routing_id_t> targets;
    std::vector<const pipe_t *> routes;
    if (socket_completion::take_writable_recheck_targets (
          &completion_runtime (), &targets, &routes)
          == 0
        || !has_send_writable_wait ())
        return;
    const int saved_errno = errno;
    socket_public_send_scope_t scope (lifecycle_coordinator (), true);
    if (scope.acquired ()) {
        bool dealer_recheck_other_pipes = !routes.empty ();
        for (size_t i = 0; i != targets.size (); ++i) {
            if (targets[i].size == 0)
                dealer_recheck_other_pipes = true;
            wake_send_writable_by_room (targets[i].size != 0 ? &targets[i]
                                                             : NULL);
        }
        // A route key may outlive its pipe; read it through a waiting token's
        // retained reference, and skip it when no token waits on it.
        for (size_t i = 0; i != routes.size (); ++i) {
            const std::shared_ptr<pipe_t> route =
              socket_completion::retain_correlation_route (
                &completion_runtime (), routes[i]);
            if (route)
                publish_send_writable_correlation (route.get ());
        }
        if (options.type == ZLINK_CORE_SOCKET_DEALER && dealer_recheck_other_pipes
            && has_send_correlation_wait ())
            xwake_send_writable_correlation_other_pipes ();
    }
    errno = saved_errno;
}

void zlink::socket_base_t::recheck_send_writable_after_admission (
  const zlink_routing_id_t *target_rid_or_null_)
{
    // Admission frees no correlation room, so only credit waiters can wake.
    if (!has_send_credit_wait ())
        return;
    const int saved_errno = errno;
    socket_public_send_scope_t scope (lifecycle_coordinator (), true);
    if (scope.acquired ())
        wake_send_writable_by_room (target_rid_or_null_);
    errno = saved_errno;
}

void zlink::socket_base_t::request_correlation_released (pipe_t *pipe_)
{
    if (has_send_correlation_wait_for_route (pipe_))
        publish_send_writable_correlation (pipe_);
    if (options.type == ZLINK_CORE_SOCKET_DEALER)
        notify_submit_progress ();
}

void zlink::socket_base_t::publish_send_writable_correlation (pipe_t *pipe_)
{
    const int saved_errno = errno;
    // Read the room before the completion mutex (lock order: pipe, then queue).
    socket_completion::correlation_room_t room;
    room.route = pipe_;
    pipe_->take_request_correlation_room (&room.count, &room.work,
                                          &room.empty);
    const int published = socket_completion::publish_correlation_waiters (
      &completion_runtime (), room);
    if (published > 0)
        notify_send_writable_completion ();
    errno = saved_errno;
}

void zlink::socket_base_t::publish_send_writable_correlation_other_pipe (
  const socket_completion::correlation_room_t &corr_room_, uint64_t write_room_bytes_)
{
    const int saved_errno = errno;
    const int published = socket_completion::publish_correlation_waiters_for_other_pipe (
      &completion_runtime (), corr_room_, write_room_bytes_);
    if (published > 0)
        notify_send_writable_completion ();
    errno = saved_errno;
}

void zlink::socket_base_t::notify_send_writable (pipe_t *pipe_)
{
    const int type = options.type;
    const bool has_credit = has_send_credit_wait ();
    const bool has_dealer_correlation =
      type == ZLINK_CORE_SOCKET_DEALER && pipe_
      && has_send_correlation_wait_for_other_pipe (pipe_);
    // Pipe credit wakes credit waiters; on DEALER, an eligible ROUTER pipe
    // outside a correlation waiter's refused set can also admit it.
    if (!has_credit && !has_dealer_correlation)
        return;

    if (type == ZLINK_CORE_SOCKET_PAIR) {
        // PAIR activation commands intentionally avoid the socket-wide send
        // lock. The callback owns a lifetime reference to this exact pipe, so
        // inspect it directly instead of racing pair_t::_pipe through xhas_out().
        const uint64_t room =
          pipe_ && pipe_->is_lifecycle_active () ? pipe_->check_write_room ()
                                                 : 0;
        if (room != 0)
            publish_send_writable_target (NULL, room);
        return;
    }

    zlink_routing_id_t target_rid;
    const zlink_routing_id_t *target = NULL;
    if (type == ZLINK_CORE_SOCKET_ROUTER
        || type == ZLINK_CORE_SOCKET_STREAM) {
        memset (&target_rid, 0, sizeof (target_rid));
        if (!xsend_writable_target_for_pipe (pipe_, &target_rid))
            return;
        target = &target_rid;
    }

    if (has_credit)
        wake_send_writable_by_room (target);
    if (has_dealer_correlation) {
        socket_completion::correlation_room_t corr_room;
        const uint64_t room = xsend_writable_request_pipe_room (pipe_, &corr_room);
        if (room != 0)
            publish_send_writable_correlation_other_pipe (corr_room, room);
    }
}

int zlink::socket_base_t::register_send_writable_wait_after_failure (
  int failure_errno_, const zlink_routing_id_t *target_rid_or_null_,
  void *user_context_, zlink_completion_id_t *completion_id_out_,
  std::optional<socket_public_send_scope_t> &send_scope_,
  socket_completion::request_writable_wait_t *request_wait_,
  uint64_t record_bytes_)
{
    if (completion_id_out_)
        *completion_id_out_ = 0;

    if (failure_errno_ != EAGAIN && failure_errno_ != ENOTCONN
        && failure_errno_ != EHOSTUNREACH
        && failure_errno_ != ECONNREFUSED) {
        errno = failure_errno_;
        return -1;
    }

    const int type = options.type;
    const bool routed = type == ZLINK_CORE_SOCKET_ROUTER
                        || type == ZLINK_CORE_SOCKET_STREAM;
    if ((routed && !valid_routing_id (target_rid_or_null_))
        || (!routed && target_rid_or_null_)
        || (type != ZLINK_CORE_SOCKET_PAIR
            && type != ZLINK_CORE_SOCKET_DEALER && !routed)) {
        errno = routed ? EINVAL : ENOTSUP;
        return -1;
    }
    // Route existence, wait publication and the readiness recheck belong to
    // one socket turn: the refused attempt's own turn when the caller still
    // holds its scope, so a refusal takes the public-API sync once. A credit
    // wake that runs before this turn is observed by the recheck below; one
    // that runs after it finds the linked token. A scope whose attempt
    // released the sync re-takes it here; a refusal before admission gets a
    // fresh turn, which also owns admission. Lock order is unchanged: sync,
    // then pipe/route locks, then the completion queue mutex.
    if (send_scope_)
        send_scope_->relock_sync ();
    else
        send_scope_.emplace (lifecycle_coordinator (), true);
    if (!send_scope_->acquired ()) {
        send_scope_.reset ();
        return -1;
    }
    if (routed && !xsend_writable_target_known (target_rid_or_null_)) {
        errno = EHOSTUNREACH;
        return -1;
    }

    const bool correlation_wait = request_wait_ && !request_wait_->empty ();
    const bool dealer_request_wait = type == ZLINK_CORE_SOCKET_DEALER && request_wait_ != NULL;
    // SEND only: nobody can observe the token, so register no wait and
    // reserve no slot. REQUEST callers always pass a request_wait_ pointer.
    if (!request_wait_ && !user_context_ && !completion_id_out_) {
        errno = EAGAIN;
        return 0;
    }
    socket_completion::reservation_t *reservation = NULL;
    zlink_completion_id_t completion_id = 0;
    bool published = false;
    if (socket_completion::reserve_writable_wait (&completion_runtime (), user_context_,
                                                  target_rid_or_null_, &reservation, &completion_id,
                                                  request_wait_, &published, record_bytes_)
        != 0)
        return -1;
    zlink_assert (reservation);

    // reserve_writable_wait pairs the linked record with every credit/attach wake: a
    // wake that already ran is observed by the readiness recheck, while a
    // queued or later wake finds the fully linked token in the queue-owned
    // FIFO. Do not synchronously drain the mailbox here. A queued wake already
    // owns a mailbox notification, and draining it once per HWM refusal turns
    // credit recovery across many sockets into a serialized submit-side loop.
    if (published)
        notify_send_writable_completion ();
    if (dealer_request_wait) {
        if (!published && !correlation_wait)
            xwake_send_writable_correlation_other_pipes ();
    } else if (!correlation_wait)
        wake_send_writable_by_room (routed ? target_rid_or_null_ : NULL);

    if (completion_id_out_)
        *completion_id_out_ = completion_id;
    errno = EAGAIN;
    return 0;
}

void zlink::socket_base_t::clear_public_send_recovery_state ()
{
    dispatch_runtime ().clear_send_recovery_pending ();
}

// Physically attempt one complete record.
int zlink::socket_base_t::try_admit_send_parts_scoped (
  zlink_msg_t *parts_, size_t part_count_,
  const routed_send_target_key_t &target_, bool has_target_,
  socket_public_send_scope_t &scope, bool preserve_parts_for_retry_,
  bool commands_already_processed_, pipe_write_observer_fn observer_,
  void *observer_userdata_, bool request_admission_,
  bool manage_public_send_recovery_,
  const zlink_routing_id_t *transient_target_rid_,
  pipe_t *transient_selected_pipe_, bool record_context_admission_)
{
    if (!parts_ || part_count_ == 0 || !scope.acquired ()) {
        errno = EFAULT;
        return -1;
    }
#ifdef ZLINK_BUILD_TESTS
    _test_admit_send_parts_scoped_count.fetch_add (1, std::memory_order_release);
#endif

    const size_t count = part_count_;
    bool submit_commands_processed = commands_already_processed_;
    const bool complete_record_pair =
      options.type == ZLINK_CORE_SOCKET_PAIR && !has_target_
      && !transient_target_rid_;
    const bool complete_record_router =
      options.type == ZLINK_CORE_SOCKET_ROUTER && transient_target_rid_ != NULL
      && target_.peer_rid.empty () && target_.transport_pair_id == 0
      && target_.transport_pair_generation == 0
      && target_.route_incarnation_id == 0;
    const bool complete_record_dealer =
      options.type == ZLINK_CORE_SOCKET_DEALER
      && transient_selected_pipe_ != NULL && !has_target_
      && !transient_target_rid_;
    bool complete_record_eligible =
      count > 1
      && (complete_record_dealer
          || ((complete_record_pair || complete_record_router)
              && !transient_selected_pipe_))
      && target_.logical_endpoint.empty ()
      && !observer_ && !request_admission_
      && !socket_submit_retry_fault::pending ();
    if (complete_record_eligible) {
        for (size_t i = 0; i != count; ++i) {
            msg_t *const part = reinterpret_cast<msg_t *> (&parts_[i]);
            if (!part->check ()
                || part->size ()
                     > static_cast<size_t> (UINT32_MAX)) {
                complete_record_eligible = false;
                break;
            }
        }
    }
    if (complete_record_eligible) {
        if (unlikely (_ctx_terminated)) {
            errno = ETERM;
            return -1;
        }
        if (!submit_commands_processed) {
            // ROUTER/DEALER data sends use throttled command polling to keep
            // TCP relay I/O batches intact; selected-pipe DEALER already polled
            // before selection, and PAIR polls unthrottled.
            const int cmd_rc = (complete_record_router || complete_record_dealer)
                                 ? process_commands (0, true)
                                 : process_submit_commands ();
            if (cmd_rc != 0)
                return -1;
            submit_commands_processed = true;
            if (unlikely (_ctx_terminated)) {
                errno = ETERM;
                return -1;
            }
        }
        for (size_t i = 0; i != count; ++i) {
            msg_t *const part = reinterpret_cast<msg_t *> (&parts_[i]);
            part->reset_flags (msg_t::more);
            if (i + 1 < count)
                part->set_flags (msg_t::more);
        }
        if (xtry_send_complete_record (
              complete_record_router ? transient_target_rid_ : NULL,
              complete_record_dealer ? transient_selected_pipe_ : NULL,
              reinterpret_cast<msg_t *> (parts_), count)) {
#ifdef ZLINK_BUILD_TESTS
            _test_complete_record_fast_count.fetch_add (
              1, std::memory_order_release);
#endif
            if (record_context_admission_)
                _auto_hwm_send_attempts.fetch_add (
                  static_cast<uint64_t> (count), std::memory_order_relaxed);
            if (manage_public_send_recovery_)
                clear_public_send_recovery_state ();
            return 0;
        }
    }

    zlink_routing_id_t rid;
    if (transient_target_rid_) {
        rid = *transient_target_rid_;
    } else if (has_target_) {
        memset (&rid, 0, sizeof (rid));
        copy_routing_id_from_bytes (target_.peer_rid.data (),
                                    target_.peer_rid.size (), &rid);
    }

    // The fallback admits multipart records frame by frame. Copy only the
    // current prefix/final frame when rollback may need the pristine source;
    // single-part sends transfer the source directly.
    const bool multipart_attempt = count > 1;
    for (size_t i = 0; i != count; ++i) {
        const int flags =
          ZLINK_DONTWAIT | (i + 1 < count ? ZLINK_SNDMORE : 0);
        // Copy parts only when an internal retry (NONE blocking path) or an
        // observed request commit needs the pristine caller sources after a
        // physical attempt. DONTWAIT consumes parts on both success and
        // failure (README.ko.md:1092-1095) and performs no internal retry.
        const bool copy_attempt_part =
          multipart_attempt
          && (preserve_parts_for_retry_ || observer_ != NULL)
          && (i + 1 < count || options.type != ZLINK_CORE_SOCKET_PAIR
              || observer_ != NULL);
        zlink_msg_t attempt_part;
        msg_t *msg = reinterpret_cast<msg_t *> (
          copy_attempt_part ? &attempt_part : &parts_[i]);
        if (copy_attempt_part) {
#ifdef ZLINK_BUILD_TESTS
            _test_send_attempt_part_copy_count.fetch_add (
              1, std::memory_order_release);
#endif
            if (msg->init_copy (*reinterpret_cast<msg_t *> (&parts_[i])) != 0) {
                const int copy_errno = errno;
                if (i != 0)
                    (void) rollback_scoped (scope);
                errno = copy_errno;
                return -1;
            }
        }
        //  A routed target selects and pins the application pipe at the
        //  beginning of a logical record.  The socket's xsend path owns
        //  the continuation state after that first part: ROUTER keeps
        //  `_current_out`/`_more_out`, while DEALER keeps the load
        //  balancer's multipart pipe. Continue through ordinary xsend so
        //  the whole record remains one gated sequence.
        const bool routed_start =
          (has_target_ || transient_target_rid_) && i == 0;
        pipe_t *const selected_pipe = transient_selected_pipe_;
        const bool selected_pipe_start = i == 0 && selected_pipe != NULL;
        const bool configured_endpoint_start =
          i == 0 && !selected_pipe_start && !target_.logical_endpoint.empty ();
        const bool observe_commit = observer_ && i + 1 == count;
        // One complete PAIR record owns a single public send scope. The first
        // frame is its command-observation point; polling the same mailbox
        // again before FINAL only repeats throttle bookkeeping while the
        // complete-record send sync still excludes another physical sender.
        // The multipart marker belongs only to PUB/XPUB's incremental path;
        // PAIR reaches this loop after its public record is fully assembled.
        const bool frame_commands_already_processed =
          submit_commands_processed
          || (options.type == ZLINK_CORE_SOCKET_PAIR && i != 0);
        const int rc = selected_pipe_start
                         ? xsend_selected_pipe (
                             selected_pipe, msg, flags, request_admission_,
                             NULL, observe_commit ? observer_ : NULL,
                             observe_commit ? observer_userdata_ : NULL,
                             pipe_write_complete_record)
                       : configured_endpoint_start
                         ? xsend_configured_endpoint (
                             target_.logical_endpoint, msg, flags,
                             request_admission_, NULL, NULL,
                             observe_commit ? observer_ : NULL,
                             observe_commit ? observer_userdata_ : NULL,
                             pipe_write_complete_record)
                       : routed_start
                         ? send_direct_with_retry (
                             &rid, msg, flags, scope, false,
                             NULL, target_.transport_pair_id,
                             target_.transport_pair_generation,
                             record_context_admission_,
                             frame_commands_already_processed,
                             observe_commit ? observer_ : NULL,
                             observe_commit ? observer_userdata_ : NULL,
                             target_.route_incarnation_id,
                             manage_public_send_recovery_, request_admission_)
                         : send_direct_with_retry (
                             NULL, msg, flags, scope, false, NULL, 0, 0,
                             record_context_admission_,
                             frame_commands_already_processed,
                             observe_commit ? observer_ : NULL,
                             observe_commit ? observer_userdata_ : NULL, 0,
                             manage_public_send_recovery_);
        if (rc == 0)
            continue;

        const int failure_errno = errno;
        if (copy_attempt_part && msg->check ()) {
            const int close_rc = msg->close ();
            errno_assert (close_rc == 0);
        }
        if (i == 0) {
            // Nothing reached the pipe, so the source record is untouched.
            errno = request_admission_
                        && (failure_errno == ESHUTDOWN
                            || failure_errno == ETERM)
                      ? EAGAIN
                      : failure_errno;
            return -1;
        }

        // Drop the half-written physical attempt before releasing the scope.
        // Framed sockets can discover byte HWM on a continuation.
        (void) rollback_scoped (scope);
        errno = failure_errno;
        return -1;
    }
    return 0;
}

void zlink::socket_base_t::flush_deferred_peer_controls ()
{
    if (!lifecycle_coordinator ().take_deferred_peer_controls ())
        return;
    if (lifecycle_coordinator ().public_multipart_send_active ()) {
        lifecycle_coordinator ().mark_deferred_peer_controls ();
        return;
    }

    std::vector<pipe_t *> targets;
    {
        scoped_lock_t lock (_transport_pairs_sync);
        for (transport_pairs_t::const_iterator it = _transport_pairs.begin (),
                                               end = _transport_pairs.end ();
             it != end; ++it) {
            pipe_t *const application = it->second.application;
            pipe_t *const completion = it->second.completion;
            if (application && application->retain_lifetime_ref ())
                targets.push_back (application);
            if (completion && completion->retain_lifetime_ref ())
                targets.push_back (completion);
        }
    }
    bool remains_pending = false;
    for (size_t i = 0; i != targets.size (); ++i) {
        (void) targets[i]->flush_pending_peer_controls ();
        remains_pending = targets[i]->has_pending_peer_controls ()
                          || remains_pending;
        targets[i]->release_lifetime_ref ();
    }
    if (remains_pending)
        lifecycle_coordinator ().mark_deferred_peer_controls ();
}

void zlink::socket_base_t::mark_deferred_peer_controls ()
{
    lifecycle_coordinator ().mark_deferred_peer_controls ();
}

void zlink::socket_base_t::publish_send_writable_terminal (
  const zlink_routing_id_t *target_rid_or_null_,
  zlink_send_complete_result_t result_)
{
    const int saved_errno = errno;
    const int published = socket_completion::publish_writable_waiters (
      &completion_runtime (), target_rid_or_null_, result_,
      send_terminal_errno (result_));
    if (published > 0) {
        notify_request_completion ();
        static_cast<mailbox_t *> (_mailbox)->signal ();
    }
    errno = saved_errno;
}

void zlink::socket_base_t::fail_blocking_send_waits_for_logical_target (
  const zlink_routing_id_t *peer_rid_,
  zlink_send_complete_result_t result_)
{
    // Logical target termination retires its WRITABLE wait tokens too:
    // a waiter parked on that target could otherwise never be woken.
    publish_send_writable_terminal (peer_rid_, result_);
    const int terminal_errno = send_terminal_errno (result_);
    socket_blocking_send_runtime_t &wait_runtime = blocking_send_runtime ();
    const std::string logical_rid =
      peer_rid_ && peer_rid_->size
        ? std::string (reinterpret_cast<const char *> (peer_rid_->data),
                       peer_rid_->size)
        : std::string ();
    bool signaled_waiter = false;
    {
        scoped_lock_t lock (wait_runtime.sync);
        for (std::map<routed_send_target_key_t,
                      blocking_send_wait_state_t>::iterator it =
               wait_runtime.logical_waits.begin ();
             it != wait_runtime.logical_waits.end (); ++it) {
            if (it->first.logical_endpoint.empty ()
                && it->first.peer_rid == logical_rid) {
                fail_blocking_send_wait_state (&it->second, terminal_errno);
                signaled_waiter = true;
            }
        }
    }
    if (signaled_waiter)
        notify_submit_progress ();
}

void zlink::socket_base_t::fail_blocking_send_waits_for_logical_endpoint (
  const std::string &endpoint_, int terminal_errno_)
{
    if (endpoint_.empty ())
        return;
    socket_blocking_send_runtime_t &wait_runtime = blocking_send_runtime ();
    bool signaled_waiter = false;
    {
        scoped_lock_t lock (wait_runtime.sync);
        for (std::map<routed_send_target_key_t,
                      blocking_send_wait_state_t>::iterator it =
               wait_runtime.logical_waits.begin ();
             it != wait_runtime.logical_waits.end (); ++it) {
            if (it->first.logical_endpoint == endpoint_) {
                fail_blocking_send_wait_state (&it->second, terminal_errno_);
                signaled_waiter = true;
            }
        }
    }
    if (signaled_waiter)
        notify_submit_progress ();
}

void zlink::socket_base_t::withdraw_record_credit_wait (pipe_t *pipe_,
                                                        uint64_t owner_id_)
{
    if (pipe_->withdraw_record_credit_wait (owner_id_))
        write_activated (pipe_);
}

void zlink::socket_base_t::withdraw_record_credit_waits_in_scope (
  uint64_t owner_id_)
{
    if (owner_id_ == 0)
        return;
    const int saved_errno = errno;
    std::vector<pipe_t *> pipes;
    snapshot_attached_pipes (&pipes);
    for (size_t i = 0; i != pipes.size (); ++i) {
        pipe_t *const pipe = pipes[i];
        if (!pipe || pipe->get_transport_lane () != transport_lane_application)
            continue;
        withdraw_record_credit_wait (pipe, owner_id_);
    }
    errno = saved_errno;
}

void zlink::socket_base_t::withdraw_record_credit_waits (uint64_t owner_id_)
{
    if (owner_id_ == 0)
        return;
    const int saved_errno = errno;
    socket_public_send_scope_t turn (lifecycle_coordinator (), true,
                                     socket_send_admission_complete);
    if (turn.acquired ())
        withdraw_record_credit_waits_in_scope (owner_id_);
    errno = saved_errno;
}

#ifdef ZLINK_BUILD_TESTS
uint32_t
zlink::socket_base_t::test_empty_target_blocking_send_waiter_count () const
{
    socket_blocking_send_runtime_t &wait_runtime =
      const_cast<socket_base_t *> (this)->blocking_send_runtime ();
    scoped_lock_t lock (wait_runtime.sync);
    const routed_send_target_key_t empty_target;
    const std::map<routed_send_target_key_t,
                   blocking_send_wait_state_t>::const_iterator it =
      wait_runtime.logical_waits.find (empty_target);
    return it != wait_runtime.logical_waits.end () ? it->second.waiters : 0;
}
#endif

// Close / context termination wakes synchronous SEND waiters.
void zlink::socket_base_t::fail_all_blocking_send_waits (int terminal_errno_)
{
    socket_blocking_send_runtime_t &wait_runtime = blocking_send_runtime ();
    scoped_lock_t lock (wait_runtime.sync);
    for (std::map<routed_send_target_key_t,
                  blocking_send_wait_state_t>::iterator wait =
           wait_runtime.logical_waits.begin ();
         wait != wait_runtime.logical_waits.end (); ++wait)
        fail_blocking_send_wait_state (&wait->second, terminal_errno_);
}

#ifdef ZLINK_BUILD_TESTS
size_t zlink::socket_base_t::test_record_credit_waiter_count () const
{
    socket_public_send_scope_t turn (
      const_cast<socket_base_t *> (this)->lifecycle_coordinator (), true,
      socket_send_admission_complete);
    if (!turn.acquired ())
        return 0;
    std::vector<pipe_t *> pipes;
    const_cast<socket_base_t *> (this)->snapshot_attached_pipes (&pipes);
    size_t count = 0;
    for (size_t i = 0; i != pipes.size (); ++i) {
        pipe_t *const pipe = pipes[i];
        if (!pipe || pipe->get_transport_lane () != transport_lane_application)
            continue;
        const size_t current = pipe->test_record_credit_waiter_count ();
        if (current > count)
            count = current;
    }
    return count;
}
#endif
