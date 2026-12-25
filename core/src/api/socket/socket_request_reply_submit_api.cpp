/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include <chrono>
#include <memory>
#include <mutex>
#include <new>
#include <thread>

#include "api/socket/request_reply_protocol_internal.hpp"
#include "api/socket/part_helper_internal.hpp"
#include "api/socket/socket_request_reply_internal.hpp"
#include "api/socket/socket_request_reply_pending_internal.hpp"
#include "api/socket/socket_request_reply_submit_internal.hpp"
#include "api/message/request_result_internal.hpp"
#include "api/message/submit_result_internal.hpp"
#include "core/msg.hpp"
#include "core/command.hpp"
#include "core/pipe.hpp"
#include "utils/routing_id.hpp"

namespace reqrep = zlink::socket_reqrep_internal;

#ifdef ZLINK_BUILD_TESTS
#include <atomic>

namespace
{
std::atomic<reqrep::request_submit_failure_before_erase_hook_fn>
  submit_failure_before_erase_hook (NULL);
std::atomic<void *> submit_failure_before_erase_hook_userdata (NULL);
}

void reqrep::test_set_request_submit_failure_before_erase_hook (
  request_submit_failure_before_erase_hook_fn hook_, void *userdata_)
{
    submit_failure_before_erase_hook_userdata.store (
      userdata_, std::memory_order_release);
    submit_failure_before_erase_hook.store (hook_, std::memory_order_release);
}
#endif

namespace
{
struct pending_pair_observer_t
{
    pending_pair_observer_t () :
        state (),
        identity (),
        pending (NULL),
        accounted_bytes (0),
        reserved_pipe (NULL),
        reservation_committed (false),
        deferred_command (),
        request_wait (NULL),
        observer_errno (0)
    {
    }

    ~pending_pair_observer_t ()
    {
        if (publication_lock.owns_lock ())
            publication_lock.unlock ();
        // The pipe write is already published, so a sleeping reader must still
        // be woken even when this admission attempt does not reach dispatch.
        if (deferred_command.destination)
            zlink::object_t::send_prepared_command (deferred_command);
    }

    // The observer lives through the single physical admission attempt.
    std::shared_ptr<reqrep::socket_request_reply_state_t> state;
    reqrep::pending_request_identity_t identity;
    // The publication lock stays held from prepare through finish. The
    // pending entry therefore cannot be erased or invalidated before commit, so keep
    // the resolved entry instead of hashing the same sequence twice.
    reqrep::pending_request_t *pending;
    uint64_t accounted_bytes;
    zlink::pipe_t *reserved_pipe;
    bool reservation_committed;
    // A non-null destination owns the retained wake-command reference until
    // dispatch transfers it to the mailbox.
    zlink::command_t deferred_command;
    zlink::socket_completion::request_writable_wait_t *request_wait;
    int observer_errno;
    std::unique_lock<std::mutex> publication_lock;
};

uint64_t request_correlation_accounted_bytes (
  zlink_msg_t *staged_parts_, size_t staged_part_count_, zlink_msg_t *final_part_)
{
    uint64_t total = 0;
    for (size_t i = 0; i <= staged_part_count_; ++i) {
        zlink_msg_t *const part =
          i < staged_part_count_ ? &staged_parts_[i] : final_part_;
        const uint64_t frame = zlink::pipe_t::frame_accounted_bytes (
          reinterpret_cast<zlink::msg_t *> (part));
        if (UINT64_MAX - total < frame)
            return UINT64_MAX;
        total += frame;
    }
    return total == 0 ? 1 : total;
}

bool publish_pending_pair_before_flush (zlink::pipe_t *pipe_,
                                        void *userdata_,
                                        zlink::pipe_write_observer_phase_t phase_,
                                        zlink::command_t *command_)
{
    pending_pair_observer_t *observer =
      static_cast<pending_pair_observer_t *> (userdata_);
    if (!observer)
        return false;

    if (phase_ == zlink::pipe_write_observer_defer_command) {
        if (!command_ || command_->type != zlink::command_t::activate_read || !command_->destination
            || observer->deferred_command.destination)
            return false;
        observer->deferred_command = *command_;
        return true;
    }
    if (phase_ == zlink::pipe_write_observer_has_deferred_command)
        return observer->deferred_command.destination != NULL;
    if (phase_ == zlink::pipe_write_observer_dispatch_deferred_command) {
        if (!observer->deferred_command.destination)
            return false;
        zlink::object_t::send_prepared_command (observer->deferred_command);
        observer->deferred_command.destination = NULL;
        return true;
    }

    if (!observer->state || observer->identity.request_seq == 0 || observer->identity.cookie == 0) {
        errno = ECANCELED;
        return false;
    }

    reqrep::socket_request_reply_state_t *const state =
      observer->state.get ();

    if (phase_ == zlink::pipe_write_observer_prepare) {
        observer->pending = NULL;
        observer->reserved_pipe = NULL;
        observer->reservation_committed = false;
        observer->publication_lock =
          std::unique_lock<std::mutex> (state->mutex);
        reqrep::pending_request_store_t::iterator
          pending = state->pending_requests.find (
            observer->identity.request_seq);
        if (state->closing
            || pending == state->pending_requests.end ()
            || !(pending->second.identity == observer->identity)) {
            observer->publication_lock.unlock ();
            errno = ECANCELED;
            return false;
        }
        if (!pipe_) {
            observer->publication_lock.unlock ();
            errno = EHOSTUNREACH;
            return false;
        }
        if (!pipe_->retain_lifetime_ref ()) {
            observer->publication_lock.unlock ();
            errno = EHOSTUNREACH;
            return false;
        }
        uint64_t release_epoch = 0;
        if (!pipe_->try_reserve_request_correlation (
              observer->accounted_bytes, &release_epoch)) {
            const int saved_errno = errno;
            observer->publication_lock.unlock ();
            if (saved_errno == ENOBUFS && observer->request_wait) {
                try {
                    std::shared_ptr<zlink::pipe_t> refused (
                      pipe_, [] (zlink::pipe_t *p_) { p_->release_lifetime_ref (); });
                    // Each candidate pipe is attempted at most once per submit
                    // (lb_t deactivates request_full pipes for the rest of the
                    // loop; ROUTER attempts one target), so request_wait holds
                    // distinct pipes.
                    observer->request_wait->push_back (
                      std::make_pair (refused, release_epoch));
                } catch (const std::bad_alloc &) {
                    observer->observer_errno = ENOMEM;
                    errno = ENOMEM;
                    return false;
                }
            } else
                pipe_->release_lifetime_ref ();
            errno = saved_errno;
            return false;
        }
        observer->pending = &pending->second;
        observer->reserved_pipe = pipe_;
        return true;
    }

    if (phase_ == zlink::pipe_write_observer_commit) {
        if (!pipe_ || !observer->pending
            || !observer->publication_lock.owns_lock ()) {
            errno = ECANCELED;
            return false;
        }
        observer->pending->transport_pair_id = pipe_->get_transport_pair_id ();
        observer->pending->transport_pair_generation =
          pipe_->get_transport_pair_generation ();
        const bool valid_pair = observer->pending->transport_pair_id != 0
                                && observer->pending->transport_pair_generation != 0;
        if (valid_pair) {
            observer->pending->correlation.adopt (
              observer->reserved_pipe, observer->accounted_bytes);
            observer->reservation_committed = true;
        }
        return valid_pair;
    }

    zlink::pipe_t *const uncommitted_pipe =
      observer->reservation_committed ? NULL : observer->reserved_pipe;
    observer->pending = NULL;
    observer->reserved_pipe = NULL;
    if (observer->publication_lock.owns_lock ())
        observer->publication_lock.unlock ();
    if (uncommitted_pipe) {
        uncommitted_pipe->release_request_correlation (
          observer->accounted_bytes);
        uncommitted_pipe->release_lifetime_ref ();
    }
    return true;
}

int submit_pull_dontwait_request (
  zlink::socket_base_t *socket_, const zlink_routing_id_t *peer_rid_,
  zlink_msg_t *parts_, size_t part_count_,
  const std::shared_ptr<reqrep::socket_request_reply_state_t> &state_,
  const reqrep::pending_request_token_t &token_,
  zlink::socket_completion::request_writable_wait_t *request_wait_,
  std::optional<zlink::socket_public_send_scope_t> &send_scope_)
{
    if (!socket_ || !parts_ || part_count_ == 0 || !state_) {
        errno = EFAULT;
        return -1;
    }

    pending_pair_observer_t observer;
    observer.state = state_;
    observer.request_wait = request_wait_;
    observer.identity = token_.identity;
    observer.accounted_bytes = request_correlation_accounted_bytes (
      parts_, part_count_ - 1, &parts_[part_count_ - 1]);

    const int rc = socket_->request_admission_submit (
      parts_, part_count_, peer_rid_, &publish_pending_pair_before_flush,
      &observer, send_scope_);
    // The transport admission enum does not classify observer allocation
    // failures. Preserve that error alongside the correlation refusal cause.
    const int saved_errno =
      observer.observer_errno ? observer.observer_errno : errno;
    if (rc != 0) {
        errno = saved_errno;
        return -1;
    }

    (void) reqrep::arm_socket_pending_request_timeout (state_, token_);
    errno = 0;
    return 0;
}

int submit_pull_blocking_request (
  zlink::socket_base_t *socket_, const zlink_routing_id_t *peer_rid_,
  zlink_msg_t *parts_, size_t part_count_,
  const std::shared_ptr<reqrep::socket_request_reply_state_t> &state_,
  const reqrep::pending_request_token_t &token_,
  std::optional<zlink::socket_public_send_scope_t> &send_scope_)
{
    if (!socket_ || !parts_ || part_count_ == 0 || !state_) {
        errno = EFAULT;
        return -1;
    }

    pending_pair_observer_t observer;
    observer.state = state_;
    observer.identity = token_.identity;
    observer.accounted_bytes = request_correlation_accounted_bytes (
      parts_, part_count_ - 1, &parts_[part_count_ - 1]);
    if (socket_->request_admission_submit_blocking (
          parts_, part_count_, peer_rid_,
          &publish_pending_pair_before_flush, &observer, send_scope_)
        != 0)
        return -1;

    return reqrep::arm_socket_pending_request_timeout (state_, token_);
}

zlink_submit_result_t finish_request_submit_failure (
  const std::shared_ptr<reqrep::socket_request_reply_state_t> &state_,
  const reqrep::pending_request_identity_t &identity_,
  zlink_completion_id_t reserved_completion_id_,
  zlink_completion_id_t *completion_id_out_,
  int failure_errno_)
{
    // Another resolver may remove the pending entry while the send operation
    // is still unwinding. Close publishes `closing` before it discards pending
    // entries without a completion, so the call keeps its failure. Any other
    // resolver publishes the reserved completion; the caller then receives a
    // successful submit result with that completion id.
#ifdef ZLINK_BUILD_TESTS
    const reqrep::request_submit_failure_before_erase_hook_fn hook =
      submit_failure_before_erase_hook.load (std::memory_order_acquire);
    if (hook)
        hook (state_, identity_,
              submit_failure_before_erase_hook_userdata.load (
                std::memory_order_acquire));
#endif
    // The failure result and errno are published as a pair after the erase
    // and closing read, which may themselves overwrite errno.
    bool keep_failure = reqrep::erase_socket_pending_request (state_, identity_);
    if (!keep_failure) {
        std::lock_guard<std::mutex> lock (state_->mutex);
        keep_failure = state_->closing;
    }
    if (keep_failure) {
        errno = failure_errno_;
        return zlink::submit_result_internal::from_errno (failure_errno_);
    }
    if (completion_id_out_)
        *completion_id_out_ = reserved_completion_id_;
    errno = 0;
    return ZLINK_SUBMIT_OK;
}

// Bundles the fields that finish_dontwait_request_admission_failure needs to
// both resolve the failed pending entry and, on EAGAIN, register a
// writable-wait continuation. Grouping them keeps the call sites in
// request_part_common from having to thread each field through separately.
struct request_admission_failure_ctx_t
{
    zlink::socket_base_t *socket;
    const zlink_routing_id_t *peer_rid;
    void *user_context;
    std::shared_ptr<reqrep::socket_request_reply_state_t> state;
    reqrep::pending_request_identity_t identity;
    zlink_completion_id_t reserved_completion_id;
    zlink_completion_id_t *completion_id_out;
    zlink::socket_completion::request_writable_wait_t *request_wait;
    std::optional<zlink::socket_public_send_scope_t> *send_scope;
    uint64_t record_bytes;
};

zlink_submit_result_t finish_dontwait_request_admission_failure (
  const request_admission_failure_ctx_t &ctx_, int failure_errno_)
{
    // A mandatory ROUTER route miss is connectivity, not lookup ownership.
    const int normalized_errno =
      ctx_.peer_rid && failure_errno_ == ENOENT ? EHOSTUNREACH : failure_errno_;
    errno = normalized_errno;
    const zlink_submit_result_t failure = finish_request_submit_failure (
      ctx_.state, ctx_.identity, ctx_.reserved_completion_id,
      ctx_.completion_id_out, normalized_errno);
    // The pending entry is resolved under the request admission and, when
    // the refused attempt kept it, its socket turn (lock order: sync, then
    // the reply state mutex, as on the reply path). The writable-wait
    // registration below reuses that turn, so a refusal takes the sync once.
    if (failure == ZLINK_SUBMIT_OK || normalized_errno != EAGAIN) {
        ctx_.send_scope->reset ();
        return failure;
    }

    const int register_rc =
      ctx_.socket->register_send_writable_wait_after_failure (
        normalized_errno, ctx_.peer_rid, ctx_.user_context,
        ctx_.completion_id_out, *ctx_.send_scope, ctx_.request_wait,
        ctx_.record_bytes);
    const int register_errno = errno;
    ctx_.send_scope->reset ();
    errno = register_errno;
    if (register_rc != 0)
        return zlink::submit_result_internal::from_errno (errno);
    return ZLINK_SUBMIT_BACKPRESSURED;
}

bool message_has_group (const zlink_msg_t *part_);
int attach_request_reply_metadata (zlink_msg_t *part_,
                                   uint8_t message_type_,
                                   uint64_t request_seq_);

int checkout_router_reply_target (
  const std::shared_ptr<reqrep::socket_request_reply_state_t> &state_,
  const zlink_routing_id_t *peer_rid_, zlink_reply_token_t token_,
  reqrep::router_reply_target_t *target_out_)
{
    if (!state_ || !target_out_ || !zlink::valid_routing_id (peer_rid_)
        || token_ == 0) {
        errno = EFAULT;
        return -1;
    }

    std::unique_lock<std::mutex> lock (state_->mutex);

    reqrep::router_reply_target_t target;
    const reqrep::router_reply_target_take_result_t take_result =
      reqrep::take_router_reply_target_locked (
        state_.get (), token_, peer_rid_, &target);
    if (take_result != reqrep::router_reply_target_take_ok) {
        errno = take_result == reqrep::router_reply_target_take_busy ? EBUSY
                                                                     : ENOENT;
        return -1;
    }
    if (state_->closing) {
        lock.unlock ();
        reqrep::restore_router_reply_target (state_, token_);
        if (target.pipe)
            target.pipe->release_lifetime_ref ();
        errno = ESHUTDOWN;
        return -1;
    }

    *target_out_ = target;
    return 0;
}

int validate_router_reply_checkout (
  const std::shared_ptr<reqrep::socket_request_reply_state_t> &state_,
  zlink_reply_token_t token_)
{
    if (!state_) {
        errno = EFAULT;
        return -1;
    }

    std::lock_guard<std::mutex> lock (state_->mutex);
    if (state_->closing) {
        errno = ESHUTDOWN;
        return -1;
    }
    reqrep::reply_target_store_t<reqrep::router_reply_target_t>::iterator it =
      state_->router_reply_targets.find (token_);
    if (it == state_->router_reply_targets.end () || !it->second.checked_out
        || it->second.revoked) {
        errno = ENOENT;
        return -1;
    }
    return 0;
}

class router_reply_checkout_t
{
  public:
    router_reply_checkout_t (
      const std::shared_ptr<reqrep::socket_request_reply_state_t> &state_,
      uint64_t token_, const reqrep::router_reply_target_t &target_) :
        _state (state_), _token (token_), _target (target_), _active (true)
    {
    }

    ~router_reply_checkout_t () { abandon (); }

    void commit ()
    {
        if (!_active)
            return;
        reqrep::commit_router_reply_target (_state, _token);
        if (_target.pipe)
            _target.pipe->release_lifetime_ref ();
        _active = false;
    }

    void abandon ()
    {
        if (!_active)
            return;
        reqrep::restore_router_reply_target (_state, _token);
        if (_target.pipe)
            _target.pipe->release_lifetime_ref ();
        _active = false;
    }

  private:
    std::shared_ptr<reqrep::socket_request_reply_state_t> _state;
    uint64_t _token;
    reqrep::router_reply_target_t _target;
    bool _active;
};

int send_public_router_reply_with_wait (
  zlink::socket_base_t *socket_,
  std::optional<zlink::socket_public_send_scope_t> &send_scope_,
  const std::shared_ptr<reqrep::socket_request_reply_state_t> &request_state_,
  const reqrep::router_reply_target_t &target_,
  zlink_reply_token_t reply_token_,
  zlink_msg_t *staged_parts_,
  size_t staged_part_count_,
  zlink_msg_t *final_part_,
  int timeout_ms_,
  const std::chrono::steady_clock::time_point &started_at_)
{
    const bool infinite = timeout_ms_ < 0;
    const bool is_blocking = timeout_ms_ != 0;
    const std::chrono::steady_clock::time_point deadline =
      infinite
        ? std::chrono::steady_clock::time_point::max ()
        : started_at_ + std::chrono::milliseconds (timeout_ms_);
    zlink::transport_pair_owner_progress_scope_t progress_owner (socket_);

    uint64_t total_record_bytes = 0;
    if (is_blocking) {
        total_record_bytes = zlink::pipe_t::frame_accounted_bytes (
          reinterpret_cast<const zlink::msg_t *> (final_part_));
        for (size_t i = 0; i != staged_part_count_; ++i) {
            const uint64_t frame = zlink::pipe_t::frame_accounted_bytes (
              reinterpret_cast<const zlink::msg_t *> (&staged_parts_[i]));
            total_record_bytes =
              frame == UINT64_MAX || UINT64_MAX - total_record_bytes < frame
                ? UINT64_MAX
                : total_record_bytes + frame;
        }
    }
    zlink::pipe_record_credit_wait_owner_t wait_owner (total_record_bytes);
    struct reply_credit_wait_guard_t
    {
        zlink::socket_base_t *socket;
        const reqrep::router_reply_target_t *target;
        std::optional<zlink::socket_public_send_scope_t> *send_scope;
        zlink::pipe_record_credit_wait_owner_t *owner;

        ~reply_credit_wait_guard_t ()
        {
            if (!owner->registered || owner->owner_id == 0)
                return;
            if (*send_scope && (*send_scope)->acquired ()) {
                const int saved_errno = errno;
                const bool relocked = !(*send_scope)->sync_locked ();
                if (relocked)
                    (*send_scope)->relock_sync ();
                zlink::pipe_t *const pipe =
                  reqrep::retain_reply_transport_pipe (*target);
                if (pipe) {
                    socket->withdraw_record_credit_wait (pipe, owner->owner_id);
                    pipe->release_lifetime_ref ();
                }
                if (relocked)
                    (*send_scope)->unlock_sync ();
                errno = saved_errno;
            } else {
                socket->withdraw_record_credit_waits (owner->owner_id);
            }
        }
    } withdraw_guard = {socket_, &target_, &send_scope_, &wait_owner};

    for (;;) {
        if (socket_->is_ctx_terminated ()) {
            errno = ETERM;
            return -1;
        }
        if (socket_->process_submit_commands () != 0)
            return -1;
        if (validate_router_reply_checkout (request_state_, reply_token_)
            != 0)
            return -1;

        // Arm the progress generation before physical admission. Credit can
        // return immediately after the pipe reports HWM-full; observing only
        // after that failure would fold the activation into the waiter's
        // starting generation and sleep until SNDTIMEO despite a writable
        // pipe.
        const uint64_t observed_progress =
          socket_->observe_submit_progress ();
        zlink::pipe_message_admission_t last_admission =
          zlink::pipe_message_admission_invalid;
        zlink::pipe_t *const reply_transport = reqrep::retain_reply_transport_pipe (target_);
        if (!reply_transport)
            return -1;
        int rc = -1;
        {
            std::optional<zlink::pipe_record_credit_wait_scope_t> credit_scope;
            if (is_blocking)
                credit_scope.emplace (&wait_owner);
            rc = reqrep::send_completion_staged_frames_on_pipe (
              reply_transport, staged_parts_, staged_part_count_, final_part_,
              &last_admission);
        }
        if (rc == 0) {
            socket_->clear_public_send_recovery_state ();
            return 0;
        }
        // The pair ended between the lookup and the write.
        if (last_admission == zlink::pipe_message_admission_inactive) {
            errno = ENOTCONN;
            return -1;
        }
        if (last_admission != zlink::pipe_message_admission_hwm_full
            && last_admission != zlink::pipe_message_admission_transport_wait)
            return -1;
        // The physical attempt rolled back any staged prefix. Wait for
        // progress on the same pair before retrying the record.

        const std::chrono::steady_clock::time_point now =
          std::chrono::steady_clock::now ();
        if (!infinite && (timeout_ms_ == 0 || now >= deadline)) {
            errno = EAGAIN;
            return -1;
        }

        int wait_ms = -1;
        if (!infinite) {
            const long long remaining_ms =
              std::chrono::duration_cast<std::chrono::milliseconds> (
                deadline - now)
                .count ();
            wait_ms = remaining_ms > 0 ? static_cast<int> (remaining_ms) : 1;
        }
        // Every attempt is admitted on its own, so close stays admissible
        // while this reply waits. The checkout keeps the token and its pipe.
        send_scope_.reset ();
        const int wait_rc =
          socket_->wait_submit_progress (observed_progress, wait_ms, progress_owner.held_state ());
        const int wait_errno = errno;
        if (!socket_->begin_complete_send_scope (&send_scope_))
            return -1;
        // A timed wait can end early, and room can appear while this turn is
        // taken back. So an expired wait makes one more attempt, and the
        // deadline check above alone decides the timeout.
        if (wait_rc != 0 && wait_errno != EAGAIN) {
            errno = wait_errno;
            return -1;
        }
    }
}

zlink::send_recovery_ready_t check_reply_recovery (const void *target_)
{
    zlink::pipe_t *const reply_transport = reqrep::retain_reply_transport_pipe (
      *static_cast<const reqrep::router_reply_target_t *> (target_));
    // The pair ended after the refusal, and only a retry reports that.
    if (!reply_transport)
        return zlink::send_recovery_pair_ended;
    const bool writable = reply_transport->check_write_room () != 0;
    reply_transport->release_lifetime_ref ();
    return writable ? zlink::send_recovery_writable : zlink::send_recovery_not_ready;
}

// Every failed reply passes here, so that POLLOUT follows its result: a
// blocked reply waits for its pair, and an ended one stops asking for a retry.
zlink_submit_result_t fail_public_router_reply (zlink::socket_base_t *socket_,
                                                int error_,
                                                const reqrep::router_reply_target_t &target_)
{
    if (error_ == EAGAIN)
        socket_->arm_send_recovery_after_backpressure (&check_reply_recovery, &target_);
    else if (error_ == ENOTCONN || error_ == ENOENT)
        socket_->withdraw_send_recovery_pair_ended ();
    errno = error_;
    return zlink::submit_result_internal::from_errno (error_);
}

zlink_submit_result_t public_router_reply_submit (
  const socket_handle_t &handle_,
  const zlink_routing_id_t *peer_rid_, zlink_reply_token_t reply_token_,
  zlink_msg_t *parts_, size_t part_count_)
{
    const int reply_timeout_ms = handle_.socket->send_timeout_ms ();
    const std::chrono::steady_clock::time_point reply_started_at =
      std::chrono::steady_clock::now ();
    // Admission precedes every reply-state read: an accepted close then
    // reports ESHUTDOWN instead of the state it already discarded.
    std::optional<zlink::socket_public_send_scope_t> complete_scope;
    if (!handle_.socket->begin_complete_send_scope (&complete_scope))
        return zlink::submit_result_internal::from_errno (errno);
    std::shared_ptr<reqrep::socket_request_reply_state_t> request_state =
      reqrep::find_request_reply_state (handle_);
    reqrep::router_reply_target_t target;
    if (!request_state)
        return fail_public_router_reply (handle_.socket, ENOENT, target);
    if (checkout_router_reply_target (
          request_state, peer_rid_, reply_token_, &target) != 0)
        return fail_public_router_reply (handle_.socket, errno, target);
    router_reply_checkout_t reply_context (
      request_state, reply_token_, target);
    if (message_has_group (&parts_[0])) {
        errno = EINVAL;
        return ZLINK_SUBMIT_INVALID_ARGUMENT;
    }
    if (attach_request_reply_metadata (
          &parts_[0], zlink::request_reply::reply_type,
          target.wire_request_seq) != 0)
        return zlink::submit_result_internal::from_errno (errno);
    if (send_public_router_reply_with_wait (
          handle_.socket, complete_scope, request_state, target, reply_token_, parts_,
          part_count_ - 1, &parts_[part_count_ - 1], reply_timeout_ms, reply_started_at)
        != 0) {
        const int send_errno = errno;
        if (send_errno == ENOTCONN) {
            // The pair of this REQUEST never comes back, so its token is spent.
            complete_scope.reset ();
            reply_context.commit ();
        }
        return fail_public_router_reply (handle_.socket, send_errno, target);
    }
    complete_scope.reset ();
    reply_context.commit ();
    handle_.socket->recheck_send_writable_after_admission (peer_rid_);
    errno = 0;
    return ZLINK_SUBMIT_OK;
}

bool message_has_group (const zlink_msg_t *part_)
{
    if (!part_)
        return false;
    const zlink::msg_t *msg = reinterpret_cast<const zlink::msg_t *> (part_);
    if (!msg->check ())
        return false;
    const char *group = msg->group ();
    return group && group[0] != '\0';
}

int attach_request_reply_metadata (zlink_msg_t *part_,
                                   uint8_t message_type_,
                                   uint64_t request_seq_)
{
    if (!part_) {
        errno = EFAULT;
        return -1;
    }
    zlink::msg_t *msg = reinterpret_cast<zlink::msg_t *> (part_);
    if (!msg->check ()) {
        errno = EFAULT;
        return -1;
    }
    return msg->set_request_reply_metadata (message_type_, request_seq_);
}

// Correlation publishes before the record flush so an eager reply cannot
// overtake the pending request's selected transport pair.
zlink_submit_result_t submit_request_record (
  const socket_handle_t &handle_, const zlink_routing_id_t *peer_rid_,
  zlink_msg_t *parts_, size_t part_count_, zlink_send_flags_t flags_,
  uint32_t timeout_ms_, void *user_context_,
  zlink_completion_id_t *completion_id_out_)
{
    if (message_has_group (&parts_[0])) {
        errno = EINVAL;
        return ZLINK_SUBMIT_INVALID_ARGUMENT;
    }
    // The completion owner start runs under its own admission and may wait
    // for the async owner, so it precedes this request's socket turn.
    if (handle_.socket->ensure_completion_processing () != 0)
        return zlink::submit_result_internal::from_errno (errno);
    // Admission precedes every request-state read and write: an accepted
    // close then reports ESHUTDOWN instead of racing its pending teardown.
    std::optional<zlink::socket_public_send_scope_t> request_scope;
    if (!handle_.socket->begin_complete_send_scope (&request_scope))
        return zlink::submit_result_internal::from_errno (errno);
    std::shared_ptr<reqrep::socket_request_reply_state_t> request_state;
    reqrep::pending_request_token_t pending_token;
    zlink_completion_id_t reserved_completion_id = 0;
    uint64_t request_seq = 0;
    if (reqrep::ensure_socket_pull_pending_request (
          handle_, timeout_ms_, peer_rid_, user_context_, &request_seq,
          &request_state, &pending_token, &reserved_completion_id) != 0)
        return zlink::submit_result_internal::from_errno (errno);
    if (attach_request_reply_metadata (
          &parts_[0], zlink::request_reply::request_type, request_seq) != 0) {
        // Failure cleanup keeps the admission but not the socket turn, as
        // after a physical attempt.
        const int metadata_errno = errno;
        request_scope->unlock_sync ();
        return finish_request_submit_failure (
          request_state, pending_token.identity, reserved_completion_id,
          completion_id_out_, metadata_errno);
    }

    zlink::socket_completion::request_writable_wait_t request_wait;
    // Admission consumes the parts; their size sizes a refused token's share
    // of the target's credit.
    const uint64_t record_bytes =
      zlink::socket_completion::record_bytes (parts_, part_count_);
    const int submit_rc = flags_ == ZLINK_SEND_FLAGS_DONTWAIT
      ? submit_pull_dontwait_request (
          handle_.socket, peer_rid_, parts_, part_count_, request_state,
          pending_token, &request_wait, request_scope)
      : submit_pull_blocking_request (
          handle_.socket, peer_rid_, parts_, part_count_, request_state,
          pending_token, request_scope);
    if (submit_rc != 0) {
        const int saved_errno = errno;
        if (flags_ == ZLINK_SEND_FLAGS_DONTWAIT) {
            // A refusal keeps the attempt's socket turn through cleanup and
            // wait registration (finish_dontwait_request_admission_failure).
            request_admission_failure_ctx_t failure_ctx;
            failure_ctx.socket = handle_.socket;
            failure_ctx.peer_rid = peer_rid_;
            failure_ctx.user_context = user_context_;
            failure_ctx.state = request_state;
            failure_ctx.identity = pending_token.identity;
            failure_ctx.reserved_completion_id = reserved_completion_id;
            failure_ctx.completion_id_out = completion_id_out_;
            failure_ctx.request_wait = &request_wait;
            failure_ctx.send_scope = &request_scope;
            failure_ctx.record_bytes = record_bytes;
            return finish_dontwait_request_admission_failure (
              failure_ctx, saved_errno);
        }
        if (request_scope)
            request_scope->unlock_sync ();
        return finish_request_submit_failure (
          request_state, pending_token.identity, reserved_completion_id,
          completion_id_out_, saved_errno);
    }
    request_scope.reset ();
    handle_.socket->recheck_send_writable_after_admission (peer_rid_);
    if (completion_id_out_)
        *completion_id_out_ = reserved_completion_id;
    errno = 0;
    return ZLINK_SUBMIT_OK;
}
}

zlink_submit_result_t zlink_request (
  void *s_, const zlink_routing_id_t *target_router_rid_or_null_,
  zlink_msg_t *parts_, size_t part_count_, zlink_send_flags_t flags_,
  uint32_t timeout_ms_, void *user_context_,
  zlink_completion_id_t *completion_id_out_)
{
    if (completion_id_out_)
        *completion_id_out_ = 0;
    socket_handle_t handle = as_socket_handle (s_);
    const int argument_errno =
      handle.socket && socket_type (handle) == ZLINK_CORE_SOCKET_ROUTER
          && !target_router_rid_or_null_ ? EFAULT : 0;
    return zlink::part_helper_internal::submit_whole_record (
      handle.socket, parts_, part_count_, argument_errno, [&] {
          const int type = socket_type (handle);
          if (zlink::part_helper_internal::validate_send_flags (flags_) != 0
              || (type == ZLINK_CORE_SOCKET_DEALER && target_router_rid_or_null_)
              || (type == ZLINK_CORE_SOCKET_ROUTER
                  && !zlink::valid_routing_id (target_router_rid_or_null_))) {
              errno = EINVAL;
              return ZLINK_SUBMIT_INVALID_ARGUMENT;
          }
          if (type != ZLINK_CORE_SOCKET_DEALER && type != ZLINK_CORE_SOCKET_ROUTER) {
              errno = ENOTSUP;
              return ZLINK_SUBMIT_NOT_SUPPORTED;
          }
          return submit_request_record (
            handle, target_router_rid_or_null_, parts_, part_count_, flags_,
            timeout_ms_, user_context_, completion_id_out_);
      });
}

zlink_submit_result_t zlink_reply (
  void *router_, const zlink_routing_id_t *source_rid_,
  zlink_reply_token_t reply_token_, zlink_msg_t *parts_, size_t part_count_)
{
    socket_handle_t handle = as_socket_handle (router_);
    return zlink::part_helper_internal::submit_whole_record (
      handle.socket, parts_, part_count_, !source_rid_ ? EFAULT : 0, [&] {
          if (!zlink::valid_routing_id (source_rid_) || reply_token_ == 0) {
              errno = EINVAL;
              return ZLINK_SUBMIT_INVALID_ARGUMENT;
          }
          if (socket_type (handle) != ZLINK_CORE_SOCKET_ROUTER) {
              errno = ENOTSUP;
              return ZLINK_SUBMIT_NOT_SUPPORTED;
          }
          return public_router_reply_submit (
            handle, source_rid_, reply_token_, parts_, part_count_);
      });
}
