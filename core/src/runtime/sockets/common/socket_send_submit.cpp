/* SPDX-License-Identifier: MPL-2.0 */

// SEND and REQUEST admission submission.

#include "utils/precompiled.hpp"

#include "core/c_api_copy_internal.hpp"

#include "core/pipe.hpp"
#include "api/socket/socket_request_reply_internal.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/common/socket_submit_retry_fault_injection.hpp"
#include "utils/err.hpp"
#include "utils/routing_id.hpp"

#include <optional>

namespace
{
const zlink::routed_send_target_key_t empty_routed_send_target;

#ifdef ZLINK_BUILD_TESTS
std::atomic<zlink::request_multipart_before_source_consume_test_hook_fn>
  request_multipart_before_source_consume_test_hook (NULL);
std::atomic<void *>
  request_multipart_before_source_consume_test_hook_userdata (NULL);

void invoke_request_multipart_before_source_consume_test_hook ()
{
    const zlink::request_multipart_before_source_consume_test_hook_fn hook =
      request_multipart_before_source_consume_test_hook.load (
        std::memory_order_acquire);
    if (hook)
        hook (request_multipart_before_source_consume_test_hook_userdata.load (
          std::memory_order_acquire));
}
#endif

void consume_caller_parts (zlink_msg_t *parts_, size_t part_count_)
{
    const int saved_errno = errno;
    for (size_t i = 0; i != part_count_; ++i) {
        zlink::msg_t *msg = reinterpret_cast<zlink::msg_t *> (&parts_[i]);
        if (msg->check ()) {
            const int close_rc = msg->close ();
            errno_assert (close_rc == 0);
        }
        const int init_rc = msg->init ();
        errno_assert (init_rc == 0);
    }
    errno = saved_errno;
}

bool request_has_deferred_command (zlink::pipe_write_observer_fn observer_, void *userdata_)
{
    return observer_
           && observer_ (NULL, userdata_, zlink::pipe_write_observer_has_deferred_command, NULL);
}

void dispatch_request_deferred_command (zlink::pipe_write_observer_fn observer_, void *userdata_)
{
    if (!request_has_deferred_command (observer_, userdata_))
        return;

    const bool dispatched =
      observer_ (NULL, userdata_, zlink::pipe_write_observer_dispatch_deferred_command, NULL);
    zlink_assert (dispatched);
}

// The successful request has committed its pipe write and correlation entry.
// Keep the retained wake command with the observer until the socket turn ends.
void release_sync_to_dispatch_request_command (zlink::pipe_write_observer_fn observer_,
                                               void *userdata_,
                                               zlink::socket_public_send_scope_t &scope_,
                                               bool reacquire_scope_)
{
    if (!request_has_deferred_command (observer_, userdata_))
        return;

    scope_.unlock_sync ();
    dispatch_request_deferred_command (observer_, userdata_);
    if (reacquire_scope_)
        scope_.relock_sync ();
}

class blocking_send_wait_guard_t
{
  public:
    blocking_send_wait_guard_t (
      zlink::socket_blocking_send_runtime_t *runtime_) :
        _runtime (runtime_), _target (NULL), _epoch (0), _acquired (false)
    {
    }

    ~blocking_send_wait_guard_t ()
    {
        if (!_acquired)
            return;
        const int saved_errno = errno;
        zlink::scoped_lock_t lock (_runtime->sync);
        std::map<zlink::routed_send_target_key_t,
                 zlink::blocking_send_wait_state_t>::iterator it =
          _runtime->logical_waits.find (*_target);
        zlink_assert (it != _runtime->logical_waits.end ());
        zlink_assert (it->second.waiters != 0);
        if (--it->second.waiters == 0)
            _runtime->logical_waits.erase (it);
        errno = saved_errno;
    }

    void bind_target (const zlink::routed_send_target_key_t *target_)
    {
        zlink_assert (!_acquired);
        _target = target_;
    }

    bool acquire ()
    {
        if (!_target) {
            errno = EFAULT;
            return false;
        }
        zlink::scoped_lock_t lock (_runtime->sync);
        try {
            const std::pair<
              std::map<zlink::routed_send_target_key_t,
                       zlink::blocking_send_wait_state_t>::iterator,
              bool>
              inserted = _runtime->logical_waits.insert (
                std::make_pair (*_target,
                                zlink::blocking_send_wait_state_t ()));
            ++inserted.first->second.waiters;
            _epoch = inserted.first->second.epoch;
            _acquired = true;
            return true;
        } catch (...) {
            errno = ENOMEM;
            return false;
        }
    }

    int failure_errno () const
    {
        if (!_acquired)
            return 0;
        zlink::scoped_lock_t lock (_runtime->sync);
        const std::map<zlink::routed_send_target_key_t,
                       zlink::blocking_send_wait_state_t>::const_iterator it =
          _runtime->logical_waits.find (*_target);
        if (it == _runtime->logical_waits.end ()
            || it->second.epoch == _epoch)
            return 0;
        return it->second.terminal_errno != 0
                 ? it->second.terminal_errno
                 : EIO;
    }

  private:
    zlink::socket_blocking_send_runtime_t *_runtime;
    const zlink::routed_send_target_key_t *_target;
    uint64_t _epoch;
    bool _acquired;
};

uint64_t send_parts_accounted_bytes (const zlink_msg_t *parts_,
                                     size_t part_count_)
{
    uint64_t total = 0;
    for (size_t i = 0; i != part_count_; ++i) {
        const uint64_t frame = zlink::pipe_t::frame_accounted_bytes (
          reinterpret_cast<const zlink::msg_t *> (&parts_[i]));
        if (frame == UINT64_MAX || UINT64_MAX - total < frame)
            return UINT64_MAX;
        total += frame;
    }
    return total;
}

class record_credit_wait_withdraw_guard_t
{
  public:
    record_credit_wait_withdraw_guard_t (
      zlink::socket_base_t *socket_,
      zlink::pipe_record_credit_wait_owner_t *owner_,
      std::optional<zlink::socket_public_send_scope_t> *held_scope_ = NULL) :
        _socket (socket_), _owner (owner_), _held_scope (held_scope_)
    {
    }

    ~record_credit_wait_withdraw_guard_t ()
    {
        if (!_owner || !_owner->registered || _owner->owner_id == 0)
            return;
        if (_held_scope && *_held_scope && (*_held_scope)->acquired ()) {
            const bool relocked = !(*_held_scope)->sync_locked ();
            if (relocked)
                (*_held_scope)->relock_sync ();
            _socket->withdraw_record_credit_waits_in_scope (_owner->owner_id);
            if (relocked)
                (*_held_scope)->unlock_sync ();
        } else {
            _socket->withdraw_record_credit_waits (_owner->owner_id);
        }
    }

  private:
    record_credit_wait_withdraw_guard_t (
      const record_credit_wait_withdraw_guard_t &);
    record_credit_wait_withdraw_guard_t &operator= (
      const record_credit_wait_withdraw_guard_t &);

    zlink::socket_base_t *_socket;
    zlink::pipe_record_credit_wait_owner_t *_owner;
    std::optional<zlink::socket_public_send_scope_t> *_held_scope;
};

bool retryable_logical_send_errno (int err_)
{
    return err_ == EAGAIN || err_ == ENOTCONN || err_ == EHOSTUNREACH;
}

}

#ifdef ZLINK_BUILD_TESTS
namespace
{
thread_local std::atomic<bool> *tls_blocking_send_wait_cancel_flag = NULL;
}

void zlink::socket_base_t::test_set_blocking_send_wait_cancel_flag (
  std::atomic<bool> *flag_)
{
    tls_blocking_send_wait_cancel_flag = flag_;
}

void zlink::test_set_request_multipart_before_source_consume_hook (
  request_multipart_before_source_consume_test_hook_fn hook_, void *userdata_)
{
    if (!hook_) {
        request_multipart_before_source_consume_test_hook.store (
          NULL, std::memory_order_release);
        request_multipart_before_source_consume_test_hook_userdata.store (
          NULL, std::memory_order_release);
        return;
    }
    request_multipart_before_source_consume_test_hook_userdata.store (
      userdata_, std::memory_order_release);
    request_multipart_before_source_consume_test_hook.store (
      hook_, std::memory_order_release);
}
#endif

struct zlink::socket_base_t::submit_timeout_budget_t
{
    submit_timeout_budget_t (clock_t *clock_, int timeout_ms_) :
        clock (clock_), timeout_ms (timeout_ms_), deadline_ms (0)
    {
    }

    int refresh_timeout ()
    {
        if (timeout_ms <= 0)
            return timeout_ms;
        const uint64_t now = clock->now_ms ();
        // The configured value is snapshotted by the constructor, but an
        // immediately admitted submit never waits and needs no deadline.
        if (deadline_ms == 0) {
            deadline_ms = now + static_cast<uint64_t> (timeout_ms);
            return timeout_ms;
        }
        if (now >= deadline_ms) {
            timeout_ms = 0;
            return timeout_ms;
        }
        const uint64_t remaining = deadline_ms - now;
        timeout_ms = remaining > static_cast<uint64_t> (INT_MAX)
                       ? INT_MAX
                       : static_cast<int> (remaining);
        return timeout_ms;
    }

    clock_t *clock;
    int timeout_ms;
    uint64_t deadline_ms;
};

struct zlink::socket_base_t::completion_submit_wait_context_t
{
    completion_submit_wait_context_t (socket_base_t *socket_,
                                      int sndtimeo_ms_) :
        socket (socket_),
        timeout (&socket_->_clock, sndtimeo_ms_),
        progress_owner (socket_)
    {
    }

    explicit completion_submit_wait_context_t (socket_base_t *socket_) :
        completion_submit_wait_context_t (socket_, socket_->send_timeout_ms ())
    {
    }

    int remaining_timeout () { return timeout.refresh_timeout (); }

    int wait_for_progress (uint64_t observed_progress_,
                           socket_public_send_scope_t *send_scope_ = NULL)
    {
        const int remaining = remaining_timeout ();
        if (remaining == 0) {
            errno = EAGAIN;
            return -1;
        }

        const int rc =
          send_scope_ ? socket->wait_submit_progress (
                          *send_scope_, observed_progress_, remaining,
                          progress_owner.held_state ())
                      : socket->wait_submit_progress (
                          observed_progress_, remaining,
                          progress_owner.held_state ());
        if (rc != 0) {
            if (socket->lifecycle_coordinator ().public_close_requested ())
                errno = ESHUTDOWN;
            return -1;
        }
        if (socket->lifecycle_coordinator ().public_close_requested ()) {
            errno = ESHUTDOWN;
            return -1;
        }
        return 0;
    }

    socket_base_t *socket;
    submit_timeout_budget_t timeout;
    transport_pair_owner_progress_scope_t progress_owner;
};

int zlink::socket_base_t::send_publish_first_frame_scoped (
  msg_t *msg_, int flags_, socket_public_send_scope_t &scope_)
{
    if ((flags_ & ZLINK_DONTWAIT) || options.sndtimeo.load () == 0)
        return send_scoped (msg_, flags_, scope_, NULL, true);

    completion_submit_wait_context_t wait (this);
    while (true) {
        const uint64_t observed_progress = observe_submit_progress ();
        if (send_scoped (msg_, flags_ | ZLINK_DONTWAIT, scope_, NULL, true)
            == 0)
            return 0;
        if (errno != EAGAIN)
            return -1;
        if (wait.wait_for_progress (observed_progress, &scope_) != 0)
            return -1;
    }
}

struct zlink::socket_base_t::request_submit_selection_t
{
    explicit request_submit_selection_t (
      socket_blocking_send_runtime_t *wait_runtime_) :
        transport_connection_id (0),
        route_incarnation_id (0),
        logical_wait (wait_runtime_)
    {
        memset (&resolved, 0, sizeof (resolved));
    }

    zlink_routed_submit_target_t resolved;
    uint64_t transport_connection_id;
    uint64_t route_incarnation_id;
    std::optional<std::string> logical_endpoint;
    std::optional<routed_send_target_key_t> target;
    // Refers to target, so it must be destroyed first.
    blocking_send_wait_guard_t logical_wait;
};

int zlink::socket_base_t::try_send_parts_scoped_once (
  zlink_msg_t *parts_, size_t part_count_,
  const zlink_routing_id_t *target_rid_or_null_,
  socket_public_send_scope_t &send_scope_)
{
    //  Public API entry (zlink_send / zlink_send_rid + validate_whole_send)
    //  owns socket-type and parts/count validation.
    zlink_assert (parts_ && part_count_ >= 2 && send_scope_.acquired ());
    zlink_assert (
      target_rid_or_null_
        ? options.type == ZLINK_CORE_SOCKET_ROUTER
        : (options.type == ZLINK_CORE_SOCKET_PAIR
           || options.type == ZLINK_CORE_SOCKET_DEALER));

    //  DONTWAIT consumes parts on both success and failure with no internal
    //  retry (README.ko.md:1092-1095), so skip per-part retry copies.
    const int rc = try_admit_send_parts_scoped (
      parts_, part_count_, empty_routed_send_target, false, send_scope_, false,
      false, NULL, NULL, false, false, target_rid_or_null_);
    return rc;
}

zlink::socket_base_t::completion_submit_fast_result_t
zlink::socket_base_t::try_completion_submit_selected_pipe_fast (
  zlink_msg_t *parts_, size_t part_count_,
  std::optional<routed_send_target_key_t> *target_out_)
{
    socket_public_send_scope_t fast_scope (
      lifecycle_coordinator (), true, socket_send_admission_complete);
    if (!fast_scope.acquired ())
        return completion_submit_fast_failed;
    if (process_submit_commands () != 0)
        return completion_submit_fast_failed;

    pipe_t *selected = NULL;
    if (xselect_routed_submit_pipe (&selected, false) != 0 || !selected) {
        fast_scope.unlock_sync ();
        return completion_submit_fast_select_required;
    }

    //  One complete part to an already selected pipe needs none of the generic
    //  multipart loop's target/observer/copy/rollback branches.
    const int rc =
      part_count_ == 1
        ? xsend_selected_pipe (
            selected, reinterpret_cast<msg_t *> (parts_), ZLINK_DONTWAIT,
            false, NULL, NULL, NULL, pipe_write_complete_record)
        : try_admit_send_parts_scoped (
            parts_, part_count_, empty_routed_send_target, false, fast_scope,
            true, true, NULL, NULL, false, true, NULL, selected);
    if (rc == 0)
        return completion_submit_fast_admitted;

    const int fast_errno = errno;
    if (!retryable_logical_send_errno (fast_errno)) {
        errno = fast_errno;
        return completion_submit_fast_failed;
    }

    if (!target_out_) {
        fast_scope.unlock_sync ();
        return completion_submit_fast_select_required;
    }

    bool target_committed = false;
    try {
        const std::string logical_endpoint =
          selected->get_endpoint_pair ().identifier ();
        const blob_t &rid = selected->get_routing_id ();
        target_out_->emplace (rid.data (), rid.size (), 0, 0, 0,
                              logical_endpoint);
        target_committed = !logical_endpoint.empty ();
    } catch (...) {
        errno = ENOMEM;
        return completion_submit_fast_failed;
    }

    // The selected pipe must remain pinned through target materialization;
    // only the subsequent endpoint wait runs without the lifecycle sync.
    fast_scope.unlock_sync ();
    return target_committed ? completion_submit_fast_target_committed
                            : completion_submit_fast_select_required;
}

int zlink::socket_base_t::wait_for_dealer_completion_submit_target (
  completion_submit_wait_context_t &wait_,
  std::optional<routed_send_target_key_t> *target_out_)
{
    // Selection is committed once, at FINAL. A never-handshaken endpoint may
    // become eligible during the same entry budget; after selection, retries
    // use only its configured endpoint.
    while (true) {
        const uint64_t observed_progress = observe_submit_progress ();
        zlink_routed_submit_target_t resolved;
        memset (&resolved, 0, sizeof (resolved));
        std::optional<std::string> logical_endpoint;
        int select_errno = 0;
        {
            socket_public_send_scope_t selection_scope (
              lifecycle_coordinator (), true,
              socket_send_admission_complete);
            if (!selection_scope.acquired ())
                return -1;
            if (process_submit_commands () != 0)
                return -1;
            if (xselect_routed_submit_target (NULL, &resolved) == 0) {
                std::vector<pipe_t *> attached;
                snapshot_attached_pipes (&attached);
                for (size_t i = 0; i != attached.size (); ++i) {
                    pipe_t *const pipe = attached[i];
                    if (!pipe
                        || pipe->get_transport_lane ()
                             != transport_lane_application
                        || pipe->get_transport_pair_id ()
                             != resolved.transport_pair_id
                        || pipe->get_transport_pair_generation ()
                             != resolved.transport_pair_generation)
                        continue;
                    try {
                        logical_endpoint.emplace (
                          pipe->get_endpoint_pair ().identifier ());
                    } catch (...) {
                        errno = ENOMEM;
                        return -1;
                    }
                    break;
                }
                if (!logical_endpoint || logical_endpoint->empty ())
                    select_errno = EHOSTUNREACH;
            } else {
                select_errno = errno;
            }
        }

        if (logical_endpoint && !logical_endpoint->empty ()) {
            try {
                target_out_->emplace (
                  resolved.peer_rid.data, resolved.peer_rid.size, 0, 0, 0,
                  *logical_endpoint);
            } catch (...) {
                errno = ENOMEM;
                return -1;
            }
            return 0;
        }
        if (!retryable_logical_send_errno (select_errno)) {
            errno = select_errno;
            return -1;
        }
        if (wait_.wait_for_progress (observed_progress) != 0)
            return -1;
    }
}

int zlink::socket_base_t::wait_for_completion_submit_admission (
  zlink_msg_t *parts_, size_t part_count_,
  const routed_send_target_key_t *committed_dealer_target_or_null_,
  const zlink_routing_id_t *transient_routed_target_or_null_,
  completion_submit_wait_context_t &wait_,
  pipe_record_credit_wait_owner_t *wait_owner_or_null_)
{
    const bool has_routed_target = transient_routed_target_or_null_ != NULL;
    bool transient_raw_target = has_routed_target;
    std::optional<routed_send_target_key_t> materialized_routed_target;
    const routed_send_target_key_t *target =
      committed_dealer_target_or_null_;

    socket_blocking_send_runtime_t &wait_runtime = blocking_send_runtime ();
    blocking_send_wait_guard_t logical_wait (&wait_runtime);
    if (target)
        logical_wait.bind_target (target);
    else if (!has_routed_target)
        logical_wait.bind_target (&empty_routed_send_target);
    bool logical_wait_registered = false;

    const auto normalize_wait_failure = [&] (int err_) -> int {
        return err_ == ECANCELED
                   && lifecycle_coordinator ().public_close_requested ()
                 ? ESHUTDOWN
                 : err_;
    };

    while (true) {
        const uint64_t observed_progress = observe_submit_progress ();
        int explicit_failure =
          normalize_wait_failure (logical_wait.failure_errno ());
        if (explicit_failure != 0) {
            errno = explicit_failure;
            return -1;
        }

        int admission_errno = 0;
        int admission_rc = -1;
        bool retry_committed_raw_target = false;
        {
            socket_public_send_scope_t physical_scope (
              lifecycle_coordinator (), true,
              socket_send_admission_complete);
            if (!physical_scope.acquired ())
                return -1;
            if (process_submit_commands () == 0) {
                explicit_failure =
                  normalize_wait_failure (logical_wait.failure_errno ());
                if (explicit_failure != 0) {
                    physical_scope.unlock_sync ();
                    errno = explicit_failure;
                    return -1;
                }
                std::optional<pipe_record_credit_wait_scope_t> credit_scope;
                if (wait_owner_or_null_)
                    credit_scope.emplace (wait_owner_or_null_);
                // The registered wait already owns this submission's first
                // admission; a wake must not add another metric attempt.
                admission_rc = try_admit_send_parts_scoped (
                  parts_, part_count_,
                  target ? *target : empty_routed_send_target,
                  has_routed_target, physical_scope, true, true, NULL, NULL,
                  false, true,
                  transient_raw_target
                    ? transient_routed_target_or_null_
                    : NULL,
                  NULL, !logical_wait_registered);
            }
            admission_errno = errno;

            if (transient_raw_target && admission_rc != 0
                && retryable_logical_send_errno (admission_errno)) {
                try {
                    materialized_routed_target.emplace (
                      transient_routed_target_or_null_->data,
                      transient_routed_target_or_null_->size, 0, 0, 0);
                    target = &*materialized_routed_target;
                    transient_raw_target = false;
                    logical_wait.bind_target (target);
                    retry_committed_raw_target =
                      admission_errno == ENOTCONN
                      || admission_errno == EHOSTUNREACH;
                } catch (...) {
                    admission_errno = ENOMEM;
                }
            }

            // Register before releasing lifecycle sync so detach/removal
            // cannot publish a terminal handoff between refusal and waiter.
            if (admission_rc != 0
                && retryable_logical_send_errno (admission_errno)
                && !logical_wait_registered) {
                if (logical_wait.acquire ()) {
                    logical_wait_registered = true;
                } else {
                    admission_errno = errno;
                }
            }
            if (admission_rc != 0)
                physical_scope.unlock_sync ();
        }
        if (admission_rc == 0)
            return 0;

        explicit_failure =
          normalize_wait_failure (logical_wait.failure_errno ());
        if (explicit_failure != 0) {
            errno = explicit_failure;
            return -1;
        }
        if (!retryable_logical_send_errno (admission_errno)) {
            errno = admission_errno;
            return -1;
        }

        // A transient connection failure can leave this just-committed route
        // writable without a new progress edge. Revalidate it exactly once;
        // HWM EAGAIN always waits for real credit.
        if (retry_committed_raw_target) {
            if (wait_.remaining_timeout () == 0) {
                errno = EAGAIN;
                return -1;
            }
            continue;
        }
#ifdef ZLINK_BUILD_TESTS
        if (tls_blocking_send_wait_cancel_flag
            && tls_blocking_send_wait_cancel_flag->load (
              std::memory_order_acquire)) {
            errno = EAGAIN;
            return -1;
        }
#endif
        if (wait_.wait_for_progress (observed_progress) != 0)
            return -1;
#ifdef ZLINK_BUILD_TESTS
        if (tls_blocking_send_wait_cancel_flag
            && tls_blocking_send_wait_cancel_flag->load (
              std::memory_order_acquire)) {
            errno = EAGAIN;
            return -1;
        }
#endif
    }
}

int zlink::socket_base_t::send_completion_submit_blocking (
  zlink_msg_t *parts_, size_t part_count_,
  const zlink_routing_id_t *target_rid_or_null_)
{
    //  Public API entry (zlink_send / zlink_send_rid + validate_whole_send)
    //  owns socket-type and parts/count validation.
    zlink_assert (parts_ && part_count_ > 0);
    const int type = options.type;
    zlink_assert (type == ZLINK_CORE_SOCKET_PAIR
                  || type == ZLINK_CORE_SOCKET_DEALER
                  || type == ZLINK_CORE_SOCKET_ROUTER
                  || type == ZLINK_CORE_SOCKET_STREAM);
    const int sndtimeo_ms = send_timeout_ms ();
    const bool is_blocking = sndtimeo_ms != 0;
    pipe_record_credit_wait_owner_t wait_owner (
      is_blocking && part_count_ > 1
        ? send_parts_accounted_bytes (parts_, part_count_)
        : 0);
    record_credit_wait_withdraw_guard_t withdraw_guard (
      this, is_blocking ? &wait_owner : NULL);
    pipe_record_credit_wait_owner_t *const active_wait_owner =
      is_blocking ? &wait_owner : NULL;

    if (type == ZLINK_CORE_SOCKET_PAIR && part_count_ == 1
        && !socket_submit_retry_fault::pending ()) {
        std::optional<pipe_record_credit_wait_scope_t> credit_scope;
        if (active_wait_owner)
            credit_scope.emplace (active_wait_owner);
        const completion_submit_fast_result_t fast_result =
          try_completion_submit_selected_pipe_fast (parts_, part_count_, NULL);
        credit_scope.reset ();
        if (fast_result == completion_submit_fast_failed)
            return -1;
        if (fast_result == completion_submit_fast_admitted)
            return 0;
    }
    completion_submit_wait_context_t wait (this, sndtimeo_ms);
    std::optional<routed_send_target_key_t> target;

    if (type == ZLINK_CORE_SOCKET_DEALER) {
        std::optional<pipe_record_credit_wait_scope_t> credit_scope;
        if (active_wait_owner)
            credit_scope.emplace (active_wait_owner);
        const completion_submit_fast_result_t fast_result =
          try_completion_submit_selected_pipe_fast (parts_, part_count_, NULL);
        credit_scope.reset ();
        if (fast_result == completion_submit_fast_failed)
            return -1;
        if (fast_result == completion_submit_fast_admitted)
            return 0;
    }

    const zlink_routing_id_t *const transient_routed_target =
      type == ZLINK_CORE_SOCKET_ROUTER || type == ZLINK_CORE_SOCKET_STREAM
        ? target_rid_or_null_
        : NULL;
    return wait_for_completion_submit_admission (
      parts_, part_count_, NULL, transient_routed_target, wait,
      active_wait_owner);
}

int zlink::socket_base_t::request_admission_submit (
  zlink_msg_t *parts_, size_t part_count_,
  const zlink_routing_id_t *target_rid_or_null_,
  pipe_write_observer_fn admission_observer_,
  void *admission_observer_userdata_,
  std::optional<socket_public_send_scope_t> &send_scope_)
{
    if (!parts_ || part_count_ == 0 || !send_scope_) {
        errno = EFAULT;
        return -1;
    }

    const request_admission_fast_result_t result =
      try_request_admission_submit_fast (
        parts_, part_count_, target_rid_or_null_, admission_observer_,
        admission_observer_userdata_, NULL, send_scope_);
    if (result == request_admission_fast_admitted)
        return 0;
    if (result == request_admission_fast_failed)
        return -1;

    // DONTWAIT performs exactly one physical admission attempt. An unready
    // DEALER or a known ROUTER target shares SEND's payload-free WRITABLE wait
    // contract at the public API boundary.
    errno = EAGAIN;
    return -1;
}

namespace
{
// The request record and its correlation are committed. Release the
// admission before consuming multipart sources: the originals keep every user
// payload alive while the pipe owns its shallow attempt, and a last-reference
// callback can re-enter this socket. The single-part attempt already moved
// its caller-owned input directly.
void finish_request_admission_fast (
  zlink_msg_t *parts_, size_t part_count_,
  zlink::pipe_write_observer_fn admission_observer_,
  void *admission_observer_userdata_,
  std::optional<zlink::socket_public_send_scope_t> &send_scope_)
{
    release_sync_to_dispatch_request_command (
      admission_observer_, admission_observer_userdata_, *send_scope_, false);
#ifdef ZLINK_BUILD_TESTS
    if (part_count_ > 1)
        invoke_request_multipart_before_source_consume_test_hook ();
#endif
    send_scope_.reset ();
    if (part_count_ > 1)
        consume_caller_parts (parts_, part_count_);
    errno = 0;
}
}

zlink::socket_base_t::request_admission_fast_result_t
zlink::socket_base_t::try_request_admission_submit_fast (
  zlink_msg_t *parts_, size_t part_count_,
  const zlink_routing_id_t *target_rid_or_null_,
  pipe_write_observer_fn admission_observer_,
  void *admission_observer_userdata_,
  request_submit_selection_t *selection_out_,
  std::optional<socket_public_send_scope_t> &send_scope_)
{
    zlink_assert (send_scope_ && send_scope_->acquired ());
    mark_private_inbound_possible ();
    // Every result but admitted keeps the scope with its socket turn: a
    // DONTWAIT refusal resolves and registers its wait in this same turn, and
    // a blocking request releases the whole scope before selecting.
    socket_public_send_scope_t &fast_scope = *send_scope_;
    if (options.type == ZLINK_CORE_SOCKET_DEALER
        && !target_rid_or_null_) {
        if (unlikely (_ctx_terminated)) {
            errno = ETERM;
            return request_admission_fast_failed;
        }
        for (size_t i = 0; i != part_count_; ++i) {
            const msg_t *const msg = reinterpret_cast<const msg_t *> (&parts_[i]);
            if (unlikely (!msg->check ())) {
                errno = EFAULT;
                return request_admission_fast_failed;
            }
            if (unlikely (msg->size () > static_cast<size_t> (UINT32_MAX))) {
                errno = EMSGSIZE;
                return request_admission_fast_failed;
            }
        }
        if (process_submit_commands () != 0)
            return request_admission_fast_failed;
        if (unlikely (_ctx_terminated)) {
            errno = ETERM;
            return request_admission_fast_failed;
        }

        pipe_message_admission_t admission = pipe_message_admission_invalid;
        if (xsend_request_record (parts_, part_count_, &admission,
                                  admission_observer_,
                                  admission_observer_userdata_)
            == 0) {
            clear_public_send_recovery_state ();
            finish_request_admission_fast (parts_, part_count_,
                                           admission_observer_,
                                           admission_observer_userdata_,
                                           send_scope_);
            return request_admission_fast_admitted;
        }
        const int failure_errno = errno;
        if (failure_errno == EAGAIN || failure_errno == ENOTCONN
            || failure_errno == EHOSTUNREACH
            || (!selection_out_ && failure_errno == ECONNREFUSED))
            return request_admission_fast_select_required;
        errno = failure_errno;
        return request_admission_fast_failed;
    }

    if (options.type == ZLINK_CORE_SOCKET_ROUTER
        && target_rid_or_null_) {
        if (process_submit_commands () != 0)
            return request_admission_fast_failed;
        const int rc = try_admit_send_parts_scoped (
          parts_, part_count_, empty_routed_send_target, true, fast_scope,
          true, true, admission_observer_, admission_observer_userdata_, true,
          true, target_rid_or_null_);
        if (rc == 0) {
            finish_request_admission_fast (
              parts_, part_count_, admission_observer_,
              admission_observer_userdata_, send_scope_);
            return request_admission_fast_admitted;
        }

        const int fast_errno = errno;
        if (fast_errno != EAGAIN) {
            errno = fast_errno;
            return request_admission_fast_failed;
        }
        if (selection_out_)
            selection_out_->resolved.peer_rid = *target_rid_or_null_;
        return request_admission_fast_target_selected;
    }

    return request_admission_fast_select_required;
}

// Fixes the request's target and registers its wait under it. Call this in the
// socket turn that chose the target, so that a removal in a later turn finds
// the wait.
int zlink::socket_base_t::commit_request_submit_target (
  request_submit_selection_t *selection_)
{
    try {
        const bool configured_endpoint_target =
          selection_->logical_endpoint
          && !selection_->logical_endpoint->empty ();
        selection_->target.emplace (
          selection_->resolved.peer_rid.data,
          selection_->resolved.peer_rid.size,
          configured_endpoint_target
            ? 0
            : selection_->resolved.transport_pair_id,
          configured_endpoint_target
            ? 0
            : selection_->resolved.transport_pair_generation,
          configured_endpoint_target ? 0 : selection_->route_incarnation_id,
          selection_->logical_endpoint
            ? *selection_->logical_endpoint
            : empty_routed_send_target.logical_endpoint);
    } catch (...) {
        errno = ENOMEM;
        return -1;
    }
    selection_->logical_wait.bind_target (&*selection_->target);
    return selection_->logical_wait.acquire () ? 0 : -1;
}

int zlink::socket_base_t::prepare_request_submit_target (
  const zlink_routing_id_t *target_rid_or_null_,
  submit_timeout_budget_t &timeout_,
  request_submit_selection_t *selection_,
  bool *owner_progress_held_)
{
    while (true) {
        if (options.type == ZLINK_CORE_SOCKET_DEALER
            && !selection_->logical_endpoint)
            selection_->logical_endpoint.emplace ();
        const uint64_t observed_progress = observe_submit_progress ();
        int selection_errno = 0;
        {
            socket_public_send_scope_t selection_scope (
              lifecycle_coordinator (), true,
              socket_send_admission_complete);
            if (!selection_scope.acquired ())
                return -1;
            if (process_submit_commands () != 0)
                return -1;
            if (xselect_request_submit_target (
                  target_rid_or_null_, &selection_->resolved,
                  &selection_->transport_connection_id,
                  &selection_->route_incarnation_id,
                  selection_->logical_endpoint
                    ? &*selection_->logical_endpoint
                    : NULL)
                == 0)
                return commit_request_submit_target (selection_);
            selection_errno = errno;
        }

        const bool dealer_wait =
          options.type == ZLINK_CORE_SOCKET_DEALER
          && selection_errno == ENOTCONN;
        const int wait_ms = timeout_.refresh_timeout ();
        if (!dealer_wait || wait_ms == 0) {
            errno = selection_errno;
            return -1;
        }
        const int wait_rc = wait_submit_progress (
          observed_progress, wait_ms, owner_progress_held_);
        if (wait_rc != 0 && errno != EAGAIN)
            return -1;
    }
}

int zlink::socket_base_t::wait_for_request_submit_admission (
  zlink_msg_t *parts_, size_t part_count_,
  const request_submit_selection_t &selection_,
  pipe_write_observer_fn admission_observer_,
  void *admission_observer_userdata_,
  submit_timeout_budget_t &timeout_,
  bool *owner_progress_held_,
  pipe_record_credit_wait_owner_t *wait_owner_or_null_)
{
    while (true) {
        const uint64_t observed_progress = observe_submit_progress ();
        std::optional<socket_public_send_scope_t> physical_scope;
        if (!begin_complete_send_scope (&physical_scope))
            return -1;
        // A refused request attempt reports a terminated context as EAGAIN, so
        // observe the termination here.
        if (process_submit_commands () != 0)
            return -1;
        const int removed_errno = selection_.logical_wait.failure_errno ();
        if (removed_errno != 0) {
            errno = removed_errno;
            return -1;
        }
        int rc = -1;
        {
            std::optional<pipe_record_credit_wait_scope_t> credit_scope;
            if (wait_owner_or_null_)
                credit_scope.emplace (wait_owner_or_null_);
            rc = try_admit_send_parts_scoped (
              parts_, part_count_, *selection_.target, true, *physical_scope,
              true, true, admission_observer_, admission_observer_userdata_,
              true);
        }
        const int saved_errno = errno;
        physical_scope->unlock_sync ();
        if (rc == 0) {
            dispatch_request_deferred_command (admission_observer_, admission_observer_userdata_);
            if (part_count_ > 1)
                consume_caller_parts (parts_, part_count_);
            errno = 0;
            return 0;
        }
        const int wait_ms = timeout_.refresh_timeout ();
        if (saved_errno != EAGAIN || wait_ms == 0) {
            errno = saved_errno;
            return -1;
        }

        // A registered completion poller is the sole drain owner. Borrow it
        // after backpressure so a full reply lane cannot block request credit.
        if (_completion_poller_refs.load (std::memory_order_acquire) != 0) {
            socket_reqrep_internal::completion_discard_t discard;
            {
                const socket_receive_entry_scope_t turn (receive_runtime ());
                if (_completion_poller_refs.load (std::memory_order_acquire)
                    != 0) {
                    const completion_drain_scope_t drain_scope (this,
                                                                 &discard);
                    acknowledge_request_completion_notification ();
                    const bool yielded_for_discard =
                      process_ready_completion_pipes ();
                    if (!yielded_for_discard)
                        (void) drain_request_completions ();
                }
            }
            socket_reqrep_internal::release_completion_discard (&discard);
        }

        // Every attempt is admitted on its own, so close stays admissible
        // while this request waits.
        physical_scope.reset ();
        const int wait_rc = wait_submit_progress (
          observed_progress, wait_ms, owner_progress_held_);
        if (wait_rc != 0 && errno != EAGAIN)
            return -1;
    }
}

int zlink::socket_base_t::wait_for_dealer_request_submit_admission (
  zlink_msg_t *parts_, size_t part_count_,
  pipe_write_observer_fn admission_observer_,
  void *admission_observer_userdata_,
  submit_timeout_budget_t &timeout_,
  bool *owner_progress_held_,
  pipe_record_credit_wait_owner_t *wait_owner_or_null_)
{
    socket_blocking_send_runtime_t &wait_runtime = blocking_send_runtime ();
    blocking_send_wait_guard_t logical_wait (&wait_runtime);
    logical_wait.bind_target (&empty_routed_send_target);
    bool logical_wait_registered = false;

    const auto normalize_wait_failure = [&] (int err_) -> int {
        return err_ == ECANCELED
                   && lifecycle_coordinator ().public_close_requested ()
                 ? ESHUTDOWN
                 : err_;
    };

    while (true) {
        const uint64_t observed_progress = observe_submit_progress ();
        int explicit_failure =
          normalize_wait_failure (logical_wait.failure_errno ());
        if (explicit_failure != 0) {
            errno = explicit_failure;
            return -1;
        }

        int rc = -1;
        int saved_errno = 0;
        std::optional<socket_public_send_scope_t> physical_scope;
        if (!begin_complete_send_scope (&physical_scope))
            return -1;
        if (process_submit_commands () == 0) {
            explicit_failure =
              normalize_wait_failure (logical_wait.failure_errno ());
            if (explicit_failure != 0) {
                physical_scope->unlock_sync ();
                errno = explicit_failure;
                return -1;
            }
            pipe_message_admission_t admission = pipe_message_admission_invalid;
            std::optional<pipe_record_credit_wait_scope_t> credit_scope;
            if (wait_owner_or_null_)
                credit_scope.emplace (wait_owner_or_null_);
            rc = xsend_request_record (parts_, part_count_, &admission,
                                       admission_observer_,
                                       admission_observer_userdata_);
        }
        saved_errno = errno;

        if (rc == 0) {
            clear_public_send_recovery_state ();
            physical_scope->unlock_sync ();
            dispatch_request_deferred_command (
              admission_observer_, admission_observer_userdata_);
            physical_scope.reset ();
            if (part_count_ > 1)
                consume_caller_parts (parts_, part_count_);
            errno = 0;
            return 0;
        }

        // Register before releasing lifecycle sync so removing the last
        // candidate cannot race between refusal and waiter installation.
        if (retryable_logical_send_errno (saved_errno)
            && !logical_wait_registered) {
            if (logical_wait.acquire ())
                logical_wait_registered = true;
            else
                saved_errno = errno;
        }
        physical_scope->unlock_sync ();

        explicit_failure =
          normalize_wait_failure (logical_wait.failure_errno ());
        if (explicit_failure != 0) {
            errno = explicit_failure;
            return -1;
        }
        if (!retryable_logical_send_errno (saved_errno)
            || timeout_.timeout_ms == 0) {
            errno = saved_errno;
            return -1;
        }

        // A registered completion poller is the sole drain owner. Borrow it
        // after backpressure so a full reply lane cannot block request credit.
        if (_completion_poller_refs.load (std::memory_order_acquire) != 0) {
            socket_reqrep_internal::completion_discard_t discard;
            {
                const socket_receive_entry_scope_t turn (receive_runtime ());
                if (_completion_poller_refs.load (std::memory_order_acquire)
                    != 0) {
                    const completion_drain_scope_t drain_scope (this,
                                                                 &discard);
                    acknowledge_request_completion_notification ();
                    const bool yielded_for_discard =
                      process_ready_completion_pipes ();
                    if (!yielded_for_discard)
                        (void) drain_request_completions ();
                }
            }
            socket_reqrep_internal::release_completion_discard (&discard);
        }

        const int wait_ms = timeout_.refresh_timeout ();
        if (wait_ms == 0) {
            errno = saved_errno;
            return -1;
        }
        // Every attempt is admitted on its own, so close stays admissible
        // while this request waits.
        physical_scope.reset ();
        const int wait_rc = wait_submit_progress (
          observed_progress, wait_ms, owner_progress_held_);
        if (wait_rc != 0 && errno != EAGAIN)
            return -1;
    }
}

int zlink::socket_base_t::request_admission_submit_blocking (
  zlink_msg_t *parts_, size_t part_count_,
  const zlink_routing_id_t *target_rid_or_null_,
  pipe_write_observer_fn admission_observer_,
  void *admission_observer_userdata_,
  std::optional<socket_public_send_scope_t> &send_scope_)
{
    if (!parts_ || part_count_ == 0 || !send_scope_) {
        errno = EFAULT;
        return -1;
    }

    mark_private_inbound_possible ();
    submit_timeout_budget_t timeout (&_clock, send_timeout_ms ());
    const bool is_blocking = timeout.timeout_ms != 0;
    pipe_record_credit_wait_owner_t wait_owner (
      is_blocking ? send_parts_accounted_bytes (parts_, part_count_) : 0);
    record_credit_wait_withdraw_guard_t withdraw_guard (
      this, is_blocking ? &wait_owner : NULL, &send_scope_);
    pipe_record_credit_wait_owner_t *const active_wait_owner =
      is_blocking ? &wait_owner : NULL;

    request_submit_selection_t selection (&blocking_send_runtime ());
    request_admission_fast_result_t fast_result =
      request_admission_fast_failed;
    {
        std::optional<pipe_record_credit_wait_scope_t> credit_scope;
        if (active_wait_owner)
            credit_scope.emplace (active_wait_owner);
        fast_result = try_request_admission_submit_fast (
          parts_, part_count_, target_rid_or_null_, admission_observer_,
          admission_observer_userdata_, &selection, send_scope_);
    }
    if (fast_result == request_admission_fast_failed)
        return -1;
    if (fast_result == request_admission_fast_admitted)
        return 0;
    const int fast_errno = errno;
    const bool target_selected =
      fast_result == request_admission_fast_target_selected;
    if (target_selected && commit_request_submit_target (&selection) != 0)
        return -1;
    // Selection and physical retries re-admit per turn, so close stays
    // admissible while this request waits.
    send_scope_.reset ();

    transport_pair_owner_progress_scope_t progress_owner (this);
    if (options.type == ZLINK_CORE_SOCKET_DEALER && !target_rid_or_null_) {
        if (timeout.timeout_ms == 0) {
            errno = fast_errno;
            return -1;
        }
        return wait_for_dealer_request_submit_admission (
          parts_, part_count_, admission_observer_,
          admission_observer_userdata_, timeout,
          progress_owner.held_state (), active_wait_owner);
    }

    if (!target_selected
        && prepare_request_submit_target (target_rid_or_null_, timeout,
                                          &selection,
                                          progress_owner.held_state ())
             != 0)
        return -1;
    return wait_for_request_submit_admission (
      parts_, part_count_, selection, admission_observer_,
      admission_observer_userdata_, timeout, progress_owner.held_state (),
      active_wait_owner);
}
