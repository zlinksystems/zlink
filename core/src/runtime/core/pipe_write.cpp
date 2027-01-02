/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include <stdio.h>
#include <new>
#include <stddef.h>

#include "utils/macros.hpp"
#include "utils/config.hpp"
#include "core/pipe_internal.hpp"
#include "core/transport_pair_policy.hpp"
#include "core/command.hpp"
#include "core/ctx.hpp"
#include "core/flow_state_frame.hpp"
#include "protocol/zmp_protocol.hpp"
#include "protocol/zmp_peer_weight.hpp"
#include "utils/err.hpp"
#include "utils/debug_log.hpp"
#include "utils/heap_owner.hpp"
#include "core/ypipe.hpp"
#include "core/ypipe_conflate.hpp"

#ifdef ZLINK_BUILD_TESTS
namespace
{
std::atomic<zlink::pipe_write_commit_test_hook_fn> pipe_write_commit_test_hook (
  NULL);
std::atomic<void *> pipe_write_commit_test_hook_userdata (NULL);
thread_local zlink::pipe_credit_wait_test_hook_fn credit_wait_test_hook = NULL;
thread_local zlink::pipe_credit_wait_test_hook_fn before_credit_wait_test_hook = NULL;
thread_local void *before_credit_wait_test_userdata = NULL;
thread_local void *credit_wait_test_userdata = NULL;
}

void zlink::test_set_pipe_before_credit_wait_hook (
  pipe_credit_wait_test_hook_fn hook_, void *userdata_)
{
    before_credit_wait_test_hook = hook_;
    before_credit_wait_test_userdata = userdata_;
}

void zlink::test_set_pipe_credit_wait_hook (pipe_credit_wait_test_hook_fn hook_,
                                            void *userdata_)
{
    credit_wait_test_hook = hook_;
    credit_wait_test_userdata = userdata_;
}

void zlink::test_set_pipe_write_commit_hook (
  pipe_write_commit_test_hook_fn hook_, void *userdata_)
{
    if (!hook_) {
        pipe_write_commit_test_hook.store (NULL, std::memory_order_release);
        pipe_write_commit_test_hook_userdata.store (NULL,
                                                    std::memory_order_release);
        return;
    }
    pipe_write_commit_test_hook_userdata.store (userdata_,
                                                std::memory_order_release);
    pipe_write_commit_test_hook.store (hook_, std::memory_order_release);
}
#endif

using zlink::pipe_detail::consume_if_delimiter;
using zlink::pipe_detail::head_reclassify_armed;
using zlink::pipe_detail::head_reclassify_idle;
using zlink::pipe_detail::head_reclassify_queued;
using zlink::pipe_detail::pipe_debug_log;

inline void zlink::pipe_t::commit_outbound_message_unlocked (uint64_t bytes_written_,
                                                             uint64_t message_bytes_,
                                                             bool counts_message_)
{
    const uint64_t msgs_written = _msgs_written.load (std::memory_order_acquire);
    publish_outbound_ledger_unlocked (
      counts_message_ ? msgs_written + 1 : msgs_written,
      UINT64_MAX - bytes_written_ < message_bytes_ ? UINT64_MAX : bytes_written_ + message_bytes_);
    _out_complete_record_pending = true;
}

inline void zlink::pipe_t::observe_write_commit (bool more_)
{
#ifdef ZLINK_BUILD_TESTS
    const pipe_write_commit_test_hook_fn commit_hook =
      pipe_write_commit_test_hook.load (std::memory_order_acquire);
    if (commit_hook)
        commit_hook (this, more_,
                     pipe_write_commit_test_hook_userdata.load (std::memory_order_acquire));
#else
    LIBZLINK_UNUSED (more_);
#endif
}

zlink::pipe_message_admission_t zlink::pipe_t::admit_owner_message_start ()
{
    pipe_message_admission_t admission;
    if (!admit_write_unlocked (&admission))
        return admission;

    _out_owner_message_started = true;
    _out_owner_message_start_pending = true;
    return pipe_message_admission_ready;
}

bool zlink::pipe_t::write_owner_started_message (
  const msg_t *msg_, pipe_message_admission_t *admission_out_,
  pipe_write_mode_t write_mode_)
{
    if (unlikely (!admit_owner_started_write_unlocked (admission_out_)))
        return false;

    const bool more = (msg_->flags () & msg_t::more) != 0;
    if (!write_message_unlocked (msg_, write_mode_, admission_out_))
        return false;
    if (!more)
        flush_unlocked ();
    return true;
}

bool zlink::pipe_t::write_owner_started_message_observed (
  const msg_t *msg_, pipe_write_observer_fn observer_,
  void *observer_userdata_, pipe_message_admission_t *admission_out_,
  pipe_write_mode_t write_mode_)
{
    if (!observer_) {
        errno = EFAULT;
        return false;
    }
    if (!observer_ (this, observer_userdata_, pipe_write_observer_prepare, NULL)) {
        const int observer_errno = errno;
        if (admission_out_) {
            *admission_out_ = observer_errno == ENOBUFS
                                ? pipe_message_admission_request_full
                              : observer_errno == EAGAIN
                                ? pipe_message_admission_transport_wait
                              : observer_errno == EHOSTUNREACH
                                ? pipe_message_admission_inactive
                                : pipe_message_admission_invalid;
        }
        errno = observer_errno == ENOBUFS ? EAGAIN : observer_errno;
        return false;
    }
    if (!retain_lifetime_ref ()) {
        (void) observer_ (this, observer_userdata_, pipe_write_observer_finish, NULL);
        errno = EHOSTUNREACH;
        if (admission_out_)
            *admission_out_ = pipe_message_admission_inactive;
        return false;
    }

    bool written = false;
    bool committed = false;
    {
        written = admit_owner_started_write_unlocked (admission_out_);

        const bool more = (msg_->flags () & msg_t::more) != 0;
        if (written)
            written = write_message_unlocked (msg_, write_mode_,
                                               admission_out_);
        if (written) {
            committed = observer_ (this, observer_userdata_, pipe_write_observer_commit, NULL);
            zlink_assert (committed);
            if (committed && !more)
                flush_unlocked (observer_, observer_userdata_);
        }
    }

    (void) observer_ (this, observer_userdata_, pipe_write_observer_finish, NULL);
    release_lifetime_ref ();
    if (written && !committed) {
        terminate (false);
        errno = EPROTO;
        if (admission_out_)
            *admission_out_ = pipe_message_admission_invalid;
        return false;
    }
    return written;
}

bool zlink::pipe_t::remote_flow_blocks_next_message () const
{
    scoped_lock_t lock (_out_sync);
    return remote_flow_blocked_unlocked ();
}

void zlink::pipe_t::publish_credit_wait_unlocked ()
{
    uint64_t required = credit_wait_batched;
    if (_byte_credit_wait.record_bytes != 0
        && !record_credit_requirement_unlocked (
          _byte_credit_wait.record_bytes,
          _byte_credit_wait.allow_empty_pipe_exception, required))
        required = credit_wait_batched;
    _byte_credit_wait.required.store (required, std::memory_order_release);
    // Pair this store with the following peer-credit sample. The reader
    // publishes its credit before observing the waiter with a matching fence.
    std::atomic_thread_fence (std::memory_order_seq_cst);
}

namespace
{
std::atomic<uint64_t> next_record_credit_wait_owner_id (1);
thread_local zlink::pipe_record_credit_wait_owner_t *
  tls_record_credit_wait_owner = NULL;

uint64_t allocate_record_credit_wait_owner_id ()
{
    uint64_t id =
      next_record_credit_wait_owner_id.fetch_add (1, std::memory_order_relaxed);
    if (unlikely (id == 0))
        id = next_record_credit_wait_owner_id.fetch_add (
          1, std::memory_order_relaxed);
    return id;
}
}

zlink::pipe_record_credit_wait_scope_t::pipe_record_credit_wait_scope_t (
  pipe_record_credit_wait_owner_t *owner_) :
    _prev (tls_record_credit_wait_owner)
{
    tls_record_credit_wait_owner = owner_;
}

zlink::pipe_record_credit_wait_scope_t::~pipe_record_credit_wait_scope_t ()
{
    tls_record_credit_wait_owner = _prev;
}

zlink::pipe_record_credit_wait_owner_t *
zlink::pipe_record_credit_wait_scope_t::current ()
{
    return tls_record_credit_wait_owner;
}

void zlink::pipe_t::upsert_owner_credit_wait_unlocked (
  pipe_record_credit_wait_owner_t *owner_,
  uint64_t record_bytes_,
  bool allow_empty_pipe_exception_)
{
    if (!owner_ || record_bytes_ == 0)
        return;
    if (owner_->owner_id == 0)
        owner_->owner_id = allocate_record_credit_wait_owner_id ();
    owner_->registered = true;
    for (size_t i = 0; i != _byte_credit_wait.owner_waits.size (); ++i) {
        owned_byte_credit_wait_t &entry = _byte_credit_wait.owner_waits[i];
        if (entry.owner_id == owner_->owner_id) {
            entry.record_bytes = record_bytes_;
            entry.allow_empty_pipe_exception = allow_empty_pipe_exception_;
            return;
        }
    }
    owned_byte_credit_wait_t entry;
    entry.owner_id = owner_->owner_id;
    entry.record_bytes = record_bytes_;
    entry.allow_empty_pipe_exception = allow_empty_pipe_exception_;
    _byte_credit_wait.owner_waits.push_back (entry);
    _byte_credit_wait.owner_wait_count.store (
      _byte_credit_wait.owner_waits.size (), std::memory_order_release);
}

bool zlink::pipe_t::remove_owner_credit_wait_unlocked (uint64_t owner_id_)
{
    for (size_t i = 0; i != _byte_credit_wait.owner_waits.size (); ++i) {
        if (_byte_credit_wait.owner_waits[i].owner_id == owner_id_) {
            _byte_credit_wait.owner_waits.erase (
              _byte_credit_wait.owner_waits.begin () + i);
            _byte_credit_wait.owner_wait_count.store (
              _byte_credit_wait.owner_waits.size (), std::memory_order_release);
            return true;
        }
    }
    return false;
}

void zlink::pipe_t::recompute_effective_record_credit_wait_unlocked ()
{
    uint64_t best_bytes = 0;
    bool best_allow_empty = false;
    uint64_t best_required = 0;
    bool have_best = false;

    const auto consider = [&] (uint64_t bytes_, bool allow_empty_) {
        if (bytes_ == 0)
            return;
        uint64_t req = 0;
        const bool ok =
          record_credit_requirement_unlocked (bytes_, allow_empty_, req);
        const uint64_t cand_req = ok ? req : credit_wait_batched;
        if (!have_best) {
            have_best = true;
            best_bytes = bytes_;
            best_allow_empty = allow_empty_;
            best_required = cand_req;
            return;
        }
        if (best_required == credit_wait_batched && ok) {
            best_bytes = bytes_;
            best_allow_empty = allow_empty_;
            best_required = req;
        } else if (ok && best_required != credit_wait_batched
                   && (cand_req > best_required
                       || (cand_req == best_required && bytes_ > best_bytes))) {
            best_bytes = bytes_;
            best_allow_empty = allow_empty_;
            best_required = cand_req;
        }
    };

    consider (_byte_credit_wait.sticky_record_bytes,
              _byte_credit_wait.sticky_allow_empty_pipe_exception);
    for (size_t i = 0; i != _byte_credit_wait.owner_waits.size (); ++i) {
        const owned_byte_credit_wait_t &entry = _byte_credit_wait.owner_waits[i];
        consider (entry.record_bytes, entry.allow_empty_pipe_exception);
    }

    _byte_credit_wait.record_bytes = best_bytes;
    _byte_credit_wait.allow_empty_pipe_exception = best_allow_empty;
}

void zlink::pipe_t::clear_record_credit_wait_sources_unlocked ()
{
    _byte_credit_wait.record_bytes = 0;
    _byte_credit_wait.allow_empty_pipe_exception = false;
    _byte_credit_wait.sticky_record_bytes = 0;
    _byte_credit_wait.sticky_allow_empty_pipe_exception = false;
    if (!_byte_credit_wait.owner_waits.empty ()) {
        _byte_credit_wait.owner_waits.clear ();
        _byte_credit_wait.owner_wait_count.store (0, std::memory_order_release);
    }
}

void zlink::pipe_t::merge_sticky_credit_wait_unlocked (
  uint64_t record_bytes_, bool allow_empty_pipe_exception_)
{
    uint64_t cur_req = 0;
    uint64_t new_req = 0;
    const bool have_sticky = _byte_credit_wait.sticky_record_bytes != 0;
    const bool cur_ok =
      have_sticky
      && record_credit_requirement_unlocked (
        _byte_credit_wait.sticky_record_bytes,
        _byte_credit_wait.sticky_allow_empty_pipe_exception, cur_req);
    const bool new_ok = record_credit_requirement_unlocked (
      record_bytes_, allow_empty_pipe_exception_, new_req);
    if (!have_sticky || (!cur_ok && new_ok)
        || (cur_ok && new_ok
            && (new_req > cur_req
                || (new_req == cur_req
                    && record_bytes_
                         > _byte_credit_wait.sticky_record_bytes)))) {
        _byte_credit_wait.sticky_record_bytes = record_bytes_;
        _byte_credit_wait.sticky_allow_empty_pipe_exception =
          allow_empty_pipe_exception_;
    }
}

void zlink::pipe_t::record_blocked_credit_wait (
  uint64_t fallback_record_bytes_, bool allow_empty_pipe_exception_)
{
    pipe_record_credit_wait_owner_t *const owner =
      pipe_record_credit_wait_scope_t::current ();
    const uint64_t record_bytes =
      owner && owner->record_bytes != 0
        ? owner->record_bytes
        : fallback_record_bytes_;
    if (record_bytes == 0)
        return;
    scoped_lock_t lock (_out_sync);
    // Only record ownership or sticky size when a record credit wait is
    // already blocking this pipe; ordinary batched HWM waits stay unchanged.
    if (_state != active || _transport_pair_write_held
        || _out_active.load (std::memory_order_acquire)
        || _byte_credit_wait.record_bytes == 0)
        return;
    if (owner) {
        upsert_owner_credit_wait_unlocked (
          owner, record_bytes, allow_empty_pipe_exception_);
    } else {
        uint64_t required = 0;
        const bool ok = record_credit_requirement_unlocked (
          record_bytes, allow_empty_pipe_exception_, required);
        if (ok
            && (required == 0
                || _peers_bytes_read.load (std::memory_order_acquire)
                     >= required))
            return;
        merge_sticky_credit_wait_unlocked (
          record_bytes, allow_empty_pipe_exception_);
    }
    recompute_effective_record_credit_wait_unlocked ();
    publish_credit_wait_unlocked ();
}

void zlink::pipe_t::arm_hwm_credit_wait_unlocked (
  uint64_t record_bytes_, bool allow_empty_pipe_exception_)
{
    _out_active.store (false, std::memory_order_release);
    if (record_bytes_ != 0) {
        pipe_record_credit_wait_owner_t *const owner =
          pipe_record_credit_wait_scope_t::current ();
        if (owner) {
            const uint64_t owned_bytes =
              owner->record_bytes > record_bytes_
                ? owner->record_bytes
                : record_bytes_;
            upsert_owner_credit_wait_unlocked (
              owner, owned_bytes, allow_empty_pipe_exception_);
        } else {
            merge_sticky_credit_wait_unlocked (
              record_bytes_, allow_empty_pipe_exception_);
        }
    }
    recompute_effective_record_credit_wait_unlocked ();
    publish_credit_wait_unlocked ();
#ifdef ZLINK_BUILD_TESTS
    if (credit_wait_test_hook)
        credit_wait_test_hook (credit_wait_test_userdata);
#endif
}

bool zlink::pipe_t::wait_for_record_credit_unlocked (
  uint64_t record_bytes_, bool allow_empty_pipe_exception_)
{
    if (_bytes_written.load (std::memory_order_acquire)
        <= _peers_bytes_read.load (std::memory_order_acquire))
        return false;

#ifdef ZLINK_BUILD_TESTS
    if (before_credit_wait_test_hook)
        before_credit_wait_test_hook (before_credit_wait_test_userdata);
#endif
    arm_hwm_credit_wait_unlocked (record_bytes_, allow_empty_pipe_exception_);
    // Recheck planned_hwm after arming: if the target changed before the
    // seq_cst fence in arm_hwm_credit_wait_unlocked(), recompute and republish
    // required with a matching seq_cst fence before sampling peer credit.
    publish_credit_wait_unlocked ();
    refresh_peer_credit_snapshot_unlocked ();
    if (_byte_credit_wait.required.load (std::memory_order_relaxed)
        == credit_wait_batched) {
        // No amount of credit admits this frame. A reader that drained the
        // pipe before it could observe the wait has nothing left to read and
        // sends no wake, so keep the pipe writable for a later record.
        if (_bytes_written.load (std::memory_order_acquire)
            <= _peers_bytes_read.load (std::memory_order_acquire))
            clear_hwm_credit_wait_unlocked ();
        return false;
    }
    if (!credit_wait_ready_unlocked ())
        return false;

    clear_hwm_credit_wait_unlocked ();
    return true;
}

bool zlink::pipe_t::credit_wait_ready_unlocked () const
{
    const uint64_t required =
      _byte_credit_wait.required.load (std::memory_order_relaxed);
    if (required == credit_wait_none || required == credit_wait_batched)
        return check_hwm_unlocked ();
    return _peers_bytes_read.load (std::memory_order_acquire) >= required;
}

void zlink::pipe_t::discard_credit_wait_unlocked ()
{
    clear_record_credit_wait_sources_unlocked ();
    _byte_credit_wait.required.store (credit_wait_none,
                                      std::memory_order_release);
}

void zlink::pipe_t::clear_hwm_credit_wait_unlocked ()
{
    _out_active.store (true, std::memory_order_release);
    discard_credit_wait_unlocked ();
}

bool zlink::pipe_t::admit_owner_started_write_unlocked (
  pipe_message_admission_t *admission_out_)
{
    const bool reuse_start_admission = _out_owner_message_start_pending;
    _out_owner_message_start_pending = false;
    if (!reuse_start_admission)
        return admit_write_unlocked (admission_out_);

    //  PAUSE and HWM apply at the next message boundary, but termination and
    //  the initial transport-pair hold can still revoke an accepted start.
    if (_state != active) {
        if (admission_out_)
            *admission_out_ = pipe_message_admission_inactive;
        return false;
    }
    if (_transport_pair_write_held) {
        if (admission_out_)
            *admission_out_ = pipe_message_admission_transport_wait;
        return false;
    }
    return true;
}

zlink::pipe_message_admission_t zlink::pipe_t::check_write_admission ()
{
    pipe_message_admission_t admission = pipe_message_admission_invalid;
    (void) admit_write_unlocked (&admission);
    return admission;
}

uint64_t zlink::pipe_t::check_write_room ()
{
    if (check_write_admission () != pipe_message_admission_ready)
        return 0;
    const uint64_t hwm = _out_planned_hwm->load (std::memory_order_acquire);
    if (hwm == 0)
        return UINT64_MAX;
    const uint64_t written = _bytes_written.load (std::memory_order_acquire);
    const uint64_t read = _peers_bytes_read.load (std::memory_order_acquire);
    const uint64_t in_flight = written > read ? written - read : 0;
    return in_flight < hwm ? hwm - in_flight : 1;
}

bool zlink::pipe_t::take_hwm_credit_recovery ()
{
    scoped_lock_t lock (_out_sync);
    const bool recovery =
      _byte_credit_wait.required.load (std::memory_order_relaxed)
      != credit_wait_none;
    // A new refusal can arm another wait after the command activates the
    // pipe and before its callback runs. Only consume an active pipe's wait.
    if (recovery && _out_active.load (std::memory_order_acquire))
        discard_credit_wait_unlocked ();
    return recovery;
}

bool zlink::pipe_t::withdraw_record_credit_wait (uint64_t owner_id_)
{
    if (owner_id_ == 0
        || _byte_credit_wait.owner_wait_count.load (std::memory_order_acquire)
             == 0)
        return false;
    scoped_lock_t lock (_out_sync);
    if (!remove_owner_credit_wait_unlocked (owner_id_))
        return false;
    if (_state != active || _transport_pair_write_held
        || _out_active.load (std::memory_order_acquire))
        return false;
    recompute_effective_record_credit_wait_unlocked ();
    publish_credit_wait_unlocked ();
    refresh_peer_credit_snapshot_unlocked ();
    if (!credit_wait_ready_unlocked ())
        return false;
    clear_hwm_credit_wait_unlocked ();
    return !remote_flow_blocked_unlocked ();
}

bool zlink::pipe_t::take_request_correlation_recovery ()
{
    return _request_correlation_recovery.exchange (
      false, std::memory_order_acq_rel);
}

void zlink::pipe_t::hold_writes_until_transport_pair_ready ()
{
    scoped_lock_t lock (_out_sync);
    _transport_pair_write_held = true;
    _out_active.store (false, std::memory_order_release);
}

bool zlink::pipe_t::release_writes_for_transport_pair ()
{
    scoped_lock_t lock (_out_sync);
    if (!_transport_pair_write_held)
        return false;
    _transport_pair_write_held = false;
    // The routing-id preamble may still consume the cached credit. Reuse
    // normal admission's snapshot/waiter/recheck so either read order wakes
    // the writer when the empty pipe can admit its first complete message.
    if (_state != active || !hwm_credit_ready_unlocked (NULL))
        return false;
    _out_active.store (true, std::memory_order_release);
    //  This transition removes only the transport-wait cause. A remote PAUSE
    //  that is still in effect keeps the pipe unwritable.
    return !remote_flow_blocked_unlocked ();
}

bool zlink::pipe_t::transport_pair_writes_released () const
{
    scoped_lock_t lock (_out_sync);
    return !_transport_pair_write_held;
}

bool zlink::pipe_t::remote_flow_paused () const
{
    scoped_lock_t lock (_out_sync);
    return _remote_flow_paused;
}

#ifdef ZLINK_BUILD_TESTS
void zlink::pipe_t::test_flow_probe (bool *out_active_,
                                     bool *hwm_full_,
                                     bool *remote_paused_,
                                     bool *byte_credit_waiter_,
                                     uint64_t *in_flight_bytes_) const
{
    scoped_lock_t lock (_out_sync);
    if (out_active_)
        *out_active_ = _out_active.load (std::memory_order_acquire);
    //  Deliberately the cached peer credit, without refreshing it: a test has
    //  to be able to see that the writer still believes it is full.
    if (hwm_full_)
        *hwm_full_ = !check_hwm_unlocked ();
    if (remote_paused_)
        *remote_paused_ = _remote_flow_paused;
    if (byte_credit_waiter_)
        *byte_credit_waiter_ =
          _byte_credit_wait.required.load (std::memory_order_relaxed)
          != credit_wait_none;
    if (in_flight_bytes_) {
        const uint64_t bytes_written =
          _bytes_written.load (std::memory_order_acquire);
        const uint64_t peers_bytes_read =
          _peers_bytes_read.load (std::memory_order_acquire);
        *in_flight_bytes_ = bytes_written > peers_bytes_read
                              ? bytes_written - peers_bytes_read
                              : 0;
    }
}

#endif

#ifdef ZLINK_BUILD_TESTS
uint64_t zlink::pipe_t::test_frame_accounted_bytes (const msg_t *msg_)
{
    return frame_accounted_bytes (msg_);
}

uint64_t zlink::pipe_t::test_compute_lwm (uint64_t hwm_)
{
    return compute_physical_queue_lwm (hwm_);
}

uint64_t zlink::pipe_t::test_apply_lwm_hint (uint64_t hwm_, uint64_t lwm_,
                                             uint64_t lwm_hint_)
{
    return apply_physical_queue_lwm_hint (hwm_, lwm_, lwm_hint_);
}

#endif

bool zlink::pipe_t::take_flow_resume_recovery ()
{
    scoped_lock_t lock (_out_sync);
    const bool recovery =
      _waiting_for_flow_resume.load (std::memory_order_acquire);
    // A new PAUSE can race the socket callback after the prior RESUME released
    // _out_sync. Keep a marker armed for that newer pause instead of consuming
    // it as part of the older activation.
    if (recovery && !_remote_flow_paused)
        _waiting_for_flow_resume.store (false, std::memory_order_release);
    return recovery;
}

void zlink::pipe_t::process_flow_state (unsigned char state_, uint64_t epoch_)
{
    const unsigned char lane_count = get_transport_lane_count ();
    if (_transport_pair_id == 0 || _transport_pair_generation == 0
        || get_transport_connection_id () == 0 || !is_lifecycle_active ())
        return;

    // Count-2 inproc FLOWSTATE reaches the exact Completion endpoint as an
    // owner command. It must be mapped by the socket's ready pair table before
    // touching the Application pipe that owns send admission and accounting.
    if (_transport_lane == transport_lane_completion) {
        if (lane_count == 2u && _sink)
            _sink->flow_state_received (this, state_, epoch_);
        return;
    }

    // Network decode already maps count-2 control to Application, while
    // count-1 inproc delivers directly to Application. Both converge here.
    if (_transport_lane != transport_lane_application
        || (lane_count != 1u && lane_count != 2u))
        return;

    flow_state_transition_t transition = flow_state_no_transition;
    bool actual_writable = false;
    const bool notify =
      apply_remote_flow_state (state_, epoch_, &transition, &actual_writable);
    //  Observation never gates the send path: this call happens after the
    //  transition already committed, off the per-message write/read path, and
    //  only on an actual PAUSED<->RUNNING flip (never on a stale, duplicate,
    //  or same-state frame).
    if (transition != flow_state_no_transition)
        _sink->flow_state_applied (
          this, transition == flow_state_transition_paused, epoch_,
          actual_writable);
    if (notify)
        _sink->write_activated (this);
}

void zlink::pipe_t::process_peer_weight (uint32_t weight_,
                                         uint64_t connection_id_)
{
    scoped_lock_t generation_lock (_transport_lifetime->transport_sync);
    //  The command retains this exact endpoint until processing completes.
    //  Its immutable transport identity prevents a delayed command from an
    //  old generation (or a recycled connection) changing a replacement.
    if (weight_ > max_peer_weight
        || _transport_lane != transport_lane_application
        || (_transport_pair_id != 0 && connection_id_ == 0)
        || get_transport_connection_id () != connection_id_
        || !is_lifecycle_active ())
        return;

    // The exact pipe owns the latest value even before bind/xattach installs
    // its socket sink. A later scheduler attachment reads the same generation-
    // scoped record, so owner-command ordering cannot lose pre-admission state.
    _peer_weight.store (weight_, std::memory_order_release);
    _peer_weight_connection_id.store (connection_id_,
                                      std::memory_order_release);
    if (_sink)
        _sink->peer_weight_received (this, weight_);
}

bool zlink::pipe_t::apply_remote_flow_state (
  unsigned char state_, uint64_t epoch_,
  flow_state_transition_t *out_transition_, bool *out_actual_writable_)
{
    if (out_transition_)
        *out_transition_ = flow_state_no_transition;
    if (out_actual_writable_)
        *out_actual_writable_ = false;
    const bool paused = state_ != 0;
    bool notify = false;
    {
        scoped_lock_t lock (_out_sync);
        //  A replay whose epoch does not advance is stale. Without this an
        //  attach-time replay queued after a newer acceptance would reinstate
        //  the older state, and the socket record - which already holds the
        //  newer one - would deduplicate every correction away.
        //
        //  0 is the "never set" marker and is invalid at every receiving
        //  layer, this one included: treating it as a reset would let it
        //  override whatever ordering the pipe has already established.
        if (epoch_ == 0 || epoch_ <= _remote_flow_epoch)
            return false;
        _remote_flow_epoch = epoch_;
        if (_remote_flow_paused == paused)
            return false;
        _remote_flow_paused = paused;
        if (out_transition_)
            *out_transition_ = paused ? flow_state_transition_paused
                                       : flow_state_transition_resumed;
        //  Resuming removes only the remote-pause cause. Termination and the
        //  transport-pair hold keep their own state, so the send-ready edge is
        //  published only when every cause is clear.
        if (!paused && _state == active && !_transport_pair_write_held
            && _out_active.load (std::memory_order_acquire)) {
            // A send refused by PAUSE has not evaluated HWM. Give the
            // existing credit wait the first opportunity to own its wake.
            arm_hwm_credit_wait_unlocked ();
            if (check_hwm_with_peer_snapshot_unlocked ()) {
                _out_active.store (true, std::memory_order_release);
                notify = true;
            }
        }
        if (out_actual_writable_)
            *out_actual_writable_ = write_state_ready_unlocked (NULL);
    }
    return notify;
}

void zlink::pipe_t::set_remote_flow_pause_started_ms (uint64_t ms_)
{
    _remote_flow_pause_started_ms = ms_;
}

uint64_t zlink::pipe_t::remote_flow_pause_started_ms () const
{
    return _remote_flow_pause_started_ms;
}

bool zlink::pipe_t::write (
  const msg_t *msg_, pipe_message_admission_t *admission_out_,
  pipe_write_mode_t write_mode_)
{
    // Hot path: PAIR/DEALER steady-state send reaches this path for every
    // message. The socket lifecycle turn (or session I/O owner) is this
    // endpoint's sole C2 writer, so it needs no per-message mutex.
    pipe_message_admission_t local_admission = pipe_message_admission_invalid;
    if (unlikely (!admit_write_unlocked (&local_admission))) {
        if (admission_out_)
            *admission_out_ = local_admission;
        if (local_admission == pipe_message_admission_hwm_full)
            record_blocked_credit_wait (frame_accounted_bytes (msg_),
                                             true);
        return false;
    }

    return write_message_unlocked (msg_, write_mode_, admission_out_);
}

bool zlink::pipe_t::write_routing_id_and_flush (const msg_t *msg_)
{
    if (!msg_ || !msg_->is_routing_id ()) {
        errno = EINVAL;
        return false;
    }

    if (_state != active)
        return false;
    if (!write_message_unlocked (msg_, pipe_write_unchecked))
        return false;
    flush_unlocked ();
    return true;
}

bool zlink::pipe_t::write_transport_probe_and_flush (const msg_t *msg_)
{
    if (!msg_ || msg_->size () != 0 || (msg_->flags () & msg_t::more) != 0) {
        errno = EINVAL;
        return false;
    }

    // Application writes remain blocked until both transport lanes pass
    // admission. A ROUTER probe is queued early so a same-thread peer does not
    // need another API call to process the later lane-ready mailbox command.
    // The peer socket still withholds reads until its own pair is ready.
    if (!_transport_pair_write_held || _state != active)
        return false;
    if (!write_message_unlocked (msg_, pipe_write_unchecked))
        return false;
    flush_unlocked ();
    return true;
}

bool zlink::pipe_t::peer_control_slots_enabled_unlocked () const
{
    const unsigned char lane_count =
      _transport_lane_count.load (std::memory_order_acquire);
    if (_transport_pair_id == 0 || _transport_pair_generation == 0
        || !peer_uses_routed_protocol_unlocked ())
        return false;

    if (lane_count == 1u)
        return _transport_lane == transport_lane_application;
    if (lane_count == 2u)
        return _transport_lane == transport_lane_application
               || _transport_lane == transport_lane_completion;
    return false;
}

void zlink::pipe_t::discard_pending_peer_controls_unlocked ()
{
    _pending_peer_weight = pending_peer_weight_unset;
    _pending_peer_weight_sequence = 0;
    _pending_flow_state = flow_state::receive_flow_running;
    _pending_flow_state_epoch = 0;
    _pending_flow_state_sequence = 0;
    _pending_flow_state_valid = false;
    _pending_peer_control_sequence = 0;
}

uint64_t zlink::pipe_t::next_peer_control_sequence_unlocked ()
{
    if (_pending_peer_control_sequence != UINT64_MAX)
        return ++_pending_peer_control_sequence;

    // Only two slots survive. Rebase them without changing their relative
    // order, then assign the new update a strictly later sequence. This keeps
    // the long-lived socket correct even at the uint64 wrap boundary.
    const bool has_weight =
      _pending_peer_weight != pending_peer_weight_unset;
    const bool has_flow = _pending_flow_state_valid;
    if (has_weight && has_flow) {
        if (_pending_peer_weight_sequence < _pending_flow_state_sequence) {
            _pending_peer_weight_sequence = 1;
            _pending_flow_state_sequence = 2;
        } else {
            _pending_flow_state_sequence = 1;
            _pending_peer_weight_sequence = 2;
        }
        _pending_peer_control_sequence = 2;
    } else if (has_weight) {
        _pending_peer_weight_sequence = 1;
        _pending_peer_control_sequence = 1;
    } else if (has_flow) {
        _pending_flow_state_sequence = 1;
        _pending_peer_control_sequence = 1;
    } else {
        _pending_peer_control_sequence = 0;
    }
    return ++_pending_peer_control_sequence;
}

bool zlink::pipe_t::stage_peer_weight_control_unlocked (uint32_t weight_)
{
    if (weight_ > max_peer_weight)
        return false;
    _pending_peer_weight = weight_;
    _pending_peer_weight_sequence = next_peer_control_sequence_unlocked ();
    return true;
}

bool zlink::pipe_t::stage_flow_state_control_unlocked (
  unsigned char state_, uint64_t epoch_)
{
    if (!flow_state::state_valid (state_) || epoch_ == 0)
        return false;
    _pending_flow_state = state_;
    _pending_flow_state_epoch = epoch_;
    _pending_flow_state_sequence = next_peer_control_sequence_unlocked ();
    _pending_flow_state_valid = true;
    return true;
}

bool zlink::pipe_t::append_pending_peer_controls_unlocked ()
{
    if (!pending_peer_controls_unlocked ())
        return true;
    if (_out_incomplete_bytes != 0 || _out_incomplete_payload_bytes != 0)
        return false;
    if (_state != active || _transport_pair_write_held || !_out_pipe
        || !_session_pipe)
        return false;

    while (pending_peer_controls_unlocked ()) {
        const bool append_weight =
          _pending_peer_weight != pending_peer_weight_unset
          && (!_pending_flow_state_valid
              || _pending_peer_weight_sequence
                   < _pending_flow_state_sequence);

        msg_t command;
        const int init_rc = command.init ();
        errno_assert (init_rc == 0);
        int frame_rc = 0;
        if (append_weight) {
            frame_rc =
              zmp_peer_weight::init_command (&command, _pending_peer_weight);
        } else {
            flow_state::frame_t frame;
            frame.state = _pending_flow_state;
            frame.epoch = _pending_flow_state_epoch;
            frame_rc = flow_state::init_frame (&command, frame);
        }
        if (frame_rc != 0) {
            const int close_rc = command.close ();
            errno_assert (close_rc == 0);
            return false;
        }

        // Session pull drops a nonzero stamp from a retired transport
        // generation. A hiccup also discards both pending slots before binding
        // a replacement ypipe.
        command.set_transport_connection_id (get_transport_connection_id ());
        const uint64_t control_bytes = frame_accounted_bytes (&command);
        //  A peer-control frame is later dequeued and released through the
        //  same physical-queue registry path as data frames, so commit its
        //  charge here to keep committed accounting balanced. The completion
        //  lane that carries these controls has planned_hwm 0, so this commit
        //  does not impose a byte HWM on control frames. Application-lane pipes
        //  without registry accounting keep the plain write and no release.
        if (_registry_accounting) {
            get_ctx ()->_physical_queue_registry.commit_message (
              _out_physical_queue, 0, control_bytes,
              counted_pending_message_ref (command), false);
        }
        publish_outbound_frame_unlocked (command, false);
        const uint64_t bytes_written =
          _bytes_written.load (std::memory_order_acquire);
        const uint64_t msgs_written =
          _msgs_written.load (std::memory_order_acquire);
        const uint64_t new_bytes_written =
          control_bytes == UINT64_MAX
              || UINT64_MAX - bytes_written < control_bytes
            ? UINT64_MAX
            : bytes_written + control_bytes;
        const uint64_t new_msgs_written =
          msgs_written == UINT64_MAX ? UINT64_MAX : msgs_written + 1;
        publish_outbound_ledger_unlocked (new_msgs_written,
                                          new_bytes_written);
        // These controls can commit while a data record waits for credit.
        // Their charge becomes part of that record's admission condition.
        recheck_record_credit_wait_unlocked ();
        _out_complete_record_pending = true;
        const int reset_rc = command.init ();
        errno_assert (reset_rc == 0);

        if (append_weight) {
            _pending_peer_weight = pending_peer_weight_unset;
            _pending_peer_weight_sequence = 0;
        } else {
            _pending_flow_state = flow_state::receive_flow_running;
            _pending_flow_state_epoch = 0;
            _pending_flow_state_sequence = 0;
            _pending_flow_state_valid = false;
        }
    }
    _pending_peer_control_sequence = 0;
    return true;
}

bool zlink::pipe_t::dispatch_pending_inproc_controls_unlocked ()
{
    if (!pending_peer_controls_unlocked ())
        return true;
    if (_out_incomplete_bytes != 0 || _out_incomplete_payload_bytes != 0)
        return false;
    if (_state != active || _transport_pair_write_held || !_out_pipe
        || _session_pipe)
        return false;

    pipe_t *const peer = retain_peer_snapshot_unlocked ();
    if (!peer)
        return false;
    const uint64_t source_connection_id = get_transport_connection_id ();
    // Do not take the peer's outbound lock while holding ours. Pair identity
    // and connection id are immutable/atomic; the destination command checks
    // lifecycle on its owner thread before applying the control. The peer may
    // still have the command that carries the negotiated lane count ahead of
    // this control in the same mailbox.
    const bool exact_peer = peer->get_transport_lane () == _transport_lane
                            && peer->get_transport_pair_id ()
                                 == _transport_pair_id
                            && peer->get_transport_pair_generation ()
                                 == _transport_pair_generation
                            && peer->get_transport_connection_id ()
                                 == source_connection_id
                            && (_transport_pair_id == 0
                                || (source_connection_id != 0
                                    && _transport_pair_generation != 0));
    if (!exact_peer) {
        peer->release_lifetime_ref ();
        return false;
    }

    bool delivered = true;
    while (pending_peer_controls_unlocked ()) {
        const bool deliver_weight =
          _pending_peer_weight != pending_peer_weight_unset
          && (!_pending_flow_state_valid
              || _pending_peer_weight_sequence
                   < _pending_flow_state_sequence);
        if (deliver_weight) {
            // WEIGHT remains Application-only even though the common pending
            // control machinery also serves count-2 Completion FLOWSTATE.
            if (_transport_lane != transport_lane_application
                || peer->get_transport_lane ()
                     != transport_lane_application) {
                delivered = false;
                break;
            }
            delivered = send_peer_weight (
              peer, _pending_peer_weight, source_connection_id);
            if (!delivered)
                break;
            _pending_peer_weight = pending_peer_weight_unset;
            _pending_peer_weight_sequence = 0;
        } else {
            send_flow_state (peer, _pending_flow_state,
                             _pending_flow_state_epoch);
            _pending_flow_state = flow_state::receive_flow_running;
            _pending_flow_state_epoch = 0;
            _pending_flow_state_sequence = 0;
            _pending_flow_state_valid = false;
        }
    }
    if (!pending_peer_controls_unlocked ())
        _pending_peer_control_sequence = 0;
    peer->release_lifetime_ref ();
    return delivered && !pending_peer_controls_unlocked ();
}

bool zlink::pipe_t::flush_pending_peer_controls_unlocked ()
{
    if (!pending_peer_controls_unlocked ())
        return true;
    if (_out_incomplete_bytes != 0 || _out_incomplete_payload_bytes != 0
        || _state != active || _transport_pair_write_held || !_out_pipe)
        return false;
    flush_unlocked ();
    return !pending_peer_controls_unlocked ();
}

bool zlink::pipe_t::write_peer_weight_control_and_flush (uint32_t weight_,
                                                         bool defer_flush_)
{
    if (weight_ > max_peer_weight
        || _transport_lane != transport_lane_application
        || _registry_accounting || !peer_control_slots_enabled_unlocked ()) {
        errno = EINVAL;
        return false;
    }

    scoped_lock_t lock (_out_sync);
    if (_state != active || _transport_pair_write_held)
        return false;
    // A terminal wire record (or an inproc owner command) must not overtake an
    // Application multipart. Final commit or rollback publishes the latest
    // surviving controls at the next real boundary.
    if (defer_flush_ || _out_incomplete_bytes != 0
        || _out_incomplete_payload_bytes != 0)
        return stage_peer_weight_control_unlocked (weight_);
    if (!stage_peer_weight_control_unlocked (weight_))
        return false;
    return flush_pending_peer_controls_unlocked ();
}

bool zlink::pipe_t::write_flow_state_control_and_flush (
  unsigned char state_, uint64_t epoch_, bool defer_flush_)
{
    const unsigned char lane_count = get_transport_lane_count ();
    const bool topology_control_lane =
      (lane_count == 1u && _transport_lane == transport_lane_application)
      || (lane_count == 2u && _transport_lane == transport_lane_completion);
    if (!flow_state::state_valid (state_) || epoch_ == 0
        || !topology_control_lane || _transport_pair_id == 0
        || _transport_pair_generation == 0
        || !peer_control_slots_enabled_unlocked ()) {
        errno = EINVAL;
        return false;
    }

    scoped_lock_t lock (_out_sync);
    if (_state != active || _transport_pair_write_held)
        return false;
    if (defer_flush_ || _out_incomplete_bytes != 0
        || _out_incomplete_payload_bytes != 0)
        return stage_flow_state_control_unlocked (state_, epoch_);
    if (!stage_flow_state_control_unlocked (state_, epoch_))
        return false;
    return flush_pending_peer_controls_unlocked ();
}

bool zlink::pipe_t::flush_pending_peer_controls ()
{
    scoped_lock_t lock (_out_sync);
    if (!peer_control_slots_enabled_unlocked ()) {
        discard_pending_peer_controls_unlocked ();
        return false;
    }
    return flush_pending_peer_controls_unlocked ();
}

bool zlink::pipe_t::has_pending_peer_controls ()
{
    scoped_lock_t lock (_out_sync);
    return pending_peer_controls_unlocked ();
}

bool zlink::pipe_t::write_and_flush (
  const msg_t *msg_, pipe_message_admission_t *admission_out_,
  pipe_write_mode_t write_mode_)
{
    pipe_message_admission_t local_admission = pipe_message_admission_invalid;
    if (unlikely (!admit_write_unlocked (&local_admission))) {
        if (admission_out_)
            *admission_out_ = local_admission;
        if (local_admission == pipe_message_admission_hwm_full)
            record_blocked_credit_wait (frame_accounted_bytes (msg_),
                                             true);
        return false;
    }

    const bool more = (msg_->flags () & msg_t::more) != 0;
    if (!write_message_unlocked (msg_, write_mode_, admission_out_))
        return false;
    if (!more)
        flush_unlocked ();

    return true;
}

bool zlink::pipe_t::write_and_flush_if_transport_connection (
  const msg_t *msg_, uint64_t connection_id_,
  pipe_message_admission_t *admission_out_)
{
    if (unlikely (!_transport_lifetime || connection_id_ == 0
                  || _transport_lifetime->connection_id.load (
                       std::memory_order_acquire)
                       != connection_id_)) {
        if (admission_out_)
            *admission_out_ = pipe_message_admission_inactive;
        errno = EAGAIN;
        return false;
    }
    // Admission observes the C3 connection identity while the endpoint turn
    // owns the producer. A concurrent retirement may follow this check; every
    // reply part carries this identity and session pull drops the old record
    // rather than delivering it on a replacement transport.
    return write_and_flush (msg_, admission_out_);
}

static bool application_record_fits (uint64_t payload_bytes_,
                                     uint64_t record_bytes_,
                                     uint64_t max_message_bytes)
{
    const uint64_t record_payload_limit =
      max_message_bytes == 0 ? zlink::zmp_max_body_size : max_message_bytes;
    const uint64_t record_charge_limit =
      zlink::zmp_application_record_charge_limit (record_payload_limit);
    return (max_message_bytes == 0 || payload_bytes_ <= max_message_bytes)
           && record_bytes_ <= record_charge_limit;
}

bool zlink::pipe_t::try_write_complete_record_and_flush (
  const msg_t *parts_, size_t part_count_)
{
    if (!parts_ || part_count_ < 2)
        return false;

    if (unlikely (!write_state_ready_unlocked (NULL))
        || _registry_accounting || _conflate || !_out_pipe
        || _out_incomplete_bytes != 0
        || _out_incomplete_payload_bytes != 0
        || _out_owner_message_started
        || _out_owner_message_start_pending)
        return false;

    uint64_t record_bytes = 0;
    uint64_t payload_bytes = 0;
    for (size_t i = 0; i != part_count_; ++i) {
        const msg_t &part = parts_[i];
        const bool expected_more = i + 1 < part_count_;
        if (!part.check ()
            || ((part.flags () & msg_t::more) != 0) != expected_more
            || part.is_delimiter ()
            || part.is_routing_id () || part.is_credential ())
            return false;

        const uint64_t frame_bytes = frame_accounted_bytes (&part);
        if (frame_bytes == UINT64_MAX || UINT64_MAX - record_bytes < frame_bytes)
            return false;
        record_bytes += frame_bytes;
        // A frame charge includes its payload, so the check above also bounds
        // this sum.
        payload_bytes += static_cast<uint64_t> (part.size ());
    }

    if (!application_record_fits (
          payload_bytes, record_bytes,
          _max_message_bytes.load (std::memory_order_acquire)))
        return false;

    // This is the record's only admission decision. It deliberately excludes
    // the empty-pipe oversize exception: the generic path owns incremental HWM
    // refusal, waiter publication, and retry/rollback whenever the whole
    // record is not already admissible. A multipart record always samples the
    // reader's published credit, so pending snapshots of this pipe stay as
    // recent as its last record.
    refresh_peer_credit_snapshot_unlocked ();
    if (!can_commit_bytes_unlocked (record_bytes, payload_bytes, false))
        return false;

    write_admitted_record_unlocked (parts_, part_count_, record_bytes);
    flush_unlocked ();
    return true;
}

void zlink::pipe_t::write_admitted_record_unlocked (const msg_t *parts_,
                                                    size_t part_count_,
                                                    uint64_t record_bytes_)
{
    // The caller admitted the whole record in this owner turn. Nothing below
    // can refuse a part, so there is no prefix to roll back, and a later HWM
    // or maximum-size change applies from the next record.
    zlink_assert (_out_incomplete_bytes == 0 && part_count_ != 0);

    const size_t final_index = part_count_ - 1;
    for (size_t i = 0; i != final_index; ++i) {
        _out_pipe->write (parts_[i], true);
        observe_write_commit (true);
    }
    _out_pipe->write (parts_[final_index], false);
    commit_outbound_message_unlocked (_bytes_written.load (std::memory_order_acquire),
                                      record_bytes_, true);
    observe_write_commit (false);
}

bool zlink::pipe_t::write_no_recursive_hwm_check (
  const msg_t *msg_, pipe_message_admission_t *admission_out_)
{
    pipe_message_admission_t local_admission = pipe_message_admission_invalid;
    if (unlikely (!admit_write_unlocked (&local_admission))) {
        if (admission_out_)
            *admission_out_ = local_admission;
        if (local_admission == pipe_message_admission_hwm_full)
            record_blocked_credit_wait (frame_accounted_bytes (msg_),
                                             true);
        return false;
    }

    return write_message_unlocked (msg_, pipe_write_final, admission_out_);
}

bool zlink::pipe_t::write_admitted_publish_frame (const msg_t *msg_)
{
    if (unlikely (!write_state_ready_unlocked (NULL)))
        return false;
    if (!write_message_unlocked (msg_, pipe_write_unchecked))
        return false;
    if ((msg_->flags () & msg_t::more) == 0)
        flush_unlocked ();
    return true;
}

zlink::pipe_message_admission_t
zlink::pipe_t::check_admitted_publish_frame_size (const msg_t *msg_) const
{
    if (!msg_)
        return pipe_message_admission_invalid;
    const uint64_t frame_bytes = frame_accounted_bytes (msg_);
    const uint64_t payload_bytes = static_cast<uint64_t> (msg_->size ());
    const uint64_t max_message_bytes =
      _max_message_bytes.load (std::memory_order_acquire);
    if (frame_bytes == UINT64_MAX
        || UINT64_MAX - _out_incomplete_bytes < frame_bytes
        || UINT64_MAX - _out_incomplete_payload_bytes < payload_bytes
        || !application_record_fits (_out_incomplete_payload_bytes + payload_bytes,
                                     _out_incomplete_bytes + frame_bytes,
                                     max_message_bytes))
        return pipe_message_admission_too_large;
    return pipe_message_admission_ready;
}

bool zlink::pipe_t::write_single_message_and_flush_no_recursive_hwm_check (
  const msg_t *msg_, pipe_message_admission_t *admission_out_)
{
    pipe_message_admission_t local_admission = pipe_message_admission_invalid;
    if (unlikely (!write_state_ready_unlocked (&local_admission))) {
        if (admission_out_)
            *admission_out_ = local_admission;
        if (local_admission == pipe_message_admission_hwm_full)
            record_blocked_credit_wait (frame_accounted_bytes (msg_),
                                             true);
        return false;
    }
    const uint64_t max_message_bytes =
      _max_message_bytes.load (std::memory_order_acquire);
    const uint64_t hwm = _out_planned_hwm->load (std::memory_order_acquire);

    // The distributor, ROUTER, and STREAM direct-send paths own a complete
    // single application message. Keep that explicit contract out of the generic
    // multipart/registry state machine: it avoids provisional counter writes
    // and repeated policy branches for every subscriber while preserving the
    // same byte-HWM decision in the endpoint owner turn.
    const unsigned char msg_flags = msg_->flags ();
    if (likely (!_registry_accounting && !_conflate
                && (msg_flags & msg_t::more) == 0
                && !is_internal_unaccounted_frame (*msg_, msg_flags)
                && _out_incomplete_bytes == 0
                && _out_incomplete_payload_bytes == 0
                && !_out_owner_message_started
                && !_out_owner_message_start_pending)) {
        if (admission_out_)
            *admission_out_ = pipe_message_admission_invalid;
        const uint64_t payload_bytes = static_cast<uint64_t> (msg_->size ());
        const uint64_t frame_bytes = frame_accounted_bytes (msg_);
        if (unlikely (frame_bytes == UINT64_MAX
                      || !application_record_fits (
                        payload_bytes, frame_bytes, max_message_bytes))) {
            errno = EMSGSIZE;
            if (admission_out_)
                *admission_out_ = pipe_message_admission_too_large;
            return false;
        }

        if (unlikely (!can_commit_bytes_with_peer_snapshot_unlocked (
                        frame_bytes, payload_bytes, true))
            && !wait_for_record_credit_unlocked (frame_bytes, true)) {
            errno = EAGAIN;
            if (admission_out_)
                *admission_out_ = pipe_message_admission_hwm_full;
            return false;
        }

        _out_pipe->write (*msg_, false);
        const uint64_t bytes_written =
          _bytes_written.load (std::memory_order_acquire);
        const uint64_t peers_bytes_read =
          _peers_bytes_read.load (std::memory_order_acquire);
        const uint64_t in_flight =
          bytes_written > peers_bytes_read
            ? bytes_written - peers_bytes_read
            : 0;
        if (hwm > 0 && in_flight == 0 && frame_bytes > hwm) {
            record_oversize_message_admission (frame_bytes);
        }
        commit_outbound_message_unlocked (bytes_written, frame_bytes, true);
        if (admission_out_)
            *admission_out_ = pipe_message_admission_ready;
        flush_unlocked ();
        return true;
    }

    if (unlikely (!hwm_credit_ready_unlocked (admission_out_)))
        return false;

    if (!write_message_unlocked (msg_, pipe_write_final, admission_out_))
        return false;
    flush_unlocked ();
    return true;
}

bool zlink::pipe_t::write_message_observed (
  const msg_t *msg_, pipe_write_observer_fn observer_,
  void *observer_userdata_, pipe_message_admission_t *admission_out_,
  pipe_write_mode_t write_mode_)
{
    if (!observer_ || !msg_) {
        errno = EINVAL;
        if (admission_out_)
            *admission_out_ = pipe_message_admission_invalid;
        return false;
    }
    if (!observer_ (this, observer_userdata_, pipe_write_observer_prepare, NULL)) {
        const int observer_errno = errno;
        if (admission_out_) {
            *admission_out_ = observer_errno == ENOBUFS
                                ? pipe_message_admission_request_full
                              : observer_errno == EAGAIN
                                ? pipe_message_admission_transport_wait
                              : observer_errno == EHOSTUNREACH
                                ? pipe_message_admission_inactive
                                : pipe_message_admission_invalid;
        }
        errno = observer_errno == ENOBUFS ? EAGAIN : observer_errno;
        return false;
    }
    if (!retain_lifetime_ref ()) {
        (void) observer_ (this, observer_userdata_, pipe_write_observer_finish, NULL);
        errno = EHOSTUNREACH;
        if (admission_out_)
            *admission_out_ = pipe_message_admission_inactive;
        return false;
    }

    bool written = false;
    bool committed = false;
    {
        pipe_message_admission_t local_admission =
          pipe_message_admission_invalid;
        written = admit_write_unlocked (&local_admission);
        if (!written) {
            if (admission_out_)
                *admission_out_ = local_admission;
            if (local_admission == pipe_message_admission_hwm_full)
                record_blocked_credit_wait (frame_accounted_bytes (msg_),
                                                 true);
        }
        const bool more = (msg_->flags () & msg_t::more) != 0;
        if (written)
            written = write_message_unlocked (
              msg_, more ? write_mode_ : pipe_write_final, admission_out_);
        if (written) {
            committed = observer_ (this, observer_userdata_, pipe_write_observer_commit, NULL);
            zlink_assert (committed);
            if (committed && !more)
                flush_unlocked (observer_, observer_userdata_);
        }
    }

    (void) observer_ (this, observer_userdata_, pipe_write_observer_finish, NULL);
    release_lifetime_ref ();
    if (written && !committed) {
        terminate (false);
        errno = EPROTO;
        if (admission_out_)
            *admission_out_ = pipe_message_admission_invalid;
        return false;
    }
    return written;
}


uint64_t zlink::pipe_t::frame_accounted_bytes (const msg_t *msg_)
{
    const uint64_t metadata_bytes = static_cast<uint64_t> (sizeof (msg_t));
    if (msg_->is_delimiter ())
        return metadata_bytes;
    const uint64_t payload_bytes = static_cast<uint64_t> (msg_->size ());
    return UINT64_MAX - payload_bytes < metadata_bytes
             ? UINT64_MAX
             : payload_bytes + metadata_bytes;
}

uint64_t zlink::pipe_t::committed_frame_accounted_bytes_ref (
  const msg_t &msg_)
{
    return is_internal_unaccounted_frame (msg_) ? 0
                                                : frame_accounted_bytes (&msg_);
}

bool zlink::pipe_t::counted_pending_message_ref (const msg_t &msg_)
{
    return (msg_.flags () & msg_t::more) == 0 && !msg_.is_routing_id ()
           && !msg_.is_credential () && !msg_.is_delimiter ();
}

void zlink::pipe_t::publish_outbound_frame_unlocked (const msg_t &msg_,
                                                     bool more_)
{
    if (!_conflate) {
        _out_pipe->write (msg_, more_);
        return;
    }

    ypipe_replacement_accounting_t replaced;
    _out_pipe->write_with_replacement_accounting (
      msg_, more_, &pipe_t::committed_frame_accounted_bytes_ref,
      &pipe_t::counted_pending_message_ref, &replaced);
    if (replaced.bytes == 0 && replaced.complete_messages == 0)
        return;
    // Replacements retire only records still owned by the queue. Bytes
    // already read, other topics and a started record keep their charge.
    if (_registry_accounting && replaced.bytes > 0)
        get_ctx ()->_physical_queue_registry.release_committed_frame (
          _out_physical_queue, replaced.bytes, replaced.complete_messages);
    const uint64_t bytes_written =
      _bytes_written.load (std::memory_order_acquire);
    const uint64_t msgs_written =
      _msgs_written.load (std::memory_order_acquire);
    publish_outbound_ledger_unlocked (
      msgs_written - replaced.complete_messages,
      bytes_written - replaced.bytes);
}

void zlink::pipe_t::release_discarded_pipe_accounting (
  upipe_t *pipe_, const std::shared_ptr<physical_queue_record_t> &queue_)
{
    if (!pipe_)
        return;
    ypipe_replacement_accounting_t discarded;
    pipe_->discard_accounting (&pipe_t::committed_frame_accounted_bytes_ref,
                               &pipe_t::counted_pending_message_ref,
                               &discarded);
    if (discarded.bytes > 0 && _registry_accounting)
        get_ctx ()->_physical_queue_registry.release_committed_frame (
          queue_, discarded.bytes, discarded.complete_messages);
}

void zlink::pipe_t::set_max_message_bytes (uint64_t max_message_bytes_)
{
    // A completed transport handshake can update the socket-owned endpoint
    // after it is writable. A new record observes this publication with an
    // acquire load; an already-admitted complete record keeps its admission
    // snapshot through commit.
    _max_message_bytes.store (max_message_bytes_, std::memory_order_release);
}

bool zlink::pipe_t::write_message_unlocked (const msg_t *msg_,
                                            pipe_write_mode_t write_mode_,
                                            pipe_message_admission_t *admission_out_)
{
    if (admission_out_)
        *admission_out_ = pipe_message_admission_invalid;
    const unsigned char msg_flags = msg_->flags ();
    const bool more = (msg_flags & msg_t::more) != 0;
    const bool is_delimiter = msg_->is_delimiter ();
    if (unlikely (is_delimiter || is_internal_unaccounted_flags (msg_flags))) {
        publish_outbound_frame_unlocked (*msg_, more);
        if (!more && !is_delimiter)
            _out_complete_record_pending = true;
        if (admission_out_)
            *admission_out_ = pipe_message_admission_ready;
        observe_write_commit (more);
        return true;
    }
    const uint64_t max_message_bytes = _max_message_bytes.load (std::memory_order_acquire);
    const uint64_t hwm = _out_planned_hwm->load (std::memory_order_acquire);
    const uint64_t incomplete_before = _out_incomplete_bytes;
    const uint64_t payload_before = _out_incomplete_payload_bytes;
    const bool application_frame = (msg_flags & msg_t::command) == 0;
    if (!append_outbound_frame_bytes_unlocked (msg_)) {
        if (admission_out_)
            *admission_out_ = pipe_message_admission_too_large;
        return false;
    }
    const uint64_t frame_payload_bytes = static_cast<uint64_t> (msg_->size ());
    if (UINT64_MAX - _out_incomplete_payload_bytes < frame_payload_bytes) {
        _out_incomplete_bytes = incomplete_before;
        errno = EMSGSIZE;
        if (admission_out_)
            *admission_out_ = pipe_message_admission_too_large;
        return false;
    }
    _out_incomplete_payload_bytes += frame_payload_bytes;

    if (application_frame
        && !application_record_fits (_out_incomplete_payload_bytes,
                                     _out_incomplete_bytes, max_message_bytes)) {
        _out_incomplete_bytes = incomplete_before;
        _out_incomplete_payload_bytes = payload_before;
        errno = EMSGSIZE;
        if (admission_out_)
            *admission_out_ = pipe_message_admission_too_large;
        return false;
    }

    const bool commits_bytes = !more;
    const bool account_oversize =
      commits_bytes && !_transport_pair_write_held;
    if (more && incomplete_before == 0)
        refresh_peer_credit_snapshot_unlocked ();
    bool commit_credit_ready =
      write_mode_ == pipe_write_unchecked
      || (write_mode_ == pipe_write_final && !commits_bytes)
      || can_commit_bytes_with_peer_snapshot_unlocked (
        _out_incomplete_bytes, _out_incomplete_payload_bytes, false,
        &max_message_bytes);
    if (!commit_credit_ready) {
        // A record may exceed the HWM once every earlier record has left the
        // pipe, even if some were still queued at its first frame. All parts
        // of an owner-submitted record are present; incremental input can
        // extend the exception only to FINAL. Keep ordinary HWM admission
        // above independent of this exceptional policy.
        const bool allow_empty_pipe_exception =
          !more || write_mode_ == pipe_write_complete_record;
        commit_credit_ready =
          allow_empty_pipe_exception
          && can_commit_bytes_with_peer_snapshot_unlocked (
            _out_incomplete_bytes, _out_incomplete_payload_bytes, true,
            &max_message_bytes);
        if (!commit_credit_ready)
            commit_credit_ready = wait_for_record_credit_unlocked (
              _out_incomplete_bytes, allow_empty_pipe_exception);
        if (!commit_credit_ready) {
            _out_incomplete_bytes = incomplete_before;
            _out_incomplete_payload_bytes = payload_before;
            errno = EAGAIN;
            if (admission_out_)
                *admission_out_ = pipe_message_admission_hwm_full;
            return false;
        }
    }

    const uint64_t bytes_written =
      _bytes_written.load (std::memory_order_acquire);
    const uint64_t peers_bytes_read =
      _peers_bytes_read.load (std::memory_order_acquire);
    if (_registry_accounting) {
        const uint64_t frame_bytes = frame_accounted_bytes (msg_);
        if (more) {
            get_ctx ()->_physical_queue_registry.account_provisional_frame (
              _out_physical_queue, frame_bytes);
        } else {
            const uint64_t in_flight =
              bytes_written > peers_bytes_read
                ? bytes_written - peers_bytes_read
                : 0;
            const bool oversize_admission =
              account_oversize && hwm > 0 && in_flight == 0
              && (_out_incomplete_bytes > hwm
                  || UINT64_MAX - in_flight < _out_incomplete_bytes
                  || in_flight + _out_incomplete_bytes > hwm);
            get_ctx ()->_physical_queue_registry.commit_message (
              _out_physical_queue, incomplete_before, frame_bytes, true,
              oversize_admission);
        }
    }
    publish_outbound_frame_unlocked (*msg_, more);
    if (commits_bytes) {
        const uint64_t message_bytes = _out_incomplete_bytes;
        const uint64_t in_flight =
          bytes_written > peers_bytes_read
            ? bytes_written - peers_bytes_read
            : 0;
        if (account_oversize && hwm > 0 && in_flight == 0
            && (message_bytes > hwm
                || (UINT64_MAX - in_flight < message_bytes
                    || in_flight + message_bytes > hwm))) {
            record_oversize_message_admission (message_bytes);
        }
        _out_incomplete_bytes = 0;
        _out_incomplete_payload_bytes = 0;
        if (incomplete_before != 0)
            publish_outbound_provisional_unlocked ();
        // Publishing a conflated frame can lower the total read above.
        commit_outbound_message_unlocked (
          _bytes_written.load (std::memory_order_acquire), message_bytes, true);
        //  The message the owner started is now committed, so the next one
        //  faces the remote flow state again.
        _out_owner_message_started = false;
        _out_owner_message_start_pending = false;
    } else if (more) {
        publish_outbound_provisional_unlocked ();
    }
    if (admission_out_)
        *admission_out_ = pipe_message_admission_ready;
    observe_write_commit (more);
    return true;
}


void zlink::pipe_t::snapshot_outbound_queue_accounting (
  const pipe_t *reader_, uint64_t *provisional_out_,
  uint64_t *committed_out_) const
{
    if (provisional_out_)
        *provisional_out_ = 0;
    if (committed_out_)
        *committed_out_ = 0;

    uint64_t completed_read = 0;
    uint64_t partial_read = 0;
    if (reader_) {
        completed_read = reader_->_published_bytes_read.load (
          std::memory_order_acquire);
        partial_read = reader_->_published_incomplete_bytes_read.load (
          std::memory_order_acquire);
    }
    const uint64_t consumed =
      UINT64_MAX - completed_read < partial_read
        ? UINT64_MAX
        : completed_read + partial_read;

    // Committed outbound bytes are published once via _bytes_written. On
    // multipart commit, the writer clears _published_outbound_provisional_bytes
    // (release) BEFORE storing the new _bytes_written (release). Loading
    // _bytes_written (acquire) first guarantees that any reader observing the
    // committed record also observes the cleared provisional value, avoiding
    // double-counting the staged prefix.
    const uint64_t committed_written =
      _bytes_written.load (std::memory_order_acquire);
    const uint64_t published_provisional =
      _published_outbound_provisional_bytes.load (std::memory_order_acquire);
    const uint64_t published_total =
      UINT64_MAX - committed_written < published_provisional
        ? UINT64_MAX
        : committed_written + published_provisional;
    const uint64_t available =
      published_total > consumed ? published_total - consumed : 0;
    const uint64_t provisional = std::min (published_provisional, available);

    if (provisional_out_)
        *provisional_out_ = provisional;
    if (committed_out_)
        *committed_out_ = available - provisional;
}

void zlink::pipe_t::rollback_unlocked (bool publish_peer_control_)
{
    //  Remove incomplete message from the outbound pipe.
    msg_t msg;
    if (_out_pipe) {
        while (_out_pipe->unwrite (&msg)) {
            zlink_assert (msg.flags () & msg_t::more);
            const int rc = msg.close ();
            errno_assert (rc == 0);
        }
    }
    if (_out_incomplete_bytes > 0 && _registry_accounting)
        get_ctx ()->_physical_queue_registry.rollback_provisional (
          _out_physical_queue, _out_incomplete_bytes);
    _out_incomplete_bytes = 0;
    _out_incomplete_payload_bytes = 0;
    //  The owner's accepted-but-unwritten part is gone with the rest of the
    //  message, so the in-progress exception ends here.
    _out_owner_message_started = false;
    _out_owner_message_start_pending = false;
    publish_outbound_provisional_unlocked ();
    if (pending_peer_controls_unlocked ()
        && peer_control_slots_enabled_unlocked ()) {
        // A public Application rollback keeps the latest absolute controls
        // and publishes them at the now-clean message boundary.
        // Termination/disconnect rollbacks must not leak control into a
        // retiring generation; its normal reconnect/pair-ready resync owns
        // publication on the replacement transport.
        if (publish_peer_control_ && _state == active)
            (void) flush_pending_peer_controls_unlocked ();
        else
            discard_pending_peer_controls_unlocked ();
    }
}

void zlink::pipe_t::wake_peer_reader ()
{
    //  The peer does not exist anymore at this point.
    if (_state == term_ack_sent)
        return;
    // The reader parks after its reliable pipe goes inactive. A reader
    // already activated by a reliable flush can ignore the duplicate wake.
    pipe_t *const peer = get_peer ();
    if (peer)
        send_activate_read (peer);
}

void zlink::pipe_t::flush_unlocked (pipe_write_observer_fn observer_, void *observer_userdata_)
{
    //  The peer does not exist anymore at this point.
    if (_state == term_ack_sent)
        return;

    // Check the concrete slots first. Ordinary PAIR/PUB/SUB/XPUB/XSUB/STREAM
    // sends never populate them, so their hot flush path does not even load
    // pair/type policy state. Only a validated D/R control writer can make the
    // slower topology check reachable.
    const bool publish_pending_controls =
      unlikely (pending_peer_controls_unlocked ())
      && peer_control_slots_enabled_unlocked ()
      && _out_incomplete_bytes == 0 && _out_incomplete_payload_bytes == 0;
    // Network controls are records in the same physical FIFO, so append them
    // before publishing the boundary. Inproc controls are owner commands;
    // publish preceding Application bytes first, then enqueue the commands on
    // the peer owner mailbox in the same surviving-slot order.
    if (publish_pending_controls && _session_pipe)
        (void) append_pending_peer_controls_unlocked ();
    const bool completed_record = _out_complete_record_pending;
    _out_complete_record_pending = false;
    const bool sleeping = _out_pipe && !_out_pipe->flush ();
    const bool reclassify_candidate =
      !sleeping && completed_record
      && peer_uses_routed_protocol_unlocked ()
      && _transport_pair_id != 0
      && _transport_lane == transport_lane_application
      && _transport_lane_count.load (std::memory_order_acquire) == 1u
      && (!_session_pipe || _session_io_writer);
    pipe_t *const peer =
      sleeping || reclassify_candidate ? get_peer () : NULL;
    bool explicit_reclassify = false;
    if (reclassify_candidate && peer
        && peer->_head_reclassify_wake.load (std::memory_order_acquire)
             == head_reclassify_armed) {
        unsigned char expected = head_reclassify_armed;
        explicit_reclassify =
          peer->_head_reclassify_wake.compare_exchange_strong (
            expected, head_reclassify_queued, std::memory_order_acq_rel,
            std::memory_order_acquire);
    }
    if (sleeping || explicit_reclassify) {
        if (!observer_)
            send_activate_read (peer);
        else {
            // The request observer keeps the prepared command until the
            // public send scope releases its socket turn.
            command_t cmd = {};
            cmd.type = command_t::activate_read;
            // A second flush in the same submit scope finds the observer slot
            // taken; that wake goes out now so no reader is left sleeping.
            if (prepare_pipe_command (peer, cmd)
                && !observer_ (this, observer_userdata_, pipe_write_observer_defer_command, &cmd))
                send_prepared_command (cmd);
        }
    }
    if (publish_pending_controls && !_session_pipe)
        (void) dispatch_pending_inproc_controls_unlocked ();
}

void zlink::pipe_t::publish_outbound_provisional_unlocked ()
{
    _published_outbound_provisional_bytes.store (
      _out_incomplete_bytes, std::memory_order_release);
#ifdef ZLINK_BUILD_TESTS
    _test_outbound_provisional_publish_count.fetch_add (
      1, std::memory_order_release);
#endif
}
