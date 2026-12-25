/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include "core/mailbox.hpp"
#include "core/poller_test_hook.hpp"
#include "utils/err.hpp"
#include "core/signaler.hpp"
#include "utils/clock.hpp"
#include "utils/inproc_term_diag.hpp"

#include <boost/asio.hpp>
#include <algorithm>
#include <new>

namespace
{
const uint32_t poller_notification_primary = UINT32_C (1) << 31;
const uint32_t poller_notification_count =
  poller_notification_primary - UINT32_C (1);

#ifdef ZLINK_BUILD_TESTS
std::atomic<bool> fail_next_mailbox_asio_post (false);

void throw_mailbox_asio_post_failure ()
{
    throw std::bad_alloc ();
}
#endif
}

zlink::mailbox_t::mailbox_t () :
#ifdef ZLINK_HAVE_WINDOWS
    _signaler (false, true)
#else
    _signaler (true)
#endif
{
    const bool ok = _cpipe.check_read ();
    zlink_assert (!ok);
    _active = false;
    _io_context = NULL;
    _handler = NULL;
    _handler_arg = NULL;
    _pre_post = NULL;
    _scheduled.store (false, std::memory_order_release);
    _command_pending_hint.store (false, std::memory_order_release);
    _command_wait_epoch = 0;
    _command_waiters = 0;
    _command_wait_observers = 0;
    _command_wait_signal_pending = false;
    _signaler_count.store (0, std::memory_order_release);
    _primary_signaler_required.store (false, std::memory_order_release);
    _poller_notifications.store (0, std::memory_order_release);
#ifdef ZLINK_BUILD_TESTS
    _test_wait_for_command_signal_count.store (0, std::memory_order_release);
#endif
    _diag_enqueued.store (0, std::memory_order_release);
    _diag_dequeued.store (0, std::memory_order_release);
    _diag_term_enq.store (0, std::memory_order_release);
    _diag_term_deq.store (0, std::memory_order_release);
    _diag_ack_enq.store (0, std::memory_order_release);
    _diag_ack_deq.store (0, std::memory_order_release);
    _diag_last_send_cmd.store (-1, std::memory_order_release);
    _diag_last_recv_cmd.store (-1, std::memory_order_release);
    _diag_last_flush_ok.store (-1, std::memory_order_release);
    _diag_last_cpipe_data.store (-1, std::memory_order_release);
}

zlink::mailbox_t::~mailbox_t ()
{
    //  Commands remaining in the cpipe are owned by the surrounding shutdown
    //  graph; mailbox teardown only waits for concurrent senders to leave.

    // Work around problem that other threads might still be in our
    // send() method, by waiting on the mutex before disappearing.
    _sync.lock ();
    _sync.unlock ();
}

zlink::fd_t zlink::mailbox_t::get_fd () const
{
    _primary_signaler_required.store (true, std::memory_order_release);
    //  Orders _primary_signaler_required publication before a descriptor
    //  poller's readiness check, pairing with the seq_cst fence in
    //  signal_pollers().
    std::atomic_thread_fence (std::memory_order_seq_cst);
    return _signaler.get_fd ();
}

void zlink::mailbox_t::send (const command_t &cmd_) noexcept
{
    scoped_lock_t lock (_sync);
    _cpipe.write (cmd_, false);
    const bool ok = _cpipe.flush ();
    if (inproc_term_diag::enabled ()) {
        _diag_enqueued.fetch_add (1, std::memory_order_relaxed);
        _diag_last_send_cmd.store (static_cast<int> (cmd_.type),
                                   std::memory_order_relaxed);
        _diag_last_flush_ok.store (ok ? 1 : 0, std::memory_order_relaxed);
        if (cmd_.type == command_t::pipe_term)
            _diag_term_enq.fetch_add (1, std::memory_order_relaxed);
        else if (cmd_.type == command_t::pipe_term_ack)
            _diag_ack_enq.fetch_add (1, std::memory_order_relaxed);
    }
#if defined ZLINK_BUILD_TESTS && defined ZLINK_HAVE_EVENTFD
    test_poller_phase (poller_test_phase_t::mailbox_flushed, _signaler.get_fd ());
#endif
    //  A command can join an already-active receiver without producing a
    //  primary signal. Dekker pair with begin_command_wait_observation() under
    //  C++17 [atomics.fences]:
    //  - Sender: _cpipe.flush() (acq_rel CAS) -> fence(seq_cst) -> load
    //    _command_wait_observers.
    //  - Observer: fetch_add(_command_wait_observers, seq_cst) ->
    //    fence(seq_cst) -> load _command_wait_epoch -> drain _cpipe.
    //  In the single total order S of seq_cst operations, either this fence
    //  precedes the observer's fence (so the observer's drain sees this
    //  command) or the observer's fence precedes this fence (so this load sees
    //  observers != 0 and increments _command_wait_epoch).
    std::atomic_thread_fence (std::memory_order_seq_cst);
    const uint32_t waiters =
      _command_waiters.load (std::memory_order_relaxed);
    if (_command_wait_observers.load (std::memory_order_seq_cst) != 0
        || waiters != 0) {
        _command_wait_epoch.fetch_add (1, std::memory_order_seq_cst);
        if (waiters != 0)
            _command_wait_cv.broadcast ();
    }
    if (!ok) {
        //  Publish the command before its wakeup. Commands appended while the
        //  receiver is active are consumed by that drain and need no hint.
        _command_pending_hint.store (true, std::memory_order_release);
        signal_registered_pollers_unlocked ();
        //  An installed executor is already woken by the asio post below. Its
        //  private primary eventfd has no waiter, so writing it only makes the
        //  same owner read the redundant wake while draining this command.
        //  Descriptor-based pollers still receive the primary edge exactly as
        //  before, and mailboxes without an executor retain their blocking
        //  receiver signal.
        const bool async_delivery = _io_context && _handler;
        if (_primary_signaler_required.load (std::memory_order_acquire)
            || (_signalers.empty () && !async_delivery))
            _signaler.send ();
        //  Scheduling shares the command publication lock so a handler cannot
        //  race the transition from an empty queue to pending work.
        schedule_if_needed_unlocked ();
    }
}

bool zlink::mailbox_t::take_command_pending_hint ()
{
    if (!_command_pending_hint.load (std::memory_order_acquire))
        return false;
    return _command_pending_hint.exchange (false, std::memory_order_acq_rel);
}

void zlink::mailbox_t::wake_command_waiters_for_receive_progress ()
{
    //  The publisher advanced the receive epoch (seq_cst) before this load;
    //  a waiter registers under _sync (seq_cst) before re-reading the epoch,
    //  so either this sees the waiter or the waiter sees the new epoch.
    if (_command_waiters.load (std::memory_order_seq_cst) == 0)
        return;
    _sync.lock ();
    if (_command_waiters != 0)
        _command_wait_cv.broadcast ();
    _sync.unlock ();
}

void zlink::mailbox_t::signal ()
{
    _sync.lock ();
    std::atomic_thread_fence (std::memory_order_seq_cst);
    const uint32_t observers =
      _command_wait_observers.load (std::memory_order_seq_cst);
    const uint32_t waiters =
      _command_waiters.load (std::memory_order_relaxed);
    if (observers != 0 || waiters != 0)
        _command_wait_epoch.fetch_add (1, std::memory_order_seq_cst);
    if (waiters != 0) {
        _command_wait_cv.broadcast ();
    } else if (observers == 0) {
        //  signal() also transfers command ownership without enqueueing a
        //  command. Preserve one such edge across waiter registration.
        _command_wait_signal_pending = true;
    }
    signal_registered_pollers_unlocked ();
    if (_signalers.empty () || _primary_signaler_required.load (std::memory_order_acquire))
        _signaler.send ();
    _sync.unlock ();
}

int zlink::mailbox_t::recv (command_t *cmd_, int timeout_)
{
    return recv (cmd_, timeout_, true);
}

int zlink::mailbox_t::recv (command_t *cmd_, int timeout_,
                            bool consume_primary_signaler_)
{
    //  Consult the command pipe first. A public socket poller may have
    //  consumed its descriptor before the command owner arrived.
    (void) activate_if_command_pending (consume_primary_signaler_);

    if (!_active) {
        if (!consume_primary_signaler_) {
            //  A socket command owner must leave the primary poller's edge
            //  intact. Its command-pipe check is nonblocking.
            zlink_assert (timeout_ == 0);
            errno = EAGAIN;
            return -1;
        }
        signaler_t *shared_signaler = NULL;
        _sync.lock ();
        if (!_signalers.empty ()
            && !_primary_signaler_required.load (std::memory_order_acquire))
            shared_signaler = _signalers.front ();
        _sync.unlock ();

        if (shared_signaler) {
            const bool has_shared_command = _cpipe.check_read ();
            if (!has_shared_command) {
                if (timeout_ == 0) {
                    errno = EAGAIN;
                    return -1;
                }
                const int rc = shared_signaler->wait (timeout_);
                if (rc == -1) {
                    errno_assert (errno == EAGAIN || errno == EINTR);
                    return -1;
                }
                if (!_cpipe.check_read ()) {
                    errno = EAGAIN;
                    return -1;
                }
            }
        } else if (timeout_ == 0) {
            // Avoid poll syscall on non-blocking checks.
            const int rc = _signaler.recv_failable ();
            if (rc == -1) {
                errno_assert (errno == EAGAIN);
                return -1;
            }
        } else {
            const int rc = _signaler.wait (timeout_);
            if (rc == -1) {
                errno_assert (errno == EAGAIN || errno == EINTR);
                return -1;
            }
            const int recv_rc = _signaler.recv_failable ();
            if (recv_rc == -1) {
                errno_assert (errno == EAGAIN);
                return -1;
            }
        }
        _active = true;
    }

    const bool has_command = _cpipe.read (cmd_);
    if (has_command) {
        if (inproc_term_diag::enabled ()) {
            _diag_dequeued.fetch_add (1, std::memory_order_relaxed);
            _diag_last_recv_cmd.store (static_cast<int> (cmd_->type),
                                       std::memory_order_relaxed);
            if (cmd_->type == command_t::pipe_term)
                _diag_term_deq.fetch_add (1, std::memory_order_relaxed);
            else if (cmd_->type == command_t::pipe_term_ack)
                _diag_ack_deq.fetch_add (1, std::memory_order_relaxed);
        }
        return 0;
    }

    _active = false;
    errno = EAGAIN;
    return -1;
}

bool zlink::mailbox_t::activate_if_command_pending (
  bool consume_primary_signaler_)
{
    if (!_active && _cpipe.check_read ()) {
        //  The command pipe is authoritative when a public poller consumed
        //  the shared descriptor edge before the command owner arrived. A
        //  scheduled executor with no descriptor consumer was woken by its
        //  asio post, so there is no redundant primary signal to consume.
        if (consume_primary_signaler_
            && !(_scheduled.load (std::memory_order_acquire)
                 && !_primary_signaler_required.load (
                   std::memory_order_acquire)))
            (void) _signaler.recv_failable ();
        _active = true;
    }
    return _active;
}

uint64_t zlink::mailbox_t::begin_command_wait_observation ()
{
    //  Dekker pair with send()/signal() under C++17 [atomics.fences]:
    //  - Sender: publish command/state -> fence(seq_cst) -> load
    //    _command_wait_observers.
    //  - Observer: fetch_add(_command_wait_observers, seq_cst) ->
    //    fence(seq_cst) -> load _command_wait_epoch -> drain _cpipe
    //    (ypipe_t::check_read uses acq_rel CAS, not seq_cst).
    //  Without this seq_cst fence, the observer's later non-seq_cst drain load
    //  is not ordered after the sender's fence in S (e.g. ARM64 LDAPR), which
    //  would let send() observe observers == 0 while the observer's drain
    //  misses the published command and parks.
    _command_wait_observers.fetch_add (1, std::memory_order_seq_cst);
    std::atomic_thread_fence (std::memory_order_seq_cst);
    return _command_wait_epoch.load (std::memory_order_seq_cst);
}

void zlink::mailbox_t::end_command_wait_observation ()
{
    const uint32_t prior =
      _command_wait_observers.fetch_sub (1, std::memory_order_seq_cst);
    zlink_assert (prior != 0);
}

int zlink::mailbox_t::wait_for_command_signal (int timeout_,
                                               const uint64_t *observed_epoch_,
                                               const std::atomic<uint64_t> *progress_epoch_,
                                               uint64_t observed_progress_epoch_)
{
#ifdef ZLINK_BUILD_TESTS
    _test_wait_for_command_signal_count.fetch_add (1, std::memory_order_release);
#endif
    clock_t clock;
    const uint64_t deadline =
      timeout_ > 0 ? clock.now_ms () + static_cast<uint64_t> (timeout_) : 0;

    _sync.lock ();

    //  send() publishes this hint under the same mutex before deciding
    //  whether a registered waiter needs a CV wake. This closes the enqueue
    //  versus waiter-registration race without adding work to active sends.
    const uint64_t observed_epoch =
      observed_epoch_ ? *observed_epoch_
                      : _command_wait_epoch.load (std::memory_order_acquire);
    const auto progress_observed = [&] {
        return _command_wait_epoch.load (std::memory_order_acquire) != observed_epoch
               || _command_pending_hint.load (std::memory_order_acquire)
               || _command_wait_signal_pending
               || (progress_epoch_
                   && progress_epoch_->load (std::memory_order_seq_cst)
                        != observed_progress_epoch_);
    };
    if (progress_observed ()) {
        _command_wait_signal_pending = false;
        _sync.unlock ();
        return 0;
    }
    if (timeout_ == 0) {
        _sync.unlock ();
        errno = EAGAIN;
        return -1;
    }

    ++_command_waiters;
    int rc = 0;
    while (!progress_observed ()) {
        int wait_timeout = timeout_;
        if (timeout_ > 0) {
            const uint64_t now = clock.now_ms ();
            if (now >= deadline) {
                errno = EAGAIN;
                rc = -1;
                break;
            }
            wait_timeout = static_cast<int> (deadline - now);
        }
        rc = _command_wait_cv.wait (&_sync, wait_timeout);
        if (rc != 0)
            break;
    }
    --_command_waiters;
    if (rc == 0)
        _command_wait_signal_pending = false;
    _sync.unlock ();

    return rc;
}

#ifdef ZLINK_BUILD_TESTS
uint32_t zlink::mailbox_t::test_command_waiter_count ()
{
    _sync.lock ();
    const uint32_t waiters = _command_waiters;
    _sync.unlock ();
    return waiters;
}

void zlink::mailbox_t::test_fail_next_asio_post ()
{
    fail_next_mailbox_asio_post.store (true, std::memory_order_release);
}
#endif

void zlink::mailbox_t::drain_primary_signaler ()
{
    while (_signaler.recv_failable () == 0) {
    }
    errno_assert (errno == EAGAIN);
}

bool zlink::mailbox_t::valid () const
{
    return _signaler.valid ();
}

void zlink::mailbox_t::set_io_context (boost::asio::io_context *io_context_,
                                       mailbox_handler_t handler_,
                                       void *handler_arg_,
                                       mailbox_pre_post_t pre_post_)
{
    _sync.lock ();
    _io_context = io_context_;
    _handler = handler_;
    _handler_arg = handler_arg_;
    _pre_post = pre_post_;
    const bool sched = _scheduled.load (std::memory_order_relaxed);
    _sync.unlock ();
    if (inproc_term_diag::enabled ())
        inproc_term_diag::trace_mailbox (
          this, "mb_set_ioc", io_context_ != NULL ? 1 : 0,
          handler_ != NULL ? 1 : 0, sched ? 1 : 0);
}

void zlink::mailbox_t::schedule_if_needed () noexcept
{
    scoped_lock_t lock (_sync);
    schedule_if_needed_unlocked ();
}

void zlink::mailbox_t::schedule_if_needed_unlocked () noexcept
{
    if (!_io_context || !_handler)
        return;

    const bool was_scheduled = _scheduled.exchange (true, std::memory_order_acquire);
    if (inproc_term_diag::enabled ())
        inproc_term_diag::trace_mailbox (
          this, "mb_schedule", _io_context != NULL ? 1 : 0,
          _handler != NULL ? 1 : 0, was_scheduled ? 1 : 0);
    if (!was_scheduled) {
        boost::asio::io_context *io_context = _io_context;
        const mailbox_handler_t handler = _handler;
        void *const handler_arg = _handler_arg;
        const mailbox_pre_post_t pre_post = _pre_post;
        if (pre_post)
            pre_post (handler_arg);
        // A scheduled callback owns the pre-post lifetime pin. The queue
        // allocation path is already fail-stop (alloc_assert), and send() has
        // no failure return. Keep the same rule for ASIO handler allocation:
        // noexcept invokes std::terminate if post throws, so callers never
        // resume with a scheduled reservation or pin lacking a callback owner.
#ifdef ZLINK_BUILD_TESTS
        if (fail_next_mailbox_asio_post.exchange (false,
                                                  std::memory_order_acq_rel))
            throw_mailbox_asio_post_failure ();
#endif
        boost::asio::post (*io_context, [handler, handler_arg] () { handler (handler_arg); });
    }
}

bool zlink::mailbox_t::reschedule_if_needed ()
{
    _sync.lock ();
    _scheduled.store (false, std::memory_order_release);
    const bool has_data = _cpipe.check_read ();
    const bool had_io_ctx = _io_context != NULL;
    if (inproc_term_diag::enabled ())
        _diag_last_cpipe_data.store (has_data ? 1 : 0,
                                     std::memory_order_relaxed);
    if (!has_data) {
        _sync.unlock ();
        if (inproc_term_diag::enabled ())
            inproc_term_diag::trace_mailbox (this, "mb_reschedule", 0,
                                             had_io_ctx ? 1 : 0, 0);
        return false;
    }
    _scheduled.store (true, std::memory_order_release);
    _sync.unlock ();
    if (inproc_term_diag::enabled ())
        inproc_term_diag::trace_mailbox (this, "mb_reschedule", 1,
                                         had_io_ctx ? 1 : 0, 1);
    return true;
}

bool zlink::mailbox_t::detach_io_context (bool only_if_empty_)
{
    _sync.lock ();
    const bool has_data = _cpipe.check_read ();
    if (inproc_term_diag::enabled ())
        _diag_last_cpipe_data.store (has_data ? 1 : 0,
                                     std::memory_order_relaxed);
    if (only_if_empty_ && has_data) {
        _scheduled.store (true, std::memory_order_release);
        _sync.unlock ();
        if (inproc_term_diag::enabled ())
            inproc_term_diag::trace_mailbox (this, "mb_detach_ioc", 1, 1, 0);
        return false;
    }
    _scheduled.store (false, std::memory_order_release);
    if (has_data)
        _command_pending_hint.store (true, std::memory_order_release);
    _io_context = NULL;
    _handler = NULL;
    _handler_arg = NULL;
    _pre_post = NULL;
    _sync.unlock ();
    if (inproc_term_diag::enabled ())
        inproc_term_diag::trace_mailbox (this, "mb_detach_ioc",
                                         only_if_empty_ ? 1 : 0,
                                         has_data ? 1 : 0, 1);
    // Enqueues under the former executor could omit the primary wake. Publish
    // the transfer even when that executor consumed the preceding edge.
    signal ();
    return true;
}

int zlink::mailbox_t::add_signaler (signaler_t *signaler_)
{
    _sync.lock ();
    try {
        _signalers.push_back (signaler_);
        _signaler_count.store (static_cast<uint32_t> (_signalers.size ()),
                               std::memory_order_release);
    }
    catch (const std::bad_alloc &) {
        _sync.unlock ();
        errno = ENOMEM;
        return -1;
    }
    _sync.unlock ();
    //  Orders _signaler_count publication before the poller's subsequent
    //  readiness check in socket_base_t::get_events_internal(), pairing with
    //  the seq_cst fence in signal_pollers().
    std::atomic_thread_fence (std::memory_order_seq_cst);
    return 0;
}

void zlink::mailbox_t::remove_signaler (signaler_t *signaler_)
{
    _sync.lock ();
    const std::vector<signaler_t *>::iterator end = _signalers.end ();
    const std::vector<signaler_t *>::iterator it = std::find (_signalers.begin (), end, signaler_);
    if (it != end) {
        _signalers.erase (it);
        _signaler_count.store (static_cast<uint32_t> (_signalers.size ()),
                               std::memory_order_release);
    }
    _sync.unlock ();
}

bool zlink::mailbox_t::acquire_poller_notification ()
{
    //  Publish primary use before adding the registration. A concurrent sender
    //  then always leaves an edge for the first descriptor-based poller.
    _primary_signaler_required.store (true, std::memory_order_release);
    uint32_t observed =
      _poller_notifications.load (std::memory_order_acquire);
    while (true) {
        const uint32_t count = observed & poller_notification_count;
        zlink_assert (count != poller_notification_count);
        const bool primary = count == 0;
        const uint32_t desired =
          (count + 1)
          | (primary ? poller_notification_primary : observed & poller_notification_primary);
        if (_poller_notifications.compare_exchange_weak (
              observed, desired, std::memory_order_acq_rel,
              std::memory_order_acquire)) {
            //  Orders _primary_signaler_required publication before the
            //  poller's subsequent readiness check in
            //  socket_base_t::get_events_internal(), pairing with the seq_cst
            //  fence in signal_pollers().
            std::atomic_thread_fence (std::memory_order_seq_cst);
            return primary;
        }
    }
}

void zlink::mailbox_t::release_poller_notification (
  bool primary_notification_)
{
    uint32_t observed =
      _poller_notifications.load (std::memory_order_acquire);
    while (true) {
        const uint32_t count = observed & poller_notification_count;
        zlink_assert (count != 0);
        if (primary_notification_)
            zlink_assert (observed & poller_notification_primary);
        const uint32_t remaining = count - 1;
        const uint32_t desired =
          remaining == 0
            ? 0
            : remaining
                | (primary_notification_
                     ? 0
                     : observed & poller_notification_primary);
        if (_poller_notifications.compare_exchange_weak (
              observed, desired, std::memory_order_acq_rel,
              std::memory_order_acquire))
            return;
    }
}

bool zlink::mailbox_t::has_primary_poller_notification () const
{
    return (_poller_notifications.load (std::memory_order_acquire)
            & poller_notification_primary)
           != 0;
}

void zlink::mailbox_t::signal_pollers (bool primary_poller_drain_)
{
    //  Dekker pair with poller registration (acquire_poller_notification,
    //  add_signaler, get_fd) under C++17 [atomics.fences]:
    //  - Command owner (socket_base_lifecycle.cpp:598 process_command ->
    //    socket_base_lifecycle.cpp:619 signal_pollers): mutates socket
    //    readiness state (fq/lb/pipe inbound & outbound state via
    //    read_activated/write_activated/attach_pipe, count-1 completion queue
    //    at socket_base_api.cpp:1703, route/connect events read by
    //    socket_base_t::get_events_internal at socket_base_api.cpp:931-945)
    //    -> fence(seq_cst) -> load _signaler_count and
    //    _primary_signaler_required.
    //  - Poller (socket_poller.cpp:277,309,322; mailbox.cpp:69): stores
    //    _primary_signaler_required or _signaler_count -> fence(seq_cst) ->
    //    samples readiness in socket_base_t::get_events_internal().
    //  Without seq_cst fences on both sides, store-load reordering (including
    //  via the x86 store buffer) allows signal_pollers() to observe no poller
    //  and return early while the poller observes stale readiness and sleeps.
    std::atomic_thread_fence (std::memory_order_seq_cst);
    if (_signaler_count.load (std::memory_order_acquire) == 0
        && !_primary_signaler_required.load (std::memory_order_acquire))
        return;
    _sync.lock ();
    signal_registered_pollers_unlocked ();
    if (!primary_poller_drain_
        && _primary_signaler_required.load (std::memory_order_acquire))
        _signaler.send ();
    _sync.unlock ();
}

void zlink::mailbox_t::signal_registered_pollers_unlocked ()
{
    for (std::vector<signaler_t *>::iterator it = _signalers.begin (),
                                             end = _signalers.end ();
         it != end; ++it)
        (*it)->send ();
}

void zlink::mailbox_t::clear_signalers ()
{
    _sync.lock ();
    _signalers.clear ();
    _signaler_count.store (0, std::memory_order_release);
    _sync.unlock ();
}

void zlink::mailbox_t::diag_fill_snapshot (void *out_)
{
    inproc_term_diag::mailbox_snapshot_t *const s =
      static_cast<inproc_term_diag::mailbox_snapshot_t *> (out_);
    s->valid = true;
    s->scheduled = _scheduled.load (std::memory_order_acquire);
    s->command_pending_hint =
      _command_pending_hint.load (std::memory_order_acquire);
    s->primary_signaler_required =
      _primary_signaler_required.load (std::memory_order_acquire);
    s->signalers_size = _signaler_count.load (std::memory_order_acquire);
    s->enqueued = _diag_enqueued.load (std::memory_order_relaxed);
    s->dequeued = _diag_dequeued.load (std::memory_order_relaxed);
    s->term_enq = _diag_term_enq.load (std::memory_order_relaxed);
    s->term_deq = _diag_term_deq.load (std::memory_order_relaxed);
    s->ack_enq = _diag_ack_enq.load (std::memory_order_relaxed);
    s->ack_deq = _diag_ack_deq.load (std::memory_order_relaxed);
    s->last_send_cmd = _diag_last_send_cmd.load (std::memory_order_relaxed);
    s->last_recv_cmd = _diag_last_recv_cmd.load (std::memory_order_relaxed);
    s->last_flush_ok = _diag_last_flush_ok.load (std::memory_order_relaxed);
    s->last_cpipe_has_data =
      _diag_last_cpipe_data.load (std::memory_order_relaxed);
    s->c_nonnull = _cpipe.diag_c_nonnull ();
    if (_sync.try_lock ()) {
        s->sync_locked = true;
        s->io_context_nonnull = (_io_context != NULL);
        s->handler_nonnull = (_handler != NULL);
        s->active = _active;
        s->signalers_size = _signalers.size ();
        _sync.unlock ();
    } else {
        s->sync_locked = false;
    }
}

void zlink::inproc_term_diag::fill_mailbox_snapshot (mailbox_t *mailbox_,
                                                     mailbox_snapshot_t *out_)
{
    if (mailbox_ && out_)
        mailbox_->diag_fill_snapshot (out_);
}
