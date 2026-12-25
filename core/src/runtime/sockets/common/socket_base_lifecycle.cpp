/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include <boost/asio.hpp>

#include "core/control_runtime.hpp"
#include "core/ctx.hpp"
#include "core/io_thread.hpp"
#include "core/mailbox.hpp"
#include "api/socket/socket_request_reply_internal.hpp"
#include "transports/asio/asio_reconnect_interval.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/common/blocking_receive_test_hook.hpp"
#include "sockets/common/socket_public_handle.hpp"
#include "utils/inproc_term_diag.hpp"

namespace
{
inline void cpu_spin_pause ()
{
#if defined(_MSC_VER) && (defined(_M_IX86) || defined(_M_X64))
    _mm_pause ();
#elif defined(_MSC_VER) && (defined(_M_ARM64) || defined(_M_ARM))
    __yield ();
#elif defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause ();
#elif defined(__aarch64__) || defined(__arm__)
    __asm__ __volatile__ ("yield" ::: "memory");
#else
    std::atomic_signal_fence (std::memory_order_seq_cst);
#endif
}

zlink::socket_base_t *&async_mailbox_dispatch_socket_tls ()
{
    static thread_local zlink::socket_base_t *socket = NULL;
    return socket;
}

class wait_timeout_budget_t
{
  public:
    wait_timeout_budget_t (zlink::clock_t &clock_, int timeout_ms_) :
        _clock (clock_),
        _timeout_ms (timeout_ms_),
        _deadline_ms (timeout_ms_ > 0
                        ? clock_.now_ms ()
                            + static_cast<uint64_t> (timeout_ms_)
                        : 0)
    {
    }

    bool remaining (int *remaining_ms_) const
    {
        zlink_assert (remaining_ms_);
        *remaining_ms_ = _timeout_ms;
        if (_timeout_ms <= 0)
            return true;

        const uint64_t now = _clock.now_ms ();
        if (now >= _deadline_ms)
            return false;
        *remaining_ms_ = static_cast<int> (_deadline_ms - now);
        return true;
    }

    bool expired () const
    {
        int remaining_ms = 0;
        return _timeout_ms > 0 && !remaining (&remaining_ms);
    }

  private:
    zlink::clock_t &_clock;
    const int _timeout_ms;
    const uint64_t _deadline_ms;
};


}

// Owns one submit waiter registration and, when elected, the complete
// temporary public command-owner lifetime. The thread-local identity is
// required because command dispatch can publish submit progress recursively;
// only the owner of this exact socket must suppress the self-wake.
namespace zlink
{
class submit_progress_wait_scope_t
{
  public:
    submit_progress_wait_scope_t (
      zlink::socket_submit_progress_runtime_t &progress_,
      zlink::mailbox_t &mailbox_, zlink::socket_base_t *socket_,
      uint64_t observed_progress_epoch_, bool owner_progress_held_) :
        _progress (progress_),
        _mailbox (mailbox_),
        _socket (socket_),
        _observed_progress_epoch (observed_progress_epoch_),
        _observed_public_owner_retirement_epoch (0),
        _observed_mailbox_epoch (0),
        _previous_thread_owner (NULL),
        _progress_already_observed (false),
        _owns_public_commands (false),
        _another_public_owner (false),
        _mailbox_observation_active (false),
        _command_drain_started (false)
    {
        zlink::scoped_lock_t lock (_progress.sync);
        _progress.waiters.fetch_add (1, std::memory_order_seq_cst);
        if (_progress.epoch.load (std::memory_order_seq_cst)
            != _observed_progress_epoch) {
            _progress_already_observed = true;
            return;
        }

        const bool may_own_public_commands =
          _socket->options.type == ZLINK_CORE_SOCKET_PAIR
          && !owner_progress_held_
          && !_socket->async_mailbox_owns_commands ();
        if (may_own_public_commands) {
            if (!_progress.public_command_wait_owner_active) {
                _observed_mailbox_epoch =
                  _mailbox.begin_command_wait_observation ();
                _mailbox_observation_active = true;
                if (_progress.epoch.load (std::memory_order_seq_cst)
                    == _observed_progress_epoch) {
                    _progress.public_command_wait_owner_active = true;
                    _owns_public_commands = true;
                } else {
                    _mailbox.end_command_wait_observation ();
                    _mailbox_observation_active = false;
                    _progress_already_observed = true;
                    return;
                }
            } else {
                _another_public_owner = true;
            }
        }
        _observed_public_owner_retirement_epoch =
          _progress.public_command_wait_owner_retirement_epoch;
    }

    ~submit_progress_wait_scope_t ()
    {
        const int saved_errno = errno;
        retire_public_command_owner ();
        _progress.waiters.fetch_sub (1, std::memory_order_seq_cst);
        errno = saved_errno;
    }

    bool progress_already_observed () const
    {
        return _progress_already_observed;
    }

    bool owns_public_commands () const
    {
        return _owns_public_commands;
    }

    bool another_public_owner () const
    {
        return _another_public_owner;
    }

    uint64_t observed_public_owner_retirement_epoch () const
    {
        return _observed_public_owner_retirement_epoch;
    }

    const uint64_t *observed_mailbox_epoch () const
    {
        return &_observed_mailbox_epoch;
    }

    void begin_public_command_drain ()
    {
        zlink_assert (_owns_public_commands);
        zlink_assert (!_command_drain_started);
        _previous_thread_owner =
          current_owner_socket_tls ();
        current_owner_socket_tls () = _socket;
        _command_drain_started = true;
    }

    bool retire_public_command_owner ()
    {
        if (!_owns_public_commands)
            return false;

        if (_mailbox_observation_active) {
            _mailbox.end_command_wait_observation ();
            _mailbox_observation_active = false;
        }
        if (_command_drain_started) {
            current_owner_socket_tls () =
              _previous_thread_owner;
            _command_drain_started = false;
        }

        bool observed_real_progress = false;
        {
            zlink::scoped_lock_t lock (_progress.sync);
            observed_real_progress =
              _progress.epoch.load (std::memory_order_seq_cst)
              != _observed_progress_epoch;
            _progress.public_command_wait_owner_active = false;
            ++_progress.public_command_wait_owner_retirement_epoch;
            _progress.cv.broadcast ();
        }
        _owns_public_commands = false;
        return observed_real_progress;
    }

    static zlink::socket_base_t *current_public_command_owner_socket ()
    {
        return current_owner_socket_tls ();
    }

  private:
    static zlink::socket_base_t *&current_owner_socket_tls ()
    {
        static thread_local zlink::socket_base_t *socket = NULL;
        return socket;
    }

    zlink::socket_submit_progress_runtime_t &_progress;
    zlink::mailbox_t &_mailbox;
    zlink::socket_base_t *const _socket;
    const uint64_t _observed_progress_epoch;
    uint64_t _observed_public_owner_retirement_epoch;
    uint64_t _observed_mailbox_epoch;
    zlink::socket_base_t *_previous_thread_owner;
    bool _progress_already_observed;
    bool _owns_public_commands;
    bool _another_public_owner;
    bool _mailbox_observation_active;
    bool _command_drain_started;

    ZLINK_NON_COPYABLE_NOR_MOVABLE (submit_progress_wait_scope_t)
};
}

namespace
{

class command_wait_observation_t
{
  public:
    command_wait_observation_t () : _mailbox (NULL), _epoch (0) {}

    ~command_wait_observation_t ()
    {
        if (_mailbox) {
            const int saved_errno = errno;
            _mailbox->end_command_wait_observation ();
            errno = saved_errno;
        }
    }

    void begin (zlink::mailbox_t *mailbox_)
    {
        _epoch = mailbox_->begin_command_wait_observation ();
        _mailbox = mailbox_;
    }

    const uint64_t *epoch () const { return &_epoch; }

  private:
    zlink::mailbox_t *_mailbox;
    uint64_t _epoch;

    ZLINK_NON_COPYABLE_NOR_MOVABLE (command_wait_observation_t)
};

class command_drain_active_guard_t
{
  public:
    explicit command_drain_active_guard_t (std::atomic<bool> &active_) :
        _active (active_), _published (false)
    {
    }

    ~command_drain_active_guard_t ()
    {
        if (_published)
            _active.store (false, std::memory_order_release);
    }

    void publish ()
    {
        if (_published)
            return;
        _active.store (true, std::memory_order_release);
        _published = true;
    }

  private:
    std::atomic<bool> &_active;
    bool _published;
};

#ifdef ZLINK_BUILD_TESTS
std::atomic<zlink::async_mailbox_before_drain_test_hook_fn>
  async_mailbox_before_drain_test_hook (NULL);
std::atomic<void *> async_mailbox_before_drain_test_hook_userdata (NULL);
std::atomic<zlink::async_owner_transition_test_hook_fn>
  async_owner_transition_test_hook (NULL);
std::atomic<void *> async_owner_transition_test_hook_userdata (NULL);
std::atomic<zlink::completion_pull_before_wait_test_hook_fn>
  completion_pull_before_wait_test_hook (NULL);
std::atomic<void *> completion_pull_before_wait_test_hook_userdata (NULL);

void invoke_async_owner_transition_test_hook (
  zlink::async_owner_transition_test_point_t point_)
{
    const zlink::async_owner_transition_test_hook_fn hook =
      async_owner_transition_test_hook.load (std::memory_order_acquire);
    if (hook)
        hook (point_, async_owner_transition_test_hook_userdata.load (
                        std::memory_order_acquire));
}

void invoke_completion_pull_before_wait_test_hook ()
{
    const zlink::completion_pull_before_wait_test_hook_fn hook =
      completion_pull_before_wait_test_hook.load (std::memory_order_acquire);
    if (hook)
        hook (completion_pull_before_wait_test_hook_userdata.load (
          std::memory_order_acquire));
}
#endif
}

#ifdef ZLINK_BUILD_TESTS
void zlink::test_set_async_mailbox_before_drain_hook (
  async_mailbox_before_drain_test_hook_fn hook_, void *userdata_)
{
    if (!hook_) {
        async_mailbox_before_drain_test_hook.store (NULL, std::memory_order_release);
        async_mailbox_before_drain_test_hook_userdata.store (NULL, std::memory_order_release);
        return;
    }
    async_mailbox_before_drain_test_hook_userdata.store (userdata_, std::memory_order_release);
    async_mailbox_before_drain_test_hook.store (hook_, std::memory_order_release);
}

void zlink::test_set_async_owner_transition_hook (
  async_owner_transition_test_hook_fn hook_, void *userdata_)
{
    if (!hook_) {
        async_owner_transition_test_hook.store (NULL,
                                                std::memory_order_release);
        async_owner_transition_test_hook_userdata.store (
          NULL, std::memory_order_release);
        return;
    }
    async_owner_transition_test_hook_userdata.store (
      userdata_, std::memory_order_release);
    async_owner_transition_test_hook.store (hook_, std::memory_order_release);
}

void zlink::test_set_completion_pull_before_wait_hook (
  completion_pull_before_wait_test_hook_fn hook_, void *userdata_)
{
    if (!hook_) {
        completion_pull_before_wait_test_hook.store (
          NULL, std::memory_order_release);
        completion_pull_before_wait_test_hook_userdata.store (
          NULL, std::memory_order_release);
        return;
    }
    completion_pull_before_wait_test_hook_userdata.store (
      userdata_, std::memory_order_release);
    completion_pull_before_wait_test_hook.store (hook_,
                                                  std::memory_order_release);
}
#endif

void zlink::socket_base_t::reaper_mailbox_handler (void *arg_)
{
    socket_base_t *self = static_cast<socket_base_t *> (arg_);
    self->in_event ();
    self->dec_mailbox_ref ();
}

void zlink::socket_base_t::reaper_mailbox_pre_post (void *arg_)
{
    socket_base_t *self = static_cast<socket_base_t *> (arg_);
    self->inc_mailbox_ref ();
}

void zlink::socket_base_t::async_mailbox_handler (void *arg_)
{
    socket_base_t *self = static_cast<socket_base_t *> (arg_);
    socket_base_t *previous = async_mailbox_dispatch_socket_tls ();
    async_mailbox_dispatch_socket_tls () = self;
#ifdef ZLINK_BUILD_TESTS
    const async_mailbox_before_drain_test_hook_fn hook =
      async_mailbox_before_drain_test_hook.load (std::memory_order_acquire);
    if (hook)
        hook (self, async_mailbox_before_drain_test_hook_userdata.load (
                      std::memory_order_acquire));
#endif
    self->process_async_mailbox ();
    async_mailbox_dispatch_socket_tls () = previous;
    self->dec_mailbox_ref ();
}

void zlink::socket_base_t::async_mailbox_pre_post (void *arg_)
{
    socket_base_t *self = static_cast<socket_base_t *> (arg_);
    self->inc_mailbox_ref ();
}

zlink::socket_base_t *zlink::socket_base_t::current_async_mailbox_dispatch_socket ()
{
    return async_mailbox_dispatch_socket_tls ();
}

void zlink::socket_base_t::start_reaping (poller_t *poller_)
{
    //  The mailbox must have exactly one executor owner. The reaper is the
    //  ownership boundary that waits until the old executor has detached.
    if (lifecycle_coordinator ().is_async_quiesce_pending ())
        wait_async_quiesced (-1);

    //  Plug the socket to the reaper thread.
    lifecycle_coordinator ().set_reaper_poller (poller_);

    mailbox_t *mailbox = static_cast<mailbox_t *> (_mailbox);
    mailbox->set_io_context (&lifecycle_coordinator ().reaper_poller ()->get_io_context (),
                             &socket_base_t::reaper_mailbox_handler, this,
                             &socket_base_t::reaper_mailbox_pre_post);
    mailbox->schedule_if_needed ();

    //  Initialise the termination and check whether it can be deallocated
    //  immediately.
    terminate ();
    check_destroy ();
}

int zlink::socket_base_t::process_commands (int timeout_,
                                            bool throttle_,
                                            bool force_if_command_pending_,
                                            const uint64_t *observed_command_wait_epoch_,
                                            bool primary_poller_drain_,
                                            bool defer_to_async_executor_,
                                            const std::atomic<uint64_t> *progress_epoch_,
                                            uint64_t observed_progress_epoch_)
{
    receive_runtime_t &receive = receive_runtime ();
    socket_lifecycle_coordinator_t &lifecycle = lifecycle_coordinator ();
    mailbox_t *const mailbox = static_cast<mailbox_t *> (_mailbox);
    const bool async_executor = current_async_mailbox_dispatch_socket () == this;
    const bool owns_control_scope =
      async_executor
      || (!defer_to_async_executor_ && lifecycle.public_api_sync_owned_by_current_thread ());
    const wait_timeout_budget_t wait_budget (_clock, timeout_);
    bool woke_since_last_claim = false;

    while (true) {
        // A serialized control call must apply earlier commands before it
        // changes endpoint state. The single lifecycle turn makes that drain
        // exclusive with async command dispatch.
        // Unlocked progress probes still defer to the async executor: waiting
        // for it there can deadlock with a callback that re-enters the socket.
        if (async_mailbox_owns_commands () && !owns_control_scope) {
            if (_ctx_terminated) {
                errno = ETERM;
                return -1;
            }
            return 0;
        }

        command_wait_observation_t progress_wait;
        bool processed_command = false;
        bool submit_progress_tracked = false;
        uint64_t submit_progress_epoch_before = 0;
        {
            // Every command drain takes the socket turn. Commands mutate the
            // same send/receive state a concurrent public call reads, so one
            // rule - "a command batch runs under public API synchronization" -
            // replaces the per-socket-type and per-command exceptions that
            // used to decide it. The exact calling thread, rather than the
            // process-wide held bit, decides whether this scope must acquire
            // it: a public call that already owns the turn drains in place.
            const bool acquire_public_api_sync =
              !lifecycle.public_api_sync_owned_by_current_thread ();
#ifdef ZLINK_BUILD_TESTS
            const bool receive_turn_was_busy = acquire_public_api_sync
              && lifecycle.public_api_sync_held ();
            receive.report_turn_contention ();
#endif
            socket_public_api_lock_scope_t api_owner (
              lifecycle, acquire_public_api_sync);
            // Clear the published claim before releasing this turn; a later
            // command owner must not have its claim cleared by this scope.
            command_drain_active_guard_t command_drain_active (
              receive.command_drain_active);

            // Close the handoff race between the lock-free owner check above
            // and acquiring the command scope. The pending bit remains set
            // until the async owner has been installed.
            if (async_mailbox_owns_commands () && !owns_control_scope) {
                if (_ctx_terminated) {
                    errno = ETERM;
                    return -1;
                }
                return 0;
            }

            // Cover any enqueue after the first drain check, even if
            // another owner consumes its hint before this thread parks.
            if (progress_epoch_ && !woke_since_last_claim)
                progress_wait.begin (mailbox);

            bool took_command_pending_hint = false;
            if (timeout_ == 0 && throttle_ && force_if_command_pending_) {
                // Direct request-reply commit points need a command drain only
                // when a sender woke an inactive mailbox.
                if (!mailbox->has_command_pending_hint ())
                    return 0;
                // Publish the claim before clearing its pending hint. A
                // concurrent direct-submit progress point therefore observes
                // either the queued hint or this in-flight drain until every
                // command-side state mutation below has completed.
                command_drain_active.publish ();
                took_command_pending_hint =
                  mailbox->take_command_pending_hint ();
                if (!took_command_pending_hint)
                    return 0;
            }
            if (timeout_ == 0 && throttle_) {
                const uint64_t tsc = zlink::clock_t::rdtsc ();
                const bool should_skip =
                  tsc
                  && command_runtime ().should_skip_throttled_command_poll (
                    tsc);
                if (should_skip && !took_command_pending_hint)
                    return 0;
            }

            // Clear a consumed wake hint before draining. A concurrent enqueue
            // either joins this drain or publishes a hint for the next commit.
            command_drain_active.publish ();
            if (!took_command_pending_hint)
                (void) mailbox->take_command_pending_hint ();

            // Direct transition callbacks below may already publish the exact
            // route/credit edge. Snapshot only while a reply is waiting so the
            // end-of-batch catch-all can avoid broadcasting that edge twice.
            socket_submit_progress_runtime_t &submit_progress =
              submit_progress_runtime ();
            if (submit_progress.waiters.load (std::memory_order_acquire) != 0) {
                scoped_lock_t progress_lock (submit_progress.sync);
                if (submit_progress.waiters.load (
                      std::memory_order_relaxed)
                    != 0) {
                    submit_progress_tracked = true;
                    submit_progress_epoch_before =
                      submit_progress.epoch.load (std::memory_order_acquire);
                }
            }

            command_t cmd;
            const auto recv_next_command = [&] (command_t *cmd_out_) {
                return mailbox->recv (cmd_out_, 0, false);
            };

#ifdef ZLINK_BUILD_TESTS
            if (async_executor)
                receive.async_mailbox_drains.fetch_add (
                  1, std::memory_order_relaxed);
            else
                receive.public_mailbox_drains.fetch_add (
                  1, std::memory_order_relaxed);
#endif

            int rc = recv_next_command (&cmd);
            if (rc != 0 && errno == EINTR)
                return -1;

            size_t command_count = 0;
            while (rc == 0 || errno == EINTR) {
                if (rc == 0) {
#ifdef ZLINK_BUILD_TESTS
                    receive_runtime_t::command_sync_probe_hook_fn sync_probe =
                      receive.command_sync_probe_hook.load (
                        std::memory_order_acquire);
                    if (sync_probe) {
                        sync_probe (
                          receive.command_sync_probe_userdata.load (
                            std::memory_order_acquire),
                          static_cast<int> (cmd.type), receive_turn_was_busy,
                          lifecycle.public_api_sync_owned_by_current_thread ());
                    }
#endif
                    cmd.destination->process_command (cmd);
                    // Pipe termination notifications defer routing
                    // cleanup until the command's receive scope is gone.
                    process_deferred_socket_msg_pipe_terminations ();
                    processed_command = true;
                    ++command_count;
                    if (_ctx_terminated
                        || command_count
                             == static_cast<size_t> (inbound_poll_rate)) {
                        errno = EAGAIN;
                        break;
                    }
                }
                rc = recv_next_command (&cmd);
            }

            // Publish readiness only after the command owner applied every
            // state transition in this batch.
            if (processed_command) {
                // At the batch limit, the active command pipe can still hold
                // work and need another turn after the primary was ACKed.
                mailbox->signal_pollers (
                  primary_poller_drain_
                  && command_count < static_cast<size_t> (inbound_poll_rate));
                flush_deferred_peer_controls ();
                if (submit_progress_tracked) {
                    scoped_lock_t progress_lock (submit_progress.sync);
                    if (submit_progress.epoch.load (std::memory_order_acquire)
                        == submit_progress_epoch_before) {
                        submit_progress.epoch.fetch_add (
                          1, std::memory_order_release);
                        submit_progress.cv.broadcast ();
                    }
                } else
                    notify_submit_progress ();
            }

            zlink_assert (errno == EAGAIN);
            if (_ctx_terminated) {
                errno = ETERM;
                return -1;
            }
            if (processed_command || woke_since_last_claim || timeout_ == 0)
                return 0;
        }

        // Blocking recv must not retain public API synchronization while it
        // sleeps. A notification is only a hint; the next loop claims the
        // command under the same lifecycle turn.
#ifdef ZLINK_BUILD_TESTS
        test_blocking_receive_phase (
          blocking_receive_test_phase_t::before_mailbox_wait);
#endif
        int wait_timeout = 0;
        if (!wait_budget.remaining (&wait_timeout))
            return 0;
        // Re-check the mailbox enqueue hint briefly before parking on the
        // mutex/CV. Only an observed command skips the wait; otherwise
        // wait_for_command_signal below re-checks every progress source under
        // the mailbox mutex, so no wake can be lost.
        bool command_pending = false;
        for (int spin = 0; spin < 256; ++spin) {
            cpu_spin_pause ();
            if (mailbox->has_command_pending_hint ()) {
                command_pending = true;
                break;
            }
        }
        if (command_pending) {
            woke_since_last_claim = true;
            continue;
        }
        if (mailbox->wait_for_command_signal (
              wait_timeout, progress_epoch_ ? progress_wait.epoch () : observed_command_wait_epoch_,
              progress_epoch_, observed_progress_epoch_)
            != 0) {
            if (errno == EINTR)
                return -1;
            zlink_assert (errno == EAGAIN);
            return 0;
        }
        // signal() is also a commandless progress edge (for example a newly
        // writable attach). Preserve recv(timeout)'s legacy behavior: one
        // empty claim after this wake returns to the caller so it can retry
        // its socket operation instead of sleeping again indefinitely.
        woke_since_last_claim = true;
    }
}

int zlink::socket_base_t::process_submit_commands ()
{
    //  This is an explicit commit point before direct transport access. Bypass
    //  a throttled skip only when send() published an actual command batch;
    //  the common no-command reply path remains syscall-free.
    mailbox_t *const mailbox = static_cast<mailbox_t *> (_mailbox);
    if (!mailbox->has_command_pending_hint ()
        && !receive_runtime ().command_drain_active.load (
          std::memory_order_acquire)) {
        if (_ctx_terminated.load (std::memory_order_acquire)) {
            errno = ETERM;
            return -1;
        }
        return 0;
    }
    const int rc = process_commands (0, true, true);
    if (rc == 0 && _ctx_terminated.load (std::memory_order_acquire)) {
        errno = ETERM;
        return -1;
    }
    return rc;
}

int zlink::socket_base_t::prepare_completion_pull (int timeout_ms_)
{
    const wait_timeout_budget_t wait_budget (_clock, timeout_ms_);
    mailbox_t *const mailbox = static_cast<mailbox_t *> (_mailbox);
    while (true) {
        if (socket_completion::has_ready (&completion_runtime ()))
            return 1;

        // Begin observing before the drain. A reply command consumed by a
        // different command owner after this point advances the same mailbox
        // epoch that the wait below uses, so the ready recheck cannot be
        // separated from its wake edge.
        const uint64_t observed_command_epoch =
          mailbox->begin_command_wait_observation ();
        uint32_t events = 0;
        if (get_events (ZLINK_POLLCOMPLETION, &events) != 0) {
            const int saved_errno = errno;
            mailbox->end_command_wait_observation ();
            errno = saved_errno;
            return -1;
        }
        if (socket_completion::has_ready (&completion_runtime ())) {
            mailbox->end_command_wait_observation ();
            return 1;
        }

#ifdef ZLINK_BUILD_TESTS
        invoke_completion_pull_before_wait_test_hook ();
#endif

        int remaining_ms = 0;
        if (!wait_budget.remaining (&remaining_ms)) {
            mailbox->end_command_wait_observation ();
            errno = EAGAIN;
            return -1;
        }

        // A monitor may retain the async command owner while a completion
        // poller is registered. Wait on the observed mailbox edge directly in
        // that case; process_commands() intentionally defers to that owner and
        // would otherwise turn this loop into a timeout-long spin.
        const int wait_rc = async_mailbox_owns_commands ()
                              ? mailbox->wait_for_command_signal (
                                  remaining_ms, &observed_command_epoch)
                              : process_commands (
                                  remaining_ms, false, false,
                                  &observed_command_epoch);
        const int wait_errno = errno;
        mailbox->end_command_wait_observation ();
        if (wait_rc != 0 && wait_errno != EAGAIN) {
            errno = wait_errno;
            return -1;
        }
    }
}

uint64_t zlink::socket_base_t::observe_submit_progress () const
{
    return _runtime.submit_progress_runtime.epoch.load (
      std::memory_order_acquire);
}

zlink::socket_base_t::submit_command_progress_mode_t
zlink::socket_base_t::prepare_pair_submit_command_progress (
  int timeout_ms_, bool another_public_owner_,
  bool *owner_progress_held_)
{
    if (another_public_owner_)
        return submit_command_progress_wait;

    const int rc = acquire_transport_pair_owner_progress_for_submit (
      timeout_ms_);
    if (rc == 0) {
        *owner_progress_held_ = true;
        return submit_command_progress_wait;
    }
    return errno == EAGAIN ? submit_command_progress_retry_owner
                           : submit_command_progress_failed;
}

zlink::socket_base_t::submit_command_progress_mode_t
zlink::socket_base_t::prepare_retained_submit_command_progress (
  int timeout_ms_, bool *owner_progress_held_)
{
    // Routed/request-reply backpressure is steady-state transport work, so its
    // async executor remains installed instead of restarting at every credit
    // edge.
    retain_async_command_processing ();
    const int rc = acquire_transport_pair_owner_progress_for_submit (
      timeout_ms_);
    if (rc == 0) {
        *owner_progress_held_ = true;
        return submit_command_progress_wait;
    }
    if (errno != EAGAIN)
        return submit_command_progress_failed;

    // Zero-I/O-thread inproc sockets have no async executor to borrow. Ask the
    // caller to recompute its remaining entry budget before draining commands.
    return submit_command_progress_synchronous;
}

int zlink::socket_base_t::wait_submit_progress (
  uint64_t observed_epoch_, int timeout_ms_,
  bool *owner_progress_held_)
{
    if (!owner_progress_held_) {
        errno = EFAULT;
        return -1;
    }
    const wait_timeout_budget_t wait_budget (_clock, timeout_ms_);
    socket_submit_progress_runtime_t &progress = submit_progress_runtime ();
    mailbox_t &mailbox = *static_cast<mailbox_t *> (_mailbox);

    while (true) {
        submit_progress_wait_scope_t wait_scope (
          progress, mailbox, this, observed_epoch_,
          *owner_progress_held_);
        if (wait_scope.progress_already_observed ())
            return 0;

        if (wait_scope.owns_public_commands ()) {
            int owner_wait_timeout = 0;
            if (!wait_budget.remaining (&owner_wait_timeout)) {
                wait_scope.retire_public_command_owner ();
                errno = EAGAIN;
                return -1;
            }

            wait_scope.begin_public_command_drain ();
            const int rc = process_commands (
              owner_wait_timeout, false, false,
              wait_scope.observed_mailbox_epoch ());
            const int process_errno = errno;
            const bool observed_real_progress =
              wait_scope.retire_public_command_owner ();
            if (rc == 0 && !observed_real_progress && timeout_ms_ > 0
                && wait_budget.expired ()) {
                errno = EAGAIN;
                return -1;
            }
            errno = process_errno;
            return rc;
        }

        int rc = 0;
        submit_command_progress_mode_t command_progress =
          submit_command_progress_wait;
        if (!*owner_progress_held_) {
            int owner_wait_timeout = 0;
            if (!wait_budget.remaining (&owner_wait_timeout)) {
                errno = EAGAIN;
                return -1;
            }
            command_progress = options.type == ZLINK_CORE_SOCKET_PAIR
              ? prepare_pair_submit_command_progress (
                  owner_wait_timeout, wait_scope.another_public_owner (),
                  owner_progress_held_)
              : prepare_retained_submit_command_progress (
                  owner_wait_timeout, owner_progress_held_);
            if (command_progress == submit_command_progress_failed)
                return -1;
            if (command_progress == submit_command_progress_retry_owner) {
                if (timeout_ms_ == 0 || wait_budget.expired ()) {
                    errno = EAGAIN;
                    return -1;
                }
                continue;
            }
            if (command_progress == submit_command_progress_synchronous) {
                int fallback_timeout = 0;
                if (!wait_budget.remaining (&fallback_timeout)) {
                    errno = EAGAIN;
                    return -1;
                }
                rc = process_commands (fallback_timeout, false, false, NULL, false, false,
                                       &progress.epoch, observed_epoch_);
                if (rc != 0)
                    return -1;
            }
        }

        if (command_progress != submit_command_progress_synchronous) {
            progress.sync.lock ();
            while (progress.epoch.load (std::memory_order_seq_cst)
                   == observed_epoch_
                   && progress.public_command_wait_owner_retirement_epoch
                        == wait_scope.observed_public_owner_retirement_epoch ()) {
                int wait_timeout = 0;
                if (!wait_budget.remaining (&wait_timeout)) {
                    errno = EAGAIN;
                    rc = -1;
                    break;
                }
                rc = progress.cv.wait (&progress.sync, wait_timeout);
                if (rc != 0)
                    break;
            }
            progress.sync.unlock ();
            if (rc == 0
                && progress.epoch.load (std::memory_order_seq_cst)
                     == observed_epoch_
                && wait_budget.expired ()) {
                errno = EAGAIN;
                rc = -1;
            }
        }
        return rc;
    }
}

int zlink::socket_base_t::wait_submit_progress (
  socket_public_send_scope_t &send_scope_, uint64_t observed_epoch_,
  int timeout_ms_, bool *owner_progress_held_)
{
    send_scope_.release_sync_for_retry ();
    const int rc = wait_submit_progress (
      observed_epoch_, timeout_ms_, owner_progress_held_);
    const int wait_errno = errno;
    send_scope_.reacquire_sync_after_retry ();
    errno = wait_errno;
    return rc;
}

void zlink::socket_base_t::notify_submit_progress ()
{
    socket_submit_progress_runtime_t &progress =
      submit_progress_runtime ();
    // Publish every transition, including the interval before a failed
    // admission has installed its waiter. The submitter snapshots this epoch
    // before trying the pipe, so an activation racing the failure cannot be
    // mistaken for the state it should wait on.
    progress.epoch.fetch_add (1, std::memory_order_seq_cst);
    const uint32_t waiters =
      progress.waiters.load (std::memory_order_seq_cst);
    if (waiters == 0)
        return;

    bool signal_public_command_wait_owner = false;
    {
        scoped_lock_t lock (progress.sync);
        signal_public_command_wait_owner =
          progress.public_command_wait_owner_active
          && submit_progress_wait_scope_t::current_public_command_owner_socket ()
               != this;
        progress.cv.broadcast ();
    }
    if (signal_public_command_wait_owner)
        static_cast<mailbox_t *> (_mailbox)->signal ();
}

#ifdef ZLINK_BUILD_TESTS
void zlink::socket_base_t::test_receive_owner_snapshot (
  uint64_t *progress_epoch_out_, uint64_t *public_mailbox_drains_out_,
  uint64_t *async_mailbox_drains_out_)
{
    receive_runtime_t &receive = receive_runtime ();
    if (progress_epoch_out_)
        *progress_epoch_out_ =
          receive.progress_epoch.load (std::memory_order_acquire);
    if (public_mailbox_drains_out_)
        *public_mailbox_drains_out_ =
          receive.public_mailbox_drains.load (std::memory_order_acquire);
    if (async_mailbox_drains_out_)
        *async_mailbox_drains_out_ =
          receive.async_mailbox_drains.load (std::memory_order_acquire);
}

void zlink::socket_base_t::test_set_receive_wait_hook (
  receive_runtime_t::wait_hook_fn hook_, void *userdata_)
{
    receive_runtime_t &receive = receive_runtime ();
    scoped_lock_t receive_lock (receive.progress_sync);
    receive.wait_hook = hook_;
    receive.wait_hook_userdata = userdata_;
}

void zlink::socket_base_t::test_set_receive_record_hooks (
  receive_runtime_t::record_hook_fn acquired_hook_,
  receive_runtime_t::record_hook_fn contention_hook_, void *userdata_)
{
    receive_runtime_t &receive = receive_runtime ();
    receive.record_hook_userdata.store (userdata_, std::memory_order_release);
    receive.record_acquired_hook.store (acquired_hook_,
                                        std::memory_order_release);
    receive.record_contention_hook.store (contention_hook_,
                                          std::memory_order_release);
}

void zlink::socket_base_t::test_set_receive_command_sync_probe_hook (
  receive_runtime_t::command_sync_probe_hook_fn hook_, void *userdata_)
{
    receive_runtime_t &receive = receive_runtime ();
    if (!hook_)
        receive.command_sync_probe_hook.store (NULL,
                                               std::memory_order_release);
    receive.command_sync_probe_userdata.store (userdata_,
                                               std::memory_order_release);
    if (hook_)
        receive.command_sync_probe_hook.store (hook_,
                                               std::memory_order_release);
}
#endif

int zlink::socket_base_t::start_async_mailbox_processing (io_thread_t *io_thread_)
{
    receive_runtime_t &receive = receive_runtime ();
    mailbox_t *mailbox = static_cast<mailbox_t *> (_mailbox);
    // Route waiting receivers to the progress channel before installing the
    // async owner. In-flight receive and command work share the socket turn.
    receive.async_command_handoff_pending.store (true, std::memory_order_release);
    // Wake the former public owner before waiting for its command scope.  The
    // pending bit prevents a second public waiter from taking ownership while
    // this handoff is in flight.
    mailbox->signal ();

    int rc = 0;
    {
        socket_public_api_lock_scope_t command_owner (
          lifecycle_coordinator (),
          !lifecycle_coordinator ().public_api_sync_owned_by_current_thread ());
        rc = lifecycle_coordinator ().start_async_mailbox_processing (
          mailbox, io_thread_, &socket_base_t::async_mailbox_handler, this,
          &socket_base_t::async_mailbox_pre_post);
        receive.async_command_handoff_pending.store (false, std::memory_order_release);
    }
    if (rc == 0) {
        // Make the ownership transition visible to receivers that are already
        // waiting on the separate receive-progress channel.
        notify_receive_progress ();
    } else {
        // A public waiter may have observed the pending handoff and switched
        // to the progress channel. Return it to the primary mailbox owner.
        notify_receive_progress ();
        mailbox->signal ();
    }
    return rc;
}

bool zlink::socket_base_t::has_async_command_processing_lease (
  bool require_unowned_) const
{
    // The progress gate owns command leases. A completion poller owns reply
    // drain, so its registration cannot retain a temporary command executor.
    return monitor_runtime ().owns_async_command_processing.load (
             std::memory_order_acquire)
           || _transport_pair_owner_progress_refs != 0
           || (require_unowned_
               && _async_command_processing_retained.load (
                 std::memory_order_acquire));
}

bool zlink::socket_base_t::stop_async_mailbox_processing (
  bool require_unowned_)
{
    socket_public_api_lock_scope_t api_owner (
      lifecycle_coordinator (),
      !lifecycle_coordinator ().public_api_sync_owned_by_current_thread ());
    {
        // External completion-owner handoff is the one stop path that does
        // not already own the progress gate. Serialize its lifecycle change
        // with every temporary-owner start so an old handler cannot detach a
        // newly installed mailbox context. The idle-stop path calls the
        // coordinator directly because it already holds this gate.
        scoped_lock_t progress_lock (
          _transport_pair_owner_progress_sync);
        // Completion ownership changes only who drains replies. A monitor and
        // a temporary transport owner keep their command lease even while that
        // public poller stays idle: the pair READY/attach commands queued under
        // the transport lease must not wait for an application poll.
        if (has_async_command_processing_lease (require_unowned_))
            return false;
        if (require_unowned_
            && (!lifecycle_coordinator ().is_async_mailbox_active ()
                || lifecycle_coordinator ().is_async_quiesce_pending ()))
            return false;
        _async_command_processing_stop_requested = false;
        socket_public_api_lock_scope_t command_owner (
          lifecycle_coordinator (),
          !lifecycle_coordinator ().public_api_sync_owned_by_current_thread ());
        if (_completion_poller_refs.load (std::memory_order_acquire) == 0)
            invalidate_completion_processing_owner ();
        lifecycle_coordinator ().stop_async_mailbox_processing (
          static_cast<mailbox_t *> (_mailbox));
    }
    notify_receive_progress ();
    // A signal alone cannot close the running-handler/reschedule race. Queue
    // a real no-op so the current handler either observes it or mailbox send
    // posts a replacement that completes the quiesce handoff.
    command_t wake;
    memset (&wake, 0, sizeof (wake));
    wake.destination = this;
    wake.type = command_t::request_completion;
    static_cast<mailbox_t *> (_mailbox)->send (wake);
    return true;
}

void zlink::socket_base_t::wait_async_quiesced (int timeout_ms_)
{
    socket_lifecycle_coordinator_t &lifecycle = lifecycle_coordinator ();
    // async_processing_done describes the currently installed executor and is
    // reset when a waiter starts its replacement. The stop handoff itself is
    // complete once async_quiesce_pending clears, so wait on that stable
    // predicate; otherwise a late-waking waiter can sleep for its full timeout
    // behind the newly started executor.
    if (!lifecycle.is_async_quiesce_pending ())
        return;

    const int wait_timeout_ms =
      timeout_ms_ < 0 ? -1 : timeout_ms_ > 0 ? timeout_ms_ : 2000;
    const wait_timeout_budget_t wait_budget (_clock, wait_timeout_ms);
    scoped_lock_t lock (lifecycle.async_done_mu);
    while (lifecycle.is_async_quiesce_pending ()) {
        int remaining_timeout = 0;
        if (!wait_budget.remaining (&remaining_timeout))
            break;
        const int rc = lifecycle.async_done_cv.wait (
          &lifecycle.async_done_mu, remaining_timeout);
        if (rc != 0)
            break;
    }
}

void zlink::socket_base_t::retain_async_command_processing ()
{
    scoped_lock_t progress_lock (_transport_pair_owner_progress_sync);
    _async_command_processing_retained.store (true,
                                               std::memory_order_release);
    _async_command_processing_stop_requested = false;
}

int zlink::socket_base_t::ensure_async_command_processing (bool retain_)
{
    socket_lifecycle_coordinator_t &lifecycle = lifecycle_coordinator ();
    for (;;) {
        bool wait_for_quiescence = false;
        {
            // A connecting or disconnecting inproc peer starts this executor
            // too. That is internal command work, not a public call on this
            // handle that can reject close. The caller keeps the socket alive.
            socket_public_api_lock_scope_t guard (lifecycle);
            if (lifecycle.public_close_requested ()) {
                errno = ESHUTDOWN;
                return -1;
            }

            scoped_lock_t progress_lock (
              _transport_pair_owner_progress_sync);
            if (retain_) {
                _async_command_processing_retained.store (
                  true, std::memory_order_release);
                _async_command_processing_stop_requested = false;
            }
            if (lifecycle.is_async_quiesce_pending ()) {
                wait_for_quiescence = true;
            } else if (lifecycle.is_async_mailbox_active ()) {
                return 0;
            } else {
                io_thread_t *io_thread = choose_io_thread (options.affinity);
                if (!io_thread) {
                    errno = EAGAIN;
                    return -1;
                }
                if (start_async_mailbox_processing (io_thread) != 0)
                    return -1;
            }
        }

        if (wait_for_quiescence) {
            wait_async_quiesced (10000);
            if (lifecycle.is_async_quiesce_pending ()) {
                errno = EBUSY;
                return -1;
            }
            continue;
        }
        // Command ownership is installed already. Its first callback may
        // need this same I/O thread (inproc reconnect bootstraps its peer).
        return 0;
    }
}

int zlink::socket_base_t::acquire_monitor_async_command_processing ()
{
    socket_lifecycle_coordinator_t &lifecycle = lifecycle_coordinator ();

    // A temporary owner can be in the short stop->mailbox-detach interval.
    // Do not install a second executor on the same mailbox; wait without the
    // public API lock so the retiring handler can finish its command scope.
    for (;;) {
        bool wait_for_quiescence = false;
        bool started_here = false;
        {
            socket_public_api_scope_t admission (lifecycle);
            if (!admission.acquired ())
                return -1;

#ifdef ZLINK_BUILD_TESTS
            invoke_async_owner_transition_test_hook (
              async_owner_test_monitor_acquire_before_gate);
#endif
            socket_public_api_lock_scope_t guard (lifecycle);
            scoped_lock_t progress_lock (
              _transport_pair_owner_progress_sync);
            if (lifecycle.is_async_quiesce_pending ()) {
                wait_for_quiescence = true;
            } else {
                // The flag is a lease, not a record of which consumer happened
                // to start the executor. Publishing it under the owner gate
                // cancels an idle-stop request before that request can detach.
                monitor_runtime ().owns_async_command_processing.store (
                  true, std::memory_order_release);
                _async_command_processing_stop_requested = false;
                if (lifecycle.is_async_mailbox_active ())
                    return 0;

                io_thread_t *io_thread = choose_io_thread (options.affinity);
                if (!io_thread) {
                    monitor_runtime ().owns_async_command_processing.store (
                      false, std::memory_order_release);
                    errno = EAGAIN;
                    return -1;
                }
                if (start_async_mailbox_processing (io_thread) != 0) {
                    monitor_runtime ().owns_async_command_processing.store (
                      false, std::memory_order_release);
                    return -1;
                }
                started_here = true;
            }
        }

        if (wait_for_quiescence) {
            wait_async_quiesced (10000);
            if (lifecycle.is_async_quiesce_pending ()) {
                errno = EBUSY;
                return -1;
            }
            continue;
        }
        if (started_here)
            lifecycle.wait_async_started (1000);
        return 0;
    }
}

void zlink::socket_base_t::release_monitor_async_command_processing ()
{
    {
        scoped_lock_t progress_lock (_transport_pair_owner_progress_sync);
        monitor_runtime_t &monitor = monitor_runtime ();
        if (!monitor.owns_async_command_processing.exchange (
              false, std::memory_order_acq_rel))
            return;
    }
    // A session callback can need this owner on its own I/O thread. Let the
    // existing command turn detach atomically with lease acquisition instead of
    // publishing quiescence that the callback would have to wait for.
    request_unowned_async_command_processing_stop ();
}

void zlink::socket_base_t::request_unowned_async_command_processing_stop (
  bool wait_for_quiescence_)
{
    socket_lifecycle_coordinator_t &lifecycle = lifecycle_coordinator ();
    // A callback must leave the shared executor available to the peer whose
    // mailbox it is stopping. Only an external caller can wait for detach.
    if (wait_for_quiescence_
        && current_async_mailbox_dispatch_socket () == NULL) {
        const bool stop_started = stop_async_mailbox_processing (true);
        if (stop_started || lifecycle.is_async_quiesce_pending ())
            wait_async_quiesced (10000);
        return;
    }

    bool schedule_recheck = false;
    bool diag_leased = false;
    bool diag_active = false;
    {
        scoped_lock_t progress_lock (_transport_pair_owner_progress_sync);
        const bool leased = has_async_command_processing_lease (true);
        const bool active = lifecycle_coordinator ().is_async_mailbox_active ();
        diag_leased = leased;
        diag_active = active;
        if (leased || !active) {
            _async_command_processing_stop_requested = false;
            if (inproc_term_diag::enabled ())
                inproc_term_diag::trace_event ("req_unowned_stop", this,
                                               _mailbox, leased ? 1 : 0,
                                               active ? 1 : 0, 0);
            return;
        }
        if (!_async_command_processing_stop_requested) {
            _async_command_processing_stop_requested = true;
            schedule_recheck = true;
        }
    }

    if (inproc_term_diag::enabled ())
        inproc_term_diag::trace_event ("req_unowned_stop", this, _mailbox,
                                       diag_leased ? 1 : 0,
                                       diag_active ? 1 : 0,
                                       schedule_recheck ? 1 : 0);

    if (!schedule_recheck)
        return;

    // signal() alone does not post an idle mailbox handler. A real no-op
    // command makes the current executor revisit its ownership boundary.
    command_t wake;
    memset (&wake, 0, sizeof (wake));
    wake.destination = this;
    wake.type = command_t::request_completion;
    static_cast<mailbox_t *> (_mailbox)->send (wake);
}

bool zlink::socket_base_t::stop_unowned_async_command_processing ()
{
    socket_lifecycle_coordinator_t &lifecycle = lifecycle_coordinator ();
    socket_public_api_lock_scope_t command_owner (
      lifecycle, !lifecycle.public_api_sync_owned_by_current_thread ());
    {
        scoped_lock_t progress_lock (_transport_pair_owner_progress_sync);
        const bool leased = has_async_command_processing_lease (true);
        if (!_async_command_processing_stop_requested || leased
          || !lifecycle.is_async_mailbox_active ()) {
            if (leased)
                _async_command_processing_stop_requested = false;
            return false;
        }

        // Only this executor dispatches ownership commands until detach. A
        // child can still be terminating before its pipe termination reaches
        // this socket, so the pipe state alone cannot establish idle.
        if (has_pending_term_acks ()) {
            if (inproc_term_diag::enabled ())
                inproc_term_diag::trace_event ("stop_unowned", this, _mailbox,
                                               1, 1, 0);
            return false;
        }

        // A terminating pipe still requires background command progress.
        // Its peer can enqueue the acknowledgement only after this executor
        // yields; retain the command owner until then.
        {
            scoped_lock_t pipes_lock (monitor_runtime ().sync);
            for (size_t i = 0;
                 i != endpoint_runtime ().attached_pipe_count (); ++i) {
                if (!endpoint_runtime ().attached_pipe (i)->is_lifecycle_active ()) {
                    if (inproc_term_diag::enabled ())
                        inproc_term_diag::trace_event (
                          "stop_unowned", this, _mailbox, 2,
                          static_cast<int64_t> (i), 0);
                    return false;
                }
            }
        }

#ifdef ZLINK_BUILD_TESTS
        invoke_async_owner_transition_test_hook (
          async_owner_test_idle_stop_gate_held);
#endif

        mailbox_t *const mailbox = static_cast<mailbox_t *> (_mailbox);
        // Check for pending commands and detach under the same publication
        // lock, so a sender cannot post a callback between those operations.
        if (!mailbox->detach_io_context (true)) {
            if (inproc_term_diag::enabled ())
                inproc_term_diag::trace_event ("stop_unowned", this, _mailbox,
                                               3, 0, 0);
            return false;
        }
        // An unretained command lease never publishes a completion owner.
        // The public poller's completion owner remains valid across this turn.
        lifecycle.stop_async_mailbox_processing (NULL);
        _async_command_processing_stop_requested = false;
        // A new executor also takes the owner gate before installing itself, so
        // publish the detached state before letting that acquire proceed.
        lifecycle.mark_async_processing_stopped (NULL);
    }
    if (inproc_term_diag::enabled ())
        inproc_term_diag::trace_event ("stop_unowned", this, _mailbox, 0, 0, 1);
    notify_receive_progress ();
    return true;
}

int zlink::socket_base_t::acquire_transport_pair_owner_progress ()
{
    return acquire_transport_pair_owner_progress_with_timeout (10000,
                                                                EBUSY);
}

int zlink::socket_base_t::acquire_transport_pair_owner_progress_for_submit (
  int timeout_ms_)
{
    return acquire_transport_pair_owner_progress_with_timeout (timeout_ms_,
                                                                EAGAIN);
}

int zlink::socket_base_t::acquire_transport_pair_owner_progress_with_timeout (
  int timeout_ms_, int timeout_errno_)
{
    socket_lifecycle_coordinator_t &lifecycle = lifecycle_coordinator ();
    const wait_timeout_budget_t wait_budget (_clock, timeout_ms_);
    for (;;) {
        int remaining_timeout = 0;
        if (timeout_ms_ == 0
            || !wait_budget.remaining (&remaining_timeout)) {
            errno = timeout_errno_;
            return -1;
        }
        bool wait_for_quiescence = false;
        {
            // Session I/O callbacks acquire this lease too. They are internal
            // command work, not concurrent public calls that can reject close.
            // The socket turn orders the lease with close's handoff, while the
            // session ownership or public caller keeps the socket alive.
            socket_public_api_lock_scope_t guard (lifecycle);
            if (lifecycle.public_close_requested ()) {
                errno = ESHUTDOWN;
                return -1;
            }

            scoped_lock_t progress_lock (
              _transport_pair_owner_progress_sync);
            // Check the retiring executor before the reference shortcut. A
            // pre-existing lease does not make its mailbox owner usable while
            // an explicit completion-poller handoff is still detaching it.
            if (lifecycle.is_async_quiesce_pending ()) {
                wait_for_quiescence = true;
            } else if (_transport_pair_owner_progress_refs != 0) {
                ++_transport_pair_owner_progress_refs;
                _async_command_processing_stop_requested = false;
                return 0;
            } else {
                _transport_pair_owner_progress_refs = 1;
                _async_command_processing_stop_requested = false;
                if (lifecycle.is_async_mailbox_active ())
                    return 0;

                io_thread_t *io_thread = choose_io_thread (options.affinity);
                if (!io_thread) {
                    _transport_pair_owner_progress_refs = 0;
                    errno = EAGAIN;
                    return -1;
                }
                if (start_async_mailbox_processing (io_thread) != 0) {
                    _transport_pair_owner_progress_refs = 0;
                    return -1;
                }

                // Do not wait for the handler here. This method is called from
                // a session I/O callback and choose_io_thread() may select that
                // same thread. The mailbox is already scheduled and will run
                // after the callback returns.
                return 0;
            }
        }

        if (wait_for_quiescence) {
#ifdef ZLINK_BUILD_TESTS
            invoke_async_owner_transition_test_hook (
              async_owner_test_transport_acquire_waiting_for_quiesce);
#endif
            if (!wait_budget.remaining (&remaining_timeout)) {
                errno = timeout_errno_;
                return -1;
            }
            wait_async_quiesced (remaining_timeout);
            if (lifecycle.is_async_quiesce_pending ()) {
                errno = timeout_errno_;
                return -1;
            }
        }
    }
}

void zlink::socket_base_t::release_transport_pair_owner_progress ()
{
    {
        scoped_lock_t progress_lock (_transport_pair_owner_progress_sync);
        if (_transport_pair_owner_progress_refs == 0)
            return;
        --_transport_pair_owner_progress_refs;
        if (_transport_pair_owner_progress_refs != 0)
            return;
    }
    request_unowned_async_command_processing_stop ();
}

void zlink::socket_base_t::process_stop ()
{
    //  Here, someone have called zlink_ctx_term while the socket was still alive.
    //  We'll remember the fact so that any blocking call is interrupted and any
    //  further attempt to use the socket will return ETERM. The user is still
    //  responsible for calling zlink_close on the socket though!
    _ctx_terminated = true;
    notify_receive_progress ();
    socket_completion::close (&completion_runtime (), ETERM);
    fail_all_blocking_send_waits (ETERM);
}

void zlink::socket_base_t::process_bind (pipe_t *pipe_)
{
    // A termination acknowledgement can overtake bind during rapid endpoint
    // replacement. Do not add an already detached pipe back to the socket.
    if (pipe_->has_completed_termination ())
        return;
    attach_pipe (pipe_);
}

void zlink::socket_base_t::process_term (int linger_)
{
    //  Closing the socket ends every paired transport. Retire the intents
    //  before either lane's pipe termination can reach session recovery and
    //  recreate an endpoint that the socket is already tearing down.
    endpoint_runtime ().retire_transport_pair_intents ();

    //  The bound inproc endpoints were already released on the caller thread
    //  by finish_close_reap(), so no new inproc pipe can reach this socket.

    //  Ask all attached pipes to terminate.
    const size_t attached_pipe_count = endpoint_runtime ().attached_pipe_count ();
    int term_pipe_count = 0;
    for (size_t i = 0; i != attached_pipe_count; ++i) {
        //  Only inprocs might have a disconnect message set
        pipe_t *pipe = endpoint_runtime ().attached_pipe (i);
        if (!_term_pipes.insert (pipe).second)
            continue;
        pipe->send_disconnect_msg ();
        pipe->terminate (false);
        ++term_pipe_count;
    }
    register_term_acks (term_pipe_count);
    _term_pipe_acks_registered = term_pipe_count;
    _term_pipe_acks_received = 0;

    //  Continue the termination process immediately.
    own_t::process_term (linger_);
}

void zlink::socket_base_t::process_term_endpoint (std::string *endpoint_, uint64_t intent_id_)
{
    // A physical failure retires its children while retaining the logical
    // registration. Its identity also fences a delayed command after reconnect.
    const auto range = endpoint_runtime ().endpoints.equal_range (*endpoint_);
    for (auto it = range.first; it != range.second; ++it) {
        endpoint_pipe_t &entry = it->second;
        if (entry.local_type != endpoint_type_connect || !entry.connection_attempt
            || entry.connection_attempt->row.intent_id != intent_id_)
            continue;
        if (entry.transport_pair_state)
            entry.transport_pair_state->retire_intent ();
        if (entry.pipe)
            entry.pipe->terminate (false);
        if (entry.endpoint)
            term_child (entry.endpoint);
        entry.pipe = NULL;
        entry.endpoint = NULL;
    }
    delete endpoint_;
}

void zlink::socket_base_t::inproc_reconnect_task_main (void *arg_)
{
    static_cast<socket_base_t *> (arg_)
      ->process_scheduled_inproc_reconnects ();
}

void zlink::socket_base_t::schedule_inproc_reconnect (
  const std::string &endpoint_,
  const endpoint_uri_pair_t &endpoint_pair_,
  const std::shared_ptr<connection_attempt_result_t> &attempt_)
{
    //  This scheduler owns whether a detached intent may still be queued: a
    //  terminating socket or an accepted close (stopping below) refuses it.
    //  Any other failure would silently drop a live intent and is fatal.
    if (options.reconnect_ivl <= 0 || is_terminating () || _ctx_terminated)
        return;

    int current_reconnect_ivl = -1;
    const int interval =
      next_asio_reconnect_interval (options, &current_reconnect_ivl);

    control_runtime_t *const control = get_ctx ()->control_runtime ();
    if (!control) {
        zlink_assert (is_terminating () || _ctx_terminated);
        return;
    }

    socket_inproc_reconnect_runtime_t &runtime =
      inproc_reconnect_runtime ();
    const uint64_t deadline =
      _clock.now_ms () + static_cast<uint64_t> (interval);
    {
        scoped_lock_t lock (runtime.sync);
        //  Close stops the scheduler as soon as it is accepted, before async
        //  command processing quiesces, so a peer detach may still arrive.
        if (runtime.stopping)
            return;

        socket_inproc_reconnect_runtime_t::pending_t::iterator inserted;
        try {
            inserted = runtime.pending.insert (std::make_pair (
              deadline, socket_inproc_reconnect_runtime_t::pending_value_t (endpoint_, attempt_)));
        }
        catch (const std::bad_alloc &) {
            // The asynchronous disconnect path has no caller to which it can
            // return ENOMEM. Do not silently discard a live connect intent.
            alloc_assert (false);
            return;
        }
        if (runtime.task_id == 0) {
            runtime.task_id = control->add_periodic_task (
              &socket_base_t::inproc_reconnect_task_main, this,
              static_cast<uint32_t> (interval), false);
            if (runtime.task_id == 0) {
                runtime.pending.erase (inserted);
                if (errno == ENOMEM)
                    alloc_assert (false);
                zlink_assert (is_terminating () || _ctx_terminated);
                return;
            }
        } else if (inserted == runtime.pending.begin ()) {
            const int rc = control->schedule_task_after (
              runtime.task_id, static_cast<uint32_t> (interval));
            zlink_assert (rc == 0);
        }
    }

    event_connect_retried (endpoint_pair_, interval);
}

void zlink::socket_base_t::process_scheduled_inproc_reconnects ()
{
    // This control task is private Core work, not a public API call on the
    // handle, so it takes no public admission and cannot make close BUSY.
    // Its lifetime is owned by stop_inproc_reconnect_scheduler(): close joins
    // this task right after accepting, and the stopping check below rejects
    // every later turn.
    socket_public_api_lock_scope_t guard (lifecycle_coordinator ());

    socket_inproc_reconnect_runtime_t &runtime =
      inproc_reconnect_runtime ();
    control_runtime_t *const control = get_ctx ()->control_runtime_if_started ();
    zlink_assert (control);

    // Extract and consume one preallocated queue node at a time. Unlike a
    // temporary vector this cannot allocate after erasing earlier intents, so
    // one allocation failure can never lose the remainder of a due batch.
    for (;;) {
        socket_inproc_reconnect_runtime_t::pending_t::node_type due;
        uint64_t task_to_remove = 0;
        {
            scoped_lock_t lock (runtime.sync);
            if (runtime.stopping || is_terminating () || _ctx_terminated)
                return;

            const uint64_t now = _clock.now_ms ();
            if (runtime.pending.empty ()) {
                task_to_remove = runtime.task_id;
                runtime.task_id = 0;
            } else if (runtime.pending.begin ()->first > now) {
                const uint64_t remaining =
                  runtime.pending.begin ()->first - now;
                const int rc = control->schedule_task_after (
                  runtime.task_id, static_cast<uint32_t> (remaining));
                zlink_assert (rc == 0);
                return;
            } else {
                due = runtime.pending.extract (runtime.pending.begin ());
            }
        }

        if (task_to_remove != 0) {
            (void) control->remove_task (task_to_remove);
            return;
        }

        zlink_assert (!due.empty ());
        try {
            options.connection_attempt = due.mapped ().second;
            if (!options.connection_attempt
                || options.connection_attempt->registration != connection_attempt_result_t::removed)
                (void) connect_internal (due.mapped ().first.c_str (), false);
            options.connection_attempt.reset ();
        }
        catch (const std::bad_alloc &) {
            options.connection_attempt.reset ();
            scoped_lock_t lock (runtime.sync);
            if (!runtime.stopping)
                runtime.pending.insert (std::move (due));
            throw;
        }
    }
}

bool zlink::socket_base_t::cancel_scheduled_inproc_reconnects (
  const std::string &endpoint_)
{
    socket_inproc_reconnect_runtime_t &runtime =
      inproc_reconnect_runtime ();
    scoped_lock_t lock (runtime.sync);
    const uint64_t previous_deadline = runtime.pending.empty ()
                                         ? 0
                                         : runtime.pending.begin ()->first;
    bool cancelled = false;
    for (socket_inproc_reconnect_runtime_t::pending_t::iterator it =
           runtime.pending.begin ();
         it != runtime.pending.end ();) {
        if (it->second.first == endpoint_) {
            cancelled = true;
            runtime.pending.erase (it++);
        } else
            ++it;
    }

    if (runtime.task_id == 0)
        return cancelled;

    control_runtime_t *const control = get_ctx ()->control_runtime_if_started ();
    if (!control)
        return cancelled;
    if (runtime.pending.empty ()) {
        // The control callback owns task removal. Wake that callback after
        // this socket turn so it can retire the empty timer without racing an
        // endpoint disconnect that already holds the turn.
        (void) control->schedule_task_after (runtime.task_id, 0);
        return cancelled;
    }
    if (runtime.pending.begin ()->first == previous_deadline)
        return cancelled;
    const uint64_t now = _clock.now_ms ();
    const uint64_t next_deadline = runtime.pending.begin ()->first;
    const uint64_t remaining = next_deadline > now
                                 ? next_deadline - now
                                 : 0;
    (void) control->schedule_task_after (
      runtime.task_id, static_cast<uint32_t> (remaining));
    return cancelled;
}

void zlink::socket_base_t::stop_inproc_reconnect_scheduler ()
{
    socket_inproc_reconnect_runtime_t &runtime =
      inproc_reconnect_runtime ();
    uint64_t task_id = 0;
    {
        scoped_lock_t lock (runtime.sync);
        runtime.stopping = true;
        runtime.pending.clear ();
        task_id = runtime.task_id;
    }

    control_runtime_t *const control = get_ctx ()->control_runtime_if_started ();
    if (control && task_id != 0)
        (void) control->remove_task (task_id);

    scoped_lock_t lock (runtime.sync);
    if (runtime.task_id == task_id)
        runtime.task_id = 0;
}

void zlink::socket_base_t::set_all_pipes_nodelay ()
{
    for (size_t i = 0, size = endpoint_runtime ().attached_pipe_count (); i != size; ++i) {
        pipe_t *pipe = endpoint_runtime ().attached_pipe (i);
        if (pipe)
            pipe->set_nodelay ();
    }
}

void zlink::socket_base_t::refresh_attached_pipe_hwms ()
{
    scoped_lock_t lock (monitor_runtime ().sync);
    for (size_t i = 0, size = endpoint_runtime ().attached_pipe_count (); i != size; ++i) {
        pipe_t *pipe = endpoint_runtime ().attached_pipe (i);
        pipe->set_hwms (options.rcvhwm, options.sndhwm);
        pipe->send_hwms_to_peer (options.sndhwm, options.rcvhwm);
    }
}

void zlink::socket_base_t::update_pipe_options (int option_)
{
    if (option_ == ZLINK_INTERNAL_OPT_SNDHWM || option_ == ZLINK_INTERNAL_OPT_RCVHWM) {
        refresh_attached_pipe_hwms ();
    }
}

void zlink::socket_base_t::process_destroy ()
{
    lifecycle_coordinator ().mark_destroyed ();
}

void zlink::socket_base_t::in_event ()
{
    do {
        //  This function is invoked only once the socket is running in the
        //  context of the reaper thread. Process any commands from other
        //  threads/sockets that may be available at the moment. Ultimately,
        //  the socket will be destroyed.
        process_commands (0, false);
        if (lifecycle_coordinator ().is_destroyed ()) {
            check_destroy ();
            return;
        }
    } while ([&] () {
        // Serialize _cpipe.check_read() inside reschedule_if_needed() with a
        // waking blocking receiver's final process_commands() turn, matching
        // process_async_mailbox().
        socket_public_api_lock_scope_t command_owner (
          lifecycle_coordinator (),
          !lifecycle_coordinator ().public_api_sync_owned_by_current_thread ());
        return static_cast<mailbox_t *> (_mailbox)->reschedule_if_needed ();
    } ());
}

void zlink::socket_base_t::process_async_mailbox ()
{
    lifecycle_coordinator ().mark_async_processing_started ();
    do {
        process_commands (0, false);
        socket_reqrep_internal::completion_discard_t discard;
        {
            // A public POLLCOMPLETION registration is the sole completion
            // owner while it exists. The gate also fences a 0 -> 1 owner
            // transfer against a drain that was already in flight.
            socket_public_api_lock_scope_t command_owner (
              lifecycle_coordinator (),
              !lifecycle_coordinator ().public_api_sync_owned_by_current_thread ());
            if (_completion_poller_refs.load (std::memory_order_acquire) == 0) {
                const completion_drain_scope_t drain_scope (this, &discard);
                acknowledge_request_completion_notification ();
                const bool yielded_for_discard =
                  process_ready_completion_pipes ();
                if (!yielded_for_discard)
                    (void) drain_request_completions ();
            }
        }
        socket_reqrep_internal::release_completion_discard (&discard);
        if (lifecycle_coordinator ().is_destroyed ()) {
            if (!lifecycle_coordinator ().is_async_mailbox_active ()) {
                mailbox_t *mailbox = static_cast<mailbox_t *> (_mailbox);
#ifdef ZLINK_BUILD_TESTS
                invoke_async_owner_transition_test_hook (
                  async_owner_test_explicit_stop_before_detach);
#endif
                socket_public_api_lock_scope_t command_owner (
                  lifecycle_coordinator (),
                  !lifecycle_coordinator ().public_api_sync_owned_by_current_thread ());
                mailbox->detach_io_context ();
                if (_completion_poller_refs.load (
                      std::memory_order_acquire)
                    == 0)
                    invalidate_completion_processing_owner ();
                lifecycle_coordinator ().mark_async_processing_stopped (mailbox);
                notify_receive_progress ();
            }
            check_destroy ();
            return;
        }
        if (stop_unowned_async_command_processing ())
            return;
        if (lifecycle_coordinator ().is_async_mailbox_active ()) {
            process_deferred_socket_msg_pipe_terminations ();
        }
        if (!lifecycle_coordinator ().is_async_mailbox_active ()) {
            mailbox_t *mailbox = static_cast<mailbox_t *> (_mailbox);
#ifdef ZLINK_BUILD_TESTS
            invoke_async_owner_transition_test_hook (
              async_owner_test_explicit_stop_before_detach);
#endif
            socket_public_api_lock_scope_t command_owner (
              lifecycle_coordinator (),
              !lifecycle_coordinator ().public_api_sync_owned_by_current_thread ());
            mailbox->detach_io_context ();
            if (_completion_poller_refs.load (std::memory_order_acquire) == 0)
                invalidate_completion_processing_owner ();
            //  Signal quiesce completion to waiting close()/start_reaping().
            lifecycle_coordinator ().mark_async_processing_stopped (mailbox);
            notify_receive_progress ();
            return;
        }
    } while ([&] {
        socket_public_api_lock_scope_t command_owner (
          lifecycle_coordinator (),
          !lifecycle_coordinator ().public_api_sync_owned_by_current_thread ());
        return static_cast<mailbox_t *> (_mailbox)->reschedule_if_needed ();
    } ());
}

void zlink::socket_base_t::notify_receive_progress ()
{
    receive_runtime ().publish_receive_progress ();
    // A blocking receiver asleep on the mailbox is woken here for every
    // progress that enqueues no command (e.g. reply-slot redrive, completion
    // requeue); one place instead of per-caller signals.
    if (_mailbox)
        static_cast<mailbox_t *> (_mailbox)
          ->wake_command_waiters_for_receive_progress ();
}

int zlink::socket_base_t::wait_blocking_receive (uint64_t observed_epoch_,
                                                int timeout_ms_)
{
    if (async_mailbox_owns_commands ())
        return wait_receive_progress (observed_epoch_, timeout_ms_);
    if (timeout_ms_ == 0)
        return process_commands (0, false);
    return process_commands (timeout_ms_, false, false, NULL, false, false,
                             &receive_runtime ().progress_epoch, observed_epoch_);
}

int zlink::socket_base_t::wait_receive_progress (uint64_t observed_epoch_,
                                                 int timeout_ms_)
{
    receive_runtime_t &receive = receive_runtime ();
    {
        // Register under the socket turn, then release it before the CV wait
        // so the command owner can publish the progress that wakes us.
        const socket_receive_entry_scope_t turn (receive);
        receive.waiters.fetch_add (1, std::memory_order_seq_cst);
    }
    scoped_lock_t lock (receive.progress_sync);
    if (receive.progress_epoch.load (std::memory_order_seq_cst)
        == observed_epoch_) {
#ifdef ZLINK_BUILD_TESTS
        if (receive.wait_hook)
            receive.wait_hook (receive.wait_hook_userdata);
#endif
        const int wait_rc = receive.progress_cv.wait (&receive.progress_sync, timeout_ms_);
        zlink_assert (receive.waiters.load (std::memory_order_relaxed) > 0);
        if (wait_rc != 0 && errno != EAGAIN) {
            receive.waiters.fetch_sub (1, std::memory_order_release);
            return -1;
        }
    }

    receive.waiters.fetch_sub (1, std::memory_order_release);
    if (_ctx_terminated) {
        errno = ETERM;
        return -1;
    }
    return 0;
}

void zlink::socket_base_t::out_event ()
{
    zlink_assert (false);
}

void zlink::socket_base_t::timer_event (int)
{
    zlink_assert (false);
}

void zlink::socket_base_t::check_destroy ()
{
    //  If the object was already marked as destroyed, request the deallocation.
    //  The request seals the lifetime pins only when none is left; otherwise
    //  the release of the last pin seals them (dec_mailbox_ref).
    if (lifecycle_coordinator ().is_destroyed ()
        && lifecycle_coordinator ().request_destroy ())
        finish_destroy ();
}

void zlink::socket_base_t::finish_destroy ()
{
    if (_public_handle && !_public_handle->request_destroy ())
        return;

    schedule_finalize_destroy ();
}

bool zlink::socket_base_t::try_inc_mailbox_ref ()
{
    return lifecycle_coordinator ().try_inc_mailbox_ref ();
}

void zlink::socket_base_t::inc_mailbox_ref ()
{
    lifecycle_coordinator ().inc_mailbox_ref ();
}

void zlink::socket_base_t::dec_mailbox_ref ()
{
    //  After the release this caller holds no pin, so it may touch the socket
    //  only when the same atomic step sealed the pins for it.
    if (lifecycle_coordinator ().release_mailbox_ref ())
        finish_destroy ();
}

void zlink::socket_base_t::schedule_finalize_destroy ()
{
    zlink_assert (lifecycle_coordinator ().mailbox_refs_sealed ());
    zlink_assert (lifecycle_coordinator ().mailbox_refcount () == 0);
    const std::function<void ()> finalize = [this] () {
        this->finalize_destroy ();
    };
    if (lifecycle_coordinator ().reaper_poller ())
        boost::asio::post (lifecycle_coordinator ().reaper_poller ()->get_io_context (),
                           finalize);
    else
        finalize ();
}

void zlink::socket_base_t::finalize_destroy ()
{
    //  Notify the reaper before removing the last socket from the context.
    //  destroy_socket() may ask the reaper to stop when the registry becomes
    //  empty; queuing the reaped notification first keeps the reaper's internal
    //  socket count ahead of that stop command.
    send_reaped ();

    //  Remove the socket from the context.
    destroy_socket (this);

    if (_public_handle)
        _public_handle->clear_socket ();

    _tag.store (0xdeadbeef, std::memory_order_release);

    //  Deallocate.
    own_t::process_destroy ();
}
