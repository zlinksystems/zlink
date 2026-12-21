/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_MAILBOX_HPP_INCLUDED__
#define __ZLINK_MAILBOX_HPP_INCLUDED__

#include <stddef.h>

#include "utils/config.hpp"
#include "core/command.hpp"
#include "core/ypipe.hpp"
#include "utils/condition_variable.hpp"
#include "utils/mutex.hpp"
#include "core/i_mailbox.hpp"
#include "core/signaler.hpp"
#include "utils/fd.hpp"

#include <atomic>
#include <vector>

namespace boost
{
namespace asio
{
class io_context;
}
}

namespace zlink
{

class mailbox_t ZLINK_FINAL : public i_mailbox
{
  public:
    mailbox_t ();
    ~mailbox_t () ZLINK_OVERRIDE;

    fd_t get_fd () const;
    void send (const command_t &cmd_) noexcept ZLINK_OVERRIDE;
    void signal ();
    int recv (command_t *cmd_, int timeout_) ZLINK_OVERRIDE;
    int recv (command_t *cmd_, int timeout_, bool consume_primary_signaler_);
    //  Waits for a command-owner notification without consuming a poller's
    //  possibly shared signaler. The command owner must still call recv().
    uint64_t begin_command_wait_observation ();
    void end_command_wait_observation ();
    int wait_for_command_signal (
      int timeout_,
      const uint64_t *observed_epoch_ = NULL,
      const std::atomic<uint64_t> *receive_epoch_ = NULL,
      uint64_t observed_receive_epoch_ = 0);
    //  Wakes a registered command waiter after the receive progress epoch
    //  advanced without a mailbox command. Lock-free when nobody sleeps.
    void wake_command_waiters_for_receive_progress ();
    //  Returns true once for a command batch that woke an inactive receiver.
    //  Callers use this only as a fast-path hint; recv() remains authoritative.
    bool take_command_pending_hint ();
    bool has_command_pending_hint () const
    {
        return _command_pending_hint.load (std::memory_order_acquire);
    }
    //  A public poller may consume the primary notification while an async
    //  command owner applies the corresponding socket state. The command pipe
    //  remains authoritative even if that notification is consumed before
    //  the async owner enters recv().
    void drain_primary_signaler ();

    bool valid () const;

    typedef void (*mailbox_handler_t) (void *arg_);
    typedef void (*mailbox_pre_post_t) (void *arg_);
    void set_io_context (boost::asio::io_context *io_context_,
                         mailbox_handler_t handler_,
                         void *handler_arg_,
                         mailbox_pre_post_t pre_post_ = NULL);
    void attach_io_loop (boost::asio::io_context *io_context_,
                         mailbox_handler_t handler_, void *handler_arg_);
    bool try_consume_io_pending ();
    bool begin_io_sleep ();
    void end_io_sleep ();
    void schedule_if_needed () noexcept;
    bool reschedule_if_needed ();
    // Called by the current executor under its command turn. Pending work
    // and its notification transfer to the next command owner.
    // With only_if_empty_, pending commands retain the current executor and
    // its scheduling reservation. Returns true when detached.
    bool detach_io_context (bool only_if_empty_ = false);

    // Signaler support for ZLINK_INTERNAL_OPT_FD
    int add_signaler (signaler_t *signaler_);
    void remove_signaler (signaler_t *signaler_);
    //  The first descriptor-based socket poller keeps the mailbox fast path.
    //  Concurrent pollers use their own registered signaler instead, so no two
    //  waiters compete to consume the same primary notification.
    bool acquire_poller_notification ();
    void release_poller_notification (bool primary_notification_);
    bool has_primary_poller_notification () const;
    void signal_pollers (bool primary_poller_drain_);
    void clear_signalers ();

#ifdef ZLINK_BUILD_TESTS
    typedef void (*test_io_fence_hook_t) ();
    uint32_t test_command_waiter_count ();
    static void test_fail_next_asio_post ();
    static void test_set_io_hooks (test_io_fence_hook_t after_send_fence_,
                                   test_io_fence_hook_t after_sleep_fence_);
    static void test_reset_asio_post_count ();
    static uint64_t test_asio_post_count ();
    void test_lock_sync () { _sync.lock (); }
    void test_unlock_sync () { _sync.unlock (); }
    uint64_t test_wait_for_command_signal_count () const
    {
        return _test_wait_for_command_signal_count.load (
          std::memory_order_acquire);
    }
#endif

#ifdef HAVE_FORK
    // close the file descriptors in the signaller. This is used in a forked
    // child process to close the file descriptors so that they do not interfere
    // with the context in the parent process.
    void forked () ZLINK_FINAL { _signaler.forked (); }
#endif

  private:
    bool activate_if_command_pending (bool consume_primary_signaler_);
    void schedule_if_needed_unlocked () noexcept;
    void signal_registered_pollers_unlocked ();

    //  The pipe to store actual commands.
    typedef ypipe_t<command_t, command_pipe_granularity> cpipe_t;
    cpipe_t _cpipe;

    //  Signaler to wake up a sleeping receiver.
    signaler_t _signaler;
    bool _active;

    //  There is an arbitrary number of threads sending. Given that ypipe
    //  requires a single writer, synchronise that endpoint. The receiving
    //  endpoint remains single-owner: socket runtimes serialize public/async
    //  handoff, while I/O, reaper and termination mailboxes each have one
    //  dedicated consumer.
    mutex_t _sync;

    boost::asio::io_context *_io_context;
    mailbox_handler_t _handler;
    void *_handler_arg;
    mailbox_pre_post_t _pre_post;
    std::atomic<bool> _scheduled;
    bool _io_loop_attached;
    std::atomic<bool> _io_pending;
    std::atomic<bool> _io_sleeping;
    std::atomic<bool> _command_pending_hint;

    //  A blocking command owner cannot wait on a secondary poller signaler:
    //  secondary signalers can be shared, and their readiness can remain set
    //  until the poller consumes it. Keep this slow-path wakeup private to the
    //  mailbox. _command_wait_observers and _command_wait_epoch are atomic so
    //  drain/wait observation does not acquire _sync; epoch writes, waiters,
    //  and signal_pending remain serialized by _sync. send() only touches the
    //  epoch/CV while an observer or registered waiter needs the otherwise
    //  signal-free active-receiver edge.
    condition_variable_t _command_wait_cv;
    std::atomic<uint64_t> _command_wait_epoch;
    //  Atomic so a receive-progress publisher can skip the mutex while no
    //  command waiter is registered. Written only under _sync.
    std::atomic<uint32_t> _command_waiters;
    std::atomic<uint32_t> _command_wait_observers;
    bool _command_wait_signal_pending;

    //  Signalers for ZLINK_INTERNAL_OPT_FD support
    std::vector<signaler_t *> _signalers;
    //  Mirrors _signalers.size(), written only under _sync so signal_pollers()
    //  can skip _sync when no poller is registered.
    std::atomic<uint32_t> _signaler_count;
    mutable std::atomic<bool> _primary_signaler_required;
    //  The high bit records whether the current registration epoch still has
    //  its primary poller; the remaining bits hold all descriptor-poller refs.
    //  Keeping both in one CAS state prevents primary release/re-acquire races.
    std::atomic<uint32_t> _poller_notifications;
#ifdef ZLINK_BUILD_TESTS
    std::atomic<uint64_t> _test_wait_for_command_signal_count;
#endif

    ZLINK_NON_COPYABLE_NOR_MOVABLE (mailbox_t)
};
}

#endif
