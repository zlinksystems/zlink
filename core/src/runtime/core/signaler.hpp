/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_SIGNALER_HPP_INCLUDED__
#define __ZLINK_SIGNALER_HPP_INCLUDED__

#include "utils/fd.hpp"
#include "utils/macros.hpp"
#include "utils/stdint.hpp"

#include <atomic>

namespace zlink
{
//  This is a cross-platform equivalent to signal_fd. Ordinary fd-backed
//  channels retain one byte per send. On POSIX the bool constructor enables
//  coalescing. On Windows it selects the event-only implementation; the
//  two-bool constructor additionally enables coalescing for the fd-backed
//  private-poller channel.

class signaler_t
{
  public:
    signaler_t ();
    explicit signaler_t (bool event_only_);
#ifdef ZLINK_HAVE_WINDOWS
    signaler_t (bool event_only_, bool coalescing_);
#endif
    ~signaler_t ();

    // Returns the socket/file descriptor
    // May return retired_fd if the signaler could not be initialized.
    fd_t get_fd () const;
#ifdef ZLINK_HAVE_WINDOWS
    HANDLE get_handle () const;
    void reset_event ();
#endif
    void send ();
    int wait (int timeout_) const;
    void recv ();
    int recv_failable ();

#if defined ZLINK_BUILD_TESTS && defined ZLINK_HAVE_EVENTFD
    static void test_set_eventfd_read_hook (void (*hook_) (fd_t));
#endif
#if defined ZLINK_BUILD_TESTS && defined ZLINK_HAVE_WINDOWS
    static void test_set_winsock_hooks (void (*before_send_) (fd_t),
                                        void (*after_wouldblock_) (fd_t));
#endif

    bool valid () const;

#ifdef HAVE_FORK
    // close the file descriptors in a forked child process so that they
    // do not interfere with the context in the parent process.
    void forked ();
#endif

  private:
    //  Underlying write & read file descriptor
    //  Will be -1 if an error occurred during initialization, e.g. we
    //  exceeded the number of available handles
    fd_t _w;
    fd_t _r;

#ifdef ZLINK_HAVE_WINDOWS
    //  Coalesces redundant send() notifications while a wakeup is pending.
    std::atomic<bool> _signaled;
    bool _coalescing;
    bool _event_only;
    HANDLE _event;
#else
    std::atomic<bool> _signaled;
    bool _coalescing;
#endif

#ifdef HAVE_FORK
    uint64_t _fork_generation;
    // idempotent close of file descriptors that is safe to use by destructor
    // and forked().
    void close_internal ();
#endif

    ZLINK_NON_COPYABLE_NOR_MOVABLE (signaler_t)
};
}

#endif
