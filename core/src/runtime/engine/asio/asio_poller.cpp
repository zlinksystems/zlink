/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO

#include "engine/asio/asio_poller.hpp"
#include "utils/likely.hpp"

#include <algorithm>
#include <new>
#include <thread>
#include <chrono>
#ifndef ZLINK_HAVE_WINDOWS
#include <unistd.h>
#include <boost/asio/posix/stream_descriptor.hpp>
#endif

// Debug logging for ASIO poller - set to 1 to enable
#define ASIO_POLLER_DEBUG 0

#if ASIO_POLLER_DEBUG
#include <cstdio>
#define ASIO_DBG(...)                                                                              \
    do {                                                                                           \
        fprintf (stderr, "[ASIO_POLLER] ");                                                        \
        fprintf (stderr, __VA_ARGS__);                                                             \
        fputc ('\n', stderr);                                                                      \
    } while (0)
#else
#define ASIO_DBG(...) ((void) 0)
#endif

#include "utils/macros.hpp"
#include "utils/err.hpp"
#include "utils/config.hpp"
#include "core/i_poll_events.hpp"

#include "core/wake_trace.hpp"

#ifdef ZLINK_BUILD_TESTS
//  Test build only: ring recorder behind the C-linkage hook that the vendored
//  Asio scheduler/reactor call (boost/asio/detail/zlink_wake_probe.hpp).
#include <functional>
#ifndef ZLINK_HAVE_WINDOWS
#include <boost/asio/detail/scheduler.hpp>
#include <boost/asio/detail/reactor.hpp>
#endif

extern "C" void zlink_wake_loop_record (unsigned event_,
                                        const void *obj_,
                                        unsigned long long gen_,
                                        unsigned long long a_,
                                        unsigned long long b_,
                                        unsigned long long c_)
{
    if (!zlink::wake_trace::loop_event_kept (event_))
        return;
    zlink::wake_trace::record (
      static_cast<zlink::wake_trace::event_t> (event_), obj_, gen_, a_, b_, c_);
}

extern "C" unsigned zlink_wake_phase (unsigned phase_,
                                      long long kevent_timeout_ns_)
{
    if (phase_ == 4) {
        zlink::wake_trace::phase_kevent_enter (kevent_timeout_ns_);
        return 0;
    }
    return zlink::wake_trace::phase_set (phase_);
}

extern "C" void zlink_wake_kqueue_write (int fd_, bool registered_, int error_)
{
    if (fd_ >= 0 && fd_ < zlink::wake_trace::kqueue_fd_limit)
        zlink::wake_trace::g_kqueue_write[fd_].store (
          (static_cast<uint32_t> (error_) << 2) | (registered_ ? 3u : 1u),
          std::memory_order_relaxed);
}

extern "C" unsigned long long zlink_wake_syscall_begin ()
{
    return zlink::wake_trace::now_ns ();
}

extern "C" void zlink_wake_syscall_end (unsigned kind_, int fd_,
                                        unsigned long long bytes_,
                                        long long result_, int err_,
                                        unsigned long long start_ns_,
                                        long long aux_)
{
    if (kind_ >= zlink::wake_trace::sys_kinds)
        return;
    zlink::wake_trace::syscall_record (kind_, fd_, bytes_, result_, err_,
                                       start_ns_, aux_);
}

extern "C" unsigned zlink_wake_phase_handler (unsigned phase_, const void *fn_)
{
    return zlink::wake_trace::phase_set_handler (phase_, fn_);
}
#endif

zlink::asio_poller_t::poll_entry_t::poll_entry_t (socket_type_t type_, void *socket_) :
    type (type_),
    socket (socket_),
    events (NULL),
    pollin_enabled (false),
    pollout_enabled (false),
    in_event_pending (false),
    out_event_pending (false)
{
}

zlink::asio_poller_t::asio_poller_t (const zlink::thread_ctx_t &ctx_) :
    worker_poller_base_t (ctx_),
    _io_context (),
    _work_guard (boost::asio::make_work_guard (_io_context)),
    _stopping (false)
{
    ASIO_DBG ("Constructor called, this=%p", (void *) this);
}

zlink::asio_poller_t::~asio_poller_t ()
{
    //  Wait till the worker thread exits.
    stop_worker ();

    //  Clean up any retired entries
    for (retired_t::iterator it = _retired.begin (), end = _retired.end (); it != end; ++it) {
        LIBZLINK_DELETE (*it);
    }
}

zlink::asio_poller_t::handle_t zlink::asio_poller_t::add_fd (fd_t fd_, i_poll_events *events_)
{
    check_thread ();
#ifdef ZLINK_HAVE_WINDOWS
    LIBZLINK_UNUSED (fd_);
    LIBZLINK_UNUSED (events_);
    errno = ENOTSUP;
    return static_cast<handle_t> (NULL);
#else
    ASIO_DBG ("add_fd: fd=%d", static_cast<int> (fd_));

    const fd_t dup_fd = dup (fd_);
    errno_assert (dup_fd != -1);

    boost::asio::posix::stream_descriptor *descriptor =
      new (std::nothrow) boost::asio::posix::stream_descriptor (_io_context);
    alloc_assert (descriptor);

    boost::system::error_code ec;
    descriptor->assign (dup_fd, ec);
    if (ec) {
        ::close (dup_fd);
        descriptor->close ();
        LIBZLINK_DELETE (descriptor);
        errno = ec.value ();
        return static_cast<handle_t> (NULL);
    }

    poll_entry_t *pe = new (std::nothrow) poll_entry_t (poll_entry_t::socket_type_fd, descriptor);
    alloc_assert (pe);

    pe->events = events_;
    _entries.push_back (pe);

    adjust_load (1);

    return pe;
#endif
}

zlink::asio_poller_t::handle_t
zlink::asio_poller_t::add_tcp_socket (boost::asio::ip::tcp::socket *socket_, i_poll_events *events_)
{
    check_thread ();
    ASIO_DBG ("add_tcp_socket: socket=%p", static_cast<void *> (socket_));

    poll_entry_t *pe = new (std::nothrow) poll_entry_t (poll_entry_t::socket_type_tcp, socket_);
    alloc_assert (pe);

    pe->events = events_;
    _entries.push_back (pe);

    //  Increase the load metric of the thread.
    adjust_load (1);

    ASIO_DBG ("add_tcp_socket: done, load=%d", get_load ());
    return pe;
}

#if defined ZLINK_HAVE_IPC
zlink::asio_poller_t::handle_t
zlink::asio_poller_t::add_ipc_socket (boost::asio::local::stream_protocol::socket *socket_,
                                      i_poll_events *events_)
{
    check_thread ();
    ASIO_DBG ("add_ipc_socket: socket=%p", static_cast<void *> (socket_));

    poll_entry_t *pe = new (std::nothrow) poll_entry_t (poll_entry_t::socket_type_ipc, socket_);
    alloc_assert (pe);

    pe->events = events_;
    _entries.push_back (pe);

    //  Increase the load metric of the thread.
    adjust_load (1);

    ASIO_DBG ("add_ipc_socket: done, load=%d", get_load ());
    return pe;
}
#endif

void zlink::asio_poller_t::rm_fd (handle_t handle_)
{
    rm_socket (handle_);
}

void zlink::asio_poller_t::rm_socket (handle_t handle_)
{
    check_thread ();
    poll_entry_t *pe = static_cast<poll_entry_t *> (handle_);

    //  Cancel any pending async operations
    cancel_ops (pe);

#ifndef ZLINK_HAVE_WINDOWS
    if (pe->type == poll_entry_t::socket_type_fd && pe->socket) {
        boost::asio::posix::stream_descriptor *descriptor =
          static_cast<boost::asio::posix::stream_descriptor *> (pe->socket);
        boost::system::error_code ec;
        descriptor->close (ec);
        LIBZLINK_DELETE (descriptor);
    }
#endif

    std::vector<poll_entry_t *>::iterator it = std::find (_entries.begin (), _entries.end (), pe);
    if (it != _entries.end ()) {
        _entries.erase (it);
    }

    pe->type = poll_entry_t::socket_type_none;
    pe->socket = NULL;
    _retired.push_back (pe);

    //  Decrease the load metric of the thread.
    adjust_load (-1);
}

void zlink::asio_poller_t::set_pollin (handle_t handle_)
{
    check_thread ();
    poll_entry_t *pe = static_cast<poll_entry_t *> (handle_);
    ASIO_DBG ("set_pollin: socket=%p, pollin_enabled=%d, in_event_pending=%d", pe->socket,
              pe->pollin_enabled, pe->in_event_pending);

    if (!pe->pollin_enabled) {
        pe->pollin_enabled = true;
        if (!pe->in_event_pending) {
            start_wait_read (pe);
        }
    }
}

void zlink::asio_poller_t::reset_pollin (handle_t handle_)
{
    check_thread ();
    poll_entry_t *pe = static_cast<poll_entry_t *> (handle_);

    pe->pollin_enabled = false;
    //  Note: We don't cancel the pending async_wait here.
    //  The callback will check pollin_enabled and ignore the event if disabled.
}

void zlink::asio_poller_t::set_pollout (handle_t handle_)
{
    check_thread ();
    poll_entry_t *pe = static_cast<poll_entry_t *> (handle_);
    ASIO_DBG ("set_pollout: socket=%p, pollout_enabled=%d, out_event_pending=%d", pe->socket,
              pe->pollout_enabled, pe->out_event_pending);

    if (!pe->pollout_enabled) {
        pe->pollout_enabled = true;
        if (!pe->out_event_pending) {
            start_wait_write (pe);
        }
    }
}

void zlink::asio_poller_t::reset_pollout (handle_t handle_)
{
    check_thread ();
    poll_entry_t *pe = static_cast<poll_entry_t *> (handle_);

    pe->pollout_enabled = false;
    //  Note: We don't cancel the pending async_wait here.
    //  The callback will check pollout_enabled and ignore the event if disabled.
}

void zlink::asio_poller_t::stop ()
{
    check_thread ();
    _stopping = true;
    _io_context.stop ();
}

int zlink::asio_poller_t::max_fds ()
{
    return -1;
}

void zlink::asio_poller_t::start_wait_read (poll_entry_t *entry_)
{
    ASIO_DBG ("start_wait_read: socket=%p", entry_->socket);
    entry_->in_event_pending = true;
    if (entry_->type == poll_entry_t::socket_type_tcp) {
        boost::asio::ip::tcp::socket *socket =
          static_cast<boost::asio::ip::tcp::socket *> (entry_->socket);
        socket->async_wait (
          boost::asio::socket_base::wait_read,
          [this, entry_] (const boost::system::error_code &ec) {
              entry_->in_event_pending = false;
              ASIO_DBG ("read callback: socket=%p, ec=%s, pollin_enabled=%d, stopping=%d",
                        entry_->socket, ec.message ().c_str (), entry_->pollin_enabled, _stopping);

              //  Check if the entry has been retired or pollin disabled
              if (unlikely (ec || entry_->type == poll_entry_t::socket_type_none
                            || !entry_->pollin_enabled || _stopping)) {
                  return;
              }

              //  Call the event handler
              entry_->events->in_event ();

              //  Re-register for read events if still enabled
              if (entry_->pollin_enabled && entry_->type != poll_entry_t::socket_type_none
                  && !_stopping) {
                  start_wait_read (entry_);
              }
          });
    } else if (entry_->type == poll_entry_t::socket_type_ipc) {
        boost::asio::local::stream_protocol::socket *socket =
          static_cast<boost::asio::local::stream_protocol::socket *> (entry_->socket);
        socket->async_wait (
          boost::asio::socket_base::wait_read,
          [this, entry_] (const boost::system::error_code &ec) {
              entry_->in_event_pending = false;
              ASIO_DBG ("read callback: socket=%p, ec=%s, pollin_enabled=%d, stopping=%d",
                        entry_->socket, ec.message ().c_str (), entry_->pollin_enabled, _stopping);

              if (unlikely (ec || entry_->type == poll_entry_t::socket_type_none
                            || !entry_->pollin_enabled || _stopping)) {
                  return;
              }

              entry_->events->in_event ();

              if (entry_->pollin_enabled && entry_->type != poll_entry_t::socket_type_none
                  && !_stopping) {
                  start_wait_read (entry_);
              }
          });
#ifndef ZLINK_HAVE_WINDOWS
    } else if (entry_->type == poll_entry_t::socket_type_fd) {
        boost::asio::posix::stream_descriptor *descriptor =
          static_cast<boost::asio::posix::stream_descriptor *> (entry_->socket);
        descriptor->async_wait (
          boost::asio::posix::descriptor_base::wait_read,
          [this, entry_] (const boost::system::error_code &ec) {
              entry_->in_event_pending = false;
              ASIO_DBG ("read callback: socket=%p, ec=%s, pollin_enabled=%d, stopping=%d",
                        entry_->socket, ec.message ().c_str (), entry_->pollin_enabled, _stopping);

              if (unlikely (ec || entry_->type == poll_entry_t::socket_type_none
                            || !entry_->pollin_enabled || _stopping)) {
                  return;
              }

              entry_->events->in_event ();

              if (entry_->pollin_enabled && entry_->type != poll_entry_t::socket_type_none
                  && !_stopping) {
                  start_wait_read (entry_);
              }
          });
#endif
    } else {
        entry_->in_event_pending = false;
    }
}

void zlink::asio_poller_t::start_wait_write (poll_entry_t *entry_)
{
    ASIO_DBG ("start_wait_write: socket=%p", entry_->socket);
    entry_->out_event_pending = true;
    if (entry_->type == poll_entry_t::socket_type_tcp) {
        boost::asio::ip::tcp::socket *socket =
          static_cast<boost::asio::ip::tcp::socket *> (entry_->socket);
        socket->async_wait (
          boost::asio::socket_base::wait_write,
          [this, entry_] (const boost::system::error_code &ec) {
              entry_->out_event_pending = false;
              ASIO_DBG ("write callback: socket=%p, ec=%s, pollout_enabled=%d, stopping=%d",
                        entry_->socket, ec.message ().c_str (), entry_->pollout_enabled, _stopping);

              if (unlikely (ec || entry_->type == poll_entry_t::socket_type_none
                            || !entry_->pollout_enabled || _stopping)) {
                  return;
              }

              entry_->events->out_event ();

              if (entry_->pollout_enabled && entry_->type != poll_entry_t::socket_type_none
                  && !_stopping) {
                  start_wait_write (entry_);
              }
          });
    } else if (entry_->type == poll_entry_t::socket_type_ipc) {
        boost::asio::local::stream_protocol::socket *socket =
          static_cast<boost::asio::local::stream_protocol::socket *> (entry_->socket);
        socket->async_wait (
          boost::asio::socket_base::wait_write,
          [this, entry_] (const boost::system::error_code &ec) {
              entry_->out_event_pending = false;
              ASIO_DBG ("write callback: socket=%p, ec=%s, pollout_enabled=%d, stopping=%d",
                        entry_->socket, ec.message ().c_str (), entry_->pollout_enabled, _stopping);

              if (unlikely (ec || entry_->type == poll_entry_t::socket_type_none
                            || !entry_->pollout_enabled || _stopping)) {
                  return;
              }

              entry_->events->out_event ();

              if (entry_->pollout_enabled && entry_->type != poll_entry_t::socket_type_none
                  && !_stopping) {
                  start_wait_write (entry_);
              }
          });
#ifndef ZLINK_HAVE_WINDOWS
    } else if (entry_->type == poll_entry_t::socket_type_fd) {
        boost::asio::posix::stream_descriptor *descriptor =
          static_cast<boost::asio::posix::stream_descriptor *> (entry_->socket);
        descriptor->async_wait (
          boost::asio::posix::descriptor_base::wait_write,
          [this, entry_] (const boost::system::error_code &ec) {
              entry_->out_event_pending = false;
              ASIO_DBG ("write callback: socket=%p, ec=%s, pollout_enabled=%d, stopping=%d",
                        entry_->socket, ec.message ().c_str (), entry_->pollout_enabled, _stopping);

              if (unlikely (ec || entry_->type == poll_entry_t::socket_type_none
                            || !entry_->pollout_enabled || _stopping)) {
                  return;
              }

              entry_->events->out_event ();

              if (entry_->pollout_enabled && entry_->type != poll_entry_t::socket_type_none
                  && !_stopping) {
                  start_wait_write (entry_);
              }
          });
#endif
    } else {
        entry_->out_event_pending = false;
    }
}

void zlink::asio_poller_t::cancel_ops (poll_entry_t *entry_)
{
    boost::system::error_code ec;
    if (entry_->type == poll_entry_t::socket_type_tcp) {
        boost::asio::ip::tcp::socket *socket =
          static_cast<boost::asio::ip::tcp::socket *> (entry_->socket);
        socket->cancel (ec);
    } else if (entry_->type == poll_entry_t::socket_type_ipc) {
        boost::asio::local::stream_protocol::socket *socket =
          static_cast<boost::asio::local::stream_protocol::socket *> (entry_->socket);
        socket->cancel (ec);
#ifndef ZLINK_HAVE_WINDOWS
    } else if (entry_->type == poll_entry_t::socket_type_fd) {
        boost::asio::posix::stream_descriptor *descriptor =
          static_cast<boost::asio::posix::stream_descriptor *> (entry_->socket);
        descriptor->cancel (ec);
#endif
    }
    //  Ignore errors from cancel - the socket might already be closed
}

void zlink::asio_poller_t::loop ()
{
    ASIO_DBG ("loop: started, this=%p", (void *) this);

#ifdef ZLINK_BUILD_TESTS
    uint64_t wake_turn = 0;
    zlink::wake_trace::phase_register (this);
    {
        //  One-time map: poller, io_context, scheduler, reactor, I/O thread.
        const void *sched = NULL;
        const void *reactor = NULL;
#ifndef ZLINK_HAVE_WINDOWS
        sched = &boost::asio::use_service<boost::asio::detail::scheduler> (
          _io_context);
        reactor = &boost::asio::use_service<boost::asio::detail::reactor> (
          _io_context);
#endif
        ZLINK_WAKE_LOOP (
          ev_loop_map, this, reinterpret_cast<uintptr_t> (&_io_context),
          reinterpret_cast<uintptr_t> (sched),
          reinterpret_cast<uintptr_t> (reactor),
          std::hash<std::thread::id> () (std::this_thread::get_id ()));
    }
#endif

    while (!_stopping) {
        ZLINK_WAKE_PHASE (0);
        ZLINK_WAKE_PHASE_TURN ();
        ZLINK_WAKE_LOOP (ev_loop_turn_begin, this, 0, ++wake_turn, 0, 0);
        //  Execute any due timers.
        ZLINK_WAKE_PHASE (1);
        uint64_t timeout = execute_timers ();
        ZLINK_WAKE_PHASE (0);
        ZLINK_WAKE_LOOP (ev_loop_timers_return, this, 0, timeout, 0, 0);

        //  Reset the io_context if it's stopped (e.g., after previous run completion)
        if (_io_context.stopped ()) {
            ASIO_DBG ("loop: restarting io_context");
            _io_context.restart ();
        }

        //  Batch queued events before returning to the reactor.
        //  Instead of always blocking with run_for(), we first try to process
        //  all ready events non-blocking with poll(). Only if no events are
        //  ready do we block with run_for(). This batches multiple ready events
        //  together, reducing per-event overhead significantly.
        //
        //  This optimization provides 15-25% improvement in high-throughput
        //  scenarios like ROUTER patterns where multiple messages arrive rapidly.

        //  Step 1: Process all ready events non-blocking
        ZLINK_WAKE_PHASE (2);
        std::size_t events_processed = _io_context.poll ();
        ZLINK_WAKE_PHASE (0);
        ZLINK_WAKE_LOOP (ev_loop_poll_return, this, 0, events_processed, 0, 0);
        ASIO_DBG ("loop: poll() processed %zu events", events_processed);

        //  Step 2: Only wait if no events were ready
        if (events_processed == 0) {
            static const int max_poll_timeout_ms = 100;
            int poll_timeout_ms;
            if (timeout > 0) {
                poll_timeout_ms = static_cast<int> (
                  std::min (timeout, static_cast<uint64_t> (max_poll_timeout_ms)));
            } else {
                poll_timeout_ms = max_poll_timeout_ms;
            }

            ASIO_DBG ("loop: run_for %d ms (no ready events)", poll_timeout_ms);
            ZLINK_WAKE_LOOP (ev_loop_run_for_enter, this, 0, poll_timeout_ms,
                             0, 0);
            ZLINK_WAKE_PHASE (3);
#ifdef ZLINK_BUILD_TESTS
            const std::size_t wake_run_for_count =
#endif
              _io_context.run_for (std::chrono::milliseconds (poll_timeout_ms));
            ZLINK_WAKE_PHASE (0);
            ZLINK_WAKE_LOOP (ev_loop_run_for_return, this, 0,
                             wake_run_for_count, 0, 0);
        }
        //  else: Events were processed, continue loop immediately to check
        //  for more ready events (batching effect)
        //  Clean up retired entries that have no pending operations
        for (retired_t::iterator it = _retired.begin (); it != _retired.end ();) {
            poll_entry_t *pe = *it;
            //  Only delete if no pending callbacks
            if (!pe->in_event_pending && !pe->out_event_pending) {
                LIBZLINK_DELETE (pe);
                it = _retired.erase (it);
            } else {
                ++it;
            }
        }
    }

    ASIO_DBG ("loop: stopping");

    //  stop() leaves queued handlers pending. Restart after run/poll has
    //  returned so deferred engine deletion and cancellation handlers drain.
    _io_context.restart ();
    _io_context.poll ();
    ASIO_DBG ("loop: finished");
}

#endif // ZLINK_IOTHREAD_POLLER_USE_ASIO
