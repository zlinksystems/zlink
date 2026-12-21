/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO

#include "engine/asio/asio_poller.hpp"
#include "utils/likely.hpp"

#include <algorithm>
#include <new>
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
    _io_context (1),
    _work_guard (boost::asio::make_work_guard (_io_context)),
    _stopping (false),
    _mailbox_drain_fn (NULL),
    _mailbox_drain_arg (NULL),
    _mailbox (NULL)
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

void zlink::asio_poller_t::set_mailbox_drain_hook (void (*drain_fn_) (void *),
                                                    void *arg_, mailbox_t *mailbox_)
{
    _mailbox_drain_fn = drain_fn_;
    _mailbox_drain_arg = arg_;
    _mailbox = mailbox_;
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

    static const uint64_t max_poll_timeout_ms = 100;
    while (!_stopping) {
        if (_mailbox && _mailbox->try_consume_io_pending () && _mailbox_drain_fn)
            _mailbox_drain_fn (_mailbox_drain_arg);
        //  Alternate timer and Asio handlers so a ready queue or an
        //  immediately re-registered timer cannot prevent the other from running.
        execute_one_timer ();

        const std::size_t polled = !_stopping ? _io_context.poll_one () : 0;
        if (_mailbox && _mailbox->try_consume_io_pending () && _mailbox_drain_fn) {
            _mailbox_drain_fn (_mailbox_drain_arg);
            continue;
        }
        if (!_stopping && polled == 0) {
            if (_io_context.stopped ())
                _io_context.restart ();

            //  The timer callback may have changed the next deadline.
            const uint64_t timeout = std::min (next_timer_delay_ms (), max_poll_timeout_ms);
            if (timeout != 0) {
                ASIO_DBG ("loop: run_one_for %d ms", static_cast<int> (timeout));
                if (!_mailbox || _mailbox->begin_io_sleep ()) {
                    _io_context.run_one_for (std::chrono::milliseconds (timeout));
                    if (_mailbox)
                        _mailbox->end_io_sleep ();
                } else {
                    _mailbox->end_io_sleep ();
                    if (_mailbox->try_consume_io_pending () && _mailbox_drain_fn)
                        _mailbox_drain_fn (_mailbox_drain_arg);
                }
            }
        }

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
    if (_mailbox && _mailbox->try_consume_io_pending () && _mailbox_drain_fn)
        _mailbox_drain_fn (_mailbox_drain_arg);
    ASIO_DBG ("loop: finished");
}

#endif // ZLINK_IOTHREAD_POLLER_USE_ASIO
