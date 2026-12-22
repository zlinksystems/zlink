/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include <new>

#include "utils/macros.hpp"
#include "core/io_thread.hpp"
#include "utils/err.hpp"
#include "core/ctx.hpp"

zlink::io_thread_t::io_thread_t (ctx_t *ctx_, uint32_t tid_) :
    object_t (ctx_, tid_),
    _poller (NULL)
#if defined ZLINK_HAVE_LINUX
    ,
    _mailbox_handle (NULL),
    _started (false)
#endif
{
    _poller = new (std::nothrow) poller_t (ctx_->thread_context ());
    alloc_assert (_poller);
#if defined ZLINK_HAVE_LINUX
    const fd_t fd = _mailbox.get_fd ();
    if (fd != retired_fd) {
        _mailbox_handle = _poller->add_fd (fd, this);
        if (_mailbox_handle)
            _poller->set_pollin (_mailbox_handle);
    }
#else
    _mailbox.set_io_context (&_poller->get_io_context (), &io_thread_t::mailbox_handler, this,
                             NULL);
    _mailbox.schedule_if_needed ();
#endif
}

zlink::io_thread_t::~io_thread_t ()
{
#if defined ZLINK_HAVE_LINUX
    if (!_started && _poller && _mailbox_handle) {
        _poller->rm_fd (_mailbox_handle);
        _mailbox_handle = NULL;
    }
#endif
    LIBZLINK_DELETE (_poller);
}

bool zlink::io_thread_t::valid () const
{
#if defined ZLINK_HAVE_LINUX
    return _mailbox.valid () && _mailbox_handle != NULL;
#else
    return _mailbox.valid ();
#endif
}

void zlink::io_thread_t::start ()
{
    char name[16] = "";
    snprintf (name, sizeof (name), "IO/%u", get_tid () - zlink::ctx_t::reaper_tid - 1);
#if defined ZLINK_HAVE_LINUX
    _started = true;
#endif
    //  Start the underlying I/O thread.
    _poller->start (name);
}

void zlink::io_thread_t::stop ()
{
    send_stop ();
}

zlink::mailbox_t *zlink::io_thread_t::get_mailbox ()
{
    return &_mailbox;
}

#ifdef ZLINK_BUILD_TESTS
bool zlink::io_thread_t::test_uses_fd_mailbox_wake () const
{
#if defined ZLINK_HAVE_LINUX
    return _mailbox_handle != NULL;
#else
    return false;
#endif
}
#endif

int zlink::io_thread_t::get_load () const
{
    return _poller->get_load ();
}

void zlink::io_thread_t::in_event ()
{
    process_mailbox ();
}

void zlink::io_thread_t::process_mailbox ()
{
    //  Drain all currently queued commands so teardown and ownership handoff
    //  progress cannot be stranded behind an arbitrary per-tick limit.
#if defined ZLINK_HAVE_LINUX
    command_t cmd;
    int rc = _mailbox.recv (&cmd, 0);

    while (rc == 0 || errno == EINTR) {
        if (rc == 0)
            cmd.destination->process_command (cmd);
        rc = _mailbox.recv (&cmd, 0);
    }

    errno_assert (rc != 0 && errno == EAGAIN);
#else
    do {
        command_t cmd;
        int rc = _mailbox.recv (&cmd, 0);

        while (rc == 0 || errno == EINTR) {
            if (rc == 0)
                cmd.destination->process_command (cmd);
            rc = _mailbox.recv (&cmd, 0);
        }

        errno_assert (rc != 0 && errno == EAGAIN);
    } while (_mailbox.reschedule_if_needed ());
#endif
}

void zlink::io_thread_t::out_event ()
{
    //  We are never polling for POLLOUT here. This function is never called.
    zlink_assert (false);
}

void zlink::io_thread_t::timer_event (int)
{
    //  No timers here. This function is never called.
    zlink_assert (false);
}

zlink::poller_t *zlink::io_thread_t::get_poller () const
{
    zlink_assert (_poller);
    return _poller;
}

boost::asio::io_context &zlink::io_thread_t::get_io_context () const
{
    zlink_assert (_poller);
    return _poller->get_io_context ();
}

void zlink::io_thread_t::process_stop ()
{
#if defined ZLINK_HAVE_LINUX
    if (_mailbox_handle) {
        _poller->rm_fd (_mailbox_handle);
        _mailbox_handle = NULL;
    }
#endif
    _poller->stop ();
}

#if !defined ZLINK_HAVE_LINUX
void zlink::io_thread_t::mailbox_handler (void *arg_)
{
    io_thread_t *self = static_cast<io_thread_t *> (arg_);
    self->process_mailbox ();
}
#endif
