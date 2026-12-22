/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include <vector>

#include "core/ctx.hpp"
#include "sockets/common/socket_base.hpp"
#include "utils/err.hpp"
#include "utils/fork_generation.hpp"

void zlink::ctx_t::teardown_runtime ()
{
    _runtime_resources.teardown (*this, _socket_registry);
}

bool zlink::ctx_t::begin_shutdown_locked (bool allow_fork_cleanup_)
{
    if (_starting) {
        _terminating = true;
        return false;
    }

#ifdef HAVE_FORK
    if (allow_fork_cleanup_
        && _fork_generation != fork_generation::current ()) {
        std::vector<socket_base_t *> sockets;
        _socket_registry.collect_sockets (&sockets);
        for (std::vector<socket_base_t *>::size_type i = 0, size = sockets.size (); i != size; ++i)
            sockets[i]->get_mailbox ()->forked ();
        _term_mailbox.forked ();
    }
#else
    LIBZLINK_UNUSED (allow_fork_cleanup_);
#endif

    const bool restarted = _terminating;
    _terminating = true;
    if (restarted) {
        //  Stopping the reaper twice is harmless; leaving it running once the
        //  last socket is gone would block termination.
        if (_socket_registry.empty ())
            _runtime_resources.stop_reaper ();
        return true;
    }

    debug_dump_sockets_locked ("terminate-before-stop");
    std::vector<socket_base_t *> sockets;
    _socket_registry.collect_sockets (&sockets);
    // As in auto-HWM collection, retain socket lifetimes while the registry
    // proves membership, then drop the registry lock before entering any
    // socket. Monitor teardown may wait for its worker or process a peer's
    // mailbox, both of which may need this context registry.
    for (size_t i = 0; i < sockets.size (); ++i) {
        if (sockets[i] && !sockets[i]->try_inc_mailbox_ref ())
            sockets[i] = NULL;
    }
    _slot_sync.unlock ();
    try {
        //  Publish termination on every socket before any teardown work.
        //  stop_monitor() may wait for a monitor worker or process a peer's
        //  mailbox, and until this store lands a blocking send or receive
        //  keeps running as if the context were still alive - a receive
        //  draining buffered input can consume all of it in that window.
        for (size_t i = 0; i < sockets.size (); ++i) {
            if (sockets[i])
                sockets[i]->publish_ctx_terminated ();
        }
        for (size_t i = 0; i < sockets.size (); ++i) {
            if (sockets[i])
                sockets[i]->stop_monitor (false);
        }
        for (size_t i = 0; i < sockets.size (); ++i) {
            if (sockets[i])
                sockets[i]->stop ();
        }
    } catch (...) {
        for (size_t i = 0; i < sockets.size (); ++i) {
            if (sockets[i])
                sockets[i]->dec_mailbox_ref ();
        }
        _slot_sync.lock ();
        throw;
    }
    for (size_t i = 0; i < sockets.size (); ++i) {
        if (sockets[i])
            sockets[i]->dec_mailbox_ref ();
    }
    _slot_sync.lock ();
    if (_socket_registry.empty ())
        _runtime_resources.stop_reaper ();

    return true;
}

void zlink::ctx_t::wait_for_reaper_done ()
{
    command_t cmd;
    //  A blocking mailbox receive still reports EAGAIN for a wake that
    //  carried no command: the signaler and the command pipe are separate
    //  objects, so a stale or coalesced edge can outlive its command. A signal
    //  reports EINTR. Neither is a termination result - keep waiting for the
    //  one reaper acknowledgement this mailbox exists to deliver.
    while (true) {
        const int rc = _term_mailbox.recv (&cmd, -1);
        if (rc == 0)
            break;
        errno_assert (errno == EAGAIN || errno == EINTR);
    }
    zlink_assert (cmd.type == command_t::done);
}
