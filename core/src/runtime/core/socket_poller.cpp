/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include "core/socket_poller.hpp"
#include "core/poller_test_hook.hpp"
#include "core/mailbox.hpp"
#include "utils/err.hpp"
#include "utils/polling_util.hpp"
#include "utils/macros.hpp"

#include <limits.h>

// compare elements to value
template <class It, class T, class Pred>
static It find_if2 (It b_, It e_, const T &value, Pred pred)
{
    for (; b_ != e_; ++b_) {
        if (pred (*b_, value)) {
            break;
        }
    }
    return b_;
}

zlink::socket_poller_t::socket_poller_t (
  output_readiness_t output_readiness_) :
    _tag (0xCAFEBABE),
    _output_readiness (output_readiness_)
#if defined ZLINK_HAVE_WINDOWS
    ,
    _windows_signaler (true),
    _windows_signaler_active (false)
#endif
    ,
    _socket_signaler (NULL),
    _socket_signaler_active (false)
#if defined ZLINK_POLL_BASED_ON_POLL
    ,
    _socket_signaler_pollfd_index (-1)
#endif
#if defined ZLINK_POLL_BASED_ON_POLL
    ,
    _pollfds (_inline_pollfds),
    _pollfds_capacity (ZLINK_POLLITEMS_DFLT)
#elif defined ZLINK_POLL_BASED_ON_SELECT
    ,
    _max_fd (0)
#endif
{
    rebuild ();
}

zlink::socket_poller_t::~socket_poller_t ()
{
#if defined ZLINK_HAVE_WINDOWS
    if (_windows_signaler_active) {
        for (items_t::iterator it = _items.begin (), end = _items.end (); it != end; ++it) {
            if (it->socket)
                static_cast<mailbox_t *> (it->socket->get_mailbox ())->remove_signaler (
                  &_windows_signaler);
        }
        _windows_signaler_active = false;
    }
    _windows_signaler.reset_event ();
#endif
    unregister_socket_notifications ();
    drain_socket_signaler ();
    delete _socket_signaler;
    _socket_signaler = NULL;

    //  Mark the socket_poller as dead
    _tag = 0xdeadbeef;

#if defined ZLINK_POLL_BASED_ON_POLL
    if (_pollfds != _inline_pollfds) {
        free (_pollfds);
        _pollfds = _inline_pollfds;
    }
#endif
}

bool zlink::socket_poller_t::check_tag () const
{
    return _tag == 0xCAFEBABE;
}

int zlink::socket_poller_t::signaler_fd (fd_t *fd_) const
{
    (void) fd_;
    errno = EINVAL;
    return -1;
}

void zlink::socket_poller_t::reserve (size_t items_)
{
    if (items_ > _items.capacity ())
        _items.reserve (items_);
}

int zlink::socket_poller_t::add (socket_base_t *socket_, void *user_data_, short events_)
{
    if (find_socket_item (socket_) != _items.end ()) {
        errno = EEXIST;
        return -1;
    }
    return add_item (socket_, 0, user_data_, events_);
}

int zlink::socket_poller_t::add_fd (fd_t fd_, void *user_data_, short events_)
{
    if (find_fd_item (fd_) != _items.end ()) {
        errno = EEXIST;
        return -1;
    }
    return add_item (NULL, fd_, user_data_, events_);
}

int zlink::socket_poller_t::add_item (socket_base_t *socket_,
                                      fd_t fd_,
                                      void *user_data_,
                                      short events_)
{
    const item_t item = {socket_, fd_, user_data_, events_, false,
                         false, false, false
#if defined ZLINK_POLL_BASED_ON_POLL
                         ,
                         -1
#endif
    };
    try {
        _items.push_back (item);
    }
    catch (const std::bad_alloc &) {
        errno = ENOMEM;
        return -1;
    }
    _need_rebuild = true;

    return 0;
}

int zlink::socket_poller_t::modify (const socket_base_t *socket_, short events_)
{
    return modify_item_events (find_socket_item (socket_), events_);
}

int zlink::socket_poller_t::modify_user_data (const socket_base_t *socket_, void *user_data_)
{
    return modify_item_user_data (find_socket_item (socket_), user_data_);
}


int zlink::socket_poller_t::modify_fd (fd_t fd_, short events_)
{
    return modify_item_events (find_fd_item (fd_), events_);
}

int zlink::socket_poller_t::modify_fd_user_data (fd_t fd_, void *user_data_)
{
    return modify_item_user_data (find_fd_item (fd_), user_data_);
}


int zlink::socket_poller_t::remove (socket_base_t *socket_)
{
    return remove_item (find_socket_item (socket_));
}

int zlink::socket_poller_t::remove_fd (fd_t fd_)
{
    return remove_item (find_fd_item (fd_));
}

zlink::socket_poller_t::items_t::iterator
zlink::socket_poller_t::find_socket_item (const socket_base_t *socket_)
{
    return find_if2 (_items.begin (), _items.end (), socket_, &is_socket);
}

zlink::socket_poller_t::items_t::iterator zlink::socket_poller_t::find_fd_item (fd_t fd_)
{
    return find_if2 (_items.begin (), _items.end (), fd_, &is_fd);
}

int zlink::socket_poller_t::modify_item_events (items_t::iterator it_, short events_)
{
    if (it_ == _items.end ()) {
        errno = ENOENT;
        return -1;
    }

    if (it_->events == events_)
        return 0;

    it_->events = events_;
    _need_rebuild = true;

    return 0;
}

int zlink::socket_poller_t::modify_item_user_data (items_t::iterator it_, void *user_data_)
{
    if (it_ == _items.end ()) {
        errno = ENOENT;
        return -1;
    }

    it_->user_data = user_data_;
    return 0;
}

int zlink::socket_poller_t::remove_item (items_t::iterator it_)
{
    if (it_ == _items.end ()) {
        errno = ENOENT;
        return -1;
    }

#if defined ZLINK_HAVE_WINDOWS
    if (_windows_signaler_active && it_->socket) {
        static_cast<mailbox_t *> (it_->socket->get_mailbox ())->remove_signaler (
          &_windows_signaler);
    } else if (it_->socket) {
        unregister_socket_notification (*it_);
    }
#else
    if (it_->socket)
        unregister_socket_notification (*it_);
#endif

    _items.erase (it_);
    _need_rebuild = true;

    return 0;
}

//  Stage 1 (plan 7.1) restored each POSIX socket's mailbox descriptor because
//  zlink_poll() builds a fresh poller per call: registering every socket on a
//  poller-owned signaler cost two mailbox-mutex trips per item plus an eventfd
//  create/close. Keep that fast path for the first poller on a mailbox. Only a
//  concurrently registered poller needs its own lazily-created wake channel.

int zlink::socket_poller_t::rebuild ()
{
#if defined ZLINK_HAVE_WINDOWS
    if (_windows_signaler_active) {
        for (items_t::iterator it = _items.begin (), end = _items.end (); it != end; ++it) {
            if (it->socket)
                static_cast<mailbox_t *> (it->socket->get_mailbox ())->remove_signaler (
                  &_windows_signaler);
        }
        _windows_signaler_active = false;
        _windows_signaler.reset_event ();
    }
#endif
    unregister_socket_notifications ();
    drain_socket_signaler ();

    _pollset_size = 0;
    _need_rebuild = false;

    bool socket_only = true;
    size_t socket_wait_count = 0;
    for (items_t::iterator it = _items.begin (), end = _items.end ();
         it != end; ++it) {
        if (!waits_on (*it))
            continue;
        ++_pollset_size;
        if (it->socket)
            ++socket_wait_count;
        if (!it->socket)
            socket_only = false;
    }

#if defined ZLINK_HAVE_WINDOWS
    if (_pollset_size > 0 && socket_only) {
        for (items_t::iterator it = _items.begin (), end = _items.end (); it != end; ++it) {
            if (waits_on (*it)
                && static_cast<mailbox_t *> (it->socket->get_mailbox ())
                     ->add_signaler (&_windows_signaler)
                     != 0) {
                for (items_t::iterator added = _items.begin (); added != it;
                     ++added) {
                    if (waits_on (*added))
                        static_cast<mailbox_t *> (
                          added->socket->get_mailbox ())
                          ->remove_signaler (&_windows_signaler);
                }
                _pollset_size = 0;
                _need_rebuild = true;
                return -1;
            }
        }
        _windows_signaler_active = true;
        return 0;
    }
#else
    LIBZLINK_UNUSED (socket_only);
#endif

    for (items_t::iterator it = _items.begin (), end = _items.end (); it != end; ++it) {
        if (!it->socket || !waits_on (*it))
            continue;

        mailbox_t *const mailbox =
          static_cast<mailbox_t *> (it->socket->get_mailbox ());
        // Keep 1-2 socket pollers (e.g. single-socket and data+completion pairs)
        // on direct primary descriptors; switch multi-socket pollers (3+) to the
        // shared coalescing signaler to avoid per-socket eventfd write storms.
        const size_t shared_signaler_socket_threshold = 3;
        if (socket_wait_count >= shared_signaler_socket_threshold) {
            if (!ensure_socket_signaler () || !_socket_signaler->valid ()) {
                const int saved_errno = errno ? errno : EMFILE;
                unregister_socket_notifications ();
                errno = saved_errno;
                _need_rebuild = true;
                return -1;
            }
            if (mailbox->add_signaler (_socket_signaler) != 0) {
                const int saved_errno = errno;
                unregister_socket_notifications ();
                errno = saved_errno;
                _need_rebuild = true;
                return -1;
            }
            it->secondary_notification = true;
            it->primary_notification = false;
            _socket_signaler_active = true;
            continue;
        }
        {
            // Serialize the transfer of primary ACK ownership with EVENTS.
            socket_lifecycle_coordinator_t &lifecycle = it->socket->lifecycle_coordinator ();
            const socket_public_api_lock_scope_t turn (
              lifecycle, !lifecycle.public_api_sync_owned_by_current_thread ());
            it->primary_notification = mailbox->acquire_poller_notification ();
            it->poller_notification_acquired = true;
        }
        if (it->primary_notification)
            continue;

        if (!ensure_socket_signaler () || !_socket_signaler->valid ()) {
            const int saved_errno = errno ? errno : EMFILE;
            unregister_socket_notifications ();
            errno = saved_errno;
            _need_rebuild = true;
            return -1;
        }
        if (mailbox->add_signaler (_socket_signaler) != 0) {
            const int saved_errno = errno;
            unregister_socket_notifications ();
            errno = saved_errno;
            _need_rebuild = true;
            return -1;
        }
        it->secondary_notification = true;
        _socket_signaler_active = true;
    }

#if defined ZLINK_POLL_BASED_ON_POLL
    if (_pollset_size == 0)
        return 0;

    if (ensure_pollfds_capacity (static_cast<size_t> (_pollset_size)) != 0) {
        _need_rebuild = true;
        return -1;
    }

    int item_nbr = 0;

    _socket_signaler_pollfd_index = -1;
    if (_socket_signaler_active) {
        _socket_signaler_pollfd_index = item_nbr;
        _pollfds[item_nbr].fd = _socket_signaler->get_fd ();
        _pollfds[item_nbr].events = POLLIN;
        _pollfds[item_nbr].revents = 0;
        ++item_nbr;
    }

    for (items_t::iterator it = _items.begin (), end = _items.end (); it != end; ++it) {
        if (waits_on (*it)) {
            if (it->socket) {
                if (it->secondary_notification)
                    continue;
                if (!it->primary_notification)
                    continue;
                // The registration pin keeps the mailbox and its FD alive.
                _pollfds[item_nbr].fd =
                  static_cast<mailbox_t *> (it->socket->get_mailbox ())->get_fd ();
                _pollfds[item_nbr].events = POLLIN;
                _pollfds[item_nbr].revents = 0;
                it->pollfd_index = item_nbr;
                item_nbr++;
            } else {
                _pollfds[item_nbr].fd = it->fd;
                _pollfds[item_nbr].events = (it->events & ZLINK_POLLIN ? POLLIN : 0)
                                            | (it->events & ZLINK_POLLOUT ? POLLOUT : 0)
                                            | (it->events & ZLINK_POLLPRI ? POLLPRI : 0);
                _pollfds[item_nbr].revents = 0;
                it->pollfd_index = item_nbr;
                item_nbr++;
            }
        }
    }

    // Secondary socket registrations share a single descriptor.
    _pollset_size = static_cast<int> (item_nbr);

#elif defined ZLINK_POLL_BASED_ON_SELECT

    //  Ensure we do not attempt to select () on more than FD_SETSIZE
    //  file descriptors.
    zlink_assert (_items.size () <= FD_SETSIZE);

    _pollset_in.resize (_items.size ());
    _pollset_out.resize (_items.size ());
    _pollset_err.resize (_items.size ());

    FD_ZERO (_pollset_in.get ());
    FD_ZERO (_pollset_out.get ());
    FD_ZERO (_pollset_err.get ());

    _max_fd = 0;

    if (_socket_signaler_active) {
        const zlink::fd_t socket_signaler_fd = _socket_signaler->get_fd ();
        FD_SET (socket_signaler_fd, _pollset_in.get ());
        if (_max_fd < socket_signaler_fd)
            _max_fd = socket_signaler_fd;
    }

    //  Build the fd_sets for passing to select ().
    for (items_t::iterator it = _items.begin (), end = _items.end (); it != end; ++it) {
        if (waits_on (*it)) {
            if (it->socket) {
                if (it->secondary_notification)
                    continue;
                if (!it->primary_notification)
                    continue;
                it->fd = static_cast<mailbox_t *> (it->socket->get_mailbox ())->get_fd ();
                FD_SET (it->fd, _pollset_in.get ());
                if (_max_fd < it->fd)
                    _max_fd = it->fd;
            }
            //  Else, the poll item is a raw file descriptor. Convert the poll item
            //  events to the appropriate fd_sets.
            else {
                if (it->events & ZLINK_POLLIN)
                    FD_SET (it->fd, _pollset_in.get ());
                if (it->events & ZLINK_POLLOUT)
                    FD_SET (it->fd, _pollset_out.get ());
                if (it->events & ZLINK_POLLERR)
                    FD_SET (it->fd, _pollset_err.get ());
                if (_max_fd < it->fd)
                    _max_fd = it->fd;

            }
        }
    }

#endif

    return 0;
}

#if defined ZLINK_POLL_BASED_ON_POLL
int zlink::socket_poller_t::ensure_pollfds_capacity (size_t capacity_)
{
    if (capacity_ <= _pollfds_capacity)
        return 0;

    pollfd *const pollfds =
      static_cast<pollfd *> (malloc (capacity_ * sizeof (pollfd)));
    if (!pollfds) {
        errno = ENOMEM;
        return -1;
    }

    if (_pollfds != _inline_pollfds)
        free (_pollfds);
    _pollfds = pollfds;
    _pollfds_capacity = capacity_;
    return 0;
}
#endif

zlink::signaler_t *zlink::socket_poller_t::ensure_socket_signaler ()
{
    if (!_socket_signaler) {
#if defined ZLINK_HAVE_WINDOWS
        _socket_signaler = new (std::nothrow) signaler_t (false, true);
#else
        _socket_signaler = new (std::nothrow) signaler_t (true);
#endif
        if (!_socket_signaler)
            errno = ENOMEM;
    }
    if (_socket_signaler && !_socket_signaler->valid ())
        errno = EMFILE;
    return _socket_signaler;
}

void zlink::socket_poller_t::unregister_socket_notification (item_t &item_)
{
    if (!item_.socket
        || (!item_.primary_notification && !item_.secondary_notification
            && !item_.poller_notification_acquired))
        return;

    mailbox_t *const mailbox =
      static_cast<mailbox_t *> (item_.socket->get_mailbox ());
    if (item_.secondary_notification) {
        zlink_assert (_socket_signaler);
        mailbox->remove_signaler (_socket_signaler);
        item_.secondary_notification = false;
    }
    if (item_.poller_notification_acquired) {
        mailbox->release_poller_notification (item_.primary_notification);
        item_.poller_notification_acquired = false;
    }
    item_.primary_notification = false;
}

void zlink::socket_poller_t::unregister_socket_notifications ()
{
    for (items_t::iterator it = _items.begin (), end = _items.end (); it != end; ++it) {
        if (it->socket)
            unregister_socket_notification (*it);
    }
    _socket_signaler_active = false;
}

void zlink::socket_poller_t::drain_socket_signaler ()
{
    if (!_socket_signaler)
        return;
    const int saved_errno = errno;
    while (_socket_signaler->recv_failable () == 0) {
    }
    errno = saved_errno;
}

void zlink::socket_poller_t::zero_trail_events (zlink::socket_poller_t::event_t *events_,
                                                int n_events_,
                                                int found_)
{
    for (int i = found_; i < n_events_; ++i) {
        events_[i].socket = NULL;
        events_[i].fd = zlink::retired_fd;
        events_[i].user_data = NULL;
        events_[i].events = 0;
    }
}

int zlink::socket_poller_t::collect_socket_event (item_t &item_, event_t *event_)
{
    if (item_.terminal_event_delivered)
        return 0;

    uint32_t events;
    const int get_events_rc = item_.socket->get_events_for_poller (
      item_.events, &events,
      _output_readiness == transport_output_readiness,
      item_.primary_notification);
    if (get_events_rc == -1) {
        return -1;
    }

    if (events & ZLINK_POLLERR) {
        //  The socket reported its last event; the next wait no longer waits
        //  on it.
        item_.terminal_event_delivered = true;
        _need_rebuild = true;
        event_->socket = item_.socket;
        event_->fd = zlink::retired_fd;
        event_->user_data = item_.user_data;
        event_->events = ZLINK_POLLERR;
        return 1;
    }

    if (!(item_.events & events))
        return 0;

    event_->socket = item_.socket;
    event_->fd = zlink::retired_fd;
    event_->user_data = item_.user_data;
    event_->events = item_.events & events;
    return 1;
}

int zlink::socket_poller_t::check_socket_events (zlink::socket_poller_t::event_t *events_,
                                                 int n_events_)
{
    int found = 0;
    for (items_t::iterator it = _items.begin (), end = _items.end ();
         it != end && found < n_events_; ++it) {
        if (!it->socket)
            continue;

        const int socket_event = collect_socket_event (*it, &events_[found]);
        if (socket_event == -1)
            return -1;
        if (socket_event > 0)
            ++found;
    }
    return found;
}

#if defined ZLINK_POLL_BASED_ON_POLL
void zlink::socket_poller_t::acknowledge_primary_notifications ()
#elif defined ZLINK_POLL_BASED_ON_SELECT
void zlink::socket_poller_t::acknowledge_primary_notifications (fd_set &inset_)
#endif
#if defined ZLINK_POLL_BASED_ON_POLL || defined ZLINK_POLL_BASED_ON_SELECT
{
    for (const item_t &item : _items) {
        // A registration that already reported its final POLLERR is not in this
        // wait's descriptor set, so it has no current result to acknowledge.
        if (!item.primary_notification || !waits_on (item))
            continue;
#if defined ZLINK_POLL_BASED_ON_POLL
        if (!(_pollfds[item.pollfd_index].revents & POLLIN))
#else
        if (!FD_ISSET (item.fd, &inset_))
#endif
            continue;
        static_cast<mailbox_t *> (item.socket->get_mailbox ())->drain_primary_signaler ();
    }
}
#endif

#if defined ZLINK_POLL_BASED_ON_POLL
int zlink::socket_poller_t::check_events (zlink::socket_poller_t::event_t *events_, int n_events_)
#elif defined ZLINK_POLL_BASED_ON_SELECT
int zlink::socket_poller_t::check_events (zlink::socket_poller_t::event_t *events_,
                                          int n_events_,
                                          fd_set &inset_,
                                          fd_set &outset_,
                                          fd_set &errset_)
#endif
{
    int found = 0;
    for (items_t::iterator it = _items.begin (), end = _items.end ();
         it != end && found < n_events_; ++it) {
        // Socket readiness is logical, independent of the descriptor result.
        if (it->socket) {
            const int socket_event = collect_socket_event (*it, &events_[found]);
            if (socket_event == -1)
                return -1;
            if (socket_event > 0)
                ++found;
        }
        //  Else, the poll item is a raw file descriptor, simply convert
        //  the events to zlink_pollitem_t-style format.
        else if (it->events) {
#if defined ZLINK_POLL_BASED_ON_POLL
            zlink_assert (it->pollfd_index >= 0);
            const short revents = _pollfds[it->pollfd_index].revents;
            short events = 0;

            if (revents & POLLIN)
                events |= ZLINK_POLLIN;
            if (revents & POLLOUT)
                events |= ZLINK_POLLOUT;
            if (revents & POLLPRI)
                events |= ZLINK_POLLPRI;
            if (revents & ~(POLLIN | POLLOUT | POLLPRI))
                events |= ZLINK_POLLERR;

#elif defined ZLINK_POLL_BASED_ON_SELECT

            short events = 0;

            if (FD_ISSET (it->fd, &inset_))
                events |= ZLINK_POLLIN;
            if (FD_ISSET (it->fd, &outset_))
                events |= ZLINK_POLLOUT;
            if (FD_ISSET (it->fd, &errset_))
                events |= ZLINK_POLLERR;
#endif //POLL_SELECT

            if (events) {
                events_[found].socket = NULL;
                events_[found].fd = it->fd;
                events_[found].user_data = it->user_data;
                events_[found].events = events;
                ++found;
            }
        }
    }

    return found;
}

int zlink::socket_poller_t::wait (zlink::socket_poller_t::event_t *events_,
                                  int n_events_,
                                  long timeout_)
{
    if (_need_rebuild) {
        const int rc = rebuild ();
        if (rc == -1)
            return -1;
    }

    if (unlikely (_pollset_size == 0)) {
        //  A terminal socket can be omitted from the descriptor set during
        //  rebuild(), while still having a final logical event to report.
        //  Match the regular polling loops by checking socket state before
        //  treating an empty descriptor set as a timeout.
        const int socket_events = check_socket_events (events_, n_events_);
        if (socket_events) {
            if (socket_events > 0)
                zero_trail_events (events_, n_events_, socket_events);
            return socket_events;
        }
        //  No registration can become ready (see waits_on), so the wait
        //  never sleeps. This matches zlink_poll with no items.
        errno = 0;
        return 0;
    }

#if defined ZLINK_HAVE_WINDOWS
    if (_windows_signaler_active) {
        zlink::clock_t clock;
        uint64_t now = 0;
        uint64_t end = 0;

        while (true) {
            const int socket_events = check_socket_events (events_, n_events_);
            if (socket_events) {
                if (socket_events > 0)
                    zero_trail_events (events_, n_events_, socket_events);
                return socket_events;
            }

            int timeout;
            if (timeout_ == 0)
                timeout = 0;
            else if (timeout_ < 0)
                timeout = -1;
            else {
                if (end == 0) {
                    now = clock.now_ms ();
                    end = now + timeout_;
                }
                const uint64_t remaining = end > now ? end - now : 0;
                timeout = static_cast<int> (std::min<uint64_t> (remaining, INT_MAX));
            }

            const int rc = _windows_signaler.wait (timeout);
            if (rc == -1 && errno != EAGAIN)
                return -1;

            const int found = check_socket_events (events_, n_events_);
            if (found) {
                if (found > 0)
                    zero_trail_events (events_, n_events_, found);
                return found;
            }

            if (timeout_ == 0)
                break;
            if (timeout_ > 0) {
                now = clock.now_ms ();
                if (now >= end)
                    break;
            }
        }
        return 0;
    }
#endif

#if defined ZLINK_POLL_BASED_ON_POLL
    zlink::clock_t clock;
    uint64_t now = 0;
    uint64_t end = 0;

    while (true) {
        const int socket_events = check_socket_events (events_, n_events_);
        if (socket_events) {
            if (socket_events > 0)
                zero_trail_events (events_, n_events_, socket_events);
            return socket_events;
        }

        int timeout;
        if (timeout_ == 0)
            timeout = 0;
        else if (timeout_ < 0)
            timeout = -1;
        else {
            if (end == 0) {
                now = clock.now_ms ();
                end = now + timeout_;
            }
            const uint64_t remaining = end > now ? end - now : 0;
            timeout = static_cast<int> (std::min<uint64_t> (remaining, INT_MAX));
        }

        //  Wait for events. A signal ends only this system wait; the loop
        //  resumes it with what is left of the original deadline.
#if defined ZLINK_BUILD_TESTS && defined ZLINK_HAVE_EVENTFD
        test_poller_phase (poller_test_phase_t::before_kernel_wait);
#endif
        const int rc = poll (_pollfds, _pollset_size, timeout);
        if (rc == -1)
            errno_assert (errno == EINTR);
        else {
#if defined ZLINK_BUILD_TESTS && defined ZLINK_HAVE_EVENTFD
            if (rc > 0)
                test_poller_phase (poller_test_phase_t::before_primary_ack);
#endif
            if (_socket_signaler_pollfd_index >= 0
                && (_pollfds[_socket_signaler_pollfd_index].revents & POLLIN))
                drain_socket_signaler ();

            if (rc > 0) {
                acknowledge_primary_notifications ();
#if defined ZLINK_BUILD_TESTS && defined ZLINK_HAVE_EVENTFD
                test_poller_phase (poller_test_phase_t::after_primary_ack);
#endif
            }

            // Recheck readiness after ACK, including after a successful poll(0).
            const int found = check_events (events_, n_events_);
            if (found) {
                if (found > 0)
                    zero_trail_events (events_, n_events_, found);
                return found;
            }
        }

        if (timeout_ == 0)
            break;
        if (timeout_ > 0) {
            now = clock.now_ms ();
            if (now >= end)
                break;
        }
    }
    return 0;

#elif defined ZLINK_POLL_BASED_ON_SELECT

    zlink::clock_t clock;
    uint64_t now = 0;
    uint64_t end = 0;

    optimized_fd_set_t inset (_pollset_size);
    optimized_fd_set_t outset (_pollset_size);
    optimized_fd_set_t errset (_pollset_size);

    while (true) {
        const int socket_events = check_socket_events (events_, n_events_);
        if (socket_events) {
            if (socket_events > 0)
                zero_trail_events (events_, n_events_, socket_events);
            return socket_events;
        }

        timeval timeout;
        timeval *ptimeout;
        if (timeout_ == 0) {
            timeout.tv_sec = 0;
            timeout.tv_usec = 0;
            ptimeout = &timeout;
        } else if (timeout_ < 0)
            ptimeout = NULL;
        else {
            if (end == 0) {
                now = clock.now_ms ();
                end = now + timeout_;
            }
            const uint64_t remaining = end > now ? end - now : 0;
            timeout.tv_sec = static_cast<long> (remaining / 1000);
            timeout.tv_usec = static_cast<long> (remaining % 1000 * 1000);
            ptimeout = &timeout;
        }

        //  Wait for events.
        memcpy (inset.get (), _pollset_in.get (), valid_pollset_bytes (*_pollset_in.get ()));
        memcpy (outset.get (), _pollset_out.get (), valid_pollset_bytes (*_pollset_out.get ()));
        memcpy (errset.get (), _pollset_err.get (), valid_pollset_bytes (*_pollset_err.get ()));
        const int rc = select (static_cast<int> (_max_fd + 1), inset.get (), outset.get (),
                               errset.get (), ptimeout);
#if defined ZLINK_HAVE_WINDOWS
        if (unlikely (rc == SOCKET_ERROR)) {
            errno = wsa_error_to_errno (WSAGetLastError ());
            wsa_assert (errno == ENOTSOCK);
            return -1;
        }
#else
        if (unlikely (rc == -1)) {
            errno_assert (errno == EINTR || errno == EBADF);
            if (errno != EINTR)
                return -1;
        }
#endif

        //  A signal ends only this system wait; the loop resumes it with what
        //  is left of the original deadline.
        if (rc != -1) {
            if (_socket_signaler_active && _socket_signaler
                && FD_ISSET (_socket_signaler->get_fd (), inset.get ()))
                drain_socket_signaler ();

            if (rc > 0)
                acknowledge_primary_notifications (*inset.get ());

            // Recheck readiness after ACK, including after a zero-timeout select.
            const int found = check_events (events_, n_events_, *inset.get (),
                                            *outset.get (), *errset.get ());
            if (found) {
                if (found > 0)
                    zero_trail_events (events_, n_events_, found);
                return found;
            }
        }

        if (timeout_ == 0)
            break;
        if (timeout_ > 0) {
            now = clock.now_ms ();
            if (now >= end)
                break;
        }
    }

    return 0;

#else

    //  Exotic platforms that support neither poll() nor select().
    errno = ENOTSUP;
    return -1;

#endif
}
