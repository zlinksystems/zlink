/* SPDX-License-Identifier: MPL-2.0 */

#ifdef ZLINK_CASE9_DIAG
#include "case9_diag.hpp"

#include <array>
#include <atomic>
#include <cerrno>
#include <cstdio>
#include <mutex>
#include <netinet/in.h>
#include <sstream>
#include <string>
#include <sys/ioctl.h>
#include <sys/socket.h>

namespace zlink
{
namespace case9_diag
{
namespace
{
constexpr int64_t bucket_us = 50000;
constexpr std::size_t event_count = static_cast<std::size_t> (event_t::count);
constexpr std::array<const char *, event_count> names = {{
  "attach", "detach", "ws_arm", "ws_done", "tcp_arm", "tcp_recv", "tcp_done",
  "evfilt_read", "input_stop", "input_restart", "input_resumed", "poller_turn",
  "fionread", "long_write", "blocked_write", "ping_begin", "ping_end", "pong",
  "fence_read_done", "scheduler_post_private", "scheduler_post_global",
  "scheduler_interrupt", "reactor_task_poll", "reactor_task_timed",
  "reactor_task_run", "reactor_wait", "kevent_change", "reactor_interrupt",
  "reactor_reset", "poller_wait"
}};

struct event_summary_t
{
    unsigned count = 0;
    int64_t first_us = 0;
    int64_t last_us = 0;
    uint64_t total = 0;
    uint64_t value = 0;
    int64_t detail = 0;
    int ws_pending = 0;
    int tcp_pending = 0;
};

struct bucket_t
{
    int64_t index = -1;
    std::array<event_summary_t, event_count> events;
};

// 32 seconds of summaries retain every stall before the 30-second CTest timeout.
// Only the sampler and target I/O worker share this lock during a stall.
std::array<bucket_t, 640> ring;
std::mutex ring_mutex;
std::atomic<unsigned short> port (0);
std::atomic<int> active_fd (-1);
std::atomic<uintptr_t> active_registration (0);
std::atomic<const void *> active_owner (nullptr);
int selected_fd = -1;
int64_t start_us = 0;
int64_t last_bucket = -1;
int ws_pending = 0;
int tcp_pending = 0;

void append (event_t event_, uint64_t value_, int64_t detail_,
             int64_t timestamp_us_ = 0)
{
    const int64_t now = (timestamp_us_ ? timestamp_us_ : us (clock_t::now ()))
                        - start_us;
    const int64_t index = now / bucket_us;
    bucket_t &bucket = ring[index % ring.size ()];
    if (bucket.index != index) {
        bucket = bucket_t ();
        bucket.index = index;
    }
    if (index > last_bucket)
        last_bucket = index;
    event_summary_t &event = bucket.events[static_cast<std::size_t> (event_)];
    if (event.count++ == 0)
        event.first_us = now;
    event.last_us = now;
    event.total += value_;
    event.value = value_;
    event.detail = detail_;
    event.ws_pending = ws_pending;
    event.tcp_pending = tcp_pending;
}
}

void begin (unsigned short port_, int64_t start_us_)
{
    const std::lock_guard<std::mutex> lock (ring_mutex);
    start_us = start_us_;
    port.store (port_);
}

void registered (const void *owner_, int fd_, uintptr_t registration_)
{
    const unsigned short watched_port = port.load ();
    if (!watched_port || active_fd.load () >= 0)
        return;

    const std::lock_guard<std::mutex> lock (ring_mutex);
    if (!port.load () || active_fd.load () >= 0
        || (selected_fd >= 0 && fd_ != selected_fd))
        return;

    sockaddr_in address = {};
    socklen_t size = sizeof (address);
    const int saved_errno = errno;
    const int rc = ::getsockname (fd_, reinterpret_cast<sockaddr *> (&address), &size);
    errno = saved_errno;
    if (rc != 0 || address.sin_family != AF_INET
        || ntohs (address.sin_port) != watched_port)
        return;

    selected_fd = fd_;
    active_owner.store (owner_);
    active_registration.store (registration_);
    active_fd.store (fd_);
    append (event_t::attach, fd_, 0);
}

void deregistered (int fd_, uintptr_t registration_)
{
    if (active_registration.load () != registration_)
        return;
    const std::lock_guard<std::mutex> lock (ring_mutex);
    if (active_fd.load () != fd_ || active_registration.load () != registration_)
        return;

    append (event_t::detach, fd_, 0);
    active_fd.store (-1);
    active_registration.store (0);
    active_owner.store (nullptr);
    ws_pending = 0;
    tcp_pending = 0;
}

bool record (int fd_, event_t event_, uint64_t value_, int64_t detail_)
{
    if (fd_ < 0 || active_fd.load () != fd_)
        return false;
    const std::lock_guard<std::mutex> lock (ring_mutex);
    if (active_fd.load () != fd_)
        return false;

    ws_pending += (event_ == event_t::ws_arm) - (event_ == event_t::ws_done);
    tcp_pending += (event_ == event_t::tcp_arm) - (event_ == event_t::tcp_done);
    append (event_, value_, detail_);
    return true;
}

void reactor_read (uintptr_t registration_, unsigned events_)
{
    if ((events_ & BOOST_ASIO_HANDLER_REACTOR_READ_EVENT) != 0
        && active_registration.load () == registration_)
        record (active_fd.load (), event_t::kevent_read, events_);
}

void record_owner (const void *owner_, event_t event_, uint64_t value_,
                   int64_t detail_)
{
    if (active_owner.load () != owner_)
        return;

    const int saved_errno = errno;
    {
        const std::lock_guard<std::mutex> lock (ring_mutex);
        if (active_fd.load () >= 0 && active_owner.load () == owner_)
            append (event_, value_, detail_);
    }
    errno = saved_errno;
}

void client_event (event_t event_, uint64_t value_, int64_t detail_,
                   int64_t timestamp_us_)
{
    const std::lock_guard<std::mutex> lock (ring_mutex);
    if (event_ == event_t::long_write || event_ == event_t::blocked_write)
        detail_ -= start_us;
    if (port.load ())
        append (event_, value_, detail_, timestamp_us_);
}

void sample ()
{
    const std::lock_guard<std::mutex> lock (ring_mutex);
    const int fd = active_fd.load ();
    if (fd < 0)
        return;
    // Reactor deregistration takes this same lock before Asio closes the fd.
    int unread = 0;
    const int rc = ::ioctl (fd, FIONREAD, &unread);
    append (event_t::fionread, rc == 0 ? unread : 0, rc == 0 ? 0 : errno);
}

void dump (const char *reason_)
{
    {
        const std::lock_guard<std::mutex> lock (ring_mutex);
        if (!port.exchange (0))
            return;
        active_fd.store (-1);
        active_registration.store (0);
        active_owner.store (nullptr);
    }

    // Recording has stopped. Format and write without holding the I/O lock.
    const auto capacity = static_cast<int64_t> (ring.size ());
    const int64_t first = last_bucket < capacity ? 0 : last_bucket - capacity + 1;
    std::ostringstream output;
#ifdef BOOST_ASIO_HAS_KQUEUE
    const char *const backend = "kqueue";
#else
    const char *const backend = "select";
#endif
    output << "CASE9_DIAG begin reason=" << reason_ << " backend=" << backend << " fd="
           << selected_fd << " start_us=" << start_us << " first_bucket=" << first
           << " bucket_us=" << bucket_us << '\n';
    for (int64_t index = first; index <= last_bucket; ++index) {
        const bucket_t &bucket = ring[index % ring.size ()];
        if (bucket.index != index)
            continue;
        for (std::size_t i = 0; i < event_count; ++i) {
            const event_summary_t &event = bucket.events[i];
            if (event.count == 0)
                continue;
            output << "CASE9_DIAG " << names[i] << " first_us=" << event.first_us
                   << " last_us=" << event.last_us << " n=" << event.count
                   << " total=" << event.total << " value=" << event.value
                   << " detail=" << event.detail << " ws_pending=" << event.ws_pending
                   << " tcp_pending=" << event.tcp_pending << '\n';
        }
    }
    output << "CASE9_DIAG end\n";
    const std::string lines = output.str ();
    std::fwrite (lines.data (), 1, lines.size (), stderr);
    std::fflush (stderr);
}
}
}
#endif
