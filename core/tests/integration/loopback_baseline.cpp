/* SPDX-License-Identifier: MPL-2.0 */

//  Loopback TCP control for the wake-invariant probe (#110 probe 8, not for
//  merge). No ZLink code: plain non-blocking sockets and kqueue (macOS) or
//  epoll (Linux), run under the same conditions as
//  test_multi_dealer_dealer_tcp_large_hwm_drain_wakes_all_pollout in
//  test_wake_invariants.cpp:
//    - 100 client connections to one listener   (test_wake_invariants.cpp:706)
//    - 64 KiB messages                          (test_wake_invariants.cpp:707)
//    - SO_SNDBUF = SO_RCVBUF = 4096 and TCP_NODELAY on both ends
//                                               (test_wake_invariants.cpp:736-753)
//    - 8 messages per client drained            (test_wake_invariants.cpp:709)
//  Senders (one thread, all 100 client fds) and the receiver (one thread, all
//  100 accepted fds) each wait in their own kqueue/epoll. Every syscall is
//  timed; the report is one LOOPBACK_BASELINE line per syscall kind plus a
//  summary line. Slow = longer than 100 ms (kevent/epoll_wait: longer than
//  their timeout plus 100 ms).
//
//  Build: clang++ -O2 -std=c++17 -pthread loopback_baseline.cpp -o loopback_baseline

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <csignal>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <string>
#include <sys/socket.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>
#include <vector>

#ifdef __APPLE__
#include <sys/event.h>
#include <sys/time.h>
#else
#include <sys/epoll.h>
#endif

namespace
{
const size_t client_count = 100;
const size_t message_size = 64 * 1024;
const size_t messages_per_client = 8;
const int socket_buffer = 4096;
const int wait_timeout_ms = 1000;
const uint64_t slow_ns = 100ull * 1000000ull;
const int total_timeout_s = 120;

enum kind_t
{
    k_send = 0,
    k_recv = 1,
    k_wait = 2,
    k_kinds = 3
};
const char *const kind_names[k_kinds] = {"send", "recv", "kevent_or_epoll_wait"};

uint64_t now_ns ()
{
    return static_cast<uint64_t> (
      std::chrono::duration_cast<std::chrono::nanoseconds> (
        std::chrono::steady_clock::now ().time_since_epoch ())
        .count ());
}

struct stats_t
{
    std::vector<uint64_t> dur[k_kinds];
    uint64_t over[k_kinds];
    uint64_t total_ns[k_kinds];
    uint64_t wake_over;  //  waits that returned > timeout + 100 ms
    stats_t ()
    {
        memset (over, 0, sizeof (over));
        memset (total_ns, 0, sizeof (total_ns));
        wake_over = 0;
        for (int k = 0; k < k_kinds; ++k)
            dur[k].reserve (1u << 16);
    }
    void add (int kind_, uint64_t d_, uint64_t allowance_ns_)
    {
        dur[kind_].push_back (d_);
        total_ns[kind_] += d_;
        if (d_ > slow_ns + allowance_ns_)
            ++over[kind_];
    }
};

void set_buffers (int fd_)
{
    const int one = 1;
    setsockopt (fd_, SOL_SOCKET, SO_SNDBUF, &socket_buffer, sizeof (socket_buffer));
    setsockopt (fd_, SOL_SOCKET, SO_RCVBUF, &socket_buffer, sizeof (socket_buffer));
    setsockopt (fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof (one));
}

void set_nonblocking (int fd_)
{
    fcntl (fd_, F_SETFL, fcntl (fd_, F_GETFL, 0) | O_NONBLOCK);
}

//  Poller over fds with a single edge-free (level) interest.
struct poller_t
{
    int fd;
    poller_t ()
    {
#ifdef __APPLE__
        fd = kqueue ();
#else
        fd = epoll_create1 (0);
#endif
    }
    //  want_write: EVFILT_WRITE / EPOLLOUT, else read. Re-armed one-shot so the
    //  sender only waits on clients that hit EAGAIN.
    void arm (int sock_, bool want_write_, size_t idx_)
    {
#ifdef __APPLE__
        struct kevent ev;
        EV_SET (&ev, sock_, want_write_ ? EVFILT_WRITE : EVFILT_READ,
                EV_ADD | EV_ENABLE | EV_ONESHOT, 0, 0,
                reinterpret_cast<void *> (idx_));
        kevent (fd, &ev, 1, NULL, 0, NULL);
#else
        struct epoll_event ev;
        memset (&ev, 0, sizeof (ev));
        ev.events = (want_write_ ? EPOLLOUT : EPOLLIN) | EPOLLONESHOT;
        ev.data.u64 = idx_;
        if (epoll_ctl (fd, EPOLL_CTL_MOD, sock_, &ev) != 0)
            epoll_ctl (fd, EPOLL_CTL_ADD, sock_, &ev);
#endif
    }
    //  Returns ready indexes; the call itself is timed by the caller.
    int wait (std::vector<size_t> *ready_, int timeout_ms_)
    {
        ready_->clear ();
#ifdef __APPLE__
        struct kevent evs[128];
        timespec ts;
        ts.tv_sec = timeout_ms_ / 1000;
        ts.tv_nsec = (timeout_ms_ % 1000) * 1000000L;
        const int n = kevent (fd, NULL, 0, evs, 128, &ts);
        for (int i = 0; i < n; ++i)
            ready_->push_back (reinterpret_cast<size_t> (evs[i].udata));
#else
        struct epoll_event evs[128];
        const int n = epoll_wait (fd, evs, 128, timeout_ms_);
        for (int i = 0; i < n; ++i)
            ready_->push_back (static_cast<size_t> (evs[i].data.u64));
#endif
        return n;
    }
};

std::atomic<uint64_t> g_received (0);
std::atomic<bool> g_stop (false);
std::atomic<size_t> g_sender_done (0);

void sender_thread (const std::vector<int> *clients_, stats_t *st_)
{
    poller_t poller;
    std::vector<unsigned char> msg (message_size, 'p');
    std::vector<size_t> sent (clients_->size (), 0);  //  bytes sent per client
    const size_t target = message_size * messages_per_client;
    std::vector<size_t> ready;
    size_t done = 0;
    std::vector<size_t> todo;
    for (size_t i = 0; i < clients_->size (); ++i)
        todo.push_back (i);
    while (done < clients_->size () && !g_stop.load ()) {
        for (size_t t = 0; t < todo.size (); ++t) {
            const size_t i = todo[t];
            bool blocked = false;
            while (sent[i] < target) {
                const size_t off = sent[i] % message_size;
                const uint64_t t0 = now_ns ();
                const ssize_t n = send ((*clients_)[i], &msg[off],
                                        message_size - off, 0);
                const int e = errno;
                st_->add (k_send, now_ns () - t0, 0);
                if (n > 0) {
                    sent[i] += static_cast<size_t> (n);
                    continue;
                }
                if (n < 0 && (e == EAGAIN || e == EWOULDBLOCK)) {
                    blocked = true;
                    break;
                }
                if (n < 0 && e == EINTR)
                    continue;
                fprintf (stderr, "send failed idx=%zu errno=%d\n", i, e);
                g_stop.store (true);
                return;
            }
            if (blocked)
                poller.arm ((*clients_)[i], true, i);
            else
                ++done;
        }
        todo.clear ();
        while (todo.empty () && done < clients_->size () && !g_stop.load ()) {
            const uint64_t t0 = now_ns ();
            poller.wait (&ready, wait_timeout_ms);
            st_->add (k_wait, now_ns () - t0,
                      static_cast<uint64_t> (wait_timeout_ms) * 1000000ull);
            todo = ready;
        }
    }
    g_sender_done.store (done);
}

void receiver_thread (const std::vector<int> *servers_, stats_t *st_)
{
    poller_t poller;
    std::vector<unsigned char> buf (message_size);
    std::vector<size_t> ready;
    const uint64_t target =
      static_cast<uint64_t> (message_size) * messages_per_client
      * servers_->size ();
    for (size_t i = 0; i < servers_->size (); ++i)
        poller.arm ((*servers_)[i], false, i);
    while (g_received.load () < target && !g_stop.load ()) {
        const uint64_t t0 = now_ns ();
        const int n = poller.wait (&ready, wait_timeout_ms);
        st_->add (k_wait, now_ns () - t0,
                  static_cast<uint64_t> (wait_timeout_ms) * 1000000ull);
        for (int r = 0; r < n; ++r) {
            const size_t i = ready[r];
            for (;;) {
                const uint64_t r0 = now_ns ();
                const ssize_t got = recv ((*servers_)[i], &buf[0], buf.size (), 0);
                const int e = errno;
                st_->add (k_recv, now_ns () - r0, 0);
                if (got > 0) {
                    g_received.fetch_add (static_cast<uint64_t> (got));
                    continue;
                }
                if (got < 0 && e == EINTR)
                    continue;
                if (got < 0 && (e == EAGAIN || e == EWOULDBLOCK))
                    break;
                if (got == 0)
                    break;
                fprintf (stderr, "recv failed idx=%zu errno=%d\n", i, e);
                g_stop.store (true);
                return;
            }
            poller.arm ((*servers_)[i], false, i);
        }
    }
}

uint64_t pct (std::vector<uint64_t> &v_, double p_)
{
    if (v_.empty ())
        return 0;
    const size_t idx = static_cast<size_t> (p_ * (v_.size () - 1));
    return v_[idx];
}

void report (const char *thread_, stats_t &st_)
{
    for (int k = 0; k < k_kinds; ++k) {
        std::vector<uint64_t> &v = st_.dur[k];
        std::sort (v.begin (), v.end ());
        printf ("LOOPBACK_BASELINE thread=%s syscall=%s calls=%zu "
                "p50_us=%.1f p99_us=%.1f p999_us=%.1f max_ms=%.3f "
                "total_ms=%.3f over_100ms=%llu\n",
                thread_, kind_names[k], v.size (), pct (v, 0.5) / 1e3,
                pct (v, 0.99) / 1e3, pct (v, 0.999) / 1e3,
                (v.empty () ? 0 : v.back ()) / 1e6, st_.total_ns[k] / 1e6,
                (unsigned long long) st_.over[k]);
    }
}
}

int main ()
{
    signal (SIGPIPE, SIG_IGN);
    const int listener = socket (AF_INET, SOCK_STREAM, 0);
    const int reuse = 1;
    setsockopt (listener, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof (reuse));
    set_buffers (listener);
    sockaddr_in addr;
    memset (&addr, 0, sizeof (addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (bind (listener, reinterpret_cast<sockaddr *> (&addr), sizeof (addr)) != 0
        || listen (listener, 256) != 0) {
        perror ("bind/listen");
        return 2;
    }
    socklen_t alen = sizeof (addr);
    getsockname (listener, reinterpret_cast<sockaddr *> (&addr), &alen);

    std::vector<int> clients, servers;
    for (size_t i = 0; i < client_count; ++i) {
        const int c = socket (AF_INET, SOCK_STREAM, 0);
        set_buffers (c);
        if (connect (c, reinterpret_cast<sockaddr *> (&addr), sizeof (addr))
            != 0) {
            perror ("connect");
            return 2;
        }
        const int s = accept (listener, NULL, NULL);
        if (s < 0) {
            perror ("accept");
            return 2;
        }
        set_buffers (s);
        set_nonblocking (c);
        set_nonblocking (s);
        clients.push_back (c);
        servers.push_back (s);
    }

    int got_snd = 0, got_rcv = 0;
    socklen_t l = sizeof (int);
    getsockopt (clients[0], SOL_SOCKET, SO_SNDBUF, &got_snd, &l);
    getsockopt (clients[0], SOL_SOCKET, SO_RCVBUF, &got_rcv, &l);
    printf ("LOOPBACK_CONFIG clients=%zu message_size=%zu messages_per_client=%zu "
            "so_sndbuf_set=%d so_rcvbuf_set=%d so_sndbuf_effective=%d "
            "so_rcvbuf_effective=%d tcp_nodelay=1 wait_timeout_ms=%d\n",
            client_count, message_size, messages_per_client, socket_buffer,
            socket_buffer, got_snd, got_rcv, wait_timeout_ms);

    stats_t send_stats, recv_stats;
    const uint64_t t_start = now_ns ();
    std::thread rx (receiver_thread, &servers, &recv_stats);
    std::thread tx (sender_thread, &clients, &send_stats);
    //  Watchdog on this thread.
    const uint64_t target =
      static_cast<uint64_t> (message_size) * messages_per_client * client_count;
    while (g_received.load () < target && !g_stop.load ()) {
        usleep (20000);
        if ((now_ns () - t_start) / 1000000000ull > total_timeout_s) {
            g_stop.store (true);
            fprintf (stderr, "timeout after %d s\n", total_timeout_s);
        }
    }
    tx.join ();
    rx.join ();
    const double wall_ms = (now_ns () - t_start) / 1e6;

    report ("sender", send_stats);
    report ("receiver", recv_stats);
    const bool ok = g_received.load () == target;
    printf ("LOOPBACK_BASELINE_SUMMARY ok=%d received=%llu expected=%llu "
            "wall_ms=%.3f sender_clients_done=%zu over_100ms_total=%llu\n",
            ok ? 1 : 0, (unsigned long long) g_received.load (),
            (unsigned long long) target, wall_ms, g_sender_done.load (),
            (unsigned long long) (send_stats.over[0] + send_stats.over[1]
                                  + send_stats.over[2] + recv_stats.over[0]
                                  + recv_stats.over[1] + recv_stats.over[2]));
    fflush (stdout);
    return ok ? 0 : 1;
}
