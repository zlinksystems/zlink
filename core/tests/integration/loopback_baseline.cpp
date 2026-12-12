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
#include <deque>
#include <mutex>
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
const size_t message_size = 64 * 1024;
const size_t messages_per_client = 8;
const int socket_buffer = 4096;
const int wait_timeout_ms = 1000;
const uint64_t slow_ns = 100ull * 1000000ull;
const int total_timeout_s = 120;
//  Pattern seen in the macOS syscall records (run 48855895387 attempt 3):
//  send 57352 B then 8192 B. 57352 + 8192 = 65544 = 64 KiB + 8.
const size_t zmp_first_chunk = 57352;
const size_t zmp_message_bytes = 65544;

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

//  Bytes one client must send / receive in total.
size_t per_client_bytes (bool zmp_)
{
    return (zmp_ ? zmp_message_bytes : message_size) * messages_per_client;
}

std::atomic<uint64_t> g_received (0);
std::atomic<bool> g_stop (false);
std::atomic<size_t> g_sender_done (0);

//  Variant (command line, see usage in main). Defaults = probe 8 baseline.
struct cfg_t
{
    size_t clients;       //  --clients N      (100: test_wake_invariants.cpp:706)
    size_t senders;       //  --senders 1|4    sending threads
    size_t receivers;     //  --receivers 1|4  receiving threads
    bool fixed;           //  --assign fixed|shared  socket -> one thread only
    size_t send_size;     //  --size B         bytes per send() call
    bool kq_wait;         //  --wait 1|0       EVFILT_WRITE/EPOLLOUT vs busy retry
    bool zmp_pattern;     //  --pattern zmp    per message 57352 B then 8192 B
    bool burst_connect;   //  --connect burst  all clients connect() first
    bool zl_tune;         //  --tune zlink     buffers set at ZLink's points
    cfg_t ()
        : clients (100),
          senders (1),
          receivers (1),
          fixed (true),
          send_size (message_size),
          kq_wait (true),
          zmp_pattern (false),
          burst_connect (false),
          zl_tune (false)
    {
    }
};
cfg_t g_cfg;

//  Shared-assignment state: any sender thread may take any ready client.
std::mutex g_q_mutex;
std::deque<size_t> g_q;
std::vector<size_t> g_sent;  //  bytes sent per client (one owner at a time)

enum svc_t
{
    svc_done,
    svc_blocked,
    svc_error
};

//  Sends client i until target, EAGAIN, or error.
svc_t service (const std::vector<int> &clients_, size_t i_, stats_t *st_,
               const unsigned char *msg_)
{
    const size_t target = per_client_bytes (g_cfg.zmp_pattern);
    while (g_sent[i_] < target) {
        size_t chunk = g_cfg.send_size;
        if (g_cfg.zmp_pattern) {
            const size_t pos = g_sent[i_] % zmp_message_bytes;
            chunk = pos < zmp_first_chunk ? zmp_first_chunk - pos
                                          : zmp_message_bytes - pos;
        }
        const size_t len = std::min (chunk, target - g_sent[i_]);
        const uint64_t t0 = now_ns ();
        const ssize_t n = send (clients_[i_], msg_, len, 0);
        const int e = errno;
        st_->add (k_send, now_ns () - t0, 0);
        if (n > 0) {
            g_sent[i_] += static_cast<size_t> (n);
            continue;
        }
        if (n < 0 && (e == EAGAIN || e == EWOULDBLOCK))
            return svc_blocked;
        if (n < 0 && e == EINTR)
            continue;
        fprintf (stderr, "send failed idx=%zu errno=%d\n", i_, e);
        g_stop.store (true);
        return svc_error;
    }
    return svc_done;
}

void timed_wait (poller_t *p_, std::vector<size_t> *ready_, stats_t *st_)
{
    const uint64_t t0 = now_ns ();
    p_->wait (ready_, wait_timeout_ms);
    st_->add (k_wait, now_ns () - t0,
              static_cast<uint64_t> (wait_timeout_ms) * 1000000ull);
}

//  Fixed assignment: client i belongs to thread i % senders for good.
void sender_fixed (const std::vector<int> *clients_, size_t tid_, stats_t *st_)
{
    poller_t poller;
    std::vector<unsigned char> msg (std::max (g_cfg.send_size, message_size),
                                    'p');
    std::vector<size_t> todo, ready;
    size_t mine = 0;
    for (size_t i = tid_; i < clients_->size (); i += g_cfg.senders) {
        todo.push_back (i);
        ++mine;
    }
    size_t done = 0;
    while (done < mine && !g_stop.load ()) {
        std::vector<size_t> blocked;
        for (size_t t = 0; t < todo.size (); ++t) {
            const svc_t r = service (*clients_, todo[t], st_, &msg[0]);
            if (r == svc_error)
                return;
            if (r == svc_done)
                ++done;
            else if (g_cfg.kq_wait)
                poller.arm ((*clients_)[todo[t]], true, todo[t]);
            else
                blocked.push_back (todo[t]);
        }
        todo.clear ();
        if (g_cfg.kq_wait) {
            while (todo.empty () && done < mine && !g_stop.load ()) {
                timed_wait (&poller, &ready, st_);
                todo = ready;
            }
        } else {
            todo = blocked;  //  busy retry, no wait syscall
        }
    }
    g_sender_done.fetch_add (done);
}

//  Shared assignment: any thread takes whichever client is ready next.
void sender_shared (const std::vector<int> *clients_, poller_t *poller_,
                    stats_t *st_)
{
    std::vector<unsigned char> msg (std::max (g_cfg.send_size, message_size),
                                    'p');
    std::vector<size_t> ready;
    size_t my_done = 0;
    while (g_sender_done.load () < clients_->size () && !g_stop.load ()) {
        size_t i = 0;
        bool have = false;
        {
            std::lock_guard<std::mutex> l (g_q_mutex);
            if (!g_q.empty ()) {
                i = g_q.front ();
                g_q.pop_front ();
                have = true;
            }
        }
        if (!have) {
            if (g_cfg.kq_wait) {
                timed_wait (poller_, &ready, st_);
                std::lock_guard<std::mutex> l (g_q_mutex);
                for (size_t k = 0; k < ready.size (); ++k)
                    g_q.push_back (ready[k]);
            } else {
                std::this_thread::yield ();
            }
            continue;
        }
        const svc_t r = service (*clients_, i, st_, &msg[0]);
        if (r == svc_error)
            return;
        if (r == svc_done) {
            g_sender_done.fetch_add (1);
            ++my_done;
        } else if (g_cfg.kq_wait) {
            poller_->arm ((*clients_)[i], true, i);
        } else {
            std::lock_guard<std::mutex> l (g_q_mutex);
            g_q.push_back (i);
        }
    }
}

void receiver_thread (const std::vector<int> *servers_, size_t tid_,
                      stats_t *st_)
{
    poller_t poller;
    std::vector<unsigned char> buf (message_size);
    std::vector<size_t> ready;
    const uint64_t target =
      static_cast<uint64_t> (per_client_bytes (g_cfg.zmp_pattern))
      * servers_->size ();
    for (size_t i = tid_; i < servers_->size (); i += g_cfg.receivers)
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

void merge (stats_t *into_, const stats_t &from_)
{
    for (int k = 0; k < k_kinds; ++k) {
        into_->dur[k].insert (into_->dur[k].end (), from_.dur[k].begin (),
                              from_.dur[k].end ());
        into_->over[k] += from_.over[k];
        into_->total_ns[k] += from_.total_ns[k];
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

int main (int argc, char **argv)
{
    std::string name = "baseline";
    for (int a = 1; a + 1 < argc; a += 2) {
        const std::string k = argv[a];
        const std::string v = argv[a + 1];
        if (k == "--name")
            name = v;
        else if (k == "--clients")
            g_cfg.clients = static_cast<size_t> (atol (v.c_str ()));
        else if (k == "--senders")
            g_cfg.senders = static_cast<size_t> (atol (v.c_str ()));
        else if (k == "--receivers")
            g_cfg.receivers = static_cast<size_t> (atol (v.c_str ()));
        else if (k == "--assign")
            g_cfg.fixed = (v == "fixed");
        else if (k == "--size")
            g_cfg.send_size = static_cast<size_t> (atol (v.c_str ()));
        else if (k == "--wait")
            g_cfg.kq_wait = (v != "0");
        else if (k == "--pattern")
            g_cfg.zmp_pattern = (v == "zmp");
        else if (k == "--connect")
            g_cfg.burst_connect = (v == "burst");
        else if (k == "--tune")
            g_cfg.zl_tune = (v == "zlink");
        else {
            fprintf (stderr, "unknown arg %s\n", k.c_str ());
            return 2;
        }
    }
    const size_t client_count = g_cfg.clients;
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
    if (!g_cfg.burst_connect) {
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
    } else {
        //  Same moment, like the test creating 100 clients that each call
        //  zlink_connect (test_wake_invariants.cpp:923-924): every client
        //  socket is opened, tuned and connect()ed non-blocking before any
        //  accept() runs. The listener has a backlog of 256.
        for (size_t i = 0; i < client_count; ++i) {
            const int c = socket (AF_INET, SOCK_STREAM, 0);
            set_buffers (c);
            set_nonblocking (c);
            if (connect (c, reinterpret_cast<sockaddr *> (&addr), sizeof (addr))
                    != 0
                && errno != EINPROGRESS) {
                perror ("connect");
                return 2;
            }
            clients.push_back (c);
        }
        set_nonblocking (listener);
        const uint64_t acc_start = now_ns ();
        while (servers.size () < client_count) {
            const int s = accept (listener, NULL, NULL);
            if (s < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) {
                    if ((now_ns () - acc_start) / 1000000000ull > 20) {
                        fprintf (stderr, "accept timeout\n");
                        return 2;
                    }
                    usleep (200);
                    continue;
                }
                perror ("accept");
                return 2;
            }
            set_buffers (s);
            set_nonblocking (s);
            servers.push_back (s);
        }
    }

    int got_snd = 0, got_rcv = 0;
    socklen_t l = sizeof (int);
    getsockopt (clients[0], SOL_SOCKET, SO_SNDBUF, &got_snd, &l);
    getsockopt (clients[0], SOL_SOCKET, SO_RCVBUF, &got_rcv, &l);
    printf ("LOOPBACK_CONFIG clients=%zu message_size=%zu messages_per_client=%zu "
            "so_sndbuf_set=%d so_rcvbuf_set=%d so_sndbuf_effective=%d "
            "so_rcvbuf_effective=%d tcp_nodelay=1 wait_timeout_ms=%d "
            "pattern=%s connect=%s tune=%s\n",
            client_count, message_size, messages_per_client, socket_buffer,
            socket_buffer, got_snd, got_rcv, wait_timeout_ms,
            g_cfg.zmp_pattern ? "zmp57352+8192" : "single",
            g_cfg.burst_connect ? "burst" : "sequential",
            g_cfg.zl_tune ? "zlink" : "default");

    g_sent.assign (client_count, 0);
    std::vector<stats_t> tx_st (g_cfg.senders), rx_st (g_cfg.receivers);
    poller_t shared_poller;
    const uint64_t t_start = now_ns ();
    std::vector<std::thread> rxs, txs;
    for (size_t r = 0; r < g_cfg.receivers; ++r)
        rxs.push_back (std::thread (receiver_thread, &servers, r, &rx_st[r]));
    if (!g_cfg.fixed)
        for (size_t i = 0; i < client_count; ++i)
            g_q.push_back (i);
    for (size_t t = 0; t < g_cfg.senders; ++t) {
        if (g_cfg.fixed)
            txs.push_back (std::thread (sender_fixed, &clients, t, &tx_st[t]));
        else
            txs.push_back (std::thread (sender_shared, &clients, &shared_poller,
                                        &tx_st[t]));
    }
    //  Watchdog on this thread.
    const uint64_t target =
      static_cast<uint64_t> (per_client_bytes (g_cfg.zmp_pattern)) * client_count;
    while (g_received.load () < target && !g_stop.load ()) {
        usleep (20000);
        if ((now_ns () - t_start) / 1000000000ull > total_timeout_s) {
            g_stop.store (true);
            fprintf (stderr, "timeout after %d s\n", total_timeout_s);
        }
    }
    for (size_t t = 0; t < txs.size (); ++t)
        txs[t].join ();
    for (size_t r = 0; r < rxs.size (); ++r)
        rxs[r].join ();
    stats_t send_stats, recv_stats;
    for (size_t t = 0; t < tx_st.size (); ++t)
        merge (&send_stats, tx_st[t]);
    for (size_t r = 0; r < rx_st.size (); ++r)
        merge (&recv_stats, rx_st[r]);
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
    {
        std::vector<uint64_t> &v = send_stats.dur[k_send];  //  sorted by report
        printf ("LOOPBACK_VARIANT name=%s senders=%zu receivers=%zu assign=%s "
                "size=%zu pattern=%s connect=%s tune=%s wait=%d clients=%zu ok=%d send_calls=%zu "
                "send_p50_us=%.1f send_p99_us=%.1f send_max_ms=%.3f "
                "over_100ms=%llu wall_ms=%.3f\n",
                name.c_str (), g_cfg.senders, g_cfg.receivers,
                g_cfg.fixed ? "fixed" : "shared", g_cfg.send_size,
                g_cfg.zmp_pattern ? "zmp" : "single",
                g_cfg.burst_connect ? "burst" : "seq",
                g_cfg.zl_tune ? "zlink" : "default",
                g_cfg.kq_wait ? 1 : 0, client_count, ok ? 1 : 0, v.size (),
                pct (v, 0.5) / 1e3, pct (v, 0.99) / 1e3,
                (v.empty () ? 0 : v.back ()) / 1e6,
                (unsigned long long) (send_stats.over[0] + send_stats.over[1]
                                      + send_stats.over[2] + recv_stats.over[0]
                                      + recv_stats.over[1] + recv_stats.over[2]),
                wall_ms);
    }
    fflush (stdout);
    return ok ? 0 : 1;
}
