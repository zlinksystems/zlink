/* SPDX-License-Identifier: MPL-2.0 */

#include "../testutil_unity.hpp"

#include "core/command.hpp"
#include "core/ctx.hpp"
#include "core/io_thread.hpp"
#include "core/mailbox.hpp"
#include "core/object.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <vector>

#if defined ZLINK_HAVE_LINUX
#include "engine/asio/asio_poller.hpp"
#include "core/i_poll_events.hpp"
#include "core/ctx_thread.hpp"
#include <dirent.h>
#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>
#endif

void setUp ()
{
}

void tearDown ()
{
}

namespace
{
#if defined ZLINK_HAVE_LINUX
int count_open_fds ()
{
    DIR *dir = opendir ("/proc/self/fd");
    TEST_ASSERT_NOT_NULL (dir);
    const int self_fd = dirfd (dir);
    int count = 0;
    while (struct dirent *ent = readdir (dir)) {
        if (ent->d_name[0] == '.')
            continue;
        if (atoi (ent->d_name) == self_fd)
            continue;
        ++count;
    }
    closedir (dir);
    return count;
}

int max_open_fd ()
{
    DIR *dir = opendir ("/proc/self/fd");
    TEST_ASSERT_NOT_NULL (dir);
    const int self_fd = dirfd (dir);
    int max_fd = -1;
    while (struct dirent *ent = readdir (dir)) {
        if (ent->d_name[0] == '.')
            continue;
        const int fd = atoi (ent->d_name);
        if (fd == self_fd)
            continue;
        if (fd > max_fd)
            max_fd = fd;
    }
    closedir (dir);
    return max_fd;
}
#endif

class test_command_target_t ZLINK_FINAL : public zlink::object_t
{
  public:
    test_command_target_t (zlink::ctx_t *ctx_,
                           uint32_t tid_,
                           size_t total_commands_,
                           uint32_t delay_every_ = 0) :
        object_t (ctx_, tid_),
        _seen (new std::atomic<uint32_t>[total_commands_]),
        _total (total_commands_),
        _processed (0),
        _delay_every (delay_every_),
        _first_entered (false)
    {
        for (size_t i = 0; i != total_commands_; ++i)
            _seen[i].store (0, std::memory_order_relaxed);
    }

    ~test_command_target_t () { delete[] _seen; }

    bool wait_for_count (size_t target_, int timeout_ms_)
    {
        std::unique_lock<std::mutex> lock (_mutex);
        return _cv.wait_for (lock, std::chrono::milliseconds (timeout_ms_),
                             [this, target_] () { return _processed >= target_; });
    }

    bool wait_for_first_entry (int timeout_ms_)
    {
        std::unique_lock<std::mutex> lock (_mutex);
        return _cv.wait_for (lock, std::chrono::milliseconds (timeout_ms_),
                             [this] () { return _first_entered; });
    }

    size_t processed () const
    {
        std::lock_guard<std::mutex> lock (_mutex);
        return _processed;
    }

    void assert_all_seen_once () const
    {
        for (size_t i = 0; i != _total; ++i)
            TEST_ASSERT_EQUAL_UINT32 (1u, _seen[i].load (std::memory_order_acquire));
    }

  private:
    void process_term (int linger_) ZLINK_OVERRIDE
    {
        const size_t seq = static_cast<size_t> (linger_);
        TEST_ASSERT_TRUE (seq < _total);
        _seen[seq].fetch_add (1, std::memory_order_acq_rel);

        if (_delay_every != 0 && (seq % _delay_every) == 0) {
            {
                std::lock_guard<std::mutex> lock (_mutex);
                _first_entered = true;
            }
            _cv.notify_all ();
            std::this_thread::sleep_for (std::chrono::microseconds (200));
        }

        size_t done = 0;
        {
            std::lock_guard<std::mutex> lock (_mutex);
            ++_processed;
            done = _processed;
            _first_entered = true;
        }
        if (done == _total || _delay_every == 0)
            _cv.notify_all ();
    }

    std::atomic<uint32_t> *_seen;
    size_t _total;
    mutable std::mutex _mutex;
    std::condition_variable _cv;
    size_t _processed;
    uint32_t _delay_every;
    bool _first_entered;
};

void send_seq_command (zlink::mailbox_t *mailbox_, zlink::object_t *target_, size_t seq_)
{
    zlink::command_t cmd;
    cmd.destination = target_;
    cmd.type = zlink::command_t::term;
    cmd.args.term.linger = static_cast<int> (seq_);
    mailbox_->send (cmd);
}

zlink::io_thread_t *start_ctx_with_io_threads (zlink::ctx_t *ctx_, int count_)
{
    TEST_ASSERT_NOT_NULL (ctx_);
    TEST_ASSERT_SUCCESS_ERRNO (ctx_->set (ZLINK_IO_THREADS, &count_, sizeof (count_)));
    TEST_ASSERT_NOT_NULL (ctx_->control_runtime ());
    zlink::io_thread_t *io = ctx_->choose_io_thread (uint64_t (1) << 0);
    TEST_ASSERT_NOT_NULL (io);
    TEST_ASSERT_TRUE (io->valid ());
    return io;
}

void test_io_thread_mailbox_uses_fd_wake_without_asio_post ()
{
    zlink::ctx_t *ctx = new zlink::ctx_t;
    zlink::io_thread_t *io = start_ctx_with_io_threads (ctx, 1);

#if defined ZLINK_HAVE_LINUX
    TEST_ASSERT_TRUE (io->test_uses_fd_mailbox_wake ());
    TEST_ASSERT_FALSE (io->get_mailbox ()->test_has_io_context ());
#else
    TEST_ASSERT_FALSE (io->test_uses_fd_mailbox_wake ());
    TEST_ASSERT_TRUE (io->get_mailbox ()->test_has_io_context ());
#endif

    const size_t iterations = 128;
    test_command_target_t target (ctx, io->get_tid (), iterations);
    zlink::mailbox_t::test_reset_asio_post_count ();

    for (size_t i = 0; i != iterations; ++i) {
        send_seq_command (io->get_mailbox (), &target, i);
        TEST_ASSERT_TRUE (target.wait_for_count (i + 1, 5000));
    }

    target.assert_all_seen_once ();
#if defined ZLINK_HAVE_LINUX
    TEST_ASSERT_EQUAL_UINT64 (0u, zlink::mailbox_t::test_asio_post_count ());
#endif

    ctx->terminate ();
}

void test_io_thread_mailbox_multi_producer_drain_handoff ()
{
    zlink::ctx_t *ctx = new zlink::ctx_t;
    zlink::io_thread_t *io = start_ctx_with_io_threads (ctx, 1);

    const size_t producers = 4;
    const size_t per_producer = 500;
    const size_t total = producers * per_producer;
    test_command_target_t target (ctx, io->get_tid (), total);
    zlink::mailbox_t *mailbox = io->get_mailbox ();

    zlink::mailbox_t::test_reset_asio_post_count ();

    std::atomic<bool> go (false);
    std::vector<std::thread> threads;
    threads.reserve (producers);
    for (size_t p = 0; p != producers; ++p) {
        threads.emplace_back ([&go, mailbox, &target, p, per_producer] () {
            while (!go.load (std::memory_order_acquire))
                std::this_thread::yield ();
            const size_t base = p * per_producer;
            for (size_t i = 0; i != per_producer; ++i) {
                send_seq_command (mailbox, &target, base + i);
                if ((i % 25) == 0)
                    std::this_thread::sleep_for (std::chrono::microseconds (50));
            }
        });
    }

    go.store (true, std::memory_order_release);
    for (std::thread &t : threads)
        t.join ();

    TEST_ASSERT_TRUE (target.wait_for_count (total, 5000));
    target.assert_all_seen_once ();
#if defined ZLINK_HAVE_LINUX
    TEST_ASSERT_EQUAL_UINT64 (0u, zlink::mailbox_t::test_asio_post_count ());
#endif

    ctx->terminate ();
}

void test_io_thread_mailbox_active_drain_stop_and_fd_cleanup ()
{
#if defined ZLINK_HAVE_LINUX
    // Warm up once before measuring baseline open fd count.
    {
        zlink::ctx_t *warmup = new zlink::ctx_t;
        (void) start_ctx_with_io_threads (warmup, 2);
        warmup->terminate ();
    }
    const int baseline_fds = count_open_fds ();
#endif

    for (int round = 0; round != 20; ++round) {
        zlink::ctx_t *ctx = new zlink::ctx_t;
        zlink::io_thread_t *io = start_ctx_with_io_threads (ctx, 2);

        const size_t backlog = 64;
        test_command_target_t target (ctx, io->get_tid (), backlog, 1);
        zlink::mailbox_t *mailbox = io->get_mailbox ();

        for (size_t i = 0; i != backlog; ++i)
            send_seq_command (mailbox, &target, i);

        // Wait until the IO thread is actively inside drain before stopping.
        TEST_ASSERT_TRUE (target.wait_for_first_entry (5000));

        // Stop while remaining commands are queued behind the active drain.
        // io_thread_t::process_mailbox() drains through the stop command and
        // any commands already queued after it before exiting the loop.
        ctx->terminate ();
        TEST_ASSERT_EQUAL_UINT64 (static_cast<uint64_t> (backlog),
                                  static_cast<uint64_t> (target.processed ()));
        target.assert_all_seen_once ();
    }

#if defined ZLINK_HAVE_LINUX
    const int after_fds = count_open_fds ();
    TEST_ASSERT_EQUAL_INT (baseline_fds, after_fds);
#endif
}

#if defined ZLINK_HAVE_LINUX
class fd_limit_guard_t
{
  public:
    explicit fd_limit_guard_t (rlim_t new_cur_) : _active (false)
    {
        TEST_ASSERT_EQUAL_INT (0, getrlimit (RLIMIT_NOFILE, &_saved));
        struct rlimit next = _saved;
        if (new_cur_ <= _saved.rlim_max) {
            next.rlim_cur = new_cur_;
            TEST_ASSERT_EQUAL_INT (0, setrlimit (RLIMIT_NOFILE, &next));
            _active = true;
        }
    }

    ~fd_limit_guard_t ()
    {
        if (_active)
            (void) setrlimit (RLIMIT_NOFILE, &_saved);
    }

    bool active () const { return _active; }
    rlim_t saved_cur () const { return _saved.rlim_cur; }

  private:
    struct rlimit _saved;
    bool _active;
};

class dummy_poll_events_t ZLINK_FINAL : public zlink::i_poll_events
{
  public:
    void in_event () ZLINK_OVERRIDE {}
    void out_event () ZLINK_OVERRIDE {}
    void timer_event (int) ZLINK_OVERRIDE {}
};

void test_io_thread_fd_wake_dup_emfile_returns_error ()
{
    // Warm up once so any process-level lazy fds are already accounted for.
    {
        zlink::ctx_t *warmup = new zlink::ctx_t;
        (void) start_ctx_with_io_threads (warmup, 2);
        warmup->terminate ();
    }

    const int baseline_fds = count_open_fds ();

    // 1. Direct asio_poller_t::add_fd() EMFILE check: dup() failure must return
    // NULL with errno preserved as EMFILE and leak no descriptors.
    {
        zlink::thread_ctx_t thread_ctx;
        zlink::asio_poller_t poller (thread_ctx);
        dummy_poll_events_t events;
        const int src_fd = open ("/dev/null", O_RDONLY);
        TEST_ASSERT_TRUE (src_fd >= 0);

        const int before_poller_fds = count_open_fds ();
        const int cap = max_open_fd () + 1;
        fd_limit_guard_t limit (static_cast<rlim_t> (cap));
        TEST_ASSERT_TRUE (limit.active ());

        std::vector<int> fillers;
        for (;;) {
            const int f = dup (src_fd);
            if (f == -1) {
                TEST_ASSERT_EQUAL_INT (EMFILE, errno);
                break;
            }
            fillers.push_back (f);
        }

        errno = 0;
        zlink::asio_poller_t::handle_t h = poller.add_fd (src_fd, &events);
        const int saved_errno = errno;

        for (int f : fillers)
            ::close (f);

        TEST_ASSERT_NULL (h);
        TEST_ASSERT_EQUAL_INT (EMFILE, saved_errno);
        TEST_ASSERT_EQUAL_INT (before_poller_fds, count_open_fds ());

        ::close (src_fd);
    }

    // 2. Context startup (start_io_threads_locked) EMFILE check: measure exact
    // peak fd count for a 2-IO-thread ctx, then cap RLIMIT_NOFILE to 1 fd below
    // that peak so io_thread_t's add_fd() dup() fails with EMFILE. Startup must
    // return NULL cleanly (no abort) and release all resources.
    {
        int peak_fds = baseline_fds;
        {
            zlink::ctx_t *probe = new zlink::ctx_t;
            (void) start_ctx_with_io_threads (probe, 2);
            peak_fds = count_open_fds ();
            probe->terminate ();
        }
        TEST_ASSERT_TRUE (peak_fds > baseline_fds);

        const int after_probe_fds = count_open_fds ();
        TEST_ASSERT_EQUAL_INT (baseline_fds, after_probe_fds);

        const int fds_needed = peak_fds - baseline_fds;
        // Per-io_thread fd order on Linux (observed via strace):
        //   1. mailbox signaler eventfd2
        //   2. asio_poller_t::add_fd() dup()
        //   3. Boost.Asio interrupter eventfd2 (lazy on set_pollin)
        //   4. Boost.Asio epoll_create1 (throws if EMFILE)
        //   5. Boost.Asio timerfd_create (optional; tolerated if EMFILE)
        // Reserving exactly fds_needed - 4 slots makes add_fd()'s dup() fail
        // with EMFILE before Asio creates its epoll_reactor for the 2nd thread.
        TEST_ASSERT_TRUE (fds_needed >= 5);
        const int target_cap = max_open_fd () + fds_needed;
        {
            fd_limit_guard_t limit (static_cast<rlim_t> (target_cap));
            TEST_ASSERT_TRUE (limit.active ());

            const int devnull = open ("/dev/null", O_RDONLY);
            TEST_ASSERT_TRUE (devnull >= 0);
            std::vector<int> fillers;
            fillers.push_back (devnull);
            for (int open_now = count_open_fds (); open_now < target_cap - (fds_needed - 4);
                 open_now = count_open_fds ()) {
                const int f = dup (devnull);
                if (f == -1)
                    break;
                fillers.push_back (f);
            }

            zlink::ctx_t *ctx = new zlink::ctx_t;
            int io_count = 2;
            TEST_ASSERT_SUCCESS_ERRNO (ctx->set (ZLINK_IO_THREADS, &io_count, sizeof (io_count)));
            errno = 0;
            zlink::control_runtime_t *runtime = ctx->control_runtime ();
            const int saved_errno = errno;

            for (int f : fillers)
                ::close (f);

            TEST_ASSERT_NULL (runtime);
            TEST_ASSERT_EQUAL_INT (EMFILE, saved_errno);

            ctx->terminate ();
        }

        TEST_ASSERT_EQUAL_INT (baseline_fds, count_open_fds ());
    }
}
#endif

}

extern "C" int main ()
{
    UNITY_BEGIN ();
    RUN_TEST (test_io_thread_mailbox_uses_fd_wake_without_asio_post);
    RUN_TEST (test_io_thread_mailbox_multi_producer_drain_handoff);
    RUN_TEST (test_io_thread_mailbox_active_drain_stop_and_fd_cleanup);
#if defined ZLINK_HAVE_LINUX
    RUN_TEST (test_io_thread_fd_wake_dup_emfile_returns_error);
#endif
    return UNITY_END ();
}
