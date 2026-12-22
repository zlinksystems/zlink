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
#include <dirent.h>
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
    int count = 0;
    while (readdir (dir) != NULL)
        ++count;
    closedir (dir);
    return count;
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

}

extern "C" int main ()
{
    UNITY_BEGIN ();
    RUN_TEST (test_io_thread_mailbox_uses_fd_wake_without_asio_post);
    RUN_TEST (test_io_thread_mailbox_multi_producer_drain_handoff);
    RUN_TEST (test_io_thread_mailbox_active_drain_stop_and_fd_cleanup);
    return UNITY_END ();
}
