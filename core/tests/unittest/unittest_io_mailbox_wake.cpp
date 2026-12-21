/* SPDX-License-Identifier: MPL-2.0 */

#include "../testutil_unity.hpp"

#include "core/command.hpp"
#include "core/ctx.hpp"
#include "core/io_thread.hpp"
#include "core/mailbox.hpp"
#include "core/object.hpp"
#include "sockets/common/routed_submit_target.hpp"
#include "sockets/common/socket_base.hpp"

#include <boost/asio.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <vector>

void setUp ()
{
    zlink::mailbox_t::test_set_io_hooks (NULL, NULL);
    zlink::mailbox_t::test_reset_asio_post_count ();
}

void tearDown ()
{
    zlink::mailbox_t::test_set_io_hooks (NULL, NULL);
}

namespace
{
class recorder_object_t ZLINK_FINAL : public zlink::object_t
{
  public:
    recorder_object_t (zlink::ctx_t *ctx_, uint32_t tid_) :
        zlink::object_t (ctx_, tid_),
        _count (0),
        _order_ok (true)
    {
    }

    void process_seqnum () ZLINK_OVERRIDE {}

    void process_own (zlink::own_t *object_) ZLINK_OVERRIDE
    {
        const uint64_t seq = reinterpret_cast<uintptr_t> (object_);
        std::lock_guard<std::mutex> lock (_mu);
        if (seq != _count)
            _order_ok = false;
        ++_count;
        _values.push_back (seq);
    }

    uint64_t count () const
    {
        std::lock_guard<std::mutex> lock (_mu);
        return _count;
    }

    bool order_ok () const
    {
        std::lock_guard<std::mutex> lock (_mu);
        return _order_ok;
    }

  private:
    mutable std::mutex _mu;
    uint64_t _count;
    bool _order_ok;
    std::vector<uint64_t> _values;
};

zlink::command_t make_seq_command (recorder_object_t *dest_, uint64_t seq_)
{
    zlink::command_t cmd;
    cmd.destination = dest_;
    cmd.type = zlink::command_t::own;
    cmd.args.own.object =
      reinterpret_cast<zlink::own_t *> (static_cast<uintptr_t> (seq_));
    return cmd;
}

struct direct_drain_state_t
{
    zlink::mailbox_t *mailbox;
    std::atomic<uint64_t> drained_count;
    std::atomic<bool> order_ok;

    direct_drain_state_t (zlink::mailbox_t *mb_) :
        mailbox (mb_),
        drained_count (0),
        order_ok (true)
    {
    }

    static void handler (void *arg_)
    {
        direct_drain_state_t *self =
          static_cast<direct_drain_state_t *> (arg_);
        self->drain ();
    }

    void drain ()
    {
        do {
            zlink::command_t cmd;
            int rc = mailbox->recv (&cmd, 0);
            while (rc == 0 || errno == EINTR) {
                if (rc == 0) {
                    const uint64_t expected =
                      drained_count.load (std::memory_order_relaxed);
                    if (cmd.args.activate_write.generation != expected)
                        order_ok.store (false, std::memory_order_release);
                    drained_count.store (expected + 1,
                                         std::memory_order_release);
                }
                rc = mailbox->recv (&cmd, 0);
            }
        } while (mailbox->reschedule_if_needed ());
    }
};

// (a) Awake state: 1,000 cross-thread send() calls cause 0 boost::asio::post
// calls and all 1,000 commands are drained strictly in order.
void test_awake_send_skips_asio_post_and_preserves_order ()
{
    boost::asio::io_context io (1);
    auto work = boost::asio::make_work_guard (io);

    zlink::mailbox_t mailbox;
    direct_drain_state_t state (&mailbox);
    mailbox.attach_io_loop (&io, &direct_drain_state_t::handler, &state);
    zlink::mailbox_t::test_reset_asio_post_count ();

    const uint64_t total_cmds = 1000;
    std::thread sender ([&mailbox, total_cmds] () {
        for (uint64_t i = 0; i < total_cmds; ++i) {
            zlink::command_t cmd;
            cmd.destination = NULL;
            cmd.type = zlink::command_t::activate_write;
            cmd.args.activate_write.generation = i;
            cmd.args.activate_write.msgs_read = 0;
            cmd.args.activate_write.bytes_read = 0;
            mailbox.send (cmd);
        }
    });
    sender.join ();

    TEST_ASSERT_EQUAL_UINT64 (0, zlink::mailbox_t::test_asio_post_count ());
    TEST_ASSERT_TRUE (mailbox.try_consume_io_pending ());
    state.drain ();
    TEST_ASSERT_EQUAL_UINT64 (
      total_cmds, state.drained_count.load (std::memory_order_acquire));
    TEST_ASSERT_TRUE (state.order_ok.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_UINT64 (0, zlink::mailbox_t::test_asio_post_count ());
}

// Globals for Dekker boundary hooks (one test runs at a time).
struct dekker_sleep_hook_ctx_t
{
    zlink::mailbox_t *mailbox;
    std::atomic<bool> fired;
};

dekker_sleep_hook_ctx_t *g_sleep_hook_ctx = NULL;

void on_after_sleep_fence ()
{
    dekker_sleep_hook_ctx_t *ctx = g_sleep_hook_ctx;
    if (!ctx || ctx->fired.exchange (true, std::memory_order_acq_rel))
        return;

    std::thread sender ([ctx] () {
        zlink::command_t cmd;
        cmd.destination = NULL;
        cmd.type = zlink::command_t::activate_write;
        cmd.args.activate_write.generation = 0;
        cmd.args.activate_write.msgs_read = 0;
        cmd.args.activate_write.bytes_read = 0;
        ctx->mailbox->send (cmd);
    });
    sender.join ();
}

// (b)(i) Sender completes send() right after begin_io_sleep() fence(seq_cst):
// begin_io_sleep() must return false so the IO thread drains without sleeping.
void test_dekker_send_after_sleep_fence_prevents_sleep ()
{
    boost::asio::io_context io (1);
    auto work = boost::asio::make_work_guard (io);

    zlink::mailbox_t mailbox;
    direct_drain_state_t state (&mailbox);
    mailbox.attach_io_loop (&io, &direct_drain_state_t::handler, &state);
    zlink::mailbox_t::test_reset_asio_post_count ();

    dekker_sleep_hook_ctx_t hook_ctx;
    hook_ctx.mailbox = &mailbox;
    hook_ctx.fired.store (false, std::memory_order_release);
    g_sleep_hook_ctx = &hook_ctx;
    zlink::mailbox_t::test_set_io_hooks (NULL, &on_after_sleep_fence);

    const bool may_sleep = mailbox.begin_io_sleep ();
    mailbox.end_io_sleep ();

    zlink::mailbox_t::test_set_io_hooks (NULL, NULL);
    g_sleep_hook_ctx = NULL;

    TEST_ASSERT_TRUE (hook_ctx.fired.load (std::memory_order_acquire));
    TEST_ASSERT_FALSE (may_sleep);
    TEST_ASSERT_TRUE (mailbox.try_consume_io_pending ());
    state.drain ();
    TEST_ASSERT_EQUAL_UINT64 (
      1, state.drained_count.load (std::memory_order_acquire));
    TEST_ASSERT_TRUE (state.order_ok.load (std::memory_order_acquire));
}

struct dekker_send_hook_ctx_t
{
    std::atomic<bool> fired;
    std::mutex mu;
    std::condition_variable cv;
    bool start_io_sleep;
    bool io_entering_sleep;
};

dekker_send_hook_ctx_t *g_send_hook_ctx = NULL;

void on_after_send_fence ()
{
    dekker_send_hook_ctx_t *ctx = g_send_hook_ctx;
    if (!ctx || ctx->fired.exchange (true, std::memory_order_acq_rel))
        return;

    {
        std::lock_guard<std::mutex> lock (ctx->mu);
        ctx->start_io_sleep = true;
    }
    ctx->cv.notify_one ();

    std::unique_lock<std::mutex> lock (ctx->mu);
    ctx->cv.wait (lock, [ctx] () { return ctx->io_entering_sleep; });
    lock.unlock ();

    // Give the IO thread a brief window to block inside run_one_for(5000ms)
    // before the sender resumes and observes _io_sleeping == true.
    std::this_thread::sleep_for (std::chrono::milliseconds (20));
}

// (b)(ii) IO thread enters run_one_for(5000ms) right after sender
// fence(seq_cst): when sender resumes, it observes _io_sleeping == true,
// posts a wake, and wakes the IO thread immediately (< 200ms).
void test_dekker_sleep_after_send_fence_triggers_wake ()
{
    boost::asio::io_context io (1);
    auto work = boost::asio::make_work_guard (io);

    zlink::mailbox_t mailbox;
    direct_drain_state_t state (&mailbox);
    mailbox.attach_io_loop (&io, &direct_drain_state_t::handler, &state);
    zlink::mailbox_t::test_reset_asio_post_count ();

    dekker_send_hook_ctx_t hook_ctx;
    hook_ctx.fired.store (false, std::memory_order_release);
    hook_ctx.start_io_sleep = false;
    hook_ctx.io_entering_sleep = false;
    g_send_hook_ctx = &hook_ctx;
    zlink::mailbox_t::test_set_io_hooks (&on_after_send_fence, NULL);

    std::atomic<int64_t> sleep_elapsed_ms (-1);
    std::thread io_thread ([&] () {
        {
            std::unique_lock<std::mutex> lock (hook_ctx.mu);
            hook_ctx.cv.wait (
              lock, [&hook_ctx] () { return hook_ctx.start_io_sleep; });
        }
        // Publish _io_sleeping = true and force entering run_one_for(5000ms)
        // to simulate the store-load window where IO missed _io_pending.
        (void) mailbox.begin_io_sleep ();
        {
            std::lock_guard<std::mutex> lock (hook_ctx.mu);
            hook_ctx.io_entering_sleep = true;
        }
        hook_ctx.cv.notify_one ();

        const auto start = std::chrono::steady_clock::now ();
        io.run_one_for (std::chrono::milliseconds (5000));
        const auto end = std::chrono::steady_clock::now ();
        mailbox.end_io_sleep ();
        sleep_elapsed_ms.store (
          std::chrono::duration_cast<std::chrono::milliseconds> (end - start)
            .count (),
          std::memory_order_release);
    });

    std::thread sender ([&mailbox] () {
        zlink::command_t cmd;
        cmd.destination = NULL;
        cmd.type = zlink::command_t::activate_write;
        cmd.args.activate_write.generation = 0;
        cmd.args.activate_write.msgs_read = 0;
        cmd.args.activate_write.bytes_read = 0;
        mailbox.send (cmd);
    });

    sender.join ();
    io_thread.join ();

    zlink::mailbox_t::test_set_io_hooks (NULL, NULL);
    g_send_hook_ctx = NULL;

    TEST_ASSERT_TRUE (hook_ctx.fired.load (std::memory_order_acquire));
    const int64_t elapsed = sleep_elapsed_ms.load (std::memory_order_acquire);
    TEST_ASSERT_GREATER_OR_EQUAL_INT64 (0, elapsed);
    TEST_ASSERT_LESS_THAN_INT64 (200, elapsed);
    TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (
      1, zlink::mailbox_t::test_asio_post_count ());
    TEST_ASSERT_EQUAL_UINT64 (
      1, state.drained_count.load (std::memory_order_acquire));
    TEST_ASSERT_TRUE (state.order_ok.load (std::memory_order_acquire));
}

// (c) io_thread_t::stop() must not drop residual _io_pending commands.
void test_io_thread_stop_drains_pending_commands ()
{
    zlink::ctx_t *ctx = new zlink::ctx_t ();
    // Create and immediately close a dummy socket so ctx initializes and starts
    // its real I/O threads with valid registered mailbox slots.
    zlink::socket_base_t *s = ctx->create_socket (ZLINK_CORE_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (s);
    zlink::io_thread_t *io_thread = ctx->choose_io_thread (0);
    TEST_ASSERT_NOT_NULL (io_thread);
    TEST_ASSERT_EQUAL_INT (0, ctx->close_socket_and_wait (s, 2000));

    recorder_object_t recorder (ctx, io_thread->get_tid ());

    const uint64_t total_cmds = 200;
    zlink::mailbox_t *mb = io_thread->get_mailbox ();
    for (uint64_t i = 0; i < total_cmds; ++i)
        mb->send (make_seq_command (&recorder, i));

    // Issue stop immediately behind the burst so commands remain in _io_pending.
    io_thread->stop ();

    // terminate() joins the I/O thread after its loop exits and frees ctx.
    ctx->terminate ();
    TEST_ASSERT_EQUAL_UINT64 (total_cmds, recorder.count ());
    TEST_ASSERT_TRUE (recorder.order_ok ());
}
}

int main ()
{
    setup_test_environment ();

    UNITY_BEGIN ();
    RUN_TEST (test_awake_send_skips_asio_post_and_preserves_order);
    RUN_TEST (test_dekker_send_after_sleep_fence_prevents_sleep);
    RUN_TEST (test_dekker_sleep_after_send_fence_triggers_wake);
    RUN_TEST (test_io_thread_stop_drains_pending_commands);
    return UNITY_END ();
}
