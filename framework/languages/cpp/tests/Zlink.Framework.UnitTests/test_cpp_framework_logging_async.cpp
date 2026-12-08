/* SPDX-License-Identifier: Elastic-2.0 */

#include <zlink/framework/contracts/configuration/logging.hpp>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

namespace
{

using namespace std::chrono_literals;
using namespace zlink::framework;

struct sink_state_t
{
    void consume (const log_record_t &record)
    {
        std::unique_lock lock (mutex);
        if ((hold_first && record.message == "first") || record.message == hold_message) {
            entered = true;
            changed.notify_all ();
            changed.wait (lock, [&] { return released; });
        }
        messages.push_back (record.message);
        threads.push_back (std::this_thread::get_id ());
        changed.notify_all ();
    }

    bool wait_for_first ()
    {
        std::unique_lock lock (mutex);
        return changed.wait_for (lock, 2s, [&] { return entered; });
    }

    bool wait_for_messages (std::size_t count)
    {
        std::unique_lock lock (mutex);
        return changed.wait_for (lock, 2s, [&] { return messages.size () >= count; });
    }

    void release ()
    {
        {
            const std::lock_guard lock (mutex);
            released = true;
        }
        changed.notify_all ();
    }

    std::mutex mutex;
    std::condition_variable changed;
    bool hold_first = false;
    std::string hold_message;
    bool entered = false;
    bool released = false;
    std::vector<std::string> messages;
    std::vector<std::thread::id> threads;
};

void configure (logging_builder_t &logging, sink_state_t &sink, logging_async_options_t options)
{
    logging.use_callback_sink ([&sink] (const log_record_t &record) { sink.consume (record); })
      .use_async (options)
      .set_min_level (log_level_t::trace);
}

TEST (FrameworkLoggingAsync, CallbackRunsOnLoggerWorker)
{
    sink_state_t sink;
    logging_builder_t logging;
    configure (logging, sink, {.queue_capacity = 8});
    const auto caller_thread = std::this_thread::get_id ();

    logging.create_logger ("async-test").info ("worker delivery");

    {
        ASSERT_TRUE (sink.wait_for_messages (1));
    }
    EXPECT_NE (sink.threads.front (), caller_thread);
    EXPECT_EQ (logging.captured_records ().size (), 1U);
}

TEST (FrameworkLoggingAsync, CallbackStaysSynchronousWithoutUseAsync)
{
    sink_state_t sink;
    logging_builder_t logging;
    logging.use_callback_sink ([&sink] (const log_record_t &record) { sink.consume (record); })
      .set_min_level (log_level_t::trace);
    const auto caller_thread = std::this_thread::get_id ();

    logging.create_logger ("sync-test").info ("caller delivery");

    ASSERT_EQ (sink.messages, (std::vector<std::string>{"caller delivery"}));
    EXPECT_EQ (sink.threads.front (), caller_thread);
}

TEST (FrameworkLoggingAsync, DropDebugPreservesQueuedInfo)
{
    sink_state_t sink;
    sink.hold_first = true;
    logging_builder_t logging;
    configure (logging, sink,
               {.queue_capacity = 1, .overflow_policy = logging_overflow_policy_t::drop_debug});
    const auto logger = logging.create_logger ("async-drop-debug");

    std::thread first ([&] { logger.info ("first"); });
    if (!sink.wait_for_first ()) {
        sink.release ();
        first.join ();
        FAIL () << "first record did not reach the worker";
        return;
    }
    logger.debug ("queued debug");
    logger.info ("important info");
    sink.release ();
    first.join ();

    ASSERT_TRUE (sink.wait_for_messages (2));
    EXPECT_EQ (sink.messages, (std::vector<std::string>{"first", "important info"}));
}

TEST (FrameworkLoggingAsync, DropDebugCountReturnsToZeroAfterDequeue)
{
    sink_state_t sink;
    sink.hold_first = true;
    logging_builder_t logging;
    configure (logging, sink,
               {.queue_capacity = 1, .overflow_policy = logging_overflow_policy_t::drop_debug});
    const auto logger = logging.create_logger ("async-drop-debug-count");

    std::thread first ([&] { logger.info ("first"); });
    if (!sink.wait_for_first ()) {
        sink.release ();
        first.join ();
        FAIL () << "first record did not reach the worker";
        return;
    }
    logger.debug ("queued debug");
    sink.release ();
    first.join ();
    ASSERT_TRUE (sink.wait_for_messages (2));

    {
        const std::lock_guard lock (sink.mutex);
        sink.entered = false;
        sink.released = false;
        sink.hold_message = "held worker";
    }
    logger.info ("held worker");
    if (!sink.wait_for_first ()) {
        sink.release ();
        FAIL () << "held record did not reach the worker";
        return;
    }
    logger.info ("queued info");
    logger.debug ("incoming debug");
    sink.release ();

    ASSERT_TRUE (sink.wait_for_messages (4));
    EXPECT_EQ (sink.messages,
               (std::vector<std::string>{"first", "queued debug", "held worker", "queued info"}));
}

TEST (FrameworkLoggingAsync, DropDebugRemovesDebugBeforeInfoInMixedQueue)
{
    sink_state_t sink;
    sink.hold_first = true;
    logging_builder_t logging;
    configure (logging, sink,
               {.queue_capacity = 2, .overflow_policy = logging_overflow_policy_t::drop_debug});
    const auto logger = logging.create_logger ("async-drop-debug-mixed");

    std::thread first ([&] { logger.info ("first"); });
    if (!sink.wait_for_first ()) {
        sink.release ();
        first.join ();
        FAIL () << "first record did not reach the worker";
        return;
    }
    logger.info ("queued info");
    logger.debug ("queued debug");
    logger.info ("incoming info");
    sink.release ();
    first.join ();

    ASSERT_TRUE (sink.wait_for_messages (3));
    EXPECT_EQ (sink.messages, (std::vector<std::string>{"first", "queued info", "incoming info"}));
}

TEST (FrameworkLoggingAsync, DropOldestReplacesTheOldestQueuedRecord)
{
    sink_state_t sink;
    sink.hold_first = true;
    logging_builder_t logging;
    configure (logging, sink,
               {.queue_capacity = 1, .overflow_policy = logging_overflow_policy_t::drop_oldest});
    const auto logger = logging.create_logger ("async-drop-oldest");

    std::thread first ([&] { logger.info ("first"); });
    if (!sink.wait_for_first ()) {
        sink.release ();
        first.join ();
        FAIL () << "first record did not reach the worker";
        return;
    }
    logger.info ("oldest queued");
    logger.info ("newest queued");
    sink.release ();
    first.join ();

    ASSERT_TRUE (sink.wait_for_messages (2));
    EXPECT_EQ (sink.messages, (std::vector<std::string>{"first", "newest queued"}));
}

TEST (FrameworkLoggingAsync, DropDebugNeverBlocksWhenQueueHasOnlyInfo)
{
    sink_state_t sink;
    sink.hold_first = true;
    logging_builder_t logging;
    configure (logging, sink,
               {.queue_capacity = 1, .overflow_policy = logging_overflow_policy_t::drop_debug});
    const auto logger = logging.create_logger ("async-drop-debug-info");

    std::thread first ([&] { logger.info ("first"); });
    if (!sink.wait_for_first ()) {
        sink.release ();
        first.join ();
        FAIL () << "first record did not reach the worker";
        return;
    }
    logger.info ("queued info");
    std::mutex caller_mutex;
    std::condition_variable caller_changed;
    bool caller_started = false;
    bool caller_finished = false;
    std::thread caller ([&] {
        {
            const std::lock_guard lock (caller_mutex);
            caller_started = true;
        }
        caller_changed.notify_one ();
        logger.info ("new info");
        {
            const std::lock_guard lock (caller_mutex);
            caller_finished = true;
        }
        caller_changed.notify_one ();
    });
    bool caller_did_start = false;
    bool finished_before_release = false;
    {
        std::unique_lock lock (caller_mutex);
        caller_did_start = caller_changed.wait_for (lock, 2s, [&] { return caller_started; });
        if (caller_did_start)
            finished_before_release =
              caller_changed.wait_for (lock, 2s, [&] { return caller_finished; });
    }
    sink.release ();
    caller.join ();
    first.join ();

    EXPECT_TRUE (caller_did_start);
    EXPECT_TRUE (finished_before_release);
    ASSERT_TRUE (sink.wait_for_messages (2));
    EXPECT_EQ (sink.messages, (std::vector<std::string>{"first", "new info"}));
}

TEST (FrameworkLoggingAsync, DropDebugNeverBlocksWhenDroppingIncomingDebug)
{
    sink_state_t sink;
    sink.hold_first = true;
    logging_builder_t logging;
    configure (logging, sink,
               {.queue_capacity = 1, .overflow_policy = logging_overflow_policy_t::drop_debug});
    const auto logger = logging.create_logger ("async-drop-debug-incoming");

    std::thread first ([&] { logger.info ("first"); });
    if (!sink.wait_for_first ()) {
        sink.release ();
        first.join ();
        FAIL () << "first record did not reach the worker";
        return;
    }
    logger.info ("queued info");
    logger.debug ("dropped debug");
    sink.release ();
    first.join ();

    ASSERT_TRUE (sink.wait_for_messages (2));
    EXPECT_EQ (sink.messages, (std::vector<std::string>{"first", "queued info"}));
}

TEST (FrameworkLoggingAsync, BlockWorkerReentryDropsOldestInsteadOfBlocking)
{
    std::mutex mutex;
    std::condition_variable changed;
    bool first_entered = false;
    bool release_first = false;
    std::vector<std::string> messages;
    logging_builder_t logging;
    logger_t<> logger;
    logging
      .use_callback_sink ([&] (const log_record_t &record) {
          if (record.message == "first") {
              {
                  std::unique_lock lock (mutex);
                  first_entered = true;
                  changed.notify_all ();
                  changed.wait_for (lock, 2s, [&] { return release_first; });
              }
              logger.info ("third");
          }
          const std::lock_guard lock (mutex);
          messages.push_back (record.message);
          changed.notify_all ();
      })
      .use_async ({.queue_capacity = 1, .overflow_policy = logging_overflow_policy_t::block})
      .set_min_level (log_level_t::trace);
    logger = logging.create_logger ("async-block-reentry");

    logger.info ("first");
    {
        std::unique_lock lock (mutex);
        ASSERT_TRUE (changed.wait_for (lock, 2s, [&] { return first_entered; }));
    }
    logger.info ("second");
    {
        const std::lock_guard lock (mutex);
        release_first = true;
    }
    changed.notify_all ();

    {
        std::unique_lock lock (mutex);
        ASSERT_TRUE (changed.wait_for (lock, 2s, [&] { return messages.size () >= 2; }));
        EXPECT_EQ (messages, (std::vector<std::string>{"first", "third"}));
    }
}

TEST (FrameworkLoggingAsync, ZeroQueueCapacityIsRejectedWithoutChangingBuilder)
{
    sink_state_t sink;
    logging_builder_t logging;
    logging.use_callback_sink ([&sink] (const log_record_t &record) { sink.consume (record); })
      .set_min_level (log_level_t::trace);
    const auto caller_thread = std::this_thread::get_id ();

    EXPECT_THROW (logging.use_async ({.queue_capacity = 0}), std::invalid_argument);
    logging.create_logger ("async-zero-capacity").info ("still synchronous");

    EXPECT_EQ (sink.messages, (std::vector<std::string>{"still synchronous"}));
    ASSERT_EQ (sink.threads.size (), 1U);
    EXPECT_EQ (sink.threads.front (), caller_thread);
}

TEST (FrameworkLoggingAsync, BlockWaitsForQueueSpaceWithoutDroppingRecords)
{
    sink_state_t sink;
    sink.hold_first = true;
    logging_builder_t logging;
    configure (logging, sink,
               {.queue_capacity = 1, .overflow_policy = logging_overflow_policy_t::block});
    const auto logger = logging.create_logger ("async-block");

    std::thread first ([&] { logger.info ("first"); });
    if (!sink.wait_for_first ()) {
        sink.release ();
        first.join ();
        FAIL () << "first record did not reach the worker";
        return;
    }
    logger.info ("queued");
    std::mutex caller_mutex;
    std::condition_variable caller_changed;
    bool caller_started = false;
    bool caller_finished = false;
    std::thread caller ([&] {
        {
            const std::lock_guard lock (caller_mutex);
            caller_started = true;
        }
        caller_changed.notify_one ();
        logger.info ("blocked caller");
        {
            const std::lock_guard lock (caller_mutex);
            caller_finished = true;
        }
        caller_changed.notify_one ();
    });
    bool started = false;
    {
        std::unique_lock lock (caller_mutex);
        started = caller_changed.wait_for (lock, 2s, [&] { return caller_started; });
    }
    if (!started) {
        sink.release ();
        caller.join ();
        FAIL () << "logging caller did not start";
        return;
    }
    const auto captured_deadline = std::chrono::steady_clock::now () + 2s;
    while (logging.captured_records ().size () < 3
           && std::chrono::steady_clock::now () < captured_deadline) {
        std::this_thread::yield ();
    }
    EXPECT_EQ (logging.captured_records ().size (), 3U);
    {
        const std::lock_guard lock (caller_mutex);
        EXPECT_FALSE (caller_finished);
    }

    sink.release ();
    caller.join ();
    first.join ();
    ASSERT_TRUE (sink.wait_for_messages (3));
    EXPECT_EQ (sink.messages, (std::vector<std::string>{"first", "queued", "blocked caller"}));
}

TEST (FrameworkLoggingAsync, DestructionDrainsQueuedRecords)
{
    sink_state_t sink;
    {
        logging_builder_t logging;
        configure (logging, sink, {.queue_capacity = 8});
        logging.create_logger ("async-drain").info ("drained");
    }

    EXPECT_EQ (sink.messages, (std::vector<std::string>{"drained"}));
}

} // namespace
