/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/diagnostics/diagnostic_stderr.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/diagnostics/process_telemetry_delivery.hpp"
#include "runtime/streams/stream_host_service_internal.hpp"
#include "metric_test_reader.hpp"

#include <zlink/framework/contracts/configuration/app.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <thread>
#include <unistd.h>

namespace
{
using namespace std::chrono_literals;
namespace fw = zlink::framework;

struct stderr_pipe_t
{
    int ends[2]{-1, -1};
    int saved_stderr = -1;

    ~stderr_pipe_t ()
    {
        if (saved_stderr >= 0) {
            (void) ::dup2 (saved_stderr, STDERR_FILENO);
            ::close (saved_stderr);
        }
        for (const auto fd : ends) {
            if (fd >= 0)
                ::close (fd);
        }
    }

    std::string read_bytes (std::size_t size) const
    {
        std::string bytes;
        while (bytes.size () < size) {
            pollfd readable{ends[0], POLLIN, 0};
            if (::poll (&readable, 1, 2000) != 1)
                break;
            std::array<char, 4096> buffer;
            const auto count =
              ::read (ends[0], buffer.data (), std::min (buffer.size (), size - bytes.size ()));
            if (count <= 0)
                break;
            bytes.append (buffer.data (), static_cast<std::size_t> (count));
        }
        return bytes;
    }
};

TEST (DiagnosticStderr, StreamReceiveTraceDoesNotWaitForStderr)
{
    constexpr std::size_t waiting = 8192;
    constexpr std::size_t submitted = waiting + 8;
    ASSERT_EQ (::setenv ("ZLINK_CPP_HOST_STOP_TRACE", "0", 1), 0);
    ASSERT_EQ (::setenv ("ZLINK_CPP_STREAM_TRACE", "1", 1), 0);
    ASSERT_TRUE (fw::runtime::stream_host_detail::stream_trace_enabled ());

    metric_test::provider_t metrics (false);
    const auto provider = metrics.api ();
    const auto registration = fw::detail::register_process_telemetry ();
    fw::detail::bind_process_telemetry_metrics (registration->id, provider,
                                                provider->GetMeter ("zlink.framework"));

    stderr_pipe_t pipe;
    ASSERT_EQ (::pipe2 (pipe.ends, O_CLOEXEC), 0);
    const auto pipe_capacity = ::fcntl (pipe.ends[1], F_GETPIPE_SZ);
    ASSERT_GT (pipe_capacity, 0);
    const std::string filler (static_cast<std::size_t> (pipe_capacity), 'x');
    ASSERT_EQ (::write (pipe.ends[1], filler.data (), filler.size ()), pipe_capacity);
    ASSERT_EQ (std::fflush (stderr), 0);
    pipe.saved_stderr = ::dup (STDERR_FILENO);
    ASSERT_GE (pipe.saved_stderr, 0);
    ASSERT_EQ (::dup2 (pipe.ends[1], STDERR_FILENO), STDERR_FILENO);

    auto caller = std::async (std::launch::async, [] {
        fw::stream_snapshot_t stream;
        stream.name = "test";
        stream.bind_endpoint = "inproc://trace";
        using namespace fw::runtime;
        for (std::size_t index = 0; index < submitted; ++index)
            trace_stream_host ("core-recv", stream, std::nullopt, std::to_string (index));
    });
    const bool caller_finished = caller.wait_for (2s) == std::future_status::ready;
    EXPECT_TRUE (caller_finished) << "caller waited with stderr pipe full";
    const auto consumed_filler = pipe.read_bytes (filler.size ());
    EXPECT_TRUE (consumed_filler == filler);

    const auto line = [] (std::size_t index) {
        return "zlink-cpp-stream-trace side=server stage=core-recv stream=test"
               " endpoint=inproc://trace "
               + std::to_string (index) + '\n';
    };
    // The synchronous implementation writes every line once the pipe has room.
    const auto minimum_delivered = caller_finished ? waiting : submitted;
    std::string expected;
    for (std::size_t index = 0; index < minimum_delivered; ++index)
        expected += line (index);
    const auto delivered = pipe.read_bytes (expected.size ());
    caller.get ();
    EXPECT_TRUE (delivered == expected) << "delivered " << delivered.size () << " bytes, expected "
                                        << expected.size () << " in submission order";
    if (!caller_finished)
        return;

    // Once the first record drains, all drops from the completed caller are exportable.
    double dropped = 0;
    for (const auto &point : metrics.collect_fields ("zlink.observability.events.overflow")) {
        if (point.at ("source") == "diagnostic")
            dropped += std::stod (point.at ("value"));
    }
    // The worker may have dequeued one record while the pipe was full.
    EXPECT_GE (dropped, submitted - waiting - 1);
    EXPECT_LE (dropped, submitted - waiting);
    if (dropped == submitted - waiting - 1) {
        const auto last = line (waiting);
        EXPECT_EQ (pipe.read_bytes (last.size ()), last);
    }
}

class failing_start_service_t final : public fw::hosted_service_t
{
  public:
    fw::task_t<void> start (fw::service_provider_t &) override
    {
        throw std::runtime_error ("diagnostic stderr test failure");
        co_return;
    }

    void stop () noexcept override {}
};

TEST (DiagnosticStderr, HostLeaseAdmitsOnlyRecordsSubmittedBeforeRetirement)
{
    ASSERT_EQ (::setenv ("ZLINK_CPP_STREAM_TRACE", "1", 1), 0);
    ASSERT_EQ (::setenv ("ZLINK_CPP_HOST_STOP_TRACE", "0", 1), 0);
    ASSERT_TRUE (fw::runtime::stream_host_detail::stream_trace_enabled ());

    stderr_pipe_t pipe;
    ASSERT_EQ (::pipe2 (pipe.ends, O_CLOEXEC | O_NONBLOCK), 0);
    pipe.saved_stderr = ::dup (STDERR_FILENO);
    ASSERT_GE (pipe.saved_stderr, 0);
    ASSERT_EQ (::dup2 (pipe.ends[1], STDERR_FILENO), STDERR_FILENO);

    fw::dispatch_options_t options;
    fw::detail::dispatch_options_access_t::register_telemetry (options);
    fw::stream_snapshot_t stream;
    stream.name = "lease-test";
    stream.bind_endpoint = "inproc://lease-test";
    fw::runtime::stream_host_detail::trace_stream_host_enabled (
      "lease-before", stream, std::nullopt, {}, &options);
    fw::detail::dispatch_options_access_t::retire_telemetry (options);
    fw::runtime::stream_host_detail::trace_stream_host_enabled (
      "lease-after", stream, std::nullopt, {}, &options);

    std::string received;
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    while (std::chrono::steady_clock::now () < deadline
           && received.find ('\n') == std::string::npos) {
        std::array<char, 128> buffer{};
        const auto count = ::read (pipe.ends[0], buffer.data (), buffer.size ());
        if (count > 0)
            received.append (buffer.data (), static_cast<std::size_t> (count));
        else
            std::this_thread::yield ();
    }
    EXPECT_EQ (received,
               "zlink-cpp-stream-trace side=server stage=lease-before stream=lease-test"
               " endpoint=inproc://lease-test\n");
    pollfd late_record{pipe.ends[0], POLLIN, 0};
    EXPECT_EQ (::poll (&late_record, 1, 50), 0);
}

TEST (DiagnosticStderr, RunFailureWritesSynchronouslyWithBlockedAndSaturatedWorker)
{
    struct blocker_t
    {
        std::mutex mutex;
        std::condition_variable changed;
        bool entered = false;
    };
    const auto blocker = std::make_shared<blocker_t> ();
    auto app = fw::app_t::create ();
    auto &dispatch = app.add_zlink_framework ().configure_dispatch ();
    dispatch.message_flow (fw::message_flow_log_mode_t::normal);
    fw::detail::dispatch_options_access_t::set_observer_for_tests (
      dispatch, [blocker] (const fw::message_flow_event_t &) {
          std::unique_lock lock (blocker->mutex);
          blocker->entered = true;
          blocker->changed.notify_all ();
          blocker->changed.wait (lock, [] { return false; });
      });
    fw::detail::message_flow_tracer_t (dispatch).trace (
      fw::message_flow_event_t{.outcome = fw::message_flow_outcome_t::received,
                               .surface = fw::dispatch_error_surface_t::channel,
                               .message_kind = fw::dispatch_message_kind_t::request});
    {
        std::unique_lock lock (blocker->mutex);
        ASSERT_TRUE (blocker->changed.wait_for (lock, 2s, [&] { return blocker->entered; }));
    }

    stderr_pipe_t pipe;
    ASSERT_EQ (::pipe2 (pipe.ends, O_CLOEXEC | O_NONBLOCK), 0);
    pipe.saved_stderr = ::dup (STDERR_FILENO);
    ASSERT_GE (pipe.saved_stderr, 0);
    ASSERT_EQ (::dup2 (pipe.ends[1], STDERR_FILENO), STDERR_FILENO);

    auto run_failure = [] {
        auto failing = fw::app_t::create ();
        failing.add_hosted_service (std::make_unique<failing_start_service_t> ());
        char program[] = "diagnostic-stderr-test";
        char *arguments[]{program, nullptr};
        return failing.run (1, arguments);
    };
    const auto read_failure_line = [&] {
        std::array<char, 1024> buffer{};
        const auto count = ::read (pipe.ends[0], buffer.data (), buffer.size ());
        return count > 0 ? std::string (buffer.data (), static_cast<std::size_t> (count))
                         : std::string{};
    };

    ASSERT_EQ (run_failure (), 1);
    EXPECT_NE (
      read_failure_line ().find ("zlink application failed: diagnostic stderr test failure\n"),
      std::string::npos);

    constexpr std::size_t capacity = 8192;
    for (std::size_t index = 0; index < capacity; ++index)
        fw::detail::submit_diagnostic_stderr ("queued");
    ASSERT_EQ (run_failure (), 1);
    EXPECT_NE (
      read_failure_line ().find ("zlink application failed: diagnostic stderr test failure\n"),
      std::string::npos);
}
} // namespace
