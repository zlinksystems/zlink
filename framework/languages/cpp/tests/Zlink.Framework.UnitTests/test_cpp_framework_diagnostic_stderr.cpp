/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/streams/stream_host_service_internal.hpp"
#include "metric_test_reader.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <future>
#include <poll.h>
#include <string>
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
} // namespace
