/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/diagnostics/process_telemetry_delivery.hpp"
#include "runtime/diagnostics/telemetry_record.hpp"

#include <zlink/framework/contracts/configuration/app.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

namespace
{
using namespace std::chrono_literals;
namespace fw = zlink::framework;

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

// A dedicated executable owns the blocked process telemetry worker.
TEST (DiagnosticStderr, RunFailureWritesSynchronouslyWithBlockedAndSaturatedWorker)
{
    ASSERT_EQ (::setenv ("ZLINK_CPP_HOST_STOP_TRACE", "0", 1), 0);
    const auto registration = fw::detail::register_process_telemetry ();
    auto entered = std::make_shared<std::promise<void>> ();
    auto exited = std::make_shared<std::promise<void>> ();
    auto worker_entered = entered->get_future ();
    auto worker_exited = exited->get_future ();
    // Destruction also releases the wait if a fatal assertion ends the test.
    std::promise<void> release;
    fw::detail::telemetry_record_t blocker{};
    blocker.observer = [entered, exited, released = release.get_future ().share ()] (const void *) {
        entered->set_value ();
        released.wait ();
        exited->set_value ();
    };
    fw::detail::submit_process_telemetry (registration->id, std::move (blocker));
    ASSERT_EQ (worker_entered.wait_for (2s), std::future_status::ready);

    constexpr std::string_view message = "zlink application failed: diagnostic stderr test failure";
    const auto check_run_failure = [&] (const char *phase) {
        SCOPED_TRACE (phase);
        const auto critical_calls = std::make_shared<std::atomic<int>> (0);
        auto app = fw::app_t::create ();
        app.logging ().use_callback_sink ([critical_calls, caller = std::this_thread::get_id (),
                                           message] (const fw::log_record_t &record) {
            if (record.category == "zlink.framework.host"
                && record.level == fw::log_level_t::critical && record.message == message
                && std::this_thread::get_id () == caller)
                ++*critical_calls;
        });
        app.add_hosted_service (std::make_unique<failing_start_service_t> ());
        testing::internal::CaptureStderr ();
        const auto result = app.run (0, nullptr);
        const auto output = testing::internal::GetCapturedStderr ();
        EXPECT_EQ (result, 1);
        EXPECT_NE (output.find (std::string (message) + '\n'), std::string::npos);
        EXPECT_EQ (critical_calls->load (), 1)
          << "critical sink must run on the caller before return";
    };
    check_run_failure ("worker blocked");

    constexpr std::size_t capacity = 8192;
    for (std::size_t index = 0; index < capacity; ++index)
        fw::detail::submit_process_telemetry (registration->id, {});
    const auto dropped = fw::detail::telemetry_dropped ();
    fw::detail::submit_process_telemetry (registration->id, {});
    EXPECT_EQ (fw::detail::telemetry_dropped (), dropped + 1);
    check_run_failure ("worker blocked with full queue");

    auto failing_logger_app = fw::app_t::create ();
    failing_logger_app.logging ().use_file (".");
    failing_logger_app.add_hosted_service (std::make_unique<failing_start_service_t> ());
    testing::internal::CaptureStderr ();
    const auto result = failing_logger_app.run (0, nullptr);
    const auto output = testing::internal::GetCapturedStderr ();
    EXPECT_EQ (result, 1);
    constexpr std::string_view logging_failure = "zlink application failure logging failed: ";
    const auto position = output.find (logging_failure);
    EXPECT_NE (position, std::string::npos);
    if (position != std::string::npos)
        EXPECT_EQ (output.find (logging_failure, position + logging_failure.size ()),
                   std::string::npos);

    release.set_value ();
    EXPECT_EQ (worker_exited.wait_for (2s), std::future_status::ready);
}
} // namespace
