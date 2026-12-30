/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/diagnostics/runtime_observation.hpp"
#include "runtime/handlers/handler_registry_runtime.hpp"
#include "runtime/streams/stream_runtime.hpp"

#include <zlink/framework/contracts/channels/call.hpp>
#include <zlink/framework/contracts/configuration/app.hpp>

#include <chrono>
#include <cstdlib>
#include <future>
#include <memory>
#include <string_view>

namespace
{
using namespace zlink::framework;
using namespace std::chrono_literals;

bool exercise (std::string_view name)
{
    auto done = std::make_shared<std::promise<void>> ();
    auto completed = done->get_future ();
    auto signal = [done] { done->set_value (); };
    if (name == "handler") {
        detail::handler_invocation_executor ()->submit (signal);
    } else if (name == "stream") {
        detail::configure_stream_dispatch_executor ();
        detail::stream_dispatch_executor_for_batch ()->submit (signal);
    } else if (name == "call") {
        if (!detail::submit_blocking_call (signal))
            return false;
    } else if (name == "observation") {
        if (!observation_detail::schedule_runtime_observation_work (signal))
            return false;
    } else if (name == "multicast") {
        auto task = detail::submit_logical_multicast_task (
          [signal] {
              signal ();
              return result_t<void>::success ();
          },
          5s);
        if (!task.result ())
            return false;
    } else {
        return false;
    }
    return completed.wait_for (5s) == std::future_status::ready;
}

class exercise_service_t final : public hosted_service_t
{
  public:
    exercise_service_t (app_t &app, std::string_view name, bool &passed) :
        _app (app), _name (name), _passed (passed)
    {
    }

    task_t<void> start (service_provider_t &) override
    {
        if (_name == "live")
            std::exit (exercise ("handler") && exercise ("stream") ? EXIT_SUCCESS : EXIT_FAILURE);
        _passed = exercise (_name);
        _app.stop ();
        co_return;
    }

    void stop () noexcept override {}

  private:
    app_t &_app;
    std::string_view _name;
    bool &_passed;
};
} // namespace

extern "C" __declspec (dllexport) int run_process_executor (const char *name, bool hosted)
{
    if (!hosted)
        return exercise (name) ? 0 : 1;
    bool passed = false;
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &) {});
    app.add_hosted_service (std::make_unique<exercise_service_t> (app, name, passed));
    return app.run (0, nullptr) == 0 && passed ? 0 : 1;
}
