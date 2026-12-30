/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/diagnostics/runtime_observation.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/handlers/handler_registry_runtime.hpp"
#include "runtime/streams/stream_runtime.hpp"

#include <zlink/framework/contracts/channels/call.hpp>
#include <zlink/framework/contracts/configuration/app.hpp>

#include <array>
#include <windows.h>
#include <iostream>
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
    if (name == "released" || name == "held") {
        bool held = name == "held";
        auto end = std::shared_ptr<int> (new int, [done, held] (int *v) {
            delete v;
            if (!held) done->set_value ();
        });
        auto task = detail::submit_logical_multicast_task (
          [end = std::move (end), done, held] {
              std::cout << "complete\n";
              if (held) {
                  HANDLE gate = CreateEventW (nullptr, TRUE, FALSE, nullptr);
                  if (gate) {
                      done->set_value ();
                      WaitForSingleObject (gate, INFINITE);
                  }
              }
              return result_t<void>::success ();
          }, 5s);
        if (!task.result ()) return false;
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

struct host_check_t
{
    std::array<std::weak_ptr<runtime::offload_executor_t>, 3> workers;
    bool passed = false;

    bool exercise_workers ()
    {
        workers = {detail::handler_invocation_executor (),
                   detail::stream_dispatch_executor_for_batch (), runtime::transport_workers ()};
        for (auto &weak : workers) {
            auto executor = weak.lock ();
            if (!executor)
                return false;
            auto done = std::make_shared<std::promise<void>> ();
            auto completed = done->get_future ();
            executor->submit ([done] { done->set_value (); });
            if (completed.wait_for (5s) != std::future_status::ready)
                return false;
        }
        return true;
    }

    bool stopped () const
    {
        for (const auto &weak : workers) {
            if (auto executor = weak.lock (); executor && executor->owned_thread_count () != 0)
                return false;
        }
        return !detail::stream_dispatch_executor_for_batch ();
    }
};

class exercise_service_t final : public hosted_service_t
{
  public:
    exercise_service_t (app_t &app, std::string_view name, host_check_t &check) :
        _app (app), _name (name), _check (check)
    {
    }

    task_t<void> start (service_provider_t &) override
    {
        const bool started = _check.exercise_workers ();
        if (_name == "live")
            std::exit (started ? EXIT_SUCCESS : EXIT_FAILURE);
        _check.passed = started && exercise (_name);
        _app.stop ();
        co_return;
    }

    void stop () noexcept override {}

  private:
    app_t &_app;
    std::string_view _name;
    host_check_t &_check;
};
} // namespace

extern "C" __declspec (dllexport) int run_process_executor (const char *name, bool hosted)
{
    if (!hosted)
        return exercise (name) ? 0 : 1;
    host_check_t check;
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ().add_stream_node ("clients").bind ().register_session ("session");
    app.add_hosted_service (std::make_unique<exercise_service_t> (app, name, check));
    return app.run (0, nullptr) == 0 && check.passed && check.stopped () ? 0 : 1;
}
