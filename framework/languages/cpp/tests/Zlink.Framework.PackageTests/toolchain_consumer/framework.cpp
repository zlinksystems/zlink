#include <zlink/framework.hpp>

#include <chrono>
#include <exception>
#include <future>
#include <memory>
#include <string_view>
#include <thread>

namespace
{

using namespace std::chrono_literals;
using namespace zlink::framework;

bool submit_call ()
{
    auto completed = std::make_shared<std::promise<result_t<int>>> ();
    auto ready = completed->get_future ().share ();
    request_call_t<int> call (
      "package-exit",
      [completed, ready] (const std::string &, std::chrono::milliseconds,
                          const request_call_t<int>::metadata_map_t &) {
          if (!detail::submit_blocking_call ([completed] {
                  completed->set_value (result_t<int>::success (1));
              }))
              return request_task_t<int> (result_t<int>::failure (
                framework_error_kind_t::shutting_down, "blocking call executor rejected work"));
          return request_task_t<int> (ready.get ());
      });
    return call.submit () == 1;
}

bool stop_app (app_t &app)
{
    std::promise<int> done;
    auto result = done.get_future ();
    std::thread runner ([&] {
        try {
            char name[] = "prebuilt-framework-consumer";
            char *argv[] = {name, nullptr};
            done.set_value (app.run (1, argv));
        }
        catch (...) {
            done.set_exception (std::current_exception ());
        }
    });
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!app.is_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    const bool started = app.is_ready ();
    app.request_stop ();
    runner.join ();
    return started && result.get () == 0;
}

} // namespace

int main (int argc, char **argv)
{
    if (argc != 2)
        return 1;
    const std::string_view mode (argv[1]);
    if (mode == "process-exit")
        return submit_call () ? 0 : 1;
    if (mode == "process-exit-after-host") {
        app_t app;
        app.add_zlink_framework ();
        return stop_app (app) && submit_call () ? 0 : 1;
    }
    return 1;
}
