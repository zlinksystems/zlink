/* SPDX-License-Identifier: Elastic-2.0 */
// Links the static Framework library into an application of two translation units that both include
// the public headers, then starts and stops a host.

#include <zlink/framework.hpp>

#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <thread>

namespace fw = zlink::framework;

std::unique_ptr<fw::hosted_service_t> make_started_service (std::promise<void> &started);

int main (int argc, char **argv)
{
    std::promise<void> started;
    auto running = started.get_future ();
    auto app = fw::app_t::create ();
    app.add_hosted_service (make_started_service (started));
    int exit_code = -1;
    std::thread host ([&] { exit_code = app.run (argc, argv); });
    const bool serving = running.wait_for (std::chrono::seconds (30)) == std::future_status::ready;
    // Once a host has started, a timed wait checks this thread's Actor execution context, a
    // thread_local that several objects of the library use.
    const fw::task_t<void> ready (fw::result_t<void>::success ());
    const bool waited = serving && ready.result_for (std::chrono::seconds (1)).has_value ();
    app.stop ();
    host.join ();
    std::cout << "static consumer serving=" << serving << " waited=" << waited
              << " exit=" << exit_code << '\n';
    return serving && waited && exit_code == 0 ? 0 : 1;
}
