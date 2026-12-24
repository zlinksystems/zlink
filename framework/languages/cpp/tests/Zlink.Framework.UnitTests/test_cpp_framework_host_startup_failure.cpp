/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/owner_lease_options.hpp"
#include <zlink/framework.hpp>
#include "runtime/configuration/service_scope.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/utils/poll_interval_wait.hpp"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <thread>

namespace
{
using namespace zlink::framework;
constexpr auto observation_budget = std::chrono::seconds (3);
constexpr auto observation_interval = std::chrono::milliseconds (1);

bool wait_until_ready (const app_t &app)
{
    const auto deadline = std::chrono::steady_clock::now () + observation_budget;
    while (!app.is_ready () && std::chrono::steady_clock::now () < deadline)
        runtime::wait_poll_interval (observation_interval);
    return app.is_ready ();
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
void fail_store_release ()
{
    throw std::runtime_error ("injected Store release failure");
}

class shutdown_store_release_probe_t final : public hosted_service_t,
                                             public runtime::hosted_service_lifecycle_t
{
  public:
    task_t<void> start (service_provider_t &) override { co_return; }
    void stop () noexcept override {}
    void seal_application_dispatch () noexcept override
    {
        detail::service_scope_access_t::before_store_release_for_test = fail_store_release;
    }
};

bool verifies_shared_shutdown_after_store_release_failure ()
{
    auto app = app_t::create ();
    app.add_zlink_framework ().add_location_store (
      std::make_shared<runtime::in_memory_location_store_t> ());
    app.add_hosted_service (std::make_unique<shutdown_store_release_probe_t> ());
    char program[] = "shutdown-store-release";
    char *arguments[] = {program, nullptr};
    int exit_code = -1;
    std::thread run_thread ([&] { exit_code = app.run (1, arguments); });
    if (!wait_until_ready (app)) {
        app.request_stop ();
        run_thread.join ();
        std::cerr << "host must finish startup before shared shutdown\n";
        return false;
    }

    const auto terminal = app.shutdown (observation_budget).result_for (observation_budget);
    if (!terminal)
        app.request_stop ();
    run_thread.join ();
    if (!terminal || !*terminal
        || terminal->value ().outcome != termination_outcome_t::force_stopped
        || terminal->value ().reason != termination_reason_t::teardown_failed || exit_code != 0) {
        std::cerr
          << "Store release failure must complete shared shutdown as ForceStopped/TeardownFailed\n";
        return false;
    }
    return true;
}
#endif

bool verifies_startup_conflict (termination_outcome_t outcome, termination_reason_t reason)
{
    auto store = std::make_shared<runtime::in_memory_location_store_t> ();
    auto owner = app_t::create ();
    auto conflict = app_t::create ();
    for (auto *app : {&owner, &conflict}) {
        auto &options = app->add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (store);
        options.add_route_mesh ("startup-conflict")
          .listen ("tcp://127.0.0.1:0")
          .set_routing_id (zlink::routing_id_t::from ("startup-conflict"));
    }
    char program[] = "startup-conflict";
    char *arguments[] = {program, nullptr};
    int owner_result = -1;
    std::thread owner_thread ([&] { owner_result = owner.run (1, arguments); });
    if (!wait_until_ready (owner)) {
        owner.request_stop ();
        owner_thread.join ();
        std::cerr << "owner must finish startup before conflict is submitted\n";
        return false;
    }

    std::atomic_bool completed{false};
    int conflict_result = -1;
    std::thread conflict_thread ([&] {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (reason == termination_reason_t::teardown_failed)
            detail::service_scope_access_t::before_store_release_for_test = fail_store_release;
#endif
        conflict_result = conflict.run (1, arguments);
        completed.store (true, std::memory_order_release);
    });
    const auto conflict_deadline = std::chrono::steady_clock::now () + observation_budget;
    while (!completed.load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < conflict_deadline)
        runtime::wait_poll_interval (observation_interval);
    const bool failed_startup = completed.load (std::memory_order_acquire);
    conflict.request_stop ();
    conflict_thread.join ();
    owner.request_stop ();
    owner_thread.join ();
    if (!failed_startup || conflict_result == 0 || owner_result != 0) {
        std::cerr << "RoutingId conflict must fail host startup\n";
        return false;
    }
    const auto terminal = conflict.shutdown ().result_for (observation_budget);
    if (!terminal || !*terminal || terminal->value ().outcome != outcome
        || terminal->value ().reason != reason) {
        std::cerr << "startup conflict must publish its terminal outcome and reason\n";
        return false;
    }
    return true;
}
} // namespace

int main (int, char **)
{
    if (!verifies_startup_conflict (termination_outcome_t::stopped, termination_reason_t::none))
        return EXIT_FAILURE;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (!verifies_startup_conflict (termination_outcome_t::force_stopped,
                                    termination_reason_t::teardown_failed)
        || !verifies_shared_shutdown_after_store_release_failure ())
        return EXIT_FAILURE;
#endif
    return EXIT_SUCCESS;
}
