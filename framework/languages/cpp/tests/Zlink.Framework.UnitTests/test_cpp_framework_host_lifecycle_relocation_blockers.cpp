/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/owner_lease_options.hpp"
#include "../support/host_lifecycle_degraded_object_spot.hpp"
#include "../support/host_lifecycle_blocking_stop.hpp"
#include "../support/host_lifecycle_ready_probe.hpp"
#include "host_lifecycle_tests.hpp"

#include <zlink/json.hpp>

#include <zlink/framework.hpp>
#include "../support/relocation_unit_fixture.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_repository.hpp"
#include "runtime/locations/location_records.hpp"
#include "runtime/host/relocation_target_eligibility.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <exception>
#include <functional>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "../support/host_lifecycle_location_recovery_fixture.hpp"

namespace zlink::framework::test::host_lifecycle
{
using zlink::framework::test::relocation_unit_spot_t;

struct relocation_topology_event_handler_t
{
    using event_type = std::string;
    void handle (const event_type &) {}
};

static bool verify_topology_relocation (std::string_view label,
                                        std::function<void (zlink_framework_options_t &)> configure,
                                        relocation_reason_t expected_reason)
{
    auto app = app_t::create ();
    app.add_zlink_framework (std::move (configure));
    auto ready_probe = std::make_unique<ready_host_probe_t> ();
    auto *ready_view = ready_probe.get ();
    app.add_hosted_service (std::move (ready_probe));

    char program[] = "relocation-topology-preflight";
    char *arguments[] = {program, nullptr};
    int exit_code = -1;
    std::thread run_thread ([&] { exit_code = app.run (1, arguments); });
    const bool ready = ready_view->wait_ready ();
    relocation_result_t result;
    if (ready) {
        result = app
                   .relocate ({.mode = relocation_mode_t::planned_maintenance,
                               .deadline = std::chrono::seconds (1)})
                   .result ()
                   .value ();
    }
    const auto state = app.runtime_state ();
    const auto stopped = app.shutdown (std::chrono::seconds (2)).result ().value ();
    run_thread.join ();

    const bool permits_relocation = expected_reason == relocation_reason_t::none;
    const auto expected_outcome =
      permits_relocation ? relocation_outcome_t::relocated : relocation_outcome_t::blocked;
    const auto expected_state = permits_relocation ? framework_runtime_state_t::relocated
                                                   : framework_runtime_state_t::serving;
    const bool passed = ready && result.outcome == expected_outcome
                        && result.reason == expected_reason && state == expected_state
                        && stopped.outcome == termination_outcome_t::stopped && exit_code == 0;
    std::cout << label << (passed ? " passed" : " failed") << " ready=" << ready
              << " outcome=" << static_cast<int> (result.outcome)
              << " reason=" << static_cast<int> (result.reason)
              << " expected-reason=" << static_cast<int> (expected_reason)
              << " state=" << static_cast<int> (state)
              << " shutdown=" << static_cast<int> (stopped.outcome) << " exit=" << exit_code
              << '\n';
    return passed;
}

bool verify_degraded_host_blocks_and_resumes_relocation ()
{
    auto app = zlink::framework::app_t::create ();
    auto location_store = std::make_shared<recovering_location_store_t> ();
    auto &options = app.add_zlink_framework ();
    options.add_location_store (location_store);
    auto &locations = options.configure_locations ();
    locations.owner_lease_renew_interval = std::chrono::milliseconds (10);
    locations.owner_lease_renew_timeout = std::chrono::milliseconds (50);
    locations.owner_lease_ttl = std::chrono::seconds (3);
    locations.owner_lease_fencing_margin = zlink::framework::test::short_owner_lease_fencing_margin;
    locations.polling_interval = std::chrono::milliseconds (5);
    auto degraded_mesh = options.add_route_mesh ("degraded-relocation-host");
    degraded_mesh.channel_name ("degraded-relocation-channel").server ();
    degraded_mesh.set_object_role (zlink::framework::object_role_t::server)
      .set_routing_id (zlink::routing_id_t::from ("degraded-relocation-node"))
      .listen ("inproc://degraded-relocation-node")
      .add_spot_factory<degraded_object_spot_t> (
        "degraded-object",
        [] (zlink::framework::spot_context_t context) {
            return std::make_shared<degraded_object_spot_t> (std::move (context));
        },
        [] (auto &factory) { factory.recreate_on_relocation (); });
    auto service = std::make_unique<blocking_stop_service_t> ();
    auto *service_view = service.get ();
    app.add_hosted_service (std::move (service));

    auto ready_probe = std::make_unique<ready_host_probe_t> ();
    auto *ready_view = ready_probe.get ();
    app.add_hosted_service (std::move (ready_probe));

    char program[] = "degraded-relocation-host";
    char *arguments[] = {program, nullptr};
    int exit_code = -1;
    std::thread run_thread ([&] { exit_code = app.run (1, arguments); });
    service_view->wait_started ();
    const bool preparing_without_lease =
      !app.is_ready ()
      && app.runtime_state () == zlink::framework::framework_runtime_state_t::preparing;
    const auto blocked =
      app
        .relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                    .deadline = std::chrono::milliseconds (50)})
        .result ()
        .value ();
    const bool relocation_blocked =
      blocked.outcome == zlink::framework::relocation_outcome_t::blocked
      && blocked.reason == zlink::framework::relocation_reason_t::runtime_not_ready;

    location_store->recover ();
    auto services = app.advanced ().services ().build_provider ();
    auto &locations_repository = services.get_required<zlink::framework::location_repository_t> ();
    location_store->wait_for_publication ([&] {
        return !locations_repository.list_mesh_nodes_core ("degraded-relocation-host")
                  .result ()
                  .value ()
                  .items.empty ();
    });
    const bool recovery_completed = ready_view->wait_ready ();
    const auto resumed =
      app
        .relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                    .deadline = std::chrono::seconds (5)})
        .result ()
        .value ();
    // Spec 05-host-relocation-flow §5.1: recovery admits relocation, and this
    // host owns no workload that would require a target.
    const bool relocation_resumed =
      resumed.outcome == zlink::framework::relocation_outcome_t::relocated
      && resumed.reason == zlink::framework::relocation_reason_t::none;
    services.close ();

    auto shutdown = app.shutdown (std::chrono::seconds (1));
    service_view->wait_stop_entered ();
    service_view->release ();
    const auto stopped = shutdown.result ().value ();
    run_thread.join ();
    const bool passed =
      preparing_without_lease && relocation_blocked && recovery_completed && relocation_resumed
      && stopped.outcome == zlink::framework::termination_outcome_t::stopped && exit_code == 0;
    if (!passed) {
        std::cerr << "degraded host relocation admission did not close and resume"
                  << " preparing-without-lease=" << preparing_without_lease
                  << " blocked-reason=" << static_cast<int> (blocked.reason)
                  << " blocked=" << relocation_blocked
                  << " recovery-completed=" << recovery_completed
                  << " resumed=" << relocation_resumed
                  << " resumed-outcome=" << static_cast<int> (resumed.outcome)
                  << " resumed-reason=" << static_cast<int> (resumed.reason) << '\n';
    }
    return passed;
}

void configure_retry_relocation_app (
  zlink::framework::app_t &app,
  const std::shared_ptr<zlink::framework::runtime::in_memory_location_store_t> &location_store,
  std::string routing_id,
  bool per_actor_shell)
{
    app.add_zlink_framework ([location_store, per_actor_shell,
                              routing_id = std::move (routing_id)] (
                               zlink::framework::zlink_framework_options_t &options) {
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (location_store);
        options.configure_locations ().polling_interval = std::chrono::milliseconds (10);
        auto mesh = options.add_route_mesh ("host-relocation-retry-mesh");
        mesh.channel_name ("host-relocation-retry-channel").server ();
        mesh.set_object_role (zlink::framework::object_role_t::server)
          .listen ("tcp://127.0.0.1:0")
          .set_routing_id (zlink::routing_id_t::from (routing_id))
          .add_spot_factory<relocation_unit_spot_t> (
            "relocation-unit",
            [] (zlink::framework::spot_context_t context) {
                return std::make_shared<relocation_unit_spot_t> (std::move (context));
            },
            [per_actor_shell] (auto &factory) {
                factory.recreate_on_relocation ();
                if (per_actor_shell)
                    factory.set_execution_mode (
                      zlink::framework::user_spot_execution_mode_t::per_actor);
            });
    });
}

struct lone_host_relocation_t
{
    bool ready = false;
    bool unit_created = false;
    zlink::framework::relocation_result_t result;
    zlink::framework::framework_runtime_state_t state_after =
      zlink::framework::framework_runtime_state_t::preparing;
    zlink::framework::termination_result_t shutdown_result;
    std::chrono::milliseconds shutdown_elapsed{0};
    int exit_code = -1;
    bool stopped = false;
};

/* A host alone in its Mesh relocates with no other node to target. With
 * owns_unit it first creates one User Spot. */
lone_host_relocation_t relocate_lone_host (std::string routing_id,
                                           bool owns_unit,
                                           std::chrono::milliseconds deadline,
                                           bool per_actor_shell = false)
{
    const std::string mesh_name = "lone-host-relocation-mesh";
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([owns_unit, per_actor_shell, mesh_name,
                              routing_id = std::move (routing_id)] (
                               zlink::framework::zlink_framework_options_t &options) {
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.configure_locations ().polling_interval = std::chrono::milliseconds (10);
        auto mesh = options.add_route_mesh (mesh_name);
        mesh.channel_name ("lone-host-relocation-channel").server ();
        mesh.set_object_role (zlink::framework::object_role_t::server)
          .listen ("tcp://127.0.0.1:0")
          .set_routing_id (zlink::routing_id_t::from (routing_id));
        if (owns_unit) {
            mesh.add_spot_factory<relocation_unit_spot_t> (
              "relocation-unit",
              [] (zlink::framework::spot_context_t context) {
                  return std::make_shared<relocation_unit_spot_t> (std::move (context));
              },
              [per_actor_shell] (auto &factory) {
                  factory.recreate_on_relocation ();
                  if (per_actor_shell)
                      factory.set_execution_mode (
                        zlink::framework::user_spot_execution_mode_t::per_actor);
              });
        }
    });

    auto ready_probe = std::make_unique<ready_host_probe_t> ();
    auto *ready_view = ready_probe.get ();
    app.add_hosted_service (std::move (ready_probe));

    char program[] = "lone-host-relocation";
    char *arguments[] = {program, nullptr};
    int exit_code = -1;
    std::thread run_thread ([&] { exit_code = app.run (1, arguments); });

    lone_host_relocation_t observed;
    observed.ready = ready_view->wait_ready ();
    if (observed.ready && owns_unit) {
        auto services = app.advanced ().services ().build_provider ();
        observed.unit_created = static_cast<bool> (
          services.get_required<zlink::framework::spot_manager_t> ()
            .get_or_create (zlink::framework::spot_id_t ("relocation-unit"), "relocation-unit")
            .in_mesh (mesh_name)
            .timeout (std::chrono::seconds (1))
            .async ()
            .result ());
        services.close ();
    }
    if (observed.ready && (!owns_unit || observed.unit_created)) {
        observed.result =
          app
            .relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                        .deadline = deadline})
            .result ()
            .value ();
        observed.state_after = app.runtime_state ();
    }
    const auto shutdown_started = std::chrono::steady_clock::now ();
    const auto stopped = app.shutdown (std::chrono::seconds (2)).result ().value ();
    observed.shutdown_elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
      std::chrono::steady_clock::now () - shutdown_started);
    run_thread.join ();
    observed.shutdown_result = stopped;
    observed.exit_code = exit_code;
    observed.stopped =
      stopped.outcome == zlink::framework::termination_outcome_t::stopped && exit_code == 0;
    return observed;
}

/* Spec 05-host-relocation-flow §5.1 (#1947): a host with no Actor, User Spot or
 * Instance Spot needs no target and ends Relocated/None; a host that owns a
 * unit still needs a target and stays Serving when none exists. */
bool verify_host_relocation_needs_target_only_for_units ()
{
    // A workload-free host completes without waiting for a target.
    const auto empty =
      relocate_lone_host ("lone-empty-host", false, std::chrono::milliseconds (500));
    const bool empty_relocated =
      empty.ready && empty.result.outcome == zlink::framework::relocation_outcome_t::relocated
      && empty.result.reason == zlink::framework::relocation_reason_t::none
      && empty.state_after == zlink::framework::framework_runtime_state_t::relocated
      && empty.stopped;
    if (!empty_relocated) {
        std::cerr << "host with only mesh listeners must relocate without a target: ready="
                  << empty.ready << " outcome=" << static_cast<int> (empty.result.outcome)
                  << " reason=" << static_cast<int> (empty.result.reason)
                  << " state=" << static_cast<int> (empty.state_after)
                  << " stopped=" << empty.stopped
                  << " shutdown-outcome=" << static_cast<int> (empty.shutdown_result.outcome)
                  << " shutdown-reason=" << static_cast<int> (empty.shutdown_result.reason)
                  << " shutdown-ms=" << empty.shutdown_elapsed.count ()
                  << " exit=" << empty.exit_code << '\n';
    }

    const auto owner = relocate_lone_host ("lone-unit-host", true, std::chrono::milliseconds (1));
    const bool owner_blocked =
      owner.ready && owner.unit_created
      && owner.result.outcome == zlink::framework::relocation_outcome_t::blocked
      && owner.result.reason == zlink::framework::relocation_reason_t::target_unavailable
      && owner.state_after == zlink::framework::framework_runtime_state_t::serving && owner.stopped;
    if (!owner_blocked) {
        std::cerr << "host with a User Spot and no target must stay Blocked: ready=" << owner.ready
                  << " unit=" << owner.unit_created
                  << " outcome=" << static_cast<int> (owner.result.outcome)
                  << " reason=" << static_cast<int> (owner.result.reason)
                  << " state=" << static_cast<int> (owner.state_after)
                  << " stopped=" << owner.stopped
                  << " shutdown-outcome=" << static_cast<int> (owner.shutdown_result.outcome)
                  << " shutdown-reason=" << static_cast<int> (owner.shutdown_result.reason)
                  << " shutdown-ms=" << owner.shutdown_elapsed.count ()
                  << " exit=" << owner.exit_code << '\n';
    }
    const auto per_actor =
      relocate_lone_host ("lone-per-actor-shell", true, std::chrono::milliseconds (500), true);
    const bool per_actor_blocked =
      per_actor.ready && per_actor.unit_created
      && per_actor.result.outcome == zlink::framework::relocation_outcome_t::blocked
      && per_actor.result.reason == zlink::framework::relocation_reason_t::target_unavailable
      && per_actor.state_after == zlink::framework::framework_runtime_state_t::serving
      && per_actor.stopped;
    std::cout << "empty-host: relocated=" << empty_relocated
              << " outcome=" << static_cast<int> (empty.result.outcome)
              << " reason=" << static_cast<int> (empty.result.reason)
              << " state=" << static_cast<int> (empty.state_after) << " stopped=" << empty.stopped
              << '\n'
              << "unit-host: blocked=" << owner_blocked << " unit=" << owner.unit_created
              << " outcome=" << static_cast<int> (owner.result.outcome)
              << " reason=" << static_cast<int> (owner.result.reason)
              << " state=" << static_cast<int> (owner.state_after) << " stopped=" << owner.stopped
              << '\n'
              << "per-actor-shell-host: blocked=" << per_actor_blocked
              << " outcome=" << static_cast<int> (per_actor.result.outcome)
              << " reason=" << static_cast<int> (per_actor.result.reason)
              << " state=" << static_cast<int> (per_actor.state_after)
              << " stopped=" << per_actor.stopped
              << " shutdown-outcome=" << static_cast<int> (per_actor.shutdown_result.outcome)
              << " shutdown-reason=" << static_cast<int> (per_actor.shutdown_result.reason)
              << " shutdown-ms=" << per_actor.shutdown_elapsed.count ()
              << " exit=" << per_actor.exit_code << '\n';
    return empty_relocated && owner_blocked && per_actor_blocked;
}

bool verify_host_without_mesh_validates_target_version ()
{
    bool passed = true;
    for (const auto target_version : {-1, 0, 1}) {
        auto app = zlink::framework::app_t::create ();
        // No Store is needed when there are no relocation units (§5.1).
        app.add_zlink_framework ();
        auto probe = std::make_unique<ready_host_probe_t> ();
        auto *ready = probe.get ();
        app.add_hosted_service (std::move (probe));
        char program[] = "no-mesh-relocation-version";
        char *arguments[] = {program, nullptr};
        int exit_code = -1;
        std::thread run_thread ([&] { exit_code = app.run (1, arguments); });
        const bool serving = ready->wait_ready ();
        bool rejected = false;
        bool relocated = false;
        try {
            const auto result =
              app
                .relocate ({.mode = zlink::framework::relocation_mode_t::rolling_update,
                            .target_application_version = target_version,
                            .deadline = std::chrono::seconds (1)})
                .result ()
                .value ();
            relocated = result.outcome == zlink::framework::relocation_outcome_t::relocated
                        && result.reason == zlink::framework::relocation_reason_t::none
                        && result.effective_target_application_version == target_version;
            std::cout << "no-store result: target=" << target_version
                      << " outcome=" << static_cast<int> (result.outcome)
                      << " reason=" << static_cast<int> (result.reason) << '\n';
        }
        catch (const std::invalid_argument &) {
            rejected = true;
        }
        const bool correct_state =
          app.runtime_state ()
          == (target_version <= 0 ? zlink::framework::framework_runtime_state_t::serving
                                  : zlink::framework::framework_runtime_state_t::relocated);
        const auto stopped = app.shutdown (std::chrono::seconds (2)).result ().value ();
        run_thread.join ();
        const bool correct =
          serving && correct_state && (target_version <= 0 ? rejected : relocated)
          && stopped.outcome == zlink::framework::termination_outcome_t::stopped && exit_code == 0;
        std::cout << "no-mesh target=" << target_version << " rejected=" << rejected
                  << " relocated=" << relocated << " correct-state=" << correct_state
                  << " passed=" << correct << '\n';
        passed = correct && passed;
    }
    return passed;
}

bool verify_relocation_retry_after_target_unavailable (bool per_actor_shell)
{
    auto location_store =
      std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();

    auto source = zlink::framework::app_t::create ();
    configure_retry_relocation_app (source, location_store, "host-relocation-retry-source",
                                    per_actor_shell);
    auto source_probe = std::make_unique<ready_host_probe_t> ();
    auto *source_ready = source_probe.get ();
    source.add_hosted_service (std::move (source_probe));
    char source_program[] = "host-relocation-retry-source";
    char *source_arguments[] = {source_program, nullptr};
    int source_exit_code = -1;
    std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
    if (!source_ready->wait_ready ()) {
        source.request_stop ();
        source_thread.join ();
        std::cerr << "relocation retry source must reach Serving\n";
        return false;
    }

    auto services = source.advanced ().services ().build_provider ();
    const auto created =
      services.get_required<zlink::framework::spot_manager_t> ()
        .get_or_create (zlink::framework::spot_id_t ("retry-unit"), "relocation-unit")
        .in_mesh ("host-relocation-retry-mesh")
        .timeout (std::chrono::seconds (1))
        .async ()
        .result ();
    services.close ();
    if (!created) {
        source.request_stop ();
        source_thread.join ();
        std::cerr << "relocation retry source must own a User Spot: "
                  << (created.error () ? created.error ()->what () : "creation failed") << '\n';
        return false;
    }

    const auto first =
      source
        .relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                    .deadline = std::chrono::milliseconds (100)})
        .result ()
        .value ();
    if (first.outcome != zlink::framework::relocation_outcome_t::blocked
        || first.reason != zlink::framework::relocation_reason_t::target_unavailable
        || !source.is_ready ()) {
        source.request_stop ();
        source_thread.join ();
        std::cerr << "first relocation must return Blocked/TargetUnavailable "
                     "and preserve Serving: outcome="
                  << static_cast<int> (first.outcome)
                  << " reason=" << static_cast<int> (first.reason) << '\n';
        return false;
    }

    auto target = zlink::framework::app_t::create ();
    configure_retry_relocation_app (target, location_store, "host-relocation-retry-target",
                                    per_actor_shell);
    auto target_probe = std::make_unique<ready_host_probe_t> ();
    auto *target_ready = target_probe.get ();
    target.add_hosted_service (std::move (target_probe));
    char target_program[] = "host-relocation-retry-target";
    char *target_arguments[] = {target_program, nullptr};
    int target_exit_code = -1;
    std::thread target_thread ([&] { target_exit_code = target.run (1, target_arguments); });
    if (!target_ready->wait_ready ()) {
        target.request_stop ();
        source.request_stop ();
        target_thread.join ();
        source_thread.join ();
        std::cerr << "relocation retry target must reach Serving\n";
        return false;
    }

    // Closed Location admission ends the Store reads with ShuttingDown, but no shutdown was
    // requested: the host relocation reason stays StoreUnavailable.
    auto closed_services = source.advanced ().services ().build_provider ();
    auto &source_repository =
      closed_services.get_required<zlink::framework::location_repository_t> ();
    auto closed_access = std::make_shared<zlink::framework::location_repository_t::access_t> ();
    closed_access->admit = [&source] {
        return source.runtime_state () != zlink::framework::framework_runtime_state_t::relocating;
    };
    source_repository.configure_access (std::move (closed_access));
    const auto closed =
      source
        .relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                    .deadline = std::chrono::seconds (3)})
        .result ()
        .value ();
    source_repository.configure_access ({});
    closed_services.close ();
    const bool closed_reported =
      closed.outcome == zlink::framework::relocation_outcome_t::blocked
      && closed.reason == zlink::framework::relocation_reason_t::store_unavailable;

    const auto second =
      source
        .relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                    .deadline = std::chrono::seconds (3)})
        .result ()
        .value ();
    auto target_services = target.advanced ().services ().build_provider ();
    const auto authority =
      target_services.get_required<zlink::framework::location_repository_t> ()
        .read_authority_core (zlink::framework::runtime::spot_authority_key ("retry-unit"))
        .result ();
    target_services.close ();
    const auto target_shutdown_started = std::chrono::steady_clock::now ();
    const auto target_stopped = target.shutdown (std::chrono::seconds (2)).result ().value ();
    const auto target_shutdown_ms = std::chrono::duration_cast<std::chrono::milliseconds> (
      std::chrono::steady_clock::now () - target_shutdown_started);
    const auto source_shutdown_started = std::chrono::steady_clock::now ();
    const auto source_stopped = source.shutdown (std::chrono::seconds (2)).result ().value ();
    const auto source_shutdown_ms = std::chrono::duration_cast<std::chrono::milliseconds> (
      std::chrono::steady_clock::now () - source_shutdown_started);
    target_thread.join ();
    source_thread.join ();

    if (!closed_reported) {
        std::cerr << "closed Location admission must return Blocked/StoreUnavailable: outcome="
                  << static_cast<int> (closed.outcome)
                  << " reason=" << static_cast<int> (closed.reason) << '\n';
        return false;
    }
    if (second.outcome != zlink::framework::relocation_outcome_t::relocated
        || second.reason != zlink::framework::relocation_reason_t::none) {
        std::cerr << "second relocation must restart preflight and relocate: outcome="
                  << static_cast<int> (second.outcome)
                  << " reason=" << static_cast<int> (second.reason) << '\n';
        return false;
    }
    const auto *shell =
      authority ? std::get_if<zlink::framework::authority_snapshot_t> (&authority.value ())
                : nullptr;
    if (!shell || shell->allocation.target.node_rid.value () != "host-relocation-retry-target") {
        std::cerr << "User Spot authority must move to the target\n";
        return false;
    }
    const bool shutdown_ok =
      target_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && source_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && target_exit_code == 0 && source_exit_code == 0;
    if (!shutdown_ok) {
        std::cerr << "relocation retry shutdown failed: per-actor=" << per_actor_shell
                  << " target-outcome=" << static_cast<int> (target_stopped.outcome)
                  << " target-reason=" << static_cast<int> (target_stopped.reason)
                  << " target-ms=" << target_shutdown_ms.count ()
                  << " target-exit=" << target_exit_code
                  << " source-outcome=" << static_cast<int> (source_stopped.outcome)
                  << " source-reason=" << static_cast<int> (source_stopped.reason)
                  << " source-ms=" << source_shutdown_ms.count ()
                  << " source-exit=" << source_exit_code << '\n';
    }
    return shutdown_ok;
}

bool verify_relocation_target_eligibility_applies_full_narrowing ()
{
    using zlink::framework::framework_runtime_state_t;
    using zlink::framework::maintenance_policy_kind_t;
    using zlink::framework::mesh_node_descriptor_t;
    using zlink::framework::object_capability_t;
    using zlink::framework::object_role_t;
    using zlink::framework::placement_object_kind_t;
    using zlink::framework::relocation_unit_target_eligible;
    const zlink::framework::relocation_spot_requirement_t room{placement_object_kind_t::user_spot,
                                                               "room"};

    mesh_node_descriptor_t source;
    source.application_version = 7;
    source.maintenance_wave = "wave-a";
    source.object_capabilities.push_back (object_capability_t{
      placement_object_kind_t::user_spot, "room", maintenance_policy_kind_t::disabled, false, 0});
    source.object_capabilities.push_back (object_capability_t{
      placement_object_kind_t::actor, "player", maintenance_policy_kind_t::disabled, false, 0});

    const auto make_eligible = [] () {
        mesh_node_descriptor_t candidate;
        candidate.state = framework_runtime_state_t::serving;
        candidate.object_role = object_role_t::server;
        candidate.placement_weight = 100;
        candidate.application_version = 7;
        candidate.object_capabilities.push_back (
          object_capability_t{placement_object_kind_t::user_spot, "room",
                              maintenance_policy_kind_t::disabled, false, 0});
        candidate.object_capabilities.push_back (object_capability_t{
          placement_object_kind_t::actor, "player", maintenance_policy_kind_t::disabled, false, 0});
        return candidate;
    };

    if (!relocation_unit_target_eligible (source, make_eligible (), 7, room, {"player"})) {
        std::cerr << "eligible relocation target was wrongly rejected\n";
        return false;
    }

    // The pre-fix selector predicate checked only serving state, version, and
    // object-type support, so it accepted every candidate below. The frozen
    // 6-step narrowing (cpp interface 02-configuration-host) must reject them.
    struct rejection_case_t
    {
        const char *name;
        std::function<void (mesh_node_descriptor_t &)> mutate;
    };
    const rejection_case_t rejection_cases[] = {
      {"zero placement weight", [] (mesh_node_descriptor_t &c) { c.placement_weight = 0; }},
      {"not an Object Server",
       [] (mesh_node_descriptor_t &c) { c.object_role = object_role_t::none; }},
      {"same maintenance wave as source",
       [] (mesh_node_descriptor_t &c) { c.maintenance_wave = "wave-a"; }},
      {"exhausted actor capacity",
       [] (mesh_node_descriptor_t &c) {
           c.capacity.actors.limit = 1;
           c.capacity.actors.active = 1;
       }},
      {"wrong effective version", [] (mesh_node_descriptor_t &c) { c.application_version = 8; }},
    };
    for (const auto &item : rejection_cases) {
        auto candidate = make_eligible ();
        item.mutate (candidate);
        if (relocation_unit_target_eligible (source, candidate, 7, room, {"player"})) {
            std::cerr << "ineligible relocation target was accepted: " << item.name << "\n";
            return false;
        }
    }

    // Snapshot relocation policy requires a snapshot adapter on the candidate.
    {
        mesh_node_descriptor_t snapshot_source = source;
        snapshot_source.object_capabilities[0].policy = maintenance_policy_kind_t::snapshot;
        auto candidate = make_eligible ();
        candidate.object_capabilities[0].policy = maintenance_policy_kind_t::snapshot;
        candidate.object_capabilities[0].has_snapshot_adapter = false;
        if (relocation_unit_target_eligible (snapshot_source, candidate, 7, room, {"player"})) {
            std::cerr << "snapshot candidate without adapter was accepted\n";
            return false;
        }
        candidate.object_capabilities[0].has_snapshot_adapter = true;
        if (!relocation_unit_target_eligible (snapshot_source, candidate, 7, room, {"player"})) {
            std::cerr << "snapshot candidate with adapter was rejected\n";
            return false;
        }
    }

    // An actor-only unit (empty Spot type) imposes no user Spot requirement but
    // still applies the per-candidate gates.
    {
        auto candidate = make_eligible ();
        if (!relocation_unit_target_eligible (source, candidate, 7, std::nullopt, {"player"})) {
            std::cerr << "eligible actor-only target was rejected\n";
            return false;
        }
        candidate.placement_weight = 0;
        if (relocation_unit_target_eligible (source, candidate, 7, std::nullopt, {"player"})) {
            std::cerr << "ineligible actor-only target (zero weight) was accepted\n";
            return false;
        }
    }

    {
        auto candidate = make_eligible ();
        candidate.object_capabilities.erase (candidate.object_capabilities.begin ());
        if (!relocation_unit_target_eligible (source, candidate, 7, std::nullopt, {"player"})
            || relocation_unit_target_eligible (source, candidate, 7, room, {"player"})) {
            std::cerr << "unit eligibility must require only the unit's capabilities\n";
            return false;
        }
    }

    // Spec step 6: deterministic weighted draw over the eligible set. A higher
    // weight is preferred, the result is order-independent, and a zero weight is
    // excluded.
    {
        using zlink::framework::select_weighted_relocation_target;
        using weighted_set_t = std::vector<std::pair<std::string, std::uint32_t>>;

        const weighted_set_t high_low = {{"high", 3}, {"low", 1}};
        if (select_weighted_relocation_target (high_low) != std::optional<std::string> ("high")) {
            std::cerr << "weighted draw did not prefer the higher weight\n";
            return false;
        }
        const weighted_set_t low_high = {{"low", 1}, {"high", 3}};
        if (select_weighted_relocation_target (low_high) != std::optional<std::string> ("high")) {
            std::cerr << "weighted draw was not order-independent\n";
            return false;
        }
        const weighted_set_t single = {{"only", 1}};
        if (select_weighted_relocation_target (single) != std::optional<std::string> ("only")) {
            std::cerr << "weighted draw did not return the sole candidate\n";
            return false;
        }
        const weighted_set_t empty_set = {};
        if (select_weighted_relocation_target (empty_set).has_value ()) {
            std::cerr << "weighted draw returned a target for an empty set\n";
            return false;
        }
        const weighted_set_t zero_and_positive = {{"zero", 0}, {"positive", 2}};
        if (select_weighted_relocation_target (zero_and_positive)
            != std::optional<std::string> ("positive")) {
            std::cerr << "weighted draw did not exclude the zero-weight candidate\n";
            return false;
        }
    }

    return true;
}

int verify_relocation_topology ()
{
    const bool discovery_client = verify_topology_relocation (
      "ClientServer client without endpoints",
      [] (zlink_framework_options_t &options) {
          options.add_location_store (std::make_shared<runtime::in_memory_location_store_t> ());
          options.add_client_server_channel ("discovered-orders").client ();
      },
      relocation_reason_t::none);
    const bool discovery_subscriber = verify_topology_relocation (
      "Fanout subscriber without endpoints",
      [] (zlink_framework_options_t &options) {
          options.add_location_store (std::make_shared<runtime::in_memory_location_store_t> ());
          options.handlers ().group ("events").add_publish<relocation_topology_event_handler_t> ();
          options.add_fanout_channel ("discovered-events")
            .enable_subscriber ()
            .use_handler_group ("events");
      },
      relocation_reason_t::none);
    const bool manual_client = verify_topology_relocation (
      "manual ClientServer topology",
      [] (zlink_framework_options_t &options) {
          options.add_client_server_channel ("manual-orders")
            .client ()
            .connect ("tcp://127.0.0.1:29999");
      },
      relocation_reason_t::manual_topology_unsupported);
    const bool manual_subscriber = verify_topology_relocation (
      "manual Fanout subscriber topology",
      [] (zlink_framework_options_t &options) {
          options.handlers ().group ("events").add_publish<relocation_topology_event_handler_t> ();
          options.add_fanout_channel ("manual-events")
            .connect ("tcp://127.0.0.1:29997")
            .use_handler_group ("events");
      },
      relocation_reason_t::manual_topology_unsupported);
    const bool undiscoverable_publisher = verify_topology_relocation (
      "Fanout publisher without descriptor discovery",
      [] (zlink_framework_options_t &options) {
          options.add_fanout_channel ("local-events").enable_publisher ("inproc://local-events");
      },
      relocation_reason_t::manual_topology_unsupported);
    const bool manual_mesh = verify_topology_relocation (
      "manual RouteMesh topology",
      [] (zlink_framework_options_t &options) {
          auto node = options.add_route_mesh ("retire-manual-mesh");
          node.set_object_role (object_role_t::none);
          node.channel_name ("retire-manual-channel").client ();
          node.set_routing_id (zlink::routing_id_t::from ("retire-manual-node"))
            .listen ("inproc://cpp-retire-manual-node");
          node.peer_connections ().connect ("tcp://127.0.0.1:29998");
      },
      relocation_reason_t::manual_topology_unsupported);
    return discovery_client && discovery_subscriber && manual_client && manual_subscriber
               && undiscoverable_publisher && manual_mesh
             ? EXIT_SUCCESS
             : EXIT_FAILURE;
}
}
