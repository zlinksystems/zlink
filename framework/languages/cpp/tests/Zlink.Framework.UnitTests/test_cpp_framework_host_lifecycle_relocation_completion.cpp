/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/shutdown_mesh_observation.hpp"
#include "host_lifecycle_tests.hpp"
#include "runtime/host/host_relocation_test_probe.hpp"

#include <zlink/json.hpp>

#include <zlink/framework.hpp>
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_repository.hpp"
#include "runtime/locations/location_records.hpp"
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

#include "../support/host_lifecycle_relocation_ready_fixture.hpp"

#include "../support/host_lifecycle_wait.hpp"

namespace zlink::framework::test::host_lifecycle
{
constexpr auto host_relocation_mesh_name = "host-relocation-mesh";

class relocation_source_service_t final : public zlink::framework::hosted_service_t
{
  public:
    relocation_source_service_t (zlink::framework::app_t &app,
                                 std::shared_ptr<std::atomic_bool> submit_ready) :
        _app (&app), _submit_ready (std::move (submit_ready))
    {
    }

    zlink::framework::task_t<void> start (zlink::framework::service_provider_t &services) override
    {
        auto manager = services.get_required<zlink::framework::spot_manager_t> ();
        auto client = _app->advanced ().zlink ().route_client (
          services.get_required<zlink::framework::serializer_registry_t> ());
        _sender = std::thread (
          [this, manager = std::move (manager), client = std::move (client)] () mutable {
              const auto create_deadline =
                std::chrono::steady_clock::now () + std::chrono::seconds (5);
              std::string last_create_error;
              while (!_stop.load (std::memory_order_acquire)
                     && std::chrono::steady_clock::now () < create_deadline) {
                  const auto created =
                    manager
                      .get_or_create (zlink::framework::spot_id_t ("host-relocation-spot"),
                                      "host-relocation-spot")
                      .in_mesh (host_relocation_mesh_name)
                      .timeout (std::chrono::seconds (1))
                      .async ()
                      .result ();
                  if (created) {
                      created_spot.store (true, std::memory_order_release);
                      break;
                  }
                  if (last_create_error.empty ())
                      last_create_error =
                        created.error () ? created.error ()->what () : "Spot create failed";
                  std::this_thread::sleep_for (std::chrono::milliseconds (10));
              }
              if (!created_spot.load (std::memory_order_acquire)) {
                  error = std::move (last_create_error);
                  return;
              }
              while (!_stop.load (std::memory_order_acquire)
                     && !_submit_ready->load (std::memory_order_acquire))
                  std::this_thread::sleep_for (std::chrono::milliseconds (1));
              if (_stop.load (std::memory_order_acquire))
                  return;
              const auto submitted =
                client
                  .send_to_spot (zlink::framework::spot_id_t ("host-relocation-spot"),
                                 relocation_ready_message_t{1})
                  .async ()
                  .result ();
              if (submitted)
                  ready_sent.store (true, std::memory_order_release);
              else
                  error = submitted.error () ? submitted.error ()->what ()
                                             : "readiness message submission failed";
          });
        co_return;
    }

    void stop () noexcept override
    {
        _stop.store (true, std::memory_order_release);
        _submit_ready->store (true, std::memory_order_release);
        if (_sender.joinable ())
            _sender.join ();
    }

    std::atomic_bool created_spot{false};
    std::atomic_bool ready_sent{false};
    std::string error;

  private:
    zlink::framework::app_t *_app;
    std::shared_ptr<std::atomic_bool> _submit_ready;
    std::atomic_bool _stop{false};
    std::thread _sender;
};

class relocation_ready_adapter_t final
    : public zlink::framework::spot_relocation_adapter_t<relocation_ready_spot_t>
{
  public:
    zlink::framework::task_t<std::vector<std::byte>> capture (relocation_ready_spot_t &,
                                                              std::stop_token) override
    {
        if (capture_release) {
            capture_entered->complete (zlink::framework::result_t<void>::success ());
            co_await capture_release->task ();
        }
        co_return std::vector<std::byte>{std::byte{0x51}, std::byte{0x52}};
    }

    zlink::framework::task_t<void> restore (relocation_ready_spot_t &spot,
                                            std::vector<std::byte> payload,
                                            std::stop_token) override
    {
        spot.restored = true;
        restored.store (payload == std::vector<std::byte>{std::byte{0x51}, std::byte{0x52}},
                        std::memory_order_release);
        co_return;
    }

    static inline std::atomic_bool restored{false};
    static inline std::shared_ptr<zlink::framework::task_completion_source_t<void>> capture_entered;
    static inline std::shared_ptr<zlink::framework::task_completion_source_t<void>> capture_release;
};

void configure_relocation_app (
  zlink::framework::app_t &app,
  const std::shared_ptr<zlink::framework::location_store_t> &location_store,
  std::string routing_id)
{
    app.add_zlink_framework ([location_store, routing_id = std::move (routing_id)] (
                               zlink::framework::zlink_framework_options_t &options) {
        options.configure_dispatch ().message_flow (
          zlink::framework::message_flow_log_mode_t::normal);
        options.add_location_store (location_store);
        options.configure_locations ().polling_interval = std::chrono::milliseconds (10);
        auto mesh = options.add_route_mesh (host_relocation_mesh_name);
        mesh.channel_name ("host-relocation-channel").server ();
        mesh.set_object_role (zlink::framework::object_role_t::server)
          .listen ("tcp://127.0.0.1:0")
          .set_routing_id (zlink::routing_id_t::from (routing_id))
          .add_spot_factory<relocation_ready_spot_t> (
            "host-relocation-spot",
            [] (zlink::framework::spot_context_t context) {
                return std::make_shared<relocation_ready_spot_t> (std::move (context));
            },
            [] (auto &factory) {
                factory.set_execution_mode (
                  zlink::framework::user_spot_execution_mode_t::spot_wide);
                factory.set_relocation_coordination_mode (
                  zlink::framework::spot_relocation_coordination_mode_t::application_signaled);
                factory.template preserve_state_with<relocation_ready_adapter_t> ();
            });
    });
}

bool verify_relocating_status_closes_admission ()
{
    auto location_store =
      std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    auto submit_ready = std::make_shared<std::atomic_bool> (false);

    auto source = zlink::framework::app_t::create ();
    configure_relocation_app (source, location_store, "host-status-relocation-source");
    auto source_service = std::make_unique<relocation_source_service_t> (source, submit_ready);
    auto *source_service_view = source_service.get ();
    source.add_hosted_service (std::move (source_service));
    char source_program[] = "host-status-relocation-source";
    char *source_arguments[] = {source_program, nullptr};
    int source_exit_code = -1;
    std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
    if (!wait_until (
          [&] {
              return source.is_ready ()
                     && source_service_view->created_spot.load (std::memory_order_acquire);
          },
          std::chrono::seconds (7))) {
        source.request_stop ();
        source_thread.join ();
        std::cerr << "status source must create its application-signaled Spot\n";
        return false;
    }

    auto target = zlink::framework::app_t::create ();
    configure_relocation_app (target, location_store, "host-status-relocation-target");
    char target_program[] = "host-status-relocation-target";
    char *target_arguments[] = {target_program, nullptr};
    int target_exit_code = -1;
    std::thread target_thread ([&] { target_exit_code = target.run (1, target_arguments); });
    if (!wait_until ([&] { return target.is_ready (); }, std::chrono::seconds (2))) {
        target.request_stop ();
        source.request_stop ();
        target_thread.join ();
        source_thread.join ();
        std::cerr << "status relocation target must reach Serving\n";
        return false;
    }

    auto source_services = source.advanced ().services ().build_provider ();
    auto target_services = target.advanced ().services ().build_provider ();
    auto &source_mesh = source_services.get_required<zlink::framework::route_mesh_runtime_t> ();
    auto &target_mesh = target_services.get_required<zlink::framework::route_mesh_runtime_t> ();
    const auto peers_ready = wait_until (
      [&] {
          return source_mesh.snapshot (host_relocation_mesh_name)->ready_peer_count > 0
                 && target_mesh.snapshot (host_relocation_mesh_name)->ready_peer_count > 0;
      },
      std::chrono::seconds (7));
    auto &runtime = source_services.get_required<zlink::framework::framework_runtime_t> ();
    auto relocation =
      source.relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                        .deadline = std::chrono::milliseconds (250)});
    zlink::framework::framework_runtime_status_t relocating_status;
    const auto observed_relocating = wait_until (
      [&] {
          relocating_status = runtime.status ();
          return relocating_status.state == zlink::framework::framework_runtime_state_t::relocating;
      },
      std::chrono::milliseconds (100));
    const auto result = relocation.result ().value ();
    const auto serving_status = runtime.status ();
    source_services.close ();
    target_services.close ();

    const auto target_stopped = target.shutdown (std::chrono::seconds (2)).result ().value ();
    const auto source_stopped = source.shutdown (std::chrono::seconds (2)).result ().value ();
    target_thread.join ();
    source_thread.join ();

    const bool passed =
      peers_ready && observed_relocating && !relocating_status.is_ready
      && !relocating_status.accepting_work
      && result.outcome == zlink::framework::relocation_outcome_t::blocked
      && result.reason == zlink::framework::relocation_reason_t::deadline_exceeded
      && serving_status.state == zlink::framework::framework_runtime_state_t::serving
      && serving_status.is_ready && serving_status.accepting_work
      && target_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && source_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && target_exit_code == 0 && source_exit_code == 0;
    if (!passed) {
        std::cerr << "Relocating status must close admission and restore it only in Serving: "
                  << "peers=" << peers_ready << " observed=" << observed_relocating
                  << " accepting=" << relocating_status.accepting_work
                  << " outcome=" << static_cast<int> (result.outcome)
                  << " reason=" << static_cast<int> (result.reason)
                  << " serving-state=" << static_cast<int> (serving_status.state)
                  << " serving-ready=" << serving_status.is_ready
                  << " serving-accepting=" << serving_status.accepting_work
                  << " target-stop=" << static_cast<int> (target_stopped.outcome) << ":"
                  << static_cast<int> (target_stopped.reason)
                  << " source-stop=" << static_cast<int> (source_stopped.outcome) << ":"
                  << static_cast<int> (source_stopped.reason) << " target-exit=" << target_exit_code
                  << " source-exit=" << source_exit_code << '\n';
    }
    return passed;
}

bool verify_relocation_join_ignores_deadline ()
{
    auto location_store =
      std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    auto submit_ready = std::make_shared<std::atomic_bool> (false);

    auto source = zlink::framework::app_t::create ();
    configure_relocation_app (source, location_store, "host-join-relocation-source");
    auto source_service = std::make_unique<relocation_source_service_t> (source, submit_ready);
    auto *source_service_view = source_service.get ();
    source.add_hosted_service (std::move (source_service));
    char source_program[] = "host-join-relocation-source";
    char *source_arguments[] = {source_program, nullptr};
    int source_exit_code = -1;
    std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
    if (!wait_until (
          [&] {
              return source.is_ready ()
                     && source_service_view->created_spot.load (std::memory_order_acquire);
          },
          std::chrono::seconds (7))) {
        source.request_stop ();
        source_thread.join ();
        std::cerr << "join source must create its application-signaled Spot\n";
        return false;
    }

    auto target = zlink::framework::app_t::create ();
    configure_relocation_app (target, location_store, "host-join-relocation-target");
    char target_program[] = "host-join-relocation-target";
    char *target_arguments[] = {target_program, nullptr};
    int target_exit_code = -1;
    std::thread target_thread ([&] { target_exit_code = target.run (1, target_arguments); });
    if (!wait_until ([&] { return target.is_ready (); }, std::chrono::seconds (2))) {
        target.request_stop ();
        source.request_stop ();
        target_thread.join ();
        source_thread.join ();
        std::cerr << "join relocation target must reach Serving\n";
        return false;
    }

    auto source_services = source.advanced ().services ().build_provider ();
    auto target_services = target.advanced ().services ().build_provider ();
    auto &source_mesh = source_services.get_required<zlink::framework::route_mesh_runtime_t> ();
    auto &target_mesh = target_services.get_required<zlink::framework::route_mesh_runtime_t> ();
    const auto peers_ready = wait_until (
      [&] {
          return source_mesh.snapshot (host_relocation_mesh_name)->ready_peer_count > 0
                 && target_mesh.snapshot (host_relocation_mesh_name)->ready_peer_count > 0;
      },
      std::chrono::seconds (7));
    auto &runtime = source_services.get_required<zlink::framework::framework_runtime_t> ();

    // First call starts the shared operation and holds it in-flight: the
    // application-signaled readiness is never submitted, so the worker waits
    // until the first call's deadline. The relocation terminal itself is not
    // under test here; the join contract is.
    auto first = source.relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                                   .deadline = std::chrono::milliseconds (2000)});
    const auto observed_relocating = wait_until (
      [&] {
          return runtime.status ().state == zlink::framework::framework_runtime_state_t::relocating;
      },
      std::chrono::seconds (1));
    // Second concurrent call: same mode and effective target application
    // version, different deadline. Per the frozen host configuration contract
    // it must join the running operation and receive the same terminal result;
    // its deadline must neither extend nor shorten the shared operation.
    auto second =
      source.relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                        .deadline = std::chrono::milliseconds (4000)});
    const auto first_result = first.result ().value ();
    const auto second_result = second.result ().value ();

    source_services.close ();
    target_services.close ();
    const auto target_stopped = target.shutdown (std::chrono::seconds (2)).result ().value ();
    const auto source_stopped = source.shutdown (std::chrono::seconds (2)).result ().value ();
    target_thread.join ();
    source_thread.join ();

    const bool joined_same_terminal = second_result == first_result;
    const bool not_rejected =
      second_result.reason != zlink::framework::relocation_reason_t::operation_in_progress;
    const bool passed =
      peers_ready && observed_relocating && joined_same_terminal && not_rejected
      && target_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && source_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && target_exit_code == 0 && source_exit_code == 0;
    if (!passed) {
        std::cerr << "Concurrent relocation with a different deadline must join the "
                     "running operation and share its terminal: "
                  << "peers=" << peers_ready << " observed=" << observed_relocating
                  << " first(outcome=" << static_cast<int> (first_result.outcome)
                  << " reason=" << static_cast<int> (first_result.reason) << ")"
                  << " second(outcome=" << static_cast<int> (second_result.outcome)
                  << " reason=" << static_cast<int> (second_result.reason) << ")"
                  << " same=" << joined_same_terminal << " not_rejected=" << not_rejected << '\n';
    }
    return passed;
}

bool verify_relocation_reject_reports_requested_target ()
{
    auto location_store =
      std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    auto submit_ready = std::make_shared<std::atomic_bool> (false);

    auto source = zlink::framework::app_t::create ();
    configure_relocation_app (source, location_store, "host-reject-relocation-source");
    auto source_service = std::make_unique<relocation_source_service_t> (source, submit_ready);
    auto *source_service_view = source_service.get ();
    source.add_hosted_service (std::move (source_service));
    char source_program[] = "host-reject-relocation-source";
    char *source_arguments[] = {source_program, nullptr};
    int source_exit_code = -1;
    std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
    if (!wait_until (
          [&] {
              return source.is_ready ()
                     && source_service_view->created_spot.load (std::memory_order_acquire);
          },
          std::chrono::seconds (7))) {
        source.request_stop ();
        source_thread.join ();
        std::cerr << "reject source must create its application-signaled Spot\n";
        return false;
    }

    auto target = zlink::framework::app_t::create ();
    configure_relocation_app (target, location_store, "host-reject-relocation-target");
    char target_program[] = "host-reject-relocation-target";
    char *target_arguments[] = {target_program, nullptr};
    int target_exit_code = -1;
    std::thread target_thread ([&] { target_exit_code = target.run (1, target_arguments); });
    if (!wait_until ([&] { return target.is_ready (); }, std::chrono::seconds (2))) {
        target.request_stop ();
        source.request_stop ();
        target_thread.join ();
        source_thread.join ();
        std::cerr << "reject relocation target must reach Serving\n";
        return false;
    }

    auto source_services = source.advanced ().services ().build_provider ();
    auto target_services = target.advanced ().services ().build_provider ();
    auto &source_mesh = source_services.get_required<zlink::framework::route_mesh_runtime_t> ();
    auto &target_mesh = target_services.get_required<zlink::framework::route_mesh_runtime_t> ();
    const auto peers_ready = wait_until (
      [&] {
          return source_mesh.snapshot (host_relocation_mesh_name)->ready_peer_count > 0
                 && target_mesh.snapshot (host_relocation_mesh_name)->ready_peer_count > 0;
      },
      std::chrono::seconds (7));
    auto &runtime = source_services.get_required<zlink::framework::framework_runtime_t> ();

    // A planned_maintenance operation is started and held in-flight.
    auto first = source.relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                                   .deadline = std::chrono::milliseconds (2000)});
    const auto observed_relocating = wait_until (
      [&] {
          return runtime.status ().state == zlink::framework::framework_runtime_state_t::relocating;
      },
      std::chrono::seconds (1));
    // A concurrent call with a different mode and effective target application
    // version is rejected with blocked/operation_in_progress. Its result's mode
    // and effective target version must reflect the valid option the rejected
    // call requested (here rolling_update to version 7), not the running
    // operation's target.
    const std::int64_t requested_target = 7;
    const auto rejected =
      source.relocate ({.mode = zlink::framework::relocation_mode_t::rolling_update,
                        .target_application_version = requested_target,
                        .deadline = std::chrono::milliseconds (4000)});
    const auto rejected_result = rejected.result ().value ();
    // The running operation is no longer needed; let its Spot move instead of expiring.
    submit_ready->store (true, std::memory_order_release);
    const auto first_result = first.result ().value ();

    source_services.close ();
    target_services.close ();
    const auto target_stopped = target.shutdown (std::chrono::seconds (2)).result ().value ();
    const auto source_stopped = source.shutdown (std::chrono::seconds (2)).result ().value ();
    target_thread.join ();
    source_thread.join ();

    const bool passed =
      peers_ready && observed_relocating
      && rejected_result.outcome == zlink::framework::relocation_outcome_t::blocked
      && rejected_result.reason == zlink::framework::relocation_reason_t::operation_in_progress
      && rejected_result.mode == zlink::framework::relocation_mode_t::rolling_update
      && rejected_result.effective_target_application_version == requested_target
      && target_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && source_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && target_exit_code == 0 && source_exit_code == 0;
    if (!passed) {
        std::cerr << "Rejected concurrent relocation must report the requested option: " << "peers="
                  << peers_ready << " observed=" << observed_relocating
                  << " rejected(outcome=" << static_cast<int> (rejected_result.outcome)
                  << " reason=" << static_cast<int> (rejected_result.reason)
                  << " mode=" << static_cast<int> (rejected_result.mode)
                  << " effective=" << rejected_result.effective_target_application_version
                  << ") expected effective=" << requested_target
                  << " first(reason=" << static_cast<int> (first_result.reason) << ")\n";
    }
    return passed;
}

bool verify_application_signaled_relocation (bool shutdown_during_move,
                                             bool order_cutover,
                                             bool hold_callback)
{
    task_completion_source_t<void> verified;
    task_completion_source_t<void> released;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    struct reset_probes_t
    {
        ~reset_probes_t ()
        {
            runtime::after_cutover_submission = {};
            runtime::before_target_authority_commit = {};
        }
    } reset;
    if (order_cutover) {
        runtime::after_cutover_submission = [&] { return verified.task (); };
        runtime::before_target_authority_commit = [&] {
            if (!verified.task ().await_ready ())
                verified.complete (result_t<void>::success ());
            return released.task ();
        };
    }
#endif
    constexpr auto ready_timeout = std::chrono::seconds (7);
    constexpr auto shutdown_timeout = std::chrono::seconds (5);
    relocation_ready_spot_t::readiness_entered =
      std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    relocation_ready_spot_t::readiness_release =
      std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    relocation_ready_spot_t::completion_count.store (0, std::memory_order_release);
    relocation_ready_spot_t::source_relocated_count.store (0, std::memory_order_release);
    relocation_ready_spot_t::target_relocated_count.store (0, std::memory_order_release);
    relocation_ready_spot_t::last_outcome.store (-1, std::memory_order_release);
    relocation_ready_adapter_t::restored.store (false, std::memory_order_release);
    if (shutdown_during_move) {
        relocation_ready_adapter_t::capture_entered =
          std::make_shared<zlink::framework::task_completion_source_t<void>> ();
        relocation_ready_adapter_t::capture_release =
          std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    }

    auto location_store =
      std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    auto submit_ready = std::make_shared<std::atomic_bool> (false);

    auto source = zlink::framework::app_t::create ();
    configure_relocation_app (source, location_store, "zz-host-relocation-source");
    if (shutdown_during_move) {
        source.set_message_flow_mode (zlink::framework::message_flow_log_mode_t::normal);
        source.logging ()
          .use_file (
            (std::filesystem::temp_directory_path () / "accepted-source-shutdown-source.flow")
              .string ())
          .set_min_level (zlink::framework::log_level_t::debug);
    }
    auto source_service = std::make_unique<relocation_source_service_t> (source, submit_ready);
    auto *source_service_view = source_service.get ();
    source.add_hosted_service (std::move (source_service));

    char source_program[] = "host-relocation-source";
    char *source_arguments[] = {source_program, nullptr};
    int source_exit_code = -1;
    std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
    if (!wait_until (
          [&] {
              return source.is_ready ()
                     && source_service_view->created_spot.load (std::memory_order_acquire);
          },
          ready_timeout)) {
        std::cerr << "source app must create the application-signaled Spot: ready="
                  << source.is_ready () << " created=" << source_service_view->created_spot.load ()
                  << " error=" << source_service_view->error << '\n';
        const auto scanned =
          location_store->scan ({.prefix = "zlink:v11:", .limit = 100}).result ().value ();
        if (const auto *page = std::get_if<zlink::framework::store_scan_page_t> (&scanned)) {
            for (const auto &item : page->items) {
                std::string value;
                value.reserve (item.value.bytes.size ());
                for (const auto byte : item.value.bytes)
                    value.push_back (static_cast<char> (std::to_integer<unsigned char> (byte)));
                std::cerr << "location-key=" << item.key.value << " value=" << value << '\n';
            }
        }
        source.request_stop ();
        source_thread.join ();
        return false;
    }

    auto target = zlink::framework::app_t::create ();
    configure_relocation_app (target, location_store, "aa-host-relocation-target");
    if (shutdown_during_move) {
        target.set_message_flow_mode (zlink::framework::message_flow_log_mode_t::normal);
        target.logging ()
          .use_file (
            (std::filesystem::temp_directory_path () / "accepted-source-shutdown-target.flow")
              .string ())
          .set_min_level (zlink::framework::log_level_t::debug);
    }
    char target_program[] = "host-relocation-target";
    char *target_arguments[] = {target_program, nullptr};
    int target_exit_code = -1;
    std::thread target_thread ([&] {
        /* Relocate starts before this replacement publishes its descriptor.
         * The source must keep checking Store and Core peer readiness until
         * the shared deadline instead of rejecting the first empty snapshot. */
        if (!shutdown_during_move)
            std::this_thread::sleep_for (std::chrono::milliseconds (100));
        target_exit_code = target.run (1, target_arguments);
    });

    submit_ready->store (true, std::memory_order_release);
    const bool readiness_accepted =
      wait_until ([] { return relocation_ready_spot_t::readiness_entered->task ().await_ready (); },
                  ready_timeout);
    auto relocation =
      source.relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                        .deadline = std::chrono::seconds (10)});
    const bool relocating =
      wait_until (
        [&] {
            return source.runtime_state ()
                     == zlink::framework::framework_runtime_state_t::relocating
                   || relocation.await_ready ();
        },
        ready_timeout)
      && source.runtime_state () == zlink::framework::framework_runtime_state_t::relocating;
    relocation_ready_spot_t::readiness_release->complete (
      zlink::framework::result_t<void>::success ());
    if (shutdown_during_move) {
        // The source has accepted and sealed this unit before capture enters.
        const bool accepted = wait_until (
          [] { return relocation_ready_adapter_t::capture_entered->task ().await_ready (); },
          ready_timeout);
        auto stopping = source.shutdown (shutdown_timeout);
        const bool held = !stopping.await_ready ();
        relocation_ready_adapter_t::capture_release->complete (
          zlink::framework::result_t<void>::success ());
        const bool cutover =
          !order_cutover || verified.task ().result_for (ready_timeout).has_value ();
        if (!cutover)
            verified.complete (result_t<void>::success ());
        const auto moved = relocation.result ().value ();
        const auto stopped = stopping.result ().value ();
        std::shared_ptr<detail::spot_node_builder_state_t> node;
        std::shared_ptr<detail::spot_context_state_t> staged;
        if (hold_callback && cutover) {
            const auto local = detail::spot_node_runtime_t::from (target.advanced ().zlink (),
                                                                  host_relocation_mesh_name);
            if (local)
                node = local->weak_state ().lock ();
            if (node)
                staged = node->lane.run_sync ([&] {
                    const auto it = node->spot_contexts_by_id.find ("host-relocation-spot");
                    return it == node->spot_contexts_by_id.end ()
                             ? nullptr
                             : detail::spot_context_access_t::state (it->second);
                });
            if (staged)
                staged->enter_callback ();
        }
        released.complete (result_t<void>::success ());
        const bool discarding =
          staged
          && wait_until (
            [&] { return node->lane.run_sync ([&] { return staged->closed.has_value (); }); },
            ready_timeout);
        const auto started = std::chrono::steady_clock::now ();
        constexpr auto budget = std::chrono::seconds (1);
        if (hold_callback)
            zlink::framework::test::stop_mesh_observation (target);
        auto stopping_target = target.shutdown (hold_callback ? budget : shutdown_timeout);
        bool observed = false;
        if (staged) {
            observed = wait_until ([&] { return node->worker_cancellation.stop_requested (); },
                                   shutdown_timeout)
                       && std::chrono::steady_clock::now () >= started + budget;
            staged->leave_callback ();
        }
        const auto target_stopped = stopping_target.result ().value ();
        const bool cleaned =
          staged
          && wait_until (
            [&] {
                return node->activation_admission->active () == 0 && node->lane.run_sync ([&] {
                    return !node->spot_contexts_by_id.contains ("host-relocation-spot");
                });
            },
            ready_timeout);
        const bool target_ok =
          hold_callback ? discarding && observed && cleaned
                            && target_stopped.outcome == termination_outcome_t::force_stopped
                            && target_stopped.reason == termination_reason_t::deadline_exceeded
                        : target_stopped.outcome == termination_outcome_t::stopped;
        source_thread.join ();
        target_thread.join ();
        relocation_ready_spot_t::readiness_entered.reset ();
        relocation_ready_spot_t::readiness_release.reset ();
        relocation_ready_adapter_t::capture_entered.reset ();
        relocation_ready_adapter_t::capture_release.reset ();
        const bool passed =
          readiness_accepted && relocating && accepted && held && cutover
          && moved.outcome == zlink::framework::relocation_outcome_t::blocked
          && moved.reason == zlink::framework::relocation_reason_t::shutdown_requested
          && stopped.outcome == zlink::framework::termination_outcome_t::stopped
          && stopped.reason == zlink::framework::termination_reason_t::none
          && source.runtime_state () == zlink::framework::framework_runtime_state_t::stopped
          && target_ok
          && relocation_ready_spot_t::source_relocated_count.load (std::memory_order_acquire) == 0
          && source_exit_code == 0 && target_exit_code == 0;
        std::cout << "accepted-source-shutdown readiness-accepted=" << readiness_accepted
                  << " relocating=" << relocating << " accepted=" << accepted << " held=" << held
                  << " move=" << static_cast<int> (moved.outcome)
                  << " reason=" << static_cast<int> (moved.reason)
                  << " stopped=" << static_cast<int> (stopped.outcome)
                  << " termination-reason=" << static_cast<int> (stopped.reason)
                  << " callback=" << hold_callback << " discarding=" << discarding
                  << " observed=" << observed << " cleaned=" << cleaned
                  << " ordered=" << order_cutover << " cutover=" << cutover
                  << " source-state=" << static_cast<int> (source.runtime_state ())
                  << " target-stopped=" << static_cast<int> (target_stopped.outcome)
                  << " target-reason=" << static_cast<int> (target_stopped.reason)
                  << " target-state=" << static_cast<int> (target.runtime_state ())
                  << " source-exit=" << source_exit_code << " target-exit=" << target_exit_code
                  << " ready-sent=" << source_service_view->ready_sent.load ()
                  << " source-relocated=" << relocation_ready_spot_t::source_relocated_count.load ()
                  << " service-error=" << source_service_view->error << " passed=" << passed
                  << '\n';
        return passed;
    }
    const auto result = relocation.result ().value ();

    const auto target_stopped = target.shutdown (shutdown_timeout).result ().value ();
    const auto source_stopped = source.shutdown (shutdown_timeout).result ().value ();
    target_thread.join ();
    source_thread.join ();

    relocation_ready_spot_t::readiness_entered.reset ();
    relocation_ready_spot_t::readiness_release.reset ();
    const bool passed =
      readiness_accepted && relocating
      && source_service_view->ready_sent.load (std::memory_order_acquire)
      && source_service_view->error.empty ()
      && result.outcome == zlink::framework::relocation_outcome_t::relocated
      && relocation_ready_adapter_t::restored.load (std::memory_order_acquire)
      && relocation_ready_spot_t::completion_count.load (std::memory_order_acquire) == 1
      && relocation_ready_spot_t::source_relocated_count.load (std::memory_order_acquire) == 0
      && relocation_ready_spot_t::target_relocated_count.load (std::memory_order_acquire) == 1
      && relocation_ready_spot_t::last_outcome.load (std::memory_order_acquire)
           == static_cast<int> (zlink::framework::spot_relocation_ready_outcome_t::relocated)
      && target_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && source_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && target_exit_code == 0 && source_exit_code == 0;
    if (!passed) {
        std::cerr << "public app relocation diagnostic: outcome="
                  << static_cast<int> (result.outcome)
                  << " reason=" << static_cast<int> (result.reason)
                  << " ready=" << source_service_view->ready_sent.load ()
                  << " restored=" << relocation_ready_adapter_t::restored.load ()
                  << " completions=" << relocation_ready_spot_t::completion_count.load ()
                  << " source-relocated=" << relocation_ready_spot_t::source_relocated_count.load ()
                  << " target-relocated=" << relocation_ready_spot_t::target_relocated_count.load ()
                  << " completion-outcome=" << relocation_ready_spot_t::last_outcome.load ()
                  << " service-error=" << source_service_view->error << '\n';
    }
    return passed;
}

bool verify_relocation_closed_admission_is_store_unavailable ()
{
    constexpr auto ready_timeout = std::chrono::seconds (7);
    constexpr auto shutdown_timeout = std::chrono::seconds (5);
    relocation_ready_spot_t::readiness_entered =
      std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    relocation_ready_spot_t::readiness_release =
      std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    relocation_ready_adapter_t::capture_entered.reset ();
    relocation_ready_adapter_t::capture_release.reset ();

    auto location_store =
      std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    auto submit_ready = std::make_shared<std::atomic_bool> (false);

    auto source = zlink::framework::app_t::create ();
    configure_relocation_app (source, location_store, "zz-closed-admission-source");
    auto source_service = std::make_unique<relocation_source_service_t> (source, submit_ready);
    auto *source_service_view = source_service.get ();
    source.add_hosted_service (std::move (source_service));
    char source_program[] = "relocation-closed-admission-source";
    char *source_arguments[] = {source_program, nullptr};
    int source_exit_code = -1;
    std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
    if (!wait_until (
          [&] {
              return source.is_ready ()
                     && source_service_view->created_spot.load (std::memory_order_acquire);
          },
          ready_timeout)) {
        std::cerr << "source app failed to start for closed-admission relocation test: error="
                  << source_service_view->error << '\n';
        relocation_ready_spot_t::readiness_release->complete (
          zlink::framework::result_t<void>::success ());
        source.request_stop ();
        source_thread.join ();
        relocation_ready_spot_t::readiness_entered.reset ();
        relocation_ready_spot_t::readiness_release.reset ();
        return false;
    }

    auto target = zlink::framework::app_t::create ();
    configure_relocation_app (target, location_store, "aa-closed-admission-target");
    char target_program[] = "relocation-closed-admission-target";
    char *target_arguments[] = {target_program, nullptr};
    int target_exit_code = -1;
    std::thread target_thread ([&] { target_exit_code = target.run (1, target_arguments); });
    if (!wait_until ([&] { return target.is_ready (); }, ready_timeout)) {
        std::cerr << "target app failed to start for closed-admission relocation test\n";
        relocation_ready_spot_t::readiness_release->complete (
          zlink::framework::result_t<void>::success ());
        target.request_stop ();
        source.request_stop ();
        target_thread.join ();
        source_thread.join ();
        relocation_ready_spot_t::readiness_entered.reset ();
        relocation_ready_spot_t::readiness_release.reset ();
        return false;
    }

    auto source_services = source.advanced ().services ().build_provider ();
    auto &source_repository =
      source_services.get_required<zlink::framework::location_repository_t> ();
    const bool peers_ready = wait_until (
      [&] {
          const auto listed =
            source_repository.list_mesh_nodes_core (host_relocation_mesh_name).result ();
          return listed && listed.value ().items.size () >= 2;
      },
      ready_timeout);

    // Pause on_ready before defer() so run_shared_relocation waits after entering relocating and
    // hits require_admission() on its first target lookup once admission closes.
    submit_ready->store (true, std::memory_order_release);
    const bool readiness_accepted =
      wait_until ([] { return relocation_ready_spot_t::readiness_entered->task ().await_ready (); },
                  ready_timeout);
    auto relocation =
      source.relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                        .deadline = std::chrono::seconds (5)});
    const bool relocating =
      wait_until (
        [&] {
            return source.runtime_state ()
                     == zlink::framework::framework_runtime_state_t::relocating
                   || relocation.await_ready ();
        },
        ready_timeout)
      && source.runtime_state () == zlink::framework::framework_runtime_state_t::relocating;

    std::atomic_int admit_denied{0};
    auto closed_access = std::make_shared<zlink::framework::location_repository_t::access_t> ();
    closed_access->admit = [&admit_denied] {
        admit_denied.fetch_add (1, std::memory_order_acq_rel);
        return false;
    };
    source_repository.configure_access (closed_access);
    relocation_ready_spot_t::readiness_release->complete (
      zlink::framework::result_t<void>::success ());
    const auto moved = relocation.result ().value ();
    source_repository.configure_access ({});
    source_services.close ();

    const auto target_stopped = target.shutdown (shutdown_timeout).result ().value ();
    const auto source_stopped = source.shutdown (shutdown_timeout).result ().value ();
    target_thread.join ();
    source_thread.join ();
    relocation_ready_spot_t::readiness_entered.reset ();
    relocation_ready_spot_t::readiness_release.reset ();

    const bool passed =
      peers_ready && readiness_accepted && relocating
      && admit_denied.load (std::memory_order_acquire) > 0
      && moved.outcome == zlink::framework::relocation_outcome_t::blocked
      && moved.reason == zlink::framework::relocation_reason_t::store_unavailable
      && target_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && source_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && target_exit_code == 0 && source_exit_code == 0;
    if (!passed) {
        std::cerr << "relocation-closed-admission peers=" << peers_ready
                  << " readiness=" << readiness_accepted << " relocating=" << relocating
                  << " admit-denied=" << admit_denied.load ()
                  << " outcome=" << static_cast<int> (moved.outcome)
                  << " reason=" << static_cast<int> (moved.reason)
                  << " target-stop=" << static_cast<int> (target_stopped.outcome)
                  << " source-stop=" << static_cast<int> (source_stopped.outcome)
                  << " target-exit=" << target_exit_code << " source-exit=" << source_exit_code
                  << '\n';
    }
    return passed;
}

bool verify_relocation_serving_rollback_failure_force_stops_host ()
{
    class rollback_failing_location_store_t final : public zlink::framework::location_store_t
    {
      public:
        explicit rollback_failing_location_store_t (
          std::shared_ptr<zlink::framework::runtime::in_memory_location_store_t> inner) :
            _inner (std::move (inner))
        {
        }

        std::atomic_bool fail_writes{false};

        zlink::framework::task_t<zlink::framework::store_read_result_t>
        read (zlink::framework::store_key_t key) override
        {
            return _inner->read (std::move (key));
        }

        zlink::framework::task_t<zlink::framework::store_write_result_t>
        write (zlink::framework::store_write_request_t request) override
        {
            if (fail_writes.load (std::memory_order_acquire)) {
                for (const auto &mutation : request.mutations) {
                    if (const auto *put = std::get_if<zlink::framework::store_put_t> (&mutation);
                        put && put->key.value.find ("mesh-node") != std::string::npos) {
                        return zlink::framework::task_t<zlink::framework::store_write_result_t> (
                          zlink::framework::result_t<zlink::framework::store_write_result_t>::
                            failure (zlink::framework::framework_error_kind_t::unavailable,
                                     "injected store unavailable"));
                    }
                }
            }
            return _inner->write (std::move (request));
        }

        zlink::framework::task_t<zlink::framework::store_scan_result_t>
        scan (zlink::framework::store_scan_request_t request) override
        {
            return _inner->scan (std::move (request));
        }

      private:
        std::shared_ptr<zlink::framework::runtime::in_memory_location_store_t> _inner;
    };

    constexpr auto ready_timeout = std::chrono::seconds (7);
    constexpr auto shutdown_timeout = std::chrono::seconds (5);
    relocation_ready_spot_t::readiness_entered =
      std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    relocation_ready_spot_t::readiness_release =
      std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    relocation_ready_adapter_t::capture_entered.reset ();
    relocation_ready_adapter_t::capture_release.reset ();

    auto inner_store = std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    auto source_store = std::make_shared<rollback_failing_location_store_t> (inner_store);
    auto submit_ready = std::make_shared<std::atomic_bool> (false);

    auto source = zlink::framework::app_t::create ();
    configure_relocation_app (source, source_store, "zz-rollback-fail-source");
    auto source_service = std::make_unique<relocation_source_service_t> (source, submit_ready);
    auto *source_service_view = source_service.get ();
    source.add_hosted_service (std::move (source_service));
    char source_program[] = "relocation-rollback-fail-source";
    char *source_arguments[] = {source_program, nullptr};
    int source_exit_code = -1;
    std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
    if (!wait_until (
          [&] {
              return source.is_ready ()
                     && source_service_view->created_spot.load (std::memory_order_acquire);
          },
          ready_timeout)) {
        relocation_ready_spot_t::readiness_release->complete (
          zlink::framework::result_t<void>::success ());
        source.request_stop ();
        source_thread.join ();
        relocation_ready_spot_t::readiness_entered.reset ();
        relocation_ready_spot_t::readiness_release.reset ();
        return false;
    }

    auto target = zlink::framework::app_t::create ();
    configure_relocation_app (target, inner_store, "aa-rollback-fail-target");
    char target_program[] = "relocation-rollback-fail-target";
    char *target_arguments[] = {target_program, nullptr};
    int target_exit_code = -1;
    std::thread target_thread ([&] { target_exit_code = target.run (1, target_arguments); });
    if (!wait_until ([&] { return target.is_ready (); }, ready_timeout)) {
        relocation_ready_spot_t::readiness_release->complete (
          zlink::framework::result_t<void>::success ());
        target.request_stop ();
        source.request_stop ();
        target_thread.join ();
        source_thread.join ();
        relocation_ready_spot_t::readiness_entered.reset ();
        relocation_ready_spot_t::readiness_release.reset ();
        return false;
    }

    auto source_services = source.advanced ().services ().build_provider ();
    auto &source_repository =
      source_services.get_required<zlink::framework::location_repository_t> ();
    const bool peers_ready = wait_until (
      [&] {
          const auto listed =
            source_repository.list_mesh_nodes_core (host_relocation_mesh_name).result ();
          return listed && listed.value ().items.size () >= 2;
      },
      ready_timeout);
    submit_ready->store (true, std::memory_order_release);
    const bool readiness_accepted =
      wait_until ([] { return relocation_ready_spot_t::readiness_entered->task ().await_ready (); },
                  ready_timeout);
    auto relocation =
      source.relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                        .deadline = std::chrono::seconds (5)});
    const bool relocating =
      wait_until (
        [&] {
            return source.runtime_state ()
                     == zlink::framework::framework_runtime_state_t::relocating
                   || relocation.await_ready ();
        },
        ready_timeout)
      && source.runtime_state () == zlink::framework::framework_runtime_state_t::relocating;

    auto closed_access = std::make_shared<zlink::framework::location_repository_t::access_t> ();
    closed_access->admit = [] { return false; };
    source_repository.configure_access (closed_access);
    source_store->fail_writes.store (true, std::memory_order_release);
    relocation_ready_spot_t::readiness_release->complete (
      zlink::framework::result_t<void>::success ());
    const auto moved = relocation.result ().value ();
    const auto state_after_relocation = source.runtime_state ();
    source_store->fail_writes.store (false, std::memory_order_release);
    source_repository.configure_access ({});
    source_services.close ();

    const auto target_stopped = target.shutdown (shutdown_timeout).result ().value ();
    const auto source_stopped = source.shutdown (shutdown_timeout).result ().value ();
    target_thread.join ();
    source_thread.join ();
    relocation_ready_spot_t::readiness_entered.reset ();
    relocation_ready_spot_t::readiness_release.reset ();

    const bool passed =
      peers_ready && readiness_accepted && relocating
      && moved.outcome == zlink::framework::relocation_outcome_t::blocked
      && moved.reason == zlink::framework::relocation_reason_t::relocation_failed
      && state_after_relocation == zlink::framework::framework_runtime_state_t::stopped
      && target_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && source_stopped.outcome == zlink::framework::termination_outcome_t::force_stopped
      && source_stopped.reason == zlink::framework::termination_reason_t::teardown_failed
      && target_exit_code == 0 && source_exit_code == 0;
    if (!passed) {
        std::cerr << "relocation-rollback-failure peers=" << peers_ready
                  << " readiness=" << readiness_accepted << " relocating=" << relocating
                  << " outcome=" << static_cast<int> (moved.outcome)
                  << " reason=" << static_cast<int> (moved.reason)
                  << " state-after=" << static_cast<int> (state_after_relocation)
                  << " target-stop=" << static_cast<int> (target_stopped.outcome)
                  << " source-stop=" << static_cast<int> (source_stopped.outcome)
                  << " source-reason=" << static_cast<int> (source_stopped.reason)
                  << " target-exit=" << target_exit_code << " source-exit=" << source_exit_code
                  << '\n';
    }
    return passed;
}

bool verify_relocation_publish_failure_keeps_admission_closed_until_serving_rollback_confirmed ()
{
    class publish_fail_pause_rollback_store_t final : public zlink::framework::location_store_t
    {
      public:
        explicit publish_fail_pause_rollback_store_t (
          std::shared_ptr<zlink::framework::runtime::in_memory_location_store_t> inner) :
            _inner (std::move (inner))
        {
        }

        std::atomic_bool armed{false};
        std::atomic_bool relocating_failed{false};
        std::atomic_bool rollback_entered{false};
        zlink::framework::task_completion_source_t<void> rollback_release;

        zlink::framework::task_t<zlink::framework::store_read_result_t>
        read (zlink::framework::store_key_t key) override
        {
            return _inner->read (std::move (key));
        }

        zlink::framework::task_t<zlink::framework::store_write_result_t>
        write (zlink::framework::store_write_request_t request) override
        {
            if (armed.load (std::memory_order_acquire)) {
                for (const auto &mutation : request.mutations) {
                    if (const auto *put = std::get_if<zlink::framework::store_put_t> (&mutation);
                        put && put->key.value.find ("mesh-node") != std::string::npos) {
                        const std::string payload (
                          reinterpret_cast<const char *> (put->bytes.data ()), put->bytes.size ());
                        if (payload.find ("relocating") != std::string::npos
                            || payload.find ("Relocating") != std::string::npos) {
                            relocating_failed.store (true, std::memory_order_release);
                            return zlink::framework::task_t<
                              zlink::framework::store_write_result_t> (
                              zlink::framework::result_t<zlink::framework::store_write_result_t>::
                                failure (zlink::framework::framework_error_kind_t::unavailable,
                                         "injected relocating publish failure"));
                        }
                        break;
                    }
                }
            }
            return _inner->write (std::move (request));
        }

        zlink::framework::task_t<zlink::framework::store_scan_result_t>
        scan (zlink::framework::store_scan_request_t request) override
        {
            if (armed.load (std::memory_order_acquire)
                && relocating_failed.load (std::memory_order_acquire)
                && request.prefix.find ("mesh-node") != std::string::npos) {
                // A discovery poll can arrive before the rollback reads the same rows.
                // Hold both without occupying a Store worker.
                rollback_entered.store (true, std::memory_order_release);
                co_await rollback_release.task ();
            }
            co_return co_await _inner->scan (std::move (request));
        }

      private:
        std::shared_ptr<zlink::framework::runtime::in_memory_location_store_t> _inner;
    };

    constexpr auto ready_timeout = std::chrono::seconds (7);
    constexpr auto shutdown_timeout = std::chrono::seconds (5);
    relocation_ready_spot_t::readiness_entered.reset ();
    relocation_ready_spot_t::readiness_release.reset ();
    relocation_ready_adapter_t::capture_entered.reset ();
    relocation_ready_adapter_t::capture_release.reset ();

    auto inner_store = std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    auto source_store = std::make_shared<publish_fail_pause_rollback_store_t> (inner_store);

    auto source = zlink::framework::app_t::create ();
    configure_relocation_app (source, source_store, "zz-pub-fail-source");
    char source_program[] = "relocation-pub-fail-source";
    char *source_arguments[] = {source_program, nullptr};
    int source_exit_code = -1;
    std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
    if (!wait_until ([&] { return source.is_ready (); }, ready_timeout)) {
        source.request_stop ();
        source_thread.join ();
        return false;
    }

    auto target = zlink::framework::app_t::create ();
    configure_relocation_app (target, inner_store, "aa-pub-fail-target");
    char target_program[] = "relocation-pub-fail-target";
    char *target_arguments[] = {target_program, nullptr};
    int target_exit_code = -1;
    std::thread target_thread ([&] { target_exit_code = target.run (1, target_arguments); });
    if (!wait_until ([&] { return target.is_ready (); }, ready_timeout)) {
        target.request_stop ();
        source.request_stop ();
        target_thread.join ();
        source_thread.join ();
        return false;
    }

    auto source_services = source.advanced ().services ().build_provider ();
    auto &source_repository =
      source_services.get_required<zlink::framework::location_repository_t> ();
    auto source_spot_manager = source_services.get_required<zlink::framework::spot_manager_t> ();
    const bool peers_ready = wait_until (
      [&] {
          const auto listed =
            source_repository.list_mesh_nodes_core (host_relocation_mesh_name).result ();
          return listed && listed.value ().items.size () >= 2;
      },
      ready_timeout);

    source_store->armed.store (true, std::memory_order_release);
    auto relocation =
      source.relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                        .deadline = std::chrono::seconds (5)});

    const bool entered_rollback =
      wait_until ([&] { return source_store->rollback_entered.load (std::memory_order_acquire); },
                  ready_timeout);

    // While Serving rollback has not yet been confirmed, new placements MUST be rejected.
    bool rejected_during_rollback = false;
    int during_error_kind = -1;
    std::string during_error_message;
    if (entered_rollback) {
        const auto attempt = source_spot_manager
                               .get_or_create (zlink::framework::spot_id_t ("during-rollback-spot"),
                                               "host-relocation-spot")
                               .in_mesh (host_relocation_mesh_name)
                               .timeout (std::chrono::seconds (1))
                               .async ()
                               .result ();
        if (!attempt && attempt.error () != nullptr) {
            during_error_kind = static_cast<int> (attempt.error ()->kind ());
            during_error_message = attempt.error ()->what ();
            rejected_during_rollback =
              attempt.error ()->kind () == zlink::framework::framework_error_kind_t::unavailable;
        }
    }

    source_store->rollback_release.complete (zlink::framework::result_t<void>::success ());
    const auto moved = relocation.result ().value ();
    source_store->armed.store (false, std::memory_order_release);

    // Once Serving rollback is confirmed, new placements must be accepted again.
    const auto after_rollback =
      source_spot_manager
        .get_or_create (zlink::framework::spot_id_t ("after-rollback-spot"), "host-relocation-spot")
        .in_mesh (host_relocation_mesh_name)
        .timeout (std::chrono::seconds (2))
        .async ()
        .result ();
    const bool accepted_after_rollback = static_cast<bool> (after_rollback);

    source_services.close ();
    const auto target_stopped = target.shutdown (shutdown_timeout).result ().value ();
    const auto source_stopped = source.shutdown (shutdown_timeout).result ().value ();
    target_thread.join ();
    source_thread.join ();

    const bool passed =
      peers_ready && entered_rollback && rejected_during_rollback && accepted_after_rollback
      && moved.outcome == zlink::framework::relocation_outcome_t::blocked
      && moved.reason == zlink::framework::relocation_reason_t::store_unavailable
      && target_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && source_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && target_exit_code == 0 && source_exit_code == 0;
    if (!passed) {
        std::cerr << "relocation-publish-failure-admission peers=" << peers_ready
                  << " entered=" << entered_rollback
                  << " rejected-during=" << rejected_during_rollback
                  << " during-err=" << during_error_kind << " (" << during_error_message << ")"
                  << " accepted-after=" << accepted_after_rollback
                  << " outcome=" << static_cast<int> (moved.outcome)
                  << " reason=" << static_cast<int> (moved.reason)
                  << " target-stop=" << static_cast<int> (target_stopped.outcome)
                  << " source-stop=" << static_cast<int> (source_stopped.outcome)
                  << " target-exit=" << target_exit_code << " source-exit=" << source_exit_code
                  << '\n';
    }
    return passed;
}

bool verify_relocation_publish_and_rollback_failure_returns_relocation_failed ()
{
    class fail_all_descriptor_writes_store_t final : public zlink::framework::location_store_t
    {
      public:
        explicit fail_all_descriptor_writes_store_t (
          std::shared_ptr<zlink::framework::runtime::in_memory_location_store_t> inner) :
            _inner (std::move (inner))
        {
        }

        std::atomic_bool fail_writes{false};

        zlink::framework::task_t<zlink::framework::store_read_result_t>
        read (zlink::framework::store_key_t key) override
        {
            return _inner->read (std::move (key));
        }

        zlink::framework::task_t<zlink::framework::store_write_result_t>
        write (zlink::framework::store_write_request_t request) override
        {
            if (fail_writes.load (std::memory_order_acquire)) {
                for (const auto &mutation : request.mutations) {
                    if (const auto *put = std::get_if<zlink::framework::store_put_t> (&mutation);
                        put && put->key.value.find ("mesh-node") != std::string::npos) {
                        const std::string payload (
                          reinterpret_cast<const char *> (put->bytes.data ()), put->bytes.size ());
                        if (payload.find ("relocating") != std::string::npos
                            || payload.find ("Relocating") != std::string::npos) {
                            // Commit to store but drop the reply so the host cannot confirm the
                            // Relocating write and must roll back to Serving.
                            (void) _inner->write (std::move (request)).result ();
                        }
                        return zlink::framework::task_t<zlink::framework::store_write_result_t> (
                          zlink::framework::result_t<zlink::framework::store_write_result_t>::
                            failure (zlink::framework::framework_error_kind_t::unavailable,
                                     "injected descriptor write failure"));
                    }
                }
            }
            return _inner->write (std::move (request));
        }

        zlink::framework::task_t<zlink::framework::store_scan_result_t>
        scan (zlink::framework::store_scan_request_t request) override
        {
            return _inner->scan (std::move (request));
        }

      private:
        std::shared_ptr<zlink::framework::runtime::in_memory_location_store_t> _inner;
    };

    constexpr auto ready_timeout = std::chrono::seconds (7);
    constexpr auto shutdown_timeout = std::chrono::seconds (5);
    auto inner_store = std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    auto source_store = std::make_shared<fail_all_descriptor_writes_store_t> (inner_store);

    auto source = zlink::framework::app_t::create ();
    configure_relocation_app (source, source_store, "zz-publish-rollback-fail-source");
    char source_program[] = "relocation-publish-rollback-fail-source";
    char *source_arguments[] = {source_program, nullptr};
    int source_exit_code = -1;
    std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
    if (!wait_until ([&] { return source.is_ready (); }, ready_timeout)) {
        source.request_stop ();
        source_thread.join ();
        return false;
    }

    auto target = zlink::framework::app_t::create ();
    configure_relocation_app (target, inner_store, "aa-publish-rollback-fail-target");
    char target_program[] = "relocation-publish-rollback-fail-target";
    char *target_arguments[] = {target_program, nullptr};
    int target_exit_code = -1;
    std::thread target_thread ([&] { target_exit_code = target.run (1, target_arguments); });
    if (!wait_until ([&] { return target.is_ready (); }, ready_timeout)) {
        target.request_stop ();
        source.request_stop ();
        target_thread.join ();
        source_thread.join ();
        return false;
    }

    auto source_services = source.advanced ().services ().build_provider ();
    auto &source_repository =
      source_services.get_required<zlink::framework::location_repository_t> ();
    const bool peers_ready = wait_until (
      [&] {
          const auto listed =
            source_repository.list_mesh_nodes_core (host_relocation_mesh_name).result ();
          return listed && listed.value ().items.size () >= 2;
      },
      ready_timeout);

    source_store->fail_writes.store (true, std::memory_order_release);
    const auto moved =
      source
        .relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                    .deadline = std::chrono::seconds (5)})
        .result ()
        .value ();
    const auto state_after_relocation = source.runtime_state ();
    source_store->fail_writes.store (false, std::memory_order_release);
    source_services.close ();

    const auto target_stopped = target.shutdown (shutdown_timeout).result ().value ();
    const auto source_stopped = source.shutdown (shutdown_timeout).result ().value ();
    target_thread.join ();
    source_thread.join ();

    const bool passed =
      peers_ready && moved.outcome == zlink::framework::relocation_outcome_t::blocked
      && moved.reason == zlink::framework::relocation_reason_t::relocation_failed
      && state_after_relocation == zlink::framework::framework_runtime_state_t::stopped
      && target_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && source_stopped.outcome == zlink::framework::termination_outcome_t::force_stopped
      && source_stopped.reason == zlink::framework::termination_reason_t::teardown_failed
      && target_exit_code == 0 && source_exit_code == 0;
    if (!passed) {
        std::cerr << "relocation-publish-rollback-fail peers=" << peers_ready
                  << " outcome=" << static_cast<int> (moved.outcome)
                  << " reason=" << static_cast<int> (moved.reason)
                  << " state-after=" << static_cast<int> (state_after_relocation)
                  << " target-stop=" << static_cast<int> (target_stopped.outcome)
                  << " source-stop=" << static_cast<int> (source_stopped.outcome)
                  << " source-reason=" << static_cast<int> (source_stopped.reason)
                  << " target-exit=" << target_exit_code << " source-exit=" << source_exit_code
                  << '\n';
    }
    return passed;
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
bool verify_relocation_shutdown_during_complete_cleanup_returns_shutdown_requested ()
{
    class fail_relocating_store_t final : public zlink::framework::location_store_t
    {
      public:
        explicit fail_relocating_store_t (
          std::shared_ptr<zlink::framework::runtime::in_memory_location_store_t> inner) :
            _inner (std::move (inner))
        {
        }

        std::atomic_bool armed{false};

        zlink::framework::task_t<zlink::framework::store_read_result_t>
        read (zlink::framework::store_key_t key) override
        {
            return _inner->read (std::move (key));
        }

        zlink::framework::task_t<zlink::framework::store_write_result_t>
        write (zlink::framework::store_write_request_t request) override
        {
            if (armed.load (std::memory_order_acquire)) {
                for (const auto &mutation : request.mutations) {
                    if (const auto *put = std::get_if<zlink::framework::store_put_t> (&mutation);
                        put && put->key.value.find ("mesh-node") != std::string::npos) {
                        const std::string payload (
                          reinterpret_cast<const char *> (put->bytes.data ()), put->bytes.size ());
                        if (payload.find ("relocating") != std::string::npos
                            || payload.find ("Relocating") != std::string::npos) {
                            return zlink::framework::task_t<
                              zlink::framework::store_write_result_t> (
                              zlink::framework::result_t<zlink::framework::store_write_result_t>::
                                failure (zlink::framework::framework_error_kind_t::unavailable,
                                         "injected relocating publish failure"));
                        }
                        break;
                    }
                }
            }
            return _inner->write (std::move (request));
        }

        zlink::framework::task_t<zlink::framework::store_scan_result_t>
        scan (zlink::framework::store_scan_request_t request) override
        {
            return _inner->scan (std::move (request));
        }

      private:
        std::shared_ptr<zlink::framework::runtime::in_memory_location_store_t> _inner;
    };

    struct gate_t
    {
        std::mutex mutex;
        std::condition_variable cv;
        bool entered = false;
        bool released = false;
    };

    constexpr auto ready_timeout = std::chrono::seconds (7);
    constexpr auto shutdown_timeout = std::chrono::seconds (5);
    auto gate = std::make_shared<gate_t> ();

    struct probe_guard_t
    {
        ~probe_guard_t () { zlink::framework::runtime::during_relocation_complete_cleanup = {}; }
    } guard;
    zlink::framework::runtime::during_relocation_complete_cleanup = [gate] {
        std::unique_lock lock (gate->mutex);
        if (gate->entered)
            return;
        gate->entered = true;
        gate->cv.notify_all ();
        gate->cv.wait (lock, [&] { return gate->released; });
    };

    auto inner_store = std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    auto source_store = std::make_shared<fail_relocating_store_t> (inner_store);

    auto source = zlink::framework::app_t::create ();
    configure_relocation_app (source, source_store, "zz-cleanup-stop-source");
    char source_program[] = "relocation-cleanup-stop-source";
    char *source_arguments[] = {source_program, nullptr};
    int source_exit_code = -1;
    std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
    if (!wait_until ([&] { return source.is_ready (); }, ready_timeout)) {
        source.request_stop ();
        source_thread.join ();
        return false;
    }

    auto target = zlink::framework::app_t::create ();
    configure_relocation_app (target, inner_store, "aa-cleanup-stop-target");
    char target_program[] = "relocation-cleanup-stop-target";
    char *target_arguments[] = {target_program, nullptr};
    int target_exit_code = -1;
    std::thread target_thread ([&] { target_exit_code = target.run (1, target_arguments); });
    if (!wait_until ([&] { return target.is_ready (); }, ready_timeout)) {
        target.request_stop ();
        source.request_stop ();
        target_thread.join ();
        source_thread.join ();
        return false;
    }

    auto source_services = source.advanced ().services ().build_provider ();
    auto &source_repository =
      source_services.get_required<zlink::framework::location_repository_t> ();
    const bool peers_ready = wait_until (
      [&] {
          const auto listed =
            source_repository.list_mesh_nodes_core (host_relocation_mesh_name).result ();
          return listed && listed.value ().items.size () >= 2;
      },
      ready_timeout);

    source_store->armed.store (true, std::memory_order_release);
    auto relocation =
      source.relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                        .deadline = std::chrono::seconds (5)});

    bool cleanup_entered = false;
    {
        std::unique_lock lock (gate->mutex);
        cleanup_entered = gate->cv.wait_for (lock, ready_timeout, [&] { return gate->entered; });
    }

    source_store->armed.store (false, std::memory_order_release);
    auto source_shutdown = source.shutdown (shutdown_timeout);
    {
        std::lock_guard lock (gate->mutex);
        gate->released = true;
        gate->cv.notify_all ();
    }

    const auto moved = relocation.result ().value ();
    const auto source_stopped = source_shutdown.result ().value ();
    source_services.close ();
    const auto target_stopped = target.shutdown (shutdown_timeout).result ().value ();
    target_thread.join ();
    source_thread.join ();

    const bool passed =
      peers_ready && cleanup_entered
      && moved.outcome == zlink::framework::relocation_outcome_t::blocked
      && moved.reason == zlink::framework::relocation_reason_t::shutdown_requested
      && source_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && source_stopped.reason == zlink::framework::termination_reason_t::none
      && target_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && target_exit_code == 0 && source_exit_code == 0;
    if (!passed) {
        std::cerr << "relocation-shutdown-during-cleanup peers=" << peers_ready
                  << " entered=" << cleanup_entered
                  << " outcome=" << static_cast<int> (moved.outcome)
                  << " reason=" << static_cast<int> (moved.reason)
                  << " source-stop=" << static_cast<int> (source_stopped.outcome)
                  << " source-reason=" << static_cast<int> (source_stopped.reason)
                  << " target-stop=" << static_cast<int> (target_stopped.outcome)
                  << " target-exit=" << target_exit_code << " source-exit=" << source_exit_code
                  << '\n';
    }
    return passed;
}

bool verify_relocation_rollback_failure_external_shutdown_before_post_finish_force_stops ()
{
    class fail_write_store_t final : public zlink::framework::location_store_t
    {
      public:
        explicit fail_write_store_t (
          std::shared_ptr<zlink::framework::runtime::in_memory_location_store_t> inner) :
            _inner (std::move (inner))
        {
        }

        std::atomic_bool fail_writes{false};
        std::atomic_bool relocating_failed{false};

        zlink::framework::task_t<zlink::framework::store_read_result_t>
        read (zlink::framework::store_key_t key) override
        {
            return _inner->read (std::move (key));
        }

        zlink::framework::task_t<zlink::framework::store_write_result_t>
        write (zlink::framework::store_write_request_t request) override
        {
            if (fail_writes.load (std::memory_order_acquire)) {
                for (const auto &mutation : request.mutations) {
                    if (const auto *put = std::get_if<zlink::framework::store_put_t> (&mutation);
                        put && put->key.value.find ("mesh-node") != std::string::npos) {
                        const std::string payload (
                          reinterpret_cast<const char *> (put->bytes.data ()), put->bytes.size ());
                        if (payload.find ("relocating") != std::string::npos
                            || payload.find ("Relocating") != std::string::npos) {
                            relocating_failed.store (true, std::memory_order_release);
                        }
                        break;
                    }
                }
                return zlink::framework::task_t<zlink::framework::store_write_result_t> (
                  zlink::framework::result_t<zlink::framework::store_write_result_t>::failure (
                    zlink::framework::framework_error_kind_t::unavailable,
                    "injected Serving rollback write failure"));
            }
            return _inner->write (std::move (request));
        }

        zlink::framework::task_t<zlink::framework::store_scan_result_t>
        scan (zlink::framework::store_scan_request_t request) override
        {
            if (fail_writes.load (std::memory_order_acquire)
                && relocating_failed.load (std::memory_order_acquire)
                && request.prefix.find ("mesh-node") != std::string::npos) {
                return zlink::framework::task_t<zlink::framework::store_scan_result_t> (
                  zlink::framework::result_t<zlink::framework::store_scan_result_t>::failure (
                    zlink::framework::framework_error_kind_t::unavailable,
                    "injected Serving rollback scan failure"));
            }
            return _inner->scan (std::move (request));
        }

      private:
        std::shared_ptr<zlink::framework::runtime::in_memory_location_store_t> _inner;
    };

    struct gate_t
    {
        std::mutex mutex;
        std::condition_variable cv;
        bool entered = false;
        bool released = false;
    };

    constexpr auto ready_timeout = std::chrono::seconds (7);
    constexpr auto shutdown_timeout = std::chrono::seconds (5);
    auto gate = std::make_shared<gate_t> ();

    struct probe_guard_t
    {
        ~probe_guard_t () { zlink::framework::runtime::before_relocation_post_finish = {}; }
    } guard;
    zlink::framework::runtime::before_relocation_post_finish = [gate] {
        std::unique_lock lock (gate->mutex);
        if (gate->entered)
            return;
        gate->entered = true;
        gate->cv.notify_all ();
        gate->cv.wait (lock, [&] { return gate->released; });
    };

    auto inner_store = std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    auto source_store = std::make_shared<fail_write_store_t> (inner_store);

    auto source = zlink::framework::app_t::create ();
    configure_relocation_app (source, source_store, "zz-post-finish-race-source");
    char source_program[] = "relocation-post-finish-race-source";
    char *source_arguments[] = {source_program, nullptr};
    int source_exit_code = -1;
    std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
    if (!wait_until ([&] { return source.is_ready (); }, ready_timeout)) {
        source.request_stop ();
        source_thread.join ();
        return false;
    }

    auto target = zlink::framework::app_t::create ();
    configure_relocation_app (target, inner_store, "aa-post-finish-race-target");
    char target_program[] = "relocation-post-finish-race-target";
    char *target_arguments[] = {target_program, nullptr};
    int target_exit_code = -1;
    std::thread target_thread ([&] { target_exit_code = target.run (1, target_arguments); });
    if (!wait_until ([&] { return target.is_ready (); }, ready_timeout)) {
        target.request_stop ();
        source.request_stop ();
        target_thread.join ();
        source_thread.join ();
        return false;
    }

    auto source_services = source.advanced ().services ().build_provider ();
    auto &source_repository =
      source_services.get_required<zlink::framework::location_repository_t> ();
    const bool peers_ready = wait_until (
      [&] {
          const auto listed =
            source_repository.list_mesh_nodes_core (host_relocation_mesh_name).result ();
          return listed && listed.value ().items.size () >= 2;
      },
      ready_timeout);

    // Fail both Relocating publish and the subsequent Serving rollback write so rollback_failed is set.
    source_store->fail_writes.store (true, std::memory_order_release);
    auto relocation =
      source.relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                        .deadline = std::chrono::seconds (5)});

    bool post_finish_entered = false;
    {
        std::unique_lock lock (gate->mutex);
        post_finish_entered =
          gate->cv.wait_for (lock, ready_timeout, [&] { return gate->entered; });
    }

    // Store recovers before an external shutdown runs to completion prior to post_finish.
    source_store->fail_writes.store (false, std::memory_order_release);
    const auto external_stopped = source.shutdown (shutdown_timeout).result ().value ();
    {
        std::lock_guard lock (gate->mutex);
        gate->released = true;
        gate->cv.notify_all ();
    }

    const auto moved = relocation.result ().value ();
    source_services.close ();
    const auto target_stopped = target.shutdown (shutdown_timeout).result ().value ();
    target_thread.join ();
    source_thread.join ();

    const bool passed =
      peers_ready && post_finish_entered
      && moved.outcome == zlink::framework::relocation_outcome_t::blocked
      && moved.reason == zlink::framework::relocation_reason_t::relocation_failed
      && external_stopped.outcome == zlink::framework::termination_outcome_t::force_stopped
      && external_stopped.reason == zlink::framework::termination_reason_t::teardown_failed
      && target_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && target_exit_code == 0 && source_exit_code == 0;
    if (!passed) {
        std::cerr << "relocation-post-finish-race peers=" << peers_ready
                  << " entered=" << post_finish_entered
                  << " outcome=" << static_cast<int> (moved.outcome)
                  << " reason=" << static_cast<int> (moved.reason)
                  << " ext-stop=" << static_cast<int> (external_stopped.outcome)
                  << " ext-reason=" << static_cast<int> (external_stopped.reason)
                  << " target-stop=" << static_cast<int> (target_stopped.outcome)
                  << " target-exit=" << target_exit_code << " source-exit=" << source_exit_code
                  << '\n';
    }
    return passed;
}
#endif
}
