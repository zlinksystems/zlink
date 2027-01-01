/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/telemetry_observation.hpp"
#include "../support/execution_cases.hpp"
#include "../support/execution_actor_join_fixture.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/spots/spot_route_internal_dispatcher.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/maintenance_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/timers/core_timer_drain_loop.hpp"
#include "../support/scope_exit.hpp"
#include <zlink/framework/contracts/spots/spot.hpp>
#include <zlink/framework/contracts/actors/actor.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <source_location>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

using zlink::framework::test::scope_exit_t;

namespace zlink::framework::test::execution
{
class actor_cutover_authority_t final
    : public zlink::framework::runtime::stateful::authority_relocation_port_t
{
  public:
    zlink::framework::task_t<zlink::framework::runtime::stateful::source_relocation_settlement_t>
    settle_source_relocation (
      zlink::framework::runtime::stateful::relocation_authority_fence_t fence,
      std::vector<zlink::framework::runtime::stateful::object_ref_t> participants,
      bool preserve,
      zlink::framework::location_store_cancellation_t = {}) override
    {
        namespace sf = zlink::framework::runtime::stateful;
        (void) preserve;
        sf::source_relocation_settlement_t settled{observe_relocation (fence), {}};
        if (settled.outcome == sf::relocation_authority_t::target_committed) {
            for (const auto &participant : participants) {
                if (const auto current = read (participant.kind, participant.key))
                    settled.follow_generations.emplace (
                      std::pair{participant.kind, participant.key},
                      current->target.authority_owner_generation);
            }
        }
        co_return settled;
    }

    using authority_publish_result_t =
      zlink::framework::runtime::stateful::authority_publish_result_t;
    using authority_relocation_reference_t =
      zlink::framework::runtime::stateful::authority_relocation_reference_t;
    using inventory_digest_t = zlink::framework::runtime::stateful::inventory_digest_t;
    using object_kind_t = zlink::framework::runtime::stateful::object_kind_t;
    using object_ref_t = zlink::framework::runtime::stateful::object_ref_t;
    using authority_publish_status_t =
      zlink::framework::runtime::stateful::authority_publish_status_t;

    authority_publish_result_t publish (
      const object_ref_t &source,
      const object_ref_t &target,
      zlink::framework::location_owner_token_t target_owner,
      zlink::framework::object_creation_target_t,
      std::string relocation_reference,
      std::uint32_t checksum_crc32c,
      inventory_digest_t inventory_digest,
      std::string expected_store_version = {},
      zlink::framework::runtime::protocol::relocation_id_t = {},
      zlink::framework::location_owner_token_t = {},
      const zlink::framework::runtime::protocol::relocation_prepare_t * = nullptr,
      const std::optional<zlink::framework::runtime::stateful::actor_relocation_spot_t> & = {},
      std::vector<std::byte> target_application_payload = {},
      std::span<const zlink::framework::store_put_t> = {}) override
    {
        if (on_publish)
            on_publish ();
        auto issued_target = target;
        issued_target.authority_owner_generation = source.authority_owner_generation + 1;
        authority_relocation_reference_t reference{
          .source = source,
          .target = issued_target,
          .relocation_reference = std::move (relocation_reference),
          .checksum_crc32c = checksum_crc32c,
          .inventory_digest = inventory_digest,
          .target_owner = std::move (target_owner),
          .application_payload = std::move (target_application_payload)};
        {
            std::lock_guard lock (mutex);
            current = reference;
            last_expected_store_version = std::move (expected_store_version);
        }
        return {authority_publish_status_t::published, std::move (reference)};
    }

    std::optional<authority_relocation_reference_t> read (object_kind_t,
                                                          const std::string &) override
    {
        std::lock_guard lock (mutex);
        return current;
    }

    std::function<void ()> on_publish;
    std::mutex mutex;
    std::optional<authority_relocation_reference_t> current;
    std::string last_expected_store_version;
};

// Reports each internal submission after it has run.
class observed_executor_t final : public zlink::framework::runtime::offload_executor_t
{
  public:
    explicit observed_executor_t (std::function<void ()> finished) :
        offload_executor_t (1, "zlink-spot-deadline"), _finished (std::move (finished))
    {
    }

    bool try_submit_internal (std::function<void ()> work) override
    {
        return offload_executor_t::try_submit_internal (
          [work = std::move (work), finished = _finished] {
              work ();
              finished ();
          });
    }

  private:
    std::function<void ()> _finished;
};

bool verify_join_commit_does_not_wait_for_joined_callback (bool lifecycle_failure,
                                                           bool completion_failure,
                                                           bool preparation_failure,
                                                           bool expired_leave_deadline)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    namespace stateful = zlink::framework::runtime::stateful;

    constexpr const char *transfer_id = "join-commit-transfer";
    auto source_leave_failures_owner = std::make_shared<std::atomic_int> (0);
    auto source_leave_identity_owner = std::make_shared<std::atomic_bool> (false);
    auto &source_leave_failures = *source_leave_failures_owner;
    auto &source_leave_identity = *source_leave_identity_owner;
    struct join_error_observations_t
    {
        std::atomic_int total{0};
        std::atomic_int lifecycle{0};
        std::atomic_int completion{0};
    };
    auto errors = std::make_shared<join_error_observations_t> ();
    // Declared before the node so work queued on its Spot never outlives them.
    std::atomic_int completions{0};
    std::atomic_int source_leave_submissions{0};
    std::atomic_bool completion_identity{false};
    std::promise<void> joined_started;
    auto started = joined_started.get_future ();
    serializer_registry_t serializers;
    auto node = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::spot_node_builder_state_t> ("join-commit-target");
    node->dispatch.message_flow (message_flow_log_mode_t::errors);
    auto leave_logs = std::make_shared<test::telemetry_observations_t<log_record_t>> ();
    logging_builder_t logging;
    logging.use_provider ("join-commit-cause", [leave_logs] (const log_record_t &record) {
        leave_logs->record (record);
    });
    dispatch_options_access_t::set_logger (node->dispatch, logging.create_logger ("join-commit"));
    dispatch_options_access_t::set_observer_for_tests (
      node->dispatch, [source_leave_failures_owner, source_leave_identity_owner,
                       transfer_id] (const message_flow_event_t &event) {
          if (event.packet_name != "spot_actor_leave")
              return;
          ++*source_leave_failures_owner;
          if (!event.exception)
              return;
          try {
              std::rethrow_exception (event.exception);
          }
          catch (const framework_exception_t &error) {
              source_leave_identity_owner->store (
                event.outcome == message_flow_outcome_t::completed
                && event.surface == dispatch_error_surface_t::spot_actor
                && event.message_kind == dispatch_message_kind_t::control
                && event.result == message_flow_result_t::failed && !event.reason
                && event.correlation_id == transfer_id
                && error.kind () == framework_error_kind_t::not_configured);
          }
      });
    node->worker_executor = std::make_shared<runtime::offload_executor_t> (2);
    node->channel_runtime =
      zlink::framework::test::runtime_failure_fixture<channel_runtime_state_t> ();
    node->channel_runtime->serializers = &serializers;
    auto spot = std::make_shared<spot_context_state_t> ();
    spot->node = node;
    spot->node_rid = node_rid_t::from_string ("join-commit-target");
    spot->spot_id = spot_id_t ("target-spot");
    spot->spot_name = "target";
    spot->spot_instance = std::make_shared<int> (1);
    spot->channel_runtime = node->channel_runtime;
    spot->serial_executor = node->worker_executor;
    constexpr std::uint64_t operation_high = 31;
    constexpr std::uint64_t operation_low = 37;
    constexpr std::string_view lifecycle_error = "materialized lifecycle failure";
    constexpr std::string_view completion_error = "materialized completion failure";
    dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      node->dispatch, [errors, lifecycle_error, completion_error,
                       transfer_id] (const message_dispatch_error_event_t &event) {
          const bool lifecycle_report =
            event.packet_name == "JoinSpot" && event.correlation_id == transfer_id;
          const bool completion_report =
            event.packet_name == "OnJoinCompleted" && event.actor_id == "joined-actor";
          if (!lifecycle_report && !completion_report)
              return;
          ++errors->total;
          if (!event.exception)
              return;
          try {
              std::rethrow_exception (event.exception);
          }
          catch (const framework_exception_t &failure) {
              const bool lifecycle = lifecycle_report
                                     && event.action == dispatch_error_action_t::drop
                                     && event.surface == dispatch_error_surface_t::spot_actor
                                     && event.reason == dispatch_error_reason_t::handler_exception
                                     && failure.kind () == framework_error_kind_t::unavailable
                                     && std::string_view (failure.what ()) == lifecycle_error;
              const bool completion =
                completion_report && failure.kind () == framework_error_kind_t::deadline_exceeded
                && std::string_view (failure.what ()) == completion_error;
              if (lifecycle)
                  ++errors->lifecycle;
              if (completion)
                  ++errors->completion;
          }
      });
    spot->serial_queue = std::make_shared<runtime::serial_execution_queue_t> (
      *spot->serial_executor, runtime::serial_execution_queue_options_t{},
      runtime::serial_execution_queue_t::error_handler_t{},
      runtime::serial_lane_policy_t::spot_wide ());
    node->spot_contexts_by_id.emplace (spot->spot_id, spot_context_access_t::create (spot));
    spot_node_builder_state_t::actor_factory_registration_t factory;
    factory.actor_type = std::type_index (typeid (int));
    factory.on_join_completed =
      [&completions, &completion_identity, completion_failure, preparation_failure,
       completion_error] (void *, actor_join_completion_outcome_t outcome, std::uint64_t high,
                          std::uint64_t low, const actor_ref_t *, const std::optional<message_t> &,
                          framework_error_kind_t kind, bool) -> task_t<void> {
        const bool expected = preparation_failure
                                ? outcome == actor_join_completion_outcome_t::failed
                                    && kind == framework_error_kind_t::protocol_error
                                : outcome == actor_join_completion_outcome_t::accepted;
        completion_identity.store (high == operation_high && low == operation_low && expected);
        ++completions;
        if (completion_failure)
            throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                         std::string (completion_error));
        co_return;
    };
    node->actor_factories.emplace ("player", std::move (factory));
    auto release_joined = std::make_shared<task_completion_source_t<void>> ();
    spot_actor_admission_callbacks_t callbacks;
    callbacks.join = [] (void *, std::string_view, const zlink::message_t &,
                         serializer_registry_t &) { return spot_actor_join_result_t::accept (); };
    callbacks.on_actor_joined = [release_joined, &joined_started] (void *, void *) -> task_t<void> {
        joined_started.set_value ();
        co_await release_joined->task ();
    };
    spot->actor_admissions.emplace (std::type_index (typeid (int)), std::move (callbacks));

    const auto source_actor = actor_ref_access_t::make (
      node_rid_t::from_string ("join-commit-source"), "player", "joined-actor", 7, {});
    auto store = std::make_shared<wire_actor_join_authority_store_t> ();
    store->snapshot = authority_snapshot_t{
      .store_version = "join-commit-v1",
      .payload = runtime::encode_actor_authority_payload (source_actor, "source-spot", 1),
      .object_generation = 7,
      .authority_owner_generation = 19,
      .owner = location_owner_token_t{"source-owner", 5},
      .store_now = std::chrono::system_clock::now (),
      .allocation = {.state = placement_allocation_state_t::active,
                     .object_kind = placement_object_kind_t::actor,
                     .stable_type = "player",
                     .target = {.mesh_name = "join-commit",
                                .node_rid = node_rid_t::from_string ("join-commit-source"),
                                .node_lifecycle_generation = 3,
                                .owner = location_owner_token_t{"source-owner", 5}}}};
    service_collection_t services;
    services.add_factory<runtime::live_location_reader_t> (
      [store] (service_provider_t &) {
          return std::make_unique<runtime::live_location_reader_t> (*store);
      },
      service_lifetime_t::singleton);
    services.add_singleton<actor_gateway_runtime_t> ();
    auto provider = services.build_provider ();
    spot_node_runtime_t owner (node);
    owner.bind_service_provider (provider);
    if (preparation_failure || expired_leave_deadline) {
        owner.on_actor_leave_notification (
          [&] (const zlink::routing_id_t &,
               std::vector<zlink::message_t>) -> task_t<zlink::submit_result_t> {
              ++source_leave_submissions;
              co_return zlink::submit_result_t::ok;
          });
    }
    auto authority = std::make_shared<actor_cutover_authority_t> ();
    const stateful::object_ref_t target{.kind = stateful::object_kind_t::actor,
                                        .key = "joined-actor",
                                        .object_generation = 7,
                                        .authority_owner_generation = 20,
                                        .mesh_name = "join-commit",
                                        .node_id = "join-commit-target"};
    auto source = target;
    source.authority_owner_generation = 19;
    source.node_id = "join-commit-source";
    authority->publish (source, target, location_owner_token_t{"target-owner", 6},
                        object_creation_target_t{}, "join-commit-ref", 0, {});
    owner.bind_relocation_authority (authority);
    const auto admitted =
      owner
        .admit_remote_actor_to_spot (transfer_id, source_actor, spot_id_t ("source-spot"),
                                     spot->spot_id, zlink::message_t{}, operation_high,
                                     operation_low, 19, 3, 5, true, 1, 1)
        .result ();
    const auto pending = node->actor_transfer_coordinator->admission (transfer_id);
    if (!admitted || !admitted.value ().accepted || !pending)
        return false;
    std::vector<handoff_packet_t> discarded;
    if (!node->actor_transfer_coordinator->begin_commit (transfer_id, source_actor, spot->spot_id,
                                                         discarded)
        || !discarded.empty ())
        return false;
    const std::string key = "player:joined-actor";
    node->actor_types_by_id.emplace ("joined-actor", "player");
    node->actor_instances.emplace (key, std::make_shared<int> (1));
    node->actor_authority_fences.emplace (
      key, runtime::protocol::actor_route_fence_t{"joined-actor", 7, {}, 1, 20, 6});
    node->actor_join_relocation_recoveries.emplace (
      key, spot_node_builder_state_t::actor_join_relocation_recovery_t{
             .handoff_id = transfer_id,
             .source_spot_id = spot_id_t ("source-spot"),
             .target_spot_id = spot->spot_id,
             .target_node_generation = 1,
             .source_actor = source_actor,
             .completion_operation_id_high = operation_high,
             .completion_operation_id_low = operation_low,
             .completion_requested = true,
             .source_spot_generation = 1,
             .deadline = expired_leave_deadline ? std::chrono::steady_clock::time_point{}
                                                : pending->deadline});
    std::promise<void> following_frame;
    auto following = following_frame.get_future ();
    std::atomic<bool> committed{false};
    std::thread receiver ([&] {
        committed.store (owner.commit_relocation_materialization ({target}));
        owner.dispatch_wire_actor_join_admission (
          spot_id_t ("following-target"), std::string_view{}, [] () -> task_t<void> { co_return; },
          [&] (result_t<void>) { following_frame.set_value (); });
    });
    const bool entered = started.wait_for (std::chrono::seconds (2)) == std::future_status::ready;
    const bool progressed =
      entered && following.wait_for (std::chrono::seconds (2)) == std::future_status::ready;
    if (preparation_failure)
        node->lane.run_sync ([&] { node->channel_runtime->serializers = nullptr; });
    release_joined->complete (lifecycle_failure
                                ? result_t<void>::failure (framework_error_kind_t::unavailable,
                                                           std::string (lifecycle_error))
                                : result_t<void>::success ());
    receiver.join ();
    spot->serial_queue->drain ();
    node->worker_executor->drain ();
    test::acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (2));
    const auto source_logs = leave_logs->snapshot ();
    const bool source_cause =
      std::any_of (source_logs.begin (), source_logs.end (), [transfer_id] (const auto &record) {
          const auto has = [&] (std::string_view key, std::string_view value) {
              return std::any_of (
                record.fields.begin (), record.fields.end (),
                [&] (const auto &field) { return field.key == key && field.value == value; });
          };
          return has (dispatch_event_field::packet, "spot_actor_leave")
                 && has (dispatch_event_field::corr, transfer_id)
                 && has (dispatch_event_field::error_type, typeid (framework_exception_t).name ())
                 && has (dispatch_event_field::error_message,
                         "Actor OnLeave node notification transport is not configured");
      });
    auto &coordinator = *node->actor_transfer_coordinator;
    const auto phase = coordinator.phase (key);
    const auto next_request = coordinator.try_append_backlog (key, {.is_request = true});
    const bool dispatch_settled =
      completion_failure ? phase == actor_move_phase_t::remote_join_completion_sealed
                             && next_request == handoff_append_result_t::join_completion_failed
                         : !phase && !coordinator.blocks_dispatch (key)
                             && next_request == handoff_append_result_t::not_moving;
    const bool errors_preserved =
      errors->lifecycle.load () == static_cast<int> (lifecycle_failure)
      && errors->completion.load () == static_cast<int> (completion_failure)
      && errors->total.load ()
           == static_cast<int> (lifecycle_failure) + static_cast<int> (completion_failure);
    const auto lifecycle_logs = std::ranges::count_if (source_logs, [&] (const auto &record) {
        const auto has = [&] (std::string_view key, std::string_view value) {
            return std::ranges::any_of (record.fields, [&] (const auto &field) {
                return field.key == key && field.value == value;
            });
        };
        return has (dispatch_event_field::event_id, "zlink.dispatch_error")
               && has (dispatch_event_field::packet, "JoinSpot")
               && has (dispatch_event_field::corr, transfer_id)
               && has (dispatch_event_field::action, "drop")
               && has (dispatch_event_field::error_message, lifecycle_error);
    });
    const auto published = authority->read (target.kind, target.key);
    const bool target_preserved = published && published->target == target;
    const bool source_leave_observed =
      expired_leave_deadline
        ? source_leave_submissions.load () == 1 && source_leave_failures.load () == 0
        : source_leave_failures.load () == 1 && source_leave_identity.load () && source_cause;
    if (preparation_failure) {
        const bool passed = progressed && committed.load () && completions.load () == 1
                            && completion_identity.load () && target_preserved
                            && source_leave_submissions.load () == 0;
        std::cerr << "failed Join preparation submitted ActorLeft "
                  << source_leave_submissions.load ()
                  << " time(s), failure completion=" << completion_identity.load () << '\n';
        spot_node_runtime_t (node).release_native_handles ();
        return passed;
    }
    const bool passed = progressed && committed.load () && completions.load () == 1
                        && completion_identity.load () && errors_preserved && target_preserved
                        && lifecycle_logs == static_cast<int> (lifecycle_failure)
                        && source_leave_observed && dispatch_settled;
    if (!passed) {
        std::cerr << "materialized Join: callbacks=" << completions.load ()
                  << " accepted-with-operation-id=" << completion_identity.load ()
                  << " errors=" << errors->total.load ()
                  << " lifecycle-reports=" << errors->lifecycle.load ()
                  << " completion-reports=" << errors->completion.load ()
                  << " target-preserved=" << target_preserved
                  << " source-leave=" << source_leave_observed
                  << " phase=" << (phase ? static_cast<int> (*phase) : -1)
                  << " next-request=" << static_cast<int> (next_request) << '\n';
    }
    zlink::framework::detail::spot_node_runtime_t (node).release_native_handles ();
    return passed;
}
enum class route_submission_t
{
    unbound,
    sent,
    refused,
    throws,
    pending
};

static bool verify_actor_join_publication (route_submission_t submission)
{
    const auto report_check_failure = [] (std::source_location location =
                                            std::source_location::current ()) {
        std::cerr << location.file_name () << ':' << location.line ()
                  << ": Actor cutover check failed\n";
        return false;
    };
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    namespace runtime = zlink::framework::runtime;
    serializer_registry_t serializers;
    auto node = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::spot_node_builder_state_t> ("actor-finalize-node");
    auto leave_submit_unavailable_events = std::make_shared<std::atomic_int> (0);
    node->dispatch.message_flow (message_flow_log_mode_t::errors);
    auto leave_submit_logs = std::make_shared<test::telemetry_observations_t<log_record_t>> ();
    logging_builder_t logging;
    logging.use_provider ("leave-submit-cause", [leave_submit_logs] (const log_record_t &record) {
        leave_submit_logs->record (record);
    });
    dispatch_options_access_t::set_logger (node->dispatch, logging.create_logger ("leave-submit"));
    dispatch_options_access_t::set_observer_for_tests (
      node->dispatch, [leave_submit_unavailable_events] (const message_flow_event_t &event) {
          if (event.packet_name != "spot_actor_leave_submit"
              || event.result != message_flow_result_t::failed || !event.exception)
              return;
          try {
              std::rethrow_exception (event.exception);
          }
          catch (const framework_exception_t &error) {
              if (error.kind () == framework_error_kind_t::unavailable)
                  leave_submit_unavailable_events->fetch_add (1, std::memory_order_release);
          }
      });
    node->worker_executor = std::make_shared<runtime::offload_executor_t> (1, "actor-finalize");
    node->channel_runtime =
      zlink::framework::test::runtime_failure_fixture<channel_runtime_state_t> ();
    node->channel_runtime->serializers = &serializers;
    // The single finalize request keeps its original Join deadline while the
    // target finishes lifecycle and retained backlog publication.
    node->channel_runtime->default_request_timeout = std::chrono::milliseconds (200);
    auto target = std::make_shared<spot_context_state_t> ();
    target->node = node;
    target->node_rid = node_rid_t::from_string ("actor-finalize-node");
    target->spot_id = spot_id_t ("target-spot");
    target->spot_name = "target";
    target->spot_instance = std::make_shared<int> (1);
    target->channel_runtime =
      zlink::framework::test::runtime_failure_fixture<channel_runtime_state_t> ();
    target->channel_runtime->serializers = &serializers;
    target->serial_executor = node->worker_executor;
    target->serial_queue = std::make_shared<runtime::serial_execution_queue_t> (
      *target->serial_executor, runtime::serial_execution_queue_options_t{},
      runtime::serial_execution_queue_t::error_handler_t{},
      runtime::serial_lane_policy_t::spot_wide ());
    node->spot_contexts_by_id.emplace (target->spot_id, spot_context_access_t::create (target));

    spot_node_builder_state_t::actor_factory_registration_t factory;
    factory.actor_type = std::type_index (typeid (int));
    factory.create_instance = [] (std::string) { return std::make_shared<int> (7); };
    factory.configure_instance = [] (void *, const actor_ref_t &, void *) {};
    auto join_completion = std::make_shared<task_completion_source_t<void>> ();
    std::atomic_bool join_completion_entered{false};
    std::atomic_int join_completion_calls{0};
    std::atomic_uint64_t join_completion_operation_high{0};
    std::atomic_uint64_t join_completion_operation_low{0};
    factory.on_join_completed = [join_completion, &join_completion_entered, &join_completion_calls,
                                 &join_completion_operation_high, &join_completion_operation_low] (
                                  void *, actor_join_completion_outcome_t outcome,
                                  std::uint64_t operation_high, std::uint64_t operation_low,
                                  const actor_ref_t *, const std::optional<message_t> &,
                                  framework_error_kind_t, bool) -> task_t<void> {
        if (outcome != actor_join_completion_outcome_t::accepted)
            throw std::runtime_error ("deferred completion was not accepted");
        ++join_completion_calls;
        join_completion_operation_high.store (operation_high, std::memory_order_release);
        join_completion_operation_low.store (operation_low, std::memory_order_release);
        join_completion_entered.store (true, std::memory_order_release);
        co_await join_completion->task ();
    };
    node->actor_factories.emplace ("player", std::move (factory));
    const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("source-node"), "player",
                                                 "actor-c2", 7, {});
    const auto committed_actor = actor_ref_access_t::make (
      node_rid_t::from_string ("actor-finalize-node"), "player", "actor-c2", 7, {});
    actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    auto joined_bound_delivery = std::make_shared<task_completion_source_t<void>> ();
    std::atomic_bool joined_bound_delivery_started{false};
    std::promise<task_t<void>> joined_bound_push;
    auto joined_bound_submission = joined_bound_push.get_future ();
    spot_actor_admission_callbacks_t callbacks;
    std::atomic_int actor_joined_calls{0};
    std::atomic_bool replay_before_joined{false};
    callbacks.join = [] (void *, std::string_view, const zlink::message_t &,
                         serializer_registry_t &) {
        return spot_actor_join_result_t::accept (message_t::from (std::string ("accepted")));
    };
    callbacks.on_actor_joined = [&actor_joined_calls, &gateway, committed_actor,
                                 &joined_bound_push] (void *, void *) -> task_t<void> {
        if (actor_joined_calls.fetch_add (1, std::memory_order_acq_rel) == 0) {
            joined_bound_push.set_value (gateway.actor_context (committed_actor)
                                           .bound_session ()
                                           .send (std::string ("joined-before-completion"))
                                           .async ());
        }
        co_return;
    };
    target->actor_admissions.emplace (std::type_index (typeid (int)), std::move (callbacks));

    spot_node_runtime_t owner (node);
    auto native =
      std::make_shared<runtime::host::public_host_runtime_t> (runtime::host::host_options_t{
        .mesh = {.descriptor = {.mesh_name = "actor-finalize-mesh",
                                .node_routing_id =
                                  zlink::routing_id_t::from ("actor-finalize-node").to_bytes (),
                                .lifecycle_generation = 1,
                                .descriptor_revision = 1,
                                .advertised_endpoint = "tcp://127.0.0.1:0"},
                 .runtime_failures =
                   std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()},
        .object_stable_types = {"framework.spot"}});
    native->start ();
    owner.attach_native_node (native);
    node->actor_leave_notification_sender =
      [] (const zlink::routing_id_t &,
          std::vector<zlink::message_t>) -> task_t<zlink::submit_result_t> {
        co_return zlink::submit_result_t::not_connected;
    };
    auto authority = std::make_shared<actor_cutover_authority_t> ();
    owner.bind_relocation_authority (authority);
    // The private cutover path still enters the same Store-fenced admission
    // boundary as canonical actorJoin(28).  Model its source Authority row
    // rather than reviving the retired local actor-type cache.
    auto store = std::make_shared<wire_actor_join_authority_store_t> ();
    const auto set_source_authority = [store] (const actor_ref_t &source_actor,
                                               std::uint64_t authority_owner_generation) {
        store->snapshot = authority_snapshot_t{
          .store_version = "actor-cutover-v1",
          .payload = runtime::encode_actor_authority_payload (source_actor, "source-spot", 1),
          .object_generation = source_actor.object_generation (),
          .authority_owner_generation = authority_owner_generation,
          .owner = location_owner_token_t{"source-owner", 29},
          .store_now = std::chrono::system_clock::now (),
          .allocation = {.state = placement_allocation_state_t::active,
                         .object_kind = placement_object_kind_t::actor,
                         .stable_type = "player",
                         .target = {.mesh_name = "source-mesh",
                                    .node_rid = node_rid_t::from_string (
                                      std::string (source_actor.node_rid ().value ())),
                                    .node_lifecycle_generation = 1,
                                    .owner = location_owner_token_t{"source-owner", 29}}}};
    };
    set_source_authority (actor, 19);
    service_collection_t services;
    services.add_factory<runtime::live_location_reader_t> (
      [store] (service_provider_t &) {
          return std::make_unique<runtime::live_location_reader_t> (*store);
      },
      service_lifetime_t::singleton);
    auto provider = services.build_provider ();
    owner.bind_service_provider (provider);
    const auto bound = gateway.bind_session_sink (
      actor,
      [joined_bound_delivery, &joined_bound_delivery_started] (
        std::string, stream_codec_t, const zlink::message_t &) -> task_t<void> {
          joined_bound_delivery_started.store (true, std::memory_order_release);
          co_await joined_bound_delivery->task ();
      });
    if (!bound) {
        return report_check_failure ();
    }
    std::atomic_int replayed{0};
    std::atomic_bool successor_join_reserved{false};
    auto first_replay = std::make_shared<task_completion_source_t<void>> ();
    std::atomic_bool first_replay_entered{false};
    std::mutex delivery_order_mutex;
    std::vector<std::string> delivery_order;
    target->handlers.push_back (
      spot_handler_descriptor_t{spot_handler_kind_t::actor_send, "BacklogPacket", "",
                                std::type_index (typeid (int)), std::type_index (typeid (int)),
                                std::type_index (typeid (int)), std::type_index (typeid (void))});
    target->handler_invokers.push_back (
      [&owner, actor, &replayed, &successor_join_reserved, &actor_joined_calls,
       &replay_before_joined, first_replay, &first_replay_entered, &delivery_order_mutex,
       &delivery_order] (void *, void *, service_provider_t &, serializer_registry_t &,
                         const zlink::message_t &,
                         const spot_inbound_message_t &metadata) -> task_t<zlink::message_t> {
          const auto sequence = metadata.find ("sequence");
          if (!sequence)
              throw std::runtime_error ("handoff replay sequence is missing");
          if (actor_joined_calls.load (std::memory_order_acquire) == 0)
              replay_before_joined.store (true, std::memory_order_release);
          if (*sequence == "B1") {
              first_replay_entered.store (true, std::memory_order_release);
              co_await first_replay->task ();
          }
          ++replayed;
          {
              std::lock_guard lock (delivery_order_mutex);
              delivery_order.push_back (std::string (*sequence));
          }
          if (*sequence == "B1") {
              auto reserved = owner.reserve_actor_join_barrier (actor);
              successor_join_reserved.store (static_cast<bool> (reserved),
                                             std::memory_order_release);
              if (reserved)
                  reserved.value ()->cancel ();
          }
          co_return zlink::message_t{};
      });

    const std::string transfer_id = "transfer-c2";
    const std::string key = "player:actor-c2";
    // Completes the blockers the queued Join work waits for and drains before the locals above
    // are destroyed, also when a check fails early.
    scope_exit_t drain_on_exit ([&] {
        (void) join_completion->complete (result_t<void>::success ());
        (void) joined_bound_delivery->complete (result_t<void>::success ());
        (void) first_replay->complete (result_t<void>::success ());
        target->serial_queue->drain ();
        node->worker_executor->drain ();
    });
    const auto admitted = owner
                            .admit_remote_actor_to_spot (
                              transfer_id, actor, spot_id_t ("source-spot"), target->spot_id,
                              zlink::message_t::from (std::string ("prepare")), 11, 13, 19, 1, 29)
                            .result ();
    if (!admitted || !admitted.value ().accepted) {
        return report_check_failure ();
    }
    const auto prepared = owner.prepare_remote_actor_to_spot (
      transfer_id, actor, target->spot_id, zlink::message_t{}, gateway.actor_context (actor), true);
    if (!prepared) {
        return report_check_failure ();
    }

    const auto admission_deadline =
      node->actor_transfer_coordinator->admission (transfer_id)->deadline;
    const auto actor_queue = target->spot_serial_executor->actor_executor (key)->queue ();
    spot_actor_commit_route_request_t cutover{
      .transfer_id = transfer_id,
      .actor_node_rid = "source-node",
      .actor_type = "player",
      .actor_id = "actor-c2",
      .actor_generation = 7,
      .actor_authority_owner_generation = 19,
      .expected_actor_store_version = "source-version",
      .target_spot_id = "target-spot",
      .target_spot_generation = 1,
      .source_mesh_name = "source-mesh",
      .target_mesh_name = "actor-finalize-mesh",
      .target_node_lifecycle_generation = native->status ().lifecycle_generation (),
      .target_owner_id = "target-owner",
      .target_owner_lease_generation = 23,
      .source_spot_id = "source-spot",
      .source_spot_generation = 1,
      .handoff_backlog = {spot_actor_handoff_packet_t{.packet_name_value = "BacklogPacket",
                                                      .payload = {1},
                                                      .content_type = "application/x-test",
                                                      .metadata = {{"sequence", "B1"}}},
                          spot_actor_handoff_packet_t{.packet_name_value = "BacklogPacket",
                                                      .payload = {2},
                                                      .content_type = "application/x-test",
                                                      .metadata = {{"sequence", "B2"}}}},
      .finalize = true};
    std::atomic_int route_attempts{0};
    std::atomic_bool sent_before_join{false};
    auto route_result = std::make_shared<task_completion_source_t<bool>> ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (submission != route_submission_t::unbound) {
        const auto rid = native->status ().routing_id ().to_bytes ();
        const auto generation = native->status ().lifecycle_generation ();
        const runtime::protocol::session_relocation_route_t route{
          {31, 37},
          {"source-owner", 29, zlink::routing_id_t::from ("source-node").to_bytes (), 1,
           "source-version"},
          runtime::protocol::pb::RELOCATION_ROLE_TARGET,
          {"actor-c2", 7},
          rid,
          generation,
          "target-owner",
          23,
          {'s'},
          11,
          {runtime::protocol::session_relocation_route_action_t::commit, 19, 20, rid, generation, 0,
           23}};
        cutover.session_relocation_route =
          runtime::protocol::encode_session_relocation_route (route);
        native->session_route_submit_probe =
          [&, route, route_result] (const auto &submitted) -> task_t<bool> {
            ++route_attempts;
            sent_before_join =
              actor_joined_calls == 0 && join_completion_calls == 0 && submitted == route;
            if (submission == route_submission_t::throws)
                throw std::runtime_error ("Session route submission");
            if (submission == route_submission_t::pending)
                return route_result->task ();
            return task_t<bool> (result_t<bool>::success (submission == route_submission_t::sent));
        };
    }
#endif
    authority->on_publish = [&] {
        const auto appended = node->actor_transfer_coordinator->try_append_backlog (
          key, handoff_packet_t{
                 "BacklogPacket", {3}, "application/x-test", {{"sequence", "D1"}}, false});
        if (appended != handoff_append_result_t::appended)
            throw std::runtime_error ("direct packet was not retained at the authority boundary");
    };
    runtime::messaging::envelope_header_t header;
    header.kind = runtime::messaging::message_kind_t::command;
    header.channel_name = "actor-route";
    header.message_name = spot_actor_commit_route_request_t::packet_name;
    const auto parts =
      runtime::messaging::envelope_codec_t{}.encode_parts (header, cutover, serializers);
    spot_route_internal_dispatcher_t dispatcher (owner, gateway, route_client_t{}, serializers);
    if (!dispatcher.can_handle_send (spot_actor_commit_route_request_t::packet_name)) {
        return report_check_failure ();
    }
    const auto submitted =
      dispatcher
        .dispatch_send (
          route_received_packet_t{zlink::routing_id_t::from ("source-node"), 1, parts}, header,
          provider)
        .result ()
        .value ();
    const auto join_completion_deadline =
      std::chrono::steady_clock::now () + std::chrono::seconds (1);
    while (!join_completion_entered.load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < join_completion_deadline) {
        std::this_thread::yield ();
    }
    while (!joined_bound_delivery_started.load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < join_completion_deadline) {
        std::this_thread::yield ();
    }
    const bool bound_push_submitted =
      joined_bound_submission.wait_for (std::chrono::seconds (0)) == std::future_status::ready;
    if (!submitted || !join_completion_entered.load (std::memory_order_acquire)
        || !bound_push_submitted || !joined_bound_delivery_started.load (std::memory_order_acquire)
        || actor_joined_calls.load (std::memory_order_acquire) != 1
        || replayed.load (std::memory_order_acquire) != 0
        || !node->actor_transfer_coordinator->blocks_dispatch (key)) {
        std::cerr << "actor cutover dispatch diagnostic submitted=" << static_cast<bool> (submitted)
                  << " error=" << (submitted.error () ? submitted.error ()->what () : "<none>")
                  << " completion-entered=" << join_completion_entered.load ()
                  << " bound-submitted=" << bound_push_submitted
                  << " bound-started=" << joined_bound_delivery_started.load ()
                  << " joined=" << actor_joined_calls.load () << " replayed=" << replayed.load ()
                  << " blocked=" << node->actor_transfer_coordinator->blocks_dispatch (key) << '\n';
        joined_bound_delivery->complete (result_t<void>::success ());
        return false;
    }
    if (submission != route_submission_t::unbound && (!sent_before_join || route_attempts != 1))
        return report_check_failure ();
    if (submission == route_submission_t::pending)
        route_result->complete (
          result_t<bool>::failure (framework_error_kind_t::unavailable, "Session route terminal"));
    auto pending_bound_push = joined_bound_submission.get ();
    const bool bound_push_admitted_early = pending_bound_push.await_ready ();
    join_completion->complete (result_t<void>::success ());
    const auto bound_delivery_observation_deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (100);
    while (!first_replay_entered.load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < bound_delivery_observation_deadline) {
        std::this_thread::yield ();
    }
    const auto completion_waited_for_joined_bound_delivery =
      !first_replay_entered.load (std::memory_order_acquire)
      && node->actor_transfer_coordinator->blocks_dispatch (key);
    joined_bound_delivery->complete (result_t<void>::success ());
    const auto bound_push_admission = pending_bound_push.result_for (std::chrono::seconds (1));
    if (!completion_waited_for_joined_bound_delivery || bound_push_admitted_early
        || !bound_push_admission || !*bound_push_admission)
        return report_check_failure ();
    const auto replay_deadline = std::chrono::steady_clock::now () + std::chrono::seconds (1);
    while (!first_replay_entered.load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < replay_deadline) {
        std::this_thread::yield ();
    }
    if (!first_replay_entered.load (std::memory_order_acquire))
        return report_check_failure ();
    if (submission != route_submission_t::unbound) {
        auto duplicate = std::make_shared<std::promise<bool>> ();
        auto reply = duplicate->get_future ();
        if (!dispatcher.dispatch_request_async (
              route_received_packet_t{zlink::routing_id_t::from ("source-node"), 1, parts}, header,
              provider,
              [duplicate] (auto result) { duplicate->set_value (static_cast<bool> (result)); })
            || reply.wait_for (std::chrono::seconds (1)) != std::future_status::ready
            || !reply.get () || route_attempts != 1)
            return report_check_failure ();
    }
    // The commit record expires at the admission deadline even while the
    // accepted Actor turn still owns replay. Completion is the FIFO terminal,
    // independent of that replay cache's retention.
    (void) node->actor_transfer_coordinator->cleanup_expired_async (admission_deadline, {})
      .result ();
    first_replay->complete (result_t<void>::success ());
    const auto finalized_deadline = std::chrono::steady_clock::now () + std::chrono::seconds (2);
    while ((actor_queue->pending_count () != 0 || replayed.load (std::memory_order_acquire) != 3)
           && std::chrono::steady_clock::now () < finalized_deadline) {
        std::this_thread::yield ();
    }
    std::vector<std::string> observed_delivery_order;
    {
        std::lock_guard lock (delivery_order_mutex);
        observed_delivery_order = delivery_order;
    }
    if (actor_queue->pending_count () != 0
        || node->actor_transfer_coordinator->blocks_dispatch (key) || replayed.load () != 3
        || replay_before_joined.load (std::memory_order_acquire)
        || !join_completion_entered.load (std::memory_order_acquire)
        || join_completion_calls.load () != 1
        || join_completion_operation_high.load (std::memory_order_acquire) != 11
        || join_completion_operation_low.load (std::memory_order_acquire) != 13
        || actor_joined_calls.load (std::memory_order_acquire) != 1
        || !completion_waited_for_joined_bound_delivery
        || !first_replay_entered.load (std::memory_order_acquire)
        || !successor_join_reserved.load (std::memory_order_acquire)
        || observed_delivery_order != std::vector<std::string>{"B1", "B2", "D1"}) {
        std::cerr << "actor cutover replay diagnostic blocked="
                  << node->actor_transfer_coordinator->blocks_dispatch (key)
                  << " replayed=" << replayed.load ()
                  << " completion-calls=" << join_completion_calls.load ()
                  << " joined=" << actor_joined_calls.load () << " order=";
        for (const auto &item : observed_delivery_order)
            std::cerr << item << ',';
        std::cerr << '\n';
        return false;
    }
    const auto leave_submit_observation_deadline =
      std::chrono::steady_clock::now () + std::chrono::seconds (1);
    while (leave_submit_unavailable_events->load (std::memory_order_acquire) == 0
           && std::chrono::steady_clock::now () < leave_submit_observation_deadline)
        std::this_thread::yield ();
    test::acknowledge_delivery (leave_submit_observation_deadline);
    const auto submit_logs = leave_submit_logs->snapshot ();
    const bool submit_cause =
      std::any_of (submit_logs.begin (), submit_logs.end (), [] (const auto &record) {
          const auto has = [&] (std::string_view key, std::string_view value) {
              return std::any_of (
                record.fields.begin (), record.fields.end (),
                [&] (const auto &field) { return field.key == key && field.value == value; });
          };
          return has (dispatch_event_field::packet, "spot_actor_leave_submit")
                 && has (dispatch_event_field::error_type, typeid (framework_exception_t).name ())
                 && std::any_of (record.fields.begin (), record.fields.end (),
                                 [] (const auto &field) {
                                     return field.key == dispatch_event_field::error_message
                                            && !field.value.empty ();
                                 });
      });
    if (!submit_cause || leave_submit_unavailable_events->load (std::memory_order_acquire) != 1)
        return report_check_failure ();
    {
        std::lock_guard lock (authority->mutex);
        if (authority->last_expected_store_version != "source-version") {
            std::cerr << "remote Actor authority commit omitted the source StoreVersion fence\n";
            return false;
        }
    }
    if (submission != route_submission_t::unbound) {
        const bool passed = route_attempts == 1 && actor_joined_calls == 1
                            && join_completion_calls == 1 && replayed == 3;
        owner.release_native_handles ();
        return passed || report_check_failure ();
    }
    // A duplicate internal finalize cannot reopen a completed target or
    // dispatch its retained backlog twice.
    const auto duplicate = owner
                             .finalize_remote_actor_to_spot (transfer_id, actor, target->spot_id,
                                                             provider, nullptr, std::nullopt)
                             .result ();
    if (duplicate || node->actor_transfer_coordinator->blocks_dispatch (key)
        || replayed.load () != 3 || join_completion_calls.load (std::memory_order_acquire) != 1
        || actor_joined_calls.load (std::memory_order_acquire) != 1) {
        return report_check_failure ();
    }

    // The combined internal commit path must defer OnActorJoined into the same
    // fenced finalizer instead of reopening the pre-callback delivery window.
    const auto combined_actor = actor_ref_access_t::make (node_rid_t::from_string ("source-node"),
                                                          "player", "actor-combined", 7, {});
    const auto combined_committed_actor = actor_ref_access_t::make (
      node_rid_t::from_string ("actor-finalize-node"), "player", "actor-combined", 7, {});
    const std::string combined_transfer_id = "transfer-combined";
    set_source_authority (combined_actor, 39);
    const auto combined_admitted =
      owner
        .admit_remote_actor_to_spot (
          combined_transfer_id, combined_actor, spot_id_t ("source-spot"), target->spot_id,
          zlink::message_t::from (std::string ("prepare")), 31, 33, 39, 1, 29)
        .result ();
    auto combined_bound_delivery = std::make_shared<task_completion_source_t<void>> ();
    std::atomic_bool combined_bound_delivery_started{false};
    const auto combined_bound = gateway.bind_session_sink (
      combined_actor,
      [combined_bound_delivery, &combined_bound_delivery_started] (
        std::string, stream_codec_t, const zlink::message_t &) -> task_t<void> {
          combined_bound_delivery_started.store (true, std::memory_order_release);
          co_await combined_bound_delivery->task ();
      });
    auto combined_bound_push = std::make_shared<std::promise<task_t<void>>> ();
    auto combined_bound_submission = combined_bound_push->get_future ();
    target->actor_admissions.at (std::type_index (typeid (int))).on_actor_joined =
      [&actor_joined_calls, &gateway, combined_committed_actor,
       combined_bound_push] (void *, void *) -> task_t<void> {
        actor_joined_calls.fetch_add (1, std::memory_order_release);
        combined_bound_push->set_value (gateway.actor_context (combined_committed_actor)
                                          .bound_session ()
                                          .send (std::string ("combined-joined"))
                                          .async ());
        co_return;
    };
    if (!combined_admitted || !combined_admitted.value ().accepted || !combined_bound)
        return report_check_failure ();
    auto combined = std::async (std::launch::async, [&] {
        return owner
          .commit_remote_actor_to_spot (combined_transfer_id, combined_actor, target->spot_id,
                                        zlink::message_t{}, gateway.actor_context (combined_actor),
                                        {}, &provider)
          .result ();
    });
    const auto combined_delivery_deadline =
      std::chrono::steady_clock::now () + std::chrono::seconds (1);
    while (!combined_bound_delivery_started.load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < combined_delivery_deadline) {
        std::this_thread::yield ();
    }
    // The writer enters inside async(), before OnActorJoined publishes the task.
    std::optional<task_t<void>> pending_combined_push;
    if (combined_bound_submission.wait_until (combined_delivery_deadline)
        == std::future_status::ready)
        pending_combined_push.emplace (combined_bound_submission.get ());
    const auto combined_waited_for_delivery =
      combined_bound_delivery_started.load (std::memory_order_acquire)
      && combined.wait_for (std::chrono::milliseconds (100)) != std::future_status::ready;
    const bool combined_push_pending =
      pending_combined_push && !pending_combined_push->await_ready ();
    combined_bound_delivery->complete (result_t<void>::success ());
    const auto combined_admission = pending_combined_push
                                      ? pending_combined_push->result_for (std::chrono::seconds (1))
                                      : std::nullopt;
    const auto combined_finished =
      combined.wait_for (std::chrono::seconds (2)) == std::future_status::ready;
    const auto combined_result = combined_finished
                                   ? combined.get ()
                                   : result_t<actor_join_reply_t>::failure (
                                       framework_error_kind_t::deadline_exceeded,
                                       "combined Actor commit did not finish after bound delivery");
    target->actor_admissions.at (std::type_index (typeid (int))).on_actor_joined =
      [&actor_joined_calls] (void *, void *) -> task_t<void> {
        actor_joined_calls.fetch_add (1, std::memory_order_release);
        co_return;
    };
    if (!combined_waited_for_delivery || !combined_result || !combined_push_pending
        || !combined_admission || !*combined_admission) {
        std::cerr << "combined Actor cutover waited=" << combined_waited_for_delivery
                  << " submitted=" << pending_combined_push.has_value ()
                  << " pending=" << combined_push_pending
                  << " admitted=" << (combined_admission && *combined_admission)
                  << " completed=" << bool (combined_result) << '\n';
        return false;
    }

    // If the deadline wins while the replay owner is still queued, no Join
    // completion, location publication or completed admission may escape.
    const auto queued_actor = actor_ref_access_t::make (node_rid_t::from_string ("source-node"),
                                                        "player", "actor-c3", 7, {});
    const std::string queued_transfer_id = "transfer-c3";
    const std::string queued_key = "player:actor-c3";
    set_source_authority (queued_actor, 29);
    const auto queued_admitted =
      owner
        .admit_remote_actor_to_spot (
          queued_transfer_id, queued_actor, spot_id_t ("source-spot"), target->spot_id,
          zlink::message_t::from (std::string ("prepare")), 21, 23, 29, 1, 29)
        .result ();
    const auto queued_prepared = owner.prepare_remote_actor_to_spot (
      queued_transfer_id, queued_actor, target->spot_id, zlink::message_t{},
      actor_gateway_runtime_t{}.actor_context (queued_actor), true);
    if (!queued_admitted || !queued_admitted.value ().accepted || !queued_prepared) {
        return report_check_failure ();
    }

    runtime::serial_execution_queue_options_t queued_options;
    auto queued_actor_queue = std::make_shared<runtime::serial_execution_queue_t> (
      *node->worker_executor, queued_options, runtime::serial_execution_queue_t::error_handler_t{},
      runtime::serial_lane_policy_t::actor_delivery ());
    target->spot_serial_executor->replace_actor_queue (queued_key, queued_actor_queue);
    std::mutex queued_gate;
    std::condition_variable queued_changed;
    std::optional<runtime::serial_execution_queue_t::async_completion_t> release_predecessor;
    std::mutex cancelled_mutex;
    std::condition_variable cancelled_changed;
    std::optional<result_t<actor_join_reply_t>> cancelled;
    bool finalize_started = false;
    if (!queued_actor_queue->try_post_async ("deadline-predecessor", [&] (auto complete) {
            {
                std::lock_guard lock (queued_gate);
                release_predecessor.emplace (std::move (complete));
            }
            queued_changed.notify_all ();
        })) {
        return report_check_failure ();
    }
    // Releases the predecessor, waits for the finalize callback and drains before the locals
    // above are destroyed.
    scope_exit_t drain_queued ([&] {
        runtime::serial_execution_queue_t::async_completion_t release;
        {
            std::unique_lock lock (queued_gate);
            queued_changed.wait (lock, [&] { return release_predecessor.has_value (); });
            release = std::move (*release_predecessor);
        }
        if (release)
            release ([] {});
        if (finalize_started) {
            std::unique_lock lock (cancelled_mutex);
            cancelled_changed.wait (lock, [&] { return cancelled.has_value (); });
        }
        if (queued_actor_queue)
            queued_actor_queue->drain ();
    });
    {
        std::unique_lock lock (queued_gate);
        if (!queued_changed.wait_for (lock, std::chrono::seconds (1),
                                      [&] { return release_predecessor.has_value (); })) {
            queued_actor_queue->cancel_pending ();
            return report_check_failure ();
        }
    }
    const auto completion_calls_before_cancel = join_completion_calls.load ();
    finalize_started = true;
    owner.finalize_remote_actor_to_spot_async (
      queued_transfer_id, queued_actor, target->spot_id, provider, nullptr,
      std::chrono::steady_clock::now () + std::chrono::milliseconds (10),
      [&] (result_t<actor_join_reply_t> result) {
          {
              std::lock_guard lock (cancelled_mutex);
              cancelled.emplace (std::move (result));
          }
          cancelled_changed.notify_all ();
      });
    {
        std::unique_lock lock (cancelled_mutex);
        if (!cancelled_changed.wait_for (lock, std::chrono::seconds (1),
                                         [&] { return cancelled.has_value (); })) {
            return report_check_failure ();
        }
    }
    runtime::serial_execution_queue_t::async_completion_t finish_predecessor;
    {
        std::lock_guard lock (queued_gate);
        finish_predecessor = std::move (*release_predecessor);
    }
    finish_predecessor ([] {});
    queued_actor_queue->drain ();
    if (*cancelled || cancelled->error_kind () != framework_error_kind_t::deadline_exceeded
        || node->actor_transfer_coordinator->phase (queued_key)
             != std::make_optional (actor_move_phase_t::reconcile)
        || owner.completed_remote_actor_commit (queued_transfer_id, queued_actor, target->spot_id)
        || join_completion_calls.load () != completion_calls_before_cancel) {
        return report_check_failure ();
    }
    target->spot_serial_executor->erase_actor_queue (queued_key);
    queued_actor_queue.reset ();

    // Destroying the deadline owner must leave timer readiness draining usable.
    // A second timer proves the polling path remains available.
    std::mutex probe_mutex;
    std::condition_variable probe_changed;
    bool probe_fired = false;
    zlink::framework::detail::core_timer_drain_loop_t probe_timer (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ());
    probe_timer.start (std::chrono::milliseconds (1), 1, [&] (std::uint64_t) {
        {
            std::lock_guard lock (probe_mutex);
            probe_fired = true;
        }
        probe_changed.notify_all ();
    });
    {
        std::unique_lock lock (probe_mutex);
        if (!probe_changed.wait_for (lock, std::chrono::seconds (1), [&] { return probe_fired; })) {
            return report_check_failure ();
        }
    }
    probe_timer.close ();

    // The Spot predecessor fences the Actor commit and its lifecycle callback.
    // A deadline while that gate is held leaves no commit or callback to run.
    const auto lifecycle_actor = actor_ref_access_t::make (node_rid_t::from_string ("source-node"),
                                                           "player", "actor-c4", 7, {});
    const std::string lifecycle_transfer_id = "transfer-c4";
    const std::string lifecycle_key = "player:actor-c4";
    set_source_authority (lifecycle_actor, 41);
    const auto lifecycle_admitted =
      owner
        .admit_remote_actor_to_spot (
          lifecycle_transfer_id, lifecycle_actor, spot_id_t ("source-spot"), target->spot_id,
          zlink::message_t::from (std::string ("prepare")), 31, 37, 41, 1, 29)
        .result ();
    const auto lifecycle_prepared = owner.prepare_remote_actor_to_spot (
      lifecycle_transfer_id, lifecycle_actor, target->spot_id, zlink::message_t{},
      gateway.actor_context (lifecycle_actor), true);
    if (!lifecycle_admitted || !lifecycle_admitted.value ().accepted || !lifecycle_prepared) {
        return report_check_failure ();
    }
    std::mutex lifecycle_gate;
    std::condition_variable lifecycle_gate_changed;
    std::optional<runtime::serial_execution_queue_t::async_completion_t>
      release_lifecycle_predecessor;
    std::mutex lifecycle_cancel_mutex;
    std::condition_variable lifecycle_cancel_changed;
    std::optional<result_t<actor_join_reply_t>> lifecycle_cancelled;
    bool lifecycle_finalize_started = false;
    if (!target->serial_queue->try_post_async (
          "deadline-lifecycle-predecessor",
          [&] (auto complete) {
              {
                  std::lock_guard lock (lifecycle_gate);
                  release_lifecycle_predecessor.emplace (std::move (complete));
              }
              lifecycle_gate_changed.notify_all ();
          },
          runtime::serial_work_options_t{.lane = runtime::serial_work_lane_t::lifecycle,
                                         .holds_application_while_waiting = true})) {
        return report_check_failure ();
    }
    // Releases the predecessor, waits for the finalize callback and drains before the locals
    // above are destroyed.
    scope_exit_t drain_lifecycle ([&] {
        runtime::serial_execution_queue_t::async_completion_t release;
        {
            std::unique_lock lock (lifecycle_gate);
            lifecycle_gate_changed.wait (
              lock, [&] { return release_lifecycle_predecessor.has_value (); });
            release = std::move (*release_lifecycle_predecessor);
        }
        if (release)
            release ([] {});
        if (lifecycle_finalize_started) {
            std::unique_lock lock (lifecycle_cancel_mutex);
            lifecycle_cancel_changed.wait (lock, [&] { return lifecycle_cancelled.has_value (); });
        }
        target->serial_queue->drain ();
    });
    {
        std::unique_lock lock (lifecycle_gate);
        if (!lifecycle_gate_changed.wait_for (lock, std::chrono::seconds (1), [&] {
                return release_lifecycle_predecessor.has_value ();
            })) {
            return report_check_failure ();
        }
    }
    const auto joined_calls_before_lifecycle_cancel =
      actor_joined_calls.load (std::memory_order_acquire);
    lifecycle_finalize_started = true;
    owner.finalize_remote_actor_to_spot_async (
      lifecycle_transfer_id, lifecycle_actor, target->spot_id, provider, &gateway,
      std::chrono::steady_clock::now () + std::chrono::milliseconds (10),
      [&] (result_t<actor_join_reply_t> result) {
          {
              std::lock_guard lock (lifecycle_cancel_mutex);
              lifecycle_cancelled.emplace (std::move (result));
          }
          lifecycle_cancel_changed.notify_all ();
      });
    {
        std::unique_lock lock (lifecycle_cancel_mutex);
        if (!lifecycle_cancel_changed.wait_for (lock, std::chrono::seconds (1),
                                                [&] { return lifecycle_cancelled.has_value (); })) {
            return report_check_failure ();
        }
    }
    runtime::serial_execution_queue_t::async_completion_t finish_lifecycle_predecessor;
    {
        std::lock_guard lock (lifecycle_gate);
        finish_lifecycle_predecessor = std::move (*release_lifecycle_predecessor);
    }
    finish_lifecycle_predecessor ([] {});
    target->serial_queue->drain ();
    if (*lifecycle_cancelled
        || lifecycle_cancelled->error_kind () != framework_error_kind_t::deadline_exceeded
        || actor_joined_calls.load (std::memory_order_acquire)
             != joined_calls_before_lifecycle_cancel
        || node->actor_transfer_coordinator->phase (lifecycle_key)
             != std::make_optional (actor_move_phase_t::reconcile)
        || owner.completed_remote_actor_commit (lifecycle_transfer_id, lifecycle_actor,
                                                target->spot_id)) {
        return report_check_failure ();
    }

    // An active OnJoined callback keeps the committed Join behind the
    // completion barrier until the application resolves it.
    struct active_join_t
    {
        explicit active_join_t (int attempt) :
            transfer_id ("transfer-c4-active-" + std::to_string (attempt)),
            actor_id ("actor-c4-active-" + std::to_string (attempt)),
            actor (actor_ref_access_t::make (
              node_rid_t::from_string ("source-node"), "player", actor_id, 7, {}))
        {
        }

        const std::string transfer_id;
        const std::string actor_id;
        const actor_ref_t actor;
        std::mutex mutex;
        std::condition_variable changed;
        bool entered = false;
        bool deadline_handled = false;
        std::optional<result_t<actor_join_reply_t>> result;
    };
    constexpr auto active_join_wait_budget = std::chrono::seconds (60);
    auto active_lifecycle = std::make_shared<task_completion_source_t<void>> ();
    auto active_lifecycle_completion_calls = std::make_shared<std::atomic_int> (0);
    // A timer may still hold the executor of an ended Join, so each one lives until this
    // function returns.
    std::vector<std::shared_ptr<runtime::offload_executor_t>> deadline_executors;
    std::shared_ptr<active_join_t> active_join;
    // Completes the lifecycle callback, waits for the finalize callback and drains before the
    // locals above are destroyed.
    scope_exit_t drain_active_lifecycle ([&] {
        (void) active_lifecycle->complete (result_t<void>::success ());
        if (active_join) {
            std::unique_lock lock (active_join->mutex);
            if (!active_join->changed.wait_for (lock, active_join_wait_budget,
                                                [&] { return active_join->result.has_value (); }))
                std::cerr << "The active Join did not end\n";
        }
        target->serial_queue->drain ();
    });
    node->actor_factories.at ("player").on_join_completed =
      [active_lifecycle_completion_calls] (
        void *, actor_join_completion_outcome_t outcome, std::uint64_t operation_high,
        std::uint64_t operation_low, const actor_ref_t *, const std::optional<message_t> &,
        framework_error_kind_t, bool) -> task_t<void> {
        if (outcome != actor_join_completion_outcome_t::accepted || operation_high != 59
            || operation_low != 61) {
            throw std::runtime_error ("active lifecycle deadline completion lost its OperationId");
        }
        ++*active_lifecycle_completion_calls;
        co_return;
    };
    // A deadline that passes before the commit ends the Join without OnJoined. That is a correct
    // result but not the case under test, so another Join starts with a longer deadline.
    bool active_join_entered = false;
    for (int attempt = 0; attempt < 4 && !active_join_entered; ++attempt) {
        const auto join = std::make_shared<active_join_t> (attempt);
        const auto deadline_executor = std::make_shared<observed_executor_t> ([join] {
            {
                std::lock_guard lock (join->mutex);
                join->deadline_handled = true;
            }
            join->changed.notify_all ();
        });
        deadline_executors.push_back (deadline_executor);
        deadline_executors.push_back (
          node->lane
            .run ([&] {
                return std::exchange (
                  node->deadline_executor,
                  std::shared_ptr<runtime::offload_executor_t> (deadline_executor));
            })
            .get ());
        target->actor_admissions.at (std::type_index (typeid (int))).on_actor_joined =
          [active_lifecycle, join] (void *, void *) -> task_t<void> {
            {
                std::lock_guard lock (join->mutex);
                join->entered = true;
            }
            join->changed.notify_all ();
            co_await active_lifecycle->task ();
        };
        set_source_authority (join->actor, 67);
        const auto admitted =
          owner
            .admit_remote_actor_to_spot (
              join->transfer_id, join->actor, spot_id_t ("source-spot"), target->spot_id,
              zlink::message_t::from (std::string ("prepare")), 59, 61, 67, 1, 29)
            .result ();
        const auto prepared = owner.prepare_remote_actor_to_spot (
          join->transfer_id, join->actor, target->spot_id, zlink::message_t{},
          gateway.actor_context (join->actor), true);
        if (!admitted || !admitted.value ().accepted || !prepared)
            return report_check_failure ();
        active_join = join;
        const auto deadline =
          std::chrono::steady_clock::now () + std::chrono::milliseconds (500 << (2 * attempt));
        owner.finalize_remote_actor_to_spot_async (
          join->transfer_id, join->actor, target->spot_id, provider, &gateway, deadline,
          [join] (result_t<actor_join_reply_t> result) {
              {
                  std::lock_guard lock (join->mutex);
                  join->result.emplace (std::move (result));
              }
              join->changed.notify_all ();
          });
        {
            std::unique_lock lock (join->mutex);
            if (!join->changed.wait_until (lock, deadline + active_join_wait_budget, [&] {
                    return join->entered || join->result.has_value ();
                })) {
                std::cerr << "The Join neither entered OnJoined nor ended\n";
                return report_check_failure ();
            }
            active_join_entered = join->entered;
            if (!active_join_entered
                && (*join->result
                    || join->result->error_kind () != framework_error_kind_t::deadline_exceeded))
                return report_check_failure ();
        }
        if (!active_join_entered)
            target->serial_queue->drain ();
    }
    if (!active_join_entered) {
        std::cerr << "Every Join reached its deadline before the commit\n";
        return report_check_failure ();
    }
    {
        // The handled deadline does not end a Join whose OnJoined is still active.
        std::unique_lock lock (active_join->mutex);
        if (!active_join->changed.wait_for (lock, active_join_wait_budget,
                                            [&] { return active_join->deadline_handled; })) {
            std::cerr << "The Join deadline was not handled\n";
            return report_check_failure ();
        }
        if (active_join->result)
            return report_check_failure ();
    }
    const std::string active_lifecycle_key = "player:" + active_join->actor_id;
    if (active_lifecycle_completion_calls->load (std::memory_order_acquire) != 0
        || !node->actor_transfer_coordinator->blocks_dispatch (active_lifecycle_key))
        return report_check_failure ();
    active_lifecycle->complete (result_t<void>::success ());
    {
        std::unique_lock lock (active_join->mutex);
        if (!active_join->changed.wait_for (lock, active_join_wait_budget,
                                            [&] { return active_join->result.has_value (); })) {
            return report_check_failure ();
        }
    }
    if (!*active_join->result
        || active_lifecycle_completion_calls->load (std::memory_order_acquire) != 1
        || node->actor_transfer_coordinator->phase (active_lifecycle_key)
        || !owner.completed_remote_actor_commit (active_join->transfer_id, active_join->actor,
                                                 target->spot_id)) {
        return report_check_failure ();
    }

    // Host shutdown ends the registered source waiter once with ShuttingDown.
    // The application still owns the original source and the Actor retains Accepted.
    auto shutdown_lifecycle = std::make_shared<task_completion_source_t<void>> ();
    std::atomic_bool shutdown_lifecycle_entered{false};
    std::atomic_int shutdown_lifecycle_completion_calls{0};
    std::mutex shutdown_lifecycle_mutex;
    std::condition_variable shutdown_lifecycle_changed;
    std::optional<result_t<actor_join_reply_t>> shutdown_lifecycle_result;
    std::atomic_int shutdown_lifecycle_terminals{0};
    bool shutdown_lifecycle_finalize_started = false;
    // Completes the lifecycle callback, waits for the finalize callback and drains before the
    // locals above are destroyed.
    scope_exit_t drain_shutdown_lifecycle ([&] {
        (void) shutdown_lifecycle->complete (result_t<void>::success ());
        if (shutdown_lifecycle_finalize_started) {
            std::unique_lock lock (shutdown_lifecycle_mutex);
            shutdown_lifecycle_changed.wait (
              lock, [&] { return shutdown_lifecycle_result.has_value (); });
        }
        target->serial_queue->drain ();
    });
    node->actor_factories.at ("player").on_join_completed =
      [&shutdown_lifecycle_completion_calls] (
        void *, actor_join_completion_outcome_t outcome, std::uint64_t operation_high,
        std::uint64_t operation_low, const actor_ref_t *, const std::optional<message_t> &,
        framework_error_kind_t, bool) -> task_t<void> {
        if (outcome != actor_join_completion_outcome_t::accepted || operation_high != 71
            || operation_low != 73) {
            throw std::runtime_error (
              "committed Join shutdown completion lost Accepted or its OperationId");
        }
        ++shutdown_lifecycle_completion_calls;
        co_return;
    };
    target->actor_admissions.at (std::type_index (typeid (int))).on_actor_joined =
      [shutdown_lifecycle, &shutdown_lifecycle_entered] (void *, void *) -> task_t<void> {
        shutdown_lifecycle_entered.store (true, std::memory_order_release);
        co_await shutdown_lifecycle->task ();
    };
    const auto shutdown_lifecycle_actor = actor_ref_access_t::make (
      node_rid_t::from_string ("source-node"), "player", "actor-c4-shutdown", 7, {});
    const std::string shutdown_lifecycle_transfer_id = "transfer-c4-shutdown";
    const std::string shutdown_lifecycle_key = "player:actor-c4-shutdown";
    auto shutdown_errors =
      std::make_shared<test::telemetry_observations_t<message_dispatch_error_event_t>> ();
    dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      node->dispatch, [shutdown_errors, shutdown_lifecycle_transfer_id] (const auto &event) {
          if (event.packet_name == "JoinSpot"
              && event.correlation_id == shutdown_lifecycle_transfer_id)
              shutdown_errors->record (event);
      });
    set_source_authority (shutdown_lifecycle_actor, 79);
    const auto shutdown_lifecycle_admitted =
      owner
        .admit_remote_actor_to_spot (
          shutdown_lifecycle_transfer_id, shutdown_lifecycle_actor, spot_id_t ("source-spot"),
          target->spot_id, zlink::message_t::from (std::string ("prepare")), 71, 73, 79, 1, 29)
        .result ();
    const auto shutdown_lifecycle_prepared = owner.prepare_remote_actor_to_spot (
      shutdown_lifecycle_transfer_id, shutdown_lifecycle_actor, target->spot_id, zlink::message_t{},
      gateway.actor_context (shutdown_lifecycle_actor), true);
    if (!shutdown_lifecycle_admitted || !shutdown_lifecycle_admitted.value ().accepted
        || !shutdown_lifecycle_prepared) {
        return report_check_failure ();
    }
    auto shutdown_source_task = shutdown_lifecycle->task ();
    shutdown_lifecycle_finalize_started = true;
    owner.finalize_remote_actor_to_spot_async (
      shutdown_lifecycle_transfer_id, shutdown_lifecycle_actor, target->spot_id, provider, &gateway,
      std::chrono::steady_clock::now () + std::chrono::seconds (1),
      [&] (result_t<actor_join_reply_t> result) {
          {
              std::lock_guard lock (shutdown_lifecycle_mutex);
              ++shutdown_lifecycle_terminals;
              shutdown_lifecycle_result.emplace (std::move (result));
          }
          shutdown_lifecycle_changed.notify_all ();
      });
    const auto shutdown_lifecycle_start_deadline =
      std::chrono::steady_clock::now () + std::chrono::seconds (1);
    while (!shutdown_lifecycle_entered.load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < shutdown_lifecycle_start_deadline) {
        std::this_thread::yield ();
    }
    if (!shutdown_lifecycle_entered.load (std::memory_order_acquire))
        return report_check_failure ();
    target->serial_queue->cancel_pending ();
    {
        std::unique_lock lock (shutdown_lifecycle_mutex);
        if (!shutdown_lifecycle_changed.wait_for (lock, std::chrono::seconds (1), [&] {
                return shutdown_lifecycle_result.has_value ();
            })) {
            return report_check_failure ();
        }
    }
    if (shutdown_source_task.result_for (std::chrono::milliseconds (0))
        || shutdown_lifecycle_terminals.load () != 1
        || !shutdown_lifecycle->complete (result_t<void>::success ())
        || shutdown_lifecycle->complete (result_t<void>::success ())
        || !shutdown_source_task.result_for (std::chrono::milliseconds (0))
        || shutdown_lifecycle_terminals.load () != 1) {
        return report_check_failure ();
    }
    test::acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (1));
    const auto shutdown_reports = shutdown_errors->snapshot ();
    const auto shutdown_reported = std::ranges::count_if (shutdown_reports, [] (const auto &event) {
        if (event.action != dispatch_error_action_t::drop || !event.exception)
            return false;
        try {
            std::rethrow_exception (event.exception);
        }
        catch (const framework_exception_t &error) {
            return error.kind () == framework_error_kind_t::shutting_down;
        }
    });
    if (!*shutdown_lifecycle_result
        || shutdown_lifecycle_result->value ().result_code != actor_join_reply_t::accepted
        || shutdown_lifecycle_completion_calls.load (std::memory_order_acquire) != 1
        || shutdown_reports.size () != 1 || shutdown_reported != 1
        || node->actor_transfer_coordinator->phase (shutdown_lifecycle_key)
        || !owner.completed_remote_actor_commit (shutdown_lifecycle_transfer_id,
                                                 shutdown_lifecycle_actor, target->spot_id)) {
        std::cerr << "committed Join shutdown: accepted=" << bool (*shutdown_lifecycle_result)
                  << " completion=" << shutdown_lifecycle_completion_calls.load ()
                  << " reported=" << shutdown_reports.size ()
                  << " cause preserved=" << shutdown_reported << '\n';
        return false;
    }
    target->serial_queue->drain ();
    target->serial_queue = std::make_shared<runtime::serial_execution_queue_t> (
      *target->serial_executor, runtime::serial_execution_queue_options_t{},
      runtime::serial_execution_queue_t::error_handler_t{},
      runtime::serial_lane_policy_t::spot_wide ());

    const auto gateway_state = gateway.weak_state ().lock ();
    if (!gateway_state)
        return report_check_failure ();
    // The target keeps the Restore exception. The source consumes only the commit error reply.
    {
        auto restore_errors =
          std::make_shared<test::telemetry_observations_t<message_dispatch_error_event_t>> ();
        const std::string restore_id = "transfer-restore-error";
        dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          node->dispatch,
          [restore_errors, restore_id] (const message_dispatch_error_event_t &event) {
              if (event.packet_name == "Restore" && event.correlation_id == restore_id)
                  restore_errors->record (event);
          });
        const auto restore_actor = actor_ref_access_t::make (
          node_rid_t::from_string ("source-node"), "player", "actor-restore-error", 7, {});
        auto &registered = node->actor_factories.at ("player");
        const auto original = registered;
        registered.relocation.kind = detail::factory_relocation_kind_t::preserve_state;
        registered.restore = [] (void *, std::vector<std::byte>, std::stop_token) -> task_t<void> {
            throw std::runtime_error ("private restore diagnostic");
        };
        gateway_state->sync ([&] {
            gateway_state->actors_by_id.insert_or_assign (
              "actor-restore-error", detail::actor_record_t{.ref = restore_actor});
        });
        set_source_authority (restore_actor, 83);
        const auto accepted =
          owner
            .admit_remote_actor_to_spot (
              restore_id, restore_actor, spot_id_t ("source-spot"), target->spot_id,
              zlink::message_t::from (std::string ("prepare")), 73, 77, 83, 1, 29)
            .result ();
        if (!accepted || !accepted.value ().accepted)
            return report_check_failure ();
        const auto prepared =
          owner.prepare_remote_actor_to_spot (restore_id, restore_actor, target->spot_id,
                                              zlink::message_t::from (std::string ("state")),
                                              gateway.actor_context (restore_actor), true);
        registered = original;
        if (prepared || !prepared.error ())
            return report_check_failure ();
        const auto failed =
          detail::propagate_failure<zlink::message_t> (prepared, "remote actor commit failed");
        if (!failed.error ())
            return report_check_failure ();
        const auto response =
          channel_reply_writer_t{}.create_error_header ("actor-route", header, *failed.error ());
        if (response.error_code.value_or ("") != "internal_failure"
            || response.error_message.value_or ("") != "The request failed.")
            return report_check_failure ();
        test::acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (1));
        const auto reported = restore_errors->snapshot ();
        if (reported.size () != 1 || !reported.front ().exception
            || reported.front ().reason != dispatch_error_reason_t::handler_exception
            || reported.front ().error_message.value_or ("") != "private restore diagnostic")
            return report_check_failure ();
    }

    // A lifecycle callback failure is reported after the target has committed.
    // The source OperationId still observes exactly one Accepted completion.
    std::atomic_int failed_join_completion_calls{0};
    std::atomic_bool failed_join_completion_identity{false};
    std::atomic_bool failed_join_location_observed{false};
    const auto read_failed_registry_ref = [gateway_state] () -> std::optional<actor_ref_t> {
        return gateway_state->sync ([&] () -> std::optional<actor_ref_t> {
            const auto found = gateway_state->actors_by_id.find ("actor-c5");
            if (found == gateway_state->actors_by_id.end ())
                return std::nullopt;
            return found->second.ref;
        });
    };
    struct join_error_observation_t
    {
        std::atomic_int reports{0};
        std::atomic_bool identity{false};
    };
    auto failed_join_error = std::make_shared<join_error_observation_t> ();
    const std::string failed_transfer_id = "transfer-c5";
    const std::string failed_key = "player:actor-c5";
    const auto failed_target_actor =
      actor_ref_access_t::make (target->node_rid, "player", "actor-c5", 7, {});
    const auto is_failed_target_actor = [failed_target_actor] (const actor_ref_t &ref) {
        return ref.actor_id () == failed_target_actor.actor_id ()
               && ref.node_rid ().value () == failed_target_actor.node_rid ().value ()
               && ref.object_generation () == failed_target_actor.object_generation ()
               && actor_ref_access_t::actor_type (ref) == "player";
    };
    node->actor_factories.at ("player").on_join_completed =
      [&failed_join_completion_calls, &failed_join_completion_identity, is_failed_target_actor] (
        void *, actor_join_completion_outcome_t outcome, std::uint64_t operation_high,
        std::uint64_t operation_low, const actor_ref_t *actor, const std::optional<message_t> &,
        framework_error_kind_t, bool) -> task_t<void> {
        ++failed_join_completion_calls;
        failed_join_completion_identity.store (outcome == actor_join_completion_outcome_t::accepted
                                                 && operation_high == 43 && operation_low == 47
                                                 && actor && is_failed_target_actor (*actor),
                                               std::memory_order_release);
        co_return;
    };
    target->actor_admissions.at (std::type_index (typeid (int))).on_actor_joined =
      [node, &failed_join_location_observed, read_failed_registry_ref, is_failed_target_actor,
       failed_key, target_spot_id = target->spot_id] (void *, void *) -> task_t<void> {
        const auto location =
          node->lane
            .run ([&] {
                const auto found = node->actor_spot_ids.find (failed_key);
                return found != node->actor_spot_ids.end () && found->second == target_spot_id;
            })
            .get ();
        const auto registered_actor = read_failed_registry_ref ();
        failed_join_location_observed.store (location && registered_actor
                                               && is_failed_target_actor (*registered_actor),
                                             std::memory_order_release);
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "deterministic lifecycle failure");
        co_return;
    };
    const auto failed_actor = actor_ref_access_t::make (node_rid_t::from_string ("source-node"),
                                                        "player", "actor-c5", 7, {});
    gateway_state->sync ([&] {
        gateway_state->actors_by_id.insert_or_assign ("actor-c5",
                                                      detail::actor_record_t{.ref = failed_actor});
    });
    owner.on_actor_ref_updated (
      [&gateway] (const actor_ref_t &ref) { return gateway.update_actor_ref (ref); });
    dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      node->dispatch,
      [failed_join_error, failed_transfer_id] (const message_dispatch_error_event_t &event) {
          if (event.packet_name != "JoinSpot" || event.correlation_id != failed_transfer_id)
              return;
          ++failed_join_error->reports;
          if (event.action != dispatch_error_action_t::drop
              || event.reason != dispatch_error_reason_t::handler_exception || !event.exception)
              return;
          try {
              std::rethrow_exception (event.exception);
          }
          catch (const framework_exception_t &error) {
              failed_join_error->identity.store (
                error.kind () == framework_error_kind_t::internal_failure
                  && std::string_view (error.what ()) == "deterministic lifecycle failure",
                std::memory_order_release);
          }
      });
    set_source_authority (failed_actor, 53);
    const auto failed_admitted =
      owner
        .admit_remote_actor_to_spot (
          failed_transfer_id, failed_actor, spot_id_t ("source-spot"), target->spot_id,
          zlink::message_t::from (std::string ("prepare")), 43, 47, 53, 1, 29)
        .result ();
    const auto failed_prepared = owner.prepare_remote_actor_to_spot (
      failed_transfer_id, failed_actor, target->spot_id, zlink::message_t{},
      gateway.actor_context (failed_actor), true);
    if (!failed_admitted || !failed_admitted.value ().accepted || !failed_prepared) {
        return report_check_failure ();
    }
    authority->on_publish = {};
    const auto published =
      owner
        .commit_remote_actor_authority (
          failed_transfer_id, failed_actor, target->spot_id, 1, 53, "source-mesh",
          "actor-finalize-mesh", 1, location_owner_token_t{"target-owner", 23}, "actor-cutover-v1")
        .result ();
    if (!published || !published.value ())
        return report_check_failure ();

    std::mutex failed_mutex;
    std::condition_variable failed_changed;
    std::optional<result_t<actor_join_reply_t>> failed_result;
    owner.finalize_remote_actor_to_spot_async (
      failed_transfer_id, failed_actor, target->spot_id, provider, &gateway,
      std::chrono::steady_clock::now () + std::chrono::seconds (1),
      [&] (result_t<actor_join_reply_t> result) {
          {
              std::lock_guard lock (failed_mutex);
              failed_result.emplace (std::move (result));
          }
          failed_changed.notify_all ();
      });
    // Waits for the finalize callback and drains before the locals above are destroyed.
    scope_exit_t drain_failed ([&] {
        {
            std::unique_lock lock (failed_mutex);
            failed_changed.wait (lock, [&] { return failed_result.has_value (); });
        }
        target->serial_queue->drain ();
    });
    {
        std::unique_lock lock (failed_mutex);
        if (!failed_changed.wait_for (lock, std::chrono::seconds (1),
                                      [&] { return failed_result.has_value (); })) {
            return report_check_failure ();
        }
    }
    test::acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (1));
    const auto committed_location =
      node->lane
        .run ([&] {
            const auto found = node->actor_spot_ids.find (failed_key);
            return found != node->actor_spot_ids.end () && found->second == target->spot_id;
        })
        .get ();
    const auto committed_registry_ref = read_failed_registry_ref ();
    if (!*failed_result || failed_result->value ().result_code != actor_join_reply_t::accepted
        || !is_failed_target_actor (failed_result->value ().actor) || !committed_location
        || !committed_registry_ref || !is_failed_target_actor (*committed_registry_ref)
        || failed_join_completion_calls.load (std::memory_order_acquire) != 1
        || !failed_join_completion_identity.load (std::memory_order_acquire)
        || !failed_join_location_observed.load (std::memory_order_acquire)
        || failed_join_error->reports.load (std::memory_order_acquire) != 1
        || !failed_join_error->identity.load (std::memory_order_acquire)
        || node->actor_transfer_coordinator->phase (failed_key)
        || !owner.completed_remote_actor_commit (failed_transfer_id, failed_actor,
                                                 target->spot_id)) {
        std::cerr << "OnJoined exception: accepted=" << bool (*failed_result)
                  << " completion=" << failed_join_completion_calls.load ()
                  << " completion identity=" << failed_join_completion_identity.load ()
                  << " location observed=" << failed_join_location_observed.load ()
                  << " reported=" << failed_join_error->reports.load ()
                  << " cause preserved=" << failed_join_error->identity.load () << '\n';
        return false;
    }

    // Join observes the one-way submission after OnJoined within the existing deadline.
    for (const bool observe_deadline : {false, true}) {
        const std::uint64_t operation_high = observe_deadline ? 91 : 83;
        const std::string suffix = observe_deadline ? "-timeout" : "";
        std::atomic_int cutover_order{0};
        std::atomic_int target_joined_order{0};
        std::atomic_int source_leave_submit_order{0};
        std::atomic_int target_accepted_order{0};
        node->actor_factories.at ("player").on_join_completed =
          [&cutover_order, &target_accepted_order, operation_high] (
            void *, actor_join_completion_outcome_t outcome, std::uint64_t completed_operation_high,
            std::uint64_t operation_low, const actor_ref_t *, const std::optional<message_t> &,
            framework_error_kind_t, bool) -> task_t<void> {
            if (outcome != actor_join_completion_outcome_t::accepted
                || completed_operation_high != operation_high || operation_low != 89) {
                throw std::runtime_error ("source leave ordering lost the target OperationId");
            }
            target_accepted_order.store (++cutover_order, std::memory_order_release);
            co_return;
        };
        target->actor_admissions.at (std::type_index (typeid (int))).on_actor_joined =
          [&cutover_order, &target_joined_order] (void *, void *) -> task_t<void> {
            target_joined_order.store (++cutover_order, std::memory_order_release);
            co_return;
        };
        const auto leave_order_actor = actor_ref_access_t::make (
          node_rid_t::from_string ("source-node"), "player", "actor-c6" + suffix, 7, {});
        const std::string leave_order_transfer_id = "transfer-c6" + suffix;
        set_source_authority (leave_order_actor, 97);
        const auto leave_order_admitted =
          owner
            .admit_remote_actor_to_spot (leave_order_transfer_id, leave_order_actor,
                                         spot_id_t ("source-spot"), target->spot_id,
                                         zlink::message_t::from (std::string ("prepare")),
                                         operation_high, 89, 97, 1, 29)
            .result ();
        const auto leave_order_prepared = owner.prepare_remote_actor_to_spot (
          leave_order_transfer_id, leave_order_actor, target->spot_id, zlink::message_t{},
          gateway.actor_context (leave_order_actor), true);
        if (!leave_order_admitted || !leave_order_admitted.value ().accepted
            || !leave_order_prepared) {
            return report_check_failure ();
        }
        std::mutex leave_order_mutex;
        std::condition_variable leave_order_changed;
        std::optional<result_t<actor_join_reply_t>> leave_order_result;
        task_completion_source_t<void> leave_submit_started;
        task_completion_source_t<void> leave_submit_terminal;
        owner.finalize_remote_actor_to_spot_async (
          leave_order_transfer_id, leave_order_actor, target->spot_id, provider, &gateway,
          std::chrono::steady_clock::now ()
            + std::chrono::milliseconds (observe_deadline ? 500 : 1000),
          [&] (result_t<actor_join_reply_t> result) {
              {
                  std::lock_guard lock (leave_order_mutex);
                  leave_order_result.emplace (std::move (result));
              }
              leave_order_changed.notify_all ();
          },
          [&cutover_order, &source_leave_submit_order, &leave_submit_started,
           &leave_submit_terminal] {
              source_leave_submit_order.store (++cutover_order, std::memory_order_release);
              leave_submit_started.complete (result_t<void>::success ());
              return leave_submit_terminal.task ();
          });
        // Settles the source leave submission, waits for the finalize callback and drains before the
        // locals above are destroyed.
        scope_exit_t drain_leave_order ([&] {
            (void) leave_submit_terminal.complete (
              result_t<void>::failure (framework_error_kind_t::internal_failure,
                                       "deterministic source leave submit failure"));
            {
                std::unique_lock lock (leave_order_mutex);
                leave_order_changed.wait (lock, [&] { return leave_order_result.has_value (); });
            }
            target->serial_queue->drain ();
        });
        const auto submission_started =
          leave_submit_started.task ().result_for (std::chrono::seconds (1));
        if (!submission_started || !*submission_started
            || target_joined_order.load (std::memory_order_acquire) != 1
            || source_leave_submit_order.load (std::memory_order_acquire) != 2
            || target_accepted_order.load (std::memory_order_acquire) != 0) {
            return report_check_failure ();
        }
        {
            std::lock_guard lock (leave_order_mutex);
            if (leave_order_result)
                return report_check_failure ();
        }
        if (!observe_deadline)
            leave_submit_terminal.complete (
              result_t<void>::failure (framework_error_kind_t::internal_failure,
                                       "deterministic source leave submit failure"));
        {
            std::unique_lock lock (leave_order_mutex);
            if (!leave_order_changed.wait_for (lock, std::chrono::seconds (2),
                                               [&] { return leave_order_result.has_value (); })) {
                std::cerr
                  << "Actor Join did not settle at its deadline while ActorLeft was pending\n";
                return false;
            }
        }
        if (observe_deadline && leave_submit_terminal.task ().await_ready ())
            return false;
        if (!*leave_order_result || target_joined_order.load (std::memory_order_acquire) != 1
            || source_leave_submit_order.load (std::memory_order_acquire) != 2
            || target_accepted_order.load (std::memory_order_acquire) != 3) {
            return false;
        }
    }
    // The actual Actor FIFO owns an accepted Join's terminal. Unrelated
    // target Spot lifecycle and application work progress before it settles.
    const auto held_actor = actor_ref_access_t::make (node_rid_t::from_string ("source-node"),
                                                      "player", "actor-c7", 7, {});
    const std::string held_transfer_id = "transfer-c7";
    set_source_authority (held_actor, 101);
    const auto lifecycle_before =
      target->serial_queue->pending_count (runtime::serial_work_lane_t::lifecycle);
    const auto held_admitted =
      owner
        .admit_remote_actor_to_spot (
          held_transfer_id, held_actor, spot_id_t ("source-spot"), target->spot_id,
          zlink::message_t::from (std::string ("prepare")), 91, 93, 101, 1, 29, true, 1, 1)
        .result ();
    if (!held_admitted || !held_admitted.value ().accepted)
        return report_check_failure ();
    std::mutex held_gate;
    std::condition_variable held_changed;
    bool application_progressed = false;
    std::atomic_bool later_lifecycle_ran{false};
    target->serial_queue->post (
      "later-lifecycle-after-accepted-join",
      [&] {
          std::lock_guard lock (held_gate);
          later_lifecycle_ran.store (true);
          held_changed.notify_all ();
      },
      runtime::serial_work_options_t{runtime::serial_work_lane_t::lifecycle});
    target->serial_queue->post ("application-during-join-placement", [&] {
        std::lock_guard lock (held_gate);
        application_progressed = true;
        held_changed.notify_all ();
    });
    bool progressed_before_cancel = false;
    {
        std::unique_lock lock (held_gate);
        progressed_before_cancel = held_changed.wait_for (lock, std::chrono::seconds (1), [&] {
            return application_progressed && later_lifecycle_ran.load ();
        });
    }
    node->actor_transfer_coordinator->fail_commit (held_transfer_id, false);
    target->serial_queue->drain ();
    if (!progressed_before_cancel || !application_progressed || !later_lifecycle_ran.load ()
        || target->serial_queue->pending_count (runtime::serial_work_lane_t::lifecycle)
             != lifecycle_before)
        return report_check_failure ();

    target->serial_queue->close ();
    target->serial_queue->drain ();
    target->serial_executor->drain ();
    const auto passed = true;
    zlink::framework::detail::spot_node_runtime_t (node).release_native_handles ();
    return passed;
}
bool verify_actor_join_finalize_replies_after_target_activation ()
{
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    for (auto submission : {route_submission_t::sent, route_submission_t::refused,
                            route_submission_t::throws, route_submission_t::pending})
        if (!verify_actor_join_publication (submission))
            return false;
#endif
    return verify_actor_join_publication (route_submission_t::unbound);
}
}
