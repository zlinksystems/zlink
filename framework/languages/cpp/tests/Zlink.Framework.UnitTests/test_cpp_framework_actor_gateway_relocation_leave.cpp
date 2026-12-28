/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_gateway_cases.hpp"
#include "../support/actor_gateway_fixture.hpp"
#include "../support/actor_gateway_task_result.hpp"
#include "../support/actor_transfer_coordinator_test_access.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/scope_exit.hpp"
#include "../support/telemetry_observation.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/spots/spot_route_internal_dispatcher.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include <zlink/framework/contracts/dispatch/task.hpp>
#include <zlink/framework/contracts/streams/stream.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <typeindex>
#include <utility>
#include <vector>

namespace zlink::framework::test::actor_gateway
{
namespace
{
bool is_interrupted_source_cleanup (std::exception_ptr error)
{
    if (!error)
        return false;
    try {
        std::rethrow_exception (error);
    }
    catch (const std::runtime_error &failure) {
        return std::string (failure.what ()) == "interrupted source cleanup";
    }
    catch (...) {
        return false;
    }
}
} // namespace
int source_cleanup_releases_actor_with_leave_still_pending ()
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    namespace runtime = zlink::framework::runtime;

    auto node = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::spot_node_builder_state_t> ("actor-a");
    node->message_follow_duration = std::chrono::milliseconds (0);
    const auto unmatched = std::make_shared<std::atomic_int> (0);
    dispatch_options_access_t::set_observer_for_tests (
      node->dispatch, [unmatched] (const message_flow_event_t &event) {
          if (event.result == message_flow_result_t::failed
              && event.detail_result == "source_leave_unmatched")
              ++*unmatched;
      });
    const auto actor = test_actor_ref ("actor-a", "player", "leave-race-actor", 1);
    const auto key = std::string ("player:leave-race-actor");
    const auto target_id = spot_id_t ("target-spot");
    const auto target = test_actor_ref ("actor-b", "player", "leave-race-actor", 1);
    const auto source_fence = runtime::protocol::actor_route_fence_t{
      "leave-race-actor", 1, zlink::routing_id_t::from ("actor-a").to_bytes (), 1, 1, 1};
    const auto target_rid = zlink::routing_id_t::from ("actor-b").to_bytes ();
    auto instance = std::make_shared<int> (7);
    node->actor_instances.emplace (key, instance);
    node->actor_authority_fences.emplace (key, source_fence);
    detail::record_actor_route_unlocked (
      *node, key, {node_rid_t::from_string ("actor-a"), spot_id_t ("old-source-spot"), {}}, 1);

    spot_node_runtime_t spots (node);
    const auto settled = finite_task_result (spots.complete_remote_actor_transfer (
      actor, target, {node_rid_t::from_string ("actor-b"), target_id, {}}, source_fence,
      {target_rid, 1, "owner-b", 1}, 2, "transfer-leave-race"));
    if (!settled || !*settled || node->actor_instances.contains (key))
        return 1;
    if (node->actor_authority_fences.contains (key) || node->actor_spot_ids.at (key) != target_id
        || node->actor_routes.at (key).node_rid.value () != target.node_rid ().value ())
        return 4;
    if (node->pending_remote_source_cleanups.size () != 1
        || node->pending_remote_source_cleanups.front ().source_instance != instance
        || node->pending_remote_source_cleanups.front ().close_completion)
        return 2;
    auto close = std::make_shared<lane_completion_waiter_t> ();
    node->pending_remote_source_cleanups.front ().close_completion = close;
    const auto deadline = node->pending_remote_source_cleanups.front ().leave_deadline;
    spots.cleanup_expired_actor_admissions_at (deadline + std::chrono::milliseconds (1));
    if (node->pending_remote_source_cleanups.size () != 1
        || node->pending_remote_source_cleanups.front ().close_completion != close
        || node->pending_remote_source_cleanups.front ().source_instance != instance
        || spots.next_management_activity_async ().result ().value ())
        return 7;
    close->complete ();
    spots.cleanup_expired_actor_admissions_at (deadline);
    if (!node->pending_remote_source_cleanups.empty () || instance.use_count () != 1)
        return 3;
    if (node->actor_spot_ids.contains (key) || node->actor_routes.contains (key))
        return 5;
    spots.receive_actor_left ({"leave-race-actor", 1, "old-source-spot", 1, 2}, target_rid, 1)
      .result ()
      .value ();
    acknowledge_delivery ();
    return unmatched->load () == 1 ? 0 : 6;
}

int malformed_actor_left_does_not_abort_its_infrastructure_batch ()
{
    using namespace zlink::framework;
    namespace host = runtime::host;
    namespace mesh = runtime::mesh;
    namespace protocol = runtime::protocol;
    const auto rid = zlink::routing_id_t::from ("actor-left-batch").to_bytes ();
    auto options = runtime_failure_options (mesh::raw_mesh_node_options_t{
      mesh::service_node_descriptor_t{"actor-left-mesh",
                                      rid,
                                      1,
                                      1,
                                      "tcp://127.0.0.1:0",
                                      {},
                                      mesh::service_node_state_t::preparing}});
    auto receiver =
      std::make_shared<host::public_host_runtime_t> (host::host_options_t{std::move (options)});
    const protocol::actor_left_command_t leave{"actor", 7, "previous-spot", 11, 3};
    std::size_t accepted = 0;
    receiver->configure_actor_left ([&] (protocol::actor_left_command_t command,
                                         std::vector<std::uint8_t> sender,
                                         std::uint64_t sender_generation) -> task_t<void> {
        if (command.actor_id == leave.actor_id && command.previous_spot_id == leave.previous_spot_id
            && sender == rid && sender_generation == 1)
            ++accepted;
        co_return;
    });
    receiver->start ();
    scope_exit_t stop ([&] { receiver->close (); });
    auto frame = protocol::encode_actor_left (leave);
    auto truncated = frame;
    truncated.pop_back ();
    auto &transport = receiver->transport ();
    const auto domain = mesh::service_mailbox_domain_t::infrastructure;
    if (transport.send_actor_left (rid, truncated).result ().value ()
        || transport.mailbox ().pending_messages (domain) != 0)
        return 1;
    // Inject one malformed original into the same infrastructure owner queue
    // so both records are claimed in a single batch to exercise batch isolation.
    if (!transport.mailbox ().try_enqueue (mesh::service_mailbox_record_t::from_parts (
          mesh::raw_mesh_node_owner_t::owner_key (rid), domain,
          {zlink::message_t::from (truncated)}, rid, std::nullopt, 1))
        || !transport.send_actor_left (rid, std::move (frame)).result ().value ())
        return 1;
    if (transport.mailbox ().pending_messages (domain) != 2)
        return 2;
    bool application_dispatched = false;
    const auto dispatched = receiver
                              ->dispatch_ready ([&] (const auto &, const auto &, auto, auto) {
                                  application_dispatched = true;
                              })
                              .result ()
                              .value ();
    if (dispatched != 2 || accepted != 1 || application_dispatched)
        return 3;
    return transport.mailbox ().pending_messages (domain) == 0
               && transport.mailbox ().pending_bytes (domain) == 0
             ? 0
             : 4;
}

int failed_source_retirement_does_not_publish_a_successful_restore_barrier ()
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    namespace runtime = zlink::framework::runtime;

    auto node = runtime_failure_fixture<spot_node_builder_state_t> ("actor-a");
    const auto actor = test_actor_ref ("actor-a", "player", "failed-retire", 1);
    const auto target = test_actor_ref ("actor-b", "player", "failed-retire", 1);
    const std::string key = "player:failed-retire";
    const std::string transfer = "failed-retire-transfer";
    const auto target_rid = zlink::routing_id_t::from ("actor-b").to_bytes ();
    const auto source_fence = runtime::protocol::actor_route_fence_t{
      "failed-retire", 1, zlink::routing_id_t::from ("actor-a").to_bytes (), 1, 1, 1};
    auto source_spot = std::make_shared<spot_context_state_t> ();
    source_spot->spot_id = spot_id_t ("source-spot");
    source_spot->object_generation = 5;
    source_spot->actor_count = 1;
    node->spot_contexts_by_id.emplace (source_spot->spot_id,
                                       spot_context_access_t::create (source_spot));
    detail::record_actor_route_unlocked (*node, key, {actor.node_rid (), source_spot->spot_id, {}},
                                         1);
    node->actor_instances.emplace (key, std::make_shared<int> (7));
    node->actor_authority_fences.emplace (key, source_fence);
    auto &moves = *node->actor_transfer_coordinator;
    if (!moves.try_begin_source_remote (key, transfer))
        return 1;
    auto returning = moves.wait_for_source_completion (key, {});
    moves.set_activity_handler ([] { throw std::runtime_error ("Message Follow setup failed"); });
    spot_node_runtime_t spots (node);
    const auto cleanup = finite_task_result (spots.complete_remote_actor_transfer (
      actor, target, {target.node_rid (), spot_id_t ("target-spot"), {}}, source_fence,
      {target_rid, 2, "owner-b", 1}, 2, transfer));
    if (!cleanup)
        return 2;
    const auto restore = finite_task_result (std::move (returning));
    if (!restore)
        return 3;
    if (node->actor_instances.contains (key) || node->actor_authority_fences.contains (key))
        return 4;
    if (!*cleanup || !*restore)
        return 5;
    if (source_spot->actor_count != 0)
        return 6;
    if (node->pending_remote_source_cleanups.size () != 1
        || node->pending_remote_source_cleanups.front ().source_spot_generation != 5)
        return 7;
    return 0;
}

int interrupted_source_cleanup_unblocks_return_restore (bool diagnostic_throws,
                                                        bool backlog_submission_throws)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    namespace runtime = zlink::framework::runtime;

    auto node =
      zlink::framework::test::runtime_failure_fixture<spot_node_builder_state_t> ("actor-a");
    const auto actor = test_actor_ref ("actor-a", "player", "interrupted-source", 1);
    const auto target = test_actor_ref ("actor-b", "player", "interrupted-source", 1);
    const std::string key = "player:interrupted-source";
    const std::string transfer_id = "interrupted-source-transfer";
    const auto source_rid = zlink::routing_id_t::from ("actor-a").to_bytes ();
    const auto target_rid = zlink::routing_id_t::from ("actor-b").to_bytes ();
    const auto fence =
      runtime::protocol::actor_route_fence_t{"interrupted-source", 1, source_rid, 1, 1, 1};
    node->actor_instances.emplace (key, std::make_shared<int> (7));
    node->actor_authority_fences.emplace (key, fence);
    detail::record_actor_route_unlocked (*node, key,
                                         {actor.node_rid (), spot_id_t ("old-source-spot"), {}}, 1);

    auto &moves = *node->actor_transfer_coordinator;
    if (!moves.try_begin_source_remote (key, transfer_id)
        || moves.try_reserve_source (key, "return-admission"))
        return 1;
    const auto close = moves.source_cleanup_completion (key, transfer_id);
    spot_node_runtime_t spots (node);
    std::shared_ptr<task_completion_source_t<void>> failed_submission;
    if (backlog_submission_throws) {
        failed_submission = std::make_shared<task_completion_source_t<void>> ();
        spots.on_actor_handoff_terminal (
          [failed_submission] (const zlink::routing_id_t &, const zlink::routing_id_t &,
                               const runtime::protocol::wire_operation_id_t &, std::uint64_t,
                               const runtime::protocol::actor_route_fence_t &,
                               const result_t<zlink::message_t> &failure) -> task_t<bool> {
              if (!failure && failure.error_kind () == framework_error_kind_t::unavailable)
                  failed_submission->complete (result_t<void>::success ());
              throw std::runtime_error ("backlog terminal submission failed");
          });
        const auto caller = zlink::routing_id_t::from ("remote-caller").to_hex ();
        handoff_packet_t packet{.packet_name = "PendingRequest",
                                .metadata = {{std::string (actor_handoff_source_node_key), caller},
                                             {std::string (actor_handoff_parking_node_key), caller},
                                             {std::string (actor_handoff_operation_high_key), "1"},
                                             {std::string (actor_handoff_operation_low_key), "2"},
                                             {std::string (actor_handoff_reply_route_key), "3"}},
                                .is_request = true};
        packet.identity = read_handoff_identity (packet.metadata);
        if (moves.try_append_backlog (key, std::move (packet)) != handoff_append_result_t::appended)
            return 11;
    }
    bool interrupted = false;
    bool retired_at_diagnostic = false;
    std::vector<std::exception_ptr> failures;
    node->runtime_failures ()->bind_runtime_reporter ([&] (std::exception_ptr failure) {
        retired_at_diagnostic = node->lane.run_sync ([&] {
            return !node->actor_instances.contains (key)
                   && !node->actor_authority_fences.contains (key);
        });
        failures.push_back (std::move (failure));
        if (diagnostic_throws)
            throw std::runtime_error ("source cleanup diagnostic sink failed");
    });
    const auto interruption =
      std::make_exception_ptr (std::runtime_error ("interrupted source cleanup"));
    moves.set_activity_handler ([&] {
        if (!std::exchange (interrupted, true))
            std::rethrow_exception (interruption);
    });
    const auto terminal = finite_task_result (spots.complete_remote_actor_transfer (
      actor, target, {target.node_rid (), spot_id_t ("target-spot"), {}}, fence,
      {target_rid, 2, "owner-b", 1}, std::nullopt, transfer_id));
    if (!terminal || !interrupted)
        return 2;
    if (failed_submission) {
        const auto submitted = finite_task_result (failed_submission->task ());
        if (!submitted || !*submitted)
            return 12;
    }

    const auto pending_close = [node] {
        return node->lane.run_task ([node] {
            return node->pending_remote_source_cleanups.empty ()
                     ? std::shared_ptr<lane_completion_waiter_t>{}
                     : node->pending_remote_source_cleanups.front ().close_completion;
        });
    };
    const auto ready = finite_task_result (moves.wait_for_source_completion (key, pending_close));
    if (!ready || !*ready)
        return 3;
    if (!retired_at_diagnostic)
        return 8;
    if (failures.size () != 1 || !is_interrupted_source_cleanup (failures.front ()))
        return 7;
    if (diagnostic_throws) {
        try {
            node->runtime_failures ()->rethrow_if_failed ();
            return 9;
        }
        catch (...) {
            if (!is_interrupted_source_cleanup (std::current_exception ()))
                return 10;
        }
    }
    if (!close || !finite_task_result (close->task ()) || node->actor_instances.contains (key)
        || node->actor_authority_fences.contains (key) || node->actor_spot_ids.contains (key)
        || node->actor_routes.contains (key))
        return 4;
    if (!moves.try_reserve_source (key, "return-admission")
        || moves.try_reserve_source (key, "second-return-admission"))
        return 5;
    moves.cancel_move (key, "return-admission");
    const auto deadline = node->pending_remote_source_cleanups.front ().leave_deadline;
    spots.cleanup_expired_actor_admissions_at (deadline);
    return node->pending_remote_source_cleanups.empty () ? 0 : 6;
}

int source_cleanup_handles_lane_closure (bool close_transfer_lane)
{
    using namespace zlink::framework::detail;
    namespace runtime = zlink::framework::runtime;

    auto node = runtime_failure_fixture<spot_node_builder_state_t> ("actor-a");
    const auto actor = test_actor_ref ("actor-a", "player", "closing-source", 1);
    const auto target = test_actor_ref ("actor-b", "player", "closing-source", 1);
    const std::string key = "player:closing-source";
    const std::string transfer = "closing-source-transfer";
    const auto source_rid = zlink::routing_id_t::from ("actor-a").to_bytes ();
    const auto target_rid = zlink::routing_id_t::from ("actor-b").to_bytes ();
    const runtime::protocol::actor_route_fence_t fence{"closing-source", 1, source_rid, 1, 1, 1};
    node->actor_instances.emplace (key, std::make_shared<int> (7));
    node->actor_authority_fences.emplace (key, fence);

    auto &moves = *node->actor_transfer_coordinator;
    if (!moves.try_begin_source_remote (key, transfer)
        || moves.try_append_backlog (key, {.packet_name = "PendingSend"})
             != handoff_append_result_t::appended)
        return 1;
    const auto close = moves.source_cleanup_completion (key, transfer);
    if (!close)
        return 2;
    auto &lane =
      close_transfer_lane ? actor_transfer_coordinator_test_access_t::lane (moves) : node->lane;
    spot_node_runtime_t spots (node);
    spots.on_actor_message_follow (
      [&lane] (const actor_ref_t &, const runtime::messaging::envelope_header_t &,
               const zlink::message_t &, std::chrono::milliseconds, const zlink::routing_id_t &,
               const runtime::protocol::actor_route_fence_t &, std::uint8_t,
               const runtime::protocol::wire_operation_id_t &,
               std::uint64_t) -> task_t<std::optional<zlink::message_t>> {
          lane.close ();
          co_return std::nullopt;
      });
    std::vector<std::string> diagnostics;
    node->runtime_failures ()->bind_runtime_reporter ([&diagnostics] (std::exception_ptr error) {
        try {
            std::rethrow_exception (error);
        }
        catch (const std::exception &failure) {
            diagnostics.emplace_back (failure.what ());
        }
    });
    const auto terminal = finite_task_result (spots.complete_remote_actor_transfer (
      actor, target, {target.node_rid (), spot_id_t ("target-spot"), {}}, fence,
      {target_rid, 2, "owner-b", 1}, 2, transfer));
    const auto closed = finite_task_result (close->task ());
    if (!terminal || !closed || !lane.closed ())
        return 3;
    if (close_transfer_lane) {
        const auto retired =
          node->lane.run ([&] { return !node->actor_instances.contains (key); }).get ();
        return *terminal && *closed && retired
                   && diagnostics
                        == std::vector<std::string>{"state lane is closed; state lane is closed"}
                 ? 0
                 : 4;
    }
    return !*terminal && !*closed && closed->error_kind () == framework_error_kind_t::unavailable
               && node->actor_instances.contains (key)
             ? 0
             : 5;
}

int cancelled_source_transfer_sweeps_early_actor_left ()
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;

    auto node =
      zlink::framework::test::runtime_failure_fixture<spot_node_builder_state_t> ("actor-a");
    const std::string key = "player:early-actor";
    const std::string transfer = "early-transfer";
    const auto spot = spot_id_t ("source-spot");
    node->actor_types_by_id.emplace ("early-actor", "player");
    node->actor_spot_ids.emplace (key, spot);
    if (!node->actor_transfer_coordinator->try_begin_source_remote (key, transfer, 1))
        return 1;
    spot_node_runtime_t spots (node);
    const auto deliver = [&] (const char *sender, std::uint64_t generation,
                              const char *previous_spot = "source-spot") {
        spots
          .receive_actor_left ({"early-actor", 1, previous_spot, 1, 2},
                               zlink::routing_id_t::from (sender).to_bytes (), generation)
          .result ()
          .value ();
    };
    deliver ("different-peer", 1);
    deliver ("actor-b", 1);
    deliver ("actor-b", 1);
    if (node->pending_remote_actor_leaves.size () != 2)
        return 2;
    deliver ("actor-b", 1, "other-source-spot");
    if (node->pending_remote_actor_leaves.size () != 2)
        return 6;
    deliver ("actor-b", 2);
    if (node->pending_remote_actor_leaves.size () != 3)
        return 4;
    for (int duplicate = 0; duplicate != 4; ++duplicate) {
        deliver ("different-peer", 1);
        deliver ("actor-b", 1);
        deliver ("actor-b", 2);
    }
    if (node->pending_remote_actor_leaves.size () != 3)
        return 5;
    node->actor_transfer_coordinator->cancel_move (key);
    if (spots.cleanup_expired_actor_admissions_at (std::chrono::steady_clock::now ()) != 3
        || !node->pending_remote_actor_leaves.empty ())
        return 3;
    return 0;
}

int sweep_preserves_pending_leave_added_after_snapshot ()
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    namespace runtime = zlink::framework::runtime;

    auto node = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::spot_node_builder_state_t> ("actor-a");
    const auto actor = test_actor_ref ("actor-a", "player", "sweep-race-actor", 7);
    const auto pending = [&] (std::string transfer_id) {
        return spot_node_builder_state_t::pending_remote_actor_leave_t{
          .transfer_id = std::move (transfer_id),
          .source_actor = actor,
          .source_spot_id = spot_id_t ("source-spot"),
          .target_spot_id = spot_id_t ("target-spot"),
          .target_fence = runtime::protocol::actor_route_fence_t{}};
    };
    node->pending_remote_actor_leaves.push_back (pending ("old-transfer"));
    spot_node_runtime_t spots (node);
    const auto removed =
      spots.cleanup_expired_actor_admissions_at (std::chrono::steady_clock::now (), [&] {
          if (!node->lane.try_post ([node, &pending] {
                  node->pending_remote_actor_leaves.push_back (pending ("new-transfer"));
              }))
              throw std::runtime_error ("node lane closed before pending leave insertion");
      });
    const auto remaining = node->lane
                             .run ([&] {
                                 std::vector<std::string> transfers;
                                 for (const auto &leave : node->pending_remote_actor_leaves)
                                     transfers.push_back (leave.transfer_id);
                                 return transfers;
                             })
                             .get ();
    return removed == 1 && remaining == std::vector<std::string>{"new-transfer"} ? 0 : 1;
}

int leave_notification_travels_node_level_and_reaches_source_entry_spot_once ()
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    namespace runtime = zlink::framework::runtime;
    namespace stateful = zlink::framework::runtime::stateful;

    // The source Entry Spot uses the node-level command 29 route. The wire fixture
    // connects the target sender to the source receiver and checks that delivery
    // invokes the previous Entry Spot callback exactly once.
    serializer_registry_t serializers;

    // SOURCE node ("actor-a"): the Entry Spot the Actor left from.
    auto source_node = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::spot_node_builder_state_t> ("actor-a");
    source_node->worker_executor =
      std::make_shared<runtime::offload_executor_t> (1, "leave-notify-source");
    source_node->channel_runtime =
      zlink::framework::test::runtime_failure_fixture<channel_runtime_state_t> ();
    source_node->channel_runtime->serializers = &serializers;

    auto entry_spot = std::make_shared<spot_context_state_t> ();
    entry_spot->node = source_node;
    entry_spot->node_rid = node_rid_t::from_string ("actor-a");
    entry_spot->spot_id = spot_id_t ("actor-a-entry");
    entry_spot->spot_name = "entry";
    entry_spot->spot_instance = std::make_shared<int> (1);
    entry_spot->channel_runtime =
      zlink::framework::test::runtime_failure_fixture<channel_runtime_state_t> ();
    entry_spot->channel_runtime->serializers = &serializers;
    entry_spot->serial_executor = source_node->worker_executor;
    entry_spot->serial_queue = std::make_shared<runtime::serial_execution_queue_t> (
      *entry_spot->serial_executor, runtime::serial_execution_queue_options_t{},
      runtime::serial_execution_queue_t::error_handler_t{},
      runtime::serial_lane_policy_t::spot_wide ());
    // spot_handle_t::status() only reads the object_ref_t it was
    // constructed with, never the host, so a null host is a faithful stand
    // -in here for the lifecycle_generation() check
    // submit_remote_actor_leave makes.
    const auto native_entry_spot = std::make_shared<runtime::host::spot_t> (
      nullptr, stateful::object_ref_t{stateful::object_kind_t::user_spot, "actor-a-entry", 7, 0,
                                      "mesh", "actor-a"});
    entry_spot->native_spot = native_entry_spot;
    source_node->spot_contexts_by_id.emplace (entry_spot->spot_id,
                                              spot_context_access_t::create (entry_spot));

    std::atomic_int leave_calls{0};
    const auto release_leave = std::make_shared<task_completion_source_t<void>> ();
    scope_exit_t finish_leave ([&] { release_leave->complete (result_t<void>::success ()); });
    spot_actor_admission_callbacks_t admission_callbacks;
    admission_callbacks.on_leave_actor = [&leave_calls, release_leave] (void *,
                                                                        void *) -> task_t<void> {
        leave_calls.fetch_add (1, std::memory_order_release);
        co_await release_leave->task ();
    };
    entry_spot->actor_admissions.emplace (std::type_index (typeid (int)),
                                          std::move (admission_callbacks));

    spot_node_builder_state_t::actor_factory_registration_t factory;
    factory.actor_type = std::type_index (typeid (int));
    factory.create_instance = [] (std::string) { return std::make_shared<int> (1); };
    factory.configure_instance = [] (void *, const actor_ref_t &, void *) {};
    source_node->actor_factories.emplace ("player", std::move (factory));

    const auto actor = test_actor_ref ("actor-a", "player", "leave-notify-actor", 7);
    const auto key = std::string ("player:leave-notify-actor");
    source_node->actor_instances.emplace (key, std::make_shared<int> (1));
    source_node->actor_spot_ids.emplace (key, entry_spot->spot_id);
    source_node->actor_generations.emplace (key, 7);

    // Authority store: the committed relocation record
    // submit_remote_actor_leave validates the OnLeave command against.
    class fixed_authority_store_t final : public stateful::authority_relocation_port_t
    {
      public:
        zlink::framework::task_t<
          zlink::framework::runtime::stateful::source_relocation_settlement_t>
        settle_source_relocation (
          const zlink::framework::runtime::stateful::relocation_authority_fence_t &fence,
          const std::vector<zlink::framework::runtime::stateful::object_ref_t> &participants,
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

        std::optional<stateful::authority_relocation_reference_t> record;

        stateful::authority_publish_result_t publish (
          const stateful::object_ref_t &,
          const stateful::object_ref_t &,
          location_owner_token_t,
          object_creation_target_t,
          std::string,
          std::uint32_t,
          stateful::inventory_digest_t,
          std::string = {},
          zlink::framework::runtime::protocol::relocation_id_t = {},
          location_owner_token_t = {},
          const zlink::framework::runtime::protocol::relocation_prepare_t * = nullptr,
          const std::optional<zlink::framework::runtime::stateful::actor_relocation_spot_t> & = {},
          std::vector<std::byte> = {},
          std::span<const zlink::framework::store_put_t> = {}) override
        {
            return {};
        }
        std::optional<stateful::authority_relocation_reference_t>
        read (stateful::object_kind_t, const std::string &) override
        {
            return record;
        }
    };
    auto authority = std::make_shared<fixed_authority_store_t> ();
    authority->record = stateful::authority_relocation_reference_t{
      .source = stateful::object_ref_t{stateful::object_kind_t::actor, "leave-notify-actor", 7, 0,
                                       "", "actor-a"},
      .target = stateful::object_ref_t{stateful::object_kind_t::actor, "leave-notify-actor", 7, 5,
                                       "", "actor-b"},
      .relocation_reference = "transfer-leave-notify",
      .checksum_crc32c = 0,
      .inventory_digest = {},
      .target_owner = location_owner_token_t{"owner-b", 9},
      .application_payload = {}};
    source_node->relocation_authority = authority;

    // The Store-committed attempt retains its membership callback separately.
    const auto source_fence = runtime::protocol::actor_route_fence_t{
      "leave-notify-actor", 7, zlink::routing_id_t::from ("actor-a").to_bytes (), 1, 4, 1};
    const auto target_fence = runtime::protocol::actor_route_fence_t{
      "leave-notify-actor", 7, zlink::routing_id_t::from ("actor-b").to_bytes (), 1, 5, 9};
    const auto notice_expiry = std::chrono::steady_clock::now () + std::chrono::seconds (30);
    source_node->pending_remote_source_cleanups.push_back (
      spot_node_builder_state_t::pending_remote_source_cleanup_t{
        .source_actor = actor,
        .source_fence = source_fence,
        .transfer_id = "transfer-leave-notify",
        .source_spot_id = spot_id_t ("actor-a-entry"),
        .source_spot_generation = 7,
        .target_spot_id = spot_id_t ("spot-b-target"),
        .target_identity = {target_fence.target_node_routing_id,
                            target_fence.target_node_generation,
                            {},
                            target_fence.owner_lease_generation},
        .not_before = std::chrono::steady_clock::now (),
        .leave_submitted = false,
        .leave_completed = false,
        .leave_deadline = notice_expiry,
        .source_instance = source_node->actor_instances.at (key),
        .source_context = entry_spot});
    source_node->actor_transfer_coordinator->activate_message_follow (
      key, source_fence, test_actor_ref ("actor-b", "player", "leave-notify-actor", 7),
      spot_route_t{node_rid_t::from_string ("actor-b"), spot_id_t ("spot-b-target"), "game"},
      target_fence, notice_expiry, "transfer-leave-notify");

    // TARGET node ("actor-b"): only needs enough to hold the
    // on_actor_leave_notification sender under test.
    auto target_node = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::spot_node_builder_state_t> ("actor-b");

    spot_node_runtime_t source_spots (source_node);
    spot_node_runtime_t target_spots (target_node);

    std::atomic_int notification_sends{0};
    target_spots.on_actor_leave_notification (
      [&] (const zlink::routing_id_t &target_node_rid,
           std::vector<zlink::message_t> parts) -> task_t<zlink::submit_result_t> {
          notification_sends.fetch_add (1, std::memory_order_release);
          if (target_node_rid.to_string () != "actor-a")
              co_return zlink::submit_result_t::not_found;
          if (parts.size () != 1)
              co_return zlink::submit_result_t::invalid_argument;
          auto leave = runtime::protocol::decode_actor_left (
            runtime::protocol::message_bytes (parts.front ()));
          co_await source_spots.receive_actor_left (
            std::move (leave), zlink::routing_id_t::from ("actor-b").to_bytes (), 1);
          co_return zlink::submit_result_t::ok;
      });
    const runtime::protocol::actor_left_command_t leave_command{"leave-notify-actor", 7,
                                                                "actor-a-entry", 7, 5};
    const auto unmatched = std::make_shared<std::atomic_int> (0);
    dispatch_options_access_t::set_observer_for_tests (
      source_node->dispatch, [unmatched] (const message_flow_event_t &event) {
          if (event.result == message_flow_result_t::failed
              && event.detail_result == "source_leave_unmatched")
              ++*unmatched;
      });
    const auto sender = zlink::routing_id_t::from ("actor-b").to_bytes ();
    const auto deliver = [&] (runtime::protocol::actor_left_command_t value,
                              std::uint64_t generation) {
        source_spots.receive_actor_left (std::move (value), sender, generation).result ().value ();
    };
    auto stale = leave_command;
    stale.previous_spot_generation = 6;
    deliver (stale, 1);
    stale.previous_spot_generation = 0;
    deliver (stale, 1);
    stale = leave_command;
    stale.current_authority_owner_generation = 0;
    deliver (stale, 1);
    stale.current_authority_owner_generation = source_fence.authority_owner_generation;
    deliver (stale, 1);
    stale.current_authority_owner_generation = source_fence.authority_owner_generation - 1;
    deliver (stale, 1);
    deliver (leave_command, 0);
    deliver (leave_command, 2);
    acknowledge_delivery ();
    if (leave_calls.load (std::memory_order_acquire) != 0 || unmatched->load () != 7)
        return 7;
    const auto leave_parts = [&] {
        return runtime::messaging::message_parts_t (std::vector<zlink::message_t>{
          zlink::message_t::from (runtime::protocol::encode_actor_left (leave_command))});
    };

    auto sent = target_spots.send_actor_leave_notification (zlink::routing_id_t::from ("actor-a"),
                                                            leave_parts ());
    const auto sent_result = finite_task_result (std::move (sent));
    if (!sent_result || !*sent_result || sent_result->value () != zlink::submit_result_t::ok)
        return 1;
    if (notification_sends.load (std::memory_order_acquire) != 1)
        return 2;

    const auto leave_deadline = std::chrono::steady_clock::now () + std::chrono::seconds (2);
    while (leave_calls.load (std::memory_order_acquire) == 0
           && std::chrono::steady_clock::now () < leave_deadline) {
        std::this_thread::yield ();
    }
    if (leave_calls.load (std::memory_order_acquire) != 1)
        return 3;
    auto draining = entry_spot->admitted_callbacks_terminal ();
    if (draining.await_ready ())
        return 10;

    const auto expiry =
      source_node->lane
        .run ([&] { return source_node->pending_remote_source_cleanups.front ().leave_deadline; })
        .get ();
    source_spots.cleanup_expired_actor_admissions_at (expiry + std::chrono::milliseconds (1));
    if (source_spots.next_management_activity_async ().result ().value ())
        return 9;
    const auto retained = source_node->lane
                            .run ([&] {
                                const auto &pending = source_node->pending_remote_source_cleanups;
                                return pending.size () == 1 && pending.front ().leave_submitted
                                       && !pending.front ().leave_completed;
                            })
                            .get ();
    finish_leave.run ();
    if (const auto drained = finite_task_result (std::move (draining)); !drained || !*drained)
        return 11;
    if (!retained)
        return 8;

    // leave_completed is set from the queued callback's own completion
    // continuation, asynchronously; poll for it the same way.
    const auto completion_deadline = std::chrono::steady_clock::now () + std::chrono::seconds (2);
    bool completed = false;
    while (std::chrono::steady_clock::now () < completion_deadline) {
        completed = source_node->lane
                      .run ([&] {
                          const auto &pending = source_node->pending_remote_source_cleanups;
                          return pending.size () == 1 && pending.front ().leave_completed;
                      })
                      .get ();
        if (completed)
            break;
        std::this_thread::yield ();
    }
    if (!completed)
        return 4;

    // A duplicate delivery of the same command must not re-invoke OnLeave.
    auto duplicate_sent = target_spots.send_actor_leave_notification (
      zlink::routing_id_t::from ("actor-a"), leave_parts ());
    const auto duplicate_result = finite_task_result (std::move (duplicate_sent));
    if (!duplicate_result || !*duplicate_result)
        return 5;
    std::this_thread::sleep_for (std::chrono::milliseconds (50));
    acknowledge_delivery ();
    if (leave_calls.load (std::memory_order_acquire) != 1 || unmatched->load () != 8)
        return 6;
    const auto passed = 0;
    zlink::framework::detail::spot_node_runtime_t (source_node).release_native_handles ();
    return passed;
}
} // namespace zlink::framework::test::actor_gateway
