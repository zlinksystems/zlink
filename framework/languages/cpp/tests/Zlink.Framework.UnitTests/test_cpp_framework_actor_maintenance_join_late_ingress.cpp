/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/actor_maintenance_join_stream_fixture.hpp"
#include "../support/scope_exit.hpp"
#include "../support/host_lifecycle_wait.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <algorithm>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <variant>
#include <vector>

namespace zlink::framework::test::actor_maintenance_join
{
TEST (ActorMaintenanceJoin, LateRequestRequiresSuccessfulJoinCompletion)
{
    for (const bool fail_completion : {false, true}) {
        SCOPED_TRACE (fail_completion ? "failed completion" : "successful completion");
        constexpr int late_payload = 17;
        auto dropped_one_way = std::make_shared<int> (0);
        auto completion_errors =
          std::make_shared<std::vector<fw::message_dispatch_error_event_t>> ();
        auto evidence = std::make_shared<observations_t> ();
        evidence->fail_completion = fail_completion;
        // Enable the room fixture's handler observations without sending a lifecycle batch.
        evidence->joined_payloads = {late_payload};
        host_t host;
        configure (host, evidence, fail_completion ? second_rid : first_rid,
                   std::make_shared<fw::runtime::in_memory_location_store_t> (),
                   std::make_shared<fw::runtime::in_memory_relocation_store_t> ());
        add_relay_session (host, evidence);
        auto &options = host.app.add_zlink_framework ();
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          options.configure_dispatch (), [evidence, dropped_one_way, completion_errors] (
                                           const fw::message_dispatch_error_event_t &event) {
              if (event.packet_name == "OnJoinCompleted") {
                  std::lock_guard lock (evidence->mutex);
                  completion_errors->push_back (event);
                  evidence->changed.notify_all ();
                  return;
              }
              if (event.actor_id != actor_id || event.packet_name != probe_t::packet_name
                  || event.message_kind != fw::dispatch_message_kind_t::actor_send
                  || event.action != fw::dispatch_error_action_t::drop)
                  return;
              {
                  std::lock_guard lock (evidence->mutex);
                  ++*dropped_one_way;
              }
              evidence->changed.notify_all ();
          });
        host.start ();
        ASSERT_TRUE (ready (host));
        auto services = host.app.advanced ().services ().build_provider ();
        const auto id = fw::actor_id_t (actor_id);
        ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                       .get_or_create (fw::spot_id_t (local_spot), room_type)
                       .timeout (wait_budget)
                       .async ()
                       .result ());
        ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                       .get_or_create (id, actor_type)
                       .timeout (wait_budget)
                       .async ()
                       .result ());
        auto &client = services.get_required<fw::actor_client_t> ();
        ASSERT_TRUE (client.request (id, probe_t{instance_probe})
                       .timeout (wait_budget)
                       .async<probe_t> ()
                       .result ());
        zlink::stream_connector::connector_options_t stream_options;
        stream_options.endpoint = services.get_required<fw::framework_runtime_t> ()
                                    .listener_status (fw::listener_kind_t::stream, stream_name)
                                    .endpoint;
        stream_options.reconnect.enabled = false;
        auto stream = zlink::stream_connector::connector_factory_t::create (stream_options);
        ASSERT_TRUE (stream.connect ());
        stream.send (record_t{instance_probe}).submit ();
        {
            std::unique_lock lock (evidence->mutex);
            ASSERT_TRUE (evidence->changed.wait_for (lock, wait_budget, [&] {
                return evidence->relay_completed && !evidence->recorded.empty ();
            }));
        }
        const auto state =
          fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
            .front ()
            ->spot_state;
        const auto key = std::string (actor_type) + ":" + actor_id;
        const auto source_queue =
          state->lane
            .run ([&] {
                const auto &source = state->actor_spot_ids.at (key);
                const auto context = fw::detail::spot_context_access_t::state (
                  state->spot_contexts_by_id.at (std::string (source)));
                return context->ensure_spot_serial_executor ()->actor_executor (key)->queue ();
            })
            .get ();
        ASSERT_TRUE (source_queue);
        ASSERT_TRUE (move_to (client, *evidence, local_spot, 1));
        // The completion observation is recorded inside the callback. Drain the
        // source Join barrier so the request starts after completion settlement.
        source_queue->drain ();

        const auto completion_before_request = [&] {
            std::lock_guard lock (evidence->mutex);
            return evidence->completions.front ();
        }();
        const auto *committed = std::get_if<fw::actor_join_accepted_t> (&completion_before_request);
        ASSERT_NE (committed, nullptr);
        // Release the failed Join seal before graceful host teardown.
        scope_exit_t release_join_seal ([&] {
            if (fail_completion)
                fw::detail::spot_node_runtime_t (state).cancel_local_actor_handoff (
                  committed->actor);
        });
        const auto started = std::chrono::steady_clock::now ();
        const auto reply = client.request (id, probe_t{late_payload})
                             .timeout (wait_budget)
                             .async<probe_t> ()
                             .result ();
        const auto elapsed = std::chrono::steady_clock::now () - started;
        if (fail_completion) {
            EXPECT_EQ (reply.error_kind (), fw::framework_error_kind_t::unavailable)
              << (reply.error () ? reply.error ()->what () : "unexpected success");
            EXPECT_LT (elapsed, std::chrono::seconds (1));
            RecordProperty (
              "failed_completion_request_ms",
              static_cast<int> (
                std::chrono::duration_cast<std::chrono::milliseconds> (elapsed).count ()));
        } else {
            ASSERT_TRUE (reply);
            EXPECT_EQ (reply.value ().value, late_payload);
        }

        const auto wait_for_one_way = [&] (int count) {
            std::unique_lock lock (evidence->mutex);
            return evidence->changed.wait_for (lock, wait_budget, [&] {
                return fail_completion ? *dropped_one_way >= count
                                       : evidence->handled_payloads.size ()
                                           >= static_cast<std::size_t> (count + 1);
            });
        };
        ASSERT_TRUE (client.send (id, probe_t{late_payload + 1}).async ().result ());
        EXPECT_TRUE (wait_for_one_way (1)) << "ActorClient send";
        stream.send (probe_t{late_payload + 2}).submit ();
        EXPECT_TRUE (wait_for_one_way (2)) << "one-way Session relay";
        if (fail_completion) {
            std::unique_lock lock (evidence->mutex);
            ASSERT_TRUE (evidence->changed.wait_for (lock, wait_budget,
                                                     [&] { return !completion_errors->empty (); }));
        }
        {
            std::lock_guard lock (evidence->mutex);
            EXPECT_EQ (*dropped_one_way, fail_completion ? 2 : 0);
            ASSERT_EQ (completion_errors->size (), fail_completion ? 1u : 0u);
            if (fail_completion) {
                const auto &error = completion_errors->front ();
                EXPECT_EQ (error.surface, fw::dispatch_error_surface_t::actor_relocation);
                EXPECT_EQ (error.message_kind, fw::dispatch_message_kind_t::control);
                EXPECT_EQ (error.reason, fw::dispatch_error_reason_t::handler_exception);
                EXPECT_EQ (error.action, fw::dispatch_error_action_t::drop);
                EXPECT_EQ (error.actor_id, actor_id);
                EXPECT_TRUE (error.exception);
            }
            RecordProperty (fail_completion ? "failed_completion_handler_calls"
                                            : "successful_completion_handler_calls",
                            static_cast<int> (evidence->handled_payloads.size ()));
            if (fail_completion)
                EXPECT_TRUE (evidence->handled_payloads.empty ());
            else
                EXPECT_EQ (evidence->handled_payloads,
                           (std::vector<int>{late_payload, late_payload + 1, late_payload + 2}));
            EXPECT_EQ (evidence->intake_probe_values, std::vector<int>{instance_probe});
            ASSERT_EQ (evidence->completions.size (), 1u);
            const auto *accepted =
              std::get_if<fw::actor_join_accepted_t> (&evidence->completions.front ());
            ASSERT_NE (accepted, nullptr);
            EXPECT_EQ (accepted->actor.actor_id (), id);
            EXPECT_EQ (evidence->completion_spots.front (), fw::spot_id_t (local_spot));
        }
        EXPECT_EQ (state->lane.run ([&] { return state->actor_spot_ids.at (key); }).get (),
                   fw::spot_id_t (local_spot));
        if (fail_completion) {
            const auto native = state->native_node.lock ();
            ASSERT_TRUE (native);
            auto inventory = native->objects ().try_begin_maintenance_inventory ();
            EXPECT_FALSE (inventory.result_for (std::chrono::milliseconds (100)))
              << "host maintenance completed while the failed local Join owned its prefix";
            release_join_seal.run ();
            const auto settled = inventory.result_for (wait_budget);
            ASSERT_TRUE (settled && *settled && settled->value ().has_value ());
            ASSERT_TRUE (native->objects ().end_maintenance_inventory ().result ());
        }
    }
}

static void verify_remote_join_seal (bool authority_loss)
{
    constexpr int late_payload = 17;
    auto source_evidence = std::make_shared<observations_t> ();
    auto target_evidence = std::make_shared<observations_t> ();
    target_evidence->fail_completion = !authority_loss;
    target_evidence->completion_to_hold = 1;
    target_evidence->joined_payloads = {late_payload};
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t source, target;
    release_callbacks_t release{*target_evidence};
    configure (source, source_evidence, first_rid, store, relocations);
    add_relay_session (source, source_evidence);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    const auto id = fw::actor_id_t (actor_id);
    ASSERT_TRUE (source_services.get_required<fw::actor_manager_t> ()
                   .get_or_create (id, actor_type)
                   .timeout (wait_budget)
                   .async ()
                   .result ());

    view_client_t connection (source_services.get_required<fw::framework_runtime_t> ()
                                .listener_status (fw::listener_kind_t::stream, stream_name)
                                .endpoint);
    ASSERT_TRUE (connection.connect ());
    ASSERT_EQ (connection.probe (11), 11);
    const auto source_node =
      fw::detail::spot_node_runtime_t (
        fw::detail::mesh_node_runtime_t::registrations (source.app.advanced ().zlink ())
          .front ()
          ->spot_state)
        .native_node ();
    const auto original = source_node->sessions ().current_binding (actor_id);
    ASSERT_TRUE (original);
    configure (target, target_evidence, second_rid, store, relocations);
    auto transfers = std::make_shared<std::vector<fw::message_flow_event_t>> ();
    auto &dispatch = target.app.add_zlink_framework ().configure_dispatch ();
    dispatch.message_flow (fw::message_flow_log_mode_t::detailed);
    fw::detail::dispatch_options_access_t::set_observer_for_tests (
      dispatch, [target_evidence, transfers] (const fw::message_flow_event_t &event) {
          if (event.packet_name == probe_t::packet_name
              && event.message_kind == fw::dispatch_message_kind_t::actor_send) {
              std::lock_guard lock (target_evidence->mutex);
              transfers->push_back (event);
          }
      });
    auto completion_errors = std::make_shared<std::vector<fw::message_dispatch_error_event_t>> ();
    fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      target.app.add_zlink_framework ().configure_dispatch (),
      [target_evidence, completion_errors] (const fw::message_dispatch_error_event_t &event) {
          if (event.packet_name == "OnJoinCompleted") {
              std::lock_guard lock (target_evidence->mutex);
              completion_errors->push_back (event);
              target_evidence->changed.notify_all ();
          }
      });
    target.start ();
    ASSERT_TRUE (ready (target));
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (set_published_placement_weight (source_services, 0, &target_services));
    ASSERT_TRUE (target_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (current_spot), room_type)
                   .timeout (wait_budget)
                   .async ()
                   .result ());
    ASSERT_TRUE (move_to (source_services.get_required<fw::actor_client_t> (), *target_evidence,
                          current_spot, 1));
    const auto completion = [&] {
        std::lock_guard lock (target_evidence->mutex);
        EXPECT_EQ (target_evidence->completion_owners.front (), second_rid);
        return target_evidence->completions.front ();
    }();
    const auto *accepted = std::get_if<fw::actor_join_accepted_t> (&completion);
    ASSERT_NE (accepted, nullptr);

    const auto state =
      fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ())
        .front ()
        ->spot_state;
    scope_exit_t release_join_seal ([&] {
        fw::detail::spot_node_runtime_t (state).cancel_local_actor_handoff (accepted->actor);
    });
    const auto delivery = state->lane
                            .run ([&] {
                                const auto &pending = state->pending_join_delivery_work;
                                return pending.size () == 1 ? *pending.begin () : nullptr;
                            })
                            .get ();
    ASSERT_TRUE (delivery);
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] {
          const auto current = source_node->sessions ().current_binding (actor_id);
          return current && current->actor.node_id == second_rid;
      },
      wait_budget));
    auto native = fw::detail::spot_node_runtime_t (state).native_node ();
    const auto before = kernel_accepted (*native).result ().value ();
    auto pending = target_services.get_required<fw::actor_client_t> ()
                     .request (id, probe_t{late_payload})
                     .timeout (wait_budget)
                     .async<probe_t> ();
    ASSERT_TRUE (wait_kernel_accepted (*native, before + 1));
    EXPECT_FALSE (pending.await_ready ());
    connection.send_probe (18);
    ASSERT_TRUE (wait_kernel_accepted (*native, before + 2));
    if (authority_loss) {
        fw::detail::spot_node_runtime_t runtime (state);
        const auto queue = runtime.actor_application_queue (actor_id).result ().value ();
        ASSERT_TRUE (queue);
        using status_t = fw::runtime::serial_execution_queue_t::execution_status_t;
        runtime
          .request_location_execution_discard ([queue] (const auto &gate) {
              return &gate == queue.get () ? status_t::ownership_lost : status_t::allowed;
          })
          .result ()
          .value ();
    } else {
        target_evidence->release_completion.complete (fw::result_t<void>::success ());
        ASSERT_TRUE (delivery->terminal.task ().result_for (wait_budget));
    }
    const auto rejected = pending.result_for (1s);
    ASSERT_TRUE (rejected);
    EXPECT_EQ (rejected->error_kind (), fw::framework_error_kind_t::unavailable);
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] {
          std::lock_guard lock (target_evidence->mutex);
          return std::ranges::any_of (*transfers, [] (const auto &event) {
              return event.outcome == fw::message_flow_outcome_t::dropped;
          });
      },
      1s));
    if (authority_loss) {
        target_evidence->release_completion.complete (fw::result_t<void>::success ());
        ASSERT_TRUE (delivery->terminal.task ().result_for (wait_budget));
    }
    const auto retained = source_node->sessions ().current_binding (actor_id);
    ASSERT_TRUE (retained);
    EXPECT_EQ (retained->connection, original->connection);
    EXPECT_EQ (retained->binding_generation, original->binding_generation);
    EXPECT_EQ (retained->actor.node_id, second_rid);
    EXPECT_FALSE (connection.closed ());
    const auto closed =
      state->actor_transfer_coordinator->wait_for_source_completions ().result_for (wait_budget);
    EXPECT_TRUE (closed && *closed);
    const auto started = std::chrono::steady_clock::now ();
    const auto reply = target_services.get_required<fw::actor_client_t> ()
                         .request (id, probe_t{late_payload})
                         .timeout (wait_budget)
                         .async<probe_t> ()
                         .result ();
    const auto elapsed = std::chrono::steady_clock::now () - started;
    ::testing::Test::RecordProperty (
      "request_ms",
      static_cast<int> (std::chrono::duration_cast<std::chrono::milliseconds> (elapsed).count ()));
    EXPECT_EQ (reply.error_kind (), fw::framework_error_kind_t::unavailable)
      << (reply.error () ? reply.error ()->what () : "unexpected success");
    EXPECT_LT (elapsed, std::chrono::seconds (1));
    const auto forwarded = source_services.get_required<fw::actor_client_t> ()
                             .request (id, probe_t{late_payload})
                             .timeout (wait_budget)
                             .async<probe_t> ()
                             .result_for (1s);
    ASSERT_TRUE (forwarded);
    EXPECT_EQ (forwarded->error_kind (), fw::framework_error_kind_t::unavailable)
      << (forwarded->error () ? forwarded->error ()->what () : "unexpected success");
    if (!authority_loss) {
        std::unique_lock lock (target_evidence->mutex);
        ASSERT_TRUE (target_evidence->changed.wait_for (
          lock, wait_budget, [&] { return !completion_errors->empty (); }));
    }
    {
        std::lock_guard lock (target_evidence->mutex);
        const auto dropped = std::ranges::find_if (*transfers, [] (const auto &event) {
            return event.outcome == fw::message_flow_outcome_t::dropped;
        });
        ASSERT_NE (dropped, transfers->end ());
        ASSERT_FALSE (dropped->flow_id.value_or ("").empty ());
        EXPECT_EQ (std::ranges::count_if (*transfers,
                                          [] (const auto &event) {
                                              return event.outcome
                                                     == fw::message_flow_outcome_t::dropped;
                                          }),
                   1);
        EXPECT_TRUE (std::any_of (transfers->begin (), dropped, [&] (const auto &event) {
            return event.flow_id == dropped->flow_id;
        }));
        if (!authority_loss) {
            ASSERT_EQ (completion_errors->size (), 1u);
            const auto &error = completion_errors->front ();
            EXPECT_EQ (error.surface, fw::dispatch_error_surface_t::actor_relocation);
            EXPECT_EQ (error.message_kind, fw::dispatch_message_kind_t::control);
            EXPECT_EQ (error.reason, fw::dispatch_error_reason_t::handler_exception);
            EXPECT_EQ (error.action, fw::dispatch_error_action_t::drop);
            EXPECT_EQ (error.actor_id, actor_id);
            EXPECT_TRUE (error.exception);
        } else {
            EXPECT_TRUE (completion_errors->empty ());
        }
        EXPECT_TRUE (target_evidence->handled_payloads.empty ());
    }
    const auto key = std::string (actor_type) + ":" + actor_id;
    EXPECT_FALSE (state->actor_transfer_coordinator->blocks_dispatch (key));
    EXPECT_TRUE (state->actor_transfer_coordinator->take_backlog (key).empty ());
    const auto discarded =
      fw::detail::spot_node_runtime_t (state)
        .discard_local_actor_async (
          accepted->actor, fw::runtime::serial_execution_queue_t::execution_status_t::stopped,
          fw::framework_error_kind_t::not_found)
        .result ();
    ASSERT_TRUE (discarded && discarded.value () && discarded.value ().value ());
    EXPECT_FALSE (state->actor_transfer_coordinator->phase (key));
}

TEST (ActorMaintenanceJoin, RemoteAcceptedCompletionFailureRejectsLateRequest)
{
    verify_remote_join_seal (false);
}

TEST (ActorMaintenanceJoin, RemoteAcceptedAuthorityFence)
{
    verify_remote_join_seal (true);
}

TEST (ActorMaintenanceJoin, TargetRelayRetainsPacketsAcrossRestore)
{
    namespace detail = fw::detail;
    auto source_evidence = std::make_shared<observations_t> ();
    auto target_evidence = std::make_shared<observations_t> ();
    const auto capture = source_evidence->actor_capture =
      std::make_shared<actor_relocation_gate_t> ();
    const auto restore = target_evidence->actor_restore =
      std::make_shared<actor_relocation_gate_t> ();
    target_evidence->joined_payloads = {1, 2, 3};
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t source, target;
    configure (source, source_evidence, first_rid, store, relocations);
    configure (target, target_evidence, second_rid, store, relocations, default_follow_duration, 0,
               false, entry_kind_t::none);
    source.start ();
    target.start ();
    ASSERT_TRUE (ready (source));
    ASSERT_TRUE (ready (target));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
    const auto created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (created);
    const auto *source_actor = std::get_if<fw::actor_create_created_t> (&created.value ());
    ASSERT_NE (source_actor, nullptr);
    ASSERT_TRUE (set_published_placement_weight (source_services, 0, &target_services));
    ASSERT_TRUE (target_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (current_spot), room_type)
                   .timeout (wait_budget)
                   .async ()
                   .result ());

    const auto target_state =
      detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ())
        .front ()
        ->spot_state;
    const auto key = std::string (actor_type) + ":" + actor_id;
    const auto actor =
      detail::actor_ref_access_t::make (fw::node_rid_t::from_string (second_rid), actor_type,
                                        actor_id, source_actor->actor.object_generation (), {});
    const auto has_published_actor = [&] {
        return target_state->lane.run_sync ([&] {
            const auto found = target_state->actor_instances.find (key);
            return found != target_state->actor_instances.end () && found->second;
        });
    };
    detail::spot_node_runtime_t spots (target_state);
    auto &serializers = target_services.get_required<fw::serializer_registry_t> ();
    auto &gateway = target_services.get_required<detail::actor_gateway_runtime_t> ();
    const auto source_rid = zlink::routing_id_t::from (first_rid);
    const fw::runtime::protocol::wire_operation_id_t operation{1, 1};
    constexpr std::uint64_t reply_route = 7;
    struct replies_t
    {
        std::mutex mutex;
        std::vector<int> values;
        fw::task_completion_source_t<void> received;
    };
    auto replies = std::make_shared<replies_t> ();
    spots.on_actor_handoff_terminal (
      [replies, source_rid, operation, reply_route, serializer = serializers.get<probe_t> ()] (
        const auto &parking, const auto &requester, const auto &id, std::uint64_t route,
        const auto &, const fw::result_t<zlink::message_t> &reply) -> fw::task_t<bool> {
          EXPECT_EQ (parking, source_rid);
          EXPECT_EQ (requester, source_rid);
          EXPECT_EQ (id.high, operation.high);
          EXPECT_EQ (id.low, operation.low);
          EXPECT_EQ (route, reply_route);
          EXPECT_TRUE (reply);
          if (reply) {
              const auto decoded =
                serializer.deserialize (detail::encoded_payload_from_raw (reply.value ()));
              std::lock_guard lock (replies->mutex);
              replies->values.push_back (decoded.value);
          }
          replies->received.complete (fw::result_t<void>::success ());
          co_return true;
      });

    const auto ingress = [&] (int value, detail::stream_message_kind_t kind) {
        const auto &serializer = serializers.get<probe_t> ();
        fw::spot_inbound_message_t metadata{.content_type = serializer.content_type ()};
        const auto payload = detail::encoded_payload_to_raw (serializer.serialize (probe_t{value}));
        if (kind == detail::stream_message_kind_t::request) {
            metadata.values = {
              {detail::actor_request_id_key, "pre-restore-probe"},
              {std::string (detail::actor_handoff_parking_node_key), source_rid.to_hex ()},
              {std::string (detail::actor_handoff_source_node_key), source_rid.to_hex ()},
              {std::string (detail::actor_handoff_operation_high_key),
               std::to_string (operation.high)},
              {std::string (detail::actor_handoff_operation_low_key),
               std::to_string (operation.low)},
              {std::string (detail::actor_handoff_reply_route_key), std::to_string (reply_route)}};
        }
        return spots
          .relay_actor_packet (actor, gateway.actor_context (actor), kind, probe_t::packet_name,
                               payload, target_services, serializers, std::move (metadata))
          .result_for (wait_budget);
    };
    scope_exit_t release_gates ([&] {
        capture->release.complete (fw::result_t<void>::success ());
        restore->release.complete (fw::result_t<void>::success ());
    });

    ASSERT_TRUE (source_services.get_required<fw::actor_client_t> ()
                   .send (fw::actor_id_t (actor_id), move_t{current_spot})
                   .async ()
                   .result ());
    const auto capturing = capture->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (capturing && *capturing);
    ASSERT_FALSE (restore->entered.task ().await_ready ());
    ASSERT_FALSE (target_state->actor_transfer_coordinator->phase (key));
    ASSERT_FALSE (has_published_actor ());

    const auto requested = ingress (1, detail::stream_message_kind_t::request);
    ASSERT_TRUE (requested && *requested && !requested->value ());
    {
        std::lock_guard lock (target_evidence->mutex);
        EXPECT_TRUE (target_evidence->factory_nodes.empty ());
        EXPECT_TRUE (target_evidence->handled_payloads.empty ());
    }

    capture->release.complete (fw::result_t<void>::success ());
    const auto restoring = restore->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (restoring && *restoring);
    ASSERT_EQ (target_state->actor_transfer_coordinator->phase (key),
               detail::actor_move_phase_t::target_committing);
    ASSERT_FALSE (has_published_actor ());
    const auto sent = ingress (2, detail::stream_message_kind_t::send);
    ASSERT_TRUE (sent && *sent && sent->value ());
    const auto third = ingress (3, detail::stream_message_kind_t::send);
    ASSERT_TRUE (third && *third && third->value ());
    {
        std::lock_guard lock (target_evidence->mutex);
        EXPECT_EQ (target_evidence->factory_nodes, (std::vector<std::string>{second_rid}));
        EXPECT_TRUE (target_evidence->handled_payloads.empty ());
    }
    EXPECT_FALSE (replies->received.task ().await_ready ());

    restore->release.complete (fw::result_t<void>::success ());
    const auto terminal = replies->received.task ().result_for (wait_budget);
    ASSERT_TRUE (terminal && *terminal);
    {
        std::unique_lock lock (target_evidence->mutex);
        ASSERT_TRUE (target_evidence->changed.wait_for (
          lock, wait_budget, [&] { return target_evidence->handled_payloads.size () >= 3; }));
        EXPECT_EQ (target_evidence->handled_payloads, (std::vector<int>{1, 2, 3}));
    }
    {
        std::lock_guard lock (replies->mutex);
        EXPECT_EQ (replies->values, (std::vector<int>{1}));
    }
}
} // namespace zlink::framework::test::actor_maintenance_join
