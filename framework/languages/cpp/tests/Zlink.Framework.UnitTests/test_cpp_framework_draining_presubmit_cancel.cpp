/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/actors/actor_client.hpp"
#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/foundation/operation_registry.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/spots/actor_transfer_coordinator.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime_failure_fixture.hpp"
#include <zlink/framework/contracts/actors/actor.hpp>
#include <zlink/framework/contracts/configuration/app.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>
#include "runtime/host/hosted_service_lifecycle.hpp"

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace foundation = zlink::framework::runtime::foundation;
namespace mesh = zlink::framework::runtime::mesh;
namespace protocol = zlink::framework::runtime::protocol;
namespace runtime = zlink::framework::runtime;
namespace detail = zlink::framework::detail;
using namespace std::chrono_literals;

namespace
{

mesh::service_node_descriptor_t make_descriptor (char rid, std::string endpoint)
{
    return {"draining-presubmit", {static_cast<std::uint8_t> (rid)}, 1, 1, std::move (endpoint),
            {{"alpha", 100}}};
}

mesh::raw_mesh_node_options_t make_options (char rid, std::string endpoint = "tcp://127.0.0.1:0")
{
    mesh::raw_mesh_node_options_t options;
    options.runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ();
    options.descriptor = make_descriptor (rid, std::move (endpoint));
    options.shutdown_admission_seal = std::make_shared<std::atomic_bool> (false);
    return options;
}

void pump_node (mesh::raw_mesh_node_owner_t &node)
{
    const auto now = mesh::service_liveness_registry_t::clock_t::now ();
    (void) node.observe_routes ();
    assert (node.pump_one (now).result ().value () != mesh::raw_mesh_pump_result_t::protocol_error);
}

template <typename Predicate, typename Progress>
void wait_until (Predicate predicate, Progress progress, std::chrono::milliseconds limit = 3s)
{
    const auto deadline = std::chrono::steady_clock::now () + limit;
    while (!predicate () && std::chrono::steady_clock::now () < deadline) {
        progress ();
        std::this_thread::sleep_for (1ms);
    }
    assert (predicate ());
}

void connect_nodes (mesh::raw_mesh_node_owner_t &source, mesh::raw_mesh_node_owner_t &target)
{
    const auto remote = target.topology ().local_descriptor ();
    assert (source.connect_peer (target.endpoint (), remote));
    wait_until (
      [&] {
          const auto source_peers = source.topology ().peers ();
          const auto target_peers = target.topology ().peers ();
          return source_peers.size () == 1 && source_peers.front ().ready
                 && target_peers.size () == 1 && target_peers.front ().ready;
      },
      [&] {
          pump_node (source);
          pump_node (target);
      });
}

struct recorded_terminal_t
{
    std::mutex mutex;
    std::atomic_int count{0};
    std::optional<foundation::operation_terminal_t> terminal;
    std::string payload;

    void record (foundation::operation_terminal_t value, std::string body = {})
    {
        std::lock_guard lock (mutex);
        terminal = value;
        payload = std::move (body);
        count.fetch_add (1, std::memory_order_release);
    }
};

void wait_terminal (const std::shared_ptr<recorded_terminal_t> &slot,
                    std::chrono::milliseconds limit = 2s)
{
    wait_until ([&] { return slot->count.load (std::memory_order_acquire) >= 1; }, [] {}, limit);
    assert (slot->count.load (std::memory_order_acquire) == 1);
}

void verify_termination_control_deadline ()
{
    using registry_t = foundation::operation_registry_t;
    using scope_t = foundation::operation_scope_t;
    static auto now = registry_t::clock_t::now ();
    registry_t registry ([] { return now; });
    const auto deadline = now + 1s;
    const auto reserve = [&] (std::uint64_t id, scope_t scope) {
        return registry.register_operation (
          {1, id}, deadline + 1s, [] (auto, auto) {}, {}, {}, {}, {}, nullptr, false, scope);
    };
    assert (reserve (1, scope_t::relocation_unit));
    auto unit = registry.begin_submission ({1, 1});
    assert (unit);
    assert (registry.cancel_unsent (deadline) == 0u);
    assert (unit.commit_submit ());
    unit.end ();
    assert (!reserve (2, scope_t::request));
    assert (!reserve (2, scope_t::one_way));
    assert (reserve (3, scope_t::session_cleanup));
    assert (registry.deadline ({1, 3}) == deadline);
    assert (registry.drain_blocking_size () == 1u);
    assert (registry.cancel_unsent () == 0u);
    assert (registry.mark_submitted ({1, 3}));
    assert (reserve (4, scope_t::relocation_unit));
    auto pending = registry.begin_submission ({1, 4});
    assert (pending);
    now = deadline;
    assert (!pending.commit_submit ());
    pending.end ();
    assert (!reserve (5, scope_t::session_cleanup));
    assert (!reserve (6, scope_t::relocation_unit));
    assert (registry.cancel_unsent (deadline + 1s) == 1u);
    assert (registry.shutdown () == 2u);
}

void verify_single_owner_race_cancel_wins ()
{
    foundation::operation_registry_t registry;
    const foundation::call_id_t id{1, 101};
    auto recorded = std::make_shared<recorded_terminal_t> ();
    assert (registry.register_operation (id,
                                         foundation::operation_registry_t::clock_t::now () + 15s,
                                         [recorded] (foundation::operation_terminal_t terminal,
                                                     auto) { recorded->record (terminal); }));
    auto submission = registry.begin_submission (id);
    assert (submission);
    assert (registry.cancel_unsent () == 1u);
    assert (registry.size () == 0u);
    assert (registry.is_draining ());
    assert (!submission.commit_submit ());
    assert (recorded->count.load (std::memory_order_acquire) == 0);
    submission.end ();
    wait_terminal (recorded);
    assert (recorded->terminal == foundation::operation_terminal_t::shutdown);
    assert (!registry.complete (id, zlink::message_t{}));
    assert (!registry.fail (id, foundation::operation_terminal_t::route_unavailable));
    assert (recorded->count.load (std::memory_order_acquire) == 1);
}

void verify_single_owner_race_submit_wins ()
{
    foundation::operation_registry_t registry;
    const foundation::call_id_t id{1, 102};
    auto recorded = std::make_shared<recorded_terminal_t> ();
    assert (registry.register_operation (
      id, foundation::operation_registry_t::clock_t::now () + 15s,
      [recorded] (foundation::operation_terminal_t terminal, auto frame) {
          std::string body;
          if (frame && !frame.value ().is_empty ())
              body.assign (reinterpret_cast<const char *> (frame.value ().data ()),
                           frame.value ().size ());
          recorded->record (terminal, std::move (body));
      }));
    auto submission = registry.begin_submission (id);
    assert (submission);
    assert (submission.commit_submit ());
    assert (registry.cancel_unsent () == 0u);
    assert (registry.size () == 1u);
    assert (registry.contains (id));
    submission.end ();
    assert (recorded->count.load (std::memory_order_acquire) == 0);
    assert (registry.complete (id, zlink::message_t::from (std::string ("late-reply"))));
    wait_terminal (recorded);
    assert (recorded->terminal == foundation::operation_terminal_t::completed);
    assert (recorded->payload == "late-reply");
    assert (registry.size () == 0u);
}

void verify_already_sent_request_completes_during_draining ()
{
    mesh::raw_mesh_node_owner_t source (make_options ('s'));
    mesh::raw_mesh_node_owner_t target (make_options ('t'));
    source.start ();
    target.start ();
    connect_nodes (source, target);

    const auto remote = target.topology ().local_descriptor ();
    const protocol::application_payload_t request_payload{
      "Echo", "application/json", {std::uint8_t{'{'}, std::uint8_t{'}'}}};
    auto recorded = std::make_shared<recorded_terminal_t> ();
    auto admitted = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    assert (source
              .request_to_node (
                remote.node_routing_id, request_payload, 15s,
                [recorded] (foundation::operation_terminal_t terminal, auto frame) {
                    std::string body;
                    if (frame && !frame.value ().is_empty ())
                        body.assign (reinterpret_cast<const char *> (frame.value ().data ()),
                                     frame.value ().size ());
                    recorded->record (terminal, std::move (body));
                },
                std::nullopt, admitted)
              .result ()
              .value ());
    assert (admitted->task ().result_for (2s).has_value ());

    std::optional<mesh::service_mailbox_record_t> original;
    std::shared_ptr<mesh::service_mailbox_claim_t> claim;
    wait_until (
      [&] {
          if (!claim)
              claim = target.mailbox ().try_claim (
                mesh::service_mailbox_domain_t::application, 1, 4096, [&] (const auto &claimed) {
                    original.emplace (std::move (*claimed->records.front ()));
                    claimed->records.front ()->application.reset ();
                });
          return static_cast<bool> (claim);
      },
      [&] {
          pump_node (source);
          pump_node (target);
      });
    assert (claim && claim->records.size () == 1u && original);

    // Entering Draining after socket submission must keep waiting for the reply.
    source.publish_draining ().result ().value ();
    assert (source.pending_operation_count () == 1u);
    assert (recorded->count.load (std::memory_order_acquire) == 0);

    const protocol::application_payload_t reply_payload{
      "EchoReply", "application/json", {std::uint8_t{'o'}, std::uint8_t{'k'}}};
    assert (target.reply (*original, reply_payload));
    assert (target.mailbox ().release (*claim));
    wait_until ([&] { return recorded->count.load (std::memory_order_acquire) >= 1; },
                [&] {
                    pump_node (source);
                    pump_node (target);
                });
    assert (recorded->count.load (std::memory_order_acquire) == 1);
    assert (recorded->terminal == foundation::operation_terminal_t::completed);
    assert (source.pending_operation_count () == 0u);
    source.close ();
    target.close ();
}

protocol::instance_spot_activation_header_t
make_activation_header (const mesh::service_node_descriptor_t &local,
                        const mesh::service_node_descriptor_t &remote,
                        std::string spot_id,
                        std::uint64_t seq)
{
    return {.target = {.target_node_routing_id = remote.node_routing_id,
                       .target_node_generation = remote.lifecycle_generation,
                       .spot_id = std::move (spot_id),
                       .object_generation = 1,
                       .authority_owner_generation = 1,
                       .owner_id = "owner-u",
                       .owner_lease_generation = 1,
                       .store_version = "v1"},
            .source_node_generation = local.lifecycle_generation,
            .source_node_routing_id = local.node_routing_id,
            .request = true,
            .operation = {local.lifecycle_generation, seq}};
}

void verify_all_preconnect_paths_cancel_with_shutting_down ()
{
    mesh::raw_mesh_node_owner_t source (make_options ('p'));
    source.start ();
    mesh::raw_mesh_node_owner_t target (make_options ('u'));
    target.start ();
    const auto local = source.topology ().local_descriptor ();
    const auto remote = target.topology ().local_descriptor ();
    source.expect_peer (remote);

    const protocol::application_payload_t payload{
      "Ping", "application/json", {std::uint8_t{'{'}, std::uint8_t{'}'}}};
    const auto future_deadline = foundation::operation_registry_t::clock_t::now () + 15s;
    const auto deadline_unix_ms = runtime::messaging::request_deadline_unix_ms (future_deadline);

    auto node_term = std::make_shared<recorded_terminal_t> ();
    auto node_task = source.request_to_node (remote.node_routing_id, payload, 15s,
                                             [node_term] (foundation::operation_terminal_t terminal,
                                                          auto) { node_term->record (terminal); });

    auto spot_term = std::make_shared<recorded_terminal_t> ();
    const protocol::spot_route_fence_t spot_fence{
      "spot-1", 1, remote.node_routing_id, remote.lifecycle_generation, 1, 1};
    auto spot_task =
      source.request_to_spot (remote.node_routing_id, "src-spot", spot_fence, payload, 15s,
                              [spot_term] (foundation::operation_terminal_t terminal, auto) {
                                  spot_term->record (terminal);
                              });

    auto actor_term = std::make_shared<recorded_terminal_t> ();
    auto actor_receiver_term = std::make_shared<recorded_terminal_t> ();
    const protocol::actor_route_fence_t actor_fence{
      "actor-1", 1, remote.node_routing_id, remote.lifecycle_generation, 1, 1};
    auto actor_task = source.request_to_actor (
      remote.node_routing_id, std::nullopt, actor_fence, payload, 15s,
      [actor_term] (foundation::operation_terminal_t terminal, auto) {
          actor_term->record (terminal);
      },
      std::nullopt, std::nullopt, std::nullopt, 0,
      [actor_receiver_term] (foundation::operation_terminal_t terminal,
                             foundation::completion_payload_t, bool claimed) {
          assert (!claimed);
          actor_receiver_term->record (terminal);
      });

    auto spot_create_term = std::make_shared<recorded_terminal_t> ();
    const protocol::user_spot_create_header_t spot_create{
      0,
      {local.lifecycle_generation, 501},
      local.node_routing_id,
      local.lifecycle_generation,
      "spot-new",
      "spot-type",
      deadline_unix_ms,
      remote.node_routing_id,
      remote.lifecycle_generation,
      {std::string (protocol::kCreationRequestPacketName), "application/octet-stream"}};
    auto spot_create_task = source.request_user_spot_create (
      remote.node_routing_id, spot_create, {}, 15s,
      foundation::completion_sink_t::with_reply (
        [spot_create_term] (foundation::operation_terminal_t terminal,
                            foundation::completion_payload_t) {
            spot_create_term->record (terminal);
        }));

    auto spot_close_term = std::make_shared<recorded_terminal_t> ();
    const protocol::user_spot_close_header_t spot_close{
      0,
      {local.lifecycle_generation, 502},
      local.node_routing_id,
      local.lifecycle_generation,
      {"spot-1", 1, remote.node_routing_id, remote.lifecycle_generation, 1, "v1"},
      deadline_unix_ms};
    auto spot_close_task = source.request_user_spot_close (
      remote.node_routing_id, spot_close, future_deadline,
      foundation::completion_sink_t::with_reply (
        [spot_close_term] (foundation::operation_terminal_t terminal,
                           foundation::completion_payload_t) {
            spot_close_term->record (terminal);
        }));

    auto actor_create_term = std::make_shared<recorded_terminal_t> ();
    const protocol::actor_create_header_t actor_create{
      0,
      {local.lifecycle_generation, 503},
      local.node_routing_id,
      local.lifecycle_generation,
      "actor-new",
      "actor-type",
      deadline_unix_ms,
      remote.node_routing_id,
      remote.lifecycle_generation,
      {std::string (protocol::kCreationRequestPacketName), "application/octet-stream"}};
    auto actor_create_task =
      source.request_actor_create (remote.node_routing_id, actor_create, {}, 15s,
                                   foundation::completion_sink_t::with_reply (
                                     [actor_create_term] (foundation::operation_terminal_t terminal,
                                                          foundation::completion_payload_t) {
                                         actor_create_term->record (terminal);
                                     }));

    auto activation_term = std::make_shared<recorded_terminal_t> ();
    const auto activation = make_activation_header (local, remote, "inst-1", 504);
    auto activation_task = source.request_instance_spot_activation (
      remote.node_routing_id, activation, std::nullopt, payload, 15s,
      foundation::completion_sink_t::with_reply (
        [activation_term] (foundation::operation_terminal_t terminal,
                           foundation::completion_payload_t) {
            activation_term->record (terminal);
        }));

    auto session_bind_term = std::make_shared<recorded_terminal_t> ();
    const protocol::bound_session_bind_t bind{0,
                                              actor_fence,
                                              {static_cast<std::uint8_t> ('x')},
                                              {protocol::bound_session_binding_state_t::active, 1}};
    auto session_bind_task = source.request_bound_session_bind (
      remote.node_routing_id, bind, 15s,
      foundation::completion_sink_t::with_reply (
        [session_bind_term] (foundation::operation_terminal_t terminal,
                             foundation::completion_payload_t) {
            session_bind_term->record (terminal);
        }));

    const protocol::bound_session_close_t session_close{0,
                                                        "actor-1",
                                                        1,
                                                        {remote.node_routing_id,
                                                         remote.lifecycle_generation,
                                                         "owner-u",
                                                         1,
                                                         {static_cast<std::uint8_t> ('x')},
                                                         1}};
    auto session_close_task = source.request_bound_session_close (session_close, 15s);

    const protocol::actor_join_request_t join_request{
      77,
      {"actor-join-1", 1, local.node_routing_id, local.lifecycle_generation, 1, 1},
      false,
      spot_fence};
    auto join_task =
      source.request_actor_join (remote.node_routing_id, join_request, std::nullopt, 15s);

    const protocol::relocation_prepare_t prepare{
      {1, 9001},
      1,
      {"owner-p", 1, local.node_routing_id, local.lifecycle_generation, "v1"},
      {remote.node_routing_id, remote.lifecycle_generation, "owner-u", 1},
      protocol::pb::RELOCATION_ROLE_SOURCE,
      {protocol::relocation_object_kind_t::actor, "actor-type", "actor-1", 1, 1},
      local.node_routing_id,
      local.lifecycle_generation,
      0,
      0,
      0,
      1,
      deadline_unix_ms};
    auto prepare_task = source.request_relocation_prepare (remote.node_routing_id, prepare, 15s);

    // Pre-submit local reservation (actor_client pattern before resolve completes).
    const auto reserved_local = source.prepare_local_operation_async ().result ().value ();
    assert (reserved_local.has_value ());
    auto preresolve_term = std::make_shared<recorded_terminal_t> ();
    assert (source.register_prepared_local_operation (
      *reserved_local, future_deadline,
      [preresolve_term] (foundation::operation_terminal_t terminal, auto) {
          preresolve_term->record (terminal);
      }));

    // Already-submitted local operation must survive publish_draining().
    const auto accepted_local = source.prepare_local_operation_async ().result ().value ();
    assert (accepted_local.has_value ());
    auto accepted_term = std::make_shared<recorded_terminal_t> ();
    assert (source.register_prepared_local_operation (
      *accepted_local, future_deadline,
      [accepted_term] (foundation::operation_terminal_t terminal, auto) {
          accepted_term->record (terminal);
      },
      runtime::mesh_request_surface_t::none, true));

    // Infrastructure requests return once scheduled. A codec failure can leave a registry
    // entry even though the task has already failed.
    const auto scheduled = [] (auto &task) {
        const auto result = task.result_for (2s);
        return result && *result && result->value ();
    };
    assert (scheduled (spot_create_task));
    assert (scheduled (spot_close_task));
    assert (scheduled (actor_create_task));
    assert (scheduled (session_bind_task));
    assert (!node_task.await_ready ());
    assert (!spot_task.await_ready ());
    assert (!actor_task.await_ready ());
    assert (!activation_task.await_ready ());
    assert (!session_close_task.await_ready ());
    assert (!join_task.await_ready ());
    assert (!prepare_task.await_ready ());
    wait_until ([&] { return source.pending_operation_count () == 13u; }, [] {});

    const auto started = std::chrono::steady_clock::now ();
    source.publish_draining ().result ().value ();
    const auto draining_elapsed = std::chrono::steady_clock::now () - started;
    assert (draining_elapsed < 2s);

    wait_terminal (node_term);
    wait_terminal (spot_term);
    wait_terminal (actor_term);
    wait_terminal (actor_receiver_term);
    wait_terminal (spot_create_term);
    wait_terminal (spot_close_term);
    wait_terminal (actor_create_term);
    wait_terminal (activation_term);
    wait_terminal (session_bind_term);
    wait_terminal (preresolve_term);

    assert (node_term->terminal == foundation::operation_terminal_t::shutdown);
    assert (spot_term->terminal == foundation::operation_terminal_t::shutdown);
    assert (actor_term->terminal == foundation::operation_terminal_t::shutdown);
    assert (actor_receiver_term->terminal == foundation::operation_terminal_t::shutdown);
    assert (spot_create_term->terminal == foundation::operation_terminal_t::shutdown);
    assert (spot_close_term->terminal == foundation::operation_terminal_t::shutdown);
    assert (actor_create_term->terminal == foundation::operation_terminal_t::shutdown);
    assert (activation_term->terminal == foundation::operation_terminal_t::shutdown);
    assert (session_bind_term->terminal == foundation::operation_terminal_t::shutdown);
    assert (preresolve_term->terminal == foundation::operation_terminal_t::shutdown);

    const auto session_close_result = session_close_task.result_for (2s);
    assert (session_close_result && !*session_close_result);
    assert (session_close_result->error ()->kind ()
            == zlink::framework::framework_error_kind_t::shutting_down);

    const auto join_result = join_task.result_for (2s);
    assert (join_result && *join_result);
    assert (!join_result->value ().reply);
    assert (join_result->value ().failure == mesh::actor_join_wire_failure_t::shutting_down);

    const auto prepare_result = prepare_task.result_for (2s);
    assert (prepare_result && *prepare_result);
    assert (!prepare_result->value ().ready && !prepare_result->value ().failed);
    assert (prepare_result->value ().shutting_down);

    assert (!source.operation_registry ()->mark_submitted (reserved_local->first));
    assert (source.pending_operation_count () == 1u);
    assert (accepted_term->count.load (std::memory_order_acquire) == 0);
    assert (source.complete_local_operation (accepted_local->first));
    wait_terminal (accepted_term);
    assert (accepted_term->terminal == foundation::operation_terminal_t::completed);
    assert (source.pending_operation_count () == 0u);

    // Late submissions after publish_draining() also end with ShuttingDown.
    auto seal_term = std::make_shared<recorded_terminal_t> ();
    const protocol::session_relocation_seal_t seal{
      {1, 9002},
      {"owner-p", 1, local.node_routing_id, local.lifecycle_generation, "v1"},
      protocol::pb::RELOCATION_ROLE_SOURCE,
      actor_fence,
      remote.node_routing_id,
      remote.lifecycle_generation,
      "owner-u",
      1,
      {static_cast<std::uint8_t> ('x')},
      1,
      remote.node_routing_id,
      remote.lifecycle_generation};
    assert (
      source
        .request_session_relocation_seal (remote.node_routing_id, seal, 15s,
                                          [seal_term] (foundation::operation_terminal_t terminal,
                                                       auto) { seal_term->record (terminal); })
        .result ()
        .value ());
    wait_terminal (seal_term);
    assert (seal_term->terminal == foundation::operation_terminal_t::shutdown);

    const auto activation_admission = activation_task.result_for (2s);
    assert (activation_admission && !*activation_admission);
    assert (activation_admission->error_kind ()
            == zlink::framework::framework_error_kind_t::shutting_down);
    (void) node_task.result_for (2s);
    (void) spot_task.result_for (2s);
    (void) actor_task.result_for (2s);

    assert (source.pending_operation_count () == 0u);
    source.close ();
    target.close ();
}

void verify_channel_request_cancels_with_shutting_down ()
{
    mesh::raw_mesh_node_owner_t source (make_options ('c'));
    mesh::raw_mesh_node_owner_t target (make_options ('d'));
    source.start ();
    target.start ();
    connect_nodes (source, target);

    source.publish_draining ().result ().value ();

    const protocol::application_payload_t payload{
      "ChannelPing", "application/json", {std::uint8_t{'{'}, std::uint8_t{'}'}}};
    auto channel_term = std::make_shared<recorded_terminal_t> ();
    auto channel_task = source.request_to_channel (
      "alpha", payload, 15s, [channel_term] (foundation::operation_terminal_t terminal, auto) {
          channel_term->record (terminal);
      });
    wait_terminal (channel_term);
    assert (channel_term->terminal == foundation::operation_terminal_t::shutdown);
    assert (channel_term->count.load (std::memory_order_acquire) == 1);
    const auto channel_admission = channel_task.result_for (2s);
    assert (channel_admission && !*channel_admission);
    assert (channel_admission->error_kind ()
            == zlink::framework::framework_error_kind_t::shutting_down);
    assert (!target.mailbox ().try_claim (mesh::service_mailbox_domain_t::application, 1, 4096));
    assert (source.pending_operation_count () == 0u);
    source.close ();
    target.close ();
}

void verify_instance_spot_activation_shutting_down_both_orders ()
{
    const protocol::application_payload_t payload{
      "Activate", "application/json", {std::uint8_t{'{'}, std::uint8_t{'}'}}};
    // Order A: drain wins before register_operation.
    {
        mesh::raw_mesh_node_owner_t source (make_options ('a'));
        source.start ();
        const auto local = source.topology ().local_descriptor ();
        auto remote = make_descriptor ('b', "tcp://127.0.0.1:1");
        remote.lifecycle_generation = 2;
        source.expect_peer (remote);

        source.publish_draining ().result ().value ();

        auto term = std::make_shared<recorded_terminal_t> ();
        auto activation_task = source.request_instance_spot_activation (
          remote.node_routing_id, make_activation_header (local, remote, "inst-race", 701),
          std::nullopt, payload, 15s,
          foundation::completion_sink_t::with_reply (
            [term] (foundation::operation_terminal_t terminal, foundation::completion_payload_t) {
                term->record (terminal);
            }));
        const auto admission = activation_task.result_for (2s);
        assert (admission && !*admission);
        assert (admission->error_kind ()
                == zlink::framework::framework_error_kind_t::shutting_down);
        wait_terminal (term);
        assert (term->terminal == foundation::operation_terminal_t::shutdown);
        assert (runtime::user_spot_terminal::map_user_spot_operation_failure (
                  term->terminal.value (), {}, true)
                == zlink::framework::framework_error_kind_t::shutting_down);
        assert (source.pending_operation_count () == 0u);
        source.close ();
    }

    // Order B: drain wins after register_operation while waiting pre-submit.
    {
        mesh::raw_mesh_node_owner_t source (make_options ('e'));
        source.start ();
        const auto local = source.topology ().local_descriptor ();
        auto remote = make_descriptor ('f', "tcp://127.0.0.1:1");
        remote.lifecycle_generation = 2;
        source.expect_peer (remote);

        auto term = std::make_shared<recorded_terminal_t> ();
        auto activation_task = source.request_instance_spot_activation (
          remote.node_routing_id, make_activation_header (local, remote, "inst-race", 702),
          std::nullopt, payload, 15s,
          foundation::completion_sink_t::with_reply (
            [term] (foundation::operation_terminal_t terminal, foundation::completion_payload_t) {
                term->record (terminal);
            }));
        wait_until ([&] { return source.pending_operation_count () == 1u; }, [] {});

        source.publish_draining ().result ().value ();

        const auto admission = activation_task.result_for (2s);
        assert (admission && !*admission);
        assert (admission->error_kind ()
                == zlink::framework::framework_error_kind_t::shutting_down);
        wait_terminal (term);
        assert (term->terminal == foundation::operation_terminal_t::shutdown);
        assert (runtime::user_spot_terminal::map_user_spot_operation_failure (
                  term->terminal.value (), {}, true)
                == zlink::framework::framework_error_kind_t::shutting_down);
        assert (source.pending_operation_count () == 0u);
        source.close ();
    }
}

class blocking_seal_service_t final : public zlink::framework::hosted_service_t,
                                      public runtime::hosted_service_lifecycle_t
{
  public:
    zlink::framework::task_t<void> start (zlink::framework::service_provider_t &) override
    {
        std::lock_guard lock (_mutex);
        _started = true;
        _changed.notify_all ();
        return zlink::framework::task_t<void> (zlink::framework::result_t<void>::success ());
    }

    void stop () noexcept override { release_seal (); }

    void seal_application_dispatch () noexcept override
    {
        std::unique_lock lock (_mutex);
        if (_seal_entered)
            return;
        _seal_entered = true;
        _changed.notify_all ();
        _changed.wait_for (lock, 5s, [&] { return _release_seal; });
    }

    bool wait_started (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (_mutex);
        return _changed.wait_for (lock, timeout, [&] { return _started; });
    }

    bool wait_seal_entered (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (_mutex);
        return _changed.wait_for (lock, timeout, [&] { return _seal_entered; });
    }

    void release_seal () noexcept
    {
        std::lock_guard lock (_mutex);
        _release_seal = true;
        _changed.notify_all ();
    }

  private:
    std::mutex _mutex;
    std::condition_variable _changed;
    bool _started = false;
    bool _seal_entered = false;
    bool _release_seal = false;
};

struct seal_release_guard_t
{
    blocking_seal_service_t *service = nullptr;

    void release () noexcept
    {
        if (service != nullptr) {
            service->release_seal ();
            service = nullptr;
        }
    }

    ~seal_release_guard_t () { release (); }
};

void verify_host_begin_drain_cancels_unsent_before_publish ()
{
    const protocol::application_payload_t payload{
      "DrainPing", "application/json", {std::uint8_t{'{'}, std::uint8_t{'}'}}};

    // Case A: real app_t::shutdown() calls begin_drain() synchronously before
    // run_shared_shutdown() can publish Draining descriptors, so unsent
    // requests across all nodes are cancelled while publication is still blocked.
    {
        auto context = std::make_shared<zlink::context_t> ();
        auto reg0 =
          zlink::framework::test::runtime_failure_fixture<detail::mesh_node_builder_state_t> (
            "drain-host-mesh-0");
        auto reg1 =
          zlink::framework::test::runtime_failure_fixture<detail::mesh_node_builder_state_t> (
            "drain-host-mesh-1");
        reg0->routing_id = zlink::routing_id_t::from ("drain-host-0");
        reg1->routing_id = zlink::routing_id_t::from ("drain-host-1");
        reg0->core_context = context;
        reg1->core_context = context;
        zlink::framework::serializer_registry_t serializers;
        auto service = std::make_unique<runtime::mesh_node_host_service_t> (
          reg0->spot_state->runtime_failures (),
          std::vector<std::shared_ptr<detail::mesh_node_builder_state_t>>{reg0, reg1}, serializers);
        const auto node0 = service->nodes ().at (0);
        const auto node1 = service->nodes ().at (1);
        auto blocker = std::make_unique<blocking_seal_service_t> ();
        auto *blocker_ptr = blocker.get ();

        auto app = zlink::framework::app_t::create ();
        app.add_hosted_service (std::move (service));
        app.add_hosted_service (std::move (blocker));

        std::thread host_thread ([&] { (void) app.run (0, nullptr); });
        seal_release_guard_t release_guard{blocker_ptr};
        assert (blocker_ptr->wait_started (2s));

        auto connected_opts0 = make_options ('u');
        connected_opts0.descriptor.mesh_name = "drain-host-mesh-0";
        auto connected_opts1 = make_options ('v');
        connected_opts1.descriptor.mesh_name = "drain-host-mesh-1";
        mesh::raw_mesh_node_owner_t target (make_options ('z'), context);
        mesh::raw_mesh_node_owner_t connected_target0 (std::move (connected_opts0), context);
        mesh::raw_mesh_node_owner_t connected_target1 (std::move (connected_opts1), context);
        target.start ();
        connected_target0.start ();
        connected_target1.start ();
        const auto remote = target.topology ().local_descriptor ();
        const auto connected_remote0 = connected_target0.topology ().local_descriptor ();
        const auto connected_remote1 = connected_target1.topology ().local_descriptor ();

        auto &owner0 = node0->native_node ().transport ();
        auto &owner1 = node1->native_node ().transport ();
        owner0.expect_peer (remote);
        owner1.expect_peer (remote);
        assert (owner0.connect_peer (connected_target0.endpoint (), connected_remote0));
        assert (owner1.connect_peer (connected_target1.endpoint (), connected_remote1));
        wait_until (
          [&] {
              const auto p0 = owner0.topology ().peers ();
              const auto p1 = owner1.topology ().peers ();
              const auto t0 = connected_target0.topology ().peers ();
              const auto t1 = connected_target1.topology ().peers ();
              return p0.size () == 1 && p0.front ().ready && p1.size () == 1 && p1.front ().ready
                     && t0.size () == 1 && t0.front ().ready && t1.size () == 1
                     && t1.front ().ready;
          },
          [&] {
              pump_node (connected_target0);
              pump_node (connected_target1);
          });

        auto term0 = std::make_shared<recorded_terminal_t> ();
        auto term1 = std::make_shared<recorded_terminal_t> ();
        auto req0 = owner0.request_to_node (
          remote.node_routing_id, payload, 15s,
          [term0] (foundation::operation_terminal_t terminal, auto) { term0->record (terminal); });
        auto req1 = owner1.request_to_node (
          remote.node_routing_id, payload, 15s,
          [term1] (foundation::operation_terminal_t terminal, auto) { term1->record (terminal); });
        wait_until (
          [&] {
              return owner0.pending_operation_count () == 1u
                     && owner1.pending_operation_count () == 1u;
          },
          [] {});

        auto shutdown_task = app.shutdown (15s);
        assert (blocker_ptr->wait_seal_entered (2s));
        assert (!shutdown_task.await_ready ());

        // Descriptor publication has not run yet, but begin_drain() already
        // sealed and cancelled unsent requests on every node.
        assert (owner0.topology ().local_descriptor ().state
                != mesh::service_node_state_t::draining);
        assert (owner1.topology ().local_descriptor ().state
                != mesh::service_node_state_t::draining);
        wait_terminal (term0);
        wait_terminal (term1);
        assert (term0->terminal == foundation::operation_terminal_t::shutdown);
        assert (term1->terminal == foundation::operation_terminal_t::shutdown);
        assert (owner0.pending_operation_count () == 0u);
        assert (owner1.pending_operation_count () == 0u);
        assert (
          !target.mailbox ().try_claim (mesh::service_mailbox_domain_t::application, 1, 4096));

        // Even for actively connected peers, requests submitted after begin_drain()
        // must fail immediately with shutdown and transmit zero packets.
        auto connected_term0 = std::make_shared<recorded_terminal_t> ();
        auto connected_term1 = std::make_shared<recorded_terminal_t> ();
        auto connected_req0 =
          owner0.request_to_node (connected_remote0.node_routing_id, payload, 15s,
                                  [connected_term0] (foundation::operation_terminal_t terminal,
                                                     auto) { connected_term0->record (terminal); });
        auto connected_req1 =
          owner1.request_to_node (connected_remote1.node_routing_id, payload, 15s,
                                  [connected_term1] (foundation::operation_terminal_t terminal,
                                                     auto) { connected_term1->record (terminal); });
        wait_terminal (connected_term0);
        wait_terminal (connected_term1);
        assert (connected_term0->terminal == foundation::operation_terminal_t::shutdown);
        assert (connected_term1->terminal == foundation::operation_terminal_t::shutdown);
        pump_node (connected_target0);
        pump_node (connected_target1);
        assert (!connected_target0.mailbox ().try_claim (
          mesh::service_mailbox_domain_t::application, 1, 4096));
        assert (!connected_target1.mailbox ().try_claim (
          mesh::service_mailbox_domain_t::application, 1, 4096));

        release_guard.release ();
        const auto stopped = shutdown_task.result_for (5s);
        assert (stopped && *stopped);
        host_thread.join ();
        (void) req0.result_for (2s);
        (void) req1.result_for (2s);
        (void) connected_req0.result_for (2s);
        (void) connected_req1.result_for (2s);
        assert (
          !target.mailbox ().try_claim (mesh::service_mailbox_domain_t::application, 1, 4096));
        assert (!connected_target0.mailbox ().try_claim (
          mesh::service_mailbox_domain_t::application, 1, 4096));
        assert (!connected_target1.mailbox ().try_claim (
          mesh::service_mailbox_domain_t::application, 1, 4096));
        connected_target0.close ();
        connected_target1.close ();
        target.close ();
    }

    // Case B: node0 publish_draining() exception must not prevent node1 from
    // cancelling unsent requests or publishing draining state.
    {
        auto context = std::make_shared<zlink::context_t> ();
        auto reg0 =
          zlink::framework::test::runtime_failure_fixture<detail::mesh_node_builder_state_t> (
            "drain-err-mesh-0");
        auto reg1 =
          zlink::framework::test::runtime_failure_fixture<detail::mesh_node_builder_state_t> (
            "drain-err-mesh-1");
        reg0->routing_id = zlink::routing_id_t::from ("drain-err-0");
        reg1->routing_id = zlink::routing_id_t::from ("drain-err-1");
        reg0->core_context = context;
        reg1->core_context = context;
        zlink::framework::serializer_registry_t serializers;
        runtime::mesh_node_host_service_t service (reg0->spot_state->runtime_failures (),
                                                   {reg0, reg1}, serializers);
        const auto node0 = service.nodes ().at (0);
        const auto node1 = service.nodes ().at (1);
        node0->start ().result ().value ();
        node1->start ().result ().value ();

        auto &owner0 = node0->native_node ().transport ();
        auto &owner1 = node1->native_node ().transport ();
        auto remote = make_descriptor ('y', "tcp://127.0.0.1:1");
        remote.lifecycle_generation = 2;
        owner0.expect_peer (remote);
        owner1.expect_peer (remote);

        auto term0 = std::make_shared<recorded_terminal_t> ();
        auto term1 = std::make_shared<recorded_terminal_t> ();
        auto req0 = owner0.request_to_node (
          remote.node_routing_id, payload, 15s,
          [term0] (foundation::operation_terminal_t terminal, auto) { term0->record (terminal); });
        auto req1 = owner1.request_to_node (
          remote.node_routing_id, payload, 15s,
          [term1] (foundation::operation_terminal_t terminal, auto) { term1->record (terminal); });
        wait_until (
          [&] {
              return owner0.pending_operation_count () == 1u
                     && owner1.pending_operation_count () == 1u;
          },
          [] {});

        // Exhaust node0 descriptor revision so publish_draining() throws overflow_error.
        (void) owner0.publish_descriptor_update ([] (mesh::service_node_descriptor_t &descriptor) {
            descriptor.descriptor_revision = std::numeric_limits<std::uint64_t>::max ();
        });

        assert (!service.publish_descriptor_state (
          zlink::framework::framework_runtime_state_t::draining));
        wait_terminal (term0);
        wait_terminal (term1);
        assert (term0->terminal == foundation::operation_terminal_t::shutdown);
        assert (term1->terminal == foundation::operation_terminal_t::shutdown);
        assert (owner1.topology ().local_descriptor ().state
                == mesh::service_node_state_t::draining);
        (void) req0.result_for (2s);
        (void) req1.result_for (2s);
        service.stop ();
    }
}

class held_actor_lookup_store_t final : public runtime::in_memory_location_repository_t
{
  public:
    explicit held_actor_lookup_store_t (bool hold_lease) : _hold_lease (hold_lease) {}

    zlink::framework::task_t<zlink::framework::authority_read_result_t>
    read_authority_core (zlink::framework::authority_key_t key,
                         zlink::framework::location_store_cancellation_t cancellation) override
    {
        authority_calls.fetch_add (1, std::memory_order_release);
        if (return_missing_on_next_authority.load (std::memory_order_acquire)) {
            return zlink::framework::task_t<zlink::framework::authority_read_result_t> (
              zlink::framework::result_t<zlink::framework::authority_read_result_t>::success (
                zlink::framework::authority_missing_t{std::chrono::system_clock::now ()}));
        }
        if (!_hold_lease) {
            return held_authority.task ();
        }
        return runtime::in_memory_location_repository_t::read_authority_core (
          std::move (key), std::move (cancellation));
    }

    zlink::framework::task_t<zlink::framework::owner_lease_read_result_t>
    read_owner_lease (std::string owner_id,
                      zlink::framework::location_store_cancellation_t cancellation) override
    {
        lease_calls.fetch_add (1, std::memory_order_release);
        if (_hold_lease) {
            return held_lease.task ();
        }
        return runtime::in_memory_location_repository_t::read_owner_lease (
          std::move (owner_id), std::move (cancellation));
    }

    std::atomic_int authority_calls{0};
    std::atomic_int lease_calls{0};
    std::atomic_bool return_missing_on_next_authority{false};
    zlink::framework::task_completion_source_t<zlink::framework::authority_read_result_t>
      held_authority;
    zlink::framework::task_completion_source_t<zlink::framework::owner_lease_read_result_t>
      held_lease;

  private:
    bool _hold_lease;
};

void publish_actor_placement_node (runtime::in_memory_location_repository_t &store,
                                   const zlink::framework::object_creation_target_t &placement,
                                   std::string stable_type = "probe")
{
    zlink::framework::mesh_node_descriptor_t descriptor{
      .mesh_name = placement.mesh_name,
      .rid = zlink::routing_id_t::from (std::string (placement.node_rid.value ())),
      .lifecycle_generation = placement.node_lifecycle_generation,
      .descriptor_revision = 1,
      .endpoint = "tcp://127.0.0.1:1",
      .application_version = 1,
      .object_capabilities = {{.object_kind = zlink::framework::placement_object_kind_t::actor,
                               .stable_type = std::move (stable_type),
                               .policy = zlink::framework::maintenance_policy_kind_t::recreate}},
      .object_role = zlink::framework::object_role_t::server,
      .placement_weight = 100,
      .capacity = {.actors = {.limit = 4}},
      .activation_concurrency = {.limit = 4},
      .state = zlink::framework::framework_runtime_state_t::serving,
      .security_identity = "test",
      .owner_id = placement.owner.owner_id,
      .lease_generation = placement.owner.lease_generation};
    assert (
      store.update_mesh_node (descriptor, zlink::framework::location_write_intent_t::new_claim)
        .result ()
        .value ()
        .status
      == zlink::framework::location_write_status_t::stored);
}

void verify_actor_client_lookup_cancelled_on_drain (bool hold_lease)
{
    auto context = std::make_shared<zlink::context_t> ();
    auto reg = zlink::framework::test::runtime_failure_fixture<detail::mesh_node_builder_state_t> (
      "actor-lookup-mesh");
    reg->routing_id = zlink::routing_id_t::from ("actor-lookup-src");
    reg->core_context = context;
    zlink::framework::serializer_registry_t serializers;
    runtime::mesh_node_host_service_t service (reg->spot_state->runtime_failures (), {reg},
                                               serializers);
    const auto source = service.nodes ().front ();
    source->start ().result ().value ();

    mesh::raw_mesh_node_owner_t target (make_options ('w'), context);
    target.start ();
    const auto remote = target.topology ().local_descriptor ();
    const auto target_rid = zlink::routing_id_t::from (remote.node_routing_id);

    held_actor_lookup_store_t store (hold_lease);
    const auto owner = std::get<zlink::framework::owner_lease_claimed_t> (
                         store.claim_owner_lease ("owner-w", 30s).result ().value ())
                         .token;
    const zlink::framework::object_creation_key_t key{
      zlink::framework::placement_object_kind_t::actor, "actor-held-lookup"};
    const zlink::framework::object_creation_target_t placement{
      "actor-lookup-mesh", zlink::framework::node_rid_t::from_string (target_rid.to_string ()),
      remote.lifecycle_generation, owner};
    publish_actor_placement_node (store, placement);
    const auto reserved = std::get<zlink::framework::object_reserved_t> (
      store
        .reserve ({.key = key,
                   .intent = {.stable_type = "probe"},
                   .target = placement,
                   .capacity_bundle = {.actor_slots = 1}})
        .result ()
        .value ());
    const auto payload =
      runtime::encode_actor_authority_payload (runtime::actor_authority_payload_t{
        .stable_type = "probe",
        .actor_id = key.global_id,
        .current_spot_id = "entry-w",
        .current_spot_generation = remote.lifecycle_generation,
        .current_spot_kind = runtime::actor_authority_spot_kind_t::entry,
        .owner_id = owner.owner_id,
        .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
        .mesh_name = placement.mesh_name,
        .node_rid = placement.node_rid,
        .node_generation = remote.lifecycle_generation});
    assert (std::holds_alternative<zlink::framework::object_committed_t> (
      store.commit ({key, reserved.fence, payload}).result ().value ()));

    const auto saved_authority = store
                                   .in_memory_location_repository_t::read_authority_core (
                                     runtime::actor_authority_key (key.global_id), {})
                                   .result ()
                                   .value ();
    const auto saved_lease =
      store.in_memory_location_repository_t::read_owner_lease (owner.owner_id, {})
        .result ()
        .value ();

    zlink::framework::location_options_t options;
    options.owner_lease_fencing_margin = 1s;
    options.route_cache_max_age = 10s;
    runtime::live_location_reader_t locations (store, options);
    auto client = runtime::make_actor_client (locations, serializers, {source}, {}, options);
    const std::weak_ptr<zlink::framework::actor_client_t> weak_client = client;

    std::atomic_int observe_calls{0};
    std::atomic_int observe_route_calls{0};
    if (!hold_lease) {
        auto access = std::make_shared<zlink::framework::location_repository_t::access_t> ();
        access->observe = [&] (zlink::framework::authority_key_t,
                               zlink::framework::authority_snapshot_t) {
            observe_calls.fetch_add (1, std::memory_order_release);
        };
        access->observe_route = [&] (zlink::framework::authority_key_t, std::optional<std::string>,
                                     std::optional<std::uint64_t>) {
            observe_route_calls.fetch_add (1, std::memory_order_release);
        };
        store.configure_access (std::move (access));
    }

    zlink::framework::actor_request_call_t request (
      *client, zlink::framework::actor_id_t (key.global_id), "Echo",
      zlink::framework::message_t::from (std::string ("hi")));
    auto pending = request.timeout (15s).async<std::string> ();

    wait_until (
      [&] {
          return hold_lease ? store.lease_calls.load (std::memory_order_acquire) == 1
                            : store.authority_calls.load (std::memory_order_acquire) == 1;
      },
      [] {});
    assert (!pending.await_ready ());

    service.begin_drain (std::chrono::steady_clock::now () + 15s);

    // Must settle with shutting_down BEFORE the held lookup is released.
    const auto settled = pending.result_for (2s);
    assert (settled && !*settled);
    assert (settled->error_kind () == zlink::framework::framework_error_kind_t::shutting_down);

    // Releasing the lookup afterwards must never trigger follow-up Store calls,
    // invoke repository observers, populate the route cache, or send remotely.
    store.return_missing_on_next_authority.store (true, std::memory_order_release);
    if (hold_lease) {
        store.held_lease.complete (
          zlink::framework::result_t<zlink::framework::owner_lease_read_result_t>::success (
            saved_lease));
    } else {
        store.held_authority.complete (
          zlink::framework::result_t<zlink::framework::authority_read_result_t>::success (
            saved_authority));
    }

    // Wait for the cancelled resolve_actor coroutine to release its shared_from_this()
    // before asserting that no late observer notification or route-cache write occurred.
    wait_until ([&] { return client.use_count () == 1; }, [] {});
    if (!hold_lease) {
        assert (observe_calls.load (std::memory_order_acquire) == 0);
        assert (observe_route_calls.load (std::memory_order_acquire) == 0);
        store.configure_access ({});
    }
    assert (!runtime::actor_client_test_access_t::cached (*client, key.global_id));

    zlink::framework::actor_send_call_t probe_send (
      *client, zlink::framework::actor_id_t (key.global_id), "Probe",
      zlink::framework::message_t::from (std::string ("probe")));
    const auto probe = probe_send.async ().result_for (2s);
    assert (probe && !*probe);
    assert (probe->error_kind () == zlink::framework::framework_error_kind_t::not_found);
    assert (store.authority_calls.load (std::memory_order_acquire) == 2);

    wait_until ([&] { return client.use_count () == 1; }, [] {});
    assert (!runtime::actor_client_test_access_t::cached (*client, key.global_id));
    client.reset ();
    wait_until ([&] { return weak_client.expired (); }, [] {});

    assert (store.lease_calls.load (std::memory_order_acquire) == (hold_lease ? 1 : 0));
    assert (source->native_node ().transport ().pending_operation_count () == 0u);
    assert (!target.mailbox ().try_claim (mesh::service_mailbox_domain_t::application, 1, 4096));

    service.stop ();
    target.close ();
}

void verify_actor_client_authority_completed_before_drain_destroys_reader ()
{
    auto context = std::make_shared<zlink::context_t> ();
    auto reg = zlink::framework::test::runtime_failure_fixture<detail::mesh_node_builder_state_t> (
      "actor-lookup-race-mesh");
    reg->routing_id = zlink::routing_id_t::from ("actor-lookup-race-src");
    reg->core_context = context;
    zlink::framework::serializer_registry_t serializers;
    runtime::mesh_node_host_service_t service (reg->spot_state->runtime_failures (), {reg},
                                               serializers);
    const auto source = service.nodes ().front ();
    source->start ().result ().value ();

    mesh::raw_mesh_node_owner_t target (make_options ('r'), context);
    target.start ();
    const auto remote = target.topology ().local_descriptor ();
    const auto target_rid = zlink::routing_id_t::from (remote.node_routing_id);

    held_actor_lookup_store_t store (false);
    const auto owner = std::get<zlink::framework::owner_lease_claimed_t> (
                         store.claim_owner_lease ("owner-r", 30s).result ().value ())
                         .token;
    const zlink::framework::object_creation_key_t key{
      zlink::framework::placement_object_kind_t::actor, "actor-authority-race"};
    const zlink::framework::object_creation_target_t placement{
      "actor-lookup-race-mesh", zlink::framework::node_rid_t::from_string (target_rid.to_string ()),
      remote.lifecycle_generation, owner};
    publish_actor_placement_node (store, placement);
    const auto reserved = std::get<zlink::framework::object_reserved_t> (
      store
        .reserve ({.key = key,
                   .intent = {.stable_type = "probe"},
                   .target = placement,
                   .capacity_bundle = {.actor_slots = 1}})
        .result ()
        .value ());
    const auto payload =
      runtime::encode_actor_authority_payload (runtime::actor_authority_payload_t{
        .stable_type = "probe",
        .actor_id = key.global_id,
        .current_spot_id = "entry-r",
        .current_spot_generation = remote.lifecycle_generation,
        .current_spot_kind = runtime::actor_authority_spot_kind_t::entry,
        .owner_id = owner.owner_id,
        .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
        .mesh_name = placement.mesh_name,
        .node_rid = placement.node_rid,
        .node_generation = remote.lifecycle_generation});
    assert (std::holds_alternative<zlink::framework::object_committed_t> (
      store.commit ({key, reserved.fence, payload}).result ().value ()));

    const auto saved_authority = store
                                   .in_memory_location_repository_t::read_authority_core (
                                     runtime::actor_authority_key (key.global_id), {})
                                   .result ()
                                   .value ();

    zlink::framework::location_options_t options;
    options.owner_lease_fencing_margin = 1s;
    options.route_cache_max_age = 10s;
    auto locations = std::make_unique<runtime::live_location_reader_t> (store, options);
    auto client = runtime::make_actor_client (*locations, serializers, {source}, {}, options);
    const std::weak_ptr<zlink::framework::actor_client_t> weak_client = client;

    std::mutex hook_mutex;
    std::condition_variable hook_changed;
    bool hook_entered = false;
    bool hook_release = false;
    bool hook_exited = false;
    bool hook_timed_out = false;
    auto release_hook = [&] {
        std::lock_guard lock (hook_mutex);
        hook_release = true;
        hook_changed.notify_all ();
    };
    struct hook_guard_t
    {
        std::function<void ()> release;
        ~hook_guard_t () { release (); }
    } hook_guard{release_hook};

    runtime::actor_client_test_access_t::set_after_authority_hook (*client, [&] {
        std::unique_lock lock (hook_mutex);
        hook_entered = true;
        hook_changed.notify_all ();
        if (!hook_changed.wait_for (lock, 5s, [&] { return hook_release; }))
            hook_timed_out = true;
        hook_exited = true;
    });

    zlink::framework::actor_request_call_t request (
      *client, zlink::framework::actor_id_t (key.global_id), "Echo",
      zlink::framework::message_t::from (std::string ("hi")));
    auto pending = request.timeout (15s).async<std::string> ();

    wait_until ([&] { return store.authority_calls.load (std::memory_order_acquire) == 1; }, [] {});

    // Complete authority before cancellation so resolve_actor passes the post-authority
    // cancellation check and pauses before the owner lease read.
    std::thread completer ([&] {
        store.held_authority.complete (
          zlink::framework::result_t<zlink::framework::authority_read_result_t>::success (
            saved_authority));
    });
    {
        std::unique_lock lock (hook_mutex);
        assert (hook_changed.wait_for (lock, 2s, [&] { return hook_entered; }));
    }

    // Drain cancels the lookup, settles the request, and destroys the reader
    // while resolve_actor is still paused before the follow-up lease submission.
    service.begin_drain (std::chrono::steady_clock::now () + 15s);
    const auto settled = pending.result_for (2s);
    assert (settled && !*settled);
    assert (settled->error_kind () == zlink::framework::framework_error_kind_t::shutting_down);
    locations.reset ();

    {
        std::lock_guard lock (hook_mutex);
        assert (!hook_exited);
        assert (!hook_timed_out);
        hook_release = true;
        hook_changed.notify_all ();
    }
    completer.join ();

    wait_until ([&] { return client.use_count () == 1; }, [] {});
    assert (!runtime::actor_client_test_access_t::cached (*client, key.global_id));
    client.reset ();
    wait_until ([&] { return weak_client.expired (); }, [] {});

    assert (store.authority_calls.load (std::memory_order_acquire) == 1);
    assert (store.lease_calls.load (std::memory_order_acquire) == 0);
    assert (source->native_node ().transport ().pending_operation_count () == 0u);
    assert (!target.mailbox ().try_claim (mesh::service_mailbox_domain_t::application, 1, 4096));

    service.stop ();
    target.close ();
}

void verify_read_authority_skips_detached_and_replaced_observers (bool replace_access)
{
    held_actor_lookup_store_t store (false);
    const auto owner = std::get<zlink::framework::owner_lease_claimed_t> (
                         store.claim_owner_lease ("owner-obs", 30s).result ().value ())
                         .token;
    const zlink::framework::object_creation_key_t key{
      zlink::framework::placement_object_kind_t::actor,
      replace_access ? "actor-obs-replace" : "actor-obs-detach"};
    const zlink::framework::object_creation_target_t placement{
      "obs-mesh", zlink::framework::node_rid_t::from_string ("obs-node"), 1, owner};
    publish_actor_placement_node (store, placement);
    const auto reserved = std::get<zlink::framework::object_reserved_t> (
      store
        .reserve ({.key = key,
                   .intent = {.stable_type = "probe"},
                   .target = placement,
                   .capacity_bundle = {.actor_slots = 1}})
        .result ()
        .value ());
    const auto payload =
      runtime::encode_actor_authority_payload (runtime::actor_authority_payload_t{
        .stable_type = "probe",
        .actor_id = key.global_id,
        .current_spot_id = "entry-obs",
        .current_spot_generation = 1,
        .current_spot_kind = runtime::actor_authority_spot_kind_t::entry,
        .owner_id = owner.owner_id,
        .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
        .mesh_name = placement.mesh_name,
        .node_rid = placement.node_rid,
        .node_generation = 1});
    assert (std::holds_alternative<zlink::framework::object_committed_t> (
      store.commit ({key, reserved.fence, payload}).result ().value ()));

    const auto authority_key = runtime::actor_authority_key (key.global_id);
    const auto saved_authority =
      store.in_memory_location_repository_t::read_authority_core (authority_key, {})
        .result ()
        .value ();
    assert (std::holds_alternative<zlink::framework::authority_snapshot_t> (saved_authority));

    std::atomic_int a_observe_calls{0};
    std::atomic_int a_observe_route_calls{0};
    auto access_a = std::make_shared<zlink::framework::location_repository_t::access_t> ();
    access_a->observe = [&] (zlink::framework::authority_key_t,
                             zlink::framework::authority_snapshot_t) {
        a_observe_calls.fetch_add (1, std::memory_order_release);
    };
    access_a->observe_route = [&] (zlink::framework::authority_key_t, std::optional<std::string>,
                                   std::optional<std::uint64_t>) {
        a_observe_route_calls.fetch_add (1, std::memory_order_release);
    };
    const std::weak_ptr<const zlink::framework::location_repository_t::access_t> weak_a = access_a;
    store.configure_access (std::move (access_a));

    auto pending = store.read_authority (authority_key);
    wait_until ([&] { return store.authority_calls.load (std::memory_order_acquire) == 1; }, [] {});
    assert (!pending.await_ready ());

    std::atomic_int b_observe_calls{0};
    std::atomic_int b_observe_route_calls{0};
    if (replace_access) {
        auto access_b = std::make_shared<zlink::framework::location_repository_t::access_t> ();
        access_b->observe = [&] (zlink::framework::authority_key_t,
                                 zlink::framework::authority_snapshot_t) {
            b_observe_calls.fetch_add (1, std::memory_order_release);
        };
        access_b->observe_route = [&] (zlink::framework::authority_key_t,
                                       std::optional<std::string>, std::optional<std::uint64_t>) {
            b_observe_route_calls.fetch_add (1, std::memory_order_release);
        };
        store.configure_access (std::move (access_b));
    } else {
        store.configure_access ({});
    }
    assert (weak_a.expired ());

    store.held_authority.complete (
      zlink::framework::result_t<zlink::framework::authority_read_result_t>::success (
        saved_authority));
    const auto result = pending.result_for (2s);
    assert (result && *result);
    assert (std::holds_alternative<zlink::framework::authority_snapshot_t> (result->value ()));
    assert (a_observe_calls.load (std::memory_order_acquire) == 0);
    assert (a_observe_route_calls.load (std::memory_order_acquire) == 0);
    if (replace_access) {
        assert (b_observe_calls.load (std::memory_order_acquire) == 0);
        assert (b_observe_route_calls.load (std::memory_order_acquire) == 0);
        store.configure_access ({});
    }
}

class immediate_authority_store_t final : public runtime::in_memory_location_repository_t
{
  public:
    void set_immediate_authority (zlink::framework::authority_read_result_t result)
    {
        _immediate_authority = std::move (result);
    }

    zlink::framework::task_t<zlink::framework::authority_read_result_t>
    read_authority_core (zlink::framework::authority_key_t key,
                         zlink::framework::location_store_cancellation_t cancellation) override
    {
        if (_immediate_authority) {
            return zlink::framework::task_t<zlink::framework::authority_read_result_t> (
              zlink::framework::result_t<zlink::framework::authority_read_result_t>::success (
                *_immediate_authority));
        }
        return runtime::in_memory_location_repository_t::read_authority_core (
          std::move (key), std::move (cancellation));
    }

  private:
    std::optional<zlink::framework::authority_read_result_t> _immediate_authority;
};

std::pair<zlink::framework::authority_key_t, zlink::framework::authority_read_result_t>
seed_actor_authority (runtime::in_memory_location_repository_t &store, const std::string &actor_id)
{
    const auto owner = std::get<zlink::framework::owner_lease_claimed_t> (
                         store.claim_owner_lease ("owner-" + actor_id, 30s).result ().value ())
                         .token;
    const zlink::framework::object_creation_key_t key{
      zlink::framework::placement_object_kind_t::actor, actor_id};
    const zlink::framework::object_creation_target_t placement{
      "obs-mesh", zlink::framework::node_rid_t::from_string ("obs-node"), 1, owner};
    publish_actor_placement_node (store, placement);
    const auto reserved = std::get<zlink::framework::object_reserved_t> (
      store
        .reserve ({.key = key,
                   .intent = {.stable_type = "probe"},
                   .target = placement,
                   .capacity_bundle = {.actor_slots = 1}})
        .result ()
        .value ());
    const auto payload =
      runtime::encode_actor_authority_payload (runtime::actor_authority_payload_t{
        .stable_type = "probe",
        .actor_id = key.global_id,
        .current_spot_id = "entry-obs",
        .current_spot_generation = 1,
        .current_spot_kind = runtime::actor_authority_spot_kind_t::entry,
        .owner_id = owner.owner_id,
        .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
        .mesh_name = placement.mesh_name,
        .node_rid = placement.node_rid,
        .node_generation = 1});
    assert (std::holds_alternative<zlink::framework::object_committed_t> (
      store.commit ({key, reserved.fence, payload}).result ().value ()));

    const auto authority_key = runtime::actor_authority_key (key.global_id);
    const auto saved_authority =
      store.in_memory_location_repository_t::read_authority_core (authority_key, {})
        .result ()
        .value ();
    assert (std::holds_alternative<zlink::framework::authority_snapshot_t> (saved_authority));
    return {authority_key, saved_authority};
}

void verify_read_authority_notifies_active_observer ()
{
    immediate_authority_store_t store;
    const auto [authority_key, saved_authority] = seed_actor_authority (store, "actor-obs-active");
    store.set_immediate_authority (saved_authority);

    std::atomic_int observe_route_calls{0};
    std::atomic_int observe_calls{0};
    auto access = std::make_shared<zlink::framework::location_repository_t::access_t> ();
    access->observe_route = [&] (zlink::framework::authority_key_t, std::optional<std::string>,
                                 std::optional<std::uint64_t>) {
        observe_route_calls.fetch_add (1, std::memory_order_release);
    };
    access->observe = [&] (zlink::framework::authority_key_t,
                           zlink::framework::authority_snapshot_t) {
        observe_calls.fetch_add (1, std::memory_order_release);
    };
    store.configure_access (std::move (access));

    const auto result = store.read_authority (authority_key).result_for (2s);
    assert (result && *result);
    assert (std::holds_alternative<zlink::framework::authority_snapshot_t> (result->value ()));
    assert (observe_route_calls.load (std::memory_order_acquire) == 1);
    assert (observe_calls.load (std::memory_order_acquire) == 1);
    store.configure_access ({});
}

void verify_read_authority_reentrant_configure_access (bool replace_access)
{
    immediate_authority_store_t store;
    const auto [authority_key, saved_authority] = seed_actor_authority (
      store, replace_access ? "actor-obs-reenter-replace" : "actor-obs-reenter-detach");
    store.set_immediate_authority (saved_authority);

    std::atomic_int a_observe_route_calls{0};
    std::atomic_int a_observe_calls{0};
    std::atomic_int b_observe_route_calls{0};
    std::atomic_int b_observe_calls{0};
    std::atomic_bool configure_returned{false};
    std::weak_ptr<const zlink::framework::location_repository_t::access_t> weak_a;

    auto access_a = std::make_shared<zlink::framework::location_repository_t::access_t> ();
    weak_a = access_a;
    access_a->observe_route = [&] (zlink::framework::authority_key_t, std::optional<std::string>,
                                   std::optional<std::uint64_t>) {
        a_observe_route_calls.fetch_add (1, std::memory_order_release);
        if (replace_access) {
            auto access_b = std::make_shared<zlink::framework::location_repository_t::access_t> ();
            access_b->observe_route = [&] (zlink::framework::authority_key_t,
                                           std::optional<std::string>,
                                           std::optional<std::uint64_t>) {
                b_observe_route_calls.fetch_add (1, std::memory_order_release);
            };
            access_b->observe = [&] (zlink::framework::authority_key_t,
                                     zlink::framework::authority_snapshot_t) {
                b_observe_calls.fetch_add (1, std::memory_order_release);
            };
            store.configure_access (std::move (access_b));
        } else {
            store.configure_access ({});
        }
        assert (!weak_a.expired ());
        configure_returned.store (true, std::memory_order_release);
    };
    access_a->observe = [&] (zlink::framework::authority_key_t,
                             zlink::framework::authority_snapshot_t) {
        a_observe_calls.fetch_add (1, std::memory_order_release);
    };
    store.configure_access (std::move (access_a));

    std::mutex done_mutex;
    std::condition_variable done_cv;
    bool done = false;
    std::thread worker ([&] {
        const auto result = store.read_authority (authority_key).result_for (2s);
        assert (result && *result);
        assert (std::holds_alternative<zlink::framework::authority_snapshot_t> (result->value ()));
        {
            std::lock_guard lock (done_mutex);
            done = true;
        }
        done_cv.notify_all ();
    });
    {
        std::unique_lock lock (done_mutex);
        assert (done_cv.wait_for (lock, 2s, [&] { return done; }));
    }
    worker.join ();

    assert (configure_returned.load (std::memory_order_acquire));
    assert (a_observe_route_calls.load (std::memory_order_acquire) == 1);
    assert (a_observe_calls.load (std::memory_order_acquire) == 0);
    assert (b_observe_route_calls.load (std::memory_order_acquire) == 0);
    assert (b_observe_calls.load (std::memory_order_acquire) == 0);
    assert (weak_a.expired ());
    if (replace_access)
        store.configure_access ({});
}

void verify_configure_access_waits_only_for_previous_registration ()
{
    immediate_authority_store_t store;
    const auto [authority_key, saved_authority] =
      seed_actor_authority (store, "actor-obs-generation-wait");
    store.set_immediate_authority (saved_authority);

    std::mutex a_mutex;
    std::condition_variable a_cv;
    bool a_entered = false;
    bool a_release = false;

    std::mutex b_mutex;
    std::condition_variable b_cv;
    bool b_entered = false;
    bool b_release = false;
    bool b_exited = false;

    std::mutex cfg_mutex;
    std::condition_variable cfg_cv;
    bool cfg_started = false;
    bool cfg_returned = false;

    struct release_guard_t
    {
        std::mutex *a_mutex;
        std::condition_variable *a_cv;
        bool *a_release;
        std::mutex *b_mutex;
        std::condition_variable *b_cv;
        bool *b_release;
        ~release_guard_t ()
        {
            {
                std::lock_guard lock (*a_mutex);
                *a_release = true;
            }
            a_cv->notify_all ();
            {
                std::lock_guard lock (*b_mutex);
                *b_release = true;
            }
            b_cv->notify_all ();
        }
    } release_guard{&a_mutex, &a_cv, &a_release, &b_mutex, &b_cv, &b_release};

    std::atomic_int a_observe_calls{0};
    std::atomic_int b_observe_route_calls{0};
    std::atomic_int b_observe_calls{0};
    std::atomic_bool b_published{false};

    auto access_a = std::make_shared<zlink::framework::location_repository_t::access_t> ();
    const std::weak_ptr<const zlink::framework::location_repository_t::access_t> weak_a = access_a;
    access_a->observe_route = [&] (zlink::framework::authority_key_t, std::optional<std::string>,
                                   std::optional<std::uint64_t>) {
        std::unique_lock lock (a_mutex);
        a_entered = true;
        a_cv.notify_all ();
        assert (a_cv.wait_for (lock, 5s, [&] { return a_release; }));
    };
    access_a->observe = [&] (zlink::framework::authority_key_t,
                             zlink::framework::authority_snapshot_t) {
        a_observe_calls.fetch_add (1, std::memory_order_release);
    };
    store.configure_access (std::move (access_a));

    auto access_b = std::make_shared<zlink::framework::location_repository_t::access_t> ();
    access_b->admit = [&] {
        b_published.store (true, std::memory_order_release);
        return true;
    };
    access_b->observe_route = [&] (zlink::framework::authority_key_t, std::optional<std::string>,
                                   std::optional<std::uint64_t>) {
        b_observe_route_calls.fetch_add (1, std::memory_order_release);
        std::unique_lock lock (b_mutex);
        b_entered = true;
        b_cv.notify_all ();
        assert (b_cv.wait_for (lock, 5s, [&] { return b_release; }));
        b_exited = true;
    };
    access_b->observe = [&] (zlink::framework::authority_key_t,
                             zlink::framework::authority_snapshot_t) {
        b_observe_calls.fetch_add (1, std::memory_order_release);
    };

    std::thread thread_a ([&] {
        const auto result = store.read_authority (authority_key).result_for (5s);
        assert (result && *result);
        assert (std::holds_alternative<zlink::framework::authority_snapshot_t> (result->value ()));
    });
    {
        std::unique_lock lock (a_mutex);
        assert (a_cv.wait_for (lock, 2s, [&] { return a_entered; }));
    }

    std::thread thread_cfg ([&] {
        {
            std::lock_guard lock (cfg_mutex);
            cfg_started = true;
        }
        cfg_cv.notify_all ();
        store.configure_access (access_b);
        {
            std::lock_guard lock (cfg_mutex);
            cfg_returned = true;
        }
        cfg_cv.notify_all ();
    });
    {
        std::unique_lock lock (cfg_mutex);
        assert (cfg_cv.wait_for (lock, 2s, [&] { return cfg_started; }));
    }

    // Confirm registration B is already published while configure_access (B) waits on A.
    wait_until (
      [&] {
          const auto page = store.list_mesh_nodes ("obs-mesh").result_for (1s);
          assert (page && *page);
          return b_published.load (std::memory_order_acquire);
      },
      [] {});
    {
        std::lock_guard lock (cfg_mutex);
        assert (!cfg_returned);
    }

    std::thread thread_b ([&] {
        const auto result = store.read_authority (authority_key).result_for (5s);
        assert (result && *result);
        assert (std::holds_alternative<zlink::framework::authority_snapshot_t> (result->value ()));
    });
    {
        std::unique_lock lock (b_mutex);
        assert (b_cv.wait_for (lock, 2s, [&] { return b_entered; }));
    }
    {
        std::lock_guard lock (cfg_mutex);
        assert (!cfg_returned);
    }

    // Releasing A must let configure_access (B) return without waiting for B.
    {
        std::lock_guard lock (a_mutex);
        a_release = true;
    }
    a_cv.notify_all ();
    {
        std::unique_lock lock (cfg_mutex);
        assert (cfg_cv.wait_for (lock, 2s, [&] { return cfg_returned; }));
    }
    {
        std::lock_guard lock (b_mutex);
        assert (!b_exited);
    }

    thread_a.join ();
    thread_cfg.join ();
    assert (a_observe_calls.load (std::memory_order_acquire) == 0);
    assert (weak_a.expired ());

    {
        std::lock_guard lock (b_mutex);
        b_release = true;
    }
    b_cv.notify_all ();
    thread_b.join ();

    assert (b_observe_route_calls.load (std::memory_order_acquire) == 1);
    assert (b_observe_calls.load (std::memory_order_acquire) == 1);
    store.configure_access ({});
}

void verify_live_location_reader_destroyed_before_late_provider_reply ()
{
    zlink::framework::location_options_t options;
    options.owner_lease_fencing_margin = 1s;

    for (int mode = 0; mode < 3; ++mode) {
        held_actor_lookup_store_t store (true);
        const auto owner = std::get<zlink::framework::owner_lease_claimed_t> (
                             store.claim_owner_lease ("owner-destroyed", 30s).result ().value ())
                             .token;
        const auto saved_lease =
          store.in_memory_location_repository_t::read_owner_lease (owner.owner_id, {})
            .result ()
            .value ();

        std::stop_source stop;
        auto reader = std::make_unique<runtime::live_location_reader_t> (store, options);
        std::optional<zlink::framework::task_t<std::optional<std::chrono::steady_clock::duration>>>
          lifetime_task;
        std::optional<zlink::framework::task_t<bool>> available_task;

        if (mode == 0)
            lifetime_task.emplace (reader->owner_admission_lifetime (owner, stop.get_token ()));
        else if (mode == 1)
            lifetime_task.emplace (
              reader->owner_admission_lifetime (owner.owner_id, stop.get_token ()));
        else
            available_task.emplace (reader->owner_available (owner, stop.get_token ()));

        wait_until ([&] { return store.lease_calls.load (std::memory_order_acquire) == 1; }, [] {});
        if (mode < 2)
            assert (!lifetime_task->await_ready ());
        else
            assert (!available_task->await_ready ());

        stop.request_stop ();
        reader.reset ();

        store.held_lease.complete (
          zlink::framework::result_t<zlink::framework::owner_lease_read_result_t>::success (
            saved_lease));

        if (mode < 2) {
            const auto result = lifetime_task->result_for (2s);
            assert (result && !*result);
            assert (result->error_kind ()
                    == zlink::framework::framework_error_kind_t::shutting_down);
        } else {
            const auto result = available_task->result_for (2s);
            assert (result && !*result);
            assert (result->error_kind ()
                    == zlink::framework::framework_error_kind_t::shutting_down);
        }
        assert (store.lease_calls.load (std::memory_order_acquire) == 1);
    }
}

zlink::framework::task_t<void> run_deferred_actor_join (
  mesh::raw_mesh_node_owner_t *source,
  mesh::service_node_descriptor_t local,
  mesh::service_node_descriptor_t remote,
  std::shared_ptr<zlink::framework::task_completion_source_t<void>> join_outcome,
  std::shared_ptr<std::atomic_bool> join_started)
{
    join_started->store (true, std::memory_order_release);
    const protocol::spot_route_fence_t spot_fence{
      "target-spot", 1, remote.node_routing_id, remote.lifecycle_generation, 1, 1};
    const protocol::actor_join_request_t join_request{
      88,
      {"reserved-1", 1, local.node_routing_id, local.lifecycle_generation, 1, 1},
      false,
      spot_fence};
    auto outcome =
      co_await source->request_actor_join (remote.node_routing_id, join_request, std::nullopt, 15s);
    if (outcome.failure == mesh::actor_join_wire_failure_t::shutting_down) {
        join_outcome->complete (zlink::framework::result_t<void>::failure (
          zlink::framework::framework_error_kind_t::shutting_down,
          "Join cancelled during host drain"));
    } else {
        join_outcome->complete (zlink::framework::result_t<void>::failure (
          zlink::framework::framework_error_kind_t::unavailable, "Unexpected Join failure"));
    }
    co_return;
}

void verify_source_reserved_cancel_preserves_queued_messages ()
{
    mesh::raw_mesh_node_owner_t source (make_options ('j'));
    source.start ();
    const auto local = source.topology ().local_descriptor ();
    auto remote = make_descriptor ('k', "tcp://127.0.0.1:1");
    remote.lifecycle_generation = 2;
    source.expect_peer (remote);

    auto node = zlink::framework::test::runtime_failure_fixture<detail::spot_node_builder_state_t> (
      "join-cancel-node");
    auto executor = std::make_shared<runtime::offload_executor_t> (1);
    node->worker_executor = executor;
    zlink::framework::service_collection_t services;
    node->root_services = services.build_provider ();

    auto context = std::make_shared<detail::spot_context_state_t> ();
    context->node = node;
    context->node_rid = zlink::framework::node_rid_t::from_string ("join-cancel-node");
    context->spot_id = zlink::framework::spot_id_t ("join-cancel-spot");
    context->serial_executor = executor;
    context->serial_queue = std::make_shared<runtime::serial_execution_queue_t> (
      *executor, runtime::serial_execution_queue_options_t{},
      runtime::serial_execution_queue_t::error_handler_t{},
      runtime::serial_lane_policy_t::spot_wide ());

    const auto actor =
      detail::actor_ref_access_t::make (context->node_rid, "player", "reserved-1", 1, {});
    const std::string reserved_key = "player:reserved-1";
    const std::string inflight_key = "player:inflight-1";
    auto actor_instance = std::make_shared<int> (7);
    node->actor_instances.emplace (reserved_key, actor_instance);
    node->actor_spot_ids.emplace (reserved_key, context->spot_id);
    node->spot_contexts_by_id.emplace (context->spot_id,
                                       detail::spot_context_access_t::create (context));
    detail::spot_node_runtime_t spot_runtime (node);
    const auto queue =
      context->ensure_spot_serial_executor ()->actor_executor (reserved_key)->queue ();

    auto &coordinator = *node->actor_transfer_coordinator;
    assert (coordinator.try_reserve_source (inflight_key, "tx-inflight"));
    assert (coordinator.try_begin_source_remote (inflight_key, "tx-inflight", 1));
    std::mutex exec_mutex;
    std::vector<std::string> executed;
    auto join_outcome = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
    auto join_started = std::make_shared<std::atomic_bool> (false);

    // Run a real Actor turn that reserves the real Join barrier and registers
    // the deferred Join with defer_current_serial_turn (no manual activate()).
    assert (queue->try_post ("actor-join-turn", [&] {
        auto reserved = spot_runtime.reserve_actor_join_barrier (actor);
        assert (reserved);
        auto barrier = reserved.value ();
        auto registered = detail::defer_current_serial_turn (
          [source_ptr = &source, local, remote, join_outcome, join_started] {
              return run_deferred_actor_join (source_ptr, local, remote, join_outcome,
                                              join_started);
          },
          [barrier] { barrier->cancel (); }, barrier);
        assert (registered);

        // Queue real follow-up messages behind the deferred Join barrier.
        assert (queue->try_post ("queued-msg-1", [&] {
            std::lock_guard lock (exec_mutex);
            executed.push_back ("msg-1");
        }));
        assert (queue->try_post ("queued-msg-2", [&] {
            std::lock_guard lock (exec_mutex);
            executed.push_back ("msg-2");
        }));
        assert (queue->try_post ("queued-msg-3", [&] {
            std::lock_guard lock (exec_mutex);
            executed.push_back ("msg-3");
        }));
    }));

    // Wait for the real queue to activate the deferred Join automatically and
    // register its pre-submit Join request.
    wait_until (
      [&] {
          return join_started->load (std::memory_order_acquire)
                 && source.pending_operation_count () == 1u;
      },
      [] {});
    assert (coordinator.phase (reserved_key) == detail::actor_move_phase_t::source_reserved);

    // Include the reserved Join in the drain snapshot. Only its wire request
    // can release this barrier before the original 15s request deadline.
    coordinator.seal_source_admission ();
    assert (coordinator.phase (reserved_key) == detail::actor_move_phase_t::source_reserved);
    auto waiting = coordinator.wait_for_source_completions ();
    assert (!waiting.await_ready ());
    source.publish_draining ().result ().value ();

    // Join ends with shutting_down.
    const auto join_result = join_outcome->task ().result_for (2s);
    assert (join_result && !*join_result);
    assert (join_result->error_kind () == zlink::framework::framework_error_kind_t::shutting_down);

    // Wait for all follow-up messages queued behind the cancelled Join barrier
    // to execute in FIFO order on the surviving source Actor.
    wait_until (
      [&] {
          std::lock_guard lock (exec_mutex);
          return executed.size () == 3u;
      },
      [] {});
    {
        std::lock_guard lock (exec_mutex);
        assert ((executed == std::vector<std::string>{"msg-1", "msg-2", "msg-3"}));
    }

    // Source Actor survives and remains mapped in its Spot.
    assert (node->actor_instances.contains (reserved_key));
    assert (node->actor_spot_ids.contains (reserved_key));
    assert (!coordinator.phase (reserved_key).has_value ());
    assert (coordinator.phase (inflight_key) == detail::actor_move_phase_t::source_remote);

    const auto late_remote = coordinator.try_begin_source_remote (reserved_key, "tx-late", 1);
    assert (!late_remote);
    assert (late_remote.error ()->kind ()
            == zlink::framework::framework_error_kind_t::shutting_down);
    const auto late_reserve = coordinator.try_reserve_source ("player:after-drain", "tx-late");
    assert (!late_reserve);
    assert (late_reserve.error ()->kind ()
            == zlink::framework::framework_error_kind_t::shutting_down);

    // Already-in-flight source_remote move still keeps wait_for_source_completions open.
    assert (!waiting.await_ready ());
    (void) coordinator.cancel_move (inflight_key);
    const auto drained = waiting.result_for (2s);
    assert (drained && *drained);

    queue->close ();
    queue->drain ();
    node->lane.run ([&] { node->spot_contexts_by_id.clear (); }).get ();
    executor->drain ();
    source.close ();
}

} // namespace

int main (int, char **)
{
    zlink::framework::runtime::install_host_context_hooks ();
    zlink::framework::completion_owner_t completion_owner;
    verify_termination_control_deadline ();
    verify_single_owner_race_cancel_wins ();
    verify_single_owner_race_submit_wins ();
    verify_already_sent_request_completes_during_draining ();
    verify_all_preconnect_paths_cancel_with_shutting_down ();
    verify_channel_request_cancels_with_shutting_down ();
    verify_instance_spot_activation_shutting_down_both_orders ();
    verify_host_begin_drain_cancels_unsent_before_publish ();
    verify_actor_client_lookup_cancelled_on_drain (false);
    verify_actor_client_lookup_cancelled_on_drain (true);
    verify_actor_client_authority_completed_before_drain_destroys_reader ();
    verify_read_authority_notifies_active_observer ();
    verify_read_authority_skips_detached_and_replaced_observers (false);
    verify_read_authority_skips_detached_and_replaced_observers (true);
    verify_read_authority_reentrant_configure_access (false);
    verify_read_authority_reentrant_configure_access (true);
    verify_configure_access_waits_only_for_previous_registration ();
    verify_live_location_reader_destroyed_before_late_provider_reply ();
    verify_source_reserved_cancel_preserves_queued_messages ();
    return 0;
}
