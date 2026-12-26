/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/foundation/operation_registry.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/spots/actor_transfer_coordinator.hpp"
#include "manual_internal_scheduler.hpp"

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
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

    std::shared_ptr<mesh::service_mailbox_claim_t> claim;
    wait_until (
      [&] {
          if (!claim)
              claim =
                target.mailbox ().try_claim (mesh::service_mailbox_domain_t::application, 1, 4096);
          return static_cast<bool> (claim);
      },
      [&] {
          pump_node (source);
          pump_node (target);
      });
    assert (claim && claim->records.size () == 1u);

    // Entering Draining after socket submission must keep waiting for the reply.
    source.publish_draining ().result ().value ();
    assert (source.pending_operation_count () == 1u);
    assert (recorded->count.load (std::memory_order_acquire) == 0);

    const protocol::application_payload_t reply_payload{
      "EchoReply", "application/json", {std::uint8_t{'o'}, std::uint8_t{'k'}}};
    assert (target.reply (*claim->records.front (), reply_payload));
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

void verify_all_preconnect_paths_cancel_with_shutting_down ()
{
    mesh::raw_mesh_node_owner_t source (make_options ('p'));
    source.start ();
    const auto local = source.topology ().local_descriptor ();
    auto remote = make_descriptor ('u', "tcp://127.0.0.1:1");
    remote.lifecycle_generation = 2;
    source.expect_peer (remote);

    const protocol::application_payload_t payload{
      "Ping", "application/json", {std::uint8_t{'{'}, std::uint8_t{'}'}}};
    const auto future_deadline = foundation::operation_registry_t::clock_t::now () + 15s;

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
      {"res-1", "v1", 1, 1, remote.node_routing_id, remote.lifecycle_generation, "owner-u", 1, 0},
      0};
    auto spot_create_task = source.request_user_spot_create (
      remote.node_routing_id, spot_create, 15s,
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
      0};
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
      {"res-2", "v1", 1, 1, remote.node_routing_id, remote.lifecycle_generation, "owner-u", 1, 0},
      0};
    auto actor_create_task =
      source.request_actor_create (remote.node_routing_id, actor_create, 15s,
                                   foundation::completion_sink_t::with_reply (
                                     [actor_create_term] (foundation::operation_terminal_t terminal,
                                                          foundation::completion_payload_t) {
                                         actor_create_term->record (terminal);
                                     }));

    auto activation_term = std::make_shared<recorded_terminal_t> ();
    const protocol::instance_spot_activation_header_t activation{
      {remote.node_routing_id, remote.lifecycle_generation, "inst-1", "inst-type", 1, 1},
      local.lifecycle_generation,
      local.node_routing_id,
      std::nullopt,
      true,
      {local.lifecycle_generation, 504},
      0,
      false,
      0};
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
      0};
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
      mesh::mesh_request_surface_t::none, true));

    assert (source.pending_operation_count () == 13u);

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

    (void) node_task.result_for (2s);
    (void) spot_task.result_for (2s);
    (void) actor_task.result_for (2s);
    (void) spot_create_task.result_for (2s);
    (void) spot_close_task.result_for (2s);
    (void) actor_create_task.result_for (2s);
    (void) activation_task.result_for (2s);
    (void) session_bind_task.result_for (2s);

    assert (source.pending_operation_count () == 0u);
    source.close ();
}

void verify_source_reserved_cancel_preserves_queued_messages ()
{
    detail::actor_transfer_coordinator_t coordinator;
    const std::string reserved_key = "actor:reserved-1";
    const std::string inflight_key = "actor:inflight-1";

    assert (coordinator.try_reserve_source (reserved_key, "tx-reserved"));
    assert (coordinator.try_reserve_source (inflight_key, "tx-inflight"));
    assert (coordinator.try_begin_source_remote (inflight_key, "tx-inflight", 1));

    zlink::framework::test::manual_internal_scheduler_t worker;
    auto queue = std::make_shared<runtime::serial_execution_queue_t> (worker);
    std::vector<std::string> executed;
    auto barrier_settled = std::make_shared<std::atomic_bool> (false);
    auto reserved_barrier = queue->reserve_deferred_barrier_next (
      "actor-join", [&] { (void) coordinator.cancel_move (reserved_key, "tx-reserved"); },
      [&] (detail::deferred_barrier_t::async_completion_t release) {
          assert (!coordinator.phase (reserved_key).has_value ());
          barrier_settled->store (true, std::memory_order_release);
          release (zlink::framework::result_t<void>::success ());
      });
    assert (reserved_barrier);
    assert (queue->try_post ("queued-msg-1", [&] { executed.push_back ("msg-1"); }));
    assert (queue->try_post ("queued-msg-2", [&] { executed.push_back ("msg-2"); }));

    auto waiting = coordinator.wait_for_source_completions ();
    assert (!waiting.await_ready ());

    const auto discarded = coordinator.cancel_reserved_sources ();
    assert (discarded.empty ());
    assert (!coordinator.phase (reserved_key).has_value ());
    assert (coordinator.phase (inflight_key) == detail::actor_move_phase_t::source_remote);

    const auto late_remote = coordinator.try_begin_source_remote (reserved_key, "tx-reserved", 1);
    assert (!late_remote);
    assert (late_remote.error ()->kind ()
            == zlink::framework::framework_error_kind_t::shutting_down);
    const auto late_reserve = coordinator.try_reserve_source ("actor:after-drain", "tx-late");
    assert (!late_reserve);
    assert (late_reserve.error ()->kind ()
            == zlink::framework::framework_error_kind_t::shutting_down);

    // Already-in-flight source_remote move still keeps wait_for_source_completions open.
    assert (!waiting.await_ready ());
    (void) coordinator.cancel_move (inflight_key, "tx-inflight");
    assert (waiting.result_for (2s).has_value ());

    // Messages queued behind the cancelled Join barrier execute in FIFO order on the source.
    assert (reserved_barrier.value ()->activate ([] {}));
    worker.run_all ();
    assert (barrier_settled->load (std::memory_order_acquire));
    assert ((executed == std::vector<std::string>{"msg-1", "msg-2"}));

    queue->close ();
    worker.run_all ();
    queue->drain ();
    worker.retire ();
}

} // namespace

int main ()
{
    verify_single_owner_race_cancel_wins ();
    verify_single_owner_race_submit_wins ();
    verify_already_sent_request_completes_during_draining ();
    verify_all_preconnect_paths_cancel_with_shutting_down ();
    verify_source_reserved_cancel_preserves_queued_messages ();
    return 0;
}
