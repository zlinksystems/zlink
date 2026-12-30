/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/service_control_fixture.hpp"

#include "../support/m6b_cases.hpp"
#include "../support/raw_mesh_node_owner_test_access.hpp"
#include "runtime/locations/target_reservation.hpp"
#include "../support/mesh_node_vertical_location_resolvers.hpp"
#include "runtime/host/app_internal.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/mesh_node_host_actor_creation_internal.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "service-wire-v1.pb.h"
#include "runtime/timers/async_delay.hpp"
#include <zlink.hpp>
#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/locations/location_runtime.hpp"
#include <zlink/Contracts/Core/context.hpp>
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <array>
#include <thread>
#include <mutex>
#include <atomic>
#include "../support/m6b_task.hpp"
#include "../support/m6b_mesh_fixture.hpp"
#include "../support/m6b_stateful_fixture.hpp"
#include "../support/stateful_object_sync.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstddef>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

namespace wire_pb = ::zlink::framework::service::v1;

namespace foundation = zlink::framework::runtime::foundation;
namespace mesh = zlink::framework::runtime::mesh;
namespace protocol = zlink::framework::runtime::protocol;
namespace stateful = zlink::framework::runtime::stateful;
namespace host = zlink::framework::runtime::host;
using namespace std::chrono_literals;
using zlink::framework::test::begin_reserved_object;

namespace zlink::framework::test::m6b
{
namespace
{
using namespace zlink::framework;
namespace creation = runtime::mesh_node_host_service_detail;

struct creation_source_repository_t final : runtime::in_memory_location_repository_t
{
    using terminal_t = std::optional<creation_terminal_record_t>;
    std::mutex mutex;
    std::atomic<int> reads{0};
    std::atomic<int> placements{0};
    std::optional<authority_snapshot_t> closing;
    std::optional<authority_snapshot_t> ready;
    task_completion_source_t<terminal_t> pending;
    std::atomic<bool> hold{false};
    terminal_t saved;

    task_t<terminal_t> read_creation_terminal (creation_operation_identity_t key,
                                               std::stop_token stop = {}) override
    {
        std::lock_guard guard (mutex);
        ++reads;
        if (saved) {
            assert (saved->operation.source_node_rid.value () == key.source_node_rid.value ());
            assert (saved->operation.source_node_generation == key.source_node_generation);
            assert (saved->operation.operation_id.high == key.operation_id.high);
            assert (saved->operation.operation_id.low == key.operation_id.low);
            return task_t<terminal_t> (result_t<terminal_t>::success (saved));
        }
        if (hold)
            return pending.task ();
        return in_memory_location_repository_t::read_creation_terminal (key, stop);
    }

    task_t<authority_read_result_t>
    read_authority_core (authority_key_t key, location_store_cancellation_t stop = {}) override
    {
        if (closing && key.value == runtime::actor_authority_key ("closing-actor").value) {
            const auto current = *closing;
            if (ready)
                closing = std::exchange (ready, std::nullopt);
            return task_t<authority_read_result_t> (
              result_t<authority_read_result_t>::success (current));
        }
        return in_memory_location_repository_t::read_authority_core (std::move (key), stop);
    }

    task_t<location_page_t<mesh_node_descriptor_t>>
    list_mesh_nodes_core (std::string mesh_name, location_page_request_t page) override
    {
        ++placements;
        return in_memory_location_repository_t::list_mesh_nodes_core (std::move (mesh_name),
                                                                      std::move (page));
    }
};

void verify_actor_source_creation ()
{
    auto state =
      ::zlink::framework::test::runtime_failure_fixture<detail::mesh_node_builder_state_t> (
        "m6b-mesh");
    state->core_context = std::make_shared<zlink::context_t> ();
    state->listen_endpoint = "tcp://127.0.0.1:0";
    state->routing_id = zlink::routing_id_t::from ("creation-client");
    state->channels.emplace ("work", detail::mesh_channel_registration_t{100, {}, true, true});
    state->object_role = object_role_t::client;
    auto repository = std::make_unique<creation_source_repository_t> ();
    auto &store = *repository;
    store.configure_release_wait (0ms);
    std::mutex timer_mutex;
    service_collection_t services;
    services.add_singleton<detail::delay_owner_t> (
      std::make_unique<detail::delay_owner_t> (timer_mutex));
    services.add_singleton<location_repository_t> (
      std::unique_ptr<location_repository_t> (std::move (repository)));
    services.add_singleton<runtime::location_runtime_t> (
      std::make_unique<runtime::location_runtime_t> (store));
    framework_mesh_node_vertical_fixture::register_mesh_location_resolvers (services);
    auto provider = services.build_provider ();
    auto &location = provider.get_required<runtime::location_runtime_t> ();
    location.start (*state->routing_id);
    serializer_registry_t serializers;
    detail::app_state_t app_state;
    app_state.runtime_state.store (framework_runtime_state_t::serving, std::memory_order_release);
    runtime::mesh_node_host_service_t service (
      std::make_shared<runtime::runtime_failure_collector_t> (), {state}, serializers, {}, {}, {},
      app_state.status_access);
    service.start (provider).result ().value ();
    auto source = service.nodes ().front ();
    auto actors = service.actor_manager ();
    const auto owner = location.current_owner_token ().value ();
    mesh_node_descriptor_t local;
    local.mesh_name = "m6b-mesh";
    local.rid = *state->routing_id;
    local.lifecycle_generation = source->status ().lifecycle_generation ();
    local.owner_id = owner.owner_id;
    local.lease_generation = owner.lease_generation;
    local.entry_spot_id = "creation-entry";
    authority_snapshot_t snapshot;
    snapshot.store_version = "1";
    snapshot.owner = owner;
    snapshot.object_generation = 7;
    snapshot.authority_owner_generation = 1;
    snapshot.allocation.state = placement_allocation_state_t::active;
    snapshot.allocation.stable_type = "player";
    snapshot.allocation.target = {local.mesh_name, node_rid_t::from_string ("creation-client"),
                                  local.lifecycle_generation, owner};
    snapshot.payload = creation::target_actor_authority_payload (
      runtime::actor_authority_state_t::closing, "player", actor_id_t ("closing-actor"), local);
    store.closing = snapshot;
    const auto listings = store.placements.load ();
    const auto existing =
      actors.create (actor_id_t ("closing-actor"), "player").timeout (2s).async ().result ();
    assert (!existing && existing.error ()->kind () == framework_error_kind_t::already_exists);
    assert (store.placements == listings);
    for (const auto phase :
         {runtime::actor_authority_state_t::closing, runtime::actor_authority_state_t::ready,
          runtime::actor_authority_state_t::creating}) {
        snapshot.payload = creation::target_actor_authority_payload (
          phase, "player", actor_id_t ("closing-actor"), local);
        store.closing = snapshot;
        const auto mismatch =
          actors.create (actor_id_t ("closing-actor"), "other").timeout (2s).async ().result ();
        assert (!mismatch && mismatch.error ()->kind () == framework_error_kind_t::type_mismatch);
    }
    auto ready = snapshot;
    ready.payload = creation::target_actor_authority_payload (
      runtime::actor_authority_state_t::ready, "player", actor_id_t ("closing-actor"), local);
    store.ready = ready;
    const auto reads_before = store.reads.load ();
    const auto settled =
      actors.create (actor_id_t ("closing-actor"), "player").timeout (2s).async ().result ();
    assert (!settled && settled.error ()->kind () == framework_error_kind_t::already_exists);
    assert (store.reads == reads_before + 2 && store.placements == listings);
    store.closing.reset ();

    std::array<std::shared_ptr<host::public_host_runtime_t>, 2> targets;
    std::size_t registered = 0;
    std::atomic<int> received{0};
    std::atomic<int> missing_requests{0};
    const auto pump = [] (const host::ready_record_t &, const host::receive_record_t &,
                          std::vector<zlink::message_t>, auto) {};
    for (auto &target : targets) {
        const auto name = registered == 0 ? "creation-A" : "creation-B";
        target = std::make_shared<host::public_host_runtime_t> (
          host::host_options_t{test::runtime_failure_options (
            mesh::raw_mesh_node_options_t{.descriptor = descriptor (name)})});
        auto *peer = target.get ();
        target->configure_actor_create_operations (
          [&, peer] (const protocol::actor_create_header_t &command, std::vector<std::uint8_t>,
                     host::actor_create_operation_target_completion_t finish) {
              ++received;
              const auto rid = peer->status ().routing_id ();
              auto registry = source->native_node ().transport ().operation_registry ();
              host::actor_create_operation_result_t result;
              if (command.actor_id == "failed") {
                  store.hold = true;
                  result.reply.header = {command.correlation,
                                         wire_pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                         wire_pb::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED};
              } else if (command.actor_id == "lost" || command.actor_id == "declined") {
                  const auto outcome = command.actor_id == "lost"
                                         ? protocol::actor_create_result_t::created
                                         : protocol::actor_create_result_t::rejected;
                  const auto actor =
                    detail::actor_ref_access_t::make (node_rid_t::from_string (rid.to_string ()),
                                                      command.stable_type, command.actor_id, 17);
                  const protocol::application_payload_t reply{
                    "player", "application/octet-stream", {0x41, 0x42}};
                  creation_terminal_record_t terminal{
                    {node_rid_t::from_string (
                       zlink::routing_id_t::from (command.source_node_routing_id).to_string ()),
                     command.source_node_generation,
                     {command.operation.high, command.operation.low}},
                    creation::actor_terminal_envelope (wire_pb::REQUEST_TERMINAL_RESULT_OK,
                                                       std::nullopt, outcome, actor, reply),
                    std::chrono::system_clock::now () + 1min};
                  {
                      std::lock_guard guard (store.mutex);
                      store.saved = terminal;
                  }
                  result.suppress_reply = true;
                  finish (std::move (result));
                  assert (registry->fail_target (
                            rid.to_bytes (), command.actor_id == "lost"
                                               ? foundation::operation_terminal_t::route_unavailable
                                               : foundation::operation_terminal_t::transport_failed)
                          == 1);
                  return;
              } else if (command.actor_id == "missing") {
                  ++missing_requests;
                  assert (missing_requests == 1);
                  result.suppress_reply = true;
                  finish (std::move (result));
                  assert (registry->fail_target (
                            rid.to_bytes (), foundation::operation_terminal_t::route_unavailable)
                          == 1);
                  return;
              } else {
                  assert (command.actor_id == "alternate");
                  result.reply = {{command.correlation, wire_pb::REQUEST_TERMINAL_RESULT_OK, 0},
                                  protocol::actor_create_result_t::created,
                                  rid.to_bytes (),
                                  command.actor_id,
                                  19};
              }
              finish (std::move (result));
          });
        target->start ();
        const auto status = target->status ();
        const auto lease =
          std::get<owner_lease_claimed_t> (store.claim_owner_lease (name, 30s).result ().value ())
            .token;
        auto candidate = local;
        candidate.rid = status.routing_id ();
        candidate.lifecycle_generation = status.lifecycle_generation ();
        candidate.descriptor_revision = 1;
        candidate.endpoint = status.local_endpoint ();
        candidate.application_version = 1;
        candidate.object_capabilities = {{.object_kind = placement_object_kind_t::actor,
                                          .stable_type = "player",
                                          .policy = maintenance_policy_kind_t::recreate,
                                          .entry_accepted = true}};
        candidate.object_role = object_role_t::server;
        candidate.placement_weight = 1;
        candidate.capacity.actors.limit = 10;
        candidate.activation_concurrency.limit = 1;
        candidate.state = framework_runtime_state_t::serving;
        candidate.security_identity = "default";
        candidate.owner_id = lease.owner_id;
        candidate.lease_generation = lease.lease_generation;
        candidate.entry_spot_id = name;
        source->connect_peer (candidate.rid, candidate.endpoint, candidate.lifecycle_generation);
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (!source->admitted_peer_epoch (candidate.rid, candidate.lifecycle_generation)
               && std::chrono::steady_clock::now () < deadline) {
            (void) target->dispatch_ready (pump);
            std::this_thread::yield ();
        }
        assert (source->admitted_peer_epoch (candidate.rid, candidate.lifecycle_generation));
        assert (store.update_mesh_node (candidate, location_write_intent_t::new_claim)
                  .result ()
                  .value ()
                  .status
                == location_write_status_t::stored);
        ++registered;
    }
    provider.get_required<runtime::live_location_reader_t> ()
      .poll_mesh_sources ("m6b-mesh")
      .result ()
      .value ();
    const auto run = [&] (std::string id) {
        auto pending = actors.create (actor_id_t (id), "player").timeout (3s).async ();
        const auto until = std::chrono::steady_clock::now () + 5s;
        while (!pending.await_ready () && std::chrono::steady_clock::now () < until) {
            for (auto &target : targets)
                (void) target->dispatch_ready (pump);
            std::this_thread::yield ();
        }
        assert (pending.await_ready ());
        return pending.result ();
    };
    const auto first_read = store.reads.load ();
    const auto remote_failure = run ("failed");
    assert (!remote_failure
            && remote_failure.error ()->kind () == framework_error_kind_t::internal_failure);
    assert (store.reads == first_read + 1);
    store.hold = false;
    auto &transport = source->native_node ().transport ();
    const auto route = mesh::raw_mesh_node_owner_test_access_t::next_reply_route_id (transport);
    const auto before_loss = store.reads.load ();
    const auto deliveries = received.load ();
    const auto missing = run ("missing");
    assert (!missing && missing.error ()->kind () == framework_error_kind_t::unavailable);
    assert (received == deliveries + 1 && store.reads == before_loss + 2);
    assert (mesh::raw_mesh_node_owner_test_access_t::next_reply_route_id (transport) == route + 1);

    for (const std::string id : {"lost", "declined"}) {
        const auto before = store.reads.load ();
        const auto requests = received.load ();
        const auto answer = run (id);
        assert (answer && store.reads == before + 2 && received == requests + 1);
        if (id == "lost") {
            const auto &created = std::get<actor_create_created_t> (answer.value ());
            assert (created.actor.object_generation () == 17 && created.reply);
        } else {
            assert (std::get<actor_create_rejected_t> (answer.value ()).reply);
        }
        {
            std::lock_guard guard (store.mutex);
            store.saved.reset ();
        }
    }
    const auto excluded = mesh::raw_mesh_node_owner_test_access_t::fail_first_registration (
      transport, targets[0]->status ().routing_id (), targets[1]->status ().routing_id ());
    const auto before_retry = store.reads.load ();
    const auto retried = run ("alternate");
    assert (retried
            && std::get<actor_create_created_t> (retried.value ()).actor.object_generation ()
                 == 19);
    const auto &actor = std::get<actor_create_created_t> (retried.value ()).actor;
    assert (*excluded && actor.node_rid ().value () != (*excluded)->to_string ());
    assert (store.reads == before_retry + 2 && received == deliveries + 4);
    assert (mesh::raw_mesh_node_owner_test_access_t::next_reply_route_id (transport) == route + 5);
    for (auto &target : targets)
        target->close ();

    store.hold = true;
    auto deferred = actors.create (actor_id_t ("lease-actor"), "player").timeout (2s).async ();
    assert (!deferred.await_ready ());
    location.stop ();
    const auto ref = detail::actor_ref_access_t::make (node_rid_t::from_string ("creation-client"),
                                                       "player", "lease-actor", 7);
    const auto bytes = creation::actor_terminal_envelope (
      wire_pb::REQUEST_TERMINAL_RESULT_OK, std::nullopt, protocol::actor_create_result_t::rejected,
      ref, std::nullopt);
    store.pending.complete (
      result_t<creation_source_repository_t::terminal_t>::success (creation_terminal_record_t{
        {node_rid_t::from_string ("creation-client"), local.lifecycle_generation, {1, 2}},
        bytes,
        std::chrono::system_clock::now () + 1min}));
    const auto ended = deferred.result ();
    assert (!ended && ended.error ()->kind () == framework_error_kind_t::unavailable);
    service.stop ();
}
} // namespace

void verify_creation_terminal_operation_isolation ()
{
    verify_actor_source_creation ();
    using namespace zlink::framework;
    auto store = std::make_shared<zlink::framework::runtime::in_memory_location_repository_t> ();
    store->configure_release_wait (std::chrono::milliseconds::zero ());
    const auto claimed = std::get<owner_lease_claimed_t> (
      store->claim_owner_lease ("terminal-owner", std::chrono::seconds (15)).result ().value ());
    mesh_node_descriptor_t target{
      .mesh_name = "m6b-mesh",
      .rid = zlink::routing_id_t::from ("terminal-target"),
      .lifecycle_generation = 1,
      .descriptor_revision = 1,
      .endpoint = "tcp://127.0.0.1:1",
      .application_version = 1,
      .object_capabilities = {{.object_kind = placement_object_kind_t::actor,
                               .stable_type = "player"}},
      .object_role = object_role_t::server,
      .capacity = {.actors = {.limit = 8}},
      .state = framework_runtime_state_t::serving,
      .security_identity = "terminal",
      .owner_id = claimed.token.owner_id,
      .lease_generation = claimed.token.lease_generation};
    assert (
      store->update_mesh_node (target, location_write_intent_t::new_claim).result ().value ().status
      == location_write_status_t::stored);
    object_reserve_request_t request{
      .key = {placement_object_kind_t::actor, "terminal-actor"},
      .intent = {.stable_type = "player"},
      .target = {.mesh_name = "m6b-mesh",
                 .node_rid = node_rid_t::from_string ("terminal-target"),
                 .node_lifecycle_generation = 1,
                 .owner = claimed.token},
      .capacity_bundle = {.actor_slots = 1}};
    const auto reserved = std::get<object_reserved_t> (store->reserve (request).result ().value ());
    const creation_operation_identity_t first{
      node_rid_t::from_string ("terminal-source"), 3, {5, 7}};
    std::stop_source cancellation;
    cancellation.request_stop ();
    int reads = 0;
    const auto cancelled = runtime::read_stored_creation_terminal_once (
                             {[&] (const auto &key) {
                                  ++reads;
                                  return store->read_creation_terminal (key);
                              },
                              first,
                              std::chrono::steady_clock::now () + std::chrono::seconds (5),
                              std::chrono::seconds (3),
                              cancellation.get_token (),
                              {},
                              {}})
                             .result ()
                             .value ();
    assert (cancelled.status == runtime::stored_terminal_status_t::cancelled);
    assert (reads == 0);
    std::stop_source waiting;
    task_completion_source_t<std::optional<creation_terminal_record_t>> pending;
    auto lookup = runtime::read_stored_creation_terminal_once (
      {[&] (const auto &) {
           ++reads;
           return pending.task ();
       },
       first,
       std::chrono::steady_clock::now () + std::chrono::seconds (5),
       std::chrono::seconds (3),
       waiting.get_token (),
       {},
       {}});
    assert (reads == 1);
    waiting.request_stop ();
    assert (lookup.result ().value ().status == runtime::stored_terminal_status_t::cancelled);
    pending.complete (result_t<std::optional<creation_terminal_record_t>>::success (
      creation_terminal_record_t{first, {std::byte{0x01}}, std::chrono::system_clock::now ()}));
    assert (lookup.result ().value ().status == runtime::stored_terminal_status_t::cancelled);
    const std::vector<std::byte> envelope{std::byte{'v'}, std::byte{'1'}};
    const creation_terminal_publication_t publication{
      first, envelope, std::chrono::system_clock::now () + std::chrono::seconds (30)};
    assert (std::holds_alternative<object_creation_completed_result_t> (
      store
        ->complete_creation ({request.key, reserved.fence, object_creation_rejected_t{publication}})
        .result ()
        .value ()));
    assert (store->read_creation_terminal (first).result ().value ().has_value ());
    const creation_operation_identity_t second{
      node_rid_t::from_string ("terminal-source"), 3, {5, 8}};
    assert (!store->read_creation_terminal (second).result ().value ().has_value ());
    assert (
      std::holds_alternative<object_reserved_t> (store->reserve (request).result ().value ()));
}

void verify_typed_capacity_retry_uses_second_candidate ()
{
    using namespace zlink::framework;
    auto store = std::make_shared<zlink::framework::runtime::in_memory_location_repository_t> ();
    store->configure_release_wait (std::chrono::milliseconds::zero ());
    const auto first_owner = std::get<owner_lease_claimed_t> (
                               store->claim_owner_lease ("capacity-first", 15s).result ().value ())
                               .token;
    const auto second_owner =
      std::get<owner_lease_claimed_t> (
        store->claim_owner_lease ("capacity-second", 15s).result ().value ())
        .token;
    const auto publish = [&] (std::string rid, const location_owner_token_t &owner) {
        mesh_node_descriptor_t descriptor{
          .mesh_name = "capacity-mesh",
          .rid = zlink::routing_id_t::from (rid),
          .lifecycle_generation = 1,
          .descriptor_revision = 1,
          .endpoint = "tcp://127.0.0.1:1",
          .application_version = 1,
          .object_capabilities = {{.object_kind = placement_object_kind_t::user_spot,
                                   .stable_type = "room"}},
          .object_role = object_role_t::server,
          .capacity = {.spots = {.limit = 32},
                       .spot_types = {{.object_kind = placement_object_kind_t::user_spot,
                                       .stable_type = "room",
                                       .usage = {.limit = 1}}}},
          .state = framework_runtime_state_t::serving,
          .security_identity = "capacity",
          .owner_id = owner.owner_id,
          .lease_generation = owner.lease_generation};
        assert (store->update_mesh_node (std::move (descriptor), location_write_intent_t::new_claim)
                  .result ()
                  .value ()
                  .status
                == location_write_status_t::stored);
    };
    publish ("capacity-node-a", first_owner);
    publish ("capacity-node-b", second_owner);
    const auto target = [] (std::string rid, const location_owner_token_t &owner) {
        return object_creation_target_t{"capacity-mesh", node_rid_t::from_string (rid), 1, owner};
    };
    object_reserve_request_t occupied{
      .key = {placement_object_kind_t::user_spot, "occupied"},
      .intent = {.stable_type = "room"},
      .target = target ("capacity-node-a", first_owner),
      .capacity_bundle = {
        .spot_slots = 1,
        .spot_type = spot_type_capacity_delta_t{
          .object_kind = placement_object_kind_t::user_spot, .stable_type = "room", .slots = 1}}};
    assert (
      std::holds_alternative<object_reserved_t> (store->reserve (occupied).result ().value ()));

    object_reserve_request_t request{
      .key = {placement_object_kind_t::user_spot, "retry-room"},
      .intent = {.stable_type = "room"},
      .target = target ("capacity-node-a", first_owner),
      .capacity_bundle = {
        .spot_slots = 1,
        .spot_type = spot_type_capacity_delta_t{
          .object_kind = placement_object_kind_t::user_spot, .stable_type = "room", .slots = 1}}};
    assert (std::holds_alternative<object_placement_capacity_exhausted_t> (
      store->reserve (request).result ().value ()));
    request.target = target ("capacity-node-b", second_owner);
    assert (
      std::holds_alternative<object_reserved_t> (store->reserve (request).result ().value ()));
}
void verify_actor_create_does_not_replay_after_reciprocal_handover ()
{
    using completion_t = std::pair<foundation::operation_terminal_t, std::vector<std::uint8_t>>;
    mesh::raw_mesh_node_owner_t source (zlink::framework::test::runtime_failure_options (
      zlink::framework::runtime::mesh::raw_mesh_node_options_t{descriptor ("Z-handover-source")}));
    mesh::raw_mesh_node_owner_t target (zlink::framework::test::runtime_failure_options (
      zlink::framework::runtime::mesh::raw_mesh_node_options_t{descriptor ("A-handover-target")}));
    source.start ();
    target.start ();
    const auto source_descriptor = source.topology ().local_descriptor ();
    const auto target_descriptor = target.topology ().local_descriptor ();
    assert (source.connect_peer (target.endpoint (), target_descriptor));
    const auto pump = [&] {
        const auto now = mesh::service_liveness_registry_t::clock_t::now ();
        (void) source.observe_routes ();
        (void) target.observe_routes ();
        assert (await_task (source.pump_one (now)) != mesh::raw_mesh_pump_result_t::protocol_error);
        assert (await_task (target.pump_one (now)) != mesh::raw_mesh_pump_result_t::protocol_error);
    };
    const auto admission_deadline = std::chrono::steady_clock::now () + 2s;
    while ((!ready_peer (source.topology (), target_descriptor.node_routing_id)
            || !ready_peer (target.topology (), source_descriptor.node_routing_id))
           && std::chrono::steady_clock::now () < admission_deadline)
        pump ();
    assert (source.topology ().peer (target_descriptor.node_routing_id));
    assert (target.topology ().peer (source_descriptor.node_routing_id));

    const auto deadline = std::chrono::steady_clock::now () + 2s;
    const protocol::actor_create_header_t request{
      0,
      {source_descriptor.lifecycle_generation, 37},
      source_descriptor.node_routing_id,
      source_descriptor.lifecycle_generation,
      "handover-actor",
      "player",
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 2s)
                                    .count ()),
      target_descriptor.node_routing_id,
      target_descriptor.lifecycle_generation,
      {std::string (protocol::kCreationRequestPacketName), "application/octet-stream"}};
    std::promise<completion_t> promise;
    auto completion = promise.get_future ();
    assert (await_task (
      source.request_actor_create (target_descriptor.node_routing_id, request, {},
                                   std::chrono::duration_cast<std::chrono::milliseconds> (
                                     deadline - std::chrono::steady_clock::now ()),
                                   [&promise] (auto terminal, auto payload) {
                                       promise.set_value ({terminal, payload.value ().to_bytes ()});
                                   })));
    const auto receive = [&] {
        std::shared_ptr<mesh::service_mailbox_claim_t> claim;
        while (!claim && std::chrono::steady_clock::now () < deadline) {
            pump ();
            claim =
              target.mailbox ().try_claim (mesh::service_mailbox_domain_t::infrastructure, 1, 4096);
        }
        assert (claim && claim->records.size () == 1);
        return claim;
    };
    auto losing = receive ();
    const auto first_record = losing->records.front ()->reply_source ();
    const auto first = ::zlink::framework::test::decode_actor_create_header (
      protocol::message_bytes (losing->records.front ()->parts ().front ()));
    assert (first.operation == request.operation);
    assert (first.correlation != 0);
    assert (losing->records.front ()->reply_token ());
    assert (completion.wait_for (0ms) == std::future_status::timeout);
    assert (target.mailbox ().release (*losing));

    // Submit §5: handover ends the binding request with its typed result.
    // A selected-route change cannot submit this operation a second time.
    assert (target.connect_peer (source.endpoint (), source_descriptor));
    const auto no_replay = [&] {
        assert (
          !target.mailbox ().try_claim (mesh::service_mailbox_domain_t::infrastructure, 1, 4096));
    };
    while (completion.wait_for (0ms) != std::future_status::ready
           && std::chrono::steady_clock::now () < deadline) {
        pump ();
        (void) source.expire_requests (std::chrono::steady_clock::now ()).result ().value ();
        no_replay ();
    }
    assert (completion.wait_for (0ms) == std::future_status::ready);
    const auto ended = completion.get ();
    assert (ended.first == foundation::operation_terminal_t::transport_failed);
    assert (ended.second.empty ());
    assert (source.pending_operation_count () == 0);
    (void) target.reply_actor_create (*first_record,
                                      {{first.correlation, wire_pb::REQUEST_TERMINAL_RESULT_OK,
                                        wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                                       protocol::actor_create_result_t::created,
                                       target_descriptor.node_routing_id,
                                       first.actor_id,
                                       1});
    for (int turn = 0; turn < 32; ++turn) {
        pump ();
        no_replay ();
    }
    assert (source.pending_operation_count () == 0);
    source.close ();
    target.close ();
}

void verify_global_identity_remote_create_and_generation_fence ()
{
    stateful::stateful_object_runtime_t runtime;
    runtime.replace_placement_candidates (
      {{"mesh-a", "node-a", {"player", "room", "transient"}, 100, 16, 0, 4, 0},
       {"mesh-b", "node-b", {"player", "room", "transient"}, 100, 16, 0, 4, 0}});

    auto first = runtime.begin_create ({stateful::object_kind_t::actor,
                                        "actor-1",
                                        "player",
                                        std::string ("mesh-a"),
                                        {},
                                        false,
                                        false});
    assert (first.status == stateful::create_status_t::reserved);
    assert (first.object.mesh_name == "mesh-a");

    const auto joined = runtime.begin_create ({stateful::object_kind_t::actor,
                                               "actor-1",
                                               "player",
                                               std::string ("mesh-b"),
                                               {},
                                               false,
                                               false});
    assert (joined.status == stateful::create_status_t::joined);
    assert (joined.attempt == first.attempt);
    assert (!joined.factory_owner);
    const auto actor_type_mismatch = runtime.begin_create ({stateful::object_kind_t::actor,
                                                            "actor-1",
                                                            "administrator",
                                                            std::string ("mesh-b"),
                                                            {},
                                                            false,
                                                            false});
    assert (actor_type_mismatch.status == stateful::create_status_t::failed);
    assert (actor_type_mismatch.error == stateful::stateful_error_t::type_mismatch);
    assert (runtime.commit_create (first.attempt) == stateful::stateful_error_t::none);

    const auto global_existing = runtime.begin_create ({stateful::object_kind_t::actor,
                                                        "actor-1",
                                                        "player",
                                                        std::string ("mesh-b"),
                                                        {},
                                                        false,
                                                        false});
    assert (global_existing.status == stateful::create_status_t::existing);
    assert (global_existing.object.mesh_name == "mesh-a");
    assert (global_existing.object.object_generation == first.object.object_generation);

    const stateful::object_ref_t reserved_spot{
      stateful::object_kind_t::user_spot, "spot-1", 1, 1, "mesh-a", "node-a"};
    auto first_spot = begin_reserved_object (runtime, reserved_spot, "lobby", {});
    assert (first_spot.status == stateful::create_status_t::reserved);
    const auto joined_spot = begin_reserved_object (runtime, reserved_spot, "lobby", {});
    assert (joined_spot.status == stateful::create_status_t::joined);
    assert (joined_spot.attempt == first_spot.attempt);
    const auto spot_type_mismatch = begin_reserved_object (runtime, reserved_spot, "match", {});
    assert (spot_type_mismatch.status == stateful::create_status_t::failed);
    assert (spot_type_mismatch.error == stateful::stateful_error_t::type_mismatch);
    assert (runtime.commit_create (first_spot.attempt) == stateful::stateful_error_t::none);
    const auto existing_spot = runtime.begin_create ({stateful::object_kind_t::user_spot,
                                                      "spot-1",
                                                      "lobby",
                                                      std::string ("mesh-b"),
                                                      {},
                                                      false,
                                                      false});
    assert (existing_spot.status == stateful::create_status_t::existing);
    assert (existing_spot.object.mesh_name == "mesh-a");
    assert (existing_spot.object.object_generation == first_spot.object.object_generation);

    const auto original = *runtime.find (stateful::object_kind_t::actor, "actor-1");
    assert (runtime.destroy_actor (original) == stateful::stateful_error_t::none);
    const auto replacement = create_ready (runtime, {stateful::object_kind_t::actor,
                                                     "actor-1",
                                                     "player",
                                                     std::string ("mesh-b"),
                                                     {},
                                                     false,
                                                     false});
    assert (replacement.object_generation == original.object_generation + 1);
    assert (runtime.destroy_actor (original) == stateful::stateful_error_t::generation_stale);

    // A node can retain an Actor reference while the Actor changes membership
    // on another node. When the Actor returns, the committed owner generation
    // may therefore advance by more than one from the retained local value.
    const auto returning_actor = create_ready (runtime, {stateful::object_kind_t::actor,
                                                         "returning-actor",
                                                         "player",
                                                         std::string ("mesh-a"),
                                                         {},
                                                         false,
                                                         false});
    auto remote_owner = returning_actor;
    remote_owner.authority_owner_generation++;
    remote_owner.node_id = "node-b";
    assert (runtime.adopt_reserved_actor_owner (remote_owner, "player").result ().value ()
            == stateful::stateful_error_t::none);
    auto returned_owner = remote_owner;
    returned_owner.authority_owner_generation += 3;
    returned_owner.node_id = "node-a";
    assert (runtime.adopt_reserved_actor_owner (returned_owner, "player").result ().value ()
            == stateful::stateful_error_t::none);
    auto stale_owner = returned_owner;
    stale_owner.authority_owner_generation--;
    stale_owner.node_id = "node-b";
    assert (runtime.adopt_reserved_actor_owner (stale_owner, "player").result ().value ()
            == stateful::stateful_error_t::generation_stale);

    // A User-Spot membership authority commit can advance the generation
    // without changing the local owner node. It is distinct from the
    // return-to-node adoption above and accepts exactly the next generation.
    auto local_membership_owner = returned_owner;
    ++local_membership_owner.authority_owner_generation;
    assert (
      runtime.advance_local_actor_authority (local_membership_owner, "player").result ().value ()
      == stateful::stateful_error_t::none);
    assert (runtime.find (stateful::object_kind_t::actor, local_membership_owner.key)
            == local_membership_owner);
    auto skipped_local_membership_owner = local_membership_owner;
    skipped_local_membership_owner.authority_owner_generation += 2;
    assert (runtime.advance_local_actor_authority (skipped_local_membership_owner, "player")
              .result ()
              .value ()
            == stateful::stateful_error_t::none);
    auto stale_local_membership_owner = skipped_local_membership_owner;
    --stale_local_membership_owner.authority_owner_generation;
    assert (runtime.advance_local_actor_authority (stale_local_membership_owner, "player")
              .result ()
              .value ()
            == stateful::stateful_error_t::generation_stale);

    // Application actors created from a globally reserved reference use the
    // same local placement capacity as actors created through begin_create.
    // Destroying that actor must release the capacity before the next
    // incarnation is reserved.
    const stateful::object_ref_t reserved_actor{
      stateful::object_kind_t::actor, "reserved-actor", 1, 1, "mesh-a", "node-a"};
    const auto reserved_create = begin_reserved_object (runtime, reserved_actor, "player", {});
    assert (reserved_create.status == stateful::create_status_t::reserved);
    assert (runtime.commit_create (reserved_create.attempt) == stateful::stateful_error_t::none);
    assert (runtime.destroy_actor (reserved_actor) == stateful::stateful_error_t::none);
    const auto reserved_recreated = create_ready (runtime, {stateful::object_kind_t::actor,
                                                            "reserved-actor",
                                                            "player",
                                                            std::string ("mesh-a"),
                                                            {},
                                                            false,
                                                            false});
    assert (reserved_recreated.object_generation == reserved_actor.object_generation + 1);
}
void verify_instance_cold_activation_only_from_intent ()
{
    stateful::stateful_object_runtime_t runtime;
    runtime.replace_placement_candidates ({{"mesh-a", "node-a", {"transient"}, 100, 16, 0, 8, 0}});

    const auto forbidden = runtime.begin_create ({stateful::object_kind_t::instance_spot,
                                                  "instance-1",
                                                  "transient",
                                                  std::nullopt,
                                                  {},
                                                  false,
                                                  false});
    assert (forbidden.error == stateful::stateful_error_t::instance_manager_create_forbidden);

    std::size_t factory_count = 0;
    stateful::create_request_t request{stateful::object_kind_t::instance_spot,
                                       "instance-1",
                                       "transient",
                                       std::nullopt,
                                       {},
                                       false,
                                       false};
    const auto activated =
      runtime.activate_instance (request, [&] (const stateful::object_ref_t &) {
          ++factory_count;
          return true;
      });
    assert (activated.status == stateful::create_status_t::reserved);
    assert (activated.error == stateful::stateful_error_t::none);
    assert (factory_count == 1);

    const auto existing = runtime.activate_instance (request, [&] (const stateful::object_ref_t &) {
        ++factory_count;
        return true;
    });
    assert (existing.status == stateful::create_status_t::existing);
    assert (factory_count == 1);
}
void verify_creating_spot_subscription_uses_native_object_lifetime ()
{
    auto local = descriptor ("creating-subscription");
    local.channels = {{"local", 0}};
    auto host = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      mesh::raw_mesh_node_options_t{
        .descriptor = std::move (local),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()},
      "entry",
      {"framework.spot"}});
    host->start ();
    const stateful::object_ref_t reference{stateful::object_kind_t::user_spot,
                                           "creating-room",
                                           7,
                                           1,
                                           "m6b-mesh",
                                           "creating-subscription"};
    const auto creating = begin_reserved_object (host->objects (), reference, "room", {});
    assert (creating.factory_owner);
    assert (await_task (host->objects ().contains_async (reference)));
    assert (!host->objects ().find (reference.kind, reference.key));
    host::spot_handle_t spot (host, reference);
    // Configure registers subscriptions before the same native record becomes Ready.
    spot.set_subscription ("local", "creating-topic");
    assert (host->get_or_create_spot (reference.key).status ().lifecycle_generation ()
            == reference.object_generation);
    assert (host->objects ().commit_create (creating.attempt) == stateful::stateful_error_t::none);
    assert (host->objects ().find (reference.kind, reference.key) == reference);
    auto publisher = host->entry_spot ();
    std::vector<std::string> delivered;
    const auto dispatch = [&] (const host::ready_record_t &owner,
                               const host::receive_record_t &record,
                               std::vector<zlink::message_t> parts, auto permit) {
        assert (record.kind == host::record_kind_t::spot_multicast);
        assert (parts.size () == 1 && parts.front ().to_string () == "payload");
        zlink::framework::runtime::handler_entry_t before_application_handler (
          record.before_application_handler, std::move (permit));
        before_application_handler ();
        delivered.push_back (owner.spot_id);
    };
    const auto publish = [&] (const std::string &topic) {
        await_task (
          publisher.publish ("local", topic, {zlink::message_t::from (std::string ("payload"))}));
        while (await_task (host->dispatch_ready (dispatch)) != 0) {
        }
    };
    publish ("creating-topic");
    assert ((delivered == std::vector<std::string>{reference.key}));
    delivered.clear ();
    assert (spot.close ());
    publish ("creating-topic");
    assert (delivered.empty ());

    auto failed_reference = reference;
    ++failed_reference.object_generation;
    const auto failed = begin_reserved_object (host->objects (), failed_reference, "room", {});
    assert (failed.factory_owner);
    host::spot_handle_t failed_spot (host, failed_reference);
    failed_spot.set_subscription ("local", "aborted-topic");
    assert (host->objects ().abort_create (failed.attempt) == stateful::stateful_error_t::none);
    assert (!await_task (host->objects ().contains_async (failed_reference)));

    auto replacement_reference = failed_reference;
    ++replacement_reference.object_generation;
    const auto replacement =
      begin_reserved_object (host->objects (), replacement_reference, "room", {});
    assert (replacement.factory_owner);
    assert (host->objects ().commit_create (replacement.attempt)
            == stateful::stateful_error_t::none);
    publish ("aborted-topic");
    assert (delivered.empty ());
    host::spot_handle_t replacement_spot (host, replacement_reference);
    replacement_spot.set_subscription ("local", "aborted-topic");
    failed_spot.unset_subscription ("local", "aborted-topic");
    bool stale_subscription_rejected = false;
    try {
        failed_spot.set_subscription ("local", "aborted-topic");
    }
    catch (const zlink::framework::framework_exception_t &error) {
        assert (error.kind () == zlink::framework::framework_error_kind_t::invalid_operation);
        stale_subscription_rejected = true;
    }
    assert (stale_subscription_rejected);
    publish ("aborted-topic");
    assert ((delivered == std::vector<std::string>{reference.key}));
    assert (replacement_spot.close ());
    auto actor_reference = replacement_reference;
    actor_reference.kind = stateful::object_kind_t::actor;
    actor_reference.key = "not-a-subscriber";
    const auto actor = begin_reserved_object (host->objects (), actor_reference, "actor", {});
    assert (actor.factory_owner);
    host::spot_handle_t actor_as_spot (host, actor_reference);
    bool actor_subscription_rejected = false;
    try {
        actor_as_spot.set_subscription ("local", "aborted-topic");
    }
    catch (const zlink::framework::framework_exception_t &error) {
        assert (error.kind () == zlink::framework::framework_error_kind_t::invalid_operation);
        actor_subscription_rejected = true;
    }
    assert (actor_subscription_rejected);
    actor_as_spot.unset_subscription ("local", "aborted-topic");
    assert (host->objects ().abort_create (actor.attempt) == stateful::stateful_error_t::none);
    host->close ();
}
}
