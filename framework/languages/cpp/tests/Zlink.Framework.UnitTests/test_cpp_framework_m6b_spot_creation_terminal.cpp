/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/cpp_source_root.hpp"
#include "../support/telemetry_observation.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "../support/m6b_cases.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "../support/raw_mesh_node_owner_test_access.hpp"
#include "../support/mesh_node_vertical_location_resolvers.hpp"
#include "runtime/host/app_internal.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/timers/async_delay.hpp"
#include <zlink/json.hpp>
#include "../support/m6b_counting_location_repository.hpp"
#include "../support/m6b_mesh_fixture.hpp"
#include "../support/stateful_object_sync.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <nlohmann/json.hpp>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstddef>
#include <exception>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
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
// The public Instance call payload of the Spot Close ready-route cases.
struct quest_probe_t
{
    static constexpr const char *packet_name = "quest.start";
};
}

template <> struct zlink::json::dto_traits<zlink::framework::test::m6b::quest_probe_t>
{
    static constexpr auto fields = std::tuple{};
};

namespace zlink::framework::test::m6b
{
namespace
{
class spot_creation_store_t final : public runtime::in_memory_location_repository_t
{
  public:
    std::atomic_int reads{0};
    std::atomic_int stored_results{0};
    std::function<void (const node_rid_t &)> lose_answer;
    std::atomic_bool delay_commit{false};
    task_completion_source_t<void> release;

    task_t<std::optional<creation_terminal_record_t>>
    read_creation_terminal (creation_operation_identity_t op, std::stop_token stop = {}) override
    {
        ++reads;
        auto record =
          co_await in_memory_location_repository_t::read_creation_terminal (std::move (op), stop);
        if (record)
            ++stored_results;
        co_return record;
    }

    task_t<object_complete_creation_result_t>
    complete_creation_core (object_complete_creation_request_t request,
                            std::stop_token stop = {}) override
    {
        const auto node = request.fence.target.node_rid;
        const bool delayed = delay_commit;
        if (delayed) {
            lose_answer (node);
            co_await release.task ();
        }
        auto result = co_await in_memory_location_repository_t::complete_creation_core (
          std::move (request), stop);
        assert (std::holds_alternative<object_creation_completed_result_t> (result));
        if (delayed)
            delay_commit = false;
        else if (lose_answer)
            lose_answer (node);
        co_return result;
    }
};

void verify_spot_source_creation (mesh_node_descriptor_t candidate)
{
    auto state = runtime_failure_fixture<detail::mesh_node_builder_state_t> ("m6b-mesh");
    state->core_context = std::make_shared<zlink::context_t> ();
    state->listen_endpoint = "tcp://127.0.0.1:0";
    state->routing_id = zlink::routing_id_t::from ("spot-creation-client");
    state->channels.emplace ("work", detail::mesh_channel_registration_t{100, {}, true, true});
    state->object_role = object_role_t::client;
    auto store = std::make_shared<spot_creation_store_t> ();
    store->configure_release_wait (0ms);
    std::mutex timer_mutex;
    service_collection_t services;
    services.add_singleton<detail::delay_owner_t> (
      std::make_unique<detail::delay_owner_t> (timer_mutex));
    services.add_factory<location_repository_t> (
      [store] (service_provider_t &) -> std::shared_ptr<location_repository_t> { return store; },
      service_lifetime_t::singleton);
    services.add_singleton<runtime::location_runtime_t> (
      std::make_unique<runtime::location_runtime_t> (*store));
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
    auto spots = detail::spot_node_runtime_t (state->spot_state).manager ();
    std::atomic_bool accept{false};
    std::atomic_int deliveries{0};
    std::optional<stateful::object_ref_t> created;
    std::array<std::shared_ptr<host::public_host_runtime_t>, 2> targets;
    for (auto &target : targets) {
        const auto name = &target == &targets.front () ? "spot-creation-A" : "spot-creation-B";
        target = std::make_shared<host::public_host_runtime_t> (
          host::host_options_t{runtime_failure_options (
            mesh::raw_mesh_node_options_t{.descriptor = descriptor (name)})});
        candidate.owner_id = name;
        const auto lease = std::get<owner_lease_claimed_t> (
                             store->claim_owner_lease (candidate.owner_id, 30s).result ().value ())
                             .token;
        target->configure_session_route_owner ([lease] { return lease; });
        target->configure_user_spot_operations (
          store,
          [&] (const auto &, const stateful::object_ref_t &object, const auto &, const auto &,
               const auto &) -> task_t<host::user_spot_materialize_result_t> {
              ++deliveries;
              created = object;
              const auto value = accept.load ();
              co_return host::user_spot_materialize_result_t{
                value,
                protocol::application_payload_t{
                  "room", "application/json", {static_cast<std::uint8_t> (value ? '1' : '2')}}};
          });
        target->start ();
        const auto status = target->status ();
        candidate.rid = status.routing_id ();
        candidate.endpoint = status.local_endpoint ();
        candidate.lifecycle_generation = status.lifecycle_generation ();
        candidate.placement_weight = 1;
        candidate.activation_concurrency.limit = 1;
        candidate.capacity.spot_types = {{.object_kind = placement_object_kind_t::user_spot,
                                          .stable_type = "room",
                                          .usage = {.limit = 8}}};
        candidate.lease_generation = lease.lease_generation;
        assert (store->update_mesh_node (candidate, location_write_intent_t::new_claim)
                  .result ()
                  .value ()
                  .status
                == location_write_status_t::stored);
        source->connect_peer (candidate.rid, candidate.endpoint, candidate.lifecycle_generation);
        const auto admit = [&] {
            (void) target->dispatch_ready ([] (const auto &, const auto &, auto, auto) {});
            std::this_thread::yield ();
        };
        const auto until = std::chrono::steady_clock::now () + 5s;
        while (!source->admitted_peer_epoch (candidate.rid, candidate.lifecycle_generation)
               && std::chrono::steady_clock::now () < until)
            admit ();
        assert (source->admitted_peer_epoch (candidate.rid, candidate.lifecycle_generation));
    }
    const auto pump = [&] {
        for (auto &target : targets)
            (void) target->dispatch_ready ([] (const auto &, const auto &, auto, auto) {});
        std::this_thread::yield ();
    };
    store->lose_answer = [&] (const node_rid_t &node) {
        auto registry = source->native_node ().transport ().operation_registry ();
        const auto rid = zlink::routing_id_t::from (std::string (node.value ()));
        assert (registry->fail_target (rid.to_bytes (),
                                       foundation::operation_terminal_t::route_unavailable)
                == 1);
    };
    provider.get_required<runtime::live_location_reader_t> ()
      .poll_mesh_sources ("m6b-mesh")
      .result ()
      .value ();
    auto &transport = source->native_node ().transport ();
    const auto run = [&] {
        auto pending = spots.create ("room").timeout (3s).async ();
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (!pending.await_ready () && std::chrono::steady_clock::now () < deadline)
            pump ();
        assert (pending.await_ready ());
        return pending.result ();
    };
    for (const bool approved : {true, false}) {
        accept = approved;
        created.reset ();
        const auto route = mesh::raw_mesh_node_owner_test_access_t::next_reply_route_id (transport);
        const int reads = store->reads;
        const int found = store->stored_results;
        const int before = deliveries;
        const auto response = run ();
        assert (deliveries == before + 1);
        // One outbound request, one target miss before Reserve and one source hit after commit.
        assert (mesh::raw_mesh_node_owner_test_access_t::next_reply_route_id (transport)
                == route + 1);
        assert (store->reads == reads + 2 && store->stored_results == found + 1);
        const auto &answer = response.value ();
        assert (answer.state
                == (approved ? spot_create_state_t::created : spot_create_state_t::rejected));
        assert (created && answer.spot.spot_id () == created->key);
        assert (answer.spot.object_generation () == created->object_generation);
        assert (answer.spot.mesh_name () == created->mesh_name);
        assert (answer.spot.node_rid ().value () == created->node_id);
        assert (answer.reply && answer.reply->decode<int> () == (approved ? 1 : 2));
    }

    accept = true;
    store->delay_commit = true;
    const auto route = mesh::raw_mesh_node_owner_test_access_t::next_reply_route_id (transport);
    const int reads = store->reads;
    const int before = deliveries;
    const int found = store->stored_results;
    const auto missing = run ();
    assert (!missing && missing.error ()->kind () == framework_error_kind_t::unavailable);
    assert (mesh::raw_mesh_node_owner_test_access_t::next_reply_route_id (transport) == route + 1);
    assert (deliveries == before + 1 && store->reads == reads + 2
            && store->stored_results == found);
    store->release.complete (result_t<void>::success ());
    const auto until = std::chrono::steady_clock::now () + 5s;
    while (store->delay_commit && std::chrono::steady_clock::now () < until)
        pump ();
    assert (!store->delay_commit);

    store->lose_answer = {};
    const auto excluded = mesh::raw_mesh_node_owner_test_access_t::fail_first_registration (
      transport, targets[0]->status ().routing_id (), targets[1]->status ().routing_id ());
    const auto alternate = run ().value ();
    assert (alternate.state == spot_create_state_t::created);
    assert (*excluded && alternate.spot.node_rid ().value () != (*excluded)->to_string ());
    assert (deliveries == before + 2 && store->reads == reads + 3);
    assert (mesh::raw_mesh_node_owner_test_access_t::next_reply_route_id (transport) == route + 3);
    for (auto &target : targets)
        target->close ();
    service.stop ();
    location.stop ();
}
} // namespace

bool verify_remote_user_spot_create_close_terminal_once (bool cleanup_only,
                                                         std::string_view scenario)
{
    using namespace zlink::framework;
    struct creation_store_t final : counting_location_repository_t
    {
        std::function<void ()> before_write;
        std::function<void ()> after_write;

        task_t<object_complete_creation_result_t>
        complete_creation_core (object_complete_creation_request_t request,
                                std::stop_token stop) override
        {
            if (before_write)
                before_write ();
            auto result = co_await counting_location_repository_t::complete_creation_core (
              std::move (request), stop);
            if (after_write)
                after_write ();
            co_return result;
        }
    };
    auto store = std::make_shared<creation_store_t> ();
    const auto claimed = store->claim_owner_lease ("target-owner", 30s).result ().value ();
    const auto *owner = std::get_if<owner_lease_claimed_t> (&claimed);
    assert (owner);
    mesh_node_descriptor_t target_location{
      .mesh_name = "m6b-mesh",
      .rid = zlink::routing_id_t::from ("user-target"),
      .lifecycle_generation = 1,
      .descriptor_revision = 1,
      .endpoint = "tcp://127.0.0.1:1",
      .application_version = 1,
      .object_capabilities = {{.object_kind = placement_object_kind_t::user_spot,
                               .stable_type = "room",
                               .policy = maintenance_policy_kind_t::recreate},
                              {.object_kind = placement_object_kind_t::instance_spot,
                               .stable_type = "quest",
                               .policy = maintenance_policy_kind_t::recreate}},
      .object_role = object_role_t::server,
      .capacity = {.spots = {.limit = 100},
                   .spot_types = {{.object_kind = placement_object_kind_t::instance_spot,
                                   .stable_type = "quest",
                                   .usage = {.limit = 100}}}},
      .state = framework_runtime_state_t::serving,
      .security_identity = "test",
      .owner_id = owner->token.owner_id,
      .lease_generation = owner->token.lease_generation};
    assert (store->update_mesh_node (target_location, location_write_intent_t::new_claim)
              .result ()
              .value ()
              .status
            == location_write_status_t::stored);

    if (!cleanup_only && scenario.empty ())
        verify_spot_source_creation (target_location);
    const std::string spot_id = "remote-room";
    const std::vector<std::byte> creation_payload{std::byte{0x41}, std::byte{0x42}};
    const std::vector<std::uint8_t> raw_creation_payload{0x41, 0x42};
    const object_reserve_request_t reserve{
      .key = {placement_object_kind_t::user_spot, spot_id},
      .intent = {.stable_type = "room"},
      .target = {.mesh_name = "m6b-mesh",
                 .node_rid = node_rid_t::from_string ("user-target"),
                 .node_lifecycle_generation = 1,
                 .owner = owner->token},
      .creating_payload = {std::byte{0x7f}},
      .capacity_bundle = {
        .spot_slots = 1,
        .spot_type = spot_type_capacity_delta_t{
          .object_kind = placement_object_kind_t::user_spot, .stable_type = "room", .slots = 1}}};

    auto source = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("user-source"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    auto instance_dispatch_diagnostics =
      std::make_shared<test::telemetry_observations_t<message_dispatch_error_event_t>> ();
    const auto dispatch_diagnostic_snapshot = [instance_dispatch_diagnostics] {
        return instance_dispatch_diagnostics->snapshot ();
    };
    auto target_options = host::host_options_t{
      .mesh =
        mesh::raw_mesh_node_options_t{
          .descriptor = descriptor ("user-target"),
          .runtime_failures =
            std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()},
      .user_spot_operation_replay_retention = 50ms};
    target_options.mesh.dispatch.message_flow (message_flow_log_mode_t::normal);
    detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      target_options.mesh.dispatch,
      [instance_dispatch_diagnostics] (const message_dispatch_error_event_t &event) {
          if (event.surface == dispatch_error_surface_t::instance_spot) {
              assert (event.action
                      == (event.message_kind == dispatch_message_kind_t::request
                            ? dispatch_error_action_t::reply_error
                            : dispatch_error_action_t::drop));
              assert (event.error_message);
              instance_dispatch_diagnostics->record (event);
          }
      });
    auto target = std::make_shared<host::public_host_runtime_t> (std::move (target_options));
    target->configure_session_route_owner ([owner] { return owner->token; });
    std::size_t materialize_count = 0;
    std::size_t exceptional_callback_count = 0;
    task_completion_source_t<void> late_spot_release;
    std::promise<bool> late_spot_settlement;
    auto late_spot_settled = late_spot_settlement.get_future ();
    std::atomic_bool late_spot_staged{false};
    if (!scenario.empty ()) {
        task_completion_source_t<void> resume;
        std::promise<void> entered;
        auto started = entered.get_future ();
        if (scenario == "store")
            store->before_write = [] { throw std::invalid_argument ("creation write"); };
        if (scenario == "commit")
            store->after_write = [&] {
                const auto object = target->objects ()
                                      .find_async (stateful::object_kind_t::user_spot, spot_id)
                                      .result ()
                                      .value ();
                assert (object);
                const auto joined =
                  target->objects ()
                    .begin_reserved_object_async (*object, "room", raw_creation_payload)
                    .result ()
                    .value ();
                assert (joined.status == stateful::create_status_t::joined);
                const auto aborted = target->objects ().abort_create (joined.attempt);
                assert (aborted == stateful::stateful_error_t::none);
                assert (target->objects ().try_begin_maintenance_inventory ().result ().value ());
            };
        bool first = true;
        target->configure_user_spot_operations (
          store,
          [&] (const auto &, const stateful::object_ref_t &, const std::string &,
               const std::vector<std::byte> &, const std::string &)
            -> zlink::framework::task_t<host::user_spot_materialize_result_t> {
              if (std::exchange (first, false)) {
                  entered.set_value ();
                  co_await resume.task ();
              }
              co_return host::user_spot_materialize_result_t{true, std::nullopt};
          });
        target->start ();
        const auto submit = [&] (const protocol::user_spot_create_header_t &header) {
            auto completion = std::make_shared<std::promise<protocol::user_spot_create_reply_t>> ();
            auto response = completion->get_future ();
            const auto submitted =
              target
                ->create_user_spot_remote (target->status ().routing_id (), header,
                                           raw_creation_payload, 5s,
                                           [completion] (auto, auto reply, auto) {
                                               if (reply)
                                                   completion->set_value (reply.value ());
                                               else
                                                   completion->set_exception (reply.exception ());
                                           })
                .result ();
            assert (submitted && submitted.value ());
            return response;
        };
        const auto due = std::chrono::system_clock::now () + 5s;
        const auto id = target->status ().routing_id ();
        const auto generation = target->status ().lifecycle_generation ();
        const protocol::user_spot_create_header_t command{
          1,
          {99, 2},
          id.to_bytes (),
          generation,
          spot_id,
          "room",
          static_cast<std::uint64_t> (
            std::chrono::duration_cast<std::chrono::milliseconds> (due.time_since_epoch ())
              .count ()),
          id.to_bytes (),
          generation,
          {std::string (protocol::kCreationRequestPacketName), "application/octet-stream"}};
        auto done = submit (command);
        const auto dispatch_creation = [&] {
            return target->dispatch_ready ([] (const host::ready_record_t &,
                                               const host::receive_record_t &,
                                               std::vector<zlink::message_t>, auto) {});
        };
        auto dispatched = dispatch_creation ();
        assert (started.wait_for (5s) == std::future_status::ready);
        if (scenario == "drain") {
            // force_close_all releases the session just before the infrastructure drain.
            auto marker = std::make_shared<int> (0);
            std::weak_ptr<int> session = marker;
            target->sessions ().open ("drain-probe", [marker] {});
            marker.reset ();
            assert (!session.expired ());
            auto closing = std::async (std::launch::async, [target] { target->close (); });
            const auto limit = std::chrono::steady_clock::now () + 5s;
            while (!session.expired () && std::chrono::steady_clock::now () < limit)
                std::this_thread::yield ();
            assert (session.expired ());
            const auto early = closing.wait_for (100ms);
            resume.complete (result_t<void>::success ());
            closing.get ();
            assert (early == std::future_status::timeout);
            const auto ready =
              store->read_authority (runtime::spot_authority_key (spot_id)).result ().value ();
            const auto *active = std::get_if<authority_snapshot_t> (&ready);
            assert (active && !active->pending_creation);
        } else {
            resume.complete (result_t<void>::success ());
            assert (done.wait_for (5s) == std::future_status::ready);
            const auto reply = done.get ();
            assert (reply.result == protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED);
            if (scenario == "commit")
                assert (reply.header.failure_code
                        == protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED);
            if (scenario == "commit")
                target->objects ().end_maintenance_inventory ().result ().value ();
            assert (std::holds_alternative<authority_missing_t> (
              store->read_authority (runtime::spot_authority_key (spot_id)).result ().value ()));
            assert (!target->objects ()
                       .find_async (stateful::object_kind_t::user_spot, spot_id)
                       .result ()
                       .value ());
            store->before_write = {};
            store->after_write = {};
            auto retry = command;
            ++retry.correlation;
            ++retry.operation.low;
            auto second = submit (retry);
            assert (dispatch_creation ().result ().value () == 1);
            assert (second.wait_for (5s) == std::future_status::ready);
            assert (second.get ().result == protocol::pb::USER_SPOT_CREATE_RESULT_CREATED);
            target->close ();
        }
        return dispatched.result ().value () == 1;
    }
    target->configure_user_spot_operations (
      store,
      [&] (const auto &, const stateful::object_ref_t &object, const std::string &stable_type,
           const std::vector<std::byte> &creation, const std::string &)
        -> zlink::framework::task_t<
          zlink::framework::runtime::host::user_spot_materialize_result_t> {
          assert (object.object_generation != 0);
          assert (stable_type == "room");
          assert (creation == creation_payload);
          if (object.key == "callback-throws") {
              ++exceptional_callback_count;
              throw std::runtime_error ("User Spot callback failed");
          }
          if (object.key == "callback-cancels") {
              ++exceptional_callback_count;
              std::rethrow_exception (detail::make_cancellation_exception ("User Spot shutdown"));
          }
          if (object.key == "callback-rejects") {
              ++exceptional_callback_count;
              co_return host::user_spot_materialize_result_t{
                false, protocol::application_payload_t{"room", "application/octet-stream", {0x52}}};
          }
          if (object.key == "callback-accepts-after-deadline") {
              late_spot_staged.store (true);
              co_await late_spot_release.task ();
              co_return host::user_spot_materialize_result_t{
                true, std::nullopt, [&] (bool ready) -> task_t<void> {
                    late_spot_staged.store (ready);
                    late_spot_settlement.set_value (ready);
                    co_return;
                }};
          }
          ++materialize_count;
          co_return host::user_spot_materialize_result_t{true, std::nullopt};
      });
    if (cleanup_only) {
        task_completion_source_t<void> cleanup_release;
        bool cleanup_started = false;
        target->configure_user_spot_operations (
          store,
          [&] (const auto &, const stateful::object_ref_t &, const std::string &,
               const std::vector<std::byte> &, const std::string &)
            -> zlink::framework::task_t<
              zlink::framework::runtime::host::user_spot_materialize_result_t> {
              // Revoke this reservation after materialization so publication fails.
              const auto current =
                store->read_authority (runtime::spot_authority_key (spot_id)).result ().value ();
              const auto *creating = std::get_if<authority_snapshot_t> (&current);
              assert (creating && creating->pending_creation);
              const object_reservation_fence_t fence{creating->pending_creation->reservation_id,
                                                     creating->store_version,
                                                     creating->object_generation,
                                                     creating->authority_owner_generation,
                                                     creating->allocation.target,
                                                     creating->allocation.capacity_bundle};
              (void) store->abort ({reserve.key, fence}).result ().value ();
              co_return host::user_spot_materialize_result_t{true, std::nullopt,
                                                             [&] (bool ready) -> task_t<void> {
                                                                 assert (!ready);
                                                                 cleanup_started = true;
                                                                 return cleanup_release.task ();
                                                             }};
          });
        target->start ();
        std::promise<
          std::pair<foundation::operation_terminal_t, protocol::user_spot_create_reply_t>>
          reply_completion;
        auto local_reply = reply_completion.get_future ();
        const auto deadline_ms =
          static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                        std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                        .count ());
        const protocol::user_spot_create_header_t request{
          1,
          {99, 1},
          target->status ().routing_id ().to_bytes (),
          target->status ().lifecycle_generation (),
          spot_id,
          "room",
          deadline_ms,
          target->status ().routing_id ().to_bytes (),
          target->status ().lifecycle_generation (),
          {std::string (protocol::kCreationRequestPacketName), "application/octet-stream"}};
        const auto submitted =
          target
            ->create_user_spot_remote (
              target->status ().routing_id (), request, raw_creation_payload, 5s,
              [&] (foundation::operation_terminal_t terminal,
                   result_t<protocol::user_spot_create_reply_t> completion_reply,
                   std::optional<protocol::application_payload_t>) {
                  auto reply = std::move (completion_reply.value ());
                  reply_completion.set_value ({terminal, std::move (reply)});
              })
            .result ();
        assert (submitted && submitted.value ());
        auto dispatched =
          target->dispatch_ready ([] (const host::ready_record_t &, const host::receive_record_t &,
                                      std::vector<zlink::message_t>, auto) {});
        const auto pending_before_cleanup = target->pending_operation_count ();
        cleanup_release.complete (result_t<void>::success ());
        const auto result = dispatched.result ();
        const auto [reply_terminal, reply] = local_reply.get ();
        const auto pending_after_cleanup = target->pending_operation_count ();
        test::acknowledge_delivery (std::chrono::steady_clock::now () + 5s);
        target->close ();
        std::cout << "cleanup_started=" << cleanup_started
                  << " pending_before_cleanup=" << pending_before_cleanup
                  << " pending_after_cleanup=" << pending_after_cleanup << " rejected="
                  << (reply.result == protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED) << std::endl;
        return result && result.value () == 1 && cleanup_started && pending_before_cleanup == 1
               && pending_after_cleanup == 0
               && reply_terminal == foundation::operation_terminal_t::completed
               && reply.result == protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED;
    }
    std::size_t instance_activation_count = 0;
    std::size_t instance_prepare_count = 0;
    bool fail_dispatch_once = false;
    std::optional<framework_error_kind_t> injected_activation_failure;
    dispatch_error_reason_t injected_failure_reason = dispatch_error_reason_t::handler_exception;
    bool close_during_instance_turn = false;
    std::shared_ptr<std::promise<void>> instance_close_completed;
    const std::weak_ptr<host::public_host_runtime_t> weak_target = target;
    target->configure_instance_spot_operations (
      store, [owner] { return owner->token; },
      host::instance_spot_activation_materializer_t{
        [&instance_prepare_count] (
          const protocol::instance_spot_activation_header_t &activation,
          const authority_snapshot_t &,
          std::function<task_t<void> (bool)> &) -> zlink::framework::task_t<bool> {
            ++instance_prepare_count;
            assert (!activation.target.spot_id.empty ());
            co_return true;
        },
        [&instance_activation_count, &store, &fail_dispatch_once, &close_during_instance_turn,
         &instance_close_completed, &injected_activation_failure,
         weak_target] (std::shared_ptr<const protocol::instance_activation_message_t> command,
                       std::function<task_t<zlink::message_t> (std::function<void ()> &)>,
                       std::function<void ()> accept_activation) {
            const auto &activation = command->activation;
            const auto &metadata = command->metadata;
            const auto &application = command->application_payload;
            if (injected_activation_failure) {
                const auto failure =
                  runtime::messaging::request_failure_mapper_t{}.target_failure_reply (
                    *injected_activation_failure);
                assert (failure);
                return task_t<host::instance_spot_activation_result_t> (
                  result_t<host::instance_spot_activation_result_t>::success (
                    {failure->terminal_result, failure->failure_code, std::nullopt}));
            }
            accept_activation ();
            ++instance_activation_count;
            assert (activation.target.stable_type == "quest");
            assert (activation.request);
            const auto authority =
              store
                ->read_authority (
                  zlink::framework::runtime::spot_authority_key (activation.target.spot_id))
                .result ()
                .value ();
            const auto *authority_snapshot = std::get_if<authority_snapshot_t> (&authority);
            assert (authority_snapshot);
            assert ((metadata == std::map<std::string, std::string>{{"trace", "abc"}}));
            assert (application.packet_name () == "quest.start");
            if (std::exchange (fail_dispatch_once, false))
                throw std::runtime_error ("injected failure after Ready publication");
            std::function<void ()> accepted_turn_terminal;
            if (close_during_instance_turn) {
                const auto runtime = weak_target.lock ();
                assert (runtime);
                auto close = runtime
                               ->begin_instance_spot_close (
                                 activation.target.stable_type, activation.target.spot_id,
                                 authority_snapshot->object_generation,
                                 authority_snapshot->authority_owner_generation)
                               .result ();
                assert (close && close.value ().release);
                accepted_turn_terminal = [release = std::move (close.value ().release),
                                          completed = instance_close_completed] () mutable {
                    const auto released = release ().result ();
                    assert (released && released.value ());
                    if (completed)
                        completed->set_value ();
                };
            }
            return task_t<host::instance_spot_activation_result_t> (
              result_t<host::instance_spot_activation_result_t>::success (
                {wire_pb::REQUEST_TERMINAL_RESULT_OK, wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
                 protocol::application_payload_t{"quest.reply", "application/json", {'{', '}'}},
                 std::move (accepted_turn_terminal)}));
        }});
    source->start ();
    target->start ();
    assert (
      source->connect_peer (target->status ().local_endpoint (), target->status ().routing_id ()));
    auto deadline = std::chrono::steady_clock::now () + 5s;
    auto dispatch = [] (const host::ready_record_t &, const host::receive_record_t &,
                        std::vector<zlink::message_t>, auto) {};
    while (
      (!ready_peer (source->transport ().topology (), target->status ().routing_id ().to_bytes ())
       || !ready_peer (target->transport ().topology (),
                       source->status ().routing_id ().to_bytes ()))
      && std::chrono::steady_clock::now () < deadline) {
        (void) source->dispatch_ready (dispatch);
        (void) target->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (source->transport ().topology ().peer (target->status ().routing_id ().to_bytes ()));

    std::optional<protocol::reply_header_t> instance_reply_header;
    std::optional<protocol::application_payload_t> instance_reply_payload;
    protocol::instance_spot_activation_header_t instance_request{
      {target->status ().routing_id ().to_bytes (), target->status ().lifecycle_generation (),
       "instance-1", "m6b-mesh", "quest", "descriptor-1",
       static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                     std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                     .count ())},
      source->status ().lifecycle_generation (),
      source->status ().routing_id ().to_bytes (),
      std::string ("entry"),
      true,
      {123, 456},
      0,
      true};
    const auto replay_instance_request = instance_request;
    assert (source
              ->activate_instance_spot_remote (
                target->status ().routing_id (), std::move (instance_request),
                std::map<std::string, std::string>{{"trace", "abc"}},
                {"quest.start", "application/json", {'{', '}'}}, 5s,
                [&] (foundation::operation_terminal_t terminal, protocol::reply_header_t header,
                     std::optional<protocol::application_payload_t> reply_payload) {
                    assert (terminal == foundation::operation_terminal_t::completed);
                    instance_reply_header = header;
                    instance_reply_payload = std::move (reply_payload);
                })
              .result ()
              .value ());
    deadline = std::chrono::steady_clock::now () + 5s;
    while (!instance_reply_header && std::chrono::steady_clock::now () < deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) source->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (instance_reply_header);
    assert (instance_reply_header->terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    assert (instance_reply_payload);
    assert (instance_reply_payload->packet_name () == "quest.reply");
    assert (instance_prepare_count == 1);
    assert (instance_activation_count == 1);

    const auto ready_authority = store
                                   ->read_authority (zlink::framework::runtime::spot_authority_key (
                                     replay_instance_request.target.spot_id))
                                   .result ()
                                   .value ();
    const auto *instance_ready = std::get_if<authority_snapshot_t> (&ready_authority);
    assert (instance_ready
            && instance_ready->allocation.state == placement_allocation_state_t::active);
    std::ifstream close_fixture_input (
      zlink::framework::test::runtime_fixture ("conformance/spot-close-v1.json"));
    assert (close_fixture_input);
    const auto close_fixture = nlohmann::json::parse (close_fixture_input);
    std::uint64_t ready_case_operation = 1000;
    // The public Instance call path: a Store resolver whose route cache keeps the
    // Ready route it resolved before Close, and the source host as the activator.
    location_options_t route_cache_options;
    route_cache_options.route_cache_max_age = 30s;
    const auto route_resolver_owner =
      std::make_shared<runtime::store_location_resolvers_t> (*store, route_cache_options);
    auto &route_resolver = *route_resolver_owner;
    serializer_registry_t serializers;
    zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    auto channels = detail::channel_runtime_t::from (builder.message_bus ());
    channels.bind_serializers (serializers);
    channels.bind_spot_address_resolver (route_resolver_owner);
    channels.bind_instance_spot_activator (
      [] (const spot_id_t &, const detail::spot_activation_intent_t &,
          const std::optional<runtime::spot_address_t> &, const std::string &, std::type_index,
          std::function<serialized_payload_t (serializer_registry_t &)>,
          const std::map<std::string, std::string> &,
          std::chrono::system_clock::time_point) -> task_t<result_t<void>> {
          co_return result_t<void>::failure (framework_error_kind_t::internal_failure,
                                             "unused one-way activation");
      },
      [&] (const spot_id_t &spot_id, const detail::spot_activation_intent_t &intent,
           const std::optional<runtime::spot_address_t> &cached_route, std::string,
           std::function<serialized_payload_t (serializer_registry_t &)>,
           detail::instance_spot_request_context_t &request,
           std::map<std::string, std::string>) -> request_task_t<zlink::message_t> {
          const auto timeout = request.remaining ();
          // The same activation header the app builds for a cached or a cold route.
          auto header = replay_instance_request;
          header.operation = {123, ready_case_operation++};
          header.target.spot_id = std::string (spot_id);
          header.target.deadline_unix_ms = static_cast<std::uint64_t> (
            std::chrono::duration_cast<std::chrono::milliseconds> (
              std::chrono::system_clock::now ().time_since_epoch () + timeout)
              .count ());
          if (cached_route) {
              header.target.object_generation = cached_route->object_generation;
              header.target.authority_owner_generation = cached_route->authority_owner_generation;
              header.target.owner_id = cached_route->owner.owner_id;
              header.target.owner_lease_generation =
                static_cast<std::uint64_t> (cached_route->owner.lease_generation);
              header.target.store_version = cached_route->store_version;
              header.target.instance_intent = intent.instance;
              header.target.deadline_unix_ms = 0;
          }
          auto completion = std::make_shared<task_completion_source_t<zlink::message_t>> ();
          auto output = completion->task ();
          std::map<std::string, std::string> metadata{{"trace", "abc"}};
          const auto submitted = co_await source->activate_instance_spot_remote (
            target->status ().routing_id (), std::move (header), std::move (metadata),
            {"quest.start", "application/json", {'{', '}'}}, timeout,
            [completion] (foundation::operation_terminal_t terminal, protocol::reply_header_t reply,
                          std::optional<protocol::application_payload_t> payload) {
                if (terminal != foundation::operation_terminal_t::completed) {
                    completion->complete (result_t<zlink::message_t>::failure (
                      framework_error_kind_t::unavailable, "activation transport failed"));
                } else if (reply.terminal_result != wire_pb::REQUEST_TERMINAL_RESULT_OK) {
                    completion->complete (detail::result_access_t::failure<zlink::message_t> (
                      runtime::messaging::request_failure_mapper_t{}.reply_header_exception (
                        reply.terminal_result, reply.failure_code, "Instance Spot request")));
                } else {
                    assert (payload);
                    completion->complete (result_t<zlink::message_t>::success (
                      zlink::message_t::from (std::move (payload->payload_bytes ()))));
                }
            });
          if (!submitted)
              completion->complete (result_t<zlink::message_t>::failure (
                framework_error_kind_t::unavailable, "activation was not admitted"));
          if (submitted)
              co_await detail::request_admitted_t{};
          co_return co_await output;
      });
    auto instance_route = builder.route_client (serializers);
    std::size_t ready_route_cold_activations = 0;
    const auto verify_ready_route_cases = [&] (const std::string &authority,
                                               const authority_snapshot_t &ready) {
        for (const auto &scenario : close_fixture.at ("readyRouteCases")) {
            const auto &given = scenario.at ("given");
            const auto &expected = scenario.at ("expect");
            if (given.at ("authority") != authority)
                continue;
            assert (given.at ("ownerFence") == "mismatch");
            for (const auto &intent : given.at ("instanceIntent")) {
                auto request = replay_instance_request;
                request.has_metadata = false;
                if (injected_activation_failure)
                    request.target.spot_id = "instance-failing";
                request.target.object_generation = ready.object_generation;
                request.target.authority_owner_generation =
                  ready.authority_owner_generation + (injected_activation_failure ? 0 : 1);
                // Keep the fixture's ownerFence=mismatch across a public cold
                // activation too: an authority token from an older incarnation
                // alone no longer represents a current owner mismatch.
                request.target.owner_id =
                  ready.owner.owner_id + (injected_activation_failure ? "" : "-stale");
                request.target.owner_lease_generation =
                  static_cast<std::uint64_t> (ready.owner.lease_generation);
                request.target.store_version = ready.store_version;
                request.target.instance_intent = intent.get<bool> ();
                request.request = given.at ("messageKind") == "request";
                // A Ready one-way carries operation ID 0 (06-wire-protocol.ko.md:294).
                request.operation = request.request
                                      ? protocol::wire_operation_id_t{123, ready_case_operation++}
                                      : protocol::wire_operation_id_t{};
                const auto prepares_before = instance_prepare_count;
                const auto handlers_before = instance_activation_count;
                const auto reservations_before = store->reservation_calls.load ();
                const auto reads_before = store->authority_reads.load ();
                instance_reply_header.reset ();
                instance_reply_payload.reset ();
                deadline = std::chrono::steady_clock::now () + 5s;
                // The preceding operation finished before resetting its owned observations.
                test::acknowledge_delivery (deadline);
                instance_dispatch_diagnostics->clear ();
                std::size_t terminal_count = 0;
                // Failover policy §4.4: the public Instance intent call still uses
                // the Ready route its resolver cached before Close released authority.
                const bool public_call =
                  request.request && request.target.instance_intent && authority == "Missing";
                std::optional<task_t<quest_probe_t>> public_reply;
                if (public_call) {
                    public_reply.emplace (
                      instance_route
                        .request_to_spot (spot_id_t (replay_instance_request.target.spot_id),
                                          quest_probe_t{})
                        .instance_spot ("quest")
                        .timeout (5s)
                        .async<quest_probe_t> ());
                } else if (request.request) {
                    assert (source
                              ->activate_instance_spot_remote (
                                target->status ().routing_id (), request, std::nullopt,
                                {"quest.start", "application/json", {'{', '}'}}, 5s,
                                [&] (foundation::operation_terminal_t terminal,
                                     protocol::reply_header_t header,
                                     std::optional<protocol::application_payload_t> payload) {
                                    assert (terminal
                                            == foundation::operation_terminal_t::completed);
                                    ++terminal_count;
                                    instance_reply_header = header;
                                    instance_reply_payload = std::move (payload);
                                })
                              .result ()
                              .value ());
                } else {
                    assert (source
                              ->send_instance_spot_activation_remote (
                                target->status ().routing_id (), request, std::nullopt,
                                {"quest.start", "application/json", {'{', '}'}})
                              .result ()
                              .value ());
                }
                while ((public_call       ? !public_reply->await_ready ()
                        : request.request ? !instance_reply_header
                                          : dispatch_diagnostic_snapshot ().empty ())
                       && std::chrono::steady_clock::now () < deadline) {
                    (void) target->dispatch_ready (dispatch);
                    (void) source->dispatch_ready (dispatch);
                    std::this_thread::sleep_for (1ms);
                }
                // dispatch_ready/actual request completion has crossed the producer boundary.
                test::acknowledge_delivery (deadline);
                assert (store->authority_reads.load () > reads_before);
                if (injected_activation_failure) {
                    const auto diagnostics = dispatch_diagnostic_snapshot ();
                    assert (diagnostics.size () == 1);
                    const auto &event = diagnostics.front ();
                    assert (event.message_kind
                            == (request.request ? dispatch_message_kind_t::request
                                                : dispatch_message_kind_t::send));
                    const auto expected_failure =
                      runtime::messaging::request_failure_mapper_t{}.target_failure_reply (
                        *injected_activation_failure);
                    const auto expected_error =
                      runtime::messaging::request_failure_mapper_t{}.reply_header_exception (
                        expected_failure->terminal_result, expected_failure->failure_code,
                        "Instance Spot activation");
                    assert (event.error_type == typeid (framework_exception_t).name ());
                    assert (event.reason == injected_failure_reason);
                    assert (event.error_message == expected_error.what ());
                    if (request.request) {
                        assert (terminal_count == 1 && instance_reply_header);
                        assert (instance_reply_header->terminal_result
                                == expected_failure->terminal_result);
                        assert (instance_reply_header->failure_code
                                == expected_failure->failure_code);
                    } else {
                        assert (!instance_reply_header);
                    }
                    continue;
                }
                if (public_call) {
                    // The cached route reached the owner, whose Ready owner fence
                    // refused it before admission; the request then cold-activated.
                    assert (public_reply->await_ready () && public_reply->result ());
                    assert (expected.at ("messageTerminal") == "reply");
                    assert (expected.at ("messageTerminalCount") == 1);
                    const auto diagnostics = dispatch_diagnostic_snapshot ();
                    assert (diagnostics.size () == 1);
                    assert (diagnostics.front ().reason == dispatch_error_reason_t::stale_target);
                    ++ready_route_cold_activations;
                } else if (request.request) {
                    assert (instance_reply_header);
                    const auto kind = runtime::messaging::request_failure_mapper_t{}
                                        .reply_header_exception (
                                          instance_reply_header->terminal_result,
                                          instance_reply_header->failure_code, "Ready owner fence")
                                        .kind ();
                    const auto terminal_name =
                      kind == framework_error_kind_t::unavailable ? "Unavailable" : "unexpected";
                    assert (expected.at ("messageTerminal") == terminal_name);
                    assert (expected.at ("messageTerminalCount") == terminal_count);
                    assert (!instance_reply_payload);
                    const auto diagnostics = dispatch_diagnostic_snapshot ();
                    assert (diagnostics.size () == 1);
                    assert (diagnostics.front ().message_kind == dispatch_message_kind_t::request);
                    assert (diagnostics.front ().action == dispatch_error_action_t::reply_error);
                    assert (diagnostics.front ().reason == dispatch_error_reason_t::stale_target);
                } else {
                    assert (!instance_reply_header);
                    std::vector<std::string> expected_diagnostics;
                    for (const auto &expected_kind : expected.at ("diagnostics")) {
                        assert (expected_kind == "Unavailable");
                        // The owner refuses a stale Ready owner fence before admission.
                        const auto wire =
                          runtime::messaging::request_failure_mapper_t{}.target_failure_reply (
                            framework_error_kind_t::unavailable,
                            static_cast<std::uint32_t> (
                              protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
                        assert (wire);
                        expected_diagnostics.emplace_back (
                          runtime::messaging::request_failure_mapper_t{}
                            .reply_header_exception (wire->terminal_result, wire->failure_code,
                                                     "Instance Spot activation")
                            .what ());
                    }
                    const auto diagnostics = dispatch_diagnostic_snapshot ();
                    assert (diagnostics.size () == expected_diagnostics.size ());
                    for (std::size_t index = 0; index < diagnostics.size (); ++index) {
                        const auto &event = diagnostics[index];
                        assert (event.error_message == expected_diagnostics[index]);
                        assert (detail::enum_name (event.surface)
                                == expected.at ("surface").get<std::string> ());
                        assert (detail::enum_name (event.reason)
                                == expected.at ("reason").get<std::string> ());
                        assert (event.exception);
                        try {
                            std::rethrow_exception (event.exception);
                        }
                        catch (const framework_exception_t &error) {
                            assert (error.kind () == framework_error_kind_t::unavailable);
                        }
                    }
                }
                assert (expected.at ("factoryCalls") == instance_prepare_count - prepares_before);
                assert (expected.at ("handlerCalls")
                        == instance_activation_count - handlers_before);
                assert (expected.at ("missingPlacementCalls")
                        == store->reservation_calls.load () - reservations_before);
            }
        }
    };
    verify_ready_route_cases ("Ready", *instance_ready);
    const auto after_stale_ready =
      store
        ->read_authority (
          zlink::framework::runtime::spot_authority_key (replay_instance_request.target.spot_id))
        .result ()
        .value ();
    const auto *unchanged_ready = std::get_if<authority_snapshot_t> (&after_stale_ready);
    assert (unchanged_ready && unchanged_ready->store_version == instance_ready->store_version);
    assert (unchanged_ready->object_generation == instance_ready->object_generation);
    assert (unchanged_ready->authority_owner_generation
            == instance_ready->authority_owner_generation);
    instance_reply_header.reset ();
    instance_reply_payload.reset ();
    assert (source
              ->activate_instance_spot_remote (
                target->status ().routing_id (), replay_instance_request,
                std::map<std::string, std::string>{{"trace", "abc"}},
                {"quest.start", "application/json", {'{', '}'}}, 5s,
                [&] (foundation::operation_terminal_t terminal, protocol::reply_header_t header,
                     std::optional<protocol::application_payload_t> reply_payload) {
                    assert (terminal == foundation::operation_terminal_t::completed);
                    instance_reply_header = header;
                    instance_reply_payload = std::move (reply_payload);
                })
              .result ()
              .value ());
    deadline = std::chrono::steady_clock::now () + 5s;
    while (!instance_reply_header && std::chrono::steady_clock::now () < deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) source->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (instance_reply_header
            && instance_reply_header->terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    assert (instance_reply_payload && instance_reply_payload->packet_name () == "quest.reply");
    assert (instance_prepare_count == 2);
    assert (instance_activation_count == 2);

    instance_reply_header.reset ();
    instance_reply_payload.reset ();
    assert (source
              ->activate_instance_spot_remote (
                target->status ().routing_id (), replay_instance_request,
                std::map<std::string, std::string>{{"trace", "abc"}},
                {"quest.start", "application/json", {'[', ']'}}, 5s,
                [&] (foundation::operation_terminal_t terminal, protocol::reply_header_t header,
                     std::optional<protocol::application_payload_t> reply_payload) {
                    assert (terminal == foundation::operation_terminal_t::completed);
                    instance_reply_header = header;
                    instance_reply_payload = std::move (reply_payload);
                })
              .result ()
              .value ());
    deadline = std::chrono::steady_clock::now () + 5s;
    while (!instance_reply_header && std::chrono::steady_clock::now () < deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) source->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (instance_reply_header
            && instance_reply_header->terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    assert (instance_reply_payload && instance_reply_payload->packet_name () == "quest.reply");
    assert (instance_prepare_count == 3);
    assert (instance_activation_count == 3);

    auto failing_request = replay_instance_request;
    failing_request.target.spot_id = "instance-failing";
    failing_request.operation = {123, 457};
    failing_request.target.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                    .count ());
    fail_dispatch_once = true;
    instance_reply_header.reset ();
    instance_reply_payload.reset ();
    assert (source
              ->activate_instance_spot_remote (
                target->status ().routing_id (), failing_request,
                std::map<std::string, std::string>{{"trace", "abc"}},
                {"quest.start", "application/json", {'{', '}'}}, 5s,
                [&] (foundation::operation_terminal_t terminal, protocol::reply_header_t header,
                     std::optional<protocol::application_payload_t> reply_payload) {
                    assert (terminal == foundation::operation_terminal_t::completed);
                    instance_reply_header = header;
                    instance_reply_payload = std::move (reply_payload);
                })
              .result ()
              .value ());
    deadline = std::chrono::steady_clock::now () + 5s;
    while (!instance_reply_header && std::chrono::steady_clock::now () < deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) source->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (instance_reply_header
            && instance_reply_header->terminal_result
                 == wire_pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR);
    assert (instance_prepare_count == 4);
    assert (instance_activation_count == 4);

    // Location runtime §7.1: the first message lives in memory only. The record stays Ready and
    // the scan at host start runs no handler for it.
    const auto kept_ready =
      store->read_authority (zlink::framework::runtime::spot_authority_key ("instance-failing"))
        .result ()
        .value ();
    const auto *kept_ready_snapshot = std::get_if<authority_snapshot_t> (&kept_ready);
    assert (kept_ready_snapshot
            && kept_ready_snapshot->allocation.state == placement_allocation_state_t::active);
    assert (target->release_ended_instance_spots ().result ().value () == 0);
    assert (instance_prepare_count == 4);
    assert (instance_activation_count == 4);

    instance_reply_header.reset ();
    instance_reply_payload.reset ();
    assert (source
              ->activate_instance_spot_remote (
                target->status ().routing_id (), failing_request,
                std::map<std::string, std::string>{{"trace", "abc"}},
                {"quest.start", "application/json", {'{', '}'}}, 5s,
                [&] (foundation::operation_terminal_t terminal, protocol::reply_header_t header,
                     std::optional<protocol::application_payload_t> reply_payload) {
                    assert (terminal == foundation::operation_terminal_t::completed);
                    instance_reply_header = header;
                    instance_reply_payload = std::move (reply_payload);
                })
              .result ()
              .value ());
    deadline = std::chrono::steady_clock::now () + 5s;
    while (!instance_reply_header && std::chrono::steady_clock::now () < deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) source->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (instance_reply_header
            && instance_reply_header->terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    assert (instance_reply_payload && instance_reply_payload->packet_name () == "quest.reply");
    assert (instance_prepare_count == 5);
    assert (instance_activation_count == 5);

    // 이 Ready authority는 아래 turn 안의 Close가 정상 Release한다.
    const auto released_read =
      store->read_authority (runtime::spot_authority_key (replay_instance_request.target.spot_id))
        .result ()
        .value ();
    const auto *released = std::get_if<authority_snapshot_t> (&released_read);
    assert (released);
    // The source resolves the Ready route now; its route cache keeps it across the Close.
    const auto cached_ready_route =
      route_resolver.resolve_spot_address ({}, replay_instance_request.target.spot_id)
        .result ()
        .value ();
    assert (cached_ready_route
            && cached_ready_route->authority_owner_generation
                 == released->authority_owner_generation);

    auto closing_instance_request = replay_instance_request;
    closing_instance_request.operation = {123, 458};
    closing_instance_request.target.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                    .count ());
    close_during_instance_turn = true;
    instance_close_completed = std::make_shared<std::promise<void>> ();
    auto close_done = instance_close_completed->get_future ();
    instance_reply_header.reset ();
    instance_reply_payload.reset ();
    assert (source
              ->activate_instance_spot_remote (
                target->status ().routing_id (), closing_instance_request,
                std::map<std::string, std::string>{{"trace", "abc"}},
                {"quest.start", "application/json", {'{', '}'}}, 5s,
                [&] (foundation::operation_terminal_t terminal, protocol::reply_header_t header,
                     std::optional<protocol::application_payload_t> reply_payload) {
                    assert (terminal == foundation::operation_terminal_t::completed);
                    instance_reply_header = header;
                    instance_reply_payload = std::move (reply_payload);
                })
              .result ()
              .value ());
    deadline = std::chrono::steady_clock::now () + 5s;
    while (!instance_reply_header && std::chrono::steady_clock::now () < deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) source->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (instance_reply_header
            && instance_reply_header->terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    assert (instance_reply_payload && instance_reply_payload->packet_name () == "quest.reply");
    // Spot address messaging: Instance Spot close finishes after handing off the reply.
    assert (close_done.wait_for (5s) == std::future_status::ready);
    assert (std::holds_alternative<authority_missing_t> (
      store->read_authority (zlink::framework::runtime::spot_authority_key ("instance-1"))
        .result ()
        .value ()));
    instance_close_completed.reset ();
    close_during_instance_turn = false;

    verify_ready_route_cases ("Missing", *released);
    // Only a cold activation through the public Instance call publishes a new authority.
    assert (
      std::holds_alternative<authority_missing_t> (
        store->read_authority (runtime::spot_authority_key (replay_instance_request.target.spot_id))
          .result ()
          .value ())
      == (ready_route_cold_activations == 0));

    // Inject the materializer results from missing activation, sealed admission,
    // and handler failure at the terminal owner's existing request/send route.
    for (const auto &[kind, reason] :
         {std::pair{framework_error_kind_t::not_found, dispatch_error_reason_t::handler_missing},
          std::pair{framework_error_kind_t::rejected, dispatch_error_reason_t::handler_exception},
          std::pair{framework_error_kind_t::shutting_down, dispatch_error_reason_t::shutdown},
          std::pair{framework_error_kind_t::internal_failure,
                    dispatch_error_reason_t::handler_exception}}) {
        injected_activation_failure = kind;
        injected_failure_reason = reason;
        verify_ready_route_cases ("Ready", *kept_ready_snapshot);
    }
    injected_activation_failure.reset ();

    // Reincarnate issues a new object/authority pair while keeping the same owner.
    // A Ready route resolved before that transition must reach the new incarnation.
    const auto request_recreated = [&] (protocol::instance_spot_activation_header_t request) {
        request.operation = {123, ready_case_operation++};
        instance_reply_header.reset ();
        instance_reply_payload.reset ();
        assert (source
                  ->activate_instance_spot_remote (
                    target->status ().routing_id (), request,
                    std::map<std::string, std::string>{{"trace", "abc"}},
                    {"quest.start", "application/json", {'{', '}'}}, 5s,
                    [&] (foundation::operation_terminal_t terminal, protocol::reply_header_t header,
                         std::optional<protocol::application_payload_t> payload) {
                        assert (terminal == foundation::operation_terminal_t::completed);
                        instance_reply_header = header;
                        instance_reply_payload = std::move (payload);
                    })
                  .result ()
                  .value ());
        const auto until = std::chrono::steady_clock::now () + 5s;
        while (!instance_reply_header && std::chrono::steady_clock::now () < until) {
            (void) target->dispatch_ready (dispatch);
            (void) source->dispatch_ready (dispatch);
            std::this_thread::sleep_for (1ms);
        }
        assert (instance_reply_header);
        return *instance_reply_header;
    };
    auto recreated_request = replay_instance_request;
    recreated_request.target.spot_id = "instance-recreated";
    recreated_request.target.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                    .count ());
    assert (request_recreated (recreated_request).terminal_result
            == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    const auto recreated_key = runtime::spot_authority_key (recreated_request.target.spot_id);
    const auto old_read = store->read_authority (recreated_key).result ().value ();
    const auto old_ready = std::get<authority_snapshot_t> (old_read);
    const auto close_recreated =
      target
        ->begin_instance_spot_close (recreated_request.target.stable_type,
                                     recreated_request.target.spot_id, old_ready.object_generation,
                                     old_ready.authority_owner_generation)
        .result ();
    assert (close_recreated && close_recreated.value ().reincarnate);
    const auto fresh_ready = close_recreated.value ().reincarnate ().result ().value ();
    assert (fresh_ready.object_generation > old_ready.object_generation);
    assert (fresh_ready.authority_owner_generation != old_ready.authority_owner_generation);
    assert (fresh_ready.owner.owner_id == old_ready.owner.owner_id);
    recreated_request.target.object_generation = old_ready.object_generation;
    recreated_request.target.authority_owner_generation = old_ready.authority_owner_generation;
    recreated_request.target.owner_id = old_ready.owner.owner_id;
    recreated_request.target.owner_lease_generation = old_ready.owner.lease_generation;
    recreated_request.target.store_version = old_ready.store_version;
    recreated_request.target.deadline_unix_ms = 0;
    recreated_request.target.instance_intent = true;
    const auto recreated_handlers_before = instance_activation_count;
    assert (request_recreated (recreated_request).terminal_result
            == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    assert (instance_activation_count == recreated_handlers_before + 1);

    // A direct existing-only call uses the current Ready incarnation as well.
    recreated_request.target.instance_intent = false;
    assert (request_recreated (recreated_request).terminal_result
            == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    assert (instance_activation_count == recreated_handlers_before + 2);
    const auto delivered_before_refusals = instance_activation_count;
    enum class route_mismatch_t
    {
        owner,
        lease,
        authority,
        same_incarnation_owner,
        future
    };
    for (const auto mismatch :
         {route_mismatch_t::owner, route_mismatch_t::lease, route_mismatch_t::authority,
          route_mismatch_t::same_incarnation_owner, route_mismatch_t::future}) {
        auto refused = recreated_request;
        switch (mismatch) {
            case route_mismatch_t::owner:
                refused.target.owner_id += "-other";
                break;
            case route_mismatch_t::lease:
                ++refused.target.owner_lease_generation;
                break;
            case route_mismatch_t::authority:
                refused.target.object_generation = fresh_ready.object_generation;
                // Same incarnation with an old authority generation must still be refused.
                break;
            case route_mismatch_t::same_incarnation_owner:
                refused.target.object_generation = fresh_ready.object_generation;
                refused.target.authority_owner_generation = fresh_ready.authority_owner_generation;
                refused.target.owner_id += "-other";
                break;
            case route_mismatch_t::future:
                refused.target.object_generation = fresh_ready.object_generation + 1;
                break;
        }
        const auto refusal = request_recreated (refused);
        assert (refusal.terminal_result
                == static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT));
        assert (refusal.failure_code
                == static_cast<std::uint32_t> (
                  mismatch == route_mismatch_t::future
                    ? protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE
                    : protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
        assert (instance_activation_count == delivered_before_refusals);
    }
    const auto final_recreated_read = store->read_authority (recreated_key).result ().value ();
    const auto final_recreated = std::get<authority_snapshot_t> (final_recreated_read);
    const auto release_recreated =
      target
        ->begin_instance_spot_close (
          recreated_request.target.stable_type, recreated_request.target.spot_id,
          final_recreated.object_generation, final_recreated.authority_owner_generation)
        .result ();
    assert (release_recreated && release_recreated.value ().release);
    assert (release_recreated.value ().release ().result ().value ());
    const auto released_refusal = request_recreated (recreated_request);
    assert (released_refusal.failure_code
            == static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
    assert (instance_activation_count == delivered_before_refusals);

    const auto unix_deadline =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 100ms)
                                    .count ());
    protocol::user_spot_create_header_t create{
      1,
      {99, 1},
      source->status ().routing_id ().to_bytes (),
      source->status ().lifecycle_generation (),
      spot_id,
      "room",
      unix_deadline,
      target->status ().routing_id ().to_bytes (),
      target->status ().lifecycle_generation (),
      {std::string (protocol::kCreationRequestPacketName), "application/octet-stream"}};
    std::optional<protocol::application_payload_t> last_application_reply;
    const auto send_create_to = [&] (const std::shared_ptr<host::public_host_runtime_t> &sender,
                                     const std::shared_ptr<host::public_host_runtime_t> &receiver,
                                     const protocol::user_spot_create_header_t &request) {
        std::optional<protocol::user_spot_create_reply_t> reply;
        assert (sender
                  ->create_user_spot_remote (
                    receiver->status ().routing_id (), request, raw_creation_payload, 5s,
                    [&] (foundation::operation_terminal_t terminal,
                         result_t<protocol::user_spot_create_reply_t> completion_reply,
                         std::optional<protocol::application_payload_t> application_reply) {
                        last_application_reply = std::move (application_reply);
                        auto result = std::move (completion_reply.value ());
                        assert (terminal == foundation::operation_terminal_t::completed);
                        reply = std::move (result);
                    })
                  .result ()
                  .value ());
        const auto wait_deadline = std::chrono::steady_clock::now () + 5s;
        while (!reply && std::chrono::steady_clock::now () < wait_deadline) {
            (void) receiver->dispatch_ready (dispatch);
            (void) sender->dispatch_ready (dispatch);
            std::this_thread::sleep_for (1ms);
        }
        assert (reply);
        return std::move (*reply);
    };
    const auto send_create_and_wait = [&] (const protocol::user_spot_create_header_t &request) {
        return send_create_to (source, target, request);
    };
    const auto prepare_create = [&] (const std::string &id, std::uint64_t operation_low) {
        auto command = create;
        command.operation = {96, operation_low};
        command.spot_id = id;
        command.deadline_unix_ms =
          static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                        std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                        .count ());
        command.target_node_routing_id = target->status ().routing_id ().to_bytes ();
        command.target_node_generation = target->status ().lifecycle_generation ();
        return command;
    };
    const auto operation_identity = [&] (const protocol::user_spot_create_header_t &request) {
        return creation_operation_identity_t{
          node_rid_t::from_string (source->status ().routing_id ().to_string ()),
          source->status ().lifecycle_generation (),
          {request.operation.high, request.operation.low}};
    };
    const auto read_terminal = [&] (const protocol::user_spot_create_header_t &request) {
        return store->read_creation_terminal (operation_identity (request)).result ().value ();
    };
    const auto check_released = [&] (const protocol::user_spot_create_header_t &request) {
        assert (std::holds_alternative<authority_missing_t> (
          store->read_authority (runtime::spot_authority_key (request.spot_id))
            .result ()
            .value ()));
    };

    // Location runtime §5: a target whose admission is closed refuses the creation, and the
    // requester receives ShuttingDown.
    const auto refused = prepare_create ("closed-target", 8);
    auto closed_access = std::make_shared<location_repository_t::access_t> ();
    closed_access->admit = [] { return false; };
    store->fail_next_creation_terminal_read.store (true, std::memory_order_release);
    store->configure_access (closed_access);
    const auto refused_reply = send_create_and_wait (refused);
    assert (runtime::user_spot_terminal::map_user_spot_operation_failure (
              foundation::operation_terminal_t::completed, refused_reply.header, true)
            == framework_error_kind_t::shutting_down);
    store->configure_access ({});
    assert (materialize_count == 0);
    assert (!read_terminal (refused));
    check_released (refused);

    const auto open_failed_read = prepare_create ("open-read-failure", 9);
    store->fail_next_creation_terminal_read.store (true, std::memory_order_release);
    const auto open_failed_reply = send_create_and_wait (open_failed_read);
    assert (open_failed_reply.header.terminal_result
            == wire_pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR);
    assert (open_failed_reply.header.failure_code
            == static_cast<std::uint32_t> (wire_pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED));
    check_released (open_failed_read);

    const auto throws = prepare_create ("callback-throws", 1);
    const auto thrown = send_create_and_wait (throws);
    assert (thrown.header.terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR);
    assert (thrown.header.failure_code
            == static_cast<std::uint32_t> (wire_pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED));
    const auto failed_terminal = read_terminal (throws);
    assert (failed_terminal);
    const auto stored_exception =
      runtime::mesh_node_host_service_detail::decode_user_spot_creation_terminal (
        failed_terminal->terminal_envelope, throws);
    assert (stored_exception);
    assert (stored_exception->reply.header.terminal_result
            == wire_pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR);
    assert (stored_exception->reply.header.failure_code
            == wire_pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED);
    check_released (throws);
    // A repeated operation still replays its stored failure while admission is closed.
    store->configure_access (closed_access);
    const auto replay = send_create_and_wait (throws);
    store->configure_access ({});
    assert (replay.result == wire_pb::USER_SPOT_CREATE_RESULT_REJECTED);
    assert (replay.header.terminal_result == thrown.header.terminal_result);
    assert (replay.header.failure_code == thrown.header.failure_code);
    assert (materialize_count == 0);
    assert (send_create_and_wait (throws).header.failure_code == thrown.header.failure_code);
    assert (exceptional_callback_count == 1);

    auto another_generation = prepare_create ("other-generation", 10);
    ++another_generation.target_node_generation;
    // The sender admitted this route before the receiver changed generation.
    // Inject the already encoded request after the source admission check.
    auto port = mesh::raw_mesh_node_owner_test_access_t::lease (source->transport ());
    detail::backend::raw_message_t parts{
      protocol::encode_user_spot_create_header (another_generation, raw_creation_payload.size ()),
      raw_creation_payload};
    using wire_result_t = detail::backend::raw_request_completion_t;
    task_completion_source_t<wire_result_t> response;
    auto wire = response.task ();
    [[maybe_unused]] auto submission = port->request (
      another_generation.target_node_routing_id, protocol::service_wire_parts (parts), 5s,
      [&response] (result_t<wire_result_t> completion) {
          response.complete (std::move (completion));
      });
    const auto wire_deadline = std::chrono::steady_clock::now () + 5s;
    while (!wire.await_ready () && std::chrono::steady_clock::now () < wire_deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) source->dispatch_ready (dispatch);
        std::this_thread::yield ();
    }
    assert (wire.await_ready ());
    auto settled = std::move (wire.result ().value ());
    assert (settled.terminal == zlink::request_result_t::ok);
    protocol::retain_service_reply_fields (settled.parts);
    auto decoded = protocol::complete_service_infrastructure_reply (
      protocol::service_command_t::kUserSpotCreate, another_generation.correlation,
      std::move (settled.parts));
    const auto &unavailable = std::get<protocol::user_spot_create_reply_t> (decoded.value);
    assert (unavailable.header.failure_code == wire_pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED);
    assert (!read_terminal (another_generation));

    const auto rejects = prepare_create ("callback-rejects", 2);
    const auto rejected = send_create_and_wait (rejects);
    assert (rejected.header.terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    assert (rejected.result == wire_pb::USER_SPOT_CREATE_RESULT_REJECTED);
    const auto first_application_reply = std::move (last_application_reply);
    const auto rejected_terminal = read_terminal (rejects);
    assert (rejected_terminal);
    const auto decoded_rejection =
      runtime::mesh_node_host_service_detail::decode_user_spot_creation_terminal (
        rejected_terminal->terminal_envelope, rejects);
    assert (decoded_rejection);
    assert (decoded_rejection->reply.header.terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    assert (decoded_rejection->reply.result == wire_pb::USER_SPOT_CREATE_RESULT_REJECTED);
    assert (decoded_rejection && decoded_rejection->application_reply);
    assert (decoded_rejection->application_reply->payload_bytes ()
            == std::vector<std::uint8_t>{0x52});
    check_released (rejects);
    const auto repeated = send_create_and_wait (rejects);
    assert (repeated.result == rejected.result);
    assert (repeated.spot_id == rejected.spot_id);
    assert (repeated.object_generation == rejected.object_generation);
    assert (decoded_rejection->reply.spot_id == rejected.spot_id);
    assert (decoded_rejection->reply.object_generation == rejected.object_generation);
    assert (first_application_reply && last_application_reply);
    assert (first_application_reply->payload_bytes () == last_application_reply->payload_bytes ());
    assert (first_application_reply->payload_bytes ()
            == decoded_rejection->application_reply->payload_bytes ());
    assert (exceptional_callback_count == 2);

    const auto cancels = prepare_create ("callback-cancels", 3);
    const auto cancelled = send_create_and_wait (cancels);
    assert (cancelled.header.terminal_result
            == static_cast<std::uint32_t> (wire_pb::REQUEST_TERMINAL_RESULT_TERMINATED));
    assert (!read_terminal (cancels));
    check_released (cancels);
    assert (exceptional_callback_count == 3);

    auto expired = prepare_create ("expired-before-callback", 4);
    expired.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () - 1ms)
                                    .count ());
    const auto timed_out = send_create_and_wait (expired);
    assert (timed_out.header.terminal_result
            == static_cast<std::uint32_t> (wire_pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR));
    assert (timed_out.header.failure_code
            == static_cast<std::uint32_t> (wire_pb::FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT));
    assert (!read_terminal (expired));
    check_released (expired);

    auto late_spot = prepare_create ("callback-accepts-after-deadline", 7);
    // The request must still reach the target callback before this deadline.
    late_spot.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 500ms)
                                    .count ());
    const auto late_spot_reply = send_create_and_wait (late_spot);
    assert (late_spot_reply.header.failure_code
            == static_cast<std::uint32_t> (wire_pb::FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT));
    assert (late_spot_staged.load ());
    check_released (late_spot);
    late_spot_release.complete (result_t<void>::success ());
    assert (late_spot_settled.wait_for (5s) == std::future_status::ready);
    assert (!late_spot_settled.get ());
    assert (!late_spot_staged.load ());
    assert (!target->objects ()
               .find_async (stateful::object_kind_t::user_spot, late_spot.spot_id)
               .result ()
               .value ());
    check_released (late_spot);
    assert (!read_terminal (late_spot));

    std::this_thread::sleep_for (80ms);
    const auto existing_reserved = store->reserve (reserve).result ().value ();
    const auto *existing_reservation = std::get_if<object_reserved_t> (&existing_reserved);
    assert (existing_reservation);
    auto mismatch_create = create;
    mismatch_create.operation = {97, 1};
    mismatch_create.stable_type = "other-room";
    mismatch_create.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 100ms)
                                    .count ());
    const auto mismatch_reply = send_create_and_wait (mismatch_create);
    assert (mismatch_reply.header.terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT);
    assert (mismatch_reply.header.failure_code
            == static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH));
    assert (materialize_count == 0);
    assert (!std::holds_alternative<object_abort_stale_t> (
      store->abort ({reserve.key, existing_reservation->fence}).result ().value ()));

    const auto moving_create = prepare_create ("moving-before-callback", 6);
    const auto moving_inventory =
      target->objects ().try_begin_maintenance_inventory ().result ().value ();
    assert (moving_inventory);
    const auto moving_reply = send_create_and_wait (moving_create);
    assert (moving_reply.header.terminal_result
            == static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT));
    assert (moving_reply.header.failure_code
            == static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
    target->objects ().end_maintenance_inventory ().result ().value ();
    assert (!read_terminal (moving_create));
    check_released (moving_create);

    const auto replay_expiry_unix_ms = mismatch_create.deadline_unix_ms + 51;
    while (static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                         std::chrono::system_clock::now ().time_since_epoch ())
                                         .count ())
           <= replay_expiry_unix_ms)
        std::this_thread::sleep_for (1ms);
    // create.deadline_unix_ms sets the persisted terminal expires_at checked by
    // read_creation_terminal_for_new_work, and the expiry check below waits for it.
    create.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 2000ms)
                                    .count ());
    std::optional<protocol::user_spot_create_reply_t> create_reply;
    std::optional<foundation::operation_terminal_t> create_operation_terminal;
    bool create_has_application_reply = false;
    std::size_t create_terminal_count = 0;
    const auto record_create =
      [&] (foundation::operation_terminal_t terminal,
           result_t<protocol::user_spot_create_reply_t> completion_reply,
           std::optional<protocol::application_payload_t> application_reply) {
          auto reply = std::move (completion_reply.value ());
          create_operation_terminal = terminal;
          create_reply = std::move (reply);
          create_has_application_reply = application_reply.has_value ();
          ++create_terminal_count;
      };
    assert (source
              ->create_user_spot_remote (target->status ().routing_id (), create,
                                         raw_creation_payload, 5s, record_create)
              .result ()
              .value ());
    deadline = std::chrono::steady_clock::now () + 5s;
    while (!create_reply && std::chrono::steady_clock::now () < deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) source->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (create_reply);
    assert (create_operation_terminal == foundation::operation_terminal_t::completed);
    assert (create_reply->header.terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    assert (create_reply->result == protocol::pb::USER_SPOT_CREATE_RESULT_CREATED);
    assert (create_terminal_count == 1);
    assert (materialize_count == 1);
    const auto committed_authority =
      store->read_authority (zlink::framework::runtime::spot_authority_key (spot_id))
        .result ()
        .value ();
    const auto *committed_snapshot = std::get_if<authority_snapshot_t> (&committed_authority);
    assert (committed_snapshot
            && committed_snapshot->allocation.state == placement_allocation_state_t::active);
    assert (read_terminal (create).has_value ());
    const auto replayed_create_reply = send_create_and_wait (create);
    assert (replayed_create_reply.result == protocol::pb::USER_SPOT_CREATE_RESULT_CREATED);
    assert (materialize_count == 1);

    auto distinct_create = create;
    distinct_create.operation = {99, 3};
    const auto distinct_reply = send_create_and_wait (distinct_create);
    assert (distinct_reply.header.terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT);
    assert (distinct_reply.header.failure_code
            == static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
    assert (materialize_count == 1);
    auto expired_create = create;
    expired_create.operation = {99, 4};
    expired_create.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () - 1ms)
                                    .count ());
    const auto expired_reply = send_create_and_wait (expired_create);
    assert (expired_reply.header.terminal_result
            == wire_pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR);
    assert (expired_reply.header.failure_code
            == static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT));
    assert (materialize_count == 1);

    auto replay_source = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{test::runtime_failure_options (
        mesh::raw_mesh_node_options_t{.descriptor = descriptor ("user-source")})});
    auto replay_target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{test::runtime_failure_options (
        mesh::raw_mesh_node_options_t{.descriptor = descriptor ("user-target")})});
    replay_target->configure_session_route_owner ([owner] { return owner->token; });
    std::atomic_size_t replay_factory_calls{0};
    replay_target->configure_user_spot_operations (
      store,
      [&] (const auto &, const auto &, const auto &, const auto &,
           const auto &) -> task_t<host::user_spot_materialize_result_t> {
          ++replay_factory_calls;
          co_return host::user_spot_materialize_result_t{true, std::nullopt};
      });
    replay_source->start ();
    replay_target->start ();
    assert (replay_source->connect_peer (replay_target->status ().local_endpoint (),
                                         replay_target->status ().routing_id ()));
    const auto replay_connect_deadline = std::chrono::steady_clock::now () + 5s;
    while ((!ready_peer (replay_source->transport ().topology (),
                         replay_target->status ().routing_id ().to_bytes ())
            || !ready_peer (replay_target->transport ().topology (),
                            replay_source->status ().routing_id ().to_bytes ()))
           && std::chrono::steady_clock::now () < replay_connect_deadline) {
        (void) replay_source->dispatch_ready (dispatch);
        (void) replay_target->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (ready_peer (replay_source->transport ().topology (),
                        replay_target->status ().routing_id ().to_bytes ()));
    assert (ready_peer (replay_target->transport ().topology (),
                        replay_source->status ().routing_id ().to_bytes ()));
    // The replay has its own request budget after both nodes are admitted.
    auto ready_replay_request = create;
    ready_replay_request.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                    .count ());
    const auto ready_replay = send_create_to (replay_source, replay_target, ready_replay_request);
    if (ready_replay.header.terminal_result != wire_pb::REQUEST_TERMINAL_RESULT_OK
        || ready_replay.header.failure_code != 0) {
        const auto replay_authority =
          store->read_authority (zlink::framework::runtime::spot_authority_key (spot_id))
            .result ()
            .value ();
        std::cerr << "ready replay terminal_result=" << ready_replay.header.terminal_result
                  << " failure_code=" << ready_replay.header.failure_code;
        if (const auto *snapshot = std::get_if<authority_snapshot_t> (&replay_authority)) {
            std::cerr << " authority_state=" << static_cast<unsigned> (snapshot->allocation.state)
                      << " object_generation=" << snapshot->object_generation
                      << " authority_owner_generation=" << snapshot->authority_owner_generation
                      << " owner_id=" << snapshot->owner.owner_id
                      << " owner_lease_generation=" << snapshot->owner.lease_generation;
        } else {
            std::cerr << " authority_snapshot=unavailable";
        }
        std::cerr << '\n';
    }
    assert (ready_replay.header.terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK
            && ready_replay.header.failure_code == 0);
    assert (ready_replay.result == wire_pb::USER_SPOT_CREATE_RESULT_CREATED);
    assert (ready_replay.spot_id == create.spot_id);
    assert (ready_replay.object_generation == create_reply->object_generation);
    assert (replay_factory_calls.load () == 0);
    replay_source->close ();
    replay_target->close ();

    const auto authority =
      store->read_authority (zlink::framework::runtime::spot_authority_key (spot_id))
        .result ()
        .value ();
    const auto *ready = std::get_if<authority_snapshot_t> (&authority);
    assert (ready);
    assert (ready->allocation.state == placement_allocation_state_t::active);
    const auto wait_until_wire_time = [] (std::uint64_t target_unix_ms) {
        const auto bound = std::chrono::steady_clock::now () + 5s;
        while (std::chrono::steady_clock::now () < bound) {
            const auto now =
              static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                            std::chrono::system_clock::now ().time_since_epoch ())
                                            .count ());
            if (now > target_unix_ms)
                return true;
            std::this_thread::sleep_for (1ms);
        }
        return false;
    };
    assert (wait_until_wire_time (create.deadline_unix_ms + 50));

    auto capacity_filler = create;
    capacity_filler.operation = {99, 5};
    capacity_filler.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 200ms)
                                    .count ());
    std::optional<protocol::user_spot_create_reply_t> capacity_filler_reply;
    assert (source
              ->create_user_spot_remote (
                target->status ().routing_id (), capacity_filler, raw_creation_payload, 5s,
                [&] (foundation::operation_terminal_t terminal,
                     result_t<protocol::user_spot_create_reply_t> completion_reply,
                     std::optional<protocol::application_payload_t>) {
                    auto reply = std::move (completion_reply.value ());
                    assert (terminal == foundation::operation_terminal_t::completed);
                    capacity_filler_reply = std::move (reply);
                })
              .result ()
              .value ());
    deadline = std::chrono::steady_clock::now () + 5s;
    while (!capacity_filler_reply && std::chrono::steady_clock::now () < deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) source->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (capacity_filler_reply);

    protocol::user_spot_close_header_t expired_close{
      1,
      {99, 6},
      source->status ().routing_id ().to_bytes (),
      source->status ().lifecycle_generation (),
      {spot_id, ready->object_generation, target->status ().routing_id ().to_bytes (),
       target->status ().lifecycle_generation (), ready->authority_owner_generation,
       ready->store_version},
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () - 1ms)
                                    .count ())};
    std::optional<protocol::user_spot_close_reply_t> expired_close_reply;
    assert (
      source
        ->close_user_spot_remote (
          target->status ().routing_id (), expired_close, std::chrono::steady_clock::now () + 5s,
          [&] (foundation::operation_terminal_t terminal, protocol::user_spot_close_reply_t reply) {
              assert (terminal == foundation::operation_terminal_t::completed);
              expired_close_reply = std::move (reply);
          })
        .result ()
        .value ());
    deadline = std::chrono::steady_clock::now () + 5s;
    while (!expired_close_reply && std::chrono::steady_clock::now () < deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) source->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (expired_close_reply
            && expired_close_reply->header.terminal_result
                 == wire_pb::REQUEST_TERMINAL_RESULT_TIMED_OUT
            && !expired_close_reply->closed);
    const auto after_expired_close =
      store->read_authority (zlink::framework::runtime::spot_authority_key (spot_id))
        .result ()
        .value ();
    const auto *after_expired_snapshot = std::get_if<authority_snapshot_t> (&after_expired_close);
    assert (after_expired_snapshot
            && after_expired_snapshot->store_version == ready->store_version);

    // The target classifies each Close request once (§7.1, §9): another
    // ObjectGeneration is SpotGenerationStale (34, source InvalidOperation);
    // any other owner fence field is SpotMoving (35, source Unavailable). A
    // wrong target node lifecycle ends at service admission before this step.
    // The authority is unchanged in every case.
    const auto classify_close =
      [&] (std::uint64_t operation_low,
           const std::function<void (protocol::user_spot_close_fence_t &)> &alter) {
          auto rejected = expired_close;
          rejected.operation = {99, operation_low};
          rejected.deadline_unix_ms = static_cast<std::uint64_t> (
            std::chrono::duration_cast<std::chrono::milliseconds> (
              std::chrono::system_clock::now ().time_since_epoch () + 5s)
              .count ());
          alter (rejected.target);
          std::optional<protocol::user_spot_close_reply_t> reply;
          assert (source
                    ->close_user_spot_remote (
                      target->status ().routing_id (), rejected,
                      std::chrono::steady_clock::now () + 5s,
                      [&] (foundation::operation_terminal_t terminal,
                           protocol::user_spot_close_reply_t value) {
                          assert (terminal == foundation::operation_terminal_t::completed);
                          reply = std::move (value);
                      })
                    .result ()
                    .value ());
          const auto bound = std::chrono::steady_clock::now () + 5s;
          while (!reply && std::chrono::steady_clock::now () < bound) {
              (void) target->dispatch_ready (dispatch);
              (void) source->dispatch_ready (dispatch);
              std::this_thread::sleep_for (1ms);
          }
          assert (reply && !reply->closed
                  && reply->header.terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT);
          const auto unchanged =
            store->read_authority (zlink::framework::runtime::spot_authority_key (spot_id))
              .result ()
              .value ();
          const auto *unchanged_snapshot = std::get_if<authority_snapshot_t> (&unchanged);
          assert (unchanged_snapshot && unchanged_snapshot->store_version == ready->store_version);
          return reply->header.failure_code;
      };
    const auto stale =
      static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE);
    const auto moving = static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING);
    assert (stale == 34 && moving == 35);
    assert (classify_close (20, [] (auto &fence) { ++fence.object_generation; }) == stale);
    assert (classify_close (21, [] (auto &fence) { fence.expected_store_version += "-other"; })
            == moving);
    assert (classify_close (22, [] (auto &fence) { ++fence.authority_owner_generation; })
            == moving);
    assert (zlink::framework::runtime::user_spot_terminal::map_user_spot_operation_failure (
              foundation::operation_terminal_t::completed,
              protocol::reply_header_t{1, wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT, stale}, false)
            == zlink::framework::framework_error_kind_t::invalid_operation);
    assert (zlink::framework::runtime::user_spot_terminal::map_user_spot_operation_failure (
              foundation::operation_terminal_t::completed,
              protocol::reply_header_t{1, wire_pb::REQUEST_TERMINAL_RESULT_CONFLICT, moving}, false)
            == zlink::framework::framework_error_kind_t::unavailable);

    // The expired cache miss must not create a terminal record. Once the
    // unrelated capacity filler expires, the same operation identity with a
    // live deadline must execute instead of failing fingerprint validation.
    assert (wait_until_wire_time (capacity_filler.deadline_unix_ms + 50));
    auto close = expired_close;
    close.deadline_unix_ms =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    std::chrono::system_clock::now ().time_since_epoch () + 5s)
                                    .count ());
    std::optional<protocol::user_spot_close_reply_t> close_reply;
    assert (
      source
        ->close_user_spot_remote (
          target->status ().routing_id (), close, std::chrono::steady_clock::now () + 5s,
          [&] (foundation::operation_terminal_t terminal, protocol::user_spot_close_reply_t reply) {
              assert (terminal == foundation::operation_terminal_t::completed);
              close_reply = std::move (reply);
          })
        .result ()
        .value ());
    deadline = std::chrono::steady_clock::now () + 5s;
    while (!close_reply && std::chrono::steady_clock::now () < deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) source->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (close_reply && close_reply->closed);
    assert (std::holds_alternative<authority_missing_t> (
      store->read_authority (zlink::framework::runtime::spot_authority_key (spot_id))
        .result ()
        .value ()));

    create.operation = {99, 7};
    create.spot_id = "transport-failure-room";
    create_operation_terminal.reset ();
    create_reply.reset ();
    create_has_application_reply = true;
    assert (source
              ->create_user_spot_remote (target->status ().routing_id (), create,
                                         raw_creation_payload, 5s, record_create)
              .result ()
              .value ());
    assert (target->transport ().mailbox ().pending_messages (
              mesh::service_mailbox_domain_t::infrastructure)
            == 0);
    deadline = std::chrono::steady_clock::now () + 5s;
    while (target->transport ().mailbox ().pending_messages (
             mesh::service_mailbox_domain_t::infrastructure)
             == 0
           && std::chrono::steady_clock::now () < deadline) {
        (void) source->dispatch_ready (dispatch);
        const auto now = mesh::service_liveness_registry_t::clock_t::now ();
        (void) target->transport ().observe_routes ();
        assert (target->transport ().pump_one (now).result ().value ()
                != mesh::raw_mesh_pump_result_t::protocol_error);
    }
    assert (target->transport ().mailbox ().pending_messages (
              mesh::service_mailbox_domain_t::infrastructure)
            == 1);
    assert (!create_operation_terminal);
    test::acknowledge_delivery (deadline);
    target->close ();
    deadline = std::chrono::steady_clock::now () + 5s;
    while (!create_operation_terminal && std::chrono::steady_clock::now () < deadline) {
        (void) source->dispatch_ready (dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (create_operation_terminal == foundation::operation_terminal_t::transport_failed);
    assert (create_terminal_count == 2);
    assert (create_reply);
    assert (!create_has_application_reply);
    assert (create_reply->header.correlation == 0);
    assert (create_reply->header.terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK);
    assert (create_reply->header.failure_code == wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED);

    source->close ();
    return true;
}
}
