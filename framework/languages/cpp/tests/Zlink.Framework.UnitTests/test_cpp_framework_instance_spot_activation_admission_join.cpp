/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/runtime_failure_fixture.hpp"
#include "../support/spot_host_relocation_fixture.hpp"
#include "../support/location_reclaim_clock.hpp"
#include "../support/manual_deadlines.hpp"
#include "../support/telemetry_observation.hpp"
#include "metric_test_reader.hpp"
#include <zlink/framework.hpp>
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/locations/spot_address_resolvers.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/failure_origin_wire.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <gtest/gtest.h>
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime_context_hooks_environment.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <future>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <thread>
#include <type_traits>
#include <typeinfo>
#include <vector>

namespace wire_pb = ::zlink::framework::service::v1;


namespace
{
// The first message arrives a second time while the Spot is being created.
enum class repeated_first_message_t
{
    none,
    same,
    other_deadline,
    other_metadata,
    other_payload
};

static void verify_same_target_activation_order (
  bool ready_request,
  repeated_first_message_t repeated = repeated_first_message_t::none,
  bool close_during_commit = false,
  bool reject_intervening_send = false,
  bool verify_ready_preparation = false)
{
    using namespace std::chrono_literals;
    namespace fw = zlink::framework;
    namespace rt = fw::runtime;
    namespace host = rt::host;
    class held_reservation_t final : public rt::in_memory_location_repository_t
    {
      public:
        fw::task_t<fw::object_reserve_result_t> reserve_core (fw::object_reserve_request_t request,
                                                              std::stop_token stop = {}) override
        {
            ++reserves;
            if (!hold_commit)
                co_await release.task ();
            co_return co_await rt::in_memory_location_repository_t::reserve_core (
              std::move (request), stop);
        }
        fw::task_t<fw::object_commit_result_t>
        commit_core (fw::object_commit_request_t request,
                     std::stop_token stop = {},
                     std::chrono::system_clock::time_point deadline = {}) override
        {
            auto result = co_await rt::in_memory_location_repository_t::commit_core (
              std::move (request), stop, deadline);
            ++commits;
            if (hold_commit)
                co_await release.task ();
            co_return result;
        }
        bool hold_commit = false;
        std::atomic_int reserves{0};
        std::atomic_int commits{0};
        fw::task_completion_source_t<void> release;
    };
    auto store = std::make_shared<held_reservation_t> ();
    store->configure_release_wait (std::chrono::milliseconds::zero ());
    store->hold_commit = ready_request;
    const auto owner = std::get<fw::owner_lease_claimed_t> (
                         store->claim_owner_lease ("owner", 60s).result ().value ())
                         .token;
    fw::mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = "same-target";
    descriptor.rid = zlink::routing_id_t::from ("target");
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7101";
    descriptor.security_identity = "test-owner";
    descriptor.owner_id = owner.owner_id;
    descriptor.lease_generation = owner.lease_generation;
    descriptor.object_role = fw::object_role_t::server;
    descriptor.state = fw::framework_runtime_state_t::serving;
    descriptor.object_capabilities.push_back ({fw::placement_object_kind_t::instance_spot,
                                               "room-type", fw::maintenance_policy_kind_t::disabled,
                                               false, 1});
    descriptor.capacity.spots.limit = 1;
    descriptor.capacity.spot_types.push_back (
      {fw::placement_object_kind_t::instance_spot, "room-type", {0, 0, 1}});
    ASSERT_EQ (fw::location_write_status_t::stored,
               store->update_mesh_node (descriptor, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    auto options = host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "same-target",
                              .node_routing_id = zlink::routing_id_t::from ("target").to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0"},
               .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}};
    auto errors =
      std::make_shared<fw::test::telemetry_observations_t<fw::message_dispatch_error_event_t>> ();
    if (reject_intervening_send) {
        options.mesh.dispatch.message_flow (fw::message_flow_log_mode_t::normal);
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          options.mesh.dispatch, [errors] (const auto &event) { errors->record (event); });
    }
    auto target = std::make_shared<host::public_host_runtime_t> (std::move (options));
    std::vector<std::uint64_t> queued;
    std::atomic_int accepted{0};
    fw::task_completion_source_t<void> next_ready_preparation;
    target->configure_instance_spot_operations (
      store, [owner] { return owner; },
      host::instance_spot_activation_materializer_t{
        [&] (const auto &request, const auto &, auto &) -> fw::task_t<bool> {
            if (request.operation.low == 3)
                co_await next_ready_preparation.task ();
            if (request.operation.low == 4)
                next_ready_preparation.complete (fw::result_t<void>::success ());
            co_return true;
        },
        [&] (auto command, auto,
             auto accept_activation) -> fw::task_t<host::instance_spot_activation_result_t> {
            const auto operation = command->activation.operation.low;
            if (operation <= 2)
                queued.push_back (operation);
            if (reject_intervening_send && operation == 0) {
                const auto failure =
                  rt::messaging::request_failure_mapper_t{}.target_failure_reply (
                    fw::framework_error_kind_t::not_found);
                co_return host::instance_spot_activation_result_t{
                  failure->terminal_result, failure->failure_code, std::nullopt};
            }
            accept_activation ();
            ++accepted;
            co_return host::instance_spot_activation_result_t{
              wire_pb::REQUEST_TERMINAL_RESULT_OK, wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
              command->activation.request
                ? std::optional<rt::protocol::application_payload_t> (
                    rt::protocol::application_payload_t{"reply", "application/json", {'1'}})
                : std::nullopt};
        }});
    target->start ();
    struct cleanup_t
    {
        std::function<void ()> finish;
        ~cleanup_t () { finish (); }
    };
    const cleanup_t cleanup{[&] {
        store->release.complete (fw::result_t<void>::success ());
        target->close ();
    }};
    const auto deadline =
      static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                    (std::chrono::system_clock::now () + 3s).time_since_epoch ())
                                    .count ());
    rt::protocol::instance_spot_activation_header_t event{
      {target->status ().routing_id ().to_bytes (), target->status ().lifecycle_generation (),
       "room", "same-target", "room-type", "1", deadline},
      target->status ().lifecycle_generation (),
      target->status ().routing_id ().to_bytes (),
      std::nullopt,
      false,
      {1571, 1},
      0,
      false};
    const rt::protocol::application_payload_t payload{"probe", "application/json", {1}};
    const std::string send_flow = "019fc5b9-9df3-786b-bb69-d55358f6d48b";
    ASSERT_TRUE (target
                   ->send_instance_spot_activation_remote (target->status ().routing_id (), event,
                                                           std::nullopt, payload)
                   .result ());
    auto pump = [&] {
        ASSERT_TRUE (
          target->dispatch_ready ([] (const auto &, const auto &, auto, auto) {}, false).result ());
    };
    const auto until = std::chrono::steady_clock::now () + 3s;
    while ((store->reserves == 0 || (ready_request && store->commits == 0))
           && std::chrono::steady_clock::now () < until)
        pump ();
    ASSERT_EQ (1, store->reserves);
    if (ready_request)
        ASSERT_EQ (1, store->commits);
    if (close_during_commit) {
        std::promise<void> closing_entered;
        auto closing = std::async (std::launch::async, [&] {
            closing_entered.set_value ();
            target->close ();
        });
        closing_entered.get_future ().wait ();
        EXPECT_EQ (std::future_status::timeout, closing.wait_for (100ms));
        store->release.complete (fw::result_t<void>::success ());
        ASSERT_EQ (std::future_status::ready, closing.wait_for (3s));
        closing.get ();
        EXPECT_EQ (0, accepted);
        EXPECT_TRUE (std::holds_alternative<fw::authority_missing_t> (
          store->read_authority (rt::spot_authority_key ("room")).result ().value ()));
        return;
    }
    if (repeated != repeated_first_message_t::none) {
        // Location runtime §7.1: the identity of the operation alone decides.
        auto copy = event;
        auto copy_payload = payload;
        std::optional<std::map<std::string, std::string>> copy_metadata;
        if (repeated == repeated_first_message_t::other_deadline)
            ++copy.target.deadline_unix_ms;
        if (repeated == repeated_first_message_t::other_metadata) {
            copy.has_metadata = true;
            copy_metadata = std::map<std::string, std::string>{{"trace", "abc"}};
        }
        if (repeated == repeated_first_message_t::other_payload)
            copy_payload.payload_bytes () = {2};
        ASSERT_TRUE (target
                       ->send_instance_spot_activation_remote (target->status ().routing_id (),
                                                               copy, copy_metadata, copy_payload)
                       .result ());
        pump ();
    }
    auto request = event;
    request.request = true;
    request.operation.low = 2;
    request.reply_route_id = 2;
    const auto &request_payload = payload;
    const std::optional<std::map<std::string, std::string>> request_metadata;
    if (ready_request) {
        const auto authority =
          store->read_authority (rt::spot_authority_key ("room")).result ().value ();
        const auto &snapshot = std::get<fw::authority_snapshot_t> (authority);
        request.target.object_generation = snapshot.object_generation;
        request.target.authority_owner_generation = snapshot.authority_owner_generation;
        request.target.owner_id = snapshot.owner.owner_id;
        request.target.owner_lease_generation = snapshot.owner.lease_generation;
        request.target.store_version = snapshot.store_version;
        request.target.instance_intent = true;
    }
    if (reject_intervening_send) {
        // The Store has published Ready, but the creator has not queued its first message.
        auto send = request;
        send.request = false;
        send.reply_route_id = 0;
        send.operation = {};
        const auto send_payload = rt::messaging::encode_instance_spot_application (
          {.kind = rt::messaging::message_kind_t::command,
           .message_name = "probe",
           .content_type = "application/json",
           .flow_id = send_flow,
           .flow_origin = fw::flow_origin_t::application},
          zlink::message_t::from (payload.payload_bytes ()));
        ASSERT_TRUE (target
                       ->send_instance_spot_activation_remote (target->status ().routing_id (),
                                                               send, std::nullopt, send_payload)
                       .result ());
        pump ();
    }
    std::promise<rt::protocol::reply_header_t> reply;
    auto result = reply.get_future ();
    ASSERT_TRUE (target
                   ->activate_instance_spot_remote (
                     target->status ().routing_id (), request, request_metadata, request_payload,
                     3s, [&] (auto, auto header, auto) { reply.set_value (header); })
                   .result ());
    pump ();
    EXPECT_EQ (1, store->reserves);
    EXPECT_TRUE (queued.empty ());
    if (ready_request)
        EXPECT_EQ (std::future_status::timeout, result.wait_for (100ms));
    store->release.complete (fw::result_t<void>::success ());
    while (result.wait_for (0ms) != std::future_status::ready
           && std::chrono::steady_clock::now () < until)
        pump ();
    ASSERT_EQ (std::future_status::ready, result.wait_for (0ms));
    EXPECT_EQ (1, store->reserves);
    const auto header = result.get ();
    EXPECT_EQ (static_cast<std::uint32_t> (wire_pb::REQUEST_TERMINAL_RESULT_OK),
               header.terminal_result)
      << (header.terminal_result == wire_pb::REQUEST_TERMINAL_RESULT_OK
            ? std::string{}
            : rt::messaging::request_failure_mapper_t{}
                .reply_header_exception (header.terminal_result, header.failure_code,
                                         "Instance Spot activation request")
                .what ());
    EXPECT_EQ (reject_intervening_send ? (std::vector<std::uint64_t>{1, 0, 2})
                                       : (std::vector<std::uint64_t>{1, 2}),
               queued);
    if (reject_intervening_send) {
        std::unique_lock lock (errors->mutex);
        auto dropped = errors->events.end ();
        ASSERT_TRUE (errors->changed.wait_for (lock, 1s, [&] {
            dropped = std::find_if (
              errors->events.begin (), errors->events.end (), [&] (const auto &event) {
                  return event.flow_id == send_flow
                         && event.action == fw::dispatch_error_action_t::drop
                         && event.message_kind == fw::dispatch_message_kind_t::send;
              });
            return dropped != errors->events.end ();
        }));
        const auto error = fw::detail::framework_error (dropped->exception);
        ASSERT_TRUE (error);
        EXPECT_EQ (fw::framework_error_kind_t::not_found, error->kind ());
        testing::Test::RecordProperty ("send_flow_error", send_flow + " " + error->what ());
    }
    if (verify_ready_preparation) {
        // Both local requests are in the infrastructure mailbox before the pump starts.
        // The first preparation can return only after the next request enters preparation.
        auto make_ready_request = [&] (std::uint64_t operation) {
            auto ready = request;
            ready.operation.low = operation;
            return ready;
        };
        using reply_promise_t = std::promise<rt::protocol::reply_header_t>;
        auto submit = [&] (std::uint64_t operation, std::shared_ptr<reply_promise_t> reply) {
            return target
              ->activate_instance_spot_remote (
                target->status ().routing_id (), make_ready_request (operation), request_metadata,
                request_payload, 3s,
                [reply = std::move (reply)] (auto, auto header, auto) {
                    reply->set_value (header);
                })
              .result ();
        };
        const auto first_reply = std::make_shared<reply_promise_t> ();
        const auto next_reply = std::make_shared<reply_promise_t> ();
        auto first_result = first_reply->get_future ();
        auto next_result = next_reply->get_future ();
        ASSERT_TRUE (submit (3, first_reply));
        ASSERT_TRUE (submit (4, next_reply));
        auto batch = std::async (std::launch::async, [&] {
            return target->dispatch_ready ([] (const auto &, const auto &, auto, auto) {}, false)
              .result ()
              .value ();
        });
        const auto until_ready =
          std::chrono::steady_clock::now () + fw::test::spot_host_relocation::wait_budget;
        const auto batch_status = batch.wait_until (until_ready);
        EXPECT_EQ (std::future_status::ready, batch_status);
        EXPECT_TRUE (next_ready_preparation.task ().result_for (
          rt::messaging::remaining_request_timeout (until_ready)));
        next_ready_preparation.complete (fw::result_t<void>::success ());
        EXPECT_EQ (2u, batch.get ());
        ASSERT_EQ (std::future_status::ready, first_result.wait_for (2s));
        ASSERT_EQ (std::future_status::ready, next_result.wait_for (2s));
        EXPECT_EQ (wire_pb::REQUEST_TERMINAL_RESULT_OK, first_result.get ().terminal_result);
        EXPECT_EQ (wire_pb::REQUEST_TERMINAL_RESULT_OK, next_result.get ().terminal_result);
    }
}

TEST (ZLinkFrameworkInstanceSpotActivation, RawMeshOwnerRequiresRuntimeFailureCollector)
{
    namespace mesh = zlink::framework::runtime::mesh;
    const mesh::raw_mesh_node_options_t options{
      .descriptor = {.mesh_name = "collector-contract",
                     .node_routing_id = zlink::routing_id_t::from ("target").to_bytes (),
                     .lifecycle_generation = 1,
                     .descriptor_revision = 1,
                     .advertised_endpoint = "tcp://127.0.0.1:0"}};
    EXPECT_THROW (mesh::raw_mesh_node_owner_t{options}, std::invalid_argument);
    EXPECT_NO_THROW (
      mesh::raw_mesh_node_owner_t{zlink::framework::test::runtime_failure_options (options)});
}

TEST (ZLinkFrameworkInstanceSpotActivation,
      SameTargetColdOperationsReserveOnceAndQueueInArrivalOrder)
{
    verify_same_target_activation_order (false);
}

TEST (ZLinkFrameworkInstanceSpotActivation, ARepeatedFirstMessageIsDroppedWhateverItsContent)
{
    for (const bool ready_request : {false, true})
        for (const auto repeated :
             {repeated_first_message_t::same, repeated_first_message_t::other_deadline,
              repeated_first_message_t::other_metadata, repeated_first_message_t::other_payload}) {
            SCOPED_TRACE (ready_request);
            SCOPED_TRACE (static_cast<int> (repeated));
            verify_same_target_activation_order (ready_request, repeated);
        }
}

TEST (ZLinkFrameworkInstanceSpotActivation, HostCloseWaitsForThePendingReadyRecord)
{
    verify_same_target_activation_order (true, repeated_first_message_t::none, true);
}

TEST (ZLinkFrameworkInstanceSpotActivation, ReadyOperationJoinsBeforeTheFirstMessageIsQueued)
{
    verify_same_target_activation_order (true);
}
TEST (ZLinkFrameworkInstanceSpotActivation, ReadyWaiterKeepsCreationOutcomeAfterSendRefusal)
{
    verify_same_target_activation_order (true, repeated_first_message_t::none, false, true);
}
TEST (ZLinkFrameworkInstanceSpotActivation, ReadyPreparationCanWaitForNextClaimedInput)
{
    verify_same_target_activation_order (true, repeated_first_message_t::none, false, false, true);
}
} // namespace
