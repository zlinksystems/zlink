/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/runtime_failure_fixture.hpp"
#include "../support/location_reclaim_clock.hpp"
#include "../support/manual_deadlines.hpp"
#include "../support/telemetry_observation.hpp"
#include "metric_test_reader.hpp"
#include <zlink/framework.hpp>
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/configuration/request_defaults.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/spot_address_resolvers.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/messaging/failure_origin_wire.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/protocol/instance_spot_service_record.hpp"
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
#include "../support/instance_spot_activation_messages.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/in_memory_location_repository_test_access.hpp"

using namespace framework_instance_spot_activation_fixture;

namespace
{
namespace fw = zlink::framework;
namespace rt = fw::runtime;
namespace wire = rt::protocol;

struct ordered_reads_t final : rt::in_memory_location_repository_t
{
    fw::task_t<fw::authority_read_result_t>
    read_authority_core (fw::authority_key_t key,
                         fw::location_store_cancellation_t stop = {}) override
    {
        if (key.value == rt::spot_authority_key ("room").value) {
            const auto read_index = reads.fetch_add (1, std::memory_order_acq_rel);
            if (read_index == 0 && pause.exchange (false)) {
                started.complete (fw::result_t<void>::success ());
                co_await release.task ();
                if (unavailable)
                    throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                     "Location Store");
                if (fail)
                    co_return fw::authority_missing_t{};
            } else if (read_index >= 1 && pause_second_read) {
                second_started.complete (fw::result_t<void>::success ());
                co_await second_release.task ();
            }
        }
        co_return co_await rt::in_memory_location_repository_t::read_authority_core (
          std::move (key), stop);
    }
    fw::task_t<fw::object_reserve_result_t>
    reserve_core (fw::object_reserve_request_t request, std::stop_token cancellation = {}) override
    {
        ++reserves;
        if (pause_reserve) {
            reserve_started.complete (fw::result_t<void>::success ());
            co_await reserve_release.task ();
            pause_reserve = false;
        }
        co_return co_await rt::in_memory_location_repository_t::reserve_core (std::move (request),
                                                                              cancellation);
    }
    bool fail = false;
    bool unavailable = false;
    bool pause_reserve = false;
    bool pause_second_read = false;
    std::atomic_bool pause{false};
    std::atomic_int reserves{0};
    std::atomic_int reads{0};
    fw::task_completion_source_t<void> started, release, second_started, second_release,
      reserve_started, reserve_release;
};

struct cold_route_deadline_harness_t
{
    zlink::routing_id_t rid;
    std::shared_ptr<ordered_reads_t> store;
    std::mutex mutex;
    std::vector<int> received;
    std::vector<int> dispatch_started;
    zlink::framework::location_owner_token_t owner;
    std::shared_ptr<zlink::framework::runtime::host::public_host_runtime_t> target;
    std::shared_ptr<std::atomic_bool> seal = std::make_shared<std::atomic_bool> (false);
    std::atomic_int prepares{0};
    std::atomic_int dispatches{0};
    bool pause_first_dispatch = false;
    fw::task_completion_source_t<void> prepared, dispatched, first_dispatch_started,
      first_dispatch_release, two_dispatches_completed;

    explicit cold_route_deadline_harness_t (
      std::string_view rid_name,
      bool seed_ready,
      rt::host::public_host_runtime_t::relocation_gate_t gate = {}) :
        rid (zlink::routing_id_t::from (reinterpret_cast<const std::uint8_t *> (rid_name.data ()),
                                        rid_name.size ()))
    {
        using namespace std::chrono_literals;
        namespace fw = zlink::framework;
        namespace rt = fw::runtime;
        namespace host = rt::host;

        store = std::make_shared<ordered_reads_t> ();
        owner =
          std::get<fw::owner_lease_claimed_t> (
            store->claim_owner_lease (std::string (rid_name) + "-owner", 60s).result ().value ())
            .token;

        fw::mesh_node_descriptor_t descriptor;
        descriptor.mesh_name = "deadline-mesh";
        descriptor.rid = rid;
        descriptor.lifecycle_generation = 1;
        descriptor.descriptor_revision = 1;
        descriptor.endpoint = "tcp://127.0.0.1:7101";
        descriptor.security_identity = "test-owner";
        descriptor.owner_id = owner.owner_id;
        descriptor.lease_generation = owner.lease_generation;
        descriptor.object_role = fw::object_role_t::server;
        descriptor.state = fw::framework_runtime_state_t::serving;
        descriptor.object_capabilities.push_back (
          {fw::placement_object_kind_t::instance_spot, "room-type",
           fw::maintenance_policy_kind_t::disabled, false, 1});
        descriptor.capacity.spots.limit = 1;
        descriptor.capacity.spot_types.push_back (
          {fw::placement_object_kind_t::instance_spot, "room-type", {0, 0, 1}});
        EXPECT_EQ (fw::location_write_status_t::stored,
                   store->update_mesh_node (descriptor, fw::location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status);

        target = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
          .mesh = {.descriptor = {.mesh_name = "deadline-mesh",
                                  .node_routing_id = rid.to_bytes (),
                                  .lifecycle_generation = 1,
                                  .descriptor_revision = 1,
                                  .advertised_endpoint = "tcp://127.0.0.1:0"},
                   .shutdown_admission_seal = seal,
                   .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
        target->configure_instance_spot_operations (
          store, [this] { return owner; },
          {.prepare = [this] (const auto &, const auto &, auto &) -> fw::task_t<bool> {
               ++prepares;
               prepared.complete (fw::result_t<void>::success ());
               co_return true;
           },
           .dispatch = [this] (auto command, auto,
                               auto accept) -> fw::task_t<host::instance_spot_activation_result_t> {
               const auto item = command->metadata && command->metadata->contains ("item")
                                   ? std::stoi (command->metadata->at ("item"))
                                   : 0;
               const auto record_received = [this, item] {
                   if (item != 0) {
                       std::lock_guard lock (mutex);
                       received.push_back (item);
                   }
               };
               if (item != 0) {
                   std::lock_guard lock (mutex);
                   dispatch_started.push_back (item);
               }
               const bool pause_dispatch = item == 1 && pause_first_dispatch;
               if (pause_dispatch) {
                   if (accept)
                       accept ();
                   record_received ();
                   first_dispatch_started.complete (fw::result_t<void>::success ());
                   co_await first_dispatch_release.task ();
                   pause_first_dispatch = false;
               } else {
                   record_received ();
               }
               if (++dispatches == 2)
                   two_dispatches_completed.complete (fw::result_t<void>::success ());
               dispatched.complete (fw::result_t<void>::success ());
               if (!pause_dispatch && accept)
                   accept ();
               co_return host::instance_spot_activation_result_t{};
           },
           .matches_local = [] (const auto &, const auto &) { return true; }});
        if (gate) {
            target->configure_stateful_dispatch (
              [this] (const rt::stateful::accepted_record_authority_query_t &query) {
                  using authority_t = rt::stateful::accepted_record_authority_t;
                  const auto lease = static_cast<std::uint64_t> (owner.lease_generation);
                  return fw::task_t<std::optional<authority_t>> (
                    fw::result_t<std::optional<authority_t>>::success (
                      authority_t{{owner.owner_id, lease, query.source_node_routing_id,
                                   query.source_node_generation},
                                  lease}));
              });
            target->configure_relocation_gate (
              std::move (gate), {}, [this] (const auto &, const auto &record, auto, auto) {
                  {
                      std::lock_guard lock (mutex);
                      received.push_back (static_cast<int> (record.operation_id.low));
                  }
                  dispatched.complete (fw::result_t<void>::success ());
              });
        }
        target->start ();

        if (seed_ready)
            seed ("room");
    }

    wire::instance_activation_message_t
    ready (const std::string &id, int item, bool request = false)
    {
        auto command = make_cold_command (request);
        auto &route = command.activation.target;
        route.spot_id = id;
        route.deadline_unix_ms = 0;
        route.object_generation = 1;
        route.authority_owner_generation = 1;
        route.owner_id = owner.owner_id;
        route.owner_lease_generation = owner.lease_generation;
        route.store_version = "ready-v1";
        command.metadata = std::map<std::string, std::string>{{"item", std::to_string (item)}};
        if (request) {
            command.activation.operation = {1, static_cast<std::uint64_t> (item)};
            command.activation.reply_route_id = 1;
        }
        return command;
    }

    wire::instance_activation_message_t cold_request (std::uint64_t operation_id, int item)
    {
        auto command = make_cold_command (true);
        const auto request_deadline = std::chrono::system_clock::now () + std::chrono::seconds (30);
        command.activation.target.deadline_unix_ms =
          static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                        request_deadline.time_since_epoch ())
                                        .count ());
        command.activation.operation = {1, operation_id};
        command.activation.reply_route_id = 1;
        command.application_payload = rt::messaging::encode_instance_spot_application (
          {.kind = rt::messaging::message_kind_t::request,
           .message_name = "probe",
           .deadline = rt::messaging::format_utc_deadline (request_deadline)},
          zlink::message_t::from (std::vector<std::uint8_t>{static_cast<std::uint8_t> (item)}));
        command.metadata = std::map<std::string, std::string>{{"item", std::to_string (item)}};
        return command;
    }

    std::vector<int> items ()
    {
        std::lock_guard lock (mutex);
        return received;
    }

    std::vector<int> dispatch_started_items ()
    {
        std::lock_guard lock (mutex);
        return dispatch_started;
    }

    void seed (const std::string &id, bool creating = false, bool foreign = false)
    {
        auto token = owner;
        if (foreign)
            ++token.lease_generation;
        const auto payload = rt::encode_instance_spot_authority_payload (
          {creating ? rt::instance_spot_authority_state_t::cold_activating
                    : rt::instance_spot_authority_state_t::ready,
           "room-type", id, token.owner_id, static_cast<std::uint64_t> (token.lease_generation),
           "deadline-mesh", fw::node_rid_t::from_string (rid.to_string ()), 1});
        fw::authority_snapshot_t stored{
          .store_version = "ready-v1",
          .payload = payload,
          .object_generation = 1,
          .authority_owner_generation = 1,
          .owner = token,
          .allocation = {
            .state = fw::placement_allocation_state_t::active,
            .object_kind = fw::placement_object_kind_t::instance_spot,
            .stable_type = "room-type",
            .target = {"deadline-mesh", fw::node_rid_t::from_string (rid.to_string ()), 1, token}}};
        if (creating) {
            stored.allocation.state = fw::placement_allocation_state_t::reserved;
            stored.pending_creation = fw::pending_object_creation_t{"reservation-1"};
        }
        rt::in_memory_location_repository_test_access_t::seed (*store, rt::spot_authority_key (id),
                                                               stored);
    }

    ~cold_route_deadline_harness_t ()
    {
        store->release.complete (fw::result_t<void>::success ());
        if (target)
            target->close ();
    }

    zlink::framework::runtime::protocol::instance_activation_message_t
    make_cold_command (bool request) const
    {
        const auto expired_unix_ms = static_cast<std::uint64_t> (
          std::chrono::duration_cast<std::chrono::milliseconds> (
            (std::chrono::system_clock::now () - std::chrono::seconds (5)).time_since_epoch ())
            .count ());
        zlink::framework::runtime::protocol::instance_spot_activation_header_t header{
          .target = {.target_node_routing_id = rid.to_bytes (),
                     .target_node_generation = 1,
                     .spot_id = "room",
                     .mesh_name = "deadline-mesh",
                     .stable_type = "room-type",
                     .deadline_unix_ms = expired_unix_ms,
                     .object_generation = 0,
                     .authority_owner_generation = 0,
                     .instance_intent = true},
          .source_node_generation = 1,
          .source_node_routing_id = rid.to_bytes (),
          .request = request};
        return {header, {}, {"probe", "application/json", {1}}};
    }
};

TEST (ZLinkFrameworkInstanceSpotActivation, ReadySpotReceiveProgress)
{
    using namespace std::chrono_literals;
    cold_route_deadline_harness_t host ("receive", true);
    host.seed ("other");
    host.store->pause = true;
    for (const auto &command : {host.ready ("room", 1), host.ready ("other", 2)}) {
        const auto &payload = command.application_payload;
        auto body = wire::encode_service_payload_frame (payload);
        std::vector<zlink::message_t> parts;
        parts.push_back (zlink::message_t::from (wire::encode_instance_spot_service_record (
          command.activation, command.metadata, payload.packet_name (), payload.content_type (),
          body.size ())));
        parts.push_back (std::move (body));
        ASSERT_TRUE (host.target->transport ().mailbox ().try_enqueue (
          rt::mesh::service_mailbox_record_t::from_parts (
            "peer", rt::mesh::service_mailbox_domain_t::infrastructure, std::move (parts),
            host.rid.to_bytes (), {}, 1)));
    }
    auto pump = host.target->dispatch_ready ([] (const auto &, const auto &, auto, auto) {}, false);
    EXPECT_TRUE (host.store->started.task ().result_for (2s));
    EXPECT_TRUE (host.dispatched.task ().result_for (2s));
    EXPECT_EQ (host.items (), (std::vector<int>{2}));
    host.store->release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (pump.result ());
    const auto until = std::chrono::steady_clock::now () + 2s;
    while (host.dispatches < 2 && std::chrono::steady_clock::now () < until)
        std::this_thread::yield ();
    EXPECT_EQ (host.items (), (std::vector<int>{2, 1}));
}

TEST (ZLinkFrameworkInstanceSpotActivation, ReadySpotRequestDeadline)
{
    using namespace std::chrono_literals;
    using access_t = rt::host::public_host_runtime_test_access_t;
    cold_route_deadline_harness_t host ("request", true);
    host.store->pause = true;
    auto first = access_t::activate (*host.target, host.ready ("room", 1), [] (auto) {});
    ASSERT_TRUE (host.store->started.task ().result_for (2s));
    auto request = host.ready ("room", 2, true);
    request.application_payload = rt::messaging::encode_instance_spot_application (
      {.kind = rt::messaging::message_kind_t::request,
       .message_name = "probe",
       .deadline = rt::messaging::format_utc_deadline (std::chrono::system_clock::now () + 1s)},
      zlink::message_t::from (std::vector<std::uint8_t>{1}));
    fw::task_completion_source_t<rt::host::instance_spot_activation_result_t> terminal;
    auto second = access_t::activate (*host.target, std::move (request), [&] (auto result) {
        terminal.complete (
          fw::result_t<rt::host::instance_spot_activation_result_t>::success (std::move (result)));
    });
    EXPECT_TRUE (host.prepared.task ().result_for (2s));
    auto third = access_t::activate (*host.target, host.ready ("room", 3), [] (auto) {});
    fw::detail::deadline_scheduler_test_access_t::advance_to (std::chrono::steady_clock::now ()
                                                              + 2s);
    EXPECT_TRUE (terminal.task ().result_for (2s));
    EXPECT_TRUE (host.items ().empty ());
    host.store->release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (first.result ());
    ASSERT_TRUE (second.result ());
    ASSERT_TRUE (third.result ());
    EXPECT_EQ (host.items (), (std::vector<int>{1, 3}));
    const auto reply = terminal.task ().result ().value ();
    const auto error = rt::messaging::request_failure_mapper_t{}.reply_header_exception (
      reply.terminal_result, reply.failure_code, "Instance Spot activation");
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, error.kind ());
    EXPECT_EQ (reply.failure_code, wire::pb::FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT);
}

TEST (ZLinkFrameworkInstanceSpotActivation, ReadySpotNativeAdmission)
{
    using namespace std::chrono_literals;
    using access_t = rt::host::public_host_runtime_test_access_t;
    using queue_t = std::shared_ptr<rt::serial_execution_queue_t>;
    fw::task_completion_source_t<queue_t> gate;
    fw::task_completion_source_t<void> entering;
    fw::task_completion_source_t<rt::host::instance_spot_activation_result_t> terminal;
    cold_route_deadline_harness_t host ("native", true, [&] (const auto &) {
        entering.complete (fw::result_t<void>::success ());
        return gate.task ();
    });
    host.store->pause = true;
    auto request = host.ready ("room", 1, true);
    request.application_payload = rt::messaging::encode_instance_spot_application (
      {.kind = rt::messaging::message_kind_t::request,
       .message_name = "probe",
       .deadline = rt::messaging::format_utc_deadline (std::chrono::system_clock::now () + 1s)},
      zlink::message_t::from (std::vector<std::uint8_t>{1}));
    auto first = access_t::activate (
      *host.target, std::move (request),
      [&] (auto result) {
          terminal.complete (fw::result_t<rt::host::instance_spot_activation_result_t>::success (
            std::move (result)));
      },
      rt::mesh::service_mailbox_record_t{});
    ASSERT_TRUE (first.result ());
    ASSERT_TRUE (host.store->started.task ().result_for (2s));
    const rt::stateful::object_ref_t room{rt::stateful::object_kind_t::instance_spot,
                                          "room",
                                          1,
                                          1,
                                          "deadline-mesh",
                                          host.rid.to_string ()};
    auto &objects = host.target->objects ();
    const auto created =
      objects.begin_reserved_object_async (room, "room-type", {}).result ().value ();
    ASSERT_EQ (objects.commit_create_async (created.attempt).result ().value (),
               rt::stateful::stateful_error_t::none);
    host.store->release.complete (fw::result_t<void>::success ());
    const auto waiting = entering.task ().result_for (2s);
    EXPECT_TRUE (waiting);
    fw::detail::deadline_scheduler_test_access_t::advance_to (std::chrono::steady_clock::now ()
                                                              + 2s);
    const auto expired = terminal.task ().result_for (2s);
    gate.complete (fw::result_t<queue_t>::success (
      std::make_shared<rt::serial_execution_queue_t> (rt::infrastructure_executor ())));
    auto next = host.ready ("room", 2);
    next.activation.operation = {1, 2};
    ASSERT_TRUE (
      access_t::activate (
        *host.target, std::move (next), [] (auto) {}, rt::mesh::service_mailbox_record_t{})
        .result ());
    EXPECT_TRUE (host.dispatched.task ().result_for (2s));
    const auto until = std::chrono::steady_clock::now () + 2s;
    while (access_t::latest_activation (*host.target, "room")
           && std::chrono::steady_clock::now () < until)
        std::this_thread::yield ();
    EXPECT_FALSE (access_t::latest_activation (*host.target, "room"));
    EXPECT_EQ (host.items (), (std::vector<int>{2}));
    ASSERT_TRUE (expired);
    EXPECT_EQ (expired->value ().failure_code, wire::pb::FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT);
}

TEST (ZLinkFrameworkInstanceSpotActivation, ActivationAdmissionScope)
{
    using namespace std::chrono_literals;
    using access_t = rt::host::public_host_runtime_test_access_t;
    cold_route_deadline_harness_t host ("admission", true);
    host.store->pause = true;
    host.store->unavailable = true;
    auto first = access_t::activate (*host.target, host.make_cold_command (false), [] (auto) {});
    ASSERT_TRUE (host.store->started.task ().result_for (2s));
    auto follow = host.ready ("room", 2);
    follow.activation.message_follow_hop_count = 1;
    fw::task_completion_source_t<void> done;
    ASSERT_TRUE (access_t::activate (*host.target, std::move (follow), [&] (auto result) {
                     EXPECT_EQ (result.terminal_result, wire::pb::REQUEST_TERMINAL_RESULT_OK);
                     done.complete (fw::result_t<void>::success ());
                 }).result ());
    host.store->release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (first.result ());
    ASSERT_TRUE (done.task ().result_for (2s));
    EXPECT_EQ (host.items (), (std::vector<int>{2}));
}

TEST (ZLinkFrameworkInstanceSpotActivation, LocationRuntimeSection7_1Case2)
{
    using namespace std::chrono_literals;
    using access_t = rt::host::public_host_runtime_test_access_t;
    using error_t = fw::framework_error_kind_t;
    for (const auto expected :
         {error_t::unavailable, error_t::type_mismatch, error_t::shutting_down}) {
        cold_route_deadline_harness_t host ("section-71b", false);
        host.seed ("room", true, expected != error_t::shutting_down);
        auto command = host.cold_request (71, 1);
        if (expected == error_t::type_mismatch)
            command.activation.target.stable_type = "other";
        host.store->pause = true;
        std::optional<rt::host::instance_spot_activation_result_t> reply;
        auto task = access_t::activate (*host.target, std::move (command),
                                        [&] (auto result) { reply = std::move (result); });
        ASSERT_TRUE (host.store->started.task ().result_for (2s));
        host.seal->store (true);
        host.store->release.complete (fw::result_t<void>::success ());
        ASSERT_TRUE (task.result_for (2s));
        ASSERT_TRUE (reply);
        const auto error = rt::messaging::request_failure_mapper_t{}.reply_header_exception (
          reply->terminal_result, reply->failure_code, "Instance Spot activation");
        EXPECT_EQ (expected, error.kind ());
        EXPECT_EQ (0, host.store->reserves.load ());
        EXPECT_EQ (0, host.prepares.load ());
    }
}

TEST (ZLinkFrameworkInstanceSpotActivation, LocationRuntimeSection7_1)
{
    using namespace std::chrono_literals;
    using access_t = rt::host::public_host_runtime_test_access_t;
    using reply_t = rt::host::instance_spot_activation_result_t;
    cold_route_deadline_harness_t host ("section-7-1", false);
    host.store->pause = true;
    std::optional<reply_t> first, second;
    auto a = access_t::activate (*host.target, host.cold_request (71, 1),
                                 [&] (auto result) { first = std::move (result); });
    ASSERT_TRUE (host.store->started.task ().result_for (2s));
    auto b = access_t::activate (*host.target, host.cold_request (72, 2),
                                 [&] (auto result) { second = std::move (result); });
    host.seal->store (true);
    host.store->release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (a.result_for (2s));
    ASSERT_TRUE (b.result_for (2s));
    EXPECT_EQ (0, host.store->reserves.load ());
    EXPECT_EQ (0, host.prepares.load ());
    EXPECT_EQ (0, host.dispatches.load ());
    EXPECT_FALSE (access_t::latest_activation (*host.target, "room"));
    for (const auto *reply : {&first, &second}) {
        ASSERT_TRUE (*reply);
        const auto error = rt::messaging::request_failure_mapper_t{}.reply_header_exception (
          (*reply)->terminal_result, (*reply)->failure_code, "Instance Spot activation");
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, error.kind ());
        EXPECT_EQ (rt::protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED,
                   (*reply)->failure_code);
    }
}

TEST (ZLinkFrameworkInstanceSpotActivation, RepeatedOperationDuringActivationRunsOnce)
{
    using namespace std::chrono_literals;
    using access_t = rt::host::public_host_runtime_test_access_t;
    cold_route_deadline_harness_t host ("activation-dedupe", false);
    host.store->pause = true;
    auto first = host.make_cold_command (true);
    const auto request_deadline = std::chrono::system_clock::now () + 30s;
    first.activation.target.deadline_unix_ms = static_cast<std::uint64_t> (
      std::chrono::duration_cast<std::chrono::milliseconds> (request_deadline.time_since_epoch ())
        .count ());
    first.activation.operation = {1, 71};
    first.activation.reply_route_id = 1;
    first.application_payload = rt::messaging::encode_instance_spot_application (
      {.kind = rt::messaging::message_kind_t::request,
       .message_name = "probe",
       .deadline = rt::messaging::format_utc_deadline (request_deadline)},
      zlink::message_t::from (std::vector<std::uint8_t>{1}));
    first.metadata = std::map<std::string, std::string>{{"item", "1"}};
    auto repeated = first;
    std::optional<rt::host::instance_spot_activation_result_t> terminal;
    auto activation = access_t::activate (*host.target, std::move (first),
                                          [&] (auto result) { terminal = std::move (result); });
    ASSERT_TRUE (host.store->started.task ().result_for (2s));
    ASSERT_TRUE (
      access_t::activate (*host.target, std::move (repeated), [] (auto) {}).result_for (2s));
    host.store->release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (activation.result ());
    ASSERT_TRUE (terminal);
    ASSERT_TRUE (host.dispatched.task ().result_for (2s))
      << "prepared=" << host.prepares.load () << " dispatches=" << host.dispatches.load ()
      << " terminal=" << terminal->terminal_result << " failure=" << terminal->failure_code;
    EXPECT_EQ (host.items (), (std::vector<int>{1}));
}

TEST (ZLinkFrameworkInstanceSpotActivation,
      JoinedRequestRemainsDeduplicatedWhileItsReadyReadIsPending)
{
    using namespace std::chrono_literals;
    using access_t = rt::host::public_host_runtime_test_access_t;
    cold_route_deadline_harness_t host ("activation-pending-ready-read", false);
    host.store->pause = true;
    host.store->pause_second_read = true;
    host.pause_first_dispatch = true;
    const auto make_ready_operation = [&] (int item) {
        auto command = host.ready ("room", item, false);
        command.activation.message_follow_hop_count = 1;
        command.activation.operation = {1, 72};
        return command;
    };
    auto first = access_t::activate (*host.target, host.cold_request (71, 1), [] (auto) {});
    ASSERT_TRUE (host.store->started.task ().result_for (2s));
    auto joined = access_t::activate (*host.target, make_ready_operation (2), [] (auto) {});
    host.store->release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (host.store->second_started.task ().result_for (2s));
    ASSERT_TRUE (host.first_dispatch_started.task ().result_for (2s));
    EXPECT_EQ (access_t::activation_received_state (*host.target, "room"),
               (std::array<std::size_t, 3>{1, 1, 1}));
    access_t::add_expired_activation_received_keys (*host.target, "room", 1998);
    EXPECT_EQ (access_t::activation_received_state (*host.target, "room")[0], 1999);

    auto duplicate = access_t::activate (*host.target, make_ready_operation (2), [] (auto) {});
    EXPECT_TRUE (duplicate.result_for (2s));
    EXPECT_EQ (access_t::activation_received_state (*host.target, "room")[0], 1999);

    host.store->second_release.complete (fw::result_t<void>::success ());
    host.first_dispatch_release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (first.result ());
    ASSERT_TRUE (joined.result ());
    ASSERT_TRUE (host.two_dispatches_completed.task ().result_for (2s));
    EXPECT_EQ (host.dispatch_started_items (), (std::vector<int>{1, 2}));
    auto completed_items = host.items ();
    std::sort (completed_items.begin (), completed_items.end ());
    EXPECT_EQ (completed_items, (std::vector<int>{1, 2}));
    EXPECT_EQ (host.dispatches.load (), 2);
}

TEST (ZLinkFrameworkInstanceSpotActivation, RepeatedJoinedOperationDuringActivationRunsOnce)
{
    using namespace std::chrono_literals;
    using access_t = rt::host::public_host_runtime_test_access_t;
    cold_route_deadline_harness_t host ("activation-joined-dedupe", false);
    host.store->pause = true;
    host.store->pause_reserve = true;
    const auto make_operation = [&] (std::uint64_t operation_id, int item) {
        auto command = host.make_cold_command (true);
        const auto request_deadline = std::chrono::system_clock::now () + 30s;
        command.activation.target.deadline_unix_ms =
          static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                        request_deadline.time_since_epoch ())
                                        .count ());
        command.activation.operation = {1, operation_id};
        command.activation.reply_route_id = 1;
        command.application_payload = rt::messaging::encode_instance_spot_application (
          {.kind = rt::messaging::message_kind_t::request,
           .message_name = "probe",
           .deadline = rt::messaging::format_utc_deadline (request_deadline)},
          zlink::message_t::from (std::vector<std::uint8_t>{static_cast<std::uint8_t> (item)}));
        command.metadata = std::map<std::string, std::string>{{"item", std::to_string (item)}};
        return command;
    };
    auto first = access_t::activate (*host.target, make_operation (71, 1), [] (auto) {});
    ASSERT_TRUE (host.store->started.task ().result_for (2s));
    auto joined = access_t::activate (*host.target, make_operation (72, 2), [] (auto) {});
    host.store->release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (host.store->reserve_started.task ().result_for (2s));
    ASSERT_TRUE (
      access_t::activate (*host.target, make_operation (72, 2), [] (auto) {}).result_for (2s));
    host.store->reserve_release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (first.result ());
    ASSERT_TRUE (joined.result ());
    ASSERT_TRUE (host.dispatched.task ().result_for (2s));
    const auto until = std::chrono::steady_clock::now () + 2s;
    while (host.dispatches < 2 && std::chrono::steady_clock::now () < until)
        std::this_thread::yield ();
    EXPECT_EQ (host.items (), (std::vector<int>{1, 2}));
    EXPECT_EQ (host.dispatches.load (), 2);
}

TEST (ZLinkFrameworkInstanceSpotActivation, ExpiredTailKeepsJoinedOperationDeduplication)
{
    using namespace std::chrono_literals;
    using access_t = rt::host::public_host_runtime_test_access_t;
    cold_route_deadline_harness_t host ("activation-expired-tail-dedupe", false);
    host.store->pause = true;
    host.store->pause_reserve = true;
    const auto make_operation = [&] (std::uint64_t operation_id, int item,
                                     std::chrono::system_clock::time_point deadline) {
        auto command = host.make_cold_command (true);
        command.activation.target.deadline_unix_ms = static_cast<std::uint64_t> (
          std::chrono::duration_cast<std::chrono::milliseconds> (deadline.time_since_epoch ())
            .count ());
        command.activation.operation = {1, operation_id};
        command.activation.reply_route_id = 1;
        command.application_payload = rt::messaging::encode_instance_spot_application (
          {.kind = rt::messaging::message_kind_t::request,
           .message_name = "probe",
           .deadline = rt::messaging::format_utc_deadline (deadline)},
          zlink::message_t::from (std::vector<std::uint8_t>{static_cast<std::uint8_t> (item)}));
        command.metadata = std::map<std::string, std::string>{{"item", std::to_string (item)}};
        return command;
    };
    const auto long_deadline = std::chrono::system_clock::now () + 30s;
    auto first =
      access_t::activate (*host.target, make_operation (71, 1, long_deadline), [] (auto) {});
    ASSERT_TRUE (host.store->started.task ().result_for (2s));
    auto joined =
      access_t::activate (*host.target, make_operation (72, 2, long_deadline), [] (auto) {});
    const auto short_deadline = std::chrono::system_clock::now () + 1s;
    fw::task_completion_source_t<rt::host::instance_spot_activation_result_t> expired_terminal;
    auto expired_tail = access_t::activate (
      *host.target, make_operation (73, 3, short_deadline), [&expired_terminal] (auto result) {
          expired_terminal.complete (
            fw::result_t<rt::host::instance_spot_activation_result_t>::success (
              std::move (result)));
      });

    fw::detail::deadline_scheduler_test_access_t::advance_to (std::chrono::steady_clock::now ()
                                                              + 2s);
    ASSERT_TRUE (expired_terminal.task ().result_for (2s));
    EXPECT_EQ (expired_terminal.task ().result ().value ().failure_code,
               wire::pb::FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT);
    EXPECT_FALSE (expired_tail.result_for (0ms));
    EXPECT_EQ (access_t::activation_received_state (*host.target, "room")[0], 2);
    ASSERT_TRUE (
      access_t::activate (*host.target, make_operation (72, 2, long_deadline), [] (auto) {
      }).result_for (2s));

    host.store->release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (host.store->reserve_started.task ().result_for (2s));
    host.store->reserve_release.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (first.result_for (2s));
    ASSERT_TRUE (joined.result_for (2s));
    ASSERT_TRUE (host.dispatched.task ().result_for (2s));
    const auto until = std::chrono::steady_clock::now () + 2s;
    while (host.dispatches < 2 && std::chrono::steady_clock::now () < until)
        std::this_thread::yield ();
    EXPECT_EQ (host.items (), (std::vector<int>{1, 2}));
    EXPECT_EQ (host.dispatches.load (), 2);
}

TEST (ZLinkFrameworkInstanceSpotActivation, FollowAdmissionUsesTheArrivalOrderOfEachSpot)
{
    using namespace std::chrono_literals;
    enum class first_read_t
    {
        success,
        missing,
        expired
    };
    for (const auto first : {first_read_t::success, first_read_t::missing, first_read_t::expired}) {
        SCOPED_TRACE (static_cast<int> (first));
        cold_route_deadline_harness_t host ("arrival", true);
        host.seed ("other");
        host.store->fail = first == first_read_t::missing;
        host.store->pause = true;
        const auto send = [&] (const std::string &id, int item) {
            const auto command = host.make_cold_command (false);
            const wire::spot_route_fence_t route{
              id, 1, host.rid.to_bytes (),
              1,  1, static_cast<std::uint64_t> (host.owner.lease_generation)};
            const auto &payload = command.application_payload;
            auto body = wire::encode_service_payload_frame (payload);
            std::vector<zlink::message_t> parts;
            parts.push_back (
              zlink::message_t::from (wire::encode_instance_spot_follow_service_record (
                command.activation, route, 1,
                std::map<std::string, std::string>{{"item", std::to_string (item)}},
                payload.packet_name (), payload.content_type (), body.size ())));
            parts.push_back (std::move (body));
            return host.target->transport ().mailbox ().try_enqueue (
              rt::mesh::service_mailbox_record_t::from_parts (
                "peer", rt::mesh::service_mailbox_domain_t::infrastructure, std::move (parts),
                {'p'}, {}, 1));
        };
        const auto pump = [&] {
            host.target->dispatch_ready ([] (const auto &, const auto &, auto, auto) {}, false)
              .result ()
              .value ();
        };
        ASSERT_TRUE (send ("room", 1));
        pump ();
        ASSERT_TRUE (host.store->started.task ().result_for (2s));
        const auto expiry =
          std::chrono::steady_clock::now () + rt::configuration::default_request_timeout;
        ASSERT_TRUE (send ("room", 2));
        ASSERT_TRUE (send ("other", 3));
        pump ();
        const auto until = std::chrono::steady_clock::now () + 3s;
        const auto observed = [&] {
            std::lock_guard lock (host.mutex);
            return host.received;
        };
        while ((host.prepares < 2 || !std::ranges::count (observed (), 3))
               && std::chrono::steady_clock::now () < until)
            pump ();
        ASSERT_EQ (host.prepares.load (), 2);
        EXPECT_EQ (observed (), (std::vector<int>{3}));
        if (first == first_read_t::expired)
            fw::detail::deadline_scheduler_test_access_t::advance_to (expiry);
        else
            host.store->release.complete (fw::result_t<void>::success ());
        const std::vector<int> expected =
          first != first_read_t::success ? std::vector<int>{3, 2} : std::vector<int>{3, 1, 2};
        while (observed ().size () < expected.size () && std::chrono::steady_clock::now () < until)
            pump ();
        EXPECT_EQ (observed (), expected);
        if (first == first_read_t::expired) {
            host.store->release.complete (fw::result_t<void>::success ());
            host.target->close ();
            host.target.reset ();
            EXPECT_EQ (observed (), expected);
        }
    }
}

TEST (ZLinkFrameworkInstanceSpotActivation, MissingRequestUsesDefaultTimeoutForColdActivation)
{
    zlink::framework::serializer_registry_t serializers;

    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);
    const auto resolver_owner = std::make_shared<resolver_t> ();
    auto &resolver = *resolver_owner;
    runtime.bind_spot_address_resolver (resolver_owner);

    std::chrono::milliseconds observed_timeout{0};
    runtime.bind_instance_spot_activator (
      [] (const auto &, const auto &, const auto &, const auto &, auto, auto, const auto &,
          std::chrono::system_clock::time_point)
        -> zlink::framework::task_t<zlink::framework::result_t<void>> {
          co_return zlink::framework::result_t<void>::failure (
            zlink::framework::framework_error_kind_t::internal_failure,
            "unused one-way activation");
      },
      [&observed_timeout] (const auto &, const auto &, const auto &, auto, auto,
                           const auto &request, auto) {
          const auto timeout = request.remaining ();
          observed_timeout = timeout;
          return zlink::framework::request_task_t<zlink::message_t> (
            zlink::framework::result_t<zlink::message_t>::failure (
              zlink::framework::framework_error_kind_t::internal_failure,
              "activation probe completed"));
      });

    const auto result = builder.route_client (serializers)
                          .request_to_spot ("cold-cart", request_t{7})
                          .instance_spot ("shopping-cart")
                          .in_mesh ("commerce")
                          .async<reply_t> ()
                          .result ();

    EXPECT_FALSE (result);
    // Spot address messaging §9 preserves the original deadline across resolution.
    EXPECT_GT (observed_timeout, std::chrono::milliseconds::zero ());
    EXPECT_LE (observed_timeout, std::chrono::seconds (30));
}

TEST (ZLinkFrameworkInstanceSpotActivation, ExpiredOneWaySendOnColdRouteReachesReadyOwner)
{
    namespace host = zlink::framework::runtime::host;
    namespace pb = zlink::framework::runtime::protocol::pb;

    cold_route_deadline_harness_t harness ("expired-send-ready", true);
    std::optional<host::instance_spot_activation_result_t> terminal;
    ASSERT_TRUE (host::public_host_runtime_test_access_t::activate (
                   *harness.target, harness.make_cold_command (false),
                   [&] (auto result) { terminal = std::move (result); })
                   .result ());
    ASSERT_TRUE (terminal);
    EXPECT_EQ (static_cast<std::uint32_t> (pb::REQUEST_TERMINAL_RESULT_OK),
               terminal->terminal_result);
    EXPECT_EQ (1, harness.prepares.load ());
    EXPECT_EQ (1, harness.dispatches.load ());
}

TEST (ZLinkFrameworkInstanceSpotActivation,
      ExpiredOneWaySendOnColdRouteFailsBeforeReservationWhenMissing)
{
    namespace fw = zlink::framework;
    namespace rt = fw::runtime;
    namespace host = rt::host;

    cold_route_deadline_harness_t harness ("expired-send-cold", false);
    std::optional<host::instance_spot_activation_result_t> terminal;
    ASSERT_TRUE (host::public_host_runtime_test_access_t::activate (
                   *harness.target, harness.make_cold_command (false),
                   [&] (auto result) { terminal = std::move (result); })
                   .result ());
    ASSERT_TRUE (terminal);
    const auto error = rt::messaging::request_failure_mapper_t{}.reply_header_exception (
      terminal->terminal_result, terminal->failure_code, "Instance Spot activation");
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, error.kind ());
    EXPECT_EQ (0, harness.prepares.load ());
    EXPECT_EQ (0, harness.dispatches.load ());
    const auto after = harness.store->read_authority (rt::spot_authority_key ("room")).result ();
    ASSERT_TRUE (after);
    EXPECT_TRUE (std::holds_alternative<fw::authority_missing_t> (after.value ()));
}

TEST (ZLinkFrameworkInstanceSpotActivation, ExpiredRequestOnColdRouteFailsEvenWhenOwnerIsReady)
{
    namespace fw = zlink::framework;
    namespace rt = fw::runtime;
    namespace host = rt::host;

    cold_route_deadline_harness_t harness ("expired-request-ready", true);
    std::optional<host::instance_spot_activation_result_t> terminal;
    ASSERT_TRUE (host::public_host_runtime_test_access_t::activate (
                   *harness.target, harness.make_cold_command (true),
                   [&] (auto result) { terminal = std::move (result); })
                   .result ());
    ASSERT_TRUE (terminal);
    const auto error = rt::messaging::request_failure_mapper_t{}.reply_header_exception (
      terminal->terminal_result, terminal->failure_code, "Instance Spot activation");
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, error.kind ());
    EXPECT_EQ (0, harness.prepares.load ());
    EXPECT_EQ (0, harness.dispatches.load ());
}
} // namespace
