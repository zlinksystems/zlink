/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/service_control_fixture.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include <zlink/framework.hpp>
#include <stdexcept>

#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "mailbox_claim_fixture.hpp"
#include "../support/stateful_ingress_fixture.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "../support/m6b_cases.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/m6b_task.hpp"
#include "../support/m6b_mesh_fixture.hpp"
#include "../support/m6b_stateful_fixture.hpp"
#include "../support/raw_relocation_replay_test_support.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/provider_relocation_repository.hpp"
#include "runtime/locations/relocation_completion_store.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstddef>
#include <exception>
#include <future>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

namespace wire_pb = ::zlink::framework::service::v1;

namespace foundation = zlink::framework::runtime::foundation;
namespace runtime = zlink::framework::runtime;
namespace relocation_completion = zlink::framework::runtime::relocation_completion;
namespace mesh = zlink::framework::runtime::mesh;
namespace protocol = zlink::framework::runtime::protocol;
namespace stateful = zlink::framework::runtime::stateful;
namespace host = zlink::framework::runtime::host;
using namespace std::chrono_literals;

namespace zlink::framework::test::m6b
{
void verify_logical_multicast_continues_after_one_target_failure ()
{
    auto source = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("multicast-source"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()},
      "entry",
      {"framework.spot"}});
    auto target_descriptor = descriptor ("z-multicast-target");
    target_descriptor.channels = {{"framework.spot", 100}};
    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = std::move (target_descriptor),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    source->start ();
    target->start ();
    const std::string source_spot_id = source->entry_spot ().spot_id ();
    assert (zlink::framework::detail::is_framework_entry_spot_id (source_spot_id));

    const auto target_status = target->status ();
    const auto source_status = source->status ();
    assert (target->connect_peer (source_status.local_endpoint (), source_status.routing_id ()));

    const auto noop_dispatch = [] (const host::ready_record_t &, const host::receive_record_t &,
                                   std::vector<zlink::message_t>, auto) {};
    const auto connect_deadline = mesh::service_liveness_registry_t::clock_t::now () + 5s;
    while (
      (!ready_peer (source->transport ().topology (), target_status.routing_id ().to_bytes ())
       || !ready_peer (target->transport ().topology (), source_status.routing_id ().to_bytes ()))
      && mesh::service_liveness_registry_t::clock_t::now () < connect_deadline) {
        (void) source->dispatch_ready (noop_dispatch);
        (void) target->dispatch_ready (noop_dispatch);
        std::this_thread::sleep_for (1ms);
    }
    assert (source->transport ().topology ().peer (target_status.routing_id ().to_bytes ()));

    auto unavailable = descriptor ("a-unavailable-target");
    unavailable.state = mesh::service_node_state_t::serving;
    unavailable.channels = {{"framework.spot", 100}};
    assert (source->transport ().admit_peer (unavailable, bytes ("unavailable-connection"),
                                             mesh::service_liveness_registry_t::clock_t::now ())
            == mesh::peer_admission_result_t::admitted);
    const auto fanout_targets = source->transport ().topology ().peers ();
    assert (fanout_targets.size () >= 2);
    assert (fanout_targets.front ().descriptor.node_routing_id == bytes ("a-unavailable-target"));

    auto publisher_state = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::spot_node_builder_state_t> ("m6b-mesh");
    std::atomic_bool observed_failure{false};
    std::atomic_int dispatch_error_count{0};
    std::atomic_int empty_target_count{0};
    zlink::framework::logging_builder_t logging;
    logging.use_provider (
      "logical-multicast-dispatch-error", [&] (const zlink::framework::log_record_t &record) {
          const auto field = [&] (std::string_view key) -> std::optional<std::string_view> {
              for (const auto &candidate : record.fields) {
                  if (candidate.key == key)
                      return candidate.value;
              }
              return std::nullopt;
          };
          if (field ("event_id") != "zlink.dispatch_error" || field ("surface") != "spot"
              || field ("topic") != "reward" || field ("channel") != "framework.spot"
              || field ("mesh") != "m6b-mesh")
              return;
          dispatch_error_count.fetch_add (1, std::memory_order_relaxed);
          if (!field ("target_rid") || field ("target_rid")->empty ())
              empty_target_count.fetch_add (1, std::memory_order_relaxed);
          if (field ("kind") == "send" && field ("outcome") == "failed"
              && field ("action") == "drop" && field ("reason") == "stale_target"
              && field ("target_rid") == "a-unavailable-target" && field ("topic") == "reward"
              && field ("channel") == "framework.spot" && field ("mesh") == "m6b-mesh"
              && !field ("phase") && !field ("source_rid") && !field ("packet")
              && !field ("exception") && !field ("error_type") && !field ("error_message")) {
              observed_failure.store (true, std::memory_order_release);
          }
      });
    zlink::framework::detail::dispatch_options_access_t::set_logger (
      publisher_state->dispatch, logging.create_logger ("logical-multicast-dispatch-error"));
    zlink::framework::detail::spot_node_runtime_t publisher_runtime (publisher_state);
    publisher_runtime.attach_native_node (source);
    zlink::framework::serializer_registry_t serializers;
    zlink::framework::spot_publisher_client_t publisher (publisher_runtime.manager (), serializers);
    const auto publish_terminal =
      publisher.publish<std::string> ("framework.spot", "reward", "payload")
        .metadata ("trace-key", "multicast-snapshot")
        .async ()
        .result ();
    assert (publish_terminal);

    const auto diagnostic_deadline = std::chrono::steady_clock::now () + 5s;
    while (!observed_failure.load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < diagnostic_deadline) {
        std::this_thread::sleep_for (1ms);
    }
    assert (observed_failure.load (std::memory_order_acquire));
    assert (dispatch_error_count.load (std::memory_order_acquire) == 1);
    assert (empty_target_count.load (std::memory_order_acquire) == 0);

    const auto receive_deadline = mesh::service_liveness_registry_t::clock_t::now () + 5s;
    while (
      target->transport ().mailbox ().pending_messages (mesh::service_mailbox_domain_t::application)
        == 0
      && mesh::service_liveness_registry_t::clock_t::now () < receive_deadline) {
        const auto pumped = target->transport ()
                              .pump_one (mesh::service_liveness_registry_t::clock_t::now ())
                              .result ()
                              .value ();
        assert (pumped != mesh::raw_mesh_pump_result_t::protocol_error);
        if (pumped == mesh::raw_mesh_pump_result_t::no_data)
            std::this_thread::sleep_for (1ms);
    }
    assert (
      target->transport ().mailbox ().pending_messages (mesh::service_mailbox_domain_t::application)
      == 1);

    auto claim = zlink::framework::test::claim_mailbox (
      target->transport ().mailbox (), mesh::service_mailbox_domain_t::application, 1, 4096);
    assert (claim && claim->records.size () == 1);
    const auto &received = (*claim->records.front ());
    assert (received.parts ().size () == 2);
    const auto head = protocol::message_bytes (received.parts ().front ());
    ::zlink::framework::service::v1::ServiceRecord header;
    assert (protocol::parse_service_record_head (head, header));
    assert (header.has_logical_multicast ());
    const auto &multicast = header.logical_multicast ();
    assert (multicast.has_metadata ());
    assert (multicast.channel_name () == "framework.spot");
    assert (multicast.topic () == "reward");
    assert (multicast.source_spot_id () == source_spot_id);
    assert ((received.service_metadata
             && *received.service_metadata
                  == std::map<std::string, std::string>{{"trace-key", "multicast-snapshot"}}));
    const auto payload_parts = protocol::decode_service_multipart (received.parts ()[1].copy ());
    assert (payload_parts.size () == 2);
    const auto publish_header = runtime::messaging::envelope_codec_t{}.decode_header (
      runtime::messaging::message_parts_t{std::vector (payload_parts)});
    assert (publish_header);
    assert (publish_header.value ().kind == runtime::messaging::message_kind_t::publish);
    assert (publish_header.value ().channel_name == "framework.spot");
    assert (publish_header.value ().message_name == detail::message_name<std::string> ());
    assert (publish_header.value ().topic == "reward");
    assert (publish_header.value ().metadata.empty ());
    assert (payload_parts[1].to_bytes ()
            == std::vector<std::uint8_t> ({'"', 'p', 'a', 'y', 'l', 'o', 'a', 'd', '"'}));
    assert (target->transport ().mailbox ().release (*claim));

    source->close ();
    target->close ();
}
void verify_relocated_source_reply_failure_keeps_terminal_record ()
{
    mesh::raw_mesh_node_owner_t target (mesh::raw_mesh_node_options_t{
      .descriptor = descriptor ("relocated-reply-target"),
      .runtime_failures =
        std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()});
    target.start ();
    const auto target_descriptor = target.topology ().local_descriptor ();

    stateful::stateful_object_runtime_t objects;
    objects.replace_placement_candidates (
      {{"m6b-mesh", "relocated-reply-target", {"actor"}, 100, 16, 0, 8, 0}});
    const auto actor = create_ready (objects, {stateful::object_kind_t::actor,
                                               "relocated-reply-actor",
                                               "actor",
                                               std::nullopt,
                                               {},
                                               false,
                                               false});
    stateful::raw_stateful_dispatch_t dispatch (
      objects, target,
      [] (stateful::accepted_record_authority_query_t query)
        -> zlink::framework::task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return stateful::accepted_record_authority_t{
            {"source-owner", 1, query.source_node_routing_id, query.source_node_generation}, 1};
      });
    const protocol::actor_route_fence_t actor_fence{
      "relocated-reply-actor",           actor.object_generation,
      target_descriptor.node_routing_id, target_descriptor.lifecycle_generation,
      actor.authority_owner_generation,  1};
    const protocol::wire_operation_id_t operation{79, 90};
    const auto unreachable_source = bytes ("unreachable-source");
    assert (target.mailbox ().try_enqueue (mesh::service_mailbox_record_t::from_parts (
      "actor:relocated-reply-actor", mesh::service_mailbox_domain_t::application,
      zlink::framework::test::stateful_route_frames (
        protocol::actor_message_header_t{operation, 0, 99, {}, actor_fence},
        {"ActorPacket", "application/json", bytes ("request")}),
      unreachable_source, 99, 1, std::make_pair (operation.high, operation.low))));
    assert (
      zlink::framework::test::ingest_stateful_mailbox_record (objects, target, dispatch, actor)
        .result ()
        .value ()
      == stateful::stateful_error_t::none);

    const protocol::reply_relay_t relay{operation,
                                        99,
                                        {0x101, 0x202},
                                        3,
                                        {"coordinator", 4, bytes ("coordinator-rid"), 5, "store"},
                                        1,
                                        1,
                                        wire_pb::REQUEST_TERMINAL_RESULT_OK,
                                        protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
    const protocol::application_payload_t reply{"ActorReply", "application/json", bytes ("reply")};
    target.close ();
    assert (!dispatch.complete_relocated_source_async (actor, 1, relay, reply).result ().value ());

    const auto [claim_error, delivery] = dispatch.try_claim (actor);
    assert (claim_error == stateful::stateful_error_t::none && delivery);
    stateful::with_accepted_application (delivery->turn, [] (auto, const auto &application) {
        assert (application.payload_bytes () == bytes ("request"));
    });
    assert (objects.complete_claim (actor, stateful::turn_domain_t::application)
            == stateful::stateful_error_t::none);
    target.close ();
}
void verify_raw_terminal_reply_relay ()
{
    mesh::raw_mesh_node_owner_t source (mesh::raw_mesh_node_options_t{
      .descriptor = descriptor ("relay-source"),
      .runtime_failures =
        std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()});
    mesh::raw_mesh_node_owner_t target (mesh::raw_mesh_node_options_t{
      .descriptor = descriptor ("relay-target"),
      .runtime_failures =
        std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()});
    source.start ();
    target.start ();
    const auto source_descriptor = source.topology ().local_descriptor ();
    const auto target_descriptor = target.topology ().local_descriptor ();
    const auto deadline = mesh::service_liveness_registry_t::clock_t::now () + 5s;
    assert (source.connect_peer (target.endpoint (), target_descriptor));
    while ((!ready_peer (source.topology (), target_descriptor.node_routing_id)
            || !ready_peer (target.topology (), source_descriptor.node_routing_id))
           && mesh::service_liveness_registry_t::clock_t::now () < deadline) {
        const auto now = mesh::service_liveness_registry_t::clock_t::now ();
        (void) source.observe_routes ();
        (void) target.observe_routes ();
        (void) await_task (source.pump_one (now));
        (void) await_task (target.pump_one (now));
        std::this_thread::sleep_for (1ms);
    }
    assert (source.topology ().peer (target_descriptor.node_routing_id));

    const protocol::relocation_coordinator_fence_t coordinator{
      "coordinator", 7, target_descriptor.node_routing_id, target_descriptor.lifecycle_generation,
      "store-3"};
    const protocol::reply_relay_t relay{{1, 2},
                                        3,
                                        {4, 5},
                                        6,
                                        coordinator,
                                        8,
                                        9,
                                        wire_pb::REQUEST_TERMINAL_RESULT_OK,
                                        protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
    const protocol::application_payload_t payload{"ReplyPacket", "application/json",
                                                  bytes ("relay")};
    assert (target.send_reply_relay (source_descriptor.node_routing_id, relay, payload)
              .result ()
              .value ());

    bool received = false;
    while (!received && mesh::service_liveness_registry_t::clock_t::now () < deadline) {
        const auto pumped =
          source.pump_one (mesh::service_liveness_registry_t::clock_t::now ()).result ().value ();
        assert (pumped != mesh::raw_mesh_pump_result_t::protocol_error);
        auto claim = source.mailbox ().try_claim (mesh::service_mailbox_domain_t::infrastructure,
                                                  16, 64 * 1024);
        if (!claim)
            continue;
        for (const auto &slot : claim->records) {
            const auto &record = *slot;
            if (record.service_header ().kind != protocol::service_command_t::kReplyRelay)
                continue;
            const auto &wire = record.service_control->record.reply_relay ();
            assert (protocol::read_reply_relay (wire) == relay);
            const auto &descriptor = wire.payload_descriptor ();
            assert (protocol::application_payload_t::from_service_frame (
                      descriptor.packet_name (), descriptor.content_type (),
                      record.parts ().back ().copy ())
                    == payload);
            received = true;
        }
        assert (source.mailbox ().release (*claim));
    }
    assert (received);
    source.close ();
    target.close ();
}
struct reply_locations_t
{
    runtime::in_memory_location_store_t provider;
    std::shared_ptr<runtime::provider_location_repository_t> locations =
      std::make_shared<runtime::provider_location_repository_t> (provider);
    runtime::live_location_reader_t reader{*locations};
    runtime::in_memory_relocation_store_t blobs;
    std::shared_ptr<runtime::provider_relocation_repository_t> relocations =
      std::make_shared<runtime::provider_relocation_repository_t> (blobs);

    void configure (host::public_host_runtime_t &host)
    {
        host.configure_relocation (
          std::make_shared<stateful::public_authority_store_adapter_t> (*locations),
          std::make_shared<stateful::public_relocation_store_adapter_t> (relocations));
    }

    void observe_peer (const mesh::service_node_descriptor_t &peer,
                       const location_owner_token_t &owner)
    {
        const mesh_node_descriptor_t descriptor{.mesh_name = peer.mesh_name,
                                                .rid =
                                                  zlink::routing_id_t::from (peer.node_routing_id),
                                                .lifecycle_generation = peer.lifecycle_generation,
                                                .descriptor_revision = 1,
                                                .endpoint = "tcp://127.0.0.1:1",
                                                .state = framework_runtime_state_t::serving,
                                                .security_identity = peer.security_identity,
                                                .owner_id = owner.owner_id,
                                                .lease_generation = owner.lease_generation};
        assert (
          await_task (locations->update_mesh_node (descriptor, location_write_intent_t::new_claim))
            .status
          == location_write_status_t::stored);
        (void) await_task (reader.poll_mesh_sources (peer.mesh_name));
    }

    location_owner_token_t claim (std::string owner)
    {
        return std::get<owner_lease_claimed_t> (
                 locations->claim_owner_lease (std::move (owner), 15s).result ().value ())
          .token;
    }
};

void verify_durable_reply_relay_single_winner ()
{
    mesh::raw_mesh_node_owner_t source (mesh::raw_mesh_node_options_t{
      .descriptor = descriptor ("terminal-source"),
      .runtime_failures =
        std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()});
    mesh::raw_mesh_node_owner_t target (mesh::raw_mesh_node_options_t{
      .descriptor = descriptor ("terminal-target"),
      .runtime_failures =
        std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()});
    reply_locations_t stores;
    const auto source_lease =
      std::make_shared<const location_owner_token_t> (stores.claim ("request-owner"));
    const auto target_lease = stores.claim ("terminal-target-owner");
    source.configure_request_sources (&stores.reader, [source_lease] { return source_lease; });
    stores.observe_peer (target.topology ().local_descriptor (), target_lease);
    source.start ();
    target.start ();
    const auto source_descriptor = source.topology ().local_descriptor ();
    const auto target_descriptor = target.topology ().local_descriptor ();
    auto deadline = std::chrono::steady_clock::now () + 5s;
    assert (source.connect_peer (target.endpoint (), target_descriptor));
    while ((!ready_peer (source.topology (), target_descriptor.node_routing_id)
            || !ready_peer (target.topology (), source_descriptor.node_routing_id))
           && std::chrono::steady_clock::now () < deadline) {
        const auto now = mesh::service_liveness_registry_t::clock_t::now ();
        (void) source.observe_routes ();
        (void) target.observe_routes ();
        (void) await_task (source.pump_one (now));
        (void) await_task (target.pump_one (now));
    }
    assert (source.topology ().peer (target_descriptor.node_routing_id));
    assert (target.topology ().peer (source_descriptor.node_routing_id));

    const protocol::relocation_id_t relocation{301, 302};
    const protocol::wire_operation_id_t operation{401, 402};
    const protocol::relocation_coordinator_fence_t coordinator{
      target_lease.owner_id, static_cast<std::uint64_t> (target_lease.lease_generation),
      target_descriptor.node_routing_id, target_descriptor.lifecycle_generation, "store-terminal"};
    const protocol::request_source_fence_t request_source{
      source_lease->owner_id, static_cast<std::uint64_t> (source_lease->lease_generation),
      source_descriptor.node_routing_id, source_descriptor.lifecycle_generation};
    const protocol::reply_relay_t relay{operation,
                                        501,
                                        relocation,
                                        6,
                                        coordinator,
                                        7,
                                        8,
                                        wire_pb::REQUEST_TERMINAL_RESULT_OK,
                                        protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
    const protocol::application_payload_t reply{"TerminalReply", "application/json",
                                                bytes ("completed")};

    stateful::raw_relocation_replay_coordinator_t source_coordinator (source, 1ms);
    auto coordinator_owner =
      std::make_shared<stateful::raw_relocation_replay_coordinator_t> (target, 1ms);
    auto &target_coordinator = *coordinator_owner;
    assert (!source_coordinator.next_activity ());
    assert (!target_coordinator.next_activity ());
    std::atomic_int completion_count{0};
    std::atomic_bool published{false};
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("owner"),
                                                         "player", "replay-player", 7, {});
    auto pushes = std::make_shared<std::atomic_uint> (0);
    auto preceding = std::make_shared<task_completion_source_t<void>> ();
    std::promise<void> submitting;
    auto started = submitting.get_future ();
    assert (gateway.bind_session_sink (
      actor,
      [preceding, &submitting, pushes] (std::string, stream_codec_t, const zlink::message_t &) {
          if (++*pushes == 1) {
              submitting.set_value ();
              return preceding->task ();
          }
          return task_t<void> (result_t<void>::success ());
      }));
    const auto client = zlink::routing_id_t::from ("client");
    assert (gateway.record_bound_session_route (actor, zlink::routing_id_t::from ("session-owner"),
                                                {}, client, 11, 13, 17, 19, 0, 0));
    auto session = gateway.actor_context (actor).bound_session ();
    auto first_push = session.send (std::string ("before-reply")).async ();
    assert (started.wait_for (2s) == std::future_status::ready);

    std::promise<void> admitted;
    auto notified = admitted.get_future ();
    auto binding = gateway.reserve_relocation_reply (
      "replay-player", 7, client, 19,
      [weak = std::weak_ptr (coordinator_owner), relay, request_source, &admitted] {
          if (auto coordinator = weak.lock ()) {
              coordinator->resume_terminal_relay (relay.relocation, relay.operation,
                                                  request_source);
              admitted.set_value ();
          }
      });
    assert (binding && !binding ());
    std::promise<void> writing;
    auto entered = writing.get_future ();
    std::promise<void> publish;
    auto allowed = publish.get_future ().share ();
    std::promise<void> completion;
    auto completed = completion.get_future ();
    const foundation::call_id_t slot{source_descriptor.lifecycle_generation, relay.reply_route_id};
    assert (source.operation_registry ()->register_operation (
      slot, std::chrono::steady_clock::now () + 10s,
      foundation::completion_sink_t::with_reply (
        [&] (foundation::operation_terminal_t terminal, foundation::completion_payload_t payload) {
            assert (published);
            assert (terminal == foundation::operation_terminal_t::completed);
            assert (payload.application () && *payload.application () == reply);
            ++completion_count;
            completion.set_value ();
        }),
      {}, {},
      foundation::operation_registry_t::request_identity_t{{operation.high, operation.low},
                                                           source_lease}));
    int persisted_ack_count = 0;
    protocol::reply_relay_ack_status_t persisted_status{};
    assert (target_coordinator.register_terminal_target (
      {relay, request_source, reply,
       [&] (protocol::reply_relay_ack_status_t status) {
           assert (published);
           ++persisted_ack_count;
           persisted_status = status;
           return true;
       },
       [] { return true; },
       [&] (const auto &, const auto &, auto &, bool) {
           if (!published) {
               writing.set_value ();
               allowed.wait ();
               published = true;
           }
           return stateful::raw_relocation_delivery_t::ready;
       },
       std::move (binding)}));
    assert (target_coordinator.pending_terminal_relays () == 1);
    assert (target_coordinator.next_activity ()
            == stateful::raw_relocation_replay_coordinator_t::clock_t::time_point::min ());
    assert (target_coordinator.terminal_retained_bytes () > 0);
    const protocol::reply_relay_ack_t stale_ack{
      relocation,     coordinator,
      operation,      relay.reply_route_id,
      request_source, ::zlink::framework::service::v1::REPLY_RELAY_ACK_STATUS_TERMINAL_RECEIVED};
    auto stale_ack_record = mesh::service_mailbox_record_t::from_parts (
      "target", mesh::service_mailbox_domain_t::infrastructure,
      zlink::framework::detail::backend::materialize_binding_parts (
        {protocol::encode_reply_relay_ack (stale_ack)}),
      source_descriptor.node_routing_id, std::nullopt, source_descriptor.lifecycle_generation + 1);
    assert (await_task (target_coordinator.process (stale_ack_record))
            == stateful::raw_relocation_replay_result_t::stale_fence);
    auto wrong_route_ack = stale_ack;
    ++wrong_route_ack.reply_route_id;
    auto wrong_route_ack_record = mesh::service_mailbox_record_t::from_parts (
      "target", mesh::service_mailbox_domain_t::infrastructure,
      zlink::framework::detail::backend::materialize_binding_parts (
        {protocol::encode_reply_relay_ack (wrong_route_ack)}),
      source_descriptor.node_routing_id, std::nullopt, source_descriptor.lifecycle_generation);
    assert (await_task (target_coordinator.process (wrong_route_ack_record))
            == stateful::raw_relocation_replay_result_t::stale_fence);

    const auto receive = [&] (mesh::raw_mesh_node_owner_t &node,
                              stateful::raw_relocation_replay_coordinator_t &coordinator) {
        const auto receive_deadline = std::chrono::steady_clock::now () + 2s;
        while (std::chrono::steady_clock::now () < receive_deadline) {
            const auto pumped =
              node.pump_one (mesh::service_liveness_registry_t::clock_t::now ()).result ().value ();
            assert (pumped != mesh::raw_mesh_pump_result_t::protocol_error);
            const auto result = await_task (
              zlink::framework::tests::process_one_relocation_replay (node, coordinator));
            if (result != stateful::raw_relocation_replay_result_t::no_data)
                return result;
        }
        return stateful::raw_relocation_replay_result_t::no_data;
    };

    const auto first_send_time = stateful::raw_relocation_replay_coordinator_t::clock_t::now ();
    auto submit = std::async (std::launch::async, [&] {
        return await_task (target_coordinator.retry_terminal_relays (first_send_time));
    });
    assert (entered.wait_for (2s) == std::future_status::ready);
    auto push = session.send (std::string ("after-reply")).async ();
    assert (!push.await_ready () && pushes->load () == 1);
    publish.set_value ();
    assert (submit.get () == 0);
    preceding->complete (result_t<void>::success ());
    const auto submitted = first_push.result_for (2s);
    assert (submitted && *submitted);
    assert (notified.wait_for (2s) == std::future_status::ready);
    assert (target_coordinator.due (first_send_time));
    assert (await_task (target_coordinator.retry_terminal_relays (first_send_time)) == 1);
    const auto delivered_push = push.result_for (2s);
    assert (delivered_push && *delivered_push);
    assert (pushes->load () == 2);
    assert (target_coordinator.next_activity () == first_send_time + 1ms);
    assert (receive (source, source_coordinator)
            == stateful::raw_relocation_replay_result_t::terminal_received);
    assert (completed.wait_for (2s) == std::future_status::ready);
    assert (completion_count == 1);
    assert (!source_coordinator.next_activity ());
    assert (!source.operation_pending (slot));

    bool first_ack_dropped = false;
    deadline = std::chrono::steady_clock::now () + 2s;
    while (!first_ack_dropped && std::chrono::steady_clock::now () < deadline) {
        const auto pumped =
          target.pump_one (mesh::service_liveness_registry_t::clock_t::now ()).result ().value ();
        assert (pumped != mesh::raw_mesh_pump_result_t::protocol_error);
        auto claim = target.mailbox ().try_claim (mesh::service_mailbox_domain_t::infrastructure,
                                                  16, 64 * 1024);
        if (!claim)
            continue;
        for (const auto &slot : claim->records) {
            const auto &record = *slot;
            if (record.service_header ().kind == protocol::service_command_t::kReplyRelayAck) {
                assert (
                  ::zlink::framework::test::decode_reply_relay_ack (
                    protocol::message_bytes (record.parts ().front ()))
                    .status
                  == ::zlink::framework::service::v1::REPLY_RELAY_ACK_STATUS_TERMINAL_RECEIVED);
                first_ack_dropped = true;
            }
        }
        assert (target.mailbox ().release (*claim));
    }
    assert (first_ack_dropped);
    assert (target_coordinator.pending_terminal_relays () == 1);

    auto stale_peer_relay = relay;
    ++stale_peer_relay.coordinator.lease_generation;
    assert (await_task (
      target.send_reply_relay (source_descriptor.node_routing_id, stale_peer_relay, reply)));
    assert (receive (source, source_coordinator)
            == stateful::raw_relocation_replay_result_t::stale_fence);

    assert (await_task (target_coordinator.retry_terminal_relays (first_send_time + 2ms)) == 1);
    assert (receive (source, source_coordinator)
            == stateful::raw_relocation_replay_result_t::terminal_duplicate);
    assert (completion_count == 1);
    assert (receive (target, target_coordinator)
            == stateful::raw_relocation_replay_result_t::relay_acknowledged);
    assert (persisted_ack_count == 1);
    assert (persisted_status
            == ::zlink::framework::service::v1::REPLY_RELAY_ACK_STATUS_ALREADY_TERMINAL);
    assert (target_coordinator.pending_terminal_relays () == 0);
    assert (!target_coordinator.next_activity ());
    assert (target_coordinator.terminal_retained_bytes () == 0);

    auto expiry_relay = relay;
    expiry_relay.operation = {403, 404};
    expiry_relay.reply_route_id = 502;
    int expiry_persisted = 0;
    assert (target_coordinator.register_terminal_target (
      {expiry_relay, request_source, std::nullopt,
       [] (protocol::reply_relay_ack_status_t) { return true; },
       [&] {
           ++expiry_persisted;
           return true;
       },
       [] (const auto &, const auto &, auto &, bool) {
           return stateful::raw_relocation_delivery_t::source_lease_expired;
       }}));
    auto wrong_source = request_source;
    ++wrong_source.lease_generation;
    assert (!target_coordinator.confirm_terminal_source_lease_expired (
      relocation, expiry_relay.operation, wrong_source));
    assert (target_coordinator.pending_terminal_relays () == 1);
    assert (await_task (target_coordinator.retry_terminal_relays (
              stateful::raw_relocation_replay_coordinator_t::clock_t::now ()))
            == 0);
    assert (expiry_persisted == 1);
    assert (target_coordinator.pending_terminal_relays () == 0);
    assert (target_coordinator.terminal_retained_bytes () == 0);

    assert (!source_coordinator.next_activity ());
    assert (await_task (target.send_reply_relay (source_descriptor.node_routing_id, relay, reply)));
    assert (receive (source, source_coordinator)
            == stateful::raw_relocation_replay_result_t::terminal_duplicate);

    auto failed_binding = gateway.reserve_relocation_reply ("replay-player", 7, client, 19);
    assert (failed_binding);
    assert (target_coordinator.register_terminal_target (
      {relay, request_source, reply, [] (protocol::reply_relay_ack_status_t) { return true; },
       [] { return true; },
       [] (const auto &, const auto &, auto &, bool) -> stateful::raw_relocation_delivery_t {
           throw std::runtime_error ("permanent Store failure");
       },
       std::move (failed_binding)}));
    auto following = session.send (std::string ("after-failure")).async ();
    assert (!following.await_ready ());
    auto failed_write = target_coordinator.retry_terminal_relays (first_send_time + 4ms).result ();
    assert (!failed_write);
    const auto unblocked = following.result_for (2s);
    assert (unblocked && *unblocked);
    assert (pushes->load () == 3);
    assert (target_coordinator.pending_terminal_relays () == 0);

    stateful::raw_relocation_replay_coordinator_t unbounded_target (target, 1ms);
    assert (unbounded_target.register_terminal_target (
      {relay, request_source, reply, [] (protocol::reply_relay_ack_status_t) { return true; },
       [] { return true; }}));
    auto non_ok = relay;
    non_ok.terminal_result = wire_pb::REQUEST_TERMINAL_RESULT_TIMED_OUT;
    non_ok.failure_code = protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED;
    assert (!target_coordinator.register_terminal_target (
      {non_ok, request_source, reply, [] (protocol::reply_relay_ack_status_t) { return true; },
       [] { return true; }}));
    // A and B are different bindings on the same due scan. Command 46
    // retires A while B runs first in the second case.
    const auto other_actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("owner"),
                                                               "player", "other-player", 8, {});
    const auto other_client = zlink::routing_id_t::from ("other-client");
    assert (gateway.record_bound_session_route (other_actor,
                                                zlink::routing_id_t::from ("session-owner"), {},
                                                other_client, 11, 13, 17, 23, 0, 0));
    for (const bool acknowledged : {false, true}) {
        stateful::raw_relocation_replay_coordinator_t batch (target, 1ms);
        auto a = relay;
        auto b = relay;
        a.operation.low = acknowledged ? 412 : 410;
        b.operation.low = 411;
        std::promise<void> ready_a;
        std::promise<void> ready_b;
        auto a_admitted = ready_a.get_future ();
        auto b_admitted = ready_b.get_future ();
        auto turn_a = gateway.reserve_relocation_reply ("replay-player", 7, client, 19,
                                                        [&] { ready_a.set_value (); });
        auto turn_b = gateway.reserve_relocation_reply ("other-player", 8, other_client, 23,
                                                        [&] { ready_b.set_value (); });
        assert (turn_a && turn_b);
        assert (a_admitted.wait_for (2s) == std::future_status::ready);
        assert (b_admitted.wait_for (2s) == std::future_status::ready);
        std::promise<void> entered_b;
        auto preparing_b = entered_b.get_future ();
        std::promise<void> submit_b;
        auto permitted = submit_b.get_future ().share ();
        std::atomic_uint prepared_a{0};
        assert (batch.register_terminal_target (
          {a, request_source, reply, [] (protocol::reply_relay_ack_status_t) { return true; },
           [] { return true; },
           [&] (const auto &, const auto &, auto &, bool holds_binding_turn) {
               assert (holds_binding_turn);
               ++prepared_a;
               return acknowledged ? stateful::raw_relocation_delivery_t::ready
                                   : stateful::raw_relocation_delivery_t::already_confirmed;
           },
           std::move (turn_a)}));
        assert (batch.register_terminal_target (
          {b, request_source, reply, [] (protocol::reply_relay_ack_status_t) { return true; },
           [] { return true; },
           [&] (const auto &, const auto &, auto &, bool holds_binding_turn) {
               assert (holds_binding_turn);
               entered_b.set_value ();
               permitted.wait ();
               return stateful::raw_relocation_delivery_t::ready;
           },
           std::move (turn_b)}));
        auto behind_a = session.send (std::string ("push-after-A")).async ();
        assert (!behind_a.await_ready ());
        auto sending = std::async (std::launch::async, [&] {
            return await_task (batch.retry_terminal_relays (first_send_time));
        });
        assert (preparing_b.wait_for (2s) == std::future_status::ready);
        if (acknowledged) {
            auto ack = stale_ack;
            ack.operation = a.operation;
            auto record = mesh::service_mailbox_record_t::from_parts (
              "target", mesh::service_mailbox_domain_t::infrastructure,
              zlink::framework::detail::backend::materialize_binding_parts (
                {protocol::encode_reply_relay_ack (ack)}),
              source_descriptor.node_routing_id, std::nullopt,
              source_descriptor.lifecycle_generation);
            assert (await_task (batch.process (record))
                    == stateful::raw_relocation_replay_result_t::relay_acknowledged);
        }
        assert (batch.pending_terminal_relays () == 1);
        const auto submitted_a = behind_a.result_for (2s);
        submit_b.set_value ();
        const auto sent = sending.get ();
        assert (submitted_a && *submitted_a);
        assert (sent == 1 && prepared_a.load () == (acknowledged ? 0u : 1u));
    }
    source.close ();
    target.close ();
}

void verify_aggregate_saved_request_terminal_identity ()
{
    reply_locations_t stores;
    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("aggregate-terminal-target"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    target->objects ().configure_relocation_state (
      [] (const auto &, const auto &, std::stop_token)
        -> zlink::framework::task_t<zlink::framework::runtime::stateful::frozen_object_state_t> {
          co_return stateful::frozen_object_state_t{};
      },
      [] (const auto &, const auto &, std::stop_token) -> zlink::framework::task_t<bool> {
          co_return true;
      });
    target->configure_stateful_dispatch (
      [] (stateful::accepted_record_authority_query_t)
        -> zlink::framework::task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return std::nullopt;
      });
    stores.configure (*target);
    const auto owner = stores.claim ("source-owner");
    const auto writer = stores.claim ("target-owner");
    const auto source_generation = static_cast<std::uint64_t> (owner.lease_generation);
    const protocol::relocation_coordinator_fence_t coordinator{
      owner.owner_id, source_generation, {'s'}, 1, "v1"};
    const protocol::request_source_fence_t source{owner.owner_id, source_generation, {'s'}, 1};
    const auto &store = stores.locations;
    const zlink::framework::mesh_node_descriptor_t source_node{
      .mesh_name = "mesh",
      .rid = zlink::routing_id_t::from (source.node_routing_id),
      .lifecycle_generation = source.node_generation,
      .descriptor_revision = 1,
      .endpoint = "tcp://127.0.0.1:1",
      .state = zlink::framework::framework_runtime_state_t::serving,
      .security_identity = "test",
      .owner_id = owner.owner_id,
      .lease_generation = owner.lease_generation};
    assert (
      store->update_mesh_node (source_node, zlink::framework::location_write_intent_t::new_claim)
        .result ()
        .value ()
        .status
      == zlink::framework::location_write_status_t::stored);
    target->configure_user_spot_operations (
      store,
      [] (const auto &, const auto &, const auto &, const auto &)
        -> zlink::framework::task_t<
          zlink::framework::runtime::host::user_spot_materialize_result_t> {
          co_return host::user_spot_materialize_result_t{};
      });
    protocol::relocation_prepare_t prepare;
    prepare.relocation = {0x1786, 3};
    prepare.target_attempt_generation = 1;
    prepare.coordinator = coordinator;
    prepare.target.target_owner_id = writer.owner_id;
    prepare.target.target_owner_lease_generation = writer.lease_generation;
    std::vector<stateful::frozen_object_state_t> frozen;
    std::vector<stateful::object_ref_t> targets;
    std::vector<protocol::frozen_record_t> requests;
    for (std::uint64_t index = 0; index != 2; ++index) {
        const stateful::object_ref_t owner{stateful::object_kind_t::actor,
                                           "aggregate-" + std::to_string (index),
                                           1,
                                           1,
                                           "mesh",
                                           "source"};
        auto relocated = owner;
        relocated.node_id = "aggregate-terminal-target";
        ++relocated.authority_owner_generation;
        targets.push_back (relocated);
        protocol::frozen_application_record_t request;
        request.kind = protocol::frozen_record_kind_t::actor_request;
        request.source_kind = protocol::frozen_source_kind_t::node;
        request.source = source;
        // Exercise both halves of the existing terminal sequence mapping.
        request.operation = index == 0 ? protocol::wire_operation_id_t{0x1786, 0}
                                       : protocol::wire_operation_id_t{0x1786, 0x1771};
        request.operation_kind = ::zlink::framework::service::v1::MESH_OPERATION_KIND_ACTOR_REQUEST;
        request.reply_route_id = index + 77;
        request.body = protocol::frozen_actor_application_body_t{
          {owner.key, 1, {'s'}, 1, 1, 1}, {"Request", "application/json", {0x41}}};
        requests.push_back (protocol::summarize_frozen_application_record (request));
        frozen.push_back (
          {owner,
           "actor",
           {},
           {{index + 1, {}, 0, {}, protocol::freeze_saved_record (requests.back ())}},
           {}});
    }
    const stateful::object_ref_t spot{
      stateful::object_kind_t::user_spot, "aggregate-spot", 1, 1, "mesh", "source"};
    auto target_spot = spot;
    target_spot.node_id = "aggregate-terminal-target";
    ++target_spot.authority_owner_generation;
    frozen.push_back ({spot, "spot", {}, {}, {}});
    targets.push_back (target_spot);
    const stateful::relocation_restore_identity_t identity{"aggregate-terminal"};
    assert (host::public_host_runtime_test_access_t::restore_saved (
      *target, prepare, frozen, targets, identity, stores.provider));
    const protocol::application_payload_t reply{"Reply", "application/json", {0x42}};
    const auto local = target->transport ().topology ().local_descriptor ();
    const protocol::relocation_coordinator_fence_t reply_peer{
      writer.owner_id, static_cast<std::uint64_t> (writer.lease_generation), local.node_routing_id,
      local.lifecycle_generation, coordinator.expected_authority_store_version};
    for (std::size_t index = 0; index != requests.size (); ++index) {
        assert (target->objects ().commit_relocation_restore (targets[index], identity)
                == stateful::stateful_error_t::none);
        assert (
          host::public_host_runtime_test_access_t::complete_saved (*target, targets[index], reply));
        const auto &request = requests[index];
        const auto sequence = index == 0 ? 0x1786u : 0x1771u;
        const protocol::reply_relay_t expected{request.operation,
                                               *request.reply_route_id,
                                               prepare.relocation,
                                               1,
                                               reply_peer,
                                               index + 1,
                                               sequence,
                                               wire_pb::REQUEST_TERMINAL_RESULT_OK,
                                               protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
        const bool same_terminal = target->relocation_wire ().register_terminal_target (
          {expected, source, reply, [] (protocol::reply_relay_ack_status_t) { return true; },
           [] { return true; }});
        std::cerr << "aggregate-terminal participant=" << index + 1
                  << " expected-sequence=" << sequence << " matches=" << same_terminal << '\n';
        assert (same_terminal);
    }
    assert (target->relocation_wire ().pending_terminal_relays () == 2);
}

void verify_restored_request_completes_local_native_alias ()
{
    using namespace zlink::framework;
    reply_locations_t stores;
    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("alias-source-target"),
        .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    mesh::raw_mesh_node_owner_t coordinator_node (mesh::raw_mesh_node_options_t{
      .descriptor = descriptor ("alias-coordinator"),
      .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()});
    stores.configure (*target);
    auto lease =
      std::make_shared<const location_owner_token_t> (stores.claim ("alias-source-owner"));
    const auto writer = *lease;
    target->transport ().configure_request_sources (nullptr, [lease] { return lease; });
    target->objects ().configure_relocation_state (
      [] (const auto &, const auto &, std::stop_token) -> task_t<stateful::frozen_object_state_t> {
          co_return stateful::frozen_object_state_t{};
      },
      [] (const auto &, const auto &, std::stop_token) -> zlink::framework::task_t<bool> {
          co_return true;
      });
    target->configure_stateful_dispatch (
      [] (stateful::accepted_record_authority_query_t)
        -> task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return std::nullopt;
      });
    target->start ();
    coordinator_node.start ();
    const auto local = target->transport ().topology ().local_descriptor ();
    const auto remote = coordinator_node.topology ().local_descriptor ();
    assert (target->transport ().connect_peer (coordinator_node.endpoint (), remote));
    const auto admission_deadline = std::chrono::steady_clock::now () + 5s;
    while ((!ready_peer (target->transport ().topology (), remote.node_routing_id)
            || !ready_peer (coordinator_node.topology (), local.node_routing_id))
           && std::chrono::steady_clock::now () < admission_deadline) {
        (void) target->transport ().observe_routes ();
        (void) coordinator_node.observe_routes ();
        (void) await_task (target->transport ().pump_one (std::chrono::steady_clock::now ()));
        (void) await_task (coordinator_node.pump_one (std::chrono::steady_clock::now ()));
    }
    assert (ready_peer (target->transport ().topology (), remote.node_routing_id));
    const protocol::wire_operation_id_t original{0x2507, 0x77};
    constexpr std::uint64_t reply_route = 0x1786;
    const protocol::request_source_fence_t source{
      lease->owner_id, static_cast<std::uint64_t> (lease->lease_generation), local.node_routing_id,
      local.lifecycle_generation};
    const protocol::relocation_coordinator_fence_t coordinator{
      "alias-coordinator-owner", 2, remote.node_routing_id, remote.lifecycle_generation, "v1"};
    const stateful::object_ref_t owner{
      stateful::object_kind_t::actor, "alias-actor", 1, 1, local.mesh_name, "previous-owner"};
    auto restored = owner;
    restored.node_id = "alias-source-target";
    ++restored.authority_owner_generation;
    const protocol::actor_route_fence_t old_route{
      owner.key, 1, remote.node_routing_id, remote.lifecycle_generation, 1, 1};
    std::atomic<int> completions{0};
    std::vector<std::uint8_t> completed_payload;
    assert (await_task (target->transport ().request_to_actor (
      remote.node_routing_id, std::nullopt, old_route,
      protocol::application_payload_t::from_parts ({zlink::message_t::from ("request")}), 10s,
      foundation::completion_sink_t::with_reply (
        [&] (foundation::operation_terminal_t terminal, foundation::completion_payload_t payload) {
            assert (terminal == foundation::operation_terminal_t::completed);
            assert (payload.application ());
            const auto parts = protocol::decode_application_parts (*payload.application ());
            assert (parts.size () == 1);
            completed_payload = parts.front ().to_bytes ();
            ++completions;
        }),
      original, std::nullopt, reply_route)));
    assert (!target->transport ().operation_pending ({original.high, original.low}));
    assert (target->transport ().operation_pending ({local.lifecycle_generation, reply_route}));
    assert (target->transport ().relocated_request_source (original, reply_route) == source);
    auto wrong_operation = original;
    ++wrong_operation.low;
    assert (!target->transport ().relocated_request_source (wrong_operation, reply_route));
    assert (!target->transport ().relocated_request_source (original, reply_route + 1));

    protocol::actor_message_header_t header;
    header.target = old_route;
    header.operation = original;
    header.correlation = reply_route;
    auto accepted = stateful::accepted_actor_record (
      header, source,
      protocol::application_payload_t::from_parts ({zlink::message_t::from ("request")}), true);
    const auto request = protocol::summarize_frozen_application_record (accepted);
    protocol::relocation_prepare_t prepare;
    prepare.relocation = {0x2507, 0x88};
    prepare.target_attempt_generation = 1;
    prepare.coordinator = coordinator;
    prepare.target.target_owner_id = writer.owner_id;
    prepare.target.target_owner_lease_generation = writer.lease_generation;
    const stateful::relocation_restore_identity_t identity{"alias-relocation"};
    const auto dispatch = [] (const auto &, const auto &, auto, auto) {};
    const auto reply =
      protocol::application_payload_t::from_parts ({zlink::message_t::from ("reply")});
    const protocol::relocation_coordinator_fence_t reply_peer{
      writer.owner_id, static_cast<std::uint64_t> (writer.lease_generation), local.node_routing_id,
      local.lifecycle_generation, coordinator.expected_authority_store_version};
    protocol::reply_relay_t incorrect{wrong_operation,
                                      reply_route,
                                      prepare.relocation,
                                      1,
                                      reply_peer,
                                      1,
                                      original.low,
                                      wire_pb::REQUEST_TERMINAL_RESULT_OK,
                                      protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
    assert (
      await_task (target->transport ().send_reply_relay (local.node_routing_id, incorrect, reply)));
    (void) target->dispatch_ready (dispatch);
    assert (completions == 0);
    incorrect.operation = original;
    ++incorrect.reply_route_id;
    assert (
      await_task (target->transport ().send_reply_relay (local.node_routing_id, incorrect, reply)));
    (void) target->dispatch_ready (dispatch);
    assert (completions == 0);
    assert (target->transport ().operation_pending ({local.lifecycle_generation, reply_route}));
    assert (host::public_host_runtime_test_access_t::restore_saved (
      *target, prepare,
      {{owner, "actor", {}, {{1, {}, 0, {}, protocol::freeze_saved_record (request)}}, {}}},
      {restored}, identity, stores.provider));
    assert (target->objects ().commit_relocation_restore (restored, identity)
            == stateful::stateful_error_t::none);
    const bool handler_completed =
      host::public_host_runtime_test_access_t::complete_saved (*target, restored, reply);
    assert (handler_completed);
    assert (target->relocation_wire ().pending_terminal_relays () == 1);
    std::cerr << "restored-alias source=alias-source-target target=alias-source-target"
              << " coordinator=alias-coordinator original=" << original.high << '/' << original.low
              << " native=" << local.lifecycle_generation << '/' << reply_route
              << " alias=registered handler-completed=" << handler_completed << '\n';
    const auto deadline = std::chrono::steady_clock::now () + 1s;
    while ((completions != 1 || target->relocation_wire ().pending_terminal_relays () != 0)
           && std::chrono::steady_clock::now () < deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) await_task (coordinator_node.pump_one (std::chrono::steady_clock::now ()));
    }
    std::cerr << "restored-alias completions=" << completions << " pending-terminal-relays="
              << target->relocation_wire ().pending_terminal_relays () << '\n';
    assert (completions == 1);
    assert (completed_payload == bytes ("reply"));
    assert (target->relocation_wire ().pending_terminal_relays () == 0);
    assert (!target->transport ().operation_pending ({local.lifecycle_generation, reply_route}));
    target->close ();
    coordinator_node.close ();
}
void verify_public_host_dispatches_durable_reply_relay ()
{
    auto source = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("host-terminal-source"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("host-terminal-target"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    reply_locations_t stores;
    const auto source_lease =
      std::make_shared<const location_owner_token_t> (stores.claim ("host-source-owner"));
    const auto target_lease = stores.claim ("host-terminal-target-owner");
    source->transport ().configure_request_sources (&stores.reader,
                                                    [source_lease] { return source_lease; });
    stores.observe_peer (target->transport ().topology ().local_descriptor (), target_lease);
    source->start ();
    target->start ();
    const auto source_status = source->status ();
    const auto target_status = target->status ();
    assert (source->connect_peer (target->transport ().endpoint (), target_status.routing_id ()));

    const protocol::relocation_id_t relocation{601, 602};
    const protocol::wire_operation_id_t operation{603, 604};
    const protocol::relocation_coordinator_fence_t coordinator{
      target_lease.owner_id, static_cast<std::uint64_t> (target_lease.lease_generation),
      target_status.routing_id ().to_bytes (), target_status.lifecycle_generation (), "host-store"};
    const protocol::request_source_fence_t request_source{
      source_lease->owner_id, static_cast<std::uint64_t> (source_lease->lease_generation),
      source_status.routing_id ().to_bytes (), source_status.lifecycle_generation ()};
    const protocol::reply_relay_t relay{operation,
                                        605,
                                        relocation,
                                        13,
                                        coordinator,
                                        14,
                                        15,
                                        wire_pb::REQUEST_TERMINAL_RESULT_OK,
                                        protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
    std::atomic_int completions{0};
    std::atomic_int acknowledgements{0};
    const protocol::application_payload_t reply{"Reply", "application/json", bytes ("result")};
    const foundation::call_id_t slot{source_status.lifecycle_generation (), relay.reply_route_id};
    assert (source->transport ().operation_registry ()->register_operation (
      slot, std::chrono::steady_clock::now () + 10s,
      foundation::completion_sink_t::with_reply (
        [&] (foundation::operation_terminal_t terminal, foundation::completion_payload_t payload) {
            assert (terminal == foundation::operation_terminal_t::completed);
            assert (payload.application () && *payload.application () == reply);
            ++completions;
        }),
      {}, {},
      foundation::operation_registry_t::request_identity_t{{operation.high, operation.low},
                                                           source_lease}));
    assert (target->relocation_wire ().register_terminal_target (
      {relay, request_source, reply,
       [&] (protocol::reply_relay_ack_status_t) {
           ++acknowledgements;
           return true;
       },
       [] { return true; }}));
    const auto dispatch = [] (const host::ready_record_t &, const host::receive_record_t &,
                              std::vector<zlink::message_t>, auto) {};
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while ((completions != 1 || acknowledgements != 1)
           && std::chrono::steady_clock::now () < deadline) {
        (void) target->dispatch_ready (dispatch);
        (void) source->dispatch_ready (dispatch);
        (void) target->dispatch_ready (dispatch);
    }
    assert (completions == 1);
    assert (acknowledgements == 1);
    assert (target->relocation_wire ().pending_terminal_relays () == 0);

    assert (!source->transport ().operation_pending (slot));

    auto expiry_relay = relay;
    expiry_relay.operation = {609, 610};
    expiry_relay.reply_route_id = 611;
    int lease_expiry_persisted = 0;
    assert (target->relocation_wire ().register_terminal_target (
      {expiry_relay, request_source, std::nullopt,
       [] (protocol::reply_relay_ack_status_t) { return true; },
       [&] {
           ++lease_expiry_persisted;
           return true;
       }}));
    assert (target->relocation_wire ().confirm_terminal_source_lease_expired (
      relocation, expiry_relay.operation, request_source));
    assert (lease_expiry_persisted == 1);
    assert (target->relocation_wire ().pending_terminal_relays () == 0);

    source->close ();
    target->close ();
}

static void verify_unsent_reply_releases_expired_writer ()
{
    class writer_probe_t final : public location_store_t
    {
      public:
        runtime::in_memory_location_store_t store;
        std::string fail_once;

        task_t<store_read_result_t> read (store_key_t key) override
        {
            if (!fail_once.empty () && key.value == fail_once) {
                fail_once.clear ();
                return task_t<store_read_result_t> (result_t<store_read_result_t>::failure (
                  framework_error_kind_t::unavailable, "writer lease read failed"));
            }
            return store.read (std::move (key));
        }
        task_t<store_write_result_t> write (store_write_request_t request) override
        {
            return store.write (std::move (request));
        }
        task_t<store_scan_result_t> scan (store_scan_request_t request) override
        {
            return store.scan (std::move (request));
        }
    } provider;
    auto locations = std::make_shared<runtime::provider_location_repository_t> (provider);
    runtime::in_memory_relocation_store_t blobs;
    auto relocations = std::make_shared<runtime::provider_relocation_repository_t> (blobs);
    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("writer-lease-retry-target"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    target->configure_relocation (
      std::make_shared<stateful::public_authority_store_adapter_t> (*locations),
      std::make_shared<stateful::public_relocation_store_adapter_t> (relocations));
    const auto claim = [&] (std::string id) {
        return std::get<owner_lease_claimed_t> (
                 locations->claim_owner_lease (std::move (id), 15s).result ().value ())
          .token;
    };
    const auto source_owner = claim ("reply-requester");
    const auto target_owner = claim ("reply-writer");
    target->start ();
    const auto target_status = target->status ();
    const auto offline = zlink::routing_id_t::from ("unreachable-source");
    const protocol::request_source_fence_t source{
      source_owner.owner_id, static_cast<std::uint64_t> (source_owner.lease_generation),
      offline.to_bytes (), 1};
    const protocol::relocation_coordinator_fence_t coordinator{
      target_owner.owner_id, static_cast<std::uint64_t> (target_owner.lease_generation),
      target_status.routing_id ().to_bytes (), target_status.lifecycle_generation (),
      "writer-lease-retry-store"};
    protocol::reply_relay_t relay{{701, 702},
                                  703,
                                  {704, 705},
                                  1,
                                  coordinator,
                                  706,
                                  707,
                                  wire_pb::REQUEST_TERMINAL_RESULT_OK,
                                  protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
    relocation_completion::row_t identity{
      "00000000-0000-02c0-0000-0000000002c1",
      runtime::actor_authority_key ("replay-player").value,
      {source.owner_id, static_cast<std::uint64_t> (source.lease_generation), offline.to_hex (), 1},
      "00000000000002bd00000000000002be",
      703,
      target_owner};
    auto accepted = relocation_completion::accepted (identity);
    assert (std::holds_alternative<store_write_applied_t> (
      provider.write ({{}, {accepted}}).result ().value ()));
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("owner"),
                                                         "player", "replay-player", 7, {});
    auto pushes = std::make_shared<std::atomic_uint> (0);
    assert (gateway.bind_session_sink (
      actor, [pushes] (std::string, stream_codec_t, const zlink::message_t &) {
          ++*pushes;
          return task_t<void> (result_t<void>::success ());
      }));
    const auto client = zlink::routing_id_t::from ("client");
    assert (gateway.record_bound_session_route (actor, zlink::routing_id_t::from ("session-owner"),
                                                {}, client, 11, 13, 17, 19, 0, 0));
    auto session = gateway.actor_context (actor).bound_session ();
    auto turn = gateway.reserve_relocation_reply ("replay-player", 7, client, 19);
    assert (turn);
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    while (!turn () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    assert (turn ());
    assert (host::public_host_runtime_test_access_t::register_relocation_completion (
      *target, identity, source, relay,
      protocol::application_payload_t{"Reply", "application/json", bytes ("saved-result")},
      std::move (turn)));
    auto &wire = target->relocation_wire ();
    const auto first = stateful::raw_relocation_replay_coordinator_t::clock_t::now ();
    assert (wire.retry_terminal_relays (first).result ().value () == 0u);
    const auto stored = provider.read (relocation_completion::key (identity)).result ().value ();
    const auto &data = std::get<store_found_t> (stored).value.bytes;
    const auto row = nlohmann::json::parse (
      std::string_view{reinterpret_cast<const char *> (data.data ()), data.size ()});
    assert (row.at ("state") == "pending");
    auto push = session.send (std::string ("after-saved-reply")).async ();
    assert (!push.await_ready () && pushes->load () == 0);
    locations->release_owner_lease (target_owner).result ().value ();
    provider.fail_once = std::string ("owner-lease") + '\0' + target_owner.owner_id;
    assert (wire.retry_terminal_relays (first + 2s).result ().value () == 0u);
    assert (wire.pending_terminal_relays () == 1 && !push.await_ready () && pushes->load () == 0);
    assert (provider.fail_once.empty ());
    assert (wire.retry_terminal_relays (first + 4s).result ().value () == 0u);
    assert (wire.pending_terminal_relays () == 0);
    const auto result = push.result_for (2s);
    assert (result && *result && pushes->load () == 1);
    target->close ();
}

void verify_reply_relay_rechecks_source_lease_on_retry ()
{
    verify_unsent_reply_releases_expired_writer ();
    reply_locations_t stores;
    auto source_host = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("source-lease-retry-source"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    auto target = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("source-lease-retry-target"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    stores.configure (*target);
    const auto source_owner = stores.claim ("source-lease-retry-source-owner");
    const auto target_owner = stores.claim ("source-lease-retry-target-owner");
    const auto source_lease = std::make_shared<const location_owner_token_t> (source_owner);
    source_host->transport ().configure_request_sources (&stores.reader,
                                                         [source_lease] { return source_lease; });
    stores.observe_peer (target->transport ().topology ().local_descriptor (), target_owner);
    stores.observe_peer (source_host->transport ().topology ().local_descriptor (), source_owner);
    source_host->start ();
    target->start ();
    const auto source_status = source_host->status ();
    const auto target_status = target->status ();
    assert (
      source_host->connect_peer (target->transport ().endpoint (), target_status.routing_id ()));
    const auto noop_dispatch = [] (const host::ready_record_t &, const host::receive_record_t &,
                                   std::vector<zlink::message_t>, auto) {};
    const auto connect_deadline = mesh::service_liveness_registry_t::clock_t::now () + 5s;
    while (
      (!ready_peer (source_host->transport ().topology (), target_status.routing_id ().to_bytes ())
       || !ready_peer (target->transport ().topology (), source_status.routing_id ().to_bytes ()))
      && mesh::service_liveness_registry_t::clock_t::now () < connect_deadline) {
        (void) source_host->dispatch_ready (noop_dispatch);
        (void) target->dispatch_ready (noop_dispatch);
    }
    assert (
      ready_peer (source_host->transport ().topology (), target_status.routing_id ().to_bytes ()));
    assert (ready_peer (target->transport ().topology (), source_status.routing_id ().to_bytes ()));
    const protocol::request_source_fence_t source{
      source_owner.owner_id, static_cast<std::uint64_t> (source_owner.lease_generation),
      source_status.routing_id ().to_bytes (), source_status.lifecycle_generation ()};
    const protocol::relocation_coordinator_fence_t coordinator{
      target_owner.owner_id, static_cast<std::uint64_t> (target_owner.lease_generation),
      target_status.routing_id ().to_bytes (), target_status.lifecycle_generation (),
      "source-lease-retry-store"};
    protocol::reply_relay_t relay{{701, 702},
                                  703,
                                  {704, 705},
                                  1,
                                  coordinator,
                                  706,
                                  707,
                                  wire_pb::REQUEST_TERMINAL_RESULT_OK,
                                  protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
    relocation_completion::row_t identity{
      "00000000-0000-02c0-0000-0000000002c1",
      runtime::actor_authority_key ("source-lease-retry-actor").value,
      {source.owner_id, static_cast<std::uint64_t> (source.lease_generation),
       source_status.routing_id ().to_hex (), source_status.lifecycle_generation ()},
      "00000000000002bd00000000000002be",
      703,
      target_owner};
    auto accepted = relocation_completion::accepted (identity);
    assert (std::holds_alternative<store_write_applied_t> (
      stores.provider.write ({{}, {accepted}}).result ().value ()));
    assert (host::public_host_runtime_test_access_t::register_relocation_completion (
      *target, identity, source, relay,
      protocol::application_payload_t{"Reply", "application/json", bytes ("saved-result")}));

    using replay_clock = stateful::raw_relocation_replay_coordinator_t::clock_t;
    const auto first = replay_clock::now ();
    assert (target->relocation_wire ().retry_terminal_relays (first).result ().value () == 1u);
    stores.locations->release_owner_lease (source_owner).result ().value ();
    assert (target->relocation_wire ().retry_terminal_relays (first + 2s).result ().value () == 0u);
    const auto saved =
      stores.provider.read (relocation_completion::key (identity)).result ().value ();
    assert (std::holds_alternative<store_found_t> (saved));
    const auto &saved_bytes = std::get<store_found_t> (saved).value.bytes;
    const auto value = nlohmann::json::parse (
      std::string_view{reinterpret_cast<const char *> (saved_bytes.data ()), saved_bytes.size ()});
    assert (value.at ("state") == "sourceLeaseExpired");
    assert (target->relocation_wire ().pending_terminal_relays () == 0u);
    target->close ();
    source_host->close ();
}
}
