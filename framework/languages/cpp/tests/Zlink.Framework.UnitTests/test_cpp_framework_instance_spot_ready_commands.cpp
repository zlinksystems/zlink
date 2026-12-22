/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/protocol/record_envelope.hpp"
#include "../support/instance_spot_host_relocation_fixture.hpp"
#include "../support/scope_exit.hpp"
#include "../support/telemetry_observation.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/relocation_authority_payload.hpp"
#include "runtime/locations/relocation_completion_store.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/protocol/instance_spot_service_record.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>

namespace framework_instance_spot_host_relocation_fixture
{
namespace fw = zlink::framework;
namespace stateful = fw::runtime::stateful;
namespace wire = fw::runtime::protocol;
namespace messaging = fw::runtime::messaging;
using namespace framework_instance_spot_host_relocation_fixture;
using namespace std::chrono_literals;

// RouteClient assigns an operation per submission. Exercise an exact wire retry through
// a public binding peer so both submissions can carry the same operation identity.
class ready_request_peer_t
{
  public:
    void start (fw::location_repository_t &store)
    {
        _socket.set_routing_id (_rid);
        _socket.options ().linger (0ms);
        _socket.bind ("tcp://127.0.0.1:*");
        const auto lease = store.claim_owner_lease (_rid.to_string (), 15s).result ().value ();
        const auto &owner = std::get<fw::owner_lease_claimed_t> (lease).token;
        const auto nodes = store.list_mesh_nodes (mesh_name).result ().value ();
        const auto endpoint = _socket.options ().last_endpoint ();
        fw::runtime::mesh::service_node_descriptor_t hello{
          .mesh_name = mesh_name,
          .node_routing_id = _rid.to_bytes (),
          .lifecycle_generation = 1,
          .descriptor_revision = 1,
          .advertised_endpoint = endpoint,
          .state = fw::runtime::mesh::service_node_state_t::serving,
          .object_role = fw::runtime::mesh::service_object_role_t::client};
        const fw::mesh_node_descriptor_t location{.mesh_name = mesh_name,
                                                  .rid = _rid,
                                                  .lifecycle_generation =
                                                    hello.lifecycle_generation,
                                                  .descriptor_revision = hello.descriptor_revision,
                                                  .endpoint = endpoint,
                                                  .object_role = fw::object_role_t::client,
                                                  .state = fw::framework_runtime_state_t::serving,
                                                  .security_identity = hello.security_identity,
                                                  .owner_id = owner.owner_id,
                                                  .lease_generation = owner.lease_generation};
        ASSERT_EQ (store.update_mesh_node (location, fw::location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status,
                   fw::location_write_status_t::stored);

        zlink::poller_t poller;
        poller.add (_socket, zlink::poll_event_flag_t::pollroute, 1);
        ASSERT_EQ (nodes.items.size (), 2u);
        for (const auto &node : nodes.items) {
            _socket.options ().connect_routing_id (node.rid);
            _socket.connect (node.endpoint);
            ASSERT_TRUE (observe ([&] {
                zlink::poll_event_t event;
                (void) poller.wait (&event, 1, 0ms);
                return std::ranges::any_of (_socket.routes_snapshot (), [&] (const auto &route) {
                    return route.routing_id == node.rid && route.route_generation != 0;
                });
            }));
            auto frame = zlink::message_t::from (wire::encode_control_record (
              wire::encode_route_mesh_admission (wire::service_command_t::kAdmit, hello)));
            _socket.send (node.rid).message (frame).submit ();
        }
    }

    std::vector<zlink::message_t> request (const fw::authority_snapshot_t &authority)
    {
        const auto &placement = authority.allocation.target;
        const auto peer = zlink::routing_id_t::from (std::string (placement.node_rid.value ()));
        const wire::instance_spot_activation_header_t header{
          .target = {.target_node_routing_id = peer.to_bytes (),
                     .target_node_generation = placement.node_lifecycle_generation,
                     .spot_id = spot_id,
                     .object_generation = authority.object_generation,
                     .authority_owner_generation = authority.authority_owner_generation,
                     .owner_id = authority.owner.owner_id,
                     .owner_lease_generation =
                       static_cast<std::uint64_t> (authority.owner.lease_generation),
                     .store_version = authority.store_version,
                     .instance_intent = true},
          .source_node_generation = 1,
          .source_node_routing_id = _rid.to_bytes (),
          .request = true,
          .operation = {17, 29},
          .reply_route_id = reply_route};
        auto application =
          messaging::encode_instance_spot_application ({.kind = messaging::message_kind_t::request,
                                                        .message_name = request_t::packet_name,
                                                        .content_type = "application/json"},
                                                       zlink::message_t::from (R"({"value":0})"));
        auto body = wire::encode_service_payload_frame (application);
        auto encoded = zlink::message_t::from (wire::encode_instance_spot_service_record (
          header, {}, application.packet_name (), application.content_type (), body.size ()));
        return _socket.request (peer)
          .message (
            wire::encode_record (wire::record_kind_t::service, encoded.bytes (), body.bytes ()))
          .timeout (wait_budget)
          .submit ();
    }

    static constexpr std::uint64_t reply_route = 31;

  private:
    zlink::context_t _context;
    zlink::router_socket_t _socket{_context};
    zlink::routing_id_t _rid = zlink::routing_id_t::from ("instance-retry-peer");
};

void InstanceSpotHostRelocation::check_ready_command_during_restore (bool commit,
                                                                     bool relay_send,
                                                                     bool reject_request)
{
    auto restore_started = std::make_shared<fw::task_completion_source_t<void>> ();
    auto restore_result = std::make_shared<fw::task_completion_source_t<void>> ();
    restoring = [restore_started, restore_result] () -> fw::task_t<void> {
        restore_started->complete (fw::result_t<void>::success ());
        co_await restore_result->task ();
    };
    locations->pause_target_commit = true;
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());
    fw::test::scope_exit_t release ([&] {
        restore_result->complete (fw::result_t<void>::success ());
        locations->release_target_commit.complete (fw::result_t<void>::success ());
    });

    auto services = target.app.advanced ().services ().build_provider ();
    auto client = target.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    const auto send = [&] (int value, bool tagged = false) {
        auto call = client.send_to_spot (spot_id, event_t{value});
        if (tagged)
            call.metadata ("relay", "send");
        return call.instance_spot (stable_type).async ().result ();
    };
    const auto read = [&] (bool tagged = false) {
        auto call = client.request_to_spot (spot_id, request_t{});
        if (tagged)
            call.metadata ("relay", "request");
        return call.instance_spot (stable_type).timeout (wait_budget).async<reply_t> ();
    };
    const auto first = send (1);
    ASSERT_TRUE (first) << (first.error () ? first.error ()->what () : "");
    const auto seed = read ().result ();
    ASSERT_TRUE (seed) << (seed.error () ? seed.error ()->what () : "");
    ASSERT_EQ (seed.value ().value, 1);
    const auto source_sends = source_spot->sends.load ();
    const auto source_requests = source_spot->requests.load ();
    std::optional<ready_request_peer_t> wire_retry;
    if (commit && reject_request) {
        wire_retry.emplace ();
        ASSERT_NO_FATAL_FAILURE (
          wire_retry->start (services.get_required<fw::location_repository_t> ()));
    }

    const auto runtime =
      fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    auto native = runtime->native_node ();
    const auto owner = native->objects ().find (stateful::object_kind_t::instance_spot, spot_id);
    ASSERT_TRUE (owner);
    auto relocation = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = commit ? wait_budget : 2s});
    ASSERT_TRUE (observe ([&] { return restore_started->task ().await_ready (); }));
    const auto sealed = std::get<fw::authority_snapshot_t> (read_authority ());
    ASSERT_TRUE (send (2));
    ASSERT_TRUE (observe ([&] {
        return native->objects ().pending (*owner, stateful::turn_domain_t::application) == 1;
    }))
      << "Ready send did not enter the source ingress hold";
    auto reply = read ();
    ASSERT_TRUE (observe ([&] {
        return native->objects ().pending (*owner, stateful::turn_domain_t::application) == 2;
    }))
      << "Ready request did not enter the source ingress hold";
    EXPECT_FALSE (reply.await_ready ());

    restore_result->complete (fw::result_t<void>::success ());
    // The CAS includes the pre-boundary request's reply row. Pause it after
    // the target has verified cutover, with the source still owning the Spot.
    ASSERT_TRUE (observe ([&] { return locations->target_commit_waiting.task ().await_ready (); }));
    ASSERT_EQ (restores.load (), 1u);
    const auto target_runtime =
      fw::detail::spot_node_runtime_t::from (target.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (target_runtime);
    const auto target_native = target_runtime->native_node ();
    ASSERT_TRUE (target_native);
    const auto recovering_spot = target_native->objects ().find (
      stateful::object_kind_t::instance_spot, spot_id, stateful::object_state_t::recovering);
    ASSERT_TRUE (recovering_spot);
    const auto target_pending = [&] {
        return target_native->objects ().pending (*recovering_spot,
                                                  stateful::turn_domain_t::application);
    };
    ASSERT_EQ (target_pending (), 2u);
    ASSERT_TRUE (target_spot);
    EXPECT_EQ (target_spot->sends.load (), 0u);
    EXPECT_EQ (target_spot->requests.load (), 0u);

    // The cutover has submitted both traces before entering the CAS.
    ASSERT_NO_THROW (
      fw::test::acknowledge_delivery (std::chrono::steady_clock::now () + wait_budget));
    ASSERT_EQ (target_admitted_sends.load (), 1u);
    ASSERT_EQ (target_admitted_requests.load (), 1u);

    if (relay_send)
        ASSERT_TRUE (send (3, true));
    auto rejected_reply = reject_request ? std::optional{read (true)} : std::nullopt;
    if (relay_send) {
        ASSERT_TRUE (observe ([&] { return target_pending () == 3u; }))
          << "The target attempt must accept the Ready send before owner CAS";
    }
    if (rejected_reply) {
        const auto rejected = rejected_reply->result_for (wait_budget);
        ASSERT_TRUE (rejected && !*rejected && rejected->error ()
                     && rejected->error ()->kind () == fw::framework_error_kind_t::unavailable);
    }
    if (wire_retry) {
        const auto original = wire_retry->request (sealed);
        ASSERT_EQ (original.size (), 1u);
        const auto terminal = wire::decode_route_mesh_reply (
          wire::service_command_t::kInstanceSpot, ready_request_peer_t::reply_route,
          wire::record_octets (wire::decode_record (original, wire::record_kind_t::service).head),
          {});
        EXPECT_EQ (terminal.correlation, ready_request_peer_t::reply_route);
        EXPECT_EQ (
          messaging::request_failure_mapper_t{}
            .reply_header_exception (terminal.terminal_result, terminal.failure_code, "wire retry")
            .kind (),
          fw::framework_error_kind_t::unavailable);
    }
    EXPECT_EQ (native->objects ().pending (*owner, stateful::turn_domain_t::application),
               relay_send ? 3u : 2u)
      << "The source must retain the Ready send until authority settles";
    EXPECT_EQ (target_pending (), relay_send ? 3u : 2u);
    EXPECT_FALSE (reply.await_ready ());
    EXPECT_EQ (target_spot->sends.load (), 0u);
    EXPECT_EQ (target_spot->requests.load (), 0u);

    // The late send enqueue and rejection can precede their trace submissions.
    ASSERT_TRUE (observe ([&] {
        return (!relay_send || target_admitted_sends.load () >= 2u)
               && (!reject_request || unavailable_replies.load () >= 1u);
    }))
      << "Missing Ready send admission or request rejection telemetry";
    ASSERT_NO_THROW (
      fw::test::acknowledge_delivery (std::chrono::steady_clock::now () + wait_budget));
    EXPECT_EQ (target_admitted_sends.load (), relay_send ? 2u : 1u);
    EXPECT_EQ (target_admitted_requests.load (), 1u);
    if (commit)
        locations->release_target_commit.complete (fw::result_t<void>::success ());
    const auto moved = relocation.result_for (wait_budget);
    ASSERT_TRUE (moved && *moved);
    ASSERT_EQ (moved->value ().outcome,
               commit ? fw::relocation_outcome_t::relocated : fw::relocation_outcome_t::blocked);
    if (!commit)
        locations->release_target_commit.complete (fw::result_t<void>::success ());
    const auto received = reply.result ();
    ASSERT_TRUE (received) << (received.error () ? received.error ()->what () : "");
    EXPECT_EQ (received.value ().value, 12);
    const auto &reply_owner = commit ? target_spot : source_spot;
    if (relay_send)
        EXPECT_TRUE (observe ([&] { return reply_owner->tagged_sends.load () == 1u; }));
    EXPECT_EQ (source_spot->sends.load (), source_sends + (commit ? 0u : (relay_send ? 2u : 1u)));
    EXPECT_EQ (source_spot->requests.load (), source_requests + (commit ? 0u : 1u));
    EXPECT_EQ (target_spot->sends.load (), commit ? (relay_send ? 2u : 1u) : 0u);
    EXPECT_EQ (target_spot->requests.load (), commit ? 1u : 0u);
    EXPECT_EQ (reply_owner->tagged_sends.load (), relay_send ? 1u : 0u);
    EXPECT_EQ (source_spot->tagged_requests.load (), 0u);
    EXPECT_EQ (target_spot->tagged_requests.load (), 0u);
    EXPECT_EQ (unavailable_replies.load (), reject_request ? 1u : 0u);
    const auto current = std::get<fw::authority_snapshot_t> (read_authority ());
    EXPECT_EQ (current.allocation.target.node_rid.value (), commit ? target_rid : source_rid);
    if (commit && reject_request) {
        const auto retry = read (true).result ();
        ASSERT_TRUE (retry) << (retry.error () ? retry.error ()->what () : "");
        EXPECT_EQ (retry.value ().value, relay_send ? 123 : 12);
        EXPECT_EQ (target_spot->tagged_requests.load (), 1u);
        ASSERT_TRUE (wire_retry);
        const auto replay = wire_retry->request (current);
        ASSERT_EQ (replay.size (), 1u);
        const auto envelope = wire::decode_record (replay, wire::record_kind_t::service);
        const auto terminal = wire::decode_route_mesh_reply (
          wire::service_command_t::kInstanceSpot, ready_request_peer_t::reply_route,
          wire::record_octets (envelope.head), envelope.payload.size ());
        EXPECT_EQ (terminal.correlation, ready_request_peer_t::reply_route);
        EXPECT_EQ (terminal.terminal_result,
                   ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_OK);
        EXPECT_EQ (target_spot->requests.load (), 3u);
    }
    if (!commit) {
        EXPECT_TRUE (current.same_incarnation (sealed));
        EXPECT_NE (current.store_version, sealed.store_version);
        const auto applied = locations->target_commit_applied.task ().result_for (wait_budget);
        ASSERT_TRUE (applied && *applied);
        EXPECT_FALSE (applied->value ());
        const auto after = read ().result ();
        ASSERT_TRUE (after);
        EXPECT_EQ (after.value ().value, 123);
    }
}

TEST_F (InstanceSpotHostRelocation, RelaysReadySendAfterSourceSeal)
{
    check_ready_command_during_restore (true, true, false);
}

TEST_F (InstanceSpotHostRelocation, RejectsReadyRequestAfterSourceSeal)
{
    check_ready_command_during_restore (true, false, true);
}

TEST_F (InstanceSpotHostRelocation, ResumesReadyCommandsAfterSourcePreserve)
{
    check_ready_command_during_restore (false, true, true);
}

}
