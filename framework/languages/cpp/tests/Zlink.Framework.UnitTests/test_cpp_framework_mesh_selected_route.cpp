/* SPDX-License-Identifier: Elastic-2.0 */

// RouteMesh admission follows the Core selected route (#1087 FW01):
// Core ROUTER §10.1 owns which pipe carries a RID; the framework observes the
// selected-route snapshot and admits only that route
// (server 05-transport-liveness §5). A replaced route loses its admission and
// the new route admits through a new handshake, even when Core keeps the old
// pipe as a standby and never reports it disconnected.

#include "runtime/protocol/service_record_codec.hpp"
#include "mailbox_claim_fixture.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"

#include <gtest/gtest.h>
#include <zlink.hpp>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace wire_pb = ::zlink::framework::service::v1;

namespace
{

using namespace std::chrono_literals;
namespace mesh = zlink::framework::runtime::mesh;
namespace protocol = zlink::framework::runtime::protocol;
namespace backend = zlink::framework::detail::backend;

std::vector<std::uint8_t> bytes (const std::string &value)
{
    return {value.begin (), value.end ()};
}

mesh::raw_mesh_node_options_t options (const std::string &rid, std::uint64_t lifecycle_generation)
{
    mesh::raw_mesh_node_options_t result;
    result.runtime_failures =
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
    result.descriptor = mesh::service_node_descriptor_t{"selected-route-mesh",
                                                        bytes (rid),
                                                        1,
                                                        1,
                                                        "tcp://127.0.0.1:0",
                                                        {{"alpha", 100}},
                                                        mesh::service_node_state_t::preparing};
    result.descriptor.lifecycle_generation = lifecycle_generation;
    return result;
}

// One host ingress pass observes the Core selected routes and pumps one record.
void progress (mesh::raw_mesh_node_owner_t &owner)
{
    const auto now = mesh::service_liveness_registry_t::clock_t::now ();
    (void) owner.observe_routes ();
    (void) std::move (owner.pump_one (now)).result ();
}

bool pump_until (const std::vector<mesh::raw_mesh_node_owner_t *> &owners,
                 const std::function<bool ()> &condition,
                 std::chrono::milliseconds timeout = 3s)
{
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    bool satisfied = condition ();
    while (!satisfied && std::chrono::steady_clock::now () < deadline) {
        for (auto *owner : owners)
            progress (*owner);
        satisfied = condition ();
    }
    return satisfied;
}

std::uint64_t admitted_generation (mesh::raw_mesh_node_owner_t &owner,
                                   const std::vector<std::uint8_t> &peer)
{
    const auto admitted = owner.topology ().peer (peer);
    return admitted ? admitted->descriptor.lifecycle_generation : 0;
}

TEST (CppFrameworkMeshSelectedRoute, AdmissionFollowsCoreSelectedRouteAcrossHandoverAndPromotion)
{
    const auto target_rid = bytes ("selected-route-target");
    mesh::raw_mesh_node_owner_t source (options ("selected-route-source", 101));
    auto first =
      std::make_unique<mesh::raw_mesh_node_owner_t> (options ("selected-route-target", 201));
    auto second =
      std::make_unique<mesh::raw_mesh_node_owner_t> (options ("selected-route-target", 202));
    source.start ();
    first->start ();
    second->start ();

    // Endpoint-only manual intent: the admitted identity is whatever process
    // answers the handshake on the Core selected route.
    ASSERT_TRUE (source.connect_peer (first->endpoint ()));
    ASSERT_TRUE (pump_until ({&source, first.get (), second.get ()},
                             [&] { return admitted_generation (source, target_rid) == 201; }));

    // Same RID, new process: Core hands the selected route to the new pipe
    // and keeps the first pipe as a standby without a disconnect.
    ASSERT_TRUE (source.connect_peer (second->endpoint ()));
    EXPECT_TRUE (pump_until ({&source, first.get (), second.get ()},
                             [&] { return admitted_generation (source, target_rid) == 202; }))
      << "admitted lifecycle generation stayed " << admitted_generation (source, target_rid);

    // The selected pipe ends; Core promotes the standby to a new route
    // generation. The first process answers the new handshake on it.
    second->close ();
    EXPECT_TRUE (pump_until ({&source, first.get ()},
                             [&] { return admitted_generation (source, target_rid) == 201; }))
      << "admitted lifecycle generation is " << admitted_generation (source, target_rid);

    source.close ();
    first->close ();
}

TEST (CppFrameworkMeshSelectedRoute, PeerIntentLifetime)
{
    for (bool remove_selected : {false, true}) {
        for (bool by_rid : {false, true}) {
            SCOPED_TRACE (testing::Message () << remove_selected << "/" << by_rid);
            mesh::raw_mesh_node_owner_t left (options ("left", 101));
            mesh::raw_mesh_node_owner_t right (options ("right", 201));
            left.start ();
            right.start ();
            const auto l = bytes ("left");
            const auto r = bytes ("right");
            auto ready = [&] {
                const auto a = left.topology ().peer (r);
                const auto b = right.topology ().peer (l);
                return a && a->ready && b && b->ready;
            };
            auto connect = [by_rid] (auto &node, auto &other, const auto &rid) {
                std::optional<zlink::routing_id_t> expected;
                if (by_rid)
                    expected = zlink::routing_id_t::from (rid);
                node.connect_peer_intent (other.endpoint (), expected, 0, "default", false);
            };
            connect (right, left, l);
            ASSERT_TRUE (pump_until ({&left, &right}, ready));
            const auto first = left.topology ().peer (r)->connection_id;
            connect (left, right, r);
            ASSERT_TRUE (pump_until ({&left, &right}, [&] {
                return ready () && left.topology ().peer (r)->connection_id != first;
            }));
            const auto selected = left.topology ().peer (r)->connection_id;
            const auto opposite = right.topology ().peer (l)->connection_id;
            auto &node = remove_selected ? left : right;
            auto &other = remove_selected ? right : left;
            if (by_rid)
                node.disconnect_peer_intent (zlink::routing_id_t::from (remove_selected ? r : l),
                                             other.endpoint (), false);
            else
                node.disconnect_peer_intent (other.endpoint ());
            if (remove_selected) {
                // MeshNode §7.1: run the first HELLO retry on the promoted routes
                // without changing the real-time deadline or the other handshake tests.
                bool ticked = false;
                auto promoted = [&] {
                    const auto a = left.peer_route (r).first;
                    const auto b = right.peer_route (l).first;
                    return a && b && !backend::is_route_connection (selected, a)
                           && !backend::is_route_connection (opposite, b);
                };
                ASSERT_TRUE (pump_until ({&left, &right}, [&] {
                    if (!ticked && promoted ()) {
                        using liveness = mesh::service_liveness_registry_t;
                        const auto now =
                          liveness::clock_t::now () + liveness::default_probe_interval;
                        (void) left.tick_liveness (now).result ().value ();
                        (void) right.tick_liveness (now).result ().value ();
                        ticked = true;
                    }
                    return ready () && left.topology ().peer (r)->connection_id != selected
                           && right.topology ().peer (l)->connection_id != opposite;
                }));
            } else {
                ASSERT_TRUE (ready ());
                progress (left);
                progress (right);
                ASSERT_TRUE (ready ());
                EXPECT_EQ (selected, left.topology ().peer (r)->connection_id);
                EXPECT_EQ (opposite, right.topology ().peer (l)->connection_id);
            }
            left.close ();
            right.close ();
        }
    }
}

TEST (CppFrameworkMeshSelectedRoute, EntryJoinRejectsRetiredLifecycleBeforeSubmission)
{
    mesh::raw_mesh_node_owner_t source (options ("entry-source", 101));
    mesh::raw_mesh_node_owner_t first (options ("entry-target", 201));
    source.start ();
    first.start ();
    const auto retired = first.topology ().local_descriptor ();
    first.close ();
    mesh::raw_mesh_node_owner_t replacement (options ("entry-target", 202));
    replacement.start ();
    source.expect_peer (replacement.topology ().local_descriptor ());
    const auto local = source.topology ().local_descriptor ();
    protocol::actor_join_request_t request{
      19,
      {"existing-actor", 3, local.node_routing_id, local.lifecycle_generation, 1, 1},
      true,
      {"entry-target", 201, retired.node_routing_id, 201, 201, 1}};
    auto pending = source.request_actor_join (retired.node_routing_id, request, {}, 100ms);
    ASSERT_TRUE (pump_until ({&source, &replacement}, [&] { return pending.await_ready (); }));
    const auto result = pending.result ();
    ASSERT_TRUE (result);
    EXPECT_EQ (result.value ().failure, mesh::actor_join_wire_failure_t::unavailable);
    EXPECT_EQ (
      replacement.mailbox ().pending_messages (mesh::service_mailbox_domain_t::infrastructure), 0u);
    source.close ();
    replacement.close ();
}

// Submit §5: the first request precedes service admission; no warm-up is sent.
class CppFrameworkRequestAdmission : public testing::TestWithParam<std::tuple<bool, bool>>
{
};

TEST_P (CppFrameworkRequestAdmission, FirstRequestWaitsForAdmissionAndSendsOnce)
{
    mesh::raw_mesh_node_owner_t source (options ("first-source", 101));
    mesh::raw_mesh_node_owner_t target (options ("first-target", 201));
    source.start ();
    target.start ();
    const auto descriptor = target.topology ().local_descriptor ();
    ASSERT_TRUE (source.connect_peer (target.endpoint (), descriptor));
    using terminal_t = zlink::framework::runtime::foundation::operation_terminal_t;
    auto completion = std::make_shared<zlink::framework::task_completion_source_t<terminal_t>> ();
    auto terminal = completion->task ();
    const auto payload =
      protocol::application_payload_t{"admission.probe", "application/json", {123, 125}};
    const auto [delayed, instance] = GetParam ();
    const auto domain = instance ? mesh::service_mailbox_domain_t::infrastructure
                                 : mesh::service_mailbox_domain_t::application;
    auto completed = zlink::framework::runtime::foundation::completion_sink_t::with_reply (
      [completion] (terminal_t result,
                    zlink::framework::runtime::foundation::completion_payload_t) {
          completion->complete (zlink::framework::result_t<terminal_t>::success (result));
      });
    auto submitted = [&] {
        if (!instance)
            return source.request_to_node (descriptor.node_routing_id, payload, 3s,
                                           std::move (completed));
        const auto local = source.topology ().local_descriptor ();
        const auto expires = static_cast<std::uint64_t> (
          std::chrono::duration_cast<std::chrono::milliseconds> (
            (std::chrono::system_clock::now () + 3s).time_since_epoch ())
            .count ());
        protocol::instance_spot_activation_header_t activation{
          {descriptor.node_routing_id, descriptor.lifecycle_generation, "instance-1", "admission",
           "room", "descriptor-1", expires},
          local.lifecycle_generation,
          local.node_routing_id,
          std::string ("source-spot"),
          true,
          {local.lifecycle_generation, 91},
          0,
          false};
        return source.request_instance_spot_activation (descriptor.node_routing_id,
                                                        std::move (activation), std::nullopt,
                                                        payload, 3s, std::move (completed));
    }();
    // The original Node request returns false synchronously at this assertion.
    ASSERT_FALSE (submitted.await_ready ());
    if (delayed) {
        // Only the source progresses: the healthy target has not serviced HELLO.
        for (int turn = 0; turn != 8; ++turn)
            progress (source);
        EXPECT_FALSE (submitted.await_ready ());
        EXPECT_FALSE (terminal.await_ready ());
    }
    ASSERT_TRUE (pump_until ({&source, &target}, [&] { return submitted.await_ready (); }));
    EXPECT_TRUE (submitted.result ().value ());
    ASSERT_TRUE (pump_until ({&source, &target},
                             [&] { return target.mailbox ().pending_messages (domain) != 0; }));
    EXPECT_EQ (1u, target.mailbox ().pending_messages (domain));
    EXPECT_FALSE (terminal.await_ready ());
    auto claim = zlink::framework::test::claim_mailbox (target.mailbox (), domain, 1, 65536);
    ASSERT_TRUE (claim);
    auto request =
      std::optional<mesh::service_mailbox_record_t> (std::move ((*claim.records.front ())));
    ASSERT_TRUE (request);
    EXPECT_TRUE (instance ? target.reply_instance_spot_activation (
                              *request, wire_pb::REQUEST_TERMINAL_RESULT_OK,
                              wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED, payload)
                          : target.reply (*request, payload));
    (void) target.mailbox ().release (*claim);
    ASSERT_TRUE (pump_until ({&source, &target}, [&] { return terminal.await_ready (); }));
    EXPECT_EQ (zlink::framework::runtime::foundation::operation_terminal_t::completed,
               terminal.result ().value ());
    for (int turn = 0; turn != 8; ++turn) {
        progress (source);
        progress (target);
    }
    EXPECT_EQ (0u, target.mailbox ().pending_messages (domain));
    source.close ();
    target.close ();
}

INSTANTIATE_TEST_SUITE_P (ImmediateAndDelayedService,
                          CppFrameworkRequestAdmission,
                          testing::Combine (testing::Bool (), testing::Bool ()));

TEST (CppFrameworkMeshSelectedRoute, FailedEndpointCompletesBeforeRequestDeadline)
{
    mesh::raw_mesh_node_owner_t source (options ("failed-source", 101));
    // Releasing the actual listener leaves a valid descriptor and a refused endpoint.
    auto target = std::make_unique<mesh::raw_mesh_node_owner_t> (options ("failed-target", 201));
    source.start ();
    target->start ();
    const auto descriptor = target->topology ().local_descriptor ();
    const auto endpoint = target->endpoint ();
    target->close ();
    target.reset ();
    ASSERT_TRUE (source.connect_peer (endpoint, descriptor));
    using terminal_t = zlink::framework::runtime::foundation::operation_terminal_t;
    auto completion = std::make_shared<zlink::framework::task_completion_source_t<terminal_t>> ();
    auto terminal = completion->task ();
    const auto started = std::chrono::steady_clock::now ();
    auto submitted = source.request_to_node (
      descriptor.node_routing_id,
      protocol::application_payload_t{"admission.probe", "application/json", {123, 125}}, 30s,
      [completion] (auto result, auto) {
          completion->complete (zlink::framework::result_t<terminal_t>::success (result));
      });
    ASSERT_TRUE (pump_until ({&source}, [&] { return terminal.await_ready (); }));
    EXPECT_EQ (zlink::framework::runtime::foundation::operation_terminal_t::route_unavailable,
               terminal.result ().value ());
    EXPECT_TRUE (submitted.await_ready ());
    EXPECT_LT (std::chrono::steady_clock::now () - started, 30s);
    const auto result = submitted.result ();
    EXPECT_FALSE (result);
    EXPECT_EQ (zlink::framework::framework_error_kind_t::unavailable, result.error_kind ());
    source.close ();
}

TEST (CppFrameworkMeshSelectedRoute, ReplacedIntentFailsWaitingRequestBeforeHealthyAdmission)
{
    mesh::raw_mesh_node_owner_t source (options ("replace-source", 101));
    mesh::raw_mesh_node_owner_t target (options ("replace-target", 201));
    source.start ();
    target.start ();
    const auto descriptor = target.topology ().local_descriptor ();
    ASSERT_TRUE (source.connect_peer (target.endpoint (), descriptor));
    // The single observer publishes the original Core row before the wait starts.
    (void) source.observe_routes ();
    using terminal_t = zlink::framework::runtime::foundation::operation_terminal_t;
    auto completion = std::make_shared<zlink::framework::task_completion_source_t<terminal_t>> ();
    auto terminal = completion->task ();
    const auto payload =
      protocol::application_payload_t{"admission.probe", "application/json", {123, 125}};
    auto submitted = source.request_to_node (
      descriptor.node_routing_id, payload, 30s, [completion] (auto result, auto) {
          completion->complete (zlink::framework::result_t<terminal_t>::success (result));
      });
    ASSERT_FALSE (submitted.await_ready ());
    source.disconnect_peer (descriptor.node_routing_id, target.endpoint ());
    ASSERT_TRUE (source.connect_peer (target.endpoint (), descriptor));
    std::size_t received = 0;
    ASSERT_TRUE (pump_until ({&source, &target}, [&] {
        if (auto claim = zlink::framework::test::claim_mailbox (
              target.mailbox (), mesh::service_mailbox_domain_t::application, 1, 65536)) {
            if (auto request = std::optional<mesh::service_mailbox_record_t> (
                  std::move ((*claim.records.front ())))) {
                ++received;
                (void) target.reply (*request, payload);
            }
            (void) target.mailbox ().release (*claim);
        }
        return terminal.await_ready ();
    }));
    EXPECT_EQ (zlink::framework::runtime::foundation::operation_terminal_t::route_unavailable,
               terminal.result ().value ());
    EXPECT_EQ (0u, received);
    source.close ();
    target.close ();
}

TEST (CppFrameworkMeshSelectedRoute, RequestResultsFollowRouteObservation)
{
    mesh::raw_mesh_node_owner_t source (options ("results-source", 101));
    mesh::raw_mesh_node_owner_t target (options ("results-target", 201));
    source.start ();
    target.start ();
    const auto descriptor = target.topology ().local_descriptor ();
    const auto &rid = descriptor.node_routing_id;
    ASSERT_TRUE (source.connect_peer (target.endpoint (), descriptor));
    ASSERT_TRUE (pump_until ({&source, &target}, [&] { return source.peer_route (rid).second; }));
    source.disconnect_peer_intent (target.endpoint ());
    // Poll without taking the snapshot. The first request still sees the last observation.
    const auto deadline = std::chrono::steady_clock::now () + 3s;
    for (;;) {
        auto ready = source.wait_for_activity (100ms);
        ASSERT_TRUE (ready);
        if (static_cast<short> (*ready) & static_cast<short> (zlink::poll_event_flag_t::pollroute))
            break;
        ASSERT_LT (std::chrono::steady_clock::now (), deadline);
    }
    ASSERT_TRUE (source.peer_route (rid).second);
    using terminal_t = zlink::framework::runtime::foundation::operation_terminal_t;
    auto request = [&] (auto timeout, auto completion) {
        return source.request_to_node (
          rid, protocol::application_payload_t{"admission.probe", "application/json", {123, 125}},
          timeout, [completion] (auto result, auto) {
              completion->complete (zlink::framework::result_t<terminal_t>::success (result));
          });
    };
    using result_source_t = zlink::framework::task_completion_source_t<terminal_t>;
    auto first = std::make_shared<result_source_t> ();
    auto rejected = first->task ();
    auto submitted = request (3s, first);
    ASSERT_TRUE (pump_until ({&source}, [&] { return rejected.await_ready (); }));
    EXPECT_EQ (terminal_t::transport_failed, rejected.result ().value ());
    ASSERT_TRUE (submitted.await_ready ());
    EXPECT_EQ (zlink::framework::framework_error_kind_t::unavailable,
               submitted.result ().error_kind ());
    ASSERT_TRUE (pump_until ({&source}, [&] { return !source.peer_route (rid).first; }));
    auto second = std::make_shared<result_source_t> ();
    auto expired = second->task ();
    auto waiting = request (250ms, second);
    EXPECT_FALSE (waiting.await_ready ());
    ASSERT_TRUE (pump_until ({&source}, [&] { return expired.await_ready (); }));
    EXPECT_EQ (terminal_t::timed_out, expired.result ().value ());
    EXPECT_EQ (zlink::framework::framework_error_kind_t::deadline_exceeded,
               waiting.result ().error_kind ());
    source.close ();
    target.close ();
}

TEST (CppFrameworkMeshSelectedRoute, AdmissionDeadlineExpiresWithoutBindingSubmission)
{
    mesh::raw_mesh_node_owner_t source (options ("deadline-source", 101));
    mesh::raw_mesh_node_owner_t target (options ("deadline-target", 201));
    source.start ();
    target.start ();
    const auto descriptor = target.topology ().local_descriptor ();
    ASSERT_TRUE (source.connect_peer (target.endpoint (), descriptor));
    using terminal_t = zlink::framework::runtime::foundation::operation_terminal_t;
    auto completion = std::make_shared<zlink::framework::task_completion_source_t<terminal_t>> ();
    auto terminal = completion->task ();
    const auto started = std::chrono::steady_clock::now ();
    auto submitted = source.request_to_node (
      descriptor.node_routing_id,
      protocol::application_payload_t{"admission.probe", "application/json", {123, 125}}, 30ms,
      [completion] (auto result, auto) {
          completion->complete (zlink::framework::result_t<terminal_t>::success (result));
      });
    ASSERT_FALSE (submitted.await_ready ());
    ASSERT_TRUE (pump_until ({&source}, [&] { return terminal.await_ready (); }));
    EXPECT_EQ (zlink::framework::runtime::foundation::operation_terminal_t::timed_out,
               terminal.result ().value ());
    EXPECT_GE (std::chrono::steady_clock::now () - started, 30ms);
    ASSERT_TRUE (submitted.await_ready ());
    const auto result = submitted.result ();
    EXPECT_FALSE (result);
    EXPECT_EQ (zlink::framework::framework_error_kind_t::deadline_exceeded, result.error_kind ());
    EXPECT_EQ (0u,
               target.mailbox ().pending_messages (mesh::service_mailbox_domain_t::application));
    source.close ();
    target.close ();
}

TEST (CppFrameworkMeshSelectedRoute, ShutdownCompletesUnsubmittedAdmission)
{
    mesh::raw_mesh_node_owner_t source (options ("shutdown-source", 101));
    mesh::raw_mesh_node_owner_t target (options ("shutdown-target", 201));
    source.start ();
    target.start ();
    const auto descriptor = target.topology ().local_descriptor ();
    ASSERT_TRUE (source.connect_peer (target.endpoint (), descriptor));
    using terminal_t = zlink::framework::runtime::foundation::operation_terminal_t;
    auto completion = std::make_shared<zlink::framework::task_completion_source_t<terminal_t>> ();
    auto terminal = completion->task ();
    auto submitted = source.request_to_node (
      descriptor.node_routing_id,
      protocol::application_payload_t{"admission.probe", "application/json", {123, 125}}, 30s,
      [completion] (auto result, auto) {
          completion->complete (zlink::framework::result_t<terminal_t>::success (result));
      });
    ASSERT_FALSE (submitted.await_ready ());
    source.close ();
    ASSERT_TRUE (terminal.await_ready ());
    EXPECT_EQ (zlink::framework::runtime::foundation::operation_terminal_t::shutdown,
               terminal.result ().value ());
    ASSERT_TRUE (submitted.await_ready ());
    const auto result = submitted.result ();
    EXPECT_FALSE (result);
    EXPECT_EQ (zlink::framework::framework_error_kind_t::shutting_down, result.error_kind ());
    EXPECT_EQ (0u,
               target.mailbox ().pending_messages (mesh::service_mailbox_domain_t::application));
    target.close ();
}

TEST (CppFrameworkDecodeFailure, RepliesOnlyWithCompleteCorrelationAndRequestToken)
{
    mesh::raw_mesh_node_owner_t target (options ("decode-target", 301));
    target.start ();
    zlink::router_socket_t remote (target.context ());
    remote.set_routing_id (zlink::routing_id_t::from ("decode-source"));
    remote.options ().linger (0ms);
    remote.bind ("tcp://127.0.0.1:0");
    backend::raw_route_port_t port (remote);
    ASSERT_TRUE (target.connect_peer (remote.options ().last_endpoint ()));
    std::optional<backend::raw_received_t> hello;
    ASSERT_TRUE (pump_until ({&target}, [&] {
        if (!hello)
            hello = port.try_receive ();
        return hello.has_value ();
    }));
    auto peer = options ("decode-source", 401).descriptor;
    peer.advertised_endpoint = remote.options ().last_endpoint ();
    ASSERT_TRUE (port
                   .send (bytes ("decode-target"),
                          {protocol::encode_control_record (protocol::encode_route_mesh_admission (
                            protocol::service_command_t::kAdmit, peer))})
                   .result ()
                   .value ());
    ASSERT_TRUE (pump_until ({&target}, [&] {
        const auto admitted = target.topology ().peer (peer.node_routing_id);
        return admitted && admitted->ready;
    }));
    namespace pb = zlink::framework::service::v1;
    constexpr std::uint64_t largest_correlation = INT64_MAX;
    for (const auto command :
         {protocol::service_command_t::kNodeRequest, protocol::service_command_t::kChannelRequest,
          protocol::service_command_t::kSpotRequest, protocol::service_command_t::kActorRequest,
          protocol::service_command_t::kActorJoin}) {
        pb::ServiceRecord record;
        switch (command) {
            case protocol::service_command_t::kNodeRequest:
                record.mutable_node_request ()->set_correlation (largest_correlation);
                break;
            case protocol::service_command_t::kChannelRequest:
                record.mutable_channel_request ()->set_correlation (largest_correlation);
                break;
            case protocol::service_command_t::kSpotRequest:
                record.mutable_spot_request ()->set_correlation (largest_correlation);
                break;
            case protocol::service_command_t::kActorRequest:
                record.mutable_actor_request ()->set_correlation (largest_correlation);
                break;
            case protocol::service_command_t::kActorJoin:
                record.mutable_actor_join ()->set_correlation (largest_correlation);
                break;
            default:
                FAIL () << "unexpected test command";
        }
        const auto encoded = record.SerializeAsString ();
        std::vector<std::uint8_t> head (encoded.begin (), encoded.end ());
        auto request =
          port.request (bytes ("decode-target"), {protocol::encode_control_record (head)}, 2s);
        bool rejected = false;
        ASSERT_TRUE (pump_until ({}, [&] {
            (void) target.observe_routes ();
            rejected =
              std::move (target.pump_one (std::chrono::steady_clock::now ())).result ().value ()
                == mesh::raw_mesh_pump_result_t::protocol_error
              || rejected;
            (void) port.poll (0ms);
            return request.await_ready ();
        }));
        ASSERT_TRUE (rejected);
        const auto &completion = request.result ().value ();
        ASSERT_EQ (zlink::request_result_t::ok, completion.terminal);
        ASSERT_EQ (1u, completion.parts.size ());
        const auto reply_head = protocol::record_octets (
          protocol::decode_record (completion.parts, protocol::record_kind_t::service).head);
        const auto reply =
          protocol::decode_route_mesh_reply (command, largest_correlation, reply_head, {});
        EXPECT_EQ (largest_correlation, reply.correlation);
        EXPECT_EQ (wire_pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR, reply.terminal_result);
        EXPECT_EQ (wire_pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR, reply.failure_code);
        EXPECT_EQ (
          0u, target.mailbox ().pending_messages (mesh::service_mailbox_domain_t::application));

        head.pop_back ();
        auto truncated =
          port.request (bytes ("decode-target"), {protocol::encode_control_record (head)}, 20ms);
        rejected = false;
        ASSERT_TRUE (pump_until ({}, [&] {
            (void) target.observe_routes ();
            rejected =
              std::move (target.pump_one (std::chrono::steady_clock::now ())).result ().value ()
                == mesh::raw_mesh_pump_result_t::protocol_error
              || rejected;
            (void) port.poll (0ms);
            return rejected && truncated.await_ready ();
        }));
        EXPECT_TRUE (rejected);
        ASSERT_TRUE (truncated.result ());
        EXPECT_EQ (zlink::request_result_t::timed_out, truncated.result ().value ().terminal);
    }
    pb::ServiceRecord record;
    record.mutable_node_request ()->set_correlation (UINT64_MAX);
    const auto out_of_range = record.SerializeAsString ();
    auto unusable = port.request (
      bytes ("decode-target"),
      {protocol::encode_control_record ({out_of_range.begin (), out_of_range.end ()})}, 20ms);
    bool unusable_rejected = false;
    ASSERT_TRUE (pump_until ({}, [&] {
        (void) target.observe_routes ();
        unusable_rejected = target.pump_one (std::chrono::steady_clock::now ()).result ().value ()
                              == mesh::raw_mesh_pump_result_t::protocol_error
                            || unusable_rejected;
        (void) port.poll (0ms);
        return unusable_rejected && unusable.await_ready ();
    }));
    ASSERT_TRUE (unusable.result ());
    EXPECT_EQ (zlink::request_result_t::timed_out, unusable.result ().value ().terminal);

    record.mutable_node_request ()->set_correlation (largest_correlation);
    const auto encoded = record.SerializeAsString ();
    const std::vector<std::uint8_t> one_way (encoded.begin (), encoded.end ());
    ASSERT_TRUE (port.send (bytes ("decode-target"), {protocol::encode_control_record (one_way)})
                   .result ()
                   .value ());
    bool rejected = false;
    ASSERT_TRUE (pump_until ({}, [&] {
        (void) target.observe_routes ();
        rejected =
          std::move (target.pump_one (std::chrono::steady_clock::now ())).result ().value ()
            == mesh::raw_mesh_pump_result_t::protocol_error
          || rejected;
        return rejected;
    }));
    // The service never synthesizes a one-way reply; a subsequent request is
    // also a FIFO barrier proving the rejected record entered no mailbox.
    ASSERT_FALSE (port.try_receive ());
    EXPECT_EQ (0u,
               target.mailbox ().pending_messages (mesh::service_mailbox_domain_t::application));
    // The remote socket borrows the owner's Core context, so it closes before the owner ends it.
    port.close ();
    remote.close ();
    target.close ();
}

enum class remote_hello_t
{
    none,
    before_update,
    after_update
};

class CppFrameworkHelloExchange : public testing::TestWithParam<remote_hello_t>
{
};

TEST_P (CppFrameworkHelloExchange, RetainsFirstDescriptorUntilAdmit)
{
    mesh::raw_mesh_node_owner_t source (options ("hello-source", 101));
    source.start ();
    const auto initial = source.topology ().local_descriptor ();
    zlink::router_socket_t remote (source.context ());
    remote.set_routing_id (zlink::routing_id_t::from ("hello-target"));
    remote.options ().linger (0ms);
    remote.bind ("tcp://127.0.0.1:0");
    backend::raw_route_port_t port (remote);
    ASSERT_TRUE (source.connect_peer (remote.options ().last_endpoint ()));
    std::optional<backend::raw_received_t> received;
    const auto receive = [&] {
        received.reset ();
        return pump_until ({&source}, [&] {
            if (!received)
                received = port.try_receive ();
            return received.has_value ();
        });
    };
    ASSERT_TRUE (receive ());
    ASSERT_EQ (1u, received->parts ().size ());
    const auto first = received->parts ().front ().to_bytes ();
    EXPECT_EQ (protocol::encode_control_record (protocol::encode_route_mesh_admission (
                 protocol::service_command_t::kHello, source.topology ().local_descriptor ())),
               first);
    auto descriptor = options ("hello-target", 201).descriptor;
    descriptor.advertised_endpoint = remote.options ().last_endpoint ();
    const auto receive_remote_hello = [&] {
        ASSERT_TRUE (
          port
            .send (bytes ("hello-source"),
                   {protocol::encode_control_record (protocol::encode_route_mesh_admission (
                     protocol::service_command_t::kHello, descriptor))})
            .result ()
            .value ());
        ASSERT_TRUE (receive ());
        EXPECT_EQ (protocol::encode_control_record (protocol::encode_route_mesh_admission (
                     protocol::service_command_t::kAdmit, initial)),
                   received->parts ().front ().to_bytes ());
        ASSERT_TRUE (source.topology ().peer (descriptor.node_routing_id));
        EXPECT_FALSE (source.topology ().peer (descriptor.node_routing_id)->ready);
    };
    if (GetParam () == remote_hello_t::before_update)
        ASSERT_NO_FATAL_FAILURE (receive_remote_hello ());
    const auto latest = source.publish_descriptor_update ([] (auto &descriptor) {
        ++descriptor.descriptor_revision;
        descriptor.state = mesh::service_node_state_t::serving;
    });
    ASSERT_EQ (initial.descriptor_revision + 1, latest.descriptor_revision);
    // The crossed HELLO must retain our first descriptor after publication too.
    if (GetParam () == remote_hello_t::after_update)
        ASSERT_NO_FATAL_FAILURE (receive_remote_hello ());
    // A successful send has completed; only the remote ADMIT remains withheld.
    const auto next_activity = source.liveness ().next_activity ();
    ASSERT_TRUE (next_activity);
    const auto tick = source.tick_liveness (*next_activity).result ().value ();
    ASSERT_TRUE (receive ());
    EXPECT_EQ (first, received->parts ().front ().to_bytes ());
    if (GetParam () != remote_hello_t::none) {
        ASSERT_EQ (1u, tick.probes.size ());
        ASSERT_TRUE (receive ());
        EXPECT_EQ (protocol::encode_control_record (protocol::encode_liveness (
                     protocol::service_command_t::kLivenessProbe, tick.probes.front ().probe_id)),
                   received->parts ().front ().to_bytes ());
        ASSERT_TRUE (
          port
            .send (bytes ("hello-source"),
                   {protocol::encode_control_record (protocol::encode_liveness (
                     protocol::service_command_t::kLivenessAck, tick.probes.front ().probe_id))})
            .result ()
            .value ());
    }

    ASSERT_TRUE (port
                   .send (bytes ("hello-source"),
                          {protocol::encode_control_record (protocol::encode_route_mesh_admission (
                            protocol::service_command_t::kAdmit, descriptor))})
                   .result ()
                   .value ());
    ASSERT_TRUE (receive ());
    EXPECT_EQ (protocol::encode_control_record (protocol::encode_route_mesh_admission (
                 protocol::service_command_t::kUpdate, latest)),
               received->parts ().front ().to_bytes ());
    port.close ();
    remote.close ();
    source.close ();
}

INSTANTIATE_TEST_SUITE_P (WithAndWithoutRemoteHello,
                          CppFrameworkHelloExchange,
                          testing::Values (remote_hello_t::none,
                                           remote_hello_t::before_update,
                                           remote_hello_t::after_update));

// Spec server 06-wire-protocol §4 DescriptorRevision ordering: HELLO, ADMIT and
// UPDATE of one lifecycle follow the same rule.
TEST (CppFrameworkMeshSelectedRoute, AdmissionRevisionIntegrity)
{
    auto baseline = options ("guard-peer", 201).descriptor;
    baseline.descriptor_revision = 23;
    auto higher = baseline;
    ++higher.descriptor_revision;
    higher.state = mesh::service_node_state_t::serving;
    auto equal_mutated = higher;
    equal_mutated.descriptor_revision = baseline.descriptor_revision;
    auto lower = baseline;
    --lower.descriptor_revision;
    auto immutable = higher;
    immutable.advertised_endpoint = "tcp://127.0.0.1:7071";
    for (const auto command :
         {protocol::service_command_t::kHello, protocol::service_command_t::kAdmit,
          protocol::service_command_t::kUpdate}) {
        for (const auto &[name, incoming, expected] :
             std::vector<std::tuple<std::string, mesh::service_node_descriptor_t,
                                    mesh::peer_admission_result_t>>{
               {"higher", higher, mesh::peer_admission_result_t::admitted},
               {"same", baseline, mesh::peer_admission_result_t::duplicate_connection},
               {"equal_mutated", equal_mutated, mesh::peer_admission_result_t::stale_descriptor},
               {"lower", lower, mesh::peer_admission_result_t::stale_descriptor},
               {"immutable", immutable, mesh::peer_admission_result_t::stale_descriptor}}) {
            SCOPED_TRACE (static_cast<int> (command));
            SCOPED_TRACE (name);
            zlink::framework::runtime::state_lane_t topology_lane;
            mesh::service_topology_registry_t topology (topology_lane,
                                                        options ("guard-local", 101).descriptor);
            ASSERT_EQ (mesh::peer_admission_result_t::admitted, topology.admit (baseline, {1}));
            EXPECT_EQ (expected, topology.admit (incoming, {1},
                                                 mesh::service_liveness_registry_t::clock_t::now (),
                                                 command));
            const auto peer = topology.peer (baseline.node_routing_id);
            ASSERT_TRUE (peer);
            EXPECT_EQ (expected == mesh::peer_admission_result_t::admitted ? incoming : baseline,
                       peer->descriptor);
            EXPECT_TRUE (peer->ready);
        }
    }
}

TEST (CppFrameworkMeshSelectedRoute, UpdateAfterNewerHelloOrAdmitChangesNothing)
{
    const auto first = options ("guard-peer", 201).descriptor;
    auto newer = first;
    ++newer.descriptor_revision;
    newer.state = mesh::service_node_state_t::serving;
    const auto now = mesh::service_liveness_registry_t::clock_t::now ();
    for (const auto &[established_by, raised_by] :
         {std::pair{protocol::service_command_t::kHello, protocol::service_command_t::kAdmit},
          std::pair{protocol::service_command_t::kAdmit, protocol::service_command_t::kHello}}) {
        SCOPED_TRACE (static_cast<int> (raised_by));
        zlink::framework::runtime::state_lane_t topology_lane;
        mesh::service_topology_registry_t topology (topology_lane,
                                                    options ("guard-local", 101).descriptor);
        ASSERT_EQ (mesh::peer_admission_result_t::admitted,
                   topology.admit (first, {1}, now, established_by));
        EXPECT_EQ (mesh::peer_admission_result_t::admitted,
                   topology.admit (newer, {1}, now, raised_by));
        const auto raised = topology.peer (first.node_routing_id);
        ASSERT_TRUE (raised);
        EXPECT_EQ (newer, raised->descriptor);
        EXPECT_TRUE (raised->ready);

        EXPECT_EQ (mesh::peer_admission_result_t::duplicate_connection,
                   topology.admit (newer, {1}, now, protocol::service_command_t::kUpdate));
        const auto updated = topology.peer (first.node_routing_id);
        ASSERT_TRUE (updated);
        EXPECT_EQ (newer, updated->descriptor);
        EXPECT_TRUE (updated->ready);
        EXPECT_EQ (raised->admission_epoch, updated->admission_epoch);
    }
}

// Two real nodes. The node that raises its revision answers a HELLO before it
// sends any UPDATE, so its ADMIT is the first record that carries the revision.
// Each owner runs only when the test pumps it, which fixes the record order.
TEST (CppFrameworkMeshSelectedRoute, AdmitWithNewerRevisionBeforeUpdateKeepsPeerReady)
{
    const auto changing_rid = bytes ("revision-changing");
    const auto observer_rid = bytes ("revision-observer");
    mesh::raw_mesh_node_owner_t changing (options ("revision-changing", 101));
    mesh::raw_mesh_node_owner_t observer (options ("revision-observer", 201));
    changing.start ();
    observer.start ();
    const auto first = changing.topology ().local_descriptor ();
    ASSERT_TRUE (observer.connect_peer (changing.endpoint ()));

    // The observer submits its HELLO but reads nothing. The changing node
    // answers with its own HELLO and an ADMIT, both at the first revision.
    ASSERT_TRUE (pump_until ({&changing}, [&] {
        (void) observer.observe_routes ();
        return changing.topology ().peer (observer_rid) != nullptr;
    }));
    ASSERT_FALSE (changing.topology ().peer (observer_rid)->ready);

    // The observer reads that HELLO and answers it. The ADMIT stays unread, so
    // the admission tick submits a second HELLO behind the observer's ADMIT.
    ASSERT_TRUE (pump_until ({&observer},
                             [&] { return observer.topology ().peer (changing_rid) != nullptr; }));
    ASSERT_FALSE (observer.topology ().peer (changing_rid)->ready);
    const auto next_activity = observer.liveness ().next_activity ();
    ASSERT_TRUE (next_activity);
    ASSERT_TRUE (observer.tick_liveness (*next_activity).result ());

    // The observer's ADMIT ends the exchange of the changing node. Its second
    // HELLO is still unread when the revision rises without an UPDATE.
    ASSERT_TRUE (
      pump_until ({&changing}, [&] { return changing.topology ().peer (observer_rid)->ready; }));
    auto raised = first;
    ++raised.descriptor_revision;
    raised.channels.front ().weight = 50;
    changing.topology ().publish_local (raised);

    ASSERT_TRUE (
      pump_until ({&observer}, [&] { return observer.topology ().peer (changing_rid)->ready; }));
    const auto before = observer.topology ().peer (changing_rid);
    ASSERT_EQ (first, before->descriptor);

    EXPECT_TRUE (pump_until ({&changing, &observer},
                             [&] {
                                 const auto peer = observer.topology ().peer (changing_rid);
                                 return peer && peer->descriptor == raised;
                             }))
      << "the ADMIT with the newer revision was not accepted";
    const auto after = observer.topology ().peer (changing_rid);
    ASSERT_TRUE (after);
    EXPECT_TRUE (after->ready);
    EXPECT_EQ (before->connection_id, after->connection_id);

    // A REJECT would have ended the admission on the changing node, and an
    // UPDATE is accepted only from an admitted peer. It follows any REJECT on
    // the same route, so its arrival also proves that no REJECT was sent.
    const auto observer_latest = observer.publish_descriptor_update ([] (auto &descriptor) {
        ++descriptor.descriptor_revision;
        descriptor.channels.front ().weight = 60;
    });
    EXPECT_TRUE (pump_until ({&changing, &observer},
                             [&] {
                                 const auto peer = changing.topology ().peer (observer_rid);
                                 return peer && peer->ready && peer->descriptor == observer_latest;
                             }))
      << "the changing node lost its admission";
    observer.close ();
    changing.close ();
}

TEST (CppFrameworkMeshSelectedRoute, UpdateRequiresAdmittedLifecycle)
{
    const auto baseline = options ("guard-peer", 201).descriptor;
    auto incoming = baseline;
    incoming.lifecycle_generation = 202;
    ++incoming.descriptor_revision;
    const auto now = mesh::service_liveness_registry_t::clock_t::now ();
    for (const bool has_current : {false, true}) {
        for (const auto command :
             {protocol::service_command_t::kHello, protocol::service_command_t::kAdmit,
              protocol::service_command_t::kUpdate}) {
            SCOPED_TRACE (has_current);
            SCOPED_TRACE (static_cast<int> (command));
            zlink::framework::runtime::state_lane_t topology_lane;
            mesh::service_topology_registry_t topology (topology_lane,
                                                        options ("guard-local", 101).descriptor);
            if (has_current)
                ASSERT_EQ (mesh::peer_admission_result_t::admitted, topology.admit (baseline, {1}));
            EXPECT_EQ (command == protocol::service_command_t::kUpdate
                         ? mesh::peer_admission_result_t::stale_descriptor
                         : mesh::peer_admission_result_t::admitted,
                       topology.admit (incoming, {2}, incoming, now, command));
            const auto peer = topology.peer (incoming.node_routing_id);
            if (command == protocol::service_command_t::kUpdate) {
                EXPECT_EQ (has_current, peer != nullptr);
                if (has_current && peer) {
                    EXPECT_EQ (baseline, peer->descriptor);
                    EXPECT_EQ (std::vector<std::uint8_t> ({1}), peer->connection_id);
                }
            } else {
                ASSERT_TRUE (peer);
                EXPECT_EQ (incoming, peer->descriptor);
            }
        }
    }
}

} // namespace
