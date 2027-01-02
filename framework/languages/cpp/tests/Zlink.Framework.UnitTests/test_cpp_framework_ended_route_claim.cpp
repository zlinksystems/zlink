/* SPDX-License-Identifier: Elastic-2.0 */
#include "mailbox_claim_fixture.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/channels/route_packet_dispatcher.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/owner_lease_read_order.hpp"
#include "runtime/locations/peer_owner_tracker.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/protocol/service_record_codec.hpp"

#include <gtest/gtest.h>
#include <zlink.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace framework = zlink::framework;
namespace mesh = framework::runtime::mesh;
namespace messaging = framework::runtime::messaging;
namespace wire = framework::runtime::protocol;
using namespace std::chrono_literals;

namespace
{
mesh::service_node_descriptor_t descriptor (const std::string &id)
{
    return {.mesh_name = "ended-route",
            .node_routing_id = {id.begin (), id.end ()},
            .lifecycle_generation = 1,
            .descriptor_revision = 1,
            .advertised_endpoint = "inproc://" + id,
            .channels = {{"orders"}},
            .state = mesh::service_node_state_t::serving};
}

struct order_handler_t
{
    static inline std::atomic<unsigned> calls{0};

    void send (const std::string &value, const framework::route_message_context_t &)
    {
        EXPECT_EQ (value, "1");
        ++calls;
    }
};

struct acknowledgment_t
{
    std::vector<std::uint8_t> node_routing_id;
    std::vector<std::uint8_t> connection_id;
    std::uint64_t confirmation;
    std::optional<framework::runtime::store_time_t> store_time;

    bool operator== (const acknowledgment_t &) const = default;
};

struct peer_change_t
{
    std::vector<std::uint8_t> node_routing_id;
    std::vector<std::uint8_t> connection_id;
    bool ready;

    bool operator== (const peer_change_t &) const = default;
};

class EndedRouteClaim : public testing::Test
{
  protected:
    static auto now () { return mesh::service_liveness_registry_t::clock_t::now (); }

    static inline std::atomic<unsigned> next_id{0};
    framework::completion_owner_t completion_owner;
    const std::string id = "ended-route-" + std::to_string (next_id++);
    std::shared_ptr<zlink::context_t> context = std::make_shared<zlink::context_t> ();
    const mesh::service_node_descriptor_t remote = descriptor (id + "-source");
    // The Store time this host reports, and the ACKs it hands to its Location runtime. Only the
    // test thread receives.
    std::optional<framework::runtime::store_time_t> own_store_time;
    std::vector<acknowledgment_t> acknowledgments;
    std::vector<peer_change_t> peer_changes;
    mesh::raw_mesh_node_owner_t node{node_options (), context};
    std::uint64_t ended_generation = 0;

    mesh::raw_mesh_node_options_t node_options ()
    {
        auto options = framework::test::runtime_failure_options (
          mesh::raw_mesh_node_options_t{descriptor (id + "-target")});
        options.store_time = [this] { return own_store_time; };
        options.probe_acknowledged =
          [this] (const std::vector<std::uint8_t> &node_routing_id,
                  std::span<const std::uint8_t> connection_id, std::uint64_t confirmation,
                  const std::optional<framework::runtime::store_time_t> &store_time) {
              acknowledgments.push_back ({node_routing_id,
                                          {connection_id.begin (), connection_id.end ()},
                                          confirmation,
                                          store_time});
          };
        options.peer_changed = [this] (const std::vector<std::uint8_t> &node_routing_id,
                                       const std::vector<std::uint8_t> &connection_id, bool ready) {
            peer_changes.push_back ({node_routing_id, connection_id, ready});
        };
        return options;
    }

    void SetUp () override
    {
        node.start ();
        node.expect_peer (remote);
    }

    void connect (zlink::dealer_socket_t &source)
    {
        source.set_routing_id (zlink::routing_id_t::from (remote.node_routing_id));
        source.connect (node.endpoint ());
    }

    void send_admission (zlink::dealer_socket_t &source, wire::service_command_t kind)
    {
        source.send ()
          .message (zlink::message_t::from (
            wire::encode_control_record (wire::encode_route_mesh_admission (kind, remote))))
          .submit ();
    }

    static framework::runtime::store_time_t store_time (std::chrono::milliseconds at)
    {
        return {{{std::byte{7}}}, std::chrono::system_clock::time_point (at)};
    }

    void send_liveness (zlink::dealer_socket_t &source, std::vector<std::uint8_t> head)
    {
        source.send ()
          .message (zlink::message_t::from (wire::encode_control_record (std::move (head))))
          .submit ();
    }

    // The next probe or ACK of the node. It also sends its admission records, which are skipped.
    std::optional<wire::liveness_record_t> receive_liveness (zlink::dealer_socket_t &source)
    {
        const auto deadline = now () + 5s;
        do {
            zlink::received_t received;
            if (source.recv (received, zlink::recv_flags_t::dontwait) != 0) {
                std::this_thread::yield ();
                continue;
            }
            framework::service::v1::ServiceRecord record;
            if (wire::parse_service_record_head (
                  wire::record_octets (
                    wire::decode_record (received.parts (), wire::record_kind_t::service).head),
                  record)
                && (record.has_liveness_probe () || record.has_liveness_ack ()))
                return wire::service_liveness (record);
        } while (now () < deadline);
        ADD_FAILURE () << "Expected a liveness record";
        return std::nullopt;
    }

    void send_order (zlink::dealer_socket_t &source)
    {
        messaging::envelope_header_t header;
        header.kind = messaging::message_kind_t::command;
        header.channel_name = "orders";
        header.message_name = "Order";
        auto parts = messaging::envelope_codec_t{}.encode_raw_body_parts (
          header, zlink::message_t::from ("1"));
        auto application =
          wire::application_payload_t::from_parts (std::move (parts).take_items ());
        auto payload = wire::encode_service_payload_frame (application);
        const auto head = wire::encode_route_mesh_send ("orders", application, payload.size ());
        source.send ()
          .message (
            wire::encode_record (wire::record_kind_t::service, head.bytes (), payload.bytes ()))
          .submit ();
    }

    mesh::raw_mesh_node_owner_t::receive_turn_t await_record ()
    {
        const auto deadline = now () + 5s;
        do {
            auto turn = node.begin_receive_turn ();
            if (turn
                && (static_cast<short> (*turn)
                    & static_cast<short> (zlink::poll_event_flag_t::pollin))
                     != 0)
                return turn;
            std::this_thread::yield ();
        } while (now () < deadline);
        ADD_FAILURE () << "Expected Core to return a queued record";
        return {};
    }

    mesh::raw_mesh_pump_result_t receive ()
    {
        const auto turn = await_record ();
        return node.receive_next (turn, now ());
    }

    bool ended_is_claimable ()
    {
        return static_cast<bool> (
          node.topology ().claim_ingress_peer (remote.node_routing_id, ended_generation, true));
    }

    void admit (zlink::dealer_socket_t &source)
    {
        send_admission (source, wire::service_command_t::kAdmit);
        ASSERT_EQ (receive (), mesh::raw_mesh_pump_result_t::infrastructure);
        ASSERT_TRUE (node.peer_route (remote.node_routing_id).second);
    }

    void observe_without_receiving ()
    {
        if (const auto ready = node.wait_for_activity (0ms, false))
            (void) node.begin_receive_turn (*ready);
    }

    std::uint64_t await_replacement ()
    {
        const auto deadline = now () + 5s;
        do {
            observe_without_receiving ();
            const auto generation = node.peer_route (remote.node_routing_id).first;
            if (generation != 0 && generation != ended_generation)
                return generation;
            std::this_thread::yield ();
        } while (now () < deadline);
        ADD_FAILURE () << "Expected Core to select a replacement generation";
        return 0;
    }

    void end (zlink::dealer_socket_t &source)
    {
        const auto route = node.peer_route (remote.node_routing_id);
        ASSERT_TRUE (route.second);
        ended_generation = route.first;
        // Leave the complete record in Core's queue while the route ends.
        source.close ();
        const auto deadline = now () + 5s;
        do {
            observe_without_receiving ();
            if (node.peer_route (remote.node_routing_id).first == 0) {
                EXPECT_FALSE (node.topology ().peer (remote.node_routing_id));
                return;
            }
            std::this_thread::yield ();
        } while (now () < deadline);
        FAIL () << "Expected route loss before claiming the queued record";
    }
};

TEST_F (EndedRouteClaim, DispatchesChannelSendFromEndedAdmittedRoute)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    send_order (source);
    ASSERT_NO_FATAL_FAILURE (end (source));

    EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::application);
    auto claim = framework::test::claim_mailbox (
      node.mailbox (), mesh::service_mailbox_domain_t::application, 1, 4096);
    ASSERT_TRUE (claim);
    const auto &record = *claim->records.front ();
    EXPECT_EQ (record.route_generation (), ended_generation);
    EXPECT_EQ (record.owner, mesh::service_mailbox_t::application_owner (
                               framework::runtime::host::owner_kind_t::channel, "orders"));
    EXPECT_EQ (record.source_node_generation, remote.lifecycle_generation);

    framework::service_collection_t services;
    auto provider = services.build_provider ();
    framework::serializer_registry_t serializers;
    serializers.add<std::string> (
      [] (const std::string &value) { return framework::encoded_payload_t::from_string (value); },
      [] (const framework::encoded_payload_t &value) { return value.to_string (); },
      "application/json");
    framework::detail::route_handler_registry_t handlers;
    handlers.on_send<order_handler_t, std::string> ("orders", "Order", &order_handler_t::send);
    framework::detail::no_route_internal_packet_dispatcher_t no_internal;
    framework::handler_registry_t filters;
    framework::dispatch_options_t options;
    framework::detail::route_packet_dispatcher_t dispatcher (
      "orders", provider, serializers, handlers, no_internal, options, &filters,
      framework::handler_dispatch_kind_t::channel_send,
      framework::handler_dispatch_kind_t::channel_request);
    auto parts = wire::decode_service_multipart (record.parts ().back ().copy ());
    messaging::message_parts_t encoded (std::move (parts));
    auto header = messaging::envelope_codec_t{}.decode_header (encoded, true).value ();
    order_handler_t::calls = 0;
    auto result = dispatcher
                    .dispatch ({zlink::routing_id_t::from (remote.node_routing_id),
                                record.correlation,
                                std::move (encoded),
                                {}},
                               std::move (header))
                    .result ();
    EXPECT_TRUE (result);
    EXPECT_EQ (order_handler_t::calls.load (), 1u);
    EXPECT_TRUE (node.mailbox ().release (*claim));
}

TEST_F (EndedRouteClaim, ReplacementRequiresAdmission)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    send_order (source);
    ASSERT_NO_FATAL_FAILURE (end (source));

    zlink::dealer_socket_t replacement (*context);
    connect (replacement);
    const auto generation = await_replacement ();
    ASSERT_NE (generation, 0u);
    EXPECT_TRUE (ended_is_claimable ());
    EXPECT_NE (generation, ended_generation);
    send_order (replacement);
    EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::infrastructure);
    EXPECT_EQ (node.mailbox ().pending_messages (mesh::service_mailbox_domain_t::application), 0u);
    send_admission (replacement, wire::service_command_t::kHello);
    EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::infrastructure);
    const auto pending = node.topology ().peer (remote.node_routing_id);
    ASSERT_TRUE (pending);
    EXPECT_FALSE (pending->ready);
    EXPECT_TRUE (ended_is_claimable ());

    const auto claim_replacement_order = [&] {
        auto claim = framework::test::claim_mailbox (
          node.mailbox (), mesh::service_mailbox_domain_t::application, 1, 4096);
        ASSERT_TRUE (claim);
        EXPECT_EQ (claim->records.front ()->route_generation (), generation);
        EXPECT_TRUE (node.mailbox ().release (*claim));
    };

    send_order (replacement);
    EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::application);
    ASSERT_NO_FATAL_FAILURE (claim_replacement_order ());

    ASSERT_NO_FATAL_FAILURE (admit (replacement));
    EXPECT_FALSE (ended_is_claimable ());
    send_order (replacement);
    EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::application);
    ASSERT_NO_FATAL_FAILURE (claim_replacement_order ());
    EXPECT_EQ (node.receive_next (node.begin_receive_turn (), now ()),
               mesh::raw_mesh_pump_result_t::no_data);
}

TEST_F (EndedRouteClaim, WithdrawalRetiresAdmissionAfterEmptyReceive)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    send_order (source);
    ASSERT_NO_FATAL_FAILURE (end (source));

    EXPECT_TRUE (ended_is_claimable ());
    node.forget_peer (remote.node_routing_id, remote.advertised_endpoint);
    EXPECT_TRUE (ended_is_claimable ());
    EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::application);
    EXPECT_EQ (node.mailbox ().pending_messages (mesh::service_mailbox_domain_t::application), 1u);
    EXPECT_TRUE (ended_is_claimable ());
    EXPECT_EQ (node.receive_next (node.begin_receive_turn (), now ()),
               mesh::raw_mesh_pump_result_t::no_data);
    EXPECT_FALSE (ended_is_claimable ());
}

TEST_F (EndedRouteClaim, WithdrawalWhileSelectedRetiresAdmissionAfterRouteEndAndEmptyReceive)
{
    node.expect_peer (remote);
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    node.forget_peer (remote.node_routing_id, remote.advertised_endpoint);
    EXPECT_EQ (node.receive_next (node.begin_receive_turn (), now ()),
               mesh::raw_mesh_pump_result_t::no_data);
    send_order (source);
    ASSERT_NO_FATAL_FAILURE (end (source));

    EXPECT_TRUE (ended_is_claimable ());
    EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::application);
    EXPECT_EQ (node.mailbox ().pending_messages (mesh::service_mailbox_domain_t::application), 1u);
    EXPECT_EQ (node.receive_next (node.begin_receive_turn (), now ()),
               mesh::raw_mesh_pump_result_t::no_data);
    EXPECT_FALSE (ended_is_claimable ());
}

TEST_F (EndedRouteClaim, LifecycleChangeDiscardsEndedAdmission)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    send_order (source);
    ASSERT_NO_FATAL_FAILURE (end (source));

    EXPECT_TRUE (ended_is_claimable ());
    auto new_descriptor = remote;
    ++new_descriptor.lifecycle_generation;
    node.expect_peer (new_descriptor);
    EXPECT_FALSE (ended_is_claimable ());
    EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::infrastructure);
    EXPECT_EQ (node.mailbox ().pending_messages (mesh::service_mailbox_domain_t::application), 0u);
}

TEST_F (EndedRouteClaim, ExpiryOfPendingReplacementDiscardsEndedAdmission)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    send_order (source);
    ASSERT_NO_FATAL_FAILURE (end (source));

    zlink::dealer_socket_t replacement (*context);
    connect (replacement);
    send_admission (replacement, wire::service_command_t::kHello);
    ASSERT_EQ (receive (), mesh::raw_mesh_pump_result_t::infrastructure);
    const auto pending = node.topology ().peer (remote.node_routing_id);
    ASSERT_TRUE (pending);
    ASSERT_FALSE (pending->ready);
    ASSERT_TRUE (ended_is_claimable ());

    auto tick = node.tick_liveness (now () + 1min).result ();
    ASSERT_TRUE (tick);
    EXPECT_EQ (tick.value ().timed_out_nodes,
               (std::vector<std::vector<std::uint8_t>>{remote.node_routing_id}));
    EXPECT_FALSE (ended_is_claimable ());
}

TEST_F (EndedRouteClaim, DropsHandshakeFromEndedRoute)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    send_admission (source, wire::service_command_t::kHello);
    send_admission (source, wire::service_command_t::kAdmit);
    source.send ()
      .message (zlink::message_t::from (wire::encode_control_record (
        wire::encode_service_reject (framework::service::v1::REJECT_REASON_TOPOLOGY_MISMATCH))))
      .submit ();
    ASSERT_NO_FATAL_FAILURE (end (source));

    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::infrastructure);
        EXPECT_FALSE (node.topology ().peer (remote.node_routing_id));
    }
}

TEST_F (EndedRouteClaim, ConnectionIsReportedWhenItBecomesReadyAndWhenItEnds)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    EXPECT_TRUE (peer_changes.empty ());
    ASSERT_NO_FATAL_FAILURE (admit (source));
    const auto connection_id = node.topology ().peer (remote.node_routing_id)->connection_id;
    const peer_change_t became_ready{remote.node_routing_id, connection_id, true};
    EXPECT_EQ (peer_changes, (std::vector<peer_change_t>{became_ready}));
    ASSERT_NO_FATAL_FAILURE (end (source));
    EXPECT_EQ (peer_changes, (std::vector<peer_change_t>{
                               became_ready, {remote.node_routing_id, connection_id, false}}));
}

TEST_F (EndedRouteClaim, AcknowledgmentCarriesTheStoreTimeOfThisHost)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    std::uint64_t probe_id = 0;
    for (const auto &current : {std::optional<framework::runtime::store_time_t>{},
                                std::optional{store_time (5s)}, std::optional{store_time (6s)}}) {
        own_store_time = current;
        send_liveness (source,
                       wire::encode_liveness (wire::service_command_t::kLivenessProbe, ++probe_id));
        EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::infrastructure);
        const auto ack = receive_liveness (source);
        ASSERT_TRUE (ack);
        EXPECT_EQ (ack->kind, wire::service_command_t::kLivenessAck);
        EXPECT_EQ (ack->probe_id, probe_id);
        EXPECT_EQ (ack->store_time, current);
    }
    EXPECT_TRUE (acknowledgments.empty ());
}

TEST_F (EndedRouteClaim, EveryAcknowledgmentReachesTheLocationRuntimeWithItsConfirmation)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    const auto connection_id = node.topology ().peer (remote.node_routing_id)->connection_id;
    const auto acknowledge = [&] (std::uint64_t probe_id, const auto &news) {
        acknowledgments.clear ();
        send_liveness (source, wire::encode_liveness_ack (probe_id, news));
        EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::infrastructure);
        EXPECT_EQ (acknowledgments.size (), 1u);
        return acknowledgments.empty () ? acknowledgment_t{} : acknowledgments.front ();
    };
    const auto expected = [&] (std::uint64_t confirmation, const auto &news) {
        return acknowledgment_t{remote.node_routing_id, connection_id, confirmation, news};
    };
    const auto news = [] (std::chrono::milliseconds at) { return std::optional{store_time (at)}; };

    const auto tick = node.tick_liveness (now ()).result ();
    ASSERT_TRUE (tick);
    ASSERT_EQ (tick.value ().probes.size (), 1u);
    const auto before_stall = tick.value ().probes.front ().probe_id;

    // Keep the transport busy until the caller has submitted its confirmation.
    std::promise<void> entered;
    std::promise<void> release;
    auto gate = release.get_future ();
    auto held = std::async (std::launch::async, [&] {
        auto_connect_owner_lane (node).run_sync ([&] {
            entered.set_value ();
            gate.wait ();
        });
    });
    entered.get_future ().wait ();
    framework::runtime::state_lane_t caller;
    auto submitted = std::async (std::launch::async, [&] {
        caller.run_sync (
          [&] { node.confirm_peer (remote.node_routing_id, connection_id, 3, now ()); });
    });
    const auto status = submitted.wait_for (std::chrono::seconds (5));
    release.set_value ();
    held.get ();
    submitted.get ();
    ASSERT_EQ (status, std::future_status::ready);
    ASSERT_EQ (receive_liveness (source).value ().probe_id, before_stall);
    const auto confirming = receive_liveness (source);
    ASSERT_TRUE (confirming);
    EXPECT_EQ (confirming->kind, wire::service_command_t::kLivenessProbe);
    EXPECT_NE (confirming->probe_id, before_stall);

    // The late ACK confirms nothing, but the Store time in it counts.
    EXPECT_EQ (acknowledge (before_stall, news (1s)), expected (0, news (1s)));
    EXPECT_EQ (acknowledge (confirming->probe_id, news (2s)), expected (3, news (2s)));
    // The same ACK again, and one of a peer that has no Store time.
    EXPECT_EQ (acknowledge (confirming->probe_id, news (2s)), expected (0, news (2s)));
    const std::optional<framework::runtime::store_time_t> none;
    EXPECT_EQ (acknowledge (confirming->probe_id, none), expected (0, none));
}

TEST_F (EndedRouteClaim, AcknowledgmentFromEndedAdmittedRouteKeepsItsStoreTime)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    const auto connection_id = node.topology ().peer (remote.node_routing_id)->connection_id;
    node.confirm_peer (remote.node_routing_id, connection_id, 3, now ());
    const auto probe = receive_liveness (source);
    ASSERT_TRUE (probe);
    send_liveness (source, wire::encode_liveness_ack (probe->probe_id, store_time (4s)));
    ASSERT_NO_FATAL_FAILURE (end (source));

    EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::infrastructure);
    EXPECT_EQ (acknowledgments, (std::vector<acknowledgment_t>{
                                  {remote.node_routing_id, connection_id, 0, store_time (4s)}}));
    EXPECT_FALSE (node.topology ().peer (remote.node_routing_id));
}

TEST_F (EndedRouteClaim, DropsReplyRelayFromEndedAdmittedRoute)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    const wire::reply_relay_t relay{
      {1, 2}, 3, {4, 5}, 6, {"coordinator", 7, remote.node_routing_id, 1, "authority-v1"}, 8, 9};
    const wire::application_payload_t reply{"Reply", "application/json", {'1'}};
    const auto frames = wire::encode_reply_relay_service_record (relay, &reply);
    source.send ()
      .message (wire::encode_record_parts (wire::record_kind_t::service, frames))
      .submit ();
    ASSERT_NO_FATAL_FAILURE (end (source));

    EXPECT_EQ (receive (), mesh::raw_mesh_pump_result_t::infrastructure);
    EXPECT_EQ (node.mailbox ().pending_messages (mesh::service_mailbox_domain_t::infrastructure),
               0u);
    EXPECT_EQ (node.receive_next (node.begin_receive_turn (), now ()),
               mesh::raw_mesh_pump_result_t::no_data);
}

TEST_F (EndedRouteClaim, RetiredEndedAdmissionWakesUnpausedReceiveAndDoesNotSpinWhenPaused)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    ASSERT_NO_FATAL_FAILURE (end (source));

    node.forget_peer (remote.node_routing_id, remote.advertised_endpoint);
    ASSERT_TRUE (ended_is_claimable ());

    // While receive is paused, any pending one-shot wake from forget_peer must settle
    // within a bounded number of calls, after which wait_for_activity waits until timeout
    // (returns std::nullopt) instead of busy-spinning, and begin_receive_turn does not
    // force POLLIN.
    constexpr int kMaxPendingWakes = 2;
    bool waited_until_timeout = false;
    for (int attempt = 0; attempt <= kMaxPendingWakes; ++attempt) {
        const auto ready = node.wait_for_activity (30ms, /*accept_application_receive=*/false);
        if (!ready.has_value ()) {
            waited_until_timeout = true;
            break;
        }
        if (*ready != zlink::poll_event_flag_t::none)
            (void) node.begin_receive_turn (*ready, /*accept_application_receive=*/false, now ());
    }
    EXPECT_TRUE (waited_until_timeout);
    const auto paused_turn =
      node.begin_receive_turn ({}, /*accept_application_receive=*/false, now ());
    ASSERT_TRUE (paused_turn);
    EXPECT_EQ (
      static_cast<short> (*paused_turn) & static_cast<short> (zlink::poll_event_flag_t::pollin), 0);
    EXPECT_TRUE (ended_is_claimable ());

    // Once receive is unpaused, wait_for_activity wakes immediately and begin_receive_turn
    // forces POLLIN so an empty receive clears the retired ended admission.
    const auto unpaused_ready = node.wait_for_activity (30s, /*accept_application_receive=*/true);
    EXPECT_TRUE (unpaused_ready.has_value ());
    const auto unpaused_turn =
      node.begin_receive_turn ({}, /*accept_application_receive=*/true, now ());
    ASSERT_TRUE (unpaused_turn);
    EXPECT_NE (static_cast<short> (*unpaused_turn)
                 & static_cast<short> (zlink::poll_event_flag_t::pollin),
               0);
    EXPECT_EQ (node.receive_next (unpaused_turn, now ()), mesh::raw_mesh_pump_result_t::no_data);
    EXPECT_FALSE (ended_is_claimable ());
}

TEST_F (EndedRouteClaim, PeerOwnerTrackerRetainsEntryDuringEndedAdmissionAndPrunesWithoutReconnect)
{
    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));
    ASSERT_NO_FATAL_FAILURE (end (source));
    ASSERT_TRUE (node.topology ().retains_admission (remote.node_routing_id, 1));

    framework::runtime::in_memory_location_repository_t store;
    framework::runtime::peer_owner_tracker_t tracker (store);
    const auto read = [&] {
        return framework::runtime::owner_lease_read_order_t::begin (tracker.store_epoch ());
    };
    const auto connected = [&] (const zlink::routing_id_t &rid, std::uint64_t gen) {
        return node.topology ().retains_admission (rid.to_bytes (), gen);
    };
    const auto at = [] (std::int64_t sec) {
        return std::chrono::system_clock::time_point{std::chrono::seconds{sec}};
    };
    const framework::mesh_node_descriptor_t mesh_desc{
      .mesh_name = "ended-route",
      .rid = zlink::routing_id_t::from (remote.node_routing_id),
      .lifecycle_generation = 1,
      .descriptor_revision = 1,
      .endpoint = remote.advertised_endpoint,
      .state = framework::framework_runtime_state_t::serving,
      .security_identity = "test",
      .owner_id = "peer-owner",
      .lease_generation = 1};

    auto excluded = tracker.channel_exclusion ("ended-route", remote.node_routing_id, 1);
    tracker.observe_descriptors ("ended-route", read (), {mesh_desc}, connected);
    tracker.on_owner_lease_read (
      "peer-owner", read (), framework::owner_lease_found_t{{"peer-owner", 1}, at (50), at (10)});
    EXPECT_FALSE (excluded ());

    // Missing descriptor while ended admission remains: tracker retains the entry.
    const auto missing_scan = read ();
    tracker.observe_descriptors ("ended-route", missing_scan, {}, connected);
    tracker.confirm_absence ("ended-route", missing_scan);
    EXPECT_TRUE (excluded ());

    // Retire and drain ended admission without reconnect: next scan prunes the entry.
    node.retire_ended_admission (remote.node_routing_id, 1);
    const auto turn = node.begin_receive_turn ({}, /*accept_application_receive=*/true, now ());
    ASSERT_TRUE (turn);
    EXPECT_EQ (node.receive_next (turn, now ()), mesh::raw_mesh_pump_result_t::no_data);
    EXPECT_FALSE (node.topology ().retains_admission (remote.node_routing_id, 1));

    tracker.observe_descriptors ("ended-route", read (), {}, connected);
    EXPECT_FALSE (excluded ());
}

TEST_F (EndedRouteClaim, ManualConnectionGracefulReleaseRetiresOnScanAbsenceAndClearsOnEmptyReceive)
{
    framework::runtime::in_memory_location_repository_t store;
    auto tracker = std::make_shared<framework::runtime::peer_owner_tracker_t> (store);
    node.topology ().bind_channel_owners (tracker);
    // Remove SetUp expectation so this peer is admitted as a manual connection.
    node.forget_peer (remote.node_routing_id, remote.advertised_endpoint);

    zlink::dealer_socket_t source (*context);
    connect (source);
    ASSERT_NO_FATAL_FAILURE (admit (source));

    const auto read = [&] {
        return framework::runtime::owner_lease_read_order_t::begin (tracker->store_epoch ());
    };
    const auto connected = [&] (const zlink::routing_id_t &rid, std::uint64_t gen) {
        return node.topology ().retains_admission (rid.to_bytes (), gen);
    };
    const auto at = [] (std::int64_t sec) {
        return std::chrono::system_clock::time_point{std::chrono::seconds{sec}};
    };
    const framework::mesh_node_descriptor_t mesh_desc{
      .mesh_name = "ended-route",
      .rid = zlink::routing_id_t::from (remote.node_routing_id),
      .lifecycle_generation = 1,
      .descriptor_revision = 1,
      .endpoint = remote.advertised_endpoint,
      .state = framework::framework_runtime_state_t::serving,
      .security_identity = "test",
      .owner_id = "peer-manual-owner",
      .lease_generation = 1};

    tracker->observe_descriptors ("ended-route", read (), {mesh_desc}, connected);
    tracker->on_owner_lease_read (
      "peer-manual-owner", read (),
      framework::owner_lease_found_t{{"peer-manual-owner", 1}, at (50), at (10)});
    ASSERT_TRUE (tracker->cached ("ended-route", remote.node_routing_id, 1));

    // Peer closes gracefully and releases owner lease before ExpiresAt.
    ASSERT_NO_FATAL_FAILURE (end (source));
    ASSERT_TRUE (node.topology ().retains_admission (remote.node_routing_id, 1));
    tracker->on_owner_lease_read ("peer-manual-owner", read (),
                                  framework::owner_lease_missing_t{at (20)});
    EXPECT_TRUE (tracker->cached ("ended-route", remote.node_routing_id, 1));
    auto manual_excluded =
      tracker->channel_exclusion ("ended-route", remote.node_routing_id, 1, false);
    EXPECT_TRUE (manual_excluded ());

    // Full scan omits the manual peer: ended admission is retired and cleared on empty receive.
    const auto missing_scan = read ();
    tracker->observe_descriptors ("ended-route", missing_scan, {}, connected);
    tracker->confirm_absence ("ended-route", missing_scan);
    node.retire_missing_manual_peer_admissions ();
    EXPECT_TRUE (node.topology ().retains_admission (remote.node_routing_id, 1));
    EXPECT_TRUE (tracker->cached ("ended-route", remote.node_routing_id, 1));

    const auto turn = node.begin_receive_turn ({}, /*accept_application_receive=*/true, now ());
    ASSERT_TRUE (turn);
    EXPECT_EQ (node.receive_next (turn, now ()), mesh::raw_mesh_pump_result_t::no_data);
    EXPECT_FALSE (node.topology ().retains_admission (remote.node_routing_id, 1));
    EXPECT_FALSE (tracker->cached ("ended-route", remote.node_routing_id, 1));
}
}
