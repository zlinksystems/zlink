/* SPDX-License-Identifier: Elastic-2.0 */
#include "mailbox_claim_fixture.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/telemetry_observation.hpp"
#include "../support/stateful_object_sync.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/exception_payload.hpp"
#include "../support/manual_internal_scheduler.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "../support/stateful_ingress_fixture.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <tuple>
#include <string>
#include <utility>
#include <type_traits>
#include <variant>
#include <vector>
#include "../support/relocation_seal_execution_fixture.hpp"

using namespace framework_relocation_seal_fixture;

using namespace zlink::framework;

using namespace zlink::framework::detail;

namespace host = zlink::framework::runtime::host;

namespace mesh = zlink::framework::runtime::mesh;

namespace protocol = zlink::framework::runtime::protocol;

namespace stateful = zlink::framework::runtime::stateful;

namespace
{
host::bound_session_operations_t session_test_operations ()
{
    host::bound_session_operations_t operations;
    operations.bind = [] (const protocol::bound_session_bind_t &bind, const zlink::routing_id_t &,
                          std::uint64_t, const location_owner_token_t &,
                          std::function<bool (std::uint32_t, std::uint32_t,
                                              std::optional<protocol::stream_bind_reply_tail_t>)>
                            submit_terminal_reply) {
        (void) submit_terminal_reply (
          static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_OK),
          static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED),
          protocol::stream_bind_reply_tail_t{bind.binding.generation,
                                             bind.actor.authority_owner_generation});
        using bind_result_t = host::bound_session_bind_operation_result_t;
        return task_t<bind_result_t> (result_t<bind_result_t>::success (bind_result_t{}));
    };
    operations.replaced = [] (const protocol::bound_session_replaced_t &) {};
    operations.commit_relocation_route = [] (const protocol::session_relocation_route_t &,
                                             const stateful::stream_binding_t &,
                                             const stateful::stream_binding_t &) { return false; };
    operations.prepare_relocation_target_route = [] (const protocol::session_relocation_route_t &,
                                                     std::uint64_t) { return true; };
    return operations;
}

std::shared_ptr<host::public_host_runtime_t>
make_session_test_owner (dispatch_options_t dispatch = {})
{
    auto owner = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("session-control-owner"),
        .dispatch = std::move (dispatch),
        .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    owner->configure_session_route_owner (
      [] { return std::make_optional (location_owner_token_t{"session-controller", 11}); });
    return owner;
}

void check_close_during_ingress (bool stop_host)
{
    using namespace std::chrono_literals;
    auto owner = make_session_test_owner ();
    owner->start ();
    const auto local = owner->status ();
    const auto client = zlink::routing_id_t::from ("active-client");
    auto close_calls = std::make_shared<std::atomic_uint> (0);
    auto &sessions = owner->sessions ();
    const auto connection = sessions.open (client.to_hex (), {}, local.routing_id (),
                                           local.lifecycle_generation (), [close_calls] {
                                               ++*close_calls;
                                               return task_t<void> (result_t<void>::success ());
                                           });
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "active-player", 7, 11, "player", "actor-node"};
    const auto [error, binding] = sessions.bind_remote (connection, actor, 1, 17);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    const auto [admitted, ingress] = sessions.admit_inbound (binding);
    ASSERT_EQ (admitted, stateful::stateful_error_t::none);
    ASSERT_TRUE (ingress);
    const protocol::bound_session_close_t request{
      0,
      actor.key,
      actor.object_generation,
      {local.routing_id ().to_bytes (), local.lifecycle_generation (), "session-controller", 11,
       client.to_bytes (), binding.binding_generation}};
    auto terminal = owner->transport ().request_bound_session_close (request, 10s);
    const auto discard = [] (const auto &, const auto &, auto, auto) {};
    ASSERT_TRUE (owner->dispatch_ready (discard).result ());
    ASSERT_FALSE (terminal.await_ready ());
    ASSERT_EQ (host::public_host_runtime_test_access_t::owned_infrastructure_tasks (*owner), 1u);
    if (!stop_host)
        EXPECT_TRUE (sessions.close (connection).closed);
    auto ended = std::make_shared<std::promise<std::chrono::steady_clock::time_point>> ();
    auto closed = ended->get_future ();
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    std::thread shutdown ([owner, ended, deadline] {
        owner->close (deadline);
        ended->set_value (std::chrono::steady_clock::now ());
    });
    const bool finished = closed.wait_until (deadline + 5s) == std::future_status::ready;
    if (finished)
        shutdown.join ();
    else
        shutdown.detach ();
    ASSERT_TRUE (finished);
    EXPECT_LT (closed.get (), deadline);
    const auto result = terminal.result_for (2s);
    ASSERT_TRUE (result);
    EXPECT_FALSE (*result);
    EXPECT_TRUE (ingress->drain->active.empty ());
    EXPECT_EQ (sessions.complete_inbound (*ingress), stateful::stateful_error_t::conflict);
    EXPECT_EQ (close_calls->load (), 0u);
    EXPECT_EQ (owner->pending_operation_count (), 0u);
    EXPECT_EQ (host::public_host_runtime_test_access_t::owned_infrastructure_tasks (*owner), 0u);
}
} // namespace

TEST (FrameworkRelocationSealContract, owner_shutdown_retires_close_waiting_for_ingress)
{
    check_close_during_ingress (true);
}

TEST (FrameworkRelocationSealContract, client_disconnect_retires_close_waiting_for_ingress)
{
    check_close_during_ingress (false);
}

TEST (FrameworkRelocationSealContract, closing_host_limits_infrastructure_drain_to_deadline)
{
    using namespace std::chrono_literals;
    auto owner = make_session_test_owner ();
    owner->start ();
    auto held = host::public_host_runtime_test_access_t::reserve_owned_infrastructure_task (*owner);
    ASSERT_TRUE (held);
    auto ended = std::make_shared<std::promise<void>> ();
    auto closed = ended->get_future ();
    std::thread closing ([owner, ended] {
        owner->close (std::chrono::steady_clock::now () + 100ms);
        ended->set_value ();
    });
    const auto finished = closed.wait_for (10s);
    held.reset ();
    if (finished == std::future_status::ready)
        closing.join ();
    else
        closing.detach ();
    EXPECT_EQ (finished, std::future_status::ready);
}

TEST (FrameworkRelocationSealContract, stale_session_seal_reports_dropped_control)
{
    auto events =
      std::make_shared<zlink::framework::test::telemetry_observations_t<message_flow_event_t>> ();
    dispatch_options_t dispatch;
    dispatch.message_flow (message_flow_log_mode_t::errors);
    detail::dispatch_options_access_t::set_observer_for_tests (
      dispatch, [events] (const message_flow_event_t &event) {
          if (event.outcome == message_flow_outcome_t::dropped)
              events->record (event);
      });
    auto owner = make_session_test_owner (dispatch);
    owner->start ();
    const auto local = owner->status ();
    const auto rid = local.routing_id ().to_bytes ();
    const auto generation = local.lifecycle_generation ();
    const protocol::session_relocation_seal_t seal{
      {81, 82},
      {"coordinator", 7, rid, generation, "store-v1"},
      protocol::pb::RELOCATION_ROLE_SOURCE,
      {"stale-player", 7, rid, generation, 11, 17},
      rid,
      generation,
      "previous-owner",
      9,
      zlink::routing_id_t::from ("session").to_bytes (),
      23,
      rid,
      generation};
    ASSERT_TRUE (
      owner->transport ().mailbox ().try_enqueue (mesh::service_mailbox_record_t::from_parts (
        "session-relocation-seal", mesh::service_mailbox_domain_t::infrastructure,
        zlink::framework::detail::backend::materialize_binding_parts (
          {protocol::encode_session_relocation_seal (seal)}),
        rid, std::nullopt, generation)));
    ASSERT_TRUE (owner->dispatch_ready ([] (const auto &, const auto &, auto, auto) {}).result ());
    host::public_host_runtime_test_access_t::drain_owned_infrastructure_tasks (*owner);
    zlink::framework::test::acknowledge_delivery ();
    const auto drops = events->snapshot ();
    ASSERT_EQ (drops.size (), 1u);
    EXPECT_EQ (drops.front ().reason, message_flow_reason_t::stale_target);
    EXPECT_EQ (drops.front ().packet_name, "sessionRelocationSeal");
    EXPECT_EQ (drops.front ().actor_id, seal.actor.actor_id);
    owner->close ();
}

TEST (FrameworkRelocationSealContract, pending_push_releases_batch_for_another_session)
{
    using namespace std::chrono_literals;
    constexpr std::uint32_t capacity = 4;
    constexpr std::uint32_t count = 6;
    runtime::application_job_queue_t jobs (runtime::application_job_queue_configuration_t{
      application_job_queue_profile_t::balanced, capacity, 1, capacity, 80, 60, 10000});
    auto events =
      std::make_shared<zlink::framework::test::telemetry_observations_t<message_flow_event_t>> ();
    dispatch_options_t options;
    options.message_flow (message_flow_log_mode_t::errors);
    detail::dispatch_options_access_t::set_observer_for_tests (
      options, [events] (const message_flow_event_t &event) {
          if (event.outcome == message_flow_outcome_t::dropped)
              events->record (event);
      });
    auto owner = make_session_test_owner (options);
    auto calls = std::make_shared<std::vector<std::string>> ();
    auto operations = session_test_operations ();
    operations.send = [calls] (const auto &, const auto &, auto frame, auto *) {
        EXPECT_EQ (frame.first.kind (), stream_message_kind_t::send);
        if (frame.first.packet_name () == "RejectedPush")
            throw protocol::service_wire_error_t ("invalid push after binding");
        calls->push_back (std::string (frame.first.packet_name ()));
        return task_t<void> (result_t<void>::success ());
    };
    owner->configure_bound_session_operations (std::move (operations));
    owner->start ();
    const auto remote = zlink::routing_id_t::from ("push-source");
    auto &sessions = owner->sessions ();
    const auto local = owner->status ();
    const auto client_a = zlink::routing_id_t::from ("session-a");
    const auto client_b = zlink::routing_id_t::from ("session-b");
    auto open = [&] (const auto &client) {
        return sessions.open (client.to_hex (), {}, local.routing_id (),
                              local.lifecycle_generation (), [calls, client] {
                                  calls->push_back ("close-" + client.to_string ());
                                  return task_t<void> (result_t<void>::success ());
                              });
    };
    const auto a = open (client_a);
    const auto b = open (client_b);
    const stateful::object_ref_t actor_a{
      stateful::object_kind_t::actor, "player-a", 7, 11, "player", remote.to_string ()};
    const stateful::object_ref_t actor_b{
      stateful::object_kind_t::actor, "player-b", 7, 11, "player", remote.to_string ()};
    ASSERT_EQ (sessions.begin_bind (a, actor_a.key, actor_a.object_generation, 31),
               stateful::stateful_error_t::none);
    ASSERT_EQ (sessions.bind_remote (b, actor_b, 13, 17, {}, 32).first,
               stateful::stateful_error_t::none);
    auto &mailbox = owner->transport ().mailbox ();
    const auto enqueue = [&] (const auto &actor, std::uint64_t binding,
                              std::string packet = "SessionOrder") {
        const stream_header_t header (stream_message_kind_t::send, stream_codec_t::raw,
                                      stream_header_flags_t::none, std::nullopt, packet.c_str ());
        auto encoded =
          stream_runtime_t::encode_frame_message (header, zlink::message_t::from ("{}"));
        ASSERT_TRUE (encoded);
        const protocol::bound_session_send_t send{
          {actor.key, actor.object_generation, remote.to_bytes (), 13, 11, 17}, binding};
        protocol::application_payload_t::multipart_t payload_parts;
        payload_parts.push_back (encoded.value ().copy ());
        auto item = mesh::service_mailbox_record_t::from_parts (
          "one-receive-batch", mesh::service_mailbox_domain_t::application,
          zlink::framework::test::stateful_route_frames (
            send, protocol::application_payload_t::from_parts (std::move (payload_parts))),
          remote.to_bytes (), std::nullopt, 13);
        item.application_permit =
          jobs.try_reserve_supply (runtime::application_job_queue_t::source_kind_t::pausable);
        ASSERT_TRUE (item.application_permit);
        item.application_permit->mark_queued (128);
        ASSERT_TRUE (mailbox.try_enqueue (std::move (item)));
    };
    const auto close = [&] (const auto &actor, const auto &client, std::uint64_t generation,
                            std::chrono::milliseconds timeout) {
        const protocol::bound_session_close_t request{
          0,
          actor.key,
          actor.object_generation,
          {local.routing_id ().to_bytes (), local.lifecycle_generation (), "session-controller", 11,
           client.to_bytes (), generation}};
        auto task = owner->transport ().request_bound_session_close (request, timeout);
        EXPECT_TRUE (
          owner->dispatch_ready ([] (const auto &, const auto &, auto, auto) {}).result ());
        return task;
    };
    std::vector<std::string> expected;
    for (std::uint32_t i = 0; i < count; ++i) {
        expected.push_back ("Pending" + std::to_string (i));
        enqueue (actor_a, 31, expected.back ());
        auto first = mailbox.try_claim (mesh::service_mailbox_domain_t::application, 1, 65536);
        ASSERT_TRUE (first);
        auto pending = host::public_host_runtime_test_access_t::dispatch_claim (*owner, first);
        EXPECT_TRUE (pending.await_ready ());
        EXPECT_EQ (first->outstanding (), 0u);
        EXPECT_EQ (jobs.snapshot ().permits_in_use, 0u);
        EXPECT_EQ (jobs.memory_bytes_in_use (), 0u);
        EXPECT_EQ (jobs.snapshot ().pressure_state,
                   application_job_queue_pressure_state_t::running);
        if (jobs.snapshot ().permits_in_use != 0) {
            sessions.cancel_bind (a, actor_a.key, 31);
            owner->close ();
            return;
        }
    }
    EXPECT_TRUE (calls->empty ());
    {
        enqueue (actor_b, 32);
        protocol::application_payload_t::multipart_t payload_parts;
        payload_parts.push_back (zlink::message_t::from ("ok"));
        auto payload = protocol::application_payload_t::from_parts (std::move (payload_parts));
        auto frame = protocol::encode_service_payload_frame (payload);
        std::vector<zlink::message_t> parts;
        parts.push_back (protocol::encode_route_mesh_send (std::nullopt, payload, frame.size (),
                                                           std::uint64_t{41}));
        parts.push_back (std::move (frame));
        auto request = mesh::service_mailbox_record_t::from_parts (
          "one-receive-batch", mesh::service_mailbox_domain_t::application, std::move (parts),
          remote.to_bytes (), std::uint64_t{41}, 13);
        request.application_permit =
          jobs.try_reserve_supply (runtime::application_job_queue_t::source_kind_t::pausable);
        ASSERT_TRUE (request.application_permit);
        request.application_permit->mark_queued (2);
        ASSERT_TRUE (mailbox.try_enqueue (std::move (request)));
        auto claim = mailbox.try_claim (mesh::service_mailbox_domain_t::application, 2, 65536);
        ASSERT_TRUE (claim);
        ASSERT_EQ (claim->claimed_messages, 2u);
        bool received = false;
        auto dispatch = host::public_host_runtime_test_access_t::dispatch_claim (
          *owner, claim, [&] (const auto &, const auto &record, auto, auto permit) {
              received = record.kind == host::record_kind_t::node_request;
              runtime::handler_entry_t terminal (record.before_application_handler,
                                                 std::move (permit));
          });
        EXPECT_TRUE (dispatch.await_ready ());
        EXPECT_TRUE (received);
        EXPECT_EQ (*calls, (std::vector<std::string>{"SessionOrder"}));
        EXPECT_EQ (jobs.snapshot ().permits_in_use, 0u);
    }
    auto other = close (actor_b, client_b, 32, 5s);
    ASSERT_TRUE (other.result_for (2s).value ());
    EXPECT_EQ (*calls, (std::vector<std::string>{"SessionOrder", "close-session-b"}));
    calls->clear ();
    auto expired = close (actor_a, client_a, 31, 1s);
    ASSERT_FALSE (expired.await_ready ());
    auto timed_out = expired.result_for (3s);
    ASSERT_TRUE (timed_out);
    ASSERT_FALSE (*timed_out);
    EXPECT_EQ (timed_out->error_kind (), framework_error_kind_t::deadline_exceeded);
    auto live = close (actor_a, client_a, 31, 10s);
    ASSERT_FALSE (live.await_ready ());
    EXPECT_TRUE (calls->empty ());
    const auto error = sessions.bind_remote (a, actor_a, 13, 17, {}, 31).first;
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    ASSERT_TRUE (live.result_for (2s).value ());
    expected.push_back ("close-session-a");
    EXPECT_EQ (*calls, expected);

    const auto c = open (zlink::routing_id_t::from ("session-c"));
    const stateful::object_ref_t actor_c{
      stateful::object_kind_t::actor, "player-c", 7, 11, "player", remote.to_string ()};
    ASSERT_EQ (sessions.begin_bind (c, actor_c.key, actor_c.object_generation, 33),
               stateful::stateful_error_t::none);
    enqueue (actor_c, 33, "RejectedPush");
    auto rejected = mailbox.try_claim (mesh::service_mailbox_domain_t::application, 1, 65536);
    ASSERT_TRUE (rejected);
    auto admitted = host::public_host_runtime_test_access_t::dispatch_claim (*owner, rejected);
    ASSERT_TRUE (admitted.await_ready ());
    ASSERT_TRUE (admitted.result ());
    ASSERT_EQ (rejected->outstanding (), 0u);
    ASSERT_EQ (host::public_host_runtime_test_access_t::owned_infrastructure_tasks (*owner), 1u);
    ASSERT_EQ (sessions.bind_remote (c, actor_c, 13, 17, {}, 33).first,
               stateful::stateful_error_t::none);
    // The bind returns before the deferred push finishes on its scheduler.
    host::public_host_runtime_test_access_t::drain_owned_infrastructure_tasks (*owner);
    EXPECT_EQ (host::public_host_runtime_test_access_t::owned_infrastructure_tasks (*owner), 0u);
    EXPECT_EQ (rejected->outstanding (), 0u);
    EXPECT_EQ (*calls, expected);
    enqueue (actor_b, 32);
    auto closing = mailbox.try_claim (mesh::service_mailbox_domain_t::application, 1, 65536);
    ASSERT_TRUE (closing);
    ASSERT_TRUE (
      host::public_host_runtime_test_access_t::dispatch_claim (*owner, closing).result ());
    EXPECT_EQ (closing->outstanding (), 0u);
    zlink::framework::test::acknowledge_delivery ();
    const auto drops = events->snapshot ();
    ASSERT_FALSE (drops.empty ());
    EXPECT_EQ (drops.back ().reason, message_flow_reason_t::shutdown);
    EXPECT_EQ (drops.back ().actor_id, actor_b.key);
    EXPECT_EQ (jobs.snapshot ().permits_in_use, 0u);
    owner->close ();
}

TEST (FrameworkRelocationSealContract, public_actor_push_submits_while_session_route_is_sealed)
{
    const auto actor_node = zlink::routing_id_t::from ("seal-actor-owner");
    const auto actor = actor_ref_access_t::make (node_rid_t::from_string (actor_node.to_string ()),
                                                 "player", "seal-actor", 7, {});
    constexpr std::uint64_t actor_authority_generation = 11;
    constexpr std::uint64_t actor_node_generation = 1;
    constexpr std::uint64_t session_owner_lease_generation = 17;

    // The send callback is held by `session_owner`; it owns its state.
    const auto deliveries = std::make_shared<std::atomic_int> (0);
    const auto delivered = std::make_shared<std::promise<void>> ();
    auto delivery = delivered->get_future ();
    auto session_owner = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("seal-session-owner"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    const auto connection = session_owner->sessions ().open ("seal-session-rid");
    const stateful::object_ref_t session_actor{
      stateful::object_kind_t::actor, "seal-actor", actor.object_generation (),
      actor_authority_generation,     "player",     actor_node.to_string ()};
    const auto [bind_error, binding] = session_owner->sessions ().bind_remote (
      connection, session_actor, actor_node_generation, session_owner_lease_generation);
    ASSERT_EQ (bind_error, stateful::stateful_error_t::none);
    const auto sealed = session_owner->sessions ().seal_remote_route (
      connection.connection_id, binding.binding_generation, session_actor.key,
      session_actor.object_generation, binding.owner_lease_generation);
    ASSERT_EQ (sealed.error, stateful::stateful_error_t::none);

    auto operations = session_test_operations ();
    operations.send = [deliveries, delivered] (const protocol::bound_session_send_t &, const auto &,
                                               auto frame, auto *) {
        if (frame.first.kind () != stream_message_kind_t::send)
            return task_t<void> (result_t<void>::failure (framework_error_kind_t::protocol_error,
                                                          "expected one STREAM frame"));
        deliveries->fetch_add (1, std::memory_order_release);
        delivered->set_value ();
        return task_t<void> (result_t<void>::success ());
    };
    session_owner->configure_bound_session_operations (std::move (operations));

    serializer_registry_t serializers;
    auto actor_state = std::make_shared<actor_gateway_state_t> ();
    actor_state->serializers = &serializers;
    actor_gateway_runtime_t actor_owner (actor_state);
    stream_runtime_t stream_runtime (std::make_shared<stream_runtime_state_t> ());
    const auto actor_owner_generation = actor_node_generation;
    actor_owner.on_bound_session_send (
      [session_owner, &stream_runtime, actor_node, actor_owner_generation,
       actor_authority_generation, session_owner_lease_generation] (
        const actor_ref_t &source_actor, const actor_bound_session_route_t &route,
        const stream_header_t &header, const zlink::message_t &payload,
        std::optional<std::uint8_t> channel) -> task_t<result_t<void>> {
          const auto encoded_frame = stream_runtime.encode_frame (header, payload);
          if (!encoded_frame) {
              co_return result_t<void>::failure (encoded_frame.error_kind (),
                                                 encoded_frame.error ()
                                                   ? encoded_frame.error ()->what ()
                                                   : "bound Session frame encoding failed");
          }
          auto application = protocol::application_payload_t::from_parts (
            protocol::application_payload_t::multipart_t{
              zlink::message_t::from (encoded_frame.value ())});
          const protocol::bound_session_send_t send{
            protocol::actor_route_fence_t{std::string (source_actor.actor_id ().value ()),
                                          source_actor.object_generation (), actor_node.to_bytes (),
                                          actor_owner_generation, actor_authority_generation,
                                          session_owner_lease_generation},
            route.binding_generation, channel};
          auto record = mesh::service_mailbox_record_t::from_parts (
            "bound-session:" + std::string (source_actor.actor_id ().value ()),
            mesh::service_mailbox_domain_t::application,
            zlink::framework::test::stateful_route_frames (send, application),
            actor_node.to_bytes (), std::nullopt, actor_owner_generation);
          if (!session_owner->transport ().mailbox ().try_enqueue (std::move (record))) {
              co_return result_t<void>::failure (framework_error_kind_t::unavailable,
                                                 "Session owner mailbox rejected the bound push");
          }
          const auto noop_dispatch = [] (const host::ready_record_t &,
                                         const host::receive_record_t &,
                                         std::vector<zlink::message_t>, auto) {};
          const auto dispatched = session_owner->dispatch_ready (noop_dispatch).result ();
          if (!dispatched || dispatched.value () != 1) {
              co_return result_t<void>::failure (framework_error_kind_t::unavailable,
                                                 "Session owner did not dispatch the bound push");
          }
          co_return result_t<void>::success ();
      });

    ASSERT_TRUE (actor_owner.record_bound_session_route (
      actor, session_owner->status ().routing_id (), {},
      zlink::routing_id_t::from (connection.connection_id),
      session_owner->status ().lifecycle_generation (), actor_authority_generation,
      session_owner_lease_generation, binding.binding_generation));

    const auto submitted = actor_owner.actor_context (actor)
                             .bound_session ()
                             .send (std::string ("public-push"))
                             .async ()
                             .result ();
    ASSERT_TRUE (submitted);
    EXPECT_EQ (delivery.wait_for (std::chrono::seconds (2)), std::future_status::ready);
    EXPECT_EQ (deliveries->load (std::memory_order_acquire), 1);
}

TEST (FrameworkRelocationSealContract, failed_publication_keeps_owner_binding_and_projections)
{
    auto owner = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("publication-owner"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    const auto actor_node = zlink::routing_id_t::from ("publication-actor");
    const auto actor = actor_ref_access_t::make (node_rid_t::from_string (actor_node.to_string ()),
                                                 "player", "publication-actor", 7, {});
    const stateful::object_ref_t object{
      stateful::object_kind_t::actor, "publication-actor", 7, 11, "mesh", actor_node.to_string ()};
    const auto old_connection = owner->sessions ().open ("old-publication-session");
    const auto [bound, old_binding] =
      owner->sessions ().bind_remote (old_connection, object, 1, 17, {}, 19);
    ASSERT_EQ (bound, stateful::stateful_error_t::none);
    actor_gateway_runtime_t gateway (std::make_shared<actor_gateway_state_t> ());
    ASSERT_TRUE (gateway.record_bound_session_route (
      actor, owner->status ().routing_id (), {},
      zlink::routing_id_t::from (old_connection.connection_id), 1, 11, 17, 19));
    ASSERT_TRUE (gateway.record_session_relay_source (
      actor, zlink::routing_id_t::from (old_connection.connection_id), 19));
    const auto next_connection = owner->sessions ().open ("next-publication-session");
    int bound_frames = 0;
    const auto publish = [&] (const stateful::stream_binding_t &binding) {
        auto transition = gateway.record_bound_session_route_transition (
          actor,
          actor_bound_session_route_t{owner->status ().routing_id (),
                                      zlink::routing_id_t::from (next_connection.connection_id), 7,
                                      1, 11, 17, binding.binding_generation, 0, 0},
          [&] {
              throw std::runtime_error ("bound queue admission failed");
              ++bound_frames;
          });
        return transition ? stateful::stateful_error_t::none : stateful::stateful_error_t::conflict;
    };
    EXPECT_THROW (owner->sessions ().bind_remote (next_connection, object, 1, 17, publish, 23),
                  std::runtime_error);
    EXPECT_EQ (owner->sessions ().current_binding (object.key), old_binding);
    ASSERT_TRUE (gateway.bound_session_route_async (actor).result ().value ());
    EXPECT_EQ (gateway.bound_session_route_async (actor).result ().value ()->binding_generation,
               19u);
    EXPECT_EQ (bound_frames, 0);
    const auto stale = owner->sessions ().bind_remote (
      next_connection, object, 1, 17,
      [&] (const stateful::stream_binding_t &) {
          ++bound_frames;
          return stateful::stateful_error_t::none;
      },
      18);
    EXPECT_EQ (stale.first, stateful::stateful_error_t::conflict);
    EXPECT_EQ (owner->sessions ().current_binding (object.key), old_binding);
    EXPECT_EQ (gateway.bound_session_route_async (actor).result ().value ()->binding_generation,
               19u);
    EXPECT_EQ (bound_frames, 0);
    const auto publish_current = [&] (const stateful::stream_binding_t &current) {
        auto transition = gateway.record_bound_session_route_transition (
          actor,
          actor_bound_session_route_t{owner->status ().routing_id (),
                                      zlink::routing_id_t::from (current.connection.connection_id),
                                      7, 1, 11, 17, current.binding_generation, 0, 0},
          [&] { ++bound_frames; });
        return transition ? stateful::stateful_error_t::none : stateful::stateful_error_t::conflict;
    };
    ASSERT_TRUE (gateway.record_bound_session_route (
      actor, owner->status ().routing_id (), {},
      zlink::routing_id_t::from (old_connection.connection_id), 1, 11, 17, 29));
    auto authoritative =
      owner->sessions ().bind_remote (next_connection, object, 1, 17, publish_current, 23);
    ASSERT_EQ (authoritative.first, stateful::stateful_error_t::conflict);
    EXPECT_EQ (owner->sessions ().current_binding (object.key), old_binding);
    EXPECT_EQ (gateway.bound_session_route_async (actor).result ().value ()->binding_generation,
               29u);
    EXPECT_EQ (bound_frames, 0);
    authoritative =
      owner->sessions ().bind_remote (next_connection, object, 1, 17, publish_current, 31);
    ASSERT_EQ (authoritative.first, stateful::stateful_error_t::none);
    EXPECT_EQ (owner->sessions ().current_binding (object.key)->binding_generation, 31u);
    EXPECT_EQ (gateway.bound_session_route_async (actor).result ().value ()->binding_generation,
               31u);
    EXPECT_EQ (bound_frames, 1);
    ASSERT_TRUE (gateway.record_bound_session_route (
      actor, owner->status ().routing_id (), {},
      zlink::routing_id_t::from (next_connection.connection_id), 1, 11, 17, 45));
    authoritative =
      owner->sessions ().bind_remote (next_connection, object, 1, 17, publish_current, 37);
    ASSERT_EQ (authoritative.first, stateful::stateful_error_t::conflict);
    EXPECT_EQ (owner->sessions ().current_binding (object.key)->binding_generation, 31u);
    EXPECT_EQ (gateway.bound_session_route_async (actor).result ().value ()->binding_generation,
               45u);
    EXPECT_EQ (bound_frames, 1);
    authoritative =
      owner->sessions ().bind_remote (next_connection, object, 1, 17, publish_current, 47);
    ASSERT_EQ (authoritative.first, stateful::stateful_error_t::none);
    EXPECT_EQ (owner->sessions ().current_binding (object.key)->binding_generation, 47u);
    EXPECT_EQ (gateway.bound_session_route_async (actor).result ().value ()->binding_generation,
               47u);
    EXPECT_EQ (bound_frames, 2);
    const auto republished = gateway.record_bound_session_route_transition (
      actor, *gateway.bound_session_route_async (actor).result ().value (),
      [&] { ++bound_frames; });
    ASSERT_TRUE (republished);
    EXPECT_FALSE (republished.value ().changed);
    EXPECT_FALSE (republished.value ().previous);
    EXPECT_EQ (gateway.bound_session_route_async (actor).result ().value ()->binding_generation,
               47u);
    EXPECT_EQ (bound_frames, 3);
}

TEST (FrameworkRelocationSealContract, relay_drain_keeps_seal_until_native_submissions_are_ordered)
{
    auto owner = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("fifo-owner"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    const auto connection = owner->sessions ().open ("fifo-session");
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "fifo-actor", 7, 11, "mesh", "fifo-target"};
    const auto [error, binding] = owner->sessions ().bind_remote (connection, actor, 1, 17);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    const auto seal = owner->sessions ().seal_remote_route (
      connection.connection_id, binding.binding_generation, actor.key, actor.object_generation,
      binding.owner_lease_generation);
    ASSERT_EQ (seal.error, stateful::stateful_error_t::none);
    auto native_submission = std::make_shared<task_completion_source_t<void>> ();
    // The callbacks are held by `owner`; they own their state.
    struct fifo_state_t
    {
        std::promise<void> first_started;
        std::promise<void> last_submitted;
        std::mutex mutex;
        std::vector<std::uint64_t> order;
    };
    const auto fifo = std::make_shared<fifo_state_t> ();
    auto first = fifo->first_started.get_future ();
    auto last = fifo->last_submitted.get_future ();
    auto &mutex = fifo->mutex;
    auto &order = fifo->order;
    const auto retain = [&] {
        return [owner, native_submission,
                fifo] (std::optional<stateful::stream_dispatch_t> dispatch, message_flow_reason_t,
                       std::optional<result_t<void>>) -> task_t<void> {
            if (!dispatch)
                co_return;
            {
                const std::lock_guard lock (fifo->mutex);
                fifo->order.push_back (dispatch->inbound_sequence);
            }
            if (dispatch->inbound_sequence == 1) {
                fifo->first_started.set_value ();
                co_await native_submission->task ();
            }
            EXPECT_EQ (owner->sessions ().complete_inbound (*dispatch),
                       stateful::stateful_error_t::none);
            if (dispatch->inbound_sequence == 3)
                fifo->last_submitted.set_value ();
            co_return;
        };
    };
    for (std::uint64_t sequence : {1u, 2u}) {
        const auto accepted = owner->sessions ().admit_inbound (
          connection.connection_id, binding.binding_generation, actor.key, sequence,
          std::chrono::milliseconds{0}, retain);
        ASSERT_EQ (accepted.first, stateful::stateful_error_t::none);
        ASSERT_FALSE (accepted.second);
    }
    ASSERT_EQ (owner->sessions ().abort_barrier (seal.barrier), stateful::stateful_error_t::none);
    ASSERT_EQ (first.wait_for (std::chrono::seconds{2}), std::future_status::ready);
    EXPECT_TRUE (owner->sessions ().remote_route_sealed (actor.key));
    const auto third =
      owner->sessions ().admit_inbound (connection.connection_id, binding.binding_generation,
                                        actor.key, 3, std::chrono::milliseconds{0}, retain);
    ASSERT_EQ (third.first, stateful::stateful_error_t::none);
    EXPECT_FALSE (third.second);
    native_submission->complete (result_t<void>::success ());
    ASSERT_EQ (last.wait_for (std::chrono::seconds{2}), std::future_status::ready);
    const std::lock_guard lock (mutex);
    EXPECT_EQ (order, (std::vector<std::uint64_t>{1, 2, 3}));
}

TEST (FrameworkRelocationSealContract, terminal_hook_failure_does_not_veto_commit_or_abort_drain)
{
    for (const bool commit : {false, true}) {
        SCOPED_TRACE (commit ? "commit" : "abort");
        auto owner = std::make_shared<host::public_host_runtime_t> (
          host::host_options_t{mesh::raw_mesh_node_options_t{
            .descriptor = test_descriptor ("hook-owner"),
            .runtime_failures =
              std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
        const auto connection = owner->sessions ().open ("hook-session");
        const stateful::object_ref_t actor{
          stateful::object_kind_t::actor, "hook-actor", 7, 11, "mesh", "hook-source"};
        const auto [error, binding] = owner->sessions ().bind_remote (connection, actor, 1, 17);
        ASSERT_EQ (error, stateful::stateful_error_t::none);
        const auto seal = owner->sessions ().seal_remote_route (
          connection.connection_id, binding.binding_generation, actor.key, actor.object_generation,
          binding.owner_lease_generation);
        ASSERT_EQ (seal.error, stateful::stateful_error_t::none);
        // The callbacks are held by `owner`; they own the promises.
        const auto delivered = std::make_shared<std::promise<void>> ();
        auto delivery = delivered->get_future ();
        const auto later_delivered = std::make_shared<std::promise<void>> ();
        auto later_delivery = later_delivered->get_future ();
        const auto retain = [&] {
            return [owner, delivered, later_delivered] (
                     std::optional<stateful::stream_dispatch_t> dispatch, message_flow_reason_t,
                     std::optional<result_t<void>>) -> task_t<void> {
                if (dispatch) {
                    EXPECT_EQ (owner->sessions ().complete_inbound (*dispatch),
                               stateful::stateful_error_t::none);
                    if (dispatch->inbound_sequence == 1)
                        delivered->set_value ();
                    else
                        later_delivered->set_value ();
                }
                co_return;
            };
        };
        const auto accepted =
          owner->sessions ().admit_inbound (connection.connection_id, binding.binding_generation,
                                            actor.key, 1, std::chrono::milliseconds{0}, retain);
        ASSERT_EQ (accepted.first, stateful::stateful_error_t::none);
        ASSERT_FALSE (accepted.second);
        const auto throwing_hook = [] (const stateful::stream_route_admission_t &) -> bool {
            throw std::runtime_error ("terminal projection failed");
        };
        if (commit) {
            auto target = actor;
            target.node_id = "hook-target";
            target.authority_owner_generation = 13;
            EXPECT_THROW (owner->sessions ().commit_remote_route (
                            connection.connection_id, binding.binding_generation, actor.key, 7,
                            target, 2, 19, throwing_hook),
                          std::runtime_error);
            EXPECT_EQ (owner->sessions ().current_binding (actor.key)->actor, target);
        } else {
            EXPECT_THROW (owner->sessions ().acknowledge_remote_abort (connection.connection_id,
                                                                       binding.binding_generation,
                                                                       actor.key, 7, throwing_hook),
                          std::runtime_error);
            EXPECT_EQ (owner->sessions ().current_binding (actor.key)->actor, actor);
        }
        EXPECT_EQ (delivery.wait_for (std::chrono::seconds{2}), std::future_status::ready);
        // Empty FIFO release runs in the following registry lane turn.
        const auto later =
          owner->sessions ().admit_inbound (connection.connection_id, binding.binding_generation,
                                            actor.key, 2, std::chrono::milliseconds{0}, retain);
        EXPECT_EQ (later.first, stateful::stateful_error_t::none);
        if (later.second)
            EXPECT_EQ (owner->sessions ().complete_inbound (*later.second),
                       stateful::stateful_error_t::none);
        else
            EXPECT_EQ (later_delivery.wait_for (std::chrono::seconds{2}),
                       std::future_status::ready);
        // Cleanup also breaks the intentional owner retention in a failing red run.
        owner->sessions ().close (connection);
    }
}

TEST (FrameworkRelocationSealContract, drain_failure_only_settles_failed_actor_with_original_reason)
{
    auto owner = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("failed-drain-owner"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    const auto connection = owner->sessions ().open ("failed-drain-session");
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "failed-drain-actor", 7, 11, "mesh", "failed-drain-target"};
    auto other_actor = actor;
    other_actor.key = "other-held-actor";
    const auto [error, binding] = owner->sessions ().bind_remote (connection, actor, 1, 17);
    const auto [other_error, other] =
      owner->sessions ().bind_remote (connection, other_actor, 1, 17);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    ASSERT_EQ (other_error, stateful::stateful_error_t::none);
    const auto seal =
      owner->sessions ().seal_remote_route (connection.connection_id, binding.binding_generation,
                                            actor.key, 7, binding.owner_lease_generation);
    const auto other_seal =
      owner->sessions ().seal_remote_route (connection.connection_id, other.binding_generation,
                                            other_actor.key, 7, other.owner_lease_generation);
    auto failure = std::make_shared<task_completion_source_t<void>> ();
    // The callbacks are held by `owner`; they own the promises.
    const auto settled = std::make_shared<std::promise<message_flow_reason_t>> ();
    auto settlement = settled->get_future ();
    const auto other_delivered = std::make_shared<std::promise<bool>> ();
    auto other_delivery = other_delivered->get_future ();
    const auto retain = [&] {
        return
          [owner, failure, settled] (std::optional<stateful::stream_dispatch_t> dispatch,
                                     message_flow_reason_t reason, auto... errors) -> task_t<void> {
              if constexpr (sizeof...(errors) != 0) {
                  if (std::get<0> (std::tuple{errors...}))
                      co_return;
              }
              if (!dispatch) {
                  settled->set_value (reason);
                  co_return;
              }
              // Production relay's ingress guard completes this same active record.
              EXPECT_EQ (owner->sessions ().complete_inbound (*dispatch),
                         stateful::stateful_error_t::none);
              co_await failure->task ();
          };
    };
    for (std::uint64_t sequence : {1u, 2u})
        ASSERT_EQ (owner->sessions ()
                     .admit_inbound (connection.connection_id, binding.binding_generation,
                                     actor.key, sequence, std::chrono::milliseconds{0}, retain)
                     .first,
                   stateful::stateful_error_t::none);
    ASSERT_EQ (owner->sessions ()
                 .admit_inbound (connection.connection_id, other.binding_generation,
                                 other_actor.key, 1, std::chrono::milliseconds{0},
                                 [&] {
                                     return [owner, other_delivered] (
                                              std::optional<stateful::stream_dispatch_t> dispatch,
                                              message_flow_reason_t, auto...) -> task_t<void> {
                                         if (dispatch)
                                             (void) owner->sessions ().complete_inbound (*dispatch);
                                         other_delivered->set_value (dispatch.has_value ());
                                         co_return;
                                     };
                                 })
                 .first,
               stateful::stateful_error_t::none);
    ASSERT_EQ (owner->sessions ().abort_barrier (seal.barrier), stateful::stateful_error_t::none);
    failure->complete (
      result_t<void>::failure (framework_error_kind_t::unavailable, "relay route unavailable"));
    ASSERT_EQ (settlement.wait_for (std::chrono::seconds{2}), std::future_status::ready);
    EXPECT_EQ (settlement.get (), message_flow_reason_t::stale_target);
    EXPECT_FALSE (owner->sessions ().remote_route_sealed (actor.key));
    EXPECT_EQ (other_delivery.wait_for (std::chrono::milliseconds{50}),
               std::future_status::timeout);
    EXPECT_TRUE (owner->sessions ().remote_route_sealed (other_actor.key));
    ASSERT_EQ (owner->sessions ().abort_barrier (other_seal.barrier),
               stateful::stateful_error_t::none);
    ASSERT_EQ (other_delivery.wait_for (std::chrono::seconds{2}), std::future_status::ready);
    EXPECT_TRUE (other_delivery.get ());
}

TEST (FrameworkRelocationSealContract,
      settlement_callback_failure_reports_once_without_second_settlement)
{
    // The settlement callback is held by `owner` and the error observer by `state->options`; each
    // owns its state. The observer state is separate so state and options do not form a cycle.
    struct report_state_t
    {
        std::vector<message_dispatch_error_event_t> errors;
        std::promise<void> reported;
    };
    struct settlement_state_t
    {
        dispatch_options_t options;
        int settlements = 0;
    };
    const auto reports = std::make_shared<report_state_t> ();
    const auto state = std::make_shared<settlement_state_t> ();
    state->options.message_flow (message_flow_log_mode_t::normal);
    auto &errors = reports->errors;
    auto report = reports->reported.get_future ();
    dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      state->options, [reports] (const auto &event) {
          reports->errors.push_back (event);
          reports->reported.set_value ();
      });
    auto owner = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("settlement-owner"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    const auto connection = owner->sessions ().open ("settlement-session");
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "settlement-actor", 7, 11, "mesh", "settlement-target"};
    const auto [error, binding] = owner->sessions ().bind_remote (connection, actor, 1, 17);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    const auto seal =
      owner->sessions ().seal_remote_route (connection.connection_id, binding.binding_generation,
                                            actor.key, 7, binding.owner_lease_generation);
    ASSERT_EQ (seal.error, stateful::stateful_error_t::none);
    auto completion = std::make_shared<task_completion_source_t<void>> ();
    const auto retain = [&] {
        return [owner, completion, state] (std::optional<stateful::stream_dispatch_t> dispatch,
                                           message_flow_reason_t reason,
                                           auto... failures) -> task_t<void> {
            if constexpr (sizeof...(failures) != 0) {
                if (auto failed = std::get<0> (std::tuple{failures...})) {
                    dispatch_error_reporter_t (state->options).report_lazy ([&] {
                        message_dispatch_error_event_t event{};
                        event.surface = dispatch_error_surface_t::stream_session;
                        event.reason = dispatch_reason_from_error (failed->error ());
                        event.exception = std::make_exception_ptr (*failed->error ());
                        return event;
                    });
                    co_return;
                }
            }
            EXPECT_FALSE (dispatch);
            EXPECT_EQ (reason, message_flow_reason_t::target_closed);
            ++state->settlements;
            co_await completion->task ();
        };
    };
    ASSERT_EQ (owner->sessions ()
                 .admit_inbound (connection.connection_id, binding.binding_generation, actor.key, 1,
                                 std::chrono::milliseconds{0}, retain)
                 .first,
               stateful::stateful_error_t::none);
    ASSERT_TRUE (owner->sessions ().close (connection));
    // Existing observer throws here when no scheduler is installed; some schedulers swallow it.
    try {
        completion->complete (result_t<void>::failure (framework_error_kind_t::unavailable,
                                                       "settlement delivery failed"));
    }
    catch (const framework_exception_t &) {
    }
    EXPECT_EQ (state->settlements, 1);
    ASSERT_EQ (report.wait_for (std::chrono::seconds{2}), std::future_status::ready);
    ASSERT_EQ (errors.size (), 1u);
    EXPECT_EQ (errors.front ().error_message, "settlement delivery failed");
}

TEST (FrameworkRelocationSealContract, old_drain_failure_preserves_new_binding_seal)
{
    auto owner = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("rebound-drain-owner"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "rebound-drain-actor", 7, 11, "mesh", "rebound-drain-target"};
    const auto first_connection = owner->sessions ().open ("first-drain-session");
    const auto [error, first_binding] =
      owner->sessions ().bind_remote (first_connection, actor, 1, 17);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    const auto first_seal = owner->sessions ().seal_remote_route (
      first_connection.connection_id, first_binding.binding_generation, actor.key, 7,
      first_binding.owner_lease_generation);
    auto failure = std::make_shared<task_completion_source_t<void>> ();
    // The callbacks are held by `owner`; they own the promises.
    const auto started = std::make_shared<std::promise<void>> ();
    const auto reported = std::make_shared<std::promise<void>> ();
    auto start = started->get_future ();
    auto report = reported->get_future ();
    ASSERT_EQ (owner->sessions ()
                 .admit_inbound (first_connection.connection_id, first_binding.binding_generation,
                                 actor.key, 1, std::chrono::milliseconds{0},
                                 [&] {
                                     return
                                       [owner, failure, started, reported] (
                                         std::optional<stateful::stream_dispatch_t> dispatch,
                                         message_flow_reason_t,
                                         std::optional<result_t<void>> failed) -> task_t<void> {
                                           if (failed) {
                                               reported->set_value ();
                                               co_return;
                                           }
                                           EXPECT_TRUE (dispatch);
                                           if (!dispatch)
                                               co_return;
                                           (void) owner->sessions ().complete_inbound (*dispatch);
                                           started->set_value ();
                                           co_await failure->task ();
                                       };
                                 })
                 .first,
               stateful::stateful_error_t::none);
    ASSERT_EQ (owner->sessions ().abort_barrier (first_seal.barrier),
               stateful::stateful_error_t::none);
    ASSERT_EQ (start.wait_for (std::chrono::seconds{2}), std::future_status::ready);
    const auto next_connection = owner->sessions ().open ("next-drain-session");
    const auto [next_error, next_binding] =
      owner->sessions ().bind_remote (next_connection, actor, 1, 17);
    ASSERT_EQ (next_error, stateful::stateful_error_t::none);
    const auto next_seal = owner->sessions ().seal_remote_route (
      next_connection.connection_id, next_binding.binding_generation, actor.key, 7,
      next_binding.owner_lease_generation);
    ASSERT_EQ (next_seal.error, stateful::stateful_error_t::none);
    const auto delivered = std::make_shared<std::promise<bool>> ();
    auto delivery = delivered->get_future ();
    ASSERT_EQ (owner->sessions ()
                 .admit_inbound (next_connection.connection_id, next_binding.binding_generation,
                                 actor.key, 1, std::chrono::milliseconds{0},
                                 [&] {
                                     return [owner, delivered] (
                                              std::optional<stateful::stream_dispatch_t> dispatch,
                                              message_flow_reason_t,
                                              std::optional<result_t<void>>) -> task_t<void> {
                                         if (dispatch)
                                             (void) owner->sessions ().complete_inbound (*dispatch);
                                         delivered->set_value (dispatch.has_value ());
                                         co_return;
                                     };
                                 })
                 .first,
               stateful::stateful_error_t::none);
    failure->complete (
      result_t<void>::failure (framework_error_kind_t::unavailable, "old drain failed"));
    ASSERT_EQ (report.wait_for (std::chrono::seconds{2}), std::future_status::ready);
    EXPECT_EQ (delivery.wait_for (std::chrono::milliseconds{50}), std::future_status::timeout);
    EXPECT_TRUE (owner->sessions ().remote_route_sealed (actor.key));
    ASSERT_EQ (owner->sessions ().abort_barrier (next_seal.barrier),
               stateful::stateful_error_t::none);
    ASSERT_EQ (delivery.wait_for (std::chrono::seconds{2}), std::future_status::ready);
    EXPECT_TRUE (delivery.get ());
}

TEST (FrameworkRelocationSealContract, session_seal_ack_precedes_source_dispatch_stop)
{
    stateful::stateful_object_runtime_t objects;
    objects.replace_placement_candidates ({{.mesh_name = "mesh",
                                            .node_id = "node-a",
                                            .stable_types = {"actor", "spot"},
                                            .weight = 100,
                                            .active_capacity = 100,
                                            .pending_capacity = 100}});
    std::vector<stateful::object_ref_t> participants;
    for (const auto kind : {stateful::object_kind_t::actor, stateful::object_kind_t::user_spot}) {
        const bool actor = kind == stateful::object_kind_t::actor;
        const auto created = objects.begin_create ({.kind = kind,
                                                    .key = actor ? "seal-actor" : "seal-spot",
                                                    .stable_type = actor ? "actor" : "spot",
                                                    .mesh_name = std::string ("mesh"),
                                                    .exclusive = true});
        ASSERT_EQ (created.status, stateful::create_status_t::reserved);
        ASSERT_EQ (objects.commit_create (created.attempt), stateful::stateful_error_t::none);
        participants.push_back (created.object);
        ASSERT_EQ (objects.enqueue (created.object, stateful::turn_domain_t::application, {1, {1}}),
                   stateful::stateful_error_t::none);
    }

    std::promise<void> seal_requested;
    auto requested = seal_requested.get_future ();
    std::promise<void> acknowledge_session_seal;
    auto acknowledgement = acknowledge_session_seal.get_future ();
    stateful::aggregate_relocation_seal_attempt_t result;
    std::thread source ([&] {
        result = objects
                   .try_seal_relocation_aggregate (participants, {},
                                                   [&] () -> task_t<bool> {
                                                       seal_requested.set_value ();
                                                       acknowledgement.get ();
                                                       co_return result_t<bool>::success (true);
                                                   })
                   .result ()
                   .value ();
    });
    requested.get ();
    // Command 43 has not acknowledged the Session seal. Both source lanes
    // must still execute work accepted before the relocation request.
    for (const auto &participant : participants) {
        const auto [error, claim] =
          objects.try_claim (participant, stateful::turn_domain_t::application);
        EXPECT_EQ (error, stateful::stateful_error_t::none);
        EXPECT_TRUE (claim);
        if (claim) {
            EXPECT_EQ (claim->sequence, 1u);
            EXPECT_EQ (objects.complete_claim (participant, stateful::turn_domain_t::application),
                       stateful::stateful_error_t::none);
        }
        EXPECT_EQ (objects.enqueue (participant, stateful::turn_domain_t::application, {2, {2}}),
                   stateful::stateful_error_t::none);
    }
    acknowledge_session_seal.set_value ();
    source.join ();

    ASSERT_EQ (result.error, stateful::stateful_error_t::none);
    ASSERT_EQ (result.seal.participants.size (), participants.size ());
    for (std::size_t index = 0; index != participants.size (); ++index) {
        const auto &pending = result.seal.participants[index].pending_application;
        ASSERT_EQ (pending.size (), 1u);
        EXPECT_EQ (pending.front ().sequence, 2u);
        const auto [error, claim] =
          objects.try_claim (participants[index], stateful::turn_domain_t::application);
        EXPECT_EQ (error, stateful::stateful_error_t::moving);
        EXPECT_FALSE (claim);
    }
    EXPECT_EQ (objects.abort_relocation_before_cutover (result.seal.token).result ().value (),
               stateful::stateful_error_t::none);

    const auto refused = objects
                           .try_seal_relocation_aggregate (
                             participants, {}, [] () -> task_t<bool> { co_return false; })
                           .result ()
                           .value ();
    EXPECT_EQ (refused.error, stateful::stateful_error_t::conflict);
    for (const auto &participant : participants) {
        const auto [error, claim] =
          objects.try_claim (participant, stateful::turn_domain_t::application);
        EXPECT_EQ (error, stateful::stateful_error_t::none);
        ASSERT_TRUE (claim);
        EXPECT_EQ (claim->sequence, 2u);
        EXPECT_EQ (objects.complete_claim (participant, stateful::turn_domain_t::application),
                   stateful::stateful_error_t::none);
    }

    // The Session request can suspend after submission. Its participant set
    // must remain the submitted set even if the caller releases its input.
    const auto submitted = participants;
    task_completion_source_t<void> session_ack;
    const std::function<task_t<bool> ()> seal_sessions = [&] () -> task_t<bool> {
        co_await session_ack.task ();
        co_return true;
    };
    auto pending = objects.try_seal_relocation_aggregate (participants, {}, seal_sessions);
    EXPECT_FALSE (pending.await_ready ());
    participants.clear ();
    (void) session_ack.complete (result_t<void>::success ());
    const auto captured = pending.result ().value ();
    EXPECT_EQ (captured.error, stateful::stateful_error_t::none);
    EXPECT_EQ (captured.seal.participants.size (), submitted.size ());
    for (const auto &participant : submitted) {
        const auto [error, claim] =
          objects.try_claim (participant, stateful::turn_domain_t::application);
        EXPECT_EQ (error, stateful::stateful_error_t::moving);
        EXPECT_FALSE (claim);
    }
    EXPECT_EQ (objects.abort_relocation_before_cutover (captured.seal.token).result ().value (),
               stateful::stateful_error_t::none);
}

TEST (FrameworkRelocationSealContract, bound_session_close_compares_the_current_descriptor_identity)
{
    // Session-Actor binding §4: the Session owner identity is the host's descriptor
    // (OwnerId, LeaseGeneration). The receiving Session owner compares command 54
    // with its current values exactly.
    auto session_owner = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("close-session-owner"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    const location_owner_token_t descriptor_owner{"session-host-7f3a", 6};
    session_owner->configure_session_route_owner (
      [descriptor_owner] { return std::optional<location_owner_token_t> (descriptor_owner); });
    std::atomic_int physical_closes = 0;
    const auto session_rid = zlink::routing_id_t::from ("close-session-rid");
    const auto connection =
      session_owner->sessions ().open (session_rid.to_hex (), {}, {}, 0, [&] () -> task_t<void> {
          physical_closes.fetch_add (1, std::memory_order_relaxed);
          co_return;
      });
    const stateful::object_ref_t session_actor{
      stateful::object_kind_t::actor, "close-actor", 7, 11, "player", "close-actor-owner"};
    const auto [bind_error, binding] =
      session_owner->sessions ().bind_remote (connection, session_actor, 1, 17);
    ASSERT_EQ (bind_error, stateful::stateful_error_t::none);
    const auto local = session_owner->status ();
    const auto close = [&] (std::string owner_id, std::uint64_t lease_generation) {
        const protocol::bound_session_close_t request{
          23,
          session_actor.key,
          session_actor.object_generation,
          {local.routing_id ().to_bytes (), local.lifecycle_generation (), std::move (owner_id),
           lease_generation, session_rid.to_bytes (), binding.binding_generation}};
        ASSERT_TRUE (session_owner->transport ().mailbox ().try_enqueue (
          mesh::service_mailbox_record_t::from_parts (
            "bound-session-close", mesh::service_mailbox_domain_t::infrastructure,
            zlink::framework::detail::backend::materialize_binding_parts (
              {protocol::encode_bound_session_close (request)}),
            zlink::routing_id_t::from ("close-actor-owner").to_bytes (), std::nullopt, 1)));
        const auto noop_dispatch = [] (const host::ready_record_t &, const host::receive_record_t &,
                                       std::vector<zlink::message_t>, auto) {};
        (void) session_owner->dispatch_ready (noop_dispatch).result ();
    };

    close ("session-host-other", 6);
    close ("session-host-7f3a", local.lifecycle_generation ());
    EXPECT_EQ (physical_closes.load (std::memory_order_relaxed), 0);
    close ("session-host-7f3a", 6);
    const auto close_deadline = std::chrono::steady_clock::now () + std::chrono::seconds (2);
    while (physical_closes.load (std::memory_order_relaxed) == 0
           && std::chrono::steady_clock::now () < close_deadline)
        std::this_thread::yield ();
    EXPECT_EQ (physical_closes.load (std::memory_order_relaxed), 1);
}
