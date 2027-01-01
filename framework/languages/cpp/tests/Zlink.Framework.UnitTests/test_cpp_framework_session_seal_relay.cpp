/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/host/app_test_access.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "../support/telemetry_observation.hpp"

#include "../support/runtime_failure_fixture.hpp"
#include "../support/stream_wire_peer.hpp"

#include <zlink/framework.hpp>

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/host/app_test_access.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/streams/stream_header_codec.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <atomic>
#include <condition_variable>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace
{

using namespace zlink::framework;
using namespace zlink::framework::detail;
using namespace std::chrono_literals;
namespace stateful = zlink::framework::runtime::stateful;

struct started_service_t final : hosted_service_t
{
    std::promise<void> &started;
    explicit started_service_t (std::promise<void> &value) : started (value) {}
    task_t<void> start (service_provider_t &) override
    {
        started.set_value ();
        co_return;
    }
    void stop () noexcept override {}
};

struct running_app_t
{
    app_t &app;
    std::promise<void> started;
    std::future<void> ready;
    std::thread thread;

    explicit running_app_t (app_t &value) : app (value), ready (started.get_future ())
    {
        app.add_hosted_service (std::make_unique<started_service_t> (started));
        thread = std::thread ([this] {
            const char *arguments[] = {"session-seal-relay"};
            app.run (1, const_cast<char **> (arguments));
        });
    }

    ~running_app_t ()
    {
        app.stop ();
        thread.join ();
    }
};

struct dispatch_loop_t
{
    zlink::framework::runtime::host::public_host_runtime_t &owner;
    std::atomic<bool> stopped{false};
    std::thread thread;

    template <typename Dispatch, typename Progress>
    dispatch_loop_t (zlink::framework::runtime::host::public_host_runtime_t &value,
                     Dispatch dispatch,
                     Progress progress) :
        owner (value), thread ([this, dispatch, progress] {
            while (!stopped.load ()) {
                const auto result = owner.dispatch_ready (dispatch).result ();
                EXPECT_TRUE (result);
                if (!result)
                    return;
                progress ();
                (void) owner.wait_for_dispatch_activity (2s, true, std::nullopt);
            }
        })
    {
    }

    ~dispatch_loop_t ()
    {
        stopped.store (true);
        owner.signal_dispatch_activity ();
        thread.join ();
    }
};

void verify_relay_seal (bool close_owner, bool request_timeout = false)
{
    // Late observer events may outlive this scope, so the observer owns the state.
    struct events_state_t
    {
        std::mutex mutex;
        std::condition_variable changed;
        std::vector<message_flow_event_t> events;
    };
    const auto events_state = std::make_shared<events_state_t> ();
    auto &events_mutex = events_state->mutex;
    auto &events_changed = events_state->changed;
    auto &events = events_state->events;
    const auto owner_rid = zlink::routing_id_t::from ("seal-relay-owner");
    auto app = app_t::create ();
    app.logging ()
      .use_file (close_owner       ? "seal-retention-close.flow"
                 : request_timeout ? "seal-retention-request.flow"
                                   : "seal-retention-one-way.flow")
      .set_min_level (log_level_t::debug);
    app.set_message_flow_mode (message_flow_log_mode_t::normal);
    app.add_zlink_framework ([&] (zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.add_route_mesh ("seal-relay-mesh")
          .set_object_role (object_role_t::none)
          .set_routing_id (owner_rid)
          .listen ("tcp://127.0.0.1:0");
        // The drop carries the relayed flow only while flow tracing is on
        // (04-flow-correlation section 4: Normal and Detailed).
        options.configure_dispatch ().message_flow (message_flow_log_mode_t::normal);
        dispatch_options_access_t::set_observer_for_tests (
          options.configure_dispatch (), [events_state] (const message_flow_event_t &event) {
              const std::lock_guard lock (events_state->mutex);
              events_state->events.push_back (event);
              events_state->changed.notify_all ();
          });
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &gateway = provider.get_required<actor_gateway_runtime_t> ();
    const auto registration =
      mesh_node_runtime_t::registrations (app.advanced ().zlink ()).front ();
    spot_node_runtime_t spots (registration->spot_state);
    running_app_t running (app);
    ASSERT_EQ (running.ready.wait_for (2s), std::future_status::ready);
    auto native = spots.native_node ();
    ASSERT_TRUE (native);

    const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("seal-relay-target"),
                                                 "player", "seal-relay-actor", 7, {});
    const stateful::object_ref_t actor_object{stateful::object_kind_t::actor,
                                              "seal-relay-actor",
                                              7,
                                              11,
                                              "seal-relay-mesh",
                                              "seal-relay-target"};
    const auto session_rid = zlink::routing_id_t::from ("seal-relay-session");
    auto &sessions = native->sessions ();
    const auto connection = sessions.open (session_rid.to_hex ());
    const auto [error, binding] = sessions.bind_remote (connection, actor_object, 13, 17);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    auto manager = gateway.manager ();
    const auto bound_result = manager.bind (actor).async ().result ();
    ASSERT_TRUE (bound_result);
    auto bound = bound_result.value ();
    auto *mesh_host = app_test_access_t::mesh_host (app);
    ASSERT_NE (nullptr, mesh_host);
    ASSERT_FALSE (mesh_host->nodes ().empty ());
    const auto mesh_node = mesh_host->nodes ().front ();
    const auto session_registry =
      std::shared_ptr<stateful::stream_session_registry_t> (native, &native->sessions ());
    ASSERT_TRUE (gateway.record_bound_session_route_transition (
      actor, actor_bound_session_route_t{owner_rid,
                                         session_rid,
                                         actor.object_generation (),
                                         1,
                                         11,
                                         17,
                                         binding.binding_generation,
                                         0,
                                         0,
                                         false,
                                         {},
                                         0,
                                         "seal-relay-mesh",
                                         mesh_node,
                                         session_registry}));
    ASSERT_TRUE (
      gateway.record_session_relay_source (actor, session_rid, binding.binding_generation));
    const auto seal = sessions.seal_remote_route (
      connection.connection_id, binding.binding_generation, actor_object.key,
      actor_object.object_generation, binding.owner_lease_generation);
    ASSERT_EQ (seal.error, stateful::stateful_error_t::none);

    std::optional<session_actor_t> other_bound;
    stateful::stream_barrier_t other_barrier;
    if (!close_owner && !request_timeout) {
        const auto other_actor = actor_ref_access_t::make (
          node_rid_t::from_string ("seal-relay-target"), "player", "seal-other-actor", 7, {});
        auto other_object = actor_object;
        other_object.key = "seal-other-actor";
        const auto [other_error, other_binding] =
          sessions.bind_remote (connection, other_object, 13, 17);
        ASSERT_EQ (other_error, stateful::stateful_error_t::none);
        const auto other = manager.bind (other_actor).async ().result ();
        ASSERT_TRUE (other);
        other_bound = other.value ();
        ASSERT_TRUE (gateway.record_bound_session_route_transition (
          other_actor, actor_bound_session_route_t{owner_rid,
                                                   session_rid,
                                                   other_actor.object_generation (),
                                                   1,
                                                   11,
                                                   17,
                                                   other_binding.binding_generation,
                                                   0,
                                                   0,
                                                   false,
                                                   {},
                                                   0,
                                                   "seal-relay-mesh",
                                                   mesh_node,
                                                   session_registry}));
        ASSERT_TRUE (gateway.record_session_relay_source (other_actor, session_rid,
                                                          other_binding.binding_generation));
        const auto other_seal = sessions.seal_remote_route (
          connection.connection_id, other_binding.binding_generation, other_object.key,
          other_object.object_generation, other_binding.owner_lease_generation);
        ASSERT_EQ (other_seal.error, stateful::stateful_error_t::none);
        other_barrier = other_seal.barrier;
        ASSERT_TRUE (
          other_bound
            ->relay ("OtherSealRelay", zlink::framework::message_t::from (std::string ("other")))
            .result ());
    }

    auto completed = std::async (std::launch::async, [bound, request_timeout] () mutable {
        detail::stream_header_t header (request_timeout ? detail::stream_message_kind_t::request
                                                        : detail::stream_message_kind_t::send,
                                        stream_codec_t::json, detail::stream_header_flags_t::none,
                                        request_timeout ? std::optional<std::uint32_t>{17}
                                                        : std::nullopt,
                                        request_timeout ? "SealRequest" : "SealRelay");
        header.with_flow ("0199a500-0000-7000-8000-000000000001", flow_origin_t::inbound);
        header.with_correlation_id ("seal-correlation");
        const detail::stream_relay_dispatch_scope_t scope (header);
        if (request_timeout) {
            const auto reply =
              bound.relay_request (zlink::framework::message_t::from (std::string ("payload")))
                .timeout (50ms)
                .async ()
                .result ();
            return reply ? result_t<void>::success ()
                         : result_t<void>::failure (reply.error_kind (), reply.error ()->what ());
        }
        auto relay = bound.relay (zlink::framework::message_t::from (std::string ("payload")));
        return relay.result ();
    });
    const auto before_release = completed.wait_for (2s);
    EXPECT_EQ (before_release, std::future_status::ready)
      << "one-way relay must complete at Session owner seal retention admission";
    if (request_timeout) {
        const auto next =
          bound.relay ("AfterExpired", zlink::framework::message_t::from (std::string ("next")))
            .result ();
        ASSERT_TRUE (next) << "next relay must be accepted on the same sealed binding";
    }
    if (!close_owner && !request_timeout)
        ASSERT_TRUE (
          bound
            .relay ("SealRelaySecond", zlink::framework::message_t::from (std::string ("second")))
            .result ());
    if (close_owner) {
        ASSERT_TRUE (sessions.close_remote_route_seal (seal.barrier));
        // The transport callback is absent, so ordinary disconnect cleanup is still pending.
        EXPECT_EQ (sessions.begin_bind (connection, "late-bind", 7, 19),
                   stateful::stateful_error_t::conflict);
        EXPECT_FALSE (
          bound.relay ("LateSend", zlink::framework::message_t::from (std::string ("late")))
            .result ());
        detail::stream_header_t late_request (
          detail::stream_message_kind_t::request, stream_codec_t::json,
          detail::stream_header_flags_t::none, 19, "LateRequest");
        const detail::stream_relay_dispatch_scope_t scope (late_request);
        const auto rejected =
          bound.relay_request (zlink::framework::message_t::from (std::string ("late")))
            .timeout (2s)
            .async ()
            .result ();
        EXPECT_FALSE (rejected);
        EXPECT_NE (rejected.error_kind (), framework_error_kind_t::deadline_exceeded);
        EXPECT_TRUE (sessions.close (connection));
    } else
        EXPECT_EQ (sessions.abort_barrier (seal.barrier), stateful::stateful_error_t::none);
    const auto expect_source_accepted_twice = [&] (std::chrono::steady_clock::time_point deadline) {
        // A drop precedes the drain's final lane turn that releases the seal.
        while (sessions.remote_route_sealed (actor_object.key)
               && std::chrono::steady_clock::now () < deadline)
            std::this_thread::yield ();
        ASSERT_FALSE (sessions.remote_route_sealed (actor_object.key));
        const auto observed = sessions.seal_remote_route (
          connection.connection_id, binding.binding_generation, actor_object.key,
          actor_object.object_generation, binding.owner_lease_generation);
        ASSERT_EQ (observed.error, stateful::stateful_error_t::none);
        EXPECT_EQ (observed.last_accepted_sequence, 2u);
        EXPECT_TRUE (sessions.remote_route_seal_ready (observed.barrier));
        EXPECT_EQ (sessions.abort_barrier (observed.barrier), stateful::stateful_error_t::none);
    };
    ASSERT_EQ (completed.wait_for (2s), std::future_status::ready);
    const auto terminal = completed.get ();
    if (request_timeout) {
        EXPECT_FALSE (terminal);
        EXPECT_EQ (terminal.error_kind (), framework_error_kind_t::deadline_exceeded);
        EXPECT_EQ (native->pending_operation_count (), 0u);
        const auto deadline = std::chrono::steady_clock::now () + 2s;
        std::unique_lock lock (events_mutex);
        ASSERT_TRUE (events_changed.wait_until (lock, deadline, [&] {
            return std::any_of (events.begin (), events.end (), [] (const auto &event) {
                return event.packet_name == "AfterExpired"
                       && event.outcome == message_flow_outcome_t::dropped;
            });
        }));
        lock.unlock ();
        ASSERT_TRUE (gateway.bound_session_route_async (actor).result ().value ());
        expect_source_accepted_twice (deadline);
        EXPECT_EQ (native->pending_operation_count (), 0u);
    } else {
        EXPECT_TRUE (terminal) << "delivery failure must not change accepted caller completion";
    }
    if (other_bound) {
        const auto deadline = std::chrono::steady_clock::now () + 2s;
        std::unique_lock lock (events_mutex);
        ASSERT_TRUE (events_changed.wait_until (lock, deadline, [&] {
            return std::count_if (events.begin (), events.end (),
                                  [] (const auto &event) {
                                      return event.outcome == message_flow_outcome_t::dropped
                                             && (event.packet_name == "SealRelay"
                                                 || event.packet_name == "SealRelaySecond");
                                  })
                   == 2;
        }));
        for (const auto &event : events) {
            if (event.outcome == message_flow_outcome_t::dropped
                && (event.packet_name == "SealRelay" || event.packet_name == "SealRelaySecond"))
                EXPECT_EQ (event.reason, message_flow_reason_t::stale_target);
            EXPECT_NE (event.packet_name, "OtherSealRelay");
        }
        lock.unlock ();
        EXPECT_TRUE (sessions.remote_route_sealed ("seal-other-actor"));
        expect_source_accepted_twice (deadline);
        ASSERT_EQ (sessions.abort_barrier (other_barrier), stateful::stateful_error_t::none);
        lock.lock ();
        ASSERT_TRUE (events_changed.wait_for (lock, 2s, [&] {
            return std::any_of (events.begin (), events.end (), [] (const auto &event) {
                return event.packet_name == "OtherSealRelay"
                       && event.outcome == message_flow_outcome_t::dropped;
            });
        }));
        EXPECT_EQ (std::count_if (events.begin (), events.end (),
                                  [] (const auto &event) {
                                      return event.packet_name == "OtherSealRelay"
                                             && event.outcome == message_flow_outcome_t::dropped
                                             && event.reason == message_flow_reason_t::stale_target;
                                  }),
                   1);
    }
    if (close_owner) {
        const auto deadline = std::chrono::steady_clock::now () + 2s;
        std::unique_lock lock (events_mutex);
        ASSERT_TRUE (events_changed.wait_until (lock, deadline, [&] {
            return std::any_of (events.begin (), events.end (), [] (const auto &event) {
                return event.outcome == message_flow_outcome_t::dropped
                       && event.surface == dispatch_error_surface_t::stream_session
                       && event.packet_name == "SealRelay";
            });
        }));
        lock.unlock ();
        zlink::framework::test::acknowledge_delivery (deadline);
        lock.lock ();
        std::size_t drops = 0;
        for (const auto &event : events) {
            if (event.outcome == message_flow_outcome_t::dropped
                && event.surface == dispatch_error_surface_t::stream_session
                && event.packet_name == "SealRelay") {
                EXPECT_EQ (event.reason, message_flow_reason_t::target_closed);
                EXPECT_EQ (event.result, message_flow_result_t::dropped);
                EXPECT_EQ (event.flow_id, "0199a500-0000-7000-8000-000000000001");
                EXPECT_EQ (event.correlation_id, "seal-correlation");
                ++drops;
            }
        }
        EXPECT_EQ (drops, 1u);
    }
    if (!close_owner) {
        // The native Session owner allocates and completes ingress identities.
        const auto [admission, next] = sessions.admit_inbound (binding);
        ASSERT_EQ (admission, stateful::stateful_error_t::none);
        ASSERT_TRUE (next);
        EXPECT_EQ (next->inbound_sequence, 3u);
        EXPECT_EQ (sessions.complete_inbound (*next), stateful::stateful_error_t::none);
        EXPECT_NE (sessions.complete_inbound (*next), stateful::stateful_error_t::none);
    }
}

} // namespace

TEST (FrameworkSessionSealRelay, public_one_way_completes_before_seal_release)
{
    verify_relay_seal (false);
}

TEST (FrameworkSessionSealRelay, accepted_one_way_emits_one_drop_on_session_close)
{
    verify_relay_seal (true);
}

TEST (FrameworkSessionSealRelay, public_request_timeout_includes_seal_retention)
{
    verify_relay_seal (false, true);
}


namespace
{

class seal_wire_session_t final : public packet_stream_session_t
{
  public:
    seal_wire_session_t (session_actor_t bound, std::atomic_uint &handler_calls) :
        _bound (std::move (bound)), _handler_calls (handler_calls)
    {
    }

    task_t<void> on_connected (stream_t &) override { co_return; }
    task_t<void> on_disconnected (stream_t &) override { co_return; }
    task_t<void> on_error (stream_t &, const stream_error_t &) override { co_return; }

    task_t<void> on_packet (stream_t &stream,
                            const session_message_context_t &context,
                            const message_t &payload) override
    {
        ++_handler_calls;
        EXPECT_EQ (context.metadata.find ("application.key"), "value");
        EXPECT_EQ (context.metadata.values ().size (), 1u);
        if (!context.can_reply) {
            co_await _bound.relay (payload);
            co_return;
        }
        auto request = _bound.relay_request (payload);
        request.timeout (2s);
        const auto response = co_await request.async ();
        co_await stream.reply_packet (response).async ();
    }

  private:
    session_actor_t _bound;
    std::atomic_uint &_handler_calls;
};

// Counts the payloads that the Session host decompresses.
class counting_compression_codec_t final : public stream_compression_codec_t
{
  public:
    zlink::message_t compress (const zlink::message_t &payload) const override
    {
        return _lz4->compress (payload);
    }
    zlink::message_t decompress (const zlink::message_t &payload,
                                 std::size_t max_decompressed_size) const override
    {
        ++decompressed;
        return _lz4->decompress (payload, max_decompressed_size);
    }

    mutable std::atomic_uint decompressed{0};

  private:
    std::shared_ptr<const stream_compression_codec_t> _lz4 = lz4_stream_compression_codec ();
};

void verify_native_fallback_header (stream_metadata_t reserved_metadata = {},
                                    bool compressed = false)
{
    namespace host = zlink::framework::runtime::host;
    namespace mesh = zlink::framework::runtime::mesh;
    namespace messaging = zlink::framework::runtime::messaging;
    const auto body = '"' + std::string (compressed ? 8192 : 7, 'p') + '"';
    const auto compression = std::make_shared<counting_compression_codec_t> ();
    const auto target_rid = zlink::routing_id_t::from ("seal-wire-target");
    auto target = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      mesh::raw_mesh_node_options_t{
        .descriptor = mesh::service_node_descriptor_t{"seal-wire-mesh",
                                                      target_rid.to_bytes (),
                                                      1,
                                                      1,
                                                      "tcp://127.0.0.1:0",
                                                      {},
                                                      mesh::service_node_state_t::preparing},
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()},
      "entry",
      {"player"}});
    target->configure_stateful_dispatch (
      [] (stateful::accepted_record_authority_query_t query)
        -> zlink::framework::task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return stateful::accepted_record_authority_t{{"seal-wire-source-owner", 17,
                                                           query.source_node_routing_id,
                                                           query.source_node_generation},
                                                          37};
      });
    target->start ();
    const auto target_status = target->status ();
    auto target_actor = target->create_actor ("player", "seal-wire-actor");
    const auto object = target->resolve_actor_async (target_actor.ref ()).result ().value ();
    ASSERT_TRUE (object);
    auto source_state = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::mesh_node_builder_state_t> ("seal-wire-mesh");
    source_state->core_context = std::make_shared<zlink::context_t> ();
    source_state->listen_endpoint = "tcp://127.0.0.1:0";
    source_state->routing_id = zlink::routing_id_t::from ("seal-wire-source");
    // The flow fields cross the wire only while flow tracing is on
    // (04-flow-correlation section 4: Normal and Detailed).
    source_state->spot_state->dispatch.message_flow (message_flow_log_mode_t::normal);
    mesh_node_runtime_t source (source_state);
    source.configure_actor_route_resolver (
      [&] (actor_ref_t)
        -> zlink::framework::task_t<std::optional<zlink::framework::runtime::spot_address_t>> {
          co_return zlink::framework::runtime::spot_address_t{
            "seal-wire-mesh",
            target_rid,
            "entry",
            1,
            {},
            object->object_generation,
            object->authority_owner_generation,
            {"seal-wire-target-owner", 37},
            target_status.lifecycle_generation ()};
      });
    source.start ().result ().value ();
    source.connect_peer (target_rid, target_status.local_endpoint (),
                         target_status.lifecycle_generation ());
    const auto peer_ready = [&] {
        const auto target_peer =
          target->transport ().topology ().peer (source.status ().routing_id ().to_bytes ());
        return source.has_admitted_peer (target_rid, target_status.lifecycle_generation ())
               && target_peer && target_peer->ready
               && target_peer->descriptor.state == mesh::service_node_state_t::serving;
    };
    std::promise<void> admitted;
    auto admission = admitted.get_future ();
    std::once_flag admitted_once;
    const auto progress = [&] {
        if (peer_ready ())
            std::call_once (admitted_once, [&] { admitted.set_value (); });
    };
    std::atomic_uint target_receives{0};
    dispatch_loop_t source_loop (
      source.native_node (), [] (const auto &, const auto &, auto, auto) {}, progress);
    dispatch_loop_t target_loop (
      *target,
      [&] (const host::ready_record_t &, const host::receive_record_t &record,
           std::vector<zlink::message_t> parts, auto) {
          if (record.kind == host::record_kind_t::completion)
              return;
          messaging::message_parts_t encoded (std::move (parts));
          const bool one_way = record.kind == host::record_kind_t::actor_send;
          const auto header = decode_actor_packet_header (
            encoded, one_way ? stream_message_kind_t::send : stream_message_kind_t::request, true);
          ASSERT_TRUE (header);
          // The Session host relays the decompressed payload, so its header must not mark the
          // payload as compressed. An Actor host in another language acts on that flag.
          const auto wire_header =
            decode_stream_header_view (encoded.part_bytes (0), false, [] (auto, auto) {});
          ASSERT_TRUE (wire_header);
          EXPECT_EQ (wire_header.value ().flags & stream_header_flags_t::payload_compressed,
                     stream_header_flags_t::none);
          EXPECT_EQ (encoded[1].to_string (), body);
          EXPECT_EQ (header.value ().correlation_id, "seal-wire-correlation");
          EXPECT_EQ (header.value ().flow_id, "0199a500-0000-7000-8000-000000000001");
          EXPECT_EQ (header.value ().flow_origin, flow_origin_t::inbound);
          ++target_receives;
          EXPECT_EQ (record.source_node_rid.to_bytes (), source_state->routing_id->to_bytes ());
          if (one_way) {
              if (record.complete_stateful_dispatch)
                  record.complete_stateful_dispatch ();
              return;
          }
          EXPECT_NE (record.operation_id, host::call_id_t{});
          EXPECT_NE (record.reply_route_id, 0u);
          auto response = header.value ();
          response.kind = messaging::message_kind_t::response;
          auto reply = encode_actor_reply (response, encoded[1]);
          EXPECT_EQ (host::reply (record.reply_token, reply.items ()), zlink::submit_result_t::ok);
      },
      progress);
    ASSERT_EQ (admission.wait_for (2s), std::future_status::ready);
    ASSERT_TRUE (peer_ready ());
    auto gateway_state = std::make_shared<actor_gateway_state_t> ();
    gateway_state->dispatch.message_flow (message_flow_log_mode_t::normal);
    serializer_registry_t relay_serializers;
    actor_gateway_runtime_t gateway (gateway_state);
    gateway.bind_serializers (relay_serializers);
    gateway.on_relay ([&] (const actor_ref_t &actor, const actor_context_t &,
                           const stream_header_t &header, const zlink::message_t &payload,
                           std::optional<bound_session_relay_source_t> relay_source,
                           std::chrono::milliseconds timeout) {
        return source.relay_application_actor (actor, header, payload, timeout, true,
                                               std::move (relay_source));
    });
    const auto actor =
      actor_ref_access_t::make (node_rid_t::from_string (target_rid.to_string ()), "player",
                                object->key, object->object_generation, {});
    auto manager = gateway.manager ();
    auto result = manager.bind (actor).async ().result ();
    ASSERT_TRUE (result);
    const auto bound = result.value ();

    std::atomic_uint handler_calls{0};
    auto app = app_t::create ();
    app.set_message_flow_mode (message_flow_log_mode_t::normal);
    app.advanced ().services ().add_factory<seal_wire_session_t> (
      [bound, &handler_calls] (service_provider_t &) {
          return std::make_unique<seal_wire_session_t> (bound, handler_calls);
      },
      service_lifetime_t::scoped);
    app.add_zlink_framework ([&] (zlink_framework_options_t &options) {
        options.configure_dispatch ().message_flow (message_flow_log_mode_t::normal);
        options.configure_stream_compression ().use (compression);
        options.add_stream_node ("seal-wire-stream")
          .bind ("tcp://127.0.0.1:0")
          .set_heartbeat (10s, 30s)
          .register_session<seal_wire_session_t> ();
    });
    running_app_t running (app);
    ASSERT_EQ (running.ready.wait_for (2s), std::future_status::ready);
    const auto endpoint = app_test_access_t::stream_endpoint (app, "seal-wire-stream");
    ASSERT_TRUE (endpoint);
    const auto wire = stream_runtime_t::from (app.advanced ().zlink ());
    zlink::framework::tests::stream_wire::wire_peer_t peer (*endpoint);
    auto client_body = body;
    if (compressed) {
        client_body = compression->compress (zlink::message_t::from (body)).to_string ();
        ASSERT_LT (client_body.size (), body.size ());
    }
    const auto send = [&] (std::optional<std::uint64_t> sequence, stream_metadata_t metadata) {
        metadata.with ("application.key", "value");
        stream_header_t header (
          sequence ? stream_message_kind_t::request : stream_message_kind_t::send,
          stream_codec_t::json,
          (sequence ? stream_header_flags_t::has_request_seq : stream_header_flags_t::none)
            | (compressed ? stream_header_flags_t::payload_compressed
                          : stream_header_flags_t::none),
          sequence, "SealWireRequest", std::move (metadata));
        header.with_flow ("0199a500-0000-7000-8000-000000000001", flow_origin_t::inbound);
        header.with_correlation_id ("seal-wire-correlation");
        peer.send (wire, header, client_body);
    };

    // One Session relays in order, so the reply below also proves the one-way delivery.
    if (compressed)
        send (std::nullopt, {});
    send (23, {});
    const auto reply = peer.read (wire);
    EXPECT_EQ (reply.header.kind (), stream_message_kind_t::response);
    EXPECT_EQ (reply.header.request_seq (), 23u);
    EXPECT_EQ (reply.header.flags () & stream_header_flags_t::payload_compressed,
               stream_header_flags_t::none);
    EXPECT_EQ (reply.payload, body);
    EXPECT_EQ (handler_calls.load (), compressed ? 2u : 1u);
    EXPECT_EQ (target_receives.load (), compressed ? 2u : 1u);
    EXPECT_EQ (compression->decompressed.load (), compressed ? 2u : 0u);
    if (reserved_metadata.empty ())
        return;

    send (24, std::move (reserved_metadata));
    const auto filtered_reply = peer.read (wire);
    EXPECT_EQ (filtered_reply.header.kind (), stream_message_kind_t::response);
    EXPECT_EQ (filtered_reply.header.request_seq (), 24u);
    EXPECT_EQ (handler_calls.load (), 2u);
    EXPECT_EQ (target_receives.load (), 2u);
}

} // namespace

TEST (FrameworkSessionSealRelay, public_request_preserves_wire_correlation_and_flow)
{
    verify_native_fallback_header ();
}

TEST (FrameworkSessionSealRelay, compressed_stream_payload_is_relayed_without_compressed_flag)
{
    verify_native_fallback_header ({}, true);
}

TEST (FrameworkSessionSealRelay, stream_hides_client_handoff_metadata_from_handler)
{
    constexpr auto max_id = std::numeric_limits<std::uint64_t>::max ();
    stream_metadata_t metadata;
    metadata
      .with (actor_handoff_source_node_key,
             zlink::routing_id_t::from ("original-requester").to_hex ())
      .with (std::string (actor_handoff_parking_node_key),
             zlink::routing_id_t::from ("original-parking").to_hex ())
      .with (std::string (actor_handoff_operation_high_key), std::to_string (max_id))
      .with (std::string (actor_handoff_operation_low_key), "0")
      .with (std::string (actor_handoff_reply_route_key), std::to_string (max_id));
    verify_native_fallback_header (std::move (metadata));
}

TEST (FrameworkSessionSealRelay, stream_hides_client_protocol_metadata_from_handler)
{
    stream_metadata_t metadata;
    metadata.with ("$zlink.sealWireProbe", "client-value");
    verify_native_fallback_header (std::move (metadata));
}

TEST (FrameworkSessionSealRelay, different_sessions_do_not_share_replies_for_same_correlation)
{
    namespace host = runtime::host;
    namespace protocol = runtime::protocol;
    runtime::in_memory_location_repository_t authority_repository;
    authority_repository.configure_release_wait (std::chrono::milliseconds::zero ());
    const auto target_owner =
      std::get<owner_lease_claimed_t> (
        authority_repository.claim_owner_lease ("seal-dedup-target-owner", 30s).result ().value ())
        .token;
    logging_builder_t logging;
    logging.use_file ("session-native.flow").set_min_level (log_level_t::debug);
    auto source_state = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::mesh_node_builder_state_t> ("seal-dedup-mesh");
    source_state->core_context = std::make_shared<zlink::context_t> ();
    source_state->listen_endpoint = "tcp://127.0.0.1:0";
    source_state->routing_id = zlink::routing_id_t::from ("seal-dedup-owner");
    auto node = source_state->spot_state;
    node->snapshot.actor_types.push_back ("player");
    node->dispatch.message_flow (message_flow_log_mode_t::detailed);
    dispatch_options_access_t::set_logger (node->dispatch,
                                           logging.create_logger ("session-native"));
    node->worker_executor = std::make_shared<runtime::offload_executor_t> (1, "seal-dedup-worker");
    serializer_registry_t serializers;
    node->channel_runtime =
      zlink::framework::test::runtime_failure_fixture<channel_runtime_state_t> ();
    node->channel_runtime->serializers = &serializers;
    auto spot = std::make_shared<spot_context_state_t> ();
    spot->node = node;
    spot->node_rid = node_rid_t::from_string ("seal-dedup-owner");
    spot->spot_id = spot_id_t ("seal-dedup-user");
    spot->spot_name = "user";
    spot->spot_instance = std::make_shared<int> (1);
    spot->channel_runtime = node->channel_runtime;
    spot->serial_executor = node->worker_executor;
    node->spot_contexts_by_id.emplace (spot->spot_id, spot_context_access_t::create (spot));
    spot_node_builder_state_t::actor_factory_registration_t factory;
    factory.actor_type = std::type_index (typeid (int));
    factory.create_instance = [] (std::string) { return std::make_shared<int> (7); };
    factory.configure_instance = [] (void *, const actor_ref_t &, void *) {};
    node->actor_factories.emplace ("player", std::move (factory));
    const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("seal-dedup-owner"),
                                                 "player", "seal-dedup-actor", 1, {});
    const std::string actor_key = "player:seal-dedup-actor";
    node->actor_instances.emplace (actor_key, std::make_shared<int> (7));
    node->actor_spot_ids.emplace (actor_key, spot->spot_id);
    node->actor_generations.emplace (actor_key, 1);
    node->actor_types_by_id.emplace ("seal-dedup-actor", "player");
    std::atomic_uint32_t executions{0};
    std::shared_ptr<runtime::serial_application_record_t> delivered_record;
    spot->handlers.push_back (
      spot_handler_descriptor_t{spot_handler_kind_t::actor_request, "SessionIdentityRequest", "",
                                std::type_index (typeid (int)), std::type_index (typeid (void)),
                                std::type_index (typeid (int)), std::type_index (typeid (void))});
    spot->handler_invokers.push_back (
      [&] (void *, void *, service_provider_t &, serializer_registry_t &,
           const zlink::message_t &payload,
           const spot_inbound_message_t &metadata) -> task_t<zlink::message_t> {
          const auto context = metadata.to_message_context ("SessionIdentityRequest");
          EXPECT_FALSE (context.metadata.contains (actor_handoff_operation_high_key));
          EXPECT_FALSE (context.metadata.contains (actor_handoff_operation_low_key));
          EXPECT_FALSE (context.metadata.contains (actor_handoff_reply_route_key));
          executions.fetch_add (1, std::memory_order_relaxed);
          co_return payload;
      });
    service_collection_t services;
    services.add_singleton<actor_gateway_runtime_t> ();
    services.add_singleton<serializer_registry_t> ();
    node->root_services = services.build_provider ();
    mesh_node_runtime_t source (source_state);
    source.configure_stateful_dispatch (
      [target_owner] (stateful::accepted_record_authority_query_t query)
        -> task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return stateful::accepted_record_authority_t{
            {"seal-dedup-source-owner", 17, query.source_node_routing_id,
             query.source_node_generation},
            static_cast<std::uint64_t> (target_owner.lease_generation)};
      });
    source.start ().result ().value ();
    const auto native_actor = source.create_actor ("player", "seal-dedup-actor", {}, 2s);
    ASSERT_EQ (native_actor.ref ().object_generation (), actor.object_generation ());
    const auto native_object =
      source.native_node ().resolve_actor_async (native_actor.ref ()).result ().value ();
    ASSERT_TRUE (native_object);
    spot_node_runtime_t spots (node);
    spots.record_actor_spot (actor, spot->spot_id);
    const auto status = source.status ();
    const auto published =
      authority_repository
        .update_mesh_node (
          mesh_node_descriptor_t{
            .mesh_name = "seal-dedup-mesh",
            .rid = status.routing_id (),
            .lifecycle_generation = status.lifecycle_generation (),
            .descriptor_revision = 1,
            .endpoint = status.local_endpoint (),
            .application_version = 1,
            .object_capabilities = {{.object_kind = placement_object_kind_t::actor,
                                     .stable_type = "player"}},
            .object_role = object_role_t::server,
            .capacity = {.actors = {.limit = 1}},
            .state = framework_runtime_state_t::serving,
            .security_identity = "seal-dedup-fixture",
            .owner_id = target_owner.owner_id,
            .lease_generation = target_owner.lease_generation},
          location_write_intent_t::new_claim)
        .result ()
        .value ();
    ASSERT_EQ (published.status, location_write_status_t::stored);
    const object_creation_key_t authority_key{placement_object_kind_t::actor,
                                              std::string (actor.actor_id ().value ())};
    const object_creation_target_t placement{"seal-dedup-mesh", actor.node_rid (),
                                             status.lifecycle_generation (), target_owner};
    const auto reserved =
      std::get<object_reserved_t> (authority_repository
                                     .reserve ({.key = authority_key,
                                                .intent = {.stable_type = "player"},
                                                .target = placement,
                                                .capacity_bundle = {.actor_slots = 1}})
                                     .result ()
                                     .value ());
    ASSERT_EQ (reserved.fence.object_generation, actor.object_generation ());
    const auto authority_payload =
      runtime::encode_actor_authority_payload (runtime::actor_authority_payload_t{
        .stable_type = "player",
        .actor_id = authority_key.global_id,
        .current_spot_id = source.native_node ().entry_spot ().spot_id (),
        .current_spot_generation = status.lifecycle_generation (),
        .current_spot_kind = runtime::actor_authority_spot_kind_t::entry,
        .owner_id = target_owner.owner_id,
        .owner_lease_generation = static_cast<std::uint64_t> (target_owner.lease_generation),
        .mesh_name = placement.mesh_name,
        .node_rid = placement.node_rid,
        .node_generation = placement.node_lifecycle_generation});
    const auto committed = std::get<object_committed_t> (
      authority_repository.commit ({authority_key, reserved.fence, authority_payload})
        .result ()
        .value ());
    ASSERT_EQ (committed.ready.authority_owner_generation,
               native_object->authority_owner_generation);
    spots.bind_relocation_authority (
      std::make_shared<stateful::public_authority_store_adapter_t> (authority_repository));
    std::mutex received_mutex;
    std::optional<protocol::actor_route_fence_t> received_actor_route;
    std::optional<zlink::routing_id_t> received_source;
    std::optional<zlink::routing_id_t> received_session;
    std::uint64_t received_binding_generation = 0;
    std::uint64_t received_session_sequence = 0;
    protocol::wire_operation_id_t received_operation;
    std::uint64_t received_reply_route = 0;
    dispatch_loop_t source_loop (
      source.native_node (),
      [&] (const host::ready_record_t &owner, const host::receive_record_t &record,
           std::vector<zlink::message_t> parts, auto permit) {
          if (record.kind != host::record_kind_t::actor_request)
              return;
          ASSERT_TRUE (record.application_record);
          ASSERT_TRUE (record.application_record->payload ());
          ASSERT_TRUE (record.application_record->payload ()->application_record);
          const auto *accepted_body = std::get_if<protocol::frozen_actor_application_body_t> (
            &record.application_record->payload ()->application_record->body);
          ASSERT_NE (accepted_body, nullptr);
          if (record.actor_route)
              EXPECT_EQ (*record.actor_route, accepted_body->target);
          {
              std::lock_guard lock (received_mutex);
              delivered_record = record.application_record;
              received_actor_route = accepted_body->target;
              received_source = record.source_node_rid;
              received_session = record.source_session_rid;
              received_binding_generation = record.source_binding_generation;
              received_session_sequence = record.source_session_sequence;
              received_operation = {record.operation_id.high, record.operation_id.low};
              received_reply_route = record.reply_route_id;
          }
          const auto header = runtime::decode_mesh_record_header (record, parts, true);
          ASSERT_TRUE (header);
          ASSERT_TRUE (header.value ());
          const auto complete = [record] {
              if (record.complete_stateful_dispatch)
                  record.complete_stateful_dispatch ();
          };
          bool deferred = false;
          const auto handled = spots.dispatch_mesh_record (
            owner, record, parts, header.value (), *node->root_services, serializers, complete,
            &deferred,
            runtime::handler_entry_t (record.before_application_handler, std::move (permit)));
          EXPECT_TRUE (handled);
          if (!deferred)
              complete ();
      },
      [] {});
    serializer_registry_t relay_serializers;
    actor_gateway_runtime_t gateway;
    gateway.bind_serializers (relay_serializers);
    gateway.on_relay ([&] (const actor_ref_t &target, const actor_context_t &,
                           const stream_header_t &header, const zlink::message_t &payload,
                           std::optional<bound_session_relay_source_t> relay_source,
                           std::chrono::milliseconds timeout) {
        return source.relay_application_actor (target, header, payload, timeout, true,
                                               std::move (relay_source));
    });
    zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    builder.stream ("seal-dedup-stream").bind ("tcp://127.0.0.1:0");
    auto streams = stream_runtime_t::from (builder);
    auto first_stream = streams.open_session ("seal-dedup-stream");
    auto second_stream = streams.open_session ("seal-dedup-stream");
    ASSERT_NE (first_stream.session_id (), second_stream.session_id ());
    for (auto *stream : {&first_stream, &second_stream})
        streams.attach_transport_writer (*stream,
                                         [] (const stream_header_t &, const zlink::message_t &) {
                                             return task_t<void> (result_t<void>::success ());
                                         });
    auto first_manager = gateway.manager ();
    auto second_manager = gateway.manager ();
    session_actor_manager_access_t::attach (first_manager, std::move (first_stream));
    session_actor_manager_access_t::attach (second_manager, std::move (second_stream));
    const auto invoke = [&] (session_actor_manager_t &manager, std::string payload) {
        auto binding = manager.bind (actor).async ().result ();
        EXPECT_TRUE (binding);
        if (!binding)
            return result_t<message_t>::failure (binding.error_kind (), binding.error ()->what ());
        stream_header_t header (stream_message_kind_t::request, stream_codec_t::json,
                                stream_header_flags_t::none, 17, "SessionIdentityRequest");
        header.with_correlation_id ("same-upstream-correlation");
        const stream_relay_dispatch_scope_t scope (header);
        return binding.value ()
          .relay_request (zlink::framework::message_t::from (std::move (payload)))
          .timeout (2s)
          .async ()
          .result ();
    };
    const auto first = invoke (first_manager, "first-session-result");
    ASSERT_TRUE (first) << (first.error () ? first.error ()->what () : "");
    EXPECT_EQ (first.value ().decode<std::string> (), "first-session-result");
    const auto second = invoke (second_manager, "second-session-result");
    ASSERT_TRUE (second) << (second.error () ? second.error ()->what () : "");
    EXPECT_EQ (second.value ().decode<std::string> (), "second-session-result");
    EXPECT_EQ (executions.load (std::memory_order_relaxed), 2u);
    protocol::wire_operation_id_t original;
    std::uint64_t original_reply_route = 0;
    std::optional<protocol::actor_route_fence_t> original_route;
    std::optional<zlink::routing_id_t> original_source;
    std::optional<zlink::routing_id_t> original_session;
    std::uint64_t original_binding_generation = 0;
    std::uint64_t original_session_sequence = 0;
    {
        std::lock_guard lock (received_mutex);
        original_route = received_actor_route;
        original_source = received_source;
        original_session = received_session;
        original_binding_generation = received_binding_generation;
        original_session_sequence = received_session_sequence;
        ASSERT_TRUE (delivered_record && delivered_record->actor_handoff_identity);
        const auto &identity = *delivered_record->actor_handoff_identity;
        ASSERT_TRUE (identity.can_settle ());
        EXPECT_EQ (identity.source_owner_node, original_source);
        EXPECT_EQ (identity.parking_node, source_state->routing_id);
        original = identity.request->operation;
        original_reply_route = identity.request->reply_route_id;
        EXPECT_EQ (original, received_operation);
        EXPECT_EQ (original_reply_route, received_reply_route);
    }
    ASSERT_TRUE (original_route);
    ASSERT_TRUE (original_source);
    const auto replay = [&] (runtime::protocol::wire_operation_id_t operation, std::string payload,
                             const protocol::actor_route_fence_t *target =
                               nullptr) -> result_t<std::optional<zlink::message_t>> {
        runtime::messaging::envelope_header_t header;
        header.kind = runtime::messaging::message_kind_t::request;
        header.channel_name = "actor";
        header.message_name = "SessionIdentityRequest";
        header.content_type = "application/json";
        header.correlation_id = "same-upstream-correlation";
        header.metadata.insert_or_assign (std::string (actor_handoff_operation_high_key), "17");
        header.metadata.insert_or_assign (std::string (actor_handoff_operation_low_key), "19");
        header.metadata.insert_or_assign (std::string (actor_handoff_reply_route_key), "23");
        auto encoded = detail::encode_actor_packet (header, zlink::message_t::from_json (payload));
        auto parts = std::move (encoded).take_items ();
        // Redeliver the received operation at the Framework ingress boundary.
        // Submitting another local client request would allocate a new operation.
        host::receive_record_t record{.kind = host::record_kind_t::actor_request,
                                      .domain = host::ready_domain_t::application};
        record.operation_id = {operation.high, operation.low};
        record.source_node_rid = *original_source;
        record.source_session_rid = original_session;
        record.source_binding_generation = original_binding_generation;
        record.source_session_sequence = original_session_sequence;
        record.reply_route_id = original_reply_route;
        record.actor_route = target ? std::optional{*target} : original_route;
        runtime::protocol::actor_message_header_t actor_header;
        actor_header.operation = operation;
        actor_header.correlation = original_reply_route;
        actor_header.target = *record.actor_route;
        if (original_session)
            actor_header.bound_session_source =
              protocol::actor_message_header_t::bound_session_source_t{
                original_session->to_bytes (), original_binding_generation,
                original_session_sequence};
        record.application_record = std::make_shared<runtime::serial_application_record_t> ();
        record.application_record->payload ().emplace ();
        record.application_record->payload ()->application_record =
          stateful::accepted_actor_record (
            actor_header,
            {"seal-dedup-source-owner", 17, record.source_node_rid.to_bytes (),
             source.status ().lifecycle_generation ()},
            protocol::application_payload_t::from_parts (parts), true);
        auto replied = std::make_shared<std::promise<std::vector<zlink::message_t>>> ();
        auto reply = replied->get_future ();
        auto reply_calls = std::make_shared<std::atomic_uint32_t> (0);
        record.reply_token.host = node->native_node;
        record.reply_token.local_reply = [replied, reply_calls] (const auto &response) {
            if (reply_calls->fetch_add (1) != 0)
                return false;
            replied->set_value (response);
            return true;
        };
        const host::ready_record_t owner{.owner_kind = host::owner_kind_t::actor,
                                         .domain = host::ready_domain_t::application,
                                         .actor = actor};
        const auto decoded = runtime::decode_mesh_record_header (record, parts, true);
        if (!decoded || !decoded.value ())
            return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::protocol_error, "replayed request header was invalid");
        bool deferred = false;
        if (!spots.dispatch_mesh_record (
              owner, record, parts, decoded.value (), *node->root_services, serializers, [] {},
              &deferred))
            return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::internal_failure, "replayed request was not dispatched");
        if (reply.wait_for (2s) != std::future_status::ready)
            return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::deadline_exceeded, "replayed request did not reply");
        EXPECT_EQ (reply_calls->load (), 1u);
        runtime::messaging::message_parts_t response (reply.get ());
        return detail::decode_actor_reply (response);
    };
    auto stale_route = *original_route;
    ++stale_route.owner_lease_generation;
    const auto stale = replay (original, "stale-owner-result", &stale_route);
    EXPECT_FALSE (stale);
    EXPECT_EQ (executions.load (std::memory_order_relaxed), 2u);
    const auto duplicate = replay (original, "second-session-result");
    ASSERT_TRUE (duplicate);
    ASSERT_TRUE (duplicate.value ());
    EXPECT_EQ (duplicate.value ()->parse_json<std::string> (), "second-session-result");
    EXPECT_EQ (executions.load (std::memory_order_relaxed), 2u);
    auto other_high = original;
    other_high.high ^= 0x100;
    const auto high_result = replay (other_high, "other-high-result");
    ASSERT_TRUE (high_result);
    ASSERT_TRUE (high_result.value ());
    EXPECT_EQ (high_result.value ()->parse_json<std::string> (), "other-high-result");
    EXPECT_EQ (executions.load (std::memory_order_relaxed), 3u);
    auto other_low = original;
    other_low.low ^= 0x100;
    const auto low_result = replay (other_low, "other-low-result");
    ASSERT_TRUE (low_result);
    ASSERT_TRUE (low_result.value ());
    EXPECT_EQ (low_result.value ()->parse_json<std::string> (), "other-low-result");
    EXPECT_EQ (executions.load (std::memory_order_relaxed), 4u);
    for (const auto operation :
         {protocol::wire_operation_id_t{0, 0xc161}, protocol::wire_operation_id_t{0xc161, 0}}) {
        const auto one_word = replay (operation, "one-word-operation");
        ASSERT_TRUE (one_word && one_word.value ());
        EXPECT_EQ (one_word.value ()->parse_json<std::string> (), "one-word-operation");
    }
    EXPECT_EQ (executions.load (std::memory_order_relaxed), 6u);
}

// An Actor that just relocated to this node is bound with its new exact route
// while this node's Location cache can still hold the previous owner's entry.
// The bound request keeps the binding's fence; the stale cache entry must not
// replace it, or the local owner rejects the request as a stale fence.
TEST (FrameworkSessionSealRelay, bound_request_to_relocated_local_actor_keeps_binding_fence)
{
    namespace host = runtime::host;
    namespace protocol = runtime::protocol;
    runtime::in_memory_location_repository_t authority_repository;
    const auto target_owner =
      std::get<owner_lease_claimed_t> (
        authority_repository.claim_owner_lease ("relocated-owner", 30s).result ().value ())
        .token;
    auto source_state = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::mesh_node_builder_state_t> ("relocated-mesh");
    source_state->core_context = std::make_shared<zlink::context_t> ();
    source_state->listen_endpoint = "tcp://127.0.0.1:0";
    source_state->routing_id = zlink::routing_id_t::from ("relocated-owner");
    auto node = source_state->spot_state;
    node->snapshot.actor_types.push_back ("player");
    node->worker_executor = std::make_shared<runtime::offload_executor_t> (1, "relocated-worker");
    serializer_registry_t serializers;
    node->channel_runtime =
      zlink::framework::test::runtime_failure_fixture<channel_runtime_state_t> ();
    node->channel_runtime->serializers = &serializers;
    auto spot = std::make_shared<spot_context_state_t> ();
    spot->node = node;
    spot->node_rid = node_rid_t::from_string ("relocated-owner");
    spot->spot_id = spot_id_t ("relocated-user");
    spot->spot_name = "user";
    spot->spot_instance = std::make_shared<int> (1);
    spot->channel_runtime = node->channel_runtime;
    spot->serial_executor = node->worker_executor;
    node->spot_contexts_by_id.emplace (spot->spot_id, spot_context_access_t::create (spot));
    spot_node_builder_state_t::actor_factory_registration_t factory;
    factory.actor_type = std::type_index (typeid (int));
    factory.create_instance = [] (std::string) { return std::make_shared<int> (7); };
    factory.configure_instance = [] (void *, const actor_ref_t &, void *) {};
    node->actor_factories.emplace ("player", std::move (factory));
    const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("relocated-owner"),
                                                 "player", "relocated-actor", 1, {});
    const std::string actor_key = "player:relocated-actor";
    node->actor_instances.emplace (actor_key, std::make_shared<int> (7));
    node->actor_spot_ids.emplace (actor_key, spot->spot_id);
    node->actor_generations.emplace (actor_key, 1);
    node->actor_types_by_id.emplace ("relocated-actor", "player");
    spot->handlers.push_back (
      spot_handler_descriptor_t{spot_handler_kind_t::actor_request, "RelocatedRequest", "",
                                std::type_index (typeid (int)), std::type_index (typeid (void)),
                                std::type_index (typeid (int)), std::type_index (typeid (void))});
    spot->handler_invokers.push_back (
      [] (void *, void *, service_provider_t &, serializer_registry_t &,
          const zlink::message_t &payload,
          const spot_inbound_message_t &) -> task_t<zlink::message_t> { co_return payload; });
    service_collection_t services;
    services.add_singleton<actor_gateway_runtime_t> ();
    services.add_singleton<serializer_registry_t> ();
    node->root_services = services.build_provider ();
    mesh_node_runtime_t source (source_state);
    // The owner accepts only its current authority; its lease fence is checked
    // against the header as for any accepted record.
    auto current_authority = std::make_shared<std::atomic_uint64_t> (0);
    source.configure_stateful_dispatch (
      [target_owner, current_authority] (stateful::accepted_record_authority_query_t query)
        -> task_t<std::optional<stateful::accepted_record_authority_t>> {
          if (query.requested_authority_owner_generation != current_authority->load ())
              co_return std::nullopt;
          co_return stateful::accepted_record_authority_t{
            {"relocated-source-owner", 17, query.source_node_routing_id,
             query.source_node_generation},
            static_cast<std::uint64_t> (target_owner.lease_generation)};
      });
    // The Location cache answers with the current route until the relocation
    // binding exists, then with the previous owner's entry (its node and lease
    // fence) it still holds.
    std::optional<runtime::spot_address_t> current_address;
    std::atomic_bool cache_holds_previous_owner{false};
    source.configure_actor_route_resolver (
      [&] (actor_ref_t) -> task_t<std::optional<runtime::spot_address_t>> {
          auto address = current_address;
          if (address && cache_holds_previous_owner.load ()) {
              address->node_rid = zlink::routing_id_t::from ("relocated-previous-owner");
              address->owner = {"relocated-previous-owner-lease",
                                address->owner.lease_generation + 1};
          }
          co_return address;
      });
    source.start ().result ().value ();
    const auto native_actor = source.create_actor ("player", "relocated-actor", {}, 2s);
    ASSERT_EQ (native_actor.ref ().object_generation (), actor.object_generation ());
    const auto native_object =
      source.native_node ().resolve_actor_async (native_actor.ref ()).result ().value ();
    ASSERT_TRUE (native_object);
    current_authority->store (native_object->authority_owner_generation);
    const auto status = source.status ();
    current_address = runtime::spot_address_t{"relocated-mesh",
                                              status.routing_id (),
                                              source.native_node ().entry_spot ().spot_id (),
                                              status.lifecycle_generation (),
                                              {},
                                              native_object->object_generation,
                                              native_object->authority_owner_generation,
                                              target_owner,
                                              status.lifecycle_generation ()};
    spot_node_runtime_t spots (node);
    spots.record_actor_spot (actor, spot->spot_id);
    std::mutex received_mutex;
    std::optional<protocol::actor_route_fence_t> received_actor_route;
    dispatch_loop_t source_loop (
      source.native_node (),
      [&] (const host::ready_record_t &owner, const host::receive_record_t &record,
           std::vector<zlink::message_t> parts, auto permit) {
          if (record.kind != host::record_kind_t::actor_request)
              return;
          ASSERT_TRUE (record.application_record);
          ASSERT_TRUE (record.application_record->payload ());
          ASSERT_TRUE (record.application_record->payload ()->application_record);
          const auto *accepted_body = std::get_if<protocol::frozen_actor_application_body_t> (
            &record.application_record->payload ()->application_record->body);
          ASSERT_NE (accepted_body, nullptr);
          {
              std::lock_guard lock (received_mutex);
              received_actor_route = accepted_body->target;
          }
          const auto header = runtime::decode_mesh_record_header (record, parts, true);
          ASSERT_TRUE (header);
          ASSERT_TRUE (header.value ());
          const auto complete = [record] {
              if (record.complete_stateful_dispatch)
                  record.complete_stateful_dispatch ();
          };
          bool deferred = false;
          EXPECT_TRUE (spots.dispatch_mesh_record (
            owner, record, parts, header.value (), *node->root_services, serializers, complete,
            &deferred,
            runtime::handler_entry_t (record.before_application_handler, std::move (permit))));
          if (!deferred)
              complete ();
      },
      [] {});
    // As the application gateway does, the relay carries the native Session
    // binding's exact route: the Actor on this node with its new fence.
    const protocol::actor_route_fence_t binding_route{
      std::string (actor.actor_id ().value ()),
      native_object->object_generation,
      status.routing_id ().to_bytes (),
      status.lifecycle_generation (),
      native_object->authority_owner_generation,
      static_cast<std::uint64_t> (target_owner.lease_generation)};
    serializer_registry_t relay_serializers;
    actor_gateway_runtime_t gateway;
    gateway.bind_serializers (relay_serializers);
    gateway.on_relay ([&] (const actor_ref_t &target, const actor_context_t &,
                           const stream_header_t &header, const zlink::message_t &payload,
                           std::optional<bound_session_relay_source_t> relay_source,
                           std::chrono::milliseconds timeout) {
        return source.relay_application_actor (target, header, payload, timeout, true,
                                               std::move (relay_source), binding_route);
    });
    zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    builder.stream ("relocated-stream").bind ("tcp://127.0.0.1:0");
    auto streams = stream_runtime_t::from (builder);
    auto stream = streams.open_session ("relocated-stream");
    streams.attach_transport_writer (stream,
                                     [] (const stream_header_t &, const zlink::message_t &) {
                                         return task_t<void> (result_t<void>::success ());
                                     });
    auto manager = gateway.manager ();
    session_actor_manager_access_t::attach (manager, std::move (stream));
    auto binding = manager.bind (actor).async ().result ();
    ASSERT_TRUE (binding) << (binding.error () ? binding.error ()->what () : "");
    cache_holds_previous_owner.store (true);
    stream_header_t header (stream_message_kind_t::request, stream_codec_t::json,
                            stream_header_flags_t::none, 17, "RelocatedRequest");
    header.with_correlation_id ("relocated-correlation");
    const auto reply = [&] {
        const stream_relay_dispatch_scope_t scope (header);
        return binding.value ()
          .relay_request (zlink::framework::message_t::from (std::string ("relocated-result")))
          .timeout (2s)
          .async ()
          .result ();
    }();
    ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
    EXPECT_EQ (reply.value ().decode<std::string> (), "relocated-result");
    std::lock_guard lock (received_mutex);
    ASSERT_TRUE (received_actor_route);
    EXPECT_EQ (received_actor_route->authority_owner_generation,
               native_object->authority_owner_generation);
    EXPECT_EQ (received_actor_route->owner_lease_generation,
               static_cast<std::uint64_t> (target_owner.lease_generation));
}
