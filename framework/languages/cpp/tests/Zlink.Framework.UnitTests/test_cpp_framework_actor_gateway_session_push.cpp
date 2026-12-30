/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/in_memory_store_providers.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/actor_gateway_cases.hpp"
#include "../support/actor_gateway_fixture.hpp"
#include "../support/telemetry_observation.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/host/app_test_access.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include <zlink/framework/contracts/configuration/app.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>
#include <zlink/framework/contracts/streams/stream.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <exception>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace zlink::framework::test::actor_gateway
{
zlink::framework::task_t<zlink::framework::result_t<void>>
invoke_app_bound_session_sender_with_temporary_arguments (
  const zlink::framework::detail::actor_gateway_state_t::bound_session_sender_t &sender,
  const zlink::framework::node_rid_t &node_rid,
  const std::string &actor_id,
  zlink::framework::detail::actor_bound_session_route_t route)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;

    auto actor = std::make_unique<actor_ref_t> (
      actor_ref_access_t::make (node_rid, "player", actor_id, 7, {}));
    auto header = std::make_unique<stream_header_t> (
      stream_message_kind_t::send, stream_codec_t::json, stream_header_flags_t::none, std::nullopt,
      std::string (96, 'h'));
    auto payload =
      std::make_unique<zlink::message_t> (zlink::message_t::from (std::string (256, 'p')));
    auto local_sender = sender;
    return local_sender (*actor, route, *header, *payload, std::nullopt);
}

int app_bound_session_sender_keeps_arguments_alive_after_route_lookup_suspends ()
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;

    auto app = app_t::create ();
    const auto node_id = "bound-session-lifetime-node";
    const auto framework_node_rid = node_rid_t::from_string (node_id);
    const auto node_rid = zlink::routing_id_t::from (node_id);
    app.add_zlink_framework ([&] (zlink_framework_options_t &options) {
        options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.add_route_mesh ("bound-session-lifetime-mesh")
          .set_object_role (object_role_t::none)
          .set_routing_id (node_rid)
          .listen (0);
    });

    auto provider = app.advanced ().services ().build_provider ();
    auto &gateway = provider.get_required<actor_gateway_runtime_t> ();
    const auto state = gateway.weak_state ().lock ();
    if (!state || !state->bound_session_sender) {
        provider.close ();
        return 1;
    }

    const std::string actor_id = "bound-session-lifetime-actor-" + std::string (48, 'a');
    const auto actor = actor_ref_access_t::make (framework_node_rid, "player", actor_id, 7, {});

    const char *const raw_arguments[] = {"actor-gateway-coroutine-lifetime"};
    auto **const arguments = const_cast<char **> (raw_arguments);
    int app_exit_code = -1;
    std::exception_ptr app_failure;
    std::thread app_thread ([&] {
        try {
            app_exit_code = app.run (1, arguments);
        }
        catch (const std::exception &) {
            app_failure = std::current_exception ();
        }
    });
    const auto app_ready_deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (!app.is_ready () && app.runtime_state () != framework_runtime_state_t::error
           && std::chrono::steady_clock::now () < app_ready_deadline) {
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    if (!app.is_ready ()) {
        app.stop ();
        app_thread.join ();
        provider.close ();
        return 3;
    }
    auto *mesh_host = app_test_access_t::mesh_host (app);
    if (!mesh_host || mesh_host->nodes ().empty ()) {
        app.stop ();
        app_thread.join ();
        provider.close ();
        return 2;
    }
    const auto mesh_node = mesh_host->nodes ().front ();
    if (!gateway.record_bound_session_route_transition (
          actor,
          actor_bound_session_route_t{node_rid,
                                      zlink::routing_id_t::from ("bound-session-lifetime-session"),
                                      actor.object_generation (),
                                      11,
                                      13,
                                      17,
                                      19,
                                      0,
                                      0,
                                      false,
                                      {},
                                      0,
                                      "bound-session-lifetime-mesh",
                                      mesh_node})) {
        app.stop ();
        app_thread.join ();
        provider.close ();
        return 2;
    }

    std::promise<void> lane_entered;
    auto lane_has_entered = lane_entered.get_future ();
    std::promise<void> lane_release;
    auto release_lane = lane_release.get_future ().share ();
    std::exception_ptr lane_failure;
    std::thread lane_thread ([&] {
        try {
            state->lane
              .run ([&] {
                  lane_entered.set_value ();
                  release_lane.wait ();
              })
              .get ();
        }
        catch (const std::exception &) {
            lane_failure = std::current_exception ();
        }
    });
    if (lane_has_entered.wait_for (std::chrono::seconds (1)) != std::future_status::ready) {
        lane_release.set_value ();
        lane_thread.join ();
        app.stop ();
        app_thread.join ();
        provider.close ();
        return 4;
    }

    const auto sender = state->bound_session_sender;
    const actor_bound_session_route_t route{
      node_rid,
      zlink::routing_id_t::from ("bound-session-lifetime-session"),
      7,
      11,
      13,
      17,
      19,
      0,
      0,
      false,
      {},
      0,
      "bound-session-lifetime-mesh",
      mesh_node};
    auto pending = invoke_app_bound_session_sender_with_temporary_arguments (
      sender, framework_node_rid, actor_id, route);
    const bool suspended_on_route_lookup = !pending.result_for (std::chrono::milliseconds (0));
    lane_release.set_value ();
    lane_thread.join ();
    const auto sent = pending.result ();

    app.stop ();
    app_thread.join ();
    provider.close ();
    if (app_failure || app_exit_code != 0 || lane_failure) {
        return 5;
    }
    // The native Session may not exist in this unit scenario. The send outcome
    // is immaterial here: the registered app callback must resume and consume
    // its actor, header, and payload after route lookup has yielded.
    (void) sent;
    return suspended_on_route_lookup ? 0 : 6;
}

int slotless_terminal_reply_is_submitted_without_slot_lookup ()
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;

    // An admission failure answers a request that carries no actor slot. The
    // terminal header then has no slot either, and the session owner must submit
    // it as is instead of dereferencing the empty slot.
    serializer_registry_t serializers;
    actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    auto manager = gateway.manager ();
    stream_t stream;
    session_actor_manager_access_t::attach (manager, stream);
    const stream_header_t request (stream_message_kind_t::request, stream_codec_t::raw,
                                   stream_header_flags_t::has_request_seq, 1, "admission.rejected");
    const auto reply =
      stream_runtime_t::make_terminal_header (stream_message_kind_t::error, request);
    if (reply.actor_slot ())
        return 1;
    int submitted = 0;
    auto sent = session_actor_manager_access_t::submit_terminal (
      stream, reply, zlink::message_t::from (std::string ("rejected")),
      [&] (const stream_header_t &header, const zlink::message_t &) {
          ++submitted;
          if (header.kind () != stream_message_kind_t::error || header.actor_slot ())
              submitted = 100;
          return task_t<void> (result_t<void>::success ());
      });
    if (!sent.result ())
        return 2;
    return submitted == 1 ? 0 : 3;
}

int bound_session_push_detaches_before_direct_sink_entry ()
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;

    auto state = std::make_shared<actor_gateway_state_t> ();
    serializer_registry_t serializers;
    state->serializers = &serializers;
    actor_gateway_runtime_t gateway (state);
    const auto actor = test_actor_ref ("actor-owner", "player", "detached-bound-session", 7);
    // The second detached delivery can trace its completion after this test
    // returns, so the observer owns the flags it writes.
    auto saw_fifo_session = std::make_shared<std::atomic_bool> (false);
    auto saw_completion_session = std::make_shared<std::atomic_bool> (false);
    dispatch_options_t trace_options;
    trace_options.message_flow (message_flow_log_mode_t::detailed);
    dispatch_options_access_t::set_observer_for_tests (
      trace_options,
      [saw_fifo_session, saw_completion_session] (const message_flow_event_t &event) {
          if (event.surface != dispatch_error_surface_t::stream_session
              || event.stream_session_id
                   != std::optional<std::string> (
                     zlink::routing_id_t::from ("session-rid").to_hex ()))
              return;
          if (event.detail_stage == std::optional<std::string> ("fifo_accepted"))
              saw_fifo_session->store (true, std::memory_order_release);
          if (event.detail_stage == std::optional<std::string> ("detached_delivery_complete"))
              saw_completion_session->store (true, std::memory_order_release);
      });
    gateway.set_dispatch (std::move (trace_options));

    // The detached delivery can run after this scope ends, so the sink owns its gate.
    struct sender_gate_t
    {
        std::mutex mutex;
        std::condition_variable changed;
        int started = 0;
        bool release = false;
    };
    auto gate = std::make_shared<sender_gate_t> ();
    auto direct_stream_sink = [gate] (std::string, stream_codec_t,
                                      const zlink::message_t &) -> task_t<void> {
        const auto ordinal = [&] {
            std::unique_lock lock (gate->mutex);
            const auto value = ++gate->started;
            gate->changed.notify_all ();
            if (value == 1)
                gate->changed.wait (lock, [&] { return gate->release; });
            return value;
        }();
        if (ordinal < 1)
            throw framework_exception_t (framework_error_kind_t::internal_failure,
                                         "invalid detached sink order");
        co_return;
    };
    const auto installed = gateway.replace_session_route (
      actor, std::move (direct_stream_sink),
      actor_bound_session_route_t{zlink::routing_id_t::from ("session-owner"),
                                  zlink::routing_id_t::from ("session-rid"), 7, 11, 13, 17, 19, 23,
                                  0});
    if (!installed) {
        return 1;
    }

    auto submitted = std::async (std::launch::async, [&] {
        return gateway.actor_context (actor)
          .bound_session ()
          .send (std::string ("joined"))
          .async ();
    });
    const auto submission_status = submitted.wait_for (std::chrono::milliseconds (100));
    if (submission_status != std::future_status::ready) {
        {
            const std::lock_guard lock (gate->mutex);
            gate->release = true;
        }
        gate->changed.notify_all ();
        return 4;
    }
    auto first = submitted.get ();
    auto second =
      gateway.actor_context (actor).bound_session ().send (std::string ("joined-again")).async ();
    {
        std::unique_lock lock (gate->mutex);
        if (!gate->changed.wait_for (lock, std::chrono::seconds (1),
                                     [&] { return gate->started == 1; })) {
            gate->release = true;
            gate->changed.notify_all ();
            return 2;
        }
        if (gate->started != 1 || first.await_ready () || second.await_ready ()) {
            gate->release = true;
            gate->changed.notify_all ();
            return 3;
        }
        gate->release = true;
    }
    gate->changed.notify_all ();
    const auto first_terminal = first.result_for (std::chrono::seconds (2));
    const auto second_terminal = second.result_for (std::chrono::seconds (2));
    if (!first_terminal || !*first_terminal || !second_terminal || !*second_terminal)
        return 5;
    {
        std::unique_lock lock (gate->mutex);
        if (!gate->changed.wait_for (lock, std::chrono::seconds (1),
                                     [&] { return gate->started == 2; })) {
            return 6;
        }
    }
    test::acknowledge_delivery ();
    if (!saw_fifo_session->load (std::memory_order_acquire)
        || !saw_completion_session->load (std::memory_order_acquire))
        return 8;
    return 0;
}

int reliable_remote_bound_session_push_waits_for_local_transport ()
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    using namespace std::chrono_literals;

    serializer_registry_t serializers;
    actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto actor = test_actor_ref ("actor-owner", "player", "remote-bound-push", 7);
    const auto owner = zlink::routing_id_t::from ("remote-session-owner");
    const auto rid = zlink::routing_id_t::from ("remote-session");
    if (!gateway.record_bound_session_route (actor, owner, {}, rid, 11, 13, 17, 19))
        return 1;

    auto entered = std::make_shared<std::promise<void>> ();
    auto started = entered->get_future ();
    auto admission = std::make_shared<task_completion_source_t<result_t<void>>> ();
    auto submissions = std::make_shared<std::atomic_uint> (0);
    gateway.on_bound_session_send (
      [entered, admission, submissions, owner,
       rid] (const actor_ref_t &, const actor_bound_session_route_t &route, const stream_header_t &,
             const zlink::message_t &, std::optional<std::uint8_t> channel) {
          if (route.node_rid != owner || route.session_rid != rid || channel)
              return task_t<result_t<void>> (
                result_t<result_t<void>>::success (result_t<void>::failure (
                  framework_error_kind_t::internal_failure, "unexpected remote push route")));
          if (++*submissions == 1)
              entered->set_value ();
          return admission->task ();
      });

    auto pending =
      gateway.actor_context (actor).bound_session ().send (std::string ("remote")).async ();
    const bool started_send = started.wait_for (2s) == std::future_status::ready;
    const bool completed_before_transport = pending.await_ready ();
    // Only the sending node's transport is represented here. No remote handler is driven.
    admission->complete (result_t<result_t<void>>::success (result_t<void>::success ()));
    const auto terminal = pending.result_for (2s);
    return started_send && !completed_before_transport && terminal && *terminal
               && submissions->load () == 1
             ? 0
             : 2;
}

namespace
{
int bound_session_push_keeps_original_native_writer (bool reliable)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;

    namespace stateful = runtime::stateful;
    auto builder = test::runtime_failure_builder ();
    builder.stream ("trace").bind ("udp://127.0.0.1:0");
    serializer_registry_t serializers;
    bind_stream_serializers (builder, serializers);
    auto streams = stream_runtime_t::from (builder);
    auto stream = streams.open_session ("trace");
    streams.attach_unreliable_receive (stream, {});
    actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    auto manager = gateway.manager ();
    session_actor_manager_access_t::attach (manager, stream);
    auto registry = std::make_shared<stateful::stream_session_registry_t> (
      [] (const std::string &) { return std::optional<stateful::object_ref_t>{}; });
    session_actor_manager_access_t::bind_disconnect (manager, {}, {});

    const auto ref = test_actor_ref ("actor-owner", "player", "admitted-rebind", 7);
    const auto owner = zlink::routing_id_t::from ("session-owner");
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "admitted-rebind", 7, 13, "mesh", "actor-owner"};
    const auto observations =
      std::make_shared<test::telemetry_observations_t<message_flow_event_t>> ();
    const auto mode =
      std::make_shared<std::atomic<message_flow_log_mode_t>> (message_flow_log_mode_t::detailed);
    dispatch_options_t dispatch;
    dispatch.message_flow (message_flow_log_mode_t::detailed);
    dispatch_options_access_t::set_live_mode (dispatch, mode);
    dispatch_options_access_t::set_observer_for_tests (
      dispatch, [observations] (const auto &event) { observations->record (event); });
    gateway.set_dispatch (std::move (dispatch));

    const auto publish = [&] (const zlink::routing_id_t &rid, std::uint64_t generation) {
        auto connection = registry->open (rid.to_hex ());
        const auto [error, binding] =
          registry->bind_remote (connection, actor, 11, 17, {}, generation);
        if (error != stateful::stateful_error_t::none || binding.binding_generation != generation)
            return false;
        gateway.bind_session_stream (actor.key, stream, stream_codec_t::json, stream.session_id (),
                                     generation, ref, 1);
        return static_cast<bool> (gateway.record_bound_session_route (
          ref, owner, registry, rid, 11, 13, 17, generation, 0, 0, false, {}, 0));
    };
    auto current = zlink::routing_id_t::from ("original-session");
    if (!publish (current, 19))
        return 1;
    for (int attempt = 0; attempt != 3; ++attempt) {
        const bool fails = attempt == 1;
        auto writer = std::make_shared<task_completion_source_t<void>> ();
        auto entered = std::make_shared<std::promise<void>> ();
        auto started = entered->get_future ();
        auto submissions = std::make_shared<std::atomic_uint> (0);
        streams.attach_transport_writer (
          stream,
          [writer, entered, submissions] (const stream_header_t &, const zlink::message_t &) {
              if (++*submissions == 1)
                  entered->set_value ();
              return writer->task ();
          });
        if (attempt == 2)
            mode->store (message_flow_log_mode_t::off);
        auto call = gateway.actor_context (ref).bound_session ().send (std::string ("push"));
        test::acknowledge_delivery ();
        if (!observations->snapshot ().empty ())
            return 2;
        mode->store (message_flow_log_mode_t::detailed);
        auto pending = reliable ? call.async () : call.unreliable (255).async ();
        const bool writer_started =
          started.wait_for (std::chrono::seconds (2)) == std::future_status::ready;
        const bool completed_before_writer = pending.await_ready ();
        auto next = zlink::routing_id_t::from ("next-session-" + std::to_string (attempt));
        const bool rebound = writer_started && publish (next, 20 + attempt);
        writer->complete (
          fails ? result_t<void>::failure (framework_error_kind_t::unavailable, "sink failure")
                : result_t<void>::success ());
        if (!writer_started)
            return 3;
        if (!rebound)
            return 4;
        const auto terminal = pending.result_for (std::chrono::seconds (2));
        if (completed_before_writer || submissions->load () != 1 || !terminal
            || (fails ? *terminal || terminal->error_kind () != framework_error_kind_t::unavailable
                      : !*terminal))
            return 5;
        const auto expected_id = current.to_hex ();
        const bool expect_owner_drop = reliable && fails;
        const auto completion = [&] (const auto &event) {
            if (expect_owner_drop)
                return event.detail_stage == "session_owner_push"
                       && event.outcome == message_flow_outcome_t::dropped
                       && event.reason == message_flow_reason_t::target_closed
                       && event.stream_session_id == expected_id;
            return event.detail_stage == "detached_delivery_complete"
                   && event.detail_result == (fails ? "failed" : "ok")
                   && event.stream_session_id == expected_id;
        };
        {
            std::unique_lock lock (observations->mutex);
            if (!observations->changed.wait_for (lock, std::chrono::seconds (2), [&] {
                    return std::any_of (observations->events.begin (), observations->events.end (),
                                        completion);
                })) {
                std::cerr << "bound Session push trace incomplete: reliable=" << reliable
                          << ", failed=" << fails << ", session=" << expected_id << '\n';
                return 6;
            }
            const auto drops = std::count_if (
              observations->events.begin (), observations->events.end (),
              [] (const auto &event) { return event.outcome == message_flow_outcome_t::dropped; });
            if (drops != (expect_owner_drop ? 1 : 0))
                return 7;
            observations->events.clear ();
        }
        current = std::move (next);
    }
    return 0;
}
} // namespace

int admitted_bound_session_delivery_keeps_original_session_after_rebind ()
{
    return bound_session_push_keeps_original_native_writer (false);
}

int reliable_native_bound_session_push_waits_for_stream_writer ()
{
    return bound_session_push_keeps_original_native_writer (true);
}
} // namespace zlink::framework::test::actor_gateway
