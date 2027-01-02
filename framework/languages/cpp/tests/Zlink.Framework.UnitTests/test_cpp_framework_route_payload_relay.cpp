/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/json.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <channel-header-v1.pb.h>
#include "runtime/mesh/mesh_node_host_service.hpp"
#include <zlink/framework.hpp>
#include "runtime/channels/route_handler_invoker.hpp"
#include "runtime/channels/route_packet_dispatcher.hpp"
#include "runtime/mesh/mesh_record_dispatcher.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/codecs/serializer_test_access.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "../support/allocation_counter.hpp"
#include "../support/telemetry_observation.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/route_payload_fixture.hpp"
#include "../support/scope_exit.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "../support/loopback_tcp_endpoint.hpp"
#include "../support/cpp_source_root.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <coroutine>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <new>
#include <optional>
#include <sstream>
#include <thread>
#include <tuple>
#include <utility>

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
namespace zlink::framework::detail
{
extern thread_local runtime::offload_executor_t *blocking_call_executor_for_tests;
}
#endif


using namespace zlink::framework;

namespace
{
using test::count_dropped_pushes;
using test::observe_bound_session_push;

TEST (RoutePayloadOwnership, RemoteUnreliableChannelsProgressIndependently)
{
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "channel-actor", 1, {});
    auto gate = std::make_shared<task_completion_source_t<result_t<void>>> ();
    auto entered = std::make_shared<std::promise<void>> ();
    auto channel_gate = std::make_shared<task_completion_source_t<result_t<void>>> ();
    auto calls = std::make_shared<std::atomic_size_t> (0);
    gateway.on_bound_session_send (
      [gate, channel_gate, entered,
       calls] (const actor_ref_t &, const detail::actor_bound_session_route_t &,
               const detail::stream_header_t &, const zlink::message_t &body,
               std::optional<std::uint8_t> channel) -> task_t<result_t<void>> {
          if (!channel) {
              entered->set_value ();
              co_return co_await gate->task ();
          }
          if (*channel == 3) {
              const auto index = calls->fetch_add (1);
              EXPECT_EQ (body.to_string (), index == 0 ? "41" : "42");
              if (index == 0)
                  co_return co_await channel_gate->task ();
          }
          co_return result_t<void>::success ();
      });
    ASSERT_TRUE (
      gateway.record_bound_session_route (actor, zlink::routing_id_t::from ("owner-node"), {},
                                          zlink::routing_id_t::from ("session"), 1, 1, 1, 1));
    auto session = gateway.actor_context (actor).bound_session ();
    test::scope_exit_t release ([&] {
        channel_gate->complete (result_t<result_t<void>>::success (result_t<void>::success ()));
        gate->complete (result_t<result_t<void>>::success (result_t<void>::success ()));
    });
    auto held = session.send (40).async ();
    ASSERT_EQ (entered->get_future ().wait_for (std::chrono::seconds (5)),
               std::future_status::ready);
    auto first = session.send (41).unreliable (3).async ();
    auto last = session.send (42).unreliable (3).async ();
    auto other = session.send (43).unreliable (4).async ();
    const auto independent = other.result_for (std::chrono::seconds (5));
    ASSERT_TRUE (independent);
    EXPECT_TRUE (*independent);
    EXPECT_FALSE (last.await_ready ());
    channel_gate->complete (result_t<result_t<void>>::success (result_t<void>::success ()));
    for (auto *push : {&first, &last}) {
        auto result = push->result_for (std::chrono::seconds (5));
        ASSERT_TRUE (result);
        EXPECT_TRUE (*result);
    }
    EXPECT_EQ (calls->load (), 2u);
    EXPECT_FALSE (held.await_ready ());
    gate->complete (result_t<result_t<void>>::success (result_t<void>::success ()));
    EXPECT_TRUE (held.result ());
}

TEST (RoutePayloadOwnership, LocalUnreliablePushBypassesReservedReply)
{
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    auto builder = test::runtime_failure_builder ();
    builder.stream ("channels").bind ("tcp://127.0.0.1:0");
    auto streams = detail::stream_runtime_t::from (builder);
    auto stream = streams.open_session ("channels");
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "channel-actor", 1, {});
    std::vector<std::string> values;
    streams.attach_transport_writer (
      stream, [&] (const detail::stream_header_t &header, const zlink::message_t &body) {
          if (header.unreliable)
              values.push_back (body.to_string ());
          return task_t<void> (result_t<void>::success ());
      });
    gateway.bind_session_stream ("channel-actor", stream, stream_codec_t::json,
                                 stream.session_id (), 1, actor, 1);
    const auto rid = zlink::routing_id_t::from ("local-session");
    ASSERT_TRUE (gateway.record_bound_session_route (
      actor, zlink::routing_id_t::from ("actor-node"), {}, rid, 1, 1, 1, 11));
    auto barrier = gateway.reserve_bound_session_reply ("channel-actor", 1, rid, 11);
    ASSERT_TRUE (barrier && barrier ());
    auto session = gateway.actor_context (actor).bound_session ();
    auto held = session.send (40).async ();
    EXPECT_FALSE (held.await_ready ());
    for (int value : {41, 42}) {
        auto push = session.send (value).unreliable (3).async ();
        ASSERT_TRUE (push.await_ready ());
        EXPECT_TRUE (push.result ());
    }
    EXPECT_EQ (values, (std::vector<std::string>{"41", "42"}));
    EXPECT_FALSE (held.await_ready ());
    barrier = {};
    EXPECT_TRUE (held.result ());
}

enum class binding_loss_t
{
    unbind,
    replace,
    retire,
    destroy
};

void expect_queued_push_unavailable (binding_loss_t loss)
{
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto observations = observe_bound_session_push (gateway);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "lost-route-actor", 1, {});
    const auto owner = zlink::routing_id_t::from ("owner-node");
    const auto session_rid = zlink::routing_id_t::from ("lost-route-session");
    auto gate = std::make_shared<task_completion_source_t<result_t<void>>> ();
    auto sender_calls = std::make_shared<std::atomic_size_t> (0);
    auto unreliable_frames = std::make_shared<std::atomic_size_t> (0);
    auto held_entered = std::make_shared<std::atomic_bool> (false);
    // The sender is installed before the route so the route records the owner sink whose fence
    // is re-read at dispatch (make_session_owner_sink).
    gateway.on_bound_session_send (
      [gate, sender_calls, unreliable_frames,
       held_entered] (const actor_ref_t &, const detail::actor_bound_session_route_t &,
                      const detail::stream_header_t &, const zlink::message_t &,
                      std::optional<std::uint8_t> channel) -> task_t<result_t<void>> {
          const auto index = sender_calls->fetch_add (1);
          if (channel && index != 0)
              ++*unreliable_frames;
          if (index == 0) {
              held_entered->store (true);
              auto terminal = co_await gate->task ();
              co_return terminal;
          }
          co_return result_t<void>::success ();
      });
    ASSERT_TRUE (gateway.record_bound_session_route (actor, owner, {}, session_rid, 1, 1, 1, 1));

    if (loss == binding_loss_t::destroy) {
        gateway.on_bound_session_unbound (
          [] (actor_ref_t, detail::actor_bound_session_route_t) -> task_t<bool> {
              co_return true;
          });
    }
    auto session = gateway.actor_context (actor).bound_session ();
    test::scope_exit_t release_gate (
      [&] { gate->complete (result_t<result_t<void>>::success (result_t<void>::success ())); });
    auto held = session.send (std::string ("held")).unreliable (3).async ();
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (!held_entered->load () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    ASSERT_TRUE (held_entered->load ());

    auto submission = session.send (std::string ("unreliable")).unreliable (3).async ();
    EXPECT_FALSE (submission.await_ready ());
    EXPECT_EQ (sender_calls->load (), 1u);

    switch (loss) {
        case binding_loss_t::destroy:
            ASSERT_TRUE (gateway.destroy_actor (actor));
            break;
        case binding_loss_t::unbind:
            gateway.unbind_session_stream (std::string (actor.actor_id ().value ()));
            break;
        case binding_loss_t::replace:
            ASSERT_TRUE (gateway.record_bound_session_route (
              actor, owner, {}, zlink::routing_id_t::from ("replacement-session"), 1, 1, 1, 2));
            break;
        case binding_loss_t::retire:
            ASSERT_TRUE (gateway.retire_bound_session_route (actor, owner, 1, session_rid, 1));
            break;
    }
    if (loss != binding_loss_t::replace) {
        SCOPED_TRACE ("fresh push after binding loss");
        EXPECT_EQ (session.send (42).async ().result ().error_kind (),
                   framework_error_kind_t::invalid_operation);
        EXPECT_EQ (session.send (42).unreliable (3).async ().result ().error_kind (),
                   framework_error_kind_t::invalid_operation);
    }
    // Destroy with Unbound drains admitted pushes. The owner sink rechecks
    // the route after the first push completes and rejects the retired binding.
    if (loss == binding_loss_t::destroy)
        EXPECT_FALSE (submission.await_ready ());
    else
        EXPECT_TRUE (submission.await_ready ()) << "queued push remains pending after binding loss";
    EXPECT_TRUE (gate->complete (result_t<result_t<void>>::success (result_t<void>::success ())));

    EXPECT_TRUE (held.result ());
    const auto result = submission.result ();
    EXPECT_FALSE (result);
    EXPECT_TRUE (result.error () && result.error_kind () == framework_error_kind_t::unavailable);
    EXPECT_EQ (sender_calls->load (), 1u);
    EXPECT_EQ (unreliable_frames->load (), 0u);
    test::acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (2));
    EXPECT_EQ (count_dropped_pushes (observations->snapshot ()), 0u);
}

} // namespace

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushQueuedAtDestroyIsUnavailable)
{
    expect_queued_push_unavailable (binding_loss_t::destroy);
}

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushQueuedAtUnbindIsUnavailable)
{
    expect_queued_push_unavailable (binding_loss_t::unbind);
}

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushQueuedAtReplacementIsUnavailable)
{
    expect_queued_push_unavailable (binding_loss_t::replace);
}

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushLosingRouteAfterAdmissionIsUnavailable)
{
    expect_queued_push_unavailable (binding_loss_t::retire);
}

namespace
{
enum class held_stream_action_t
{
    peer_close,
    local_close,
    replace,
    reject_replacement,
    reject_overlapping_replacements,
    reject_overlapping_route_publication,
    reject_first_accept_second,
    reject_first_reject_second,
    accept_first_reject_second,
    cancel_before_publication
};

void expect_held_stream_push (held_stream_action_t action)
{
    serializer_registry_t serializers;
    auto state = std::make_shared<detail::actor_gateway_state_t> ();
    detail::actor_gateway_runtime_t gateway (state);
    gateway.bind_serializers (serializers);
    auto manager = gateway.manager ();
    auto builder = test::runtime_failure_builder ();
    builder.stream ("fifo-close").bind ("tcp://127.0.0.1:0");
    auto streams = detail::stream_runtime_t::from (builder);
    auto stream = streams.open_session ("fifo-close");
    detail::session_actor_manager_access_t::attach (manager, stream);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "fifo-close-actor", 1, {});
    std::promise<void> entered;
    std::promise<void> release;
    auto release_writer = release.get_future ();
    std::atomic_size_t writer_calls{0};
    streams.attach_transport_writer (
      stream, [&] (const detail::stream_header_t &header, const zlink::message_t &) {
          if ((header.kind () == detail::stream_message_kind_t::send || header.unreliable)
              && writer_calls++ == 0) {
              entered.set_value ();
              release_writer.wait ();
          }
          return task_t<void> (result_t<void>::success ());
      });
    ASSERT_TRUE (manager.bind (actor).async ().result ());
    const auto owner = zlink::routing_id_t::from ("actor-node");
    const bool publish_route = action == held_stream_action_t::reject_overlapping_route_publication;
    if (publish_route) {
        ASSERT_TRUE (gateway.record_bound_session_route (
          actor, owner, {}, zlink::routing_id_t::from ("old-route"), 1, 1, 1, 11));
    }
    auto held = std::async (std::launch::async, [&] {
        return gateway.actor_context (actor)
          .bound_session ()
          .send (42)
          .unreliable (3)
          .async ()
          .result ();
    });
    bool writer_released = false;
    test::scope_exit_t unblock_writer ([&] {
        if (!writer_released)
            release.set_value ();
    });
    ASSERT_EQ (entered.get_future ().wait_for (std::chrono::seconds (5)),
               std::future_status::ready);
    auto queued = gateway.actor_context (actor).bound_session ().send (43).unreliable (3).async ();
    ASSERT_FALSE (queued.await_ready ());

    auto completions = std::make_shared<std::atomic_size_t> (0);
    state->sync ([&] {
        auto &entry = state->pending_bound_session_sends.begin ()->second.entries.back ();
        auto complete = std::move (entry->completion);
        entry->completion = [completions, complete = std::move (complete)] (result_t<void> result) {
            ++*completions;
            complete (std::move (result));
        };
    });

    if (action == held_stream_action_t::replace
        || action == held_stream_action_t::reject_replacement
        || action == held_stream_action_t::reject_overlapping_replacements || publish_route
        || action == held_stream_action_t::reject_first_accept_second
        || action == held_stream_action_t::reject_first_reject_second
        || action == held_stream_action_t::accept_first_reject_second
        || action == held_stream_action_t::cancel_before_publication) {
        auto replacement = gateway.manager ();
        auto next = streams.open_session ("fifo-close");
        detail::session_actor_manager_access_t::attach (replacement, next);
        streams.attach_transport_writer (
          next, [] (const detail::stream_header_t &, const zlink::message_t &) {
              return task_t<void> (result_t<void>::success ());
          });
        if (action == held_stream_action_t::reject_replacement) {
            detail::session_actor_manager_access_t::bind_native (
              replacement,
              [state] (actor_ref_t, std::uint64_t, std::uint16_t,
                       std::function<void ()> publish) -> request_task_t<void> {
                  state->sync (publish);
                  throw framework_exception_t (framework_error_kind_t::rejected,
                                               "test rejected the provisional bind");
                  co_return;
              });
        }
        if (action == held_stream_action_t::cancel_before_publication) {
            task_completion_source_t<void> allow_publish;
            std::optional<task_t<void>> child_reply;
            const auto run_child = [] (std::shared_ptr<detail::actor_gateway_state_t> state,
                                       actor_ref_t actor, task_t<void> gate,
                                       std::function<void ()> publish) -> request_task_t<void> {
                co_await gate;
                detail::actor_gateway_runtime_t (state)
                  .record_bound_session_route_transition (actor,
                                                          {zlink::routing_id_t::from ("actor-node"),
                                                           zlink::routing_id_t::from ("late-route"),
                                                           1, 1, 1, 1, 12},
                                                          std::move (publish))
                  .value ();
            };
            detail::session_actor_manager_access_t::bind_native (
              replacement, [&] (actor_ref_t actor, std::uint64_t, std::uint16_t,
                                std::function<void ()> publish) {
                  // The producer can outlive a waiter on its application-owned reply.
                  const auto previous = detail::exchange_wait_owner ({});
                  auto producer = run_child (state, std::move (actor), allow_publish.task (),
                                             std::move (publish));
                  auto child = detail::project_request_reply<void> (
                    producer, [] (const result_t<void> &terminal) { return terminal; });
                  detail::exchange_wait_owner (previous);
                  child_reply.emplace (detail::request_task_access_t::physical_reply (child));
                  return child;
              });
            test::scope_exit_t settle_child ([&] {
                allow_publish.complete (result_t<void>::failure (
                  framework_error_kind_t::rejected, "test discarded pending publication"));
            });
            std::stop_source wait_owner;
            const auto previous = detail::exchange_wait_owner (wait_owner.get_token ());
            const auto incoming = replacement.bind (actor).async ();
            detail::exchange_wait_owner (previous);
            ASSERT_TRUE (child_reply);
            ASSERT_FALSE (child_reply->await_ready ());
            ASSERT_TRUE (wait_owner.request_stop ());
            const auto rolled_back =
              detail::request_task_access_t::physical_reply (incoming).result_for (
                std::chrono::seconds (5));
            ASSERT_TRUE (rolled_back);
            EXPECT_EQ (rolled_back->error_kind (), framework_error_kind_t::shutting_down);
            EXPECT_FALSE (child_reply->await_ready ());
            ASSERT_TRUE (manager.find ("fifo-close-actor"));
            ASSERT_TRUE (allow_publish.complete (result_t<void>::success ()));
            const auto late = child_reply->result_for (std::chrono::seconds (5));
            ASSERT_TRUE (late);
            EXPECT_FALSE (*late);
            if (late->error ())
                EXPECT_EQ (late->error_kind (), framework_error_kind_t::unavailable);
            EXPECT_TRUE (manager.find ("fifo-close-actor"));
            EXPECT_FALSE (queued.await_ready ());
            writer_released = true;
            release.set_value ();
            ASSERT_TRUE (held.get ());
            const auto resumed = queued.result_for (std::chrono::seconds (5));
            ASSERT_TRUE (resumed);
            EXPECT_TRUE (*resumed);
            EXPECT_EQ (writer_calls.load (), 2u);
            EXPECT_EQ (completions->load (), 1u);
            return;
        }
        if (action != held_stream_action_t::replace
            && action != held_stream_action_t::reject_replacement) {
            task_completion_source_t<void> first_terminal;
            task_completion_source_t<void> second_terminal;
            detail::session_actor_manager_access_t::bind_native (
              replacement,
              [state, &first_terminal] (actor_ref_t, std::uint64_t, std::uint16_t,
                                        std::function<void ()> publish) -> request_task_t<void> {
                  state->sync (publish);
                  co_await first_terminal.task ();
              });
            auto first = replacement.bind (actor).async ();
            test::scope_exit_t settle_first ([&] {
                first_terminal.complete (result_t<void>::failure (framework_error_kind_t::rejected,
                                                                  "first replacement rejected"));
            });
            ASSERT_FALSE (first.await_ready ());

            auto other = gateway.manager ();
            auto last = streams.open_session ("fifo-close");
            detail::session_actor_manager_access_t::attach (other, last);
            streams.attach_transport_writer (
              last, [] (const detail::stream_header_t &, const zlink::message_t &) {
                  return task_t<void> (result_t<void>::success ());
              });
            detail::session_actor_manager_access_t::bind_native (
              other,
              [&] (actor_ref_t actor, std::uint64_t token, std::uint16_t,
                   std::function<void ()> publish) -> request_task_t<void> {
                  if (publish_route) {
                      const auto published = gateway.record_bound_session_route_transition (
                        actor,
                        {owner, zlink::routing_id_t::from ("provisional-route"), 1, 1, 1, 1, 12},
                        std::move (publish));
                      EXPECT_TRUE (published);
                      if (published && published.value ().current)
                          EXPECT_EQ (published.value ().current->binding_token, token);
                      EXPECT_FALSE (queued.await_ready ())
                        << "route publication settled another bind's FIFO";
                  } else {
                      state->sync (publish);
                  }
                  co_await second_terminal.task ();
              });
            const auto second = other.bind (actor).async ();
            test::scope_exit_t settle_second ([&] {
                second_terminal.complete (result_t<void>::failure (framework_error_kind_t::rejected,
                                                                   "second replacement rejected"));
            });
            ASSERT_FALSE (second.await_ready ());
            const bool first_wins = action == held_stream_action_t::accept_first_reject_second;
            const bool second_wins = action == held_stream_action_t::reject_first_accept_second;
            const auto finish = [] (auto &source, const auto &request, bool succeeds) {
                ASSERT_TRUE (source.complete (
                  succeeds ? result_t<void>::success ()
                           : result_t<void>::failure (framework_error_kind_t::rejected,
                                                      "provisional binding rejected")));
                const auto terminal =
                  detail::request_task_access_t::physical_reply (request).result_for (
                    std::chrono::seconds (5));
                ASSERT_TRUE (terminal);
                if (succeeds)
                    EXPECT_TRUE (*terminal);
                else
                    EXPECT_EQ (terminal->error_kind (), framework_error_kind_t::rejected);
            };
            if (action == held_stream_action_t::reject_overlapping_replacements || publish_route) {
                finish (second_terminal, second, false);
                EXPECT_FALSE (queued.await_ready ()) << "B rollback settled O before A finished";
                finish (first_terminal, first, false);
            } else {
                finish (first_terminal, first, first_wins);
                EXPECT_EQ (queued.await_ready (), first_wins)
                  << "O FIFO must remain suspended while B can still roll back to O";
                finish (second_terminal, second, second_wins);
            }

            const auto expected_session = first_wins    ? next.session_id ()
                                          : second_wins ? last.session_id ()
                                                        : stream.session_id ();
            EXPECT_EQ (state->sync ([&] {
                const auto &record = state->actors_by_id.at ("fifo-close-actor");
                EXPECT_TRUE (record.bound);
                return record.binding_session_id;
            }),
                       expected_session);
            if (!first_wins && !second_wins)
                EXPECT_TRUE (manager.find ("fifo-close-actor"));
            else if (first_wins)
                EXPECT_TRUE (replacement.find ("fifo-close-actor"));
            else
                EXPECT_TRUE (other.find ("fifo-close-actor"));

            writer_released = true;
            release.set_value ();
            ASSERT_TRUE (held.get ());
            const auto terminal = queued.result_for (std::chrono::seconds (5));
            ASSERT_TRUE (terminal);
            if (first_wins || second_wins)
                EXPECT_EQ (terminal->error_kind (), framework_error_kind_t::unavailable);
            else
                EXPECT_TRUE (*terminal);
            EXPECT_EQ (writer_calls.load (), first_wins || second_wins ? 1u : 2u);
            EXPECT_EQ (completions->load (), 1u);
            return;
        }
        const auto binding = replacement.bind (actor).async ().result ();
        if (action == held_stream_action_t::replace) {
            ASSERT_TRUE (binding);
            ASSERT_TRUE (queued.await_ready ());
            EXPECT_EQ (queued.result ().error_kind (), framework_error_kind_t::unavailable);
            EXPECT_EQ (writer_calls.load (), 1u);
        } else {
            ASSERT_EQ (binding.error_kind (), framework_error_kind_t::rejected);
            EXPECT_TRUE (manager.find ("fifo-close-actor"));
            EXPECT_FALSE (queued.await_ready ());
            writer_released = true;
            release.set_value ();
            ASSERT_TRUE (held.get ());
            EXPECT_TRUE (queued.result ());
            EXPECT_EQ (writer_calls.load (), 2u);
        }
        return;
    }

    auto disconnect_terminal = std::make_shared<task_completion_source_t<void>> ();
    state->disconnect_dispatcher =
      [disconnect_terminal] (const actor_ref_t &,
                             const std::optional<runtime::stateful::stream_binding_t> &) {
          return disconnect_terminal->task ();
      };
    const bool peer_close = action == held_stream_action_t::peer_close;
    if (peer_close)
        streams.mark_disconnected (stream);
    else
        streams.mark_connection_closed (stream);
    auto disconnected = detail::session_actor_manager_access_t::disconnect_async (
      manager, peer_close ? detail::bound_session_stop_reason_t::binding_lost
                          : detail::bound_session_stop_reason_t::shutdown);
    EXPECT_TRUE (queued.await_ready ()) << "queued push remains pending during STREAM close";
    if (peer_close) {
        SCOPED_TRACE ("fresh push while the disconnect callback is pending");
        auto session = gateway.actor_context (actor).bound_session ();
        EXPECT_EQ (session.send (42).async ().result ().error_kind (),
                   framework_error_kind_t::invalid_operation);
        EXPECT_EQ (session.send (42).unreliable (3).async ().result ().error_kind (),
                   framework_error_kind_t::invalid_operation);
    }
    disconnect_terminal->complete (result_t<void>::success ());
    ASSERT_TRUE (disconnected.result ());
    ASSERT_TRUE (queued.await_ready ());
    EXPECT_EQ (queued.result ().error_kind (), action == held_stream_action_t::peer_close
                                                 ? framework_error_kind_t::unavailable
                                                 : framework_error_kind_t::shutting_down);
    EXPECT_EQ (writer_calls.load (), 1u);
}
} // namespace

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushQueuedAtPeerStreamCloseIsUnavailable)
{
    expect_held_stream_push (held_stream_action_t::peer_close);
}

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushQueuedAtLocalStreamCloseIsShuttingDown)
{
    expect_held_stream_push (held_stream_action_t::local_close);
}

TEST (RoutePayloadOwnership, BoundSessionUnreliablePushQueuedAtDirectStreamReplacementIsUnavailable)
{
    expect_held_stream_push (held_stream_action_t::replace);
}

TEST (RoutePayloadOwnership, BoundSessionQueuedPushSurvivesRejectedDirectStreamReplacement)
{
    expect_held_stream_push (held_stream_action_t::reject_replacement);
}

TEST (RoutePayloadOwnership, StreamlessSessionBindLeavesNoProvisionalBinding)
{
    serializer_registry_t serializers;
    auto state = std::make_shared<detail::actor_gateway_state_t> ();
    detail::actor_gateway_runtime_t gateway (state);
    gateway.bind_serializers (serializers);
    auto original = gateway.manager ();
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "streamless-bind-actor", 1, {});

    // Exercise the no-record and existing-record branches before attaching a STREAM.
    ASSERT_TRUE (original.bind (actor).async ().result ());
    EXPECT_TRUE (state->sync ([&] { return state->provisional_session_bindings.empty (); }));
    ASSERT_TRUE (original.bind (actor).async ().result ());
    EXPECT_TRUE (state->sync ([&] { return state->provisional_session_bindings.empty (); }));

    auto builder = test::runtime_failure_builder ();
    builder.stream ("streamless-bind").bind ("tcp://127.0.0.1:0");
    auto streams = detail::stream_runtime_t::from (builder);
    auto original_stream = streams.open_session ("streamless-bind");
    auto replacement_stream = streams.open_session ("streamless-bind");
    const auto write = [] (const detail::stream_header_t &, const zlink::message_t &) {
        return task_t<void> (result_t<void>::success ());
    };
    streams.attach_transport_writer (original_stream, write);
    streams.attach_transport_writer (replacement_stream, write);
    detail::session_actor_manager_access_t::attach (original, original_stream);
    ASSERT_TRUE (original.bind (actor).async ().result ());

    auto replacement = gateway.manager ();
    detail::session_actor_manager_access_t::attach (replacement, replacement_stream);
    detail::session_actor_manager_access_t::bind_native (
      replacement,
      [state] (actor_ref_t, std::uint64_t, std::uint16_t,
               std::function<void ()> publish) -> request_task_t<void> {
          state->sync (publish);
          throw framework_exception_t (framework_error_kind_t::rejected,
                                       "test rejected the provisional bind");
          co_return;
      });
    EXPECT_EQ (replacement.bind (actor).async ().result ().error_kind (),
               framework_error_kind_t::rejected);
    EXPECT_TRUE (original.find ("streamless-bind-actor"));
    EXPECT_FALSE (replacement.find ("streamless-bind-actor"));
    EXPECT_TRUE (state->sync ([&] { return state->provisional_session_bindings.empty (); }));
}

TEST (RoutePayloadOwnership, SessionBindRollbackRestoresMissingContextStream)
{
    detail::actor_gateway_state_t state;
    detail::session_actor_binding_context_t context;
    const std::string actor_id = "rollback-actor";
    auto stream_state = std::make_shared<detail::stream_state_t> ();
    state.sync ([&] {
        context.actor_tokens.emplace (actor_id, 2);
        auto &binding = state.provisional_session_bindings.try_emplace (2).first->second;
        binding.previous_context_token = 1;
        binding.previous_context_ready = true;
        binding.previous_context_stream = stream_state;

        EXPECT_TRUE (context.settle_binding_on_lane (state, actor_id, 2, binding, false));
        EXPECT_EQ (context.actor_tokens.at (actor_id), 1u);
        EXPECT_TRUE (context.ready_actors.contains (actor_id));
        EXPECT_EQ (context.actor_streams.at (actor_id).lock (), stream_state);
    });
}

TEST (RoutePayloadOwnership, BoundSessionQueuedPushSurvivesOverlappingBindRollbacks)
{
    expect_held_stream_push (held_stream_action_t::reject_overlapping_replacements);
}

TEST (RoutePayloadOwnership, BoundSessionQueuedPushSurvivesOverlappingRoutePublication)
{
    expect_held_stream_push (held_stream_action_t::reject_overlapping_route_publication);
}

TEST (RoutePayloadOwnership, BoundSessionOverlappingBindRejectsFirstAndAcceptsSecond)
{
    expect_held_stream_push (held_stream_action_t::reject_first_accept_second);
}

TEST (RoutePayloadOwnership, BoundSessionOverlappingBindRejectsFirstThenSecond)
{
    expect_held_stream_push (held_stream_action_t::reject_first_reject_second);
}

TEST (RoutePayloadOwnership, BoundSessionOverlappingBindAcceptsFirstAndRejectsSecond)
{
    expect_held_stream_push (held_stream_action_t::accept_first_reject_second);
}

TEST (RoutePayloadOwnership, BoundSessionCancelledBindDiscardsLateNativePublication)
{
    expect_held_stream_push (held_stream_action_t::cancel_before_publication);
}

TEST (RoutePayloadOwnership, BoundSessionPushWithoutBindingIsInvalidOperation)
{
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "unbound-actor", 1, {});
    auto session = gateway.actor_context (actor).bound_session ();
    EXPECT_EQ (session.send (42).async ().result ().error_kind (),
               framework_error_kind_t::invalid_operation);
    EXPECT_EQ (session.send (42).unreliable (3).async ().result ().error_kind (),
               framework_error_kind_t::invalid_operation);
}

TEST (RoutePayloadOwnership, NativeBoundSessionSnapshotCannotEnqueueAfterUnbind)
{
    using namespace runtime::stateful;
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    auto manager = gateway.manager ();
    auto builder = test::runtime_failure_builder ();
    builder.stream ("native-fifo").bind ("tcp://127.0.0.1:0");
    auto streams = detail::stream_runtime_t::from (builder);
    auto stream = streams.open_session ("native-fifo");
    detail::session_actor_manager_access_t::attach (manager, stream);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "native-fifo-actor", 1, {});
    const object_ref_t ref{object_kind_t::actor, "native-fifo-actor", 1, 1, "mesh", "actor-node"};
    auto registry = std::make_shared<stream_session_registry_t> (
      [ref] (const std::string &) { return std::make_optional (ref); });
    detail::session_actor_manager_access_t::bind_disconnect (manager, {}, {});
    ASSERT_TRUE (manager.bind (actor).async ().result ());
    const auto connection = registry->open ("native-fifo");
    const auto [error, binding] = registry->bind_remote (connection, ref, 1, 1);
    ASSERT_EQ (error, stateful_error_t::none);
    ASSERT_TRUE (
      gateway.record_bound_session_route (actor, zlink::routing_id_t::from ("actor-node"), registry,
                                          zlink::routing_id_t::from ("native-fifo"), 1, 1, 1,
                                          binding.binding_generation, 0, 0, false, {}, 0));
    auto session = gateway.actor_context (actor).bound_session ();
    auto reliable = session.send (42);
    auto unreliable = session.send (43);
    gateway.unbind_session_stream ("native-fifo-actor");
    ASSERT_TRUE (registry->is_current (binding));

    const auto stale_reliable = reliable.async ().result ();
    EXPECT_FALSE (stale_reliable) << "retired native binding entered the FIFO";
    if (!stale_reliable)
        EXPECT_EQ (stale_reliable.error_kind (), framework_error_kind_t::unavailable);
    const auto stale_unreliable = unreliable.unreliable (3).async ().result ();
    ASSERT_FALSE (stale_unreliable);
    EXPECT_EQ (stale_unreliable.error_kind (), framework_error_kind_t::unavailable);
    bool approved = false;
    const auto physical =
      registry
        ->submit_outbound (ref.key, ref.object_generation, binding.binding_generation, {},
                           [&] (const stream_binding_t &current, auto *reason) {
                               approved = true;
                               return gateway.submit_session_owner_push (
                                 current, "push", stream_codec_t::raw,
                                 zlink::message_t::from ("payload"), 3, reason);
                           })
        .result ();
    ASSERT_TRUE (physical);
    EXPECT_TRUE (approved);
    ASSERT_FALSE (physical.value ());
    EXPECT_EQ (physical.value ().error_kind (), framework_error_kind_t::unavailable);
}

TEST (RoutePayloadOwnership, RemoteBoundSessionSnapshotCannotEnqueueAfterReplacement)
{
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "remote-fifo-actor", 1, {});
    ASSERT_TRUE (gateway.record_bound_session_route (actor, zlink::routing_id_t::from ("old-owner"),
                                                     {}, zlink::routing_id_t::from ("old-session"),
                                                     1, 1, 1, 1));
    unsigned sends = 0;
    gateway.on_bound_session_send (
      [&] (const auto &, const auto &, const auto &, const auto &, auto) {
          ++sends;
          return task_t<result_t<void>> (
            result_t<result_t<void>>::success (result_t<void>::success ()));
      });
    auto stale = gateway.actor_context (actor).bound_session ().send (42);
    ASSERT_TRUE (gateway.record_bound_session_route (actor, zlink::routing_id_t::from ("new-owner"),
                                                     {}, zlink::routing_id_t::from ("new-session"),
                                                     1, 1, 1, 1));
    const auto result = stale.unreliable (3).async ().result ();
    EXPECT_FALSE (result) << "retired remote binding entered the FIFO";
    if (!result)
        EXPECT_EQ (result.error_kind (), framework_error_kind_t::unavailable);
    EXPECT_EQ (sends, 0u);
}

TEST (RoutePayloadOwnership, InlineBoundSessionCompletionDoesNotReenterFifo)
{
    serializer_registry_t serializers;
    auto state = std::make_shared<detail::actor_gateway_state_t> ();
    detail::actor_gateway_runtime_t gateway (state);
    gateway.bind_serializers (serializers);
    auto builder = test::runtime_failure_builder ();
    builder.stream ("inline-fifo").bind ("tcp://127.0.0.1:0");
    auto streams = detail::stream_runtime_t::from (builder);
    auto stream = streams.open_session ("inline-fifo");
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "inline-fifo-actor", 1, {});
    std::promise<void> entered;
    std::promise<void> release;
    auto release_writer = release.get_future ();
    unsigned writes = 0;
    streams.attach_transport_writer (
      stream, [&] (const detail::stream_header_t &, const zlink::message_t &) {
          if (++writes == 1) {
              entered.set_value ();
              release_writer.wait ();
          }
          return task_t<void> (result_t<void>::success ());
      });
    gateway.bind_session_stream ("inline-fifo-actor", stream, stream_codec_t::raw,
                                 stream.session_id (), 1, actor, 1);
    auto session = gateway.actor_context (actor).bound_session ();
    auto held = std::async (std::launch::async,
                            [&] { return session.send (1).unreliable (3).async ().result (); });
    bool released = false;
    test::scope_exit_t unblock ([&] {
        if (!released)
            release.set_value ();
    });
    ASSERT_EQ (entered.get_future ().wait_for (std::chrono::seconds (5)),
               std::future_status::ready);
    auto queued = session.send (2).unreliable (3).async ();
    ASSERT_FALSE (queued.await_ready ());
    std::optional<task_t<void>> reentrant;
    state->sync ([&] {
        auto &entry = state->pending_bound_session_sends.begin ()->second.entries.back ();
        auto complete = std::move (entry->completion);
        entry->completion = [&, complete = std::move (complete)] (result_t<void> terminal) {
            reentrant.emplace (session.send (3).unreliable (3).async ());
            EXPECT_EQ (writes, 2u) << "writer reentered from the inline FIFO terminal";
            complete (std::move (terminal));
        };
    });
    released = true;
    release.set_value ();
    ASSERT_TRUE (held.get ());
    ASSERT_TRUE (queued.result ());
    ASSERT_TRUE (reentrant);
    EXPECT_TRUE (reentrant->result ());
    EXPECT_EQ (writes, 3u);
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
TEST (RoutePayloadOwnership, ReliableBoundSessionPushRejectsStoppedExecutorAsShuttingDown)
{
    serializer_registry_t serializers;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "stopped-executor", 1, {});
    gateway.on_bound_session_send ([] (const actor_ref_t &,
                                       const detail::actor_bound_session_route_t &,
                                       const detail::stream_header_t &, const zlink::message_t &,
                                       std::optional<std::uint8_t>) -> task_t<result_t<void>> {
        ADD_FAILURE () << "stopped executor invoked the sender";
        co_return result_t<void>::success ();
    });
    ASSERT_TRUE (
      gateway.record_bound_session_route (actor, zlink::routing_id_t::from ("owner-node"), {},
                                          zlink::routing_id_t::from ("session"), 1, 1, 1, 1));
    runtime::offload_executor_t executor;
    executor.drain ();
    auto *previous = std::exchange (detail::blocking_call_executor_for_tests, &executor);
    test::scope_exit_t reset ([&] { detail::blocking_call_executor_for_tests = previous; });
    const auto submitted =
      gateway.actor_context (actor).bound_session ().send (42).async ().result ();
    ASSERT_FALSE (submitted);
    EXPECT_EQ (submitted.error_kind (), framework_error_kind_t::shutting_down);
}
#endif

namespace
{
class core_close_session_t final : public packet_stream_session_t
{
  public:
    core_close_session_t (session_actor_manager_t manager,
                          std::promise<std::pair<stream_t, session_actor_manager_t>> &connected) :
        _manager (std::move (manager)), _connected (connected)
    {
    }

    task_t<void> on_connected (stream_t &stream) override
    {
        _connected.set_value ({stream, _manager});
        co_return;
    }

    task_t<void> on_disconnected (stream_t &) override { co_return; }
    task_t<void> on_error (stream_t &, const stream_error_t &) override { co_return; }

  private:
    session_actor_manager_t _manager;
    std::promise<std::pair<stream_t, session_actor_manager_t>> &_connected;
};

void expect_core_close_push (bool expired, framework_error_kind_t kind)
{
    detail::configure_stream_dispatch_executor ();
    test::scope_exit_t stop_dispatch ([] { detail::shutdown_stream_dispatch_executor (); });
    serializer_registry_t serializers;
    handler_registry_t handlers;
    service_collection_t services;
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    std::promise<std::pair<stream_t, session_actor_manager_t>> connected;
    services.add_factory<session_actor_manager_t> (
      [&] (service_provider_t &) {
          return std::make_unique<session_actor_manager_t> (gateway.manager ());
      },
      service_lifetime_t::scoped);
    services.add_factory<core_close_session_t> (
      [&] (service_provider_t &scope) {
          return std::make_unique<core_close_session_t> (
            scope.get_required<session_actor_manager_t> (), connected);
      },
      service_lifetime_t::scoped);
    auto builder = test::runtime_failure_builder ();
    zlink_framework_options_t options (services, handlers, serializers, builder);
    options.add_stream_node ("core-close")
      .bind (zlink::framework::tests::loopback_tcp_any_port)
      .register_session ("core-close-session");
    options.apply ();
    auto provider = services.build_provider ();
    auto streams = detail::stream_runtime_t::from (builder);
    runtime::stream_host_service_t host (
      std::make_shared<runtime::runtime_failure_collector_t> (), streams, streams.snapshots (),
      {{"core-close-session",
        [] (service_provider_t &scope) -> packet_stream_session_t & {
            return scope.get_required<core_close_session_t> ();
        }}},
      std::chrono::seconds (30));
    ASSERT_TRUE (host.start (provider).result ());
    const auto rid = zlink::routing_id_t::from (std::uint32_t{1});
    runtime::stream_host_service_test_access_t::create_core_sessions (host, {rid});
    auto connection = connected.get_future ();
    ASSERT_EQ (connection.wait_for (std::chrono::seconds (5)), std::future_status::ready);
    auto [stream, manager] = connection.get ();

    std::promise<void> entered;
    std::promise<void> release;
    auto release_writer = release.get_future ();
    streams.attach_transport_writer (
      stream, [&] (const detail::stream_header_t &header, const zlink::message_t &) {
          if (header.unreliable) {
              entered.set_value ();
              release_writer.wait ();
          }
          return task_t<void> (result_t<void>::success ());
      });
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                         "player", "core-close-actor", 1, {});
    ASSERT_TRUE (manager.bind (actor).async ().result ());
    auto session = gateway.actor_context (actor).bound_session ();
    auto held = std::async (std::launch::async,
                            [&] { return session.send (42).unreliable (3).async ().result (); });
    test::scope_exit_t unblock_writer ([&] { release.set_value (); });
    ASSERT_EQ (entered.get_future ().wait_for (std::chrono::seconds (5)),
               std::future_status::ready);
    auto queued = session.send (43).unreliable (3).async ();
    ASSERT_FALSE (queued.await_ready ());
    if (expired) {
        runtime::stream_host_service_test_access_t::expire_core_sessions (host, {rid});
    } else {
        zlink::monitor_event_t disconnected{};
        disconnected.event = zlink::monitor_event::disconnected;
        disconnected.routing_id = rid;
        runtime::stream_host_service_test_access_t::deliver_core_monitor_event (host, disconnected);
    }
    const auto result = queued.result_for (std::chrono::seconds (5));
    ASSERT_TRUE (result);
    ASSERT_FALSE (*result);
    EXPECT_EQ (result->error_kind (), kind);
}
} // namespace

TEST (RoutePayloadOwnership, CoreStreamExpirationStopsQueuedPushAsShuttingDown)
{
    expect_core_close_push (true, framework_error_kind_t::shutting_down);
}

TEST (RoutePayloadOwnership, CoreStreamMonitorDisconnectStopsQueuedPushAsUnavailable)
{
    expect_core_close_push (false, framework_error_kind_t::unavailable);
}

TEST (RoutePayloadOwnership, BoundSessionStateDestructionCompletesUnclaimedPushExactlyOnce)
{
    using state_t = detail::actor_gateway_state_t;
    auto state = std::make_shared<state_t> ();
    unsigned completions = 0;
    auto &queue = state->pending_bound_session_sends[{"actor", {}, {}}].entries;
    auto claimed = std::make_shared<state_t::pending_bound_session_send_t> ();
    claimed->completion = [] (result_t<void>) {
        ADD_FAILURE () << "the dispatch observer owns the claimed terminal";
    };
    queue.push_back (claimed);
    auto queued = std::make_shared<state_t::pending_bound_session_send_t> ();
    queued->dispatch = [] (auto) -> task_t<result_t<void>> {
        ADD_FAILURE () << "destruction must not dispatch queued work";
        co_return result_t<void>::success ();
    };
    queued->completion = [&] (result_t<void> result) {
        EXPECT_EQ (result.error_kind (), framework_error_kind_t::shutting_down);
        ++completions;
    };
    queue.push_back (queued);
    state.reset ();
    EXPECT_EQ (completions, 1u);
}
