/* SPDX-License-Identifier: Elastic-2.0 */

// The order in which an Actor accepts the relays one Session calls. Every case holds the
// first relay at a known point, observes that it is held, and only then calls the next one.

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/actor_maintenance_join_stream_fixture.hpp"
#include "../support/host_lifecycle_wait.hpp"
#include "../support/stateful_object_lane_test_access.hpp"
#include "../support/telemetry_observation.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime_internal.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::runtime::stateful
{
struct stream_session_registry_test_access_t
{
    // The number of messages the Session registry has accepted for the current binding.
    static std::uint64_t accepted (stream_session_registry_t &registry, const std::string &actor_id)
    {
        return registry._lane.run_sync ([&] () -> std::uint64_t {
            const auto *aggregate = registry.current_aggregate_unlocked (actor_id);
            return aggregate ? aggregate->next_inbound_sequence - 1 : 0;
        });
    }

    // Messages released from a seal, and messages the seal still keeps.
    static std::pair<std::size_t, std::size_t>
    released_and_held (stream_session_registry_t &registry, const std::string &actor_id)
    {
        return registry._lane.run_sync ([&] () -> std::pair<std::size_t, std::size_t> {
            const auto *aggregate = registry.current_aggregate_unlocked (actor_id);
            if (!aggregate)
                return {};
            return {aggregate->ingress_drain->active.size (), aggregate->held_relays.size ()};
        });
    }
};
} // namespace zlink::framework::runtime::stateful

namespace zlink::framework::runtime::host
{
struct public_host_runtime_test_access_t
{
    // Delivery to an Actor resolves it on this lane after the Session accepted the message.
    static std::promise<void> hold_delivery (public_host_runtime_t &host, bool remote)
    {
        using access_t = stateful::stateful_object_runtime_test_access_t;
        return remote ? access_t::hold_lane (host._objects)
                      : access_t::hold_lane (host._spot_actor_index_lane);
    }
};
} // namespace zlink::framework::runtime::host

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
namespace st = fw::runtime::stateful;
using raw_reply_t = std::optional<zlink::message_t>;

fw::message_t record (int value)
{
    return fw::message_t::from (record_t{value});
}

// The limit on a closing connection's wait. Older sources have a fixed one.
template <typename State> void limit_disconnect (State &state, std::chrono::milliseconds timeout)
{
    if constexpr (requires { state.session_disconnect_timeout; })
        state.sync ([&] { state.session_disconnect_timeout = timeout; });
}

/* The queue in front of one Actor, with the delivery replaced by the test. */
class relay_gate_t
{
  public:
    struct arrival_t
    {
        std::string packet;
        std::shared_ptr<fw::task_completion_source_t<raw_reply_t>> reply;
        std::shared_ptr<fw::task_completion_source_t<void>> admitted;
    };

    relay_gate_t () :
        _state (std::make_shared<fw::detail::actor_gateway_state_t> ()), _gateway (_state)
    {
        _state->dispatch.message_flow (fw::message_flow_log_mode_t::normal);
        fw::detail::dispatch_options_access_t::set_observer_for_tests (
          _state->dispatch, [seen = _seen] (const fw::message_flow_event_t &event) {
              if (event.outcome != fw::message_flow_outcome_t::dropped)
                  return;
              const std::lock_guard lock (seen->mutex);
              seen->dropped.push_back (event);
          });
        _gateway.bind_serializers (_serializers);
        _gateway.on_relay ([seen = _seen] (const fw::actor_ref_t &, fw::actor_context_t,
                                           const fw::detail::stream_header_t &header,
                                           const zlink::message_t &,
                                           std::optional<fw::detail::bound_session_relay_source_t>,
                                           std::chrono::milliseconds) {
            arrival_t arrival{std::string (header.packet_name ()),
                              std::make_shared<fw::task_completion_source_t<raw_reply_t>> (),
                              std::make_shared<fw::task_completion_source_t<void>> ()};
            auto reply = arrival.reply;
            fw::request_task_t<raw_reply_t> pending (reply->task (), arrival.admitted);
            if (!seen->add (std::move (arrival)))
                reply->complete (fw::result_t<raw_reply_t>::success (std::nullopt));
            return pending;
        });
        _gateway.on_disconnect (
          [seen = _seen] (const fw::actor_ref_t &actor,
                          const std::optional<st::stream_binding_t> &binding) -> fw::task_t<void> {
              if (binding)
                  ++seen->notified_with_binding;
              (void) seen->add (
                {"disconnected " + std::string (actor.actor_id ().value ()), {}, {}});
              co_return;
          });
        connect ();
    }

    // A new client connection. Actors bind to the latest one.
    void connect ()
    {
        _manager.emplace (_gateway.manager ());
        fw::detail::session_actor_manager_access_t::attach (*_manager, fw::stream_t{});
    }

    // A relay that is still queued when the test ends finishes without the test.
    ~relay_gate_t ()
    {
        std::vector<arrival_t> open;
        {
            const std::lock_guard lock (_seen->mutex);
            _seen->ended = true;
            open = std::move (_seen->arrivals);
        }
        for (const auto &arrival : open)
            if (arrival.reply)
                arrival.reply->complete (fw::result_t<raw_reply_t>::success (std::nullopt));
    }

    fw::session_actor_t bind (const std::string &actor)
    {
        return _manager
          ->bind (fw::detail::actor_ref_access_t::make (fw::node_rid_t::from_string ("owner"),
                                                        "game.actor", actor, 1))
          .async ()
          .result ()
          .value ();
    }

    fw::session_actor_manager_t &manager () { return *_manager; }

    // Closes the connection of every bound Actor, as a peer disconnect does.
    fw::task_t<void> close ()
    {
        return fw::detail::session_actor_manager_access_t::disconnect_async (
          manager (), fw::detail::bound_session_stop_reason_t::binding_lost, [seen = _seen] {
              seen->bound = false;
              (void) seen->add ({"closed", {}, {}});
              return std::vector<st::stream_binding_t>{};
          });
    }

    // As in a Session host, a snapshot names the binding only until the close removes it.
    void hold_snapshot (std::promise<void> &entered, std::shared_future<void> release)
    {
        fw::detail::session_actor_manager_access_t::bind_disconnect (
          manager (),
          [seen = _seen, &entered, release] (const fw::actor_ref_t &,
                                             std::uint64_t) -> std::optional<st::stream_binding_t> {
              entered.set_value ();
              release.wait ();
              return seen->bound ? std::make_optional (st::stream_binding_t{}) : std::nullopt;
          },
          {}, {});
    }

    int notified_with_binding () const { return _seen->notified_with_binding; }

    void limit_close (std::chrono::milliseconds timeout) { limit_disconnect (*_state, timeout); }

    // Records reach the observer on another thread, in order.
    std::vector<fw::message_flow_event_t> dropped ()
    {
        fw::test::acknowledge_delivery (std::chrono::steady_clock::now () + wait_budget);
        const std::lock_guard lock (_seen->mutex);
        return _seen->dropped;
    }

    // Waits for `count` arrivals. A relay with nothing in front of it arrives during its call.
    std::vector<std::string> order (std::size_t count = 0)
    {
        std::unique_lock lock (_seen->mutex);
        (void) _seen->changed.wait_for (lock, wait_budget,
                                        [&] { return _seen->arrivals.size () >= count; });
        std::vector<std::string> packets;
        for (const auto &arrival : _seen->arrivals)
            packets.push_back (arrival.packet);
        return packets;
    }

    arrival_t arrival (std::size_t index)
    {
        const std::lock_guard lock (_seen->mutex);
        return _seen->arrivals.at (index);
    }

    void deliver_send (std::size_t index)
    {
        arrival (index).reply->complete (fw::result_t<raw_reply_t>::success (std::nullopt));
    }

  private:
    struct seen_t
    {
        bool add (arrival_t arrival)
        {
            {
                const std::lock_guard lock (mutex);
                if (ended)
                    return false;
                arrivals.push_back (std::move (arrival));
            }
            changed.notify_all ();
            return true;
        }
        std::mutex mutex;
        std::condition_variable changed;
        std::vector<arrival_t> arrivals;
        std::vector<fw::message_flow_event_t> dropped;
        std::atomic_bool bound{true};
        std::atomic_int notified_with_binding{0};
        bool ended = false;
    };
    std::shared_ptr<seen_t> _seen = std::make_shared<seen_t> ();
    fw::serializer_registry_t _serializers;
    std::shared_ptr<fw::detail::actor_gateway_state_t> _state;
    fw::detail::actor_gateway_runtime_t _gateway;
    std::optional<fw::session_actor_manager_t> _manager;
};

using order_t = std::vector<std::string>;
} // namespace

TEST (SessionRelayQueue, RequestWaitsForTheSendBeforeIt)
{
    relay_gate_t gate;
    auto actor = gate.bind ("a");
    auto send = actor.relay ("send", fw::message_t{});
    ASSERT_EQ (gate.order (), (order_t{"send"}));
    auto request = actor.relay_request ("request", fw::message_t{}).async ();
    ASSERT_EQ (gate.order (), (order_t{"send"}));
    gate.deliver_send (0);
    EXPECT_EQ (gate.order (2), (order_t{"send", "request"}));
    EXPECT_TRUE (send.result ());
}

TEST (SessionRelayQueue, SendWaitsForTheRequestDeliveryAndNotForItsReply)
{
    relay_gate_t gate;
    auto actor = gate.bind ("a");
    auto request = actor.relay_request ("request", fw::message_t{}).async ();
    ASSERT_EQ (gate.order (), (order_t{"request"}));
    auto send = actor.relay ("send", fw::message_t{});
    ASSERT_EQ (gate.order (), (order_t{"request"}));
    gate.arrival (0).admitted->complete (fw::result_t<void>::success ());
    ASSERT_EQ (gate.order (2), (order_t{"request", "send"}));
    EXPECT_FALSE (request.await_ready ());
    gate.deliver_send (1);
    EXPECT_TRUE (send.result ());
}

TEST (SessionRelayQueue, ExpiredRequestEndsWhileItWaitsAndIsNotDelivered)
{
    relay_gate_t gate;
    auto actor = gate.bind ("a");
    auto first = actor.relay ("first", fw::message_t{});
    ASSERT_EQ (gate.order (), (order_t{"first"}));
    auto request = actor.relay_request ("request", fw::message_t{}).timeout (50ms).async ();
    auto last = actor.relay ("last", fw::message_t{});
    const auto expired = request.result_for (10s);
    ASSERT_TRUE (expired);
    ASSERT_FALSE (*expired);
    EXPECT_EQ (expired->error_kind (), fw::framework_error_kind_t::deadline_exceeded);
    ASSERT_EQ (gate.order (), (order_t{"first"}));
    gate.deliver_send (0);
    EXPECT_EQ (gate.order (2), (order_t{"first", "last"}));
    gate.deliver_send (1);
    EXPECT_TRUE (first.result ());
    EXPECT_TRUE (last.result ());
}

TEST (SessionRelayQueue, HeldActorDoesNotDelayAnotherActor)
{
    relay_gate_t gate;
    auto held = gate.bind ("held");
    auto other = gate.bind ("other");
    auto first = held.relay ("held-send", fw::message_t{});
    auto second = held.relay_request ("held-request", fw::message_t{}).async ();
    auto send = other.relay ("other-send", fw::message_t{});
    ASSERT_EQ (gate.order (), (order_t{"held-send", "other-send"}));
    auto request = other.relay_request ("other-request", fw::message_t{}).async ();
    gate.deliver_send (1);
    EXPECT_EQ (gate.order (3), (order_t{"held-send", "other-send", "other-request"}));
}

TEST (SessionRelayQueue, UnstartedRequestTakesNoTurn)
{
    relay_gate_t gate;
    auto actor = gate.bind ("a");
    auto unstarted = actor.relay_request ("request", fw::message_t{});
    auto send = actor.relay ("send", fw::message_t{});
    EXPECT_EQ (gate.order (), (order_t{"send"}));
}

TEST (SessionRelayQueue, LogicalDisconnectFollowsQueuedRelays)
{
    relay_gate_t gate;
    auto actor = gate.bind ("a");
    auto first = actor.relay ("first", fw::message_t{});
    auto second = actor.relay ("second", fw::message_t{});
    auto disconnected = actor.notify_disconnected ();
    ASSERT_EQ (gate.order (), (order_t{"first"}));
    gate.deliver_send (0);
    ASSERT_EQ (gate.order (2), (order_t{"first", "second"}));
    gate.deliver_send (1);
    EXPECT_EQ (gate.order (3), (order_t{"first", "second", "disconnected a"}));
    EXPECT_TRUE (second.result ());
    EXPECT_TRUE (disconnected.result ());
}

TEST (SessionRelayQueue, ConnectionCloseFollowsQueuedRelays)
{
    relay_gate_t gate;
    auto actor = gate.bind ("a");
    auto first = actor.relay ("first", fw::message_t{});
    auto second = actor.relay ("second", fw::message_t{});
    auto closed = gate.close ();
    ASSERT_EQ (gate.order (), (order_t{"first"}));
    gate.deliver_send (0);
    ASSERT_EQ (gate.order (2), (order_t{"first", "second"}));
    gate.deliver_send (1);
    EXPECT_EQ (gate.order (4), (order_t{"first", "second", "disconnected a", "closed"}));
    EXPECT_TRUE (second.result ());
    EXPECT_TRUE (closed.result ());
}

TEST (SessionRelayQueue, HeldActorDoesNotDelayTheDisconnectOfAnother)
{
    relay_gate_t gate;
    auto a = gate.bind ("a");
    auto b = gate.bind ("b");
    auto held = a.relay ("held", fw::message_t{});
    auto queued = a.relay ("queued", fw::message_t{});
    auto closed = gate.close ();
    ASSERT_EQ (gate.order (2), (order_t{"held", "disconnected b"}));
    gate.deliver_send (0);
    ASSERT_EQ (gate.order (3), (order_t{"held", "disconnected b", "queued"}));
    gate.deliver_send (2);
    EXPECT_EQ (gate.order (5),
               (order_t{"held", "disconnected b", "queued", "disconnected a", "closed"}));
    EXPECT_TRUE (queued.result ());
    EXPECT_TRUE (closed.result ());
}

TEST (SessionRelayQueue, QueuedLogicalDisconnectDoesNotHoldTheClose)
{
    relay_gate_t gate;
    gate.limit_close (2s);
    auto actor = gate.bind ("a");
    auto held = actor.relay ("held", fw::message_t{});
    auto logical = actor.notify_disconnected ();
    auto closed = gate.close ();
    const auto ended = closed.result_for (10s);
    ASSERT_TRUE (ended) << "the close still waits behind the held relay";
    EXPECT_TRUE (*ended);
    EXPECT_EQ (gate.order (3), (order_t{"held", "disconnected a", "closed"}));
    EXPECT_TRUE (logical.result ());
    // The turn that comes late finds nothing left to notify.
    gate.deliver_send (0);
    EXPECT_TRUE (held.result ());
    EXPECT_EQ (gate.order (), (order_t{"held", "disconnected a", "closed"}));
}

TEST (SessionRelayQueue, RelayLeftAtTheDeadlineIsUnavailableAndRecordedOnce)
{
    relay_gate_t gate;
    gate.limit_close (2s);
    auto actor = gate.bind ("a");
    auto held = actor.relay ("held", fw::message_t{});
    auto send = actor.relay ("send", fw::message_t{});
    auto request = actor.relay_request ("request", fw::message_t{}).timeout (20s).async ();
    auto expiring = actor.relay_request ("expired", fw::message_t{}).timeout (20ms).async ();
    auto closed = gate.close ();
    const auto refused_send = send.result_for (10s);
    const auto refused_request = request.result_for (10s);
    const auto expired = expiring.result_for (10s);
    ASSERT_TRUE (refused_send);
    ASSERT_TRUE (refused_request);
    ASSERT_TRUE (expired);
    EXPECT_EQ (refused_send->error_kind (), fw::framework_error_kind_t::unavailable);
    EXPECT_EQ (refused_request->error_kind (), fw::framework_error_kind_t::unavailable);
    EXPECT_EQ (expired->error_kind (), fw::framework_error_kind_t::deadline_exceeded);
    ASSERT_TRUE (closed.result_for (10s));
    // A request that already ended at its own deadline is not a dropped relay.
    const auto dropped = gate.dropped ();
    ASSERT_EQ (dropped.size (), 2u);
    EXPECT_EQ (dropped[0].packet_name, "send");
    EXPECT_EQ (dropped[1].packet_name, "request");
    for (const auto &event : dropped) {
        EXPECT_EQ (event.actor_id, "a");
        EXPECT_EQ (event.reason, fw::message_flow_reason_t::target_closed);
    }
    gate.deliver_send (0);
    EXPECT_TRUE (held.result ());
    EXPECT_EQ (gate.order (), (order_t{"held", "disconnected a", "closed"}));
}

TEST (SessionRelayQueue, DroppedRelayKeepsItsFlowAndCorrelation)
{
    relay_gate_t gate;
    gate.limit_close (100ms);
    auto actor = gate.bind ("a");
    auto held = actor.relay ("held", fw::message_t{});
    fw::detail::stream_header_t header (
      fw::detail::stream_message_kind_t::send, fw::stream_codec_t::json,
      fw::detail::stream_header_flags_t::none, std::nullopt, "traced");
    header.with_correlation_id ("relay-correlation");
    header.with_flow ("0199a500-0000-7000-8000-000000000021", fw::flow_origin_t::inbound);
    std::optional<fw::task_t<void>> traced;
    {
        const fw::detail::stream_relay_dispatch_scope_t scope (header);
        traced.emplace (actor.relay (fw::message_t{}));
    }
    auto closed = gate.close ();
    ASSERT_TRUE (closed.result_for (10s));
    ASSERT_TRUE (traced->result_for (10s));
    const auto dropped = gate.dropped ();
    ASSERT_EQ (dropped.size (), 1u);
    EXPECT_EQ (dropped[0].packet_name, "traced");
    EXPECT_EQ (dropped[0].correlation_id, "relay-correlation");
    EXPECT_EQ (dropped[0].flow_id, "0199a500-0000-7000-8000-000000000021");
    EXPECT_EQ (dropped[0].flow_origin, fw::flow_origin_t::inbound);
}

TEST (SessionRelayQueue, CloseWaitsForTheSnapshotOfANotificationThatLeftTheQueue)
{
    relay_gate_t gate;
    gate.limit_close (100ms);
    std::promise<void> entered;
    std::promise<void> release;
    gate.hold_snapshot (entered, release.get_future ().share ());
    auto actor = gate.bind ("a");
    // This thread takes the notification off the queue and stops before its snapshot.
    auto notifying = std::async (std::launch::async, [&] {
        return static_cast<bool> (actor.notify_disconnected ().result ());
    });
    const bool stopped = entered.get_future ().wait_for (wait_budget) == std::future_status::ready;
    auto closed = gate.close ();
    const bool passed =
      host_lifecycle::wait_until ([&] { return !gate.order ().empty (); }, 1500ms);
    release.set_value ();
    ASSERT_TRUE (stopped);
    EXPECT_FALSE (passed) << "the close removed the binding before the snapshot";
    ASSERT_TRUE (closed.result_for (10s));
    EXPECT_TRUE (notifying.get ());
    auto order = gate.order (2);
    std::sort (order.begin (), order.end ());
    EXPECT_EQ (order, (order_t{"closed", "disconnected a"}));
    EXPECT_EQ (gate.notified_with_binding (), 1);
}

TEST (SessionRelayQueue, HeldRelayOfAnOldConnectionDoesNotDelayTheNewBinding)
{
    relay_gate_t gate;
    gate.limit_close (100ms);
    auto old_binding = gate.bind ("a");
    auto held = old_binding.relay ("held", fw::message_t{});
    auto closed = gate.close ();
    ASSERT_TRUE (closed.result_for (10s));
    ASSERT_EQ (gate.order (3), (order_t{"held", "disconnected a", "closed"}));

    gate.connect ();
    auto actor = gate.bind ("a");
    auto send = actor.relay ("send", fw::message_t{});
    ASSERT_EQ (gate.order (), (order_t{"held", "disconnected a", "closed", "send"}));
    gate.deliver_send (3);
    auto request = actor.relay_request ("request", fw::message_t{}).async ();
    ASSERT_EQ (gate.order (5), (order_t{"held", "disconnected a", "closed", "send", "request"}));
    gate.arrival (4).admitted->complete (fw::result_t<void>::success ());
    auto disconnected = actor.notify_disconnected ();
    EXPECT_EQ (gate.order (6),
               (order_t{"held", "disconnected a", "closed", "send", "request", "disconnected a"}));
    EXPECT_TRUE (send.result ());
    EXPECT_TRUE (disconnected.result ());
}

namespace
{
class order_session_t final : public fw::packet_stream_session_t
{
  public:
    struct binding_t
    {
        std::mutex mutex;
        std::condition_variable changed;
        std::optional<fw::actor_ref_t> actor;
        std::optional<fw::session_actor_t> bound;
        std::vector<std::string> accepted;
        bool closed = false;
    };
    static inline std::shared_ptr<binding_t> binding;

    order_session_t () : _binding (binding) {}
    fw::task_t<void> on_connected (fw::stream_t &stream) override
    {
        const auto actor = [&] {
            const std::lock_guard lock (_binding->mutex);
            return *_binding->actor;
        }();
        co_await stream.actors ().bind_or_get (actor).async ();
        {
            const std::lock_guard lock (_binding->mutex);
            _binding->bound = stream.actors ().bound ().front ();
        }
        _binding->changed.notify_all ();
    }
    fw::task_t<void> on_disconnected (fw::stream_t &) override
    {
        {
            const std::lock_guard lock (_binding->mutex);
            _binding->closed = true;
        }
        _binding->changed.notify_all ();
        co_return;
    }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }
    fw::task_t<void> on_packet (fw::stream_t &,
                                const fw::session_message_context_t &,
                                const fw::message_t &) override
    {
        co_return;
    }

  private:
    std::shared_ptr<binding_t> _binding;
};

/* A running host with a client connection bound to one Actor of the same node or of another. */
class SessionRelayOrder : public testing::TestWithParam<bool>
{
  protected:
    void SetUp () override
    {
        order_session_t::binding = binding;
        auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
        auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
        const auto observe = [binding = binding] (const fw::message_flow_event_t &event) {
            if (event.detail_stage != "canonical_application.commit_accepted_ingress"
                || !event.packet_name)
                return;
            {
                const std::lock_guard lock (binding->mutex);
                binding->accepted.push_back (*event.packet_name);
            }
            binding->changed.notify_all ();
        };
        configure (owner, evidence, first_rid, store, relocations);
        fw::detail::dispatch_options_access_t::set_observer_for_tests (
          owner.app.add_zlink_framework ().configure_dispatch (), observe);
        if (!remote ())
            owner.app.add_zlink_framework ()
              .add_stream_node (stream_name)
              .bind ("tcp://127.0.0.1:0")
              .register_session<order_session_t> ();
        owner.start ();
        ASSERT_TRUE (ready (owner));
        auto services = owner.app.advanced ().services ().build_provider ();
        const auto created = services.get_required<fw::actor_manager_t> ()
                               .get_or_create (fw::actor_id_t (actor_id), actor_type)
                               .async ()
                               .result ();
        ASSERT_TRUE (created);
        ASSERT_TRUE (std::holds_alternative<fw::actor_create_created_t> (created.value ()));
        {
            const std::lock_guard lock (binding->mutex);
            binding->actor = std::get<fw::actor_create_created_t> (created.value ()).actor;
        }
        source = &owner;
        if (remote ()) {
            configure_session<order_session_t> (session, evidence, store, relocations);
            session.start ();
            ASSERT_TRUE (ready (session));
            source = &session;
        }
        auto source_services = source->app.advanced ().services ().build_provider ();
        if (remote ()) {
            ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> ()));
            ASSERT_TRUE (peer_ready (source_services.get_required<fw::route_mesh_runtime_t> ()));
        }
        gateway = source_services.get_required<fw::detail::actor_gateway_runtime_t> ()
                    .weak_state ()
                    .lock ();
        ASSERT_TRUE (gateway);
        connection.emplace (source_services.get_required<fw::framework_runtime_t> ()
                              .listener_status (fw::listener_kind_t::stream, stream_name)
                              .endpoint);
        ASSERT_TRUE (connection->connect ());
        {
            std::unique_lock lock (binding->mutex);
            ASSERT_TRUE (binding->changed.wait_for (lock, wait_budget,
                                                    [&] { return binding->bound.has_value (); }));
            actor = binding->bound;
        }
        const auto registration =
          fw::detail::mesh_node_runtime_t::registrations (source->app.advanced ().zlink ())
            .front ();
        native = fw::detail::spot_node_runtime_t (registration->spot_state).native_node ();
        ASSERT_TRUE (native);
    }

    void TearDown () override
    {
        actor.reset ();
        binding->bound.reset ();
        order_session_t::binding.reset ();
    }

    bool remote () const { return GetParam (); }

    std::uint64_t accepted ()
    {
        return st::stream_session_registry_test_access_t::accepted (native->sessions (), actor_id);
    }

    // Waits until the Session accepted `count` relays whose delivery is held.
    bool held (std::uint64_t count)
    {
        return host_lifecycle::wait_until ([&] { return accepted () == count; }, wait_budget);
    }

    // A relay that does not wait for the one before it is accepted within this time.
    bool overtaken (std::uint64_t count)
    {
        return host_lifecycle::wait_until ([&] { return accepted () > count; }, 300ms);
    }

    std::promise<void> hold_delivery ()
    {
        return fw::runtime::host::public_host_runtime_test_access_t::hold_delivery (*native,
                                                                                    remote ());
    }

    fw::request_task_t<fw::message_t> ask (std::chrono::milliseconds timeout = 5s)
    {
        return actor->relay_request (probe_t::packet_name, fw::message_t::from (probe_t{1}))
          .timeout (timeout)
          .async ();
    }

    std::vector<std::string> actor_order (std::size_t count)
    {
        std::unique_lock lock (binding->mutex);
        (void) binding->changed.wait_for (lock, wait_budget,
                                          [&] { return binding->accepted.size () >= count; });
        return binding->accepted;
    }

    std::vector<int> recorded (std::size_t count)
    {
        std::unique_lock lock (evidence->mutex);
        (void) evidence->changed.wait_for (lock, wait_budget,
                                           [&] { return evidence->recorded.size () >= count; });
        return evidence->recorded;
    }

    // The first relay from here on stays in delivery until the returned source completes.
    std::shared_ptr<fw::task_completion_source_t<raw_reply_t>> hold_first_relay ()
    {
        auto held = std::make_shared<fw::task_completion_source_t<raw_reply_t>> ();
        auto first = std::make_shared<std::atomic_bool> (true);
        gateway->sync ([&] {
            gateway->relay_dispatcher =
              [held, first, deliver = gateway->relay_dispatcher] (
                const fw::actor_ref_t &target, fw::actor_context_t context,
                const fw::detail::stream_header_t &header, const zlink::message_t &payload,
                std::optional<fw::detail::bound_session_relay_source_t> relay_source,
                std::chrono::milliseconds timeout) {
                  if (first->exchange (false))
                      return fw::request_task_t<raw_reply_t> (
                        held->task (), std::make_shared<fw::task_completion_source_t<void>> ());
                  return deliver (target, std::move (context), header, payload,
                                  std::move (relay_source), timeout);
              };
        });
        return held;
    }

    // The application saw the end of the Session, so nothing holds its close any more.
    bool session_closed ()
    {
        std::unique_lock lock (binding->mutex);
        return binding->changed.wait_for (lock, wait_budget, [&] { return binding->closed; });
    }

    static void expect_success (fw::task_t<void> &relay)
    {
        const auto result = relay.result_for (5s);
        ASSERT_TRUE (result);
        EXPECT_TRUE (*result) << (result->error () ? result->error ()->what () : "");
    }

    static void expect_reply (fw::request_task_t<fw::message_t> &request)
    {
        const auto result = request.result_for (5s);
        ASSERT_TRUE (result);
        EXPECT_TRUE (*result) << (result->error () ? result->error ()->what () : "");
    }

    std::shared_ptr<observations_t> evidence = std::make_shared<observations_t> ();
    std::shared_ptr<order_session_t::binding_t> binding =
      std::make_shared<order_session_t::binding_t> ();
    host_t owner;
    host_t session;
    host_t *source = nullptr;
    std::shared_ptr<fw::detail::actor_gateway_state_t> gateway;
    std::shared_ptr<fw::runtime::host::public_host_runtime_t> native;
    std::optional<view_client_t> connection;
    std::optional<fw::session_actor_t> actor;
};
} // namespace

TEST_P (SessionRelayOrder, RequestIsAcceptedAfterTheSendBeforeIt)
{
    auto release = hold_delivery ();
    auto send = actor->relay (record_t::packet_name, record (1));
    const bool send_held = held (1);
    auto request = ask ();
    const bool passed = overtaken (1);
    release.set_value ();
    ASSERT_TRUE (send_held);
    EXPECT_FALSE (passed) << "the request was accepted while the send was still being delivered";
    expect_success (send);
    expect_reply (request);
    EXPECT_EQ (actor_order (2),
               (std::vector<std::string>{record_t::packet_name, probe_t::packet_name}));
    EXPECT_EQ (recorded (1), (std::vector<int>{1}));
    EXPECT_EQ (accepted (), 2u);
}

TEST_P (SessionRelayOrder, SendIsAcceptedAfterTheRequestBeforeIt)
{
    auto release = hold_delivery ();
    auto request = ask ();
    const bool request_held = held (1);
    auto send = actor->relay (record_t::packet_name, record (1));
    const bool passed = overtaken (1);
    release.set_value ();
    ASSERT_TRUE (request_held);
    EXPECT_FALSE (passed) << "the send was accepted while the request was still being delivered";
    expect_reply (request);
    expect_success (send);
    EXPECT_EQ (actor_order (2),
               (std::vector<std::string>{probe_t::packet_name, record_t::packet_name}));
    EXPECT_EQ (accepted (), 2u);
}

TEST_P (SessionRelayOrder, RefusedRelayDoesNotBlockTheNext)
{
    fw::detail::actor_gateway_state_t::relay_dispatcher_t deliver;
    gateway->sync ([&] {
        deliver = gateway->relay_dispatcher;
        gateway->relay_dispatcher = [] (const auto &, auto, const auto &, const auto &, auto,
                                        auto) {
            return fw::request_task_t<raw_reply_t> (fw::result_t<raw_reply_t>::failure (
              fw::framework_error_kind_t::unavailable, "refused by the test"));
        };
    });
    auto refused_send = actor->relay (record_t::packet_name, record (1));
    auto refused_request = ask ();
    const auto refused_send_result = refused_send.result_for (5s);
    const auto refused_request_result = refused_request.result_for (5s);
    gateway->sync ([&] { gateway->relay_dispatcher = std::move (deliver); });
    ASSERT_TRUE (refused_send_result);
    EXPECT_FALSE (*refused_send_result);
    ASSERT_TRUE (refused_request_result);
    EXPECT_FALSE (*refused_request_result);

    auto send = actor->relay (record_t::packet_name, record (2));
    auto request = ask ();
    expect_success (send);
    expect_reply (request);
    EXPECT_EQ (recorded (1), (std::vector<int>{2}));
    EXPECT_EQ (accepted (), 2u);
}

TEST_P (SessionRelayOrder, ExpiredRequestDoesNotBlockTheNext)
{
    auto release = hold_delivery ();
    auto first = actor->relay (record_t::packet_name, record (1));
    const bool first_held = held (1);
    auto request = ask (50ms);
    const auto expired = request.result_for (10s);
    const auto used = accepted ();
    release.set_value ();
    ASSERT_TRUE (first_held);
    ASSERT_TRUE (expired);
    ASSERT_FALSE (*expired);
    EXPECT_EQ (expired->error_kind (), fw::framework_error_kind_t::deadline_exceeded);
    EXPECT_EQ (used, 1u) << "a request that expired in the queue must not use a sequence";
    auto next = actor->relay (record_t::packet_name, record (2));
    expect_success (first);
    expect_success (next);
    EXPECT_EQ (recorded (2), (std::vector<int>{1, 2}));
    EXPECT_EQ (accepted (), 2u);
}

TEST_P (SessionRelayOrder, QueuedRelaysReachTheActorBeforeTheDisconnect)
{
    auto release = hold_delivery ();
    auto first = actor->relay (record_t::packet_name, record (1));
    const bool first_held = held (1);
    auto second = actor->relay (record_t::packet_name, record (2));
    auto third = actor->relay (record_t::packet_name, record (3));
    connection.reset ();
    const bool disconnecting = host_lifecycle::wait_until (
      [&] {
          return gateway->sync ([&] {
              const auto found = gateway->actors_by_id.find (actor_id);
              return found == gateway->actors_by_id.end ()
                     || static_cast<bool> (found->second.disconnected);
          });
      },
      wait_budget);
    release.set_value ();
    ASSERT_TRUE (first_held);
    ASSERT_TRUE (disconnecting);
    expect_success (first);
    expect_success (second);
    expect_success (third);
    std::unique_lock lock (evidence->mutex);
    ASSERT_TRUE (evidence->changed.wait_for (lock, wait_budget,
                                             [&] { return evidence->disconnect_callbacks == 1; }));
    EXPECT_EQ (evidence->recorded, (std::vector<int>{1, 2, 3}));
}

TEST_P (SessionRelayOrder, HeldRelayAndLogicalDisconnectDoNotHoldTheClose)
{
    limit_disconnect (*gateway, 300ms);
    const auto held = hold_first_relay ();
    auto first = actor->relay (record_t::packet_name, record (1));
    auto second = actor->relay (record_t::packet_name, record (2));
    auto logical = actor->notify_disconnected ();
    connection.reset ();
    const bool closed = session_closed ();
    held->complete (fw::result_t<raw_reply_t>::success (std::nullopt));
    ASSERT_TRUE (closed) << "the Session did not close while a relay was held";
    const auto refused = second.result_for (5s);
    ASSERT_TRUE (refused);
    EXPECT_EQ (refused->error_kind (), fw::framework_error_kind_t::unavailable);
    ASSERT_TRUE (logical.result_for (5s));
    const std::lock_guard lock (evidence->mutex);
    EXPECT_EQ (evidence->disconnect_callbacks, 1);
    EXPECT_TRUE (evidence->recorded.empty ());
}

TEST_P (SessionRelayOrder, HeldRelayAndLogicalDisconnectDoNotHoldTheHostStop)
{
    limit_disconnect (*gateway, 300ms);
    const auto held = hold_first_relay ();
    auto first = actor->relay (record_t::packet_name, record (1));
    auto logical = actor->notify_disconnected ();
    source->app.request_stop ();
    const bool closed = session_closed ();
    held->complete (fw::result_t<raw_reply_t>::success (std::nullopt));
    ASSERT_TRUE (closed) << "the host stop still waits for the Session";
    auto stopped = std::async (std::launch::async, [&] { source->thread.join (); });
    EXPECT_EQ (stopped.wait_for (15s), std::future_status::ready);
    const std::lock_guard lock (evidence->mutex);
    EXPECT_LE (evidence->disconnect_callbacks, 1);
}

TEST_P (SessionRelayOrder, SealReleaseDeliversOneHeldRelayAtATime)
{
    auto &sessions = native->sessions ();
    const auto current = sessions.current_binding (actor_id);
    ASSERT_TRUE (current);
    const auto sealed = sessions.seal_remote_route (
      current->connection.connection_id, current->binding_generation, current->actor.key,
      current->actor.object_generation, current->owner_lease_generation);
    ASSERT_EQ (sealed.error, st::stateful_error_t::none);
    auto request = ask ();
    const bool request_held = held (1);
    auto send = actor->relay (record_t::packet_name, record (1));
    const bool send_held = held (2);
    auto release = hold_delivery ();
    const auto aborted = sessions.abort_barrier (sealed.barrier);
    const auto waiting = [&] {
        return st::stream_session_registry_test_access_t::released_and_held (sessions, actor_id);
    };
    const bool released =
      host_lifecycle::wait_until ([&] { return waiting ().first >= 1; }, wait_budget);
    const bool passed = host_lifecycle::wait_until ([&] { return waiting ().second == 0; }, 300ms);
    release.set_value ();
    ASSERT_TRUE (request_held);
    ASSERT_TRUE (send_held);
    ASSERT_EQ (aborted, st::stateful_error_t::none);
    ASSERT_TRUE (released);
    EXPECT_FALSE (passed) << "the held send was released before the request was delivered";
    expect_success (send);
    expect_reply (request);
    EXPECT_EQ (actor_order (2),
               (std::vector<std::string>{probe_t::packet_name, record_t::packet_name}));
}

INSTANTIATE_TEST_SUITE_P (ActorNode,
                          SessionRelayOrder,
                          testing::Bool (),
                          [] (const testing::TestParamInfo<bool> &info) {
                              return info.param ? "Remote" : "Local";
                          });
} // namespace zlink::framework::test::actor_maintenance_join
