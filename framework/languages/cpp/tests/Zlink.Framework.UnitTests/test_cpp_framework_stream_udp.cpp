/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime_failure_fixture.hpp"
#include "../support/telemetry_observation.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/streams/stream_runtime.hpp"
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include "../../connector/tests/control_frame_contract.hpp"
#endif

#include <zlink/framework/contracts/configuration/framework_options.hpp>
#include <zlink/stream_connector.hpp>
#include <boost/asio.hpp>
#include <array>
#include <atomic>
#include <future>
#include <iostream>
#include <limits>
#include <stdexcept>

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::detail;
using namespace std::chrono_literals;
namespace connector = zlink::stream_connector;

template <typename Call>
concept accepts_unreliable = requires (Call &call) { call.unreliable (std::uint8_t{0}); };

static_assert (accepts_unreliable<stream_send_call_t>);
static_assert (accepts_unreliable<bound_session_send_call_t>);
static_assert (!accepts_unreliable<stream_write_call_t>);
static_assert (!accepts_unreliable<request_call_t<int>>);

void require (bool condition, const char *description)
{
    if (!condition)
        throw std::runtime_error (description);
}

class session_t : public packet_stream_session_t
{
  public:
    task_t<void> on_connected (stream_t &) override { return success (); }
    task_t<void> on_disconnected (stream_t &) override { return success (); }
    task_t<void> on_error (stream_t &, const stream_error_t &) override { return success (); }

    task_t<void>
    on_packet (stream_t &, const session_message_context_t &context, const message_t &) override
    {
        ++received;
        if (context.actor)
            ++actor_received;
        return success ();
    }

    unsigned received = 0;
    unsigned actor_received = 0;

  private:
    static task_t<void> success () { return task_t<void> (result_t<void>::success ()); }
};

class reliable_session_t final : public session_t
{
  public:
    reliable_session_t (actor_gateway_runtime_t &gateway,
                        const stream_runtime_t &runtime,
                        bool backpressure) :
        _gateway (gateway), _runtime (runtime), _backpressure (backpressure)
    {
    }

    task_t<void> on_packet (stream_t &stream,
                            const session_message_context_t &context,
                            const message_t &) override
    {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (context.packet_name == "BackpressureOther") {
            const auto other = actor_ref_access_t::make (node_rid_t::from_string ("node"), "player",
                                                         "other-actor", 1, {});
            co_await stream.actors ().bind (other).async ();
            co_await stream.reply_packet (message_t::from (std::string ("ok"))).async ();
            co_return;
        }
        if (context.packet_name == "control.barrier") {
            co_await stream.write_packet (message_t{}).packet_name ("control.barrier").async ();
            co_return;
        }
#endif
        if (context.packet_name == "First") {
            first_seen = true;
            co_return;
        }
        if (context.packet_name == "Held") {
            ordered = first_seen.load ();
            held_packet.set_value ();
            co_return;
        }
        if (context.packet_name == "Other") {
            other_packet.set_value ();
            co_return;
        }
        if (context.packet_name == "UnreliableContract") {
            try {
                co_await stream.write_packet (message_t::from (std::string ("compressed")))
                  .packet_name ("MustNotArrive")
                  .unreliable (2)
                  .compress ()
                  .async ();
            }
            catch (const framework_exception_t &error) {
                rejected_compression = error.kind () == framework_error_kind_t::invalid_operation;
            }
            co_await stream.write_packet (message_t::from (std::string ("unreliable")))
              .packet_name ("UnreliablePush")
              .unreliable (7)
              .async ();
            const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("node"), "player",
                                                         "wire-actor", 1, {});
            // A direct stream can have a writer without a Core receive hook.
            // Send through the accepted TCP peer to verify the resulting wire frame.
            auto direct = _runtime.open_session ("reliable");
            _runtime.attach_transport_writer (
              direct,
              [peer = stream] (const stream_header_t &header, const zlink::message_t &body) {
                  return stream_runtime_t::submit_bound_session_push (peer, header, body, nullptr);
              });
            _gateway.bind_session_stream ("wire-actor", direct, stream_codec_t::json,
                                          direct.session_id (), 1, actor, 1);
            const auto bound = co_await zlink::framework::runtime::await_result (
              _gateway.actor_context (actor).bound_session ().send (42).unreliable (9).async ());
            const auto reply = bound ? "ok" : bound.error ()->what ();
            co_await stream.reply_packet (message_t::from (std::string (reply))).async ();
            co_return;
        }
        const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("node"), "player",
                                                     "reliable-actor", 1, {});
        if (context.packet_name == "UnreliablePushes") {
            const auto oversize = message_t::from (std::string (2048, 'x'));
            auto oversized_session =
              stream.write_packet (oversize).packet_name ("MustNotArrive").unreliable (1).async ();
            auto oversized_bound = _gateway.actor_context (actor)
                                     .bound_session ()
                                     .send (std::string (2048, 'x'))
                                     .unreliable (2)
                                     .async ();
            unsigned rejected = 0;
            for (auto *submission : {&oversized_session, &oversized_bound}) {
                try {
                    co_await *submission;
                }
                catch (const framework_exception_t &error) {
                    rejected += error.code () == std::errc::message_size;
                }
            }
            rejected_oversize = rejected == 2;
            co_await stream.write_packet (message_t::from (std::string ("session")))
              .packet_name ("SessionPush")
              .unreliable (1)
              .async ();
            co_await _gateway.actor_context (actor)
              .bound_session ()
              .send (std::string ("bound"))
              .unreliable (2)
              .async ();
            co_await stream.reply_packet (message_t::from (std::string ("ok"))).async ();
            co_return;
        }
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (_backpressure) {
            using namespace zlink::framework::runtime::stateful;
            _registry = std::make_shared<stream_session_registry_t> (
              [] (const std::string &) { return std::optional<object_ref_t>{}; });
            session_actor_manager_access_t::bind_disconnect (stream.actors (), {}, {});
        }
#endif
        co_await stream.actors ().bind (actor).async ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (_backpressure) {
            using namespace zlink::framework::runtime::stateful;
            const auto rid = stream.routing_id ().value ();
            const auto key = stream_session_registry_t::connection_key (rid);
            const auto connection = _registry->open (key);
            const object_ref_t ref{object_kind_t::actor, "reliable-actor", 1, 1, "mesh", "node"};
            const auto state = _gateway.weak_state ().lock ();
            const auto token =
              state->sync ([&] { return state->actors_by_id.at (ref.key).binding_token; });
            const auto [error, binding] = _registry->bind_remote (connection, ref, 1, 1, {}, token);
            require (error == stateful_error_t::none, "register bound STREAM for push");
            require (static_cast<bool> (_gateway.record_bound_session_route (
                       actor, zlink::routing_id_t::from ("node"), _registry, rid, 1, 1, 1,
                       binding.binding_generation, 0, 0, false, {}, 0)),
                     "publish bound STREAM route");
            using zlink::framework::runtime::stream_host_service_test_access_t;
            const auto arm_probe = [&] {
                return stream_host_service_test_access_t::backpressure_next_actor_push (
                  *backpressure_host, rid);
            };
            arm_probe ().reset ();
            auto target = _gateway.actor_context (actor).bound_session ();
            co_await target.send (std::string ("cleared probe")).unreliable (2).async ();
            const auto armed_probe = arm_probe ();
            const auto other = actor_ref_access_t::make (node_rid_t::from_string ("node"), "player",
                                                         "other-actor", 1, {});
            const auto other_result =
              co_await runtime::await_result (_gateway.actor_context (other)
                                                .bound_session ()
                                                .send (std::string ("other"))
                                                .unreliable (4)
                                                .async ());
            if (!other_result) {
                std::cerr << "Unrelated Session consumed the Core backpressure probe\n";
                throw *other_result.error ();
            }
            bool rejected = false;
            try {
                co_await _gateway.actor_context (actor)
                  .bound_session ()
                  .send (std::string ("push"))
                  .unreliable (2)
                  .async ();
            }
            catch (const framework_exception_t &error) {
                rejected = error.kind () == framework_error_kind_t::unavailable;
            }
            require (rejected, "Injected Core backpressure rejects the unreliable submission");
            co_await stream.reply_packet (message_t::from (key)).async ();
            co_return;
        }
#endif
        co_await stream.reply_packet (message_t::from (std::string ("ok"))).async ();
    }

    task_t<void> on_connected (stream_t &stream) override
    {
        if (unknown_route) {
            try {
                co_await stream.write_packet (message_t::from (std::string ("push")))
                  .packet_name ("NoRoute")
                  .unreliable (7)
                  .async ();
                unknown_route->set_value (false);
            }
            catch (const framework_exception_t &error) {
                unknown_route->set_value (
                  std::string_view (error.what ()).find ("transport route is unknown")
                  != std::string_view::npos);
            }
        }
    }

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    zlink::framework::runtime::stream_host_service_t *backpressure_host = nullptr;
#endif
    std::promise<bool> *unknown_route = nullptr;
    std::atomic_bool rejected_compression{false};
    std::atomic_bool rejected_oversize{false};
    std::atomic_bool first_seen{false};
    std::atomic_bool ordered{false};
    std::promise<void> held_packet;
    std::promise<void> other_packet;

  private:
    actor_gateway_runtime_t &_gateway;
    const stream_runtime_t &_runtime;
    bool _backpressure;
    std::shared_ptr<zlink::framework::runtime::stateful::stream_session_registry_t> _registry;
};

void reliable_send (std::string_view scheme,
                    const char *cert,
                    const char *key,
                    bool backpressure = false,
                    std::string_view contract = {})
{
    service_collection_t services;
    handler_registry_t handlers;
    serializer_registry_t serializers;
    auto builder = zlink::framework::test::runtime_failure_builder ();
    zlink_framework_options_t framework (services, handlers, serializers, builder);
    auto node = framework.add_stream_node ("reliable");
    node.bind (std::string (scheme) + "://127.0.0.1:0").register_session ("reliable");
    const bool secure = scheme == "tls" || scheme == "wss";
    if (secure)
        node.set_tls_server (cert, key, false);
    framework.configure_stream_compression ().use_default ();
    framework.apply ();
    bind_stream_serializers (builder, serializers);
    services.add_singleton<actor_gateway_runtime_t> ();
    services.add_factory<session_actor_manager_t> (
      [] (service_provider_t &provider) {
          return std::make_unique<session_actor_manager_t> (
            provider.get_required<actor_gateway_runtime_t> ().manager ());
      },
      service_lifetime_t::scoped);
    auto provider = services.build_provider ();
    auto &gateway = provider.get_required<actor_gateway_runtime_t> ();
    gateway.bind_serializers (serializers);
    auto observed = std::make_shared<test::telemetry_observations_t<message_flow_event_t>> ();
    if (backpressure) {
        dispatch_options_t dispatch;
        dispatch_options_access_t::set_observer_for_tests (
          dispatch, [observed] (const auto &event) { observed->record (event); });
        gateway.set_dispatch (std::move (dispatch));
    }
    auto runtime = stream_runtime_t::from (builder);
    reliable_session_t session (gateway, runtime, backpressure);
    std::atomic_uint creations{0};
    std::shared_ptr<zlink::framework::runtime::application_job_queue_t> jobs;
    if (contract.starts_with ("admission-") || contract == "delayed-ready") {
        zlink::framework::runtime::application_job_queue_configuration_t config;
        config.effective_max_queued_application_jobs = 4;
        jobs = std::make_shared<zlink::framework::runtime::application_job_queue_t> (config);
    }
    auto statuses = std::make_shared<zlink::framework::runtime::listener_status_registry_t> ();
    zlink::framework::runtime::stream_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (), runtime,
      runtime.snapshots (),
      {{"reliable",
        [&] (service_provider_t &) -> packet_stream_session_t & {
            ++creations;
            if (contract == "admission-failure" || contract == "admission-ended")
                throw std::runtime_error ("factory failure");
            return session;
        }}},
      1s, {}, {}, statuses, jobs);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    session.backpressure_host = &host;
#endif
    host.start (provider).result ().value ();

    const auto endpoint = statuses->find (listener_kind_t::stream, "reliable").value ().endpoint;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (contract == "unknown-route") {
        std::promise<bool> result;
        session.unknown_route = &result;
        auto observed = result.get_future ();
        zlink::framework::runtime::stream_host_service_test_access_t::create_core_sessions (
          host, {zlink::routing_id_t::from ("pre-ready-probe")});
        const bool passed = observed.wait_for (2s) == std::future_status::ready && observed.get ();
        host.stop ();
        std::cout << "unknown route rejected before Core submit: " << passed << '\n';
        require (passed, "an unreliable submission needs a ready connection route");
        return;
    }
    if (contract == "delayed-ready" || contract.starts_with ("admission-")) {
        using access = zlink::framework::runtime::stream_host_service_test_access_t;
        std::promise<zlink::monitor_event_t> deferred;
        auto ready = deferred.get_future ();
        auto held = session.held_packet.get_future ();
        auto other = session.other_packet.get_future ();
        std::atomic_bool elapsed{false};
        const bool progress = contract == "admission-progress";
        const auto base = std::chrono::steady_clock::now ();
        std::atomic_int tick{0};
        auto guard = base;
        std::promise<void> second_ready;
        bool second = true;
        bool checking = false;
        int monitor_turns = 0;
        bool poll_wait = false;
        bool exceeded = false;
        std::promise<void> disconnected;
        auto ended = disconnected.get_future ();
        std::optional<zlink::monitor_event_t> queued;
        bool first = true;
        (void) access::observe_shutdown (
          host, {.defer_connection_ready =
                   [&] (const auto &event) {
                       if (!first && progress && std::exchange (second, false)) {
                           second_ready.set_value ();
                           return true;
                       }
                       if (!std::exchange (first, false))
                           return false;
                       if (contract == "admission-order")
                           queued = event;
                       if (contract == "admission-ended") {
                           queued = event;
                           queued->event = zlink::monitor_event::disconnected;
                       }
                       deferred.set_value (event);
                       return true;
                   },
                 .admission_now =
                   [&] {
                       if (progress)
                           return base + std::chrono::milliseconds (tick.load ());
                       checking = elapsed.load ();
                       return std::chrono::steady_clock::now () + (checking ? 12s : 0s)
                              + (contract == "admission-expiry" ? monitor_turns * 5s : 0s);
                   },
                 .admission_monitor = [&] () -> std::optional<zlink::monitor_event_t> {
                     if ((progress && tick >= 5000 && tick <= 10001)
                         || (contract == "admission-failure" && creations != 0)) {
                         if (monitor_turns++ == 0)
                             guard = std::chrono::steady_clock::now () + 5s;
                         if (std::chrono::steady_clock::now () >= guard) {
                             exceeded = true;
                             return std::nullopt;
                         }
                         zlink::monitor_event_t unrelated{};
                         unrelated.event = zlink::monitor_event::disconnected;
                         unrelated.routing_id = zlink::routing_id_t::from ("other");
                         return unrelated;
                     }
                     if (checking && contract == "admission-order" && !poll_wait
                         && monitor_turns++ < 1024)
                         throw std::runtime_error ("monitor read");
                     if (checking && contract == "admission-expiry") {
                         if (monitor_turns == 0) {
                             ++monitor_turns;
                             zlink::monitor_event_t unrelated{};
                             unrelated.event = zlink::monitor_event::disconnected;
                             unrelated.routing_id = zlink::routing_id_t::from ("other");
                             return unrelated;
                         }
                         if (jobs->snapshot ().queued_application_jobs != 0)
                             exceeded = true;
                     }
                     if (queued && contract == "admission-ended" && creations != 0) {
                         disconnected.set_value ();
                         return std::exchange (queued, std::nullopt);
                     }
                     return checking ? std::exchange (queued, std::nullopt) : std::nullopt;
                 },
                 .admission_poll =
                   [&] (auto timeout) {
                       if (monitor_turns > 0 && timeout > 0ms)
                           poll_wait = true;
                   }});
        const auto port = std::stoul (endpoint.substr (endpoint.rfind (':') + 1));
        using boost::asio::ip::tcp;
        const tcp::endpoint address (boost::asio::ip::address_v4::loopback (),
                                     static_cast<std::uint16_t> (port));
        boost::asio::io_context io;
        tcp::socket blocked (io);
        blocked.connect (address);
        require (ready.wait_for (2s) == std::future_status::ready, "delay first ConnectionReady");
        const auto event = ready.get ();
        if (contract == "admission-retirement") {
            zlink::monitor_event_t closed;
            closed.event = zlink::monitor_event::disconnected;
            closed.routing_id = event.routing_id;
            access::deliver_core_monitor_event (host, closed);
            for (std::uint32_t i = 1; i <= 4096; ++i) {
                closed.routing_id = zlink::routing_id_t::from ("closed-" + std::to_string (i));
                access::deliver_core_monitor_event (host, closed);
            }
        }
        const auto send = [&] (tcp::socket &socket, const char *name,
                               std::optional<std::uint64_t> seq = {}) {
            const auto frame =
              runtime
                .encode_frame (stream_header_t (
                                 seq ? stream_message_kind_t::request : stream_message_kind_t::send,
                                 stream_codec_t::json, stream_header_flags_t::none, seq, name),
                               zlink::message_t::from ("{}"))
                .value ();
            boost::asio::write (socket, boost::asio::buffer (frame));
        };
        if (contract == "admission-failure" || contract == "admission-ended") {
            send (blocked, "First", 17);
            send (blocked, "Held", 18);
        } else {
            send (blocked, "First");
            send (blocked, "Held");
        }
        // The pong fences both packets on this connection independently of the session lane.
        const auto ping = control_contract::frame ("$zlink.heartbeat.ping");
        boost::asio::write (blocked, boost::asio::buffer (ping));
        const auto [error, pong] = control_contract::read_server_frame (blocked);
        require (!error && pong == control_contract::frame ("$zlink.heartbeat.pong"),
                 "control fence");
        if (progress) {
            const auto fence = [&] (tcp::socket &socket) {
                boost::asio::write (socket, boost::asio::buffer (ping));
                const auto result = control_contract::read_server_frame (socket);
                require (!result.first && result.second == pong, "admission progress fence");
            };
            tcp::socket next (io);
            next.connect (address);
            require (second_ready.get_future ().wait_for (2s) == std::future_status::ready,
                     "second admission");
            tick = 1;
            send (next, "First");
            fence (next);
            tcp::socket live (io);
            live.connect (address);
            fence (live);
            tick = 5000;
            fence (live);
            tick = 5001;
            send (live, "Other");
            fence (live);
            const bool dispatched = other.wait_for (2s) == std::future_status::ready;
            tick = 10000;
            fence (live);
            const auto remaining = jobs->snapshot ().queued_application_jobs;
            tick = 10001;
            fence (live);
            const auto final_count = jobs->snapshot ().queued_application_jobs;
            tick = 10002;
            host.stop ();
            std::cout << "monitor turns " << monitor_turns << " queued " << remaining << " then "
                      << final_count << "\n";
            require (dispatched && monitor_turns > 0 && !exceeded && remaining == 1
                       && final_count == 0,
                     "admission progress");
            return;
        }
        const auto before = creations.load ();
        const auto waiting = jobs->snapshot ().queued_application_jobs;
        if (contract == "admission-stop" || contract == "admission-retirement"
            || contract == "admission-expiry") {
            if (contract == "admission-expiry") {
                elapsed = true;
                boost::asio::write (blocked, boost::asio::buffer (ping));
                auto result = control_contract::read_server_frame (blocked);
                if (!result.first && result.second == pong)
                    result = control_contract::read_server_frame (blocked);
                require (result.first == boost::asio::error::eof
                           || result.first == boost::asio::error::connection_reset,
                         "admission close");
                access::deliver_core_monitor_event (host, event);
            }
            host.stop ();
            if (contract == "admission-expiry")
                require (monitor_turns == 1 && !exceeded, "admission monitor turn");
            require (creations == 0 && waiting == 2
                       && jobs->snapshot ().queued_application_jobs == 0,
                     "admission cleanup");
            return;
        }
        if (contract == "admission-failure" || contract == "admission-ended") {
            access::deliver_core_monitor_event (host, event);
            if (contract == "admission-ended") {
                const bool processed = ended.wait_for (2s) == std::future_status::ready;
                host.stop ();
                const auto result = control_contract::read_server_frame (blocked);
                require (processed
                           && (result.first == boost::asio::error::eof
                               || result.first == boost::asio::error::connection_reset),
                         "admission completion");
                require (creations == 1 && jobs->snapshot ().queued_application_jobs == 0,
                         "admission ownership");
                return;
            }
            const auto next = [&] {
                const auto [error, bytes] = control_contract::read_server_frame (blocked);
                require (!error, "admission response");
                const auto end = bytes.begin () + 6 + (bytes[0] << 8) + bytes[1];
                auto header = connector::detail::header_codec_t{}
                                .decode (std::vector<std::uint8_t> (bytes.begin () + 6, end))
                                .value ();
                return std::pair{header, std::string (end, bytes.end ())};
            };
            const auto [reply, body] = next ();
            require (reply.kind == connector::message_kind_t::error && reply.request_seq == 17
                       && body.find ("internal_failure") != std::string::npos,
                     "admission reply");
            require (next ().first.name == "session-closing", "admission close order");
            host.stop ();
            require (!exceeded && before == 0 && creations == 1 && waiting == 2
                       && jobs->snapshot ().queued_application_jobs == 0,
                     "admission failure cleanup");
            return;
        }
        tcp::socket independent (io);
        independent.connect (address);
        send (independent, "Other");
        const bool other_dispatched = other.wait_for (2s) == std::future_status::ready;
        const bool held_dispatched = held.wait_for (0ms) == std::future_status::ready;
        if (contract == "admission-order") {
            elapsed = true;
            boost::asio::write (blocked, boost::asio::buffer (ping));
        } else {
            access::deliver_core_monitor_event (host, event);
        }
        const bool resumed = held.wait_for (2s) == std::future_status::ready;
        host.stop ();
        std::cout << "delayed RID dispatched early: " << held_dispatched
                  << "; other RID dispatched: " << other_dispatched
                  << "; delayed RID resumed: " << resumed << '\n';
        if (contract == "admission-order")
            require (poll_wait, "admission monitor poll");
        require (before == 0 && creations == 2, "STREAM session admission count");
        require (waiting == 2 && jobs->snapshot ().queued_application_jobs == 0,
                 "STREAM admission permits");
        require (session.ordered, "STREAM session packet order");
        require (!held_dispatched && other_dispatched && resumed,
                 "only the session whose ConnectionReady is delayed must wait");
        return;
    }
    if (contract == "delayed-ready-burst") {
        using access = zlink::framework::runtime::stream_host_service_test_access_t;
        namespace wire = control_contract;
        using boost::asio::ip::tcp;
        const auto port = std::stoul (endpoint.substr (endpoint.rfind (':') + 1));
        const tcp::endpoint address (boost::asio::ip::address_v4::loopback (),
                                     static_cast<std::uint16_t> (port));
        boost::asio::io_context io;
        const auto ping = wire::frame ("$zlink.heartbeat.ping");
        const auto pong = wire::frame ("$zlink.heartbeat.pong");
        auto first = std::make_shared<std::promise<void>> ();
        auto first_ready = first->get_future ();
        auto deferred = std::make_shared<std::promise<zlink::monitor_event_t>> ();
        auto ready = deferred->get_future ();
        (void) access::observe_shutdown (
          host, {.defer_connection_ready = [first, deferred] (const auto &event) mutable {
              if (first) {
                  std::exchange (first, nullptr)->set_value ();
                  return false;
              }
              if (!deferred)
                  return false;
              std::exchange (deferred, nullptr)->set_value (event);
              return true;
          }});
        tcp::socket independent (io);
        independent.connect (address);
        require (first_ready.wait_for (2s) == std::future_status::ready,
                 "observe connection 1 Ready");
        const auto check_independent = [&] {
            boost::asio::write (independent, boost::asio::buffer (ping));
            const auto [error, response] = wire::read_server_frame (independent);
            require (!error && response == pong, "connection 1 must return an empty pong");
        };
        check_independent ();

        tcp::socket delayed (io);
        delayed.connect (address);
        require (ready.wait_for (2s) == std::future_status::ready, "delay connection 2 Ready");

        constexpr unsigned ping_count = 100;
        std::vector<std::uint8_t> burst;
        burst.reserve (ping_count * ping.size ());
        for (unsigned i = 0; i < ping_count; ++i)
            burst.insert (burst.end (), ping.begin (), ping.end ());
        boost::asio::write (delayed, boost::asio::buffer (burst));
        check_independent ();
        for (unsigned i = 0; i < ping_count; ++i) {
            const auto [error, response] = wire::read_server_frame (delayed);
            if (error == boost::asio::error::eof || error == boost::asio::error::connection_reset)
                throw std::runtime_error ("connection 2 disconnected after " + std::to_string (i)
                                          + " pongs: " + error.message ());
            if (error)
                throw std::runtime_error ("connection 2 pong read failed: " + error.message ());
            require (response == pong, "connection 2 must return each empty pong in wire order");
        }
        const auto barrier = wire::barrier ();
        boost::asio::write (delayed, boost::asio::buffer (barrier));
        access::deliver_core_monitor_event (host, ready.get ());
        const auto [error, response] = wire::read_server_frame (delayed);
        require (!error && response == barrier,
                 "connection 2 must dispatch the barrier after Ready");
        host.stop ();
        return;
    }
#endif
    if (contract == "unreliable-contract") {
        using boost::asio::ip::tcp;
        boost::asio::io_context io;
        tcp::socket socket (io);
        const auto port = std::stoul (endpoint.substr (endpoint.rfind (':') + 1));
        socket.connect (
          {boost::asio::ip::address_v4::loopback (), static_cast<unsigned short> (port)});
        const auto frame =
          runtime
            .encode_frame (stream_header_t (stream_message_kind_t::request, stream_codec_t::json,
                                            stream_header_flags_t::has_request_seq, 1,
                                            "UnreliableContract"),
                           zlink::message_t::from ("{}"))
            .value ();
        boost::asio::write (socket, boost::asio::buffer (frame));
        bool saw_unreliable = false;
        bool saw_bound_unreliable = false;
        bool saw_response = false;
        while (!saw_unreliable || !saw_bound_unreliable || !saw_response) {
            std::array<std::uint8_t, 6> prefix{};
            boost::asio::read (socket, boost::asio::buffer (prefix));
            const auto header_size = (std::size_t (prefix[0]) << 8) | prefix[1];
            const auto body_size = (std::size_t (prefix[2]) << 24) | (std::size_t (prefix[3]) << 16)
                                   | (prefix[4] << 8) | prefix[5];
            std::vector<std::uint8_t> bytes (header_size + body_size);
            boost::asio::read (socket, boost::asio::buffer (bytes));
            require (header_size >= 5, "complete STREAM header");
            const auto kind = bytes[1];
            if (kind == 3) {
                const std::string response (bytes.begin () + header_size, bytes.end ());
                if (response != "\"ok\"")
                    throw std::runtime_error ("TCP direct bound push failed: " + response);
                saw_response = true;
            } else if (kind != 5) {
                require (kind == 6 && header_size >= 8 && !(bytes[3] & 0x04),
                         "TCP unreliable push must be an uncompressed kind-6 frame");
                const auto decoded = stream_runtime_t::decode_header (
                  std::span<const std::uint8_t> (bytes).first (header_size), false);
                require (decoded && decoded.value ().unreliable, "decode TCP kind-6 header");
                const auto &header = decoded.value ();
                if (header.unreliable->channel == 7) {
                    require (!header.actor_slot (), "Session push has no Actor slot");
                    saw_unreliable = true;
                } else {
                    require (header.unreliable->channel == 9 && header.actor_slot (),
                             "bound push preserves its unreliable channel and Actor slot");
                    saw_bound_unreliable = true;
                }
            }
        }
        require (session.rejected_compression, "TCP rejects unreliable compression");
        std::cout << "TCP Session and bound Actor pushes arrived as kind 6\n";
        return;
    }
    connector::connector_options_t options;
    options.endpoint = endpoint;
    options.skip_server_certificate_validation = secure;
    options.reconnect.enabled = false;
    options.dispatch_mode = connector::dispatch_mode_t::immediate;
    std::promise<connector::message_t<std::string>> session_push;
    std::promise<connector::message_t<std::string>> bound_push;
    auto other = connector::connector_factory_t::create (options);
    if (backpressure) {
        require (static_cast<bool> (other.connect ()), "connect unrelated STREAM client");
        const auto ready = other
                             .request (connector::packet_t{.name = "BackpressureOther",
                                                           .codec = connector::codec_t::json,
                                                           .payload = {'{', '}'}})
                             .timeout (2s)
                             .submit<std::string> ();
        require (ready && ready.value () == "ok", "bind unrelated STREAM actor");
    }
    auto client = connector::connector_factory_t::create (options);
    require (static_cast<bool> (client.connect ()), "connect reliable STREAM client");
    auto session_subscription = client.on<std::string> (
      "SessionPush", [&] (const auto &message) { session_push.set_value (message); });
    auto bound_subscription = client.on<std::string> (
      message_name<std::string> (), [&] (const auto &message) { bound_push.set_value (message); });
    const auto reply =
      client
        .request (connector::packet_t{
          .name = "Probe", .codec = connector::codec_t::json, .payload = {'{', '}'}})
        .timeout (2s)
        .submit<std::string> ();
    if (backpressure) {
        require (reply && !reply.value ().empty (),
                 "Core backpressure probe returned the Session ID");
        test::acknowledge_delivery (std::chrono::steady_clock::now () + 2s);
        require (observed->snapshot ().empty (),
                 "caller-visible Core backpressure does not trace a dropped push");
        other.close ();
        client.close ();
        host.stop ();
        return;
    }
    require (reply && reply.value () == "ok", "reliable Actor binding completed");
    // The first reply follows the Actor bound and generation controls on the reliable lane.
    const auto pushed =
      client
        .request (connector::packet_t{
          .name = "UnreliablePushes", .codec = connector::codec_t::json, .payload = {'{', '}'}})
        .timeout (2s)
        .submit<std::string> ();
    require (pushed && pushed.value () == "ok", "unreliable send probe completed");
    require (session.rejected_oversize, "Core rejects oversize Session and bound Actor sends");
    auto session_result = session_push.get_future ();
    auto bound_result = bound_push.get_future ();
    require (session_result.wait_for (2s) == std::future_status::ready
               && bound_result.wait_for (2s) == std::future_status::ready,
             "both unreliable calls must reach their Send handlers");
    const auto session_message = session_result.get ();
    const auto bound_message = bound_result.get ();
    require (session_message.payload == "session" && !session_message.actor_id
               && bound_message.payload == "bound"
               && bound_message.actor_id == std::optional<std::string> ("reliable-actor"),
             "unreliable delivery preserves payload and Actor binding");
    client.close ();
    host.stop ();
    std::cout << "PASS " << scheme << " session and bound calls received as ordinary Send\n";
}

void generation_dispatch ()
{
    auto builder = zlink::framework::test::runtime_failure_builder ();
    builder.stream ("udp").bind ("udp://127.0.0.1:44555");
    serializer_registry_t serializers;
    bind_stream_serializers (builder, serializers);
    auto runtime = stream_runtime_t::from (builder);
    auto stream = runtime.open_session ("udp");
    unsigned stale = 0;
    runtime.attach_unreliable_receive (stream, [&] { ++stale; });

    actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    auto manager = gateway.manager ();
    session_actor_manager_access_t::attach (manager, stream);
    std::vector<std::pair<stream_header_t, zlink::message_t>> sent;
    runtime.attach_transport_writer (
      stream, [&] (const stream_header_t &header, const zlink::message_t &payload) {
          sent.emplace_back (header, payload);
          return task_t<void> (result_t<void>::success ());
      });

    const auto actor =
      actor_ref_access_t::make (node_rid_t::from_string ("node"), "player", "udp-actor", 1, {});
    manager.bind (actor).async ().result ().value ();
    require (sent.size () == 2 && sent[0].first.packet_name () == "$zlink.actor.bound"
               && sent[1].first.packet_name () == "$zlink.actor.generation"
               && !sent[1].first.unreliable
               && sent[1].second.to_bytes () == std::vector<std::uint8_t>{1, 0, 1, 0, 1},
             "generation control must follow bound on the reliable path");

    stream.write_packet (message_t::from (std::string ("session"))).unreliable (0).submit ();
    gateway.actor_context (actor)
      .bound_session ()
      .send (std::string ("bound"))
      .unreliable (255)
      .submit ();
    require (sent.size () == 4 && sent[2].first.unreliable && sent[3].first.unreliable
               && sent[2].first.unreliable->channel == 0
               && sent[2].first.unreliable->binding_generation == 0
               && sent[3].first.unreliable->channel == 255
               && sent[3].first.unreliable->binding_generation == 1
               && sent[3].first.actor_slot () == 1,
             "session and bound sends must carry the appropriate generation");

    session_t session;
    stream_header_t header (stream_message_kind_t::send, stream_codec_t::json,
                            stream_header_flags_t::none, std::nullopt, "update");
    header.with_actor_slot (1);
    const auto payload = zlink::message_t::from ("{}");
    header.unreliable = stream_unreliable_t{0, 2};
    runtime.dispatch_packet (session, stream, header, payload).value ();
    header.unreliable = stream_unreliable_t{0, 1};
    runtime.dispatch_packet (session, stream, header, payload).value ();
    header.unreliable.reset ();
    runtime.dispatch_packet (session, stream, header, payload).value ();
    header.with_actor_slot (2);
    header.unreliable = stream_unreliable_t{0, 1};
    runtime.dispatch_packet (session, stream, header, payload).value ();
    stream_header_t compressed (stream_message_kind_t::send, stream_codec_t::json,
                                stream_header_flags_t::payload_compressed, std::nullopt, "update");
    compressed.with_actor_slot (1);
    compressed.unreliable = stream_unreliable_t{0, 2};
    runtime.dispatch_packet (session, stream, compressed, payload).value ();
    require (stale == 3 && session.received == 2 && session.actor_received == 2,
             "only current unreliable and reliable packets may reach the same handler");
    std::cout << "PASS generation control, send generation and stale drops\n";
}

void slots_are_not_reused ()
{
    const auto started = std::chrono::steady_clock::now ();
    auto builder = zlink::framework::test::runtime_failure_builder ();
    builder.stream ("udp").bind ("udp://127.0.0.1:44555");
    auto runtime = stream_runtime_t::from (builder);
    actor_gateway_runtime_t gateway;
    const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("node"), "player",
                                                 "udp-slot-actor", 1, {});
    auto stream = runtime.open_session ("udp");
    auto manager = gateway.manager ();
    session_actor_manager_access_t::attach (manager, stream);
    std::vector<std::uint8_t> generation_control;
    const auto attach_writer = [&] (stream_t &session) {
        runtime.attach_unreliable_receive (session, {});
        runtime.attach_transport_writer (
          session, [&] (const stream_header_t &header, const zlink::message_t &payload) {
              if (header.packet_name () == "$zlink.actor.generation")
                  generation_control = payload.to_bytes ();
              return task_t<void> (result_t<void>::success ());
          });
    };
    attach_writer (stream);
    for (unsigned slot = 1; slot <= std::numeric_limits<std::uint16_t>::max (); ++slot) {
        manager.bind (actor).async ().result ().value ();
        require (generation_control
                   == std::vector<std::uint8_t>{1, static_cast<std::uint8_t> (slot >> 8),
                                                static_cast<std::uint8_t> (slot), 0, 1},
                 "each fresh UDP slot must have generation 1");
        gateway.unbind_session_stream ("udp-slot-actor", stream.session_id (), 0);
    }
    const auto exhausted = manager.bind (actor).async ().result ();
    require (!exhausted && exhausted.error_kind () == framework_error_kind_t::invalid_operation,
             "an exhausted UDP session must not reissue a retired slot");

    auto next_session = runtime.open_session ("udp");
    auto next_manager = gateway.manager ();
    session_actor_manager_access_t::attach (next_manager, next_session);
    attach_writer (next_session);
    next_manager.bind (actor).async ().result ().value ();
    require (generation_control == std::vector<std::uint8_t>{1, 0, 1, 0, 1},
             "a new UDP session must start at slot 1 and generation 1");
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
      std::chrono::steady_clock::now () - started);
    std::cout << "PASS slots_are_not_reused (" << elapsed.count () << " ms)\n";
}

void reliable_generation_control ()
{
    auto builder = zlink::framework::test::runtime_failure_builder ();
    builder.stream ("tcp").bind ("tcp://127.0.0.1:0");
    auto runtime = stream_runtime_t::from (builder);
    auto stream = runtime.open_session ("tcp");
    actor_gateway_runtime_t gateway;
    auto manager = gateway.manager ();
    session_actor_manager_access_t::attach (manager, stream);
    std::vector<std::pair<stream_header_t, zlink::message_t>> sent;
    runtime.attach_transport_writer (
      stream, [&] (const stream_header_t &header, const zlink::message_t &payload) {
          sent.emplace_back (header, payload);
          return task_t<void> (result_t<void>::success ());
      });

    const auto actor =
      actor_ref_access_t::make (node_rid_t::from_string ("node"), "player", "tcp-actor", 1, {});
    manager.bind (actor).async ().result ().value ();
    require (sent.size () == 2 && sent[0].first.packet_name () == "$zlink.actor.bound"
               && sent[1].first.packet_name () == "$zlink.actor.generation"
               && !sent[1].first.unreliable
               && sent[1].second.to_bytes () == std::vector<std::uint8_t>{1, 0, 1, 0, 1},
             "TCP bind must publish generation 1 immediately after bound");
}

void remote_send ()
{
    serializer_registry_t serializers;
    actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("actor-node"), "player",
                                                 "remote-actor", 1, {});
    gateway
      .record_bound_session_route (actor, zlink::routing_id_t::from ("owner-node"), {},
                                   zlink::routing_id_t::from ("session"), 1, 1, 1, 1)
      .value ();
    std::promise<bool> delivered;
    gateway.on_bound_session_send (
      [&] (const actor_ref_t &, const actor_bound_session_route_t &, const stream_header_t &header,
           const zlink::message_t &payload, std::optional<std::uint8_t> channel) {
          delivered.set_value (header.kind () == stream_message_kind_t::send && !header.unreliable
                               && channel == 17 && payload.size () > 890);
          return task_t<result_t<void>> (
            result_t<result_t<void>>::success (result_t<void>::success ()));
      });
    gateway.actor_context (actor)
      .bound_session ()
      .send (std::string (901, 'r'))
      .unreliable (17)
      .submit ();
    auto terminal = delivered.get_future ();
    require (terminal.wait_for (std::chrono::seconds (2)) == std::future_status::ready
               && terminal.get (),
             "remote bound Session send must carry its unreliable channel");
    std::cout << "PASS remote bound Session channel\n";
}
} // namespace

int main (int argc, char **argv)
{
    const completion_owner_t completion_owner;
    configure_stream_dispatch_executor ();
    struct executor_guard_t
    {
        ~executor_guard_t () { shutdown_stream_dispatch_executor (); }
    } guard;
    try {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (argc == 2 && std::string_view (argv[1]) == "backpressure") {
            reliable_send ("tcp", "", "", true);
            return 0;
        }
#endif
        if (argc == 2
            && (std::string_view (argv[1]) == "unreliable-contract"
                || std::string_view (argv[1]) == "delayed-ready"
                || std::string_view (argv[1]) == "delayed-ready-burst"
                || std::string_view (argv[1]) == "unknown-route")) {
            reliable_send ("tcp", "", "", false, argv[1]);
            if (std::string_view (argv[1]) == "delayed-ready")
                for (const auto scenario :
                     {"admission-retirement", "admission-expiry", "admission-stop",
                      "admission-failure", "admission-ended", "admission-progress",
                      "admission-order"})
                    reliable_send ("tcp", "", "", false, scenario);
            return 0;
        }
        if (argc > 1) {
            reliable_send (argv[1], argc == 4 ? argv[2] : "", argc == 4 ? argv[3] : "");
            return 0;
        }
        generation_dispatch ();
        slots_are_not_reused ();
        remote_send ();
        reliable_generation_control ();
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 1;
    }
    return 0;
}
