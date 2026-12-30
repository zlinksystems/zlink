/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/diagnostics/process_telemetry_delivery.hpp"
#include "runtime/diagnostics/telemetry_record.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/protocol/actor_join_recovery_record.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <google/protobuf/descriptor.h>
#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>
#include <condition_variable>
#include <deque>
#include <future>
#include <mutex>
#include <optional>
#include <ostream>
#include <string>
#include <utility>

/*
 * A Protobuf message whose fields all have their default value is encoded in zero bytes. Every
 * receiving path has to hand it over as a message, and a reply that carries it must stay
 * distinguishable from an absent reply (wire protocol: a payload that is present may have 0 bytes).
 */
namespace zlink::framework::test::actor_maintenance_join::empty_protobuf_payload
{
namespace
{
using text_t = google::protobuf::StringValue;
// One Spot cannot take the same packet as both a send and a request.
using note_t = google::protobuf::BytesValue;

constexpr auto filled = "filled";
constexpr auto no_reply = "no reply";
constexpr auto no_error = "no error";
constexpr auto member_type = "empty-member";
constexpr auto spot_type = "empty-room";
constexpr auto mesh_channel = "empty-mesh-channel";
constexpr auto client_server_channel = "empty-client-server";
constexpr auto fanout_channel = "empty-fanout";
constexpr auto topic = "empty-topic";
constexpr auto stream_node = "empty-stream";

text_t text (const std::string &value)
{
    text_t message;
    message.set_value (value);
    return message;
}

note_t note (const std::string &value)
{
    note_t message;
    message.set_value (value);
    return message;
}

std::string described (const std::string &value)
{
    return "value:" + value;
}

std::string described (const std::optional<fw::message_t> &reply)
{
    return reply ? described (reply->decode<text_t> ().value ()) : no_reply;
}

enum class reply_t
{
    none,
    empty,
    filled
};

std::string expected (reply_t reply)
{
    return reply == reply_t::none ? no_reply : described (reply == reply_t::empty ? "" : filled);
}

struct evidence_t
{
    std::mutex mutex;
    std::condition_variable changed;
    std::deque<std::string> received;
    std::size_t admission_routes = 0;
    std::optional<fw::message_t> fallback_request;
    bool accept = true;
    reply_t reply = reply_t::none;

    void set_fallback_request (fw::message_t request)
    {
        std::lock_guard lock (mutex);
        fallback_request = std::move (request);
    }

    std::optional<fw::message_t> take_fallback_request ()
    {
        std::lock_guard lock (mutex);
        auto request = std::move (fallback_request);
        fallback_request.reset ();
        return request;
    }

    void record_admission ()
    {
        {
            std::lock_guard lock (mutex);
            ++admission_routes;
        }
        changed.notify_all ();
    }

    void record (std::string value)
    {
        {
            std::lock_guard lock (mutex);
            received.push_back (std::move (value));
        }
        changed.notify_all ();
    }

    std::string next (std::chrono::milliseconds limit = wait_budget)
    {
        std::unique_lock lock (mutex);
        if (!changed.wait_for (lock, limit, [&] { return !received.empty (); }))
            return "nothing received";
        auto value = std::move (received.front ());
        received.pop_front ();
        return value;
    }

    template <typename TResponse> TResponse respond ()
    {
        std::lock_guard lock (mutex);
        if (reply == reply_t::none)
            return accept ? TResponse::accept () : TResponse::reject ();
        const auto message = text (reply == reply_t::empty ? "" : filled);
        return accept ? TResponse::accept (message) : TResponse::reject (message);
    }

    void answer (bool accepted, reply_t with)
    {
        std::lock_guard lock (mutex);
        accept = accepted;
        reply = with;
    }
};

struct evidence_service_t
{
    std::shared_ptr<evidence_t> evidence;
};

class text_handler_t
{
  public:
    using request_type = text_t;
    using reply_type = text_t;
    explicit text_handler_t (evidence_service_t &service) : _evidence (service.evidence) {}
    text_t handle (const text_t &request)
    {
        _evidence->record (described (request.value ()));
        return request;
    }

  private:
    std::shared_ptr<evidence_t> _evidence;
};

class note_handler_t
{
  public:
    using message_type = note_t;
    using event_type = note_t;
    explicit note_handler_t (evidence_service_t &service) : _evidence (service.evidence) {}
    void handle (const note_t &message) { _evidence->record (described (message.value ())); }

  private:
    std::shared_ptr<evidence_t> _evidence;
};

class member_t final : public fw::actor_t
{
  public:
    member_t (fw::actor_context_t context, std::shared_ptr<evidence_t> evidence) :
        _context (std::move (context)), _evidence (std::move (evidence))
    {
    }
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }
    fw::task_t<void> on_join_completed (const fw::actor_join_completion_t &completion) override
    {
        if (const auto *accepted = std::get_if<fw::actor_join_accepted_t> (&completion))
            _evidence->record ("accepted, " + described (accepted->reply));
        else if (const auto *rejected = std::get_if<fw::actor_join_rejected_t> (&completion))
            _evidence->record ("rejected, " + described (rejected->reply));
        else
            _evidence->record ("failed");
        co_return;
    }

  private:
    fw::actor_context_t _context;
    std::shared_ptr<evidence_t> _evidence;
};

class member_factory_t final : public fw::actor_factory_t<member_t>
{
  public:
    explicit member_factory_t (std::shared_ptr<evidence_t> evidence) :
        _evidence (std::move (evidence))
    {
    }
    fw::task_t<std::shared_ptr<member_t>> create (fw::actor_context_t context,
                                                  std::stop_token) override
    {
        co_return std::make_shared<member_t> (std::move (context), _evidence);
    }

  private:
    std::shared_ptr<evidence_t> _evidence;
};

class lobby_t final : public fw::entry_spot_t<member_t>
{
  public:
    lobby_t (fw::entry_spot_context_t context, std::shared_ptr<evidence_t> evidence) :
        _context (std::move (context)), _evidence (std::move (evidence))
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_send<&lobby_t::join> ();
        _context.handlers ().add_actor_request<&lobby_t::echo_text> ();
        _context.handlers ().add_actor_request<&lobby_t::push> ();
    }
    // Typed empty Protobuf takes the canonical wire path; untyped non-empty raw bytes force
    // the Spot-route JSON admission fallback path.
    void join (member_t &actor, fw::message_context_t &, const move_t &request)
    {
        if (const auto raw = _evidence->take_fallback_request ())
            actor.context ().join_spot (fw::spot_id_t (request.target), *raw).defer ();
        else
            actor.context ().join_spot (fw::spot_id_t (request.target), text ("")).defer ();
    }
    // Echoes a text reply so the caller receives an untyped raw `message_t` without content type.
    fw::task_t<text_t> echo_text (member_t &, fw::message_context_t &, const text_t &message)
    {
        co_return message;
    }
    // Pushes the message to the bound Session and replies with it.
    fw::task_t<note_t> push (member_t &actor, fw::message_context_t &, const note_t &message)
    {
        co_await actor.context ().bound_session ().send (message).async ();
        co_return message;
    }
    fw::task_t<fw::actor_create_response_t> on_create_actor (member_t &,
                                                             const fw::message_t &) override
    {
        co_return fw::actor_create_response_t::accept ();
    }
    fw::task_t<void> on_actor_joined (member_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (member_t &) override { co_return; }

  private:
    fw::entry_spot_context_t _context;
    std::shared_ptr<evidence_t> _evidence;
};

class room_t final : public fw::spot_t<member_t>
{
  public:
    room_t (fw::spot_context_t context, std::shared_ptr<evidence_t> evidence) :
        _context (std::move (context)), _evidence (std::move (evidence))
    {
    }
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_handler<&room_t::echo> ();
        _context.handlers ().add_handler<&room_t::receive> ();
        _context.handlers ().add_subscribe<&room_t::receive_event> (mesh_channel, topic);
    }
    text_t echo (const text_t &request)
    {
        _evidence->record (described (request.value ()));
        return request;
    }
    void receive (const note_t &message) { _evidence->record (described (message.value ())); }
    void receive_event (const text_t &event) { _evidence->record (described (event.value ())); }
    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &request) override
    {
        _evidence->record (described (request));
        co_return _evidence->respond<fw::spot_create_response_t> ();
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &request) override
    {
        _evidence->record (described (request));
        co_return _evidence->respond<fw::spot_actor_join_result_t> ();
    }
    fw::task_t<void> on_actor_joined (member_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (member_t &) override { co_return; }

  private:
    fw::spot_context_t _context;
    std::shared_ptr<evidence_t> _evidence;
};

class session_t final : public fw::packet_stream_session_t
{
  public:
    session_t (fw::actor_manager_t &actors, evidence_service_t &service) :
        _actors (actors), _evidence (service.evidence)
    {
    }
    fw::task_t<void> on_connected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }
    // Answers a text itself and relays a note to the Actor.
    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &dispatch,
                                const fw::message_t &payload) override
    {
        if (dispatch.packet_name == note_t::descriptor ()->name ()) {
            if (stream.actors ().bound ().empty ()) {
                const auto created =
                  co_await _actors.get_or_create (fw::actor_id_t ("session-member"), member_type)
                    .in_mesh (mesh_name)
                    .async ();
                co_await stream.actors ()
                  .bind_or_get (std::get<fw::actor_create_created_t> (created).actor)
                  .async ();
            }
            const auto reply =
              co_await stream.actors ().bound ().front ().relay_request (payload).async ();
            co_await stream.reply_packet (reply).async ();
            co_return;
        }
        const auto message = payload.decode<text_t> ();
        _evidence->record (described (message.value ()));
        if (dispatch.can_reply)
            co_await stream.reply_packet (fw::message_t::from (message)).async ();
        else
            co_await stream.write_packet (fw::message_t::from (message)).async ();
    }

  private:
    fw::actor_manager_t &_actors;
    std::shared_ptr<evidence_t> _evidence;
};

class protobuf_codec_t final : public zlink::stream_connector::typed_codec_t
{
  public:
    zlink::stream_connector::codec_t codec_id () const noexcept override
    {
        return zlink::stream_connector::codec_t::protobuf;
    }
    std::vector<std::uint8_t> encode (const std::vector<std::uint8_t> &payload) const override
    {
        return payload;
    }
    std::vector<std::uint8_t> decode (const std::vector<std::uint8_t> &payload) const override
    {
        return payload;
    }
};

template <typename TResult> std::string failure (const TResult &result)
{
    if (!result.error ())
        return no_error;
    if constexpr (requires { result.error ()->what (); })
        return result.error ()->what ();
    else
        return result.error ()->message;
}

// Two hosts on one mesh. `owner` has every handler; `caller` reaches them over the transport.
class EmptyProtobufPayload : public testing::Test
{
  protected:
    void SetUp () override
    {
        auto &options = configure (owner, second_rid);
        options.add_client_server_channel (client_server_channel)
          .server ()
          .listen ()
          .add_request_handler<text_handler_t, text_t, text_t> ()
          .add_send_handler<note_handler_t, note_t> ();
        options.handlers ().group ("empty-events").add_publish<note_handler_t> ();
        options.add_fanout_channel (fanout_channel)
          .enable_subscriber ()
          .use_handler_group ("empty-events");
        options.add_stream_node (stream_node)
          .bind ("tcp://127.0.0.1:0")
          .register_session<session_t> ();
        owner.start ();
        ASSERT_TRUE (ready (owner));
        owner_services = owner.app.advanced ().services ().build_provider ();

        auto &caller_options = configure (caller, first_rid);
        caller_options.add_client_server_channel (client_server_channel)
          .client ()
          .connect (endpoint (fw::listener_kind_t::client_server, client_server_channel));
        caller_options.add_fanout_channel (fanout_channel)
          .enable_publisher ()
          .set_routing_id (zlink::routing_id_t::from ("empty-publisher"));
        caller.start ();
        ASSERT_TRUE (ready (caller));
        caller_services = caller.app.advanced ().services ().build_provider ();
        ASSERT_TRUE (
          peer_ready (caller_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
        ASSERT_TRUE (
          peer_ready (owner_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
    }

    std::string endpoint (fw::listener_kind_t kind, const std::string &name)
    {
        return owner_services.get_required<fw::framework_runtime_t> ()
          .listener_status (kind, name)
          .endpoint;
    }

    // New objects go to `owner` from now on.
    void place_on_owner ()
    {
        ASSERT_TRUE (set_published_placement_weight (caller_services, 0, &owner_services));
        ASSERT_TRUE (set_published_placement_weight (caller_services, 0, &caller_services));
    }

    fw::spot_create_result_t create_spot (fw::service_provider_t &services, const std::string &id)
    {
        return services.get_required<fw::spot_manager_t> ()
          .get_or_create (fw::spot_id_t (id), spot_type)
          .in_mesh (mesh_name)
          .creation_request (text (""))
          .timeout (wait_budget)
          .submit ();
    }

    fw::actor_create_result_t create_actor (fw::service_provider_t &services,
                                            const std::string &id,
                                            const std::string &request_value = "")
    {
        return services.get_required<fw::actor_manager_t> ()
          .get_or_create (fw::actor_id_t (id), member_type)
          .in_mesh (mesh_name)
          .creation_request (text (request_value))
          .timeout (wait_budget)
          .submit ();
    }

    template <typename TCall> void expect_echo (const std::string &value, TCall call)
    {
        const auto reply =
          std::move (call.timeout (wait_budget)).template async<text_t> ().result ();
        ASSERT_EQ (no_error, failure (reply));
        EXPECT_EQ (described (value), evidence->next ());
        EXPECT_EQ (described (value), described (reply.value ().value ()));
    }

    template <typename TCall> void expect_sent (const std::string &value, TCall call)
    {
        const auto sent = call.async ().result ();
        ASSERT_EQ (no_error, failure (sent));
        EXPECT_EQ (described (value), evidence->next ());
    }

    // A publish reaches only the subscribers that are already connected, so publish a filled
    // event until one arrives and then the empty one.
    template <typename TPublish> void expect_published (TPublish publish)
    {
        std::string warm;
        const auto deadline = std::chrono::steady_clock::now () + wait_budget;
        while (std::chrono::steady_clock::now () < deadline && warm != described (filled)) {
            const auto sent = publish (filled).async ().result ();
            ASSERT_EQ (no_error, failure (sent));
            warm = evidence->next (100ms);
        }
        ASSERT_EQ (described (filled), warm);
        const auto sent = publish ("").async ().result ();
        ASSERT_EQ (no_error, failure (sent));
        auto last = evidence->next ();
        while (last == described (filled))
            last = evidence->next ();
        EXPECT_EQ (described (""), last);
    }

    void create_join_room ()
    {
        const auto spot = create_spot (owner_services, "join-room");
        ASSERT_EQ (spot.spot.node_rid ().value (), second_rid);
        ASSERT_EQ (described (""), evidence->next ());
    }

    // The Actor lives on `member_host`; the Spot it joins lives on `owner`.
    void expect_join_replies (fw::service_provider_t &member_host,
                              std::string_view member_rid,
                              const std::string &request_value = "")
    {
        int sequence = 0;
        for (const bool accept : {true, false}) {
            for (const auto reply : {reply_t::filled, reply_t::none, reply_t::empty}) {
                SCOPED_TRACE ((accept ? "accept, " : "reject, ") + expected (reply));
                const auto id = "joining-member-" + std::to_string (++sequence);
                const auto created = create_actor (member_host, id, request_value);
                const auto *member = std::get_if<fw::actor_create_created_t> (&created);
                ASSERT_NE (member, nullptr);
                ASSERT_EQ (member->actor.node_rid ().value (), member_rid);
                if (!request_value.empty ()) {
                    const auto raw = member_host.get_required<fw::actor_client_t> ()
                                       .request (fw::actor_id_t (id), text (request_value))
                                       .async_message ()
                                       .result ();
                    ASSERT_EQ (no_error, failure (raw));
                    evidence->set_fallback_request (raw.value ());
                }
                evidence->answer (accept, reply);
                const auto sent = member_host.get_required<fw::actor_client_t> ()
                                    .send (fw::actor_id_t (id), move_t{"join-room"})
                                    .async ()
                                    .result ();
                ASSERT_EQ (no_error, failure (sent));
                EXPECT_EQ (described (request_value), evidence->next ()) << "Join request";
                EXPECT_EQ ((accept ? "accepted, " : "rejected, ") + expected (reply),
                           evidence->next ());
            }
        }
    }

    void expect_admission_routes (std::size_t expected)
    {
        if (expected != 0) {
            std::unique_lock lock (evidence->mutex);
            ASSERT_TRUE (evidence->changed.wait_for (
              lock, wait_budget, [&] { return evidence->admission_routes >= expected; }));
        }

        caller.app.request_stop ();
        caller.thread.join ();
        owner.app.request_stop ();
        owner.thread.join ();

        // Host shutdown closes admission. A marker on the process telemetry FIFO
        // waits for every previously accepted observer, including any extra route.
        const auto registration = fw::detail::register_process_telemetry ();
        auto drained = std::make_shared<std::promise<void>> ();
        auto done = drained->get_future ();
        fw::detail::telemetry_record_t marker{};
        marker.observer = [drained] (const void *) { drained->set_value (); };
        fw::detail::submit_process_telemetry (registration->id, std::move (marker));
        ASSERT_EQ (std::future_status::ready, done.wait_for (wait_budget));
        std::lock_guard lock (evidence->mutex);
        EXPECT_EQ (expected, evidence->admission_routes);
    }

    std::shared_ptr<evidence_t> evidence = std::make_shared<evidence_t> ();
    std::shared_ptr<fw::location_store_t> locations =
      std::make_shared<fw::runtime::in_memory_location_store_t> ();
    std::shared_ptr<fw::relocation_store_t> relocations =
      std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t owner, caller;
    fw::service_provider_t owner_services, caller_services;

  private:
    fw::zlink_framework_options_t &configure (host_t &host, const std::string &rid)
    {
        host.app.advanced ().services ().add_singleton<evidence_service_t> (
          std::make_unique<evidence_service_t> (evidence_service_t{evidence}));
        auto &options = host.app.add_zlink_framework ();
        host.app.logging ()
          .use_file (rid + "-empty-protobuf.flow")
          .set_min_level (fw::log_level_t::debug);
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
        if (rid == second_rid) {
            fw::detail::dispatch_options_access_t::set_observer_for_tests (
              options.configure_dispatch (),
              [evidence = evidence] (const fw::message_flow_event_t &event) {
                  if (event.outcome == fw::message_flow_outcome_t::received
                      && event.surface == fw::dispatch_error_surface_t::spot_route
                      && event.packet_name
                           == fw::detail::spot_actor_admission_route_request_t::packet_name) {
                      evidence->record_admission ();
                  }
              });
        }
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        auto mesh = options.add_route_mesh (mesh_name);
        mesh.set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<lobby_t> ([evidence = evidence] (fw::entry_spot_context_t context) {
              return std::make_shared<lobby_t> (std::move (context), evidence);
          })
          .add_spot_factory<room_t> (
            spot_type,
            [evidence = evidence] (fw::spot_context_t context) {
                return std::make_shared<room_t> (std::move (context), evidence);
            },
            [] (auto &factory) { factory.disable_relocation (); })
          .add_actor_factory<member_t, member_factory_t> (
            member_type, std::make_shared<member_factory_t> (evidence),
            [] (auto &factory) { factory.recreate_on_relocation (); });
        if (rid == second_rid) {
            mesh.add_route_request_handler<text_handler_t, text_t, text_t> ()
              .add_route_send_handler<note_handler_t, note_t> ();
            mesh.channel (mesh_channel)
              .server ()
              .add_request_handler<text_handler_t, text_t, text_t> ()
              .add_send_handler<note_handler_t, note_t> ();
        } else
            mesh.channel (mesh_channel).client ();
        return options;
    }
};

TEST_F (EmptyProtobufPayload, ChannelAndNodeMessagesArriveAsMessages)
{
    auto &routes = caller_services.get_required<fw::route_client_t> ();
    auto &channels = caller_services.get_required<fw::channel_client_t> ();
    const auto target = zlink::routing_id_t::from (std::string (second_rid));
    for (const std::string value : {filled, ""}) {
        SCOPED_TRACE (described (value));
        {
            SCOPED_TRACE ("mesh channel");
            expect_echo (value, routes.request_to_channel (mesh_channel, text (value)));
            expect_sent (value, routes.send_to_channel (mesh_channel, note (value)));
        }
        {
            SCOPED_TRACE ("node");
            expect_echo (value, routes.request_to_node (mesh_name, target, text (value)));
            expect_sent (value, routes.send_to_node (mesh_name, target, note (value)));
        }
        {
            SCOPED_TRACE ("client-server channel");
            expect_echo (value, channels.request (client_server_channel, text (value)));
            expect_sent (value, channels.send (client_server_channel, note (value)));
        }
    }
}

TEST_F (EmptyProtobufPayload, SpotMessagesArriveAsMessages)
{
    place_on_owner ();
    const auto spot = create_spot (caller_services, "message-room");
    ASSERT_EQ (spot.spot.node_rid ().value (), second_rid);
    ASSERT_EQ (described (""), evidence->next ());
    for (auto *services : {&owner_services, &caller_services}) {
        SCOPED_TRACE (services == &owner_services ? "same node" : "other node");
        auto &routes = services->get_required<fw::route_client_t> ();
        for (const std::string value : {filled, ""}) {
            SCOPED_TRACE (described (value));
            expect_echo (value,
                         routes.request_to_spot (fw::spot_id_t ("message-room"), text (value)));
            expect_sent (value, routes.send_to_spot (fw::spot_id_t ("message-room"), note (value)));
        }
    }
}

TEST_F (EmptyProtobufPayload, PublishedEventsArriveAsMessages)
{
    place_on_owner ();
    (void) create_spot (caller_services, "event-room");
    ASSERT_EQ (described (""), evidence->next ());
    {
        SCOPED_TRACE ("Spot topic");
        auto &publisher = caller_services.get_required<fw::spot_publisher_client_t> ();
        expect_published ([&] (const std::string &value) {
            return publisher.publish (mesh_channel, topic, text (value));
        });
    }
    {
        SCOPED_TRACE ("fanout channel");
        auto &publisher = caller_services.get_required<fw::publisher_t> ();
        expect_published ([&] (const std::string &value) {
            return publisher.publish (fanout_channel, topic, note (value));
        });
    }
}

TEST_F (EmptyProtobufPayload, StreamMessagesArriveAsMessages)
{
    place_on_owner ();
    zlink::stream_connector::connector_options_t options;
    options.endpoint = endpoint (fw::listener_kind_t::stream, stream_node);
    options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
    options.reconnect.enabled = false;
    options.typed_codec = std::make_shared<protobuf_codec_t> ();
    auto connector = zlink::stream_connector::connector_factory_t::create (options);
    evidence_t pushed;
    const auto texts = connector.on<text_t> (
      [&] (const auto &message) { pushed.record (described (message.payload.value ())); });
    const auto notes = connector.on<note_t> (
      [&] (const auto &message) { pushed.record (described (message.payload.value ())); });
    ASSERT_TRUE (connector.connect ());
    for (const std::string value : {filled, ""}) {
        SCOPED_TRACE (described (value));
        const auto reply = connector.request (text (value)).timeout (wait_budget).submit<text_t> ();
        ASSERT_EQ (no_error, failure (reply));
        EXPECT_EQ (described (value), evidence->next ());
        EXPECT_EQ (described (value), described (reply.value ().value ()));

        connector.send (text (value)).submit ();
        EXPECT_EQ (described (value), evidence->next ());
        EXPECT_EQ (described (value), pushed.next ()) << "Session push";

        const auto relayed =
          connector.request (note (value)).timeout (wait_budget).submit<note_t> ();
        ASSERT_EQ (no_error, failure (relayed));
        EXPECT_EQ (described (value), described (relayed.value ().value ())) << "Actor reply";
        EXPECT_EQ (described (value), pushed.next ()) << "Actor push";
    }
    EXPECT_TRUE (connector.close ());
}

TEST_F (EmptyProtobufPayload, SameNodeJoinKeepsEmptyReplyApartFromNoReply)
{
    place_on_owner ();
    create_join_room ();
    expect_join_replies (owner_services, second_rid);
    expect_admission_routes (0);
}

TEST_F (EmptyProtobufPayload, OtherNodeJoinKeepsEmptyReplyApartFromNoReply)
{
    place_on_owner ();
    create_join_room ();
    // The Spot exists on `owner`; every Actor goes to `caller`.
    ASSERT_TRUE (set_published_placement_weight (caller_services, 100, &caller_services));
    ASSERT_TRUE (set_published_placement_weight (owner_services, 0, &caller_services));
    expect_join_replies (caller_services, first_rid);
    expect_admission_routes (0);
}

TEST_F (EmptyProtobufPayload, OtherNodeFallbackJoinKeepsEmptyReplyApartFromNoReply)
{
    place_on_owner ();
    create_join_room ();
    // The Spot exists on `owner`; every Actor goes to `caller`.
    ASSERT_TRUE (set_published_placement_weight (caller_services, 100, &caller_services));
    ASSERT_TRUE (set_published_placement_weight (owner_services, 0, &caller_services));
    // Non-empty untyped raw bytes deterministically select the Spot-route fallback path.
    expect_join_replies (caller_services, first_rid, "fallback");
    expect_admission_routes (6);
}

TEST (EmptyProtobufAdmissionCodec, SpotRouteAdmissionReplyPreservesPresenceAndLegacyPayloads)
{
    fw::serializer_registry_t serializers;
    const auto filled_bytes = serializers.get<text_t> ().serialize (text (filled)).to_bytes ();
    const auto codec = serializers.get<fw::detail::spot_actor_admission_route_reply_t> ();

    for (const bool accept : {true, false}) {
        const auto encoded_filled = codec.serialize ({accept, filled_bytes, true});
        const auto filled_json = nlohmann::json::parse (encoded_filled.to_string ());
        ASSERT_TRUE (filled_json.contains ("hasReply"));
        EXPECT_TRUE (filled_json.at ("hasReply").get<bool> ());
        const auto decoded_filled = codec.deserialize (encoded_filled);
        EXPECT_EQ (accept, decoded_filled.accepted);
        EXPECT_EQ (std::optional<bool> (true), decoded_filled.has_reply);
        EXPECT_EQ (filled_bytes, decoded_filled.payload);

        const auto encoded_empty = codec.serialize ({accept, {}, true});
        const auto empty_json = nlohmann::json::parse (encoded_empty.to_string ());
        ASSERT_TRUE (empty_json.contains ("hasReply"));
        EXPECT_TRUE (empty_json.at ("hasReply").get<bool> ());
        const auto decoded_empty = codec.deserialize (encoded_empty);
        EXPECT_EQ (accept, decoded_empty.accepted);
        EXPECT_EQ (std::optional<bool> (true), decoded_empty.has_reply);
        EXPECT_TRUE (decoded_empty.payload.empty ());

        const auto encoded_none = codec.serialize ({accept, {}, false});
        const auto none_json = nlohmann::json::parse (encoded_none.to_string ());
        ASSERT_TRUE (none_json.contains ("hasReply"));
        EXPECT_FALSE (none_json.at ("hasReply").get<bool> ());
        const auto decoded_none = codec.deserialize (encoded_none);
        EXPECT_EQ (accept, decoded_none.accepted);
        EXPECT_EQ (std::optional<bool> (false), decoded_none.has_reply);
        EXPECT_TRUE (decoded_none.payload.empty ());
    }

    auto legacy_filled_json =
      nlohmann::json::parse (codec.serialize ({true, filled_bytes, std::nullopt}).to_string ());
    ASSERT_FALSE (legacy_filled_json.contains ("hasReply"));
    const auto legacy_filled =
      codec.deserialize (fw::encoded_payload_t::from_string (legacy_filled_json.dump ()));
    EXPECT_FALSE (legacy_filled.has_reply.has_value ());
    EXPECT_EQ (filled_bytes, legacy_filled.payload);
    EXPECT_TRUE (legacy_filled.has_reply.value_or (!legacy_filled.payload.empty ()));

    auto legacy_empty_json =
      nlohmann::json::parse (codec.serialize ({true, {}, std::nullopt}).to_string ());
    ASSERT_FALSE (legacy_empty_json.contains ("hasReply"));
    const auto legacy_empty =
      codec.deserialize (fw::encoded_payload_t::from_string (legacy_empty_json.dump ()));
    EXPECT_FALSE (legacy_empty.has_reply.has_value ());
    EXPECT_TRUE (legacy_empty.payload.empty ());
    EXPECT_FALSE (legacy_empty.has_reply.value_or (!legacy_empty.payload.empty ()));
}

TEST (EmptyProtobufAdmissionCodec, RelocationRecoveryPreservesEmptyReplyAndLegacyPayload)
{
    namespace protocol = fw::runtime::protocol;
    namespace stateful = fw::runtime::stateful;

    auto evidence = std::make_shared<evidence_t> ();
    fw::zlink_builder_t builder = fw::test::runtime_failure_builder ();
    auto mesh = builder.add_route_mesh ("empty-recovery-mesh");
    mesh.set_routing_id (zlink::routing_id_t::from (std::string (second_rid)));
    mesh.add_entry_spot<lobby_t> ([evidence] (fw::entry_spot_context_t context) {
        return std::make_shared<lobby_t> (std::move (context), evidence);
    });
    mesh.add_actor_factory<member_t, member_factory_t> (
      member_type, std::make_shared<member_factory_t> (evidence),
      [] (auto &factory) { factory.recreate_on_relocation (); });

    auto found_runtime = fw::detail::spot_node_runtime_t::from (builder, "empty-recovery-mesh");
    ASSERT_TRUE (found_runtime.has_value ());
    auto runtime = *found_runtime;
    const auto entry_created = runtime.create_spot ("entry");
    ASSERT_EQ (fw::spot_create_state_t::created, entry_created.state);
    const auto state = runtime.weak_state ().lock ();
    ASSERT_NE (state, nullptr);
    // mesh.set_routing_id() is copied into snapshot.routing_id only on host start.
    state->lane
      .run (
        [&] { state->snapshot.routing_id = zlink::routing_id_t::from (std::string (second_rid)); })
      .get ();
    const auto entry_id = state->spot_ids_by_name.at ("entry");
    const auto source_rid = zlink::routing_id_t::from (std::string (first_rid)).to_bytes ();
    const auto target_rid = zlink::routing_id_t::from (std::string (second_rid)).to_bytes ();
    const auto deadline = std::chrono::steady_clock::now () + wait_budget;

    fw::serializer_registry_t serializers;
    const auto text_codec = serializers.get<text_t> ();
    const auto filled_bytes = text_codec.serialize (text (filled)).to_bytes ();

    struct recovery_case_t
    {
        const char *name;
        bool has_content_type;
        std::vector<std::uint8_t> reply_bytes;
        reply_t expected_reply;
    };
    const recovery_case_t cases[] = {
      {"filled", true, filled_bytes, reply_t::filled},
      {"none", false, {}, reply_t::none},
      {"empty", true, {}, reply_t::empty},
      {"legacy", false, filled_bytes, reply_t::filled},
    };

    for (std::size_t index = 0; index < std::size (cases); ++index) {
        const auto &item = cases[index];
        SCOPED_TRACE (item.name);
        const auto handoff_id = "00112233445566778899aabbccddee0" + std::to_string (index);
        const auto actor_id = "recovery-member-" + std::to_string (index);
        const auto key = std::string (member_type) + ":" + actor_id;
        const auto relocation = protocol::actor_join_relocation_id (handoff_id);
        const auto handoff = protocol::actor_join_handoff_id (relocation);
        const protocol::relocation_coordinator_fence_t coordinator{"owner-a", 17, source_rid, 13,
                                                                   "store-v1"};
        const auto source_actor = fw::detail::actor_ref_access_t::make (
          fw::node_rid_t::from_string (std::string (first_rid)), member_type, actor_id, 1, {});
        const auto reserved_bytes = protocol::actor_join_reserved_payload_bytes (
          0, protocol::actor_join_recreate_content_type);

        fw::detail::pending_actor_admission_t admission{
          .actor_key = key,
          .source_actor = source_actor,
          .source_spot_id = fw::spot_id_t ("source-spot"),
          .target_spot_id = entry_id,
          .canonical_application_join = true,
          .deadline = deadline,
          .completion_operation_id_high = 31,
          .completion_operation_id_low = 37 + index,
          .reservation_token = handoff_id,
          .reserved_payload_bytes = reserved_bytes,
          .target_spot_generation = 1,
          .target_spot_authority_owner_generation = 29,
          .source_actor_authority_owner_generation = 11,
          .source_node_generation = 13,
          .source_owner_lease_generation = 17,
        };
        ASSERT_TRUE (static_cast<bool> (
          state->actor_transfer_coordinator->try_add_admission (handoff, admission)));

        auto recovery =
          protocol::make_actor_join_recovery_record (relocation, relocation, {31, 37 + index}, true,
                                                     {"owner-a", 17, source_rid, 13}, coordinator);
        auto &metadata = *recovery.payload.mutable_metadata ();
        metadata.set_actor_id (actor_id);
        metadata.set_actor_type (member_type);
        metadata.set_source_spot_id ("source-spot");
        metadata.set_actor_generation (1);
        metadata.set_actor_authority_owner_generation (11);
        metadata.set_actor_node_generation (13);
        metadata.set_expected_owner_lease_generation (17);
        metadata.set_relocation_content_type (
          std::string (protocol::actor_join_recreate_content_type));
        metadata.set_request_content_type (text_codec.content_type ());
        metadata.set_reservation_token (handoff_id);
        metadata.set_reserved_payload_bytes (reserved_bytes);
        metadata.set_target_spot_id (std::string (entry_id));
        metadata.set_target_node_rid (target_rid.data (), target_rid.size ());
        metadata.set_target_node_generation (19);
        metadata.set_target_spot_generation (1);
        metadata.set_target_authority_owner_generation (11);
        metadata.set_target_spot_authority_owner_generation (29);
        if (item.has_content_type)
            recovery.payload.set_reply_content_type (
              protocol::framework_multipart_content_type_text ());
        if (!item.reply_bytes.empty ())
            recovery.payload.set_reply (item.reply_bytes.data (), item.reply_bytes.size ());

        auto saved = protocol::freeze_saved_record (
          protocol::encode_actor_join_recovery_saved_work (std::move (recovery)));
        ASSERT_TRUE (saved.join_attachment.has_value ());
        // Round-trip the protobuf attachment bytes so optional reply_content_type presence
        // is verified after wire deserialization.
        const auto encoded_attachment = saved.join_attachment->SerializeAsString ();
        ASSERT_TRUE (saved.join_attachment->ParseFromString (encoded_attachment));
        EXPECT_EQ (item.has_content_type, saved.join_attachment->has_reply_content_type ());

        stateful::turn_record_t turn;
        turn.frozen_record = std::move (saved);
        const stateful::object_ref_t source_ref{.kind = stateful::object_kind_t::actor,
                                                .key = actor_id,
                                                .object_generation = 1,
                                                .authority_owner_generation = 11,
                                                .mesh_name = "empty-recovery-mesh",
                                                .node_id = std::string (first_rid)};
        auto target_ref = source_ref;
        target_ref.node_id = std::string (second_rid);
        stateful::frozen_object_state_t frozen{.owner = source_ref,
                                               .stable_type = member_type,
                                               .application_state = {},
                                               .pending_application = {std::move (turn)},
                                               .timers = {}};
        protocol::relocation_prepare_t prepare;
        prepare.relocation = relocation;
        prepare.coordinator = coordinator;
        prepare.target = {target_rid, 19, {}, 0};
        prepare.object.kind = protocol::relocation_object_kind_t::actor;

        const auto installed =
          runtime.consume_actor_join_recovery_async (frozen, target_ref, prepare, deadline, {})
            .result ();
        ASSERT_TRUE (static_cast<bool> (installed)) << failure (installed);
        EXPECT_TRUE (installed.value ());

        const auto stored_reply =
          state->lane
            .run ([&] { return state->actor_join_relocation_recoveries.at (key).admission_reply; })
            .get ();
        if (item.expected_reply == reply_t::none) {
            EXPECT_FALSE (stored_reply.has_value ());
        } else {
            ASSERT_TRUE (stored_reply.has_value ());
            const auto decoded = text_codec.deserialize (
              fw::detail::encoded_payload_from_raw (zlink::message_t::from (*stored_reply)));
            EXPECT_EQ (expected (item.expected_reply), described (decoded.value ()));
            EXPECT_EQ (item.expected_reply == reply_t::empty, stored_reply->empty ());
        }
    }

    runtime.request_stop ();
    runtime.cancel_pending_dispatch ();
    runtime.cancel_pending_work ();
    runtime.release_native_handles ();
}

TEST_F (EmptyProtobufPayload, SpotCreationKeepsEmptyReplyApartFromNoReply)
{
    place_on_owner ();
    int sequence = 0;
    for (auto *services : {&owner_services, &caller_services}) {
        for (const bool accept : {true, false}) {
            for (const auto reply : {reply_t::filled, reply_t::none, reply_t::empty}) {
                SCOPED_TRACE ((services == &owner_services ? "same node, " : "other node, ")
                              + std::string (accept ? "accept, " : "reject, ") + expected (reply));
                evidence->answer (accept, reply);
                const auto created =
                  create_spot (*services, "created-room-" + std::to_string (++sequence));
                EXPECT_EQ (described (""), evidence->next ()) << "creation request";
                EXPECT_EQ (accept ? fw::spot_create_state_t::created
                                  : fw::spot_create_state_t::rejected,
                           created.state);
                EXPECT_EQ (expected (reply), described (created.reply));
            }
        }
    }
}
} // namespace
} // namespace zlink::framework::test::actor_maintenance_join::empty_protobuf_payload
