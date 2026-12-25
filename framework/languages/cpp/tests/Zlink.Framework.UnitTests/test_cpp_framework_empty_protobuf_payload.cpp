/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include <google/protobuf/descriptor.h>
#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>
#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>
#include <condition_variable>
#include <deque>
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
namespace zlink::framework::test::actor_maintenance_join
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
    bool accept = true;
    reply_t reply = reply_t::none;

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
        _context.handlers ().add_actor_request<&lobby_t::push> ();
    }
    // Joins the named Spot with a request that is empty as well.
    void join (member_t &actor, fw::message_context_t &, const move_t &request)
    {
        actor.context ().join_spot (fw::spot_id_t (request.target), text ("")).defer ();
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

    fw::actor_create_result_t create_actor (fw::service_provider_t &services, const std::string &id)
    {
        return services.get_required<fw::actor_manager_t> ()
          .get_or_create (fw::actor_id_t (id), member_type)
          .in_mesh (mesh_name)
          .creation_request (text (""))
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
    void expect_join_replies (fw::service_provider_t &member_host, std::string_view member_rid)
    {
        int sequence = 0;
        for (const bool accept : {true, false}) {
            for (const auto reply : {reply_t::filled, reply_t::none, reply_t::empty}) {
                SCOPED_TRACE ((accept ? "accept, " : "reject, ") + expected (reply));
                const auto id = "joining-member-" + std::to_string (++sequence);
                const auto created = create_actor (member_host, id);
                const auto *member = std::get_if<fw::actor_create_created_t> (&created);
                ASSERT_NE (member, nullptr);
                ASSERT_EQ (member->actor.node_rid ().value (), member_rid);
                evidence->answer (accept, reply);
                const auto sent = member_host.get_required<fw::actor_client_t> ()
                                    .send (fw::actor_id_t (id), move_t{"join-room"})
                                    .async ()
                                    .result ();
                ASSERT_EQ (no_error, failure (sent));
                EXPECT_EQ (described (""), evidence->next ()) << "Join request";
                EXPECT_EQ ((accept ? "accepted, " : "rejected, ") + expected (reply),
                           evidence->next ());
            }
        }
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
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin = 1ms;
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
}

TEST_F (EmptyProtobufPayload, OtherNodeJoinKeepsEmptyReplyApartFromNoReply)
{
    place_on_owner ();
    create_join_room ();
    // The Spot exists on `owner`; every Actor goes to `caller`.
    ASSERT_TRUE (set_published_placement_weight (caller_services, 100, &caller_services));
    ASSERT_TRUE (set_published_placement_weight (owner_services, 0, &caller_services));
    expect_join_replies (caller_services, first_rid);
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
} // namespace zlink::framework::test::actor_maintenance_join
