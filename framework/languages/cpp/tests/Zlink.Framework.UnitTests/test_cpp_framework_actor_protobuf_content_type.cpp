/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "runtime/actors/actor_client.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/spots/spot_route_internal_dispatcher.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <google/protobuf/descriptor.h>
#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>
#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

/*
 * A payload announces the codec that encoded it, whichever call carries it. The receiver selects
 * its codec by that content type, so a Protobuf body announced as JSON is not delivered.
 */
namespace zlink::framework::test::actor_maintenance_join::protobuf_content_type
{
namespace
{
// Each Actor packet has one kind: a text is a request, a note is a send, a push asks for a push.
using text_t = google::protobuf::StringValue;
using note_t = google::protobuf::BytesValue;
using push_t = google::protobuf::BoolValue;

constexpr auto filled = "filled";
constexpr auto no_error = "no error";
constexpr auto json_content = "application/json";
constexpr auto protobuf_content = "application/x-protobuf";
constexpr auto member_type = "typed-member";
constexpr auto spot_type = "typed-room";
constexpr auto room_id = "typed-room";
constexpr auto stream_node = "typed-stream";
// The packet name of every Join request, whatever message it carries.
constexpr auto join_request_name = "ZLinkFrameworkActorJoinRequest";
// Asks a member to join with the message that the Session received last.
constexpr auto received_request = "received";
// Asks a member to join with a message_t that holds nothing.
constexpr auto no_request = "nothing";
// Asks a member to join with the message kept from on_create_actor / on_create.
constexpr auto actor_create_request = "actor-create-request";
constexpr auto spot_create_request = "spot-create-request";
// A payload that is not delivered costs this wait once per test.
constexpr auto receive_budget = 3s;

template <typename TMessage> TMessage wrapped (const std::string &value)
{
    TMessage message;
    message.set_value (value);
    return message;
}

std::string described (const std::string &value)
{
    return "value:" + value;
}

// A Join request as `record_arriving_joins` records it.
std::string arriving_protobuf (const std::string &value)
{
    return std::string (join_request_name) + ", " + protobuf_content + ", " + described (value);
}
std::string arriving_json ()
{
    return std::string (join_request_name) + ", " + json_content;
}

struct evidence_t
{
    std::mutex mutex;
    std::condition_variable changed;
    std::deque<std::string> received;
    // The Session relays a message it made itself instead of the one it received.
    std::atomic<bool> relay_made = false;
    // The room accepts a Join with an empty text instead of a filled one.
    std::atomic<bool> empty_reply = false;
    fw::message_t session_message;
    fw::message_t join_request;
    fw::message_t create_request;
    fw::message_t spot_create_request;

    void keep (fw::message_t &slot, const fw::message_t &message)
    {
        std::lock_guard lock (mutex);
        slot = message;
    }

    fw::message_t kept (const fw::message_t &slot)
    {
        std::lock_guard lock (mutex);
        return slot;
    }

    void record (std::string value)
    {
        {
            std::lock_guard lock (mutex);
            received.push_back (std::move (value));
        }
        changed.notify_all ();
    }

    std::string next ()
    {
        std::unique_lock lock (mutex);
        if (!changed.wait_for (lock, receive_budget, [&] { return !received.empty (); }))
            return "nothing received";
        auto value = std::move (received.front ());
        received.pop_front ();
        return value;
    }
};

struct evidence_service_t
{
    std::shared_ptr<evidence_t> evidence;
};

struct lobby_counts_t
{
    std::atomic<int> factory_created = 0;
    std::atomic<int> created = 0;
    std::atomic<int> joined = 0;
};

// Keeps the content type of every stored creation request.
class request_store_t final : public fw::location_store_t
{
  public:
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        return _inner.read (std::move (key));
    }
    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return _inner.scan (std::move (request));
    }
    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        for (const auto &mutation : request.mutations) {
            const auto *put = std::get_if<fw::store_put_t> (&mutation);
            if (!put || put->key.value.find ("creation-request") == std::string::npos)
                continue;
            const auto payload = fw::runtime::protocol::decode_application_payload (
              {reinterpret_cast<const std::uint8_t *> (put->bytes.data ()), put->bytes.size ()});
            std::lock_guard lock (_mutex);
            _content_type = std::string (payload.content_type ());
        }
        return _inner.write (std::move (request));
    }
    std::string take_content_type ()
    {
        std::lock_guard lock (_mutex);
        return std::exchange (_content_type, "no creation request");
    }

  private:
    fw::runtime::in_memory_location_store_t _inner;
    std::mutex _mutex;
    std::string _content_type = "no creation request";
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
        const auto *joined = std::get_if<fw::actor_join_accepted_t> (&completion);
        if (!joined)
            _evidence->record ("not joined");
        else
            _evidence->record ("joined, "
                               + (joined->reply
                                    ? described (joined->reply->decode<text_t> ().value ())
                                    : std::string ("no reply")));
        co_return;
    }

  private:
    fw::actor_context_t _context;
    std::shared_ptr<evidence_t> _evidence;
};

class member_factory_t final : public fw::actor_factory_t<member_t>
{
  public:
    member_factory_t (std::shared_ptr<evidence_t> evidence,
                      std::shared_ptr<lobby_counts_t> counts) :
        _evidence (std::move (evidence)), _counts (std::move (counts))
    {
    }
    fw::task_t<std::shared_ptr<member_t>> create (fw::actor_context_t context,
                                                  std::stop_token) override
    {
        if (_counts)
            _counts->factory_created.fetch_add (1, std::memory_order_acq_rel);
        co_return std::make_shared<member_t> (std::move (context), _evidence);
    }

  private:
    std::shared_ptr<evidence_t> _evidence;
    std::shared_ptr<lobby_counts_t> _counts;
};

class lobby_t final : public fw::entry_spot_t<member_t>
{
  public:
    lobby_t (fw::entry_spot_context_t context,
             std::shared_ptr<evidence_t> evidence,
             std::shared_ptr<lobby_counts_t> counts) :
        _context (std::move (context)),
        _evidence (std::move (evidence)),
        _counts (std::move (counts))
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_request<&lobby_t::echo> ();
        _context.handlers ().add_actor_send<&lobby_t::receive> ();
        _context.handlers ().add_actor_request<&lobby_t::push> ();
        _context.handlers ().add_actor_send<&lobby_t::receive_json> ();
        _context.handlers ().add_actor_send<&lobby_t::join> ();
    }
    text_t echo (member_t &, fw::message_context_t &, const text_t &request)
    {
        _evidence->record (described (request.value ()));
        return request;
    }
    void receive (member_t &, fw::message_context_t &, const note_t &message)
    {
        _evidence->record (described (message.value ()));
    }
    void receive_json (member_t &, fw::message_context_t &, const record_t &message)
    {
        _evidence->record ("json:" + std::to_string (message.value));
    }
    // Pushes a filled or an empty text to the bound Session.
    fw::task_t<push_t> push (member_t &actor, fw::message_context_t &, const push_t &request)
    {
        const auto message = wrapped<text_t> (request.value () ? filled : "");
        co_await actor.context ().bound_session ().send (fw::message_t::from (message)).async ();
        co_return request;
    }
    // Joins the room with a Protobuf request that holds the target, with the JSON move itself, or
    // with a message as it was received.
    void join (member_t &actor, fw::message_context_t &, const move_t &request)
    {
        auto message = fw::message_t::from (wrapped<text_t> (request.target));
        if (request.target == received_request)
            message = _evidence->kept (_evidence->session_message);
        else if (request.target == actor_create_request)
            message = _evidence->kept (_evidence->create_request);
        else if (request.target == spot_create_request)
            message = _evidence->kept (_evidence->spot_create_request);
        else if (request.target == json_content)
            message = fw::message_t::from (request);
        else if (request.target == no_request)
            message = fw::message_t{};
        actor.context ().join_spot (fw::spot_id_t (room_id), message).defer ();
    }
    fw::task_t<fw::actor_create_response_t> on_create_actor (member_t &,
                                                             const fw::message_t &request) override
    {
        if (_counts)
            _counts->created.fetch_add (1);
        _evidence->keep (_evidence->create_request, request);
        co_return fw::actor_create_response_t::accept ();
    }
    fw::task_t<void> on_actor_joined (member_t &) override
    {
        if (_counts)
            _counts->joined.fetch_add (1);
        co_return;
    }
    fw::task_t<void> on_leave_actor (member_t &) override { co_return; }

  private:
    fw::entry_spot_context_t _context;
    std::shared_ptr<evidence_t> _evidence;
    std::shared_ptr<lobby_counts_t> _counts;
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
    void configure () override { _context.handlers ().add_actor_send<&room_t::join_entry> (); }
    // Joins an Entry Spot with a Protobuf request that holds the target, with the JSON move itself,
    // with a message as it was received, or without a request.
    void join_entry (member_t &actor, fw::message_context_t &, const move_t &request)
    {
        if (request.target == received_request)
            actor.context ()
              .join_entry_spot (_evidence->kept (_evidence->session_message))
              .defer ();
        else if (request.target == json_content)
            actor.context ().join_entry_spot (request).defer ();
        else if (request.target == no_request)
            actor.context ().join_entry_spot ().defer ();
        else
            actor.context ().join_entry_spot (wrapped<text_t> (request.target)).defer ();
    }
    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &request) override
    {
        _evidence->keep (_evidence->spot_create_request, request);
        co_return fw::spot_create_response_t::accept ();
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &request) override
    {
        _evidence->keep (_evidence->join_request, request);
        co_return fw::spot_actor_join_result_t::accept (
          wrapped<text_t> (_evidence->empty_reply ? "" : filled));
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
    // Relays every packet to the bound Actor. A text and a note go through the overloads that take
    // the packet name.
    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &dispatch,
                                const fw::message_t &payload) override
    {
        const auto name = std::string (dispatch.packet_name);
        _evidence->keep (_evidence->session_message, payload);
        if (stream.actors ().bound ().empty ()) {
            const auto created =
              co_await _actors.get_or_create (fw::actor_id_t ("session-member"), member_type)
                .in_mesh (mesh_name)
                .async ();
            const auto *created_actor = std::get_if<fw::actor_create_created_t> (&created);
            const auto *existing_actor = std::get_if<fw::actor_create_existing_t> (&created);
            if (!created_actor && !existing_actor) {
                throw fw::framework_exception_t (fw::framework_error_kind_t::invalid_operation,
                                                 "session-member creation was rejected");
            }
            const auto actor_ref = created_actor ? created_actor->actor : existing_actor->actor;
            co_await stream.actors ().bind_or_get (actor_ref).async ();
        }
        auto actor = stream.actors ().bound ().front ();
        if (name == note_t::descriptor ()->name ()) {
            co_await actor.relay (name, outgoing<note_t> (payload));
        } else if (name == text_t::descriptor ()->name ()) {
            const auto reply =
              co_await actor.relay_request (name, outgoing<text_t> (payload)).async ();
            co_await stream.reply_packet (reply).async ();
        } else {
            const auto reply = co_await actor.relay_request (payload).async ();
            co_await stream.reply_packet (reply).async ();
        }
    }

  private:
    template <typename TMessage> fw::message_t outgoing (const fw::message_t &payload) const
    {
        return _evidence->relay_made ? fw::message_t::from (payload.decode<TMessage> ()) : payload;
    }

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

// Two hosts on one mesh. The room and the STREAM listener live on `owner`.
class ActorProtobufContentType : public testing::Test
{
  protected:
    void SetUp () override
    {
        auto &options = configure (owner, second_rid, owner_lobby);
        options.add_stream_node (stream_node)
          .bind ("tcp://127.0.0.1:0")
          .register_session<session_t> ();
        owner.start ();
        ASSERT_TRUE (ready (owner));
        owner_services = owner.app.advanced ().services ().build_provider ();
        auto &caller_options = configure (caller, first_rid, caller_lobby);
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          caller_options.configure_dispatch (),
          [rejections = caller_rejections,
           count = caller_rejection_count] (const fw::message_dispatch_error_event_t &event) {
              if (event.surface != fw::dispatch_error_surface_t::spot_actor
                  || event.message_kind != fw::dispatch_message_kind_t::actor_send
                  || event.action != fw::dispatch_error_action_t::drop
                  || event.reason != fw::dispatch_error_reason_t::stale_target)
                  return;
              count->fetch_add (1, std::memory_order_acq_rel);
              rejections->record (event.actor_id.value_or ("") + ", "
                                  + event.packet_name.value_or (""));
          });
        caller.start ();
        ASSERT_TRUE (ready (caller));
        caller_services = caller.app.advanced ().services ().build_provider ();
        ASSERT_TRUE (
          peer_ready (caller_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
        ASSERT_TRUE (
          peer_ready (owner_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
        // New objects go to `owner` until a test says otherwise.
        ASSERT_TRUE (set_published_placement_weight (caller_services, 0, &owner_services));
        ASSERT_TRUE (set_published_placement_weight (caller_services, 0, &caller_services));
    }

    template <typename TRequest>
    std::optional<fw::actor_ref_t>
    create_actor (fw::service_provider_t &services, const std::string &id, const TRequest &request)
    {
        const auto created = services.get_required<fw::actor_manager_t> ()
                               .get_or_create (fw::actor_id_t (id), member_type)
                               .in_mesh (mesh_name)
                               .creation_request (request)
                               .timeout (wait_budget)
                               .submit ();
        const auto *value = std::get_if<fw::actor_create_created_t> (&created);
        return value ? std::make_optional (value->actor) : std::nullopt;
    }

    template <typename TRequest> bool create_room (const std::string &id, const TRequest &request)
    {
        return owner_services.get_required<fw::spot_manager_t> ()
                 .get_or_create (fw::spot_id_t (id), spot_type)
                 .in_mesh (mesh_name)
                 .creation_request (request)
                 .timeout (wait_budget)
                 .submit ()
                 .state
               == fw::spot_create_state_t::created;
    }

    template <typename TMessage>
    std::string send (fw::service_provider_t &services, const std::string &id, TMessage message)
    {
        return failure (services.get_required<fw::actor_client_t> ()
                          .send (fw::actor_id_t (id), std::move (message))
                          .async ()
                          .result ());
    }

    zlink::stream_connector::connector_options_t connector_options ()
    {
        zlink::stream_connector::connector_options_t options;
        options.endpoint = owner_services.get_required<fw::framework_runtime_t> ()
                             .listener_status (fw::listener_kind_t::stream, stream_node)
                             .endpoint;
        options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
        options.reconnect.enabled = false;
        options.typed_codec = std::make_shared<protobuf_codec_t> ();
        return options;
    }

    void expect_named_relay_send (bool made)
    {
        evidence->relay_made = made;
        auto connector =
          zlink::stream_connector::connector_factory_t::create (connector_options ());
        ASSERT_TRUE (connector.connect ());
        for (const std::string value : {filled, ""}) {
            connector.send (wrapped<note_t> (value)).submit ();
            ASSERT_EQ (described (value), evidence->next ());
        }
        EXPECT_TRUE (connector.close ());
    }

    // Leaves the note in `session_message`. The Session relays it to its own Actor as well.
    void receive_in_session (const std::string &value)
    {
        auto connector =
          zlink::stream_connector::connector_factory_t::create (connector_options ());
        ASSERT_TRUE (connector.connect ());
        connector.send (wrapped<note_t> (value)).submit ();
        ASSERT_EQ (described (value), evidence->next ()) << "the relayed note";
        EXPECT_TRUE (connector.close ());
    }

    void expect_named_relay_request (bool made)
    {
        evidence->relay_made = made;
        auto connector =
          zlink::stream_connector::connector_factory_t::create (connector_options ());
        ASSERT_TRUE (connector.connect ());
        for (const std::string value : {filled, ""}) {
            const auto reply = connector.request (wrapped<text_t> (value))
                                 .timeout (receive_budget)
                                 .submit<text_t> ();
            ASSERT_EQ (no_error, failure (reply));
            EXPECT_EQ (described (value), evidence->next ());
            EXPECT_EQ (described (value), described (reply.value ().value ()));
        }
        EXPECT_TRUE (connector.close ());
    }

    // The room lives on `caller`; every Actor lives on `owner`, where the Session is.
    void place_room_and_members_apart ()
    {
        ASSERT_TRUE (place_on (caller_services, owner_services));
        ASSERT_TRUE (create_room (room_id, wrapped<text_t> ("")));
        ASSERT_TRUE (place_on (owner_services, caller_services));
    }

    // Sends what either host places from now on to `target`.
    bool place_on (fw::service_provider_t &target, fw::service_provider_t &other)
    {
        return set_published_placement_weight (target, 100, &owner_services)
               && set_published_placement_weight (target, 100, &caller_services)
               && set_published_placement_weight (other, 0, &owner_services)
               && set_published_placement_weight (other, 0, &caller_services);
    }

    // Records the request of every actorJoin command that arrives at `caller`, "<packet name>,
    // <content type>" and the value of a Protobuf request, and lets the Join go on.
    void record_arriving_joins ()
    {
        const auto registration =
          fw::detail::mesh_node_runtime_t::registrations (caller.app.advanced ().zlink ()).front ();
        const auto node = fw::detail::spot_node_runtime_t (registration->spot_state).native_node ();
        ASSERT_TRUE (node);
        fw::runtime::host::public_host_runtime_test_access_t::observe_actor_join_requests (
          *node, [arriving = arriving_joins] (const auto &payload) {
              if (!payload) {
                  arriving->record ("no request");
                  return;
              }
              auto description = std::string (payload->packet_name ()) + ", "
                                 + std::string (payload->content_type ());
              const auto &bytes = payload->payload_bytes ();
              text_t text;
              if (payload->content_type () == protobuf_content
                  && text.ParseFromArray (bytes.data (), static_cast<int> (bytes.size ())))
                  description += ", " + described (text.value ());
              arriving->record (std::move (description));
          });
    }

    // Moves a new member from the room on `owner` to the Entry Spot on `caller`.
    void expect_entry_join (const std::string &target, const std::string &arriving)
    {
        ASSERT_EQ ("joined, value:filled", join_room (filled));
        expect_entry_join_from_room ("joining-member-" + std::to_string (_joins), target, arriving);
    }

    void expect_entry_join_from_room (const std::string &id,
                                      const std::string &target,
                                      const std::string &arriving)
    {
        SCOPED_TRACE (arriving);
        ASSERT_TRUE (place_on (caller_services, owner_services));
        ASSERT_EQ (no_error, send (owner_services, id, move_t{target}));
        EXPECT_EQ ("joined, no reply", evidence->next ());
        EXPECT_EQ (arriving, arriving_joins->next ());
        ASSERT_TRUE (place_on (owner_services, caller_services));
    }

    // Returns what the member learned about its Join.
    std::string join_room (const std::string &target)
    {
        const auto id = "joining-member-" + std::to_string (++_joins);
        const auto actor = create_actor (owner_services, id, wrapped<text_t> (filled));
        if (!actor || actor->node_rid ().value () != second_rid)
            return "the member is not on its own node";
        const auto sent = send (owner_services, id, move_t{target});
        return sent == no_error ? evidence->next () : sent;
    }

    std::optional<fw::result_t<zlink::message_t>>
    dispatch_spot_route_hop0 (const std::string &id,
                              std::uint64_t generation,
                              std::string_view packet_name,
                              const std::string &serialized_body,
                              const zlink::routing_id_t &source_node_rid,
                              bool send_kind)
    {
        const auto registration =
          fw::detail::mesh_node_runtime_t::registrations (caller.app.advanced ().zlink ()).front ();
        auto &serializers = caller_services.get_required<fw::serializer_registry_t> ();
        auto &gateway = caller_services.get_required<fw::detail::actor_gateway_runtime_t> ();
        fw::detail::spot_route_internal_dispatcher_t dispatcher (
          fw::detail::spot_node_runtime_t (registration->spot_state), gateway, fw::route_client_t{},
          serializers);
        fw::detail::spot_actor_packet_route_request_t request{
          .actor_node_rid = first_rid,
          .actor_type = std::string (member_type),
          .actor_id = id,
          .actor_generation = generation,
          .packet_name_value = std::string (packet_name),
          .content_type = protobuf_content,
          .message_follow_hop_count = 0,
          .payload = std::vector<std::uint8_t> (serialized_body.begin (), serialized_body.end ())};
        if (send_kind)
            request.metadata.emplace ("__zlink.actorRelayKind", "send");
        fw::runtime::messaging::envelope_header_t header;
        header.kind = fw::runtime::messaging::message_kind_t::request;
        header.channel_name = "spot";
        header.message_name = fw::detail::spot_actor_packet_route_request_t::packet_name;
        auto parts =
          fw::runtime::messaging::envelope_codec_t{}.encode_parts (header, request, serializers);
        auto completion = std::make_shared<fw::task_completion_source_t<zlink::message_t>> ();
        auto task = completion->task ();
        if (!dispatcher.dispatch_request_async (
              fw::detail::route_received_packet_t{source_node_rid, 1, std::move (parts)}, header,
              caller_services, [completion] (fw::result_t<zlink::message_t> value) mutable {
                  completion->complete (std::move (value));
              })) {
            return std::nullopt;
        }
        return task.result_for (wait_budget);
    }

    std::shared_ptr<evidence_t> evidence = std::make_shared<evidence_t> ();
    std::shared_ptr<evidence_t> arriving_joins = std::make_shared<evidence_t> ();
    std::shared_ptr<evidence_t> caller_rejections = std::make_shared<evidence_t> ();
    std::shared_ptr<std::atomic<int>> caller_rejection_count =
      std::make_shared<std::atomic<int>> (0);
    std::shared_ptr<lobby_counts_t> owner_lobby = std::make_shared<lobby_counts_t> ();
    std::shared_ptr<lobby_counts_t> caller_lobby = std::make_shared<lobby_counts_t> ();
    std::shared_ptr<request_store_t> locations = std::make_shared<request_store_t> ();
    std::shared_ptr<fw::relocation_store_t> relocations =
      std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t owner, caller;
    fw::service_provider_t owner_services, caller_services;

  private:
    int _joins = 0;

    fw::zlink_framework_options_t &
    configure (host_t &host, const std::string &rid, std::shared_ptr<lobby_counts_t> lobby_counts)
    {
        host.app.advanced ().services ().add_singleton<evidence_service_t> (
          std::make_unique<evidence_service_t> (evidence_service_t{evidence}));
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (rid))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<lobby_t> (
            [evidence = evidence, lobby_counts] (fw::entry_spot_context_t context) {
                return std::make_shared<lobby_t> (std::move (context), evidence, lobby_counts);
            })
          .add_spot_factory<room_t> (
            spot_type,
            [evidence = evidence] (fw::spot_context_t context) {
                return std::make_shared<room_t> (std::move (context), evidence);
            },
            [] (auto &factory) { factory.disable_relocation (); })
          .add_actor_factory<member_t, member_factory_t> (
            member_type, std::make_shared<member_factory_t> (evidence, lobby_counts),
            [] (auto &factory) { factory.recreate_on_relocation (); });
        return options;
    }
};

TEST_F (ActorProtobufContentType, ActorReceivesSentMessages)
{
    ASSERT_TRUE (create_actor (owner_services, "member", wrapped<text_t> ("")));
    for (auto *services : {&owner_services, &caller_services}) {
        SCOPED_TRACE (services == &owner_services ? "same node" : "other node");
        for (const std::string value : {filled, ""}) {
            ASSERT_EQ (no_error, send (*services, "member", wrapped<note_t> (value)));
            ASSERT_EQ (described (value), evidence->next ());
        }
        ASSERT_EQ (no_error, send (*services, "member", record_t{7}));
        ASSERT_EQ ("json:7", evidence->next ());
    }
}

TEST_F (ActorProtobufContentType, ActorAnswersRequests)
{
    ASSERT_TRUE (create_actor (owner_services, "member", wrapped<text_t> ("")));
    for (auto *services : {&owner_services, &caller_services}) {
        SCOPED_TRACE (services == &owner_services ? "same node" : "other node");
        for (const std::string value : {filled, ""}) {
            const auto reply = services->get_required<fw::actor_client_t> ()
                                 .request (fw::actor_id_t ("member"), wrapped<text_t> (value))
                                 .timeout (wait_budget)
                                 .async<text_t> ()
                                 .result ();
            ASSERT_EQ (no_error, failure (reply));
            EXPECT_EQ (described (value), evidence->next ());
            EXPECT_EQ (described (value), described (reply.value ().value ()));
        }
    }
}

TEST_F (ActorProtobufContentType, ActorReferenceReceivesSentMessages)
{
    const auto actor = create_actor (owner_services, "member", wrapped<text_t> (""));
    ASSERT_TRUE (actor);
    for (const std::string value : {filled, ""}) {
        const auto sent =
          fw::runtime::send_to_actor_ref (caller_services.get_required<fw::actor_client_t> (),
                                          *actor, std::string (note_t::descriptor ()->name ()),
                                          fw::message_t::from (wrapped<note_t> (value)))
            .result ();
        ASSERT_EQ (no_error, failure (sent));
        ASSERT_EQ (described (value), evidence->next ());
    }
}

TEST_F (ActorProtobufContentType, ClientReceivesPushedMessages)
{
    auto connector = zlink::stream_connector::connector_factory_t::create (connector_options ());
    evidence_t pushed;
    const auto texts = connector.on<zlink::stream_connector::packet_t> (
      std::string (text_t::descriptor ()->name ()), [&] (const auto &message) {
          const auto &packet = message.payload;
          text_t text;
          const bool parsed =
            text.ParseFromArray (packet.payload.data (), static_cast<int> (packet.payload.size ()));
          const bool announced = packet.codec == zlink::stream_connector::codec_t::protobuf;
          pushed.record ((announced ? "protobuf, " : "another codec, ")
                         + (parsed ? described (text.value ()) : std::string ("unreadable")));
      });
    ASSERT_TRUE (connector.connect ());
    for (const bool full : {true, false}) {
        push_t request;
        request.set_value (full);
        const auto reply = connector.request (request).timeout (wait_budget).submit<push_t> ();
        ASSERT_EQ (no_error, failure (reply));
        ASSERT_EQ ("protobuf, " + described (full ? filled : ""), pushed.next ());
    }
    EXPECT_TRUE (connector.close ());
}

TEST_F (ActorProtobufContentType, NamedRelaySendsAMadeMessage)
{
    expect_named_relay_send (true);
}

TEST_F (ActorProtobufContentType, NamedRelaySendsTheReceivedMessage)
{
    expect_named_relay_send (false);
}

TEST_F (ActorProtobufContentType, NamedRelayRequestsWithAMadeMessage)
{
    expect_named_relay_request (true);
}

TEST_F (ActorProtobufContentType, NamedRelayRequestsWithTheReceivedMessage)
{
    expect_named_relay_request (false);
}

// A C++ target preserves the content type of a creation request through on_create_actor and
// on_create, so relaying that message through join_spot keeps its codec on the wire.
TEST_F (ActorProtobufContentType, CreationRequestsNameTheirCodec)
{
    int sequence = 0;
    for (const std::string value : {filled, ""}) {
        const auto id = std::to_string (++sequence);
        (void) locations->take_content_type ();
        ASSERT_TRUE (create_actor (owner_services, "member-" + id, wrapped<text_t> (value)));
        EXPECT_EQ (protobuf_content, locations->take_content_type ())
          << "Actor, " << described (value);
        ASSERT_TRUE (create_room ("room-" + id, wrapped<text_t> (value)));
        EXPECT_EQ (protobuf_content, locations->take_content_type ())
          << "Spot, " << described (value);
    }
    ASSERT_TRUE (create_actor (owner_services, "json-member", record_t{1}));
    EXPECT_EQ (json_content, locations->take_content_type ()) << "Actor, JSON";
    ASSERT_TRUE (create_room ("json-room", record_t{1}));
    EXPECT_EQ (json_content, locations->take_content_type ()) << "Spot, JSON";
}

TEST_F (ActorProtobufContentType, LocalActorCreationKeepsContentType)
{
    ASSERT_NO_FATAL_FAILURE (place_room_and_members_apart ());
    ASSERT_NO_FATAL_FAILURE (record_arriving_joins ());
    evidence->keep (evidence->create_request, fw::message_t{});
    ASSERT_TRUE (create_actor (owner_services, "local-typed-member", wrapped<text_t> (filled)));
    const auto created_request = evidence->kept (evidence->create_request);
    ASSERT_FALSE (created_request.empty ());
    EXPECT_EQ (described (filled), described (created_request.decode<text_t> ().value ()));
    ASSERT_EQ (no_error, send (owner_services, "local-typed-member", move_t{actor_create_request}));
    ASSERT_EQ ("joined, value:filled", evidence->next ());
    EXPECT_EQ (arriving_protobuf (filled), arriving_joins->next ());
    EXPECT_EQ (described (filled),
               described (evidence->kept (evidence->join_request).decode<text_t> ().value ()));
}

TEST_F (ActorProtobufContentType, RemoteActorCreationKeepsContentType)
{
    ASSERT_NO_FATAL_FAILURE (place_room_and_members_apart ());
    ASSERT_NO_FATAL_FAILURE (record_arriving_joins ());
    evidence->keep (evidence->create_request, fw::message_t{});
    ASSERT_TRUE (create_actor (caller_services, "remote-typed-member", wrapped<text_t> (filled)));
    const auto created_request = evidence->kept (evidence->create_request);
    ASSERT_FALSE (created_request.empty ());
    EXPECT_EQ (described (filled), described (created_request.decode<text_t> ().value ()));
    ASSERT_EQ (no_error,
               send (owner_services, "remote-typed-member", move_t{actor_create_request}));
    ASSERT_EQ ("joined, value:filled", evidence->next ());
    EXPECT_EQ (arriving_protobuf (filled), arriving_joins->next ());
    EXPECT_EQ (described (filled),
               described (evidence->kept (evidence->join_request).decode<text_t> ().value ()));
}

TEST_F (ActorProtobufContentType, UserSpotCreationKeepsContentType)
{
    ASSERT_NO_FATAL_FAILURE (place_room_and_members_apart ());
    ASSERT_NO_FATAL_FAILURE (record_arriving_joins ());
    ASSERT_TRUE (create_actor (owner_services, "spot-create-relay", wrapped<text_t> ("")));
    evidence->keep (evidence->spot_create_request, fw::message_t{});
    ASSERT_TRUE (create_room ("typed-create-room", wrapped<text_t> (filled)));
    const auto spot_request = evidence->kept (evidence->spot_create_request);
    ASSERT_FALSE (spot_request.empty ());
    EXPECT_EQ (described (filled), described (spot_request.decode<text_t> ().value ()));
    ASSERT_EQ (no_error, send (owner_services, "spot-create-relay", move_t{spot_create_request}));
    ASSERT_EQ ("joined, value:filled", evidence->next ());
    EXPECT_EQ (arriving_protobuf (filled), arriving_joins->next ());
    EXPECT_EQ (described (filled),
               described (evidence->kept (evidence->join_request).decode<text_t> ().value ()));
}

TEST (CreationIntentCodec, DecodeKeepsCustomAndDefaultContentType)
{
    namespace detail = fw::runtime::mesh_node_host_service_detail;
    const std::string custom_type = "application/x-custom-creation";
    const std::vector<std::uint8_t> body{0x01, 0x02, 0x03};
    const auto encoded_custom = detail::encode_creation_intent (custom_type, body);
    const auto decoded_custom = detail::decode_creation_intent (encoded_custom);
    ASSERT_TRUE (decoded_custom.has_value ());
    EXPECT_EQ (custom_type, decoded_custom->content_type);
    ASSERT_EQ (body.size (), decoded_custom->body.size ());
    EXPECT_EQ (std::byte{0x01}, decoded_custom->body[0]);
    EXPECT_EQ (std::byte{0x02}, decoded_custom->body[1]);
    EXPECT_EQ (std::byte{0x03}, decoded_custom->body[2]);

    const auto encoded_default = detail::encode_creation_intent ("", body);
    const auto decoded_default = detail::decode_creation_intent (encoded_default);
    ASSERT_TRUE (decoded_default.has_value ());
    EXPECT_EQ (json_content, decoded_default->content_type);
    ASSERT_EQ (body.size (), decoded_default->body.size ());

    const auto encoded_empty_proto = detail::encode_creation_intent (protobuf_content, {});
    const auto decoded_empty_proto = detail::decode_creation_intent (encoded_empty_proto);
    ASSERT_TRUE (decoded_empty_proto.has_value ());
    EXPECT_EQ (protobuf_content, decoded_empty_proto->content_type);
    EXPECT_TRUE (decoded_empty_proto->body.empty ());
}

// A Join whose content type nobody knows is a request that only C++ hosts understand, and no
// actorJoin command arrives for it.
TEST_F (ActorProtobufContentType, JoinRequestNamesItsCodec)
{
    ASSERT_NO_FATAL_FAILURE (place_room_and_members_apart ());
    ASSERT_NO_FATAL_FAILURE (record_arriving_joins ());
    for (const std::string value : {filled, ""}) {
        SCOPED_TRACE (described (value));
        ASSERT_EQ ("joined, value:filled", join_room (value));
        EXPECT_EQ (arriving_protobuf (value), arriving_joins->next ());
    }
    ASSERT_EQ ("joined, value:filled", join_room (json_content));
    EXPECT_EQ (arriving_json (), arriving_joins->next ());
}

TEST_F (ActorProtobufContentType, JoinWithAReceivedRequestNamesItsCodec)
{
    ASSERT_NO_FATAL_FAILURE (place_room_and_members_apart ());
    ASSERT_NO_FATAL_FAILURE (record_arriving_joins ());
    for (const std::string value : {filled, ""}) {
        SCOPED_TRACE (described (value));
        ASSERT_NO_FATAL_FAILURE (receive_in_session (value));
        ASSERT_EQ ("joined, value:filled", join_room (received_request));
        EXPECT_EQ (described (value),
                   described (evidence->kept (evidence->join_request).decode<note_t> ().value ()));
        EXPECT_EQ (arriving_protobuf (value), arriving_joins->next ());
    }
}

TEST_F (ActorProtobufContentType, JoinWithoutARequestStaysAbsent)
{
    ASSERT_NO_FATAL_FAILURE (place_room_and_members_apart ());
    ASSERT_NO_FATAL_FAILURE (record_arriving_joins ());
    ASSERT_EQ ("joined, value:filled", join_room (no_request));
    EXPECT_TRUE (evidence->kept (evidence->join_request).empty ());
    EXPECT_EQ ("no request", arriving_joins->next ());
}

// An Entry Spot has no callback that sees the request, so the test reads what arrives at its node.
TEST_F (ActorProtobufContentType, EntryJoinRequestNamesItsCodec)
{
    ASSERT_TRUE (create_room (room_id, wrapped<text_t> ("")));
    ASSERT_NO_FATAL_FAILURE (record_arriving_joins ());
    for (const std::string value : {filled, ""})
        ASSERT_NO_FATAL_FAILURE (expect_entry_join (value, arriving_protobuf (value)));
    ASSERT_NO_FATAL_FAILURE (expect_entry_join (json_content, arriving_json ()));
}

TEST_F (ActorProtobufContentType, EntryJoinWithAReceivedRequestNamesItsCodec)
{
    ASSERT_TRUE (create_room (room_id, wrapped<text_t> ("")));
    ASSERT_NO_FATAL_FAILURE (record_arriving_joins ());
    for (const std::string value : {filled, ""}) {
        ASSERT_NO_FATAL_FAILURE (receive_in_session (value));
        ASSERT_NO_FATAL_FAILURE (expect_entry_join (received_request, arriving_protobuf (value)));
    }
}

TEST_F (ActorProtobufContentType, EntryJoinWithoutARequestStaysAbsent)
{
    ASSERT_TRUE (create_room (room_id, wrapped<text_t> ("")));
    ASSERT_NO_FATAL_FAILURE (record_arriving_joins ());
    ASSERT_NO_FATAL_FAILURE (expect_entry_join (no_request, "no request"));
}

// The gateway keeps the creation request of an Actor that this manager creates.
TEST_F (ActorProtobufContentType, EntryJoinWithoutARequestOmitsTheCreationRequest)
{
    const std::string id = "member-with-a-kept-request";
    ASSERT_TRUE (create_room (room_id, wrapped<text_t> ("")));
    ASSERT_NO_FATAL_FAILURE (record_arriving_joins ());
    const auto created =
      owner_services.get_required<fw::detail::actor_gateway_runtime_t> ().manager ().create (
        member_type, id, wrapped<text_t> (filled));
    ASSERT_EQ (no_error, failure (created));
    ASSERT_EQ (no_error, send (owner_services, id, move_t{filled}));
    ASSERT_EQ ("joined, value:filled", evidence->next ());
    ASSERT_NO_FATAL_FAILURE (expect_entry_join_from_room (id, no_request, "no request"));
}

// Moving an Actor from a User Spot to the Entry Spot on the same node invokes only
// on_actor_joined, even when the Actor was originally created on another node.
TEST_F (ActorProtobufContentType, EntryJoinOnTheSameNodeCallsOnActorJoinedOnly)
{
    const std::string id = "returning-member";
    ASSERT_NO_FATAL_FAILURE (place_room_and_members_apart ());
    const auto actor = create_actor (owner_services, id, wrapped<text_t> (filled));
    ASSERT_TRUE (actor);
    ASSERT_EQ (second_rid, actor->node_rid ().value ());

    ASSERT_EQ (no_error, send (owner_services, id, move_t{filled}));
    ASSERT_EQ ("joined, value:filled", evidence->next ());
    EXPECT_EQ (0, caller_lobby->created.load ());
    EXPECT_EQ (0, caller_lobby->joined.load ());

    ASSERT_TRUE (place_on (caller_services, owner_services));
    ASSERT_EQ (no_error, send (caller_services, id, move_t{"the Join request"}));
    ASSERT_EQ ("joined, no reply", evidence->next ());
    EXPECT_EQ (0, caller_lobby->created.load ());
    EXPECT_EQ (1, caller_lobby->joined.load ());
}

TEST_F (ActorProtobufContentType, MessageFollowForUnhostedActorDoesNotCreateEntryActor)
{
    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (caller.app.advanced ().zlink ()).front ();
    const std::string id = "unhosted-follow-member";
    const auto actor = fw::detail::actor_ref_access_t::make (
      fw::node_rid_t::from_string (first_rid), std::string (member_type), id, 1, {});
    const fw::runtime::protocol::actor_route_fence_t follow_fence{
      id, 1, zlink::routing_id_t::from (first_rid).to_bytes (), 1, 1, 1};
    fw::serializer_registry_t serializers;
    auto &gateway = caller_services.get_required<fw::detail::actor_gateway_runtime_t> ();
    const auto result = fw::detail::spot_node_runtime_t (registration->spot_state)
                          .relay_actor_packet (actor, gateway.actor_context (actor),
                                               fw::detail::stream_message_kind_t::send,
                                               note_t::descriptor ()->name (),
                                               zlink::message_t::from (std::string (filled)),
                                               caller_services, serializers, {}, &follow_fence)
                          .result_for (wait_budget);
    ASSERT_TRUE (result.has_value ());
    ASSERT_FALSE (result.value ());
    ASSERT_TRUE (result.value ().error ());
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, result.value ().error ()->kind ());
    EXPECT_EQ (id + ", " + std::string (note_t::descriptor ()->name ()),
               caller_rejections->next ());
    EXPECT_EQ (1, caller_rejection_count->load (std::memory_order_acquire));
    EXPECT_EQ (0, caller_lobby->factory_created.load ());
    EXPECT_EQ (0, caller_lobby->created.load ());
    EXPECT_EQ (0, caller_lobby->joined.load ());
}

TEST_F (ActorProtobufContentType, SpotRouteHop0RequestForUnhostedActorDoesNotCreateEntryActor)
{
    const std::string id = "unhosted-hop0-request-member";
    std::string body;
    ASSERT_TRUE (wrapped<text_t> (filled).SerializeToString (&body));
    const auto result =
      dispatch_spot_route_hop0 (id, 1, text_t::descriptor ()->name (), body,
                                zlink::routing_id_t::from (std::uint32_t{0}), false);
    ASSERT_TRUE (result.has_value ());
    ASSERT_FALSE (result.value ());
    ASSERT_TRUE (result.value ().error ());
    EXPECT_EQ (fw::framework_error_kind_t::not_found, result.value ().error ()->kind ());
    EXPECT_EQ (0, caller_rejection_count->load (std::memory_order_acquire));
    EXPECT_EQ (0, caller_lobby->factory_created.load ());
    EXPECT_EQ (0, caller_lobby->created.load ());
    EXPECT_EQ (0, caller_lobby->joined.load ());
}

TEST_F (ActorProtobufContentType, SpotRouteHop0SendForUnhostedActorDoesNotCreateEntryActor)
{
    const std::string id = "unhosted-hop0-send-member";
    std::string body;
    ASSERT_TRUE (wrapped<note_t> (filled).SerializeToString (&body));
    const auto result = dispatch_spot_route_hop0 (id, 1, note_t::descriptor ()->name (), body,
                                                  zlink::routing_id_t::from (second_rid), true);
    ASSERT_TRUE (result.has_value ());
    ASSERT_FALSE (result.value ());
    ASSERT_TRUE (result.value ().error ());
    EXPECT_EQ (fw::framework_error_kind_t::not_found, result.value ().error ()->kind ());
    EXPECT_EQ (id + ", " + std::string (note_t::descriptor ()->name ()),
               caller_rejections->next ());
    EXPECT_EQ (1, caller_rejection_count->load (std::memory_order_acquire));
    EXPECT_EQ (0, caller_lobby->factory_created.load ());
    EXPECT_EQ (0, caller_lobby->created.load ());
    EXPECT_EQ (0, caller_lobby->joined.load ());
}

TEST_F (ActorProtobufContentType, SpotRouteHop0ForHostedActorDispatchesNormally)
{
    const std::string id = "hosted-hop0-member";
    ASSERT_TRUE (place_on (caller_services, owner_services));
    const auto actor = create_actor (caller_services, id, wrapped<text_t> (filled));
    ASSERT_TRUE (actor);
    ASSERT_EQ (first_rid, actor->node_rid ().value ());

    std::string request_body;
    ASSERT_TRUE (wrapped<text_t> (filled).SerializeToString (&request_body));
    const auto reply =
      dispatch_spot_route_hop0 (id, actor->object_generation (), text_t::descriptor ()->name (),
                                request_body, zlink::routing_id_t::from (second_rid), false);
    ASSERT_TRUE (reply.has_value ());
    ASSERT_TRUE (reply.value ());
    EXPECT_EQ (described (filled), evidence->next ());
    auto &serializers = caller_services.get_required<fw::serializer_registry_t> ();
    const auto decoded =
      serializers.get<fw::detail::spot_actor_packet_route_reply_t> ().deserialize (
        fw::detail::encoded_payload_from_raw (reply.value ().value ()));
    ASSERT_TRUE (decoded.has_reply);
    text_t echoed;
    ASSERT_TRUE (
      echoed.ParseFromArray (decoded.payload.data (), static_cast<int> (decoded.payload.size ())));
    EXPECT_EQ (filled, echoed.value ());

    std::string send_body;
    ASSERT_TRUE (wrapped<note_t> (filled).SerializeToString (&send_body));
    const auto sent =
      dispatch_spot_route_hop0 (id, actor->object_generation (), note_t::descriptor ()->name (),
                                send_body, zlink::routing_id_t::from (second_rid), true);
    ASSERT_TRUE (sent.has_value ());
    ASSERT_TRUE (sent.value ());
    EXPECT_EQ (described (filled), evidence->next ());
    EXPECT_EQ (0, caller_rejection_count->load (std::memory_order_acquire));
}
} // namespace
} // namespace zlink::framework::test::actor_maintenance_join::protobuf_content_type
