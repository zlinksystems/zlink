/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/host_lifecycle_wait.hpp"
#include "../support/owner_lease_options.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "runtime/streams/stream_host_service_internal.hpp"
#include <zlink/framework.hpp>
#include <zlink/json.hpp>
#include <zlink/stream_connector.hpp>
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::test::bound_session_reply_order
{
struct step_request_t
{
    static constexpr const char *packet_name = "StepRequest";
    int seq = 0;
    std::string mode;
};

struct step_reply_t
{
    static constexpr const char *packet_name = "StepReply";
    int seq = 0;
    std::string tag;
};

struct push_notice_t
{
    static constexpr const char *packet_name = "PushNotice";
    int seq = 0;
    std::string tag;
};

struct trigger_push_t
{
    static constexpr const char *packet_name = "TriggerPush";
    int seq = 0;
    bool close_after = false;
};

struct join_room_t
{
    static constexpr const char *packet_name = "JoinRoom";
    std::string spot_id;
};
} // namespace zlink::framework::test::bound_session_reply_order

template <>
struct zlink::json::dto_traits<zlink::framework::test::bound_session_reply_order::step_request_t>
{
    static constexpr auto fields = std::tuple{
      zlink::json::field ("seq",
                          &zlink::framework::test::bound_session_reply_order::step_request_t::seq),
      zlink::json::field (
        "mode", &zlink::framework::test::bound_session_reply_order::step_request_t::mode)};
};

template <>
struct zlink::json::dto_traits<zlink::framework::test::bound_session_reply_order::step_reply_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field (
                   "seq", &zlink::framework::test::bound_session_reply_order::step_reply_t::seq),
                 zlink::json::field (
                   "tag", &zlink::framework::test::bound_session_reply_order::step_reply_t::tag)};
};

template <>
struct zlink::json::dto_traits<zlink::framework::test::bound_session_reply_order::push_notice_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field (
                   "seq", &zlink::framework::test::bound_session_reply_order::push_notice_t::seq),
                 zlink::json::field (
                   "tag", &zlink::framework::test::bound_session_reply_order::push_notice_t::tag)};
};

template <>
struct zlink::json::dto_traits<zlink::framework::test::bound_session_reply_order::trigger_push_t>
{
    static constexpr auto fields = std::tuple{
      zlink::json::field ("seq",
                          &zlink::framework::test::bound_session_reply_order::trigger_push_t::seq),
      zlink::json::field (
        "close_after",
        &zlink::framework::test::bound_session_reply_order::trigger_push_t::close_after)};
};

template <>
struct zlink::json::dto_traits<zlink::framework::test::bound_session_reply_order::join_room_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field (
      "spot_id", &zlink::framework::test::bound_session_reply_order::join_room_t::spot_id)};
};

namespace zlink::framework::test::bound_session_reply_order
{
namespace
{
namespace fw = zlink::framework;
namespace rt = zlink::framework::runtime;
using namespace std::chrono_literals;

constexpr auto wait_budget = 10s;
constexpr auto mesh_name = "reply-order-mesh";
constexpr auto session_rid = "reply-order-session";
constexpr auto actor_rid = "reply-order-actor";
constexpr auto stream_name = "reply-order-stream";
constexpr auto actor_type = "member";
constexpr auto actor_id = "member-1";
constexpr auto room_per_actor_type = "room-per-actor";
constexpr auto room_spot_wide_type = "room-spot-wide";

struct observed_event_t
{
    std::string kind;
    int seq = 0;
    std::string tag;
};

struct observation_t
{
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<observed_event_t> events;
    bool disconnected = false;
    bool turn1_entered = false;
    bool release_turn1 = false;
    bool joined_room = false;
    bool turn1_timed_out = false;

    void record (std::string kind, int seq, std::string tag)
    {
        {
            std::lock_guard lock (mutex);
            events.push_back ({std::move (kind), seq, std::move (tag)});
        }
        changed.notify_all ();
    }

    void mark_disconnected ()
    {
        {
            std::lock_guard lock (mutex);
            disconnected = true;
        }
        changed.notify_all ();
    }
};

class member_actor_t final : public fw::actor_t
{
  public:
    explicit member_actor_t (fw::actor_context_t context, std::shared_ptr<observation_t> obs) :
        _context (std::move (context)), _obs (std::move (obs))
    {
    }
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }
    fw::task_t<void> on_join_completed (const fw::actor_join_completion_t &) override
    {
        {
            std::lock_guard lock (_obs->mutex);
            _obs->joined_room = true;
        }
        _obs->changed.notify_all ();
        co_return;
    }

  private:
    fw::actor_context_t _context;
    std::shared_ptr<observation_t> _obs;
};

class member_factory_t final : public fw::actor_factory_t<member_actor_t>
{
  public:
    explicit member_factory_t (std::shared_ptr<observation_t> obs) : _obs (std::move (obs)) {}
    fw::task_t<std::shared_ptr<member_actor_t>> create (fw::actor_context_t context,
                                                        std::stop_token) override
    {
        co_return std::make_shared<member_actor_t> (std::move (context), _obs);
    }

  private:
    std::shared_ptr<observation_t> _obs;
};

class relay_session_t final : public fw::packet_stream_session_t
{
  public:
    explicit relay_session_t (fw::actor_manager_t &actors) : _actors (actors) {}

    fw::task_t<void> on_connected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }

    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &dispatch,
                                const fw::message_t &payload) override
    {
        auto bound = stream.actors ().bound ();
        if (bound.empty ()) {
            const auto ensured =
              co_await _actors.get_or_create (fw::actor_id_t (actor_id), actor_type)
                .in_mesh (mesh_name)
                .async ();
            const auto ref = std::visit (
              [] (const auto &result) -> fw::actor_ref_t {
                  if constexpr (requires { result.actor; })
                      return result.actor;
                  else
                      throw std::runtime_error ("Actor creation rejected");
              },
              ensured);
            co_await stream.actors ().bind_or_get (ref).async ();
            bound = stream.actors ().bound ();
        }
        if (dispatch.can_reply) {
            const auto reply = co_await bound.front ()
                                 .relay_request (std::string (dispatch.packet_name), payload)
                                 .async ();
            co_await stream.reply_packet (reply).async ();
        } else {
            co_await bound.front ().relay (std::string (dispatch.packet_name), payload);
        }
    }

  private:
    fw::actor_manager_t &_actors;
};

class entry_spot_impl_t final : public fw::entry_spot_t<member_actor_t>
{
  public:
    entry_spot_impl_t (fw::entry_spot_context_t context, std::shared_ptr<observation_t> obs) :
        _context (std::move (context)), _obs (std::move (obs))
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_request<&entry_spot_impl_t::handle_step> ();
        _context.handlers ().add_actor_send<&entry_spot_impl_t::handle_trigger> ();
        _context.handlers ().add_actor_send<&entry_spot_impl_t::handle_join> ();
    }
    fw::task_t<void> on_actor_joined (member_actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (member_actor_t &) override { co_return; }

    fw::task_t<step_reply_t>
    handle_step (member_actor_t &actor, fw::message_context_t &, const step_request_t &req)
    {
        if (req.mode == "push_then_reply") {
            co_await actor.context ()
              .bound_session ()
              .send (push_notice_t{req.seq, "in-turn-push"})
              .async ();
            co_return step_reply_t{req.seq, "in-turn-reply"};
        }
        {
            std::unique_lock lock (_obs->mutex);
            _obs->turn1_entered = true;
            _obs->changed.notify_all ();
            if (!_obs->changed.wait_for (lock, wait_budget, [&] { return _obs->release_turn1; }))
                _obs->turn1_timed_out = true;
        }
        co_return step_reply_t{req.seq, "entry-reply"};
    }

    fw::task_t<void>
    handle_trigger (member_actor_t &actor, fw::message_context_t &, const trigger_push_t &cmd)
    {
        co_await actor.context ()
          .bound_session ()
          .send (push_notice_t{cmd.seq, "next-turn-push"})
          .async ();
        if (cmd.close_after)
            co_await actor.context ().bound_session ().disconnect ();
    }

    void handle_join (member_actor_t &actor, fw::message_context_t &, const join_room_t &cmd)
    {
        actor.context ().join_spot (fw::spot_id_t (cmd.spot_id)).defer ();
    }

  private:
    fw::entry_spot_context_t _context;
    std::shared_ptr<observation_t> _obs;
};

class room_spot_impl_t final : public fw::spot_t<member_actor_t>
{
  public:
    room_spot_impl_t (fw::spot_context_t context, std::shared_ptr<observation_t> obs) :
        _context (std::move (context)), _obs (std::move (obs))
    {
    }
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_request<&room_spot_impl_t::handle_step> ();
        _context.handlers ().add_actor_send<&room_spot_impl_t::handle_trigger> ();
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (member_actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (member_actor_t &) override { co_return; }

    fw::task_t<step_reply_t>
    handle_step (member_actor_t &actor, fw::message_context_t &, const step_request_t &req)
    {
        if (req.mode == "push_then_reply") {
            co_await actor.context ()
              .bound_session ()
              .send (push_notice_t{req.seq, "in-turn-push"})
              .async ();
            co_return step_reply_t{req.seq, "in-turn-reply"};
        }
        {
            std::unique_lock lock (_obs->mutex);
            _obs->turn1_entered = true;
            _obs->changed.notify_all ();
            if (!_obs->changed.wait_for (lock, wait_budget, [&] { return _obs->release_turn1; }))
                _obs->turn1_timed_out = true;
        }
        co_return step_reply_t{req.seq, "room-reply"};
    }

    fw::task_t<void>
    handle_trigger (member_actor_t &actor, fw::message_context_t &, const trigger_push_t &cmd)
    {
        co_await actor.context ()
          .bound_session ()
          .send (push_notice_t{cmd.seq, "next-turn-push"})
          .async ();
        if (cmd.close_after)
            co_await actor.context ().bound_session ().disconnect ();
    }

  private:
    fw::spot_context_t _context;
    std::shared_ptr<observation_t> _obs;
};

struct host_box_t
{
    fw::app_t app = fw::app_t::create ();
    std::thread thread;
    int exit_code = -1;

    ~host_box_t () { stop (); }

    void start ()
    {
        thread = std::thread ([this] {
            char name[] = "reply-order";
            char *argv[]{name, nullptr};
            exit_code = app.run (1, argv);
        });
    }

    void stop ()
    {
        app.request_stop ();
        if (thread.joinable ())
            thread.join ();
    }
};

struct two_node_fixture_t
{
    std::shared_ptr<rt::in_memory_location_store_t> store =
      std::make_shared<rt::in_memory_location_store_t> ();
    std::shared_ptr<observation_t> obs = std::make_shared<observation_t> ();
    host_box_t actor_host;
    host_box_t session_host;

    two_node_fixture_t ()
    {
        {
            auto &options = actor_host.app.add_zlink_framework ();
            options.configure_locations ().route_cache_max_age = 0ms;
            options.configure_locations ().owner_lease_renew_interval = 10ms;
            options.configure_locations ().owner_lease_fencing_margin =
              zlink::framework::test::short_owner_lease_fencing_margin;
            options.add_location_store (store);
            auto mesh = options.add_route_mesh (mesh_name);
            mesh.set_object_role (fw::object_role_t::server)
              .set_routing_id (zlink::routing_id_t::from (actor_rid))
              .listen ("tcp://127.0.0.1:0")
              .add_entry_spot<entry_spot_impl_t> ([obs = obs] (fw::entry_spot_context_t context) {
                  return std::make_shared<entry_spot_impl_t> (std::move (context), obs);
              })
              .add_spot_factory<room_spot_impl_t> (
                room_per_actor_type,
                [obs = obs] (fw::spot_context_t context) {
                    return std::make_shared<room_spot_impl_t> (std::move (context), obs);
                },
                [] (auto &factory) {
                    factory.recreate_on_relocation ();
                    factory.set_execution_mode (fw::user_spot_execution_mode_t::per_actor);
                })
              .add_spot_factory<room_spot_impl_t> (
                room_spot_wide_type,
                [obs = obs] (fw::spot_context_t context) {
                    return std::make_shared<room_spot_impl_t> (std::move (context), obs);
                },
                [] (auto &factory) {
                    factory.disable_relocation ();
                    factory.set_execution_mode (fw::user_spot_execution_mode_t::spot_wide);
                })
              .add_actor_factory<member_actor_t, member_factory_t> (
                actor_type, std::make_shared<member_factory_t> (obs),
                [] (auto &factory) { factory.recreate_on_relocation (); });
        }
        {
            session_host.app.advanced ().services ().add_factory<relay_session_t> (
              [] (fw::service_provider_t &provider) {
                  return std::make_unique<relay_session_t> (
                    provider.get_required<fw::actor_manager_t> ());
              },
              fw::service_lifetime_t::scoped);
            auto &options = session_host.app.add_zlink_framework ();
            options.configure_locations ().route_cache_max_age = 0ms;
            options.configure_locations ().owner_lease_renew_interval = 10ms;
            options.configure_locations ().owner_lease_fencing_margin =
              zlink::framework::test::short_owner_lease_fencing_margin;
            options.add_location_store (store);
            options.add_route_mesh (mesh_name)
              .set_object_role (fw::object_role_t::client)
              .set_routing_id (zlink::routing_id_t::from (session_rid))
              .listen ("tcp://127.0.0.1:0");
            options.add_stream_node (stream_name)
              .bind ("tcp://127.0.0.1:0")
              .register_session<relay_session_t> ();
        }
    }

    ~two_node_fixture_t ()
    {
        {
            std::lock_guard lock (obs->mutex);
            obs->release_turn1 = true;
        }
        obs->changed.notify_all ();
        session_host.stop ();
        actor_host.stop ();
    }

    void start ()
    {
        actor_host.start ();
        ASSERT_TRUE (zlink::framework::test::host_lifecycle::wait_until (
          [&] { return actor_host.app.is_ready (); }, wait_budget));
        ASSERT_TRUE (zlink::framework::test::host_lifecycle::wait_until (
          [&] {
              auto provider = actor_host.app.advanced ().services ().build_provider ();
              return !provider.get_required<fw::framework_runtime_t> ()
                        .listener_status (fw::listener_kind_t::route_mesh, mesh_name)
                        .endpoint.empty ();
          },
          wait_budget));
        session_host.start ();
        ASSERT_TRUE (zlink::framework::test::host_lifecycle::wait_until (
          [&] { return session_host.app.is_ready (); }, wait_budget));
        ASSERT_TRUE (zlink::framework::test::host_lifecycle::wait_until (
          [&] {
              auto provider = session_host.app.advanced ().services ().build_provider ();
              auto &routes = provider.get_required<fw::route_mesh_runtime_t> ();
              const auto snap = routes.snapshot (mesh_name);
              return snap != nullptr && snap->ready_peer_count >= 1
                     && !provider.get_required<fw::framework_runtime_t> ()
                           .listener_status (fw::listener_kind_t::stream, stream_name)
                           .endpoint.empty ();
          },
          wait_budget));
    }

    std::string stream_endpoint ()
    {
        auto provider = session_host.app.advanced ().services ().build_provider ();
        return provider.get_required<fw::framework_runtime_t> ()
          .listener_status (fw::listener_kind_t::stream, stream_name)
          .endpoint;
    }
};

void run_reply_before_next_turn_push_and_close (const std::string &spot_mode)
{
    two_node_fixture_t fixture;
    ASSERT_NO_FATAL_FAILURE (fixture.start ());

    if (spot_mode != "entry") {
        auto services = fixture.actor_host.app.advanced ().services ().build_provider ();
        auto &spots = services.get_required<fw::spot_manager_t> ();
        const auto spot_type = spot_mode == "per_actor" ? room_per_actor_type : room_spot_wide_type;
        ASSERT_TRUE (spots.get_or_create (fw::spot_id_t ("room-1"), spot_type).async ().result ());
    }

    zlink::stream_connector::connector_options_t client_options;
    client_options.endpoint = fixture.stream_endpoint ();
    client_options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
    client_options.reconnect.enabled = false;
    auto connector = zlink::stream_connector::connector_factory_t::create (client_options);

    auto obs = fixture.obs;
    auto sub_push = connector.on<push_notice_t> ([obs] (const auto &message) {
        obs->record ("push", message.payload.seq, message.payload.tag);
    });
    auto sub_disc = connector.on_disconnected ([obs] (auto) { obs->mark_disconnected (); });

    ASSERT_TRUE (connector.connect ());

    if (spot_mode != "entry") {
        connector.send (join_room_t{"room-1"}).submit ();
        std::unique_lock lock (obs->mutex);
        ASSERT_TRUE (obs->changed.wait_for (lock, wait_budget, [&] { return obs->joined_room; }));
    }

    auto actor_services = fixture.actor_host.app.advanced ().services ().build_provider ();
    auto &actor_client = actor_services.get_required<fw::actor_client_t> ();

    const std::string expected_reply_tag = spot_mode == "entry" ? "entry-reply" : "room-reply";
    constexpr int iterations = 15;
    for (int i = 1; i <= iterations; ++i) {
        {
            std::lock_guard lock (obs->mutex);
            obs->turn1_entered = false;
            obs->release_turn1 = false;
        }
        const bool close_after = (i == iterations);
        auto reply_promise =
          std::make_shared<std::promise<zlink::stream_connector::result_t<step_reply_t>>> ();
        auto reply_future = reply_promise->get_future ();
        connector.request (step_request_t{i, "wait_then_reply"})
          .timeout (wait_budget)
          .submit<step_reply_t> ([obs, reply_promise] (auto response) mutable {
              if (response)
                  obs->record ("reply", response.value ().seq, response.value ().tag);
              reply_promise->set_value (std::move (response));
          });

        {
            std::unique_lock lock (obs->mutex);
            ASSERT_TRUE (
              obs->changed.wait_for (lock, wait_budget, [&] { return obs->turn1_entered; }))
              << "spot_mode=" << spot_mode << " iter=" << i;
        }

        // Queue turn 2 (push + optional close) directly onto the Actor while turn 1 is still
        // active; .result() returns once turn 2 is admitted into the Actor's mailbox.
        ASSERT_TRUE (actor_client.send (fw::actor_id_t (actor_id), trigger_push_t{i, close_after})
                       .async ()
                       .result ())
          << "spot_mode=" << spot_mode << " iter=" << i;

        {
            std::lock_guard lock (obs->mutex);
            obs->release_turn1 = true;
        }
        obs->changed.notify_all ();

        const auto response = reply_future.get ();
        ASSERT_TRUE (static_cast<bool> (response)) << "spot_mode=" << spot_mode << " iter=" << i;
        EXPECT_EQ (response.value ().seq, i);

        {
            std::unique_lock lock (obs->mutex);
            ASSERT_TRUE (obs->changed.wait_for (
              lock, wait_budget,
              [&] { return obs->events.size () >= static_cast<std::size_t> (i * 2); }))
              << "spot_mode=" << spot_mode << " iter=" << i;
            const auto &first = obs->events[static_cast<std::size_t> ((i - 1) * 2)];
            const auto &second = obs->events[static_cast<std::size_t> ((i - 1) * 2 + 1)];
            EXPECT_EQ (first.kind, "reply") << "spot_mode=" << spot_mode << " iter=" << i << " got "
                                            << first.kind << " before " << second.kind;
            EXPECT_EQ (first.seq, i);
            EXPECT_EQ (first.tag, expected_reply_tag);
            EXPECT_EQ (second.kind, "push");
            EXPECT_EQ (second.seq, i);
            EXPECT_EQ (second.tag, "next-turn-push");
            EXPECT_FALSE (obs->turn1_timed_out);
        }

        if (close_after) {
            std::unique_lock lock (obs->mutex);
            ASSERT_TRUE (
              obs->changed.wait_for (lock, wait_budget, [&] { return obs->disconnected; }));
        }
    }

    (void) connector.close ();
}

TEST (BoundSessionReplyOrderTest, EntrySpotReplyPrecedesNextTurnPushAndClose)
{
    run_reply_before_next_turn_push_and_close ("entry");
}

TEST (BoundSessionReplyOrderTest, PerActorUserSpotReplyPrecedesNextTurnPushAndClose)
{
    run_reply_before_next_turn_push_and_close ("per_actor");
}

TEST (BoundSessionReplyOrderTest, SpotWideUserSpotReplyPrecedesNextTurnPushAndClose)
{
    run_reply_before_next_turn_push_and_close ("spot_wide");
}

TEST (BoundSessionReplyOrderTest, HandlerAwaitsPushBeforeReplyWithoutDeadlock)
{
    two_node_fixture_t fixture;
    ASSERT_NO_FATAL_FAILURE (fixture.start ());

    zlink::stream_connector::connector_options_t client_options;
    client_options.endpoint = fixture.stream_endpoint ();
    client_options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
    client_options.reconnect.enabled = false;
    auto connector = zlink::stream_connector::connector_factory_t::create (client_options);

    auto obs = fixture.obs;
    auto sub_push = connector.on<push_notice_t> ([obs] (const auto &message) {
        obs->record ("push", message.payload.seq, message.payload.tag);
    });

    ASSERT_TRUE (connector.connect ());

    auto response = connector.request (step_request_t{1, "push_then_reply"})
                      .timeout (wait_budget)
                      .submit<step_reply_t> ();
    ASSERT_TRUE (static_cast<bool> (response));
    obs->record ("reply", response.value ().seq, response.value ().tag);

    {
        std::lock_guard lock (obs->mutex);
        ASSERT_EQ (obs->events.size (), 2u);
        EXPECT_EQ (obs->events[0].kind, "push");
        EXPECT_EQ (obs->events[0].seq, 1);
        EXPECT_EQ (obs->events[0].tag, "in-turn-push");
        EXPECT_EQ (obs->events[1].kind, "reply");
        EXPECT_EQ (obs->events[1].seq, 1);
        EXPECT_EQ (obs->events[1].tag, "in-turn-reply");
    }

    (void) connector.close ();
}

TEST (BoundSessionReplyOrderTest, CodecBoundSessionReplyAndRepliedRoundTrip)
{
    namespace proto = zlink::framework::runtime::protocol;
    const proto::bound_session_reply_t ok_wire{proto::wire_operation_id_t{11, 22}, 33, 44,
                                               proto::pb::REQUEST_TERMINAL_RESULT_OK,
                                               proto::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
    const std::string body_str = R"({"ok":true})";
    auto payload = proto::application_payload_t::from_service_frame (
      "StepReply", "application/json", zlink::message_t::from (body_str));
    auto encoded_ok =
      proto::encode_bound_session_service_reply (ok_wire, &payload, body_str.size ());
    proto::route_mesh_ingress_t decoded_ok;
    proto::read_route_mesh_ingress (proto::message_bytes (encoded_ok), body_str.size (), false,
                                    decoded_ok);
    ASSERT_TRUE (decoded_ok.record.has_bound_session_reply ());
    EXPECT_EQ (proto::read_bound_session_reply (decoded_ok.record.bound_session_reply ()), ok_wire);
    EXPECT_TRUE (decoded_ok.record.bound_session_reply ().has_payload_descriptor ());
    EXPECT_EQ (decoded_ok.record.bound_session_reply ().payload_descriptor ().packet_name (),
               "StepReply");

    const proto::bound_session_reply_t err_wire{proto::wire_operation_id_t{11, 23}, 33, 45,
                                                proto::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                                proto::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED};
    auto encoded_err = proto::encode_bound_session_service_reply (err_wire, nullptr, std::nullopt);
    proto::route_mesh_ingress_t decoded_err;
    proto::read_route_mesh_ingress (proto::message_bytes (encoded_err), std::nullopt, false,
                                    decoded_err);
    ASSERT_TRUE (decoded_err.record.has_bound_session_reply ());
    EXPECT_EQ (proto::read_bound_session_reply (decoded_err.record.bound_session_reply ()),
               err_wire);
    EXPECT_FALSE (decoded_err.record.bound_session_reply ().has_payload_descriptor ());

    auto replied_msg = proto::encode_bound_session_replied_reply (99);
    const auto reply_header = proto::decode_route_mesh_reply (
      proto::service_command_t::kActorRequest, 99, replied_msg, std::nullopt);
    EXPECT_TRUE (reply_header.bound_session_replied);
    EXPECT_EQ (reply_header.terminal_result, proto::pb::REQUEST_TERMINAL_RESULT_OK);
    EXPECT_EQ (reply_header.correlation, 99u);
}

TEST (BoundSessionReplyOrderTest, StreamSessionRegistryOrdersReplyPushAndClose)
{
    zlink::framework::completion_owner_t completion_owner;
    zlink::framework::runtime::install_host_context_hooks ();
    namespace stateful = zlink::framework::runtime::stateful;
    namespace proto = zlink::framework::runtime::protocol;
    const auto owner_rid = zlink::routing_id_t::from ("order-reg-owner");
    const auto actor_rid = zlink::routing_id_t::from ("order-reg-actor");
    const auto client_rid = zlink::routing_id_t::from ("order-reg-client");
    stateful::stream_session_registry_t registry (
      [] (const std::string &) -> std::optional<stateful::object_ref_t> { return std::nullopt; });
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "order-actor", 7, 13, mesh_name, actor_rid.to_string ()};
    std::atomic_int closes{0};
    const auto connection =
      registry.open (client_rid.to_hex (), {}, owner_rid, 11, [&] () -> fw::task_t<void> {
          closes.fetch_add (1, std::memory_order_release);
          co_return;
      });
    const auto [bind_error, binding] = registry.bind_remote (connection, actor, 11, 19);
    ASSERT_EQ (bind_error, stateful::stateful_error_t::none);

    // 1. Push reserved before reply -> reply waits until push ticket is released.
    {
        auto [push_ready, push_ticket] = registry.reserve_outbound_slot (
          actor.key, actor.object_generation, binding.binding_generation);
        ASSERT_TRUE (push_ready.await_ready ());
        ASSERT_NE (push_ticket, nullptr);

        bool reply_ran = false;
        auto [reply_immediate, reply_ticket] =
          registry.reserve_outbound_turn (actor.key, actor.object_generation,
                                          binding.binding_generation, [&] { reply_ran = true; });
        EXPECT_FALSE (reply_immediate);
        EXPECT_FALSE (reply_ran);
        ASSERT_NE (reply_ticket, nullptr);

        push_ticket.reset ();
        EXPECT_TRUE (reply_ran);
        reply_ticket.reset ();
    }

    // 2. Reply reserved before push, then close queued -> push waits for reply, close waits for both.
    {
        bool reply_ran = false;
        auto [reply_immediate, reply_ticket] =
          registry.reserve_outbound_turn (actor.key, actor.object_generation,
                                          binding.binding_generation, [&] { reply_ran = true; });
        EXPECT_TRUE (reply_immediate);
        EXPECT_FALSE (reply_ran);
        ASSERT_NE (reply_ticket, nullptr);

        auto [push_ready, push_ticket] = registry.reserve_outbound_slot (
          actor.key, actor.object_generation, binding.binding_generation);
        EXPECT_FALSE (push_ready.await_ready ());
        ASSERT_NE (push_ticket, nullptr);

        const proto::retired_bound_session_route_fence_t fence{
          owner_rid.to_bytes (),     11, "session-owner", 23, client_rid.to_bytes (),
          binding.binding_generation};
        const proto::bound_session_close_t close{0, actor.key, actor.object_generation, fence};
        auto pending_close = registry.close_current (close, fence);
        EXPECT_EQ (closes.load (std::memory_order_acquire), 0);
        EXPECT_FALSE (pending_close.await_ready ());

        reply_ticket.reset ();
        EXPECT_TRUE (push_ready.await_ready ());
        EXPECT_EQ (closes.load (std::memory_order_acquire), 0);
        EXPECT_FALSE (pending_close.await_ready ());

        // A push reserved after close was admitted must wait behind close, not starve it.
        auto [late_push_ready, late_push_ticket] = registry.reserve_outbound_slot (
          actor.key, actor.object_generation, binding.binding_generation);
        EXPECT_FALSE (late_push_ready.await_ready ());
        ASSERT_NE (late_push_ticket, nullptr);

        push_ticket.reset ();
        ASSERT_TRUE (static_cast<bool> (pending_close.result ()));
        EXPECT_EQ (closes.load (std::memory_order_acquire), 1);
        EXPECT_TRUE (late_push_ready.await_ready ());
        late_push_ticket.reset ();
    }
}

struct wire_pair_fixture_t
{
    zlink::framework::completion_owner_t completion_owner;
    std::vector<std::uint8_t> session_bytes =
      zlink::routing_id_t::from ("wire-bs-session").to_bytes ();
    std::vector<std::uint8_t> actor_bytes = zlink::routing_id_t::from ("wire-bs-actor").to_bytes ();
    std::shared_ptr<rt::mesh::raw_mesh_node_owner_t> session_node;
    std::shared_ptr<rt::mesh::raw_mesh_node_owner_t> actor_node;
    rt::protocol::actor_route_fence_t target_fence{};

    wire_pair_fixture_t ()
    {
        zlink::framework::runtime::install_host_context_hooks ();
        const auto make_node = [&] (std::vector<std::uint8_t> rid, std::uint64_t gen) {
            rt::mesh::raw_mesh_node_options_t options;
            options.descriptor.mesh_name = "wire-bs-mesh";
            options.descriptor.node_routing_id = std::move (rid);
            options.descriptor.lifecycle_generation = gen;
            options.descriptor.descriptor_revision = 1;
            options.descriptor.advertised_endpoint = "tcp://127.0.0.1:0";
            options.descriptor.state = rt::mesh::service_node_state_t::preparing;
            options.runtime_failures =
              std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
            return std::make_shared<rt::mesh::raw_mesh_node_owner_t> (std::move (options));
        };
        session_node = make_node (session_bytes, 101);
        actor_node = make_node (actor_bytes, 202);
        auto lease = std::make_shared<const fw::location_owner_token_t> (
          fw::location_owner_token_t{"wire-session-owner", 1});
        session_node->configure_request_sources (nullptr, [lease] { return lease; });
    }

    ~wire_pair_fixture_t ()
    {
        if (session_node)
            session_node->close ();
        if (actor_node)
            actor_node->close ();
    }

    void start ()
    {
        session_node->start ();
        actor_node->start ();
        ASSERT_TRUE (session_node->connect_peer (actor_node->endpoint ()));
        ASSERT_TRUE (pump_both (5s, [&] {
            const auto p1 = session_node->topology ().peer (actor_bytes);
            const auto p2 = actor_node->topology ().peer (session_bytes);
            return p1 && p1->ready && p2 && p2->ready;
        }));
        target_fence = rt::protocol::actor_route_fence_t{
          "wire-actor",
          7,
          actor_bytes,
          actor_node->topology ().local_descriptor ().lifecycle_generation,
          1,
          1};
    }

    template <typename Predicate>
    bool pump_both (std::chrono::milliseconds budget, Predicate &&predicate)
    {
        const auto deadline = std::chrono::steady_clock::now () + budget;
        while (!predicate () && std::chrono::steady_clock::now () < deadline) {
            const auto now = std::chrono::steady_clock::now ();
            (void) session_node->pump_one (now, true).result ();
            (void) actor_node->pump_one (now, true).result ();
            std::this_thread::sleep_for (1ms);
        }
        return predicate ();
    }

    static rt::protocol::application_payload_t make_req_payload (const std::string &text)
    {
        return rt::protocol::application_payload_t::from_service_frame (
          "StepRequest", "application/json", zlink::message_t::from (text));
    }

    static rt::protocol::application_payload_t make_rep_payload (const std::string &text)
    {
        return rt::protocol::application_payload_t::from_service_frame (
          "StepReply", "application/json", zlink::message_t::from (text));
    }

    static rt::protocol::application_payload_t make_push_payload (const std::string &text)
    {
        zlink::framework::detail::stream_header_t header (
          zlink::framework::detail::stream_message_kind_t::send,
          zlink::framework::stream_codec_t::json,
          zlink::framework::detail::stream_header_flags_t::none, std::nullopt, "PushNotice",
          zlink::framework::detail::stream_metadata_t{});
        auto frame = zlink::framework::detail::stream_runtime_t::encode_frame_message (
                       header, zlink::message_t::from (text))
                       .value ();
        return rt::protocol::application_payload_t::from_parts ({std::move (frame)});
    }

    std::optional<rt::mesh::service_mailbox_record_t> claim_actor_request ()
    {
        auto claim =
          actor_node->mailbox ().try_claim_owner (rt::mesh::service_mailbox_domain_t::application,
                                                  rt::mesh::service_mailbox_t::application_owner (
                                                    rt::host::owner_kind_t::actor, "wire-actor"),
                                                  1, 1024 * 1024);
        if (!claim || claim->records.empty ())
            return std::nullopt;
        auto record = actor_node->mailbox ().take ({claim, 0});
        (void) actor_node->mailbox ().release (*claim);
        return record;
    }

    std::optional<rt::mesh::service_mailbox_record_t>
    send_and_claim_request (rt::protocol::wire_operation_id_t op,
                            std::uint64_t session_sequence,
                            const std::string &body,
                            std::chrono::milliseconds timeout,
                            rt::foundation::operation_registry_t::callback_t callback,
                            std::uint64_t binding_generation = 55)
    {
        const rt::protocol::actor_message_header_t::bound_session_source_t bs_src{
          zlink::routing_id_t::from ("client-a").to_bytes (), binding_generation, session_sequence};
        auto sent =
          session_node
            ->request_to_actor (actor_bytes, std::nullopt, target_fence, make_req_payload (body),
                                timeout, std::move (callback), op, bs_src)
            .result ();
        if (!sent || !sent.value ())
            return std::nullopt;
        std::optional<rt::mesh::service_mailbox_record_t> received;
        if (!pump_both (5s, [&] {
                if (!received)
                    received = claim_actor_request ();
                return received.has_value ();
            }))
            return std::nullopt;
        return received;
    }
};

TEST (BoundSessionReplyOrderTest, WireBoundSessionReplyIgnoresRepliedTailInvalidAndDuplicate)
{
    namespace proto = zlink::framework::runtime::protocol;
    namespace foundation = zlink::framework::runtime::foundation;
    wire_pair_fixture_t wire;
    ASSERT_NO_FATAL_FAILURE (wire.start ());

    std::mutex mu;
    int completions = 0;
    foundation::operation_terminal_t got_terminal =
      foundation::operation_terminal_t::transport_failed;
    std::string got_body;
    const proto::wire_operation_id_t op{101, 1001};

    auto received_req = wire.send_and_claim_request (
      op, 1, "req-a", 5s,
      foundation::completion_sink_t::with_reply (
        [&] (foundation::operation_terminal_t terminal, foundation::completion_payload_t payload) {
            std::lock_guard lock (mu);
            ++completions;
            got_terminal = terminal;
            if (const auto *app = payload.application (); app && app->service_frame ())
                got_body = app->service_frame ()->to_string ();
        }));
    ASSERT_TRUE (received_req.has_value ());

    // 20 (bound_session_replied) alone leaves the request pending.
    ASSERT_TRUE (wire.actor_node->reply_bound_session_replied (*received_req));
    (void) wire.pump_both (80ms, [&] {
        std::lock_guard lock (mu);
        return completions > 0;
    });
    {
        std::lock_guard lock (mu);
        EXPECT_EQ (completions, 0);
    }

    // 56 with mismatched binding_generation or session_sequence is dropped.
    ASSERT_EQ (wire.actor_node
                 ->send_bound_session_reply_result (
                   wire.session_bytes,
                   proto::bound_session_reply_t{op, 999, 1, proto::pb::REQUEST_TERMINAL_RESULT_OK,
                                                proto::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                   wire_pair_fixture_t::make_rep_payload ("wrong-gen"))
                 .result ()
                 .value (),
               zlink::submit_result_t::ok);
    ASSERT_EQ (wire.actor_node
                 ->send_bound_session_reply_result (
                   wire.session_bytes,
                   proto::bound_session_reply_t{op, 55, 999, proto::pb::REQUEST_TERMINAL_RESULT_OK,
                                                proto::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                   wire_pair_fixture_t::make_rep_payload ("wrong-seq"))
                 .result ()
                 .value (),
               zlink::submit_result_t::ok);
    (void) wire.pump_both (80ms, [&] {
        std::lock_guard lock (mu);
        return completions > 0;
    });
    {
        std::lock_guard lock (mu);
        EXPECT_EQ (completions, 0);
    }

    // Valid 56 completes with exact payload.
    ASSERT_EQ (wire.actor_node
                 ->send_bound_session_reply_result (
                   wire.session_bytes,
                   proto::bound_session_reply_t{op, 55, 1, proto::pb::REQUEST_TERMINAL_RESULT_OK,
                                                proto::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                   wire_pair_fixture_t::make_rep_payload ("reply-a"))
                 .result ()
                 .value (),
               zlink::submit_result_t::ok);
    ASSERT_TRUE (wire.pump_both (5s, [&] {
        std::lock_guard lock (mu);
        return completions == 1;
    }));
    EXPECT_EQ (got_terminal, foundation::operation_terminal_t::completed);
    EXPECT_EQ (got_body, "reply-a");

    // Duplicate 56 is ignored without a second completion.
    ASSERT_EQ (wire.actor_node
                 ->send_bound_session_reply_result (
                   wire.session_bytes,
                   proto::bound_session_reply_t{op, 55, 1, proto::pb::REQUEST_TERMINAL_RESULT_OK,
                                                proto::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                   wire_pair_fixture_t::make_rep_payload ("dup-a"))
                 .result ()
                 .value (),
               zlink::submit_result_t::ok);
    (void) wire.pump_both (50ms, [] { return false; });
    {
        std::lock_guard lock (mu);
        EXPECT_EQ (completions, 1);
        EXPECT_EQ (got_body, "reply-a");
    }
}

TEST (BoundSessionReplyOrderTest, WireBoundSessionReplyBeforeRepliedTailCompletesOnce)
{
    namespace proto = zlink::framework::runtime::protocol;
    namespace foundation = zlink::framework::runtime::foundation;
    wire_pair_fixture_t wire;
    ASSERT_NO_FATAL_FAILURE (wire.start ());

    std::atomic_int completions{0};
    std::string got_body;
    const proto::wire_operation_id_t op{101, 1002};

    auto received_req = wire.send_and_claim_request (
      op, 2, "req-b", 5s,
      foundation::completion_sink_t::with_reply (
        [&] (foundation::operation_terminal_t terminal, foundation::completion_payload_t payload) {
            if (terminal == foundation::operation_terminal_t::completed) {
                if (const auto *app = payload.application (); app && app->service_frame ())
                    got_body = app->service_frame ()->to_string ();
            }
            completions.fetch_add (1, std::memory_order_release);
        }));
    ASSERT_TRUE (received_req.has_value ());

    ASSERT_EQ (wire.actor_node
                 ->send_bound_session_reply_result (
                   wire.session_bytes,
                   proto::bound_session_reply_t{op, 55, 2, proto::pb::REQUEST_TERMINAL_RESULT_OK,
                                                proto::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                   wire_pair_fixture_t::make_rep_payload ("reply-b"))
                 .result ()
                 .value (),
               zlink::submit_result_t::ok);
    ASSERT_TRUE (
      wire.pump_both (5s, [&] { return completions.load (std::memory_order_acquire) == 1; }));
    EXPECT_EQ (got_body, "reply-b");

    ASSERT_TRUE (wire.actor_node->reply_bound_session_replied (*received_req));
    (void) wire.pump_both (80ms, [] { return false; });
    EXPECT_EQ (completions.load (std::memory_order_acquire), 1);
}

TEST (BoundSessionReplyOrderTest, WireBoundSessionReplyMissingEndsByDeadline)
{
    namespace proto = zlink::framework::runtime::protocol;
    namespace foundation = zlink::framework::runtime::foundation;
    wire_pair_fixture_t wire;
    ASSERT_NO_FATAL_FAILURE (wire.start ());

    std::atomic_bool done{false};
    foundation::operation_terminal_t got_terminal = foundation::operation_terminal_t::completed;
    const proto::wire_operation_id_t op{101, 1003};

    auto received_req = wire.send_and_claim_request (
      op, 3, "req-c", 180ms,
      foundation::completion_sink_t::with_reply (
        [&] (foundation::operation_terminal_t terminal, foundation::completion_payload_t) {
            got_terminal = terminal;
            done.store (true, std::memory_order_release);
        }));
    ASSERT_TRUE (received_req.has_value ());
    ASSERT_TRUE (wire.actor_node->reply_bound_session_replied (*received_req));

    ASSERT_TRUE (wire.pump_both (2s, [&] { return done.load (std::memory_order_acquire); }));
    EXPECT_EQ (got_terminal, foundation::operation_terminal_t::timed_out);
}

TEST (BoundSessionReplyOrderTest, WireBoundSessionReplyErrorCarriesFailureCode)
{
    namespace proto = zlink::framework::runtime::protocol;
    namespace foundation = zlink::framework::runtime::foundation;
    wire_pair_fixture_t wire;
    ASSERT_NO_FATAL_FAILURE (wire.start ());

    std::atomic_bool done{false};
    foundation::operation_terminal_t got_terminal = foundation::operation_terminal_t::completed;
    std::uint32_t got_failure_code = 0;
    const proto::wire_operation_id_t op{101, 1004};

    auto received_req = wire.send_and_claim_request (
      op, 4, "req-d", 5s,
      foundation::completion_sink_t::with_reply (
        [&] (foundation::operation_terminal_t terminal, foundation::completion_payload_t payload) {
            got_terminal = terminal;
            if (const auto *hdr = payload.typed_reply<proto::reply_header_t> ())
                got_failure_code = hdr->failure_code;
            done.store (true, std::memory_order_release);
        }));
    ASSERT_TRUE (received_req.has_value ());
    ASSERT_TRUE (wire.actor_node->reply_bound_session_replied (*received_req));
    ASSERT_EQ (
      wire.actor_node
        ->send_bound_session_reply_result (
          wire.session_bytes,
          proto::bound_session_reply_t{op, 55, 4, proto::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                       proto::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED},
          std::nullopt)
        .result ()
        .value (),
      zlink::submit_result_t::ok);

    ASSERT_TRUE (wire.pump_both (5s, [&] { return done.load (std::memory_order_acquire); }));
    EXPECT_EQ (got_terminal, foundation::operation_terminal_t::transport_failed);
    EXPECT_EQ (got_failure_code,
               static_cast<std::uint32_t> (proto::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED));
}

TEST (BoundSessionReplyOrderTest, WireBoundSessionReplyDeadlineWhileQueuedReleasesOutboundSlot)
{
    namespace proto = zlink::framework::runtime::protocol;
    namespace foundation = zlink::framework::runtime::foundation;
    namespace stateful = zlink::framework::runtime::stateful;
    wire_pair_fixture_t wire;
    ASSERT_NO_FATAL_FAILURE (wire.start ());

    const auto owner_rid = zlink::routing_id_t::from ("wire-bs-session");
    const auto client_rid = zlink::routing_id_t::from ("client-a");
    stateful::stream_session_registry_t registry (
      [] (const std::string &) -> std::optional<stateful::object_ref_t> { return std::nullopt; });
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "wire-actor", 7, 1, "wire-bs-mesh", "wire-bs-actor"};
    const auto connection = registry.open (client_rid.to_hex (), {}, owner_rid, 101);
    const auto [bind_error, binding] = registry.bind_remote (connection, actor, 202, 1, {}, 55);
    ASSERT_EQ (bind_error, stateful::stateful_error_t::none);

    wire.session_node->set_bound_session_outbound_order (
      rt::mesh::raw_mesh_node_owner_t::bound_session_outbound_order_t{
        [&] (const std::string &id, std::uint64_t obj_gen, std::uint64_t bind_gen) {
            return registry.reserve_outbound_slot (id, obj_gen, bind_gen);
        },
        [&] (const std::string &id, std::uint64_t obj_gen, std::uint64_t bind_gen,
             std::function<void ()> on_ready) {
            return registry.reserve_outbound_turn (id, obj_gen, bind_gen, std::move (on_ready));
        }});

    // Hold the front outbound slot so 56 queues behind it.
    auto [front_ready, front_ticket] =
      registry.reserve_outbound_slot (actor.key, actor.object_generation, 55);
    ASSERT_TRUE (front_ready.await_ready ());

    std::atomic_bool done{false};
    foundation::operation_terminal_t got_terminal = foundation::operation_terminal_t::completed;
    const proto::wire_operation_id_t op{101, 1005};
    auto received_req = wire.send_and_claim_request (
      op, 5, "req-timeout-queued", 150ms,
      foundation::completion_sink_t::with_reply (
        [&] (foundation::operation_terminal_t terminal, foundation::completion_payload_t) {
            got_terminal = terminal;
            done.store (true, std::memory_order_release);
        }));
    ASSERT_TRUE (received_req.has_value ());

    ASSERT_EQ (wire.actor_node
                 ->send_bound_session_reply_result (
                   wire.session_bytes,
                   proto::bound_session_reply_t{op, 55, 5, proto::pb::REQUEST_TERMINAL_RESULT_OK,
                                                proto::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                   wire_pair_fixture_t::make_rep_payload ("too-late"))
                 .result ()
                 .value (),
               zlink::submit_result_t::ok);

    // Reserve a trailing slot behind the queued 56, then wait for the request deadline to expire.
    auto [trailing_ready, trailing_ticket] =
      registry.reserve_outbound_slot (actor.key, actor.object_generation, 55);
    ASSERT_TRUE (wire.pump_both (2s, [&] { return done.load (std::memory_order_acquire); }));
    EXPECT_EQ (got_terminal, foundation::operation_terminal_t::timed_out);

    // Releasing the front slot must release the timed-out 56's slot and unblock the trailing push.
    front_ticket.reset ();
    EXPECT_TRUE (trailing_ready.await_ready ());
    trailing_ticket.reset ();
    wire.session_node->set_bound_session_outbound_order ({});
}

TEST (BoundSessionReplyOrderTest, WireUnreliableBoundSessionPushBypassesOutboundFifo)
{
    namespace proto = zlink::framework::runtime::protocol;
    wire_pair_fixture_t wire;
    ASSERT_NO_FATAL_FAILURE (wire.start ());

    std::atomic_int fifo_reservations{0};
    wire.session_node->set_bound_session_outbound_order (
      rt::mesh::raw_mesh_node_owner_t::bound_session_outbound_order_t{
        [&] (const std::string &, std::uint64_t,
             std::uint64_t) -> std::pair<fw::task_t<void>, std::shared_ptr<void>> {
            fifo_reservations.fetch_add (1, std::memory_order_release);
            return {fw::task_t<void> (fw::result_t<void>::success ()), std::make_shared<int> (1)};
        },
        {}});

    proto::bound_session_send_t unreliable_send{wire.target_fence, 55, std::uint8_t{2}};
    ASSERT_EQ (wire.actor_node
                 ->send_bound_session_result (
                   wire.session_bytes, unreliable_send,
                   wire_pair_fixture_t::make_push_payload (R"({"seq":1,"tag":"u"})"))
                 .result ()
                 .value (),
               zlink::submit_result_t::ok);

    std::optional<rt::mesh::service_mailbox_record_t> received_push;
    ASSERT_TRUE (wire.pump_both (5s, [&] {
        if (received_push)
            return true;
        auto claim = wire.session_node->mailbox ().try_claim_owner (
          rt::mesh::service_mailbox_domain_t::application, "bound-session:wire-actor", 1,
          1024 * 1024);
        if (!claim || claim->records.empty ())
            return false;
        received_push = wire.session_node->mailbox ().take ({claim, 0});
        (void) wire.session_node->mailbox ().release (*claim);
        return true;
    }));
    ASSERT_TRUE (received_push.has_value ());
    EXPECT_EQ (fifo_reservations.load (std::memory_order_acquire), 0);
    auto *push = received_push->application.bound_session_push ();
    ASSERT_NE (push, nullptr);
    EXPECT_EQ (push->outbound_ticket, nullptr);
    wire.session_node->set_bound_session_outbound_order ({});
}

TEST (BoundSessionReplyOrderTest, WireReplyRelayValidatesRouteAndReservesSlotAtReceiveTime)
{
    namespace proto = zlink::framework::runtime::protocol;
    namespace foundation = zlink::framework::runtime::foundation;
    namespace stateful = zlink::framework::runtime::stateful;
    wire_pair_fixture_t wire;
    ASSERT_NO_FATAL_FAILURE (wire.start ());

    const auto owner_rid = zlink::routing_id_t::from ("wire-bs-session");
    const auto client_rid = zlink::routing_id_t::from ("client-a");
    stateful::stream_session_registry_t registry (
      [] (const std::string &) -> std::optional<stateful::object_ref_t> { return std::nullopt; });
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "wire-actor", 7, 1, "wire-bs-mesh", "wire-bs-actor"};
    const auto connection = registry.open (client_rid.to_hex (), {}, owner_rid, 101);
    const auto [bind_error, binding] = registry.bind_remote (connection, actor, 202, 1, {}, 55);
    ASSERT_EQ (bind_error, stateful::stateful_error_t::none);

    wire.session_node->set_bound_session_outbound_order (
      rt::mesh::raw_mesh_node_owner_t::bound_session_outbound_order_t{
        [&] (const std::string &id, std::uint64_t obj_gen, std::uint64_t bind_gen) {
            return registry.reserve_outbound_slot (id, obj_gen, bind_gen);
        },
        [&] (const std::string &id, std::uint64_t obj_gen, std::uint64_t bind_gen,
             std::function<void ()> on_ready) {
            return registry.reserve_outbound_turn (id, obj_gen, bind_gen, std::move (on_ready));
        }});

    std::atomic_bool done{false};
    std::string got_body;
    const proto::wire_operation_id_t op{101, 1006};
    auto received_req = wire.send_and_claim_request (
      op, 6, "req-relay", 5s,
      foundation::completion_sink_t::with_reply (
        [&] (foundation::operation_terminal_t terminal, foundation::completion_payload_t payload) {
            if (terminal == foundation::operation_terminal_t::completed) {
                if (const auto *app = payload.application (); app && app->service_frame ())
                    got_body = app->service_frame ()->to_string ();
            }
            done.store (true, std::memory_order_release);
        }));
    ASSERT_TRUE (received_req.has_value ());
    ASSERT_TRUE (received_req->correlation.has_value ());
    const auto reply_route_id = *received_req->correlation;

    // A mismatched reply_route_id must fail without consuming the pending bound-session request.
    proto::reply_relay_t wrong_relay{};
    wrong_relay.operation = op;
    wrong_relay.reply_route_id = reply_route_id + 9999;
    wrong_relay.terminal_result = proto::pb::REQUEST_TERMINAL_RESULT_OK;
    EXPECT_FALSE (wire.session_node->complete_relocated_request (
      wrong_relay, wire_pair_fixture_t::make_rep_payload ("wrong-route")));
    EXPECT_FALSE (done.load (std::memory_order_acquire));

    // Send 33 (ReplyRelay) followed immediately by reliable 36 (BoundSessionSend) on the wire.
    proto::reply_relay_t relay{};
    relay.relocation = proto::relocation_id_t{1, 2};
    relay.target_attempt_generation = 1;
    relay.participant_id = 1;
    relay.sequence = 1;
    relay.coordinator = proto::relocation_coordinator_fence_t{
      "coord", 1, wire.actor_bytes,
      wire.actor_node->topology ().local_descriptor ().lifecycle_generation, "1"};
    relay.operation = op;
    relay.reply_route_id = reply_route_id;
    relay.terminal_result = proto::pb::REQUEST_TERMINAL_RESULT_OK;
    ASSERT_TRUE (wire.actor_node
                   ->send_reply_relay (wire.session_bytes, relay,
                                       wire_pair_fixture_t::make_rep_payload ("reply-relay"))
                   .result ()
                   .value ());
    proto::bound_session_send_t reliable_send{wire.target_fence, 55, std::nullopt};
    ASSERT_EQ (wire.actor_node
                 ->send_bound_session_result (
                   wire.session_bytes, reliable_send,
                   wire_pair_fixture_t::make_push_payload (R"({"seq":2,"tag":"r"})"))
                 .result ()
                 .value (),
               zlink::submit_result_t::ok);

    // Receive both records from the wire: 33 holds the front slot, 36 waits behind 33.
    std::optional<rt::mesh::service_mailbox_record_t> received_relay;
    std::optional<rt::mesh::service_mailbox_record_t> received_push;
    const auto infra_owner = rt::mesh::raw_mesh_node_owner_t::owner_key (wire.session_bytes);
    ASSERT_TRUE (wire.pump_both (5s, [&] {
        if (!received_relay) {
            auto claim = wire.session_node->mailbox ().try_claim_owner (
              rt::mesh::service_mailbox_domain_t::infrastructure, infra_owner, 1, 1024 * 1024);
            if (claim && !claim->records.empty ()) {
                received_relay = wire.session_node->mailbox ().take ({claim, 0});
                (void) wire.session_node->mailbox ().release (*claim);
            }
        }
        if (!received_push) {
            auto claim = wire.session_node->mailbox ().try_claim_owner (
              rt::mesh::service_mailbox_domain_t::application, "bound-session:wire-actor", 1,
              1024 * 1024);
            if (claim && !claim->records.empty ()) {
                received_push = wire.session_node->mailbox ().take ({claim, 0});
                (void) wire.session_node->mailbox ().release (*claim);
            }
        }
        return received_relay.has_value () && received_push.has_value ();
    }));

    ASSERT_TRUE (received_relay->outbound_ready.has_value ());
    EXPECT_TRUE (received_relay->outbound_ready->await_ready ());
    ASSERT_NE (received_relay->outbound_ticket, nullptr);

    auto *push = received_push->application.bound_session_push ();
    ASSERT_NE (push, nullptr);
    ASSERT_TRUE (push->outbound_ready.has_value ());
    EXPECT_FALSE (push->outbound_ready->await_ready ());

    // Completing 33 with its pre-reserved ticket delivers the reply synchronously and unblocks 36.
    EXPECT_TRUE (wire.session_node->complete_relocated_request (
      relay, wire_pair_fixture_t::make_rep_payload ("reply-relay"),
      std::move (received_relay->outbound_ticket)));
    ASSERT_TRUE (wire.pump_both (2s, [&] { return done.load (std::memory_order_acquire); }));
    EXPECT_EQ (got_body, "reply-relay");
    EXPECT_TRUE (push->outbound_ready->await_ready ());
    push->outbound_ticket.reset ();
    wire.session_node->set_bound_session_outbound_order ({});
}

} // namespace
} // namespace zlink::framework::test::bound_session_reply_order
