/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/host_lifecycle_wait.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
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

struct bind_actor_request_t
{
    static constexpr const char *packet_name = "BindActor";
    std::string actor_id;
};

struct bind_actor_reply_t
{
    static constexpr const char *packet_name = "BindActorReply";
    std::string actor_id;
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

template <>
struct zlink::json::dto_traits<
  zlink::framework::test::bound_session_reply_order::bind_actor_request_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field (
      "actor_id",
      &zlink::framework::test::bound_session_reply_order::bind_actor_request_t::actor_id)};
};

template <>
struct zlink::json::dto_traits<
  zlink::framework::test::bound_session_reply_order::bind_actor_reply_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field (
      "actor_id",
      &zlink::framework::test::bound_session_reply_order::bind_actor_reply_t::actor_id)};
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
    int relay_requests_entered = 0;
    int bindings_completed = 0;
    bool concurrent_relay = false;
    std::shared_ptr<fw::task_t<void>> detached_close;
    std::vector<std::shared_ptr<fw::task_t<void>>> concurrent_relays;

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

fw::task_t<void> run_concurrent_relay (fw::stream_t stream,
                                       fw::session_actor_t actor,
                                       std::string packet_name,
                                       fw::message_t payload_copy)
{
    try {
        const auto reply = co_await actor.relay_request (packet_name, payload_copy).async ();
        co_await stream.reply_packet (reply).async ();
    }
    catch (...) {
    }
    co_return;
}

class relay_session_t final : public fw::packet_stream_session_t
{
  public:
    relay_session_t (fw::actor_manager_t &actors, std::shared_ptr<observation_t> obs) :
        _actors (actors), _obs (std::move (obs))
    {
    }

    fw::task_t<void> on_connected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }

    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &dispatch,
                                const fw::message_t &payload) override
    {
        if (dispatch.packet_name == bind_actor_request_t::packet_name) {
            const auto req = payload.decode<bind_actor_request_t> ();
            const auto ensured =
              co_await _actors.get_or_create (fw::actor_id_t (req.actor_id), actor_type)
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
            co_await stream.reply_packet (fw::message_t::from (bind_actor_reply_t{req.actor_id}))
              .async ();
            co_return;
        }
        if (dispatch.actor) {
            if (dispatch.can_reply) {
                const auto reply = co_await dispatch.actor
                                     ->relay_request (std::string (dispatch.packet_name), payload)
                                     .async ();
                co_await stream.reply_packet (reply).async ();
            } else {
                co_await dispatch.actor->relay (std::string (dispatch.packet_name), payload);
            }
            co_return;
        }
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
            {
                std::lock_guard lock (_obs->mutex);
                ++_obs->bindings_completed;
            }
            _obs->changed.notify_all ();
        }
        if (dispatch.can_reply) {
            if (_obs->concurrent_relay) {
                auto task = std::make_shared<fw::task_t<void>> (run_concurrent_relay (
                  stream, bound.front (), std::string (dispatch.packet_name), payload));
                {
                    std::lock_guard lock (_obs->mutex);
                    _obs->concurrent_relays.push_back (std::move (task));
                    ++_obs->relay_requests_entered;
                }
                _obs->changed.notify_all ();
                co_return;
            }
            {
                std::lock_guard lock (_obs->mutex);
                ++_obs->relay_requests_entered;
            }
            _obs->changed.notify_all ();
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
    std::shared_ptr<observation_t> _obs;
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
        if (req.mode == "push_wait_then_reply") {
            co_await actor.context ()
              .bound_session ()
              .send (push_notice_t{req.seq, "in-turn-push"})
              .async ();
            {
                std::unique_lock lock (_obs->mutex);
                _obs->turn1_entered = true;
                _obs->changed.notify_all ();
                if (!_obs->changed.wait_for (lock, wait_budget,
                                             [&] { return _obs->release_turn1; }))
                    _obs->turn1_timed_out = true;
            }
            co_return step_reply_t{req.seq, "in-turn-reply"};
        }
        if (req.mode == "disconnect_no_await_then_reply") {
            auto close_task =
              std::make_shared<fw::task_t<void>> (actor.context ().bound_session ().disconnect ());
            {
                std::lock_guard lock (_obs->mutex);
                _obs->detached_close = close_task;
            }
            co_return step_reply_t{req.seq, "after-close-reply"};
        }
        if (req.mode == "wait_then_disconnect") {
            {
                std::unique_lock lock (_obs->mutex);
                _obs->turn1_entered = true;
                _obs->changed.notify_all ();
                if (!_obs->changed.wait_for (lock, wait_budget,
                                             [&] { return _obs->release_turn1; }))
                    _obs->turn1_timed_out = true;
            }
            co_await actor.context ().bound_session ().disconnect ();
            co_return step_reply_t{req.seq, "closed-reply"};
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
        if (req.mode == "push_wait_then_reply") {
            co_await actor.context ()
              .bound_session ()
              .send (push_notice_t{req.seq, "in-turn-push"})
              .async ();
            {
                std::unique_lock lock (_obs->mutex);
                _obs->turn1_entered = true;
                _obs->changed.notify_all ();
                if (!_obs->changed.wait_for (lock, wait_budget,
                                             [&] { return _obs->release_turn1; }))
                    _obs->turn1_timed_out = true;
            }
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
              [obs = obs] (fw::service_provider_t &provider) {
                  return std::make_unique<relay_session_t> (
                    provider.get_required<fw::actor_manager_t> (), obs);
              },
              fw::service_lifetime_t::scoped);
            auto &options = session_host.app.add_zlink_framework ();
            options.configure_locations ().route_cache_max_age = 0ms;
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

namespace stateful = zlink::framework::runtime::stateful;
namespace proto = zlink::framework::runtime::protocol;

struct BoundCloseOrderTest : testing::Test
{
    zlink::framework::completion_owner_t completion_owner;
    const zlink::routing_id_t owner_rid = zlink::routing_id_t::from ("order-reg-owner");
    const zlink::routing_id_t actor_rid = zlink::routing_id_t::from ("order-reg-actor");
    const zlink::routing_id_t client_rid = zlink::routing_id_t::from ("order-reg-client");
    stateful::stream_session_registry_t registry{
      [] (const std::string &) -> std::optional<stateful::object_ref_t> { return std::nullopt; }};
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "order-actor", 7, 13, mesh_name, actor_rid.to_string ()};
    std::atomic_int closes{0};
    const stateful::stream_connection_t connection =
      registry.open (client_rid.to_hex (), {}, owner_rid, 11, [&] () -> fw::task_t<void> {
          closes.fetch_add (1, std::memory_order_release);
          co_return;
      });
    stateful::stream_binding_t binding;

    void SetUp () override
    {
        const auto [error, current] = registry.bind_remote (connection, actor, 11, 19);
        ASSERT_EQ (error, stateful::stateful_error_t::none);
        binding = current;
    }

    auto admit (std::function<bool ()> pending = [] { return true; })
    {
        const proto::retired_bound_session_route_fence_t fence{
          owner_rid.to_bytes (),     11, "session-owner", 23, client_rid.to_bytes (),
          binding.binding_generation};
        const proto::bound_session_close_t close{0, actor.key, actor.object_generation, fence};
        return registry.admit_close_current (close, fence, std::move (pending)).result ();
    }
};

TEST_F (BoundCloseOrderTest, PushWaitsBehindCloseWithReservedTurn)
{
    std::atomic_int pushes{0};
    const auto push = [&] (const stateful::stream_binding_t &,
                           stateful::stream_push_diagnostics_t *) -> fw::task_t<void> {
        EXPECT_EQ (closes.load (), pushes.fetch_add (1));
        co_return;
    };
    const fw::dispatch_options_t dispatch{};
    const auto send = [&] {
        return registry.submit_outbound (actor.key, actor.object_generation,
                                         binding.binding_generation, dispatch, push);
    };
    auto before = send ().result ();
    ASSERT_TRUE (before && before.value ());
    auto [ready, ticket] = registry.reserve_outbound_slot (actor.key, actor.object_generation,
                                                           binding.binding_generation);
    ASSERT_TRUE (ready.await_ready ());
    ASSERT_TRUE (ticket);
    auto handle = admit ();
    ASSERT_TRUE (handle);
    auto pending = std::move (*handle.value ());
    EXPECT_FALSE (pending.await_ready ());
    auto after = send ();
    EXPECT_FALSE (after.await_ready ());
    EXPECT_EQ (pushes.load (), 1);
    ticket.reset ();
    auto closed = pending.result_for (2s);
    EXPECT_TRUE (closed && *closed);
    auto sent = after.result_for (2s);
    ASSERT_TRUE (sent && *sent && sent->value ());
    EXPECT_EQ (pushes.load (), 2);
}

TEST_F (BoundCloseOrderTest, HandlerCanAwaitPushBeforeCompletingIngressAfterClose)
{
    const auto [error, request] = registry.admit_inbound (binding);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    ASSERT_TRUE (request);
    auto handle = admit ();
    ASSERT_TRUE (handle);
    auto close = std::move (*handle.value ());
    const fw::dispatch_options_t dispatch{};
    const auto push = [] (const stateful::stream_binding_t &,
                          stateful::stream_push_diagnostics_t *) -> fw::task_t<void> { co_return; };
    auto handler = [&] () -> fw::task_t<void> {
        const auto sent = co_await registry.submit_outbound (
          actor.key, actor.object_generation, binding.binding_generation, dispatch, push);
        EXPECT_TRUE (sent);
        EXPECT_EQ (closes.load (), 0);
        auto [ready, reply_ticket] = registry.reserve_outbound_slot (
          actor.key, actor.object_generation, binding.binding_generation);
        EXPECT_TRUE (ready.await_ready ());
        EXPECT_EQ (registry.complete_inbound (*request), stateful::stateful_error_t::none);
        EXPECT_EQ (closes.load (), 0);
        reply_ticket.reset ();
    };
    auto reply = handler ();
    const auto done = reply.result_for (2s);
    if (!done)
        (void) registry.complete_inbound (*request);
    EXPECT_TRUE (done && *done);
    const auto closed = close.result_for (2s);
    EXPECT_TRUE (closed && *closed);
}

TEST_F (BoundCloseOrderTest, QueuedCloseStopsNewIngressBehindReliablePush)
{
    auto [push_ready, push_ticket] = registry.reserve_outbound_slot (
      actor.key, actor.object_generation, binding.binding_generation);
    ASSERT_TRUE (push_ready.await_ready ());
    ASSERT_TRUE (push_ticket);
    auto handle = admit ();
    ASSERT_TRUE (handle);
    auto pending = std::move (*handle.value ());
    EXPECT_FALSE (pending.await_ready ());
    EXPECT_EQ (closes.load (), 0);

    // An accepted request would need a reply turn behind the close that waits for it.
    const auto [error, late] = registry.admit_inbound (binding);
    EXPECT_EQ (error, stateful::stateful_error_t::conflict);
    EXPECT_FALSE (late);
    if (late)
        (void) registry.complete_inbound (*late);

    push_ticket.reset ();
    const auto result = pending.result_for (2s);
    EXPECT_TRUE (result && *result);
    EXPECT_EQ (closes.load (), 1);
}

TEST_F (BoundCloseOrderTest, BarrierCannotRetainNewRelayAfterCloseAdmission)
{
    auto [ready, push] = registry.reserve_outbound_slot (actor.key, actor.object_generation,
                                                         binding.binding_generation);
    ASSERT_TRUE (ready.await_ready ());
    auto handle = admit ();
    ASSERT_TRUE (handle);
    const auto [error, barrier] = registry.try_seal_actor (actor);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    bool retained = false;
    const auto [status, dispatch] = registry.admit_inbound (
      connection.connection_id, binding.binding_generation, actor.key, 1, 0ms, [&] {
          retained = true;
          return stateful::stream_relay_delivery_t{};
      });
    EXPECT_EQ (status, stateful::stateful_error_t::conflict);
    EXPECT_FALSE (dispatch);
    EXPECT_FALSE (retained);
    (void) registry.abort_barrier (barrier);
    push.reset ();
    const auto result = handle.value ()->result_for (2s);
    EXPECT_TRUE (result && *result);
}

TEST_F (BoundCloseOrderTest, CloseDrainsOnlyPreviouslyAcceptedRequestsBeforeTakingItsTurn)
{
    const auto [error, first] = registry.admit_inbound (binding);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    ASSERT_TRUE (first);
    auto handle = admit ();
    ASSERT_TRUE (handle);
    auto pending = std::move (*handle.value ());
    for (int i = 0; i < 8; ++i) {
        const auto [status, late] = registry.admit_inbound (binding);
        EXPECT_EQ (status, stateful::stateful_error_t::conflict);
        if (late)
            (void) registry.complete_inbound (*late);
    }
    auto [ready, reply] = registry.reserve_outbound_slot (actor.key, actor.object_generation,
                                                          binding.binding_generation);
    EXPECT_TRUE (ready.await_ready ());
    EXPECT_EQ (closes.load (), 0);
    reply.reset ();
    EXPECT_EQ (registry.complete_inbound (*first), stateful::stateful_error_t::none);
    const auto result = pending.result_for (2s);
    EXPECT_TRUE (result && *result);
    EXPECT_EQ (closes.load (), 1);
}

TEST_F (BoundCloseOrderTest, ExpiredCloseReopensOnlyItsOwnBinding)
{
    auto [ready, push] = registry.reserve_outbound_slot (actor.key, actor.object_generation,
                                                         binding.binding_generation);
    ASSERT_TRUE (ready.await_ready ());
    std::atomic_bool live{true};
    auto handle = admit ([&] { return live.load (); });
    ASSERT_TRUE (handle);
    auto pending = std::move (*handle.value ());

    const fw::dispatch_options_t dispatch{};
    std::vector<int> order;
    const auto send = [&] (int id) {
        return [&, id] (const stateful::stream_binding_t &,
                        stateful::stream_push_diagnostics_t *) -> fw::task_t<void> {
            order.push_back (id);
            co_return;
        };
    };
    const auto one = send (1);
    const auto two = send (2);
    auto first = registry.submit_outbound (actor.key, actor.object_generation,
                                           binding.binding_generation, dispatch, one);
    auto second = registry.submit_outbound (actor.key, actor.object_generation,
                                            binding.binding_generation, dispatch, two);
    EXPECT_TRUE (order.empty ());
    live.store (false);
    push.reset ();
    const auto result = pending.result_for (2s);
    ASSERT_TRUE (result);
    EXPECT_FALSE (*result);
    auto sent_one = first.result_for (2s);
    auto sent_two = second.result_for (2s);
    ASSERT_TRUE (sent_one && *sent_one && sent_one->value ());
    ASSERT_TRUE (sent_two && *sent_two && sent_two->value ());
    EXPECT_EQ (order, (std::vector<int>{1, 2}));
    EXPECT_EQ (closes.load (), 0);
    const auto [error, resumed] = registry.admit_inbound (binding);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    ASSERT_TRUE (resumed);
    (void) registry.complete_inbound (*resumed);
}

TEST_F (BoundCloseOrderTest, SecondCloseKeepsItsTurnWhenFirstExpires)
{
    auto [ready, push] = registry.reserve_outbound_slot (actor.key, actor.object_generation,
                                                         binding.binding_generation);
    ASSERT_TRUE (ready.await_ready ());
    std::atomic_bool live{true};
    auto first = admit ([&] { return live.load (); });
    ASSERT_TRUE (first);
    auto [next, later_push] = registry.reserve_outbound_slot (actor.key, actor.object_generation,
                                                              binding.binding_generation);
    auto second = admit ();
    ASSERT_TRUE (second);
    live.store (false);
    push.reset ();
    const auto failed = first.value ()->result_for (2s);
    ASSERT_TRUE (failed && !*failed);
    EXPECT_TRUE (next.await_ready ());
    EXPECT_EQ (registry.admit_inbound (binding).first, stateful::stateful_error_t::conflict);
    EXPECT_EQ (closes.load (), 0);
    later_push.reset ();
    const auto result = second.value ()->result_for (2s);
    EXPECT_TRUE (result && *result);
    EXPECT_EQ (closes.load (), 1);
}

TEST_F (BoundCloseOrderTest, ExpiryWhileDrainingLeavesOtherAcceptedRequestsLive)
{
    const auto [first_error, first] = registry.admit_inbound (binding);
    const auto [second_error, second] = registry.admit_inbound (binding);
    ASSERT_EQ (first_error, stateful::stateful_error_t::none);
    ASSERT_EQ (second_error, stateful::stateful_error_t::none);
    ASSERT_TRUE (first && second);
    std::atomic_bool live{true};
    auto handle = admit ([&] { return live.load (); });
    ASSERT_TRUE (handle);
    live.store (false);
    ASSERT_EQ (registry.complete_inbound (*first), stateful::stateful_error_t::none);
    const auto result = handle.value ()->result_for (2s);
    ASSERT_TRUE (result);
    EXPECT_FALSE (*result);
    EXPECT_EQ (closes.load (), 0);
    const auto [error, resumed] = registry.admit_inbound (binding);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    ASSERT_TRUE (resumed);
    EXPECT_EQ (registry.complete_inbound (*second), stateful::stateful_error_t::none);
    EXPECT_EQ (registry.complete_inbound (*resumed), stateful::stateful_error_t::none);
}

TEST_F (BoundCloseOrderTest, ReplacedBindingKeepsItsOwnCloseGate)
{
    auto [ready, push] = registry.reserve_outbound_slot (actor.key, actor.object_generation,
                                                         binding.binding_generation);
    ASSERT_TRUE (ready.await_ready ());
    auto old = admit ();
    ASSERT_TRUE (old);
    const fw::dispatch_options_t dispatch{};
    const auto send = [] (const stateful::stream_binding_t &,
                          stateful::stream_push_diagnostics_t *) -> fw::task_t<void> {
        ADD_FAILURE () << "A retired push must not reach the replacement binding";
        co_return;
    };
    auto held = registry.submit_outbound (actor.key, actor.object_generation,
                                          binding.binding_generation, dispatch, send);
    EXPECT_FALSE (held.await_ready ());
    const auto [error, replacement] =
      registry.bind_remote (connection, actor, 11, 19, {}, binding.binding_generation + 1);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    auto stale = held.result_for (2s);
    ASSERT_TRUE (stale && *stale);
    EXPECT_FALSE (stale->value ());
    binding = replacement;
    auto current = admit ();
    ASSERT_TRUE (current);
    push.reset ();
    const auto expired = old.value ()->result_for (2s);
    ASSERT_TRUE (expired);
    EXPECT_FALSE (*expired);
    EXPECT_EQ (registry.admit_inbound (binding).first, stateful::stateful_error_t::conflict);
    const auto result = current.value ()->result_for (2s);
    EXPECT_TRUE (result && *result);
    EXPECT_EQ (closes.load (), 1);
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
        bool deferred = false;
        auto [reply_immediate, reply_ticket] =
          registry.reserve_reply_turn (actor.key, actor.object_generation,
                                       binding.binding_generation, [&] (auto, std::uint64_t) {
                                           deferred = true;
                                           return [] {};
                                       });
        ASSERT_TRUE (reply_immediate);
        EXPECT_FALSE (deferred);
        ASSERT_TRUE (reply_ticket);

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

        auto moved = std::move (reply_ticket);
        EXPECT_FALSE (reply_ticket);
        EXPECT_FALSE (push_ready.await_ready ());
        reply_ticket = std::move (moved);
        EXPECT_FALSE (moved);
        ASSERT_TRUE (reply_ticket);
        reply_ticket.reset ();
        EXPECT_FALSE (reply_ticket);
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

    bool send_and_await_sentinel (std::string_view tag)
    {
        const rt::protocol::bound_session_send_t send{target_fence, 55, std::nullopt};
        const auto submitted =
          actor_node
            ->send_bound_session_result (session_bytes, send, make_push_payload (std::string (tag)))
            .result ();
        EXPECT_TRUE (static_cast<bool> (submitted))
          << (submitted.error () ? submitted.error ()->what () : "unknown error");
        if (!submitted)
            return false;
        EXPECT_EQ (submitted.value (), zlink::submit_result_t::ok);
        if (submitted.value () != zlink::submit_result_t::ok)
            return false;
        bool received = false;
        const std::string expected_tag (tag);
        return pump_both (5s, [&] {
            if (received)
                return true;
            auto claim = session_node->mailbox ().try_claim_owner (
              rt::mesh::service_mailbox_domain_t::application, "bound-session:wire-actor", 1,
              1024 * 1024);
            if (!claim || claim->records.empty ())
                return false;
            auto record = session_node->mailbox ().take ({claim, 0});
            (void) session_node->mailbox ().release (*claim);
            if (record) {
                for (const auto &part : record->parts ()) {
                    if (part.to_string ().find (expected_tag) != std::string::npos) {
                        received = true;
                        return true;
                    }
                }
            }
            return false;
        });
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
    ASSERT_TRUE (wire.send_and_await_sentinel (R"({"seq":901,"tag":"sentinel-after-20"})"));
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
    ASSERT_TRUE (wire.send_and_await_sentinel (R"({"seq":902,"tag":"sentinel-after-bad-56"})"));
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
    ASSERT_TRUE (wire.send_and_await_sentinel (R"({"seq":903,"tag":"sentinel-after-dup-56"})"));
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
    ASSERT_TRUE (wire.send_and_await_sentinel (R"({"seq":904,"tag":"sentinel-after-late-20"})"));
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
             const stateful::deferred_reply_t &defer) {
            return registry.reserve_reply_turn (id, obj_gen, bind_gen, defer);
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
             const stateful::deferred_reply_t &defer) {
            return registry.reserve_reply_turn (id, obj_gen, bind_gen, defer);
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

TEST (BoundSessionReplyOrderTest, CloseWithoutAwaitInTurnDoesNotDeadlockReply)
{
    two_node_fixture_t fixture;
    ASSERT_NO_FATAL_FAILURE (fixture.start ());

    zlink::stream_connector::connector_options_t client_options;
    client_options.endpoint = fixture.stream_endpoint ();
    client_options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
    client_options.reconnect.enabled = false;
    auto connector = zlink::stream_connector::connector_factory_t::create (client_options);
    auto obs = fixture.obs;
    auto sub_disc = connector.on_disconnected ([obs] (auto) { obs->mark_disconnected (); });
    ASSERT_TRUE (connector.connect ());

    auto reply_promise =
      std::make_shared<std::promise<zlink::stream_connector::result_t<step_reply_t>>> ();
    auto reply_future = reply_promise->get_future ();
    connector.request (step_request_t{1, "disconnect_no_await_then_reply"})
      .timeout (wait_budget)
      .submit<step_reply_t> ([reply_promise] (auto response) mutable {
          reply_promise->set_value (std::move (response));
      });

    {
        std::unique_lock lock (obs->mutex);
        ASSERT_TRUE (obs->changed.wait_for (lock, 3s, [&] { return obs->disconnected; }));
    }
    ASSERT_EQ (reply_future.wait_for (3s), std::future_status::ready);
    const auto reply = reply_future.get ();
    if (reply)
        EXPECT_EQ (reply.value ().tag, "after-close-reply");
    else
        EXPECT_NE (reply.error ()->code, zlink::stream_connector::error_code_t::request_timeout);
    std::shared_ptr<fw::task_t<void>> detached_close;
    {
        std::lock_guard lock (obs->mutex);
        detached_close = obs->detached_close;
    }
    ASSERT_NE (detached_close, nullptr);
    EXPECT_TRUE (static_cast<bool> (detached_close->result ()));
    (void) connector.close ();
}

TEST (BoundSessionReplyOrderTest, CloseWithQueuedSecondRequestDoesNotDeadlock)
{
    two_node_fixture_t fixture;
    fixture.obs->concurrent_relay = true;
    ASSERT_NO_FATAL_FAILURE (fixture.start ());

    zlink::stream_connector::connector_options_t client_options;
    client_options.endpoint = fixture.stream_endpoint ();
    client_options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
    client_options.reconnect.enabled = false;
    auto connector = zlink::stream_connector::connector_factory_t::create (client_options);
    auto obs = fixture.obs;
    auto sub_disc = connector.on_disconnected ([obs] (auto) { obs->mark_disconnected (); });
    ASSERT_TRUE (connector.connect ());

    auto req1_promise =
      std::make_shared<std::promise<zlink::stream_connector::result_t<step_reply_t>>> ();
    auto req1_future = req1_promise->get_future ();
    connector.request (step_request_t{1, "wait_then_disconnect"})
      .timeout (wait_budget)
      .submit<step_reply_t> (
        [req1_promise] (auto response) mutable { req1_promise->set_value (std::move (response)); });

    {
        std::unique_lock lock (obs->mutex);
        ASSERT_TRUE (obs->changed.wait_for (lock, wait_budget, [&] { return obs->turn1_entered; }));
    }

    // Queue a second request on the same bound Session so ingress_drain->active holds it.
    auto req2_promise =
      std::make_shared<std::promise<zlink::stream_connector::result_t<step_reply_t>>> ();
    auto req2_future = req2_promise->get_future ();
    connector.request (step_request_t{2, "push_then_reply"})
      .timeout (wait_budget)
      .submit<step_reply_t> (
        [req2_promise] (auto response) mutable { req2_promise->set_value (std::move (response)); });

    {
        std::unique_lock lock (obs->mutex);
        ASSERT_TRUE (obs->changed.wait_for (lock, wait_budget,
                                            [&] { return obs->relay_requests_entered >= 2; }));
        obs->release_turn1 = true;
    }
    obs->changed.notify_all ();

    {
        std::unique_lock lock (obs->mutex);
        ASSERT_TRUE (obs->changed.wait_for (lock, 3s, [&] { return obs->disconnected; }));
    }
    ASSERT_EQ (req1_future.wait_for (3s), std::future_status::ready);
    ASSERT_EQ (req2_future.wait_for (3s), std::future_status::ready);
    const auto req1_reply = req1_future.get ();
    const auto req2_reply = req2_future.get ();
    if (!req1_reply)
        EXPECT_NE (req1_reply.error ()->code,
                   zlink::stream_connector::error_code_t::request_timeout);
    if (!req2_reply)
        EXPECT_NE (req2_reply.error ()->code,
                   zlink::stream_connector::error_code_t::request_timeout);
    std::vector<std::shared_ptr<fw::task_t<void>>> relays;
    {
        std::lock_guard lock (obs->mutex);
        relays = std::move (obs->concurrent_relays);
    }
    for (auto &relay : relays)
        (void) relay->result ();
    (void) connector.close ();
}

TEST (BoundSessionReplyOrderTest, ReplyDuringRebindUsesAdmissionSessionOwner)
{
    two_node_fixture_t fixture;
    ASSERT_NO_FATAL_FAILURE (fixture.start ());

    auto make_client = [&] {
        zlink::stream_connector::connector_options_t client_options;
        client_options.endpoint = fixture.stream_endpoint ();
        client_options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
        client_options.reconnect.enabled = false;
        return zlink::stream_connector::connector_factory_t::create (client_options);
    };

    auto client1 = make_client ();
    auto client2 = make_client ();
    auto obs = fixture.obs;
    ASSERT_TRUE (client1.connect ());
    ASSERT_TRUE (client2.connect ());

    auto reply1_promise =
      std::make_shared<std::promise<zlink::stream_connector::result_t<step_reply_t>>> ();
    auto reply1_future = reply1_promise->get_future ();
    client1.request (step_request_t{1, "wait_then_reply"})
      .timeout (wait_budget)
      .submit<step_reply_t> ([reply1_promise] (auto response) mutable {
          reply1_promise->set_value (std::move (response));
      });

    {
        std::unique_lock lock (obs->mutex);
        ASSERT_TRUE (obs->changed.wait_for (lock, wait_budget, [&] { return obs->turn1_entered; }));
    }

    // Rebind the same Actor to client2 while client1's handler is still running.
    auto reply2_promise =
      std::make_shared<std::promise<zlink::stream_connector::result_t<step_reply_t>>> ();
    auto reply2_future = reply2_promise->get_future ();
    client2.request (step_request_t{2, "push_then_reply"})
      .timeout (wait_budget)
      .submit<step_reply_t> ([reply2_promise] (auto response) mutable {
          reply2_promise->set_value (std::move (response));
      });

    {
        std::unique_lock lock (obs->mutex);
        ASSERT_TRUE (
          obs->changed.wait_for (lock, wait_budget, [&] { return obs->bindings_completed >= 2; }));
        obs->release_turn1 = true;
    }
    obs->changed.notify_all ();

    // Client1 must still receive its admission-time reply even after the Actor rebound to client2.
    ASSERT_EQ (reply1_future.wait_for (wait_budget), std::future_status::ready);
    const auto response1 = reply1_future.get ();
    ASSERT_TRUE (static_cast<bool> (response1));
    EXPECT_EQ (response1.value ().seq, 1);
    EXPECT_EQ (response1.value ().tag, "entry-reply");

    ASSERT_EQ (reply2_future.wait_for (wait_budget), std::future_status::ready);
    const auto response2 = reply2_future.get ();
    ASSERT_TRUE (static_cast<bool> (response2));
    EXPECT_EQ (response2.value ().seq, 2);

    (void) client1.close ();
    (void) client2.close ();
}

TEST (BoundSessionReplyOrderTest, DoubleRelocatedActorBoundSessionRepliedDoesNotEmitFailureRelay)
{
    namespace proto = zlink::framework::runtime::protocol;
    namespace stateful = zlink::framework::runtime::stateful;
    wire_pair_fixture_t wire;
    ASSERT_NO_FATAL_FAILURE (wire.start ());

    stateful::stateful_object_runtime_t objects;
    objects.replace_placement_candidates ({{.mesh_name = "wire-bs-mesh",
                                            .node_id = "wire-bs-actor",
                                            .stable_types = {"actor"},
                                            .weight = 100,
                                            .active_capacity = 100,
                                            .active_count = 0,
                                            .pending_capacity = 100,
                                            .pending_count = 0}});
    const auto created = objects.begin_create ({.kind = stateful::object_kind_t::actor,
                                                .key = "wire-actor",
                                                .stable_type = "actor",
                                                .mesh_name = std::string ("wire-bs-mesh"),
                                                .creation_request = {},
                                                .exclusive = true,
                                                .instance_intent = false});
    ASSERT_EQ (created.status, stateful::create_status_t::reserved);
    ASSERT_EQ (objects.commit_create (created.attempt), stateful::stateful_error_t::none);
    const auto actor = created.object;
    stateful::raw_stateful_dispatch_t dispatch (
      objects, *wire.actor_node,
      [] (const stateful::accepted_record_authority_query_t &)
        -> fw::task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return std::nullopt;
      });

    const proto::wire_operation_id_t op{101, 2001};
    proto::actor_message_header_t header;
    header.operation = op;
    header.correlation = 77;
    header.target = wire.target_fence;
    header.target.object_generation = actor.object_generation;
    header.bound_session_source = proto::actor_message_header_t::bound_session_source_t{
      zlink::routing_id_t::from ("client-a").to_bytes (), 55, 11};
    proto::request_source_fence_t source{"wire-session-owner", 1, wire.session_bytes, 101};
    stateful::turn_record_t turn;
    turn.sequence = 1;
    turn.application_record = stateful::accepted_actor_record (
      header, source, wire_pair_fixture_t::make_req_payload ("double-reloc"), true);

    std::atomic_int terminal_calls{0};
    stateful::object_ref_t accepted_owner;
    const auto staged = dispatch
                          .stage_relocated (
                            actor, std::move (turn),
                            [&] (const std::optional<proto::application_payload_t> &) {
                                terminal_calls.fetch_add (1, std::memory_order_release);
                                return true;
                            },
                            nullptr, &accepted_owner)
                          .result ()
                          .value ();
    ASSERT_EQ (staged, stateful::stateful_error_t::none);
    ASSERT_EQ (objects.pending (accepted_owner, stateful::turn_domain_t::application), 1u);

    proto::reply_relay_t relay{};
    relay.operation = op;
    relay.reply_route_id = 77;
    relay.sequence = 1;
    relay.terminal_result = proto::pb::REQUEST_TERMINAL_RESULT_OK;
    relay.failure_code = proto::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED;

    // Intermediate relocated node (staged record with relocated_terminal and no reply_source)
    // receives 20(bound_session_replied) from the next target. It must retire cleanly without
    // invoking relocated_terminal(nullopt), which would emit an internal_failure ReplyRelay(33).
    const bool completed =
      dispatch.complete_relocated_source_async (accepted_owner, 1, relay, std::nullopt, true)
        .result ()
        .value ();
    EXPECT_TRUE (completed);
    EXPECT_EQ (terminal_calls.load (std::memory_order_acquire), 0);
    EXPECT_EQ (objects.pending (accepted_owner, stateful::turn_domain_t::application), 0u);
    EXPECT_FALSE (
      dispatch.complete_relocated_source_async (accepted_owner, 1, relay, std::nullopt, true)
        .result ()
        .value ());
}

TEST (BoundSessionReplyOrderTest, SameProcessActorRelocatedHopReceivesBoundSessionReply56)
{
    namespace proto = zlink::framework::runtime::protocol;
    namespace host = zlink::framework::runtime::host;
    namespace mesh = zlink::framework::runtime::mesh;
    namespace stateful = zlink::framework::runtime::stateful;

    auto make_host = [&] (const std::string &id, std::uint64_t gen) {
        mesh::raw_mesh_node_options_t mesh_options;
        mesh_options.descriptor.mesh_name = "same-proc-hop-mesh";
        mesh_options.descriptor.node_routing_id = zlink::routing_id_t::from (id).to_bytes ();
        mesh_options.descriptor.lifecycle_generation = gen;
        mesh_options.descriptor.descriptor_revision = 1;
        mesh_options.descriptor.advertised_endpoint = "tcp://127.0.0.1:0";
        mesh_options.descriptor.state = mesh::service_node_state_t::preparing;
        mesh_options.runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ();
        host::host_options_t options{std::move (mesh_options)};
        return std::make_shared<host::public_host_runtime_t> (std::move (options));
    };

    auto source = make_host ("same-proc-src", 101);
    auto target = make_host ("same-proc-dst", 202);

    constexpr std::uint64_t source_lease = 3;
    constexpr std::uint64_t target_lease = 5;
    constexpr std::uint64_t target_authority_generation = 2;
    const proto::request_source_fence_t source_fence{
      "hop-src-lease", source_lease, zlink::routing_id_t::from ("same-proc-src").to_bytes (), 101};
    source->configure_stateful_dispatch (
      [source_fence, source_lease] (const stateful::accepted_record_authority_query_t &)
        -> fw::task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return stateful::accepted_record_authority_t{source_fence, source_lease, nullptr};
      });

    source->objects ().replace_placement_candidates ({{.mesh_name = "same-proc-hop-mesh",
                                                       .node_id = "same-proc-src",
                                                       .stable_types = {"actor"},
                                                       .weight = 100,
                                                       .active_capacity = 100,
                                                       .active_count = 0,
                                                       .pending_capacity = 100,
                                                       .pending_count = 0}});
    source->start ();
    target->start ();
    const auto native_actor = source->create_actor ("actor", "hop-actor");
    const auto local_actor_ref = native_actor.ref ();
    const auto found_actor = source->objects ()
                               .find_async (stateful::object_kind_t::actor, "hop-actor")
                               .result ()
                               .value ();
    ASSERT_TRUE (found_actor.has_value ());
    const auto actor = *found_actor;
    const auto src_desc = source->transport ().topology ().local_descriptor ();
    const auto dst_desc = target->transport ().topology ().local_descriptor ();
    ASSERT_TRUE (source->transport ().connect_peer (target->transport ().endpoint (), dst_desc));

    const auto pump = [&] {
        (void) source->transport ().observe_routes ();
        (void) source->transport ().pump_one (std::chrono::steady_clock::now ()).result ().value ();
        (void) source->dispatch_ready ([] (auto &&...) {}).result ().value ();
        (void) target->transport ().observe_routes ();
        (void) target->transport ().pump_one (std::chrono::steady_clock::now ()).result ().value ();
    };
    const auto wait_until = [&] (const auto &predicate) {
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (std::chrono::steady_clock::now () < deadline) {
            if (predicate ())
                return true;
            pump ();
            std::this_thread::yield ();
        }
        return predicate ();
    };
    const auto peer_ready = [] (auto &node, const auto &peer) {
        const auto admitted = node.topology ().peer (peer.node_routing_id);
        return admitted && admitted->ready;
    };
    ASSERT_TRUE (wait_until ([&] {
        return peer_ready (source->transport (), dst_desc)
               && peer_ready (target->transport (), src_desc);
    }));

    // Seal the same-process Actor for relocation, enqueue a local bound-session ActorRequest while
    // sealed, then finalize cutover so product code forwards it via forward_accepted (hop=1) and
    // registers _bound_session_requests automatically.
    const auto sealed =
      source->objects ().try_seal_relocation_aggregate ({actor}).result ().value ();
    ASSERT_EQ (sealed.error, stateful::stateful_error_t::none);
    ASSERT_EQ (
      source->objects ().begin_relocation_boundary (sealed.seal.token, {}, source_fence).first,
      stateful::stateful_error_t::none);

    std::vector<zlink::message_t> parts;
    parts.push_back (zlink::message_t::from (std::string ("hop-req")));
    host::pending_operation_t operation;
    std::atomic_int local_completions{0};
    std::atomic_bool local_succeeded{false};
    std::string local_reply_body;
    operation.receiver = [&] (const fw::result_t<host::operation_completion_t> &res) {
        if (res) {
            local_succeeded.store (true, std::memory_order_release);
            if (!res.value ().parts.empty ())
                local_reply_body = res.value ().parts.front ().to_string ();
        }
        local_completions.fetch_add (1, std::memory_order_release);
    };
    const proto::actor_message_header_t::bound_session_source_t bs_src{
      zlink::routing_id_t::from ("client-a").to_bytes (), 55, 12};
    ASSERT_EQ (source
                 ->request_to_actor (local_actor_ref, parts, operation, 5s, {},
                                     actor.authority_owner_generation, source_lease, bs_src)
                 .result ()
                 .value (),
               zlink::submit_result_t::ok);

    ASSERT_EQ (source->objects ()
                 .finalize_relocation_cutover (sealed.seal.token,
                                               [&] (const auto &ref, const auto &turn) {
                                                   source->forward_relocation_application (
                                                     ref, turn, dst_desc.node_routing_id,
                                                     dst_desc.lifecycle_generation, target_lease,
                                                     5s, target_authority_generation);
                                               })
                 .result ()
                 .value (),
               stateful::stateful_error_t::none);

    // Target receives the forwarded hop (hop=1) over the mesh transport.
    std::optional<mesh::service_mailbox_record_t> received_hop;
    const auto target_actor_owner =
      mesh::service_mailbox_t::application_owner (rt::host::owner_kind_t::actor, actor.key);
    ASSERT_TRUE (wait_until ([&] {
        if (received_hop)
            return true;
        auto claim = target->transport ().mailbox ().try_claim_owner (
          mesh::service_mailbox_domain_t::application, target_actor_owner, 1, 1024 * 1024);
        if (!claim || claim->records.empty ())
            return false;
        received_hop = target->transport ().mailbox ().take ({claim, 0});
        (void) target->transport ().mailbox ().release (*claim);
        return true;
    }));
    const auto route = received_hop->application_route;
    ASSERT_NE (route, nullptr);
    const auto *hop_req = std::get_if<proto::actor_message_header_t> (&route->route);
    ASSERT_NE (hop_req, nullptr);
    EXPECT_EQ (hop_req->message_follow_hop_count, 1u);
    ASSERT_TRUE (hop_req->bound_session_source.has_value ());
    EXPECT_EQ (hop_req->bound_session_source->binding_generation, 55u);
    EXPECT_EQ (hop_req->bound_session_source->session_sequence, 12u);

    // Target sends BoundSessionReply(56) directly to Session host (source) and 20(replied) to hop.
    ASSERT_EQ (target->transport ()
                 .send_bound_session_reply_result (
                   src_desc.node_routing_id,
                   proto::bound_session_reply_t{hop_req->operation, 55, 12,
                                                proto::pb::REQUEST_TERMINAL_RESULT_OK,
                                                proto::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                   proto::application_payload_t::from_parts (
                     {zlink::message_t::from (std::string ("hop-reply-56"))}))
                 .result ()
                 .value (),
               zlink::submit_result_t::ok);
    ASSERT_TRUE (target->transport ().reply_bound_session_replied (*received_hop));

    ASSERT_TRUE (wait_until ([&] {
        return local_completions.load (std::memory_order_acquire) == 1
               && source->objects ().pending (actor, stateful::turn_domain_t::application) == 0u;
    }));
    EXPECT_TRUE (local_succeeded.load (std::memory_order_acquire));
    EXPECT_EQ (local_completions.load (std::memory_order_acquire), 1);
    EXPECT_EQ (local_reply_body, "hop-reply-56");

    source->close ();
    target->close ();
}

TEST (BoundSessionReplyOrderTest, OutboundOrderTicketReleaseDrainsLongChainIteratively)
{
    namespace stateful = zlink::framework::runtime::stateful;
    const auto owner_rid = zlink::routing_id_t::from ("iter-owner");
    const auto client_rid = zlink::routing_id_t::from ("iter-client");
    stateful::stream_session_registry_t registry (
      [] (const std::string &) -> std::optional<stateful::object_ref_t> { return std::nullopt; });
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "iter-actor", 1, 1, "iter-mesh", "iter-node"};
    const auto connection = registry.open (client_rid.to_hex (), {}, owner_rid, 1);
    const auto [bind_error, binding] = registry.bind_remote (connection, actor, 2, 1, {}, 1);
    ASSERT_EQ (bind_error, stateful::stateful_error_t::none);

    constexpr int chain_length = 2000;
    std::vector<std::shared_ptr<void>> tickets (chain_length);
    int depth = 0;
    int max_depth = 0;
    int drained = 0;

    auto [first_immediate, first_ticket] = registry.reserve_outbound_turn (
      actor.key, actor.object_generation, binding.binding_generation, {});
    ASSERT_TRUE (first_immediate);
    tickets[0] = std::move (first_ticket);

    for (int i = 1; i < chain_length; ++i) {
        auto [immediate, ticket] = registry.reserve_outbound_turn (
          actor.key, actor.object_generation, binding.binding_generation, [&, i] {
              ++depth;
              if (depth > max_depth)
                  max_depth = depth;
              EXPECT_EQ (drained, i - 1);
              ++drained;
              tickets[static_cast<std::size_t> (i)].reset ();
              --depth;
          });
        ASSERT_FALSE (immediate);
        tickets[static_cast<std::size_t> (i)] = std::move (ticket);
    }

    tickets[0].reset ();
    EXPECT_EQ (drained, chain_length - 1);
    EXPECT_EQ (max_depth, 1);
}

TEST (BoundSessionDestroyUnboundTest, Unbound57OrdersAfterPriorTurnWithoutClosingStream)
{
    namespace proto = zlink::framework::runtime::protocol;
    namespace stateful = zlink::framework::runtime::stateful;

    const auto owner_rid = zlink::routing_id_t::from ("unbound-owner");
    const auto client_rid = zlink::routing_id_t::from ("unbound-client");
    stateful::stream_session_registry_t registry (
      [] (const std::string &) -> std::optional<stateful::object_ref_t> { return std::nullopt; });
    std::atomic_int physical_closes{0};
    const auto connection = registry.open (
      client_rid.to_hex (), {}, owner_rid, 1, [&] () -> zlink::framework::task_t<void> {
          physical_closes.fetch_add (1, std::memory_order_acq_rel);
          co_return;
      });
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "destroy-actor", 2, 1, "mesh", "actor-node"};
    const auto [bind_error, binding] = registry.bind_remote (connection, actor, 3, 1, {}, 7);
    ASSERT_EQ (bind_error, stateful::stateful_error_t::none);

    const proto::retired_bound_session_route_fence_t owner_fence{
      owner_rid.to_bytes (), 1, "owner-id", 10, {}, 0};
    const proto::retired_bound_session_route_fence_t session_fence{
      owner_rid.to_bytes (), 1, "owner-id", 10, client_rid.to_bytes (), 7};

    // Stale 57 (wrong object_generation / binding_generation / owner) must be silently ignored.
    int unbound_calls = 0;
    auto on_unbound = [&] (const stateful::stream_binding_t &) -> zlink::framework::task_t<void> {
        ++unbound_calls;
        co_return;
    };
    registry
      .admit_unbound_current (proto::bound_session_unbound_t{"destroy-actor", 1, session_fence},
                              owner_fence, on_unbound)
      .result ()
      .value ();
    auto stale_session = session_fence;
    stale_session.retired_binding_generation = 6;
    registry
      .admit_unbound_current (proto::bound_session_unbound_t{"destroy-actor", 2, stale_session},
                              owner_fence, on_unbound)
      .result ()
      .value ();
    auto wrong_owner = session_fence;
    wrong_owner.session_owner_lease_generation = 99;
    registry
      .admit_unbound_current (proto::bound_session_unbound_t{"destroy-actor", 2, wrong_owner},
                              owner_fence, on_unbound)
      .result ()
      .value ();
    EXPECT_EQ (unbound_calls, 0);
    EXPECT_TRUE (registry.current_binding ("destroy-actor").has_value ());

    // Reserve an earlier outbound turn (representing an in-flight push or reply), then admit 57.
    std::vector<std::string> order;
    auto [push_ready, push_ticket] = registry.reserve_outbound_turn (
      actor.key, actor.object_generation, binding.binding_generation, {});
    ASSERT_TRUE (push_ready);
    auto unbound_task = registry.admit_unbound_current (
      proto::bound_session_unbound_t{"destroy-actor", 2, session_fence}, owner_fence,
      [&] (const stateful::stream_binding_t &removed) -> zlink::framework::task_t<void> {
          EXPECT_EQ (removed.actor.key, "destroy-actor");
          EXPECT_EQ (removed.binding_generation, 7u);
          order.push_back ("unbound");
          co_return;
      });
    EXPECT_TRUE (order.empty ());
    EXPECT_TRUE (registry.current_binding ("destroy-actor").has_value ());

    order.push_back ("push");
    push_ticket.reset ();
    unbound_task.result ().value ();

    ASSERT_EQ (order.size (), 2u);
    EXPECT_EQ (order[0], "push");
    EXPECT_EQ (order[1], "unbound");
    EXPECT_FALSE (registry.current_binding ("destroy-actor").has_value ());
    EXPECT_EQ (physical_closes.load (std::memory_order_acquire), 0);
}

TEST (BoundSessionDestroyUnboundTest, Unbound57HoldsDuringPendingBindAndDropsOnBindFailure)
{
    namespace proto = zlink::framework::runtime::protocol;
    namespace stateful = zlink::framework::runtime::stateful;

    const auto owner_rid = zlink::routing_id_t::from ("pending-owner");
    const auto client_rid = zlink::routing_id_t::from ("pending-client");
    stateful::stream_session_registry_t registry (
      [] (const std::string &) -> std::optional<stateful::object_ref_t> { return std::nullopt; });
    const auto connection = registry.open (client_rid.to_hex (), {}, owner_rid, 1);
    const proto::retired_bound_session_route_fence_t owner_fence{
      owner_rid.to_bytes (), 1, "owner-id", 10, {}, 0};

    // Case 1: 57 arrives while bind is pending, then bind commits -> unbinds after commit.
    ASSERT_EQ (registry.begin_bind (connection, "pending-actor", 4, 11),
               stateful::stateful_error_t::none);
    const proto::retired_bound_session_route_fence_t session_fence_1{
      owner_rid.to_bytes (), 1, "owner-id", 10, client_rid.to_bytes (), 11};
    int unbound_committed = 0;
    auto held_commit = registry.admit_unbound_current (
      proto::bound_session_unbound_t{"pending-actor", 4, session_fence_1}, owner_fence,
      [&] (const stateful::stream_binding_t &) -> zlink::framework::task_t<void> {
          ++unbound_committed;
          co_return;
      });
    EXPECT_EQ (unbound_committed, 0);
    const stateful::object_ref_t actor1{
      stateful::object_kind_t::actor, "pending-actor", 4, 1, "mesh", "actor-node"};
    const auto [err1, bound1] = registry.bind_remote (connection, actor1, 2, 1, {}, 11);
    ASSERT_EQ (err1, stateful::stateful_error_t::none);
    held_commit.result ().value ();
    EXPECT_EQ (unbound_committed, 1);
    EXPECT_FALSE (registry.current_binding ("pending-actor").has_value ());

    // Case 2: 57 arrives while bind is pending, then bind fails -> 57 silently dropped.
    ASSERT_EQ (registry.begin_bind (connection, "failed-actor", 5, 12),
               stateful::stateful_error_t::none);
    const proto::retired_bound_session_route_fence_t session_fence_2{
      owner_rid.to_bytes (), 1, "owner-id", 10, client_rid.to_bytes (), 12};
    int unbound_failed = 0;
    auto held_fail = registry.admit_unbound_current (
      proto::bound_session_unbound_t{"failed-actor", 5, session_fence_2}, owner_fence,
      [&] (const stateful::stream_binding_t &) -> zlink::framework::task_t<void> {
          ++unbound_failed;
          co_return;
      });
    registry.cancel_bind (connection, "failed-actor", 12);
    held_fail.result ().value ();
    EXPECT_EQ (unbound_failed, 0);
}

TEST (BoundSessionDestroyUnboundTest, DestroyDrainsQueuedPushBeforeUnbound57AndRejectsPostDestroy)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;

    auto state = std::make_shared<actor_gateway_state_t> ();
    serializer_registry_t serializers;
    state->serializers = &serializers;
    actor_gateway_runtime_t gateway (state);
    const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("actor-node"), "player",
                                                 "drain-actor", 3, mesh_name);
    const auto session_owner = zlink::routing_id_t::from ("session-owner");
    const auto session_rid = zlink::routing_id_t::from ("session-rid");

    auto push_gate = std::make_shared<task_completion_source_t<void>> ();
    auto unbound_done = std::make_shared<task_completion_source_t<void>> ();
    std::vector<std::string> events;
    std::mutex events_mutex;
    auto record = [&] (std::string event) {
        std::lock_guard lock (events_mutex);
        events.push_back (std::move (event));
    };

    gateway.on_bound_session_send (
      [&, push_gate] (const actor_ref_t &, const actor_bound_session_route_t &,
                      const stream_header_t &, const zlink::message_t &,
                      std::optional<std::uint8_t>) -> task_t<result_t<void>> {
          record ("push-start");
          co_await push_gate->task ();
          record ("push-done");
          co_return result_t<void>::success ();
      });
    gateway.on_bound_session_unbound (
      [&, unbound_done] (actor_ref_t unbound_actor,
                         actor_bound_session_route_t route) -> task_t<bool> {
          EXPECT_EQ (unbound_actor.actor_id ().value (), "drain-actor");
          EXPECT_EQ (unbound_actor.object_generation (), 3u);
          EXPECT_EQ (route.binding_generation, 9u);
          record ("unbound-57");
          unbound_done->complete (result_t<void>::success ());
          co_return true;
      });

    state->sync ([&] {
        actor_record_t rec{actor};
        rec.bound = true;
        rec.bound_session_route = actor_bound_session_route_t{
          session_owner, session_rid, 3, 1, 1, 1, 9, 0, 0, true, "owner-id", 10};
        state->actors_by_id.emplace ("drain-actor", std::move (rec));
    });

    auto ctx = gateway.actor_context (actor);
    auto push_task = ctx.bound_session ().send (std::string ("hi")).async ();

    // Destroy while push is in flight: push must NOT be cancelled; 57 must queue behind it.
    ASSERT_TRUE (gateway.destroy_actor (actor));

    // Any push after destroy (after 57 is enqueued) must fail immediately without entering queue.
    auto post_destroy = ctx.bound_session ().send (std::string ("no")).async ();
    const auto post_result = post_destroy.result ();
    EXPECT_FALSE (post_result.has_value ());

    // Release the in-flight push; push finishes first, then 57 runs.
    push_gate->complete (result_t<void>::success ());
    ASSERT_TRUE (push_task.result ().has_value ());
    ASSERT_TRUE (unbound_done->task ().result ().has_value ());
    ASSERT_EQ (events.size (), 3u);
    EXPECT_EQ (events[0], "push-start");
    EXPECT_EQ (events[1], "push-done");
    EXPECT_EQ (events[2], "unbound-57");
}

TEST (BoundSessionDestroyUnboundTest, HostShutdownFailsDrainingQueueAndClearsUnboundTargets)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;

    auto state = std::make_shared<actor_gateway_state_t> ();
    serializer_registry_t serializers;
    state->serializers = &serializers;
    actor_gateway_runtime_t gateway (state);
    const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("actor-node"), "player",
                                                 "shutdown-actor", 1, mesh_name);
    const auto session_owner = zlink::routing_id_t::from ("session-owner");
    const auto session_rid = zlink::routing_id_t::from ("session-rid");

    auto blocked_gate = std::make_shared<task_completion_source_t<void>> ();
    gateway.on_bound_session_send (
      [blocked_gate] (const actor_ref_t &, const actor_bound_session_route_t &,
                      const stream_header_t &, const zlink::message_t &,
                      std::optional<std::uint8_t>) -> task_t<result_t<void>> {
          co_await blocked_gate->task ();
          co_return result_t<void>::success ();
      });
    gateway.on_bound_session_unbound (
      [] (actor_ref_t, actor_bound_session_route_t) -> task_t<bool> { co_return true; });

    state->sync ([&] {
        actor_record_t rec{actor};
        rec.bound = true;
        rec.bound_session_route = actor_bound_session_route_t{
          session_owner, session_rid, 1, 1, 1, 1, 5, 0, 0, true, "owner-id", 10};
        state->actors_by_id.emplace ("shutdown-actor", std::move (rec));
    });

    auto ctx = gateway.actor_context (actor);
    auto first = ctx.bound_session ().send (std::string ("1")).async ();
    auto second = ctx.bound_session ().send (std::string ("2")).async ();
    ASSERT_TRUE (gateway.destroy_actor (actor));

    gateway.stop_bound_session_sends ();
    const auto second_res = second.result ();
    ASSERT_FALSE (second_res.has_value ());
    EXPECT_EQ (second_res.error ()->kind (), framework_error_kind_t::shutting_down);
    blocked_gate->complete (result_t<void>::success ());
    (void) first.result ();
}

TEST (BoundSessionDestroyUnboundTest, RecreateRebindEmitsUnboundBeforeBoundWhen57WasLost)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;

    auto state = std::make_shared<actor_gateway_state_t> ();
    actor_gateway_runtime_t gateway (state);
    auto session_manager = gateway.manager ();
    zlink_builder_t builder;
    builder.stream ("recreate-rebind").bind ("tcp://127.0.0.1:0");
    auto runtime = stream_runtime_t::from (builder);
    auto stream = runtime.open_session ("recreate-rebind");
    session_actor_manager_access_t::attach (session_manager, stream);

    std::vector<std::string> control_packets;
    std::mutex control_mutex;
    runtime.attach_transport_writer (
      stream, [&] (const stream_header_t &header, const zlink::message_t &) -> task_t<void> {
          std::lock_guard lock (control_mutex);
          control_packets.emplace_back (header.packet_name ());
          co_return;
      });

    const auto gen1 = actor_ref_access_t::make (node_rid_t::from_string ("actor-node"), "player",
                                                "recreated", 1, mesh_name);
    const auto gen2 = actor_ref_access_t::make (node_rid_t::from_string ("actor-node"), "player",
                                                "recreated", 2, mesh_name);

    ASSERT_TRUE (session_manager.bind (gen1).async ().result ().has_value ());
    {
        std::lock_guard lock (control_mutex);
        control_packets.clear ();
    }

    // Bind new ObjectGeneration on the SAME Session without 57 having arrived for gen1.
    ASSERT_TRUE (session_manager.bind (gen2).async ().result ().has_value ());
    std::lock_guard lock (control_mutex);
    ASSERT_GE (control_packets.size (), 2u);
    EXPECT_EQ (control_packets[0], "$zlink.actor.unbound");
    EXPECT_EQ (control_packets[1], "$zlink.actor.bound");
}

TEST (BoundSessionDestroyUnboundTest, RepeatedCreateDestroyLeavesNoBoundSessionQueues)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;

    auto state = std::make_shared<actor_gateway_state_t> ();
    serializer_registry_t serializers;
    state->serializers = &serializers;
    actor_gateway_runtime_t gateway (state);
    const auto session_owner = zlink::routing_id_t::from ("session-owner");
    const auto session_rid = zlink::routing_id_t::from ("session-rid");

    std::shared_ptr<task_completion_source_t<void>> unbound_done;
    gateway.on_bound_session_unbound (
      [&] (actor_ref_t, actor_bound_session_route_t) -> task_t<bool> {
          unbound_done->complete (result_t<void>::success ());
          co_return true;
      });

    for (std::uint64_t i = 1; i <= 8; ++i) {
        unbound_done = std::make_shared<task_completion_source_t<void>> ();
        const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("actor-node"),
                                                     "player", "churn-actor", i, mesh_name);
        state->sync ([&] {
            actor_record_t rec{actor};
            rec.bound = true;
            rec.bound_session_route = actor_bound_session_route_t{
              session_owner, session_rid, i, 1, 1, 1, i, 0, 0, true, "owner-id", 10};
            state->actors_by_id.emplace ("churn-actor", std::move (rec));
        });
        ASSERT_TRUE (gateway.destroy_actor (actor));
        ASSERT_TRUE (unbound_done->task ().result ().has_value ());
    }

    const bool actor_and_sink_clean = state->sync (
      [&] { return state->actors_by_id.empty () && state->bound_session_sinks.empty (); });
    EXPECT_TRUE (actor_and_sink_clean);

    // on_bound_session_unbound runs on the blocking egress thread and completes
    // unbound_done before co_return true; the drain completion erases
    // pending_bound_session_sends immediately after that coroutine settles.
    bool queues_clean = false;
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (std::chrono::steady_clock::now () < deadline) {
        queues_clean = state->sync ([&] { return state->pending_bound_session_sends.empty (); });
        if (queues_clean)
            break;
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    EXPECT_TRUE (queues_clean);
}

TEST (BoundSessionDestroyUnboundTest, SessionTakeoverReleasesPreviousStream)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;

    auto state = std::make_shared<actor_gateway_state_t> ();
    actor_gateway_runtime_t gateway (state);
    zlink_builder_t builder;
    builder.stream ("takeover-stream").bind ("tcp://127.0.0.1:0");
    auto runtime = stream_runtime_t::from (builder);

    const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("actor-node"), "player",
                                                 "takeover-actor", 1, mesh_name);

    auto manager_2 = gateway.manager ();
    auto stream_2 = runtime.open_session ("takeover-stream");
    session_actor_manager_access_t::attach (manager_2, stream_2);
    runtime.attach_transport_writer (
      stream_2,
      [] (const stream_header_t &, const zlink::message_t &) -> task_t<void> { co_return; });

    std::weak_ptr<int> weak_old_stream;
    {
        auto manager_1 = gateway.manager ();
        auto stream_1 = runtime.open_session ("takeover-stream");
        auto stream_1_sentinel = std::make_shared<int> (1);
        weak_old_stream = stream_1_sentinel;
        session_actor_manager_access_t::attach (manager_1, stream_1);
        runtime.attach_transport_writer (
          stream_1,
          [stream_1_sentinel = std::move (stream_1_sentinel)] (
            const stream_header_t &, const zlink::message_t &) -> task_t<void> {
              (void) stream_1_sentinel;
              co_return;
          });
        ASSERT_TRUE (manager_1.bind (actor).async ().result ().has_value ());

        // Second Session takes over the same Actor while session 1 is still open.
        ASSERT_TRUE (manager_2.bind (actor).async ().result ().has_value ());

        // Drop the first Session's stream and manager while session 2 stays bound;
        // gateway must not retain stream_1.
        stream_1.close ();
    }
    EXPECT_TRUE (weak_old_stream.expired ());
    stream_2.close ();
}

TEST (BoundSessionDestroyUnboundTest,
      TwoNodeActorDestroyEmitsUnboundAfterPushAndReplyKeepingConnectionAndOtherActor)
{
    two_node_fixture_t fixture;
    ASSERT_NO_FATAL_FAILURE (fixture.start ());

    auto actor_services = fixture.actor_host.app.advanced ().services ().build_provider ();
    auto &actor_manager = actor_services.get_required<fw::actor_manager_t> ();
    const auto ensure_actor = [&] (const std::string &id) -> fw::actor_ref_t {
        const auto created = actor_manager.get_or_create (fw::actor_id_t (id), actor_type)
                               .in_mesh (mesh_name)
                               .async ()
                               .result ();
        if (!created)
            throw std::runtime_error ("get_or_create failed");
        return std::visit (
          [] (const auto &outcome) -> fw::actor_ref_t {
              if constexpr (requires { outcome.actor; })
                  return outcome.actor;
              else
                  throw std::runtime_error ("Actor creation rejected");
          },
          created.value ());
    };
    const auto actor1_ref = ensure_actor ("actor-1");
    (void) ensure_actor ("actor-2");

    struct two_node_events_t
    {
        std::mutex mutex;
        std::condition_variable cv;
        std::vector<std::string> events;
        int unbound_actor1_count = 0;
        bool disconnected = false;
    };
    auto state = std::make_shared<two_node_events_t> ();

    zlink::stream_connector::connector_options_t client_options;
    client_options.endpoint = fixture.stream_endpoint ();
    client_options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
    client_options.reconnect.enabled = false;
    auto connector = zlink::stream_connector::connector_factory_t::create (client_options);
    struct connector_close_guard_t
    {
        zlink::stream_connector::connector_t &conn;
        ~connector_close_guard_t () { conn.close (); }
    };
    const connector_close_guard_t close_guard{connector};

    auto sub_push = connector.on<push_notice_t> ([state] (const auto &message) {
        std::lock_guard lock (state->mutex);
        state->events.push_back ("push:" + message.actor_id.value_or (""));
        state->cv.notify_all ();
    });
    auto sub_unbound = connector.on_actor_unbound (
      [state] (const std::shared_ptr<zlink::stream_connector::actor_t> &actor) {
          std::lock_guard lock (state->mutex);
          state->events.push_back ("unbound:" + actor->actor_id ());
          if (actor->actor_id () == "actor-1")
              ++state->unbound_actor1_count;
          state->cv.notify_all ();
      });
    auto sub_disc = connector.on_disconnected ([state] (auto) {
        std::lock_guard lock (state->mutex);
        state->disconnected = true;
        state->cv.notify_all ();
    });

    ASSERT_TRUE (connector.connect ());

    const auto bind_on_session = [&] (const std::string &id) {
        auto done =
          std::make_shared<std::promise<zlink::stream_connector::result_t<bind_actor_reply_t>>> ();
        auto future = done->get_future ();
        connector.request (bind_actor_request_t{id})
          .timeout (wait_budget)
          .submit<bind_actor_reply_t> (
            [done] (auto response) mutable { done->set_value (std::move (response)); });
        const auto reply = future.get ();
        ASSERT_TRUE (static_cast<bool> (reply));
        EXPECT_EQ (reply.value ().actor_id, id);
    };
    ASSERT_NO_FATAL_FAILURE (bind_on_session ("actor-1"));
    ASSERT_NO_FATAL_FAILURE (bind_on_session ("actor-2"));

    ASSERT_TRUE (zlink::framework::test::host_lifecycle::wait_until (
      [&] { return connector.actor ("actor-1") && connector.actor ("actor-2"); }, wait_budget));
    auto actor1 = connector.actor ("actor-1");
    auto actor2 = connector.actor ("actor-2");
    ASSERT_NE (actor1, nullptr);
    ASSERT_NE (actor2, nullptr);

    {
        {
            std::lock_guard lock (fixture.obs->mutex);
            fixture.obs->turn1_entered = false;
            fixture.obs->release_turn1 = false;
            fixture.obs->turn1_timed_out = false;
        }
        auto reply_done =
          std::make_shared<std::promise<zlink::stream_connector::result_t<step_reply_t>>> ();
        auto reply_future = reply_done->get_future ();
        actor1->request (step_request_t{1, "push_wait_then_reply"})
          .timeout (wait_budget)
          .submit<step_reply_t> ([state, reply_done] (auto response) mutable {
              if (response) {
                  std::lock_guard lock (state->mutex);
                  state->events.push_back ("reply:actor-1");
                  state->cv.notify_all ();
              }
              reply_done->set_value (std::move (response));
          });

        {
            std::unique_lock lock (fixture.obs->mutex);
            ASSERT_TRUE (fixture.obs->changed.wait_for (
              lock, wait_budget, [&] { return fixture.obs->turn1_entered; }));
        }

        // Start destroy while actor-1's reply is still pending so push, reply,
        // and unbound(57) race on the same binding lane.
        auto destroy_task = actor_manager.destroy (actor1_ref);

        {
            std::lock_guard lock (fixture.obs->mutex);
            fixture.obs->release_turn1 = true;
        }
        fixture.obs->changed.notify_all ();

        const auto reply = reply_future.get ();
        ASSERT_TRUE (static_cast<bool> (reply));
        EXPECT_EQ (reply.value ().seq, 1);
        const auto destroyed = destroy_task.result_for (wait_budget);
        ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    }

    {
        std::unique_lock lock (state->mutex);
        ASSERT_TRUE (state->cv.wait_for (lock, wait_budget, [&] {
            return state->unbound_actor1_count >= 1 || state->disconnected;
        }));
        EXPECT_FALSE (state->disconnected);
        EXPECT_EQ (state->unbound_actor1_count, 1);
        const std::vector<std::string> expected{"push:actor-1", "reply:actor-1", "unbound:actor-1"};
        EXPECT_EQ (state->events, expected);
    }

    // Connection and actor-2 binding remain active after actor-1 is destroyed.
    {
        auto reply_done =
          std::make_shared<std::promise<zlink::stream_connector::result_t<step_reply_t>>> ();
        auto reply_future = reply_done->get_future ();
        actor2->request (step_request_t{2, "push_then_reply"})
          .timeout (wait_budget)
          .submit<step_reply_t> ([state, reply_done] (auto response) mutable {
              if (response) {
                  std::lock_guard lock (state->mutex);
                  state->events.push_back ("reply:actor-2");
                  state->cv.notify_all ();
              }
              reply_done->set_value (std::move (response));
          });
        const auto reply = reply_future.get ();
        ASSERT_TRUE (static_cast<bool> (reply));
        EXPECT_EQ (reply.value ().seq, 2);
    }

    {
        std::lock_guard lock (state->mutex);
        EXPECT_FALSE (state->disconnected);
        EXPECT_EQ (state->unbound_actor1_count, 1);
        const std::vector<std::string> expected{"push:actor-1", "reply:actor-1", "unbound:actor-1",
                                                "push:actor-2", "reply:actor-2"};
        EXPECT_EQ (state->events, expected);
    }
}

} // namespace
} // namespace zlink::framework::test::bound_session_reply_order
