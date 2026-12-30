/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/host_readiness.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/host/app_test_access.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"

#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

struct mesh_sel_ping_msg_t
{
    static constexpr const char *packet_name = "MeshSelPing";
    std::string value;
};

struct mesh_sel_pong_msg_t
{
    static constexpr const char *packet_name = "MeshSelPong";
    std::string value;
};

struct mesh_sel_push_trigger_msg_t
{
    static constexpr const char *packet_name = "MeshSelPushTrigger";
    std::string tag;
};

struct mesh_sel_push_msg_t
{
    static constexpr const char *packet_name = "MeshSelPush";
    std::string tag;
};

struct mesh_sel_notify_disconnect_msg_t
{
    static constexpr const char *packet_name = "MeshSelNotifyDisconnect";
    std::string marker;
};

template <> struct zlink::json::dto_traits<mesh_sel_ping_msg_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &mesh_sel_ping_msg_t::value)};
};

template <> struct zlink::json::dto_traits<mesh_sel_pong_msg_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &mesh_sel_pong_msg_t::value)};
};

template <> struct zlink::json::dto_traits<mesh_sel_push_trigger_msg_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("tag", &mesh_sel_push_trigger_msg_t::tag)};
};

template <> struct zlink::json::dto_traits<mesh_sel_push_msg_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("tag", &mesh_sel_push_msg_t::tag)};
};

template <> struct zlink::json::dto_traits<mesh_sel_notify_disconnect_msg_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("marker", &mesh_sel_notify_disconnect_msg_t::marker)};
};

namespace
{
namespace stream_session_mesh_selection
{
namespace fw = zlink::framework;
namespace rt = zlink::framework::runtime;
namespace client = zlink::stream_connector;
using namespace std::chrono_literals;

constexpr auto wait_limit = 5s;

std::string unique_id (std::string_view prefix)
{
    static std::atomic_uint64_t next_id{1};
    return std::string (prefix) + "-" + std::to_string (next_id.fetch_add (1));
}

struct actor_stats_t
{
    std::atomic_int bound_count{0};
    std::atomic_int disconnect_count{0};
    std::atomic_int duplicate_bind_count{0};
    std::atomic_bool block_disconnect{false};
    std::shared_ptr<fw::task_completion_source_t<void>> disconnect_release =
      std::make_shared<fw::task_completion_source_t<void>> ();
    std::mutex mutex;
    std::condition_variable cv;
    std::vector<std::string> events;

    void record (std::string event)
    {
        {
            const std::lock_guard lock (mutex);
            events.push_back (std::move (event));
        }
        cv.notify_all ();
    }

    bool wait_for_bound (int expected, std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        return cv.wait_for (
          lock, timeout, [&] { return bound_count.load (std::memory_order_acquire) >= expected; });
    }

    bool wait_for_disconnect (int expected, std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        return cv.wait_for (lock, timeout, [&] {
            return disconnect_count.load (std::memory_order_acquire) >= expected;
        });
    }

    void release_disconnect () noexcept
    {
        disconnect_release->complete (fw::result_t<void>::success ());
    }
};

struct actor_registry_t
{
    std::mutex mutex;
    std::map<std::string, std::shared_ptr<actor_stats_t>> by_actor_id;

    std::shared_ptr<actor_stats_t> get_or_create (const std::string &actor_id)
    {
        const std::lock_guard lock (mutex);
        auto &entry = by_actor_id[actor_id];
        if (!entry)
            entry = std::make_shared<actor_stats_t> ();
        return entry;
    }

    void release_all ()
    {
        const std::lock_guard lock (mutex);
        for (auto &[id, stats] : by_actor_id) {
            if (stats)
                stats->release_disconnect ();
        }
    }
};

struct session_obs_t
{
    std::mutex mutex;
    std::condition_variable cv;
    std::deque<fw::stream_t> sessions;
    std::vector<std::string> replaced_actors;
    int disconnected_count{0};
    std::function<void (fw::stream_t &)> on_disconnect_hook;

    void record_disconnected (fw::stream_t &stream)
    {
        std::function<void (fw::stream_t &)> hook;
        {
            const std::lock_guard lock (mutex);
            hook = on_disconnect_hook;
            ++disconnected_count;
        }
        if (hook)
            hook (stream);
        cv.notify_all ();
    }

    bool wait_for_disconnected (int expected, std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        return cv.wait_for (lock, timeout,
                            [this, expected] { return disconnected_count >= expected; });
    }

    void push_session (fw::stream_t stream)
    {
        {
            const std::lock_guard lock (mutex);
            sessions.push_back (std::move (stream));
        }
        cv.notify_all ();
    }

    fw::stream_t pop_session (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        if (!cv.wait_for (lock, timeout, [this] { return !sessions.empty (); }))
            throw std::runtime_error ("session did not connect before deadline");
        auto stream = std::move (sessions.front ());
        sessions.pop_front ();
        return stream;
    }

    void record_replaced (std::string actor_id)
    {
        {
            const std::lock_guard lock (mutex);
            replaced_actors.push_back (std::move (actor_id));
        }
        cv.notify_all ();
    }

    bool wait_for_replaced (std::string_view actor_id, std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        return cv.wait_for (lock, timeout, [&] {
            for (const auto &id : replaced_actors) {
                if (id == actor_id)
                    return true;
            }
            return false;
        });
    }
};

std::mutex g_obs_mutex;
std::shared_ptr<actor_registry_t> g_actor_registry;
std::shared_ptr<session_obs_t> g_session_obs;

std::shared_ptr<actor_registry_t> current_actor_registry ()
{
    const std::lock_guard lock (g_obs_mutex);
    return g_actor_registry;
}

std::shared_ptr<session_obs_t> current_session_obs ()
{
    const std::lock_guard lock (g_obs_mutex);
    return g_session_obs;
}

class obs_scope_t final
{
  public:
    obs_scope_t (std::shared_ptr<actor_registry_t> actors,
                 std::shared_ptr<session_obs_t> sessions) :
        _actors (std::move (actors)), _sessions (std::move (sessions))
    {
        const std::lock_guard lock (g_obs_mutex);
        g_actor_registry = _actors;
        g_session_obs = _sessions;
    }

    ~obs_scope_t ()
    {
        if (_actors)
            _actors->release_all ();
        const std::lock_guard lock (g_obs_mutex);
        g_actor_registry.reset ();
        g_session_obs.reset ();
    }

    void reset_sessions (std::shared_ptr<session_obs_t> next)
    {
        _sessions = std::move (next);
        const std::lock_guard lock (g_obs_mutex);
        g_session_obs = _sessions;
    }

    obs_scope_t (const obs_scope_t &) = delete;
    obs_scope_t &operator= (const obs_scope_t &) = delete;

  private:
    std::shared_ptr<actor_registry_t> _actors;
    std::shared_ptr<session_obs_t> _sessions;
};

class mesh_sel_actor_t final : public fw::actor_t
{
    fw::actor_context_t _context;

  public:
    explicit mesh_sel_actor_t (fw::actor_context_t context) : _context (std::move (context)) {}
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }

    fw::task_t<void> on_session_bound (const fw::actor_session_binding_identity_t &,
                                       std::stop_token) override
    {
        if (const auto reg = current_actor_registry ()) {
            const auto stats = reg->get_or_create (std::string (_context.actor_id ().value ()));
            stats->bound_count.fetch_add (1, std::memory_order_acq_rel);
            stats->record ("bound");
        }
        co_return;
    }

    fw::task_t<std::optional<std::string>>
    on_duplicate_bind (const fw::actor_session_binding_identity_t &,
                       const fw::actor_session_binding_identity_t &,
                       std::stop_token) override
    {
        if (const auto reg = current_actor_registry ()) {
            const auto stats = reg->get_or_create (std::string (_context.actor_id ().value ()));
            stats->duplicate_bind_count.fetch_add (1, std::memory_order_acq_rel);
            stats->record ("duplicate_bind");
        }
        co_return std::nullopt;
    }
};

class mesh_sel_actor_factory_t final : public fw::actor_factory_t<mesh_sel_actor_t>
{
  public:
    fw::task_t<std::shared_ptr<mesh_sel_actor_t>> create (fw::actor_context_t context,
                                                          std::stop_token) override
    {
        co_return std::make_shared<mesh_sel_actor_t> (std::move (context));
    }
};

class mesh_sel_entry_t final : public fw::entry_spot_t<mesh_sel_actor_t>
{
    fw::entry_spot_context_t _context;

  public:
    explicit mesh_sel_entry_t (fw::entry_spot_context_t context) : _context (std::move (context)) {}
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }

    void configure () override
    {
        _context.handlers ().add_actor_request<&mesh_sel_entry_t::on_ping> ();
        _context.handlers ().add_actor_send<&mesh_sel_entry_t::on_push_trigger> ();
    }

    fw::task_t<mesh_sel_pong_msg_t>
    on_ping (mesh_sel_actor_t &actor, fw::message_context_t &, const mesh_sel_ping_msg_t &request)
    {
        co_return mesh_sel_pong_msg_t{std::string (actor.context ().actor_id ().value ()) + ":"
                                      + request.value};
    }

    fw::task_t<void> on_push_trigger (mesh_sel_actor_t &actor,
                                      fw::message_context_t &,
                                      const mesh_sel_push_trigger_msg_t &msg)
    {
        co_await actor.context ()
          .bound_session ()
          .send (mesh_sel_push_msg_t{std::string (actor.context ().actor_id ().value ()) + ":"
                                     + msg.tag})
          .async ();
        co_return;
    }

    fw::task_t<void> on_actor_joined (mesh_sel_actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (mesh_sel_actor_t &) override { co_return; }

    fw::task_t<void> on_disconnect_actor (mesh_sel_actor_t &actor) override
    {
        const auto reg = current_actor_registry ();
        if (!reg)
            co_return;
        const auto stats = reg->get_or_create (std::string (actor.context ().actor_id ().value ()));
        stats->disconnect_count.fetch_add (1, std::memory_order_acq_rel);
        stats->record ("disconnect");
        if (stats->block_disconnect.load (std::memory_order_acquire))
            co_await stats->disconnect_release->task ();
        co_return;
    }
};

class mesh_sel_session_t final : public fw::packet_stream_session_t
{
  public:
    fw::task_t<void> on_connected (fw::stream_t &stream) override
    {
        if (const auto obs = current_session_obs ())
            obs->push_session (stream);
        co_return;
    }

    fw::task_t<void> on_disconnected (fw::stream_t &stream) override
    {
        if (const auto obs = current_session_obs ())
            obs->record_disconnected (stream);
        co_return;
    }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }

    fw::task_t<void> on_actor_binding_replaced (fw::stream_t &, std::string actor_id) override
    {
        if (const auto obs = current_session_obs ())
            obs->record_replaced (std::move (actor_id));
        co_return;
    }

    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &dispatch,
                                const fw::message_t &message) override
    {
        if (!dispatch.actor)
            co_return;
        if (dispatch.packet_name == mesh_sel_ping_msg_t::packet_name) {
            auto reply = co_await dispatch.actor->relay_request (message).async ();
            co_await stream.reply_packet (reply).async ();
            co_return;
        }
        if (dispatch.packet_name == mesh_sel_push_trigger_msg_t::packet_name) {
            co_await dispatch.actor->relay (message);
            co_return;
        }
        if (dispatch.packet_name == mesh_sel_notify_disconnect_msg_t::packet_name) {
            co_await dispatch.actor->notify_disconnected ();
            co_return;
        }
        co_return;
    }
};

class host_observer_t final : public fw::hosted_service_t
{
  public:
    std::promise<void> started;
    fw::actor_manager_t *actors = nullptr;
    fw::framework_runtime_t *runtime = nullptr;
    fw::service_provider_t *services = nullptr;

    fw::task_t<void> start (fw::service_provider_t &provider) override
    {
        actors = &provider.get_required<fw::actor_manager_t> ();
        runtime = &provider.get_required<fw::framework_runtime_t> ();
        services = &provider;
        started.set_value ();
        co_return;
    }

    void stop () noexcept override {}
};

struct mesh_spec_t
{
    std::string mesh_name;
    std::optional<std::string> fixed_rid;
    std::string auto_prefix;
    bool server_with_entry_spot = false;
    std::string connect_peer_endpoint;
};

struct host_state_t
{
    fw::app_t app = fw::app_t::create ();
    host_observer_t *observer = nullptr;
    std::shared_ptr<fw::location_store_t> locations;
    std::atomic_bool exited{false};
};

struct test_host_t
{
    std::shared_ptr<host_state_t> state = std::make_shared<host_state_t> ();
    std::thread thread;

    test_host_t (std::shared_ptr<fw::location_store_t> store,
                 const std::vector<mesh_spec_t> &meshes,
                 bool enable_stream)
    {
        auto &options = state->app.add_zlink_framework ();
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
        state->locations = std::move (store);
        options.add_location_store (state->locations);

        for (const auto &spec : meshes) {
            auto mesh = options.add_route_mesh (spec.mesh_name).listen ("tcp://127.0.0.1:0");
            if (spec.fixed_rid) {
                mesh.set_routing_id (zlink::routing_id_t::from (*spec.fixed_rid));
            } else {
                mesh.set_automatic_routing_id_prefix (spec.auto_prefix);
            }
            if (spec.server_with_entry_spot) {
                mesh.objects ()
                  .server ()
                  .add_entry_spot<mesh_sel_entry_t> ()
                  .add_actor_factory<mesh_sel_actor_t, mesh_sel_actor_factory_t> ("player")
                  .disable_relocation ();
            } else {
                mesh.objects ().client ();
            }
            if (!spec.connect_peer_endpoint.empty ())
                mesh.peer_connections ().connect (spec.connect_peer_endpoint);
        }

        if (enable_stream) {
            options.add_stream_node ("clients")
              .bind ("tcp://127.0.0.1:0")
              .enable_actor_dispatch ()
              .register_session<mesh_sel_session_t> ();
        }

        auto service = std::make_unique<host_observer_t> ();
        state->observer = service.get ();
        auto started = state->observer->started.get_future ();
        state->app.add_hosted_service (std::move (service));

        const auto startup_deadline = std::chrono::steady_clock::now () + 10s;
        thread = std::thread ([state = state] {
            char name[] = "stream-session-mesh-selection";
            char *args[] = {name, nullptr};
            (void) state->app.run (1, args);
            state->exited.store (true, std::memory_order_release);
        });
        struct startup_guard_t
        {
            test_host_t *owner;
            bool armed = true;
            ~startup_guard_t ()
            {
                if (armed)
                    (void) owner->stop_and_join (2s);
            }
        } guard{this};

        if (started.wait_until (startup_deadline) != std::future_status::ready)
            throw std::runtime_error ("host startup deadline exceeded");
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          startup_deadline - std::chrono::steady_clock::now ());
        fw::test::wait_for_serving (*state->observer->services, remaining);
        guard.armed = false;
    }

    ~test_host_t () { (void) stop_and_join (2s); }

    test_host_t (const test_host_t &) = delete;
    test_host_t &operator= (const test_host_t &) = delete;

    std::string mesh_endpoint (const std::string &mesh_name) const
    {
        return state->observer->runtime
          ->listener_status (fw::listener_kind_t::route_mesh, mesh_name)
          .endpoint;
    }

    std::string stream_endpoint () const
    {
        return state->observer->runtime->listener_status (fw::listener_kind_t::stream, "clients")
          .endpoint;
    }

    bool wait_for_exit (std::chrono::milliseconds timeout) const
    {
        const auto deadline = std::chrono::steady_clock::now () + timeout;
        while (!state->exited.load (std::memory_order_acquire)
               && std::chrono::steady_clock::now () < deadline)
            std::this_thread::sleep_for (1ms);
        return state->exited.load (std::memory_order_acquire);
    }

    bool stop_and_join (std::chrono::milliseconds timeout)
    {
        if (!thread.joinable ())
            return state->exited.load (std::memory_order_acquire);
        const bool exited = wait_for_exit (1ms)
                            || ((void) state->app.shutdown (timeout).result_for (timeout + 1s),
                                wait_for_exit (timeout));
        if (exited) {
            thread.join ();
            return true;
        }
        thread.detach ();
        return false;
    }
};

struct connector_client_t
{
    client::connector_t connector;
    std::mutex mutex;
    std::condition_variable cv;
    std::map<std::string, std::shared_ptr<client::actor_t>> bound_actors;
    std::optional<client::subscription_t> bound_sub;

    explicit connector_client_t (const std::string &endpoint) :
        connector ([&] {
            client::connector_options_t options;
            options.endpoint = endpoint;
            options.dispatch_mode = client::dispatch_mode_t::immediate;
            options.reconnect.enabled = false;
            return client::connector_factory_t::create (options);
        }())
    {
        bound_sub.emplace (connector.on_actor_bound ([this] (const auto &actor) {
            {
                const std::lock_guard lock (mutex);
                bound_actors[actor->actor_id ()] = actor;
            }
            cv.notify_all ();
        }));
        if (!connector.connect ())
            throw std::runtime_error ("connector connect failed");
    }

    ~connector_client_t () { (void) connector.close (); }

    connector_client_t (const connector_client_t &) = delete;
    connector_client_t &operator= (const connector_client_t &) = delete;

    std::shared_ptr<client::actor_t> wait_bound (const std::string &actor_id,
                                                 std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        if (!cv.wait_for (lock, timeout, [&] { return bound_actors.contains (actor_id); }))
            throw std::runtime_error ("connector did not receive bound actor: " + actor_id);
        return bound_actors.at (actor_id);
    }
};

template <typename T>
T await_task (fw::task_t<T> task, std::chrono::milliseconds timeout = wait_limit)
{
    auto result = task.result_for (timeout);
    if (!result)
        throw std::runtime_error ("operation deadline exceeded");
    if (!*result)
        throw *result->error ();
    if constexpr (!std::is_void_v<T>)
        return result->value ();
}

fw::actor_ref_t
create_actor (test_host_t &actor_host, const std::string &mesh_name, const std::string &actor_id)
{
    await_task (actor_host.state->observer->actors->create (fw::actor_id_t (actor_id), "player")
                  .in_mesh (mesh_name)
                  .async ());
    auto found = await_task (actor_host.state->observer->actors->find (fw::actor_id_t (actor_id)));
    if (!found)
        throw std::runtime_error ("created actor was not found");
    return *found;
}

void wait_until_binding_cleared (test_host_t &actor_host,
                                 const fw::actor_ref_t &actor_ref,
                                 std::chrono::milliseconds timeout)
{
    auto &gateway =
      actor_host.state->observer->services->get_required<fw::detail::actor_gateway_runtime_t> ();
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        auto route = gateway.bound_session_route_async (actor_ref).result_for (500ms);
        if (route && *route && !route->value ().has_value ())
            return;
        std::this_thread::sleep_for (2ms);
    }
    FAIL () << "actor binding route was not cleared within deadline";
}

std::string request_ping (const std::shared_ptr<client::actor_t> &bound_actor,
                          const std::string &value)
{
    auto reply = bound_actor->request (mesh_sel_ping_msg_t{value})
                   .timeout (wait_limit)
                   .submit<mesh_sel_pong_msg_t> ();
    if (!reply)
        throw std::runtime_error ("ping request failed");
    return reply.value ().value;
}

std::string trigger_and_wait_push (const std::shared_ptr<client::actor_t> &bound_actor,
                                   const std::string &tag)
{
    std::promise<std::string> push_promise;
    auto push_future = push_promise.get_future ();
    std::atomic_bool signalled{false};
    auto sub = bound_actor->on<mesh_sel_push_msg_t> (
      [&] (const client::message_t<mesh_sel_push_msg_t> &msg) {
          if (!signalled.exchange (true, std::memory_order_acq_rel))
              push_promise.set_value (msg.payload.tag);
      });
    bound_actor->send (mesh_sel_push_trigger_msg_t{tag}).submit ();
    if (push_future.wait_for (wait_limit) != std::future_status::ready)
        throw std::runtime_error ("did not receive push from bound actor");
    return push_future.get ();
}

std::shared_ptr<fw::detail::mesh_node_runtime_t> find_mesh_node (test_host_t &host,
                                                                 std::string_view mesh_name)
{
    auto *mesh_host = fw::detail::app_test_access_t::mesh_host (host.state->app);
    if (!mesh_host)
        return nullptr;
    for (const auto &node : mesh_host->nodes ()) {
        if (node && node->mesh_name () == mesh_name)
            return node;
    }
    return nullptr;
}

TEST (StreamSessionMeshSelection, BindsActorUsingMeshName)
{
    const auto id = unique_id ("mesh-name");
    auto actors = std::make_shared<actor_registry_t> ();
    auto sessions = std::make_shared<session_obs_t> ();
    obs_scope_t scope (actors, sessions);
    auto locations = std::make_shared<rt::in_memory_location_store_t> ();

    test_host_t actor_host (locations, {mesh_spec_t{"game", std::nullopt, id + "-actor", true, {}}},
                            false);
    test_host_t session_host (
      locations,
      {mesh_spec_t{"aux", std::nullopt, id + "-aux", false, {}},
       mesh_spec_t{"game", std::nullopt, id + "-sess", false, actor_host.mesh_endpoint ("game")}},
      true);

    const auto actor_ref = create_actor (actor_host, "game", id + "-p1");
    const auto stats = actors->get_or_create (std::string (actor_ref.actor_id ().value ()));

    connector_client_t client (session_host.stream_endpoint ());
    auto session = sessions->pop_session (wait_limit);
    await_task (session.actors ().bind_or_get (actor_ref).async ());
    ASSERT_TRUE (stats->wait_for_bound (1, wait_limit));

    auto bound_actor = client.wait_bound (std::string (actor_ref.actor_id ().value ()), wait_limit);
    EXPECT_EQ (std::string (actor_ref.actor_id ().value ()) + ":hello",
               request_ping (bound_actor, "hello"));
    EXPECT_EQ (std::string (actor_ref.actor_id ().value ()) + ":p1",
               trigger_and_wait_push (bound_actor, "p1"));

    bound_actor->send (mesh_sel_notify_disconnect_msg_t{"bye"}).submit ();
    ASSERT_TRUE (stats->wait_for_disconnect (1, wait_limit));
    wait_until_binding_cleared (actor_host, actor_ref, wait_limit);
}

TEST (StreamSessionMeshSelection, BindsMultipleMeshesWithSameFixedRidSequentiallyAndConcurrently)
{
    const auto id = unique_id ("dual-mesh");
    const std::string shared_actor_rid = id + "-shared-actor";
    const std::string shared_session_rid = id + "-shared-session";

    auto actors = std::make_shared<actor_registry_t> ();
    auto sessions = std::make_shared<session_obs_t> ();
    obs_scope_t scope (actors, sessions);
    auto locations = std::make_shared<rt::in_memory_location_store_t> ();

    test_host_t actor_host_a (locations, {mesh_spec_t{"alpha", shared_actor_rid, {}, true, {}}},
                              false);
    test_host_t actor_host_b (locations, {mesh_spec_t{"beta", shared_actor_rid, {}, true, {}}},
                              false);
    test_host_t session_host (
      locations,
      {mesh_spec_t{"alpha", shared_session_rid, {}, false, actor_host_a.mesh_endpoint ("alpha")},
       mesh_spec_t{"beta", shared_session_rid, {}, false, actor_host_b.mesh_endpoint ("beta")}},
      true);

    const auto actor_a = create_actor (actor_host_a, "alpha", id + "-a");
    const auto actor_b = create_actor (actor_host_b, "beta", id + "-b");
    const auto stats_a = actors->get_or_create (std::string (actor_a.actor_id ().value ()));
    const auto stats_b = actors->get_or_create (std::string (actor_b.actor_id ().value ()));

    connector_client_t client1 (session_host.stream_endpoint ());
    auto session1 = sessions->pop_session (wait_limit);

    // Bind Actor A on "alpha" first, then Actor B on "beta" on the same STREAM connection.
    await_task (session1.actors ().bind_or_get (actor_a).async ());
    ASSERT_TRUE (stats_a->wait_for_bound (1, wait_limit));
    auto bound_a = client1.wait_bound (std::string (actor_a.actor_id ().value ()), wait_limit);

    await_task (session1.actors ().bind_or_get (actor_b).async ());
    ASSERT_TRUE (stats_b->wait_for_bound (1, wait_limit));
    auto bound_b = client1.wait_bound (std::string (actor_b.actor_id ().value ()), wait_limit);

    // Replies and pushes route strictly to each Actor's own Mesh.
    EXPECT_EQ (std::string (actor_a.actor_id ().value ()) + ":ping-a",
               request_ping (bound_a, "ping-a"));
    EXPECT_EQ (std::string (actor_b.actor_id ().value ()) + ":ping-b",
               request_ping (bound_b, "ping-b"));
    EXPECT_EQ (std::string (actor_a.actor_id ().value ()) + ":push-a",
               trigger_and_wait_push (bound_a, "push-a"));
    EXPECT_EQ (std::string (actor_b.actor_id ().value ()) + ":push-b",
               trigger_and_wait_push (bound_b, "push-b"));

    // Logical disconnect on A disconnects only A on "alpha"; B on "beta" remains active.
    bound_a->send (mesh_sel_notify_disconnect_msg_t{"disc-a"}).submit ();
    ASSERT_TRUE (stats_a->wait_for_disconnect (1, wait_limit));
    wait_until_binding_cleared (actor_host_a, actor_a, wait_limit);
    EXPECT_EQ (0, stats_b->disconnect_count.load (std::memory_order_acquire));

    EXPECT_EQ (std::string (actor_b.actor_id ().value ()) + ":still-alive",
               request_ping (bound_b, "still-alive"));
    EXPECT_EQ (std::string (actor_b.actor_id ().value ()) + ":push-b2",
               trigger_and_wait_push (bound_b, "push-b2"));

    // Re-bind A on session1 while B is still bound, then replace A from a second connection.
    await_task (session1.actors ().bind_or_get (actor_a).async ());
    ASSERT_TRUE (stats_a->wait_for_bound (2, wait_limit));

    connector_client_t client2 (session_host.stream_endpoint ());
    auto session2 = sessions->pop_session (wait_limit);
    await_task (session2.actors ().bind_or_get (actor_a).async ());
    ASSERT_TRUE (stats_a->wait_for_bound (3, wait_limit));
    ASSERT_TRUE (sessions->wait_for_replaced (actor_a.actor_id ().value (), wait_limit));

    // Spec §6: session1 closes after replacement, disconnecting B on "beta" once
    // while leaving A's new binding on session2 intact.
    ASSERT_TRUE (stats_b->wait_for_disconnect (1, wait_limit));
    wait_until_binding_cleared (actor_host_b, actor_b, wait_limit);
    EXPECT_EQ (1, stats_b->disconnect_count.load (std::memory_order_acquire));

    auto bound_a2 = client2.wait_bound (std::string (actor_a.actor_id ().value ()), wait_limit);
    EXPECT_EQ (std::string (actor_a.actor_id ().value ()) + ":after-replace",
               request_ping (bound_a2, "after-replace"));
    EXPECT_EQ (std::string (actor_a.actor_id ().value ()) + ":push-a2",
               trigger_and_wait_push (bound_a2, "push-a2"));
}

TEST (StreamSessionMeshSelection, OpensMeshConnectionOnceOnConcurrentBindsAndNeverAfterClose)
{
    const auto id = unique_id ("lazy-open");
    auto actors = std::make_shared<actor_registry_t> ();
    auto sessions = std::make_shared<session_obs_t> ();
    obs_scope_t scope (actors, sessions);
    auto locations = std::make_shared<rt::in_memory_location_store_t> ();

    test_host_t actor_host (locations, {mesh_spec_t{"game", std::nullopt, id + "-actor", true, {}}},
                            false);
    test_host_t session_host (
      locations,
      {mesh_spec_t{"aux", std::nullopt, id + "-aux", false, {}},
       mesh_spec_t{"game", std::nullopt, id + "-sess", false, actor_host.mesh_endpoint ("game")}},
      true);

    const auto actor1 = create_actor (actor_host, "game", id + "-p1");
    const auto actor2 = create_actor (actor_host, "game", id + "-p2");
    const auto stats1 = actors->get_or_create (std::string (actor1.actor_id ().value ()));
    const auto stats2 = actors->get_or_create (std::string (actor2.actor_id ().value ()));

    // 1) Concurrent binds to the same Mesh on one STREAM connection share one opened entry.
    {
        connector_client_t client (session_host.stream_endpoint ());
        auto session = sessions->pop_session (wait_limit);
        auto t1 = session.actors ().bind_or_get (actor1).async ();
        auto t2 = session.actors ().bind_or_get (actor2).async ();
        await_task (std::move (t1));
        await_task (std::move (t2));
        ASSERT_TRUE (stats1->wait_for_bound (1, wait_limit));
        ASSERT_TRUE (stats2->wait_for_bound (1, wait_limit));
        auto b1 = client.wait_bound (std::string (actor1.actor_id ().value ()), wait_limit);
        auto b2 = client.wait_bound (std::string (actor2.actor_id ().value ()), wait_limit);
        EXPECT_EQ (std::string (actor1.actor_id ().value ()) + ":c1", request_ping (b1, "c1"));
        EXPECT_EQ (std::string (actor2.actor_id ().value ()) + ":c2", request_ping (b2, "c2"));
    }
    ASSERT_TRUE (stats1->wait_for_disconnect (1, wait_limit));
    ASSERT_TRUE (stats2->wait_for_disconnect (1, wait_limit));
    ASSERT_TRUE (sessions->wait_for_disconnected (1, wait_limit));
    wait_until_binding_cleared (actor_host, actor1, wait_limit);
    wait_until_binding_cleared (actor_host, actor2, wait_limit);

    // 2) Bind attempted after close begins (during on_disconnected, while session scope is still
    //    alive) hits the closing guard, fails with Unavailable, and leaves no registry entry.
    {
        std::atomic<bool> hook_ran{false};
        std::atomic<bool> late_bind_failed{false};
        std::optional<fw::framework_error_kind_t> late_bind_kind;
        std::mutex kind_mutex;
        std::atomic<fw::session_actor_manager_t *> actors_ptr{nullptr};
        {
            const std::lock_guard lock (sessions->mutex);
            sessions->on_disconnect_hook = [&] (fw::stream_t &) {
                auto *const actors = actors_ptr.load (std::memory_order_acquire);
                if (!actors)
                    return;
                try {
                    const auto late = actors->bind_or_get (actor1).async ().result_for (wait_limit);
                    if (late && !*late) {
                        const std::lock_guard klock (kind_mutex);
                        late_bind_kind = late->error_kind ();
                        late_bind_failed.store (true, std::memory_order_release);
                    }
                }
                catch (const fw::framework_exception_t &ex) {
                    const std::lock_guard klock (kind_mutex);
                    late_bind_kind = ex.kind ();
                    late_bind_failed.store (true, std::memory_order_release);
                }
                catch (...) {
                    late_bind_failed.store (true, std::memory_order_release);
                }
                hook_ran.store (true, std::memory_order_release);
            };
        }
        {
            connector_client_t client (session_host.stream_endpoint ());
            auto session = sessions->pop_session (wait_limit);
            actors_ptr.store (&session.actors (), std::memory_order_release);
        }
        ASSERT_TRUE (sessions->wait_for_disconnected (2, wait_limit));
        {
            const std::lock_guard lock (sessions->mutex);
            sessions->on_disconnect_hook = nullptr;
        }
        EXPECT_TRUE (hook_ran.load (std::memory_order_acquire));
        EXPECT_TRUE (late_bind_failed.load (std::memory_order_acquire));
        ASSERT_TRUE (late_bind_kind.has_value ());
        EXPECT_TRUE (*late_bind_kind == fw::framework_error_kind_t::unavailable
                     || *late_bind_kind == fw::framework_error_kind_t::invalid_operation);
        auto game_node = find_mesh_node (session_host, "game");
        ASSERT_NE (nullptr, game_node);
        EXPECT_FALSE (game_node->native_node ()
                        .sessions ()
                        .current_binding (std::string (actor1.actor_id ().value ()))
                        .has_value ());
    }
}

TEST (StreamSessionMeshSelection, ReturnsNotConfiguredWhenActorMeshIsNotRegistered)
{
    const auto id = unique_id ("missing-mesh");
    auto actors = std::make_shared<actor_registry_t> ();
    auto sessions = std::make_shared<session_obs_t> ();
    obs_scope_t scope (actors, sessions);
    auto locations = std::make_shared<rt::in_memory_location_store_t> ();

    test_host_t actor_host (locations, {mesh_spec_t{"game", std::nullopt, id + "-actor", true, {}}},
                            false);
    test_host_t session_host (locations, {mesh_spec_t{"aux", std::nullopt, id + "-aux", false, {}}},
                              true);

    const auto actor_ref = create_actor (actor_host, "game", id + "-p1");

    connector_client_t client (session_host.stream_endpoint ());
    auto session = sessions->pop_session (wait_limit);
    const auto bound = session.actors ().bind_or_get (actor_ref).async ().result_for (wait_limit);
    ASSERT_TRUE (bound && !*bound);
    EXPECT_EQ (fw::framework_error_kind_t::not_configured, bound->error_kind ());
}

TEST (StreamSessionMeshSelection, ReturnsUnavailableWhenRegisteredMeshNodeRouteIsUnavailable)
{
    const auto id = unique_id ("unavailable-mesh");
    auto actors = std::make_shared<actor_registry_t> ();
    auto sessions = std::make_shared<session_obs_t> ();
    obs_scope_t scope (actors, sessions);
    auto locations_actor = std::make_shared<rt::in_memory_location_store_t> ();
    auto locations_session = std::make_shared<rt::in_memory_location_store_t> ();

    test_host_t actor_host (locations_actor,
                            {mesh_spec_t{"game", std::nullopt, id + "-actor", true, {}}}, false);
    const auto actor_ref = create_actor (actor_host, "game", id + "-p1");

    // Copy actor_host's store entries into locations_session so session_host resolves actor_ref
    // and routes to actor_host over its registered "game" MeshNode, while actor_host has no
    // descriptor for session_host's MeshNode and rejects bind with Unavailable (binding §4).
    std::optional<fw::store_scan_cursor_t> cursor;
    for (;;) {
        const auto scanned =
          locations_actor->scan (fw::store_scan_request_t{"", cursor, 256}).result_for (wait_limit);
        ASSERT_TRUE (scanned && *scanned);
        const auto *page = std::get_if<fw::store_scan_page_t> (&scanned->value ());
        ASSERT_NE (nullptr, page);
        if (!page->items.empty ()) {
            fw::store_write_request_t write_req;
            for (const auto &item : page->items) {
                std::optional<std::chrono::milliseconds> retention;
                if (item.value.expires_at) {
                    const auto rem = std::chrono::duration_cast<std::chrono::milliseconds> (
                      *item.value.expires_at - page->store_now);
                    retention = rem > 1000ms ? rem : 1000ms;
                }
                write_req.mutations.push_back (
                  fw::store_put_t{item.key, item.value.bytes, retention});
            }
            const auto written =
              locations_session->write (std::move (write_req)).result_for (wait_limit);
            ASSERT_TRUE (written && *written);
            ASSERT_TRUE (std::holds_alternative<fw::store_write_applied_t> (written->value ()));
        }
        if (!page->next_cursor)
            break;
        cursor = page->next_cursor;
    }

    test_host_t session_host (
      locations_session,
      {mesh_spec_t{"aux", std::nullopt, id + "-aux", false, {}},
       mesh_spec_t{"game", std::nullopt, id + "-game", false, actor_host.mesh_endpoint ("game")}},
      true);

    connector_client_t client (session_host.stream_endpoint ());
    auto session = sessions->pop_session (wait_limit);
    const auto bound = session.actors ().bind_or_get (actor_ref).async ().result_for (wait_limit);
    ASSERT_TRUE (bound && !*bound);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, bound->error_kind ())
      << (bound->error () ? bound->error ()->what () : "");
}

TEST (StreamSessionMeshSelection, CleansUpEachMeshBindingOnBindFailurePhysicalCloseAndShutdown)
{
    const auto id = unique_id ("dual-cleanup");
    const std::string shared_actor_rid = id + "-shared-actor";
    const std::string shared_session_rid = id + "-shared-session";

    auto actors = std::make_shared<actor_registry_t> ();
    auto sessions = std::make_shared<session_obs_t> ();
    obs_scope_t scope (actors, sessions);
    auto locations = std::make_shared<rt::in_memory_location_store_t> ();

    test_host_t actor_host_a (locations, {mesh_spec_t{"alpha", shared_actor_rid, {}, true, {}}},
                              false);
    test_host_t actor_host_b (locations, {mesh_spec_t{"beta", shared_actor_rid, {}, true, {}}},
                              false);

    const auto actor_a = create_actor (actor_host_a, "alpha", id + "-a");
    const auto actor_b = create_actor (actor_host_b, "beta", id + "-b");
    const auto stats_a = actors->get_or_create (std::string (actor_a.actor_id ().value ()));
    const auto stats_b = actors->get_or_create (std::string (actor_b.actor_id ().value ()));

    // 1) Publication failure on "beta" compensates B without affecting "alpha".
    {
        test_host_t session_host (
          locations,
          {mesh_spec_t{
             "alpha", shared_session_rid, {}, false, actor_host_a.mesh_endpoint ("alpha")},
           mesh_spec_t{"beta", shared_session_rid, {}, false, actor_host_b.mesh_endpoint ("beta")}},
          true);
        connector_client_t client (session_host.stream_endpoint ());
        auto session = sessions->pop_session (wait_limit);

        auto beta_node = find_mesh_node (session_host, "beta");
        ASSERT_NE (nullptr, beta_node);
        ASSERT_TRUE (beta_node->native_node ().sessions ().try_seal_all ());

        const auto failed =
          session.actors ().bind_or_get (actor_b).async ().result_for (wait_limit);
        ASSERT_TRUE (failed && !*failed);
        ASSERT_TRUE (stats_b->wait_for_bound (1, wait_limit));
        wait_until_binding_cleared (actor_host_b, actor_b, wait_limit);
        EXPECT_EQ (0, stats_b->disconnect_count.load (std::memory_order_acquire));

        await_task (session.actors ().bind_or_get (actor_a).async ());
        ASSERT_TRUE (stats_a->wait_for_bound (1, wait_limit));
        auto bound_a = client.wait_bound (std::string (actor_a.actor_id ().value ()), wait_limit);
        EXPECT_EQ (std::string (actor_a.actor_id ().value ()) + ":ok",
                   request_ping (bound_a, "ok"));
    }
    ASSERT_TRUE (stats_a->wait_for_disconnect (1, wait_limit));
    wait_until_binding_cleared (actor_host_a, actor_a, wait_limit);

    // 2) Physical connection close disconnects each Mesh binding once and clears both after callback.
    {
        auto phys_sessions = std::make_shared<session_obs_t> ();
        scope.reset_sessions (phys_sessions);
        test_host_t session_host (
          locations,
          {mesh_spec_t{
             "alpha", shared_session_rid, {}, false, actor_host_a.mesh_endpoint ("alpha")},
           mesh_spec_t{"beta", shared_session_rid, {}, false, actor_host_b.mesh_endpoint ("beta")}},
          true);
        {
            connector_client_t client (session_host.stream_endpoint ());
            auto session = phys_sessions->pop_session (wait_limit);
            await_task (session.actors ().bind_or_get (actor_a).async ());
            await_task (session.actors ().bind_or_get (actor_b).async ());
            ASSERT_TRUE (stats_a->wait_for_bound (2, wait_limit));
            ASSERT_TRUE (stats_b->wait_for_bound (2, wait_limit));
            (void) client.wait_bound (std::string (actor_a.actor_id ().value ()), wait_limit);
            (void) client.wait_bound (std::string (actor_b.actor_id ().value ()), wait_limit);
        }
        ASSERT_TRUE (stats_a->wait_for_disconnect (2, wait_limit));
        ASSERT_TRUE (stats_b->wait_for_disconnect (1, wait_limit));
        wait_until_binding_cleared (actor_host_a, actor_a, wait_limit);
        wait_until_binding_cleared (actor_host_b, actor_b, wait_limit);
        EXPECT_EQ (2, stats_a->disconnect_count.load (std::memory_order_acquire));
        EXPECT_EQ (1, stats_b->disconnect_count.load (std::memory_order_acquire));
    }

    // 3) Host Shutdown disconnects each Mesh binding once and allows clean rebind without duplicate.
    {
        auto shut_sessions = std::make_shared<session_obs_t> ();
        scope.reset_sessions (shut_sessions);
        test_host_t session_host (
          locations,
          {mesh_spec_t{
             "alpha", shared_session_rid, {}, false, actor_host_a.mesh_endpoint ("alpha")},
           mesh_spec_t{"beta", shared_session_rid, {}, false, actor_host_b.mesh_endpoint ("beta")}},
          true);
        connector_client_t client (session_host.stream_endpoint ());
        auto session = shut_sessions->pop_session (wait_limit);
        await_task (session.actors ().bind_or_get (actor_a).async ());
        await_task (session.actors ().bind_or_get (actor_b).async ());
        ASSERT_TRUE (stats_a->wait_for_bound (3, wait_limit));
        ASSERT_TRUE (stats_b->wait_for_bound (3, wait_limit));
        (void) client.wait_bound (std::string (actor_a.actor_id ().value ()), wait_limit);
        (void) client.wait_bound (std::string (actor_b.actor_id ().value ()), wait_limit);

        const auto terminal = session_host.state->app.shutdown (wait_limit).result_for (wait_limit);
        ASSERT_TRUE (terminal && *terminal);
        ASSERT_TRUE (session_host.wait_for_exit (wait_limit));
        ASSERT_TRUE (stats_a->wait_for_disconnect (3, wait_limit));
        ASSERT_TRUE (stats_b->wait_for_disconnect (2, wait_limit));
        wait_until_binding_cleared (actor_host_a, actor_a, wait_limit);
        wait_until_binding_cleared (actor_host_b, actor_b, wait_limit);
        EXPECT_EQ (3, stats_a->disconnect_count.load (std::memory_order_acquire));
        EXPECT_EQ (2, stats_b->disconnect_count.load (std::memory_order_acquire));
        EXPECT_EQ (0, stats_a->duplicate_bind_count.load (std::memory_order_acquire));
        EXPECT_EQ (0, stats_b->duplicate_bind_count.load (std::memory_order_acquire));
    }
}

} // namespace stream_session_mesh_selection
} // namespace
