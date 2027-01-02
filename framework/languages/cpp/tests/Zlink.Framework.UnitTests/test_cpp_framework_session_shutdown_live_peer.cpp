/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/shutdown_mesh_observation.hpp"
#include "../support/host_readiness.hpp"
#include "../support/scope_exit.hpp"
#include "../support/raw_mesh_node_owner_test_access.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/host/app_test_access.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/streams/stream_runtime.hpp"

#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <future>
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

struct live_peer_relay_msg_t
{
    static constexpr const char *packet_name = "LivePeerRelay";
    std::string tag;
};

struct live_peer_notify_disconnect_msg_t
{
    static constexpr const char *packet_name = "LivePeerNotifyDisconnect";
    std::string marker;
};

struct live_peer_probe_msg_t
{
    static constexpr const char *packet_name = "LivePeerProbe";
    std::string value;
};

struct live_peer_pong_msg_t
{
    static constexpr const char *packet_name = "LivePeerPong";
    std::string value;
};

template <> struct zlink::json::dto_traits<live_peer_relay_msg_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("tag", &live_peer_relay_msg_t::tag)};
};

template <> struct zlink::json::dto_traits<live_peer_notify_disconnect_msg_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("marker", &live_peer_notify_disconnect_msg_t::marker)};
};

template <> struct zlink::json::dto_traits<live_peer_probe_msg_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &live_peer_probe_msg_t::value)};
};

template <> struct zlink::json::dto_traits<live_peer_pong_msg_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &live_peer_pong_msg_t::value)};
};

namespace
{
namespace session_shutdown_live_peer
{
namespace fw = zlink::framework;
namespace rt = zlink::framework::runtime;
namespace client = zlink::stream_connector;
using namespace std::chrono_literals;

constexpr auto shutdown_deadline = 5s;
constexpr auto fast_shutdown_bound = 2500ms;
constexpr auto wait_limit = 5s;

std::string unique_id (std::string_view prefix)
{
    static std::atomic_uint64_t next_id{1};
    return std::string (prefix) + "-" + std::to_string (next_id.fetch_add (1));
}

struct actor_observations_t
{
    std::atomic_bool block_disconnect{false};
    std::atomic_int late_drops{0};
    std::atomic_int disconnect_count{0};
    std::atomic_int duplicate_bind_count{0};
    std::atomic_bool warmup_signalled{false};
    std::atomic_bool first_disconnect_signalled{false};
    std::atomic_bool disconnect_completed_signalled{false};
    std::atomic_bool session_bound_signalled{false};
    std::atomic_bool late_drop_signalled{false};
    std::atomic<std::int64_t> disconnect_completed_ns{0};
    std::mutex events_mutex;
    std::vector<std::string> events;
    std::shared_ptr<fw::task_completion_source_t<void>> disconnect_release =
      std::make_shared<fw::task_completion_source_t<void>> ();
    std::promise<void> warmup_received;
    std::future<void> warmup_future = warmup_received.get_future ();
    std::promise<void> independent_disconnect;
    std::promise<void> first_disconnect;
    std::future<void> first_disconnect_future = first_disconnect.get_future ();
    std::promise<void> disconnect_completed;
    std::future<void> disconnect_completed_future = disconnect_completed.get_future ();
    std::promise<void> session_bound;
    std::future<void> session_bound_future = session_bound.get_future ();
    std::promise<void> late_drop;
    std::future<void> late_drop_future = late_drop.get_future ();

    void record_event (std::string value)
    {
        const std::lock_guard lock (events_mutex);
        events.push_back (std::move (value));
    }

    std::vector<std::string> snapshot_events ()
    {
        const std::lock_guard lock (events_mutex);
        return events;
    }

    void signal_warmup ()
    {
        if (!warmup_signalled.exchange (true, std::memory_order_acq_rel))
            warmup_received.set_value ();
    }

    void signal_late_drop ()
    {
        ++late_drops;
        if (!late_drop_signalled.exchange (true, std::memory_order_acq_rel))
            late_drop.set_value ();
    }

    void signal_first_disconnect ()
    {
        if (!first_disconnect_signalled.exchange (true, std::memory_order_acq_rel))
            first_disconnect.set_value ();
    }

    void signal_disconnect_completed ()
    {
        if (!disconnect_completed_signalled.exchange (true, std::memory_order_acq_rel)) {
            disconnect_completed_ns.store (
              std::chrono::steady_clock::now ().time_since_epoch ().count (),
              std::memory_order_release);
            disconnect_completed.set_value ();
        }
    }

    void signal_session_bound ()
    {
        if (!session_bound_signalled.exchange (true, std::memory_order_acq_rel))
            session_bound.set_value ();
    }

    void release () noexcept { disconnect_release->complete (fw::result_t<void>::success ()); }
};

struct session_observations_t
{
    std::atomic_uint live_packets{0};
    bool close_on_relay = false;
    std::atomic_bool hold_next_relay{false};
    std::atomic_bool suppress_relay_after_hold{false};
    std::atomic_bool relay_entered_signalled{false};
    std::atomic_bool relay_returned_signalled{false};
    std::atomic_bool notify_entered_signalled{false};
    std::atomic_bool notify_completed_signalled{false};
    std::shared_ptr<fw::task_completion_source_t<void>> release_relay =
      std::make_shared<fw::task_completion_source_t<void>> ();
    std::promise<void> relay_entered;
    std::future<void> relay_entered_future = relay_entered.get_future ();
    std::promise<void> relay_submitted;
    std::future<void> relay_submitted_future = relay_submitted.get_future ();
    std::promise<void> notify_entered;
    std::future<void> notify_entered_future = notify_entered.get_future ();
    std::promise<void> notify_completed;
    std::future<void> notify_completed_future = notify_completed.get_future ();
    std::mutex sessions_mutex;
    std::condition_variable sessions_cv;
    std::deque<fw::stream_t> sessions;

    void push_session (fw::stream_t stream)
    {
        {
            const std::lock_guard lock (sessions_mutex);
            sessions.push_back (std::move (stream));
        }
        sessions_cv.notify_all ();
    }

    fw::stream_t pop_session (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (sessions_mutex);
        if (!sessions_cv.wait_for (lock, timeout, [this] { return !sessions.empty (); }))
            throw std::runtime_error ("session did not connect before deadline");
        auto stream = std::move (sessions.front ());
        sessions.pop_front ();
        return stream;
    }

    void signal_relay_entered ()
    {
        if (!relay_entered_signalled.exchange (true, std::memory_order_acq_rel))
            relay_entered.set_value ();
    }

    void signal_notify_entered ()
    {
        if (!notify_entered_signalled.exchange (true, std::memory_order_acq_rel))
            notify_entered.set_value ();
    }

    void signal_notify_completed ()
    {
        if (!notify_completed_signalled.exchange (true, std::memory_order_acq_rel))
            notify_completed.set_value ();
    }

    void release () noexcept { release_relay->complete (fw::result_t<void>::success ()); }
};

std::mutex active_actor_mutex;
std::shared_ptr<actor_observations_t> active_actor_obs;
std::mutex active_session_mutex;
std::shared_ptr<session_observations_t> active_session_obs;

std::shared_ptr<actor_observations_t> current_actor_obs ()
{
    const std::lock_guard lock (active_actor_mutex);
    return active_actor_obs;
}

std::shared_ptr<session_observations_t> current_session_obs ()
{
    const std::lock_guard lock (active_session_mutex);
    return active_session_obs;
}

class actor_obs_scope_t final
{
  public:
    explicit actor_obs_scope_t (std::shared_ptr<actor_observations_t> obs) : _obs (std::move (obs))
    {
        const std::lock_guard lock (active_actor_mutex);
        active_actor_obs = _obs;
    }

    ~actor_obs_scope_t ()
    {
        if (_obs)
            _obs->release ();
        const std::lock_guard lock (active_actor_mutex);
        active_actor_obs.reset ();
    }

    actor_obs_scope_t (const actor_obs_scope_t &) = delete;
    actor_obs_scope_t &operator= (const actor_obs_scope_t &) = delete;

  private:
    std::shared_ptr<actor_observations_t> _obs;
};

class session_obs_scope_t final
{
  public:
    explicit session_obs_scope_t (std::shared_ptr<session_observations_t> obs) :
        _obs (std::move (obs))
    {
        const std::lock_guard lock (active_session_mutex);
        active_session_obs = _obs;
    }

    ~session_obs_scope_t ()
    {
        if (_obs)
            _obs->release ();
        const std::lock_guard lock (active_session_mutex);
        active_session_obs.reset ();
    }

    void reset (std::shared_ptr<session_observations_t> next)
    {
        if (_obs)
            _obs->release ();
        _obs = std::move (next);
        const std::lock_guard lock (active_session_mutex);
        active_session_obs = _obs;
    }

    session_obs_scope_t (const session_obs_scope_t &) = delete;
    session_obs_scope_t &operator= (const session_obs_scope_t &) = delete;

  private:
    std::shared_ptr<session_observations_t> _obs;
};

struct latch_release_guard_t
{
    std::shared_ptr<actor_observations_t> actor_obs;
    std::shared_ptr<session_observations_t> session_obs;

    ~latch_release_guard_t ()
    {
        if (session_obs)
            session_obs->release ();
        if (actor_obs)
            actor_obs->release ();
    }
};

class live_peer_player_t final : public fw::actor_t
{
    fw::actor_context_t _context;

  public:
    explicit live_peer_player_t (fw::actor_context_t context) : _context (std::move (context)) {}
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }

    fw::task_t<void> on_session_bound (const fw::actor_session_binding_identity_t &,
                                       std::stop_token) override
    {
        if (const auto obs = current_actor_obs ())
            obs->signal_session_bound ();
        co_return;
    }

    fw::task_t<std::optional<std::string>>
    on_duplicate_bind (const fw::actor_session_binding_identity_t &,
                       const fw::actor_session_binding_identity_t &,
                       std::stop_token) override
    {
        if (const auto obs = current_actor_obs ())
            obs->duplicate_bind_count.fetch_add (1, std::memory_order_acq_rel);
        co_return std::nullopt;
    }
};

class live_peer_player_factory_t final : public fw::actor_factory_t<live_peer_player_t>
{
  public:
    fw::task_t<std::shared_ptr<live_peer_player_t>> create (fw::actor_context_t context,
                                                            std::stop_token) override
    {
        co_return std::make_shared<live_peer_player_t> (std::move (context));
    }
};

class live_peer_entry_t final : public fw::entry_spot_t<live_peer_player_t>
{
    fw::entry_spot_context_t _context;

  public:
    explicit live_peer_entry_t (fw::entry_spot_context_t context) : _context (std::move (context))
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }

    void configure () override
    {
        _context.handlers ().add_actor_send<&live_peer_entry_t::on_relay> ();
        _context.handlers ().add_actor_request<&live_peer_entry_t::on_probe> ();
    }

    void on_relay (live_peer_player_t &, fw::message_context_t &, const live_peer_relay_msg_t &msg)
    {
        if (const auto obs = current_actor_obs ()) {
            obs->record_event ("relay:" + msg.tag);
            if (msg.tag == "warmup")
                obs->signal_warmup ();
        }
    }

    fw::task_t<live_peer_pong_msg_t>
    on_probe (live_peer_player_t &, fw::message_context_t &, const live_peer_probe_msg_t &request)
    {
        co_return live_peer_pong_msg_t{request.value};
    }

    fw::task_t<void> on_actor_joined (live_peer_player_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (live_peer_player_t &) override { co_return; }

    fw::task_t<void> on_disconnect_actor (live_peer_player_t &player) override
    {
        const auto obs = current_actor_obs ();
        if (!obs)
            co_return;
        if (player.context ().actor_id ().value ().ends_with ("-independent")) {
            obs->independent_disconnect.set_value ();
            co_return;
        }
        const int count = obs->disconnect_count.fetch_add (1, std::memory_order_acq_rel) + 1;
        obs->record_event ("disconnect");
        if (count == 1)
            obs->signal_first_disconnect ();
        if (obs->block_disconnect.load (std::memory_order_acquire))
            co_await obs->disconnect_release->task ();
        obs->signal_disconnect_completed ();
        co_return;
    }
};

class live_peer_session_t final : public fw::packet_stream_session_t
{
  public:
    fw::task_t<void> on_connected (fw::stream_t &stream) override
    {
        if (const auto obs = current_session_obs ())
            obs->push_session (stream);
        co_return;
    }

    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }
    fw::task_t<void> on_actor_binding_replaced (fw::stream_t &, std::string) override { co_return; }

    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &dispatch,
                                const fw::message_t &message) override
    {
        const bool live = dispatch.packet_name == "drain.live";
        if (!dispatch.actor && !live)
            co_return;
        const auto obs = current_session_obs ();
        if (live || dispatch.packet_name == live_peer_relay_msg_t::packet_name) {
            if (live && obs)
                ++obs->live_packets;
            const bool held =
              obs && obs->hold_next_relay.exchange (false, std::memory_order_acq_rel);
            if (held) {
                if (obs->close_on_relay) {
                    co_await dispatch.actor->relay (message);
                    co_await dispatch.actor->relay (message);
                    co_await stream.close ();
                }
                obs->signal_relay_entered ();
                try {
                    co_await obs->release_relay->task ();
                }
                catch (...) {
                    obs->relay_submitted.set_exception (std::current_exception ());
                    throw;
                }
                obs->relay_returned_signalled.store (true, std::memory_order_release);
                if (obs->suppress_relay_after_hold.load (std::memory_order_acquire))
                    co_return;
            }
            if (live)
                co_return;
            try {
                co_await dispatch.actor->relay (message);
            }
            catch (...) {
                if (held)
                    obs->relay_submitted.set_exception (std::current_exception ());
                throw;
            }
            if (held)
                obs->relay_submitted.set_value ();
            co_return;
        }
        if (dispatch.packet_name == live_peer_notify_disconnect_msg_t::packet_name) {
            if (obs)
                obs->signal_notify_entered ();
            co_await dispatch.actor->notify_disconnected ();
            if (obs)
                obs->signal_notify_completed ();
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
    fw::actor_client_t *actor_client = nullptr;
    fw::framework_runtime_t *runtime = nullptr;
    fw::service_provider_t *services = nullptr;

    fw::task_t<void> start (fw::service_provider_t &provider) override
    {
        actors = &provider.get_required<fw::actor_manager_t> ();
        actor_client = &provider.get_required<fw::actor_client_t> ();
        runtime = &provider.get_required<fw::framework_runtime_t> ();
        services = &provider;
        started.set_value ();
        co_return;
    }

    void stop () noexcept override {}
};

struct linger_probe_t
{
    std::shared_ptr<std::atomic<std::int64_t>> at_close_ms =
      std::make_shared<std::atomic<std::int64_t>> (-1);
    std::shared_ptr<std::atomic<std::int64_t>> closed_at_ns =
      std::make_shared<std::atomic<std::int64_t>> (0);
    std::shared_ptr<const void> native_keepalive;
    rt::mesh::raw_mesh_node_owner_t *owner = nullptr;

    void attach (fw::app_t &app)
    {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        auto *mesh = fw::detail::app_test_access_t::mesh_host (app);
        if (!mesh || mesh->nodes ().empty ())
            return;
        const auto native = mesh->nodes ().front ()->native_node ().shared_from_this ();
        native_keepalive = native;
        owner = &native->transport ();
        rt::mesh::raw_mesh_node_owner_test_access_t::set_before_router_close (
          *owner, [at_close_ms = at_close_ms,
                   closed_at_ns = closed_at_ns] (zlink::router_socket_t &router) {
              closed_at_ns->store (std::chrono::steady_clock::now ().time_since_epoch ().count (),
                                   std::memory_order_release);
              at_close_ms->store (router.options ().linger ().count (), std::memory_order_release);
          });
#else
        (void) app;
#endif
    }

    std::chrono::milliseconds current_linger () const
    {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (!owner)
            return std::chrono::milliseconds (-1);
        return rt::mesh::raw_mesh_node_owner_test_access_t::router_linger (*owner);
#else
        return std::chrono::milliseconds (-1);
#endif
    }

    void expect_bounded (std::chrono::milliseconds remaining_deadline) const
    {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        const auto value =
          std::chrono::milliseconds (at_close_ms->load (std::memory_order_acquire));
        ASSERT_GT (remaining_deadline, 1000ms);
        EXPECT_EQ (1000ms, value);
        ASSERT_NE (owner, nullptr);
        EXPECT_EQ (0u, rt::mesh::raw_mesh_node_owner_test_access_t::peer_disconnect_calls (*owner));
#else
        (void) remaining_deadline;
#endif
    }

    void expect_zero () const
    {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        const auto value =
          std::chrono::milliseconds (at_close_ms->load (std::memory_order_acquire));
        EXPECT_EQ (0ms, value);
#endif
    }
};

struct host_state_t
{
    fw::app_t app = fw::app_t::create ();
    host_observer_t *observer = nullptr;
    std::shared_ptr<fw::location_store_t> locations;
    std::atomic_bool exited{false};
    std::atomic_int exit_code{-1};
};

struct host_t
{
    std::shared_ptr<host_state_t> state = std::make_shared<host_state_t> ();
    std::thread thread;
    linger_probe_t linger;

    host_t (std::shared_ptr<fw::location_store_t> store,
            const std::string &prefix,
            const std::string &actor_mesh_endpoint = {},
            bool local_stream = false,
            std::chrono::milliseconds timeout = 30s,
            std::shared_ptr<actor_observations_t> drop_observer = {})
    {
        auto &options = state->app.add_zlink_framework ();
        options.set_default_request_timeout (timeout);
        auto &dispatch = options.configure_dispatch ();
        dispatch.message_flow (fw::message_flow_log_mode_t::normal);
        if (drop_observer) {
            fw::detail::dispatch_options_access_t::set_observer_for_tests (
              dispatch, [obs = std::move (drop_observer)] (const fw::message_flow_event_t &event) {
                  if (obs && event.outcome == fw::message_flow_outcome_t::dropped
                      && event.packet_name == live_peer_relay_msg_t::packet_name
                      && event.message_kind == fw::dispatch_message_kind_t::send)
                      obs->signal_late_drop ();
              });
        }
        state->locations = std::move (store);
        options.add_location_store (state->locations);
        auto mesh =
          options.add_route_mesh ("game").set_automatic_routing_id_prefix (prefix).listen (
            "tcp://127.0.0.1:0");
        if (actor_mesh_endpoint.empty ()) {
            mesh.objects ()
              .server ()
              .add_entry_spot<live_peer_entry_t> ()
              .add_actor_factory<live_peer_player_t, live_peer_player_factory_t> ("player")
              .disable_relocation ();
        } else {
            mesh.objects ().client ();
            mesh.peer_connections ().connect (actor_mesh_endpoint);
        }
        if (local_stream || !actor_mesh_endpoint.empty ()) {
            options.add_stream_node ("clients")
              .bind ("tcp://127.0.0.1:0")
              .enable_actor_dispatch ()
              .register_session<live_peer_session_t> ();
        }
        auto service = std::make_unique<host_observer_t> ();
        state->observer = service.get ();
        auto started = state->observer->started.get_future ();
        state->app.add_hosted_service (std::move (service));
        const auto startup_deadline = std::chrono::steady_clock::now () + 10s;
        thread = std::thread ([state = state] {
            char name[] = "session-shutdown-live-peer";
            char *args[] = {name, nullptr};
            const int code = state->app.run (1, args);
            state->exit_code.store (code, std::memory_order_release);
            state->exited.store (true, std::memory_order_release);
        });
        struct startup_guard_t
        {
            host_t *owner;
            bool armed = true;
            ~startup_guard_t ()
            {
                if (armed)
                    (void) owner->stop_and_join (2s);
            }
        } startup_guard{this};
        if (started.wait_until (startup_deadline) != std::future_status::ready)
            throw std::runtime_error ("host startup deadline exceeded");
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          startup_deadline - std::chrono::steady_clock::now ());
        fw::test::wait_for_serving (*state->observer->services, remaining);
        linger.attach (state->app);
        startup_guard.armed = false;
    }

    ~host_t () { (void) stop_and_join (2s); }

    host_t (const host_t &) = delete;
    host_t &operator= (const host_t &) = delete;

    std::string mesh_endpoint () const
    {
        return state->observer->runtime->listener_status (fw::listener_kind_t::route_mesh, "game")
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
        // state is owned by shared_ptr with no stack references, so detaching on
        // teardown timeout avoids std::terminate without dangling memory.
        thread.detach ();
        return false;
    }
};

struct connector_client_t
{
    client::connector_t connector;
    std::promise<std::shared_ptr<client::actor_t>> bound_promise;
    std::future<std::shared_ptr<client::actor_t>> bound_future = bound_promise.get_future ();
    std::atomic_bool bound_signalled{false};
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
            if (!bound_signalled.exchange (true, std::memory_order_acq_rel))
                bound_promise.set_value (actor);
        }));
        if (!connector.connect ())
            throw std::runtime_error ("connector connect failed");
    }

    ~connector_client_t () { (void) connector.close (); }

    connector_client_t (const connector_client_t &) = delete;
    connector_client_t &operator= (const connector_client_t &) = delete;

    std::shared_ptr<client::actor_t> wait_bound (std::chrono::milliseconds timeout)
    {
        if (bound_future.wait_for (timeout) != std::future_status::ready)
            throw std::runtime_error ("connector did not receive bound actor notification");
        return bound_future.get ();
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

fw::actor_ref_t create_actor (host_t &actor_host, const std::string &actor_id)
{
    await_task (actor_host.state->observer->actors->create (fw::actor_id_t (actor_id), "player")
                  .in_mesh ("game")
                  .async ());
    auto found = await_task (actor_host.state->observer->actors->find (fw::actor_id_t (actor_id)));
    if (!found)
        throw std::runtime_error ("created actor was not found");
    return *found;
}

void wait_until_draining (host_t &host, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        if (host.state->observer->runtime->status ().state
            == fw::framework_runtime_state_t::draining)
            return;
        std::this_thread::sleep_for (1ms);
    }
    FAIL () << "host did not enter draining state within deadline";
}

void wait_until_stop_requested (host_t &host, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        if (fw::detail::app_test_access_t::stop_requested (host.state->app)
              .load (std::memory_order_acquire))
            return;
        std::this_thread::sleep_for (1ms);
    }
    FAIL () << "host did not request stop after shutdown deadline";
}

void wait_until_binding_cleared (host_t &actor_host,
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

bool wait_future (std::future<void> &future, std::chrono::milliseconds timeout)
{
    return future.wait_for (timeout) == std::future_status::ready;
}

TEST (SessionShutdownLivePeer, SessionBindingPublicationFollowsTheAcceptedIdentity)
{
    fw::completion_owner_t completion;
    const auto id = unique_id ("binding-publication");
    auto actor_obs = std::make_shared<actor_observations_t> ();
    auto session_obs = std::make_shared<session_observations_t> ();
    actor_obs_scope_t actor_scope (actor_obs);
    session_obs_scope_t session_scope (session_obs);
    auto locations = std::make_shared<rt::in_memory_location_store_t> ();
    host_t actor_host (locations, id + "-a");
    host_t session_host (locations, id + "-s", actor_host.mesh_endpoint ());
    const auto actor_ref = create_actor (actor_host, id);
    connector_client_t client (session_host.stream_endpoint ());
    auto session = session_obs->pop_session (wait_limit);
    auto *mesh = fw::detail::app_test_access_t::mesh_host (session_host.state->app);
    ASSERT_NE (nullptr, mesh);
    ASSERT_FALSE (mesh->nodes ().empty ());
    // The reservation and Actor registration can proceed, but publication cannot.
    auto &registry = mesh->nodes ().front ()->native_node ().sessions ();
    ASSERT_TRUE (registry.try_seal_all ());
    const auto bound = session.actors ().bind_or_get (actor_ref).async ().result_for (wait_limit);
    ASSERT_TRUE (bound && !*bound);
    ASSERT_TRUE (wait_future (actor_obs->session_bound_future, wait_limit));
    wait_until_binding_cleared (actor_host, actor_ref, wait_limit);
    EXPECT_EQ (0, actor_obs->disconnect_count.load ());
}

TEST (SessionShutdownLivePeer, GracefulShutdownAppliesBoundedLingerAndAllowsRebind)
{
    fw::completion_owner_t completion;
    const auto id = unique_id ("linger-rebind");
    auto actor_obs = std::make_shared<actor_observations_t> ();
    auto session_obs = std::make_shared<session_observations_t> ();
    actor_obs_scope_t actor_scope (actor_obs);
    session_obs_scope_t session_scope (session_obs);

    auto locations = std::make_shared<rt::in_memory_location_store_t> ();
    host_t actor_host (locations, id + "-a");
    host_t session_host (locations, id + "-s1", actor_host.mesh_endpoint ());
    host_t rebind_host (locations, id + "-s2", actor_host.mesh_endpoint ());
    const auto actor_ref = create_actor (actor_host, id);

    connector_client_t client (session_host.stream_endpoint ());
    auto session = session_obs->pop_session (wait_limit);
    await_task (session.actors ().bind_or_get (actor_ref).async ());
    ASSERT_TRUE (wait_future (actor_obs->session_bound_future, wait_limit));
    auto bound_actor = client.wait_bound (wait_limit);

    bound_actor->send (live_peer_relay_msg_t{"warmup"}).submit ();
    ASSERT_TRUE (wait_future (actor_obs->warmup_future, wait_limit));

    const auto started = std::chrono::steady_clock::now ();
    const auto terminal =
      session_host.state->app.shutdown (shutdown_deadline).result_for (wait_limit);
    const auto elapsed = std::chrono::steady_clock::now () - started;
    ASSERT_TRUE (session_host.wait_for_exit (wait_limit));

    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (fw::termination_outcome_t::stopped, terminal->value ().outcome);
    EXPECT_EQ (fw::termination_reason_t::none, terminal->value ().reason);
    EXPECT_LT (elapsed, fast_shutdown_bound);
    session_host.linger.expect_bounded (
      shutdown_deadline - std::chrono::duration_cast<std::chrono::milliseconds> (elapsed));

    ASSERT_TRUE (wait_future (actor_obs->first_disconnect_future, wait_limit));
    ASSERT_TRUE (wait_future (actor_obs->disconnect_completed_future, wait_limit));
    EXPECT_EQ (1, actor_obs->disconnect_count.load (std::memory_order_acquire));
    EXPECT_EQ ((std::vector<std::string>{"relay:warmup", "disconnect"}),
               actor_obs->snapshot_events ());

    wait_until_binding_cleared (actor_host, actor_ref, wait_limit);

    auto rebind_obs = std::make_shared<session_observations_t> ();
    session_scope.reset (rebind_obs);
    connector_client_t rebind_client (rebind_host.stream_endpoint ());
    auto second_session = rebind_obs->pop_session (wait_limit);
    await_task (second_session.actors ().bind_or_get (actor_ref).async ());
    EXPECT_EQ (0, actor_obs->duplicate_bind_count.load (std::memory_order_acquire));
}

TEST (SessionShutdownLivePeer,
      BlockedOnDisconnectActorStillStopsGracefullyAndDeliversSingleDisconnect)
{
    fw::completion_owner_t completion;
    const auto id = unique_id ("blocked-disconnect");
    auto actor_obs = std::make_shared<actor_observations_t> ();
    actor_obs->block_disconnect.store (true, std::memory_order_release);
    auto session_obs = std::make_shared<session_observations_t> ();
    actor_obs_scope_t actor_scope (actor_obs);
    session_obs_scope_t session_scope (session_obs);

    auto locations = std::make_shared<rt::in_memory_location_store_t> ();
    host_t actor_host (locations, id + "-a");
    host_t session_host (locations, id + "-s", actor_host.mesh_endpoint ());
    latch_release_guard_t release_guard{actor_obs, session_obs};
    const auto actor_ref = create_actor (actor_host, id);

    connector_client_t client (session_host.stream_endpoint ());
    auto session = session_obs->pop_session (wait_limit);
    await_task (session.actors ().bind_or_get (actor_ref).async ());
    ASSERT_TRUE (wait_future (actor_obs->session_bound_future, wait_limit));
    auto bound_actor = client.wait_bound (wait_limit);

    bound_actor->send (live_peer_relay_msg_t{"warmup"}).submit ();
    ASSERT_TRUE (wait_future (actor_obs->warmup_future, wait_limit));

    const auto started = std::chrono::steady_clock::now ();
    const auto terminal =
      session_host.state->app.shutdown (shutdown_deadline).result_for (wait_limit);
    const auto elapsed = std::chrono::steady_clock::now () - started;
    ASSERT_TRUE (session_host.wait_for_exit (wait_limit));

    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (fw::termination_outcome_t::stopped, terminal->value ().outcome);
    EXPECT_EQ (fw::termination_reason_t::none, terminal->value ().reason);
    EXPECT_LT (elapsed, fast_shutdown_bound);
    session_host.linger.expect_bounded (
      shutdown_deadline - std::chrono::duration_cast<std::chrono::milliseconds> (elapsed));

    ASSERT_TRUE (wait_future (actor_obs->first_disconnect_future, wait_limit));
    EXPECT_EQ (1, actor_obs->disconnect_count.load (std::memory_order_acquire));
    EXPECT_FALSE (actor_obs->disconnect_completed_signalled.load (std::memory_order_acquire));

    auto &gateway =
      actor_host.state->observer->services->get_required<fw::detail::actor_gateway_runtime_t> ();
    EXPECT_TRUE (gateway.bound_session_route_async (actor_ref).result ().value ());
    actor_obs->release ();
    ASSERT_TRUE (wait_future (actor_obs->disconnect_completed_future, wait_limit));
    EXPECT_EQ (1, actor_obs->disconnect_count.load (std::memory_order_acquire));

    wait_until_binding_cleared (actor_host, actor_ref, wait_limit);
    const auto found =
      await_task (actor_host.state->observer->actors->find (fw::actor_id_t (id)), wait_limit);
    EXPECT_TRUE (found.has_value ());
}

TEST (SessionShutdownLivePeer, InFlightExplicitDisconnectCompletesBeforeDeadlineAndDeliversOnce)
{
    fw::completion_owner_t completion;
    const auto id = unique_id ("explicit-inflight");
    auto actor_obs = std::make_shared<actor_observations_t> ();
    actor_obs->block_disconnect.store (true, std::memory_order_release);
    auto session_obs = std::make_shared<session_observations_t> ();
    actor_obs_scope_t actor_scope (actor_obs);
    session_obs_scope_t session_scope (session_obs);

    auto locations = std::make_shared<rt::in_memory_location_store_t> ();
    host_t actor_host (locations, id + "-a");
    host_t session_host (locations, id + "-s", actor_host.mesh_endpoint ());
    latch_release_guard_t release_guard{actor_obs, session_obs};
    const auto actor_ref = create_actor (actor_host, id);

    connector_client_t client (session_host.stream_endpoint ());
    auto session = session_obs->pop_session (wait_limit);
    await_task (session.actors ().bind_or_get (actor_ref).async ());
    ASSERT_TRUE (wait_future (actor_obs->session_bound_future, wait_limit));
    auto bound_actor = client.wait_bound (wait_limit);

    bound_actor->send (live_peer_notify_disconnect_msg_t{"explicit"}).submit ();
    ASSERT_TRUE (wait_future (session_obs->notify_entered_future, wait_limit));
    ASSERT_TRUE (wait_future (actor_obs->first_disconnect_future, wait_limit));

    const auto started = std::chrono::steady_clock::now ();
    auto shutdown = session_host.state->app.shutdown (shutdown_deadline);
    wait_until_draining (session_host, wait_limit);

    // Explicit notify_disconnected() started before draining awaits the Actor reply;
    // confirm shutdown actually waits before releasing the barrier.
    ASSERT_FALSE (shutdown.result_for (100ms).has_value ());
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    EXPECT_EQ (-1, session_host.linger.at_close_ms->load (std::memory_order_acquire));
#endif
    actor_obs->release ();
    const auto terminal = shutdown.result_for (wait_limit);
    const auto elapsed = std::chrono::steady_clock::now () - started;
    ASSERT_TRUE (session_host.wait_for_exit (wait_limit));
    EXPECT_TRUE (actor_obs->disconnect_completed_signalled.load (std::memory_order_acquire));
    EXPECT_TRUE (session_obs->notify_completed_signalled.load (std::memory_order_acquire));

    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (fw::termination_outcome_t::stopped, terminal->value ().outcome);
    EXPECT_EQ (fw::termination_reason_t::none, terminal->value ().reason);
    EXPECT_LT (elapsed, fast_shutdown_bound);
    session_host.linger.expect_bounded (
      shutdown_deadline - std::chrono::duration_cast<std::chrono::milliseconds> (elapsed));
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    const auto completed_ns = actor_obs->disconnect_completed_ns.load (std::memory_order_acquire);
    const auto closed_ns = session_host.linger.closed_at_ns->load (std::memory_order_acquire);
    EXPECT_GT (completed_ns, 0);
    EXPECT_GT (closed_ns, 0);
    EXPECT_LE (completed_ns, closed_ns);
#endif
    EXPECT_EQ (1, actor_obs->disconnect_count.load (std::memory_order_acquire));

    const auto pong = actor_host.state->observer->actor_client
                        ->request (fw::actor_id_t (id), live_peer_probe_msg_t{"post-release"})
                        .async<live_peer_pong_msg_t> ()
                        .result_for (wait_limit);
    ASSERT_TRUE (pong && *pong);
    EXPECT_EQ ("post-release", pong->value ().value);
    EXPECT_EQ (1, actor_obs->disconnect_count.load (std::memory_order_acquire));
}

TEST (SessionShutdownLivePeer, ContinuousSendsOnExistingSessionsStopWellBeforeDeadline)
{
    fw::completion_owner_t completion;
    const auto id = unique_id ("live-senders");
    auto actor_obs = std::make_shared<actor_observations_t> ();
    auto session_obs = std::make_shared<session_observations_t> ();
    actor_obs_scope_t actor_scope (actor_obs);
    session_obs_scope_t session_scope (session_obs);

    auto locations = std::make_shared<rt::in_memory_location_store_t> ();
    host_t actor_host (locations, id + "-a");
    host_t session_host (locations, id + "-s", actor_host.mesh_endpoint ());
    latch_release_guard_t release_guard{actor_obs, session_obs};
    std::vector<std::unique_ptr<connector_client_t>> peers;
    const auto send_live = [] (connector_client_t &peer) {
        peer.connector
          .send (
            client::packet_t{.name = "drain.live", .codec = client::codec_t::raw, .payload = {}})
          .submit ();
    };
    for (int i = 0; i < 4; ++i) {
        peers.push_back (std::make_unique<connector_client_t> (session_host.stream_endpoint ()));
        (void) session_obs->pop_session (wait_limit);
        send_live (*peers.back ());
    }
    const auto ready_by = std::chrono::steady_clock::now () + wait_limit;
    while (session_obs->live_packets < peers.size ()
           && std::chrono::steady_clock::now () < ready_by)
        std::this_thread::sleep_for (1ms);
    ASSERT_EQ (peers.size (), session_obs->live_packets.load ());

    // Keep the drain open while the other sessions send after the seal.
    session_obs->hold_next_relay = true;
    send_live (*peers.front ());
    ASSERT_TRUE (wait_future (session_obs->relay_entered_future, wait_limit));
    const auto started = std::chrono::steady_clock::now ();
    auto shutdown = session_host.state->app.shutdown (shutdown_deadline);
    wait_until_draining (session_host, wait_limit);
    std::atomic_uint submissions{0};
    std::jthread sender ([&] (std::stop_token stop) {
        while (!stop.stop_requested () && !session_host.state->exited.load ()) {
            for (auto &peer : peers) {
                if (!peer->connector.is_connected ())
                    return;
                send_live (*peer);
                ++submissions;
            }
            std::this_thread::sleep_for (1ms);
        }
    });
    while (submissions < peers.size () * 10 && std::chrono::steady_clock::now () < started + 1s)
        std::this_thread::sleep_for (1ms);
    EXPECT_GE (submissions.load (), peers.size () * 10);
    session_obs->release ();
    const auto terminal = shutdown.result_for (wait_limit);
    const auto elapsed = std::chrono::steady_clock::now () - started;
    ASSERT_TRUE (session_host.wait_for_exit (wait_limit));
    sender.request_stop ();
    sender.join ();

    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (fw::termination_outcome_t::stopped, terminal->value ().outcome);
    EXPECT_EQ (fw::termination_reason_t::none, terminal->value ().reason);
    EXPECT_LT (elapsed, fast_shutdown_bound);
    EXPECT_EQ (peers.size () + 1, session_obs->live_packets.load ());
}

enum class retirement_case_t
{
    remote,
    local,
    deadline
};

void expect_accepted_relays_before_disconnect (retirement_case_t scenario)
{
    const bool remote = scenario != retirement_case_t::local;
    const bool expire = scenario == retirement_case_t::deadline;
    fw::completion_owner_t completion;
    const auto id = unique_id ("relay-order");
    auto actor_obs = std::make_shared<actor_observations_t> ();
    auto session_obs = std::make_shared<session_observations_t> ();
    actor_obs_scope_t actor_scope (actor_obs);
    session_obs_scope_t session_scope (session_obs);

    auto locations = std::make_shared<rt::in_memory_location_store_t> ();
    host_t actor_host (locations, id + "-a", {}, !remote);
    std::unique_ptr<host_t> gateway;
    if (remote)
        gateway = std::make_unique<host_t> (locations, id + "-s", actor_host.mesh_endpoint (),
                                            false, expire ? 2s : 30s, expire ? actor_obs : nullptr);
    auto &session_host = gateway ? *gateway : actor_host;
    latch_release_guard_t release_guard{actor_obs, session_obs};
    const auto actor_ref = create_actor (actor_host, id);

    connector_client_t client (session_host.stream_endpoint ());
    auto session = session_obs->pop_session (wait_limit);
    await_task (session.actors ().bind_or_get (actor_ref).async ());
    ASSERT_TRUE (wait_future (actor_obs->session_bound_future, wait_limit));
    auto bound_actor = client.wait_bound (wait_limit);

    bound_actor->send (live_peer_relay_msg_t{"warmup"}).submit ();
    ASSERT_TRUE (wait_future (actor_obs->warmup_future, wait_limit));

    ASSERT_EQ (session_obs->relay_submitted_future.wait_for (std::chrono::seconds (0)),
               std::future_status::timeout);
    session_obs->close_on_relay = true;
    session_obs->hold_next_relay.store (true, std::memory_order_release);
    bound_actor->send (live_peer_relay_msg_t{"inflight"}).submit ();
    ASSERT_TRUE (wait_future (session_obs->relay_entered_future, wait_limit));

    (void) client.connector.close ();
    const auto closed = session.close ().result_for (wait_limit);
    ASSERT_TRUE (closed) << "connection close did not finish";
    ASSERT_TRUE (*closed) << (closed->error () ? closed->error ()->what () : "close failed");
    if (expire) {
        ASSERT_TRUE (wait_future (actor_obs->first_disconnect_future, wait_limit));
        session_obs->release ();
        ASSERT_TRUE (wait_future (session_obs->relay_submitted_future, wait_limit));
        try {
            session_obs->relay_submitted_future.get ();
            FAIL () << "late relay was accepted after retirement";
        }
        catch (const fw::framework_exception_t &error) {
            EXPECT_EQ (fw::framework_error_kind_t::unavailable, error.kind ());
        }
        ASSERT_TRUE (wait_future (actor_obs->late_drop_future, wait_limit));
        EXPECT_EQ (1, actor_obs->late_drops.load ());
        EXPECT_EQ (1, actor_obs->disconnect_count.load ());
        EXPECT_EQ ((std::vector<std::string>{"relay:warmup", "relay:inflight", "relay:inflight",
                                             "disconnect"}),
                   actor_obs->snapshot_events ());
        return;
    }
    if (!remote) {
        auto independent = actor_obs->independent_disconnect.get_future ();
        auto other_actor = create_actor (actor_host, id + "-independent");
        connector_client_t other (session_host.stream_endpoint ());
        auto other_session = session_obs->pop_session (wait_limit);
        await_task (other_session.actors ().bind_or_get (other_actor).async ());
        (void) other.wait_bound (wait_limit);
        (void) other.connector.close ();
        ASSERT_TRUE (wait_future (independent, wait_limit));
    }
    EXPECT_EQ (0, actor_obs->disconnect_count.load ());
    session_obs->release ();
    ASSERT_TRUE (wait_future (session_obs->relay_submitted_future, wait_limit));
    ASSERT_NO_THROW (session_obs->relay_submitted_future.get ());
    ASSERT_TRUE (wait_future (actor_obs->first_disconnect_future, wait_limit));
    ASSERT_TRUE (wait_future (actor_obs->disconnect_completed_future, wait_limit));
    EXPECT_EQ (1, actor_obs->disconnect_count.load ());
    EXPECT_EQ ((std::vector<std::string>{"relay:warmup", "relay:inflight", "relay:inflight",
                                         "relay:inflight", "disconnect"}),
               actor_obs->snapshot_events ());
}

TEST (SessionShutdownLivePeer, HostDeadlineSettlesPhysicalRetirementOnce)
{
    fw::completion_owner_t completion;
    const auto id = unique_id ("session-retirement");
    auto actor_obs = std::make_shared<actor_observations_t> ();
    auto session_obs = std::make_shared<session_observations_t> ();
    actor_obs_scope_t actor_scope (actor_obs);
    session_obs_scope_t session_scope (session_obs);
    auto locations = std::make_shared<rt::in_memory_location_store_t> ();
    host_t owner (locations, id + "-a");
    host_t gateway (locations, id + "-s", owner.mesh_endpoint ());
    latch_release_guard_t guard{actor_obs, session_obs};
    const auto actor = create_actor (owner, id);
    // Binding §7 and Host relocation §14 require submission even when shutdown cuts the route.
    auto &routes =
      gateway.state->observer->services->get_required<fw::detail::actor_gateway_runtime_t> ();
    routes.on_disconnect ([actor_obs] (const fw::actor_ref_t &, const auto &) {
        ++actor_obs->disconnect_count;
        actor_obs->signal_first_disconnect ();
        return fw::task_t<void> (fw::result_t<void>::success ());
    });
    connector_client_t client (gateway.stream_endpoint ());
    auto session = session_obs->pop_session (wait_limit);
    await_task (session.actors ().bind_or_get (actor).async ());
    auto bound = client.wait_bound (wait_limit);
    session_obs->hold_next_relay.store (true, std::memory_order_release);
    bound->send (live_peer_relay_msg_t{"held"}).submit ();
    ASSERT_TRUE (wait_future (session_obs->relay_entered_future, wait_limit));
    (void) client.connector.close ();
    const auto closed = session.close ().result_for (wait_limit);
    ASSERT_TRUE (closed && *closed);
    auto shutdown = gateway.state->app.shutdown (750ms);
    ASSERT_TRUE (wait_future (actor_obs->first_disconnect_future, wait_limit));
    EXPECT_FALSE (session_obs->relay_returned_signalled.load ());
    // Cancellation and shutdown §5.1 ends the suspended wait before the handler can relay.
    ASSERT_TRUE (wait_future (session_obs->relay_submitted_future, wait_limit));
    try {
        session_obs->relay_submitted_future.get ();
        FAIL () << "forced cleanup accepted a late relay";
    }
    catch (const fw::framework_exception_t &error) {
        EXPECT_EQ (fw::framework_error_kind_t::shutting_down, error.kind ());
    }
    session_obs->release ();
    const auto terminal = shutdown.result_for (wait_limit);
    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (fw::termination_outcome_t::force_stopped, terminal->value ().outcome);
    EXPECT_EQ (1, actor_obs->disconnect_count.load ());
}

TEST (SessionShutdownLivePeer, AcceptedRelaysReachTheActorBeforeOneDisconnect)
{
    expect_accepted_relays_before_disconnect (retirement_case_t::remote);
}

TEST (SessionShutdownLivePeer, DisconnectDeadlineEndsTheWaitForAcceptedRelays)
{
    expect_accepted_relays_before_disconnect (retirement_case_t::deadline);
}

TEST (SessionShutdownLivePeer, AcceptedLocalRelaysReachTheActorBeforeOneDisconnect)
{
    expect_accepted_relays_before_disconnect (retirement_case_t::local);
}

TEST (SessionShutdownLivePeer, InFlightRelayCompletesBeforeSingleDisconnectDuringGracefulShutdown)
{
    fw::completion_owner_t completion;
    const auto id = unique_id ("relay-order");
    auto actor_obs = std::make_shared<actor_observations_t> ();
    auto session_obs = std::make_shared<session_observations_t> ();
    actor_obs_scope_t actor_scope (actor_obs);
    session_obs_scope_t session_scope (session_obs);

    auto locations = std::make_shared<rt::in_memory_location_store_t> ();
    host_t actor_host (locations, id + "-a");
    host_t session_host (locations, id + "-s", actor_host.mesh_endpoint ());
    latch_release_guard_t release_guard{actor_obs, session_obs};
    const auto actor_ref = create_actor (actor_host, id);

    connector_client_t client (session_host.stream_endpoint ());
    auto session = session_obs->pop_session (wait_limit);
    await_task (session.actors ().bind_or_get (actor_ref).async ());
    ASSERT_TRUE (wait_future (actor_obs->session_bound_future, wait_limit));
    auto bound_actor = client.wait_bound (wait_limit);

    bound_actor->send (live_peer_relay_msg_t{"warmup"}).submit ();
    ASSERT_TRUE (wait_future (actor_obs->warmup_future, wait_limit));

    ASSERT_EQ (session_obs->relay_submitted_future.wait_for (std::chrono::seconds (0)),
               std::future_status::timeout);
    session_obs->hold_next_relay.store (true, std::memory_order_release);
    bound_actor->send (live_peer_relay_msg_t{"inflight"}).submit ();
    ASSERT_TRUE (wait_future (session_obs->relay_entered_future, wait_limit));

    const auto started = std::chrono::steady_clock::now ();
    auto shutdown = session_host.state->app.shutdown (shutdown_deadline);
    wait_until_draining (session_host, wait_limit);
    EXPECT_FALSE (actor_obs->first_disconnect_signalled.load (std::memory_order_acquire));

    session_obs->release ();
    ASSERT_TRUE (wait_future (session_obs->relay_submitted_future, wait_limit));
    session_obs->relay_submitted_future.get ();

    const auto terminal = shutdown.result_for (wait_limit);
    const auto elapsed = std::chrono::steady_clock::now () - started;
    ASSERT_TRUE (session_host.wait_for_exit (wait_limit));

    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (fw::termination_outcome_t::stopped, terminal->value ().outcome);
    EXPECT_EQ (fw::termination_reason_t::none, terminal->value ().reason);
    EXPECT_LT (elapsed, fast_shutdown_bound);
    session_host.linger.expect_bounded (
      shutdown_deadline - std::chrono::duration_cast<std::chrono::milliseconds> (elapsed));

    ASSERT_TRUE (wait_future (actor_obs->first_disconnect_future, wait_limit));
    ASSERT_TRUE (wait_future (actor_obs->disconnect_completed_future, wait_limit));
    EXPECT_EQ (1, actor_obs->disconnect_count.load (std::memory_order_acquire));
    EXPECT_EQ ((std::vector<std::string>{"relay:warmup", "relay:inflight", "disconnect"}),
               actor_obs->snapshot_events ());
}

struct session_descriptor_store_t final : fw::location_store_t
{
    explicit session_descriptor_store_t (std::shared_ptr<fw::location_store_t> store) :
        inner (std::move (store))
    {
    }

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        return inner->read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        return inner->write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        if (request.prefix.starts_with ("mesh-node") && hold_next_scan.exchange (false)) {
            entered.set_value ();
            co_await release.task ();
        }
        co_return co_await inner->scan (std::move (request));
    }

    std::shared_ptr<fw::location_store_t> inner;
    std::atomic_bool hold_next_scan{false};
    std::promise<void> entered;
    fw::task_completion_source_t<void> release;
};

void verify_forced_mesh_linger (bool hold_scan)
{
    fw::completion_owner_t completion;
    const auto id = unique_id ("forced-linger");
    auto actor_obs = std::make_shared<actor_observations_t> ();
    auto session_obs = std::make_shared<session_observations_t> ();
    actor_obs_scope_t actor_scope (actor_obs);
    session_obs_scope_t session_scope (session_obs);

    auto locations = std::make_shared<rt::in_memory_location_store_t> ();
    host_t actor_host (locations, id + "-a");
    auto descriptors = std::make_shared<session_descriptor_store_t> (locations);
    host_t session_host (descriptors, id + "-s", actor_host.mesh_endpoint ());
    latch_release_guard_t release_guard{actor_obs, session_obs};
    const auto actor_ref = create_actor (actor_host, id);

    connector_client_t client (session_host.stream_endpoint ());
    auto session = session_obs->pop_session (wait_limit);
    await_task (session.actors ().bind_or_get (actor_ref).async ());
    ASSERT_TRUE (wait_future (actor_obs->session_bound_future, wait_limit));
    auto bound_actor = client.wait_bound (wait_limit);

    bound_actor->send (live_peer_relay_msg_t{"warmup"}).submit ();
    ASSERT_TRUE (wait_future (actor_obs->warmup_future, wait_limit));

    session_obs->hold_next_relay.store (true, std::memory_order_release);
    session_obs->suppress_relay_after_hold.store (true, std::memory_order_release);
    bound_actor->send (live_peer_relay_msg_t{"blocked"}).submit ();
    ASSERT_TRUE (wait_future (session_obs->relay_entered_future, wait_limit));

    fw::test::scope_exit_t release_scan (
      [&] { descriptors->release.complete (fw::result_t<void>::success ()); });
    if (hold_scan) {
        auto entered = descriptors->entered.get_future ();
        descriptors->hold_next_scan = true;
        ASSERT_TRUE (wait_future (entered, wait_limit));
    } else {
        fw::test::stop_mesh_observation (session_host.state->app);
    }

    const auto started = std::chrono::steady_clock::now ();
    auto shutdown = session_host.state->app.shutdown (300ms);
    wait_until_stop_requested (session_host, 2s);
    const auto stop_elapsed = std::chrono::steady_clock::now () - started;
    EXPECT_GE (stop_elapsed, 250ms);
    EXPECT_LT (stop_elapsed, 2s);
    EXPECT_FALSE (session_obs->relay_returned_signalled.load (std::memory_order_acquire));
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    const auto linger_deadline = std::chrono::steady_clock::now () + 2s;
    bool zero_linger_observed = false;
    while (std::chrono::steady_clock::now () < linger_deadline) {
        if (session_host.linger.current_linger () == 0ms
            || session_host.linger.at_close_ms->load (std::memory_order_acquire) == 0) {
            zero_linger_observed = true;
            break;
        }
        std::this_thread::sleep_for (1ms);
    }
    EXPECT_TRUE (zero_linger_observed);
#endif
    session_obs->release ();

    const auto terminal = shutdown.result_for (wait_limit);
    ASSERT_TRUE (session_host.wait_for_exit (wait_limit));

    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (fw::termination_outcome_t::force_stopped, terminal->value ().outcome);
    EXPECT_EQ (hold_scan ? fw::termination_reason_t::teardown_failed
                         : fw::termination_reason_t::deadline_exceeded,
               terminal->value ().reason);
    session_host.linger.expect_zero ();
}

TEST (SessionShutdownLivePeer, DeadlineExpiredForcedShutdownSetsZeroMeshCloseLinger)
{
    for (const bool hold_scan : {false, true}) {
        SCOPED_TRACE (hold_scan);
        verify_forced_mesh_linger (hold_scan);
    }
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
struct blocking_packet_state_t
{
    std::atomic_bool connected_signalled{false};
    std::atomic_bool entered_signalled{false};
    std::atomic_bool completed_signalled{false};
    std::shared_ptr<fw::task_completion_source_t<void>> release_packet =
      std::make_shared<fw::task_completion_source_t<void>> ();
    std::promise<void> connected;
    std::future<void> connected_future = connected.get_future ();
    std::promise<void> entered;
    std::future<void> entered_future = entered.get_future ();
    std::promise<void> completed;
    std::future<void> completed_future = completed.get_future ();

    void signal_connected ()
    {
        if (!connected_signalled.exchange (true, std::memory_order_acq_rel))
            connected.set_value ();
    }

    void signal_entered ()
    {
        if (!entered_signalled.exchange (true, std::memory_order_acq_rel))
            entered.set_value ();
    }

    void signal_completed ()
    {
        if (!completed_signalled.exchange (true, std::memory_order_acq_rel))
            completed.set_value ();
    }

    void release () noexcept { release_packet->complete (fw::result_t<void>::success ()); }
};

class blocking_packet_session_t final : public fw::packet_stream_session_t
{
    std::shared_ptr<blocking_packet_state_t> _state;

  public:
    explicit blocking_packet_session_t (std::shared_ptr<blocking_packet_state_t> state) :
        _state (std::move (state))
    {
    }

    fw::task_t<void> on_connected (fw::stream_t &) override
    {
        _state->signal_connected ();
        co_return;
    }

    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }
    fw::task_t<void> on_actor_binding_replaced (fw::stream_t &, std::string) override { co_return; }

    fw::task_t<void> on_packet (fw::stream_t &,
                                const fw::session_message_context_t &dispatch,
                                const fw::message_t &) override
    {
        if (dispatch.packet_name == "drain.blocked") {
            _state->signal_entered ();
            co_await _state->release_packet->task ();
            _state->signal_completed ();
        }
        co_return;
    }
};

TEST (SessionShutdownLivePeer, StreamHostWaitsForAcceptedPacketCallbacksBeforeDrain)
{
    struct stream_executor_guard_t
    {
        stream_executor_guard_t () { fw::detail::configure_stream_dispatch_executor (); }
        ~stream_executor_guard_t () { fw::detail::shutdown_stream_dispatch_executor (); }
    } executor_guard;

    auto builder = fw::test::runtime_failure_builder ();
    builder.stream ("accepted-drain").bind ("tcp://127.0.0.1:0").register_session ("session");
    auto stream_runtime = fw::detail::stream_runtime_t::from (builder);
    fw::service_collection_t services;
    services.add_singleton<fw::detail::actor_gateway_runtime_t> ();
    services.add_factory<fw::session_actor_manager_t> (
      [] (fw::service_provider_t &provider) {
          return std::make_unique<fw::session_actor_manager_t> (
            provider.get_required<fw::detail::actor_gateway_runtime_t> ().manager ());
      },
      fw::service_lifetime_t::scoped);
    auto provider = services.build_provider ();
    auto listeners = std::make_shared<rt::listener_status_registry_t> ();
    auto state = std::make_shared<blocking_packet_state_t> ();
    blocking_packet_session_t session (state);
    rt::stream_host_service_t host (
      std::make_shared<rt::runtime_failure_collector_t> (), stream_runtime,
      stream_runtime.snapshots (),
      {{"session",
        [&session] (fw::service_provider_t &) -> fw::packet_stream_session_t & {
            return session;
        }}},
      30s, {}, {}, listeners);
    host.start (provider).result ().value ();
    struct host_stop_guard_t
    {
        rt::stream_host_service_t &host;
        std::shared_ptr<blocking_packet_state_t> state;
        ~host_stop_guard_t ()
        {
            state->release ();
            host.stop ();
        }
    } stop_guard{host, state};

    const auto status = listeners->find (fw::listener_kind_t::stream, "accepted-drain");
    ASSERT_TRUE (status.has_value ());
    connector_client_t client (status->endpoint);
    ASSERT_TRUE (wait_future (state->connected_future, wait_limit));

    client.connector
      .send (
        client::packet_t{.name = "drain.blocked", .codec = client::codec_t::raw, .payload = {}})
      .submit ();
    ASSERT_TRUE (wait_future (state->entered_future, wait_limit));

    EXPECT_FALSE (
      host.wait_for_accepted_callbacks_until (std::chrono::steady_clock::now () + 50ms));

    auto settled = std::async (std::launch::async, [&host] {
        return host.wait_for_accepted_callbacks_until (std::chrono::steady_clock::now () + 5s);
    });
    EXPECT_EQ (std::future_status::timeout, settled.wait_for (50ms));
    EXPECT_FALSE (state->completed_signalled.load (std::memory_order_acquire));

    state->release ();
    ASSERT_TRUE (wait_future (state->completed_future, wait_limit));
    EXPECT_EQ (std::future_status::ready, settled.wait_for (2s));
    EXPECT_TRUE (settled.get ());
}
#endif

} // namespace session_shutdown_live_peer
} // namespace
