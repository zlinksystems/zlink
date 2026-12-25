/* SPDX-License-Identifier: Elastic-2.0 */

// An exception from an application callback, and a request that a forced Shutdown cancels inside
// one, end that callback only. The host keeps serving, a request gets one error reply, and a
// one-way message leaves one zlink.dispatch_error record (handler turn and execution gate §15,
// Actor model §8).

#include "../support/telemetry_observation.hpp"
#include "host_lifecycle_ready_probe.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <zlink/framework.hpp>
#include <zlink/json.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <tuple>
#include <utility>

namespace
{
namespace fw = zlink::framework;
using namespace std::chrono_literals;

constexpr auto wait_budget = 10s;
constexpr auto failure_message = "injected handler failure";
constexpr auto event_channel = "handler-failure-events";
constexpr auto event_topic = "failure";
constexpr auto held_channel = "handler-failure-held";
constexpr auto send_channel = "handler-failure-send";

enum class route_t
{
    actor_send,
    actor_request,
    subscription,
    spot_send,
    spot_request
};

enum class fault_t
{
    none = 0,
    runtime_error = 1,
    non_standard = 2,
    // The application cancels its own work while the host is running.
    cancelled = 3
};

constexpr const char *packet_name_of (route_t route, bool task)
{
    switch (route) {
        case route_t::actor_send:
            return task ? "handler-failure.actor-send.task" : "handler-failure.actor-send";
        case route_t::actor_request:
            return task ? "handler-failure.actor-request.task" : "handler-failure.actor-request";
        case route_t::subscription:
            return task ? "handler-failure.event.task" : "handler-failure.event";
        case route_t::spot_send:
            return task ? "handler-failure.spot-send.task" : "handler-failure.spot-send";
        case route_t::spot_request:
            break;
    }
    return task ? "handler-failure.spot-request.task" : "handler-failure.spot-request";
}

template <route_t Route, bool Task> struct probe_message_t
{
    static constexpr const char *packet_name = packet_name_of (Route, Task);
    int fault{};
};

struct join_room_t
{
    static constexpr const char *packet_name = "handler-failure.join-room";
    int unused{};
};
}

template <route_t Route, bool Task> struct zlink::json::dto_traits<probe_message_t<Route, Task>>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("fault", &probe_message_t<Route, Task>::fault)};
};

template <> struct zlink::json::dto_traits<join_room_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("unused", &join_room_t::unused)};
};

// TEMPORARY-REVERT
#include <cstdio>
#include <cstdlib>
#include <dlfcn.h>
#include <execinfo.h>
namespace
{
[[noreturn]] void trace_and_abort () noexcept
{
    std::string line = "OUT: died revert=";
    const char *site = std::getenv ("CK_REVERT");
    line += site ? site : "none";
    if (const auto active = std::current_exception ()) {
        try {
            std::rethrow_exception (active);
        }
        catch (const std::exception &error) {
            line += std::string (" what=") + error.what ();
        }
        catch (...) {
            line += " non-standard";
        }
    }
    void *frames[96];
    const int count = backtrace (frames, 96);
    int shown = 0;
    for (int index = 1; index < count && shown < 9; ++index) {
        Dl_info info{};
        if (!dladdr (frames[index], &info) || !info.dli_fname)
            continue;
        char command[1024];
        std::snprintf (command, sizeof (command), "addr2line -C -f -i -p -e '%s' 0x%lx", info.dli_fname,
                       static_cast<unsigned long> (static_cast<const char *> (frames[index])
                                                   - static_cast<const char *> (info.dli_fbase) - 1));
        FILE *pipe = popen (command, "r");
        if (!pipe)
            continue;
        char text[4096];
        while (std::fgets (text, sizeof (text), pipe)) {
            std::string frame (text);
            while (!frame.empty () && frame.back () == '\n')
                frame.pop_back ();
            if (frame.find ("zlink::framework") == std::string::npos || shown >= 9)
                continue;
            ++shown;
            const auto at = frame.rfind (" at ");
            const auto place = at == std::string::npos ? std::string () : frame.substr (at);
            line += " | " + frame.substr (0, 110) + " .." + place;
        }
        pclose (pipe);
    }
    std::fprintf (stderr, "\n%s\n", line.c_str ());
    std::fflush (stderr);
    std::abort ();
}
const auto installed_trace = std::set_terminate (&trace_and_abort);
} // namespace

namespace
{
enum class leave_t
{
    completes,
    throws,
    requests,
    requests_and_yields,
    requests_after_the_stop
};

struct probe_t
{
    std::mutex mutex;
    std::condition_variable changed;
    int handled = 0;
    int left = 0;
    std::optional<bool> request_cancelled;
    leave_t leave = leave_t::completes;
    fw::channel_client_t *channels = nullptr;

    void run (int fault)
    {
        if (fault == static_cast<int> (fault_t::runtime_error))
            throw std::runtime_error (failure_message);
        if (fault == static_cast<int> (fault_t::non_standard))
            throw 7;
        if (fault == static_cast<int> (fault_t::cancelled))
            throw std::system_error (std::make_error_code (std::errc::operation_canceled));
        update ([&] { ++handled; });
    }

    template <typename TUpdate> void update (TUpdate apply)
    {
        {
            std::lock_guard lock (mutex);
            apply ();
        }
        changed.notify_all ();
    }

    template <typename TPredicate> bool wait (TPredicate reached)
    {
        std::unique_lock lock (mutex);
        return changed.wait_for (lock, wait_budget, reached);
    }
};

class actor_t final : public fw::actor_t
{
  public:
    explicit actor_t (fw::actor_context_t context) : _context (std::move (context)) {}
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }

  private:
    fw::actor_context_t _context;
};

class actor_factory_t final : public fw::actor_factory_t<actor_t>
{
  public:
    fw::task_t<std::shared_ptr<actor_t>> create (fw::actor_context_t context,
                                                 std::stop_token) override
    {
        co_return std::make_shared<actor_t> (std::move (context));
    }
};

class entry_t final : public fw::entry_spot_t<actor_t>
{
  public:
    entry_t (fw::entry_spot_context_t context, std::shared_ptr<probe_t> probe) :
        _context (std::move (context)), _probe (std::move (probe))
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ()
          .add_actor_send<&entry_t::send> ()
          .add_actor_send<&entry_t::send_task> ()
          .add_actor_send<&entry_t::join_room> ()
          .add_actor_request<&entry_t::request> ()
          .add_actor_request<&entry_t::request_task> ();
    }
    fw::task_t<void> on_actor_joined (actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (actor_t &) override { co_return; }

    void send (actor_t &,
               fw::message_context_t &,
               const probe_message_t<route_t::actor_send, false> &message)
    {
        _probe->run (message.fault);
    }
    fw::task_t<void> send_task (actor_t &,
                                fw::message_context_t &,
                                const probe_message_t<route_t::actor_send, true> &message)
    {
        _probe->run (message.fault);
        co_return;
    }
    int request (actor_t &,
                 fw::message_context_t &,
                 const probe_message_t<route_t::actor_request, false> &message)
    {
        _probe->run (message.fault);
        return 1;
    }
    fw::task_t<int> request_task (actor_t &,
                                  fw::message_context_t &,
                                  const probe_message_t<route_t::actor_request, true> &message)
    {
        _probe->run (message.fault);
        co_return 1;
    }
    void join_room (actor_t &actor, fw::message_context_t &, const join_room_t &)
    {
        actor.context ().join_spot (fw::spot_id_t ("room-1")).defer ();
    }

  private:
    fw::entry_spot_context_t _context;
    std::shared_ptr<probe_t> _probe;
};

class room_t;

struct leave_timer_t
{
    fw::task_t<void> handle (room_t &room, const fw::timer_tick_t &);
};

class room_t final : public fw::spot_t<actor_t>
{
  public:
    room_t (fw::spot_context_t context, std::shared_ptr<probe_t> probe) :
        _context (std::move (context)), _probe (std::move (probe))
    {
    }
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ()
          .add_handler<&room_t::send> ()
          .add_handler<&room_t::send_task> ()
          .add_handler<&room_t::request> ()
          .add_handler<&room_t::request_task> ()
          .add_subscribe<&room_t::event> (event_channel, event_topic)
          .add_subscribe<&room_t::event_task> (event_channel, event_topic)
          // An Actor handler registers this Spot's Join admission for actor_t.
          .add_actor_send<&room_t::member_send> ();
        if (_probe->leave != leave_t::completes)
            _timer = _context.add_timer<leave_timer_t> ("leave", 5ms);
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (actor_t &actor) override
    {
        _member = &actor;
        co_return;
    }
    fw::task_t<void> on_leave_actor (actor_t &) override
    {
        _probe->update ([&] { ++_probe->left; });
        if (_probe->leave == leave_t::throws)
            throw std::runtime_error (failure_message);
        if (_probe->leave == leave_t::requests_after_the_stop) {
            try {
                auto held = _probe->channels->request (held_channel, std::string ("held"));
                held.timeout (1h);
                (void) co_await held.async<std::string> ();
            }
            catch (const std::exception &) {
                // The stop ended this wait. The request below starts after the stop.
            }
        }
        try {
            auto call = _probe->channels->request (held_channel, std::string ("leave"));
            call.timeout (1h);
            if (_probe->leave == leave_t::requests_and_yields)
                (void) co_await call.yield<std::string> ();
            else
                (void) co_await call.async<std::string> ();
            _probe->update ([&] { _probe->request_cancelled = false; });
        }
        catch (const std::exception &error) {
            const auto *framework = dynamic_cast<const fw::framework_exception_t *> (&error);
            const bool cancelled =
              framework ? framework->kind () == fw::framework_error_kind_t::shutting_down
                        : fw::detail::is_cancellation_exception (error);
            _probe->update ([&] { _probe->request_cancelled = cancelled; });
            throw;
        }
    }

    fw::task_t<void> leave_member ()
    {
        if (!_member)
            co_return;
        auto &member = *std::exchange (_member, nullptr);
        // leave_actor called before the handler first suspends runs after the turn. After a
        // suspension it runs inside the turn, and so does on_leave_actor.
        while (fw::detail::spot_context_access_t::state (_context)->is_current_callback_thread ()) {
            auto resumed = _context.run_cpu_worker ([] {});
            co_await resumed.async ();
        }
        co_await _context.leave_actor (member);
    }

    void send (const probe_message_t<route_t::spot_send, false> &message)
    {
        _probe->run (message.fault);
    }
    fw::task_t<void> send_task (const probe_message_t<route_t::spot_send, true> &message)
    {
        _probe->run (message.fault);
        co_return;
    }
    int request (const probe_message_t<route_t::spot_request, false> &message)
    {
        _probe->run (message.fault);
        return 1;
    }
    fw::task_t<int> request_task (const probe_message_t<route_t::spot_request, true> &message)
    {
        _probe->run (message.fault);
        co_return 1;
    }
    void event (const probe_message_t<route_t::subscription, false> &message)
    {
        _probe->run (message.fault);
    }
    fw::task_t<void> event_task (const probe_message_t<route_t::subscription, true> &message)
    {
        _probe->run (message.fault);
        co_return;
    }
    void member_send (actor_t &, fw::message_context_t &, const join_room_t &) {}

  private:
    fw::spot_context_t _context;
    std::shared_ptr<probe_t> _probe;
    std::optional<fw::timer_t> _timer;
    actor_t *_member = nullptr;
};

fw::task_t<void> leave_timer_t::handle (room_t &room, const fw::timer_tick_t &)
{
    return room.leave_member ();
}

std::string_view field (const fw::log_record_t &event, std::string_view key)
{
    const auto found = std::ranges::find (event.fields, key, &fw::log_field_t::key);
    return found == event.fields.end () ? std::string_view{} : std::string_view (found->value);
}

bool is_handler_exception (const fw::log_record_t &event)
{
    return field (event, "event_id") == "zlink.dispatch_error"
           && field (event, "reason") == "handler_exception";
}

using records_t = fw::test::telemetry_observations_t<fw::log_record_t>;

bool wait_handler_exception (records_t &records)
{
    std::unique_lock lock (records.mutex);
    return records.changed.wait_for (lock, wait_budget, [&] {
        return std::ranges::any_of (records.events, is_handler_exception);
    });
}

class running_app_t
{
  public:
    ~running_app_t () { join (); }

    // The caller configures `app` first.
    bool start ()
    {
        auto ready = std::make_unique<fw::test::host_lifecycle::ready_host_probe_t> ();
        auto *probe = ready.get ();
        app.add_hosted_service (std::move (ready));
        _thread = std::thread ([this] {
            char name[] = "handler-failure";
            char *arguments[]{name, nullptr};
            _exit_code = app.run (1, arguments);
        });
        return probe->wait_ready (wait_budget);
    }

    int join ()
    {
        if (_thread.joinable ()) {
            app.stop ();
            _thread.join ();
        }
        return _exit_code;
    }

    fw::app_t app = fw::app_t::create ();

  private:
    std::thread _thread;
    int _exit_code = -1;
};

class spot_host_t
{
  public:
    void start (const std::string &held_endpoint = {})
    {
        _host.app.logging ().use_provider (
          "handler-failure", [records = records] (const auto &event) { records->record (event); });
        auto &options = _host.app.add_zlink_framework ();
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin = 1ms;
        options.add_location_store (std::make_shared<fw::runtime::in_memory_location_store_t> ());
        if (!held_endpoint.empty ())
            options.add_client_server_channel (held_channel).client ().connect (held_endpoint);
        auto mesh = options.add_route_mesh ("handler-failure");
        mesh.set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from ("handler-failure"))
          .listen ("tcp://127.0.0.1:0")
          .add_entry_spot<entry_t> ([probe = probe] (auto context) {
              return std::make_shared<entry_t> (std::move (context), probe);
          })
          .add_actor_factory<actor_t, actor_factory_t> (
            "player", std::make_shared<actor_factory_t> (),
            [] (auto &factory) { factory.disable_relocation (); })
          .add_spot_factory<room_t> (
            "room",
            [probe = probe] (auto context) {
                return std::make_shared<room_t> (std::move (context), probe);
            },
            [] (auto &factory) { factory.disable_relocation (); });
        mesh.channel (event_channel).server ();
        ASSERT_TRUE (_host.start ());
        services = _host.app.advanced ().services ().build_provider ();
        if (!held_endpoint.empty ())
            probe->channels = &services->get_required<fw::channel_client_t> ();
        ASSERT_TRUE (services->get_required<fw::actor_manager_t> ()
                       .get_or_create (actor_id, "player")
                       .async ()
                       .result ());
        ASSERT_TRUE (services->get_required<fw::spot_manager_t> ()
                       .get_or_create (room_id, "room")
                       .async ()
                       .result ());
    }

    void join_room ()
    {
        ASSERT_TRUE (services->get_required<fw::actor_client_t> ()
                       .send (actor_id, join_room_t{})
                       .async ()
                       .result ());
    }

    // The failure of a finished call, or an empty value when the call has not finished in time.
    template <bool Task> std::optional<std::exception_ptr> submit (route_t route, fault_t fault)
    {
        const auto value = static_cast<int> (fault);
        const auto finish = [] (const auto &call) -> std::optional<std::exception_ptr> {
            const auto result = call.result_for (wait_budget);
            if (!result)
                return std::nullopt;
            return *result ? std::exception_ptr{} : result->exception ();
        };
        auto &actors = services->get_required<fw::actor_client_t> ();
        auto &spots = services->get_required<fw::route_client_t> ();
        switch (route) {
            case route_t::actor_send:
                return finish (
                  actors.send (actor_id, probe_message_t<route_t::actor_send, Task>{value})
                    .async ());
            case route_t::actor_request:
                return finish (
                  actors.request (actor_id, probe_message_t<route_t::actor_request, Task>{value})
                    .template async<int> ());
            case route_t::subscription:
                return finish (services->get_required<fw::spot_publisher_client_t> ()
                                 .publish (event_channel, event_topic,
                                           probe_message_t<route_t::subscription, Task>{value})
                                 .async ());
            case route_t::spot_send:
                return finish (
                  spots.send_to_spot (room_id, probe_message_t<route_t::spot_send, Task>{value})
                    .async ());
            case route_t::spot_request:
                break;
        }
        return finish (
          spots.request_to_spot (room_id, probe_message_t<route_t::spot_request, Task>{value})
            .template async<int> ());
    }

    fw::app_t &app () { return _host.app; }
    int join () { return _host.join (); }

    const fw::actor_id_t actor_id{"player-1"};
    const fw::spot_id_t room_id{"room-1"};
    std::shared_ptr<probe_t> probe = std::make_shared<probe_t> ();
    std::shared_ptr<records_t> records = std::make_shared<records_t> ();
    std::optional<fw::service_provider_t> services;

  private:
    running_app_t _host;
};

struct failure_case_t
{
    const char *name;
    route_t route;
    bool task;
    fault_t fault;
};

class HandlerFailure : public testing::TestWithParam<failure_case_t>
{
};

TEST_P (HandlerFailure, EndsOnlyItsOwnMessage)
{
    const auto route = GetParam ().route;
    const auto task = GetParam ().task;
    const auto fault = GetParam ().fault;
    spot_host_t host;
    ASSERT_NO_FATAL_FAILURE (host.start ());
    const auto submit = [&] (fault_t selected) {
        return task ? host.submit<true> (route, selected) : host.submit<false> (route, selected);
    };

    const auto failed = submit (fault);
    ASSERT_TRUE (failed.has_value ()) << "the call did not finish";
    if (route == route_t::actor_request || route == route_t::spot_request) {
        ASSERT_TRUE (*failed) << "a failed request must end with an error";
        try {
            std::rethrow_exception (*failed);
        }
        catch (const fw::framework_exception_t &error) {
            EXPECT_EQ (fw::framework_error_kind_t::internal_failure, error.kind ());
            if (fault == fault_t::runtime_error)
                EXPECT_STREQ (failure_message, error.what ());
        }
        catch (const std::exception &error) {
            ADD_FAILURE () << "the reply is not a Framework error: " << error.what ();
        }
    } else {
        // A one-way call ends at admission, so the handler failure does not reach it.
        EXPECT_FALSE (*failed);
        // A failed Actor send leaves no zlink.dispatch_error yet.
        if (route != route_t::actor_send)
            EXPECT_TRUE (wait_handler_exception (*host.records));
    }

    const auto next = submit (fault_t::none);
    ASSERT_TRUE (next.has_value ()) << "the next call did not finish";
    EXPECT_FALSE (*next);
    EXPECT_TRUE (host.probe->wait ([&] { return host.probe->handled == 1; }));
    EXPECT_EQ (0, host.join ());
}

INSTANTIATE_TEST_SUITE_P (
  Handlers,
  HandlerFailure,
  testing::Values (
    failure_case_t{"actor_send_sync", route_t::actor_send, false, fault_t::runtime_error},
    failure_case_t{"actor_send_task", route_t::actor_send, true, fault_t::runtime_error},
    failure_case_t{"actor_send_non_standard", route_t::actor_send, true, fault_t::non_standard},
    failure_case_t{"actor_request_sync", route_t::actor_request, false, fault_t::runtime_error},
    failure_case_t{"actor_request_task", route_t::actor_request, true, fault_t::runtime_error},
    failure_case_t{"actor_request_non_standard", route_t::actor_request, true,
                   fault_t::non_standard},
    failure_case_t{"subscription_sync", route_t::subscription, false, fault_t::runtime_error},
    failure_case_t{"subscription_task", route_t::subscription, true, fault_t::runtime_error},
    failure_case_t{"subscription_non_standard", route_t::subscription, true, fault_t::non_standard},
    failure_case_t{"spot_send_sync", route_t::spot_send, false, fault_t::runtime_error},
    failure_case_t{"spot_send_task", route_t::spot_send, true, fault_t::runtime_error},
    failure_case_t{"spot_send_non_standard", route_t::spot_send, true, fault_t::non_standard},
    failure_case_t{"spot_request_sync", route_t::spot_request, false, fault_t::runtime_error},
    failure_case_t{"spot_request_task", route_t::spot_request, true, fault_t::runtime_error},
    failure_case_t{"spot_request_non_standard", route_t::spot_request, true, fault_t::non_standard},
    failure_case_t{"spot_request_sync_cancelled", route_t::spot_request, false, fault_t::cancelled},
    failure_case_t{"spot_request_task_cancelled", route_t::spot_request, true, fault_t::cancelled}),
  [] (const auto &info) { return std::string (info.param.name); });

struct channel_send_handler_t
{
    void handle (const std::string &message)
    {
        if (message == "fail")
            throw std::runtime_error (failure_message);
        handled->complete (fw::result_t<void>::success ());
    }

    inline static std::shared_ptr<fw::task_completion_source_t<void>> handled;
};

// A RouteMesh channel never selects the sending MeshNode, so the handler runs on a second host.
TEST (ChannelSendFailure, LeavesOneDispatchErrorRecord)
{
    channel_send_handler_t::handled = std::make_shared<fw::task_completion_source_t<void>> ();
    const auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    const auto records = std::make_shared<records_t> ();
    const auto configure = [&] (fw::zlink_framework_options_t &options, std::string routing_id) {
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin = 1ms;
        options.add_location_store (store);
        auto mesh = options.add_route_mesh (send_channel);
        mesh.set_routing_id (zlink::routing_id_t::from (routing_id)).listen ("tcp://127.0.0.1:0");
        return mesh;
    };
    running_app_t server;
    server.app.logging ().use_provider ("handler-failure",
                                        [records] (const auto &event) { records->record (event); });
    server.app.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
        configure (options, "handler-failure-server")
          .channel (send_channel)
          .server ()
          .add_send_handler<channel_send_handler_t, std::string> ();
    });
    auto server_services = server.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (server.start ());
    const auto endpoint = server_services.get_required<fw::framework_runtime_t> ()
                            .listener_status (fw::listener_kind_t::route_mesh, send_channel)
                            .endpoint;
    ASSERT_FALSE (endpoint.empty ());

    running_app_t client;
    client.app.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        auto mesh = configure (options, "handler-failure-client");
        mesh.peer_connections ().connect (endpoint);
        mesh.channel (send_channel).client ();
    });
    auto client_services = client.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (client.start ());
    auto &meshes = client_services.get_required<fw::route_mesh_runtime_t> ();
    const auto deadline = std::chrono::steady_clock::now () + wait_budget;
    while (meshes.snapshot (send_channel)->ready_peer_count == 0
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    ASSERT_GT (meshes.snapshot (send_channel)->ready_peer_count, 0u);

    auto &routes = client_services.get_required<fw::route_client_t> ();
    ASSERT_TRUE (routes.send_to_channel (send_channel, std::string ("fail")).async ().result ());
    ASSERT_TRUE (routes.send_to_channel (send_channel, std::string ("next")).async ().result ());
    EXPECT_TRUE (channel_send_handler_t::handled->task ().result_for (wait_budget))
      << "the next message did not run";
    EXPECT_TRUE (wait_handler_exception (*records)) << "the failed send left no record";
    EXPECT_EQ (0, client.join ());
    EXPECT_EQ (0, server.join ());
    fw::test::acknowledge_delivery (std::chrono::steady_clock::now () + wait_budget);
    EXPECT_EQ (1, std::ranges::count_if (records->snapshot (), is_handler_exception));
}

TEST (LeaveFailure, ExceptionInsideATimerTurnKeepsTheHost)
{
    spot_host_t host;
    host.probe->leave = leave_t::throws;
    ASSERT_NO_FATAL_FAILURE (host.start ());
    ASSERT_NO_FATAL_FAILURE (host.join_room ());
    ASSERT_TRUE (host.probe->wait ([&] { return host.probe->left == 1; }));

    const auto next = host.submit<false> (route_t::spot_request, fault_t::none);
    ASSERT_TRUE (next.has_value ()) << "the room did not run its next message";
    EXPECT_FALSE (*next);
    EXPECT_EQ (0, host.join ());
}

// A Spot without a queue runs the work inline, so its completion runs in a noexcept callback.
TEST (LeaveFailure, ExceptionOfTheInlineCompletionKeepsTheProcess)
{
    const auto spot = std::make_shared<fw::detail::spot_context_state_t> ();
    bool failed = false;
    spot->run_serial_task_async (
      "leave",
      [] () -> fw::task_t<void> {
          throw std::runtime_error (failure_message);
          co_return;
      },
      [&failed] (fw::result_t<void> left) {
          failed = !left;
          throw std::runtime_error ("state lane is closed");
      });
    EXPECT_TRUE (failed);
}

// Holds every reply until the test releases it.
struct held_handler_t
{
    using request_type = std::string;
    using reply_type = std::string;

    fw::task_t<std::string> handle (const std::string &)
    {
        auto released = release->task ();
        arrived->complete (fw::result_t<void>::success ());
        co_await released;
        co_return "released";
    }

    inline static std::shared_ptr<fw::task_completion_source_t<void>> arrived;
    inline static std::shared_ptr<fw::task_completion_source_t<void>> release;
};

class ForcedStop : public testing::TestWithParam<leave_t>
{
};

// Host relocation flow §14: the Shutdown deadline cancels the work that is still running. The
// peer answers only after this host has ended, so the request can end only by that cancellation.
TEST_P (ForcedStop, CancelsARequestOfALeaveInsideATimerTurn)
{
    held_handler_t::arrived = std::make_shared<fw::task_completion_source_t<void>> ();
    held_handler_t::release = std::make_shared<fw::task_completion_source_t<void>> ();
    running_app_t peer;
    peer.app.add_zlink_framework ([] (fw::zlink_framework_options_t &options) {
        options.add_location_store (std::make_shared<fw::runtime::in_memory_location_store_t> ());
        options.add_client_server_channel (held_channel)
          .server ()
          .listen ()
          .add_request_handler<held_handler_t, std::string, std::string> ();
    });
    auto peer_services = peer.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (peer.start ());
    struct release_on_exit_t
    {
        ~release_on_exit_t ()
        {
            held_handler_t::release->complete (fw::result_t<void>::success ());
        }
    } release_on_exit;
    const auto endpoint = peer_services.get_required<fw::framework_runtime_t> ()
                            .listener_status (fw::listener_kind_t::client_server, held_channel)
                            .endpoint;
    ASSERT_FALSE (endpoint.empty ());

    spot_host_t host;
    host.probe->leave = GetParam ();
    ASSERT_NO_FATAL_FAILURE (host.start (endpoint));
    ASSERT_NO_FATAL_FAILURE (host.join_room ());
    ASSERT_TRUE (held_handler_t::arrived->task ().result_for (wait_budget))
      << "the request of on_leave_actor did not reach the peer";

    const auto stopped = host.app ().shutdown (100ms).result_for (wait_budget);
    ASSERT_TRUE (stopped && *stopped);
    EXPECT_EQ (fw::termination_outcome_t::force_stopped, stopped->value ().outcome);
    EXPECT_EQ (fw::termination_reason_t::deadline_exceeded, stopped->value ().reason);
    EXPECT_EQ (0, host.join ()) << "cancelled work is not a failure of run()";
    ASSERT_TRUE (host.probe->wait ([&] { return host.probe->request_cancelled.has_value (); }));
    EXPECT_TRUE (*host.probe->request_cancelled);
}

INSTANTIATE_TEST_SUITE_P (Leave,
                          ForcedStop,
                          testing::Values (leave_t::requests,
                                           leave_t::requests_and_yields,
                                           leave_t::requests_after_the_stop),
                          [] (const auto &info) {
                              return std::string (info.param == leave_t::requests ? "async"
                                                  : info.param == leave_t::requests_and_yields
                                                    ? "yield"
                                                    : "after_the_stop");
                          });
} // namespace
