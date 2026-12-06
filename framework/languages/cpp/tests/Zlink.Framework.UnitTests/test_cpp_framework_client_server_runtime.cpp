/* SPDX-License-Identifier: Elastic-2.0 */
#include "channel-header-v1.pb.h"
#include "mailbox_claim_fixture.hpp"
#include "same_owner_claim_controls.hpp"
#include <zlink/json.hpp>
#include "../support/runtime_failure_fixture.hpp"
#include "../support/scope_exit.hpp"
#include "../support/telemetry_observation.hpp"

#include "runtime/client_server/raw_client_server_owner.hpp"
#include "runtime/client_server/client_server_location_runtime.hpp"
#include "runtime/client_server/client_server_failure_mapper.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/diagnostics/topology_projection.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "test_completion_poller_driver.hpp"
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>

#include <zlink/framework.hpp>

#include <array>
#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <future>
#include <fstream>
#include <memory>
#include <map>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace zlink::framework::runtime::client_server
{
// Reaches the two steps of one status query so a test can order two queries between them.
struct client_server_location_runtime_test_access_t
{
    static task_t<void> drain (client_server_location_runtime_t &runtime,
                               std::shared_ptr<raw_client_server_server_t> server)
    {
        return handler_coroutine_executor ().submit<void> (
          [&runtime, server] { return runtime.drain_server_owner (server, "overlap"); });
    }

    static client_server_channel_snapshot_t
    query_projection (const client_server_location_runtime_t &runtime, std::string channel_name)
    {
        return runtime.query_projection_task (std::move (channel_name)).result ().value ();
    }

    static client_server_channel_snapshot_t
    complete_query (const client_server_location_runtime_t &runtime,
                    client_server_channel_snapshot_t projection)
    {
        return runtime.complete_query_task (std::move (projection)).result ().value ();
    }
};
} // namespace zlink::framework::runtime::client_server

namespace client_server = zlink::framework::runtime::client_server;
namespace protocol = zlink::framework::runtime::protocol;
using namespace std::chrono_literals;

namespace
{

std::vector<std::uint8_t> bytes (const std::string &value)
{
    return {value.begin (), value.end ()};
}

struct network_probe_message_t
{
    static constexpr const char *packet_name = "metadata.send";
};

}

template <> struct zlink::json::dto_traits<network_probe_message_t>
{
    static constexpr auto fields = std::tuple{};
};

namespace
{

struct network_probe_handler_t
{
    using message_type = network_probe_message_t;

    void handle (const network_probe_message_t &) {}
};

struct slow_send_handler_t
{
    using message_type = network_probe_message_t;
    void handle (const network_probe_message_t &)
    {
        std::this_thread::sleep_for (150ms);
        completed.store (true, std::memory_order_release);
    }
    inline static std::atomic_bool completed{false};
};

void verify_client_server_send_does_not_wait_on_infrastructure_worker ()
{
    slow_send_handler_t::completed.store (false, std::memory_order_release);
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.handlers ().group ("slow-send").add_send<slow_send_handler_t> ();
        auto channel = options.add_client_server_channel ("slow-send");
        channel.server ().listen ().add_handler_group ("slow-send");
        channel.client ();
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<zlink::framework::client_server_runtime_t> ();
    auto &channels = provider.get_required<zlink::framework::channel_client_t> ();
    char program[] = "client-server-slow-send";
    char *arguments[] = {program, nullptr};
    std::thread app_thread ([&] { (void) app.run (1, arguments); });
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!runtime.snapshot ("slow-send").is_ready && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (runtime.snapshot ("slow-send").is_ready);
    auto &concrete = dynamic_cast<client_server::client_server_location_runtime_t &> (runtime);
    concrete.stop ();
    concrete.start ();
    assert (&provider.get_required<zlink::framework::client_server_runtime_t> () == &runtime);
    const auto submitted =
      channels.send ("slow-send", network_probe_message_t{}).async ().result ();
    assert (submitted);
    while (!slow_send_handler_t::completed.load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (slow_send_handler_t::completed.load (std::memory_order_acquire));
    app.stop ();
    app_thread.join ();
}

struct owner_gate_request_t
{
    static constexpr const char *packet_name = "owner-gate.request";
};
}

template <> struct zlink::json::dto_traits<owner_gate_request_t>
{
    static constexpr auto fields = std::tuple{};
};

namespace
{

struct owner_gate_send_t
{
    static constexpr const char *packet_name = "owner-gate.send";
};
}

template <> struct zlink::json::dto_traits<owner_gate_send_t>
{
    static constexpr auto fields = std::tuple{};
};

namespace
{

struct owner_gate_request_handler_t
{
    using request_type = owner_gate_request_t;
    using reply_type = std::string;
    zlink::framework::task_t<std::string> handle (const owner_gate_request_t &)
    {
        const auto turn = starts.fetch_add (1, std::memory_order_acq_rel) + 1;
        if (turn == 1) {
            auto result = co_await first->task ();
            finished.fetch_add (1, std::memory_order_acq_rel);
            co_return result;
        }
        co_return "second";
    }
    inline static std::atomic_int starts{0};
    inline static std::atomic_int finished{0};
    inline static std::shared_ptr<zlink::framework::task_completion_source_t<std::string>> first;
};

struct owner_gate_send_handler_t
{
    using message_type = owner_gate_send_t;
    void handle (const owner_gate_send_t &)
    {
        std::this_thread::sleep_for (2ms);
        calls.fetch_add (1, std::memory_order_acq_rel);
    }
    inline static std::atomic_int calls{0};
};

struct other_owner_request_t
{
    static constexpr const char *packet_name = "other-owner.request";
};
}

template <> struct zlink::json::dto_traits<other_owner_request_t>
{
    static constexpr auto fields = std::tuple{};
};

namespace
{

struct other_owner_request_handler_t
{
    using request_type = other_owner_request_t;
    using reply_type = std::string;
    std::string handle (const other_owner_request_t &) { return "other"; }
};

struct same_owner_probe_request_t
{
    static constexpr const char *packet_name = "same-owner.probe";
    int id = 0;
};
}

template <> struct zlink::json::dto_traits<same_owner_probe_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("id", &same_owner_probe_request_t::id)};
};

namespace
{

struct same_owner_probe_state_t
{
    std::mutex mutex;
    std::condition_variable changed;
    bool first_entered = false;
    bool release_first = false;
    bool second_entered = false;
};

struct same_owner_probe_handler_t
{
    using request_type = same_owner_probe_request_t;
    using reply_type = int;

    int handle (const same_owner_probe_request_t &request)
    {
        auto current = state;
        if (request.id == 1) {
            std::unique_lock lock (current->mutex);
            current->first_entered = true;
            current->changed.notify_all ();
            current->changed.wait (lock, [&] { return current->release_first; });
        } else {
            std::lock_guard lock (current->mutex);
            current->second_entered = true;
            current->changed.notify_all ();
        }
        return request.id;
    }

    inline static std::shared_ptr<same_owner_probe_state_t> state;
};

class gated_probe_actor_t final : public zlink::framework::actor_t
{
  public:
    explicit gated_probe_actor_t (zlink::framework::actor_context_t context) :
        _context (std::move (context))
    {
    }

    zlink::framework::actor_context_t &context () noexcept override { return _context; }
    const zlink::framework::actor_context_t &context () const noexcept override { return _context; }

  private:
    zlink::framework::actor_context_t _context;
};

class gated_probe_actor_factory_t final
    : public zlink::framework::actor_factory_t<gated_probe_actor_t>
{
  public:
    zlink::framework::task_t<std::shared_ptr<gated_probe_actor_t>>
    create (zlink::framework::actor_context_t context, std::stop_token) override
    {
        co_return std::make_shared<gated_probe_actor_t> (std::move (context));
    }
};

class gated_probe_entry_spot_t final : public zlink::framework::entry_spot_t<gated_probe_actor_t>
{
  public:
    explicit gated_probe_entry_spot_t (zlink::framework::entry_spot_context_t context) :
        _context (std::move (context))
    {
    }

    zlink::framework::entry_spot_context_t &context () noexcept override { return _context; }
    const zlink::framework::entry_spot_context_t &context () const noexcept override
    {
        return _context;
    }

    void configure () override
    {
        _context.handlers ().add_actor_request<&gated_probe_entry_spot_t::on_request> ();
    }

    zlink::framework::task_t<zlink::framework::actor_create_response_t>
    on_create_actor (gated_probe_actor_t &, const zlink::framework::message_t &) override
    {
        co_return zlink::framework::actor_create_response_t::accept ();
    }

    zlink::framework::task_t<void> on_actor_joined (gated_probe_actor_t &) override { co_return; }
    zlink::framework::task_t<void> on_leave_actor (gated_probe_actor_t &) override { co_return; }
    zlink::framework::task_t<void> on_disconnect_actor (gated_probe_actor_t &) override
    {
        co_return;
    }

    int on_request (gated_probe_actor_t &,
                    zlink::framework::message_context_t &,
                    const same_owner_probe_request_t &request)
    {
        return same_owner_probe_handler_t{}.handle (request);
    }

  private:
    zlink::framework::entry_spot_context_t _context;
};

bool run_same_owner_probe_case (zlink::framework::channel_client_t &channels,
                                std::string first_channel,
                                std::string second_channel)
{
    auto state = std::make_shared<same_owner_probe_state_t> ();
    same_owner_probe_handler_t::state = state;
    auto first =
      channels.request_to_channel (std::move (first_channel), same_owner_probe_request_t{1})
        .async<int> ();
    {
        std::unique_lock lock (state->mutex);
        assert (state->changed.wait_for (lock, 5s, [&] { return state->first_entered; }));
    }
    auto second =
      channels.request_to_channel (std::move (second_channel), same_owner_probe_request_t{2})
        .async<int> ();
    bool started_before_release = false;
    {
        std::unique_lock lock (state->mutex);
        started_before_release =
          state->changed.wait_for (lock, 5s, [&] { return state->second_entered; });
        state->release_first = true;
    }
    state->changed.notify_all ();
    const auto first_result = first.result_for (5s);
    const auto second_result = second.result_for (5s);
    assert (first_result && first_result->value () == 1);
    assert (second_result && second_result->value () == 2);
    return started_before_release;
}

bool verify_same_owner_blocking_public_api_repro ()
{
    auto app = zlink::framework::app_t::create ();
    if (const auto *log = std::getenv ("ZLINK_CPP_SAME_OWNER_FLOW_LOG"))
        app.logging ().use_file (std::string (log) + ".channel");
    app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.handlers ().group ("same-owner-probe").add<same_owner_probe_handler_t> ();
        for (const auto &name : {"same-owner-probe-a", "actor:same-owner-probe-b"}) {
            auto channel = options.add_client_server_channel (name);
            channel.server ().listen ().add_handler_group ("same-owner-probe");
            channel.client ();
        }
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<zlink::framework::client_server_runtime_t> ();
    auto &channels = provider.get_required<zlink::framework::channel_client_t> ();
    app.set_message_flow_mode (zlink::framework::message_flow_log_mode_t::normal);
    char program[] = "same-owner-blocking-repro";
    char *arguments[] = {program, nullptr};
    std::thread app_thread ([&] { (void) app.run (1, arguments); });
    const auto deadline = std::chrono::steady_clock::now () + 10s;
    while (
      (!runtime.is_ready ("same-owner-probe-a") || !runtime.is_ready ("actor:same-owner-probe-b"))
      && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (runtime.is_ready ("same-owner-probe-a")
            && runtime.is_ready ("actor:same-owner-probe-b"));

    int same_owner_started = 0;
    int different_owner_started = 0;
    int raw_channel_started = 0;
    for (int i = 0; i < 20; ++i) {
        same_owner_started +=
          run_same_owner_probe_case (channels, "same-owner-probe-a", "same-owner-probe-a");
        different_owner_started +=
          run_same_owner_probe_case (channels, "same-owner-probe-a", "actor:same-owner-probe-b");
        raw_channel_started += run_same_owner_probe_case (channels, "actor:same-owner-probe-b",
                                                          "actor:same-owner-probe-b");
    }
    std::fprintf (stdout,
                  "same-owner B before release: %d/20; different-owner B before release: %d/20\n",
                  same_owner_started, different_owner_started);
    std::fprintf (stdout, "raw Channel with Actor-looking name B before release: %d/20\n",
                  raw_channel_started);
    std::fflush (stdout);
    app.stop ();
    app_thread.join ();
    assert (different_owner_started == 20);
    return same_owner_started == 20 && raw_channel_started == 20;
}

bool gated_owner_failure (const std::string &message,
                          int iteration = -1,
                          const char *actor_id = "-")
{
    std::fprintf (stderr, "gated owner check failed: iteration=%d actor_id=%s %s\n", iteration,
                  actor_id, message.c_str ());
    return false;
}

bool verify_gated_owner_control ()
{
    auto location_store =
      std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    auto app = zlink::framework::app_t::create ();
    if (const auto *log = std::getenv ("ZLINK_CPP_SAME_OWNER_FLOW_LOG"))
        app.logging ().use_file (std::string (log) + ".actor");
    app.add_zlink_framework (
      [location_store] (zlink::framework::zlink_framework_options_t &options) {
          options.configure_locations ().owner_lease_renew_interval = 10ms;
          options.configure_locations ().owner_lease_fencing_margin = 1ms;
          options.configure_locations ().polling_interval = 10ms;
          options.add_location_store (location_store);
          options.add_relocation_store (
            std::make_shared<zlink::framework::runtime::in_memory_relocation_store_t> ());
          auto mesh = options.add_route_mesh ("same-owner-gated-probe-mesh");
          mesh.set_object_role (zlink::framework::object_role_t::server)
            .set_routing_id (zlink::routing_id_t::from ("same-owner-gated-probe-node"))
            .listen ("tcp://127.0.0.1:0");
          mesh.add_entry_spot<gated_probe_entry_spot_t> ()
            .add_actor_factory<gated_probe_actor_t, gated_probe_actor_factory_t> (
              "same-owner-gated-probe-actor", std::make_shared<gated_probe_actor_factory_t> (),
              [] (auto &factory) { factory.disable_relocation (); });
      });
    auto provider = app.advanced ().services ().build_provider ();
    auto &actors = provider.get_required<zlink::framework::actor_manager_t> ();
    auto &client = provider.get_required<zlink::framework::actor_client_t> ();
    app.set_message_flow_mode (zlink::framework::message_flow_log_mode_t::normal);
    char program[] = "same-owner-gated-probe";
    char *arguments[] = {program, nullptr};
    std::atomic_int app_exit_code{-1};
    std::thread app_thread ([&] { app_exit_code.store (app.run (1, arguments)); });
    zlink::framework::test::scope_exit_t stop_app ([&] {
        app.stop ();
        app_thread.join ();
    });
    const auto deadline = std::chrono::steady_clock::now () + 10s;
    while (!app.is_ready () && app_exit_code.load () == -1
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    if (!app.is_ready ()) {
        const auto state = static_cast<int> (app.runtime_state ());
        stop_app.run ();
        return gated_owner_failure ("app readiness failed: state=" + std::to_string (state)
                                    + " exit=" + std::to_string (app_exit_code.load ()));
    }

    int second_started_while_first_blocked = 0;
    for (int i = 0; i < 20; ++i) {
        auto state = std::make_shared<same_owner_probe_state_t> ();
        same_owner_probe_handler_t::state = state;
        const auto actor_id_text = "same-owner-gated-" + std::to_string (i);
        const auto created = actors
                               .get_or_create (zlink::framework::actor_id_t (actor_id_text),
                                               "same-owner-gated-probe-actor")
                               .timeout (5s)
                               .async ()
                               .result ();
        if (!created
            || !std::holds_alternative<zlink::framework::actor_create_created_t> (
              created.value ())) {
            if (!created) {
                if (const auto *error = created.error ()) {
                    return gated_owner_failure (
                      "Actor creation failed: error_kind="
                        + std::to_string (static_cast<int> (created.error_kind ()))
                        + " what=" + error->what (),
                      i, actor_id_text.c_str ());
                }
                try {
                    std::rethrow_exception (created.exception ());
                }
                catch (const std::exception &error) {
                    return gated_owner_failure (
                      std::string ("Actor creation failed: error_kind=<none> what=")
                        + error.what (),
                      i, actor_id_text.c_str ());
                }
                catch (...) {
                    return gated_owner_failure (
                      "Actor creation failed: error_kind=<none> what=<unknown exception>", i,
                      actor_id_text.c_str ());
                }
            }
            return gated_owner_failure (
              std::holds_alternative<zlink::framework::actor_create_existing_t> (created.value ())
                ? "Actor creation returned actor_create_existing_t"
                : "Actor creation returned actor_create_rejected_t",
              i, actor_id_text.c_str ());
        }
        auto first =
          client
            .request (zlink::framework::actor_id_t (actor_id_text), same_owner_probe_request_t{1})
            .timeout (5s)
            .async<int> ();
        {
            std::unique_lock lock (state->mutex);
            if (!state->changed.wait_for (lock, 5s, [&] { return state->first_entered; })) {
                state->release_first = true;
                lock.unlock ();
                state->changed.notify_all ();
                return gated_owner_failure ("first handler did not enter", i,
                                            actor_id_text.c_str ());
            }
        }
        auto second =
          client
            .request (zlink::framework::actor_id_t (actor_id_text), same_owner_probe_request_t{2})
            .timeout (5s)
            .async<int> ();
        {
            std::unique_lock lock (state->mutex);
            second_started_while_first_blocked +=
              state->changed.wait_for (lock, 250ms, [&] { return state->second_entered; });
            state->release_first = true;
        }
        state->changed.notify_all ();
        const auto first_result = first.result_for (5s);
        const auto second_result = second.result_for (5s);
        if (!first_result || !*first_result || first_result->value () != 1)
            return gated_owner_failure ("first handler did not return 1", i,
                                        actor_id_text.c_str ());
        if (!second_result || !*second_result || second_result->value () != 2)
            return gated_owner_failure ("second handler did not return 2", i,
                                        actor_id_text.c_str ());
    }
    std::fprintf (stdout, "gated owner B before release: %d/20\n",
                  second_started_while_first_blocked);
    std::fflush (stdout);
    if (second_started_while_first_blocked != 0)
        return gated_owner_failure ("second handler entered before first handler release");
    return true;
}

struct budget_owner_send_t
{
    static constexpr const char *packet_name = "budget-owner.send";
};
}

template <> struct zlink::json::dto_traits<budget_owner_send_t>
{
    static constexpr auto fields = std::tuple{};
};

namespace
{

struct budget_owner_send_handler_t
{
    using message_type = budget_owner_send_t;
    void handle (const budget_owner_send_t &)
    {
        std::this_thread::sleep_for (2ms);
        calls.fetch_add (1, std::memory_order_acq_rel);
    }
    inline static std::atomic_int calls{0};
};

struct overlap_send_t
{
    static constexpr const char *packet_name = "overlap.send";
    int id;
    bool fail;
    std::string payload;
};
struct overlap_request_t
{
    static constexpr const char *packet_name = "overlap.request";
    int id;
    bool fail;
    std::string payload;
};
} // namespace

template <> struct zlink::json::dto_traits<overlap_send_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("id", &overlap_send_t::id),
                 zlink::json::field ("fail", &overlap_send_t::fail),
                 zlink::json::field ("payload", &overlap_send_t::payload)};
};

template <> struct zlink::json::dto_traits<overlap_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("id", &overlap_request_t::id),
                 zlink::json::field ("fail", &overlap_request_t::fail),
                 zlink::json::field ("payload", &overlap_request_t::payload)};
};

namespace
{

struct overlap_scope_t
{
    struct destructor_phase_t
    {
        std::atomic_bool armed{false};
        std::promise<void> entered;
        std::promise<void> release;
        std::shared_future<void> released = release.get_future ().share ();
        std::chrono::steady_clock::time_point deadline;
        std::atomic_bool timed_out{false};
    };
    inline static std::shared_ptr<destructor_phase_t> current_phase;
    std::shared_ptr<destructor_phase_t> phase = current_phase;
    overlap_scope_t () { ++live; }
    ~overlap_scope_t ()
    {
        if (phase->armed.load (std::memory_order_acquire)) {
            phase->entered.set_value ();
            phase->timed_out =
              phase->released.wait_until (phase->deadline) != std::future_status::ready;
        }
        ++destroyed;
        --live;
    }
    inline static std::atomic_int live{0};
    inline static std::atomic_int destroyed{0};
    int marker = 73;
};
struct overlap_state_t
{
    inline static std::mutex mutex;
    inline static std::vector<int> starts;
    inline static std::vector<int> pipeline_starts;
    inline static bool filter_wait = false;
    inline static std::vector<int> completions;
    inline static std::shared_ptr<zlink::framework::task_completion_source_t<void>> release;
    inline static std::atomic_int errors{0};

    static zlink::framework::task_t<void> run (int id,
                                               bool fail,
                                               const std::string &payload,
                                               overlap_scope_t &scope,
                                               const zlink::framework::message_context_t &context)
    {
        {
            std::lock_guard lock (mutex);
            starts.push_back (id);
        }
        if (id == 1)
            co_await release->task ();
        assert (scope.marker == 73);
        assert (context.channel_name == "overlap");
        assert (context.correlation_id == std::to_string (id));
        assert (payload == std::string (4096, static_cast<char> ('0' + id)));
        {
            std::lock_guard lock (mutex);
            completions.push_back (id);
        }
        if (fail)
            throw zlink::framework::framework_exception_t (
              zlink::framework::framework_error_kind_t::internal_failure, "overlap terminal");
        co_return;
    }
};
struct overlap_filter_t
{
    explicit overlap_filter_t (overlap_scope_t &scope) : scope (scope) {}
    overlap_scope_t &scope;
    zlink::framework::task_t<void>
    invoke (const zlink::framework::handler_filter_context_t &context,
            zlink::framework::handler_next_t next)
    {
        assert (context.correlation_id);
        const auto turn = std::stoi (*context.correlation_id);
        {
            std::lock_guard lock (overlap_state_t::mutex);
            overlap_state_t::pipeline_starts.push_back (turn);
        }
        assert (scope.marker == 73);
        if (turn == 1 && overlap_state_t::filter_wait)
            co_await overlap_state_t::release->task ();
        assert (scope.marker == 73);
        co_await next ();
    }
};
struct overlap_send_handler_t
{
    using message_type = overlap_send_t;
    explicit overlap_send_handler_t (overlap_scope_t &scope) : scope (scope) {}
    zlink::framework::task_t<void> handle (const overlap_send_t &message,
                                           const zlink::framework::message_context_t &context)
    {
        co_await overlap_state_t::run (message.id, message.fail, message.payload, scope, context);
    }
    overlap_scope_t &scope;
};
struct overlap_request_handler_t
{
    using request_type = overlap_request_t;
    using reply_type = std::string;
    explicit overlap_request_handler_t (overlap_scope_t &scope) : scope (scope) {}
    zlink::framework::task_t<std::string>
    handle (const overlap_request_t &message, const zlink::framework::message_context_t &context)
    {
        co_await overlap_state_t::run (message.id, message.fail, message.payload, scope, context);
        co_return message.payload;
    }
    overlap_scope_t &scope;
};

// The fixture observes native wire replies on its own explicit poller. Its
// coroutine has no Framework continuation scheduler or application turn.
struct overlap_wire_reply_t
{
    using value_t = std::vector<zlink::message_t>;
    struct promise_type
    {
        std::promise<value_t> completion;
        overlap_wire_reply_t get_return_object () { return {completion.get_future ()}; }
        std::suspend_never initial_suspend () noexcept { return {}; }
        std::suspend_never final_suspend () noexcept { return {}; }
        void return_value (value_t value) { completion.set_value (std::move (value)); }
        void unhandled_exception () { completion.set_exception (std::current_exception ()); }
    };
    std::future<value_t> completion;
    bool await_ready () { return completion.wait_for (0ms) == std::future_status::ready; }
    std::optional<zlink::framework::result_t<value_t>>
    result_for (std::chrono::milliseconds timeout)
    {
        if (completion.wait_for (timeout) != std::future_status::ready)
            return std::nullopt;
        return zlink::framework::result_t<value_t>::success (completion.get ());
    }
};
overlap_wire_reply_t
await_overlap_wire_reply (zlink::async_result_t<std::vector<zlink::message_t>> pending)
{
    co_return co_await std::move (pending);
}

struct overlap_batch_t
{
    using jobs_t = zlink::framework::runtime::application_job_queue_t;
    std::shared_ptr<zlink::context_t> context = std::make_shared<zlink::context_t> ();
    std::shared_ptr<client_server::raw_client_server_server_t> server;
    zlink::dealer_socket_t source{*context};
    std::unique_ptr<zlink::framework::test::completion_poller_driver_t> completions;
    std::shared_ptr<jobs_t> jobs;

    overlap_batch_t ()
    {
        const std::string endpoint = "tcp://127.0.0.1:*";
        protocol::client_server_server_admission_t descriptor{
          "overlap", bytes ("overlap-server"),
          1,         1,
          100,       zlink::framework::runtime::mesh::service_node_state_t::serving,
          "default", 16 * 1024 * 1024,
          endpoint};
        client_server::raw_client_server_server_options_t options{descriptor};
        options.runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
        server = std::make_shared<client_server::raw_client_server_server_t> (options, context);
        server->mailbox ().bind_application_dispatch ({}, [] (const std::string &) {});
        server->start ();
        source.options ().linger (0ms);
        source.set_routing_id (zlink::routing_id_t::from ("overlap-peer"));
        completions = std::make_unique<zlink::framework::test::completion_poller_driver_t> (source);
        source.connect (server->endpoint ());
        auto admission = await_overlap_wire_reply (
          source.request ()
            .message (zlink::message_t::from (protocol::encode_client_server_client_admission (
              protocol::command::hello, {"overlap", "default", 16 * 1024 * 1024})))
            .timeout (5s)
            .async ()
            .reply);
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (!admission.await_ready () && std::chrono::steady_clock::now () < deadline) {
            const auto now = std::chrono::steady_clock::now ();
            (void) server->drain_monitor_events (now);
            (void) server->pump_one (now).result ().value ();
            std::this_thread::sleep_for (1ms);
        }
        auto admitted = admission.result_for (5s);
        assert (admitted);
        (void) admitted->value ();
        zlink::framework::runtime::application_job_queue_configuration_t config;
        config.effective_max_queued_application_jobs = 8;
        jobs = std::make_shared<jobs_t> (config);
    }

    void receive (std::size_t count)
    {
        std::vector<client_server::received_application_record_t> received;
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (received.size () < count && std::chrono::steady_clock::now () < deadline) {
            auto permit = jobs->try_reserve_supply ();
            assert (permit);
            const auto now = std::chrono::steady_clock::now ();
            (void) server->drain_monitor_events (now);
            (void) server
              ->pump_one (now, std::make_shared<jobs_t::permit_t> (std::move (*permit)), nullptr,
                          &received)
              .result ()
              .value ();
            if (received.size () < count)
                std::this_thread::sleep_for (1ms);
        }
        assert (received.size () == count);
        assert (server->enqueue_application_records (received).result ().value ()
                == client_server::client_server_pump_result_t::application);
        assert (server->mailbox ().pending_messages (
                  zlink::framework::runtime::mesh::service_mailbox_domain_t::application)
                == count);
    }

    ~overlap_batch_t () { server->close (); }
};

void verify_client_server_terminal_overlap_matrix (int selected = -1)
{
    int scenario = 0;
    for (bool filter_wait : {false, true})
        for (bool first_request : {false, true})
            for (bool second_request : {false, true})
                for (bool next_turn : {false, true})
                    for (bool fail_first : {false, true}) {
                        const auto current = scenario++;
                        if (selected != -1 && selected != current)
                            continue;
                        std::printf (
                          "overlap case %d: %s -> %s, %s, first %s, filter %s\n", current,
                          first_request ? "request" : "send", second_request ? "request" : "send",
                          next_turn ? "next batch" : "same batch",
                          fail_first ? "failure" : "success", filter_wait ? "await" : "inline");
                        std::fflush (stdout);
                        {
                            std::lock_guard lock (overlap_state_t::mutex);
                            overlap_state_t::starts.clear ();
                            overlap_state_t::pipeline_starts.clear ();
                            overlap_state_t::completions.clear ();
                        }
                        auto phase = std::make_shared<overlap_scope_t::destructor_phase_t> ();
                        overlap_scope_t::current_phase = phase;
                        overlap_state_t::filter_wait = filter_wait;
                        overlap_state_t::release =
                          std::make_shared<zlink::framework::task_completion_source_t<void>> ();
                        overlap_state_t::errors = 0;
                        overlap_scope_t::destroyed = 0;
                        assert (overlap_scope_t::live == 0);
                        auto app = zlink::framework::app_t::create ();
                        app.add_zlink_framework ([] (auto &options) {
                            options.add_location_store (
                              std::make_shared<
                                zlink::framework::runtime::in_memory_location_store_t> ());
                            options.services ().template add_scoped<overlap_scope_t> ();
                            options.template use_filter<overlap_filter_t> ();
                            options.handlers ()
                              .group ("overlap")
                              .template add<overlap_request_handler_t> ()
                              .template add_send<overlap_send_handler_t> ();
                            zlink::framework::detail::dispatch_options_access_t::
                              set_dispatch_error_observer_for_tests (
                                options.configure_dispatch (), [] (const auto &event) {
                                    if (event.channel_name == "overlap")
                                        ++overlap_state_t::errors;
                                });
                            auto channel = options.add_client_server_channel ("overlap");
                            channel.server ().listen ().add_handler_group ("overlap");
                            channel.client ();
                        });
                        auto provider = app.advanced ().services ().build_provider ();
                        auto &runtime =
                          provider.get_required<zlink::framework::client_server_runtime_t> ();
                        std::thread app_thread ([&] { (void) app.run (0, nullptr); });
                        const auto wait = [] (auto predicate) {
                            const auto deadline = std::chrono::steady_clock::now () + 5s;
                            while (!predicate () && std::chrono::steady_clock::now () < deadline)
                                std::this_thread::sleep_for (1ms);
                            assert (predicate ());
                        };
                        wait ([&] { return runtime.is_ready ("overlap"); });
                        overlap_batch_t batch;
                        std::optional<overlap_wire_reply_t> first;
                        std::optional<overlap_wire_reply_t> second;
                        const auto submit = [&] (bool request, int id, bool fail, auto &result) {
                            const auto payload = std::string (4096, static_cast<char> ('0' + id));
                            auto body =
                              zlink::message_t::from_json (overlap_send_t{id, fail, payload});
                            zlink::framework::runtime::messaging::envelope_header_t envelope;
                            envelope.kind =
                              request
                                ? zlink::framework::runtime::messaging::message_kind_t::request
                                : zlink::framework::runtime::messaging::message_kind_t::command;
                            envelope.channel_name = "overlap";
                            envelope.message_name = request ? "overlap.request" : "overlap.send";
                            envelope.content_type = "application/json";
                            envelope.correlation_id = std::to_string (id);
                            const auto header =
                              std::string (zlink::framework::runtime::messaging::envelope_codec_t{}
                                             .encode_header (envelope)
                                             .to_string ());
                            if (request)
                                result.emplace (await_overlap_wire_reply (
                                  batch.source.request ()
                                    .message (zlink::message_t::from (header))
                                    .message (std::move (body))
                                    .timeout (5s)
                                    .async ()
                                    .reply));
                            else
                                assert (batch.source.send ()
                                          .message (zlink::message_t::from (header))
                                          .message (std::move (body))
                                          .async ()
                                          .result
                                        == ZLINK_SUBMIT_OK);
                        };
                        auto &implementation =
                          dynamic_cast<client_server::client_server_location_runtime_t &> (runtime);
                        const auto drain = [&] (std::size_t count) {
                            batch.receive (count);
                            auto turn =
                              client_server::client_server_location_runtime_test_access_t::drain (
                                implementation, batch.server);
                            const auto drained = turn.result_for (5s);
                            assert (drained && *drained);
                            assert (batch.server->mailbox ().pending_messages (
                                      zlink::framework::runtime::mesh::service_mailbox_domain_t::
                                        application)
                                    == 0);
                        };
                        submit (first_request, 1, fail_first, first);
                        if (next_turn) {
                            drain (1);
                            wait ([] {
                                std::lock_guard lock (overlap_state_t::mutex);
                                return overlap_state_t::pipeline_starts == std::vector<int>{1};
                            });
                        }
                        submit (second_request, 2, false, second);
                        drain (next_turn ? 1 : 2);
                        wait ([] {
                            std::lock_guard lock (overlap_state_t::mutex);
                            return overlap_state_t::completions == std::vector<int>{2};
                        });
                        {
                            std::lock_guard lock (overlap_state_t::mutex);
                            assert ((overlap_state_t::pipeline_starts == std::vector<int>{1, 2}));
                            assert (
                              overlap_state_t::starts
                              == (filter_wait ? std::vector<int>{2} : std::vector<int>{1, 2}));
                        }
                        if (second) {
                            auto reply = second->result_for (5s);
                            assert (reply);
                            assert (*reply);
                            assert (reply->value ().size () == 2);
                            assert (nlohmann::json::parse (reply->value ()[1].to_string ())
                                      .get<std::string> ()
                                    == std::string (4096, '2'));
                        }
                        if (first)
                            assert (!first->result_for (20ms));
                        wait ([] { return overlap_scope_t::live == 1; });
                        assert (overlap_scope_t::destroyed == 1);
                        // A filter waiting before next() has not entered its handler yet.
                        const auto queued_permits = filter_wait ? 1u : 0u;
                        wait (
                          [&] { return batch.jobs->snapshot ().permits_in_use == queued_permits; });
                        assert (batch.jobs->snapshot ().queued_application_jobs == queued_permits);
                        auto shutdown = app.shutdown ();
                        assert (!shutdown.result_for (20ms));
                        phase->deadline = std::chrono::steady_clock::now () + 5s;
                        auto destructor_entered = phase->entered.get_future ();
                        phase->armed.store (true, std::memory_order_release);
                        auto release = overlap_state_t::release;
                        std::jthread completion ([release] {
                            release->complete (zlink::framework::result_t<void>::success ());
                        });
                        const auto release_destructor = [phase] (auto *) {
                            phase->release.set_value ();
                        };
                        std::unique_ptr<overlap_scope_t::destructor_phase_t,
                                        decltype (release_destructor)>
                          release_guard (phase.get (), release_destructor);
                        const bool entered = destructor_entered.wait_until (phase->deadline)
                                             == std::future_status::ready;
                        if (entered)
                            zlink::framework::test::acknowledge_delivery (phase->deadline);
                        const auto errors = overlap_state_t::errors.load ();
                        release_guard.reset ();
                        completion.join ();
                        assert (entered && !phase->timed_out.load ());
                        assert (errors == (fail_first ? 1 : 0));
                        assert (shutdown.result_for (5s));
                        app_thread.join ();
                        {
                            std::lock_guard lock (overlap_state_t::mutex);
                            assert ((overlap_state_t::completions == std::vector<int>{2, 1}));
                            assert (
                              overlap_state_t::starts
                              == (filter_wait ? std::vector<int>{2, 1} : std::vector<int>{1, 2}));
                        }
                        if (first) {
                            auto reply = first->result_for (5s);
                            assert (reply && *reply && reply->value ().size () == 2);
                            auto header = zlink::framework::runtime::messaging::envelope_codec_t{}
                                            .decode_header (reply->value ()[0]);
                            assert (header);
                            assert ((header.value ().kind
                                     == zlink::framework::runtime::messaging::message_kind_t::error)
                                    == fail_first);
                            if (!fail_first)
                                assert (nlohmann::json::parse (reply->value ()[1].to_string ())
                                          .get<std::string> ()
                                        == std::string (4096, '1'));
                        }
                        assert (overlap_scope_t::live == 0 && overlap_scope_t::destroyed == 2);
                        assert (batch.jobs->snapshot ().permits_in_use == 0);
                    }
}

void verify_client_server_owner_gate_and_budget ()
{
    owner_gate_request_handler_t::starts.store (0);
    owner_gate_request_handler_t::finished.store (0);
    owner_gate_send_handler_t::calls.store (0);
    budget_owner_send_handler_t::calls.store (0);
    owner_gate_request_handler_t::first =
      std::make_shared<zlink::framework::task_completion_source_t<std::string>> ();
    auto flows = std::make_shared<
      zlink::framework::test::telemetry_observations_t<zlink::framework::message_flow_event_t>> ();
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([flows] (zlink::framework::zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.configure_dispatch ().message_flow (
          zlink::framework::message_flow_log_mode_t::normal);
        zlink::framework::detail::dispatch_options_access_t::set_observer_for_tests (
          options.configure_dispatch (), [flows] (const auto &event) {
              using phase_t = zlink::framework::message_flow_outcome_t;
              if (event.channel_name == "owner-gate-a"
                  && (event.outcome == phase_t::received || event.outcome == phase_t::admitted
                      || event.outcome == phase_t::dispatched || event.outcome == phase_t::completed
                      || event.outcome == phase_t::replied)) {
                  flows->record (event);
              }
          });
        options.handlers ()
          .group ("owner-gate-a")
          .add<owner_gate_request_handler_t> ()
          .add_send<owner_gate_send_handler_t> ();
        options.handlers ().group ("owner-gate-b").add<other_owner_request_handler_t> ();
        options.handlers ().group ("budget-owner").add_send<budget_owner_send_handler_t> ();
        for (const auto &name : {"owner-gate-a", "owner-gate-b", "budget-owner"}) {
            auto channel = options.add_client_server_channel (name);
            channel.server ().listen ().add_handler_group (name);
            channel.client ();
        }
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<zlink::framework::client_server_runtime_t> ();
    auto &channels = provider.get_required<zlink::framework::channel_client_t> ();
    char program[] = "client-server-owner-gate";
    char *arguments[] = {program, nullptr};
    std::thread app_thread ([&] { (void) app.run (1, arguments); });
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while ((!runtime.is_ready ("owner-gate-a") || !runtime.is_ready ("owner-gate-b")
            || !runtime.is_ready ("budget-owner"))
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (runtime.is_ready ("owner-gate-a") && runtime.is_ready ("owner-gate-b")
            && runtime.is_ready ("budget-owner"));

    auto first =
      channels.request_to_channel ("owner-gate-a", owner_gate_request_t{}).async<std::string> ();
    while (owner_gate_request_handler_t::starts.load (std::memory_order_acquire) == 0
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (owner_gate_request_handler_t::starts.load (std::memory_order_acquire) == 1);
    auto second =
      channels.request_to_channel ("owner-gate-a", owner_gate_request_t{}).async<std::string> ();
    assert (channels.send ("owner-gate-a", owner_gate_send_t{}).async ().result ());
    auto other =
      channels.request_to_channel ("owner-gate-b", other_owner_request_t{}).async<std::string> ();
    const auto other_result = other.result_for (5s);
    assert (other_result && other_result->value () == "other");
    const auto early_second = second.result_for (5s);
    assert (early_second && early_second->value () == "second");
    assert (!first.result_for (20ms));
    assert (owner_gate_request_handler_t::starts.load (std::memory_order_acquire) == 2);
    while (owner_gate_send_handler_t::calls.load (std::memory_order_acquire) == 0
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (owner_gate_send_handler_t::calls.load (std::memory_order_acquire) == 1);

    using phase_t = zlink::framework::message_flow_outcome_t;
    zlink::framework::test::acknowledge_delivery (deadline);
    const auto observed_events = flows->snapshot ();
    assert (std::count_if (observed_events.begin (), observed_events.end (),
                           [] (const auto &event) { return event.outcome == phase_t::admitted; })
            == 3);
    assert (std::count_if (observed_events.begin (), observed_events.end (),
                           [] (const auto &event) { return event.outcome == phase_t::dispatched; })
            == 3);

    constexpr int budget_records = 24;
    for (int i = 0; i < budget_records; ++i)
        assert (channels.send ("budget-owner", budget_owner_send_t{}).async ().result ());
    while (budget_owner_send_handler_t::calls.load (std::memory_order_acquire) < budget_records
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (budget_owner_send_handler_t::calls.load (std::memory_order_acquire) == budget_records);

    owner_gate_request_handler_t::first->complete (
      zlink::framework::result_t<std::string>::success ("first"));
    const auto first_result = first.result_for (5s);
    const auto second_result = second.result_for (5s);
    assert (first_result && first_result->value () == "first");
    assert (second_result && second_result->value () == "second");
    while (owner_gate_send_handler_t::calls.load (std::memory_order_acquire) == 0
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (owner_gate_send_handler_t::calls.load (std::memory_order_acquire) == 1);
    zlink::framework::test::acknowledge_delivery (deadline);
    const auto events = flows->snapshot ();
    std::map<std::pair<std::string, std::string>,
             std::vector<zlink::framework::message_flow_event_t>>
      by_flow;
    for (const auto &event : events) {
        assert (event.flow_id && !event.flow_id->empty ());
        by_flow[{*event.flow_id, event.correlation_id.value_or ("")}].push_back (event);
    }
    assert (by_flow.size () == 3);
    for (const auto &[id, records] : by_flow) {
        assert (records.size () == 4);
        assert (records[0].outcome == phase_t::received && records[1].outcome == phase_t::admitted
                && records[2].outcome == phase_t::dispatched);
        assert (records[3].outcome
                == (records[0].message_kind == zlink::framework::dispatch_message_kind_t::request
                      ? phase_t::replied
                      : phase_t::completed));
        for (const auto &event : records)
            assert (event.correlation_id.value_or ("") == records[0].correlation_id.value_or (""));
    }
    app.stop ();
    app_thread.join ();
    owner_gate_request_handler_t::first.reset ();
}

void verify_client_server_stop_waits_for_record_terminal ()
{
    owner_gate_request_handler_t::starts.store (0);
    owner_gate_request_handler_t::finished.store (0);
    owner_gate_send_handler_t::calls.store (0);
    owner_gate_request_handler_t::first =
      std::make_shared<zlink::framework::task_completion_source_t<std::string>> ();
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.handlers ()
          .group ("owner-gate-a")
          .add<owner_gate_request_handler_t> ()
          .add_send<owner_gate_send_handler_t> ();
        auto channel = options.add_client_server_channel ("owner-gate-a");
        channel.server ().listen ().add_handler_group ("owner-gate-a");
        channel.client ();
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<zlink::framework::client_server_runtime_t> ();
    auto &framework = provider.get_required<zlink::framework::framework_runtime_t> ();
    auto &channels = provider.get_required<zlink::framework::channel_client_t> ();
    char program[] = "client-server-stop-drain";
    char *arguments[] = {program, nullptr};
    std::thread app_thread ([&] { (void) app.run (1, arguments); });
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!runtime.is_ready ("owner-gate-a") && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (runtime.is_ready ("owner-gate-a"));
    auto first =
      channels.request_to_channel ("owner-gate-a", owner_gate_request_t{}).async<std::string> ();
    while (owner_gate_request_handler_t::starts.load (std::memory_order_acquire) == 0
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (owner_gate_request_handler_t::starts.load (std::memory_order_acquire) == 1);

    constexpr int queued_records = 24;
    for (int i = 0; i < queued_records; ++i)
        assert (channels.send ("owner-gate-a", owner_gate_send_t{}).async ().result ());
    while (owner_gate_send_handler_t::calls.load (std::memory_order_acquire) < queued_records
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (owner_gate_send_handler_t::calls.load (std::memory_order_acquire) == queued_records);
    assert (framework.status ().capacity.application_job_queue.permits_in_use == 0);

    auto shutdown = app.shutdown ();
    assert (!shutdown.result_for (20ms));
    assert (owner_gate_request_handler_t::finished.load (std::memory_order_acquire) == 0);
    owner_gate_request_handler_t::first->complete (
      zlink::framework::result_t<std::string>::success ("first"));
    assert (shutdown.result_for (5s));
    app_thread.join ();
    assert (owner_gate_request_handler_t::finished.load (std::memory_order_acquire) == 1);
    assert (owner_gate_send_handler_t::calls.load (std::memory_order_acquire) == queued_records);
    assert (framework.status ().capacity.application_job_queue.queued_application_jobs == 0);
    owner_gate_request_handler_t::first.reset ();
    (void) first;
}

struct metadata_send_handler_t
{
    using message_type = network_probe_message_t;
    void handle (const network_probe_message_t &,
                 const zlink::framework::message_context_t &context)
    {
        received.store (context.metadata.find ("tenant-id") == "tenant-42",
                        std::memory_order_release);
        completed.store (true, std::memory_order_release);
        calls.fetch_add (1, std::memory_order_release);
    }
    inline static std::atomic_bool received{false};
    inline static std::atomic_bool completed{false};
    inline static std::atomic_int calls{0};
};

struct metadata_request_t
{
    static constexpr const char *packet_name = "metadata.request";
};
}

template <> struct zlink::json::dto_traits<metadata_request_t>
{
    static constexpr auto fields = std::tuple{};
};

namespace
{

struct metadata_empty_request_t
{
    static constexpr const char *packet_name = "metadata.empty-request";
};
}

template <> struct zlink::json::dto_traits<metadata_empty_request_t>
{
    static constexpr auto fields = std::tuple{};
};

namespace
{

struct metadata_empty_request_handler_t
{
    using request_type = metadata_empty_request_t;
    using reply_type = std::string;
    std::string handle (const metadata_empty_request_t &,
                        const zlink::framework::message_context_t &context)
    {
        return context.metadata.empty () ? "empty" : "copied";
    }
};

struct metadata_request_handler_t
{
    using request_type = metadata_request_t;
    using reply_type = std::string;
    explicit metadata_request_handler_t (zlink::framework::channel_client_t &client) :
        client (client)
    {
    }
    zlink::framework::task_t<std::string>
    handle (const metadata_request_t &, const zlink::framework::message_context_t &context)
    {
        calls.fetch_add (1);
        const auto tenant = std::string (context.metadata.find ("tenant-id").value_or ("missing"));
        const auto nested =
          co_await client.request_to_channel ("metadata-empty", metadata_empty_request_t{})
            .async<std::string> ();
        assert (nested == "empty");
        co_return tenant;
    }
    zlink::framework::channel_client_t &client;
    inline static std::atomic_int calls{0};
};

zlink::framework::task_t<std::vector<zlink::message_t>>
await_metadata_wire_reply (zlink::async_result_t<std::vector<zlink::message_t>> pending)
{
    co_return co_await std::move (pending);
}

std::vector<std::string> invalid_metadata_headers (bool request = false)
{
    using wire_t = zlink::framework::channel::v1::ChannelHeader;
    std::vector<std::string> result;
    const auto make = [&] {
        wire_t header;
        header.set_kind (request ? zlink::framework::channel::v1::REQUEST
                                 : zlink::framework::channel::v1::COMMAND);
        header.set_channel_name ("metadata");
        header.set_message_name (request ? "metadata.request" : "metadata.send");
        header.set_content_type ("application/json");
        if (request)
            header.set_correlation_id ("malformed-metadata");
        return header;
    };
    {
        auto header = make ();
        auto *first = header.add_metadata ();
        first->set_key ("tenant-id");
        first->set_value ("one");
        auto *second = header.add_metadata ();
        second->set_key ("tenant-id");
        second->set_value ("two");
        result.push_back (header.SerializeAsString ());
    }
    {
        auto header = make ();
        auto *entry = header.add_metadata ();
        entry->set_key ("");
        entry->set_value ("empty key");
        result.push_back (header.SerializeAsString ());
    }
    {
        auto header = make ();
        auto *entry = header.add_metadata ();
        entry->set_key ("tenant-id");
        entry->set_value (std::string (1100, 'x'));
        result.push_back (header.SerializeAsString ());
    }
    return result;
}

void verify_invalid_metadata_never_dispatches (const std::string &endpoint)
{
    zlink::context_t context;
    zlink::dealer_socket_t source (context);
    source.set_routing_id (zlink::routing_id_t::from ("metadata-malformed-peer"));
    source.options ().linger (0ms);
    zlink::framework::test::completion_poller_driver_t completions (source);
    source.connect (endpoint);
    const auto hello = protocol::encode_client_server_client_admission (
      protocol::command::hello, {"metadata", "default", 16 * 1024 * 1024});
    const auto admitted =
      await_metadata_wire_reply (
        source.request ().message (zlink::message_t::from (hello)).timeout (5s).async ().reply)
        .result ();
    assert (admitted && admitted.value ().size () == 1);
    assert (protocol::decode_client_server_server_admission (
              bytes (admitted.value ().front ().to_string ()), protocol::command::admit)
              .channel_name
            == "metadata");
    // Transport liveness §3: the admitted raw peer answers the initial probe.
    source.options ().recv_timeout (5s);
    zlink::received_t probe;
    assert (source.recv (probe) == 0);
    assert (probe.parts ().size () == 1);
    const auto liveness = protocol::decode_liveness (bytes (probe.parts ().front ().to_string ()));
    assert (liveness.kind == protocol::command::livenessProbe && liveness.probe_id != 0);
    (void) source.send ()
      .message (zlink::message_t::from (
        protocol::encode_liveness (protocol::command::livenessAck, liveness.probe_id)))
      .async ();
    zlink::framework::runtime::messaging::envelope_header_t valid_envelope;
    valid_envelope.kind = zlink::framework::runtime::messaging::message_kind_t::command;
    valid_envelope.channel_name = "metadata";
    valid_envelope.message_name = "metadata.send";
    valid_envelope.content_type = "application/json";
    valid_envelope.metadata = {{"tenant-id", "tenant-42"}};
    const auto valid = std::string (zlink::framework::runtime::messaging::envelope_codec_t{}
                                      .encode_header (valid_envelope)
                                      .to_string ());
    for (const auto &bad : invalid_metadata_headers ()) {
        const auto previous = metadata_send_handler_t::calls.load (std::memory_order_acquire);
        (void) source.send ()
          .message (zlink::message_t::from (bad))
          .message (zlink::message_t::from ("{}"))
          .async ();
        (void) source.send ()
          .message (zlink::message_t::from (valid))
          .message (zlink::message_t::from ("{}"))
          .async ();
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (metadata_send_handler_t::calls.load (std::memory_order_acquire) == previous
               && std::chrono::steady_clock::now () < deadline)
            std::this_thread::sleep_for (1ms);
        assert (metadata_send_handler_t::calls.load (std::memory_order_acquire) == previous + 1);
        assert (metadata_send_handler_t::received.load ());
    }
    auto valid_request_envelope = valid_envelope;
    valid_request_envelope.kind = zlink::framework::runtime::messaging::message_kind_t::request;
    valid_request_envelope.message_name = "metadata.request";
    valid_request_envelope.correlation_id = "valid-metadata";
    const auto valid_request = std::string (zlink::framework::runtime::messaging::envelope_codec_t{}
                                              .encode_header (valid_request_envelope)
                                              .to_string ());
    const auto response =
      await_metadata_wire_reply (source.request ()
                                   .message (zlink::message_t::from (valid_request))
                                   .message (zlink::message_t::from ("{}"))
                                   .timeout (5s)
                                   .async ()
                                   .reply)
        .result ();
    assert (response && response.value ().size () == 2);
    const auto reply_header =
      zlink::framework::runtime::messaging::envelope_codec_t{}.decode_header (
        response.value ().front (), false);
    assert (reply_header && reply_header.value ().metadata.empty ());
    assert (nlohmann::json::parse (response.value ()[1].to_string ()) == "tenant-42");
    {
        for (const auto &bad_request : invalid_metadata_headers (true)) {
            const auto calls = metadata_request_handler_t::calls.load ();
            const auto rejected =
              await_metadata_wire_reply (source.request ()
                                           .message (zlink::message_t::from (bad_request))
                                           .message (zlink::message_t::from ("{}"))
                                           .timeout (5s)
                                           .async ()
                                           .reply)
                .result ();
            assert (rejected && rejected.value ().size () == 2);
            const auto error =
              zlink::framework::runtime::messaging::envelope_codec_t{}.decode_header (
                rejected.value ().front (), false);
            assert (error
                    && error.value ().kind
                         == zlink::framework::runtime::messaging::message_kind_t::error);
            assert (error.value ().error_code == "protocol_error");
            assert (error.value ().metadata.empty ());
            assert (metadata_request_handler_t::calls.load () == calls);
        }
    }
    const auto calls = metadata_request_handler_t::calls.load ();
    const auto malformed = await_metadata_wire_reply (source.request ()
                                                        .message (zlink::message_t::from ("{"))
                                                        .message (zlink::message_t::from ("{}"))
                                                        .timeout (5s)
                                                        .async ()
                                                        .reply)
                             .result ();
    assert (malformed && malformed.value ().size () == 2);
    const auto fallback = zlink::framework::runtime::messaging::envelope_codec_t{}.decode_header (
      malformed.value ().front (), false);
    assert (fallback
            && fallback.value ().kind
                 == zlink::framework::runtime::messaging::message_kind_t::error);
    assert (fallback.value ().channel_name == "metadata");
    assert (fallback.value ().content_type
            == zlink::framework::runtime::messaging::envelope_codec_t::default_content_type);
    assert (malformed.value ()[1].to_string () == "null");
    assert (metadata_request_handler_t::calls.load () == calls);
}

void verify_invalid_metadata_is_a_protocol_error ()
{
    protocol::client_server_server_admission_t descriptor{
      "metadata",
      bytes ("metadata-raw-server"),
      1,
      1,
      100,
      zlink::framework::runtime::mesh::service_node_state_t::serving,
      "default",
      16 * 1024 * 1024,
      "tcp://127.0.0.1:0"};
    client_server::raw_client_server_server_t server (
      zlink::framework::test::runtime_failure_options (
        client_server::raw_client_server_server_options_t{descriptor}));
    server.start ();
    zlink::context_t context;
    zlink::dealer_socket_t source (context);
    source.set_routing_id (zlink::routing_id_t::from ("metadata-raw-peer"));
    source.options ().linger (0ms);
    zlink::framework::test::completion_poller_driver_t completions (source);
    source.connect (server.endpoint ());
    const auto pump = [&] (client_server::client_server_pump_result_t expected) {
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        auto result = client_server::client_server_pump_result_t::no_data;
        while (result != expected && std::chrono::steady_clock::now () < deadline) {
            const auto now = std::chrono::steady_clock::now ();
            (void) server.drain_monitor_events (now);
            result = server.pump_one (now).result ().value ();
            if (result == client_server::client_server_pump_result_t::no_data)
                std::this_thread::sleep_for (1ms);
        }
        assert (result == expected);
    };
    const auto hello = protocol::encode_client_server_client_admission (
      protocol::command::hello, {"metadata", "default", 16 * 1024 * 1024});
    auto admission = await_metadata_wire_reply (
      source.request ().message (zlink::message_t::from (hello)).timeout (5s).async ().reply);
    pump (client_server::client_server_pump_result_t::infrastructure);
    assert (admission.result ());
    zlink::framework::runtime::messaging::envelope_header_t valid_envelope;
    valid_envelope.kind = zlink::framework::runtime::messaging::message_kind_t::command;
    valid_envelope.channel_name = "metadata";
    valid_envelope.message_name = "metadata.send";
    valid_envelope.content_type = "application/json";
    valid_envelope.metadata = {{"tenant-id", "tenant-42"}};
    const auto valid = std::string (zlink::framework::runtime::messaging::envelope_codec_t{}
                                      .encode_header (valid_envelope)
                                      .to_string ());
    (void) source.send ()
      .message (zlink::message_t::from (valid))
      .message (zlink::message_t::from ("{}"))
      .async ();
    pump (client_server::client_server_pump_result_t::application);
    using zlink::framework::runtime::mesh::service_mailbox_domain_t;
    const auto claim = zlink::framework::test::claim_mailbox (
      server.mailbox (), service_mailbox_domain_t::application, 1, 1024 * 1024);
    assert (claim && claim->records.size () == 1);
    assert (server.mailbox ().release (*claim));
    for (const auto &bad : invalid_metadata_headers ()) {
        (void) source.send ()
          .message (zlink::message_t::from (bad))
          .message (zlink::message_t::from ("{}"))
          .async ();
        pump (client_server::client_server_pump_result_t::protocol_error);
        assert (server.mailbox ().pending_messages (service_mailbox_domain_t::application) == 0);
    }
    server.close ();
}

// #1383: one server receive turn reads the queued records until the Application Job Queue
// supply or the receive batch budget stops it. Reading one record per turn made N concurrent
// requests wait N worker turns. The turn starts after the server socket reports POLLIN.
void verify_empty_server_receive_turn_has_no_progress ()
{
    using zlink::framework::runtime::application_job_queue_configuration_t;
    using zlink::framework::runtime::application_job_queue_t;
    protocol::client_server_server_admission_t descriptor{
      "empty-turn",
      bytes ("empty-turn-server"),
      1,
      1,
      100,
      zlink::framework::runtime::mesh::service_node_state_t::serving,
      "default",
      16 * 1024 * 1024,
      {}};
    client_server::raw_client_server_server_options_t options{descriptor};
    options.runtime_failures =
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
    auto server = std::make_shared<client_server::raw_client_server_server_t> (
      options, std::make_shared<zlink::context_t> ());
    auto jobs = std::make_shared<application_job_queue_t> (application_job_queue_configuration_t{});
    auto permit = jobs->try_reserve_supply ();
    assert (permit);
    assert (!client_server::pump_server_transport (
               server, std::chrono::steady_clock::now (), jobs,
               std::make_shared<application_job_queue_t::permit_t> (std::move (*permit)))
               .result ()
               .value ());
    assert (jobs->snapshot ().permits_in_use == 0);
    server->close ();
}
std::size_t server_receive_turn_records (std::uint32_t queue_capacity,
                                         std::size_t budget_messages,
                                         std::size_t queued_records,
                                         bool seal_after_receive = false)
{
    using zlink::framework::runtime::application_job_queue_configuration_t;
    using zlink::framework::runtime::application_job_queue_t;
    using zlink::framework::runtime::receive_batch_budget_t;
    using zlink::framework::runtime::mesh::service_mailbox_domain_t;
    static std::atomic_int instance{0};
    const auto endpoint = "inproc://client-server-receive-turn-"
                          + std::to_string (instance.fetch_add (1, std::memory_order_relaxed));
    protocol::client_server_server_admission_t descriptor{
      "receive-turn",
      bytes ("receive-turn-server"),
      1,
      1,
      100,
      zlink::framework::runtime::mesh::service_node_state_t::serving,
      "default",
      16 * 1024 * 1024,
      endpoint};
    auto context = std::make_shared<zlink::context_t> ();
    zlink::poller_t transport;
    constexpr std::uintptr_t server_slot = 7;
    client_server::raw_client_server_server_options_t options{descriptor};
    options.runtime_failures =
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
    options.transport_poller = &transport;
    options.transport_poller_slot = server_slot;
    auto server = std::make_shared<client_server::raw_client_server_server_t> (options, context);
    server->start ();
    zlink::dealer_socket_t source (*context);
    source.set_routing_id (zlink::routing_id_t::from ("receive-turn-peer"));
    source.options ().linger (0ms);
    zlink::framework::test::completion_poller_driver_t completions (source);
    source.connect (server->endpoint ());
    const auto hello = protocol::encode_client_server_client_admission (
      protocol::command::hello, {"receive-turn", "default", 16 * 1024 * 1024});
    auto admission = await_metadata_wire_reply (
      source.request ().message (zlink::message_t::from (hello)).timeout (5s).async ().reply);
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    auto admitted = client_server::client_server_pump_result_t::no_data;
    while (admitted != client_server::client_server_pump_result_t::infrastructure
           && std::chrono::steady_clock::now () < deadline) {
        const auto now = std::chrono::steady_clock::now ();
        (void) server->drain_monitor_events (now);
        admitted = server->pump_one (now).result ().value ();
        if (admitted == client_server::client_server_pump_result_t::no_data)
            std::this_thread::sleep_for (1ms);
    }
    assert (admitted == client_server::client_server_pump_result_t::infrastructure);
    assert (admission.result ());
    zlink::framework::runtime::messaging::envelope_header_t receive_header;
    receive_header.kind = zlink::framework::runtime::messaging::message_kind_t::command;
    receive_header.channel_name = "receive-turn";
    receive_header.message_name = "receive-turn.send";
    receive_header.content_type = "application/json";
    const auto header = std::string (zlink::framework::runtime::messaging::envelope_codec_t{}
                                       .encode_header (receive_header)
                                       .to_string ());
    for (std::size_t index = 0; index < queued_records; ++index) {
        const auto submitted = source.send ()
                                 .message (zlink::message_t::from (header))
                                 .message (zlink::message_t::from (std::to_string (index)))
                                 .async ();
        assert (submitted.result == ZLINK_SUBMIT_OK);
    }
    const auto readable_deadline = std::chrono::steady_clock::now () + 5s;
    bool readable = false;
    while (!readable && std::chrono::steady_clock::now () < readable_deadline) {
        std::array<zlink::poll_event_t, 4> events{};
        const auto count = transport.wait (events.data (), events.size (), 1ms);
        for (std::size_t index = 0; index < count; ++index)
            readable = readable
                       || (events[index].slot == server_slot
                           && (static_cast<short> (events[index].revents)
                               & static_cast<short> (zlink::poll_event_flag_t::pollin))
                                != 0);
    }
    assert (readable);
    application_job_queue_configuration_t configuration;
    configuration.effective_max_queued_application_jobs = queue_capacity;
    auto jobs = std::make_shared<application_job_queue_t> (configuration);
    auto first = jobs->try_reserve_supply ();
    assert (first);
    if (seal_after_receive) {
        // A received record is still a reservation; only mailbox admission makes it a queued
        // job. A seal between receive and admission rejects it without counting it accepted.
        std::vector<client_server::received_application_record_t> received;
        const auto result =
          server
            ->pump_one (std::chrono::steady_clock::now (),
                        std::make_shared<application_job_queue_t::permit_t> (std::move (*first)),
                        nullptr, &received)
            .result ()
            .value ();
        assert (result == client_server::client_server_pump_result_t::application);
        assert (received.size () == 1);
        assert (jobs->snapshot ().queued_application_jobs == 0);
        assert (jobs->snapshot ().permits_in_use == 1);
        server->mailbox ().close ();
        assert (server->enqueue_application_records (received).result ().value ()
                == client_server::client_server_pump_result_t::backpressured);
        assert (jobs->snapshot ().queued_application_jobs == 0);
        assert (jobs->snapshot ().permits_in_use == 0);
        assert (server->mailbox ().pending_messages (service_mailbox_domain_t::application) == 0);
        server->close ();
        return 0;
    }
    receive_batch_budget_t budget;
    budget.max_messages = budget_messages;
    budget.max_elapsed = std::chrono::hours (1);
    const auto progressed =
      client_server::pump_server_transport (
        server, std::chrono::steady_clock::now (), jobs,
        std::make_shared<application_job_queue_t::permit_t> (std::move (*first)), budget)
        .result ()
        .value ();
    assert (progressed);
    const auto records =
      server->mailbox ().pending_messages (service_mailbox_domain_t::application);
    assert (jobs->snapshot ().queued_application_jobs == records);
    assert (jobs->snapshot ().permits_in_use == records);
    for (std::size_t index = 0; index < records; ++index) {
        auto claim = zlink::framework::test::claim_mailbox (
          server->mailbox (), service_mailbox_domain_t::application, 1, 1024 * 1024);
        assert (claim && claim->records.size () == 1);
        auto &record = *claim->records.front ();
        const auto &payload = record.parts ()[1];
        assert (payload.to_string () == std::to_string (index));
        auto application_permit =
          record.application_permit
            ? std::move (*record.application_permit)
            : zlink::framework::runtime::application_job_queue_t::permit_t{};
        zlink::framework::runtime::handler_entry_t before_application_handler (
          record.before_application_handler, std::move (application_permit));
        before_application_handler ();
        assert (server->mailbox ().release (*claim));
    }
    assert (jobs->snapshot ().permits_in_use == 0);
    server->close ();
    return records;
}

void verify_server_receive_turn_reads_queued_records ()
{
    // The Application Job Queue supply stops the turn: 5 permits for 8 queued records.
    assert (server_receive_turn_records (5, 64, 8) == 5);
    // The receive batch budget stops the turn: 3 messages for 8 queued records.
    assert (server_receive_turn_records (64, 3, 8) == 3);
    // Neither stops it: the turn reads every queued record.
    assert (server_receive_turn_records (64, 64, 8) == 8);
}

// The runtime worker is the one waiter on its shared transport poller. A transport port that
// shares the poller reads its socket without waiting on it, so it never meets the worker's
// blocking wait (EBUSY).
void verify_shared_transport_poller_has_one_waiter ()
{
    zlink::context_t context;
    zlink::poller_t transport;
    zlink::framework::runtime::eventing::runtime_wake_timer_t wake;
    wake.attach (transport);
    zlink::dealer_socket_t dealer (context);
    dealer.options ().linger (0ms);
    zlink::framework::detail::backend::raw_dealer_port_t port (dealer, {}, &transport, 3);
    std::thread worker ([&transport] {
        // The probe below is itself a waiter; the worker starts its wait once the probe ends.
        for (;;) {
            try {
                zlink::poll_event_t event;
                (void) transport.wait (&event, 1, 10s);
                return;
            }
            catch (const std::exception &) {
            }
        }
    });
    // While the worker waits, the poller refuses any other waiter.
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    bool worker_waiting = false;
    while (!worker_waiting && std::chrono::steady_clock::now () < deadline) {
        try {
            zlink::poll_event_t event;
            (void) transport.wait (&event, 1, 0ms);
            std::this_thread::sleep_for (1ms);
        }
        catch (const std::exception &) {
            worker_waiting = true;
        }
    }
    assert (worker_waiting);
    assert (!port.try_receive ());
    wake.signal ();
    worker.join ();
}

void verify_seal_between_receive_and_admission_counts_no_accepted_job ()
{
    assert (server_receive_turn_records (64, 64, 1, true) == 0);
}

void verify_client_server_closed_reply_finishes_without_server_lane ()
{
    protocol::client_server_server_admission_t descriptor{
      "closed-reply",
      bytes ("closed-reply-server"),
      1,
      1,
      100,
      zlink::framework::runtime::mesh::service_node_state_t::serving,
      "default",
      16 * 1024 * 1024,
      "tcp://127.0.0.1:0"};
    client_server::raw_client_server_server_t server (
      zlink::framework::test::runtime_failure_options (
        client_server::raw_client_server_server_options_t{descriptor}));
    server.start ();

    zlink::context_t context;
    zlink::dealer_socket_t source (context);
    source.set_routing_id (zlink::routing_id_t::from ("closed-reply-client"));
    source.options ().linger (0ms);
    zlink::framework::test::completion_poller_driver_t completions (source);
    source.connect (server.endpoint ());

    const auto pump = [&] (client_server::client_server_pump_result_t expected) {
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        auto result = client_server::client_server_pump_result_t::no_data;
        while (result != expected && std::chrono::steady_clock::now () < deadline) {
            const auto now = std::chrono::steady_clock::now ();
            (void) server.drain_monitor_events (now);
            result = server.pump_one (now).result ().value ();
            if (result == client_server::client_server_pump_result_t::no_data)
                std::this_thread::sleep_for (1ms);
        }
        assert (result == expected);
    };
    const auto hello = protocol::encode_client_server_client_admission (
      protocol::command::hello, {"closed-reply", "default", 16 * 1024 * 1024});
    auto admission = await_metadata_wire_reply (
      source.request ().message (zlink::message_t::from (hello)).timeout (5s).async ().reply);
    pump (client_server::client_server_pump_result_t::infrastructure);
    assert (admission.result ());

    zlink::framework::runtime::messaging::envelope_header_t closed_header;
    closed_header.kind = zlink::framework::runtime::messaging::message_kind_t::request;
    closed_header.channel_name = "closed-reply";
    closed_header.message_name = "closed.request";
    closed_header.correlation_id = "closed-reply-test";
    closed_header.content_type = "application/json";
    const auto header = std::string (zlink::framework::runtime::messaging::envelope_codec_t{}
                                       .encode_header (closed_header)
                                       .to_string ());
    auto pending = source.request ()
                     .message (zlink::message_t::from (header))
                     .message (zlink::message_t::from ("{}"))
                     .timeout (5s)
                     .async ();
    pump (client_server::client_server_pump_result_t::application);
    using zlink::framework::runtime::mesh::service_mailbox_domain_t;
    const auto claim = zlink::framework::test::claim_mailbox (
      server.mailbox (), service_mailbox_domain_t::application, 1, 1024 * 1024);
    assert (claim && claim->records.size () == 1);
    const auto &request = (*claim->records.front ());
    server.close ();

    const protocol::application_payload_t payload{"closed.reply", "application/json", bytes ("{}")};
    const zlink::framework::framework_exception_t error (
      zlink::framework::framework_error_kind_t::protocol_error, "closed reply");
    auto result = server.reply (request, payload);
    assert (result.await_ready ());
    assert (!result.result ().value ());
    auto failure = server.reply (request, error);
    assert (failure.await_ready ());
    assert (!failure.result ().value ());
    assert (server.mailbox ().release (*claim));
}

void verify_sealed_client_server_rejects_request ()
{
    protocol::client_server_server_admission_t descriptor{
      "sealed-request",
      bytes ("sealed-request-server"),
      1,
      1,
      100,
      zlink::framework::runtime::mesh::service_node_state_t::serving,
      "default",
      16 * 1024 * 1024,
      "tcp://127.0.0.1:0"};
    client_server::raw_client_server_server_t server (
      zlink::framework::test::runtime_failure_options (
        client_server::raw_client_server_server_options_t{descriptor}));
    server.start ();

    zlink::context_t context;
    zlink::dealer_socket_t source (context);
    source.set_routing_id (zlink::routing_id_t::from ("sealed-request-client"));
    source.options ().linger (0ms);
    zlink::framework::test::completion_poller_driver_t completions (source);
    source.connect (server.endpoint ());

    const auto pump = [&] (client_server::client_server_pump_result_t expected) {
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        auto result = client_server::client_server_pump_result_t::no_data;
        while (result != expected && std::chrono::steady_clock::now () < deadline) {
            const auto now = std::chrono::steady_clock::now ();
            (void) server.drain_monitor_events (now);
            result = server.pump_one (now).result ().value ();
            if (result == client_server::client_server_pump_result_t::no_data)
                std::this_thread::sleep_for (1ms);
        }
        assert (result == expected);
    };
    const auto hello = protocol::encode_client_server_client_admission (
      protocol::command::hello, {"sealed-request", "default", 16 * 1024 * 1024});
    auto admission = await_metadata_wire_reply (
      source.request ().message (zlink::message_t::from (hello)).timeout (5s).async ().reply);
    pump (client_server::client_server_pump_result_t::infrastructure);
    assert (admission.result ());

    server.mailbox ().close ();
    zlink::framework::runtime::messaging::envelope_header_t sealed_header;
    sealed_header.kind = zlink::framework::runtime::messaging::message_kind_t::request;
    sealed_header.channel_name = "sealed-request";
    sealed_header.message_name = "sealed.request";
    sealed_header.correlation_id = "sealed-request-test";
    sealed_header.content_type = "application/json";
    const auto header = std::string (zlink::framework::runtime::messaging::envelope_codec_t{}
                                       .encode_header (sealed_header)
                                       .to_string ());
    auto pending = await_metadata_wire_reply (source.request ()
                                                .message (zlink::message_t::from (header))
                                                .message (zlink::message_t::from ("{}"))
                                                .timeout (5s)
                                                .async ()
                                                .reply);
    pump (client_server::client_server_pump_result_t::backpressured);
    const auto response = pending.result ();
    assert (response && response.value ().size () == 2);
    const auto reply_header =
      zlink::framework::runtime::messaging::envelope_codec_t{}.decode_header (
        response.value ().front (), false);
    assert (reply_header
            && reply_header.value ().kind
                 == zlink::framework::runtime::messaging::message_kind_t::error);
    assert (reply_header.value ().error_code == "shutting_down");
    assert (server.mailbox ().pending_messages (
              zlink::framework::runtime::mesh::service_mailbox_domain_t::application)
            == 0);
    server.close ();
}

void verify_client_server_metadata_snapshot ()
{
    metadata_send_handler_t::completed.store (false);
    metadata_send_handler_t::received.store (false);
    auto app = zlink::framework::app_t::create ();
    if (const auto *log = std::getenv ("ZLINK_CPP_METADATA_FLOW_LOG"))
        app.logging ().use_file (log);
    app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        if (std::getenv ("ZLINK_CPP_METADATA_FLOW_LOG"))
            options.configure_dispatch ().message_flow (
              zlink::framework::message_flow_log_mode_t::normal);
        options.handlers ()
          .group ("metadata")
          .add_send<metadata_send_handler_t> ()
          .add<metadata_request_handler_t> ()
          .add<metadata_empty_request_handler_t> ();
        auto channel = options.add_client_server_channel ("metadata");
        channel.server ().listen ().add_handler_group ("metadata");
        channel.client ();
        auto empty = options.add_client_server_channel ("metadata-empty");
        empty.server ().listen ().add_handler_group ("metadata");
        empty.client ();
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<zlink::framework::client_server_runtime_t> ();
    auto &routes = provider.get_required<zlink::framework::channel_client_t> ();
    char program[] = "client-server-metadata";
    char *arguments[] = {program, nullptr};
    std::thread app_thread ([&] { (void) app.run (1, arguments); });
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!runtime.snapshot ("metadata").is_ready && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (runtime.snapshot ("metadata").is_ready);
    while (!runtime.snapshot ("metadata-empty").is_ready
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (runtime.snapshot ("metadata-empty").is_ready);
    const auto &framework = provider.get_required<zlink::framework::framework_runtime_t> ();
    verify_invalid_metadata_never_dispatches (
      framework.listener_status (zlink::framework::listener_kind_t::client_server, "metadata")
        .endpoint);
    metadata_send_handler_t::completed.store (false);
    metadata_send_handler_t::received.store (false);
    const auto public_calls = metadata_send_handler_t::calls.load (std::memory_order_acquire);
    const auto send = routes.send ("metadata", network_probe_message_t{})
                        .metadata ("tenant-id", "tenant-42")
                        .async ()
                        .result ();
    assert (send);
    const auto send_deadline = std::chrono::steady_clock::now () + 5s;
    while (metadata_send_handler_t::calls.load (std::memory_order_acquire) == public_calls
           && std::chrono::steady_clock::now () < send_deadline)
        std::this_thread::sleep_for (1ms);
    const auto reply = routes.request_to_channel ("metadata", metadata_request_t{})
                         .metadata ("tenant-id", "tenant-42")
                         .async<std::string> ()
                         .result ();
    app.stop ();
    app_thread.join ();
    assert (metadata_send_handler_t::completed.load ());
    assert (metadata_send_handler_t::received.load ());
    assert (metadata_send_handler_t::calls.load (std::memory_order_acquire) == public_calls + 1);
    assert (reply && reply.value () == "tenant-42");
}

struct readiness_case_t
{
    const char *channel_name;
    zlink::framework::client_server_role_t role;
    int ready_target_count;
    bool is_ready;
};

constexpr std::array readiness_cases{
  readiness_case_t{"ready-server", zlink::framework::client_server_role_t::server, 1, true},
  readiness_case_t{"zero-weight-server", zlink::framework::client_server_role_t::server, 1, false},
  readiness_case_t{"client-without-server", zlink::framework::client_server_role_t::client, 0,
                   false},
  readiness_case_t{"client-and-server", zlink::framework::client_server_role_t::client_and_server,
                   1, true}};

class preparing_readiness_probe_t final : public zlink::framework::hosted_service_t
{
  public:
    zlink::framework::task_t<void> start (zlink::framework::service_provider_t &services) override
    {
        const auto &host = services.get_required<zlink::framework::framework_runtime_t> ();
        const auto &runtime = services.get_required<zlink::framework::client_server_runtime_t> ();
        assert (host.status ().state == zlink::framework::framework_runtime_state_t::preparing);
        for (const auto &test : readiness_cases) {
            const auto snapshot = runtime.snapshot (test.channel_name);
            assert (snapshot.ready_target_count == test.ready_target_count);
            assert (!runtime.is_ready (test.channel_name));
        }
        co_return;
    }

    void stop () noexcept override {}
};

void verify_client_server_readiness_counts_local_ready_servers ()
{
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.handlers ().group ("readiness").add_send<network_probe_handler_t> ();
        options.add_client_server_channel ("ready-server")
          .server ()
          .listen ()
          .set_weight (100)
          .add_handler_group ("readiness");
        options.add_client_server_channel ("zero-weight-server")
          .server ()
          .listen ()
          .set_weight (0)
          .add_handler_group ("readiness");
        options.add_client_server_channel ("client-without-server")
          .client ()
          .connect ("tcp://127.0.0.1:1");
        auto both = options.add_client_server_channel ("client-and-server");
        both.server ().listen ().set_weight (100).add_handler_group ("readiness");
        both.client ();
    });
    app.add_hosted_service (std::make_unique<preparing_readiness_probe_t> ());
    auto provider = app.advanced ().services ().build_provider ();
    const auto &runtime = provider.get_required<zlink::framework::client_server_runtime_t> ();
    for (const auto &test : readiness_cases) {
        assert (!runtime.is_ready (test.channel_name));
        assert (runtime.snapshot (test.channel_name).ready_target_count == 0);
    }

    char program[] = "client-server-readiness";
    char *arguments[] = {program, nullptr};
    std::atomic_int exit_code{-1};
    std::thread app_thread (
      [&] { exit_code.store (app.run (1, arguments), std::memory_order_release); });
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!app.is_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (app.runtime_state () == zlink::framework::framework_runtime_state_t::serving);

    while (!runtime.snapshot ("client-and-server").is_ready
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);

    for (const auto &test : readiness_cases) {
        const auto snapshot = runtime.snapshot (test.channel_name);
        assert (snapshot.local_role == test.role);
        assert (snapshot.ready_target_count == test.ready_target_count);
        assert (runtime.is_ready (test.channel_name) == test.is_ready);
        assert (snapshot.is_ready == test.is_ready);
    }

    auto &channels = provider.get_required<zlink::framework::channel_client_t> ();
    const auto send = channels.send ("ready-server", network_probe_message_t{}).async ().result ();
    assert (!send);
    assert (send.error_kind () == zlink::framework::framework_error_kind_t::not_configured);
    const auto request = channels.request_to_channel ("ready-server", network_probe_message_t{})
                           .async<network_probe_message_t> ()
                           .result ();
    assert (!request);
    assert (request.error_kind () == zlink::framework::framework_error_kind_t::not_configured);

    app.request_stop ();
    app_thread.join ();
    assert (exit_code.load (std::memory_order_acquire) == 0);
    for (const auto &test : readiness_cases) {
        assert (!runtime.is_ready (test.channel_name));
        assert (runtime.snapshot (test.channel_name).ready_target_count == 0);
    }
}

void verify_manual_client_server_listener_snapshot ()
{
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
        options.handlers ().group ("manual-snapshot").add_send<network_probe_handler_t> ();
        options.add_client_server_channel ("manual-snapshot")
          .server ()
          .listen ()
          .add_handler_group ("manual-snapshot");
    });
    auto provider = app.advanced ().services ().build_provider ();
    const auto &runtime = provider.get_required<zlink::framework::client_server_runtime_t> ();
    assert (runtime.snapshot ("manual-snapshot").targets.empty ());

    char program[] = "manual-client-server-snapshot";
    char *arguments[] = {program, nullptr};
    std::atomic_int exit_code{-1};
    std::thread app_thread (
      [&] { exit_code.store (app.run (1, arguments), std::memory_order_release); });
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!app.is_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (app.runtime_state () == zlink::framework::framework_runtime_state_t::serving);
    const auto snapshot = runtime.snapshot ("manual-snapshot");
    assert (snapshot.local_role == zlink::framework::client_server_role_t::server);
    assert (snapshot.targets.size () == 1);
    assert (snapshot.ready_target_count == 1);
    assert (snapshot.is_ready);
    assert (runtime.is_ready ("manual-snapshot"));

    app.request_stop ();
    app_thread.join ();
    assert (exit_code.load (std::memory_order_acquire) == 0);
}

void verify_manual_client_server_snapshot_during_stop ()
{
    for (int repetition = 0; repetition < 8; ++repetition) {
        auto app = zlink::framework::app_t::create ();
        app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
            options.handlers ().group ("manual-snapshot-stop").add_send<network_probe_handler_t> ();
            options.add_client_server_channel ("manual-snapshot-stop")
              .server ()
              .listen ()
              .add_handler_group ("manual-snapshot-stop");
        });
        auto provider = app.advanced ().services ().build_provider ();
        const auto &runtime = provider.get_required<zlink::framework::client_server_runtime_t> ();
        char program[] = "manual-client-server-snapshot-stop";
        char *arguments[] = {program, nullptr};
        std::atomic_int exit_code{-1};
        std::thread app_thread (
          [&] { exit_code.store (app.run (1, arguments), std::memory_order_release); });
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (!app.is_ready () && std::chrono::steady_clock::now () < deadline)
            std::this_thread::sleep_for (1ms);
        assert (app.is_ready ());
        std::atomic_bool finished{false};
        std::atomic_int snapshots{0};
        std::thread snapshot_thread ([&] {
            while (!finished.load (std::memory_order_acquire)) {
                (void) runtime.snapshot ("manual-snapshot-stop");
                snapshots.fetch_add (1, std::memory_order_release);
            }
        });
        while (snapshots.load (std::memory_order_acquire) == 0
               && std::chrono::steady_clock::now () < deadline)
            std::this_thread::yield ();
        assert (snapshots.load (std::memory_order_acquire) > 0);
        app.request_stop ();
        app_thread.join ();
        finished.store (true, std::memory_order_release);
        snapshot_thread.join ();
        assert (std::chrono::steady_clock::now () < deadline);
        assert (exit_code.load (std::memory_order_acquire) == 0);
        std::printf ("snapshot-stop repetition=%d snapshots=%d\n", repetition + 1,
                     snapshots.load (std::memory_order_acquire));
    }
}

void verify_network_defaults_are_deferred_until_apply ()
{
    zlink::framework::service_collection_t services;
    zlink::framework::handler_registry_t handlers;
    zlink::framework::serializer_registry_t serializers;
    zlink::framework::zlink_builder_t zlink = zlink::framework::test::runtime_failure_builder ();
    zlink::framework::zlink_framework_options_t options (services, handlers, serializers, zlink);

    auto client_server = options.add_client_server_channel ("network-client-server");
    options.handlers ().group ("network").add_send<network_probe_handler_t> ();
    client_server.server ().listen ().add_handler_group ("network");
    options.add_fanout_channel ("network-fanout").enable_publisher ();
    auto mesh = options.add_route_mesh ("network-mesh");
    mesh.set_object_role (zlink::framework::object_role_t::none)
      .set_routing_id (zlink::routing_id_t::from ("network-mesh-node"))
      .listen ();
    options.add_stream_node ("network-stream").bind ().register_session ("network-session");

    auto &network = options.configure_network ();
    assert (network.bind_host () == "127.0.0.1");
    assert (!network.advertise_host ());
    network.set_bind_host ("127.0.0.2").set_advertise_host (std::string ("network.example"));
    options.apply ();

    const auto snapshots =
      zlink::framework::detail::channel_runtime_t::from (zlink.message_bus ()).channel_snapshots ();
    const auto find_channel = [&snapshots] (const std::string &name) {
        return std::find_if (snapshots.begin (), snapshots.end (),
                             [&name] (const auto &snapshot) { return snapshot.name == name; });
    };
    const auto client_server_snapshot = find_channel ("network-client-server");
    const auto fanout_snapshot = find_channel ("network-fanout");
    assert (client_server_snapshot != snapshots.end ());
    assert (fanout_snapshot != snapshots.end ());
    assert (client_server_snapshot->server.bind_endpoints.size () == 1);
    assert (client_server_snapshot->server.bind_endpoints.front () == "tcp://127.0.0.2:*");
    assert (fanout_snapshot->publisher.bind_endpoints.size () == 1);
    assert (fanout_snapshot->publisher.bind_endpoints.front () == "tcp://127.0.0.2:0");
    const auto stream_snapshots =
      zlink::framework::detail::stream_runtime_t::from (zlink).snapshots ();
    assert (stream_snapshots.size () == 1);
    assert (stream_snapshots.front ().bind_endpoint == "tcp://127.0.0.2:0");
    assert (zlink::framework::detail::mesh_node_runtime_t::from (zlink, "network-mesh")
              ->listen_endpoint ()
            == "tcp://127.0.0.2:0");
}

void verify_client_server_runtime_projection_and_observation ()
{
    protocol::client_server_server_admission_t descriptor{
      "client-server-runtime-unit",
      bytes ("client-server-runtime-unit-server"),
      17,
      1,
      100,
      zlink::framework::runtime::mesh::service_node_state_t::serving,
      "default",
      16 * 1024 * 1024,
      "tcp://127.0.0.1:0"};
    client_server::raw_client_server_server_t server (
      zlink::framework::test::runtime_failure_options (
        client_server::raw_client_server_server_options_t{descriptor}));
    server.start ();
    const auto endpoint = server.descriptor ().advertised_endpoint;

    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([endpoint] (zlink::framework::zlink_framework_options_t &options) {
        options.add_client_server_channel ("client-server-runtime-unit")
          .client ()
          .connect (endpoint);
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<zlink::framework::client_server_runtime_t> ();

    const auto before = runtime.snapshot ("client-server-runtime-unit");
    assert (before.local_role == zlink::framework::client_server_role_t::client);
    assert (!before.is_ready);
    assert (before.ready_target_count == 0);

    // Runtime monitoring §4 and §6: a query returns the value at that time. Two queries project
    // from the same published status. The older one (it reports one ready target the runtime no
    // longer has) wins the publication turn; the later query must still return the current state.
    {
        using access = client_server::client_server_location_runtime_test_access_t;
        const auto &location_runtime =
          dynamic_cast<const client_server::client_server_location_runtime_t &> (runtime);
        auto older = access::query_projection (location_runtime, "client-server-runtime-unit");
        auto newer = access::query_projection (location_runtime, "client-server-runtime-unit");
        assert (older.sequence == before.sequence);
        assert (newer.sequence == before.sequence);
        older.ready_target_count = 1;
        const auto older_published = access::complete_query (location_runtime, std::move (older));
        assert (older_published.ready_target_count == 1);
        assert (older_published.sequence == before.sequence + 1);
        const auto returned = access::complete_query (location_runtime, std::move (newer));
        if (returned.ready_target_count != 0 || returned.sequence != before.sequence + 2) {
            std::fprintf (stderr,
                          "status query returned the older projection: sequence %llu ready %u\n",
                          static_cast<unsigned long long> (returned.sequence),
                          static_cast<unsigned> (returned.ready_target_count));
            std::abort ();
        }
    }

    std::atomic_int event_count{0};
    std::mutex event_mutex;
    std::condition_variable event_changed;
    auto observation =
      runtime.observe ("client-server-runtime-unit", 8,
                       [&event_count, &event_changed] (
                         const zlink::framework::observed_status_t<
                           zlink::framework::client_server_channel_snapshot_t> &observed) {
                           assert (observed.status.channel_name == "client-server-runtime-unit");
                           event_count.fetch_add (1, std::memory_order_relaxed);
                           event_changed.notify_all ();
                       });
    {
        std::unique_lock lock (event_mutex);
        const auto observation_deadline = std::chrono::steady_clock::now () + 5s;
        assert (event_changed.wait_until (lock, observation_deadline, [&] {
            return event_count.load (std::memory_order_relaxed) != 0;
        }));
    }
    char program[] = "client-server-runtime-unit";
    char *arguments[] = {program, nullptr};
    std::atomic_int exit_code{-1};
    std::thread app_thread (
      [&] { exit_code.store (app.run (1, arguments), std::memory_order_release); });

    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!runtime.is_ready ("client-server-runtime-unit")
           && std::chrono::steady_clock::now () < deadline) {
        const auto now = std::chrono::steady_clock::now ();
        (void) server.drain_monitor_events (now);
        const auto server_pump = server.pump_one (now).result ().value ();
        assert (server_pump != client_server::client_server_pump_result_t::protocol_error);
        std::this_thread::sleep_for (1ms);
    }

    const auto after = runtime.snapshot ("client-server-runtime-unit");
    assert (after.is_ready);
    assert (after.ready_target_count == 1);
    assert (after.targets.size () == 1);
    assert (after.targets.front ().state == zlink::framework::peer_state_t::ready);
    assert (!after.targets.front ().unavailable_reason);

    observation->close ();
    app.request_stop ();
    app_thread.join ();
    assert (exit_code.load (std::memory_order_acquire) == 0);
    server.close ();
}

void verify_listener_status_is_not_configured (zlink::framework::framework_runtime_t &runtime,
                                               const std::string &name)
{
    try {
        (void) runtime.listener_status (zlink::framework::listener_kind_t::client_server, name);
    }
    catch (const zlink::framework::framework_exception_t &error) {
        if (error.kind () == zlink::framework::framework_error_kind_t::not_configured)
            return;
    }
    throw std::runtime_error ("listener status after stop did not return NotConfigured");
}

// Spec client-server-channel §3.3: a manual endpoint needs no Location Store, and the
// client still sends hello and waits for admit (wire-protocol, ClientServer admission).
void verify_manual_client_without_location_store_is_admitted_and_answered ()
{
    auto server = zlink::framework::app_t::create ();
    server.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
        options.handlers ().group ("no-store-manual").add<other_owner_request_handler_t> ();
        options.add_client_server_channel ("no-store-manual")
          .server ()
          .listen ()
          .add_handler_group ("no-store-manual");
    });
    auto server_provider = server.advanced ().services ().build_provider ();
    assert (!server_provider.get<zlink::framework::location_repository_t> ());
    char server_program[] = "client-server-no-store-server";
    char *server_arguments[] = {server_program, nullptr};
    std::thread server_thread ([&] { (void) server.run (1, server_arguments); });
    auto &server_runtime = server_provider.get_required<zlink::framework::framework_runtime_t> ();
    const auto deadline = std::chrono::steady_clock::now () + 10s;
    std::optional<zlink::framework::listener_status_t> status;
    while (!status && std::chrono::steady_clock::now () < deadline) {
        try {
            status = server_runtime.listener_status (
              zlink::framework::listener_kind_t::client_server, "no-store-manual");
        }
        catch (const zlink::framework::framework_exception_t &) {
            std::this_thread::sleep_for (1ms);
        }
    }
    assert (status.has_value ());
    const auto endpoint = status->endpoint;

    auto client = zlink::framework::app_t::create ();
    client.add_zlink_framework ([endpoint] (zlink::framework::zlink_framework_options_t &options) {
        options.add_client_server_channel ("no-store-manual").client ().connect (endpoint);
    });
    auto client_provider = client.advanced ().services ().build_provider ();
    assert (!client_provider.get<zlink::framework::location_repository_t> ());
    auto &runtime = client_provider.get_required<zlink::framework::client_server_runtime_t> ();
    auto &channels = client_provider.get_required<zlink::framework::channel_client_t> ();
    char client_program[] = "client-server-no-store-client";
    char *client_arguments[] = {client_program, nullptr};
    std::thread client_thread ([&] { (void) client.run (1, client_arguments); });
    while (!runtime.is_ready ("no-store-manual") && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    // Ready means the hello/admit handshake completed.
    assert (runtime.is_ready ("no-store-manual"));
    auto reply = channels.request_to_channel ("no-store-manual", other_owner_request_t{})
                   .async<std::string> ();
    const auto result = reply.result_for (10s);
    assert (result && result->value () == "other");
    client.stop ();
    client_thread.join ();
    server.stop ();
    server_thread.join ();
}

void verify_public_listener_status_reports_bound_endpoint ()
{
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.handlers ().group ("listener-status").add_send<network_probe_handler_t> ();
        options.add_client_server_channel ("listener-status")
          .server ()
          .listen ()
          .add_handler_group ("listener-status");
    });

    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<zlink::framework::framework_runtime_t> ();

    char program[] = "listener-status";
    char *arguments[] = {program, nullptr};
    std::atomic_int exit_code{-1};
    std::thread app_thread (
      [&] { exit_code.store (app.run (1, arguments), std::memory_order_release); });

    std::optional<zlink::framework::listener_status_t> status;
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (std::chrono::steady_clock::now () < deadline) {
        try {
            status = runtime.listener_status (zlink::framework::listener_kind_t::client_server,
                                              "listener-status");
            break;
        }
        catch (const zlink::framework::framework_exception_t &) {
            std::this_thread::sleep_for (1ms);
        }
    }

    assert (status.has_value ());
    assert (status->kind == zlink::framework::listener_kind_t::client_server);
    assert (status->name == "listener-status");
    assert (status->endpoint.rfind ("tcp://", 0) == 0);
    assert (status->endpoint.find (":0") == std::string::npos);

    auto &channels = provider.get_required<zlink::framework::channel_client_t> ();
    const auto server_only_send =
      channels.send ("listener-status", network_probe_message_t{}).async ().result ();
    if (server_only_send
        || server_only_send.error_kind ()
             != zlink::framework::framework_error_kind_t::not_configured) {
        throw std::runtime_error ("server-only ClientServer send did not return NotConfigured");
    }
    const auto server_only_request =
      channels.request_to_channel ("listener-status", network_probe_message_t{})
        .async<network_probe_message_t> ()
        .result ();
    if (server_only_request
        || server_only_request.error_kind ()
             != zlink::framework::framework_error_kind_t::not_configured) {
        throw std::runtime_error ("server-only ClientServer request did not return NotConfigured");
    }

    app.request_stop ();
    app_thread.join ();
    assert (exit_code.load (std::memory_order_acquire) == 0);
    verify_listener_status_is_not_configured (runtime, "listener-status");
}

void verify_listener_status_during_stop_reads_record_or_not_configured ()
{
    for (int round = 0; round < 5; ++round) {
        auto app = zlink::framework::app_t::create ();
        app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
            options.add_location_store (
              std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
            options.handlers ().group ("listener-status-stop").add_send<network_probe_handler_t> ();
            options.add_client_server_channel ("listener-status-stop")
              .server ()
              .listen ()
              .add_handler_group ("listener-status-stop");
        });

        auto provider = app.advanced ().services ().build_provider ();
        auto &runtime = provider.get_required<zlink::framework::framework_runtime_t> ();

        char program[] = "listener-status-stop";
        char *arguments[] = {program, nullptr};
        std::atomic_int exit_code{-1};
        std::thread app_thread (
          [&] { exit_code.store (app.run (1, arguments), std::memory_order_release); });

        const auto deadline = std::chrono::steady_clock::now () + 5s;
        bool bound = false;
        while (!bound && std::chrono::steady_clock::now () < deadline) {
            try {
                (void) runtime.listener_status (zlink::framework::listener_kind_t::client_server,
                                                "listener-status-stop");
                bound = true;
            }
            catch (const zlink::framework::framework_exception_t &) {
                std::this_thread::sleep_for (1ms);
            }
        }
        assert (bound);

        std::atomic_bool querying{true};
        std::atomic_int unexpected{0};
        std::thread querier ([&] {
            while (querying.load (std::memory_order_acquire)) {
                try {
                    (void) runtime.listener_status (
                      zlink::framework::listener_kind_t::client_server, "listener-status-stop");
                }
                catch (const zlink::framework::framework_exception_t &error) {
                    if (error.kind () != zlink::framework::framework_error_kind_t::not_configured)
                        unexpected.fetch_add (1, std::memory_order_relaxed);
                }
                catch (...) {
                    unexpected.fetch_add (1, std::memory_order_relaxed);
                }
            }
        });

        app.request_stop ();
        app_thread.join ();
        querying.store (false, std::memory_order_release);
        querier.join ();
        assert (exit_code.load (std::memory_order_acquire) == 0);
        if (unexpected.load (std::memory_order_relaxed) != 0)
            throw std::runtime_error (
              "listener status during stop returned neither the record nor NotConfigured");
        verify_listener_status_is_not_configured (runtime, "listener-status-stop");
    }
}

void verify_client_server_terminal_errors_preserve_public_boundaries ()
{
    using client_server::client_server_operation_exception;
    using zlink::framework::framework_error_kind_t;
    using zlink::framework::detail::boundary_error_t;
    using zlink::framework::runtime::foundation::operation_terminal_t;

    const auto timed_out =
      client_server_operation_exception (operation_terminal_t::timed_out, "request");
    assert (zlink::framework::detail::framework_error (timed_out)->kind ()
            == framework_error_kind_t::deadline_exceeded);
    assert (zlink::framework::detail::boundary_state (
              *zlink::framework::detail::framework_error (timed_out))
            == boundary_error_t::timed_out);

    const auto cancelled =
      client_server_operation_exception (operation_terminal_t::cancelled, "request");
    assert (zlink::framework::detail::framework_error (cancelled) == nullptr);
    try {
        std::rethrow_exception (cancelled);
        assert (false);
    }
    catch (const std::system_error &error) {
        assert (zlink::framework::detail::is_cancellation_exception (error));
    }
    const auto cancelled_result =
      zlink::framework::detail::result_access_t::failure<void> (cancelled);
    assert (!cancelled_result && cancelled_result.error () == nullptr);
    assert (cancelled_result.exception () == cancelled);
    try {
        cancelled_result.value ();
        assert (false);
    }
    catch (const std::system_error &error) {
        assert (error.code () == std::errc::operation_canceled);
    }

    const auto disconnected =
      client_server_operation_exception (operation_terminal_t::transport_failed, "request");
    assert (zlink::framework::detail::framework_error (disconnected)->kind ()
            == framework_error_kind_t::unavailable);
    assert (zlink::framework::detail::boundary_state (
              *zlink::framework::detail::framework_error (disconnected))
            == boundary_error_t::disconnected);

    const auto shutdown =
      client_server_operation_exception (operation_terminal_t::shutdown, "request");
    assert (zlink::framework::detail::framework_error (shutdown)->kind ()
            == framework_error_kind_t::shutting_down);
    assert (zlink::framework::detail::boundary_state (
              *zlink::framework::detail::framework_error (shutdown))
            == boundary_error_t::shutdown);

    const auto invalid =
      client_server_operation_exception (operation_terminal_t::completed, "request");
    assert (zlink::framework::detail::framework_error (invalid)->kind ()
            == framework_error_kind_t::internal_failure);
    assert (zlink::framework::detail::boundary_state (
              *zlink::framework::detail::framework_error (invalid))
            == boundary_error_t::none);
}

// Spec 01-submit-and-completion §2 request-admitted-stage: a request that
// fails before Core admission ends `admitted` with that failure, and the
// reply ends with the same cause. An unstarted client is not ready, so the
// owner fails the request before it reaches the transport.
zlink::framework::request_task_t<client_server::client_server_request_completion_t>
submit_unready_request (client_server::raw_client_server_client_t &client)
{
    return client.request (
      protocol::application_payload_t{"unready.request", "application/json", bytes ("{}")}, 200ms);
}

// The location runtime composes the owner request the same way.
zlink::framework::request_task_t<client_server::client_server_request_completion_t>
compose_unready_request (client_server::raw_client_server_client_t &client)
{
    co_return co_await zlink::framework::detail::request_submission (
      submit_unready_request (client));
}

void verify_unready_request_fails_admission_and_reply_with_one_cause ()
{
    protocol::client_server_server_admission_t server;
    server.channel_name = "client-server-unready";
    server.security_identity = "security-unready";
    server.advertised_endpoint = "tcp://127.0.0.1:1";
    client_server::raw_client_server_client_t client (
      zlink::framework::test::runtime_failure_options (
        client_server::raw_client_server_client_options_t{
          bytes ("client-unready"),
          {server.channel_name, server.security_identity, 16u * 1024u * 1024u},
          server}));
    const auto assert_one_cause = [] (auto &request) {
        auto admitted = request.admitted ();
        const auto &admission = admitted.result ();
        const auto &reply = request.result ();
        assert (!admission && !reply);
        assert (admission.exception () == reply.exception ());
        assert (zlink::framework::detail::framework_error (admission.exception ())->kind ()
                == zlink::framework::framework_error_kind_t::unavailable);
    };

    auto owner_request = submit_unready_request (client);
    assert_one_cause (owner_request);
    auto composed_request = compose_unready_request (client);
    assert_one_cause (composed_request);
}

} // namespace

namespace
{

class observation_1295_drain_probe_t final
    : public zlink::framework::hosted_service_t,
      public zlink::framework::runtime::hosted_service_lifecycle_t
{
  public:
    explicit observation_1295_drain_probe_t (std::shared_ptr<std::atomic_bool> called) :
        _called (std::move (called))
    {
    }

    zlink::framework::task_t<void> start (zlink::framework::service_provider_t &services) override
    {
        _runtime = &services.get_required<zlink::framework::client_server_runtime_t> ();
        co_return;
    }
    void stop () noexcept override {}
    bool drain_sessions_until (std::chrono::steady_clock::time_point) noexcept override
    {
        _called->store (true, std::memory_order_release);
        const auto status = _runtime->snapshot ("1295-zero-weight");
        assert (status.state == zlink::framework::topology_state_t::stopping);
        assert (!status.is_ready);
        assert (status.targets.size () == 1);
        assert (status.targets.front ().state == zlink::framework::peer_state_t::draining);
        assert (status.targets.front ().unavailable_reason
                == zlink::framework::topology_reason_t::draining);
        return true;
    }

  private:
    std::shared_ptr<std::atomic_bool> _called;
    zlink::framework::client_server_runtime_t *_runtime = nullptr;
};

template <typename TAction>
void with_observation_runtime (TAction action,
                               std::unique_ptr<zlink::framework::hosted_service_t> probe = {})
{
    using namespace zlink::framework;
    auto app = app_t::create ();
    app.add_zlink_framework ([] (zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.handlers ().group ("1295-observation").add_send<network_probe_handler_t> ();
        options.add_client_server_channel ("1295-zero-weight")
          .server ()
          .listen ()
          .set_weight (0)
          .add_handler_group ("1295-observation");
        options.add_client_server_channel ("1295-disconnected")
          .client ()
          .connect ("tcp://127.0.0.1:1");
    });
    if (probe)
        app.add_hosted_service (std::move (probe));
    auto provider = app.advanced ().services ().build_provider ();
    auto &host = provider.get_required<framework_runtime_t> ();
    auto &runtime = provider.get_required<client_server_runtime_t> ();
    const auto before = runtime.snapshot ("1295-zero-weight");
    std::mutex mutex;
    std::condition_variable changed;
    bool serving = false;
    auto host_observation = host.observe (8, [&] (const auto &item) {
        std::lock_guard lock (mutex);
        serving = item.status.state == framework_runtime_state_t::serving;
        changed.notify_all ();
    });
    char program[] = "1295-observation";
    char *arguments[] = {program, nullptr};
    std::thread worker ([&] { assert (app.run (1, arguments) == 0); });
    {
        std::unique_lock lock (mutex);
        assert (changed.wait_for (lock, 5s, [&] { return serving; }));
    }
    action (runtime, app, before);
    host_observation->close ();
    app.request_stop ();
    worker.join ();
}

void verify_zero_weight_target_stays_ready ()
{
    with_observation_runtime ([] (auto &runtime, auto &, const auto &) {
        const auto status = runtime.snapshot ("1295-zero-weight");
        assert (status.targets.size () == 1);
        assert (status.targets.front ().weight == 0);
        assert (status.targets.front ().state == zlink::framework::peer_state_t::ready);
        assert (!status.targets.front ().unavailable_reason);
        assert (status.ready_target_count == 1);
        assert (!status.is_ready);
        assert (status.state == zlink::framework::topology_state_t::degraded);
    });
}

void verify_first_observation_contains_current_status ()
{
    with_observation_runtime ([] (auto &runtime, auto &, const auto &) {
        std::mutex mutex;
        std::condition_variable changed;
        std::optional<zlink::framework::client_server_channel_snapshot_t> first;
        auto observation =
          runtime.observe ("1295-zero-weight", 8,
                           [&] (const zlink::framework::observed_status_t<
                                zlink::framework::client_server_channel_snapshot_t> &item) {
                               std::lock_guard lock (mutex);
                               if (!first)
                                   first = item.status;
                               changed.notify_all ();
                           });
        {
            std::unique_lock lock (mutex);
            assert (changed.wait_for (lock, 5s, [&] { return first.has_value (); }));
            assert (first->targets.size () == 1);
            assert (first->targets.front ().weight == 0);
            assert (first->targets.front ().state == zlink::framework::peer_state_t::ready);
            assert (!first->targets.front ().unavailable_reason);
            assert (first->ready_target_count == 1);
            assert (!first->is_ready);
        }
        observation->close ();
    });
}

void verify_reconnecting_target_status ()
{
    with_observation_runtime ([] (auto &runtime, auto &, const auto &) {
        const auto status = runtime.snapshot ("1295-disconnected");
        assert (status.targets.size () == 1);
        assert (status.targets.front ().state == zlink::framework::peer_state_t::connecting);
        assert (status.targets.front ().unavailable_reason
                == zlink::framework::topology_reason_t::no_ready_target);
        assert (status.ready_target_count == 0);
    });
}

void verify_draining_host_target_status ()
{
    auto called = std::make_shared<std::atomic_bool> (false);
    with_observation_runtime ([] (auto &, auto &, const auto &) {},
                              std::make_unique<observation_1295_drain_probe_t> (called));
    assert (called->load (std::memory_order_acquire));
}

void verify_status_sequence_tracks_current_readiness ()
{
    with_observation_runtime ([] (auto &runtime, auto &, const auto &before) {
        const auto current = runtime.snapshot ("1295-zero-weight");
        assert (before.targets.empty ());
        assert (current.targets.size () == 1);
        assert (current.sequence > before.sequence);
        const auto unchanged = runtime.snapshot ("1295-zero-weight");
        assert (unchanged.sequence == current.sequence);
        assert (unchanged.ready_target_count == current.ready_target_count);
        assert (unchanged.targets.front ().state == current.targets.front ().state);
    });
}

void verify_terminal_observation_matches_current_status ()
{
    with_observation_runtime ([] (auto &runtime, auto &app, const auto &) {
        std::mutex mutex;
        std::condition_variable changed;
        std::optional<zlink::framework::client_server_channel_snapshot_t> terminal;
        auto observation = runtime.observe ("1295-zero-weight", 8, [&] (const auto &item) {
            std::lock_guard lock (mutex);
            if (item.status.state == zlink::framework::topology_state_t::stopped)
                terminal = item.status;
            changed.notify_all ();
        });
        app.request_stop ();
        zlink::framework::client_server_channel_snapshot_t terminal_status;
        {
            std::unique_lock lock (mutex);
            assert (changed.wait_for (lock, 5s, [&] { return terminal.has_value (); }));
            assert (!terminal->is_ready);
            assert (terminal->ready_target_count == 0);
            assert (terminal->targets.empty ());
            terminal_status = *terminal;
        }
        observation->close ();
        const auto current = runtime.snapshot ("1295-zero-weight");
        assert (current.state == zlink::framework::topology_state_t::stopped);
        assert (current.sequence == terminal_status.sequence);
        assert (current.ready_target_count == terminal_status.ready_target_count);
        assert (current.targets.empty ());
    });
}

void verify_unregistered_and_other_topology_channels_are_rejected ()
{
    using namespace zlink::framework;
    auto app = app_t::create ();
    app.add_zlink_framework ([] (zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.add_client_server_channel ("1295-known").client ().connect ("tcp://127.0.0.1:1");
        options.add_fanout_channel ("1295-fanout").enable_publisher ();
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<client_server_runtime_t> ();
    for (const auto *channel : {"1295-unregistered", "1295-fanout"}) {
        bool snapshot_rejected = false;
        try {
            (void) runtime.snapshot (channel);
        }
        catch (const framework_exception_t &error) {
            snapshot_rejected = error.kind () == framework_error_kind_t::not_configured;
        }
        assert (snapshot_rejected);
        bool observation_rejected = false;
        try {
            (void) runtime.observe (channel, 8, [] (const auto &) {});
        }
        catch (const framework_exception_t &error) {
            observation_rejected = error.kind () == framework_error_kind_t::not_configured;
        }
        assert (observation_rejected);
    }
}

void verify_unready_peer_projection_reason ()
{
    using namespace zlink::framework;
    const auto target = detail::project_topology_peer (zlink::routing_id_t::from ("1295-target"),
                                                       framework_runtime_state_t::stopped, false,
                                                       false, topology_reason_t::no_ready_target);
    assert (target.state == peer_state_t::not_connected);
    assert (target.unavailable_reason == topology_reason_t::no_ready_target);
    const auto publisher = detail::project_topology_peer (
      zlink::routing_id_t::from ("1295-publisher"), runtime::mesh::service_node_state_t::stopped,
      false, false, topology_reason_t::no_ready_peer);
    assert (publisher.state == peer_state_t::not_connected);
    assert (publisher.unavailable_reason == topology_reason_t::no_ready_peer);
}

class observation_1295_publish_handler_t
{
  public:
    using event_type = network_probe_message_t;
    void handle (const event_type &) {}
};

void verify_fanout_first_observation_is_complete ()
{
    using namespace zlink::framework;
    auto app = app_t::create ();
    app.add_zlink_framework ([] (zlink_framework_options_t &options) {
        options.add_location_store (std::make_shared<runtime::in_memory_location_store_t> ());
        options.handlers ()
          .group ("1295-observation-publish")
          .add_publish<observation_1295_publish_handler_t> ();
        options.add_fanout_channel ("1295-automatic-fanout")
          .enable_subscriber ()
          .use_handler_group ("1295-observation-publish");
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<fanout_runtime_t> ();
    std::promise<fanout_channel_snapshot_t> first;
    std::once_flag first_only;
    auto observation = runtime.observe (
      "1295-automatic-fanout", 8, [&] (const observed_status_t<fanout_channel_snapshot_t> &item) {
          std::call_once (first_only, [&] { first.set_value (item.status); });
      });
    auto future = first.get_future ();
    assert (future.wait_for (5s) == std::future_status::ready);
    const auto status = future.get ();
    assert (status.channel_name == "1295-automatic-fanout");
    assert (status.state == topology_state_t::starting);
    assert (!status.is_ready);
    assert (status.ready_publisher_count == 0);
    assert (status.publishers.empty ());
    assert (status.sequence == runtime.snapshot ("1295-automatic-fanout").sequence);
    observation->close ();
}

} // namespace

int main (int argc, char **argv)
{
    zlink::framework::completion_owner_t completion_owner;
    if (argc == 2 && std::string (argv[1]) == "--manual-server-snapshot") {
        verify_manual_client_server_listener_snapshot ();
        return 0;
    }
    if (argc == 2 && std::string (argv[1]) == "--manual-server-snapshot-stop") {
        verify_manual_client_server_snapshot_during_stop ();
        return 0;
    }
    if (argc == 2 && std::string (argv[1]) == "--owner-gate-and-budget") {
        verify_client_server_owner_gate_and_budget ();
        return 0;
    }
    if (argc == 2 && std::string (argv[1]) == "--manual-client-without-store") {
        verify_manual_client_without_location_store_is_admitted_and_answered ();
        return 0;
    }
    if (argc == 2 && std::string (argv[1]) == "--same-owner-gated-control") {
        if (!verify_gated_owner_control ())
            return 1;
        assert (zlink::framework::test::same_owner_claim_controls ());
        return 0;
    }
    if (argc == 2 && std::string (argv[1]) == "--same-owner-regression") {
        const bool independent = verify_same_owner_blocking_public_api_repro ();
        const bool controls = zlink::framework::test::same_owner_claim_controls ();
        assert (independent && controls);
        return 0;
    }
    if (argc == 3 && std::string (argv[1]) == "--terminal-overlap") {
        verify_client_server_terminal_overlap_matrix (std::stoi (argv[2]));
        return 0;
    }
    {
        const bool independent = verify_same_owner_blocking_public_api_repro ();
        if (!verify_gated_owner_control ())
            return 1;
        const bool controls = zlink::framework::test::same_owner_claim_controls ();
        assert (independent && controls);
    }
    verify_zero_weight_target_stays_ready ();
    verify_first_observation_contains_current_status ();
    verify_reconnecting_target_status ();
    verify_draining_host_target_status ();
    verify_status_sequence_tracks_current_readiness ();
    verify_terminal_observation_matches_current_status ();
    verify_unregistered_and_other_topology_channels_are_rejected ();
    verify_unready_peer_projection_reason ();
    verify_fanout_first_observation_is_complete ();
    verify_invalid_metadata_is_a_protocol_error ();
    verify_client_server_closed_reply_finishes_without_server_lane ();
    verify_sealed_client_server_rejects_request ();
    verify_client_server_metadata_snapshot ();
    verify_client_server_send_does_not_wait_on_infrastructure_worker ();
    verify_client_server_owner_gate_and_budget ();
    verify_client_server_terminal_overlap_matrix ();
    verify_client_server_stop_waits_for_record_terminal ();
    verify_empty_server_receive_turn_has_no_progress ();
    verify_server_receive_turn_reads_queued_records ();
    verify_seal_between_receive_and_admission_counts_no_accepted_job ();
    verify_shared_transport_poller_has_one_waiter ();
    verify_client_server_readiness_counts_local_ready_servers ();
    verify_network_defaults_are_deferred_until_apply ();
    verify_client_server_terminal_errors_preserve_public_boundaries ();
    verify_unready_request_fails_admission_and_reply_with_one_cause ();
    verify_client_server_runtime_projection_and_observation ();
    verify_manual_client_without_location_store_is_admitted_and_answered ();
    verify_public_listener_status_reports_bound_endpoint ();
    verify_listener_status_during_stop_reads_record_or_not_configured ();
    return 0;
}
