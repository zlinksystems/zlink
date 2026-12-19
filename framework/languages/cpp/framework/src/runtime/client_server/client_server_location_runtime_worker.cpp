/* SPDX-License-Identifier: Elastic-2.0 */

#include "client_server_location_runtime_worker.hpp"
#include "runtime/backend/received_activity.hpp"
#include "runtime/client_server/client_server_location_runtime.hpp"

#include "runtime/execution/task_result.hpp"
#include "runtime/diagnostics/topology_projection.hpp"
#include "runtime/execution/infrastructure_wait_guard.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/client_server/client_server_failure_mapper.hpp"
#include "runtime/diagnostics/diagnostic_stderr.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/dispatch_diagnostics_names.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/client_server/weighted_selector.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/monitoring/framework_runtime.hpp>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <variant>

namespace zlink::framework::runtime::client_server
{

namespace
{
std::atomic<std::uintptr_t> next_client_server_poller_slot{1};

std::string connection_key (const client_server_server_descriptor_t &descriptor)
{
    return descriptor.server_rid.to_hex () + "|" + std::to_string (descriptor.lifecycle_generation);
}


std::string manual_connection_key (std::string_view endpoint)
{
    return "manual|" + std::string (endpoint);
}

void trace_client_server_runtime_failure (const dispatch_options_t &options,
                                          std::string_view stage,
                                          std::string_view error) noexcept
{
    static const bool enabled = [] {
        const auto *trace = std::getenv ("ZLINK_CPP_CLIENT_SERVER_TRACE");
        return trace != nullptr && std::string_view (trace) != "0"
               && !std::string_view (trace).empty ();
    }();
    if (!enabled)
        return;
    detail::format_diagnostic_stderr (
      [&] (std::ostream &line) {
          line << "zlink-cpp-client-server-trace stage=" << stage << " error=" << error;
      },
      detail::dispatch_options_access_t::telemetry_registration (options));
}

client_server_server_descriptor_t manual_descriptor (std::string_view channel_name,
                                                     std::string_view endpoint)
{
    return client_server_server_descriptor_t{
      .channel_name = std::string (channel_name),
      .endpoint = std::string (endpoint),
      .weight = 100,
      .state = framework_runtime_state_t::serving,
      .security_identity = std::string (location_runtime_worker::default_security_identity)};
}


framework_runtime_state_t current_state (const location_runtime_t &locations)
{
    return locations.draining () ? framework_runtime_state_t::draining
                                 : framework_runtime_state_t::serving;
}

task_t<bool> pump_client_transport (std::shared_ptr<raw_client_server_client_t> client,
                                    mesh::service_liveness_registry_t::clock_t::time_point now)
{
    bool progressed = (co_await client->drain_monitor_events (now)) != 0;
    receive_batch_budget_t budget;
    while (budget.can_receive ()) {
        const auto result = co_await client->pump_one (now);
        if (result == client_server_pump_result_t::no_data
            || result == client_server_pump_result_t::backpressured)
            break;
        progressed = true;
        budget.account (co_await client->last_pump_bytes_task ());
        if (budget.exhausted ())
            break;
    }
    const auto tick = co_await client->tick_liveness (now);
    co_return progressed || !tick.probes.empty () || !tick.timed_out_nodes.empty ();
}

} // namespace

namespace location_runtime_worker
{

std::uintptr_t next_transport_poller_slot () noexcept
{
    auto slot = next_client_server_poller_slot.fetch_add (1, std::memory_order_relaxed);
    if (slot == 0) {
        slot = next_client_server_poller_slot.fetch_add (1, std::memory_order_relaxed);
    }
    return slot;
}

std::string stable_key (const client_server_server_descriptor_t &descriptor)
{
    return descriptor.server_rid.to_hex ();
}

// A runtime without a Location Store has no lease or polling options; the
// defaults pace manual-endpoint reconciliation and bound the stop wait.
const location_options_t &location_options_of (const location_runtime_t *locations)
{
    static const location_options_t defaults;
    return locations ? locations->options () : defaults;
}

} // namespace location_runtime_worker

using location_runtime_worker::default_security_identity;
using location_runtime_worker::location_options_of;
using location_runtime_worker::next_transport_poller_slot;
using location_runtime_worker::stable_key;

task_t<bool>
pump_server_transport (std::shared_ptr<raw_client_server_server_t> server,
                       mesh::service_liveness_registry_t::clock_t::time_point now,
                       std::shared_ptr<application_job_queue_t> application_jobs,
                       std::shared_ptr<application_job_queue_t::permit_t> application_permit,
                       receive_batch_budget_t budget,
                       const dispatch_options_t *dispatch_options)
{
    bool progressed = (co_await server->drain_monitor_events_task (now)) != 0;
    std::vector<received_application_record_t> application_records;
    while (application_permit && budget.can_receive ()) {
        const auto result = co_await server->pump_one (now, std::move (application_permit), &budget,
                                                       &application_records, dispatch_options);
        if (result == client_server_pump_result_t::no_data
            || result == client_server_pump_result_t::backpressured)
            break;
        progressed = true;
        if (budget.exhausted ())
            break;
        if (auto next = application_jobs->try_reserve_supply ())
            application_permit =
              std::make_shared<application_job_queue_t::permit_t> (std::move (*next));
    }
    (void) co_await server->enqueue_application_records (application_records, dispatch_options);
    const auto tick = co_await server->tick_liveness (now);
    co_return progressed || !tick.probes.empty () || !tick.timed_out_nodes.empty ();
}

struct client_server_location_runtime_t::transport_role_t final : offload_executor_t::role_t
{
    explicit transport_role_t (client_server_location_runtime_t &runtime) : runtime (runtime) {}
    ~transport_role_t () override { stopped.set_value (); }

    bool run () override
    {
        infrastructure_wait_guard::infrastructure_scope_t guard (&runtime);
        return runtime.receive (*this);
    }

    offload_executor_t::turns_t *completions () override { return &turns; }

    void dispatch_remaining () override
    {
        if (!turns.empty ())
            handler_coroutine_executor ().post_native_continuations (turns);
    }

    client_server_location_runtime_t &runtime;
    std::promise<void> stopped;
    offload_executor_t::turns_t turns;
    std::chrono::steady_clock::time_point next_reconcile = std::chrono::steady_clock::now ();
    std::shared_ptr<task_t<worker_lane_snapshot_t>> pending_worker_snapshot;
    std::shared_ptr<task_t<bool>> pending_maintenance;
    std::shared_ptr<task_t<void>> pending_reconcile;
    std::vector<std::shared_ptr<worker_request_t>> serving;
    std::optional<std::chrono::steady_clock::time_point> next_worker_deadline;
};

void client_server_location_runtime_t::start_transport ()
{
    auto role = std::make_shared<transport_role_t> (*this);
    _transport_stopped = role->stopped.get_future ();
    _transport_workers = runtime::transport_workers ();
    _transport_workers->start_transport (std::move (role));
}

bool client_server_location_runtime_t::receive (transport_role_t &role)
{
    auto &next_reconcile = role.next_reconcile;
    auto &pending_worker_snapshot = role.pending_worker_snapshot;
    auto &pending_maintenance = role.pending_maintenance;
    auto &pending_reconcile = role.pending_reconcile;
    auto &serving = role.serving;
    auto &next_worker_deadline = role.next_worker_deadline;
    for (;;) {
        // Reconcile can await registration while the worker remains the poller owner.
        run_transport_turns (role);
        if (pending_maintenance && pending_maintenance->await_ready ()) {
            auto completed = std::move (pending_maintenance);
            const auto &result = detail::task_result_access_t::read (*completed);
            const bool published = result && result.value ();
            const bool reconcile_after_publish = serving.empty ();
            if (!result)
                _channel_runtime.runtime_failures ()->report (result.exception ());
            if (!reconcile_after_publish) {
                // Completion may resume the coordinator and enqueue its next
                // request, so it must run outside the request-queue mutex.
                const offload_executor_t::receive_pause_t pause (*_transport_workers, role);
                for (const auto &request : serving)
                    request->completion.complete (result_t<bool>::success (published));
                serving.clear ();
                _server_progress_changed.notify_all ();
            }
            if (reconcile_after_publish && result && !_stopping.load (std::memory_order_acquire)) {
                // The application's Location Store may hold this thread.
                const offload_executor_t::receive_pause_t pause (*_transport_workers, role);
                pending_reconcile = std::make_shared<task_t<void>> (
                  reconcile_task ([this] (std::function<void ()> work) {
                      return request_transport_turn (std::move (work));
                  }));
                detail::observe_task_terminal (
                  *pending_reconcile,
                  [wake = _wake_timer] (const result_t<void> &) { wake->signal (); });
            } else if (reconcile_after_publish) {
                next_reconcile = std::chrono::steady_clock::now ()
                                 + location_options_of (_locations).polling_interval;
            }
        }
        if (pending_reconcile && pending_reconcile->await_ready ()) {
            auto completed = std::move (pending_reconcile);
            if (!detail::task_result_access_t::read (*completed))
                _channel_runtime.runtime_failures ()->report (
                  detail::task_result_access_t::read (*completed).exception ());
            next_reconcile =
              std::chrono::steady_clock::now () + location_options_of (_locations).polling_interval;
        }
        if (pending_worker_snapshot && pending_worker_snapshot->await_ready ()) {
            auto completed = std::move (pending_worker_snapshot);
            const auto &result = detail::task_result_access_t::read (*completed);
            if (result) {
                next_worker_deadline = result.value ().next_deadline ();
            } else {
                trace_client_server_runtime_failure (_channel_runtime.dispatch_options_ref (),
                                                     "runtime-loop-error",
                                                     result.error ()->what ());
            }
        }
        const auto now = std::chrono::steady_clock::now ();
        if (!_stopping.load (std::memory_order_acquire) && !pending_maintenance
            && !pending_reconcile && !pending_worker_snapshot) {
            {
                std::lock_guard lock (_server_progress_mutex);
                serving.swap (_worker_requests);
            }
            if (!serving.empty () || now >= next_reconcile) {
                _client_pump_snapshot.clear ();
                const auto intent =
                  std::any_of (serving.begin (), serving.end (),
                               [] (const auto &request) {
                                   return request->intent == location_write_intent_t::new_claim;
                               })
                    ? location_write_intent_t::new_claim
                    : location_write_intent_t::renew;
                // The application's Location Store may hold this thread.
                const offload_executor_t::receive_pause_t pause (*_transport_workers, role);
                pending_maintenance =
                  std::make_shared<task_t<bool>> (publish_servers_task (intent));
                detail::observe_task_terminal (
                  *pending_maintenance,
                  [wake = _wake_timer] (const result_t<bool> &) { wake->signal (); });
            }
        }
        try {
            if (!_stopping.load (std::memory_order_acquire) && !pending_maintenance
                && !pending_reconcile && !pending_worker_snapshot) {
                pending_worker_snapshot =
                  std::make_shared<task_t<worker_lane_snapshot_t>> (run_worker_turn ());
                detail::observe_task_terminal (
                  *pending_worker_snapshot,
                  [stop = stop_token (), wake = _wake_timer,
                   deadline =
                     std::min (next_reconcile, next_worker_deadline.value_or (
                                                 std::chrono::steady_clock::time_point::max ()))] (
                    const result_t<worker_lane_snapshot_t> &result) {
                      // The worker turn is not a new input. Only an earlier deadline,
                      // a due reconcile, failure or shutdown requires another poll turn.
                      if (!result || stop.stop_requested ()
                          || std::chrono::steady_clock::now () >= deadline
                          || result.value ().next_deadline ().value_or (
                               std::chrono::steady_clock::time_point::max ())
                               < deadline)
                          wake->signal ();
                  });
            }
        }
        catch (const std::exception &error) {
            trace_client_server_runtime_failure (_channel_runtime.dispatch_options_ref (),
                                                 "runtime-loop-error", error.what ());
        }
        catch (...) {
            trace_client_server_runtime_failure (_channel_runtime.dispatch_options_ref (),
                                                 "runtime-loop-error", "unknown exception");
        }
        // Stop releases the poller once this role and its maintenance tasks finish.
        const bool pending = pending_maintenance || pending_reconcile || pending_worker_snapshot;
        if (_stopping.load (std::memory_order_acquire) && !pending)
            return false;

        const auto after_pump = std::chrono::steady_clock::now ();
        // In-flight work owns expired deadlines and signals when it completes.
        // Future deadlines still bound the wait even if the turn has no new input.
        auto wake_at = pending && next_reconcile <= after_pump
                         ? std::chrono::steady_clock::time_point::max ()
                         : next_reconcile;
        if (next_worker_deadline && (!pending || *next_worker_deadline > after_pump))
            wake_at = std::min (wake_at, *next_worker_deadline);
        if (wake_at <= after_pump || !_transport_poller)
            continue;
        try {
            transport_completion_scope_t collect (role.turns);
            detail::backend::received_activity_t activity;
            zlink::poll_event_t readiness;
            auto count =
              _transport_poller->wait (&readiness, 1, std::chrono::milliseconds::zero ());
            if (count == 0) {
                const offload_executor_t::receive_pause_t pause (*_transport_workers, role);
                count = _transport_poller->wait (
                  &readiness, 1,
                  std::chrono::ceil<std::chrono::milliseconds> (wake_at - after_pump));
            }
            if (count == 1 && _wake_timer->is_event (readiness)) {
                _wake_timer->consume ();
                // Input received during a turn still needs a subsequent turn.
                // Register on the existing task so its terminal cannot absorb that input.
                if (pending_worker_snapshot && !pending_worker_snapshot->await_ready ())
                    detail::observe_task_terminal (
                      *pending_worker_snapshot,
                      [wake = _wake_timer] (const result_t<worker_lane_snapshot_t> &) {
                          wake->signal ();
                      });
            }
        }
        catch (...) {
            // A failed wait ends only this wait; the next iteration still owns pending work.
        }
        return true;
    }
}

task_t<bool> client_server_location_runtime_t::publish_servers_task (location_write_intent_t intent)
{
    if (!_locations)
        co_return true;
    const auto owner = co_await _locations->current_owner_token_task ();
    if (!owner) {
        co_return std::none_of (_servers.begin (), _servers.end (), [] (const auto &entry) {
            return entry.second->published_descriptor.has_value ();
        });
    }
    bool published = true;
    for (auto &[channel_name, server] : _servers) {
        if (_stopping.load (std::memory_order_acquire))
            co_return false;
        const auto weight_override = _channel_runtime.server_peer_weight_override (channel_name);
        const auto weight = weight_override.value_or (server->capability.service_weight);
        const auto state = current_state (*_locations);
        const bool new_owner =
          !server->published_descriptor || server->published_descriptor->owner_id != owner->owner_id
          || server->published_descriptor->lease_generation != owner->lease_generation;
        if (!new_owner && server->published_descriptor->weight == weight
            && server->published_descriptor->state == state)
            continue;
        if (new_owner && intent == location_write_intent_t::renew) {
            published = false;
            continue;
        }

        const auto raw = server->owner.lock ();
        if (!raw) {
            published = false;
            continue;
        }
        auto admission = co_await raw->revise_descriptor_task (client_server_service_state (state),
                                                               static_cast<std::uint32_t> (weight));
        auto descriptor = to_descriptor (admission, *owner);
        const auto written = co_await _locations->descriptor_write_confirmed (
          [store = _store, descriptor, new_owner] {
              return store->update_client_server (descriptor, new_owner
                                                                ? location_write_intent_t::new_claim
                                                                : location_write_intent_t::renew);
          },
          std::chrono::steady_clock::now, stop_token ());
        if (_stopping.load (std::memory_order_acquire))
            co_return false;
        if (written)
            server->published_descriptor = std::move (descriptor);
        else
            published = false;
    }
    co_return published;
}

void client_server_location_runtime_t::reconcile ()
{
    reconcile_task ().result ().value ();
}

task_t<void> client_server_location_runtime_t::reconcile_task (
  raw_client_server_client_t::transport_turn_t transport_turn)
{
    for (auto &[_, channel] : _clients)
        co_await reconcile_channel_task (*channel, transport_turn);
}

task_t<void> client_server_location_runtime_t::reconcile_channel_task (
  client_channel_t &channel, const raw_client_server_client_t::transport_turn_t &transport_turn)
{
    std::map<std::string, client_server_server_descriptor_t> desired;
    location_page_request_t page;
    do {
        if (!_store)
            break;
        const auto listed = co_await _store->list_client_servers (channel.snapshot.name, page);
        for (const auto &descriptor : listed.items) {
            if ((descriptor.state == framework_runtime_state_t::stopped)
                || descriptor.state == framework_runtime_state_t::error)
                continue;
            if (!(co_await owner_is_live_task (descriptor)))
                continue;
            desired.insert_or_assign (connection_key (descriptor), descriptor);
        }
        page.continuation_token = listed.continuation_token;
    } while (page.continuation_token);

    for (const auto &endpoint : channel.snapshot.client.connect_endpoints) {
        const auto discovered =
          std::find_if (desired.begin (), desired.end (),
                        [&] (const auto &entry) { return entry.second.endpoint == endpoint; });
        if (discovered == desired.end ()) {
            desired.emplace (manual_connection_key (endpoint),
                             manual_descriptor (channel.snapshot.name, endpoint));
        }
    }
    std::vector<std::shared_ptr<raw_client_server_client_t>> close;
    for (const auto &[key, descriptor] : desired) {
        bool exists = false;
        {
            co_await _lane.run_task ([&] {
                const auto found = channel.connections.find (key);
                if (found != channel.connections.end ()) {
                    if (found->second.descriptor.endpoint != descriptor.endpoint
                        || found->second.descriptor.server_rid != descriptor.server_rid
                        || found->second.descriptor.lifecycle_generation
                             != descriptor.lifecycle_generation
                        || found->second.descriptor.weight != descriptor.weight
                        || found->second.descriptor.state != descriptor.state) {
                        found->second.descriptor = descriptor;
                        channel.publish_selection ();
                    }
                    exists = true;
                } else if (!key.starts_with ("manual|")) {
                    const auto manual =
                      channel.connections.find (manual_connection_key (descriptor.endpoint));
                    if (manual != channel.connections.end ()) {
                        auto connection = std::move (manual->second);
                        channel.connections.erase (manual);
                        connection.descriptor = descriptor;
                        channel.connections.emplace (key, std::move (connection));
                        channel.publish_selection ();
                        exists = true;
                    }
                }
                return true;
            });
        }
        if (exists)
            continue;
        protocol::client_server_client_admission_t admission;
        admission.channel_name = channel.snapshot.name;
        admission.security_identity = std::string (default_security_identity);
        admission.effective_max_message_bytes =
          effective_max_message_bytes (channel.snapshot.client);
        auto expected =
          key.starts_with ("manual|")
            ? protocol::client_server_server_admission_t{.channel_name = channel.snapshot.name,
                                                         .security_identity =
                                                           std::string (default_security_identity),
                                                         .effective_max_message_bytes =
                                                           admission.effective_max_message_bytes,
                                                         .advertised_endpoint = descriptor.endpoint}
            : to_admission (descriptor, admission.effective_max_message_bytes);
        raw_client_server_client_options_t options{channel.routing_id, admission,
                                                   std::move (expected)};
        options.transport_poller = _transport_poller.get ();
        options.transport_poller_slot = next_transport_poller_slot ();
        options.transport_monitor_slot = next_transport_poller_slot ();
        options.runtime_failures = _channel_runtime.runtime_failures ();
        options.outbound_pending = _channel_runtime.outbound_pending_counter ();
        options.control_reply_parked = [wake = _wake_timer] { wake->signal (); };
        auto raw = std::make_shared<raw_client_server_client_t> (std::move (options),
                                                                 _channel_runtime.core_context ());
        co_await raw->start_task (transport_turn);
        co_await _lane.run_task ([&] {
            channel.connections.emplace (key, client_connection_t{descriptor, std::move (raw)});
            return true;
        });
    }

    auto stale = co_await _lane.run_task ([&] {
        std::vector<std::pair<std::string, std::shared_ptr<raw_client_server_client_t>>> result;
        for (const auto &[key, connection] : channel.connections) {
            if (desired.contains (key))
                continue;
            const auto stable = stable_key (connection.descriptor);
            const auto replacement =
              std::find_if (channel.connections.begin (), channel.connections.end (),
                            [&] (const auto &candidate) {
                                return desired.contains (candidate.first)
                                       && stable_key (candidate.second.descriptor) == stable;
                            });
            result.emplace_back (
              key, replacement == channel.connections.end () ? nullptr : replacement->second.owner);
        }
        return result;
    });
    std::vector<bool> remove;
    remove.reserve (stale.size ());
    for (const auto &[_, replacement] : stale) {
        bool remove_stale = !replacement;
        if (replacement)
            remove_stale = co_await replacement->ready_task ();
        remove.push_back (remove_stale);
    }
    if (!stale.empty ()) {
        co_await _lane.run_task ([&] {
            for (std::size_t i = 0; i < stale.size (); ++i) {
                if (!remove[i])
                    continue;
                const auto found = channel.connections.find (stale[i].first);
                close.push_back (found->second.owner);
                channel.connections.erase (found);
            }
            if (!close.empty ())
                channel.publish_selection ();
            return true;
        });
    }
    for (auto &owner : close)
        co_await owner->close_task (transport_turn);
}

task_t<void> client_server_location_runtime_t::pump ()
{
    /* The worker uses the same client snapshot for pumping and liveness scheduling. */
    const auto now = mesh::service_liveness_registry_t::clock_t::now ();
    const auto take_completed =
      [] (const std::shared_ptr<pump_task_state_t> &state) -> std::optional<result_t<bool>> {
        if (!state || !state->task || !state->task->await_ready ())
            return std::nullopt;
        return detail::task_result_access_t::read (*state->task);
    };
    const auto observe_pump = [wake =
                                 _wake_timer] (const std::shared_ptr<pump_task_state_t> &state) {
        detail::observe_task_terminal (*state->task, [state, wake] (const result_t<bool> &) {
            // No-data completion only retires this turn. Readiness, supply and
            // deadlines own the next turn; failures and state changes need publication.
            if (state->needs_publication ())
                wake->signal ();
        });
    };

    _server_pump_snapshot.clear ();
    _server_pump_snapshot.reserve (_servers.size ());
    for (auto &[_, server] : _servers)
        _server_pump_snapshot.push_back (server.get ());
    if (!_server_pump_snapshot.empty ()) {
        const auto start = _server_pump_cursor % _server_pump_snapshot.size ();
        for (std::size_t offset = 0; offset < _server_pump_snapshot.size (); ++offset) {
            auto &server = *_server_pump_snapshot[(start + offset) % _server_pump_snapshot.size ()];
            const auto raw = server.owner.lock ();
            if (!raw)
                continue;
            std::shared_ptr<pump_task_state_t> current;
            {
                std::lock_guard dispatch_lock (_server_progress_mutex);
                current = server.pump_task;
            }
            if (const auto completed = take_completed (current)) {
                std::lock_guard dispatch_lock (_server_progress_mutex);
                if (server.pump_task == current)
                    server.pump_task.reset ();
            }
            bool can_start;
            {
                std::lock_guard dispatch_lock (_server_progress_mutex);
                can_start = !server.pump_task;
            }
            if (can_start) {
                _application_supply->ensure_waiter ();
                if (auto reserved = _application_supply->take ()) {
                    auto state = std::make_shared<pump_task_state_t> ();
                    bool installed = false;
                    {
                        std::lock_guard dispatch_lock (_server_progress_mutex);
                        if (!server.pump_task) {
                            server.pump_task = state;
                            installed = true;
                        }
                    }
                    if (installed) {
                        auto task = std::make_shared<task_t<bool>> (pump_server_transport (
                          raw, now, _application_jobs,
                          std::make_shared<application_job_queue_t::permit_t> (
                            std::move (*reserved)),
                          {}, &_channel_runtime.dispatch_options_ref ()));
                        {
                            std::lock_guard dispatch_lock (_server_progress_mutex);
                            state->task = task;
                            _server_progress_changed.notify_all ();
                        }
                        observe_pump (state);
                    }
                }
            }
        }
        _server_pump_cursor = (start + 1) % _server_pump_snapshot.size ();
    }
    if (!_client_pump_snapshot.empty ()) {
        const auto start = _client_pump_cursor % _client_pump_snapshot.size ();
        for (std::size_t offset = 0; offset < _client_pump_snapshot.size (); ++offset) {
            auto &connection =
              *_client_pump_snapshot[(start + offset) % _client_pump_snapshot.size ()];
            if (const auto completed = take_completed (connection.pump_task)) {
                connection.pump_task.reset ();
            }
            if (!connection.pump_task) {
                auto state = std::make_shared<pump_task_state_t> ();
                state->task =
                  std::make_shared<task_t<bool>> (pump_client_transport (connection.owner, now));
                connection.pump_task = state;
                observe_pump (state);
            } else {
                // This turn's input (a parked control reply) may arrive after the busy pump
                // read its queue. Like an in-flight worker turn, the busy pump then owns the
                // next turn when it completes, so the input is not absorbed.
                detail::observe_task_terminal (
                  *connection.pump_task->task,
                  [wake = _wake_timer] (const result_t<bool> &) { wake->signal (); });
            }
        }
        _client_pump_cursor = (start + 1) % _client_pump_snapshot.size ();
    }
    return complete_ready_waiters ();
}

task_t<client_server_location_runtime_t::worker_lane_snapshot_t>
client_server_location_runtime_t::run_worker_turn ()
{
    auto snapshot = co_await _lane.run_task ([this] {
        worker_lane_snapshot_t result;
        for (auto &[_, channel] : _clients) {
            for (auto &[__, connection] : channel->connections) {
                result.connections.push_back (&connection);
                result.owners.push_back (connection.owner);
            }
        }
        for (auto &[_, server] : _servers)
            if (auto owner = server->owner.lock ())
                result.servers.push_back (std::move (owner));
        for (const auto &waiter : _ready_waiters) {
            if (waiter->deadline
                && (!result.ready_deadline || *waiter->deadline < *result.ready_deadline))
                result.ready_deadline = waiter->deadline;
        }
        return result;
    });
    std::vector<raw_client_server_client_t::pump_status_t> admitted_states;
    admitted_states.reserve (snapshot.owners.size ());
    const auto include_activity = [&snapshot] (auto activity) {
        if (activity && (!snapshot.next_activity || *activity < *snapshot.next_activity))
            snapshot.next_activity = *activity;
    };
    for (const auto &owner : snapshot.owners) {
        const auto status = co_await owner->pump_status_task ();
        admitted_states.push_back (status);
        include_activity (status.next_activity);
    }
    for (const auto &server : snapshot.servers)
        include_activity (co_await server->next_liveness_activity_task ());
    co_await _lane.run_task ([this, &snapshot, states = std::move (admitted_states)] {
        std::map<raw_client_server_client_t *, const raw_client_server_client_t::pump_status_t *>
          current;
        for (std::size_t i = 0; i < snapshot.owners.size (); ++i)
            current.emplace (snapshot.owners[i].get (), &states[i]);
        for (auto &[_, channel] : _clients) {
            bool changed = false;
            for (auto &[__, connection] : channel->connections) {
                const auto status = current.find (connection.owner.get ());
                if (status == current.end ())
                    continue;
                const auto &next = status->second->route;
                if (next != connection.route) {
                    connection.route = next;
                    changed = true;
                }
            }
            if (changed)
                channel->publish_selection ();
        }
        return true;
    });
    _client_pump_snapshot = std::move (snapshot.connections);
    snapshot.owners.clear ();
    snapshot.servers.clear ();
    co_await pump ();
    co_await publish_snapshot_changes ();
    co_return snapshot;
}


} // namespace zlink::framework::runtime::client_server
