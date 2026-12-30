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
#include "runtime/configuration/service_scope.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/transport/endpoint_notation.hpp"
#include "runtime/transport/listener_identity.hpp"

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

framework_runtime_state_t current_state (const location_runtime_t &locations)
{
    return locations.draining () ? framework_runtime_state_t::draining
                                 : framework_runtime_state_t::serving;
}

task_t<bool> pump_client_transport (std::shared_ptr<raw_client_server_client_t> client,
                                    const dispatch_options_t *dispatch_options)
{
    bool progressed = (co_await client->drain_monitor_events ()) != 0;
    receive_batch_budget_t budget;
    while (budget.can_receive ()) {
        const auto result = co_await client->pump_one (dispatch_options);
        if (result == client_server_pump_result_t::no_data
            || result == client_server_pump_result_t::backpressured)
            break;
        progressed = true;
        budget.account (co_await client->last_pump_bytes_task ());
        if (budget.exhausted ())
            break;
    }
    co_return progressed;
}

bool should_keep_descriptor (const client_server_server_descriptor_t &existing,
                             const client_server_server_descriptor_t &candidate) noexcept
{
    // Spec 03-client-server-channel.ko.md §4.2, §7: within the same server identity
    // and lifecycle generation, only a higher descriptor revision supersedes the older one.
    if (existing.server_rid == candidate.server_rid
        && existing.lifecycle_generation == candidate.lifecycle_generation) {
        return candidate.descriptor_revision < existing.descriptor_revision;
    }
    return false;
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

task_t<bool>
pump_server_transport (std::shared_ptr<raw_client_server_server_t> server,
                       std::shared_ptr<application_job_queue_t> application_jobs,
                       std::shared_ptr<application_job_queue_t::permit_t> application_permit,
                       receive_batch_budget_t budget,
                       const dispatch_options_t *dispatch_options)
{
    bool progressed = (co_await server->drain_monitor_events_task ()) != 0;
    std::vector<received_application_record_t> application_records;
    while (application_permit && budget.can_receive ()) {
        const auto result = co_await server->pump_one (std::move (application_permit), &budget,
                                                       &application_records, dispatch_options);
        if (result == client_server_pump_result_t::no_data
            || result == client_server_pump_result_t::backpressured)
            break;
        progressed = true;
        if (budget.exhausted ())
            break;
        if (auto next = application_jobs->try_reserve_supply (
              application_job_queue_t::source_kind_t::pausable))
            application_permit =
              std::make_shared<application_job_queue_t::permit_t> (std::move (*next));
    }
    (void) co_await server->enqueue_application_records (application_records, dispatch_options);
    co_return progressed;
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
    std::optional<bool> last_lease_usable;
    std::vector<zlink::poll_event_t> poll_events;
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
        // Spec 03-client-server-channel.ko.md:512-523 (S6):
        // Enforce fencing deadline independently of hung Store calls (reconcile/publish).
        // Keep this as the sole set_fenced_task() caller so concurrent tasks cannot overwrite
        // a newer unfence with a stale lease-usability sample.
        try {
            if (_locations && !_servers.empty () && !_stopping.load (std::memory_order_acquire)) {
                const bool usable = _locations->owner_lease_usable ();
                if (!role.last_lease_usable || *role.last_lease_usable != usable) {
                    role.last_lease_usable = usable;
                    for (const auto &[_, server] : _servers) {
                        if (const auto raw = server->owner.lock ()) {
                            auto task = raw->set_fenced_task (!usable);
                            detail::observe_task_terminal (
                              task,
                              [wake = _wake_timer] (const result_t<void> &) { wake->signal (); });
                        }
                    }
                }
            }
        }
        catch (...) {
            _channel_runtime.runtime_failures ()->report_diagnostic (std::current_exception ());
        }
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
        if (!pending_reconcile && _manual_updates->consume_reconcile_needed ())
            next_reconcile = now;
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

        std::optional<std::chrono::steady_clock::time_point> next_reply;
        for (const auto &[_, server] : _servers) {
            const auto raw = server->owner.lock ();
            const auto at = raw ? raw->send_waiting_replies () : std::nullopt;
            if (at)
                next_reply = std::min (*at, next_reply.value_or (*at));
        }
        const auto after_pump = std::chrono::steady_clock::now ();
        // In-flight work owns expired deadlines and signals when it completes.
        // Future deadlines still bound the wait even if the turn has no new input.
        auto wake_at = pending && next_reconcile <= after_pump
                         ? std::chrono::steady_clock::time_point::max ()
                         : next_reconcile;
        if (next_worker_deadline && (!pending || *next_worker_deadline > after_pump))
            wake_at = std::min (wake_at, *next_worker_deadline);
        if (next_reply)
            wake_at = std::min (wake_at, *next_reply);
        // Always bound the poller wait by the active fencing deadline even while a Store
        // publish or reconcile task is pending, so fencing fires on time if the Store hangs.
        if (_locations && !_servers.empty () && !_stopping.load (std::memory_order_acquire)
            && role.last_lease_usable.value_or (true)) {
            const auto fence_at = _locations->execution_valid_until ();
            if (fence_at <= after_pump) {
                if (!_locations->owner_lease_usable ())
                    continue;
                wake_at = std::min (wake_at, after_pump + std::chrono::milliseconds (1));
            } else {
                wake_at = std::min (wake_at, fence_at);
            }
        }
        const bool pending_ready =
          (pending_maintenance && pending_maintenance->await_ready ())
          || (pending_reconcile && pending_reconcile->await_ready ())
          || (pending_worker_snapshot && pending_worker_snapshot->await_ready ());
        if (pending_ready
            && (wake_at == std::chrono::steady_clock::time_point::max ()
                || _stopping.load (std::memory_order_acquire)))
            continue;
        if (wake_at <= after_pump || !_transport_poller)
            continue;
        try {
            transport_completion_scope_t collect (role.turns);
            detail::backend::received_activity_t activity;
            const auto capacity =
              std::max<std::size_t> (1, static_cast<std::size_t> (_transport_poller->size ()));
            if (role.poll_events.size () < capacity)
                role.poll_events.resize (capacity);
            auto count = _transport_poller->wait (role.poll_events.data (), capacity,
                                                  std::chrono::milliseconds::zero ());
            if (count == 0) {
                const auto wait_timeout =
                  wake_at == std::chrono::steady_clock::time_point::max ()
                    ? std::chrono::milliseconds (-1)
                    : std::chrono::ceil<std::chrono::milliseconds> (wake_at - after_pump);
                const offload_executor_t::receive_pause_t pause (*_transport_workers, role);
                count = _transport_poller->wait (role.poll_events.data (), capacity, wait_timeout);
            }
            bool woke_by_timer = false;
            for (std::size_t i = 0; i < count; ++i) {
                if (_wake_timer->is_event (role.poll_events[i])) {
                    _wake_timer->consume ();
                    woke_by_timer = true;
                    break;
                }
            }
            if (woke_by_timer && pending_worker_snapshot
                && !pending_worker_snapshot->await_ready ()) {
                // Input received during a turn still needs a subsequent turn.
                // Register on the existing task so its terminal cannot absorb that input.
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
    const auto owner = _locations->descriptor_publication_owner ();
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
    const auto channels = co_await _lane.run_task ([this] {
        std::vector<std::shared_ptr<client_channel_t>> snapshot;
        snapshot.reserve (_clients.size ());
        for (auto &[_, channel] : _clients)
            snapshot.push_back (channel);
        return snapshot;
    });
    for (const auto &channel : channels) {
        try {
            co_await reconcile_channel_task (*channel, transport_turn);
        }
        catch (const std::exception &error) {
            _channel_runtime.runtime_failures ()->report_diagnostic (std::current_exception ());
            trace_client_server_runtime_failure (_channel_runtime.dispatch_options_ref (),
                                                 "reconcile-channel-error", error.what ());
        }
        catch (...) {
            _channel_runtime.runtime_failures ()->report_diagnostic (std::current_exception ());
            trace_client_server_runtime_failure (_channel_runtime.dispatch_options_ref (),
                                                 "reconcile-channel-error", "unknown exception");
        }
    }
}

std::set<std::string> client_server_location_runtime_t::compute_desired_endpoints_locked (
  const client_channel_t &channel) const
{
    // Spec 03-client-server-channel.ko.md §3.1:
    // Deduplicate normalized manual endpoints, automatic Store descriptors, and the
    // same-process local Server. When multiple manual endpoints match the same-process
    // local Server (e.g. localhost and 127.0.0.1), connect ONLY the first-registered
    // address; if that address is removed later, reconcile switches to the next one.
    std::set<std::string> desired;
    const auto local = _server_owners->published (channel.snapshot.name);
    const auto local_bound = _server_owners->bound_endpoint (channel.snapshot.name);
    bool local_matched_by_manual = false;
    for (const auto &manual_ep : channel.manual_endpoints) {
        if (local_bound && transport::manual_matches_local_server (manual_ep, *local_bound)) {
            if (local_matched_by_manual)
                continue;
            local_matched_by_manual = true;
        }
        desired.insert (manual_ep);
    }
    std::optional<zlink::routing_id_t> local_rid;
    if (local && !local->server_routing_id.empty ())
        local_rid = zlink::routing_id_t::from (local->server_routing_id);
    for (const auto &[ep, desc] : channel.descriptors_by_endpoint) {
        if (local_matched_by_manual
            && ((local_rid && desc.server_rid == *local_rid)
                || (local_bound && transport::manual_matches_local_server (ep, *local_bound))))
            continue;
        desired.insert (ep);
    }
    if (local && !local_matched_by_manual) {
        if (local->state != mesh::service_node_state_t::stopped
            && local->state != mesh::service_node_state_t::error) {
            const auto ep = transport::normalize_endpoint (local->advertised_endpoint);
            if (!ep.empty ())
                desired.insert (ep);
        }
    }
    return desired;
}

std::set<std::string>
client_server_location_runtime_t::apply_pending_manual_updates_locked (client_channel_t &channel)
{
    std::set<std::string> removed;
    auto &endpoints = channel.manual_endpoints;
    for (const auto &op : _manual_updates->take_pending (channel.snapshot.name)) {
        const auto it = std::find (endpoints.begin (), endpoints.end (), op.endpoint);
        if (op.add) {
            if (it == endpoints.end ())
                endpoints.push_back (op.endpoint);
        } else if (it != endpoints.end ()) {
            removed.insert (*it);
            endpoints.erase (it);
        }
    }
    return removed;
}

task_t<void> client_server_location_runtime_t::reconcile_channel_task (
  client_channel_t &channel, const raw_client_server_client_t::transport_turn_t &)
{
    // Spec 03-client-server-channel.ko.md §3.1, §4.2, §7, §8:
    // Reconcile merges manual endpoints, live automatic descriptors (including
    // draining so in-flight replies are preserved), and the same-process local
    // server into one normalized endpoint set, diffing connect/disconnect on the
    // channel's single DEALER socket. Store outages preserve last known endpoints.
    std::map<std::string, client_server_server_descriptor_t> discovered;
    const auto scan_started = std::chrono::steady_clock::now ();
    bool store_read_ok = false;
    if (_store) {
        try {
            location_page_request_t page;
            do {
                const auto listed =
                  co_await _store->list_client_servers (channel.snapshot.name, page);
                for (const auto &descriptor : listed.items) {
                    if (descriptor.state == framework_runtime_state_t::stopped
                        || descriptor.state == framework_runtime_state_t::error)
                        continue;
                    if (!(co_await owner_is_live_task (descriptor)))
                        continue;
                    const auto ep = transport::normalize_endpoint (descriptor.endpoint);
                    if (ep.empty ())
                        continue;
                    const auto existing = discovered.find (ep);
                    if (existing != discovered.end ()
                        && should_keep_descriptor (existing->second, descriptor))
                        continue;
                    discovered.insert_or_assign (ep, descriptor);
                }
                page.continuation_token = listed.continuation_token;
            } while (page.continuation_token);
            store_read_ok = true;
        }
        catch (const std::exception &error) {
            trace_client_server_runtime_failure (_channel_runtime.dispatch_options_ref (),
                                                 "reconcile-store-outage", error.what ());
        }
        catch (...) {
            trace_client_server_runtime_failure (_channel_runtime.dispatch_options_ref (),
                                                 "reconcile-store-outage", "unknown exception");
        }
    }

    std::set<std::string> removed;
    const auto desired_endpoints = co_await _lane.run_task ([&] {
        removed = apply_pending_manual_updates_locked (channel);
        if (_store && !store_read_ok) {
            channel.store_failed = true;
            channel.recovered_at.reset ();
        }
        if (store_read_ok) {
            if (std::exchange (channel.store_failed, false))
                channel.recovered_at = std::chrono::steady_clock::now ();
            if (channel.recovered_at
                && scan_started - *channel.recovered_at
                     < location_options_of (_locations).owner_lease_ttl)
                discovered.merge (channel.descriptors_by_endpoint);
            else
                channel.recovered_at.reset ();
            std::map<std::string, client_server_server_descriptor_t> merged;
            for (const auto &[ep, candidate] : discovered) {
                const auto previous = channel.descriptors_by_endpoint.find (ep);
                if (previous != channel.descriptors_by_endpoint.end ()
                    && should_keep_descriptor (previous->second, candidate)) {
                    merged.emplace (ep, previous->second);
                } else {
                    merged.emplace (ep, candidate);
                }
            }
            channel.descriptors_by_endpoint = std::move (merged);
        }
        return compute_desired_endpoints_locked (channel);
    });

    const auto connected = co_await channel.client->connected_endpoints_task ();
    const auto local_bound = _server_owners->bound_endpoint (channel.snapshot.name);
    const auto local = _server_owners->published (channel.snapshot.name);
    for (const auto &ep : connected) {
        if (!desired_endpoints.contains (ep)) {
            try {
                const bool local_endpoint =
                  (local_bound && transport::manual_matches_local_server (ep, *local_bound))
                  || (local && ep == transport::normalize_endpoint (local->advertised_endpoint));
                (void) co_await channel.client->disconnect_endpoint_task (ep, !removed.contains (ep)
                                                                                && !local_endpoint);
            }
            catch (const std::exception &error) {
                _channel_runtime.runtime_failures ()->report_diagnostic (std::current_exception ());
                trace_client_server_runtime_failure (_channel_runtime.dispatch_options_ref (),
                                                     "reconcile-disconnect-error", error.what ());
            }
            catch (...) {
                _channel_runtime.runtime_failures ()->report_diagnostic (std::current_exception ());
                trace_client_server_runtime_failure (_channel_runtime.dispatch_options_ref (),
                                                     "reconcile-disconnect-error",
                                                     "unknown exception");
            }
        }
    }
    for (const auto &ep : desired_endpoints) {
        if (!connected.contains (ep)) {
            try {
                (void) co_await channel.client->connect_endpoint_task (ep);
            }
            catch (const std::exception &error) {
                _channel_runtime.runtime_failures ()->report_diagnostic (std::current_exception ());
                trace_client_server_runtime_failure (_channel_runtime.dispatch_options_ref (),
                                                     "reconcile-connect-error", error.what ());
            }
            catch (...) {
                _channel_runtime.runtime_failures ()->report_diagnostic (std::current_exception ());
                trace_client_server_runtime_failure (_channel_runtime.dispatch_options_ref (),
                                                     "reconcile-connect-error",
                                                     "unknown exception");
            }
        }
    }
}

void client_server_location_runtime_t::change_receive_interest (raw_client_server_server_t &server,
                                                                bool enabled)
{
    const auto failures = _channel_runtime.runtime_failures ();
    try {
        server.set_receive_pollin_enabled (enabled);
    }
    catch (...) {
        // The shared poller keeps its old interest in this socket: a ready one would end every
        // wait at once and a silent one would never be read. Stop the Server.
        failures->report_diagnostic (std::current_exception ());
        (void) failures->capture (
          [&] { _server_owners->finish_stop (server.descriptor ().channel_name); });
    }
}

task_t<void> client_server_location_runtime_t::pump ()
{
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
                if (!*completed)
                    _channel_runtime.runtime_failures ()->report_diagnostic (
                      completed->exception ());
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
                auto reserved = _application_supply->take ();
                if (raw->receive_pollin_differs (reserved.has_value ())) {
                    // This turn can continue off the worker, and a poller refuses a change while
                    // the worker waits on it.
                    std::function<void ()> change = [this, raw, enabled = reserved.has_value ()] {
                        change_receive_interest (*raw, enabled);
                    };
                    co_await request_transport_turn (std::move (change));
                }
                if (reserved) {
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
                          raw, _application_jobs,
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
            auto &channel =
              *_client_pump_snapshot[(start + offset) % _client_pump_snapshot.size ()];
            if (const auto completed = take_completed (channel.pump_task)) {
                channel.pump_task.reset ();
            }
            if (!channel.pump_task && channel.client) {
                auto state = std::make_shared<pump_task_state_t> ();
                state->task = std::make_shared<task_t<bool>> (pump_client_transport (
                  channel.client, &_channel_runtime.dispatch_options_ref ()));
                channel.pump_task = state;
                observe_pump (state);
            }
        }
        _client_pump_cursor = (start + 1) % _client_pump_snapshot.size ();
    }
    co_return;
}

task_t<client_server_location_runtime_t::worker_lane_snapshot_t>
client_server_location_runtime_t::run_worker_turn ()
{
    auto snapshot = co_await _lane.run_task ([this] {
        worker_lane_snapshot_t result;
        result.client_channels.reserve (_clients.size ());
        for (auto &[_, channel] : _clients)
            result.client_channels.push_back (channel.get ());
        result.servers.reserve (_servers.size ());
        for (auto &[channel_name, server] : _servers)
            if (auto owner = server->owner.lock ())
                result.servers.emplace_back (channel_name, std::move (owner));
        return result;
    });
    if (_locations && !snapshot.servers.empty ()) {
        const auto state = client_server_service_state (current_state (*_locations));
        for (const auto &[channel_name, server] : snapshot.servers) {
            if (const auto weight_override =
                  _channel_runtime.server_peer_weight_override (channel_name)) {
                (void) co_await server->revise_descriptor_task (
                  state, static_cast<std::uint32_t> (*weight_override));
            }
        }
        if (_locations->owner_lease_usable ())
            snapshot.fencing_deadline = _locations->execution_valid_until ();
    }
    _client_pump_snapshot = std::move (snapshot.client_channels);
    snapshot.servers.clear ();
    co_await pump ();
    co_await publish_snapshot_changes ();
    co_return snapshot;
}

} // namespace zlink::framework::runtime::client_server
