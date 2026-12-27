/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/streams/admission_queue_node.hpp"

#include "runtime/channels/channel_runtime.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/streams/admission_queue_state.hpp"

#include <zlink/framework/detail/deadline_scheduler.hpp>

#include <iterator>

namespace zlink::framework::detail
{
struct route_client_access_t
{
    static auto timeout (const route_client_t &client)
    {
        return client._state->runtime->default_request_timeout;
    }

    static auto
    send (route_client_t &client, spot_id_t spot, const char *packet, nlohmann::json payload)
    {
        return client.send_to_spot_named (std::move (spot), std::move (payload), packet);
    }

    static auto
    request (route_client_t &client, spot_id_t spot, const char *packet, nlohmann::json payload)
    {
        return client.request_to_spot_named (std::move (spot), std::move (payload), packet);
    }
};
}

namespace zlink::framework::runtime::admission_queue
{
namespace
{
bytes_t rid_bytes (const zlink::routing_id_t &rid)
{
    const auto raw = rid.to_bytes ();
    const auto bytes = std::as_bytes (std::span (raw));
    return {bytes.begin (), bytes.end ()};
}

[[noreturn]] void queue_unavailable ()
{
    throw framework_exception_t (framework_error_kind_t::unavailable,
                                 "Authentication admission queue is unavailable");
}
}

namespace
{
queue_node_t::ports_t node_ports (const settings_t &settings,
                                  route_client_t routes,
                                  std::shared_ptr<detail::mesh_node_runtime_t> mesh,
                                  location_runtime_t &locations)
{
    const auto &name = settings.mesh_name;
    const auto spot = spot_prefix + name;
    return {
      [mesh = std::move (mesh)] () -> std::optional<node_t> {
          const auto status = mesh->native_node ().status ();
          if (!status.lifecycle_generation ())
              return {};
          return node_t{rid_bytes (status.routing_id ()), status.lifecycle_generation ()};
      },
      [&locations] () -> std::optional<owner_t> {
          const auto owner = locations.current_owner_token ();
          if (!owner)
              return {};
          return owner_t{owner->owner_id, static_cast<std::uint64_t> (owner->lease_generation)};
      },
      [routes, spot, name] (const char *packet, json_t payload,
                            std::chrono::milliseconds timeout) mutable -> task_t<json_t> {
          return detail::route_client_access_t::request (routes, spot, packet, std::move (payload))
            .instance_spot (spot_type)
            .in_mesh (name)
            .timeout (timeout)
            .async<json_t> ();
      },
      [routes, spot] (const release_t &release) mutable {
          return detail::route_client_access_t::send (routes, spot, release_packet,
                                                      write_admission_message (release))
            .async ();
      },
      detail::route_client_access_t::timeout (routes),
      queue_node_t::clock_t::now,
      [] (auto at, auto callback) {
          auto state = std::make_shared<detail::deadline_state_t> ();
          detail::deadline_scheduler_t::instance ().schedule (at, state, std::move (callback));
          return [state] {
              state->cancelled.store (true, std::memory_order_release);
              detail::deadline_scheduler_t::instance ().wake ();
          };
      }};
}
} // namespace

queue_node_t::queue_node_t (settings_t settings, ports_t ports) :
    _settings (std::move (settings)), _ports (std::move (ports))
{
}

queue_node_t::queue_node_t (settings_t settings,
                            route_client_t routes,
                            std::shared_ptr<detail::mesh_node_runtime_t> mesh,
                            location_runtime_t &locations) :
    queue_node_t (settings, node_ports (settings, std::move (routes), std::move (mesh), locations))
{
}

std::optional<connection_t> queue_node_t::connection (std::string_view stream,
                                                      const zlink::routing_id_t &rid) const
{
    const auto node = _ports.local ();
    if (!node)
        return {};
    return connection_of (*node, {std::string (stream), rid_bytes (rid)});
}

std::uint64_t queue_node_t::verify (const connection_t &identity, std::string_view ticket) const
{
    std::uint64_t epoch;
    {
        const std::lock_guard lock (_mutex);
        epoch = _epoch;
    }
    return _settings.tickets->verify (identity, ticket, epoch, queue_time_t::now ().unix_ms) ? epoch
                                                                                             : 0;
}

task_t<std::shared_ptr<void>> queue_node_t::admit (connection_t connection, std::uint64_t epoch)
{
    const auto owner = _ports.owner ();
    if (!owner)
        queue_unavailable ();
    std::uint64_t seq;
    {
        const std::lock_guard lock (_mutex);
        if (epoch != _epoch)
            co_return std::shared_ptr<void>{};
        if (_last_seq == std::numeric_limits<std::uint64_t>::max ())
            queue_unavailable ();
        seq = ++_last_seq;
        _pending.insert (seq);
    }
    std::uint64_t id;
    try {
        admit_request_t admit{connection, *owner, epoch, seq};
        id = read_admit_reply (
          co_await _ports.request (admit_packet, write_admission_message (admit), _ports.timeout));
    }
    catch (const std::exception &) {
        const std::lock_guard lock (_mutex);
        _pending.erase (seq);
        throw;
    }
    {
        const std::lock_guard lock (_mutex);
        if (id && _epoch == epoch)
            _held.emplace (id, epoch);
        else
            id = 0;
        _pending.erase (seq);
    }
    if (!id)
        co_return std::shared_ptr<void>{};
    auto self = shared_from_this ();
    co_return std::shared_ptr<void> (this,
                                     [self = std::move (self), node = node_of (connection), epoch,
                                      id] (void *) { self->release (node, epoch, id); });
}

void queue_node_t::release (const node_t &node, std::uint64_t epoch, std::uint64_t id) noexcept
{
    {
        const std::lock_guard lock (_mutex);
        const auto permit = _held.find (id);
        if (permit == _held.end () || permit->second != epoch)
            return;
        _held.erase (permit);
    }
    try {
        auto task = _ports.release (release_t{node, id});
        // The resolved prefix and held list allow the next report to reclaim failed sends.
        (void) task;
    }
    catch (const std::exception &) {
        // The permit has already been removed from the next report.
    }
}

task_t<delivery_value_t> queue_node_t::enqueue (connection_t connection,
                                                std::stop_token closed,
                                                std::optional<task_t<void>> disconnected)
{
    auto source = detail::make_task_completion_source<delivery_value_t> ();
    auto task = source->task ();
    const auto deadline = _ports.now () + _ports.timeout;
    {
        const std::lock_guard lock (_enqueue_mutex);
        if (_stopped || closed.stop_requested () || (disconnected && disconnected->await_ready ()))
            return task_t<delivery_value_t> (registration_closed ());

        auto [it, inserted] = _by_connection.try_emplace (connection);
        try {
            if (inserted) {
                it->second = std::make_shared<entry_t> (
                  entry_t{std::move (connection), closed, std::move (disconnected), {}, {}});
                it->second->position = _waiting.insert (_waiting.end (), it->second);
            }
            auto &entry = *it->second;
            auto caller_position = entry.callers.end ();
            while (caller_position != entry.callers.begin ()) {
                const auto previous = std::prev (caller_position);
                if (previous->deadline <= deadline)
                    break;
                caller_position = previous;
            }
            auto caller = entry.callers.insert (caller_position, {&entry, deadline, source, {}});
            bool deadline_inserted = false;
            try {
                auto deadline_position = _deadlines.end ();
                while (deadline_position != _deadlines.begin ()) {
                    const auto previous = std::prev (deadline_position);
                    if ((*previous)->deadline <= deadline)
                        break;
                    deadline_position = previous;
                }
                caller->position = _deadlines.insert (deadline_position, caller);
                deadline_inserted = true;
                if (!_watching || _deadlines.front ()->deadline < _watched_deadline)
                    watch_deadlines ();
            }
            catch (...) {
                if (deadline_inserted)
                    _deadlines.erase (caller->position);
                entry.callers.erase (caller);
                throw;
            }
        }
        catch (...) {
            if (inserted) {
                if (it->second && !_waiting.empty () && _waiting.back () == it->second)
                    _waiting.pop_back ();
                _by_connection.erase (it);
            }
            throw;
        }
    }
    submit_waiting ();
    return task;
}

void queue_node_t::watch_deadlines ()
{
    if (_deadlines.empty ()) {
        if (_watching)
            _cancel_watch ();
        _watching = false;
        return;
    }
    const auto generation = _watch_generation + 1;
    const auto deadline = _deadlines.front ()->deadline;
    auto cancel_watch = _ports.schedule (deadline, [weak = weak_from_this (), generation] {
        if (auto self = weak.lock ()) {
            self->expire_callers (generation);
        }
    });
    if (_watching)
        _cancel_watch ();
    _cancel_watch = std::move (cancel_watch);
    _watch_generation = generation;
    _watched_deadline = deadline;
    _watching = true;
}

void queue_node_t::expire_callers (std::uint64_t generation)
{
    callers_t expired;
    {
        const std::lock_guard lock (_enqueue_mutex);
        if (generation != _watch_generation)
            return;
        if (_watching)
            _cancel_watch = {};
        _watching = false;
        const auto now = _ports.now ();
        while (!_deadlines.empty () && _deadlines.front ()->deadline <= now)
            unlink_caller (_deadlines.front (), expired);
        watch_deadlines ();
    }
    for (auto &caller : expired)
        caller.completion->complete (registration_timeout ());
}

void queue_node_t::unlink_caller (callers_t::iterator caller, callers_t &removed)
{
    auto &entry = *caller->entry;
    _deadlines.erase (caller->position);
    removed.splice (removed.end (), entry.callers, caller);
    if (entry.callers.empty ())
        remove_entry (entry, removed);
}

void queue_node_t::remove_entry (entry_t &entry, callers_t &removed)
{
    if (!entry.submitted)
        _waiting.erase (entry.position);
    for (auto &caller : entry.callers)
        _deadlines.erase (caller.position);
    removed.splice (removed.end (), entry.callers);
    _by_connection.erase (entry.connection);
}

void queue_node_t::submit_waiting ()
{
    constexpr std::size_t enqueue_limit = 16;
    std::unique_lock lock (_enqueue_mutex);
    if (_submitting)
        return;
    auto self = shared_from_this ();
    // Keep one FIFO submitter even when a Spot request completes inline.
    _submitting = true;
    while (_in_flight.size () < enqueue_limit && !_waiting.empty ()) {
        auto entry = _waiting.front ();
        _in_flight.splice (_in_flight.end (), _waiting, entry->position);
        entry->submitted = true;
        lock.unlock ();
        try {
            auto payload = _ports.encode_enqueue (entry->connection);
            lock.lock ();
            // Expiry or disconnect can remove the last caller during serialization.
            // Reserve the request under the lock, then invoke the port outside the lock.
            if (entry->callers.empty ()) {
                _in_flight.erase (entry->position);
                continue;
            }
            if (_stopped || entry->cancelled ()) {
                callers_t cancelled;
                remove_entry (*entry, cancelled);
                _in_flight.erase (entry->position);
                lock.unlock ();
                cancel (std::move (cancelled));
            } else {
                const auto remaining =
                  std::chrono::ceil<duration_t> (entry->callers.back ().deadline - _ports.now ());
                if (remaining <= duration_t::zero ()) {
                    lock.unlock ();
                    finish_enqueue (entry, registration_timeout ());
                } else {
                    lock.unlock ();
                    auto request = _ports.request (enqueue_packet, std::move (payload), remaining);
                    (void) request_enqueue (self, entry, std::move (request));
                }
            }
        }
        catch (...) {
            if (lock.owns_lock ())
                lock.unlock ();
            finish_enqueue (entry, detail::current_exception_result<delivery_value_t> ());
        }
        lock.lock ();
    }
    _submitting = false;
}

task_t<void> queue_node_t::request_enqueue (std::shared_ptr<queue_node_t> self,
                                            entry_ptr entry,
                                            task_t<json_t> request)
{
    delivery_value_t value;
    try {
        auto reply = read_enqueue_reply (co_await request);
        if (reply.delivery.session != session_of (entry->connection))
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "Admission enqueue response has the wrong session");
        value = std::move (reply.delivery.value);
    }
    catch (...) {
        self->clear_epoch ();
        self->finish_enqueue (entry, detail::current_exception_result<delivery_value_t> ());
        co_return;
    }
    self->finish_enqueue (entry, result_t<delivery_value_t>::success (std::move (value)));
}

void queue_node_t::finish_enqueue (const entry_ptr &entry, result_t<delivery_value_t> result)
{
    callers_t completed;
    clock_t::time_point now;
    {
        const std::lock_guard lock (_enqueue_mutex);
        now = _ports.now ();
        if (!result && result.error_kind () == framework_error_kind_t::deadline_exceeded
            && !_stopped && !entry->callers.empty () && entry->callers.back ().deadline > now) {
            while (entry->callers.front ().deadline <= now)
                unlink_caller (entry->callers.begin (), completed);
            _waiting.splice (_waiting.begin (), _in_flight, entry->position);
            entry->submitted = false;
        } else {
            _in_flight.erase (entry->position);
            if (!entry->callers.empty ())
                remove_entry (*entry, completed);
        }
    }
    for (auto &caller : completed)
        caller.completion->complete (caller.deadline <= now ? registration_timeout () : result);
    submit_waiting ();
}

task_t<std::vector<delivery_t>> queue_node_t::report (std::uint32_t limit, std::uint32_t in_flight)
{
    const auto identity = _ports.local ();
    if (!identity) {
        clear_epoch ();
        co_return std::vector<delivery_t>{};
    }
    std::set<session_t> used;
    std::set<session_t> ended;
    node_report_t report{.node = *identity,
                         .limit = static_cast<std::int32_t> (limit),
                         .in_flight = static_cast<std::int32_t> (in_flight)};
    {
        const std::lock_guard lock (_mutex);
        used.swap (_used);
        ended.swap (_ended);
        report.resolved_request_seq = _pending.empty () ? _last_seq : *_pending.begin () - 1;
        for (const auto &[id, epoch] : _held)
            report.held.push_back (id);
    }
    try {
        report.used.assign (used.begin (), used.end ());
        report.ended.assign (ended.begin (), ended.end ());
        auto reply = read_report_reply (co_await _ports.request (
          report_packet, write_admission_message (report), _ports.timeout));
        {
            const std::lock_guard lock (_mutex);
            if (reply.epoch != _epoch) {
                std::erase_if (_held,
                               [&] (const auto &permit) { return permit.second != reply.epoch; });
                _epoch = reply.epoch;
            }
        }
        co_return std::move (reply.deliveries);
    }
    catch (const std::exception &) {
        const std::lock_guard lock (_mutex);
        _epoch = 0;
        _used.merge (used);
        _ended.merge (ended);
        throw;
    }
}

void queue_node_t::used (const connection_t &connection)
{
    const std::lock_guard lock (_mutex);
    _used.emplace (session_of (connection));
}

void queue_node_t::ended (const connection_t &connection)
{
    callers_t cancelled;
    {
        const std::lock_guard lock (_mutex);
        _ended.emplace (session_of (connection));
    }
    {
        const std::lock_guard lock (_enqueue_mutex);
        const auto entry = _by_connection.find (connection);
        if (entry == _by_connection.end ())
            return;
        remove_entry (*entry->second, cancelled);
    }
    cancel (std::move (cancelled));
}

void queue_node_t::stop_enqueues ()
{
    callers_t cancelled;
    {
        const std::lock_guard lock (_enqueue_mutex);
        _stopped = true;
        while (!_waiting.empty ())
            remove_entry (*_waiting.front (), cancelled);
    }
    cancel (std::move (cancelled));
}

result_t<delivery_value_t> queue_node_t::registration_timeout ()
{
    return result_t<delivery_value_t>::failure (framework_error_kind_t::deadline_exceeded,
                                                "Admission queue registration timed out");
}

result_t<delivery_value_t> queue_node_t::registration_closed ()
{
    return result_t<delivery_value_t>::failure (framework_error_kind_t::shutting_down,
                                                "Admission queue registration closed");
}

void queue_node_t::cancel (callers_t registrations)
{
    for (auto &registration : registrations)
        registration.completion->complete (registration_closed ());
}

void queue_node_t::clear_epoch ()
{
    const std::lock_guard lock (_mutex);
    _epoch = 0;
}

} // namespace zlink::framework::runtime::admission_queue
