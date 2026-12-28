/* SPDX-License-Identifier: Elastic-2.0 */

#include "app_runtime_status.hpp"
#include "app_internal.hpp"

#include "runtime/diagnostics/listener_status_registry.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/diagnostics/runtime_observation.hpp"
#include "runtime/dispatch/host_capacity_runtime.hpp"
#include "runtime/dispatch/framework_thread.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <algorithm>
#include <stdexcept>

namespace zlink::framework::detail
{

using framework_observer_state_t =
  observation_detail::runtime_observer_state_t<framework_runtime_status_t>;

bool same_runtime_status (const framework_runtime_status_t &left,
                          const framework_runtime_status_t &right)
{
    return left.state == right.state && left.is_ready == right.is_ready
           && left.accepting_work == right.accepting_work
           && left.safe_to_shutdown == right.safe_to_shutdown
           && left.operation_deadline == right.operation_deadline
           && left.relocation_result == right.relocation_result
           && left.termination_result == right.termination_result
           && left.capacity == right.capacity;
}

class framework_runtime_status_source_t
{
  public:
    explicit framework_runtime_status_source_t (std::shared_ptr<app_state_access_t> access) :
        _access (std::move (access)),
        _worker (runtime::framework_thread_entry ([this] { run (); }))
    {
    }

    ~framework_runtime_status_source_t () { close (); }

    framework_runtime_status_t snapshot ()
    {
        std::shared_lock state_lock (_access->mutex);
        std::lock_guard lock (_mutex);
        return snapshot_locked ();
    }

    void reset_capacity_metrics ()
    {
        std::shared_lock state_lock (_access->mutex);
        auto *state = _access->state;
        if (!state) {
            throw framework_exception_t (
              framework_error_kind_t::shutting_down,
              "Framework runtime is no longer attached to a Core context");
        }
        if (!state->host_capacity) {
            throw framework_exception_t (framework_error_kind_t::not_configured,
                                         "Framework Host Capacity is not configured");
        }
        state->host_capacity->reset_metrics ();
    }

    void close () noexcept
    {
        if (_closed.exchange (true, std::memory_order_acq_rel))
            return;
        _changed.notify_all ();
        if (_worker.joinable ())
            _worker.join ();
    }

    std::shared_ptr<framework_observer_state_t>
    observe (std::size_t capacity,
             std::function<void (const observed_status_t<framework_runtime_status_t> &)> observer);

  private:
    // Both the lifetime and source locks cover collection, publication and enqueueing.
    framework_runtime_status_t snapshot_locked ()
    {
        auto *state = _access->state;
        if (!state) {
            return _last.value_or (framework_runtime_status_t{});
        }
        framework_runtime_status_t result;
        result.state = state->runtime_state.load (std::memory_order_acquire);
        result.is_ready = result.state == framework_runtime_state_t::serving;
        result.accepting_work = result.state == framework_runtime_state_t::serving;
        result.safe_to_shutdown = true;
        for (const auto &registration : detail::mesh_node_runtime_t::registrations (state->zlink)) {
            if (!registration || !registration->spot_state)
                continue;
            const auto node = detail::spot_node_runtime_t (registration->spot_state).native_node ();
            if (node)
                result.safe_to_shutdown =
                  result.safe_to_shutdown && node->status ().safe_to_shutdown;
        }
        {
            std::lock_guard lock (state->relocation_operation.mutex);
            const auto &operation = state->relocation_operation;
            if (operation.started && !operation.terminal)
                result.operation_deadline = operation.deadline_at;
            if (operation.terminal)
                result.relocation_result = operation.result;
        }
        {
            std::lock_guard lock (state->termination_operation.mutex);
            const auto &operation = state->termination_operation;
            if (operation.started && !operation.terminal)
                result.operation_deadline = operation.deadline_at;
            if (operation.terminal)
                result.termination_result = operation.result;
        }
        if (state->host_capacity) {
            try {
                result.capacity = state->host_capacity->snapshot ();
            }
            catch (...) {
                // The context can become terminal between lifecycle
                // observation and teardown. The last coherent capacity value
                // remains available through the source snapshot.
            }
        }
        if (_last && same_runtime_status (*_last, result))
            return *_last;
        result.observed_at = std::chrono::system_clock::now ();
        result.sequence = _last ? _last->sequence + 1 : 1;
        _last = result;

        const bool terminal = result.state == framework_runtime_state_t::stopped
                              || result.state == framework_runtime_state_t::error;
        for (auto iterator = _observers.begin (); iterator != _observers.end ();) {
            if (auto observer = iterator->lock ()) {
                observer->enqueue ("framework-runtime", result, terminal);
                ++iterator;
            } else {
                iterator = _observers.erase (iterator);
            }
        }
        return result;
    }

    void run () noexcept;

    std::shared_ptr<app_state_access_t> _access;
    std::mutex _mutex;
    std::optional<framework_runtime_status_t> _last;
    std::atomic_bool _closed{false};
    std::condition_variable _changed;
    std::vector<std::weak_ptr<framework_observer_state_t>> _observers;
    std::thread _worker;
};

std::shared_ptr<framework_observer_state_t> framework_runtime_status_source_t::observe (
  std::size_t capacity,
  std::function<void (const observed_status_t<framework_runtime_status_t> &)> observer)
{
    std::shared_lock state_lock (_access->mutex);
    auto state = std::make_shared<framework_observer_state_t> (
      capacity, std::move (observer), _access->state ? _access->state->monitoring : nullptr);
    state->start ();
    std::lock_guard lock (_mutex);
    auto initial = snapshot_locked ();
    _observers.erase (std::remove_if (_observers.begin (), _observers.end (),
                                      [] (const auto &item) { return item.expired (); }),
                      _observers.end ());
    _observers.emplace_back (state);
    const bool terminal = initial.state == framework_runtime_state_t::stopped
                          || initial.state == framework_runtime_state_t::error;
    state->enqueue ("framework-runtime", std::move (initial), terminal);
    return state;
}

void framework_runtime_status_source_t::run () noexcept
{
    while (!_closed.load (std::memory_order_acquire)) {
        snapshot ();
        std::unique_lock lock (_mutex);
        _changed.wait_for (lock, std::chrono::milliseconds (10),
                           [&] { return _closed.load (std::memory_order_acquire); });
    }
}

class framework_runtime_observation_t final : public runtime_observation_t
{
  public:
    explicit framework_runtime_observation_t (std::shared_ptr<framework_observer_state_t> state) :
        _state (std::move (state))
    {
    }

    ~framework_runtime_observation_t () override { close (); }

    void close () noexcept override
    {
        if (_state) {
            _state->close ();
            _state.reset ();
        }
    }

  private:
    std::shared_ptr<framework_observer_state_t> _state;
};

public_framework_runtime_t::public_framework_runtime_t (app_state_t &state) :
    _source (std::make_shared<framework_runtime_status_source_t> (state.status_access)),
    _listeners (state.listener_statuses)
{
}

public_framework_runtime_t::~public_framework_runtime_t ()
{
    _source->close ();
}

framework_runtime_status_t public_framework_runtime_t::status () const
{
    return _source->snapshot ();
}

void public_framework_runtime_t::reset_capacity_metrics ()
{
    _source->reset_capacity_metrics ();
}

listener_status_t public_framework_runtime_t::listener_status (listener_kind_t kind,
                                                               std::string name) const
{
    const auto status = _listeners->find (kind, name);
    if (!status)
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "listener is not ready or is not registered");
    return *status;
}

std::vector<http_listener_status_t> public_framework_runtime_t::http_listener_statuses () const
{
    return _listeners->http_listeners ();
}

std::unique_ptr<runtime_observation_t> public_framework_runtime_t::observe (
  std::size_t capacity,
  std::function<void (const observed_status_t<framework_runtime_status_t> &)> observer)
{
    if (capacity == 0)
        throw std::invalid_argument ("runtime observation capacity must be positive");
    if (!observer)
        throw std::invalid_argument ("runtime observation callback is required");
    return std::make_unique<framework_runtime_observation_t> (
      _source->observe (capacity, std::move (observer)));
}

} // namespace zlink::framework::detail
