/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/monitoring/framework_runtime.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <list>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>
#include <variant>
#include <vector>
#include <type_traits>

namespace zlink::framework::runtime
{

class handler_entry_t;

inline constexpr std::uint64_t default_application_job_queue_memory_limit_bytes =
  std::uint64_t{512} * 1024 * 1024;
inline constexpr std::uint64_t application_job_memory_base_bytes = 4096;

inline std::uint64_t
calculate_application_job_memory_limit_bytes (std::uint64_t resolved_memory_limit_bytes) noexcept
{
    if (resolved_memory_limit_bytes == 0)
        return default_application_job_queue_memory_limit_bytes;
    // Floor(resolved_memory_limit_bytes * 5 / 100) without uint64_t overflow.
    const auto five_percent = resolved_memory_limit_bytes / 20;
    const auto clamped = std::min (five_percent, default_application_job_queue_memory_limit_bytes);
    return clamped == 0 ? std::uint64_t{1} : clamped;
}

template <typename Parts> inline std::size_t sum_part_bytes (const Parts &parts) noexcept
{
    std::size_t total = 0;
    for (const auto &part : parts)
        total += part.size ();
    return total;
}

struct application_job_queue_configuration_t
{
    application_job_queue_profile_t configured_profile = application_job_queue_profile_t::balanced;
    std::optional<std::uint32_t> configured_manual_max;
    std::uint32_t effective_processor_count = 1;
    std::uint32_t effective_max_queued_application_jobs = 1;
    std::uint32_t pause_threshold_percent =
      detail::application_job_queue_default_pause_threshold_percent;
    std::uint32_t resume_threshold_percent =
      detail::application_job_queue_default_resume_threshold_percent;
    std::uint64_t memory_limit_bytes = default_application_job_queue_memory_limit_bytes;
};

enum class receive_flow_state_apply_result_t
{
    applied,
    invalid_state,
    closing_invalid_state,
    failed
};

struct application_job_queue_pressure_metrics_t
{
    std::uint64_t running_transition_count = 0;
    std::uint64_t paused_transition_count = 0;
    std::chrono::nanoseconds cumulative_pause_duration{};
    std::uint64_t flow_state_config_failure_count = 0;
};

struct application_job_queue_observation_t
{
    application_job_queue_status_t status;
    application_job_queue_pressure_metrics_t pressure;
};

/* Host-instance aggregate for the shared Application Job Queue.
 * Queued job count drives PAUSED/RUNNING hysteresis (80%/60%), job memory
 * (4 KiB + 2 * payload_bytes) gates admission for every source, and unpausable
 * sources (STREAM, PUB/SUB, Classic fanout) additionally share the job-count
 * limit M. Reserved supply permits count only toward status and (for unpausable
 * sources) the combined count, never toward PAUSED. Each permit is returned
 * immediately before the first application handler instruction; the handler's
 * asynchronous lifetime is deliberately outside this capacity boundary. */
class application_job_queue_t
{
  public:
    enum class source_kind_t
    {
        pausable,
        unpausable
    };

  private:
    enum class permit_phase_t
    {
        reserved,
        queued,
        released
    };

    struct shared_permit_state_t
    {
        std::atomic<permit_phase_t> phase{permit_phase_t::reserved};
        // Guarded by state_t::mutex; read and cleared under the same lock as
        // phase transitions on shared request permits.
        std::uint64_t charged_bytes = 0;
    };

    struct state_t;

    struct receive_flow_socket_entry_t
    {
        explicit receive_flow_socket_entry_t (
          std::function<receive_flow_state_apply_result_t (application_job_queue_pressure_state_t)>
            configured_setter) :
            setter (std::move (configured_setter))
        {
        }

        // Serializes applies per socket and reads the current host pressure
        // state only after taking this socket's turn, so overlapping
        // transitions always leave the latest state applied.
        receive_flow_state_apply_result_t apply_current (const state_t &owner) noexcept
        {
            std::lock_guard lock (mutex);
            if (closing || close_requested.load (std::memory_order_acquire))
                return receive_flow_state_apply_result_t::closing_invalid_state;
            const auto state = pressure_state (owner.credits.load (std::memory_order_acquire));
            if (has_applied && last_applied_state == state)
                return receive_flow_state_apply_result_t::applied;
            receive_flow_state_apply_result_t result;
            try {
                result = setter (state);
            }
            catch (...) {
                result = receive_flow_state_apply_result_t::failed;
            }
            if (result == receive_flow_state_apply_result_t::invalid_state) {
                if (close_requested.load (std::memory_order_acquire))
                    result = receive_flow_state_apply_result_t::closing_invalid_state;
            }
            if (result == receive_flow_state_apply_result_t::applied) {
                has_applied = true;
                last_applied_state = state;
            }
            return result;
        }

        void close () noexcept
        {
            request_close ();
            std::lock_guard lock (mutex);
            closing = true;
            setter = {};
        }

        void request_close () noexcept { close_requested.store (true, std::memory_order_release); }

        std::mutex mutex;
        std::function<receive_flow_state_apply_result_t (application_job_queue_pressure_state_t)>
          setter;
        application_job_queue_pressure_state_t last_applied_state =
          application_job_queue_pressure_state_t::running;
        bool has_applied = false;
        bool closing = false;
        std::atomic_bool close_requested{false};
    };

    struct pressure_transition_t
    {
        std::vector<std::shared_ptr<receive_flow_socket_entry_t>> sockets;
    };

    struct waiter_state_t;

  public:
    class permit_t
    {
      public:
        permit_t () = default;
        ~permit_t () { release_without_handler (); }
        permit_t (permit_t &&other) noexcept :
            _owner (std::move (other._owner)),
            _kind (other._kind),
            _charged_bytes (std::exchange (other._charged_bytes, 0)),
            _phase (std::exchange (other._phase, permit_phase_t::released))
        {
        }
        permit_t &operator= (permit_t &&other) noexcept
        {
            if (this != &other) {
                release_without_handler ();
                _owner = std::move (other._owner);
                _kind = other._kind;
                _charged_bytes = std::exchange (other._charged_bytes, 0);
                _phase = std::exchange (other._phase, permit_phase_t::released);
            }
            return *this;
        }
        permit_t (const permit_t &) = delete;
        permit_t &operator= (const permit_t &) = delete;
        explicit operator bool () const noexcept { return phase () != permit_phase_t::released; }
        source_kind_t source_kind () const noexcept { return _kind; }
        bool needs_reacquisition () const noexcept
        {
            return std::holds_alternative<std::shared_ptr<shared_permit_state_t>> (_phase)
                   && !static_cast<bool> (*this);
        }
        // Accounts the job as queued and adds (4 KiB + 2 * payload_bytes) to
        // job memory. Never touches sockets because callers may hold a mailbox
        // or gate lock; call queue.publish_pressure() after releasing locks.
        void mark_queued (std::uint64_t payload_bytes)
        {
            if (phase () != permit_phase_t::reserved)
                return;
            if (auto owner = _owner.lock ()) {
                const auto charge = job_memory_charge (payload_bytes);
                const auto credit_delta =
                  _kind == source_kind_t::unpausable ? (queued_credit - 1) : queued_credit;
                owner->memory_bytes.fetch_add (charge, std::memory_order_acq_rel);
                const auto before =
                  owner->credits.fetch_add (credit_delta, std::memory_order_acq_rel);
                if (_kind == source_kind_t::pausable)
                    update_peak (*owner, permits_in_use (before) + 1);
                _charged_bytes = charge;
                _phase = permit_phase_t::queued;
            }
        }
        void release_for_handler_entry () noexcept { release (); }
        void release_without_handler () noexcept { release (); }

      private:
        friend class application_job_queue_t;
        permit_t (std::weak_ptr<state_t> owner,
                  source_kind_t kind,
                  permit_phase_t initial_phase,
                  std::uint64_t charged_bytes) :
            _owner (std::move (owner)),
            _kind (kind),
            _charged_bytes (charged_bytes),
            _phase (initial_phase)
        {
        }
        void release () noexcept
        {
            auto owner = _owner.lock ();
            permit_phase_t current_phase;
            std::uint64_t charge = 0;
            if (auto *local = std::get_if<permit_phase_t> (&_phase)) {
                current_phase = std::exchange (*local, permit_phase_t::released);
                charge = std::exchange (_charged_bytes, 0);
            } else {
                auto &shared = std::get<std::shared_ptr<shared_permit_state_t>> (_phase);
                if (owner) {
                    std::lock_guard lock (owner->mutex);
                    current_phase =
                      shared->phase.exchange (permit_phase_t::released, std::memory_order_acq_rel);
                    charge = std::exchange (shared->charged_bytes, 0);
                } else {
                    current_phase =
                      shared->phase.exchange (permit_phase_t::released, std::memory_order_acq_rel);
                }
            }
            if (current_phase == permit_phase_t::released)
                return;
            if (owner)
                application_job_queue_t::release_accounting (std::move (owner), _kind,
                                                             current_phase, charge, 1);
            _owner.reset ();
        }
        std::weak_ptr<state_t> _owner;
        source_kind_t _kind = source_kind_t::pausable;
        std::uint64_t _charged_bytes = 0;
        permit_phase_t phase () const noexcept
        {
            if (const auto *value = std::get_if<permit_phase_t> (&_phase))
                return *value;
            return std::get<std::shared_ptr<shared_permit_state_t>> (_phase)->phase.load (
              std::memory_order_acquire);
        }
        std::variant<permit_phase_t, std::shared_ptr<shared_permit_state_t>> _phase =
          permit_phase_t::released;
    };

    class permit_batch_t
    {
      public:
        permit_batch_t () = default;
        ~permit_batch_t () { release_without_handler (); }
        permit_batch_t (permit_batch_t &&other) noexcept :
            _owner (std::move (other._owner)),
            _kind (other._kind),
            _remaining (std::exchange (other._remaining, 0)),
            _job_charge (std::exchange (other._job_charge, 0))
        {
        }
        permit_batch_t &operator= (permit_batch_t &&other) noexcept
        {
            if (this != &other) {
                release_without_handler ();
                _owner = std::move (other._owner);
                _kind = other._kind;
                _remaining = std::exchange (other._remaining, 0);
                _job_charge = std::exchange (other._job_charge, 0);
            }
            return *this;
        }
        permit_batch_t (const permit_batch_t &) = delete;
        permit_batch_t &operator= (const permit_batch_t &) = delete;
        explicit operator bool () const noexcept { return _remaining != 0; }
        source_kind_t source_kind () const noexcept { return _kind; }
        std::uint32_t size () const noexcept { return _remaining; }
        permit_batch_t take_batch (std::uint32_t requested) noexcept
        {
            const auto count = std::min (requested, _remaining);
            _remaining -= count;
            return permit_batch_t (_owner, _kind, count, _job_charge);
        }
        permit_t take () noexcept
        {
            auto part = take_batch (1);
            if (!part)
                return {};
            part._remaining = 0;
            return permit_t (std::move (part._owner), part._kind, part.phase (), part._job_charge);
        }
        void release_without_handler () noexcept
        {
            const auto count = std::exchange (_remaining, 0);
            if (count != 0) {
                if (auto owner = _owner.lock ())
                    application_job_queue_t::release_accounting (std::move (owner), _kind, phase (),
                                                                 _job_charge, count);
            }
            _owner.reset ();
        }

      private:
        friend class application_job_queue_t;
        permit_batch_t (std::weak_ptr<state_t> owner,
                        source_kind_t kind,
                        std::uint32_t count,
                        std::uint64_t job_charge = 0) :
            _owner (std::move (owner)), _kind (kind), _remaining (count), _job_charge (job_charge)
        {
        }
        permit_phase_t phase () const noexcept
        {
            return _job_charge != 0 ? permit_phase_t::queued : permit_phase_t::reserved;
        }
        std::weak_ptr<state_t> _owner;
        source_kind_t _kind = source_kind_t::pausable;
        std::uint32_t _remaining = 0;
        // Set when the grant counted its one job already.
        std::uint64_t _job_charge = 0;
    };

    enum class origin_t
    {
        remote,
        local
    };
    using local_backlog_sink_t = std::function<void (std::uint64_t, std::uint32_t)>;

    using supply_callback_t = std::function<void (std::optional<permit_t>)>;
    using batch_supply_callback_t = std::function<void (std::optional<permit_batch_t>)>;

    using receive_flow_state_setter_t =
      std::function<receive_flow_state_apply_result_t (application_job_queue_pressure_state_t)>;

    // The host wires this to its existing diagnostics sink. The queue keeps
    // the metric and diagnostic callback at the same failure boundary; the
    // callback is optional for standalone queue users and tests.
    using receive_flow_config_failure_sink_t = std::function<void ()>;

    class receive_flow_registration_t
    {
      public:
        receive_flow_registration_t () = default;
        ~receive_flow_registration_t () { close (); }

        receive_flow_registration_t (receive_flow_registration_t &&other) noexcept :
            _owner (std::move (other._owner)),
            _entry (std::move (other._entry)),
            _registration_id (std::exchange (other._registration_id, 0))
        {
        }

        receive_flow_registration_t &operator= (receive_flow_registration_t &&other) noexcept
        {
            if (this != &other) {
                close ();
                _owner = std::move (other._owner);
                _entry = std::move (other._entry);
                _registration_id = std::exchange (other._registration_id, 0);
            }
            return *this;
        }

        receive_flow_registration_t (const receive_flow_registration_t &) = delete;
        receive_flow_registration_t &operator= (const receive_flow_registration_t &) = delete;

        explicit operator bool () const noexcept { return _registration_id != 0; }

        void close () noexcept
        {
            auto owner = _owner.lock ();
            auto entry = std::exchange (_entry, {});
            const auto registration_id = std::exchange (_registration_id, 0);
            if (!owner || !entry || registration_id == 0)
                return;
            application_job_queue_t::deregister_receive_flow_socket (
              std::move (owner), registration_id, std::move (entry));
        }

      private:
        friend class application_job_queue_t;

        receive_flow_registration_t (std::weak_ptr<state_t> owner,
                                     std::shared_ptr<receive_flow_socket_entry_t> entry,
                                     std::uint64_t registration_id) :
            _owner (std::move (owner)),
            _entry (std::move (entry)),
            _registration_id (registration_id)
        {
        }

        std::weak_ptr<state_t> _owner;
        std::shared_ptr<receive_flow_socket_entry_t> _entry;
        std::uint64_t _registration_id = 0;
    };

    class waiter_t
    {
      public:
        waiter_t () = default;
        ~waiter_t () { (void) cancel (); }

        waiter_t (waiter_t &&other) noexcept :
            _owner (std::move (other._owner)), _waiter (std::move (other._waiter))
        {
        }

        waiter_t &operator= (waiter_t &&other) noexcept
        {
            if (this != &other) {
                (void) cancel ();
                _owner = std::move (other._owner);
                _waiter = std::move (other._waiter);
            }
            return *this;
        }

        waiter_t (const waiter_t &) = delete;
        waiter_t &operator= (const waiter_t &) = delete;

        bool cancel () noexcept
        {
            auto owner = _owner.lock ();
            auto waiter = std::exchange (_waiter, {});
            if (!owner || !waiter)
                return false;
            return application_job_queue_t::cancel_waiter (std::move (owner), std::move (waiter));
        }

      private:
        friend class application_job_queue_t;

        waiter_t (std::weak_ptr<state_t> owner, std::shared_ptr<waiter_state_t> waiter) :
            _owner (std::move (owner)), _waiter (std::move (waiter))
        {
        }

        std::weak_ptr<state_t> _owner;
        std::shared_ptr<waiter_state_t> _waiter;
    };

    /* One receiving owner's pending supply (Application job queue §3: permit
     * before receive). The queue's waiter callback fills it, so the owner
     * keeps its own management work going while it waits; `notify`, when
     * given, is how that callback wakes the owner. */
    class supply_request_t
    {
      public:
        /* The supply once it is ready within `wait`: a permit, or an empty
         * permit after the queue stopped. Empty while the supply is pending. */
        std::optional<std::optional<permit_t>> take (application_job_queue_t &queue,
                                                     std::chrono::milliseconds wait,
                                                     std::function<void ()> notify,
                                                     origin_t origin,
                                                     source_kind_t kind)
        {
            auto batch = take_batch (queue, wait, std::move (notify), origin, 1, kind);
            if (!batch)
                return std::nullopt;
            if (!*batch)
                return std::optional<std::optional<permit_t>> (std::in_place, std::nullopt);
            return std::optional<permit_t> ((**batch).take ());
        }

        std::optional<std::optional<permit_batch_t>> take_batch (application_job_queue_t &queue,
                                                                 std::chrono::milliseconds wait,
                                                                 std::function<void ()> notify,
                                                                 origin_t origin,
                                                                 std::uint32_t requested,
                                                                 source_kind_t kind)
        {
            if (!_supply.valid ()) {
                if (auto available = queue.try_reserve_supply_batch (requested, kind))
                    return std::optional<permit_batch_t> (std::move (available));
                auto filled = std::make_shared<std::promise<std::optional<permit_batch_t>>> ();
                _supply = filled->get_future ();
                _waiter = queue.wait_for_supply_batch (
                  [filled, notify = std::move (notify)] (std::optional<permit_batch_t> permit) {
                      filled->set_value (std::move (permit));
                      if (notify)
                          notify ();
                  },
                  origin, requested, kind);
            }
            if (_supply.wait_for (wait) != std::future_status::ready)
                return std::nullopt;
            _waiter = {};
            return _supply.get ();
        }

      private:
        waiter_t _waiter;
        std::future<std::optional<permit_batch_t>> _supply;
    };

    explicit application_job_queue_t (application_job_queue_configuration_t configuration,
                                      receive_flow_config_failure_sink_t failure_sink = {},
                                      local_backlog_sink_t local_backlog_sink = {}) :
        _state (std::make_shared<state_t> (
          std::move (configuration), std::move (failure_sink), std::move (local_backlog_sink)))
    {
    }

    application_job_queue_t (const application_job_queue_t &) = delete;
    application_job_queue_t &operator= (const application_job_queue_t &) = delete;

    std::optional<permit_t> try_reserve_supply (source_kind_t kind)
    {
        auto batch = try_reserve_supply_batch (1, kind);
        if (!batch)
            return std::nullopt;
        return batch.take ();
    }

    permit_batch_t try_reserve_supply_batch (std::uint32_t requested, source_kind_t kind)
    {
        if (requested == 0)
            return {};
        std::lock_guard lock (_state->mutex);
        if (_state->stopped || !is_eligible_locked (*_state, kind)
            || has_eligible_waiter_locked (*_state))
            return {};
        const auto count = grant_count_locked (*_state, kind, requested);
        if (count == 0)
            return {};
        return reserve_locked (_state, kind, count);
    }

    // Immediate admission for work that is already in memory (1:N children
    // after the first, same-host relays from STREAM, and restored durable
    // records). Bypasses memory/count admission checks and accounts directly
    // as queued; may exceed limits. Call publish_pressure() outside locks.
    permit_t acquire_without_waiting (source_kind_t kind, std::uint64_t payload_bytes)
    {
        const auto charge = job_memory_charge (payload_bytes);
        count_job (*_state, kind, charge);
        return permit_t (_state, kind, permit_phase_t::queued, charge);
    }

    // The same for a request. Cancelling the waiter returns the permit when the caller ends first.
    std::pair<permit_t, waiter_t> acquire_request_without_waiting (source_kind_t kind,
                                                                   std::uint64_t payload_bytes)
    {
        auto waiter = std::make_shared<waiter_state_t> (origin_t::local, kind, 1);
        waiter->terminal = true;
        waiter->grant = std::make_shared<shared_permit_state_t> ();
        auto permit = acquire_without_waiting (kind, payload_bytes);
        waiter->grant->phase = permit_phase_t::queued;
        waiter->grant->charged_bytes = std::exchange (permit._charged_bytes, 0);
        permit._phase = waiter->grant;
        return {std::move (permit), waiter_t (_state, std::move (waiter))};
    }

    // Work that would take a permit after stop() is cancelled by its owner instead.
    bool stopped () const
    {
        std::lock_guard lock (_state->mutex);
        return _state->stopped;
    }

    // Publishes any pending PAUSED/RUNNING transition on the calling thread.
    // Call right after enqueue/mark_queued or acquire_without_waiting once all
    // mailbox, gate, and registry locks have been released.
    void publish_pressure () noexcept
    {
        const auto credits = _state->credits.load (std::memory_order_acquire);
        if (desired_pressure (*_state, credits) == pressure_state (credits))
            return;
        std::optional<pressure_transition_t> transition;
        {
            std::lock_guard lock (_state->mutex);
            transition = evaluate_pressure_locked (*_state);
        }
        dispatch_pressure_transition (_state, std::move (transition));
    }

    // Memory of a ClientServer reply that waits for room (03-client-server-channel.ko.md §5.4).
    // Such a reply is not a job: only the memory changes, and it may pass the limit.
    void charge_waiting_reply (std::uint64_t payload_bytes) noexcept
    {
        _state->memory_bytes.fetch_add (job_memory_charge (payload_bytes),
                                        std::memory_order_acq_rel);
    }

    // Can grant a permit to a waiting receiver, so call it outside locks.
    void release_waiting_reply (std::uint64_t payload_bytes) noexcept
    {
        if (release_memory (*_state, job_memory_charge (payload_bytes)))
            settle_released_capacity (_state);
    }

    struct supply_registration_t
    {
        waiter_t waiter;
        std::optional<std::optional<permit_batch_t>> immediate;
    };

    supply_registration_t
    register_supply (supply_callback_t callback, origin_t origin, source_kind_t kind)
    {
        return register_single_supply (std::move (callback), origin, kind, {}, 0);
    }

    // A job of a call on this host has its payload already, so the grant counts the job in the
    // same step. The next waiter sees that memory, and one job at most exceeds the limit.
    // Cancelling the waiter of a request also returns a permit that was granted.
    supply_registration_t
    register_job (supply_callback_t callback, std::uint64_t payload_bytes, bool request)
    {
        return register_single_supply (
          std::move (callback), origin_t::local, source_kind_t::pausable,
          request ? std::make_shared<shared_permit_state_t> () : nullptr,
          job_memory_charge (payload_bytes));
    }

    waiter_t wait_for_job (supply_callback_t callback, std::uint64_t payload_bytes)
    {
        auto registration = register_job (std::move (callback), payload_bytes, false);
        deliver_immediate (registration, registration.waiter);
        return std::move (registration.waiter);
    }

    supply_registration_t register_single_supply (supply_callback_t callback,
                                                  origin_t origin,
                                                  source_kind_t kind,
                                                  std::shared_ptr<shared_permit_state_t> grant,
                                                  std::uint64_t job_charge)
    {
        if (!callback)
            throw std::invalid_argument ("Application Job Queue waiter callback is required");
        return register_supply_batch (
          [callback = std::move (callback), grant] (std::optional<permit_batch_t> budget) mutable {
              std::optional<permit_t> permit;
              if (budget) {
                  permit.emplace (budget->take ());
                  if (grant) {
                      permit->_charged_bytes = 0;
                      permit->_phase = grant;
                  }
              }
              callback (std::move (permit));
          },
          origin, 1, kind, grant, job_charge);
    }

    supply_registration_t register_supply_batch (batch_supply_callback_t callback,
                                                 origin_t origin,
                                                 std::uint32_t requested,
                                                 source_kind_t kind,
                                                 std::shared_ptr<shared_permit_state_t> grant = {},
                                                 std::uint64_t job_charge = 0)
    {
        if (!callback || requested == 0)
            throw std::invalid_argument ("Application Job Queue waiter callback is required");

        auto waiter = std::make_shared<waiter_state_t> (origin, kind, requested);
        waiter->grant = std::move (grant);
        waiter->job_charge = job_charge;
        waiter->callback = std::move (callback);
        std::optional<permit_batch_t> immediate;
        bool stopped = false;
        std::optional<std::uint64_t> warning;
        {
            // No lost wakeup: eligibility is checked and the waiter is pushed
            // under _state->mutex, and every release that flips a condition
            // from false to true acquires _state->mutex unconditionally to
            // settle waiters.
            std::lock_guard lock (_state->mutex);
            if (_state->stopped) {
                if (waiter->grant)
                    waiter->grant->phase.store (permit_phase_t::released,
                                                std::memory_order_release);
                waiter->terminal = true;
                stopped = true;
            } else if (const auto count = has_eligible_waiter_locked (*_state)
                                            ? 0u
                                            : grant_count_locked (*_state, kind, requested);
                       count != 0) {
                // Jobs that do not wait count without this lock, so only the count that is
                // granted here tells whether room was left.
                waiter->terminal = true;
                immediate = grant_locked (_state, *waiter, count);
            } else {
                waiter->started_at = std::chrono::steady_clock::now ();
                waiter->measurement_epoch = _state->measurement_epoch;
                push_waiter_locked (*_state, waiter);
                ++_state->capacity_wait_count;
                warning = update_local_waiters_locked (*_state, origin, 1);
            }
        }
        if (warning && _state->local_backlog_sink)
            _state->local_backlog_sink (
              *warning, _state->configuration.effective_max_queued_application_jobs);
        std::optional<std::optional<permit_batch_t>> supplied;
        if (immediate || stopped)
            supplied.emplace (std::move (immediate));
        return {waiter_t (_state, std::move (waiter)), std::move (supplied)};
    }

    void deliver_immediate (supply_registration_t &registration, const waiter_t &waiter)
    {
        if (registration.immediate) {
            auto callback = std::move (waiter._waiter->callback);
            callback (std::move (*registration.immediate));
            registration.immediate.reset ();
        }
    }

    waiter_t wait_for_supply_batch (batch_supply_callback_t callback,
                                    origin_t origin,
                                    std::uint32_t requested,
                                    source_kind_t kind)
    {
        auto registration = register_supply_batch (std::move (callback), origin, requested, kind);
        deliver_immediate (registration, registration.waiter);
        return std::move (registration.waiter);
    }

    waiter_t wait_for_supply (supply_callback_t callback, origin_t origin, source_kind_t kind)
    {
        auto registration = register_supply (std::move (callback), origin, kind);
        deliver_immediate (registration, registration.waiter);
        return std::move (registration.waiter);
    }

    std::uint64_t memory_limit_bytes () const noexcept
    {
        return _state->configuration.memory_limit_bytes;
    }

    std::uint64_t memory_bytes_in_use () const noexcept
    {
        return _state->memory_bytes.load (std::memory_order_acquire);
    }

    std::uint64_t unpausable_count_in_use () const noexcept
    {
        return _state->unpausable_count.load (std::memory_order_acquire);
    }

    application_job_queue_status_t snapshot () const noexcept
    {
        return observation_snapshot ().status;
    }

    application_job_queue_pressure_metrics_t pressure_metrics_snapshot () const noexcept
    {
        return observation_snapshot ().pressure;
    }

    application_job_queue_observation_t observation_snapshot () const noexcept
    {
        std::lock_guard lock (_state->mutex);
        const auto now = std::chrono::steady_clock::now ();
        const auto credits = _state->credits.load ();
        return {
          {_state->configuration.configured_profile, _state->configuration.configured_manual_max,
           _state->configuration.effective_processor_count,
           _state->configuration.effective_max_queued_application_jobs, reserved_count (credits),
           queued_count (credits), permits_in_use (credits),
           _state->peak_permits_in_use.load (std::memory_order_relaxed),
           static_cast<std::uint32_t> (_state->waiters.size ()), _state->capacity_wait_count,
           std::chrono::nanoseconds (
             static_cast<std::chrono::nanoseconds::rep> (std::min<std::uint64_t> (
               _state->capacity_wait_duration_ns,
               static_cast<std::uint64_t> (
                 std::numeric_limits<std::chrono::nanoseconds::rep>::max ())))),
           _state->configuration.pause_threshold_percent,
           _state->configuration.resume_threshold_percent, _state->pause_threshold_permit_count,
           _state->resume_threshold_permit_count, pressure_state (credits),
           saturated_duration (current_pause_duration_ns_locked (*_state, now))},
          {_state->running_transition_count, _state->paused_transition_count,
           saturated_duration (cumulative_pause_duration_ns_locked (*_state, now)),
           _state->flow_state_config_failure_count}};
    }

    receive_flow_registration_t register_receive_flow_socket (receive_flow_state_setter_t setter)
    {
        if (!setter)
            throw std::invalid_argument ("Receive-flow socket state setter is required");
        auto entry = std::make_shared<receive_flow_socket_entry_t> (std::move (setter));
        // Publish to the registry first so any concurrent transition sees this
        // socket, then apply the current state on this socket's own turn
        // before receive starts.
        std::uint64_t registration_id = 0;
        {
            std::lock_guard lock (_state->mutex);
            if (_state->stopped)
                throw std::logic_error ("Cannot register a receive-flow socket after queue stop");
            registration_id = _state->next_receive_flow_registration_id++;
            _state->receive_flow_sockets.emplace (registration_id, entry);
        }

        const auto result = entry->apply_current (*_state);
        if (result != receive_flow_state_apply_result_t::applied) {
            bool stopped = false;
            {
                std::lock_guard lock (_state->mutex);
                stopped = _state->stopped;
                const auto found = _state->receive_flow_sockets.find (registration_id);
                if (found != _state->receive_flow_sockets.end () && found->second == entry)
                    _state->receive_flow_sockets.erase (found);
            }
            if (result == receive_flow_state_apply_result_t::failed
                || (result == receive_flow_state_apply_result_t::invalid_state && !stopped)) {
                record_flow_state_config_failure (_state);
            }
            entry->close ();
            if (stopped)
                throw std::logic_error ("Cannot register a receive-flow socket after queue stop");
            throw std::runtime_error (
              "Failed to apply the current Application Job Queue pressure state");
        }

        bool stopped = false;
        {
            std::lock_guard lock (_state->mutex);
            stopped = _state->stopped;
            if (stopped) {
                const auto found = _state->receive_flow_sockets.find (registration_id);
                if (found != _state->receive_flow_sockets.end () && found->second == entry)
                    _state->receive_flow_sockets.erase (found);
            }
        }
        if (stopped) {
            entry->close ();
            throw std::logic_error ("Cannot register a receive-flow socket after queue stop");
        }
        return receive_flow_registration_t (_state, std::move (entry), registration_id);
    }

    void reset_metrics () noexcept
    {
        std::lock_guard lock (_state->mutex);
        ++_state->measurement_epoch;
        const auto credits = _state->credits.load (std::memory_order_acquire);
        _state->peak_permits_in_use.store (permits_in_use (credits), std::memory_order_relaxed);
        _state->capacity_wait_count = 0;
        _state->capacity_wait_duration_ns = 0;
        _state->running_transition_count = 0;
        _state->paused_transition_count = 0;
        _state->cumulative_pause_duration_ns = 0;
        _state->flow_state_config_failure_count = 0;
        if (pressure_state (credits) == application_job_queue_pressure_state_t::paused) {
            _state->pause_accounted_at = std::chrono::steady_clock::now ();
        }
    }

    void stop () noexcept
    {
        std::vector<batch_supply_callback_t> callbacks;
        {
            std::lock_guard lock (_state->mutex);
            if (_state->stopped)
                return;
            _state->stopped = true;
            for (auto &waiter : _state->waiters) {
                if (!waiter || waiter->terminal)
                    continue;
                waiter->terminal = true;
                update_local_waiters_locked (*_state, waiter->origin, -1);
                if (waiter->grant)
                    waiter->grant->phase.store (permit_phase_t::released,
                                                std::memory_order_release);
                callbacks.push_back (std::move (waiter->callback));
            }
            clear_waiters_locked (*_state);
            for (const auto &[_, socket] : _state->receive_flow_sockets) {
                if (socket)
                    socket->request_close ();
            }
            _state->receive_flow_sockets.clear ();
        }
        for (auto &callback : callbacks) {
            try {
                callback (std::nullopt);
            }
            catch (...) {
            }
        }
    }

  private:
    struct waiter_state_t
    {
        waiter_state_t (origin_t origin_value, source_kind_t kind_value, std::uint32_t count) :
            origin (origin_value), kind (kind_value), requested (count)
        {
        }
        const origin_t origin;
        const source_kind_t kind;
        const std::uint32_t requested;
        std::shared_ptr<shared_permit_state_t> grant;
        // The memory of the job that this waiter admits; zero when the source receives later.
        std::uint64_t job_charge = 0;
        batch_supply_callback_t callback;
        std::chrono::steady_clock::time_point started_at{};
        std::uint64_t measurement_epoch = 0;
        std::atomic_bool terminal{false};
    };

    struct ready_grant_t
    {
        std::shared_ptr<waiter_state_t> waiter;
        permit_batch_t batch;
    };

    struct state_t
    {
        explicit state_t (application_job_queue_configuration_t configured,
                          receive_flow_config_failure_sink_t configured_failure_sink,
                          local_backlog_sink_t configured_local_backlog_sink) :
            configuration (std::move (configured)),
            flow_state_config_failure_sink (std::move (configured_failure_sink)),
            local_backlog_sink (std::move (configured_local_backlog_sink))
        {
            if (configuration.effective_processor_count == 0
                || configuration.effective_max_queued_application_jobs == 0
                || configuration.effective_max_queued_application_jobs
                     > static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ())) {
                throw std::invalid_argument ("Application Job Queue effective capacity is invalid");
            }
            if (configuration.pause_threshold_percent < 1
                || configuration.pause_threshold_percent > 100
                || configuration.resume_threshold_percent > 99
                || configuration.resume_threshold_percent
                     >= configuration.pause_threshold_percent) {
                throw std::invalid_argument (
                  "Application Job Queue pressure thresholds are invalid");
            }
            if (configuration.memory_limit_bytes == 0) {
                throw std::invalid_argument ("Application Job Queue memory limit is invalid");
            }
            const auto maximum =
              static_cast<std::uint64_t> (configuration.effective_max_queued_application_jobs);
            pause_threshold_permit_count = static_cast<std::uint32_t> (
              (maximum * configuration.pause_threshold_percent + 99u) / 100u);
            resume_threshold_permit_count = static_cast<std::uint32_t> (
              (maximum * configuration.resume_threshold_percent) / 100u);
        }

        mutable std::mutex mutex;
        application_job_queue_configuration_t configuration;
        std::list<std::shared_ptr<waiter_state_t>> waiters;
        std::array<std::size_t, 2> waiter_counts{};
        std::atomic<std::uint64_t> credits{0};
        std::atomic<std::uint64_t> memory_bytes{0};
        std::atomic<std::uint64_t> unpausable_count{0};
        std::atomic<std::uint32_t> peak_permits_in_use{0};
        std::int64_t local_waiters = 0;
        bool local_backlog_logged = false;
        std::uint64_t capacity_wait_count = 0;
        std::uint64_t capacity_wait_duration_ns = 0;
        std::uint64_t measurement_epoch = 0;
        std::uint32_t pause_threshold_permit_count = 1;
        std::uint32_t resume_threshold_permit_count = 0;
        std::chrono::steady_clock::time_point pause_started_at{};
        std::chrono::steady_clock::time_point pause_accounted_at{};
        std::uint64_t running_transition_count = 0;
        std::uint64_t paused_transition_count = 0;
        std::uint64_t cumulative_pause_duration_ns = 0;
        std::uint64_t flow_state_config_failure_count = 0;
        receive_flow_config_failure_sink_t flow_state_config_failure_sink;
        local_backlog_sink_t local_backlog_sink;
        std::map<std::uint64_t, std::shared_ptr<receive_flow_socket_entry_t>> receive_flow_sockets;
        std::uint64_t next_receive_flow_registration_id = 1;
        bool stopped = false;
    };

    static std::uint64_t duration_ns (std::chrono::steady_clock::time_point from,
                                      std::chrono::steady_clock::time_point to) noexcept
    {
        if (from == std::chrono::steady_clock::time_point{} || to <= from)
            return 0;
        const auto elapsed =
          std::chrono::duration_cast<std::chrono::nanoseconds> (to - from).count ();
        return elapsed <= 0 ? 0 : static_cast<std::uint64_t> (elapsed);
    }

    static std::uint64_t saturated_add (std::uint64_t left, std::uint64_t right) noexcept
    {
        return right > std::numeric_limits<std::uint64_t>::max () - left
                 ? std::numeric_limits<std::uint64_t>::max ()
                 : left + right;
    }

    static std::chrono::nanoseconds saturated_duration (std::uint64_t nanoseconds) noexcept
    {
        return std::chrono::nanoseconds (
          static_cast<std::chrono::nanoseconds::rep> (std::min<std::uint64_t> (
            nanoseconds, static_cast<std::uint64_t> (
                           std::numeric_limits<std::chrono::nanoseconds::rep>::max ()))));
    }

    static std::uint64_t
    current_pause_duration_ns_locked (const state_t &owner,
                                      std::chrono::steady_clock::time_point now) noexcept
    {
        return pressure_state (owner.credits.load ())
                   == application_job_queue_pressure_state_t::paused
                 ? duration_ns (owner.pause_started_at, now)
                 : 0;
    }

    static std::uint64_t
    cumulative_pause_duration_ns_locked (const state_t &owner,
                                         std::chrono::steady_clock::time_point now) noexcept
    {
        const auto active =
          pressure_state (owner.credits.load ()) == application_job_queue_pressure_state_t::paused
            ? duration_ns (owner.pause_accounted_at, now)
            : 0;
        return saturated_add (owner.cumulative_pause_duration_ns, active);
    }

    static constexpr std::uint64_t queued_credit = std::uint64_t{1} << 31;
    static constexpr std::uint64_t credit_mask = queued_credit - 1;
    static constexpr std::uint64_t paused_credit = std::uint64_t{1} << 62;
    // Bit 63 is unused: the former waiter-presence bit is gone because
    // release_accounting locks and settles whenever a release flips a
    // condition edge from false to true.

    static constexpr std::uint64_t job_memory_charge (std::uint64_t payload_bytes) noexcept
    {
        constexpr std::uint64_t max_payload =
          (std::numeric_limits<std::uint64_t>::max () - application_job_memory_base_bytes) / 2;
        if (payload_bytes >= max_payload)
            return std::numeric_limits<std::uint64_t>::max ();
        return application_job_memory_base_bytes + payload_bytes * 2;
    }
    static application_job_queue_pressure_state_t pressure_state (std::uint64_t credits) noexcept
    {
        return (credits & paused_credit) != 0 ? application_job_queue_pressure_state_t::paused
                                              : application_job_queue_pressure_state_t::running;
    }
    static std::uint32_t reserved_count (std::uint64_t credits) noexcept
    {
        return static_cast<std::uint32_t> (credits & credit_mask);
    }
    static std::uint32_t queued_count (std::uint64_t credits) noexcept
    {
        return static_cast<std::uint32_t> ((credits >> 31) & credit_mask);
    }
    static std::uint32_t permits_in_use (std::uint64_t credits) noexcept
    {
        return reserved_count (credits) + queued_count (credits);
    }
    static void update_peak (state_t &owner, std::uint32_t value) noexcept
    {
        auto current = owner.peak_permits_in_use.load (std::memory_order_relaxed);
        while (value > current
               && !owner.peak_permits_in_use.compare_exchange_weak (current, value,
                                                                    std::memory_order_relaxed)) {
        }
    }

    // Single admission condition shared by immediate reserve, registration,
    // and wakeup settlement. Checks current memory < limit (never "current +
    // payload <= limit") so a single message larger than the limit is not
    // permanently blocked.
    static bool is_eligible_locked (const state_t &owner, source_kind_t kind) noexcept
    {
        if (owner.memory_bytes.load (std::memory_order_acquire)
            >= owner.configuration.memory_limit_bytes)
            return false;
        if (kind == source_kind_t::unpausable
            && owner.unpausable_count.load (std::memory_order_acquire)
                 >= owner.configuration.effective_max_queued_application_jobs)
            return false;
        return true;
    }

    static std::uint32_t
    grant_count_locked (const state_t &owner, source_kind_t kind, std::uint32_t requested) noexcept
    {
        if (requested == 0 || !is_eligible_locked (owner, kind))
            return 0;
        if (kind == source_kind_t::pausable)
            return requested;
        const auto used = owner.unpausable_count.load (std::memory_order_acquire);
        const auto limit =
          static_cast<std::uint64_t> (owner.configuration.effective_max_queued_application_jobs);
        // is_eligible_locked guaranteed used < limit, so limit - used >= 1.
        return static_cast<std::uint32_t> (std::min<std::uint64_t> (requested, limit - used));
    }

    static constexpr std::size_t source_kind_index (source_kind_t kind) noexcept
    {
        return kind == source_kind_t::unpausable ? 1 : 0;
    }

    static void push_waiter_locked (state_t &owner, std::shared_ptr<waiter_state_t> waiter)
    {
        ++owner.waiter_counts[source_kind_index (waiter->kind)];
        owner.waiters.push_back (std::move (waiter));
    }

    static std::shared_ptr<waiter_state_t>
    take_waiter_locked (state_t &owner,
                        std::list<std::shared_ptr<waiter_state_t>>::iterator &it) noexcept
    {
        auto waiter = std::move (*it);
        --owner.waiter_counts[source_kind_index (waiter->kind)];
        it = owner.waiters.erase (it);
        return waiter;
    }

    static void clear_waiters_locked (state_t &owner) noexcept
    {
        owner.waiters.clear ();
        owner.waiter_counts = {};
    }

    static bool has_eligible_waiter_locked (const state_t &owner) noexcept
    {
        if (owner.waiter_counts[source_kind_index (source_kind_t::pausable)] != 0
            && is_eligible_locked (owner, source_kind_t::pausable))
            return true;
        if (owner.waiter_counts[source_kind_index (source_kind_t::unpausable)] != 0
            && is_eligible_locked (owner, source_kind_t::unpausable))
            return true;
        return false;
    }

    static application_job_queue_pressure_state_t desired_pressure (const state_t &owner,
                                                                    std::uint64_t credits) noexcept
    {
        const auto current = pressure_state (credits);
        const auto count = queued_count (credits);
        if (current == application_job_queue_pressure_state_t::running
            && count >= owner.pause_threshold_permit_count)
            return application_job_queue_pressure_state_t::paused;
        if (current == application_job_queue_pressure_state_t::paused
            && count <= owner.resume_threshold_permit_count)
            return application_job_queue_pressure_state_t::running;
        return current;
    }

    static void publish_pressure_locked (state_t &owner,
                                         application_job_queue_pressure_state_t next,
                                         std::chrono::steady_clock::time_point now)
    {
        if (next == application_job_queue_pressure_state_t::paused) {
            owner.credits.fetch_or (paused_credit, std::memory_order_acq_rel);
            owner.pause_started_at = now;
            owner.pause_accounted_at = now;
            ++owner.paused_transition_count;
        } else {
            owner.cumulative_pause_duration_ns = saturated_add (
              owner.cumulative_pause_duration_ns, duration_ns (owner.pause_accounted_at, now));
            owner.credits.fetch_and (~paused_credit, std::memory_order_acq_rel);
            owner.pause_started_at = {};
            owner.pause_accounted_at = {};
            ++owner.running_transition_count;
        }
    }

    static std::optional<pressure_transition_t> evaluate_pressure_locked (state_t &owner)
    {
        bool transitioned = false;
        std::chrono::steady_clock::time_point now{};
        // Reconcile until the published bit matches desired_pressure for the
        // latest credits snapshot; a concurrent release followed by enqueue
        // can otherwise observe a stale paused bit and skip republishing.
        for (;;) {
            const auto credits = owner.credits.load (std::memory_order_acquire);
            const auto next = desired_pressure (owner, credits);
            if (next == pressure_state (credits))
                break;
            if (!transitioned) {
                now = std::chrono::steady_clock::now ();
                transitioned = true;
            }
            publish_pressure_locked (owner, next, now);
        }
        if (!transitioned)
            return std::nullopt;
        pressure_transition_t transition;
        transition.sockets.reserve (owner.receive_flow_sockets.size ());
        for (const auto &[_, socket] : owner.receive_flow_sockets)
            transition.sockets.push_back (socket);
        return transition;
    }

    static permit_batch_t
    reserve_locked (const std::shared_ptr<state_t> &owner, source_kind_t kind, std::uint32_t count)
    {
        if (kind == source_kind_t::unpausable) {
            owner->unpausable_count.fetch_add (count, std::memory_order_acq_rel);
            const auto before = owner->credits.fetch_add (count, std::memory_order_acq_rel);
            update_peak (*owner, permits_in_use (before) + count);
        }
        return permit_batch_t (owner, kind, count);
    }

    static void count_job (state_t &owner, source_kind_t kind, std::uint64_t charge) noexcept
    {
        owner.memory_bytes.fetch_add (charge, std::memory_order_acq_rel);
        if (kind == source_kind_t::unpausable)
            owner.unpausable_count.fetch_add (1, std::memory_order_acq_rel);
        const auto before = owner.credits.fetch_add (queued_credit, std::memory_order_acq_rel);
        update_peak (owner, permits_in_use (before) + 1);
    }

    static permit_batch_t grant_locked (const std::shared_ptr<state_t> &owner,
                                        const waiter_state_t &waiter,
                                        std::uint32_t count)
    {
        if (waiter.job_charge == 0)
            return reserve_locked (owner, waiter.kind, count);
        count_job (*owner, waiter.kind, waiter.job_charge);
        if (waiter.grant) {
            waiter.grant->charged_bytes = waiter.job_charge;
            waiter.grant->phase.store (permit_phase_t::queued, std::memory_order_release);
        }
        return permit_batch_t (owner, waiter.kind, 1, waiter.job_charge);
    }

    static std::optional<std::uint64_t>
    update_local_waiters_locked (state_t &owner, origin_t origin, int delta) noexcept
    {
        if (origin != origin_t::local)
            return std::nullopt;
        owner.local_waiters += delta;
        if (owner.local_waiters == 0)
            owner.local_backlog_logged = false;
        if (!owner.local_backlog_logged
            && static_cast<std::uint64_t> (owner.local_waiters)
                 > owner.configuration.effective_max_queued_application_jobs) {
            owner.local_backlog_logged = true;
            return static_cast<std::uint64_t> (owner.local_waiters);
        }
        return std::nullopt;
    }

    static void account_wait_locked (state_t &owner, const waiter_state_t &waiter) noexcept
    {
        update_local_waiters_locked (owner, waiter.origin, -1);
        if (waiter.measurement_epoch != owner.measurement_epoch)
            return;
        const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds> (
          std::chrono::steady_clock::now () - waiter.started_at);
        const auto amount =
          elapsed.count () <= 0 ? std::uint64_t{0} : static_cast<std::uint64_t> (elapsed.count ());
        owner.capacity_wait_duration_ns =
          amount > std::numeric_limits<std::uint64_t>::max () - owner.capacity_wait_duration_ns
            ? std::numeric_limits<std::uint64_t>::max ()
            : owner.capacity_wait_duration_ns + amount;
    }

    // True when memory came back below the limit.
    static bool release_memory (state_t &owner, std::uint64_t bytes) noexcept
    {
        const auto before = owner.memory_bytes.fetch_sub (bytes, std::memory_order_acq_rel);
        return before >= owner.configuration.memory_limit_bytes
               && before - bytes < owner.configuration.memory_limit_bytes;
    }

    // No lost wakeup: a waiter is parked only after checking eligibility under
    // owner->mutex. Any release that changes a condition from false to true
    // (memory >= limit -> < limit, unpausable >= M -> < M, or paused ->
    // running) acquires owner->mutex after its atomic fetch_sub, so either the
    // waiter sees the release before parking (and is granted or blocked by a
    // remaining condition) or the release acquires owner->mutex after the
    // waiter unlocks and observes the waiter in owner->waiters. When two
    // distinct atomics unblock concurrently, the second thread to acquire
    // owner->mutex observes both decrements via mutex synchronization.
    static void release_accounting (std::shared_ptr<state_t> owner,
                                    source_kind_t kind,
                                    permit_phase_t phase,
                                    std::uint64_t charged_bytes,
                                    std::uint32_t count) noexcept
    {
        if (phase == permit_phase_t::reserved && kind == source_kind_t::pausable)
            return;
        const bool crossed_memory = charged_bytes != 0 && release_memory (*owner, charged_bytes);
        bool crossed_unpausable = false;
        if (kind == source_kind_t::unpausable) {
            const auto limit = static_cast<std::uint64_t> (
              owner->configuration.effective_max_queued_application_jobs);
            const auto unpausable_before =
              owner->unpausable_count.fetch_sub (count, std::memory_order_acq_rel);
            crossed_unpausable = unpausable_before >= limit && unpausable_before - count < limit;
        }
        const auto credit_delta = phase == permit_phase_t::reserved
                                    ? static_cast<std::uint64_t> (count)
                                    : queued_credit * count;
        const auto credits_before =
          owner->credits.fetch_sub (credit_delta, std::memory_order_acq_rel);
        const bool crossed_pressure =
          phase == permit_phase_t::queued
          && pressure_state (credits_before) == application_job_queue_pressure_state_t::paused
          && queued_count (credits_before - credit_delta) <= owner->resume_threshold_permit_count;
        if (crossed_memory || crossed_unpausable || crossed_pressure)
            settle_released_capacity (std::move (owner));
    }

    static void settle_released_capacity (std::shared_ptr<state_t> owner) noexcept
    {
        std::vector<ready_grant_t> ready;
        std::optional<pressure_transition_t> transition;
        {
            std::lock_guard lock (owner->mutex);
            settle_released_capacity_locked (owner, ready, transition);
        }
        dispatch_pressure_transition (owner, std::move (transition));
        deliver_supply (ready);
    }

    static void settle_released_capacity_locked (const std::shared_ptr<state_t> &owner,
                                                 std::vector<ready_grant_t> &ready,
                                                 std::optional<pressure_transition_t> &transition)
    {
        if (!owner->stopped && has_eligible_waiter_locked (*owner)) {
            for (auto it = owner->waiters.begin (); it != owner->waiters.end ();) {
                auto &waiter = *it;
                const auto count = grant_count_locked (*owner, waiter->kind, waiter->requested);
                if (count == 0) {
                    ++it;
                    continue;
                }
                waiter->terminal = true;
                account_wait_locked (*owner, *waiter);
                auto granted_waiter = take_waiter_locked (*owner, it);
                auto granted = grant_locked (owner, *granted_waiter, count);
                ready.push_back ({std::move (granted_waiter), std::move (granted)});
                if (!has_eligible_waiter_locked (*owner))
                    break;
            }
        }
        transition = evaluate_pressure_locked (*owner);
    }

    static void deliver_supply (std::vector<ready_grant_t> &ready) noexcept
    {
        for (auto &item : ready) {
            std::optional<permit_batch_t> handoff (std::move (item.batch));
            try {
                item.waiter->callback (std::move (handoff));
            }
            catch (...) {
                if (handoff)
                    handoff->release_without_handler ();
            }
        }
    }

    static void
    dispatch_pressure_transition (const std::shared_ptr<state_t> &owner,
                                  std::optional<pressure_transition_t> transition) noexcept
    {
        if (!transition)
            return;
        for (const auto &socket : transition->sockets) {
            if (!socket)
                continue;
            const auto result = socket->apply_current (*owner);
            if (result == receive_flow_state_apply_result_t::failed
                || result == receive_flow_state_apply_result_t::invalid_state)
                record_flow_state_config_failure (owner);
        }
    }

    static void record_flow_state_config_failure (const std::shared_ptr<state_t> &owner) noexcept
    {
        {
            std::lock_guard lock (owner->mutex);
            if (owner->flow_state_config_failure_count
                != std::numeric_limits<std::uint64_t>::max ()) {
                ++owner->flow_state_config_failure_count;
            }
        }
        try {
            // The sink is immutable after construction, so it can be
            // invoked directly after the metric lock is released. Avoid
            // copying std::function here: this noexcept path must not turn
            // an allocation failure into terminate.
            if (owner->flow_state_config_failure_sink)
                owner->flow_state_config_failure_sink ();
        }
        catch (...) {
            // Diagnostics must never change queue state or flow behavior.
        }
    }

    static void
    deregister_receive_flow_socket (std::shared_ptr<state_t> owner,
                                    std::uint64_t registration_id,
                                    std::shared_ptr<receive_flow_socket_entry_t> entry) noexcept
    {
        {
            std::lock_guard lock (owner->mutex);
            const auto found = owner->receive_flow_sockets.find (registration_id);
            if (found != owner->receive_flow_sockets.end () && found->second == entry) {
                owner->receive_flow_sockets.erase (found);
            }
        }
        entry->close ();
    }

    static bool cancel_waiter (std::shared_ptr<state_t> owner,
                               std::shared_ptr<waiter_state_t> waiter) noexcept
    {
        batch_supply_callback_t callback;
        if (!waiter->grant && waiter->terminal.load (std::memory_order_acquire))
            return false;
        auto phase = permit_phase_t::released;
        std::uint64_t charged_bytes = 0;
        {
            std::lock_guard lock (owner->mutex);
            if (waiter->terminal) {
                if (waiter->grant) {
                    phase = waiter->grant->phase.exchange (permit_phase_t::released,
                                                           std::memory_order_acq_rel);
                    charged_bytes = std::exchange (waiter->grant->charged_bytes, 0);
                }
            } else {
                auto found = std::find (owner->waiters.begin (), owner->waiters.end (), waiter);
                if (found == owner->waiters.end ())
                    return false;
                (void) take_waiter_locked (*owner, found);
                waiter->terminal = true;
                if (waiter->grant)
                    waiter->grant->phase.store (permit_phase_t::released,
                                                std::memory_order_release);
                account_wait_locked (*owner, *waiter);
                callback = std::move (waiter->callback);
            }
        }
        if (phase != permit_phase_t::released) {
            release_accounting (std::move (owner), waiter->kind, phase, charged_bytes, 1);
            return true;
        }
        if (!callback)
            return false;
        try {
            callback (std::nullopt);
        }
        catch (...) {
        }
        return true;
    }

    std::shared_ptr<state_t> _state;
};

/* Event-loop adapter for the queue's cancellable FIFO reservation.  The
 * callback owns only shared state, so a queue handoff racing service shutdown
 * cannot reach a destroyed service object. */
class application_supply_slot_t final
{
  private:
    struct state_t
    {
        std::mutex mutex;
        std::function<void ()> wake;
        std::optional<application_job_queue_t::waiter_t> waiter;
        std::optional<application_job_queue_t::permit_batch_t> permit;
        bool waiting = false;
        bool closed = false;
    };

  public:
    application_supply_slot_t (std::shared_ptr<application_job_queue_t> queue,
                               std::function<void ()> wake,
                               application_job_queue_t::source_kind_t kind) :
        _queue (std::move (queue)), _kind (kind), _state (std::make_shared<state_t> ())
    {
        if (!_queue)
            throw std::invalid_argument ("Application supply slot requires the host queue");
        _state->wake = std::move (wake);
    }

    ~application_supply_slot_t () { close (); }

    application_supply_slot_t (const application_supply_slot_t &) = delete;
    application_supply_slot_t &operator= (const application_supply_slot_t &) = delete;

    void ensure_waiter (std::uint32_t requested = 1)
    {
        std::optional<application_job_queue_t::waiter_t> previous;
        {
            std::lock_guard lock (_state->mutex);
            if (_state->closed || _state->permit || _state->waiting)
                return;
            previous = std::move (_state->waiter);
            _state->waiting = true;
        }
        previous.reset ();

        // The queue owns FIFO fairness for both immediate acquisition and
        // waiting. A supply already available to this ingress turn needs no
        // waiter allocation or wake notification back to that same turn.
        if (auto permit = _queue->try_reserve_supply_batch (requested, _kind)) {
            std::lock_guard lock (_state->mutex);
            _state->waiting = false;
            if (!_state->closed)
                _state->permit = std::move (permit);
            return;
        }

        const auto state = _state;
        auto waiter = _queue->wait_for_supply_batch (
          [state] (std::optional<application_job_queue_t::permit_batch_t> permit) {
              std::lock_guard lock (state->mutex);
              state->waiting = false;
              if (state->closed)
                  return;
              state->permit = std::move (permit);
              if (state->wake)
                  state->wake ();
          },
          application_job_queue_t::origin_t::remote, requested, _kind);
        {
            std::lock_guard lock (_state->mutex);
            if (_state->waiting && !_state->closed)
                _state->waiter.emplace (std::move (waiter));
        }
    }

    std::optional<application_job_queue_t::permit_batch_t> take_budget ()
    {
        std::optional<application_job_queue_t::waiter_t> completed;
        std::optional<application_job_queue_t::permit_batch_t> permit;
        {
            std::lock_guard lock (_state->mutex);
            permit = std::exchange (_state->permit, std::nullopt);
            if (!_state->waiting)
                completed = std::exchange (_state->waiter, std::nullopt);
        }
        completed.reset ();
        return permit;
    }

    std::optional<application_job_queue_t::permit_t> take ()
    {
        auto budget = take_budget ();
        if (!budget)
            return std::nullopt;
        return budget->take ();
    }

    bool has_supply () const
    {
        std::lock_guard lock (_state->mutex);
        return !_state->closed && _state->permit.has_value ();
    }

    void close () noexcept
    {
        std::optional<application_job_queue_t::waiter_t> waiter;
        std::optional<application_job_queue_t::permit_batch_t> permit;
        {
            std::lock_guard lock (_state->mutex);
            if (_state->closed)
                return;
            _state->closed = true;
            _state->waiting = false;
            _state->wake = {};
            waiter = std::move (_state->waiter);
            permit = std::move (_state->permit);
        }
        waiter.reset ();
        permit.reset ();
    }

  private:
    std::shared_ptr<application_job_queue_t> _queue;
    application_job_queue_t::source_kind_t _kind;
    std::shared_ptr<state_t> _state;
};

class handler_entry_t
{
  public:
    handler_entry_t () = default;
    handler_entry_t (std::function<void ()> callback,
                     application_job_queue_t::permit_t permit = {}) :
        _callback (std::move (callback)), _permit (std::move (permit))
    {
    }
    handler_entry_t (application_job_queue_t::permit_t permit) : _permit (std::move (permit)) {}
    template <typename Callback>
        requires std::is_invocable_r_v<void, Callback &>
    handler_entry_t (Callback callback) :
        handler_entry_t (std::function<void ()> (std::move (callback)))
    {
    }
    // A moved-from entry is empty; std::function alone does not promise that.
    handler_entry_t (handler_entry_t &&other) noexcept :
        _callback (std::exchange (other._callback, {})), _permit (std::move (other._permit))
    {
    }
    handler_entry_t &operator= (handler_entry_t &&other) noexcept
    {
        _callback = std::exchange (other._callback, {});
        _permit = std::move (other._permit);
        return *this;
    }
    handler_entry_t (const handler_entry_t &) = delete;
    handler_entry_t &operator= (const handler_entry_t &) = delete;
    explicit operator bool () const noexcept
    {
        return static_cast<bool> (_callback) || static_cast<bool> (_permit)
               || needs_reacquisition ();
    }
    bool needs_reacquisition () const noexcept { return _permit.needs_reacquisition (); }
    // The source that received this job, while the entry has a permit or lost it to a caller's end.
    std::optional<application_job_queue_t::source_kind_t> source_kind () const noexcept
    {
        if (!_permit && !needs_reacquisition ())
            return std::nullopt;
        return _permit.source_kind ();
    }
    void operator() ()
    {
        _permit.release_for_handler_entry ();
        if (auto callback = std::exchange (_callback, {}))
            callback ();
    }

  private:
    std::function<void ()> _callback;
    application_job_queue_t::permit_t _permit;
};

} // namespace zlink::framework::runtime
