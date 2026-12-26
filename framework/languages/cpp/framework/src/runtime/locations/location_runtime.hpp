/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include <zlink/framework/detail/deadline_scheduler.hpp>

#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/execution/infrastructure_wait_guard.hpp"
#include <runtime/locations/location_repository.hpp>

#include <zlink/framework/contracts/locations/options.hpp>
#include <zlink/framework/contracts/locations/stores.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <memory>
#include <map>
#include <mutex>
#include <random>
#include <stop_token>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace zlink::framework::runtime
{

enum class owner_lease_claim_rejection_t
{
    conflict,
    generation_exhausted
};

class owner_lease_claim_rejected_error_t final : public std::runtime_error
{
  public:
    owner_lease_claim_rejected_error_t (owner_lease_claim_rejection_t rejection,
                                        std::chrono::steady_clock::time_point deadline_at,
                                        std::string message) :
        std::runtime_error (std::move (message)), _rejection (rejection), _deadline_at (deadline_at)
    {
    }

    owner_lease_claim_rejection_t rejection () const noexcept { return _rejection; }

    std::chrono::steady_clock::time_point deadline_at () const noexcept { return _deadline_at; }

  private:
    owner_lease_claim_rejection_t _rejection;
    std::chrono::steady_clock::time_point _deadline_at;
};

class location_runtime_t
{
    friend struct location_runtime_test_access_t;
    struct heartbeat_attempt_t;

    enum class lifecycle_t
    {
        idle,
        needs_drain,
        started,
        stopped
    };

    struct heartbeat_owner_t
    {
        std::atomic_bool stop = false;
        std::mutex gate;
        std::condition_variable wake;
        bool pending_peer_reconcile = false;
        std::shared_ptr<heartbeat_attempt_t> current;
        task_completion_source_t<void> discovery_changed;

        bool request_stop ()
        {
            std::lock_guard lock (gate);
            return !stop.exchange (true, std::memory_order_acq_rel);
        }

        void notify (bool reconcile = false);
    };

    struct store_outage_t : std::enable_shared_from_this<store_outage_t>
    {
        store_outage_t (std::chrono::steady_clock::time_point observed_at,
                        std::chrono::steady_clock::time_point cutoff,
                        location_owner_token_t token,
                        std::shared_ptr<heartbeat_owner_t> owner);

        const std::chrono::steady_clock::time_point observed_at;
        const std::chrono::steady_clock::time_point cutoff;
        const location_owner_token_t token;
        // Retain the heartbeat lifecycle, including after runtime teardown.
        const std::shared_ptr<heartbeat_owner_t> owner;
        std::atomic_bool discarded = false;
        task_completion_source_t<serial_execution_queue_t::execution_operation_t> terminal;
        std::shared_ptr<task_t<void>> recovery;
        std::shared_ptr<task_t<bool>> publication;
        std::vector<std::function<void (serial_execution_queue_t::execution_admission_t)>>
          discard_requests;

        bool latch (std::chrono::steady_clock::time_point now);
    };

    struct successful_lease_t
    {
        location_owner_token_t token;
        std::chrono::steady_clock::time_point started_at;
        std::chrono::steady_clock::time_point admission_deadline;
    };

    enum class execution_gate_state_t : std::uint64_t
    {
        open,
        admission_closed,
        episode
    };
    static constexpr std::uint64_t execution_gate_state_mask = 3;

    struct owner_deadlines_t
    {
        std::shared_ptr<detail::deadline_state_t> reservation =
          std::make_shared<detail::deadline_state_t> ();

        void cancel ();
    };

    struct owner_lease_snapshot_t
    {
        std::optional<location_owner_token_t> token;
        std::optional<std::chrono::steady_clock::time_point> admission_deadline;
        std::optional<successful_lease_t> last_successful_lease;
        std::shared_ptr<store_outage_t> outage;
        std::vector<std::weak_ptr<store_outage_t>> discarded_outages;
        std::shared_ptr<owner_deadlines_t> deadlines = std::make_shared<owner_deadlines_t> ();
        bool healthy = false;
        std::optional<std::chrono::system_clock::time_point> renewed_at;
    };

  public:
    using execution_recovery_t =
      std::function<task_t<serial_execution_queue_t::execution_operation_t> (
        authority_key_t, authority_snapshot_t, std::function<task_t<void> (authority_snapshot_t)>)>;

  private:
    struct execution_observer_t
    {
        std::function<task_t<void> (serial_execution_queue_t::execution_admission_t)> discard;
        std::function<void (authority_key_t, authority_snapshot_t)> observe;
        std::function<task_t<void> (execution_recovery_t, std::chrono::steady_clock::time_point)>
          recover;
        std::function<void ()> resume;
        std::function<task_t<void> (isolated_authorities_t)> isolate;
    };
    struct lease_renew_outcome_t
    {
        owner_lease_renew_result_t result{owner_lease_stale_t{}};
        std::optional<owner_lease_claim_rejection_t> rejection;
        std::string message;
    };

    struct heartbeat_attempt_t
    {
        explicit heartbeat_attempt_t (location_runtime_t *runtime,
                                      std::chrono::steady_clock::time_point started,
                                      std::chrono::steady_clock::time_point deadline,
                                      std::weak_ptr<heartbeat_owner_t> owner,
                                      std::stop_token cancellation = {});

        location_runtime_t *runtime;
        std::chrono::steady_clock::time_point started_at;
        std::chrono::steady_clock::time_point deadline_at;
        std::weak_ptr<heartbeat_owner_t> heartbeat;
        std::stop_token cancellation;
        std::function<void ()> expire;
        std::optional<task_t<lease_renew_outcome_t>> task;
        std::shared_ptr<store_outage_t> requested_outage;
    };

    struct repository_operation_t
    {
        virtual ~repository_operation_t () = default;
        virtual void stop_observation () {}
        virtual void progress (location_owner_token_t) {}
        virtual std::optional<std::string> failure () const { return std::nullopt; }
        task_completion_source_t<void> submitted;
        task_completion_source_t<void> drained;
    };

    // Runs its Store cleanup on every owner lease renewal until the cleanup reports an end.
    using discarded_cleanup_t = std::function<task_t<bool> (location_owner_token_t)>;
    struct discarded_authority_t : repository_operation_t,
                                   std::enable_shared_from_this<discarded_authority_t>
    {
        discarded_authority_t (discarded_cleanup_t cleanup, task_t<void> settled);

        discarded_cleanup_t cleanup;
        task_t<void> settled;
        std::optional<task_t<bool>> pending;

        std::optional<std::string> failure () const override;

        void progress (location_owner_token_t owner) override;

        void stop_observation () override;
    };

    struct descriptor_publication_t : repository_operation_t
    {
        explicit descriptor_publication_t (
          std::chrono::milliseconds timeout,
          std::function<std::chrono::steady_clock::time_point ()> clock,
          std::optional<std::chrono::steady_clock::time_point> requested_deadline = std::nullopt);

        std::function<std::chrono::steady_clock::time_point ()> now;
        const std::chrono::steady_clock::time_point deadline_at;
        task_completion_source_t<location_write_result_t> observation;
        std::shared_ptr<detail::deadline_state_t> deadline =
          std::make_shared<detail::deadline_state_t> ();
        std::optional<task_t<location_write_result_t>> pending;

        // The deadline wins even when provider completion reaches us before
        // the scheduler delivers an already-due timer. No second expiry state.
        bool
        observe (std::optional<result_t<location_write_result_t>> result = std::nullopt,
                 std::optional<std::chrono::steady_clock::time_point> observed_at = std::nullopt);

        void stop_observation () override
        {
            observe (detail::result_access_t::failure<location_write_result_t> (
              detail::make_cancellation_exception ("Location descriptor publication stopped")));
        }

        void finish (std::optional<result_t<location_write_result_t>> result = std::nullopt)
        {
            observe (std::move (result));
            drained.complete (result_t<void>::success ());
        }
    };

    // The discarded reservations of each object, by authority key.
    struct discarded_reservations_t
    {
        // Returns true when the object had none, so its cleanup has to be submitted.
        bool add (discarded_reservation_t reservation);
        // Returns true when no reservation of the object is left.
        static task_t<bool> cleanup (std::shared_ptr<discarded_reservations_t> watched,
                                     location_repository_t &store,
                                     std::string key,
                                     location_owner_token_t owner);

        std::mutex mutex;
        std::map<std::string, std::vector<discarded_reservation_t>> by_authority;
    };

    auto discarded_cleanup_submission () const
    {
        require_stop ();
        // The cleanup continuation may outlive this Runtime. Its existing owner
        // stop and lane serialize registration before the repository drain.
        return [lane = _lane, operations = _repository_operations, lease = _owner_lease,
                now = _lease_now, owner = std::atomic_load (&_heartbeat_state)] (
                 discarded_cleanup_t cleanup, task_t<void> settled) {
            return lane->run_task (
              [lane, operations, lease, now, owner, cleanup = std::move (cleanup),
               settled = std::make_shared<task_t<void>> (std::move (settled))] () mutable {
                  if (owner->stop.load (std::memory_order_acquire))
                      return;
                  auto operation = std::make_shared<discarded_authority_t> (std::move (cleanup),
                                                                            std::move (*settled));
                  register_repository_operation (operations, operation);
                  // Registration is submitted; Store cleanup still waits for local
                  // discard and accepted membership additions to settle.
                  operation->submitted.complete (result_t<void>::success ());
                  detail::observe_task_terminal (
                    operation->settled, [lane, lease, now, owner, operation] (const auto &) {
                        auto progress = [lease, now, owner, operation] {
                            if (owner->stop.load (std::memory_order_acquire))
                                return;
                            const auto current =
                              std::atomic_load_explicit (lease.get (), std::memory_order_acquire);
                            // During an outage, heartbeat_accept owns Store recovery
                            // confirmation and progresses the registered cleanup.
                            if (!current->outage && owner_lease_usable (*current, (*now) ()))
                                operation->progress (*current->token);
                        };
                        if (lane->is_on_lane ())
                            progress ();
                        else
                            lane->try_post (std::move (progress));
                    });
              });
        };
    }

  public:
    struct observation_status_t
    {
        std::optional<std::string> last_error;
        bool owner_lease_healthy;
        std::optional<std::chrono::system_clock::time_point> owner_lease_renewed_at;
        std::optional<std::chrono::steady_clock::time_point> store_outage_observed_at;
        std::optional<std::chrono::steady_clock::time_point> store_outage_cutoff;
        bool store_outage_discarded;
    };

    task_t<observation_status_t> observation_status_task () const;

    explicit location_runtime_t (
      location_repository_t &store,
      location_options_t options = {},
      std::string owner_id = make_owner_id (),
      std::function<void (authority_key_t, std::optional<std::string>)> observe_route = {});

    location_runtime_t (
      location_repository_t &store,
      location_options_t options,
      std::function<void (authority_key_t, std::optional<std::string>)> observe_route) :
        location_runtime_t (store, std::move (options), make_owner_id (), std::move (observe_route))
    {
    }

    ~location_runtime_t ();

    location_runtime_t (const location_runtime_t &) = delete;
    location_runtime_t &operator= (const location_runtime_t &) = delete;

    std::function<std::chrono::steady_clock::time_point ()> execution_clock () const
    {
        return *_lease_now;
    }

    serial_execution_queue_t::execution_admission_t execution_policy () const;

    template <typename Request>
    task_t<void> on_execution_discard (
      Request request,
      std::function<void (authority_key_t, authority_snapshot_t)> observe = {},
      std::function<task_t<void> (execution_recovery_t, std::chrono::steady_clock::time_point)>
        recover = {},
      std::function<void ()> resume = {},
      std::function<task_t<void> (isolated_authorities_t)> isolate = {})
    {
        return _lane->run_task ([this, request = std::move (request), observe = std::move (observe),
                                 recover = std::move (recover), resume = std::move (resume),
                                 isolate = std::move (isolate)] () mutable {
            _execution_discard_requests->push_back (
              {[request = std::move (request)] (auto policy) mutable -> task_t<void> {
                   if constexpr (std::is_void_v<
                                   std::invoke_result_t<Request &, decltype (policy)>>) {
                       request (std::move (policy));
                       return task_t<void> (result_t<void>::success ());
                   } else
                       return request (std::move (policy));
               },
               std::move (observe), std::move (recover), std::move (resume), std::move (isolate)});
        });
    }

    auto discarded_authority_cleanup () const
    {
        return [submit = discarded_cleanup_submission (), store = _store] (
                 authority_key_t key, authority_snapshot_t fence, task_t<void> settled) {
            return submit (
              [store, key = std::move (key),
               fence = std::move (fence)] (location_owner_token_t owner) {
                  return store->cleanup_discarded (key, fence, std::move (owner));
              },
              std::move (settled));
        };
    }

    // One cleanup watches every discarded reservation of one object.
    auto discarded_reservation_cleanup () const
    {
        return [submit = discarded_cleanup_submission (), store = _store,
                watched = std::make_shared<discarded_reservations_t> ()] (
                 discarded_reservation_t reservation) {
            const auto key = reservation.authority_key.value;
            if (!watched->add (std::move (reservation)))
                return task_t<void> (result_t<void>::success ());
            return submit (
              [store, watched, key] (location_owner_token_t owner) {
                  return discarded_reservations_t::cleanup (watched, *store, key,
                                                            std::move (owner));
              },
              task_t<void> (result_t<void>::success ()));
        };
    }

    using owner_lease_ended_listener_t = std::function<void ()>;

    // Registers a non-blocking, exception-isolated listener invoked whenever the current
    // owner lease token ends (stale lease, exact different token during recovery, outage
    // latch/discard, or runtime stop). Returns an unsubscribe handle safe to destroy after
    // location_runtime_t teardown. Listener runs without holding heartbeat locks.
    std::function<void ()> on_owner_lease_ended (owner_lease_ended_listener_t listener) const;

    task_t<void> set_unconfirmed_reservation_renewal (std::function<void ()> renew)
    {
        return _lane->run_task ([this, renew = std::move (renew)] () mutable {
            _unconfirmed_reservation_renewal = std::move (renew);
        });
    }

    using descriptor_publisher_t = std::function<task_t<bool> (
      location_write_intent_t, std::stop_token, std::chrono::steady_clock::time_point)>;

    task_t<void> set_descriptor_publisher (descriptor_publisher_t publish,
                                           std::stop_token owner_cancellation = {});

    task_t<void> set_descriptor_renewal (std::function<void ()> renew)
    {
        return _lane->run_task ([this, renew = std::move (renew)] () mutable {
            _descriptor_renewal = std::move (renew);
        });
    }

    task_t<bool>
    republish_descriptors (location_write_intent_t intent,
                           std::stop_token cancellation,
                           std::chrono::steady_clock::time_point deadline,
                           std::shared_ptr<task_completion_source_t<void>> submitted = {});

    const std::string &owner_id () const noexcept { return _owner_id; }

    const location_options_t &options () const noexcept { return _options; }

    std::optional<location_owner_token_t> current_owner_token () const
    {
        const auto observation = current_owner_observation ();
        return observation ? std::make_optional (*observation) : std::nullopt;
    }

    std::shared_ptr<const location_owner_token_t> current_owner_observation () const;

    std::optional<location_owner_token_t> descriptor_publication_owner () const;

    auto bound_execution_owner () const
    {
        return [lease = _owner_lease, now = _lease_now] (
                 const serial_execution_queue_t &queue) -> std::optional<location_owner_token_t> {
            return bound_execution_owner (
              *std::atomic_load_explicit (lease.get (), std::memory_order_acquire), queue, *now);
        };
    }

    std::optional<location_owner_token_t>
    bound_execution_owner (const serial_execution_queue_t &queue) const
    {
        return bound_execution_owner (
          *std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire), queue,
          *_lease_now);
    }

    task_t<std::optional<location_owner_token_t>> current_owner_token_task () const
    {
        return task_t<std::optional<location_owner_token_t>> (
          result_t<std::optional<location_owner_token_t>>::success (current_owner_token ()));
    }

    /* Draining marker (graceful-drain-handoff §3.1): peer rows written while
     * draining carry the typed flag; a started drain generation never flips
     * the flag back to false. */
    /* Metric surface binding (runtime-metrics §4.5): the host wires the
     * monitoring state so lease renew failures/lateness and write conflicts
     * emit catalog instruments; unset keeps the zero-cost path. */
    void bind_monitoring (
      std::shared_ptr<framework::detail::monitoring_runtime_state_t> monitoring) noexcept
    {
        _monitoring = std::move (monitoring);
    }

    const std::shared_ptr<framework::detail::monitoring_runtime_state_t> &
    monitoring () const noexcept
    {
        return _monitoring;
    }

    task_t<void> register_metric_scope (std::string kind, std::string name);


    void set_draining (bool value) noexcept
    {
        if (value) {
            _draining.store (true, std::memory_order_release);
        }
    }

    bool draining () const noexcept { return _draining.load (std::memory_order_acquire); }

    /* MeshNode services publish their descriptor state directly. Kept as an
     * internal drain synchronization point while legacy host code converges. */
    bool republish_peer_rows_draining () { return true; }

    bool owner_lease_healthy () const noexcept
    {
        return std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire)->healthy;
    }

    bool owner_lease_usable () const noexcept
    {
        const auto lease =
          std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire);
        return owner_lease_usable (*lease, (*_lease_now) ());
    }

    std::optional<std::chrono::system_clock::time_point> owner_lease_renewed_at () const
    {
        return std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire)
          ->renewed_at;
    }

    std::optional<std::string> last_error () const
    {
        return _lane->run_checked ([this] { return _last_error; }).get ();
    }

    void start (zlink::routing_id_t node_rid, std::stop_token cancellation = {});

    void stop () noexcept;

    /* Drain owner cleanup (graceful-drain-handoff §4-5): stops the lease
     * heartbeat, then removes this owner's lease and rows while the store
     * stays usable for the rest of teardown. Returns false when the store
     * rejects the cleanup (the drain worker maps it to OwnerCleanupFailed). */
    bool cleanup_owner (std::optional<std::chrono::steady_clock::time_point> requested_deadline_at =
                          std::nullopt) noexcept;

    owner_lease_renew_result_t renew_owner_lease_once (
      std::optional<std::chrono::steady_clock::time_point> requested_deadline_at = std::nullopt,
      std::stop_token cancellation = {});

    void record_runtime_failure (std::string message) const
    {
        record_failure (std::move (message));
    }

    // Location runtime §5: provider failures leave publication unknown. Only a
    // confirmed conflicting claim is a startup error. The repository owns §10 reads.
    template <typename Start>
    task_t<bool> descriptor_write_confirmed (
      Start start,
      std::function<std::chrono::steady_clock::time_point ()> now = std::chrono::steady_clock::now,
      std::stop_token cancellation = {},
      std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt,
      std::stop_token owner_cancellation = {}) const
    {
        require_stop ();
        auto lane = _lane;
        auto operation = std::make_shared<descriptor_publication_t> (
          _options.owner_lease_renew_timeout, std::move (now), deadline);
        const auto cancel = [weak = std::weak_ptr{operation}] {
            if (auto active = weak.lock ())
                active->observe (result_t<location_write_result_t>::failure (
                  framework_error_kind_t::shutting_down,
                  "Location descriptor publication stopped"));
        };
        std::stop_callback stopped (cancellation, cancel);
        std::stop_callback owner_stopped (owner_cancellation, cancel);
        try {
            co_await lane->run_task ([this, operation] {
                register_repository_operation (_repository_operations, operation);
            });
        }
        catch (...) {
            operation->finish (detail::current_exception_result<location_write_result_t> ());
        }
        detail::deadline_scheduler_t::instance ().schedule (
          operation->deadline_at, operation->deadline, [weak = std::weak_ptr{operation}] {
              if (auto active = weak.lock ())
                  active->observe (std::nullopt, active->deadline_at);
          });
        if (operation->observe ()) {
            try {
                auto pending = start ();
                if constexpr (std::is_same_v<decltype (pending), task_t<location_write_status_t>>) {
                    // Removal callers already ignore stale/no-row status. They
                    // need the same bounded observation and physical-I/O drain.
                    operation->pending.emplace (continue_task<location_write_result_t> (
                      std::move (pending), [] (location_write_status_t) {
                          return task_t<location_write_result_t> (
                            result_t<location_write_result_t>::success (
                              {location_write_status_t::stored, 0, {}}));
                      }));
                } else {
                    operation->pending.emplace (std::move (pending));
                }
            }
            catch (...) {
                operation->pending.emplace (
                  detail::current_exception_result<location_write_result_t> ());
            }
            detail::observe_task_terminal (
              *operation->pending, [operation] (const result_t<location_write_result_t> &result) {
                  operation->finish (result);
              });
        } else {
            operation->finish ();
        }
        operation->submitted.complete (result_t<void>::success ());
        const auto result = co_await await_result (operation->observation.task ());
        if (!result) {
            if (result.error () == nullptr)
                co_return detail::propagate_failure<bool> (
                  result, "Location descriptor publication failed");

            if (result.error_kind () == framework_error_kind_t::shutting_down)
                co_return false;
            co_await lane->run_task (
              [this, message = std::string (result.error ()->what ())] () mutable {
                  record_failure_on_lane (std::move (message));
              });
            co_return false;
        }
        if (result.value ().status == location_write_status_t::rejected_conflict)
            throw framework_exception_t (framework_error_kind_t::not_configured,
                                         "Location descriptor is held by another claim");
        co_return result.value ().status == location_write_status_t::stored;
    }

    // This is the existing lease admission deadline, used as the renewal observation.
    // Observers do not create a retry clock or a second lease state.
    auto owner_lease_observation () const
    {
        return std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire)
          ->admission_deadline;
    }

    auto descriptor_publication_observation (
      std::optional<std::chrono::steady_clock::time_point> observed) const
    {
        const auto current = owner_lease_observation ();
        return std::pair{current, current != observed ? location_write_intent_t::new_claim
                                                      : location_write_intent_t::renew};
    }

    auto peer_reconcile_requester () const
    {
        return
          [owner = std::weak_ptr{std::atomic_load_explicit (
             &_heartbeat_state, std::memory_order_acquire)}] (const std::vector<std::uint8_t> &) {
              if (auto heartbeat = owner.lock ()) {
                  heartbeat->notify (true);
              }
          };
    }

    void wake_owner_lease_observers () const
    {
        if (auto heartbeat =
              std::atomic_load_explicit (&_heartbeat_state, std::memory_order_acquire)) {
            heartbeat->notify ();
        }
    }

    task_t<void> wait_for_owner_lease_change (
      std::optional<std::chrono::steady_clock::time_point> observed) const;


  private:
    void require_stop () const noexcept
    {
        // Store work and lease deadlines can exist before start().
        auto idle = lifecycle_t::idle;
        _lifecycle.compare_exchange_strong (idle, lifecycle_t::needs_drain);
    }

    bool cleanup_owner_records (std::chrono::steady_clock::time_point deadline_at) noexcept;

    void record_lease_metric_on_lane (bool failure, double seconds = 0) const;

    // Location runtime §5.1: this predicate only supplies the retention exception;
    // all existing admission and lifecycle rules still run in the execution gate.
    static bool
    retention_eligible (const std::shared_ptr<store_outage_t> &episode,
                        std::optional<std::chrono::steady_clock::time_point> ready_at) noexcept
    {
        return episode && ready_at && *ready_at < episode->observed_at;
    }

    static std::optional<serial_execution_queue_t::execution_status_t>
    retained_execution_admission (
      const std::shared_ptr<store_outage_t> &episode,
      std::optional<std::chrono::steady_clock::time_point> ready_at,
      const std::function<std::chrono::steady_clock::time_point ()> &now) noexcept;

    static bool owner_lease_usable (const owner_lease_snapshot_t &lease,
                                    std::chrono::steady_clock::time_point now) noexcept
    {
        return lease.token.has_value () && lease.admission_deadline.has_value ()
               && now < *lease.admission_deadline;
    }

    static std::optional<location_owner_token_t>
    bound_execution_owner (const owner_lease_snapshot_t &lease,
                           const serial_execution_queue_t &queue,
                           const std::function<std::chrono::steady_clock::time_point ()> &now);

    static void schedule_owner_deadlines (
      const std::shared_ptr<owner_deadlines_t> &deadlines,
      const std::shared_ptr<std::atomic<std::uint64_t>> &gate,
      std::uint64_t generation,
      std::optional<std::chrono::steady_clock::time_point> admission,
      const std::shared_ptr<store_outage_t> &episode,
      const std::shared_ptr<std::function<std::chrono::steady_clock::time_point ()>> &now);

    template <typename Work>
    static void update_owner_lease_on_lane (
      const std::shared_ptr<std::shared_ptr<const owner_lease_snapshot_t>> &owner_lease,
      const std::shared_ptr<std::atomic<std::uint64_t>> &gate,
      const std::shared_ptr<std::function<std::chrono::steady_clock::time_point ()>> &now,
      Work work,
      const std::shared_ptr<std::vector<execution_observer_t>> &observers)
    {
        const auto previous =
          std::atomic_load_explicit (owner_lease.get (), std::memory_order_acquire);
        auto lease = *previous;
        lease.deadlines = std::make_shared<owner_deadlines_t> ();
        work (lease);
        std::erase_if (lease.discarded_outages,
                       [] (const auto &episode) { return episode.expired (); });
        if (previous->outage && previous->outage != lease.outage
            && previous->outage->discarded.load (std::memory_order_acquire))
            lease.discarded_outages.emplace_back (previous->outage);
        previous->deadlines->cancel ();
        const auto at = (*now) ();
        const auto state = lease.outage || !lease.discarded_outages.empty ()
                             ? execution_gate_state_t::episode
                           : !lease.admission_deadline || at >= *lease.admission_deadline
                             ? execution_gate_state_t::admission_closed
                             : execution_gate_state_t::open;
        const auto generation = ((gate->load (std::memory_order_relaxed) >> 2) + 1) << 2;
        const auto snapshot = std::make_shared<const owner_lease_snapshot_t> (std::move (lease));
        std::atomic_store_explicit (owner_lease.get (), snapshot, std::memory_order_release);
        gate->store (generation | static_cast<std::uint64_t> (state), std::memory_order_release);
        schedule_owner_deadlines (snapshot->deadlines, gate, generation,
                                  snapshot->admission_deadline, snapshot->outage, now);
        if ((previous->outage || !owner_lease_usable (*previous, at)) && !snapshot->outage
            && owner_lease_usable (*snapshot, at))
            for (const auto &observer : *observers)
                if (observer.resume)
                    observer.resume ();
    }

    template <typename Work> void update_owner_lease_on_lane (Work work) const
    {
        update_owner_lease_on_lane (_owner_lease, _execution_gate, _lease_now, std::move (work),
                                    _execution_discard_requests);
    }

    void clear_owner_lease_on_lane () const
    {
        bool had_token = false;
        update_owner_lease_on_lane ([&] (auto &lease) {
            had_token = lease.token.has_value ();
            lease.token.reset ();
            lease.admission_deadline.reset ();
        });
        if (had_token)
            notify_owner_lease_ended ();
    }

    struct owner_lease_ended_registry_t
    {
        std::mutex mutex;
        std::uint64_t next_id = 1;
        std::vector<std::pair<std::uint64_t, owner_lease_ended_listener_t>> listeners;
    };

    void notify_owner_lease_ended () const noexcept;

    void observe_store_outage_on_lane (std::chrono::steady_clock::time_point observed_at);

    bool observe_successful_lease_on_lane (owner_lease_snapshot_t &lease,
                                           const location_owner_token_t &token,
                                           std::chrono::steady_clock::time_point started_at,
                                           std::chrono::steady_clock::time_point admission_deadline,
                                           bool renewal,
                                           const std::shared_ptr<store_outage_t> &requested_outage);

    static task_t<void>
    heartbeat_communication_failure (std::shared_ptr<heartbeat_attempt_t> attempt);

    std::optional<location_owner_token_t> current_owner_token_unchecked () const
    {
        return std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire)->token;
    }

    owner_lease_renew_result_t
    renew_owner_lease_once_at (std::chrono::steady_clock::time_point started_at,
                               std::chrono::steady_clock::time_point deadline_at,
                               std::stop_token cancellation);

    static std::chrono::milliseconds
    remaining_until (std::chrono::steady_clock::time_point deadline_at,
                     std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now ());

    template <typename Work>
    static auto lease_lane (const std::shared_ptr<heartbeat_attempt_t> &attempt,
                            Work work) -> task_t<std::invoke_result_t<Work &>>
    {
        return attempt->runtime->_lane->run_task (std::move (work));
    }

    template <typename T>
    static task_t<std::optional<result_t<T>>>
    await_heartbeat_store (task_t<T> pending, std::weak_ptr<heartbeat_attempt_t> weak_attempt)
    {
        auto attempt = weak_attempt.lock ();
        auto heartbeat = attempt ? attempt->heartbeat.lock () : nullptr;
        if (!attempt || !heartbeat || heartbeat->stop.load (std::memory_order_acquire)
            || remaining_until (attempt->deadline_at, (*attempt->runtime->_lease_now) ())
                 <= std::chrono::milliseconds::zero ())
            co_return std::nullopt;
        auto completion = std::make_shared<task_completion_source_t<std::optional<result_t<T>>>> ();
        auto ready = completion->task ();
        {
            std::lock_guard lock (heartbeat->gate);
            if (heartbeat->stop.load (std::memory_order_acquire))
                co_return std::nullopt;
            attempt->expire = [completion] {
                completion->complete (result_t<std::optional<result_t<T>>>::success (std::nullopt));
            };
        }
        detail::observe_task_terminal (
          pending, [weak_attempt, completion] (const result_t<T> &result) {
              if (auto active = weak_attempt.lock ()) {
                  completion->complete (result_t<std::optional<result_t<T>>>::success (
                    remaining_until (active->deadline_at, (*active->runtime->_lease_now) ())
                        > std::chrono::milliseconds::zero ()
                      ? std::optional<result_t<T>>{result}
                      : std::nullopt));
              }
          });
        attempt.reset ();
        auto result = co_await std::move (ready);
        if (auto active = weak_attempt.lock ()) {
            if (auto heartbeat = active->heartbeat.lock ()) {
                std::lock_guard lock (heartbeat->gate);
                active->expire = {};
            }
        }
        co_return result;
    }

    static void register_repository_operation (
      const std::shared_ptr<std::vector<std::shared_ptr<repository_operation_t>>> &operations,
      std::shared_ptr<repository_operation_t> operation);

    template <typename T, typename Start>
    static task_t<T> retain_repository_operation (location_runtime_t *runtime,
                                                  std::shared_ptr<state_lane_t> lane,
                                                  std::shared_ptr<store_outage_t> episode,
                                                  Start start)
    {
        // Only physical submission enters the drain lane; logical recovery keeps
        // its caller's continuation context and the episode's original terminal.
        auto completion = std::make_shared<task_completion_source_t<T>> ();
        auto submitted =
          lane->run_task ([runtime, episode, start = std::move (start), completion] () mutable {
              if (episode->owner->stop.load (std::memory_order_acquire)) {
                  completion->complete (result_t<T>::failure (framework_error_kind_t::shutting_down,
                                                              "Location recovery stopped"));
                  return;
              }
              auto operation = std::make_shared<repository_operation_t> ();
              auto retained = std::make_shared<task_t<T>> (start ());
              register_repository_operation (runtime->_repository_operations, operation);
              detail::observe_task_terminal (
                *retained, [operation, retained, completion] (const result_t<T> &result) {
                    completion->complete (result);
                    operation->drained.complete (result_t<void>::success ());
                });
              operation->submitted.complete (result_t<void>::success ());
          });
        detail::observe_task_terminal (submitted, [completion] (const result_t<void> &result) {
            if (!result)
                completion->complete (
                  detail::propagate_failure<T> (result, "Location recovery submission failed"));
        });
        return completion->task ();
    }

    static task_t<authority_read_result_t> confirm_preservation (
      task_t<authority_compare_exchange_result_t> pending,
      std::shared_ptr<store_outage_t> episode,
      std::shared_ptr<std::function<std::chrono::steady_clock::time_point ()>> now,
      std::function<task_t<void> (authority_snapshot_t)> apply,
      std::chrono::steady_clock::time_point deadline);

    static task_t<serial_execution_queue_t::execution_operation_t>
    recover_execution (location_runtime_t *runtime,
                       std::shared_ptr<state_lane_t> lane,
                       std::shared_ptr<store_outage_t> episode,
                       std::shared_ptr<std::function<std::chrono::steady_clock::time_point ()>> now,
                       authority_key_t key,
                       authority_snapshot_t fence,
                       std::function<task_t<void> (authority_snapshot_t)> apply,
                       location_owner_token_t token,
                       std::shared_ptr<task_t<bool>> publication,
                       std::chrono::milliseconds timeout);

    static task_t<void>
    join_execution_recovery (std::shared_ptr<std::vector<task_t<void>>> recoveries,
                             std::shared_ptr<task_t<void>> previous);

    static task_t<void> finish_execution_recovery (
      std::shared_ptr<task_t<void>> recovery,
      std::shared_ptr<state_lane_t> lane,
      std::shared_ptr<std::shared_ptr<const owner_lease_snapshot_t>> owner_lease,
      std::shared_ptr<std::atomic<std::uint64_t>> gate,
      std::shared_ptr<std::vector<execution_observer_t>> observers,
      std::shared_ptr<store_outage_t> episode,
      location_owner_token_t token,
      std::shared_ptr<std::function<std::chrono::steady_clock::time_point ()>> now);

    static task_t<void> heartbeat_accept (std::shared_ptr<heartbeat_attempt_t> attempt,
                                          location_owner_token_t token,
                                          std::chrono::system_clock::time_point expires_at,
                                          std::chrono::system_clock::time_point store_now,
                                          std::chrono::steady_clock::time_point started_at,
                                          bool renewal = false);

    static task_t<void> heartbeat_failure (std::shared_ptr<heartbeat_attempt_t> attempt,
                                           std::string message);

    static task_t<std::optional<owner_lease_read_result_t>>
    heartbeat_confirm (std::shared_ptr<heartbeat_attempt_t> attempt,
                       std::string &failure,
                       std::optional<location_owner_token_t> expected_token = std::nullopt);

    static task_t<lease_renew_outcome_t>
    heartbeat_renew_once_async (std::weak_ptr<heartbeat_attempt_t> weak_attempt,
                                double lateness_seconds = 0);

    void release_cancelled_claim (std::chrono::steady_clock::time_point deadline_at) noexcept;

    static std::string make_owner_id ();

    void stop_heartbeat () noexcept;

    void heartbeat_loop (std::shared_ptr<heartbeat_owner_t> heartbeat,
                         std::chrono::steady_clock::time_point initial_operation_started_at);

    template <typename Now, typename Wait>
    void heartbeat_loop (std::shared_ptr<heartbeat_owner_t> heartbeat,
                         std::chrono::steady_clock::time_point initial_operation_started_at,
                         Now now,
                         Wait wait)
    {
        constexpr auto *wait_site = "location/heartbeat-input";
        auto operation_started_at = initial_operation_started_at;
        while (!heartbeat->stop.load (std::memory_order_acquire)) {
            const auto scheduled_at = operation_started_at + _options.owner_lease_renew_interval;
            std::unique_lock lock (heartbeat->gate);
            if (!heartbeat->current
                || (heartbeat->current->task && heartbeat->current->task->await_ready ())) {
                wait (
                  heartbeat->wake, lock, remaining_until (scheduled_at, now ()),
                  [&] { return heartbeat->stop.load (std::memory_order_acquire); }, wait_site);
                if (heartbeat->stop.load (std::memory_order_acquire))
                    break;
                heartbeat->current.reset ();
            } else {
                auto attempt = heartbeat->current;
                const auto remaining =
                  remaining_until (attempt->deadline_at, (*attempt->runtime->_lease_now) ());
                if (remaining <= std::chrono::milliseconds::zero ()) {
                    auto expire = std::exchange (attempt->expire, {});
                    lock.unlock ();
                    if (expire)
                        expire ();
                    else {
                        lock.lock ();
                        runtime::infrastructure_wait_guard::condition_wait_for (
                          heartbeat->wake, lock, _options.owner_lease_renew_interval,
                          [&] { return heartbeat->stop.load (std::memory_order_acquire); },
                          wait_site,
                          runtime::infrastructure_wait_guard::wait_relation_t::own_input);
                    }
                    continue;
                }
                runtime::infrastructure_wait_guard::condition_wait_for (
                  heartbeat->wake, lock, remaining,
                  [&] {
                      return heartbeat->stop.load (std::memory_order_acquire)
                             || (attempt->task && attempt->task->await_ready ());
                  },
                  wait_site, runtime::infrastructure_wait_guard::wait_relation_t::own_input);
                continue;
            }
            const auto started_at = now ();
            const auto lateness = started_at - scheduled_at;
            operation_started_at = started_at;
            auto attempt = std::make_shared<heartbeat_attempt_t> (
              this, started_at, started_at + _options.owner_lease_renew_timeout, heartbeat);
            heartbeat->current = attempt;
            lock.unlock ();
            attempt->task.emplace (heartbeat_renew_once_async (
              attempt, std::chrono::duration<double> (lateness).count ()));
            detail::observe_task_terminal (*attempt->task,
                                           [weak_heartbeat = std::weak_ptr{heartbeat}] (
                                             const result_t<lease_renew_outcome_t> &) {
                                               if (auto owner = weak_heartbeat.lock ()) {
                                                   std::lock_guard lock (owner->gate);
                                                   owner->wake.notify_all ();
                                               }
                                           });
        }
    }

    task_t<void> drain_repository_operations () const;

    void record_failure (std::string message) const
    {
        _lane->run_checked ([&] { record_failure_on_lane (std::move (message)); }).get ();
    }

    void record_failure_on_lane (std::string message) const
    {
        update_owner_lease_on_lane ([] (auto &lease) { lease.healthy = false; });
        _last_error = std::move (message);
    }

    location_repository_t *_store;
    location_options_t _options;
    std::string _owner_id;
    std::shared_ptr<std::function<std::chrono::steady_clock::time_point ()>> _lease_now =
      std::make_shared<std::function<std::chrono::steady_clock::time_point ()>> (
        &std::chrono::steady_clock::now);
    std::shared_ptr<std::atomic<std::uint64_t>> _execution_gate =
      std::make_shared<std::atomic<std::uint64_t>> (
        static_cast<std::uint64_t> (execution_gate_state_t::open));
    std::atomic_bool _draining = false;
    std::vector<std::pair<std::string, std::string>> _metric_scopes;
    std::shared_ptr<framework::detail::monitoring_runtime_state_t> _monitoring;
    mutable std::atomic<lifecycle_t> _lifecycle{lifecycle_t::idle};
    std::thread _heartbeat;
    std::shared_ptr<heartbeat_owner_t> _heartbeat_state = std::make_shared<heartbeat_owner_t> ();
    // Lane teardown finishes accepted turns before their state is destroyed.
    mutable std::shared_ptr<std::shared_ptr<const owner_lease_snapshot_t>> _owner_lease{
      std::make_shared<std::shared_ptr<const owner_lease_snapshot_t>> (
        std::make_shared<const owner_lease_snapshot_t> ())};
    mutable std::optional<std::string> _last_error;
    std::shared_ptr<std::vector<std::shared_ptr<repository_operation_t>>> _repository_operations =
      std::make_shared<std::vector<std::shared_ptr<repository_operation_t>>> ();
    std::shared_ptr<repository_operation_t> _reply_renewal;
    std::optional<std::chrono::system_clock::time_point> _next_reply_scan;

    // Owner subscriptions contain no retained object inventory or Ready evidence.
    descriptor_publisher_t _descriptor_publisher;
    std::function<void ()> _descriptor_renewal;
    std::function<void ()> _unconfirmed_reservation_renewal;
    std::shared_ptr<owner_lease_ended_registry_t> _owner_lease_ended =
      std::make_shared<owner_lease_ended_registry_t> ();
    std::shared_ptr<std::vector<execution_observer_t>> _execution_discard_requests =
      std::make_shared<std::vector<execution_observer_t>> ();
    mutable std::shared_ptr<state_lane_t> _lane = std::make_shared<state_lane_t> ();
};

} // namespace zlink::framework::runtime
