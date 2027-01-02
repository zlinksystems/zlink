/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include <zlink/framework/detail/deadline_scheduler.hpp>

#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/execution/infrastructure_wait_guard.hpp"
#include "runtime/locations/execution_right.hpp"
#include "runtime/locations/object_creation.hpp"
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
#include <map>
#include <memory>
#include <map>
#include <mutex>
#include <random>
#include <set>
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
    generation_exhausted,
    store_changed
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

class renewal_gate_t;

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
        // The next renewal starts without waiting for its interval.
        bool renew_now = false;
        std::shared_ptr<heartbeat_attempt_t> current;
        task_completion_source_t<void> discovery_changed;

        bool request_stop ()
        {
            std::lock_guard lock (gate);
            return !stop.exchange (true, std::memory_order_acq_rel);
        }

        void notify (bool reconcile = false);
    };

    struct owner_lease_snapshot_t
    {
        // Another Store gets another owner ID (Location runtime §5.1).
        std::string owner_id;
        std::optional<location_owner_token_t> token;
        // The Store holds the descriptors that record this token.
        bool published = false;
        bool activation_pending = false;
        bool healthy = false;
        std::optional<std::chrono::system_clock::time_point> renewed_at;
        // Changes with each renewal and each execution decision; see owner_lease_observation ().
        std::uint64_t observation = 0;
    };

    struct execution_observer_t
    {
        std::function<task_t<void> (serial_execution_queue_t::execution_admission_t)> discard;
        std::function<void (authority_key_t, authority_snapshot_t)> observe;
        std::function<void ()> resume;
        std::function<task_t<std::set<std::string>> (isolated_authorities_t, isolation_attempt_t)>
          isolate;
    };

    // The execution right and whether it decides yet. A runtime that never asked for a lease does
    // not run a host, so nothing is closed for it.
    struct execution_state_t
    {
        explicit execution_state_t (execution_right_t::options_t options,
                                    std::function<void ()> changed) :
            right (options, std::move (changed))
        {
        }

        bool open ()
        {
            return !governed.load (std::memory_order_acquire)
                   || right.decision ().state == execution_right_t::state_t::open;
        }

        execution_right_t right;
        std::atomic_bool governed = false;
    };

    // The creations that began since the last discard.
    struct creations_t
    {
        std::uint64_t term;
        std::stop_source discard;
    };

    // The claim or renewal that the heartbeat has under way. One that ends without a result, for
    // example by an exception, is unresolved.
    class lease_request_t
    {
      public:
        explicit lease_request_t (std::shared_ptr<execution_state_t> execution);
        ~lease_request_t ();
        lease_request_t (const lease_request_t &) = delete;
        lease_request_t &operator= (const lease_request_t &) = delete;

        void restart ();
        execution_right_t::lease_attempt_t settle () noexcept;
        const execution_right_t::lease_attempt_t &attempt () const noexcept { return _attempt; }

      private:
        std::shared_ptr<execution_state_t> _execution;
        execution_right_t::lease_attempt_t _attempt;
        bool _settled = false;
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
    };

    struct repository_operation_t
    {
        virtual ~repository_operation_t () = default;
        virtual void stop_observation () {}
        virtual void progress (location_owner_token_t) {}
        virtual std::optional<std::string> failure () const { return std::nullopt; }
        task_completion_source_t<void> drained;
    };

    // Runs its Store cleanup on every owner lease renewal until the cleanup reports an end.
    using discarded_cleanup_t = std::function<task_t<bool> (location_owner_token_t)>;
    struct discarded_authority_t : repository_operation_t,
                                   std::enable_shared_from_this<discarded_authority_t>
    {
        discarded_authority_t (discarded_cleanup_t cleanup, task_t<void> settled);

        mutable std::mutex mutex;
        discarded_cleanup_t cleanup;
        std::function<void ()> stop_waiting;
        task_t<void> settled;
        std::shared_ptr<task_t<bool>> pending;
        bool in_progress = false;
        bool observation_stopped = false;

        bool pending_ready () const;
        std::optional<std::string> failure () const override;

        void progress (location_owner_token_t owner) override;

        void stop_observation () override;
    };

    // Reads the MeshNode descriptors of the whole namespace.
    struct object_host_scan_t : repository_operation_t
    {
        std::stop_source cancellation;

        void stop_observation () override { cancellation.request_stop (); }
    };

    // Repeats descriptor publication off the lease lane after a renewal or claim.
    struct heartbeat_publish_op_t : repository_operation_t
    {
        std::stop_source cancellation;

        void stop_observation () override { cancellation.request_stop (); }
    };

    // Runs post-heartbeat cleanups and renewal callbacks off the lease lane.
    struct heartbeat_followup_op_t : repository_operation_t
    {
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
        void stop_waiting (const std::string &key);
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
                owner = std::atomic_load (&_heartbeat_state)] (
                 discarded_cleanup_t cleanup, task_t<void> settled,
                 std::function<bool ()> watch = {}, std::function<void ()> stop_waiting = {}) {
            auto register_cleanup =
              [lane, operations, lease, owner, cleanup = std::move (cleanup),
               watch = std::move (watch), stop_waiting = std::move (stop_waiting),
               settled = std::make_shared<task_t<void>> (std::move (settled))] () mutable {
                  if (owner->stop.load (std::memory_order_acquire)) {
                      if (!watch)
                          return;
                      throw framework_exception_t (framework_error_kind_t::shutting_down,
                                                   "Location runtime is stopping");
                  }
                  auto operation = std::make_shared<discarded_authority_t> (std::move (cleanup),
                                                                            std::move (*settled));
                  operation->stop_waiting = std::move (stop_waiting);
                  // Store cleanup still waits for local discard and accepted
                  // membership additions to settle.
                  register_repository_operation (operations, operation);
                  // Publish the reservation only on the lane that accepted its cleanup.
                  if (watch && !watch ()) {
                      operations->pop_back ();
                      return;
                  }
                  detail::observe_task_terminal (
                    operation->settled, [lane, lease, owner, operation] (const auto &) {
                        auto progress = [lease, owner, operation] {
                            if (owner->stop.load (std::memory_order_acquire))
                                return;
                            const auto current =
                              std::atomic_load_explicit (lease.get (), std::memory_order_acquire);
                            // Without a lease the next claim progresses the cleanup.
                            if (current->token)
                                operation->progress (*current->token);
                        };
                        if (lane->is_on_lane ())
                            progress ();
                        else
                            lane->try_post (std::move (progress));
                    });
              };
            if (!lane->is_on_lane ())
                return lane->run_task (std::move (register_cleanup));
            register_cleanup ();
            return task_t<void> (result_t<void>::success ());
        };
    }

  public:
    struct observation_status_t
    {
        std::optional<std::string> last_error;
        bool owner_lease_healthy;
        std::optional<std::chrono::system_clock::time_point> owner_lease_renewed_at;
        // Grows when the host discards its objects.
        std::uint64_t execution_term;
        bool execution_open;
    };

    task_t<observation_status_t> observation_status_task () const;

    explicit location_runtime_t (
      location_repository_t &store,
      location_options_t options = {},
      std::string owner_id = make_owner_id (),
      std::function<void (authority_key_t,
                          std::optional<std::string>,
                          std::optional<std::uint64_t>)> observe_route = {});

    location_runtime_t (
      location_repository_t &store,
      location_options_t options,
      std::function<void (
        authority_key_t, std::optional<std::string>, std::optional<std::uint64_t>)> observe_route) :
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

    // Describes the host before start (). An Object Server applies rule 3 of §5.1. Such a host
    // also stays closed after each claim until republish_descriptors () succeeded.
    void configure_host (bool creates_objects);

    // The policy of an object created now: it ends with the current term.
    serial_execution_queue_t::execution_admission_t execution_policy () const;
    // The policy of what lives as long as the host, such as its Entry Spot.
    serial_execution_queue_t::execution_admission_t host_execution_policy () const;
    // Gives the policy of an object created at the time of the call.
    std::function<serial_execution_queue_t::execution_admission_t ()>
    execution_policy_factory () const;

    // The clock alone cannot change the current decision before this time.
    std::chrono::steady_clock::time_point execution_valid_until () const;

    // One creation of an object on this host starts.
    object_creation_t begin_creation () const;

    // Location runtime §5.1: orders a new creation of the same ID after the previous discarded
    // generation has been detached from local registration (never waiting for app callbacks).
    std::shared_ptr<void> begin_local_discard (const authority_key_t &key) const;
    task_t<void> await_local_discard (const authority_key_t &key,
                                      std::chrono::steady_clock::time_point deadline =
                                        std::chrono::steady_clock::time_point::max (),
                                      std::stop_token cancellation = {}) const;
    std::size_t local_discard_slot_count () const;

    // What a mesh node tells the execution right. The returned value may outlive this runtime.
    std::shared_ptr<execution_right_t> execution_right () const
    {
        return {_execution, &_execution->right};
    }

    // probe asks one connection to confirm the Store again (rule 4). It must not wait.
    task_t<void> on_peer_confirmation (
      std::function<void (const peer_connection_t &, std::uint64_t confirmation)> probe);

    // The owner IDs of the Object Servers in a complete MeshNode descriptor list of one MeshName
    // of this host.
    task_t<void> object_hosts_listed (std::string mesh_name, std::vector<std::string> owner_ids);

    // Called on the runtime's lane when the host drops its Store and joins another one.
    void on_store_replaced (std::function<void ()> replaced);

    template <typename Request>
    task_t<void> on_execution_discard (
      Request request,
      std::function<void (authority_key_t, authority_snapshot_t)> observe = {},
      std::function<void ()> resume = {},
      std::function<task_t<std::set<std::string>> (isolated_authorities_t, isolation_attempt_t)>
        isolate = {})
    {
        return _lane->run_task ([this, request = std::move (request), observe = std::move (observe),
                                 resume = std::move (resume),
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
               std::move (observe), std::move (resume), std::move (isolate)});
        });
    }

    task_t<void> cleanup_committed_inventory (aggregate_fence_t fence,
                                              location_owner_token_t target,
                                              std::string mesh) const;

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
            return submit (
              [store, watched, key] (location_owner_token_t owner) {
                  return discarded_reservations_t::cleanup (watched, *store, key,
                                                            std::move (owner));
              },
              task_t<void> (result_t<void>::success ()),
              [watched, reservation = std::move (reservation)] () mutable {
                  return watched->add (std::move (reservation));
              },
              [watched, key] { watched->stop_waiting (key); });
        };
    }

    using owner_lease_ended_listener_t = std::function<void ()>;

    // Registers a non-blocking, exception-isolated listener invoked whenever the current
    // owner lease token ends (stale lease, exact different token during recovery, execution
    // discard, or runtime stop). Returns an unsubscribe handle safe to destroy after
    // location_runtime_t teardown. Listener runs without holding heartbeat locks.
    std::function<void ()> on_owner_lease_ended (owner_lease_ended_listener_t listener) const;

    task_t<void> set_unconfirmed_reservation_renewal (std::function<void ()> renew)
    {
        auto inflight = co_await _lane->run_task ([this, renew = std::move (renew)] () mutable {
            _unconfirmed_reservation_renewal = std::move (renew);
            return std::exchange (_unconfirmed_reservation_renewal_inflight, {});
        });
        for (const auto &operation : inflight)
            co_await operation->drained.task ();
    }

    using descriptor_publisher_t = std::function<task_t<bool> (
      location_write_intent_t, std::stop_token, std::chrono::steady_clock::time_point)>;

    task_t<void> set_descriptor_publisher (descriptor_publisher_t publish,
                                           std::stop_token owner_cancellation = {});

    task_t<void> set_descriptor_activation (descriptor_publisher_t activate)
    {
        return _lane->run_task ([this, activate = std::move (activate)] () mutable {
            _activate_descriptors = std::move (activate);
        });
    }

    task_t<void> set_descriptor_renewal (std::function<void ()> renew)
    {
        auto inflight = co_await _lane->run_task ([this, renew = std::move (renew)] () mutable {
            _descriptor_renewal = std::move (renew);
            return std::exchange (_descriptor_renewal_inflight, {});
        });
        for (const auto &operation : inflight)
            co_await operation->drained.task ();
    }

    task_t<std::optional<location_owner_token_t>>
    republish_descriptors (location_write_intent_t intent,
                           std::stop_token cancellation,
                           std::chrono::steady_clock::time_point deadline);

    std::string owner_id () const { return owner_lease ()->owner_id; }

    const location_options_t &options () const noexcept { return _options; }

    std::optional<location_owner_token_t> current_owner_token () const
    {
        const auto observation = current_owner_observation ();
        return observation ? std::make_optional (*observation) : std::nullopt;
    }

    std::shared_ptr<const location_owner_token_t> current_owner_observation () const;

    std::optional<location_owner_token_t> descriptor_publication_owner () const;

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

    bool owner_lease_healthy () const noexcept { return owner_lease ()->healthy; }

    // This host holds a lease and may take new work.
    bool owner_lease_usable () const { return current_owner_observation () != nullptr; }

    std::optional<std::chrono::system_clock::time_point> owner_lease_renewed_at () const
    {
        return owner_lease ()->renewed_at;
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
    bool cleanup_owner (
      std::optional<std::chrono::steady_clock::time_point> requested_deadline_at = std::nullopt,
      renewal_gate_t *renewals = nullptr,
      std::stop_token cleanup_deadline = {}) noexcept;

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

    // Compared for equality only: another value means that the lease was renewed or the execution
    // decision changed since. Observers do not create a second lease state.
    std::uint64_t owner_lease_observation () const { return owner_lease ()->observation; }

    auto descriptor_publication_observation (std::uint64_t observed) const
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

    task_t<void> wait_for_owner_lease_change (std::uint64_t observed) const;


  private:
    void require_stop () const noexcept
    {
        // Store work and lease deadlines can exist before start().
        auto idle = lifecycle_t::idle;
        _lifecycle.compare_exchange_strong (idle, lifecycle_t::needs_drain);
    }

    bool cleanup_owner_records (std::chrono::steady_clock::time_point deadline_at) noexcept;

    void record_lease_metric_on_lane (bool failure, double seconds = 0) const;

    std::shared_ptr<const owner_lease_snapshot_t> owner_lease () const
    {
        return std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire);
    }

    template <typename Work> void update_owner_lease_on_lane (Work work) const
    {
        auto lease = *owner_lease ();
        work (lease);
        std::atomic_store_explicit (
          _owner_lease.get (),
          std::shared_ptr<const owner_lease_snapshot_t> (
            std::make_shared<const owner_lease_snapshot_t> (std::move (lease))),
          std::memory_order_release);
    }

    void clear_owner_lease_on_lane () const
    {
        bool had_token = false;
        update_owner_lease_on_lane ([&] (auto &lease) {
            had_token = lease.token.has_value ();
            lease.token.reset ();
            lease.published = false;
            lease.activation_pending = false;
            ++lease.observation;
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

    static serial_execution_queue_t::execution_admission_t
    execution_policy (std::shared_ptr<execution_state_t> execution);

    enum class execution_update_state_t : std::uint8_t
    {
        idle = 0,
        running = 1,
        pending = 2
    };

    // Applies the current decision of the execution right in one lane turn. Changes that arrive
    // before or during the turn trigger a follow-up pass on the lane without recursion.
    static void request_execution_update (
      location_runtime_t *runtime,
      const std::shared_ptr<state_lane_t> &lane,
      const std::shared_ptr<std::atomic<execution_update_state_t>> &state) noexcept;
    void update_execution_on_lane ();
    std::chrono::steady_clock::time_point
    steady_time (execution_right_t::clock_t::time_point at) const;
    void schedule_execution_deadline_on_lane (execution_right_t::clock_t::time_point valid_until);
    void cancel_execution_deadline_on_lane ();
    void discard_executions_on_lane ();
    static task_t<void> discard_executions (
      std::function<task_t<void> (serial_execution_queue_t::execution_admission_t)> discard,
      serial_execution_queue_t::execution_admission_t admission);
    void confirm_peers_on_lane ();

    // Drops the Store that was used under this owner ID; the next renewal joins the current one
    // with another owner ID (§5.1).
    void replace_store_on_lane (const std::string &owner_id);
    void identify_store ();
    void renew_now ();
    void descriptors_published_on_lane (const location_owner_token_t &token);
    // Rule 3 needs to know whether another host could take the objects of this one.
    void scan_object_hosts_on_lane ();
    bool names_other_host_on_lane (const std::vector<std::string> &owner_ids) const;
    static task_t<std::vector<std::string>> list_object_hosts (location_repository_t &store,
                                                               std::stop_token cancellation);

    std::optional<location_owner_token_t> current_owner_token_unchecked () const
    {
        return owner_lease ()->token;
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

    static task_t<void> heartbeat_accept (std::shared_ptr<heartbeat_attempt_t> attempt,
                                          execution_right_t::lease_attempt_t lease_attempt,
                                          location_owner_token_t token,
                                          std::chrono::system_clock::time_point expires_at,
                                          std::chrono::system_clock::time_point store_now,
                                          bool renewal);

    void schedule_heartbeat_publish_on_lane (std::chrono::steady_clock::time_point deadline_at);
    static task_t<void>
    run_heartbeat_publish_async (location_runtime_t *runtime,
                                 std::shared_ptr<heartbeat_publish_op_t> operation,
                                 std::chrono::steady_clock::time_point deadline_at);

    // The Store showed another token or none.
    static task_t<void> heartbeat_lost (std::shared_ptr<heartbeat_attempt_t> attempt,
                                        execution_right_t::lease_attempt_t lease_attempt,
                                        location_owner_token_t token);

    static task_t<void> heartbeat_failure (std::shared_ptr<heartbeat_attempt_t> attempt,
                                           std::string message);

    static task_t<std::optional<owner_lease_read_result_t>>
    heartbeat_confirm (std::shared_ptr<heartbeat_attempt_t> attempt, std::string &failure);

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
                  [&] {
                      return heartbeat->stop.load (std::memory_order_acquire)
                             || heartbeat->renew_now;
                  },
                  wait_site);
                if (heartbeat->stop.load (std::memory_order_acquire))
                    break;
                heartbeat->renew_now = false;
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
    std::shared_ptr<std::function<std::chrono::steady_clock::time_point ()>> _lease_now =
      std::make_shared<std::function<std::chrono::steady_clock::time_point ()>> (
        &std::chrono::steady_clock::now);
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
    std::shared_ptr<heartbeat_publish_op_t> _heartbeat_publish;
    bool _heartbeat_publish_pending = false;
    std::chrono::steady_clock::time_point _heartbeat_publish_pending_deadline{};
    std::vector<std::shared_ptr<repository_operation_t>> _descriptor_renewal_inflight;
    std::vector<std::shared_ptr<repository_operation_t>> _unconfirmed_reservation_renewal_inflight;

    // Owner subscriptions contain no retained object inventory or Ready evidence.
    descriptor_publisher_t _descriptor_publisher;
    descriptor_publisher_t _activate_descriptors;
    std::function<void ()> _descriptor_renewal;
    std::function<void ()> _unconfirmed_reservation_renewal;
    std::shared_ptr<owner_lease_ended_registry_t> _owner_lease_ended =
      std::make_shared<owner_lease_ended_registry_t> ();
    std::shared_ptr<std::vector<execution_observer_t>> _execution_discard_requests =
      std::make_shared<std::vector<execution_observer_t>> ();
    // Dedicated single-thread executor keeps lease turns off the shared infrastructure pool.
    std::shared_ptr<offload_executor_t> _lease_executor =
      std::make_shared<offload_executor_t> (1, "zlink-loc-lease");
    mutable std::shared_ptr<state_lane_t> _lane = std::make_shared<state_lane_t> (_lease_executor);

    std::shared_ptr<std::atomic<execution_update_state_t>> _execution_update_requested =
      std::make_shared<std::atomic<execution_update_state_t>> (execution_update_state_t::idle);
    std::shared_ptr<execution_state_t> _execution;
    // The rest belongs to the lane.
    // The term whose older objects were already told to clean up.
    std::uint64_t _discarded_before;
    std::shared_ptr<creations_t> _creations;
    bool _execution_open = false;
    std::uint64_t _confirmation_requested = execution_right_t::no_confirmation;
    std::shared_ptr<detail::deadline_state_t> _execution_deadline;
    // A host with descriptors opens only after they were published. The heartbeat repeats the
    // publication, but the startup of the host makes the first one.
    bool _publishes_descriptors = false;
    bool _published_descriptors = false;
    // The start of the first claim since the last answer to a claim. A later read may show that
    // this one succeeded.
    std::optional<execution_right_t::clock_t::time_point> _unanswered_claim;
    bool _creates_objects = false;
    std::set<std::string> _own_owner_ids;
    // For each MeshName of this host: does its latest list name another Object Server?
    std::map<std::string, bool> _listed_object_hosts;
    std::shared_ptr<object_host_scan_t> _object_host_scan;
    std::vector<std::function<void (const peer_connection_t &, std::uint64_t)>> _peer_probes;
    std::vector<std::function<void ()>> _store_replaced;

    struct local_discard_registry_t
    {
        mutable std::mutex mutex;
        std::atomic<std::size_t> active_slots{0};
        std::unordered_map<std::string,
                           std::vector<std::shared_ptr<task_completion_source_t<void>>>>
          slots;
    };
    std::shared_ptr<local_discard_registry_t> _local_discards =
      std::make_shared<local_discard_registry_t> ();
    std::shared_ptr<execution_open_waiters_t> _execution_open_waiters =
      std::make_shared<execution_open_waiters_t> ();
};

} // namespace zlink::framework::runtime
