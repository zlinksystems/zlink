/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/location_runtime.hpp"
#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/diagnostic_stderr.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/locations/relocation_completion_store.hpp"
#include <service_wire_validator.generated.hpp>

namespace zlink::framework::detail
{

using runtime::protocol::service_wire::CONSTANTS;

std::chrono::milliseconds default_owner_lease_renew_interval () noexcept
{
    return std::chrono::milliseconds{CONSTANTS.owner_lease_renew_interval_ms};
}
std::chrono::milliseconds default_owner_lease_ttl () noexcept
{
    return std::chrono::milliseconds{CONSTANTS.owner_lease_ttl_ms};
}
std::chrono::milliseconds default_owner_lease_renew_timeout () noexcept
{
    return std::chrono::milliseconds{CONSTANTS.owner_lease_renew_timeout_ms};
}
std::chrono::milliseconds default_owner_lease_fencing_margin () noexcept
{
    return std::chrono::milliseconds{CONSTANTS.owner_lease_fencing_margin_ms};
}

} // namespace zlink::framework::detail

namespace zlink::framework::runtime
{

task_t<void> location_runtime_t::heartbeat_accept (std::shared_ptr<heartbeat_attempt_t> attempt,
                                                   location_owner_token_t token,
                                                   std::chrono::system_clock::time_point expires_at,
                                                   std::chrono::system_clock::time_point store_now,
                                                   std::chrono::steady_clock::time_point started_at,
                                                   bool renewal)
{
    auto *runtime = attempt->runtime;
    const auto [recovering, publishing] =
      co_await lease_lane (attempt, [runtime, token, expires_at, store_now, started_at, renewal,
                                     requested_outage = attempt->requested_outage] {
          const auto admission_lifetime =
            expires_at > store_now + runtime->_options.owner_lease_fencing_margin
              ? expires_at - store_now - runtime->_options.owner_lease_fencing_margin
              : std::chrono::system_clock::duration::zero ();
          const auto admission_deadline =
            started_at
            + std::chrono::duration_cast<std::chrono::steady_clock::duration> (admission_lifetime);
          runtime->require_stop ();
          bool recovering = false;
          bool publishing = false;
          runtime->update_owner_lease_on_lane ([&] (auto &lease) {
              publishing =
                runtime->_descriptor_publisher && lease.last_successful_lease
                && (lease.last_successful_lease->token.lease_generation != token.lease_generation
                    || (lease.token && !lease.admission_deadline));
              recovering = runtime->observe_successful_lease_on_lane (
                lease, token, started_at, admission_deadline, renewal, requested_outage);
              lease.token = token;
              lease.healthy = true;
              lease.renewed_at = store_now;
              if (publishing)
                  lease.admission_deadline.reset ();
              else
                  lease.admission_deadline = admission_deadline;
          });
          runtime->_last_error.reset ();
          return std::pair{recovering, publishing};
      });
    const auto episode = recovering ? attempt->requested_outage : nullptr;
    std::shared_ptr<task_t<bool>> publication;
    if (publishing || (episode && episode->token.lease_generation != token.lease_generation)) {
        if (episode)
            publication = co_await lease_lane (attempt, [episode] { return episode->publication; });
        if (!publication || (publication->await_ready () && [&] {
                const auto result = detail::task_result_access_t::read (*publication);
                return !result || !result.value ();
            }())) {
            auto submitted = std::make_shared<task_completion_source_t<void>> ();
            auto write =
              runtime->republish_descriptors (location_write_intent_t::renew, attempt->cancellation,
                                              attempt->deadline_at, submitted);
            detail::observe_task_terminal (write, [submitted] (const auto &) {
                submitted->complete (result_t<void>::success ());
            });
            publication = std::make_shared<task_t<bool>> (detail::project_task_terminal<bool> (
              write, [lane = runtime->_lane, owner_lease = runtime->_owner_lease,
                      gate = runtime->_execution_gate, clock = runtime->_lease_now,
                      observers = runtime->_execution_discard_requests,
                      token] (const result_t<bool> &result) {
                  if (result && result.value ())
                      lane->run_sync ([&] {
                          update_owner_lease_on_lane (
                            owner_lease, gate, clock,
                            [&] (auto &lease) {
                                if (lease.token && lease.last_successful_lease
                                    && lease.token->lease_generation == token.lease_generation
                                    && lease.token->owner_id == token.owner_id)
                                    lease.admission_deadline =
                                      lease.last_successful_lease->admission_deadline;
                            },
                            observers);
                      });
                  return result;
              }));
            co_await submitted->task ();
            if (episode)
                co_await lease_lane (
                  attempt, [episode, publication] { episode->publication = publication; });
        }
        if (!episode)
            co_await detail::project_task_terminal<bool> (
              *publication, [] (const result_t<bool> &result) { return result; });
    }
    if (episode) {
        auto recovery = co_await lease_lane (attempt, [runtime, episode, token, publication] {
            auto recoveries = std::make_shared<std::vector<task_t<void>>> ();
            for (const auto &observer : *runtime->_execution_discard_requests)
                if (observer.recover)
                    recoveries->push_back (observer.recover (
                      execution_recovery_t{
                        token,
                        [runtime, lane = runtime->_lane, owner_lease = runtime->_owner_lease,
                         episode, now = runtime->_lease_now, token, publication,
                         timeout = runtime->_options.owner_lease_renew_timeout] (
                          authority_key_t key, authority_snapshot_t fence,
                          execution_record_t record) {
                            return recover_execution (
                              runtime, lane, owner_lease, episode, now, std::move (key),
                              std::move (fence), std::move (record), token, publication, timeout);
                        }},
                      episode->confirm_before.load ()));
                else if (publication)
                    recoveries->push_back (task_t<void> (result_t<void>::failure (
                      framework_error_kind_t::unavailable,
                      "Location execution owner has no recovery operation")));
            auto recovery = std::make_shared<task_t<void>> (
              join_execution_recovery (std::move (recoveries), episode->recovery));
            episode->recovery = recovery;
            return recovery;
        });
        auto finishing = finish_execution_recovery (
          recovery, runtime->_lane, runtime->_owner_lease, runtime->_execution_gate,
          runtime->_execution_discard_requests, episode, token, runtime->_lease_now);
        if (recovery->await_ready () && detail::task_result_access_t::read (*recovery))
            co_await finishing;
    }
    runtime->wake_owner_lease_observers ();
    co_await lease_lane (attempt, [runtime, token, store_now, renewal, publishing] {
        for (const auto &operation : *runtime->_repository_operations) {
            if (const auto failure = operation->failure ())
                runtime->_last_error = *failure;
            operation->progress (token);
        }
        // The retry of a changed descriptor does not wait for the objects of an outage.
        if (renewal && !publishing && !runtime->_draining && runtime->_descriptor_renewal)
            runtime->_descriptor_renewal ();
        auto *replies = runtime->_store->relocation_replies ();
        if (!replies || runtime->_draining || runtime->_reply_renewal
            || (runtime->_next_reply_scan && store_now < *runtime->_next_reply_scan))
            return;
        auto operation = std::make_shared<repository_operation_t> ();
        runtime->_reply_renewal = operation;
        register_repository_operation (runtime->_repository_operations, operation);
        operation->submitted.complete (result_t<void>::success ());
        auto finish = [runtime, lane = runtime->_lane,
                       operation] (const result_t<std::chrono::system_clock::time_point> &result) {
            if (!result)
                detail::format_diagnostic_stderr ([&] (std::ostream &line) {
                    line << "zlink relocation reply renewal failed: "
                         << (result.error () ? result.error ()->what () : "unknown error");
                });
            if (!lane->try_post (
                  [runtime, operation,
                   next_scan = result ? std::optional{result.value ()} : std::nullopt] {
                      if (next_scan)
                          runtime->_next_reply_scan = *next_scan;
                      runtime->_reply_renewal.reset ();
                      operation->drained.complete (result_t<void>::success ());
                  }))
                operation->drained.complete (result_t<void>::success ());
        };
        if (!infrastructure_executor ()->try_submit_internal ([replies, token, finish] {
                auto retained = std::make_shared<task_t<std::chrono::system_clock::time_point>> (
                  replies->renew_active (token));
                detail::observe_task_terminal (
                  *retained, [retained, finish] (const auto &result) { finish (result); });
            }))
            finish (result_t<std::chrono::system_clock::time_point>::failure (
              framework_error_kind_t::shutting_down, "Relocation reply renewal executor stopped"));
    });
}


task_t<std::optional<owner_lease_read_result_t>>
location_runtime_t::heartbeat_confirm (std::shared_ptr<heartbeat_attempt_t> attempt,
                                       std::string &failure,
                                       std::optional<location_owner_token_t> expected_token)
{
    auto *runtime = attempt->runtime;
    bool failed = false;
    try {
        if (attempt->cancellation.stop_requested ())
            co_return std::nullopt;
        if (auto heartbeat = attempt->heartbeat.lock ();
            heartbeat && heartbeat->stop.load (std::memory_order_acquire)
            || remaining_until (attempt->deadline_at, (*attempt->runtime->_lease_now) ())
                 <= std::chrono::milliseconds::zero ())
            co_return std::nullopt;
        auto response = co_await await_heartbeat_store (
          runtime->_store->read_owner_lease (runtime->_owner_id), attempt);
        if (!response) {
            co_await heartbeat_communication_failure (attempt);
            co_return std::nullopt;
        }
        if (!response->has_value ()) {
            failure = response->error () ? response->error ()->what ()
                                         : "owner lease confirmation read failed";

            failed = true;
        } else {
            auto read = response->value ();
            const bool ownership_lost = co_await lease_lane (attempt, [runtime, expected_token,
                                                                       &read] {
                const auto lease = std::atomic_load_explicit (runtime->_owner_lease.get (),
                                                              std::memory_order_acquire);
                const auto *found = std::get_if<owner_lease_found_t> (&read);
                if (!expected_token || !lease->outage || !lease->token
                    || lease->token->owner_id != expected_token->owner_id
                    || lease->token->lease_generation != expected_token->lease_generation || !found
                    || (found->token.owner_id == expected_token->owner_id
                        && found->token.lease_generation == expected_token->lease_generation))
                    return false;
                // An exact different token is ownership loss, even if expired.
                lease->outage->discard ();
                runtime->record_failure_on_lane ("owner lease changed during recovery");
                return true;
            });
            if (!ownership_lost)
                co_return read;
        }
    }
    catch (const std::exception &error) {
        failure = error.what ();
        failed = true;
    }
    if (failed) {
        co_await heartbeat_communication_failure (attempt);
        co_await heartbeat_failure (attempt, failure);
    }
    co_return std::nullopt;
}


task_t<location_runtime_t::lease_renew_outcome_t>
location_runtime_t::heartbeat_renew_once_async (std::weak_ptr<heartbeat_attempt_t> weak_attempt,
                                                double lateness_seconds)
{
    auto attempt = weak_attempt.lock ();
    if (!attempt)
        co_return lease_renew_outcome_t{};
    lease_renew_outcome_t outcome;
    auto *runtime = attempt->runtime;
    runtime_metrics_t metrics (runtime->_monitoring);
    const auto metrics_enabled = metrics.enabled ();
    const auto started_at = attempt->started_at;
    std::optional<std::string> unexpected_failure;
    try {
        const auto owner_token =
          co_await lease_lane (attempt, [runtime, attempt, metrics_enabled, lateness_seconds] {
              if (metrics_enabled && lateness_seconds > 0)
                  runtime->record_lease_metric_on_lane (false, lateness_seconds);
              attempt->requested_outage =
                std::atomic_load_explicit (runtime->_owner_lease.get (), std::memory_order_acquire)
                  ->outage;
              return runtime->current_owner_token_unchecked ();
          });
        if (auto heartbeat = attempt->heartbeat.lock ();
            heartbeat && heartbeat->stop.load (std::memory_order_acquire))
            co_return outcome;
        if (owner_token) {
            std::string failure = "owner lease renewal timed out";
            std::optional<owner_lease_renew_result_t> result;
            try {
                if (remaining_until (attempt->deadline_at, (*attempt->runtime->_lease_now) ())
                    <= std::chrono::milliseconds::zero ()) {
                    co_await heartbeat_communication_failure (attempt);
                    co_await heartbeat_failure (attempt, failure);
                    co_return outcome;
                }
                auto response = co_await await_heartbeat_store (
                  runtime->_store->renew_owner_lease (*owner_token,
                                                      runtime->_options.owner_lease_ttl),
                  attempt);
                if (response)
                    result = response->value ();
            }
            catch (const std::exception &error) {
                failure = error.what ();
            }
            if (result) {
                if (const auto *renewed = std::get_if<owner_lease_renewed_t> (&*result)) {
                    if (const char *trace = std::getenv ("ZLINK_CPP_AUTO_CONNECT_TRACE");
                        trace != nullptr && *trace != '\0') {
                        const auto completed_at = std::chrono::steady_clock::now ();
                        const auto registration =
                          runtime->_monitoring ? detail::diagnostic_event_sink_t::log_registration (
                                                   runtime->_monitoring->diagnostics_logger)
                                               : 0;
                        detail::format_diagnostic_stderr (
                          [&] (std::ostream &line) {
                              line << "zlink owner-lease renew monotonicMs="
                                   << std::chrono::duration_cast<std::chrono::milliseconds> (
                                        completed_at.time_since_epoch ())
                                        .count ()
                                   << " durationMs="
                                   << std::chrono::duration_cast<std::chrono::milliseconds> (
                                        completed_at - started_at)
                                        .count ()
                                   << " renewIntervalMs="
                                   << runtime->_options.owner_lease_renew_interval.count ()
                                   << " ttlMs=" << runtime->_options.owner_lease_ttl.count ();
                          },
                          registration);
                    }
                    co_await heartbeat_accept (attempt, *owner_token, renewed->lease_expires_at,
                                               renewed->store_now, started_at, true);
                    outcome.result = *renewed;
                    co_return outcome;
                }
                const bool recovering = co_await lease_lane (attempt, [runtime, attempt] {
                    attempt->requested_outage =
                      std::atomic_load_explicit (runtime->_owner_lease.get (),
                                                 std::memory_order_acquire)
                        ->outage;
                    if (!attempt->requested_outage)
                        runtime->clear_owner_lease_on_lane ();
                    return static_cast<bool> (attempt->requested_outage);
                });
                if (recovering) {
                    auto exact = co_await heartbeat_confirm (attempt, failure, owner_token);
                    const bool expired =
                      co_await lease_lane (attempt, [runtime, attempt, owner_token, &exact] {
                          const auto lease = std::atomic_load_explicit (
                            runtime->_owner_lease.get (), std::memory_order_acquire);
                          if (!exact || lease->outage != attempt->requested_outage || !lease->token
                              || lease->token->owner_id != owner_token->owner_id
                              || lease->token->lease_generation != owner_token->lease_generation
                              || !lease->last_successful_lease)
                              return false;
                          // Admission is lifetime minus margin. A new claim needs
                          // lifetime plus margin, rechecked after the exact read.
                          auto reclaim_after = lease->last_successful_lease->admission_deadline;
                          for (int margin = 0; margin != 2; ++margin) {
                              const auto available =
                                std::chrono::duration_cast<std::chrono::milliseconds> (
                                  std::chrono::steady_clock::time_point::max () - reclaim_after);
                              reclaim_after =
                                runtime->_options.owner_lease_fencing_margin > available
                                  ? std::chrono::steady_clock::time_point::max ()
                                  : reclaim_after + runtime->_options.owner_lease_fencing_margin;
                          }
                          const auto *found = std::get_if<owner_lease_found_t> (&*exact);
                          const bool reclaims =
                            (*runtime->_lease_now) () >= reclaim_after
                            && (!found || found->lease_expires_at <= found->store_now);
                          if (reclaims)
                              runtime->clear_owner_lease_on_lane ();
                          return reclaims;
                      });
                    if (!expired)
                        co_return outcome;
                }
                // The host gave up its token above, and every record of its objects names it.
                const auto [observers, observed_at] = co_await lease_lane (attempt, [runtime] {
                    std::optional<std::chrono::steady_clock::time_point> observed_at;
                    const auto episode = std::atomic_load_explicit (runtime->_owner_lease.get (),
                                                                    std::memory_order_acquire)
                                           ->outage;
                    if (episode && !episode->discarded.load (std::memory_order_acquire))
                        observed_at = episode->observed_at.load ();
                    else
                        runtime->discard_confirmed_objects_on_lane ();
                    return std::pair{*runtime->_execution_discard_requests, observed_at};
                });
                co_await discard_ended_executions (observers, observed_at);
                if (observed_at) {
                    // The objects confirmed under the ended token need the next one as well. Before
                    // the discards above end, this would retain the objects that they have to close.
                    const bool passed =
                      co_await lease_lane (attempt, [runtime, attempt, observed = *observed_at] {
                          const auto episode =
                            std::atomic_load_explicit (runtime->_owner_lease.get (),
                                                       std::memory_order_acquire)
                              ->outage;
                          if (episode && !episode->discarded.load (std::memory_order_acquire)) {
                              episode->observed_at.store (std::max (observed, attempt->started_at));
                              return false;
                          }
                          runtime->discard_confirmed_objects_on_lane ();
                          return true;
                      });
                    // T passed meanwhile, so nothing can move these objects to the next token.
                    if (passed)
                        co_await discard_ended_executions (observers, std::nullopt);
                }
            } else {
                co_await heartbeat_communication_failure (attempt);
                auto exact = co_await heartbeat_confirm (attempt, failure, owner_token);
                const auto *confirmed =
                  exact ? std::get_if<owner_lease_found_t> (&*exact) : nullptr;
                if (confirmed && confirmed->token.owner_id == owner_token->owner_id
                    && confirmed->token.lease_generation == owner_token->lease_generation
                    && confirmed->lease_expires_at > confirmed->store_now) {
                    co_await heartbeat_accept (attempt, confirmed->token,
                                               confirmed->lease_expires_at, confirmed->store_now,
                                               started_at);
                    outcome.result =
                      owner_lease_renewed_t{confirmed->lease_expires_at, confirmed->store_now};
                    co_return outcome;
                }
                if (metrics_enabled)
                    co_await lease_lane (attempt, [runtime] {
                        runtime->record_lease_metric_on_lane (true);
                        return true;
                    });
                co_await heartbeat_failure (attempt, std::move (failure));
                co_return outcome;
            }
        }

        const auto format = co_await await_heartbeat_store (
          runtime->_store->ensure_store_format (attempt->cancellation), attempt);
        if (!format || !*format) {
            co_await heartbeat_communication_failure (attempt);
            const auto *error = format ? format->error () : nullptr;
            co_await heartbeat_failure (attempt,
                                        error ? error->what ()
                                              : (format ? "Location Store conversion failed"
                                                        : "Location Store conversion timed out"));
            co_return outcome;
        }

        std::string failure = "owner lease claim timed out";
        std::optional<owner_lease_claim_result_t> claim;
        try {
            if (auto heartbeat = attempt->heartbeat.lock ();
                heartbeat && heartbeat->stop.load (std::memory_order_acquire))
                co_return outcome;
            if (remaining_until (attempt->deadline_at, (*attempt->runtime->_lease_now) ())
                <= std::chrono::milliseconds::zero ()) {
                co_await heartbeat_failure (attempt, failure);
                co_return outcome;
            }
            auto response = co_await await_heartbeat_store (
              runtime->_store->claim_owner_lease (runtime->_owner_id,
                                                  runtime->_options.owner_lease_ttl),
              attempt);
            if (response)
                claim = response->value ();
        }
        catch (const std::exception &error) {
            failure = error.what ();
        }
        if (!claim) {
            if (!attempt->cancellation.stop_requested ()) {
                auto exact = co_await heartbeat_confirm (attempt, failure);
                const auto *confirmed =
                  exact ? std::get_if<owner_lease_found_t> (&*exact) : nullptr;
                if (confirmed) {
                    co_await heartbeat_accept (attempt, confirmed->token,
                                               confirmed->lease_expires_at, confirmed->store_now,
                                               started_at);
                    outcome.result =
                      owner_lease_renewed_t{confirmed->lease_expires_at, confirmed->store_now};
                    co_return outcome;
                }
            }
            if (metrics_enabled)
                co_await lease_lane (attempt, [runtime] {
                    runtime->record_lease_metric_on_lane (true);
                    return true;
                });
            co_await heartbeat_failure (attempt, std::move (failure));
            co_return outcome;
        }
        if (const auto *claimed = std::get_if<owner_lease_claimed_t> (&*claim)) {
            co_await heartbeat_accept (attempt, claimed->token, claimed->lease_expires_at,
                                       claimed->store_now, started_at);
            outcome.result = owner_lease_renewed_t{claimed->lease_expires_at, claimed->store_now};
            co_return outcome;
        }
        if (std::holds_alternative<owner_lease_generation_exhausted_t> (*claim)) {
            co_await heartbeat_failure (attempt, "owner lease generation is exhausted");
            outcome.rejection = owner_lease_claim_rejection_t::generation_exhausted;
            outcome.message = "owner lease generation is exhausted";
            co_return outcome;
        }
        bool scheduled_heartbeat = false;
        if (auto heartbeat = attempt->heartbeat.lock ()) {
            std::lock_guard lock (heartbeat->gate);
            scheduled_heartbeat = heartbeat->current == attempt;
        }
        if (scheduled_heartbeat) {
            auto exact = co_await heartbeat_confirm (attempt, failure, owner_token);
            const auto *confirmed = exact ? std::get_if<owner_lease_found_t> (&*exact) : nullptr;
            if (confirmed && confirmed->token.owner_id == runtime->_owner_id) {
                co_await heartbeat_accept (attempt, confirmed->token, confirmed->lease_expires_at,
                                           confirmed->store_now, started_at);
                outcome.result =
                  owner_lease_renewed_t{confirmed->lease_expires_at, confirmed->store_now};
                co_return outcome;
            }
            co_await heartbeat_failure (attempt, "owner lease claim was rejected");
        }
        outcome.rejection = owner_lease_claim_rejection_t::conflict;
        outcome.message = "owner lease claim was rejected";
    }
    catch (const std::exception &error) {
        unexpected_failure = error.what ();
    }
    if (unexpected_failure)
        co_await heartbeat_failure (attempt, std::move (*unexpected_failure));
    co_return outcome;
}


} // namespace zlink::framework::runtime

namespace zlink::framework::runtime
{

void location_runtime_t::heartbeat_owner_t::notify (bool reconcile)
{
    task_completion_source_t<void> changed;
    {
        std::lock_guard lock (gate);
        pending_peer_reconcile = pending_peer_reconcile || reconcile;
        changed = std::exchange (discovery_changed, task_completion_source_t<void>{});
        wake.notify_all ();
    }
    // A continuation may register the next observation immediately.
    changed.complete (result_t<void>::success ());
}

bool location_runtime_t::store_outage_t::latch (std::chrono::steady_clock::time_point now)
{
    if (now >= cutoff.load ())
        discard ();
    return discarded.load (std::memory_order_acquire);
}

void location_runtime_t::store_outage_t::discard ()
{
    if (owner->stop.load (std::memory_order_acquire)
        || discarded.exchange (true, std::memory_order_acq_rel))
        return;
    // The deadline owns the latch; each owner only posts its local cleanup.
    for (const auto &request : discard_requests)
        request ([episode = shared_from_this ()] (const serial_execution_queue_t &queue) {
            // A request already delivered to an owner must not start
            // object cleanup after stop transfers cleanup to the Host.
            return episode->owner->stop.load (std::memory_order_acquire)
                     ? serial_execution_queue_t::execution_status_t::allowed
                   : awaits_confirmation (episode, queue)
                     ? serial_execution_queue_t::execution_status_t::ownership_lost
                     : serial_execution_queue_t::execution_status_t::allowed;
        });
    terminal.complete (result_t<serial_execution_queue_t::execution_operation_t>::success (
      {serial_execution_queue_t::execution_status_t::ownership_lost, cutoff.load ()}));
}

bool location_runtime_t::store_outage_t::renew_cutoff (
  std::chrono::steady_clock::time_point next,
  const std::function<std::chrono::steady_clock::time_point ()> &now)
{
    if (discarded.load (std::memory_order_acquire))
        return true;
    // Readers take the clock before they load T. One that saw the previous T pass therefore
    // precedes this exchange, and the clock read below discards the outage for it.
    const auto previous = cutoff.exchange (next);
    if (now () >= previous)
        discard ();
    return discarded.load (std::memory_order_acquire);
}

void location_runtime_t::owner_deadlines_t::cancel ()
{
    auto pending = std::atomic_exchange_explicit (
      &reservation, std::shared_ptr<detail::deadline_state_t>{}, std::memory_order_acq_rel);
    if (pending)
        pending->cancelled.store (true, std::memory_order_release);
    detail::deadline_scheduler_t::instance ().wake ();
}

std::optional<std::string> location_runtime_t::discarded_authority_t::failure () const
{
    if (settled.await_ready ()) {
        const auto result = detail::task_result_access_t::read (settled);
        if (!result)
            return result.error () ? result.error ()->what () : "Local discard failed";
    }
    if (pending && pending->await_ready ()) {
        const auto result = detail::task_result_access_t::read (*pending);
        if (!result)
            return result.error () ? result.error ()->what () : "Discard authority cleanup failed";
    }
    return std::nullopt;
}

void location_runtime_t::discarded_authority_t::progress (location_owner_token_t owner)
{
    if (drained.task ().await_ready () || !settled.await_ready ()
        || (pending && !pending->await_ready ()))
        return;
    if (!detail::task_result_access_t::read (settled))
        return;
    pending.emplace (store.cleanup_discarded (key, fence, std::move (owner)));
    detail::observe_task_terminal (*pending,
                                   [self = shared_from_this ()] (const result_t<bool> &result) {
                                       if (result && result.value ())
                                           self->drained.complete (result_t<void>::success ());
                                   });
}

void location_runtime_t::discarded_authority_t::stop_observation ()
{
    // Logical cleanup may still need another heartbeat. Stop drains only
    // the physical operation that has already borrowed the repository.
    if (pending && !pending->await_ready ())
        detail::observe_task_terminal (*pending, [self = shared_from_this ()] (const auto &) {
            self->drained.complete (result_t<void>::success ());
        });
    else
        drained.complete (result_t<void>::success ());
}

bool location_runtime_t::descriptor_publication_t::observe (
  std::optional<result_t<location_write_result_t>> result,
  std::optional<std::chrono::steady_clock::time_point> observed_at)
{
    const bool native_failure = result && !*result && result->error () == nullptr;
    if (!native_failure && (observed_at ? *observed_at : now ()) >= deadline_at)
        result = result_t<location_write_result_t>::failure (
          framework_error_kind_t::deadline_exceeded, "Location descriptor publication timed out");
    if (result) {
        deadline->cancelled.store (true, std::memory_order_release);
        detail::deadline_scheduler_t::instance ().wake ();
        observation.complete (*result);
    }
    return !observation.task ().await_ready ();
}

task_t<location_runtime_t::observation_status_t>
location_runtime_t::observation_status_task () const
{
    return _lane->run_task ([this] {
        const auto lease =
          std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire);
        const auto &outage = lease->outage;
        return observation_status_t{
          _last_error,
          lease->healthy,
          lease->renewed_at,
          outage ? std::make_optional (outage->observed_at.load ()) : std::nullopt,
          outage ? std::make_optional (outage->cutoff.load ()) : std::nullopt,
          outage && outage->discarded.load (std::memory_order_acquire)};
    });
}

serial_execution_queue_t::execution_admission_t location_runtime_t::execution_policy () const
{
    return [gate = _execution_gate, lease = _owner_lease,
            now = _lease_now] (const serial_execution_queue_t &queue) {
        const auto state = static_cast<execution_gate_state_t> (
          gate->load (std::memory_order_acquire) & execution_gate_state_mask);
        // A discard can have passed over an object in transition, so the open gate is not enough.
        if (state == execution_gate_state_t::open && !queue.in_execution_transition ())
            return serial_execution_queue_t::execution_status_t::allowed;
        if (state == execution_gate_state_t::admission_closed)
            return serial_execution_queue_t::execution_status_t::stopped;
        return execution_decision (
          *std::atomic_load_explicit (lease.get (), std::memory_order_acquire), queue, *now);
    };
}

task_t<void> location_runtime_t::set_descriptor_publisher (descriptor_publisher_t publish,
                                                           std::stop_token owner_cancellation)
{
    if (!publish)
        return task_t<void> (result_t<void>::success ());
    return _lane->run_task ([this, publish = std::move (publish), owner_cancellation] () mutable {
        _descriptor_publisher = [publish = std::move (publish), owner_cancellation] (
                                  auto intent, auto cancellation, auto deadline) {
            if (owner_cancellation.stop_requested ())
                return task_t<bool> (result_t<bool>::success (false));
            return publish (intent, cancellation, deadline);
        };
    });
}

task_t<bool> location_runtime_t::republish_descriptors (
  location_write_intent_t intent,
  std::stop_token cancellation,
  std::chrono::steady_clock::time_point deadline,
  std::shared_ptr<task_completion_source_t<void>> submitted)
{
    const auto heartbeat = std::atomic_load (&_heartbeat_state);
    if (heartbeat && heartbeat->stop.load (std::memory_order_acquire)) {
        if (submitted)
            submitted->complete (result_t<void>::success ());
        co_return false;
    }
    if (!submitted) {
        const auto episode = co_await _lane->run_task ([this] {
            const auto lease =
              std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire);
            return lease->outage && lease->token
                       && lease->token->lease_generation != lease->outage->token.lease_generation
                     ? lease->outage
                     : std::shared_ptr<store_outage_t>{};
        });
        if (episode) {
            auto publication =
              co_await _lane->run_task ([episode] { return episode->publication; });
            if (!publication)
                co_return false;
            co_return co_await detail::project_task_terminal<bool> (
              *publication, [] (const result_t<bool> &result) { return result; });
        }
    }
    // The lane owns registration; this copy retains only the current invocation.
    auto publish = co_await _lane->run_task ([this] { return _descriptor_publisher; });
    if (!publish) {
        if (submitted)
            submitted->complete (result_t<void>::success ());
        co_return true;
    }
    auto pending = publish (intent, cancellation, deadline);
    // Startup and Fixed RID waiting retain the publisher's existing observation.
    if (!submitted)
        co_return co_await pending;
    // The existing publication owner also drains the Host callback, including
    // continuations that still borrow Host state after physical Store completion.
    auto confirmation = descriptor_write_confirmed (
      [pending = std::move (pending)] () mutable {
          return detail::project_task_terminal<location_write_result_t> (
            pending, [] (const result_t<bool> &result) {
                if (!result && result.error ()
                    && result.error_kind () == framework_error_kind_t::not_configured)
                    return result_t<location_write_result_t>::success (
                      {location_write_status_t::rejected_conflict, 0, {}});
                if (!result)
                    return detail::propagate_failure<location_write_result_t> (
                      result, "Location descriptor callback failed");
                if (!result.value ())
                    return result_t<location_write_result_t>::failure (
                      framework_error_kind_t::unavailable, "Location descriptor unconfirmed");
                return result_t<location_write_result_t>::success (
                  {location_write_status_t::stored, 0, {}});
            });
      },
      *_lease_now, cancellation, deadline);
    auto submissions = co_await _lane->run_task ([this] {
        auto tasks = std::make_shared<std::vector<task_t<void>>> ();
        for (const auto &pending : *_repository_operations)
            tasks->push_back (pending->submitted.task ());
        return tasks;
    });
    for (auto &submission : *submissions)
        co_await submission;
    if (submitted)
        submitted->complete (result_t<void>::success ());
    co_return co_await confirmation;
}

std::shared_ptr<const location_owner_token_t> location_runtime_t::current_owner_observation () const
{
    const auto lease = std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire);
    if (!owner_lease_usable (*lease, (*_lease_now) ()))
        return {};
    return {lease, &*lease->token};
}

std::optional<location_owner_token_t> location_runtime_t::descriptor_publication_owner () const
{
    const auto lease = std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire);
    if (!lease->token || !lease->last_successful_lease
        || lease->last_successful_lease->token.lease_generation != lease->token->lease_generation
        || (*_lease_now) () >= lease->last_successful_lease->admission_deadline)
        return std::nullopt;
    return lease->token;
}

task_t<void> location_runtime_t::register_metric_scope (std::string kind, std::string name)
{
    return _lane->run_task ([this, kind = std::move (kind), name = std::move (name)] () mutable {
        const auto scope = std::pair{std::move (kind), std::move (name)};
        if (std::find (_metric_scopes.begin (), _metric_scopes.end (), scope)
            == _metric_scopes.end ())
            _metric_scopes.push_back (scope);
    });
}

void location_runtime_t::start (zlink::routing_id_t node_rid, std::stop_token cancellation)
{
    if (_lifecycle.exchange (lifecycle_t::started) == lifecycle_t::started)
        return;
    static_cast<void> (node_rid);
    auto heartbeat = std::make_shared<heartbeat_owner_t> ();
    std::atomic_store_explicit (&_heartbeat_state, heartbeat, std::memory_order_release);
    std::chrono::steady_clock::time_point operation_started_at;
    try {
        if (cancellation.stop_requested ())
            std::rethrow_exception (
              detail::make_cancellation_exception ("location runtime startup was cancelled"));
        const auto format =
          infrastructure_result ([&] { return _store->ensure_store_format (cancellation); });
        operation_started_at = std::chrono::steady_clock::now ();
        const auto deadline_at = operation_started_at + _options.owner_lease_renew_timeout;
        if (format) {
            renew_owner_lease_once_at (operation_started_at, deadline_at, cancellation);
        } else {
            if (format.error_kind () != framework_error_kind_t::unavailable)
                format.value ();
            record_failure (format.error ()->what ());
        }
        if (cancellation.stop_requested ()) {
            if (format)
                release_cancelled_claim (deadline_at);
            std::rethrow_exception (
              detail::make_cancellation_exception ("location runtime startup was cancelled"));
        }
    }
    catch (...) {
        // The host only stops services that completed startup.
        _lifecycle.store (lifecycle_t::needs_drain, std::memory_order_release);
        stop ();
        throw;
    }
    _heartbeat = std::thread ([this, heartbeat = std::move (heartbeat), operation_started_at] {
#ifndef NDEBUG
        runtime::infrastructure_wait_guard::infrastructure_scope_t scope (this);
#endif
        heartbeat_loop (std::move (heartbeat), operation_started_at);
    });
}

void location_runtime_t::stop () noexcept
{
    const auto previous = _lifecycle.exchange (lifecycle_t::stopped);
    if (previous == lifecycle_t::idle || previous == lifecycle_t::stopped)
        return;

    stop_heartbeat ();
    infrastructure_result ([this] { return drain_repository_operations (); }).value ();
    if (previous == lifecycle_t::started)
        static_cast<void> (cleanup_owner_records (std::chrono::steady_clock::now ()
                                                  + _options.owner_lease_renew_timeout));
}

bool location_runtime_t::cleanup_owner (
  std::optional<std::chrono::steady_clock::time_point> requested_deadline_at) noexcept
{
    const auto deadline_at = requested_deadline_at.value_or (std::chrono::steady_clock::now ()
                                                             + _options.owner_lease_renew_timeout);
    auto started = lifecycle_t::started;
    _lifecycle.compare_exchange_strong (started, lifecycle_t::needs_drain);
    stop_heartbeat ();
    return cleanup_owner_records (deadline_at);
}

owner_lease_renew_result_t location_runtime_t::renew_owner_lease_once (
  std::optional<std::chrono::steady_clock::time_point> requested_deadline_at,
  std::stop_token cancellation)
{
    const auto started_at = std::chrono::steady_clock::now ();
    return renew_owner_lease_once_at (
      started_at, requested_deadline_at.value_or (started_at + _options.owner_lease_renew_timeout),
      cancellation);
}

task_t<void> location_runtime_t::wait_for_owner_lease_change (
  std::optional<std::chrono::steady_clock::time_point> observed) const
{
    auto heartbeat = std::atomic_load_explicit (&_heartbeat_state, std::memory_order_acquire);
    if (!heartbeat)
        return task_completion_source_t<void>{}.task ();
    std::lock_guard lock (heartbeat->gate);
    if (!heartbeat->stop.load (std::memory_order_acquire)
        && (owner_lease_observation () != observed || heartbeat->pending_peer_reconcile)) {
        heartbeat->pending_peer_reconcile = false;
        return task_t<void> (result_t<void>::success ());
    }
    // The preceding polling observation has ended. Retire its notification
    // registration instead of retaining timed-out observers until renewal.
    heartbeat->discovery_changed = task_completion_source_t<void>{};
    return heartbeat->discovery_changed.task ();
}

bool location_runtime_t::cleanup_owner_records (
  std::chrono::steady_clock::time_point deadline_at) noexcept
{
    try {
        const auto token = current_owner_token_unchecked ();
        if (token) {
            auto await_cleanup = [&] (auto request) {
                if (remaining_until (deadline_at) <= std::chrono::milliseconds::zero ())
                    throw detail::make_boundary_exception (detail::boundary_error_t::timed_out,
                                                           "owner lease cleanup timed out");
                auto pending = request ();
                detail::task_result_access_t::read (pending).value ();
                if (remaining_until (deadline_at) <= std::chrono::milliseconds::zero ())
                    throw detail::make_boundary_exception (detail::boundary_error_t::timed_out,
                                                           "owner lease cleanup timed out");
            };
            await_cleanup ([&] { return _store->remove_all_by_owner (*token, deadline_at); });
            await_cleanup ([&] { return _store->release_owner_lease (*token, deadline_at); });
            _lane->run_checked ([this] { clear_owner_lease_on_lane (); }).get ();
        }
        return true;
    }
    catch (const std::exception &error) {
        record_failure (error.what ());
        return false;
    }
}

void location_runtime_t::record_lease_metric_on_lane (bool failure, double seconds) const
{
    runtime_metrics_t metrics (_monitoring);
    if (!metrics.enabled ())
        return;
    for (const auto &[kind, name] : _metric_scopes) {
        const std::map<std::string, std::string> tags{{"scope_kind", kind}, {"scope_name", name}};
        if (failure)
            metrics.counter ("zlink.location.owner_lease.renew.failures", "{failure}", 1, tags);
        else
            metrics.histogram ("zlink.location.owner_lease.renew.lateness", "s", seconds, tags);
    }
}

serial_execution_queue_t::execution_status_t location_runtime_t::execution_decision (
  const owner_lease_snapshot_t &lease,
  const serial_execution_queue_t &queue,
  const std::function<std::chrono::steady_clock::time_point ()> &now) noexcept
{
    using status_t = serial_execution_queue_t::execution_status_t;
    const auto &episode = lease.outage;
    const auto confirmed_at = queue.execution_confirmed_at ();
    const bool steady = !queue.in_execution_transition ();
    // The last transition to end discards the object. Until then it only stays closed.
    const auto ended = steady ? status_t::ownership_lost : status_t::stopped;
    if (discarded_by_outage (lease, queue))
        return ended;
    // The clock precedes T; see renew_cutoff.
    const auto at = now ();
    if (episode && confirmed_at && *confirmed_at < episode->observed_at.load ()) {
        if (episode->owner->stop.load (std::memory_order_acquire))
            return status_t::stopped;
        if (at >= episode->cutoff.load ())
            return ended;
        // §5.1: a successful lease closes the objects until each is confirmed, but only those whose
        // outage outlasted an admission deadline.
        if (*confirmed_at
            < std::min (episode->closed_before.load (), episode->confirm_before.load ()))
            return status_t::stopped;
        if (steady)
            return status_t::allowed;
    }
    return owner_lease_usable (lease, at) ? status_t::allowed : status_t::stopped;
}

serial_execution_queue_t::execution_status_t location_runtime_t::ended_owner_admission (
  std::optional<std::chrono::steady_clock::time_point> outage_observed_at,
  const serial_execution_queue_t &queue) noexcept
{
    const auto ready_at = queue.execution_ready_at ();
    return !ready_at || (outage_observed_at && *ready_at < *outage_observed_at)
             ? serial_execution_queue_t::execution_status_t::allowed
             : serial_execution_queue_t::execution_status_t::ownership_lost;
}

std::chrono::steady_clock::time_point
location_runtime_t::retention_cutoff (const successful_lease_t &lease) const noexcept
{
    if (!_options.store_outage_retention)
        return lease.admission_deadline;
    auto cutoff = lease.started_at;
    // Saturate each addition before converting milliseconds to clock ticks.
    for (const auto duration : {_options.owner_lease_ttl, _options.owner_lease_fencing_margin,
                                _options.owner_lease_fencing_margin}) {
        const auto available = std::chrono::duration_cast<std::chrono::milliseconds> (
          std::chrono::steady_clock::time_point::max () - cutoff);
        cutoff =
          duration > available ? std::chrono::steady_clock::time_point::max () : cutoff + duration;
    }
    return cutoff;
}

result_t<location_owner_token_t> location_runtime_t::bound_execution_owner (
  const owner_lease_snapshot_t &lease,
  const serial_execution_queue_t &queue,
  const std::function<std::chrono::steady_clock::time_point ()> &now)
{
    using owner_t = result_t<location_owner_token_t>;
    using status_t = serial_execution_queue_t::execution_status_t;
    if (owner_lease_usable (lease, now ()))
        return owner_t::success (*lease.token);
    const auto status = queue.execution_status ();
    if (status == status_t::allowed && awaits_confirmation (lease.outage, queue))
        return owner_t::success (lease.outage->token);
    // Location §5: a closed host ends a new operation with ShuttingDown. A discarded
    // object is not closed; its route is no longer available here.
    if (status == status_t::ownership_lost)
        return owner_t::failure (framework_error_kind_t::unavailable,
                                 "Location execution ownership was lost");
    return owner_t::failure (framework_error_kind_t::shutting_down, "Location admission is closed");
}

void location_runtime_t::schedule_owner_deadlines (
  const std::shared_ptr<owner_deadlines_t> &deadlines,
  const std::shared_ptr<std::atomic<std::uint64_t>> &gate,
  std::uint64_t generation,
  std::optional<std::chrono::steady_clock::time_point> admission,
  const std::shared_ptr<store_outage_t> &episode,
  const std::shared_ptr<std::function<std::chrono::steady_clock::time_point ()>> &now)
{
    const auto at = (*now) ();
    if (admission && at >= *admission) {
        auto expected = generation | static_cast<std::uint64_t> (execution_gate_state_t::open);
        gate->compare_exchange_strong (
          expected,
          generation | static_cast<std::uint64_t> (execution_gate_state_t::admission_closed),
          std::memory_order_acq_rel, std::memory_order_acquire);
    }
    if (episode) {
        // The generation is read after the clock and the outage start. A lease update that already
        // replaced this reservation has recorded an expiry itself.
        const auto observed = episode->observed_at.load ();
        if ((gate->load (std::memory_order_acquire) & ~execution_gate_state_mask) == generation)
            episode->observe_admission (admission, at, observed);
        episode->latch (at);
    }
    std::optional<std::chrono::steady_clock::time_point> next;
    if (admission && at < *admission)
        next = admission;
    if (episode && !episode->discarded.load (std::memory_order_acquire)
        && !episode->owner->stop.load (std::memory_order_acquire)) {
        const auto cutoff = episode->cutoff.load ();
        next = next ? std::min (*next, cutoff) : cutoff;
    }
    if (!next)
        return;
    auto previous = std::atomic_load_explicit (&deadlines->reservation, std::memory_order_acquire);
    if (!previous)
        return;
    auto pending = std::make_shared<detail::deadline_state_t> ();
    if (!std::atomic_compare_exchange_strong_explicit (&deadlines->reservation, &previous, pending,
                                                       std::memory_order_acq_rel,
                                                       std::memory_order_acquire))
        return;
    detail::deadline_scheduler_t::instance ().schedule (
      *next, pending, [weak = std::weak_ptr{deadlines}, gate, generation, admission, episode, now] {
          if (auto active = weak.lock ())
              schedule_owner_deadlines (active, gate, generation, admission, episode, now);
      });
}

task_t<void> location_runtime_t::discard_ended_executions (
  std::vector<execution_observer_t> observers,
  std::optional<std::chrono::steady_clock::time_point> outage_observed_at)
{
    // Discard registers authority cleanup on the lease lane.
    // Invoke it after leaving that lane, including inline completions.
    std::vector<task_t<void>> discards;
    for (const auto &observer : observers)
        discards.push_back (
          observer.discard ([outage_observed_at] (const serial_execution_queue_t &queue) {
              return ended_owner_admission (outage_observed_at, queue);
          }));
    for (auto &discard : discards)
        co_await discard;
}

void location_runtime_t::observe_store_outage_on_lane (
  std::chrono::steady_clock::time_point observed_at)
{
    update_owner_lease_on_lane ([&] (auto &lease) {
        const auto owner = std::atomic_load_explicit (&_heartbeat_state, std::memory_order_acquire);
        if (owner->stop.load (std::memory_order_acquire) || !lease.last_successful_lease)
            return;
        const auto &last = *lease.last_successful_lease;
        if (const auto previous = lease.outage) {
            if (previous->discarded.load (std::memory_order_acquire)) {
                // Only a lease that succeeded after that outage has a later T.
                if (retention_cutoff (last) <= previous->cutoff.load ())
                    return;
            } else {
                // The outage continues until its token is renewed. Under a new token the original T
                // stays until every object is confirmed.
                if (previous->confirm_before.load () < previous->observed_at.load ()
                    || last.token.lease_generation != previous->token.lease_generation)
                    return;
                // A failure after that renewal is a new outage with the T of that renewal: the
                // objects confirmed or created since are Ready before it, and the others still
                // wait. The pass that began before this failure can no longer end the outage.
                // §5.1: a gate that is open now stays open until the new T. Only the objects that
                // the previous outage closed stay closed.
                previous->confirm_before.store (
                  std::min (previous->closed_before.load (), previous->confirm_before.load ()));
                previous->observed_at.store (observed_at);
                if (previous->recovery)
                    previous->recovery =
                      std::make_shared<task_t<void>> (detail::project_task_terminal<void> (
                        *previous->recovery, [] (const result_t<void> &result) { return result; }));
                return;
            }
        }
        auto episode = std::make_shared<store_outage_t> (observed_at, retention_cutoff (last),
                                                         last.token, owner);
        for (const auto &request : *_execution_discard_requests)
            episode->discard_requests.push_back ([lane = _lane, operations = _repository_operations,
                                                  owner, discard = request.discard] (auto policy) {
                auto submit = [operations, owner, discard, policy = std::move (policy)] () mutable {
                    // Stop's lane fence precedes its operation snapshot;
                    // callbacks posted after that fence cannot borrow the Runtime.
                    if (owner->stop.load (std::memory_order_acquire))
                        return;
                    auto operation = std::make_shared<repository_operation_t> ();
                    register_repository_operation (operations, operation);
                    operation->submitted.complete (result_t<void>::success ());
                    auto retained = std::make_shared<task_t<void>> (discard (std::move (policy)));
                    detail::observe_task_terminal (*retained, [operation, retained] (const auto &) {
                        operation->drained.complete (result_t<void>::success ());
                    });
                };
                if (lane->is_on_lane ())
                    submit ();
                else if (!owner->stop.load (std::memory_order_acquire))
                    lane->run_sync (std::move (submit));
            });
        // Recovery ends the outage. T ends it here if a lease has succeeded but some object still
        // awaits its confirmation.
        auto terminal = episode->terminal.task ();
        detail::observe_task_terminal (
          terminal, [lane = _lane, owner_lease = _owner_lease, gate = _execution_gate,
                     observers = _execution_discard_requests, now = _lease_now,
                     weak = std::weak_ptr{episode}] (const auto &) {
              (void) lane->try_post ([owner_lease, gate, observers, now, weak] {
                  const auto episode = weak.lock ();
                  if (episode && !episode->owner->stop.load (std::memory_order_acquire)
                      && episode->discarded.load (std::memory_order_acquire)
                      && episode->confirm_before.load () >= episode->observed_at.load ())
                      update_owner_lease_on_lane (
                        owner_lease, gate, now,
                        [&] (auto &lease) {
                            if (lease.outage == episode && lease.token)
                                lease.outage.reset ();
                        },
                        observers);
              });
          });
        lease.outage = episode;
        episode->latch (observed_at);
    });
}

bool location_runtime_t::observe_successful_lease_on_lane (
  owner_lease_snapshot_t &lease,
  const location_owner_token_t &token,
  std::chrono::steady_clock::time_point started_at,
  std::chrono::steady_clock::time_point admission_deadline,
  bool renewal,
  const std::shared_ptr<store_outage_t> &requested_outage)
{
    const auto episode = lease.outage;
    bool discarded = false;
    if (episode) {
        // The caller replaces the admission deadline after this step.
        const auto at = (*_lease_now) ();
        episode->observe_admission (lease.admission_deadline, at, episode->observed_at.load ());
        discarded = episode->latch (at);
        if (episode->owner->stop.load (std::memory_order_acquire) || episode != requested_outage
            || started_at < episode->observed_at.load ()
            || (lease.token && lease.token->owner_id != token.owner_id)
            // A claim follows the token that the host gave up; a renewal needs the held one.
            || (renewal
                && (!lease.token || lease.token->lease_generation != token.lease_generation))
            || episode->token.owner_id != token.owner_id
            || (!renewal && episode->token.lease_generation == token.lease_generation))
            return false;
    }
    // Closing the objects here, in the step that accepts the lease, leaves no time in which an
    // object starts new work under a new token with the record of the old one. An object in
    // transition closes as well.
    if (episode)
        episode->confirm_before.store (episode->observed_at.load ());
    if (!lease.last_successful_lease || started_at >= lease.last_successful_lease->started_at)
        lease.last_successful_lease = successful_lease_t{token, started_at, admission_deadline};
    if (episode && renewal && episode->token.lease_generation == token.lease_generation)
        discarded =
          episode->renew_cutoff (retention_cutoff (*lease.last_successful_lease), *_lease_now);
    if (discarded)
        lease.outage.reset ();
    return episode && !discarded;
}

task_t<void>
location_runtime_t::heartbeat_communication_failure (std::shared_ptr<heartbeat_attempt_t> attempt)
{
    auto *runtime = attempt->runtime;
    const auto observed_at = (*runtime->_lease_now) ();
    const auto heartbeat = attempt->heartbeat.lock ();
    if (attempt->cancellation.stop_requested ()
        || (heartbeat && heartbeat->stop.load (std::memory_order_acquire)
            && observed_at < attempt->deadline_at))
        co_return;
    co_await lease_lane (
      attempt, [runtime, observed_at] { runtime->observe_store_outage_on_lane (observed_at); });
}

owner_lease_renew_result_t
location_runtime_t::renew_owner_lease_once_at (std::chrono::steady_clock::time_point started_at,
                                               std::chrono::steady_clock::time_point deadline_at,
                                               std::stop_token cancellation)
{
    auto heartbeat = std::make_shared<heartbeat_owner_t> ();
    auto attempt = std::make_shared<heartbeat_attempt_t> (this, started_at, deadline_at, heartbeat,
                                                          cancellation);
    auto pending = heartbeat_renew_once_async (attempt);
    auto completed =
      detail::observe_task_result_for (pending, remaining_until (deadline_at), cancellation);
    if (!completed) {
        std::function<void ()> expire;
        {
            std::lock_guard lock (heartbeat->gate);
            heartbeat->stop.store (true, std::memory_order_release);
            expire = std::move (attempt->expire);
        }
        if (expire)
            expire ();
        completed = detail::task_result_access_t::read (pending);
    }
    auto outcome = completed->value ();
    if (outcome.rejection)
        throw owner_lease_claim_rejected_error_t{*outcome.rejection, deadline_at,
                                                 std::move (outcome.message)};
    return outcome.result;
}

std::chrono::milliseconds
location_runtime_t::remaining_until (std::chrono::steady_clock::time_point deadline_at,
                                     std::chrono::steady_clock::time_point now)
{
    return now >= deadline_at ? std::chrono::milliseconds::zero ()
                              : std::chrono::ceil<std::chrono::milliseconds> (deadline_at - now);
}

void location_runtime_t::register_repository_operation (
  const std::shared_ptr<std::vector<std::shared_ptr<repository_operation_t>>> &operations,
  std::shared_ptr<repository_operation_t> operation)
{
    std::erase_if (*operations,
                   [] (const auto &pending) { return pending->drained.task ().await_ready (); });
    operations->push_back (std::move (operation));
}

task_t<authority_read_result_t> location_runtime_t::confirm_preservation (
  task_t<authority_compare_exchange_result_t> pending,
  std::shared_ptr<store_outage_t> episode,
  std::shared_ptr<std::function<std::chrono::steady_clock::time_point ()>> now,
  std::string expected_version,
  execution_record_t record,
  std::chrono::steady_clock::time_point deadline)
{
    const auto result =
      co_await observe_until (std::move (pending), deadline, {}, [now] { return (*now) (); });
    if (!result)
        co_return detail::propagate_failure<authority_read_result_t> (
          result, "Location Preserve CAS failed");
    if (const auto *stored = std::get_if<authority_stored_t> (&result.value ())) {
        if (!episode->owner->stop.load (std::memory_order_acquire) && !episode->latch ((*now) ()))
            co_await record (std::move (expected_version), stored->snapshot);
        co_return authority_read_result_t{stored->snapshot};
    }
    co_return authority_read_result_t{authority_missing_t{}};
}

task_t<authority_read_result_t>
location_runtime_t::confirm_same_token (location_runtime_t *runtime,
                                        std::shared_ptr<state_lane_t> lane,
                                        std::shared_ptr<store_outage_t> episode,
                                        authority_key_t key,
                                        authority_snapshot_t recorded,
                                        execution_record_t record)
{
    // The Store and this host's record are two reads, and this host keeps writing while recovery
    // confirms. A difference is final only when a second read of both finds neither changed.
    std::optional<std::string> mismatched_version;
    for (;;) {
        const auto read =
          co_await await_result (retain_repository_operation<authority_read_result_t> (
            runtime, lane, episode,
            [runtime, key] { return runtime->_store->read_authority_core (key); }));
        if (!read)
            co_return detail::propagate_failure<authority_read_result_t> (
              read, "Location recovery authority read failed");
        const auto *stored = std::get_if<authority_snapshot_t> (&read.value ());
        // A relocation in progress settles this record. The next renewal confirms the object again.
        // Prepared alone does not count, because an aborted aggregate leaves it on the record. An
        // object whose own relocation runs on this host has already dropped this confirmation.
        const auto *relocation = stored && stored->aggregate && stored->aggregate->relocation
                                   ? &*stored->aggregate->relocation
                                   : nullptr;
        if (stored
            && (stored->open_aggregate
                || (relocation && relocation->phase != "prepared"
                    && authority_aggregate_codec::source_precommit (relocation->phase))))
            co_return result_t<authority_read_result_t>::failure (
              framework_error_kind_t::unavailable, "Location authority relocation is in progress");
        const bool same = stored && recorded.same_content (*stored);
        std::optional<authority_snapshot_t> next;
        if (same)
            next = *stored;
        auto current = co_await record (recorded.store_version, std::move (next));
        if (same && current && current->store_version == stored->store_version)
            co_return authority_read_result_t{*stored};
        auto version = stored ? stored->store_version : std::string{};
        if (!current
            || (mismatched_version == version && current->store_version == recorded.store_version))
            co_return authority_read_result_t{authority_missing_t{}};
        mismatched_version = std::move (version);
        recorded = std::move (*current);
    }
}

task_t<serial_execution_queue_t::execution_operation_t> location_runtime_t::recover_execution (
  location_runtime_t *runtime,
  std::shared_ptr<state_lane_t> lane,
  std::shared_ptr<std::shared_ptr<const owner_lease_snapshot_t>> owner_lease,
  std::shared_ptr<store_outage_t> episode,
  std::shared_ptr<std::function<std::chrono::steady_clock::time_point ()>> now,
  authority_key_t key,
  authority_snapshot_t fence,
  execution_record_t record,
  location_owner_token_t token,
  std::shared_ptr<task_t<bool>> publication,
  std::chrono::milliseconds timeout)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    using operation_t = serial_execution_queue_t::execution_operation_t;
    auto completion = std::make_shared<task_completion_source_t<operation_t>> ();
    auto terminal = completion->task ();
    auto episode_terminal = episode->terminal.task ();
    detail::observe_task_terminal (
      episode_terminal,
      [completion] (const result_t<operation_t> &result) { completion->complete (result); });
    const auto started = (*now) ();
    if (episode->owner->stop.load (std::memory_order_acquire))
        return task_t<operation_t> (result_t<operation_t>::success ({status_t::stopped, started}));
    if (episode->latch (started))
        return task_t<operation_t> (
          result_t<operation_t>::success ({status_t::ownership_lost, started}));
    const bool preserve = token.lease_generation != fence.owner.lease_generation;
    // §5.1 D19: equality is admissible; only the original episode owns T.
    if (preserve && started + timeout > episode->cutoff.load ())
        return terminal;
    auto read = std::make_shared<task_t<authority_read_result_t>> (
      preserve
        ? confirm_preservation (retain_repository_operation<authority_compare_exchange_result_t> (
                                  runtime, lane, episode,
                                  [runtime, key, fence, token, started, timeout] {
                                      auto mutation = authority_put_t::preserve (fence, token);
                                      mutation.operation_deadline = started + timeout;
                                      return runtime->_store->compare_exchange_authority_core (
                                        key, fence.store_version, std::move (mutation));
                                  }),
                                episode, now, fence.store_version, std::move (record),
                                started + timeout)
        : confirm_same_token (runtime, lane, episode, std::move (key), fence, std::move (record)));
    const auto confirm = [weak = std::weak_ptr{completion}, episode = std::weak_ptr{episode}, now,
                          read = std::weak_ptr{read}, publication = std::weak_ptr{publication},
                          owner_lease, token, started] {
        auto active = weak.lock ();
        const auto current_episode = episode.lock ();
        const auto current_read = read.lock ();
        const auto current_publication = publication.lock ();
        if (!active || !current_episode || !current_read || active->task ().await_ready ())
            return;
        const auto observed_at = (*now) ();
        if (current_episode->owner->stop.load (std::memory_order_acquire)) {
            active->complete (result_t<operation_t>::success ({status_t::stopped, observed_at}));
            return;
        }
        if (current_episode->latch (observed_at)) {
            active->complete (
              result_t<operation_t>::success ({status_t::ownership_lost, observed_at}));
            return;
        }
        const auto lease =
          std::atomic_load_explicit (owner_lease.get (), std::memory_order_acquire);
        if (!lease->token || lease->token->lease_generation != token.lease_generation) {
            // The host has given up the token of this confirmation. The next token needs its own.
            active->complete (result_t<operation_t>::failure (framework_error_kind_t::unavailable,
                                                              "Owner lease ended during recovery"));
            return;
        }
        std::optional<result_t<bool>> published;
        if (current_publication && current_publication->await_ready ()) {
            published = detail::task_result_access_t::read (*current_publication);
            if (!*published && published->error ()
                && published->error_kind () == framework_error_kind_t::not_configured) {
                active->complete (
                  result_t<operation_t>::success ({status_t::ownership_lost, observed_at}));
                return;
            }
        }
        if (!current_read->await_ready ())
            return;
        const auto result = detail::task_result_access_t::read (*current_read);
        if (!result) {
            active->complete (detail::propagate_failure<operation_t> (
              result, "Location recovery authority confirmation failed"));
            return;
        }
        const auto *current = std::get_if<authority_snapshot_t> (&result.value ());
        const bool matches = current
                             && current->allocation.state == placement_allocation_state_t::active
                             && current->owner.owner_id == token.owner_id
                             && current->owner.lease_generation == token.lease_generation;
        if (!matches) {
            active->complete (
              result_t<operation_t>::success ({status_t::ownership_lost, observed_at}));
            return;
        }
        if (current_publication && !published)
            return;
        if (published && !*published) {
            active->complete (detail::propagate_failure<operation_t> (
              *published, "Location descriptor publication failed"));
            return;
        }
        if (published && !published->value ()) {
            active->complete (result_t<operation_t>::failure (
              framework_error_kind_t::unavailable, "Location descriptor publication unconfirmed"));
            return;
        }
        // A failure can follow the start of this confirmation. Counting from the start keeps the
        // object before that failure.
        active->complete (result_t<operation_t>::success ({status_t::allowed, started}));
    };
    detail::observe_task_terminal (*read, [confirm] (const auto &) { confirm (); });
    if (publication)
        detail::observe_task_terminal (*publication, [confirm] (const auto &) { confirm (); });
    // The logical terminal releases these observations even when opaque I/O
    // remains retained by the independent stop drain.
    detail::observe_task_terminal (terminal, [read, publication] (const auto &) {});
    return terminal;
}

task_t<void>
location_runtime_t::join_execution_recovery (std::shared_ptr<std::vector<task_t<void>>> recoveries,
                                             std::shared_ptr<task_t<void>> previous)
{
    // Earlier reads must terminate too, including reads whose local object retired.
    // A previous read error is retried by the current pass, not carried forward.
    if (previous)
        co_await detail::project_task_terminal<void> (
          *previous, [] (const result_t<void> &) { return result_t<void>::success (); });
    result_t<void> terminal = result_t<void>::success ();
    for (auto &recovery : *recoveries) {
        const auto result = co_await await_result (std::move (recovery));
        if (!result)
            terminal = detail::propagate_failure<void> (result, "Location recovery failed");
    }
    terminal.value ();
}

task_t<void> location_runtime_t::finish_execution_recovery (
  std::shared_ptr<task_t<void>> recovery,
  std::shared_ptr<state_lane_t> lane,
  std::shared_ptr<std::shared_ptr<const owner_lease_snapshot_t>> owner_lease,
  std::shared_ptr<std::atomic<std::uint64_t>> gate,
  std::shared_ptr<std::vector<execution_observer_t>> observers,
  std::shared_ptr<store_outage_t> episode,
  location_owner_token_t token,
  std::shared_ptr<std::function<std::chrono::steady_clock::time_point ()>> now)
{
    const auto result = co_await await_result (detail::project_task_terminal<void> (
      *recovery, [] (const result_t<void> &result) { return result; }));
    // An unconfirmed object keeps the outage until a later pass succeeds or T passes.
    if (!result)
        co_return;
    auto completed = std::make_shared<task_completion_source_t<void>> ();
    auto posted = lane->try_post (
      [owner_lease, gate, observers, episode, token, now, recovery, completed] {
          if (!episode->owner->stop.load (std::memory_order_acquire)
              && episode->recovery == recovery) {
              const auto at = (*now) ();
              episode->latch (at);
              update_owner_lease_on_lane (
                owner_lease, gate, now,
                [&] (auto &lease) {
                    if (lease.outage != episode || !lease.token
                        || lease.token->owner_id != token.owner_id
                        || lease.token->lease_generation != token.lease_generation)
                        return;
                    lease.outage.reset ();
                    episode->terminal.complete (
                      result_t<serial_execution_queue_t::execution_operation_t>::success (
                        {serial_execution_queue_t::execution_status_t::allowed, at}));
                },
                observers);
          }
          completed->complete (result_t<void>::success ());
      },
      [completed] (std::exception_ptr error) {
          completed->complete (detail::result_access_t::failure<void> (std::move (error)));
      });
    if (!posted)
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "Location recovery lane stopped");
    co_await completed->task ();
}

task_t<void> location_runtime_t::heartbeat_failure (std::shared_ptr<heartbeat_attempt_t> attempt,
                                                    std::string message)
{
    auto *runtime = attempt->runtime;
    co_await lease_lane (attempt, [runtime, message = std::move (message)] () mutable {
        runtime->record_failure_on_lane (std::move (message));
        return true;
    });
}

void location_runtime_t::release_cancelled_claim (
  std::chrono::steady_clock::time_point deadline_at) noexcept
{
    try {
        auto token = current_owner_token_unchecked ();
        if (!token) {
            const auto remaining = remaining_until (deadline_at);
            if (remaining <= std::chrono::milliseconds::zero ()) {
                record_failure ("owner lease cancellation read timed out");
            } else {
                auto read_task = _store->read_owner_lease (_owner_id);
                const auto read_response = read_task.result_for (remaining);
                if (!read_response) {
                    record_failure ("owner lease cancellation read timed out");
                } else if (!read_response->has_value ()) {
                    record_failure (read_response->error ()
                                      ? read_response->error ()->what ()
                                      : "owner lease cancellation read failed");
                } else if (const auto *found =
                             std::get_if<owner_lease_found_t> (&read_response->value ());
                           found != nullptr && found->token.owner_id == _owner_id) {
                    token = found->token;
                }
            }
        }
        if (token) {
            const auto remaining = remaining_until (deadline_at);
            if (remaining <= std::chrono::milliseconds::zero ()) {
                record_failure ("owner lease cancellation release timed out");
            } else {
                auto release_task = _store->release_owner_lease (*token, deadline_at);
                const auto released = release_task.result_for (remaining);
                if (!released) {
                    record_failure ("owner lease cancellation release timed out");
                } else if (!released->has_value ()) {
                    record_failure (released->error () ? released->error ()->what ()
                                                       : "owner lease cancellation release failed");
                }
            }
        }
    }
    catch (const std::exception &error) {
        record_failure (error.what ());
    }
    _lane->run_checked ([this] { clear_owner_lease_on_lane (); }).get ();
}

std::string location_runtime_t::make_owner_id ()
{
    static std::atomic_uint64_t counter{1};
    const auto now = std::chrono::steady_clock::now ().time_since_epoch ().count ();
    const auto random = std::random_device{}();
    return "cpp-location-owner-" + std::to_string (now) + "-" + std::to_string (random) + "-"
           + std::to_string (counter.fetch_add (1));
}

void location_runtime_t::stop_heartbeat () noexcept
{
    auto heartbeat = std::atomic_load_explicit (&_heartbeat_state, std::memory_order_acquire);
    if (!heartbeat || !heartbeat->request_stop ())
        return;
    infrastructure_result ([this] {
        return _lane->run_task ([this] {
            const auto lease =
              std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire);
            lease->deadlines->cancel ();
            if (lease->outage) {
                lease->outage->terminal.complete (
                  result_t<serial_execution_queue_t::execution_operation_t>::success (
                    {serial_execution_queue_t::execution_status_t::stopped, {}}));
            }
        });
    }).value ();
    detail::deadline_scheduler_t::instance ().wake ();
    heartbeat->notify ();
    if (_heartbeat.joinable ())
        runtime::infrastructure_wait_guard::join (_heartbeat, "location/heartbeat");
    std::shared_ptr<heartbeat_attempt_t> attempt;
    std::function<void ()> expire;
    {
        std::lock_guard lock (heartbeat->gate);
        attempt = std::move (heartbeat->current);
        if (attempt)
            expire = std::move (attempt->expire);
    }
    if (attempt) {
        if (expire)
            expire ();
        if (attempt->task)
            static_cast<void> (detail::task_result_access_t::read (*attempt->task));
    }
}

void location_runtime_t::heartbeat_loop (
  std::shared_ptr<heartbeat_owner_t> heartbeat,
  std::chrono::steady_clock::time_point initial_operation_started_at)
{
    heartbeat_loop (std::move (heartbeat), initial_operation_started_at,
                    &std::chrono::steady_clock::now,
                    [] (auto &condition, auto &lock, auto timeout, auto ready, const char *site) {
                        runtime::infrastructure_wait_guard::condition_wait_for (
                          condition, lock, timeout, std::move (ready), site,
                          runtime::infrastructure_wait_guard::wait_relation_t::own_input);
                    });
}

task_t<void> location_runtime_t::drain_repository_operations () const
{
    for (;;) {
        auto collect = [this] { return std::exchange (*_repository_operations, {}); };
        // GCC-COAWAIT-01: keep the suspension out of a conditional operand.
        decltype (collect ()) operations;
        if (_lane->is_on_lane ())
            operations = collect ();
        else
            operations = co_await _lane->run_task (collect);
        if (operations.empty ())
            co_return;
        for (const auto &operation : operations)
            operation->stop_observation ();
        // Accepted discard continuations may register cleanup while being
        // drained. Collect those registrations before provider teardown too.
        for (const auto &operation : operations)
            co_await operation->drained.task ();
    }
}

} // namespace zlink::framework::runtime

namespace zlink::framework::runtime
{

location_runtime_t::store_outage_t::store_outage_t (
  std::chrono::steady_clock::time_point observed_at,
  std::chrono::steady_clock::time_point cutoff,
  location_owner_token_t token,
  std::shared_ptr<heartbeat_owner_t> owner) :
    observed_at (observed_at), cutoff (cutoff), token (std::move (token)), owner (std::move (owner))
{
}

location_runtime_t::heartbeat_attempt_t::heartbeat_attempt_t (
  location_runtime_t *runtime,
  std::chrono::steady_clock::time_point started,
  std::chrono::steady_clock::time_point deadline,
  std::weak_ptr<heartbeat_owner_t> owner,
  std::stop_token cancellation) :
    runtime (runtime),
    started_at (started),
    deadline_at (deadline),
    heartbeat (std::move (owner)),
    cancellation (cancellation)
{
}

location_runtime_t::discarded_authority_t::discarded_authority_t (location_repository_t &store,
                                                                  authority_key_t key,
                                                                  authority_snapshot_t fence,
                                                                  task_t<void> settled) :
    store (store), key (std::move (key)), fence (std::move (fence)), settled (std::move (settled))
{
}

location_runtime_t::descriptor_publication_t::descriptor_publication_t (
  std::chrono::milliseconds timeout,
  std::function<std::chrono::steady_clock::time_point ()> clock,
  std::optional<std::chrono::steady_clock::time_point> requested_deadline) :
    now (std::move (clock)),
    deadline_at (
      std::min (now () + timeout,
                requested_deadline.value_or (std::chrono::steady_clock::time_point::max ())))
{
}

location_runtime_t::location_runtime_t (
  location_repository_t &store,
  location_options_t options,
  std::string owner_id,
  std::function<void (authority_key_t, std::optional<std::string>)> observe_route) :
    _store (&store), _options (options), _owner_id (std::move (owner_id))
{
    _store->configure_reclaim_margin (_options.owner_lease_fencing_margin);
    auto access = std::make_shared<location_repository_t::access_t> ();
    access->renew_interval = _options.owner_lease_renew_interval;
    access->isolate = [lane = _lane, observers = _execution_discard_requests] (
                        isolated_authorities_t ids) -> task_t<void> {
        const auto registered = co_await lane->run_task ([observers] { return *observers; });
        for (const auto &observer : registered)
            if (observer.isolate)
                co_await observer.isolate (ids);
    };
    access->observe_route = std::move (observe_route);
    access->admit = [lease = _owner_lease, clock = _lease_now] {
        const auto snapshot = std::atomic_load_explicit (lease.get (), std::memory_order_acquire);
        const bool awaiting_publication = snapshot->token && !snapshot->admission_deadline;
        return (!snapshot->outage && !awaiting_publication)
               || owner_lease_usable (*snapshot, (*clock) ());
    };
    access->observe = [lane = _lane, observers = _execution_discard_requests] (
                        authority_key_t key, authority_snapshot_t snapshot) {
        lane->try_post ([observers, key = std::move (key), snapshot = std::move (snapshot)] {
            for (const auto &request : *observers)
                if (request.observe)
                    request.observe (key, snapshot);
        });
    };
    _store->configure_access (std::move (access));
}

location_runtime_t::~location_runtime_t ()
{
    // Standalone callers finish or cancel their Store work before closing the completion owner.
    const bool cleanup_only =
      _lifecycle.load (std::memory_order_acquire) == lifecycle_t::needs_drain
      && !detail::try_borrow_completion_dispatcher ();
    if (cleanup_only)
        std::atomic_load_explicit (&_heartbeat_state, std::memory_order_acquire)->request_stop ();
    else
        stop ();
    _store->configure_access ({});
    // Borrowed lane handles can outlive the Runtime; callbacks using its fields cannot.
    _lane->close ();
    if (cleanup_only) {
        const auto lease =
          std::atomic_load_explicit (_owner_lease.get (), std::memory_order_acquire);
        lease->deadlines->cancel ();
        _repository_operations->clear ();
    }
}


} // namespace zlink::framework::runtime
