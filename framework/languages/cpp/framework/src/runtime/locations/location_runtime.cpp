/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/aggregate_inventory.hpp"
#include "runtime/locations/renewal_gate.hpp"
#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/diagnostic_stderr.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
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
namespace
{
constexpr char store_changed_message[] = "The Location Store changed since this process joined it";
}

location_runtime_t::lease_request_t::lease_request_t (
  std::shared_ptr<execution_state_t> execution) :
    _execution (std::move (execution))
{
    _execution->governed.store (true, std::memory_order_release);
    _attempt = _execution->right.start_lease_attempt ();
}

location_runtime_t::lease_request_t::~lease_request_t ()
{
    if (!_settled)
        _execution->right.lease_attempt_unresolved (_attempt);
}

void location_runtime_t::lease_request_t::restart ()
{
    if (!_settled)
        _execution->right.lease_attempt_unresolved (_attempt);
    _attempt = _execution->right.start_lease_attempt ();
    _settled = false;
}

// The caller reports the result of this attempt itself.
execution_right_t::lease_attempt_t location_runtime_t::lease_request_t::settle () noexcept
{
    _settled = true;
    return _attempt;
}

task_t<void> location_runtime_t::heartbeat_accept (std::shared_ptr<heartbeat_attempt_t> attempt,
                                                   execution_right_t::lease_attempt_t lease_attempt,
                                                   location_owner_token_t token,
                                                   std::chrono::system_clock::time_point expires_at,
                                                   std::chrono::system_clock::time_point store_now,
                                                   bool renewal)
{
    auto *runtime = attempt->runtime;
    struct post_accept_work_t
    {
        bool accepted = false;
        std::shared_ptr<repository_operation_t> followup;
        std::vector<std::shared_ptr<repository_operation_t>> operations;
        std::function<void ()> descriptor_renewal;
        std::function<void ()> unconfirmed_reservation_renewal;
    };
    auto work = co_await lease_lane (attempt, [runtime, lease_attempt, token, expires_at, store_now,
                                               renewal, deadline_at = attempt->deadline_at] {
        post_accept_work_t post{};
        const auto current = runtime->owner_lease ();
        // The Store was replaced while this request was under way.
        if (current->owner_id != token.owner_id)
            return post;
        runtime->require_stop ();
        auto &right = runtime->_execution->right;
        const bool accepted = [&] {
            if (renewal)
                return right.lease_renewed (lease_attempt, token, expires_at, store_now);
            auto claim = lease_attempt;
            if (const auto first = runtime->_unanswered_claim)
                claim.started_at = *first;
            const bool claimed = right.lease_claimed (claim, token, expires_at, store_now);
            if (claimed)
                runtime->_unanswered_claim.reset ();
            return claimed;
        }();
        if (!accepted)
            return post;
        const bool same_lease = current->token && current->token->owner_id == token.owner_id
                                && current->token->lease_generation == token.lease_generation;
        const bool published = same_lease ? current->published : !runtime->_publishes_descriptors;
        const bool pending = same_lease && current->activation_pending && !runtime->draining ();
        if (published)
            right.descriptor_published (token);
        runtime->update_owner_lease_on_lane ([&] (auto &lease) {
            lease.token = token;
            lease.published = published;
            lease.activation_pending = pending;
            lease.healthy = true;
            lease.renewed_at = store_now;
            ++lease.observation;
        });
        runtime->_last_error.reset ();
        post.accepted = true;
        const bool publishing = !published || pending;
        if (publishing)
            runtime->schedule_heartbeat_publish_on_lane (deadline_at);
        for (const auto &operation : *runtime->_repository_operations) {
            if (const auto failure = operation->failure ())
                runtime->_last_error = *failure;
            if (!operation->drained.task ().await_ready ())
                post.operations.push_back (operation);
        }
        runtime->scan_object_hosts_on_lane ();
        if (renewal && !publishing && !runtime->_draining) {
            post.descriptor_renewal = runtime->_descriptor_renewal;
            post.unconfirmed_reservation_renewal = runtime->_unconfirmed_reservation_renewal;
        }
        if (!post.operations.empty () || post.descriptor_renewal
            || post.unconfirmed_reservation_renewal) {
            post.followup = std::make_shared<heartbeat_followup_op_t> ();
            register_repository_operation (runtime->_repository_operations, post.followup);
            if (post.descriptor_renewal) {
                std::erase_if (runtime->_descriptor_renewal_inflight, [] (const auto &pending) {
                    return pending->drained.task ().await_ready ();
                });
                runtime->_descriptor_renewal_inflight.push_back (post.followup);
            }
            if (post.unconfirmed_reservation_renewal) {
                std::erase_if (
                  runtime->_unconfirmed_reservation_renewal_inflight,
                  [] (const auto &pending) { return pending->drained.task ().await_ready (); });
                runtime->_unconfirmed_reservation_renewal_inflight.push_back (post.followup);
            }
        }
        auto *replies = runtime->_store->relocation_replies ();
        if (!replies || runtime->_draining || runtime->_reply_renewal
            || (runtime->_next_reply_scan && store_now < *runtime->_next_reply_scan))
            return post;
        auto operation = std::make_shared<repository_operation_t> ();
        runtime->_reply_renewal = operation;
        register_repository_operation (runtime->_repository_operations, operation);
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
        return post;
    });
    if (!work.accepted)
        co_return;
    runtime->wake_owner_lease_observers ();
    if (work.followup) {
        auto followup = std::move (work.followup);
        if (!infrastructure_executor ()->try_submit_internal (
              [runtime, lane = runtime->_lane, followup, token,
               operations = std::move (work.operations),
               descriptor_renewal = std::move (work.descriptor_renewal),
               unconfirmed_reservation_renewal = std::move (work.unconfirmed_reservation_renewal)] {
                  auto record = [runtime, &lane] (std::string message) {
                      static_cast<void> (
                        lane
                          ->run_task ([runtime, message = std::move (message)] () mutable {
                              runtime->record_failure_on_lane (std::move (message));
                          })
                          .result ());
                  };
                  for (const auto &operation : operations) {
                      try {
                          operation->progress (token);
                      }
                      catch (const std::exception &error) {
                          record (error.what ());
                      }
                      catch (...) {
                          record ("Location repository follow-up failed");
                      }
                  }
                  if (descriptor_renewal) {
                      try {
                          descriptor_renewal ();
                      }
                      catch (const std::exception &error) {
                          record (error.what ());
                      }
                      catch (...) {
                          record ("Location descriptor renewal callback failed");
                      }
                  }
                  if (unconfirmed_reservation_renewal) {
                      try {
                          unconfirmed_reservation_renewal ();
                      }
                      catch (const std::exception &error) {
                          record (error.what ());
                      }
                      catch (...) {
                          record ("Location unconfirmed reservation renewal callback failed");
                      }
                  }
                  followup->drained.complete (result_t<void>::success ());
              }))
            followup->drained.complete (result_t<void>::success ());
    }
}

// The startup of the host makes the first publication. This one repeats it off the lease lane
// for a new token until it succeeds, coalescing overlapping requests.
void location_runtime_t::schedule_heartbeat_publish_on_lane (
  std::chrono::steady_clock::time_point deadline_at)
{
    if (!_published_descriptors)
        return;
    if (_heartbeat_publish) {
        _heartbeat_publish_pending = true;
        if (deadline_at > _heartbeat_publish_pending_deadline)
            _heartbeat_publish_pending_deadline = deadline_at;
        return;
    }
    auto operation = std::make_shared<heartbeat_publish_op_t> ();
    _heartbeat_publish = operation;
    register_repository_operation (_repository_operations, operation);
    auto finish = [this, lane = _lane, operation] {
        if (!lane->try_post ([this, operation] {
                if (_heartbeat_publish == operation)
                    _heartbeat_publish.reset ();
                operation->drained.complete (result_t<void>::success ());
                if (!_heartbeat_publish_pending)
                    return;
                _heartbeat_publish_pending = false;
                const auto pending_deadline = _heartbeat_publish_pending_deadline;
                _heartbeat_publish_pending_deadline = {};
                const auto heartbeat =
                  std::atomic_load_explicit (&_heartbeat_state, std::memory_order_acquire);
                if ((heartbeat && heartbeat->stop.load (std::memory_order_acquire))
                    || operation->cancellation.stop_requested ())
                    return;
                const auto current = owner_lease ();
                if (current->token
                    && (!current->published || (current->activation_pending && !_draining)))
                    schedule_heartbeat_publish_on_lane (pending_deadline);
            }))
            operation->drained.complete (result_t<void>::success ());
    };
    if (!infrastructure_executor ()->try_submit_internal ([this, operation, deadline_at, finish] {
            auto pending = std::make_shared<task_t<void>> (
              run_heartbeat_publish_async (this, operation, deadline_at));
            detail::observe_task_terminal (*pending,
                                           [pending, finish] (const auto &) { finish (); });
        })) {
        _heartbeat_publish.reset ();
        operation->drained.complete (result_t<void>::success ());
    }
}

task_t<void>
location_runtime_t::run_heartbeat_publish_async (location_runtime_t *runtime,
                                                 std::shared_ptr<heartbeat_publish_op_t> operation,
                                                 std::chrono::steady_clock::time_point deadline_at)
{
    const auto cancellation = operation->cancellation.get_token ();
    if (cancellation.stop_requested ())
        co_return;
    // The publication owner also drains the Host callback, including continuations that still
    // borrow Host state after physical Store completion.
    const auto published = co_await await_result (runtime->descriptor_write_confirmed (
      [runtime, cancellation, deadline_at] {
          auto pending = runtime->republish_descriptors (location_write_intent_t::renew,
                                                         cancellation, deadline_at);
          return detail::project_task_terminal<location_write_result_t> (
            pending, [] (const result_t<std::optional<location_owner_token_t>> &result) {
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
      *runtime->_lease_now, cancellation, deadline_at));
    if (!published && !cancellation.stop_requested ()) {
        auto message = published.error () ? std::string (published.error ()->what ())
                                          : std::string ("Location descriptor publication failed");
        static_cast<void> (co_await await_result (
          runtime->_lane->run_task ([runtime, message = std::move (message)] () mutable {
              runtime->record_failure_on_lane (std::move (message));
          })));
    }
    runtime->wake_owner_lease_observers ();
}

task_t<std::optional<owner_lease_read_result_t>>
location_runtime_t::heartbeat_confirm (std::shared_ptr<heartbeat_attempt_t> attempt,
                                       std::string &failure)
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
          runtime->_store->confirm_owner_lease (runtime->owner_id ()), attempt);
        if (!response)
            co_return std::nullopt;
        if (response->has_value ())
            co_return response->value ();
        failure =
          response->error () ? response->error ()->what () : "owner lease confirmation read failed";
        failed = true;
    }
    catch (const std::exception &error) {
        failure = error.what ();
        failed = true;
    }
    if (failed)
        co_await heartbeat_failure (attempt, failure);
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
        const auto lease =
          co_await lease_lane (attempt, [runtime, metrics_enabled, lateness_seconds] {
              if (metrics_enabled && lateness_seconds > 0)
                  runtime->record_lease_metric_on_lane (false, lateness_seconds);
              return std::pair{runtime->owner_id (), runtime->current_owner_token_unchecked ()};
          });
        const auto &owner_id = lease.first;
        const auto &owner_token = lease.second;
        bool scheduled = false;
        if (auto heartbeat = attempt->heartbeat.lock ()) {
            if (heartbeat->stop.load (std::memory_order_acquire))
                co_return outcome;
            std::lock_guard lock (heartbeat->gate);
            scheduled = heartbeat->current == attempt;
        }
        // Only the startup reports another Store as an error. Later the host joins it.
        const auto store_changed = [&] {
            if (scheduled) {
                runtime->_execution->right.store_replaced ();
                return lease_lane (
                  attempt, [runtime, owner_id] { runtime->replace_store_on_lane (owner_id); });
            }
            outcome.rejection = owner_lease_claim_rejection_t::store_changed;
            outcome.message = store_changed_message;
            return heartbeat_failure (attempt, store_changed_message);
        };
        lease_request_t request (runtime->_execution);
        auto make_isolation_attempt = [runtime, attempt, &request] (
                                        std::optional<location_owner_token_t> expected_token) {
            isolation_attempt_t guard;
            guard.renewal_number = request.attempt ().number;
            guard.creation_watermark = current_local_object_sequence ();
            guard.expected_store_id = runtime->_store->remembered_store_id ();
            guard.is_current = [weak_heartbeat = attempt->heartbeat,
                                cancellation = attempt->cancellation,
                                deadline_at = attempt->deadline_at, now = runtime->_lease_now,
                                owner_lease = runtime->_owner_lease,
                                expected_token = std::move (expected_token)] {
                if (cancellation.stop_requested ())
                    return false;
                if (const auto hb = weak_heartbeat.lock ();
                    !hb || hb->stop.load (std::memory_order_acquire))
                    return false;
                if ((*now) () >= deadline_at)
                    return false;
                const auto snapshot =
                  std::atomic_load_explicit (owner_lease.get (), std::memory_order_acquire);
                if (expected_token)
                    return snapshot->token && snapshot->token->owner_id == expected_token->owner_id
                           && snapshot->token->lease_generation == expected_token->lease_generation;
                return !snapshot->token;
            };
            return guard;
        };
        if (owner_token) {
            std::string failure = "owner lease renewal timed out";
            std::optional<owner_lease_renew_result_t> result;
            try {
                if (remaining_until (attempt->deadline_at, (*attempt->runtime->_lease_now) ())
                    <= std::chrono::milliseconds::zero ()) {
                    co_await heartbeat_failure (attempt, failure);
                    co_return outcome;
                }
                auto response =
                  co_await await_heartbeat_store (runtime->_store->renew_owner_lease (
                                                    *owner_token, runtime->_options.owner_lease_ttl,
                                                    make_isolation_attempt (owner_token)),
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
                    co_await heartbeat_accept (attempt, request.settle (), *owner_token,
                                               renewed->lease_expires_at, renewed->store_now, true);
                    outcome.result = *renewed;
                    co_return outcome;
                }
                // The Store has no lease with this token. The claim below does not wait for the
                // cleanup of the discarded objects.
                co_await heartbeat_lost (attempt, request.settle (), *owner_token);
            } else {
                runtime->_execution->right.lease_attempt_unresolved (request.settle ());
                if (metrics_enabled)
                    co_await lease_lane (attempt, [runtime] {
                        runtime->record_lease_metric_on_lane (true);
                        return true;
                    });
                const auto exact = co_await heartbeat_confirm (attempt, failure);
                if (!exact) {
                    co_await heartbeat_failure (attempt, failure);
                    co_return outcome;
                }
                const auto *found = std::get_if<owner_lease_found_t> (&*exact);
                if (found && found->token.owner_id == owner_token->owner_id
                    && found->token.lease_generation == owner_token->lease_generation
                    && found->lease_expires_at > found->store_now) {
                    // The lease is still ours, but nothing shows which renewal reached the Store.
                    // The next renewal settles the execution right; health recovers here.
                    co_await lease_lane (attempt, [runtime, owner_token] {
                        const auto current = runtime->current_owner_token_unchecked ();
                        if (current && current->owner_id == owner_token->owner_id
                            && current->lease_generation == owner_token->lease_generation) {
                            runtime->update_owner_lease_on_lane (
                              [] (auto &lease) { lease.healthy = true; });
                            runtime->_last_error.reset ();
                        }
                    });
                    outcome.result =
                      owner_lease_renewed_t{found->lease_expires_at, found->store_now};
                    co_return outcome;
                }
                co_await heartbeat_failure (attempt, failure);
                co_await heartbeat_lost (attempt, request.attempt (), *owner_token);
            }
            if (!scheduled)
                co_return outcome;
        }

        const auto format = co_await await_heartbeat_store (
          runtime->_store->ensure_store_format (attempt->cancellation), attempt);
        if (!format || !*format) {
            const auto *error = format ? format->error () : nullptr;
            co_await heartbeat_failure (attempt,
                                        error ? error->what ()
                                              : (format ? "Location Store conversion failed"
                                                        : "Location Store conversion timed out"));
            co_return outcome;
        }
        if (format->value () == store_format_result_t::store_changed) {
            co_await store_changed ();
            co_return outcome;
        }
        // GCC-COAWAIT-01: keep the suspension out of a conditional operand.
        const bool same_owner = co_await lease_lane (attempt, [runtime, owner_id] {
            if (runtime->owner_lease ()->owner_id != owner_id)
                return false;
            runtime->identify_store ();
            return true;
        });
        if (!same_owner)
            co_return outcome;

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
            request.restart ();
            auto response = co_await await_heartbeat_store (
              runtime->_store->claim_owner_lease (owner_id, runtime->_options.owner_lease_ttl,
                                                  make_isolation_attempt (std::nullopt)),
              attempt);
            if (response)
                claim = response->value ();
        }
        catch (const std::exception &error) {
            failure = error.what ();
        }
        if (!claim) {
            co_await lease_lane (attempt, [runtime, owner_id, started = request.attempt ()] {
                if (runtime->owner_id () == owner_id && !runtime->_unanswered_claim)
                    runtime->_unanswered_claim = started.started_at;
            });
            if (!attempt->cancellation.stop_requested ()) {
                const auto exact = co_await heartbeat_confirm (attempt, failure);
                const auto *confirmed =
                  exact ? std::get_if<owner_lease_found_t> (&*exact) : nullptr;
                if (confirmed && confirmed->lease_expires_at > confirmed->store_now) {
                    co_await heartbeat_accept (attempt, request.settle (), confirmed->token,
                                               confirmed->lease_expires_at, confirmed->store_now,
                                               false);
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
            co_await heartbeat_accept (attempt, request.settle (), claimed->token,
                                       claimed->lease_expires_at, claimed->store_now, false);
            outcome.result = owner_lease_renewed_t{claimed->lease_expires_at, claimed->store_now};
            co_return outcome;
        }
        if (std::holds_alternative<owner_lease_generation_exhausted_t> (*claim)) {
            co_await heartbeat_failure (attempt, "owner lease generation is exhausted");
            outcome.rejection = owner_lease_claim_rejection_t::generation_exhausted;
            outcome.message = "owner lease generation is exhausted";
            co_return outcome;
        }
        if (std::holds_alternative<owner_lease_store_changed_t> (*claim)) {
            co_await store_changed ();
            co_return outcome;
        }
        if (scheduled) {
            const auto exact = co_await heartbeat_confirm (attempt, failure);
            const auto *confirmed = exact ? std::get_if<owner_lease_found_t> (&*exact) : nullptr;
            // An earlier claim whose answer was lost.
            if (confirmed && confirmed->lease_expires_at > confirmed->store_now) {
                co_await heartbeat_accept (attempt, request.settle (), confirmed->token,
                                           confirmed->lease_expires_at, confirmed->store_now,
                                           false);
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

task_t<void> location_runtime_t::heartbeat_lost (std::shared_ptr<heartbeat_attempt_t> attempt,
                                                 execution_right_t::lease_attempt_t lease_attempt,
                                                 location_owner_token_t token)
{
    auto *runtime = attempt->runtime;
    co_await lease_lane (attempt, [runtime, lease_attempt, token = std::move (token)] {
        runtime->_execution->right.lease_attempt_found_other_owner (lease_attempt, token);
        const auto current = runtime->current_owner_token_unchecked ();
        if (current && current->owner_id == token.owner_id
            && current->lease_generation == token.lease_generation)
            runtime->clear_owner_lease_on_lane ();
    });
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

task_t<void> location_runtime_t::cleanup_committed_inventory (aggregate_fence_t fence,
                                                              location_owner_token_t target,
                                                              std::string mesh) const
{
    // The repository drain keeps the runtime alive until the current Store operation settles.
    std::stop_source stop;
    auto refresh = std::make_shared<const std::function<void ()>> ([this, target, stop] () mutable {
        const auto owner = current_owner_token_unchecked ();
        if (std::atomic_load (&_heartbeat_state)->stop.load (std::memory_order_acquire) || !owner
            || owner->owner_id != target.owner_id
            || owner->lease_generation != target.lease_generation)
            stop.request_stop ();
    });
    location_store_cancellation_t cancellation{stop.get_token (), std::move (refresh)};
    struct committed_inventory_t
    {
        const location_runtime_t *runtime;
        aggregate_fence_t fence;
        location_store_cancellation_t cancellation;
        std::function<void ()> first_failure;

        task_t<bool> operator() (location_owner_token_t)
        {
            if (runtime->draining () || cancellation.stop_requested ())
                co_return true;

            // Only the first attempt has a reporting deadline. The Store still owns its
            // outstanding request, so the renewal lane never submits a second one in parallel.
            auto report = std::exchange (first_failure, {});
            std::shared_ptr<detail::deadline_state_t> deadline;
            if (report) {
                deadline = std::make_shared<detail::deadline_state_t> ();
                detail::deadline_scheduler_t::instance ().schedule (
                  std::chrono::steady_clock::now () + runtime->_options.owner_lease_renew_timeout,
                  deadline, report);
            }
            const auto removed = co_await await_result (
              runtime->_store->delete_relocation_inventory (fence, cancellation));
            const bool completed = (removed && removed.value ()) || cancellation.stop_requested ();
            if (deadline && !deadline->cancelled.exchange (true, std::memory_order_acq_rel)
                && !completed)
                report ();
            co_return completed;
        }
    };

    auto report = [monitoring = _monitoring, mesh = std::move (mesh), token = stop.get_token (),
                   inventory = aggregate_inventory::key_suffix (fence)] {
        if (token.stop_requested () || !monitoring)
            return;
        runtime_metrics_t metrics (monitoring);
        metrics.counter ("zlink.relocation.publication_clear_failed", "{failure}", 1,
                         {{"mesh_name", mesh}});
        detail::diagnostic_event_sink_t::log_if_configured (
          monitoring->diagnostics_logger, log_level_t::warn, "relocation_publication_clear_failed",
          {{"mesh_name", mesh}, {"inventory", inventory}});
    };
    return discarded_cleanup_submission () (
      committed_inventory_t{this, std::move (fence), std::move (cancellation), std::move (report)},
      task_t<void> (result_t<void>::success ()), {}, [stop] () mutable { stop.request_stop (); });
}

bool location_runtime_t::discarded_authority_t::pending_ready () const
{
    std::lock_guard lock (mutex);
    return pending && pending->await_ready ();
}

std::optional<std::string> location_runtime_t::discarded_authority_t::failure () const
{
    if (settled.await_ready ()) {
        const auto result = detail::task_result_access_t::read (settled);
        if (!result)
            return result.error () ? result.error ()->what () : "Local discard failed";
    }
    std::lock_guard lock (mutex);
    if (pending && pending->await_ready ()) {
        const auto result = detail::task_result_access_t::read (*pending);
        if (!result)
            return result.error () ? result.error ()->what () : "Discard authority cleanup failed";
    }
    return std::nullopt;
}

void location_runtime_t::discarded_authority_t::progress (location_owner_token_t owner)
{
    {
        std::lock_guard lock (mutex);
        if (observation_stopped || drained.task ().await_ready () || !settled.await_ready ()
            || in_progress || (pending && !pending->await_ready ()))
            return;
        in_progress = true;
    }
    // A local discard that failed has ended too, and its object never runs again.
    std::shared_ptr<task_t<bool>> started;
    try {
        started = std::make_shared<task_t<bool>> (cleanup (std::move (owner)));
    }
    catch (...) {
        bool stopped = false;
        {
            std::lock_guard lock (mutex);
            in_progress = false;
            stopped = observation_stopped;
        }
        if (stopped)
            drained.complete (result_t<void>::success ());
        throw;
    }
    bool stopped = false;
    {
        std::lock_guard lock (mutex);
        pending = started;
        in_progress = false;
        stopped = observation_stopped;
    }
    detail::observe_task_terminal (
      *started, [self = shared_from_this (), started, stopped] (const result_t<bool> &result) {
          if (stopped || (result && result.value ()))
              self->drained.complete (result_t<void>::success ());
      });
}

bool location_runtime_t::discarded_reservations_t::add (discarded_reservation_t reservation)
{
    const std::lock_guard lock (mutex);
    auto &reservations = by_authority[reservation.authority_key.value];
    reservations.push_back (std::move (reservation));
    return reservations.size () == 1;
}

void location_runtime_t::discarded_reservations_t::stop_waiting (const std::string &key)
{
    std::vector<discarded_reservation_t> pending;
    {
        const std::lock_guard lock (mutex);
        const auto found = by_authority.find (key);
        if (found == by_authority.end ())
            return;
        pending = found->second;
    }
    // A host stop ends the reply wait without confirming a Store change (Cancellation §5).
    for (const auto &item : pending)
        if (item.removed)
            item.removed->complete (result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                             "Location runtime stopped"));
}

task_t<bool> location_runtime_t::discarded_reservations_t::cleanup (
  std::shared_ptr<discarded_reservations_t> watched,
  location_repository_t &store,
  std::string key,
  location_owner_token_t owner)
{
    std::vector<discarded_reservation_t> checked;
    {
        const std::lock_guard lock (watched->mutex);
        checked = watched->by_authority[key];
    }
    auto left = co_await store.cleanup_reservations (checked, std::move (owner));
    // A reservation can be added during the Store calls. It is appended after the checked ones.
    const std::lock_guard lock (watched->mutex);
    const auto found = watched->by_authority.find (key);
    auto &reservations = found->second;
    left.insert (left.end (), reservations.begin () + static_cast<std::ptrdiff_t> (checked.size ()),
                 reservations.end ());
    reservations = std::move (left);
    if (!reservations.empty ())
        co_return false;
    watched->by_authority.erase (found);
    co_return true;
}

void location_runtime_t::discarded_authority_t::stop_observation ()
{
    if (stop_waiting)
        stop_waiting ();
    // Logical cleanup may still need another heartbeat. Stop drains only
    // the physical operation that has already borrowed the repository.
    std::shared_ptr<task_t<bool>> active;
    bool starting = false;
    {
        std::lock_guard lock (mutex);
        observation_stopped = true;
        starting = in_progress;
        if (!starting && pending && !pending->await_ready ())
            active = pending;
    }
    if (starting)
        return;
    if (active)
        detail::observe_task_terminal (*active,
                                       [self = shared_from_this (), active] (const auto &) {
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
        const auto lease = owner_lease ();
        const auto decision = _execution->right.decision ();
        return observation_status_t{_last_error, lease->healthy, lease->renewed_at, decision.term,
                                    decision.state == execution_right_t::state_t::open};
    });
}

serial_execution_queue_t::execution_admission_t
location_runtime_t::execution_policy (std::shared_ptr<execution_state_t> execution)
{
    const auto created_in = execution->right.decision ().term;
    return [execution = std::move (execution), created_in] (const serial_execution_queue_t &queue) {
        using status_t = serial_execution_queue_t::execution_status_t;
        if (!execution->governed.load (std::memory_order_acquire))
            return status_t::allowed;
        std::chrono::steady_clock::time_point opened;
        switch (execution->right.check (created_in, &opened)) {
            case execution_right_t::admission_t::allowed:
                queue.observe_reopening (opened);
                return status_t::allowed;
            case execution_right_t::admission_t::paused:
                return status_t::stopped;
            case execution_right_t::admission_t::discarded:
                break;
        }
        return status_t::ownership_lost;
    };
}

serial_execution_queue_t::execution_admission_t location_runtime_t::execution_policy () const
{
    return execution_policy (_execution);
}

serial_execution_queue_t::execution_admission_t location_runtime_t::host_execution_policy () const
{
    return [execution = _execution] (const serial_execution_queue_t &queue) {
        using status_t = serial_execution_queue_t::execution_status_t;
        if (!execution->governed.load (std::memory_order_acquire))
            return status_t::allowed;
        const auto decision = execution->right.decision ();
        if (decision.state != execution_right_t::state_t::open)
            return status_t::stopped;
        queue.observe_reopening (decision.last_opened_at);
        return status_t::allowed;
    };
}

std::function<serial_execution_queue_t::execution_admission_t ()>
location_runtime_t::execution_policy_factory () const
{
    return [execution = _execution] { return execution_policy (execution); };
}

std::chrono::steady_clock::time_point location_runtime_t::execution_valid_until () const
{
    return steady_time (_execution->right.decision ().valid_until);
}

// The two clocks run apart while the host sleeps, so a time is converted anew for each use.
std::chrono::steady_clock::time_point
location_runtime_t::steady_time (execution_right_t::clock_t::time_point at) const
{
    if (at == execution_right_t::clock_t::time_point::max ())
        return std::chrono::steady_clock::time_point::max ();
    return (*_lease_now) () + (at - _execution->right.now ());
}

void location_runtime_t::configure_host (bool creates_objects)
{
    require_stop ();
    _lane
      ->run_checked ([this, creates_objects] {
          _publishes_descriptors = true;
          _creates_objects = creates_objects;
          _execution->right.creates_objects (creates_objects);
      })
      .get ();
}

task_t<void> location_runtime_t::on_peer_confirmation (
  std::function<void (const peer_connection_t &, std::uint64_t)> probe)
{
    return _lane->run_task (
      [this, probe = std::move (probe)] () mutable { _peer_probes.push_back (std::move (probe)); });
}

void location_runtime_t::on_store_replaced (std::function<void ()> replaced)
{
    _lane
      ->run_checked ([this, replaced = std::move (replaced)] () mutable {
          _store_replaced.push_back (std::move (replaced));
      })
      .get ();
}

void location_runtime_t::request_execution_update (
  location_runtime_t *runtime,
  const std::shared_ptr<state_lane_t> &lane,
  const std::shared_ptr<std::atomic<execution_update_state_t>> &state) noexcept
{
    // If idle, claim ownership (running). If running, mark pending so the active pass runs again
    // before returning. If pending, a follow-up pass is already guaranteed.
    auto current = state->load (std::memory_order_acquire);
    for (;;) {
        if (current == execution_update_state_t::pending)
            return;
        const auto next = current == execution_update_state_t::idle
                            ? execution_update_state_t::running
                            : execution_update_state_t::pending;
        if (state->compare_exchange_weak (current, next, std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
            if (current != execution_update_state_t::idle)
                return;
            break;
        }
    }
    const auto drain_execution_updates = [runtime, state] {
        for (;;) {
            state->store (execution_update_state_t::running, std::memory_order_release);
            try {
                runtime->update_execution_on_lane ();
            }
            catch (const std::exception &error) {
                // Keep the state machine alive so a pending or later change still runs.
                detail::format_diagnostic_stderr ([&] (std::ostream &line) {
                    line << "zlink execution update failed: " << error.what ();
                });
            }
            catch (...) {
                // Keep the state machine alive so a pending or later change still runs.
                detail::format_diagnostic_stderr ([&] (std::ostream &line) {
                    line << "zlink execution update failed: unknown exception";
                });
            }
            auto expected = execution_update_state_t::running;
            if (state->compare_exchange_strong (expected, execution_update_state_t::idle,
                                                std::memory_order_acq_rel,
                                                std::memory_order_acquire))
                return;
        }
    };
    try {
        if (lane->is_on_lane ()) {
            drain_execution_updates ();
            return;
        }
        if (lane->try_post (drain_execution_updates))
            return;
    }
    catch (const std::exception &) {
        // Without memory for the turn the next change or renewal asks again.
    }
    state->store (execution_update_state_t::idle, std::memory_order_release);
}

void location_runtime_t::update_execution_on_lane ()
{
    const auto decision = _execution->right.decision ();
    const auto heartbeat = std::atomic_load_explicit (&_heartbeat_state, std::memory_order_acquire);
    // Stop hands the objects over to the Host.
    if (heartbeat->stop.load (std::memory_order_acquire))
        return;
    schedule_execution_deadline_on_lane (decision.valid_until);
    const bool open = decision.state == execution_right_t::state_t::open;
    const bool opened = open && !_execution_open;
    const bool discarded = decision.term != _discarded_before;
    if (discarded || open != _execution_open) {
        _discarded_before = decision.term;
        _execution_open = open;
        update_owner_lease_on_lane ([] (auto &lease) { ++lease.observation; });
        heartbeat->notify ();
    }
    if (discarded || opened)
        _execution_open_waiters->notify_all ();
    if (discarded) {
        notify_owner_lease_ended ();
        discard_executions_on_lane ();
    }
    if (opened)
        for (const auto &observer : *_execution_discard_requests)
            if (observer.resume) {
                try {
                    observer.resume ();
                }
                catch (const std::exception &error) {
                    detail::format_diagnostic_stderr ([&] (std::ostream &line) {
                        line << "zlink execution resume observer failed: " << error.what ();
                    });
                }
                catch (...) {
                    detail::format_diagnostic_stderr ([&] (std::ostream &line) {
                        line << "zlink execution resume observer failed: unknown exception";
                    });
                }
            }
    confirm_peers_on_lane ();
}

void location_runtime_t::cancel_execution_deadline_on_lane ()
{
    if (_execution_deadline)
        _execution_deadline->cancelled.store (true, std::memory_order_release);
    _execution_deadline.reset ();
}

// The timer only asks for the decision again. The scheduler uses another clock than the decision,
// so a timer that comes too early sets the next one.
void location_runtime_t::schedule_execution_deadline_on_lane (
  execution_right_t::clock_t::time_point valid_until)
{
    cancel_execution_deadline_on_lane ();
    if (valid_until == execution_right_t::clock_t::time_point::max ())
        return;
    _execution_deadline = std::make_shared<detail::deadline_state_t> ();
    detail::deadline_scheduler_t::instance ().schedule (
      steady_time (valid_until), _execution_deadline,
      [this, lane = _lane, requested = _execution_update_requested] {
          request_execution_update (this, lane, requested);
      });
}

object_creation_t location_runtime_t::begin_creation () const
{
    // Between a discard and its turn on the lane this is still the previous term. A creation that
    // begins there counts as discarded, which is the safe side.
    const auto creations = std::atomic_load_explicit (&_creations, std::memory_order_acquire);
    return {{_execution, &_execution->right},
            creations->term,
            creations->discard.get_token (),
            discarded_authority_cleanup (),
            _execution_open_waiters};
}

std::shared_ptr<void> location_runtime_t::begin_local_discard (const authority_key_t &key) const
{
    auto registry = _local_discards;
    auto slot = std::make_shared<task_completion_source_t<void>> ();
    auto key_value = key.value;
    {
        std::lock_guard lock (registry->mutex);
        registry->slots[key_value].push_back (slot);
        registry->active_slots.fetch_add (1, std::memory_order_release);
    }
    auto *raw = slot.get ();
    return std::shared_ptr<void> (raw, [registry = std::move (registry), slot = std::move (slot),
                                        key_value = std::move (key_value)] (void *) {
        {
            std::lock_guard lock (registry->mutex);
            if (const auto it = registry->slots.find (key_value); it != registry->slots.end ()) {
                auto &entries = it->second;
                const auto removed = std::erase (entries, slot);
                if (removed > 0)
                    registry->active_slots.fetch_sub (removed, std::memory_order_acq_rel);
                if (entries.empty ())
                    registry->slots.erase (it);
            }
        }
        slot->complete (result_t<void>::success ());
    });
}

task_t<void>
location_runtime_t::await_local_discard (const authority_key_t &key,
                                         std::chrono::steady_clock::time_point deadline,
                                         std::stop_token cancellation) const
{
    if (_local_discards->active_slots.load (std::memory_order_acquire) == 0)
        co_return;
    std::vector<task_t<void>> pending;
    {
        std::lock_guard lock (_local_discards->mutex);
        if (const auto it = _local_discards->slots.find (key.value);
            it != _local_discards->slots.end ()) {
            pending.reserve (it->second.size ());
            for (const auto &slot : it->second)
                pending.push_back (slot->task ());
        }
    }
    for (auto &wait : pending) {
        if (deadline == std::chrono::steady_clock::time_point::max ()
            && !cancellation.stop_possible ()) {
            co_await wait;
        } else {
            const auto waited = co_await observe_until (std::move (wait), deadline, cancellation);
            if (!waited)
                waited.value ();
        }
    }
    co_return;
}

std::size_t location_runtime_t::local_discard_slot_count () const
{
    std::lock_guard lock (_local_discards->mutex);
    return _local_discards->slots.size ();
}

void location_runtime_t::discard_executions_on_lane ()
{
    const auto heartbeat = std::atomic_load_explicit (&_heartbeat_state, std::memory_order_acquire);
    const auto creations = std::atomic_exchange_explicit (
      &_creations, std::make_shared<creations_t> (creations_t{_discarded_before, {}}),
      std::memory_order_acq_rel);
    // The creations continue where their wait is stopped, so this lane does not stop it. A host
    // that takes no more work ends its creations itself.
    static_cast<void> (infrastructure_executor ()->try_submit_internal (
      [creations] { creations->discard.request_stop (); }));
    for (const auto &observer : *_execution_discard_requests) {
        auto operation = std::make_shared<repository_operation_t> ();
        register_repository_operation (_repository_operations, operation);
        const auto finished = [operation] {
            operation->drained.complete (result_t<void>::success ());
        };
        // The cleanup registers its Store work on this lane, so it starts outside of it.
        if (!infrastructure_executor ()->try_submit_internal (
              [heartbeat, discard = observer.discard, finished] {
                  auto pending = std::make_shared<task_t<void>> (discard_executions (
                    discard, [heartbeat] (const serial_execution_queue_t &queue) {
                        using status_t = serial_execution_queue_t::execution_status_t;
                        // A request already delivered to an owner must not start object cleanup
                        // after stop hands the cleanup over to the Host.
                        return !heartbeat->stop.load (std::memory_order_acquire)
                                   && queue.execution_status () == status_t::ownership_lost
                                 ? status_t::ownership_lost
                                 : status_t::allowed;
                    }));
                  detail::observe_task_terminal (
                    *pending, [pending, finished] (const auto &) { finished (); });
              }))
            finished ();
    }
}

task_t<void> location_runtime_t::discard_executions (
  std::function<task_t<void> (serial_execution_queue_t::execution_admission_t)> discard,
  serial_execution_queue_t::execution_admission_t admission)
{
    co_await discard (std::move (admission));
}

void location_runtime_t::confirm_peers_on_lane ()
{
    const auto confirmation = _execution->right.confirmation ();
    if (!confirmation || confirmation->number == _confirmation_requested)
        return;
    _confirmation_requested = confirmation->number;
    if (confirmation->renewal_needed)
        renew_now ();
    for (const auto &probe : _peer_probes)
        for (const auto &connection : confirmation->unanswered)
            // A refused submission means that the host is stopping.
            static_cast<void> (infrastructure_executor ()->try_submit_internal (
              [probe, connection, number = confirmation->number] {
                  try {
                      probe (connection, number);
                  }
                  catch (const std::exception &error) {
                      // The confirmation of a connection that was not asked ends by its time limit.
                      detail::format_diagnostic_stderr ([&] (std::ostream &line) {
                          line << "zlink peer confirmation probe failed: " << error.what ();
                      });
                  }
              }));
}

void location_runtime_t::replace_store_on_lane (const std::string &owner_id)
{
    const auto heartbeat = std::atomic_load_explicit (&_heartbeat_state, std::memory_order_acquire);
    if (owner_lease ()->owner_id != owner_id || heartbeat->stop.load (std::memory_order_acquire))
        return;
    _execution->right.store_replaced ();
    _store->forget_store ();
    auto next = make_owner_id ();
    _own_owner_ids.insert (next);
    update_owner_lease_on_lane ([&next] (auto &lease) {
        lease.owner_id = std::move (next);
        lease.token.reset ();
        lease.published = false;
        lease.activation_pending = false;
        lease.healthy = false;
        lease.renewed_at.reset ();
        ++lease.observation;
    });
    _last_error = store_changed_message;
    _unanswered_claim.reset ();
    _next_reply_scan.reset ();
    _listed_object_hosts.clear ();
    for (const auto &replaced : _store_replaced)
        replaced ();
    renew_now ();
}

void location_runtime_t::renew_now ()
{
    const auto heartbeat = std::atomic_load_explicit (&_heartbeat_state, std::memory_order_acquire);
    {
        std::lock_guard lock (heartbeat->gate);
        heartbeat->renew_now = true;
    }
    heartbeat->notify ();
}

void location_runtime_t::descriptors_published_on_lane (const location_owner_token_t &token)
{
    _published_descriptors = true;
    const auto current = owner_lease ();
    if (!current->token || current->published || current->token->owner_id != token.owner_id
        || current->token->lease_generation != token.lease_generation)
        return;
    _execution->right.descriptor_published (token);
    update_owner_lease_on_lane ([this] (auto &lease) {
        lease.published = true;
        lease.activation_pending = _activate_descriptors && !draining ();
    });
}

bool location_runtime_t::names_other_host_on_lane (const std::vector<std::string> &owner_ids) const
{
    return std::any_of (owner_ids.begin (), owner_ids.end (), [this] (const auto &owner_id) {
        return !_own_owner_ids.contains (owner_id);
    });
}

task_t<void> location_runtime_t::object_hosts_listed (std::string mesh_name,
                                                      std::vector<std::string> owner_ids)
{
    return _lane->run_task (
      [this, mesh_name = std::move (mesh_name), owner_ids = std::move (owner_ids)] () mutable {
          const bool present = names_other_host_on_lane (owner_ids);
          _listed_object_hosts.insert_or_assign (std::move (mesh_name), present);
          if (present)
              _execution->right.other_object_hosts_listed (true);
      });
}

// A host of another MeshName can take the objects too (§5.1). Only the whole namespace shows that
// there is none, so it is read after each renewal while the own MeshNames show none.
void location_runtime_t::scan_object_hosts_on_lane ()
{
    const auto shows_other_host = [this] {
        return std::any_of (_listed_object_hosts.begin (), _listed_object_hosts.end (),
                            [] (const auto &listed) { return listed.second; });
    };
    if (!_creates_objects || _draining || _object_host_scan || shows_other_host ())
        return;
    auto scan = std::make_shared<object_host_scan_t> ();
    _object_host_scan = scan;
    register_repository_operation (_repository_operations, scan);
    using owner_ids_t = std::vector<std::string>;
    const auto finish = [this, lane = _lane, scan, shows_other_host,
                         owner_id = owner_id ()] (const result_t<owner_ids_t> &result) {
        auto listed = result ? std::make_shared<const owner_ids_t> (result.value ()) : nullptr;
        if (!lane->try_post ([this, scan, shows_other_host, owner_id, listed] {
                _object_host_scan.reset ();
                // The hosts of a replaced Store say nothing about the current one.
                if (listed && this->owner_id () == owner_id)
                    _execution->right.other_object_hosts_listed (
                      shows_other_host () || names_other_host_on_lane (*listed));
                scan->drained.complete (result_t<void>::success ());
            }))
            scan->drained.complete (result_t<void>::success ());
    };
    if (!infrastructure_executor ()->try_submit_internal (
          [store = _store, cancellation = scan->cancellation.get_token (), finish] {
              auto pending =
                std::make_shared<task_t<owner_ids_t>> (list_object_hosts (*store, cancellation));
              detail::observe_task_terminal (
                *pending,
                [pending, finish] (const result_t<owner_ids_t> &result) { finish (result); });
          }))
        finish (result_t<owner_ids_t>::failure (framework_error_kind_t::shutting_down,
                                                "MeshNode list executor stopped"));
}

task_t<std::vector<std::string>>
location_runtime_t::list_object_hosts (location_repository_t &store, std::stop_token cancellation)
{
    std::vector<std::string> owner_ids;
    location_page_request_t page;
    for (;;) {
        if (cancellation.stop_requested ())
            throw framework_exception_t (framework_error_kind_t::shutting_down,
                                         "MeshNode list stopped");
        auto listed = co_await store.list_all_mesh_nodes_core (page);
        for (auto &node : listed.items)
            if (node.object_role == object_role_t::server)
                owner_ids.push_back (std::move (node.owner_id));
        if (!listed.continuation_token)
            co_return owner_ids;
        page.continuation_token = std::move (listed.continuation_token);
    }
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
        _publishes_descriptors = true;
    });
}

task_t<std::optional<location_owner_token_t>>
location_runtime_t::republish_descriptors (location_write_intent_t intent,
                                           std::stop_token cancellation,
                                           std::chrono::steady_clock::time_point deadline)
{
    const auto heartbeat = std::atomic_load (&_heartbeat_state);
    if (heartbeat && heartbeat->stop.load (std::memory_order_acquire))
        co_return std::optional<location_owner_token_t>{};
    // The lane owns registration; this copy retains only the current invocation. A publisher that
    // reads a newer token leaves that one to the next publication.
    const auto [publish, activate, owner] = co_await _lane->run_task ([this] {
        return std::tuple{_descriptor_publisher, _activate_descriptors,
                          current_owner_token_unchecked ()};
    });
    if (publish) {
        const bool published = co_await publish (intent, cancellation, deadline);
        if (!published)
            co_return std::optional<location_owner_token_t>{};
    }
    if (owner) {
        co_await _lane->run_task ([this, owner] { descriptors_published_on_lane (*owner); });
        if (activate && !draining ()) {
            const auto current = current_owner_token ();
            if (!current || current->owner_id != owner->owner_id
                || current->lease_generation != owner->lease_generation)
                co_return std::optional<location_owner_token_t>{};
            if (!co_await activate (intent, cancellation, deadline))
                co_return draining () ? owner : std::optional<location_owner_token_t>{};
            const bool activated = co_await _lane->run_task ([this, owner] {
                const auto lease = owner_lease ();
                if (!lease->token || lease->token->owner_id != owner->owner_id
                    || lease->token->lease_generation != owner->lease_generation)
                    return false;
                if (lease->activation_pending)
                    update_owner_lease_on_lane (
                      [] (auto &next) { next.activation_pending = false; });
                return true;
            });
            if (!activated)
                co_return std::optional<location_owner_token_t>{};
        }
    }
    co_return owner;
}

std::shared_ptr<const location_owner_token_t> location_runtime_t::current_owner_observation () const
{
    const auto lease = owner_lease ();
    if (!lease->token || !_execution->open ())
        return {};
    return {lease, &*lease->token};
}

// The host opens only after the publication, so this does not ask whether it is open.
std::optional<location_owner_token_t> location_runtime_t::descriptor_publication_owner () const
{
    return current_owner_token_unchecked ();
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
    _execution->governed.store (true, std::memory_order_release);
    std::chrono::steady_clock::time_point operation_started_at;
    try {
        if (cancellation.stop_requested ())
            std::rethrow_exception (
              detail::make_cancellation_exception ("location runtime startup was cancelled"));
        const auto format =
          infrastructure_result ([&] { return _store->ensure_store_format (cancellation); });
        operation_started_at = std::chrono::steady_clock::now ();
        const auto deadline_at = operation_started_at + _options.owner_lease_renew_timeout;
        if (format && format.value () == store_format_result_t::store_changed)
            throw owner_lease_claim_rejected_error_t (owner_lease_claim_rejection_t::store_changed,
                                                      deadline_at, store_changed_message);
        if (format) {
            renew_owner_lease_once_at (operation_started_at, deadline_at, cancellation);
        } else {
            if (detail::failure_kind (format) != framework_error_kind_t::unavailable)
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

    _execution_open_waiters->stop ();
    notify_owner_lease_ended ();
    stop_heartbeat ();
    infrastructure_result ([this] { return drain_repository_operations (); }).value ();
    if (previous == lifecycle_t::started)
        static_cast<void> (cleanup_owner_records (std::chrono::steady_clock::now ()
                                                  + _options.owner_lease_renew_timeout));
}

bool location_runtime_t::cleanup_owner (
  std::optional<std::chrono::steady_clock::time_point> requested_deadline_at,
  renewal_gate_t *renewals,
  std::stop_token cleanup_deadline) noexcept
{
    const auto deadline_at = requested_deadline_at.value_or (std::chrono::steady_clock::now ()
                                                             + _options.owner_lease_renew_timeout);
    auto started = lifecycle_t::started;
    _lifecycle.compare_exchange_strong (started, lifecycle_t::needs_drain);
    stop_heartbeat ();
    if (renewals)
        renewals->close (cleanup_deadline);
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

task_t<void> location_runtime_t::wait_for_owner_lease_change (std::uint64_t observed) const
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
            expire = std::exchange (attempt->expire, {});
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
                auto read_task = _store->read_owner_lease (owner_id ());
                const auto read_response = read_task.result_for (remaining);
                if (!read_response) {
                    record_failure ("owner lease cancellation read timed out");
                } else if (!read_response->has_value ()) {
                    record_failure (read_response->error ()
                                      ? read_response->error ()->what ()
                                      : "owner lease cancellation read failed");
                } else if (const auto *found =
                             std::get_if<owner_lease_found_t> (&read_response->value ());
                           found != nullptr) {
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
        return _lane->run_task ([this] { cancel_execution_deadline_on_lane (); });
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
            expire = std::exchange (attempt->expire, {});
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

location_runtime_t::discarded_authority_t::discarded_authority_t (discarded_cleanup_t cleanup,
                                                                  task_t<void> settled) :
    cleanup (std::move (cleanup)), settled (std::move (settled))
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
  std::function<void (authority_key_t, std::optional<std::string>, std::optional<std::uint64_t>)>
    observe_route) :
    _store (&store),
    _options (options),
    _execution (std::make_shared<execution_state_t> (
      execution_right_t::options_t{_options.owner_lease_renew_interval,
                                   _options.owner_lease_renew_timeout,
                                   detail::effective_owner_isolation_timeout (_options), false},
      [this, lane = _lane, requested = _execution_update_requested] {
          request_execution_update (this, lane, requested);
      })),
    _discarded_before (_execution->right.decision ().term),
    _creations (std::make_shared<creations_t> (creations_t{_discarded_before, {}})),
    _own_owner_ids{owner_id}
{
    update_owner_lease_on_lane (
      [&owner_id] (auto &lease) { lease.owner_id = std::move (owner_id); });
    _store->configure_release_wait (
      owner_release_wait (detail::effective_owner_isolation_timeout (_options),
                          _options.owner_lease_fencing_margin, _options.owner_lease_ttl));
    _store->configure_isolation_age (_options.owner_lease_renew_interval
                                     + _options.owner_lease_ttl);
    auto access = std::make_shared<location_repository_t::access_t> ();
    access->owner = [lease = _owner_lease] {
        return std::atomic_load_explicit (lease.get (), std::memory_order_acquire)->token;
    };
    access->isolate = [lane = _lane, observers = _execution_discard_requests] (
                        isolated_authorities_t ids,
                        isolation_attempt_t attempt) -> task_t<std::set<std::string>> {
        if (!attempt.active ())
            co_return *ids;
        const auto registered = co_await lane->run_task ([observers] { return *observers; });
        if (!attempt.active ())
            co_return *ids;
        std::set<std::string> unfinished;
        for (const auto &observer : registered) {
            if (!attempt.active ())
                co_return *ids;
            if (observer.isolate)
                unfinished.merge (co_await observer.isolate (ids, attempt));
        }
        co_return unfinished;
    };
    access->observe_route = std::move (observe_route);
    access->admit = [execution = _execution] { return execution->open (); };
    access->store_answered = [execution = _execution] (const store_time_t &answer) {
        execution->right.store_answered (answer);
    };
    access->store_went_back = [this, lane = _lane, lease = _owner_lease, execution = _execution] {
        execution->right.store_replaced ();
        const auto current = std::atomic_load_explicit (lease.get (), std::memory_order_acquire);
        lane->try_post ([this, owner_id = current->owner_id] { replace_store_on_lane (owner_id); });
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
    // The Store may have been joined before this runtime existed.
    identify_store ();
}

void location_runtime_t::identify_store ()
{
    if (const auto joined = _store->remembered_store_id ())
        _execution->right.store_identified (*joined);
}

std::function<void ()>
location_runtime_t::on_owner_lease_ended (owner_lease_ended_listener_t listener) const
{
    if (!listener)
        return [] {};
    const auto registry = _owner_lease_ended;
    std::uint64_t token = 0;
    {
        std::lock_guard lock (registry->mutex);
        token = registry->next_id++;
        registry->listeners.emplace_back (token, std::move (listener));
    }
    return [weak = std::weak_ptr<owner_lease_ended_registry_t> (registry), token] {
        const auto active = weak.lock ();
        if (!active)
            return;
        std::lock_guard lock (active->mutex);
        std::erase_if (active->listeners,
                       [token] (const auto &entry) { return entry.first == token; });
    };
}

void location_runtime_t::notify_owner_lease_ended () const noexcept
{
    const auto registry = _owner_lease_ended;
    if (!registry)
        return;
    std::vector<owner_lease_ended_listener_t> snapshot;
    try {
        {
            std::lock_guard lock (registry->mutex);
            snapshot.reserve (registry->listeners.size ());
            for (const auto &[id, fn] : registry->listeners)
                snapshot.push_back (fn);
        }
        for (const auto &fn : snapshot) {
            try {
                if (fn)
                    fn ();
            }
            catch (...) {
            }
        }
    }
    catch (...) {
    }
}

location_runtime_t::~location_runtime_t ()
{
    notify_owner_lease_ended ();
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
        cancel_execution_deadline_on_lane ();
        _repository_operations->clear ();
    }
    // Join the dedicated lease worker on the destructor thread so a later external lane
    // release can never self-join zlink-loc-lease.
    _lease_executor->drain ();
}


} // namespace zlink::framework::runtime
