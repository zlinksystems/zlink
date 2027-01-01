/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/actor_join_recovery_codec.hpp"
#include "runtime/stateful/public_host_runtime_internal.hpp"

#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/dispatch/blocking_task.hpp"
#include "runtime/host/host_relocation_test_probe.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/protocol/actor_join_recovery_codec.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"

#include <algorithm>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <runtime/locations/location_repository.hpp>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <zlink/framework/detail/deadline_scheduler.hpp>

namespace zlink::framework::runtime::host
{

using public_host_runtime_detail::is_stateful_application;
using public_host_runtime_detail::local_application_query;
using public_host_runtime_detail::stateful_failure_pair;
using public_host_runtime_detail::trace_mesh_host_enabled;
using ::zlink::framework::detail::mesh_trace_enabled;

task_t<bool> public_host_runtime_t::try_finalize_relocation_target (relocation_attempt_key_t key)
{
    relocation_target_attempt_t attempt;
    const auto attempt_current = co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto found = _relocation_target_attempts.find (key);
        if (found == _relocation_target_attempts.end ())
            return false;
        if (relocation_target_terminal (found->second)) {
            attempt = found->second;
        } else {
            const auto now = std::chrono::steady_clock::now ();
            if (found->second.phase == relocation_target_phase_t::waiting_cutover
                || !relocation_target_wire_ready (found->second)
                || now < found->second.next_finalize_at)
                return false;
            attempt = found->second;
            set_relocation_finalize_at_on_lane (found->second,
                                                std::chrono::steady_clock::time_point::max ());
        }
        return true;
    });
    if (!attempt_current)
        co_return true;
    if (relocation_target_terminal (attempt))
        co_return true;
    struct relocation_finalize_steps_t
    {
        static task_t<bool> confirm_fences (public_host_runtime_t *self,
                                            relocation_attempt_key_t key,
                                            relocation_target_attempt_t *current)
        {
            const bool has_observer = co_await self->_lifecycle_configuration_lane.run_task (
              [self] { return static_cast<bool> (self->_store_ready_observer); });
            if (has_observer) {
                for (std::size_t index = 0; index != current->targets.size (); ++index) {
                    if (index >= current->ready.size () || !current->ready[index])
                        continue;
                    auto confirm = co_await self->prepare_store_ready (current->targets[index]);
                    if (!confirm)
                        co_return false;
                    co_await confirm (current->ready[index]);
                }
            }
            const auto resume_kind = co_await self->_relocation_session_terminal_lane.run_task (
              [self, &key] () -> std::optional<stateful::object_kind_t> {
                  const auto found = self->_relocation_target_attempts.find (key);
                  if (found == self->_relocation_target_attempts.end ()
                      || relocation_target_terminal (found->second))
                      return std::nullopt;
                  found->second.ready_fences_confirmed = true;
                  if (found->second.requires_join_dispatch_open
                      && found->second.join_dispatch_opened)
                      return found->second.sources.front ().kind;
                  return std::nullopt;
              });
            current->ready_fences_confirmed = true;
            if (resume_kind)
                self->record_relocation_target_resume (*resume_kind,
                                                       current->authority_committed_at);
            co_return true;
        }

        static task_t<void> dispatch_spot_restore (public_host_runtime_t *self,
                                                   relocation_attempt_key_t key,
                                                   relocation_target_attempt_t *current)
        {
            if (!current->spot_restore || current->spot_restore_dispatched)
                co_return;
            // The committed raw owner supplies the saved and relayed prefix to the
            // same execution gate that admits new native Spot messages.
            const auto &spot = stateful::relocation_primary (current->targets);
            if (auto gate = co_await self->_relocation_gate (spot)) {
                current->spot_restore->bound.store (false, std::memory_order_release);
                (void) co_await self->dispatch_stateful_owner (
                  spot, self->_relocation_resume, std::move (gate), current->spot_restore);
            }
            current->spot_restore_dispatched = true;
            co_await self->_relocation_session_terminal_lane.run_task ([self, &key] {
                const auto found = self->_relocation_target_attempts.find (key);
                if (found != self->_relocation_target_attempts.end ()
                    && !relocation_target_terminal (found->second))
                    found->second.spot_restore_dispatched = true;
            });
        }
    };
    if (attempt.phase == relocation_target_phase_t::dispatch_open) {
        if (!attempt.ready_fences_confirmed) {
            const bool confirmed =
              co_await relocation_finalize_steps_t::confirm_fences (this, key, &attempt);
            if (!confirmed)
                co_return false;
            for (const auto &target : attempt.targets) {
                auto notified = std::make_shared<task_t<bool>> (notify_stateful_owner (target));
                detail::observe_task_completion (*notified, [self = shared_from_this (), notified] (
                                                              const result_t<bool> &result) {
                    self->_options.mesh.runtime_failures->capture ([&] { (void) result.value (); });
                });
            }
        }
        if (attempt.requires_join_dispatch_open && !attempt.join_dispatch_opened)
            co_return true;
        co_await relocation_finalize_steps_t::dispatch_spot_restore (this, key, &attempt);
        co_return co_await finish_relocation_target (key, attempt, true);
    }

    const auto end_failed_attempt =
      [] (public_host_runtime_t *host, relocation_attempt_key_t key,
          const relocation_target_attempt_t &attempt) -> task_t<void> {
        std::vector<relocation_target_attempt_t> discarded;
        const bool published = co_await host->_relocation_session_terminal_lane.run_task ([&] {
            const auto found = host->_relocation_target_attempts.find (key);
            if (found == host->_relocation_target_attempts.end ()
                || relocation_target_terminal (found->second))
                return false;
            const auto &routes = found->second.session_routes;
            if (std::any_of (routes.begin (), routes.end (),
                             [] (const auto &route) { return route.send_attempted; }))
                return true;
            if (auto staging = host->take_relocation_target_discard (found->second))
                discarded.push_back (std::move (*staging));
            return false;
        });
        if (published)
            (void) co_await host->retire_committed_relocation_target (key, attempt, true);
        else
            co_await host->discard_relocation_target_attempts (std::move (discarded));
    };
    // The infrastructure mailbox must keep admitting to the temporary queue
    // while the Location Store resolves the owner CAS.
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (runtime::before_target_authority_commit)
        co_await runtime::before_target_authority_commit ();
#endif
    const auto settlement =
      co_await run_blocking_step<relocation_target_settlement_t> ([this, &attempt] {
          return task_t<relocation_target_settlement_t> (
            result_t<relocation_target_settlement_t>::success (
              commit_relocation_target_authority (attempt)));
      });
    if (settlement == relocation_target_settlement_t::reply_batch_rejected) {
        trace_mesh_host ("relocation-completion-rejected",
                         "Accepted relocation replies exceed the Location Store commit batch");
        if (attempt.sources.size () == 1
            && attempt.sources.front ().kind == stateful::object_kind_t::actor) {
            // The Store refused the batch before NewOwner. The target owns
            // retirement of its prepared record, including any retry.
            co_await end_failed_attempt (this, key, attempt);
            co_return false;
        }
        if (attempt.authority_fence)
            _aggregate_relocation_authority->abort (*attempt.authority_fence);
        if (co_await _relocation_authority->cancel_source_capture (
              relocation_target_fence (attempt)))
            co_await end_failed_attempt (this, key, attempt);
        co_return false;
    }
    if (settlement == relocation_target_settlement_t::discard) {
        co_await end_failed_attempt (this, key, attempt);
        co_return false;
    }
    if (settlement != relocation_target_settlement_t::committed)
        co_return false;
    if (!adopt_committed_session_route_authorities (attempt))
        co_return false;

    /* S2 (owner CAS confirmed): stamp once, on the first tick that
     * observes the authority commit, so a retried finalize does not push
     * the target_resume window forward. */
    const auto stamped = co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto found = _relocation_target_attempts.find (key);
        if (found == _relocation_target_attempts.end ())
            return false;
        if (found->second.prepare != attempt.prepare
            || found->second.session_routes.size () != attempt.session_routes.size ())
            return false;
        found->second.sources = attempt.sources;
        found->second.targets = attempt.targets;
        found->second.authority_fence = attempt.authority_fence;
        found->second.ready = attempt.ready;
        for (std::size_t index = 0; index != attempt.session_routes.size (); ++index) {
            auto &state = found->second.session_routes[index];
            if (state.send_attempted && state.route != attempt.session_routes[index].route)
                return false;
            state.route = attempt.session_routes[index].route;
        }
        if (found->second.authority_committed_at == std::chrono::steady_clock::time_point{})
            found->second.authority_committed_at = std::chrono::steady_clock::now ();
        attempt.authority_committed_at = found->second.authority_committed_at;
        return true;
    });
    if (!stamped)
        co_return false;

    // Raw identities were installed during target preparation. Reflect the
    // Store-assigned authority before lifecycle opens; User-Spot Join also
    // adopts that authority in its prepared application Actor.
    std::optional<result_t<void>> join_prepare;
    if (_actor_join_relocation_prepare_validator)
        join_prepare =
          co_await _actor_join_relocation_prepare_validator (attempt.prepare, {}, {}, {});
    const auto canonical_application_join = join_prepare && static_cast<bool> (*join_prepare);
    for (std::size_t index = 0; index != attempt.targets.size (); ++index) {
        const auto &target = attempt.targets[index];
        if (target.kind != stateful::object_kind_t::actor)
            continue;
        const auto advanced = co_await advance_local_actor_authority (
          target, index < attempt.ready.size () ? attempt.ready[index] : std::nullopt);
        if (advanced != stateful::stateful_error_t::none
            || (canonical_application_join
                && (!_actor_join_committed_authority_adopter
                    || !_actor_join_committed_authority_adopter (
                      target, attempt.prepare.target.target_node_generation,
                      attempt.prepare.target.target_owner_lease_generation))))
            co_return false;
    }


    stateful::stateful_error_t committed = stateful::stateful_error_t::none;
    bool local_restore_completed = false;
    bool normalize_fence_lost = false;
    std::exception_ptr commit_failure;
    // Membership §4.2 step 7: normalize a request-free Join before its callback.
    // Location §9.3: accepted replies retain their own rows after dispatch opens.
    const bool normalize_before_join = canonical_application_join && attempt.replies->empty ();

    std::function<void ()> actor_join_dispatch_open;
    bool fences_not_ready = false;
    const auto before_lifecycle = [&] (bool skip_normalization) {
        if (canonical_application_join) {
            try {
                // Bind the execution gate and record the location fence before
                // commit_relocation_materialization delivers actor_join_accepted_t.
                // Otherwise a lease loss immediately after join completion can run
                // discard_location_execution before confirm_fences below, leaving
                // the discarded Actor's authority row uncleaned in the Store.
                if (!attempt.ready_fences_confirmed) {
                    const bool confirmed =
                      relocation_finalize_steps_t::confirm_fences (this, key, &attempt)
                        .result ()
                        .value ();
                    if (!confirmed) {
                        fences_not_ready = true;
                        throw framework_exception_t (
                          framework_error_kind_t::unavailable,
                          "Relocation target execution queue is not ready for fence confirmation");
                    }
                }
            }
            catch (...) {
                if (!fences_not_ready)
                    commit_failure = std::current_exception ();
                throw;
            }
        }
        for (const auto &state : attempt.session_routes) {
            if (state.send_attempted)
                continue;
            if (!_bound_session_operations
                || !_bound_session_operations->prepare_relocation_target_route (
                  state.route, attempt.prepare.target.target_owner_lease_generation)) {
                fences_not_ready = true;
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "Target Session route is not ready");
            }
        }
        if (!attempt.session_routes.empty ())
            submit_relocation_session_routes (key);
        if (!normalize_before_join || skip_normalization)
            return;
        bool normalized = false;
        try {
            normalized = normalize_relocation_target (attempt);
        }
        catch (...) {
            commit_failure = std::current_exception ();
            // Store already committed this target (membership §4.2). Keep
            // local restore completion running while the owner lease is
            // live; only abort local activation after execution authority
            // is lost.
            if (!target_owner_lease_live (attempt))
                throw;
            return;
        }
        if (!normalized) {
            // Ownership or fence mismatch must never be swallowed even when
            // this node's lease is still live; abort before Join callbacks
            // or local dispatch open.
            normalize_fence_lost = true;
            throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                         "Relocation target lost its authority publication fence");
        }
    };
    if (!normalize_before_join && canonical_application_join) {
        // The Actor lifecycle opens dispatch asynchronously. Resume publication from that boundary.
        co_await _relocation_session_terminal_lane.run_task ([&] {
            const auto found = _relocation_target_attempts.find (key);
            if (found != _relocation_target_attempts.end ())
                set_relocation_finalize_at_on_lane (found->second,
                                                    std::chrono::steady_clock::time_point::max ());
        });
        actor_join_dispatch_open = [weak = weak_from_this (), key] {
            if (const auto host = weak.lock ()) {
                try {
                    std::optional<
                      std::pair<stateful::object_kind_t, std::chrono::steady_clock::time_point>>
                      resumed;
                    const auto ready = host->_relocation_session_terminal_lane.run_sync ([&] {
                        const auto found = host->_relocation_target_attempts.find (key);
                        if (found == host->_relocation_target_attempts.end ()
                            || relocation_target_terminal (found->second)
                            || found->second.phase == relocation_target_phase_t::waiting_cutover
                            || found->second.join_dispatch_opened)
                            return false;
                        found->second.join_dispatch_opened = true;
                        // Only wake a new finalize once the current run has handed off
                        // the attempt in dispatch_open with ready fences confirmed.
                        if (found->second.phase != relocation_target_phase_t::dispatch_open
                            || !found->second.ready_fences_confirmed)
                            return false;
                        resumed.emplace (found->second.sources.front ().kind,
                                         found->second.authority_committed_at);
                        host->set_relocation_finalize_at_on_lane (
                          found->second, std::chrono::steady_clock::now ());
                        return true;
                    });
                    if (ready) {
                        if (resumed)
                            host->record_relocation_target_resume (resumed->first, resumed->second);
                        host->signal_dispatch_activity ();
                    }
                }
                catch (...) {
                    host->_options.mesh.runtime_failures->report (std::current_exception ());
                }
            }
        };
    }
    try {
        // Membership §4.2 steps 7–8. The merged queue accepts Session traffic before lifecycle.
        committed = attempt.targets.size () == 1
                      ? _objects.commit_relocation_restore (
                          attempt.targets.front (), attempt.restore_identity, before_lifecycle,
                          actor_join_dispatch_open)
                      : _objects.commit_relocation_restore_aggregate (
                          attempt.targets, attempt.restore_identity, before_lifecycle);
        local_restore_completed = committed == stateful::stateful_error_t::none
                                  || committed == stateful::stateful_error_t::already_exists;
    }
    catch (...) {
        commit_failure = std::current_exception ();
    }
    if (fences_not_ready)
        co_return false;
    if (!commit_failure && !local_restore_completed) {
        co_await end_failed_attempt (this, key, attempt);
        co_return false;
    }
    const bool wait_for_join_open = static_cast<bool> (actor_join_dispatch_open);
    attempt.requires_join_dispatch_open = wait_for_join_open;
    const auto advance_to_dispatch_open_on_lane = [&] {
        const auto found = _relocation_target_attempts.find (key);
        if (found == _relocation_target_attempts.end ()
            || relocation_target_terminal (found->second))
            return false;
        found->second.requires_join_dispatch_open = wait_for_join_open;
        found->second.phase = relocation_target_phase_t::dispatch_open;
        set_relocation_finalize_at_on_lane (found->second,
                                            std::chrono::steady_clock::time_point::max ());
        return found->second.join_dispatch_opened;
    };
    if (local_restore_completed) {
        if (!wait_for_join_open)
            (void) co_await _relocation_session_terminal_lane.run_task (
              advance_to_dispatch_open_on_lane);
        if (!attempt.ready_fences_confirmed) {
            const bool confirmed =
              co_await relocation_finalize_steps_t::confirm_fences (this, key, &attempt);
            if (!confirmed) {
                if (wait_for_join_open)
                    (void) co_await _relocation_session_terminal_lane.run_task (
                      advance_to_dispatch_open_on_lane);
                co_return false;
            }
        }

        // Relocation flow §4.6: the targets are Ready here, so the host that opened them notifies
        // the queues they restored. The Join still orders its Actor's first handler.
        for (const auto &target : attempt.targets) {
            auto notified = std::make_shared<task_t<bool>> (notify_stateful_owner (target));
            detail::observe_task_completion (
              *notified, [self = shared_from_this (), notified] (const result_t<bool> &result) {
                  self->_options.mesh.runtime_failures->capture ([&] { (void) result.value (); });
              });
        }
        if (!wait_for_join_open) {
            co_await relocation_finalize_steps_t::dispatch_spot_restore (this, key, &attempt);
            if (committed == stateful::stateful_error_t::none)
                record_relocation_target_resume (attempt.sources.front ().kind,
                                                 attempt.authority_committed_at);
        }
    }
    if (commit_failure) {
        bool retryable = false;
        try {
            std::rethrow_exception (commit_failure);
        }
        catch (const framework_exception_t &error) {
            // Closed Location admission is ShuttingDown and may reopen (Location runtime §5), so it
            // leaves normalization to the next poll while the host is not shutting down and the
            // target owner lease remains live.
            retryable = detail::is_transient_error (error.kind ())
                        || error.kind () == framework_error_kind_t::shutting_down;
        }
        catch (...) {
            retryable = false;
        }
        if (!normalize_fence_lost && retryable && can_retry_committed_relocation_target (attempt)) {
            if (local_restore_completed) {
                // Local restore already completed; retry normalization only.
                co_await _relocation_session_terminal_lane.run_task ([&] {
                    const auto found = _relocation_target_attempts.find (key);
                    if (found != _relocation_target_attempts.end ()
                        && !relocation_target_terminal (found->second)) {
                        found->second.requires_join_dispatch_open = wait_for_join_open;
                        found->second.phase = relocation_target_phase_t::dispatch_open;
                    }
                });
            }
            _options.mesh.runtime_failures->report_diagnostic (commit_failure);
            co_return false;
        }
        if (normalize_fence_lost && attempt.session_routes.empty ()) {
            co_await end_failed_attempt (this, key, attempt);
            std::rethrow_exception (commit_failure);
        }
        // Location Store already committed this target; stop retries without
        // discarding local actor materialization (membership §4.2). When local
        // restore already ran, its completion path owns recovery cleanup.
        (void) co_await retire_committed_relocation_target (key, attempt, !local_restore_completed);
        std::rethrow_exception (commit_failure);
    }

    if (wait_for_join_open) {
        const bool join_opened =
          co_await _relocation_session_terminal_lane.run_task (advance_to_dispatch_open_on_lane);
        if (!join_opened)
            co_return true;
        record_relocation_target_resume (attempt.sources.front ().kind,
                                         attempt.authority_committed_at);
        co_return co_await finish_relocation_target (key, attempt, true);
    }
    co_return co_await finish_relocation_target (key, attempt, !normalize_before_join);
}


} // namespace zlink::framework::runtime::host
