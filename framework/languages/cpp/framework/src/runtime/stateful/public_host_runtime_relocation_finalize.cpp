/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/actor_join_recovery_codec.hpp"
#include "runtime/stateful/public_host_runtime_internal.hpp"

#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/dispatch/blocking_task.hpp"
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
    if (attempt.phase == relocation_target_phase_t::dispatch_open)
        co_return co_await finish_relocation_target (key, attempt, true);

    const auto discard_attempt = [&] () -> task_t<void> {
        std::vector<relocation_target_attempt_t> discarded;
        co_await _relocation_session_terminal_lane.run_task ([&] {
            const auto found = _relocation_target_attempts.find (key);
            if (found == _relocation_target_attempts.end ()
                || relocation_target_terminal (found->second))
                return;
            if (auto staging = take_relocation_target_discard (found->second))
                discarded.push_back (std::move (*staging));
        });
        co_await discard_relocation_target_attempts (std::move (discarded));
    };
    // The infrastructure mailbox must keep admitting to the temporary queue
    // while the Location Store resolves the owner CAS.
    const auto settlement =
      co_await run_blocking_step<relocation_target_settlement_t> ([this, &attempt] {
          return task_t<relocation_target_settlement_t> (
            result_t<relocation_target_settlement_t>::success (
              commit_relocation_target_authority (attempt)));
      });
    if (settlement == relocation_target_settlement_t::reply_batch_rejected) {
        trace_mesh_host ("relocation-completion-rejected",
                         "Accepted relocation replies exceed the Location Store commit batch");
        if (attempt.authority_fence)
            _aggregate_relocation_authority->abort (*attempt.authority_fence);
        if (co_await _relocation_authority->cancel_source_capture (
              relocation_target_fence (attempt)))
            co_await discard_attempt ();
        co_return false;
    }
    if (settlement == relocation_target_settlement_t::discard) {
        co_await discard_attempt ();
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
            if (found->second.session_routes[index].send_attempted)
                return false;
            found->second.session_routes[index].route = attempt.session_routes[index].route;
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
    for (const auto &route_state : attempt.session_routes) {
        const auto &route = route_state.route;
        if (!_bound_session_operations
            || !_bound_session_operations->prepare_relocation_target_route (
              route, attempt.prepare.target.target_owner_lease_generation))
            co_return false;
    }

    stateful::stateful_error_t committed = stateful::stateful_error_t::none;
    bool local_restore_completed = false;
    bool normalize_fence_lost = false;
    std::exception_ptr commit_failure;
    // Membership §4.2 step 7: normalize a request-free Join before its callback.
    // Location §9.3: accepted replies retain their own rows after dispatch opens.
    const bool normalize_before_join = canonical_application_join && attempt.replies->empty ();
    std::function<void ()> before_actor_join_completion;
    std::function<void ()> actor_join_dispatch_open;
    if (normalize_before_join) {
        before_actor_join_completion = [&] {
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
                throw framework_exception_t (
                  framework_error_kind_t::invalid_operation,
                  "Relocation target lost its authority publication fence");
            }
        };
    } else if (canonical_application_join) {
        // The Actor lifecycle opens dispatch asynchronously. Resume publication from that boundary.
        co_await _relocation_session_terminal_lane.run_task ([&] {
            const auto found = _relocation_target_attempts.find (key);
            if (found != _relocation_target_attempts.end ())
                set_relocation_finalize_at_on_lane (found->second,
                                                    std::chrono::steady_clock::time_point::max ());
        });
        actor_join_dispatch_open = [weak = weak_from_this (), key,
                                    committed_at = attempt.authority_committed_at,
                                    kind = attempt.sources.front ().kind] {
            if (const auto host = weak.lock ()) {
                try {
                    const auto opened = host->_relocation_session_terminal_lane.run_sync ([&] {
                        const auto found = host->_relocation_target_attempts.find (key);
                        if (found == host->_relocation_target_attempts.end ()
                            || relocation_target_terminal (found->second)
                            || found->second.phase != relocation_target_phase_t::cutover_received)
                            return false;
                        found->second.phase = relocation_target_phase_t::dispatch_open;
                        host->set_relocation_finalize_at_on_lane (
                          found->second, std::chrono::steady_clock::now ());
                        return true;
                    });
                    if (opened) {
                        host->record_relocation_target_resume (kind, committed_at);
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
        // Membership §4.2 steps 7-8: lifecycle and queue opening precede command 44.
        committed = attempt.targets.size () == 1
                      ? _objects.commit_relocation_restore (
                          attempt.targets.front (), attempt.restore_identity,
                          before_actor_join_completion, actor_join_dispatch_open)
                      : _objects.commit_relocation_restore_aggregate (attempt.targets,
                                                                      attempt.restore_identity);
        local_restore_completed = committed == stateful::stateful_error_t::none
                                  || committed == stateful::stateful_error_t::already_exists;
    }
    catch (...) {
        commit_failure = std::current_exception ();
    }
    if (!commit_failure && !local_restore_completed) {
        co_await discard_attempt ();
        co_return false;
    }
    if (local_restore_completed) {
        if (attempt.spot_restore) {
            // The committed raw owner supplies the saved and relayed prefix to the
            // same execution gate that admits new native Spot messages.
            const auto &spot = stateful::relocation_primary (attempt.targets);
            if (auto gate = co_await _relocation_gate (spot)) {
                attempt.spot_restore->bound.store (false, std::memory_order_release);
                (void) co_await dispatch_stateful_owner (spot, _relocation_resume, std::move (gate),
                                                         attempt.spot_restore);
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
        if (committed == stateful::stateful_error_t::none && !actor_join_dispatch_open)
            record_relocation_target_resume (attempt.sources.front ().kind,
                                             attempt.authority_committed_at);
    }
    if (commit_failure) {
        bool retryable = false;
        try {
            std::rethrow_exception (commit_failure);
        }
        catch (const framework_exception_t &error) {
            retryable = detail::is_transient_error (error.kind ());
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
                        && !relocation_target_terminal (found->second))
                        found->second.phase = relocation_target_phase_t::dispatch_open;
                });
            }
            _options.mesh.runtime_failures->report_diagnostic (commit_failure);
            co_return false;
        }
        if (normalize_fence_lost) {
            // Authority was replaced before local activation; discard staged
            // state so _objects does not remain stuck in recovering.
            co_await discard_attempt ();
            std::rethrow_exception (commit_failure);
        }
        // Location Store already committed this target; stop retries without
        // discarding local actor materialization (membership §4.2). When local
        // restore already ran, its completion path owns recovery cleanup.
        (void) co_await retire_committed_relocation_target (key, attempt, !local_restore_completed);
        std::rethrow_exception (commit_failure);
    }

    if (actor_join_dispatch_open)
        co_return true;
    co_return co_await finish_relocation_target (key, attempt, !normalize_before_join);
}


} // namespace zlink::framework::runtime::host
