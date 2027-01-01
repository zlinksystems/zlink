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
std::optional<stateful::actor_relocation_spot_t>
public_host_runtime_t::actor_relocation_target_spot (
  const stateful::object_ref_t &target, const protocol::relocation_prepare_t &prepare) const
{
    if (target.kind != stateful::object_kind_t::actor || !_actor_relocation_authority_resolver)
        return std::nullopt;
    return _actor_relocation_authority_resolver (target, prepare);
}

public_host_runtime_t::relocation_target_settlement_t
public_host_runtime_t::submit_relocation_target_authority (
  relocation_target_attempt_t &attempt) noexcept
{
    if (!_relocation_authority || attempt.sources.empty ()
        || attempt.sources.size () != attempt.targets.size ())
        return relocation_target_settlement_t::retry;

    const location_owner_token_t target_owner{
      attempt.prepare.target.target_owner_id,
      static_cast<std::int64_t> (attempt.prepare.target.target_owner_lease_generation)};
    if (target_owner.owner_id.empty () || target_owner.lease_generation <= 0)
        return relocation_target_settlement_t::retry;

    try {
        const relocation_attempt_key_t attempt_key{attempt.prepare.relocation.high,
                                                   attempt.prepare.relocation.low,
                                                   attempt.prepare.target_attempt_generation};
        const auto adopt_store_fences = [&] () -> std::optional<relocation_target_settlement_t> {
            std::vector<stateful::authority_relocation_reference_t> current;
            current.reserve (attempt.sources.size ());
            bool adopted_normalized = false;
            for (std::size_t index = 0; index != attempt.sources.size (); ++index) {
                const auto read = _relocation_authority->read (attempt.sources[index].kind,
                                                               attempt.sources[index].key);
                if (!read)
                    return std::nullopt;
                const std::optional<std::uint64_t> expected_owner_generation =
                  index < attempt.planned_target_owner_generations.size ()
                      && attempt.planned_target_owner_generations[index] != 0
                    ? std::optional<std::uint64_t>{attempt.planned_target_owner_generations[index]}
                    : std::nullopt;
                if (!stateful::authority_relocation_payload_codec_t::matches_restore_identity (
                      *read, attempt.sources[index], attempt.targets[index],
                      attempt.prepare.target.target_node_generation, target_owner,
                      attempt.restore_identity.reference, attempt.restore_identity.checksum_crc32c,
                      expected_owner_generation))
                    return std::nullopt;
                if (read->committed_relocation_id.empty () && read->relocation_reference.empty ())
                    adopted_normalized = true;
                current.push_back (*read);
            }
            if (adopted_normalized) {
                const bool still_active = _relocation_session_terminal_lane.run_sync ([&] {
                    const auto found = _relocation_target_attempts.find (attempt_key);
                    return found != _relocation_target_attempts.end ()
                           && !relocation_target_terminal (found->second)
                           && found->second.prepare == attempt.prepare;
                });
                if (!still_active)
                    return relocation_target_settlement_t::discard;
            }
            for (std::size_t index = 0; index != current.size (); ++index) {
                const auto &committed = current[index].target;
                if (committed != attempt.targets[index]
                    && _objects.reconcile_relocation_restore_authority (
                         attempt.targets[index], committed, attempt.restore_identity)
                         != stateful::stateful_error_t::none) {
                    return std::nullopt;
                }
            }
            attempt.ready.clear ();
            for (std::size_t index = 0; index != current.size (); ++index) {
                attempt.ready.push_back (current[index].ready);
                attempt.targets[index] = current[index].target;
            }
            return relocation_target_settlement_t::committed;
        };
        if (const auto adopted = adopt_store_fences ())
            return *adopted;

        if (attempt.adoption_only)
            return relocation_target_settlement_t::retry;
        if (attempt.sources.size () == 1) {
            const object_creation_target_t target_placement{
              attempt.targets.front ().mesh_name,
              node_rid_t::from_string (attempt.targets.front ().node_id),
              attempt.prepare.target.target_node_generation, target_owner};
            const auto published = _relocation_authority->publish (
              attempt.sources.front (), attempt.targets.front (), target_owner, target_placement,
              attempt.restore_identity.reference, attempt.restore_identity.checksum_crc32c, {},
              attempt.prepare.coordinator.expected_authority_store_version,
              attempt.prepare.relocation,
              {attempt.prepare.coordinator.owner_id,
               static_cast<std::int64_t> (attempt.prepare.coordinator.lease_generation)},
              &attempt.prepare,
              actor_relocation_target_spot (attempt.targets.front (), attempt.prepare), {},
              *attempt.replies);
            if (published.status == stateful::authority_publish_status_t::reply_batch_rejected)
                return relocation_target_settlement_t::reply_batch_rejected;
            if (published.status != stateful::authority_publish_status_t::published
                || !published.current)
                return adopt_store_fences ().value_or (relocation_target_settlement_t::retry);
            const auto &committed = published.current->target;
            const auto &staged = attempt.targets.front ();
            if (!stateful::authority_relocation_payload_codec_t::matches_restore_identity (
                  *published.current, attempt.sources.front (), staged,
                  attempt.prepare.target.target_node_generation, target_owner,
                  attempt.restore_identity.reference, attempt.restore_identity.checksum_crc32c))
                return relocation_target_settlement_t::retry;
            if (committed != staged
                && _objects.reconcile_relocation_restore_authority (staged, committed,
                                                                    attempt.restore_identity)
                     != stateful::stateful_error_t::none)
                return relocation_target_settlement_t::retry;
            attempt.ready = {published.current->ready};
            attempt.targets.front () = committed;
            return relocation_target_settlement_t::committed;
        }

        if (!_aggregate_relocation_authority)
            return relocation_target_settlement_t::retry;
        if (!attempt.authority_fence) {
            const auto prepared = _aggregate_relocation_authority->prepare (
              attempt.sources, attempt.targets.front ().node_id, target_owner,
              attempt.restore_identity.reference, attempt.restore_identity.checksum_crc32c, {},
              relocation_target_fence (attempt), *attempt.replies);
            if (prepared.status != stateful::aggregate_publish_status_t::prepared)
                return adopt_store_fences ().value_or (relocation_target_settlement_t::retry);
            attempt.authority_fence = prepared.fence;
            attempt.planned_target_owner_generations = prepared.target_authority_owner_generations;
            _relocation_session_terminal_lane.run_sync ([&] {
                const auto found = _relocation_target_attempts.find (attempt_key);
                if (found != _relocation_target_attempts.end ()
                    && found->second.prepare == attempt.prepare) {
                    found->second.authority_fence = attempt.authority_fence;
                    found->second.planned_target_owner_generations =
                      attempt.planned_target_owner_generations;
                }
            });
        }
        /* The committed aggregate record identifies this move; adopt the
         * Store-assigned owner generation of every staged participant. */
        const auto committed = _aggregate_relocation_authority->commit (*attempt.authority_fence);
        if (committed.status == stateful::aggregate_publish_status_t::reply_batch_rejected)
            return relocation_target_settlement_t::reply_batch_rejected;
        if (committed.status != stateful::aggregate_publish_status_t::committed)
            return adopt_store_fences ().value_or (relocation_target_settlement_t::retry);
        attempt.ready.clear ();
        std::vector<stateful::object_ref_t> adopted;
        adopted.reserve (attempt.targets.size ());
        for (std::size_t index = 0; index != attempt.targets.size (); ++index) {
            const auto &staged = attempt.targets[index];
            const auto placement = std::find_if (
              committed.current.begin (), committed.current.end (), [&] (const auto &candidate) {
                  return candidate.target.kind == staged.kind && candidate.target.key == staged.key;
              });
            if (placement == committed.current.end ()
                || placement->target.object_generation != staged.object_generation
                || placement->target.mesh_name != staged.mesh_name
                || placement->target.node_id != staged.node_id
                || placement->target.authority_owner_generation
                     <= attempt.sources[index].authority_owner_generation
                || placement->target_owner.owner_id != target_owner.owner_id
                || placement->target_owner.lease_generation != target_owner.lease_generation)
                return relocation_target_settlement_t::retry;
            if (placement->target != staged
                && _objects.reconcile_relocation_restore_authority (staged, placement->target,
                                                                    attempt.restore_identity)
                     != stateful::stateful_error_t::none)
                return relocation_target_settlement_t::retry;
            adopted.push_back (placement->target);
            attempt.ready.push_back (placement->ready);
        }
        attempt.targets = std::move (adopted);
        return relocation_target_settlement_t::committed;
    }
    catch (...) {
        _options.mesh.runtime_failures->report (std::current_exception ());
        return relocation_target_settlement_t::retry;
    }
}

public_host_runtime_t::relocation_target_settlement_t
public_host_runtime_t::commit_relocation_target_authority (
  relocation_target_attempt_t &attempt) noexcept
{
    /* The original NewOwner CAS (the SpotWide whole-unit batch) with the same
     * RelocationId and expected StoreVersion. A failed submission is settled
     * by reading authority, except a batch rejected before its commit. */
    if (attempt.authority_committed_at != std::chrono::steady_clock::time_point{})
        return relocation_target_settlement_t::committed;
    const auto submitted = submit_relocation_target_authority (attempt);
    if (submitted != relocation_target_settlement_t::retry)
        return submitted;
    // Location runtime §10. A verified target needs the committed identity
    // from submit before dispatch. A missing row excludes this CAS.
    const auto observed = observe_relocation_target (relocation_target_fence (attempt));
    return observed == relocation_target_settlement_t::discard
               || observed == relocation_target_settlement_t::authority_missing
             ? relocation_target_settlement_t::discard
             : relocation_target_settlement_t::retry;
}

bool public_host_runtime_t::adopt_committed_session_route_authorities (
  relocation_target_attempt_t &attempt) const noexcept
{
    for (auto &state : attempt.session_routes) {
        auto &route = state.route;
        if (route.route.action != protocol::session_relocation_route_action_t::commit
            || route.route.target_node_routing_id != attempt.prepare.target.target_node_routing_id
            || route.route.target_node_generation != attempt.prepare.target.target_node_generation)
            return false;

        const auto source =
          std::find_if (attempt.sources.begin (), attempt.sources.end (),
                        [&route] (const stateful::object_ref_t &candidate) {
                            return candidate.kind == stateful::object_kind_t::actor
                                   && candidate.key == route.actor.actor_id
                                   && candidate.object_generation == route.actor.object_generation;
                        });
        if (source == attempt.sources.end ())
            return false;
        const auto index =
          static_cast<std::size_t> (std::distance (attempt.sources.begin (), source));
        const auto &target = attempt.targets[index];
        if (target.kind != stateful::object_kind_t::actor || target.key != source->key
            || target.object_generation != source->object_generation
            || target.authority_owner_generation <= source->authority_owner_generation)
            return false;

        /* Command 44 is post-CAS. Its two authority fences come from the
         * exact Store relocation row adopted above; the pre-commit route
         * envelope is only transport staging and must never predict the
         * owner generation that the Session owner commits. */
        route.route.previous_authority_owner_generation = source->authority_owner_generation;
        route.route.target_authority_owner_generation = target.authority_owner_generation;
    }
    return true;
}

void public_host_runtime_t::record_relocation_target_resume (
  stateful::object_kind_t kind, std::chrono::steady_clock::time_point committed_at)
{
    if (committed_at == std::chrono::steady_clock::time_point{})
        return;
    const auto elapsed =
      std::chrono::duration<double> (std::chrono::steady_clock::now () - committed_at).count ();
    if (_relocation_metrics)
        _relocation_metrics->resume (kind, elapsed);
    if (_relocation_target_metrics.target_resume_seconds)
        _relocation_target_metrics.target_resume_seconds (elapsed);
}

bool public_host_runtime_t::normalize_relocation_target (const relocation_target_attempt_t &attempt)
{
    if (attempt.targets.empty ())
        return true;
    const auto &representative = stateful::relocation_primary (attempt.targets);
    const auto finish = [&] (const auto &target) {
        return _relocation_authority->finish_relocation (target, attempt.prepare);
    };
    return std::ranges::all_of (
             attempt.targets,
             [&] (const auto &target) { return &target == &representative || finish (target); })
           && finish (representative);
}

bool public_host_runtime_t::target_owner_lease_live (
  const relocation_target_attempt_t &attempt) const noexcept
{
    if (!_relocation_authority || attempt.sources.empty ())
        return false;
    try {
        const auto live =
          _relocation_authority->owner_lease_live (relocation_target_fence (attempt).target_owner);
        return live.value_or (true);
    }
    catch (...) {
        // A failed read leaves the lease unknown, just like an empty observation.
        return true;
    }
}

bool public_host_runtime_t::can_retry_committed_relocation_target (
  const relocation_target_attempt_t &attempt) const noexcept
{
    if (_options.mesh.shutdown_admission_seal
        && _options.mesh.shutdown_admission_seal->load (std::memory_order_acquire))
        return false;
    return target_owner_lease_live (attempt);
}

task_t<bool> public_host_runtime_t::retire_committed_relocation_target (
  relocation_attempt_key_t key,
  const relocation_target_attempt_t &attempt,
  bool release_join_recovery)
{
    for (const auto &object : attempt.wire_objects)
        (void) _relocation_wire->unregister_target (
          attempt.prepare.relocation, attempt.prepare.target_attempt_generation, object);

    if (release_join_recovery && _actor_join_recovery_rollback) {
        std::vector<std::pair<std::string, stateful::object_ref_t>> consumed;
        co_await _spot_actor_index_lane.run_task ([&] {
            for (const auto &target : attempt.targets) {
                if (target.kind != stateful::object_kind_t::actor)
                    continue;
                const auto found = _actors.find (target.key);
                if (found != _actors.end ())
                    consumed.emplace_back (found->second.first, target);
            }
        });
        if (!consumed.empty ())
            co_await rollback_actor_join_recoveries (consumed, attempt.prepare);
    }

    const auto finalized = co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto found = _relocation_target_attempts.find (key);
        if (found == _relocation_target_attempts.end ())
            return std::shared_ptr<task_completion_source_t<void>>{};
        release_participants_on_lane (key, found->second);
        return found->second.terminal;
    });
    if (!finalized)
        co_return false;
    finalized->complete (result_t<void>::success ());
    co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto found = _relocation_target_attempts.find (key);
        if (found != _relocation_target_attempts.end () && found->second.terminal == finalized) {
            found->second.replies.reset ();
            found->second.authority_fence.reset ();
        }
    });
    co_return true;
}

task_t<bool> public_host_runtime_t::finish_relocation_target (
  relocation_attempt_key_t key, const relocation_target_attempt_t &attempt, bool normalize)
{
    std::exception_ptr normalize_failure;
    if (normalize) {
        try {
            if (!normalize_relocation_target (attempt))
                throw framework_exception_t (
                  framework_error_kind_t::invalid_operation,
                  "Relocation target lost its authority publication fence");
        }
        catch (const framework_exception_t &error) {
            // Closed Location admission is ShuttingDown and may reopen (Location runtime §5), so it
            // leaves this step to the next poll like an unavailable Store while the host is not
            // shutting down and the target owner lease remains live.
            if ((detail::is_transient_error (error.kind ())
                 || error.kind () == framework_error_kind_t::shutting_down)
                && can_retry_committed_relocation_target (attempt))
                co_return false;
            normalize_failure = std::current_exception ();
        }
        catch (...) {
            normalize_failure = std::current_exception ();
        }
    }

    if (normalize_failure) {
        (void) co_await retire_committed_relocation_target (key, attempt, false);
        std::rethrow_exception (normalize_failure);
    }

    for (const auto &object : attempt.wire_objects)
        (void) _relocation_wire->unregister_target (
          attempt.prepare.relocation, attempt.prepare.target_attempt_generation, object);

    const auto finalized = co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto found = _relocation_target_attempts.find (key);
        if (found == _relocation_target_attempts.end ())
            return std::shared_ptr<task_completion_source_t<void>>{};
        release_participants_on_lane (key, found->second);
        return found->second.terminal;
    });
    if (!finalized)
        co_return false;
    finalized->complete (result_t<void>::success ());
    co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto found = _relocation_target_attempts.find (key);
        if (found != _relocation_target_attempts.end () && found->second.terminal == finalized) {
            found->second.replies.reset ();
            found->second.authority_fence.reset ();
        }
    });
    co_return true;
}

void public_host_runtime_t::reply_relocation_assembly_failure (
  const pending_relocation_assembly_t &pending, protocol::pb::FrameworkErrorCode code)
{
    pending.ready->complete (detail::result_access_t::failure<void> (detail::with_failure_code (
      framework_exception_t (
        messaging::request_failure_mapper_t{}.failure_code_kind (static_cast<std::uint32_t> (code)),
        "Relocation target preparation failed"),
      static_cast<std::uint32_t> (code))));
    (void) _transport->reply_relocation_failed (
      pending.request, protocol::relocation_failed_t{
                         pending.prepare.relocation, pending.prepare.target_attempt_generation,
                         pending.prepare.coordinator, pending.prepare.target,
                         pending.prepare.object, protocol::pb::RELOCATION_ROLE_TARGET,
                         messaging::request_failure_mapper_t{}.target_failure_code (
                           messaging::request_failure_mapper_t{}.failure_code_kind (
                             static_cast<std::uint32_t> (code)),
                           static_cast<std::uint32_t> (code))});
}

task_t<void> public_host_runtime_t::rollback_actor_join_recoveries (
  const std::vector<std::pair<std::string, stateful::object_ref_t>> &consumed,
  const protocol::relocation_prepare_t &prepare)
{
    if (!_actor_join_recovery_rollback)
        co_return;
    const auto handoff_id = protocol::actor_join_handoff_id (prepare.relocation);
    for (const auto &[stable_type, target] : consumed) {
        try {
            co_await _actor_join_recovery_rollback (stable_type, target, handoff_id);
        }
        catch (...) {
            _options.mesh.runtime_failures->report (std::current_exception ());
        }
    }
}

void public_host_runtime_t::discard_relocation_assembly_staging (
  const pending_relocation_assembly_t &pending,
  const relocation_assembly_staging_t &staging) noexcept
{
    unregister_relocation_wire_targets (
      pending.prepare.relocation, pending.prepare.target_attempt_generation, staging.wire_objects);
}

void public_host_runtime_t::unregister_relocation_wire_targets (
  const protocol::relocation_id_t &relocation,
  std::uint64_t target_attempt_generation,
  const std::vector<protocol::relocation_object_t> &wire_objects) noexcept
{
    for (const auto &wire_object : wire_objects) {
        try {
            (void) _relocation_wire->unregister_target (relocation, target_attempt_generation,
                                                        wire_object);
        }
        catch (...) {
            _options.mesh.runtime_failures->report (std::current_exception ());
        }
    }
}


task_t<bool>
public_host_runtime_t::submit_relocation_ready_reply (protocol::relocation_prepare_t prepare,
                                                      const mesh::service_mailbox_record_t &request)
{
    auto submit = co_await _transport->prepare_relocation_ready_reply (
      request, protocol::relocation_ready_t{prepare.relocation, prepare.target_attempt_generation,
                                            prepare.coordinator, prepare.target, prepare.object,
                                            protocol::pb::RELOCATION_ROLE_TARGET});
    const relocation_attempt_key_t key{prepare.relocation.high, prepare.relocation.low,
                                       prepare.target_attempt_generation};
    const auto current_attempt = [&] () -> relocation_target_attempt_t & {
        const auto found = _relocation_target_attempts.find (key);
        if (_options.mesh.shutdown_admission_seal->load (std::memory_order_acquire)
            || found == _relocation_target_attempts.end () || found->second.prepare != prepare
            || !found->second.pending || found->second.targets.empty ())
            throw framework_exception_t (framework_error_kind_t::shutting_down,
                                         "Relocation target stopped before readiness reply");
        return found->second;
    };
    const auto source = co_await _relocation_session_terminal_lane.run_task (
      [&] () -> std::optional<stateful::object_ref_t> {
          const auto &attempt = current_attempt ();
          if (relocation_target_wire_ready (attempt))
              return std::nullopt;
          if (attempt.sources.empty () || !_relocation_authority)
              throw framework_exception_t (framework_error_kind_t::unavailable,
                                           "Relocation target preparation has no source authority");
          return stateful::relocation_primary (attempt.sources);
      });
    std::string version;
    if (source) {
        const auto prepared =
          co_await _relocation_authority->record_target_prepared (*source, prepare, &version);
        if (!prepared)
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "Relocation target preparation lost its authority fence");
    }
    co_return co_await _relocation_session_terminal_lane.run_task ([&] {
        // Keep the previous fence until the Store confirms its successor.
        if (source && source->kind == stateful::object_kind_t::actor && !version.empty ()) {
            auto &owner = _relocation_target_attempts.at (key);
            owner.prepared_actor = std::make_shared<prepared_actor_t> (prepared_actor_t{
              stateful::relocation_authority_fence_t::from_prepare (*source, prepare),
              std::move (version)});
        }
        auto &attempt = current_attempt ();
        // §4.4: even an undelivered Ready needs the unverified authority watcher.
        if (!relocation_target_wire_ready (attempt)) {
            const auto now = std::chrono::steady_clock::now ();
            attempt.warning_at = now + _relocation_cutover_wait;
            set_relocation_finalize_at_on_lane (attempt,
                                                attempt.waiters ? now : attempt.warning_at);
        }
        return submit && submit ();
    });
}

} // namespace zlink::framework::runtime::host
