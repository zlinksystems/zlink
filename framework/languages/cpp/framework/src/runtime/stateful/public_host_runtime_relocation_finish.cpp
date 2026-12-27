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

task_t<void> public_host_runtime_t::finish_relocation_assembly (
  relocation_attempt_key_t key,
  std::shared_ptr<const pending_relocation_assembly_t> pending,
  std::shared_ptr<relocation_assembly_staging_t> staging)
{
    const auto owns_attempt = [&] {
        const auto found = _relocation_target_attempts.find (key);
        return found != _relocation_target_attempts.end () && found->second.pending == pending;
    };
    const auto registered = co_await _relocation_session_terminal_lane.run_task ([&] {
        return !_options.mesh.shutdown_admission_seal->load (std::memory_order_acquire)
               && owns_attempt ();
    });
    if (!registered) {
        discard_relocation_assembly_staging (*pending, *staging);
        co_await reply_relocation_assembly_failure (
          key, pending,
          static_cast<protocol::pb::FrameworkErrorCode> (
            messaging::request_failure_mapper_t{}.target_failure_code (
              framework_error_kind_t::shutting_down)));
        co_return;
    }
    std::vector<std::pair<std::string, stateful::object_ref_t>> consumed;
    bool restored = false;
    std::optional<framework_exception_t> failure;
    try {
        const auto &primary = stateful::relocation_primary (staging->sources);
        const bool replacing =
          pending->prepare.target_attempt_generation != stateful::first_target_attempt_generation;
        const bool actor =
          staging->sources.size () == 1 && primary.kind == stateful::object_kind_t::actor;
        if (replacing || actor) {
            if (!_relocation_authority)
                throw framework_exception_t (
                  framework_error_kind_t::unavailable,
                  "Relocation target preparation has no source authority");
            co_await _relocation_authority->verify_target_restore_source (primary,
                                                                          pending->prepare);
        }
        if (replacing) {
            std::vector<relocation_target_attempt_t> discarded;
            const auto can_stage = co_await _relocation_session_terminal_lane.run_task ([&] {
                const auto previous = _relocation_target_attempts.find (
                  {std::get<0> (key), std::get<1> (key),
                   pending->prepare.target_attempt_generation - 1});
                if (previous == _relocation_target_attempts.end ()
                    || relocation_target_terminal (previous->second))
                    return true;
                if (previous->second.phase != relocation_target_phase_t::waiting_cutover)
                    return false;
                if (auto attempt = take_relocation_target_discard (previous->second)) {
                    discarded.push_back (std::move (*attempt));
                    return true;
                }
                return false;
            });
            if (!can_stage)
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "Previous relocation attempt is settling");
            co_await discard_relocation_target_attempts (std::move (discarded));
        }
        for (std::size_t index = 0; index != staging->targets.size (); ++index) {
            if (register_relocation_target_queue (pending->prepare, staging->targets[index],
                                                  staging->wire_objects[index], index + 1))
                continue;
            staging->wire_objects.resize (index);
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "Relocation target queue is already registered");
        }
        std::optional<stateful::actor_relocation_spot_t> spot;
        if (actor) {
            spot = actor_relocation_target_spot (staging->targets.front (), pending->prepare);
            if (staging->frozen.front ().spot_membership
                && (!spot || spot->kind == runtime::actor_authority_spot_kind_t::entry)) {
                const auto &[spot_id, spot_generation] = *staging->frozen.front ().spot_membership;
                spot = stateful::actor_relocation_spot_t{
                  spot_id, spot_generation, runtime::actor_authority_spot_kind_t::user};
            }
            staging->target_actor_spot = spot;
        }
        if (_actor_join_recovery_consumer) {
            const auto deadline =
              messaging::request_deadline_from_unix_ms (pending->prepare.deadline_unix_ms);
            const auto cancellation = pending->cancellation->get_token ();
            consumed.reserve (staging->frozen.size ());
            for (std::size_t index = 0; index != staging->frozen.size (); ++index) {
                auto &frozen = staging->frozen[index];
                if (frozen.owner.kind != stateful::object_kind_t::actor)
                    continue;
                auto actor = std::pair{frozen.stable_type, staging->targets[index]};
                if (co_await _actor_join_recovery_consumer (frozen, actor.second, pending->prepare,
                                                            deadline, cancellation)) {
                    consumed.push_back (std::move (actor));
                }
            }
        }
        restored = co_await restore_relocation_assembly (pending, staging, spot);
        if (restored) {
            const auto &primary = stateful::relocation_primary (staging->targets);
            if (primary.kind != stateful::object_kind_t::actor && _stateful_dispatch
                && _relocation_gate && _relocation_resume) {
                if (auto gate = co_await _relocation_gate (primary))
                    staging->spot_restore = co_await gate->hold_relocation_restore ();
            }
            co_await await_relocation_session_routes (pending, staging->session_routes);
            if (co_await activate_relocation_assembly (key, pending, staging))
                co_return;
            failure.emplace (framework_error_kind_t::unavailable,
                             "Relocation readiness reply could not be submitted");
        }
    }
    catch (const framework_exception_t &error) {
        failure = error;
    }
    catch (const std::exception &error) {
        failure.emplace (detail::is_cancellation_exception (error)
                           ? framework_error_kind_t::shutting_down
                           : framework_error_kind_t::internal_failure,
                         error.what ());
    }
    bool owns_relocation_attempt = false;
    if (!consumed.empty ())
        owns_relocation_attempt =
          co_await _relocation_session_terminal_lane.run_task (owns_attempt);
    if (owns_relocation_attempt)
        co_await rollback_actor_join_recoveries (consumed, pending->prepare);
    if (!restored) {
        auto code = protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED;
        if (failure) {
            trace_mesh_host ("relocation-assembly-failed", failure->what ());
            code = static_cast<protocol::pb::FrameworkErrorCode> (
              messaging::request_failure_mapper_t{}.target_failure_code (
                failure->kind (), detail::failure_code (*failure)));
            if (!pending->ready->task ().await_ready ())
                discard_relocation_assembly_staging (*pending, *staging);
        }
        co_await reply_relocation_assembly_failure (key, pending, code);
        co_return;
    }
    auto discarded = co_await _relocation_session_terminal_lane.run_task ([&] {
        const auto found = _relocation_target_attempts.find (key);
        if (found == _relocation_target_attempts.end () || found->second.pending != pending)
            return std::optional<relocation_target_attempt_t>{};
        if (found->second.targets.empty () && !found->second.restore_identity.reference.empty ())
            return std::optional<relocation_target_attempt_t>{};
        if (restored && found->second.targets.empty ()) {
            found->second.restore_identity = staging->restore_identity;
            found->second.sources = std::move (staging->sources);
            found->second.targets = std::move (staging->targets);
            found->second.wire_objects = std::move (staging->wire_objects);
        }
        if (!found->second.targets.empty ())
            return take_relocation_target_discard (found->second);
        return std::optional<relocation_target_attempt_t>{};
    });
    if (discarded) {
        std::vector<relocation_target_attempt_t> cleanup;
        cleanup.push_back (std::move (*discarded));
        co_await discard_relocation_target_attempts (std::move (cleanup), std::move (failure));
    }
}

} // namespace zlink::framework::runtime::host
