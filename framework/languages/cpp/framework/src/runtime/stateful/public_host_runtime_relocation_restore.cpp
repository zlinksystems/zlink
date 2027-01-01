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

task_t<bool> public_host_runtime_t::restore_relocation_assembly (
  std::shared_ptr<const pending_relocation_assembly_t> pending,
  std::shared_ptr<const relocation_assembly_staging_t> staging,
  const std::optional<stateful::actor_relocation_spot_t> &spot)
{
    stateful::stateful_error_t restored = stateful::stateful_error_t::conflict;
    std::optional<framework_exception_t> failure;
    try {
        const location_owner_token_t writer{
          pending->prepare.target.target_owner_id,
          static_cast<std::int64_t> (pending->prepare.target.target_owner_lease_generation)};
        // Location §9.3: relocation preserves the source recorded at first acceptance.
        const auto previous_actor_identities = co_await _spot_actor_index_lane.run_task ([&] {
            std::vector<stateful::object_ref_t> previous;
            for (const auto &target : staging->targets) {
                if (target.kind != stateful::object_kind_t::actor)
                    continue;
                const auto current = _actors.find (target.key);
                if (current != _actors.end () && current->second.second != target)
                    previous.push_back (current->second.second);
            }
            return previous;
        });
        std::optional<stateful::object_ref_t> actor_target_spot;
        if (spot)
            actor_target_spot = stateful::object_ref_t{stateful::object_kind_t::user_spot,
                                                       spot->id,
                                                       spot->generation,
                                                       0,
                                                       staging->targets.front ().mesh_name,
                                                       staging->targets.front ().node_id};
        auto restored_state = staging->frozen;
        std::vector<std::tuple<stateful::object_ref_t, protocol::relocation_data_t, std::uint64_t,
                               std::optional<std::size_t>>>
          saved_application;
        for (std::size_t index = 0; index < restored_state.size (); ++index) {
            const auto &target = staging->targets[index];
            if (!_stateful_dispatch && target.kind != stateful::object_kind_t::actor)
                continue;
            auto &work = restored_state[index].pending_application;
            std::vector<stateful::turn_record_t> other;
            for (auto &turn : work) {
                if (!turn.frozen_record
                    || !protocol::saved_application_descriptor (turn.frozen_record->record)) {
                    other.push_back (std::move (turn));
                    continue;
                }
                const auto &saved = turn.frozen_record->record;
                if ((target.kind == stateful::object_kind_t::instance_spot
                     || saved.body ().has_case_7 ())
                    && !stateful::frozen_matches_relocation_participant (
                      saved, staging->wire_objects[index]))
                    throw framework_exception_t (framework_error_kind_t::protocol_error,
                                                 "Saved work does not match its participant");
                saved_application.emplace_back (
                  target,
                  protocol::relocation_data_t{
                    pending->prepare.relocation, pending->prepare.target_attempt_generation,
                    pending->prepare.coordinator, protocol::pb::RELOCATION_ROLE_SOURCE,
                    staging->wire_objects[index], std::move (*turn.frozen_record)},
                  index + 1, turn.application_payload_bytes);
            }
            work = std::move (other);
        }
        if (staging->targets.size () == 1) {
            restored = co_await _objects.restore_relocation (
              std::move (restored_state.front ()), staging->targets.front (),
              staging->restore_identity, pending->cancellation->get_token (),
              std::move (actor_target_spot));
        } else {
            restored = co_await _objects.restore_relocation_aggregate (
              std::move (restored_state), staging->targets, staging->restore_identity,
              pending->cancellation->get_token ());
        }
        // The Kernel restores object state; canonical raw intake installs each
        // saved payload together with its original terminal, before Ready.
        if (restored == stateful::stateful_error_t::none)
            for (auto &[target, data, participant_id, payload_bytes] : saved_application)
                if (!co_await stage_relocation_record (target, data, participant_id, writer,
                                                       *staging->replies, payload_bytes))
                    throw framework_exception_t (framework_error_kind_t::internal_failure,
                                                 "Restored application intake failed");
        if (restored == stateful::stateful_error_t::none
            || restored == stateful::stateful_error_t::already_exists) {
            // Restore owns the retirement of a previous moving source record.
            // Reflect that accepted retirement in the same identity registry;
            // a different identity installed during restore remains untouched.
            co_await _spot_actor_index_lane.run_task ([&] {
                for (const auto &previous : previous_actor_identities) {
                    const auto current = _actors.find (previous.key);
                    if (current != _actors.end () && current->second.second == previous)
                        _actors.erase (current);
                }
            });
            co_return true;
        }
    }
    catch (const framework_exception_t &error) {
        failure = error;
    }
    catch (const std::exception &error) {
        failure.emplace (framework_error_kind_t::internal_failure, error.what ());
    }
    catch (...) {
        failure.emplace (framework_error_kind_t::internal_failure, "Relocation restore failed");
    }
    if (restored == stateful::stateful_error_t::none) {
        relocation_target_attempt_t owned;
        const auto &prepare = pending->prepare;
        const relocation_attempt_key_t key{prepare.relocation.high, prepare.relocation.low,
                                           prepare.target_attempt_generation};
        co_await _relocation_session_terminal_lane.run_task ([&] {
            auto &attempt = _relocation_target_attempts.at (key);
            owned.terminal = attempt.terminal;
            owned.prepared_actor = std::move (attempt.prepared_actor);
        });
        owned.prepare = prepare;
        owned.restore_identity = staging->restore_identity;
        owned.targets = staging->targets;
        owned.wire_objects = staging->wire_objects;
        std::vector<relocation_target_attempt_t> discarded;
        discarded.push_back (std::move (owned));
        co_await discard_relocation_target_attempts (std::move (discarded));
    } else
        discard_relocation_assembly_staging (*pending, *staging);
    const messaging::request_failure_mapper_t mapper;
    if (!failure) {
        const auto [terminal, code] = stateful_failure_pair (restored);
        failure = mapper.reply_header_exception (terminal, code, "Relocation restore");
    }
    reply_relocation_assembly_failure (
      *pending, static_cast<protocol::pb::FrameworkErrorCode> (
                  mapper.target_failure_code (failure->kind (), detail::failure_code (*failure))));
    co_return false;
}

} // namespace zlink::framework::runtime::host
