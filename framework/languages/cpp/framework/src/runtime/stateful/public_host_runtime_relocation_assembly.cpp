/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/actor_join_recovery_codec.hpp"
#include "runtime/stateful/public_host_runtime_internal.hpp"
#include "runtime/host/host_relocation_test_probe.hpp"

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

void public_host_runtime_t::complete_relocation_assembly (
  const relocation_attempt_key_t &key, std::shared_ptr<pending_relocation_assembly_t> held_pending)
{
    auto &pending = *held_pending;
    // Verified identity and payload-integrity failures retain relocationDataLost.
    // Restore failures preserve their Framework kind and cause code instead.
    const auto reply_failure = [&] (protocol::pb::FrameworkErrorCode code =
                                      protocol::pb::FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST) {
        auto failed = std::make_shared<task_t<void>> (
          reply_relocation_assembly_failure (key, held_pending, code));
        detail::observe_task_completion (
          *failed, [self = shared_from_this (), failed] (const result_t<void> &result) {
              self->_options.mesh.runtime_failures->capture ([&] { result.value (); });
          });
    };
    try {
        auto envelope = pending.assembly.take_envelope ();
        if (!envelope) {
            trace_mesh_host ("relocation-assembly-failed", "stage=decode");
            reply_failure ();
            return;
        }
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (runtime::relocation_envelope_probe)
            runtime::relocation_envelope_probe (*envelope);
#endif
        if (envelope->relocation != pending.prepare.relocation
            || envelope->object != pending.prepare.object
            || envelope->application_version != pending.prepare.application_version) {
            trace_mesh_host ("relocation-assembly-failed",
                             "stage=principal-identity-or-application-version");
            reply_failure ();
            return;
        }

        const auto local = status ();
        stateful::object_kind_t principal_kind;
        switch (envelope->object.kind) {
            case protocol::relocation_object_kind_t::actor:
                principal_kind = stateful::object_kind_t::actor;
                break;
            case protocol::relocation_object_kind_t::user_spot:
                principal_kind = stateful::object_kind_t::user_spot;
                break;
            case protocol::relocation_object_kind_t::instance_spot:
                principal_kind = stateful::object_kind_t::instance_spot;
                break;
            default:
                reply_failure ();
                return;
        }
        stateful::relocation_participant_identity_t principal_identity;
        principal_identity.owner.kind = principal_kind;
        principal_identity.owner.key = envelope->object.object_id;
        principal_identity.owner.object_generation = envelope->object.object_generation;
        principal_identity.owner.authority_owner_generation =
          envelope->object.expected_authority_owner_generation;
        principal_identity.owner.mesh_name = _options.mesh.descriptor.mesh_name;
        principal_identity.owner.node_id =
          std::string (pending.prepare.source_node_routing_id.begin (),
                       pending.prepare.source_node_routing_id.end ());
        principal_identity.stable_type = pending.prepare.object.stable_type;

        /* Participant identity is deliberately absent from the stream. The
     * canonical ordered inventory is reconstructed from Location Store
     * authority keys: the principal row plus, for a User Spot aggregate,
     * every Actor row whose authority payload projects membership of that
     * exact Spot. */
        std::vector<stateful::relocation_participant_identity_t> inventory;
        std::optional<std::vector<stateful::relocation_participant_identity_t>> rows;
        try {
            rows = _relocation_authority ? _relocation_authority->list_participant_identities ()
                                         : std::nullopt;
        }
        catch (...) {
            rows = std::nullopt;
        }
        if (principal_kind == stateful::object_kind_t::user_spot && rows) {
            const auto principal_row =
              std::find_if (rows->begin (), rows->end (), [&] (const auto &row) {
                  return row.owner.kind == principal_kind
                         && row.owner.key == principal_identity.owner.key;
              });
            if (principal_row != rows->end ()) {
                if (principal_row->owner.object_generation
                      != principal_identity.owner.object_generation
                    || principal_row->owner.authority_owner_generation
                         != principal_identity.owner.authority_owner_generation) {
                    reply_failure ();
                    return;
                }
                if (!principal_row->stable_type.empty ())
                    principal_identity.stable_type = principal_row->stable_type;
            }
        }
        const auto registered_execution_mode =
          principal_kind == stateful::object_kind_t::user_spot && _options.user_spot_execution_mode
            ? _options.user_spot_execution_mode (principal_identity.stable_type)
            : std::optional<user_spot_execution_mode_t>{};
        if (principal_kind == stateful::object_kind_t::user_spot && !registered_execution_mode) {
            reply_failure (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED);
            return;
        }
        const bool single_participant =
          principal_kind != stateful::object_kind_t::user_spot
          || *registered_execution_mode == user_spot_execution_mode_t::per_actor;
        if (single_participant) {
            if (envelope->application_states.size () != 1) {
                reply_failure ();
                return;
            }
            /* Even a single-participant unit takes its stable type (which the
         * wire object deliberately omits for Actors and User Spots) from
         * the principal's authority row when the store can serve it. */
            if (rows) {
                for (const auto &row : *rows) {
                    if (row.owner.kind != principal_kind
                        || row.owner.key != principal_identity.owner.key)
                        continue;
                    // The Instance wire identity has no authority owner generation.
                    // Its Store row supplies that generation under the coordinator fence.
                    if (principal_kind == stateful::object_kind_t::instance_spot) {
                        if (row.owner.object_generation
                              != principal_identity.owner.object_generation
                            || row.stable_type != principal_identity.stable_type) {
                            reply_failure ();
                            return;
                        }
                        principal_identity.owner.authority_owner_generation =
                          row.owner.authority_owner_generation;
                    }
                    if (!row.stable_type.empty ())
                        principal_identity.stable_type = row.stable_type;
                    if (principal_kind == stateful::object_kind_t::actor && row.spot_membership) {
                        const auto target_node_id =
                          std::string (pending.prepare.target.target_node_routing_id.begin (),
                                       pending.prepare.target.target_node_routing_id.end ());
                        const auto target_spot =
                          std::find_if (rows->begin (), rows->end (), [&] (const auto &candidate) {
                              return candidate.owner.kind == stateful::object_kind_t::user_spot
                                     && candidate.owner.key == row.spot_membership->first
                                     && candidate.owner.object_generation
                                          == row.spot_membership->second
                                     && candidate.owner.node_id == target_node_id;
                          });
                        if (target_spot == rows->end ()) {
                            reply_failure (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED);
                            return;
                        }
                        principal_identity.spot_membership = row.spot_membership;
                    }
                    if (!row.owner.mesh_name.empty ())
                        principal_identity.owner.mesh_name = row.owner.mesh_name;
                    if (!row.owner.node_id.empty ())
                        principal_identity.owner.node_id = row.owner.node_id;
                    break;
                }
            }
            if (principal_identity.owner.authority_owner_generation == 0) {
                reply_failure (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED);
                return;
            }
            inventory.push_back (principal_identity);
        } else {
            if (principal_kind != stateful::object_kind_t::user_spot
                || *registered_execution_mode != user_spot_execution_mode_t::spot_wide) {
                reply_failure ();
                return;
            }
            if (!rows) {
                // Inventory enumeration unavailable — a staging failure, not a
                // verified payload integrity failure.
                reply_failure (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED);
                return;
            }
            for (auto &row : *rows) {
                if (row.owner.kind == principal_kind
                    && row.owner.key == principal_identity.owner.key) {
                    if (row.owner.object_generation != principal_identity.owner.object_generation
                        || row.owner.authority_owner_generation
                             != principal_identity.owner.authority_owner_generation) {
                        trace_mesh_host ("relocation-assembly-failed", "stage=principal-row-fence");
                        reply_failure ();
                        return;
                    }
                    auto principal_row = principal_identity;
                    if (!row.stable_type.empty ())
                        principal_row.stable_type = row.stable_type;
                    if (!row.owner.mesh_name.empty ())
                        principal_row.owner.mesh_name = row.owner.mesh_name;
                    if (!row.owner.node_id.empty ())
                        principal_row.owner.node_id = row.owner.node_id;
                    inventory.push_back (std::move (principal_row));
                } else if (row.owner.kind == stateful::object_kind_t::actor && row.spot_membership
                           && row.spot_membership->first == principal_identity.owner.key
                           && row.spot_membership->second
                                == principal_identity.owner.object_generation) {
                    if (row.owner.mesh_name.empty ())
                        row.owner.mesh_name = principal_identity.owner.mesh_name;
                    if (row.owner.node_id.empty ())
                        row.owner.node_id = principal_identity.owner.node_id;
                    inventory.push_back (std::move (row));
                }
            }
            if (inventory.size () != envelope->application_states.size ()) {
                trace_mesh_host (
                  "relocation-assembly-failed",
                  "stage=inventory-count derived=" + std::to_string (inventory.size ())
                    + " declared=" + std::to_string (envelope->application_states.size ()));
                reply_failure ();
                return;
            }
        }

        auto session_bindings = std::move (envelope->session_bindings);
        auto materialized = stateful::maintenance_runtime_t::materialize_envelope (
          std::move (*envelope), std::move (inventory));
        if (!materialized) {
            trace_mesh_host ("relocation-assembly-failed", "stage=materialize");
            reply_failure ();
            return;
        }
        relocation_assembly_staging_t staging;
        staging.frozen = std::move (*materialized);
        auto &frozen = staging.frozen;

        auto &sources = staging.sources;
        auto &targets = staging.targets;
        auto &wire_objects = staging.wire_objects;
        bool principal_found = false;
        for (const auto &saved : frozen) {
            protocol::relocation_object_kind_t kind;
            switch (saved.owner.kind) {
                case stateful::object_kind_t::actor:
                    kind = protocol::relocation_object_kind_t::actor;
                    break;
                case stateful::object_kind_t::user_spot:
                    kind = protocol::relocation_object_kind_t::user_spot;
                    break;
                case stateful::object_kind_t::instance_spot:
                    kind = protocol::relocation_object_kind_t::instance_spot;
                    break;
                default:
                    reply_failure ();
                    return;
            }
            if (saved.owner.authority_owner_generation
                == std::numeric_limits<std::uint64_t>::max ()) {
                reply_failure ();
                return;
            }
            protocol::relocation_object_t wire_object{kind, saved.stable_type, saved.owner.key,
                                                      saved.owner.object_generation,
                                                      saved.owner.authority_owner_generation};
            principal_found = principal_found || wire_object == pending.prepare.object;
            auto target = saved.owner;
            target.node_id = local.routing_id ().to_string ();
            // Hidden staging has no target-issued generation until Store CAS.
            sources.push_back (saved.owner);
            targets.push_back (std::move (target));
            wire_objects.push_back (std::move (wire_object));
        }
        if (!principal_found) {
            trace_mesh_host ("relocation-assembly-failed", "stage=principal-not-found");
            reply_failure ();
            return;
        }

        for (const auto &binding : session_bindings) {
            if (binding.participant_id == 0 || binding.participant_id > frozen.size ()) {
                reply_failure ();
                return;
            }
            const auto &saved = frozen[binding.participant_id - 1];
            if (saved.owner.kind != stateful::object_kind_t::actor) {
                reply_failure ();
                return;
            }
            protocol::session_relocation_route_t route;
            route.relocation = pending.prepare.relocation;
            route.coordinator = pending.prepare.coordinator;
            route.sender_role = protocol::pb::RELOCATION_ROLE_TARGET;
            route.actor = {saved.owner.key, saved.owner.object_generation};
            route.session_owner_node_routing_id = binding.session_owner_node_rid;
            route.session_owner_node_generation = binding.session_owner_node_generation;
            route.session_owner_id = binding.session_owner_id;
            route.session_owner_lease_generation = binding.session_owner_lease_generation;
            route.session_routing_id = binding.session_rid;
            route.binding_generation = binding.binding_generation;
            route.route.action = protocol::session_relocation_route_action_t::commit;
            route.route.previous_authority_owner_generation =
              saved.owner.authority_owner_generation;
            route.route.target_node_routing_id = local.routing_id ().to_bytes ();
            route.route.target_node_generation = local.lifecycle_generation ();
            route.route.target_owner_lease_generation =
              pending.prepare.target.target_owner_lease_generation;
            staging.session_routes.push_back (std::move (route));
        }

        staging.restore_identity = {
          stateful::authority_relocation_payload_codec_t::make_restore_identity_reference (
            pending.prepare.relocation.high, pending.prepare.relocation.low,
            pending.prepare.target_attempt_generation),
          pending.prepare.payload_checksum_crc32c};
        auto held_staging = std::make_shared<relocation_assembly_staging_t> (std::move (staging));
        auto preparing = std::make_shared<task_t<void>> (
          finish_relocation_assembly (key, held_pending, held_staging));
        detail::observe_task_completion (
          *preparing, [self = shared_from_this (), preparing] (const result_t<void> &result) {
              self->_options.mesh.runtime_failures->capture ([&] { result.value (); });
          });
    }
    catch (const framework_exception_t &error) {
        _options.mesh.runtime_failures->report (std::current_exception ());
        reply_failure (static_cast<protocol::pb::FrameworkErrorCode> (
          messaging::request_failure_mapper_t{}.target_failure_code (
            error.kind (), detail::failure_code (error))));
    }
    catch (const std::exception &error) {
        _options.mesh.runtime_failures->report (std::current_exception ());
        reply_failure (static_cast<protocol::pb::FrameworkErrorCode> (
          messaging::request_failure_mapper_t{}.target_failure_code (
            detail::is_cancellation_exception (error) ? framework_error_kind_t::shutting_down
                                                      : framework_error_kind_t::internal_failure)));
    }
}


} // namespace zlink::framework::runtime::host
