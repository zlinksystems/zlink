/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/transport/endpoint_notation.hpp"

namespace zlink::framework::detail
{
namespace mesh_node_runtime_internal
{
namespace mesh_endpoint_notation = zlink::framework::runtime::transport;

task_t<bool>
send_relocation_data_task (std::shared_ptr<runtime::host::public_host_runtime_t> node,
                           std::vector<std::uint8_t> target,
                           const std::vector<runtime::protocol::relocation_data_t> &records);

framework_exception_t configuration_error (std::string message);
} // namespace mesh_node_runtime_internal

host::actor_join_operation_result_t actor_join_typed_terminal (
  framework_error_kind_t kind,
  std::uint32_t cause_code = runtime::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED);

// actorJoin(28) receiver admission, extracted so unit tests can pin its
// approval-only shape (spec 15 §4.2, spec 51 §9). Admission of a User Spot
// join runs the application admission callback and registers the
// relocation temporary queue (the identity-keyed pending admission on the
// actor transfer coordinator) with the prepared factory, then replies
// approval. No Actor instance is constructed or installed, no target
// location is claimed, and no membership/commit runs during admission —
// capture/restore/target CAS/membership/application dispatch belong to the
// transfer/commit stages the direct-transfer flow already runs
// (admit_remote_actor_to_spot → prepare_remote_actor_to_spot → finalize).
// A newer attempt for the same actor identity replaces a parked older
// attempt (later-attempt-wins, spec 15 §4.2). Entry Spot admission registers
// the same preparation and skips the User Spot admission callback.
task_t<host::actor_join_operation_result_t>
admit_wire_actor_join (std::shared_ptr<spot_node_builder_state_t> spot_state,
                       zlink::routing_id_t local_node_rid,
                       runtime::protocol::actor_join_request_t request,
                       std::optional<runtime::protocol::application_payload_t> payload,
                       serializer_registry_t *serializers);

struct mesh_node_runtime_t::remote_actor_join_state_t
{
    actor_ref_t actor;
    runtime::spot_address_t target;
    zlink::message_t request;
    std::chrono::milliseconds timeout;
    std::optional<zlink::routing_id_t> bound_session_node_rid;
    std::optional<zlink::routing_id_t> bound_session_rid;
    std::string application_packet_name;
    std::string application_content_type;
    std::shared_ptr<runtime::spot_address_resolver_t> route_resolver;

    bool has_typed_application_payload () const noexcept
    {
        return !application_packet_name.empty () && !application_content_type.empty ();
    }

    bool has_incomplete_typed_application_payload () const noexcept
    {
        return application_packet_name.empty () != application_content_type.empty ();
    }

    std::optional<spot_id_t> source_spot;
    std::uint64_t source_spot_generation = 0;
    runtime::stateful::object_ref_t source_actor;
    std::optional<authority_snapshot_t> source_authority;
    std::vector<std::uint8_t> source_node_rid;
    std::uint64_t source_node_generation = 0;
    std::string source_mesh_name;
    std::uint64_t source_owner_lease_generation = 0;
    std::string transfer_id;
    runtime::protocol::relocation_id_t relocation;
    runtime::protocol::relocation_coordinator_fence_t relocation_coordinator;
    bool target_entry = false;
    std::uint64_t target_application_version = 0;
    std::uint64_t completion_operation_id_high = 0;
    std::uint64_t completion_operation_id_low = 0;
    bool completion_requested = true;
    bool admission_already_reserved = false;
    std::uint64_t actor_authority_owner_generation = 0;
    std::optional<std::uint64_t> committed_actor_authority_owner_generation;
    std::vector<std::uint8_t> admission_payload;
    std::string admission_reply_content_type;
    session_relocation_seal_outcome_t session_seal;
    std::string relocation_content_type;
    std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::now () + timeout;
    std::uint64_t deadline_unix_ms = runtime::messaging::request_deadline_unix_ms (deadline);
};
} // namespace zlink::framework::detail
