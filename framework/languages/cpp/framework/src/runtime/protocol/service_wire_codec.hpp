/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <map>

#include "runtime/locations/store_time.hpp"
#include "runtime/mesh/service_topology_registry.hpp"
#include "runtime/operations/call_id.hpp"
#include "runtime/protocol/application_payload.hpp"
#include "runtime/protocol/operation_reply.hpp"


#include <zlink/framework/contracts/dispatch/execution.hpp>

#include <zlink/Contracts/Messaging/message.hpp>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <stdexcept>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::runtime::protocol
{

inline constexpr char message_follow_hop_count_metadata_key[] = "__zlink.messageFollowHopCount";

class service_wire_error_t : public std::runtime_error
{
  public:
    using std::runtime_error::runtime_error;
};

// Internal operation completion payload; the service wire frames are preserved.
inline constexpr char session_disconnected_packet_name[] =
  "zlink.framework.actor.session_disconnected";

struct session_disconnected_identity_t
{
    std::vector<std::uint8_t> session_owner_node_rid;
    std::uint64_t session_owner_node_generation = 0;
    std::uint64_t binding_generation = 0;
};

std::vector<std::uint8_t>
encode_session_disconnected (const session_disconnected_identity_t &identity);
session_disconnected_identity_t decode_session_disconnected (std::span<const std::uint8_t> bytes);

struct liveness_record_t
{
    service_command_t kind;
    std::uint64_t probe_id;
    // Only an ACK can carry it. A peer that has none, or an older one, leaves it out.
    std::optional<store_time_t> store_time{};
};

struct service_wire_header_t
{
    service_command_t kind;
    std::uint8_t flags;
};

const std::string &framework_multipart_packet_name_text ();
const std::string &framework_multipart_content_type_text ();

// Shared inverse of application_payload_t::from_parts; used by dispatch and diagnostics.
application_payload_t::multipart_t decode_application_parts (const application_payload_t &payload);
zlink::message_t decode_application_header (const application_payload_t &payload);
std::size_t decode_application_part_views (const application_payload_t &payload,
                                           std::span<std::span<const std::byte>> descriptors);

struct spot_route_fence_t
{
    std::string spot_id;
    std::uint64_t object_generation = 0;
    std::vector<std::uint8_t> target_node_routing_id;
    std::uint64_t target_node_generation = 0;
    std::uint64_t authority_owner_generation = 0;
    std::uint64_t owner_lease_generation = 0;

    friend bool operator== (const spot_route_fence_t &, const spot_route_fence_t &) = default;
};

struct actor_route_fence_t
{
    std::string actor_id;
    std::uint64_t object_generation = 0;
    std::vector<std::uint8_t> target_node_routing_id;
    std::uint64_t target_node_generation = 0;
    std::uint64_t authority_owner_generation = 0;
    std::uint64_t owner_lease_generation = 0;

    friend bool operator== (const actor_route_fence_t &, const actor_route_fence_t &) = default;
};

struct actor_left_command_t
{
    std::string actor_id;
    std::uint64_t object_generation;
    std::string previous_spot_id;
    std::uint64_t previous_spot_generation;
    std::uint64_t current_authority_owner_generation;
};

std::vector<std::uint8_t> encode_actor_left (const actor_left_command_t &command);
actor_left_command_t decode_actor_left (std::span<const std::uint8_t> bytes);

struct actor_destroy_command_t
{
    std::uint64_t correlation;
    actor_route_fence_t actor;
};

std::vector<std::uint8_t> encode_actor_destroy (const actor_destroy_command_t &command);

enum class bound_session_binding_state_t : std::uint8_t
{
    active = pb::BoundSessionBindingTransition::kCase1,
    tombstone = pb::BoundSessionBindingTransition::kCase2
};

struct bound_session_binding_transition_t
{
    bound_session_binding_state_t state = bound_session_binding_state_t::active;
    std::uint64_t generation = 0;

    friend bool operator== (const bound_session_binding_transition_t &,
                            const bound_session_binding_transition_t &) = default;
};

struct bound_session_send_t
{
    actor_route_fence_t actor;
    std::uint64_t expected_binding_generation = 0;
    std::optional<std::uint8_t> channel;

    friend bool operator== (const bound_session_send_t &, const bound_session_send_t &) = default;
};

struct bound_session_bind_t
{
    std::uint64_t correlation = 0;
    actor_route_fence_t actor;
    std::vector<std::uint8_t> session_routing_id;
    bound_session_binding_transition_t binding;

    friend bool operator== (const bound_session_bind_t &, const bound_session_bind_t &) = default;
};

struct retired_bound_session_route_fence_t
{
    std::vector<std::uint8_t> session_owner_node_routing_id;
    std::uint64_t session_owner_node_generation = 0;
    std::string session_owner_id;
    std::uint64_t session_owner_lease_generation = 0;
    std::vector<std::uint8_t> session_routing_id;
    std::uint64_t retired_binding_generation = 0;

    friend bool operator== (const retired_bound_session_route_fence_t &,
                            const retired_bound_session_route_fence_t &) = default;
};

/* Session-Actor binding §4: the receiving Session owner compares the Session
 * owner identity a command carries with its current values exactly. */
inline bool same_session_owner_identity (const retired_bound_session_route_fence_t &carried,
                                         const retired_bound_session_route_fence_t &current)
{
    return carried.session_owner_node_routing_id == current.session_owner_node_routing_id
           && carried.session_owner_node_generation == current.session_owner_node_generation
           && carried.session_owner_id == current.session_owner_id
           && carried.session_owner_lease_generation == current.session_owner_lease_generation;
}

struct bound_session_close_t
{
    std::uint64_t correlation = 0;
    std::string actor_id;
    std::uint64_t object_generation = 0;
    retired_bound_session_route_fence_t session;
};
std::vector<std::uint8_t> encode_bound_session_close (const bound_session_close_t &record);

struct bound_session_unbound_t
{
    std::string actor_id;
    std::uint64_t object_generation = 0;
    retired_bound_session_route_fence_t session;

    friend bool operator== (const bound_session_unbound_t &,
                            const bound_session_unbound_t &) = default;
};
std::vector<std::uint8_t> encode_bound_session_unbound (const bound_session_unbound_t &record);

struct bound_session_replaced_t
{
    actor_route_fence_t actor_authority;
    retired_bound_session_route_fence_t retired_session;

    friend bool operator== (const bound_session_replaced_t &,
                            const bound_session_replaced_t &) = default;
};

struct wire_operation_id_t
{
    std::uint64_t high = 0;
    std::uint64_t low = 0;

    friend bool operator== (const wire_operation_id_t &, const wire_operation_id_t &) = default;
};

struct bound_session_reply_t
{
    wire_operation_id_t operation;
    std::uint64_t source_binding_generation = 0;
    std::uint64_t source_session_sequence = 0;
    std::uint32_t terminal_result = pb::REQUEST_TERMINAL_RESULT_OK;
    std::uint32_t failure_code = pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED;

    friend bool operator== (const bound_session_reply_t &, const bound_session_reply_t &) = default;
};

using message_follow_route_t = std::variant<actor_route_fence_t, spot_route_fence_t>;

struct message_follow_notice_t
{
    message_follow_route_t source;
    message_follow_route_t target;
    std::uint8_t hop_count = 0;
    std::uint32_t queued_messages = 0;
    std::uint32_t queued_bytes = 0;
    wire_operation_id_t original_operation;
    std::uint64_t original_reply_route_id = 0;

    friend bool operator== (const message_follow_notice_t &,
                            const message_follow_notice_t &) = default;
};

struct spot_message_header_t
{
    wire_operation_id_t operation;
    std::uint8_t message_follow_hop_count = 0;
    std::optional<std::uint64_t> correlation;
    std::string source_spot_id;
    spot_route_fence_t target;
};

struct actor_message_header_t
{
    struct bound_session_source_t
    {
        std::vector<std::uint8_t> session_routing_id;
        std::uint64_t binding_generation = 0;
        std::uint64_t session_sequence = 0;

        friend bool operator== (const bound_session_source_t &,
                                const bound_session_source_t &) = default;
    };

    wire_operation_id_t operation;
    std::uint8_t message_follow_hop_count = 0;
    std::optional<std::uint64_t> correlation;
    std::optional<std::pair<std::string, std::uint64_t>> source_actor;
    actor_route_fence_t target;
    std::optional<bound_session_source_t> bound_session_source;
    std::optional<std::uint64_t> deadline_unix_ms;
};

struct relocation_id_t
{
    std::uint64_t high = 0;
    std::uint64_t low = 0;

    friend bool operator== (const relocation_id_t &, const relocation_id_t &) = default;
};

struct relocation_coordinator_fence_t
{
    std::string owner_id;
    std::uint64_t lease_generation = 0;
    std::vector<std::uint8_t> node_routing_id;
    std::uint64_t node_generation = 0;
    std::string expected_authority_store_version;

    friend bool operator== (const relocation_coordinator_fence_t &,
                            const relocation_coordinator_fence_t &) = default;
};

struct request_source_fence_t
{
    std::string owner_id;
    std::uint64_t lease_generation = 0;
    std::vector<std::uint8_t> node_routing_id;
    std::uint64_t node_generation = 0;

    friend bool operator== (const request_source_fence_t &,
                            const request_source_fence_t &) = default;
};

enum class relocation_object_kind_t : std::uint8_t
{
    actor = 1,
    user_spot = 2,
    instance_spot = 3
};

struct relocation_target_fence_t
{
    std::vector<std::uint8_t> target_node_routing_id;
    std::uint64_t target_node_generation = 0;
    std::string target_owner_id;
    std::uint64_t target_owner_lease_generation = 0;
    friend bool operator== (const relocation_target_fence_t &,
                            const relocation_target_fence_t &) = default;
};

struct relocation_object_t
{
    relocation_object_kind_t kind = relocation_object_kind_t::actor;
    std::string stable_type;
    std::string object_id;
    std::uint64_t object_generation = 0;
    std::uint64_t expected_authority_owner_generation = 0;
    friend bool operator== (const relocation_object_t &left,
                            const relocation_object_t &right) noexcept
    {
        return left.wire_identity () == right.wire_identity ();
    }

    friend bool operator< (const relocation_object_t &left,
                           const relocation_object_t &right) noexcept
    {
        return left.wire_identity () < right.wire_identity ();
    }

  private:
    using wire_identity_t = std::tuple<relocation_object_kind_t,
                                       std::string_view,
                                       std::uint64_t,
                                       std::string_view,
                                       std::uint64_t>;

    wire_identity_t wire_identity () const noexcept
    {
        const bool instance = kind == relocation_object_kind_t::instance_spot;
        return {kind, object_id, object_generation,
                instance ? std::string_view{stable_type} : std::string_view{},
                instance ? 0 : expected_authority_owner_generation};
    }
};

struct relocation_prepare_t
{
    relocation_id_t relocation;
    std::uint64_t target_attempt_generation = 0;
    relocation_coordinator_fence_t coordinator;
    relocation_target_fence_t target;
    pb::RelocationRole initiator_role = pb::RELOCATION_ROLE_SOURCE;
    relocation_object_t object;
    std::vector<std::uint8_t> source_node_routing_id;
    std::uint64_t source_node_generation = 0;
    std::uint64_t payload_total_length = 0;
    std::uint32_t payload_chunk_count = 0;
    std::uint32_t payload_checksum_crc32c = 0;
    std::uint64_t application_version = 0;
    std::uint64_t deadline_unix_ms = 0;
    friend bool operator== (const relocation_prepare_t &, const relocation_prepare_t &) = default;
};

struct relocation_ready_t
{
    relocation_id_t relocation;
    std::uint64_t target_attempt_generation = 0;
    relocation_coordinator_fence_t coordinator;
    relocation_target_fence_t target;
    relocation_object_t object;
    pb::RelocationRole sender_role = pb::RELOCATION_ROLE_TARGET;
    friend bool operator== (const relocation_ready_t &, const relocation_ready_t &) = default;
};

/* Explicit target-side pre-cutover failure for a relocation PREPARE. */
struct relocation_failed_t
{
    relocation_id_t relocation;
    std::uint64_t target_attempt_generation = 0;
    relocation_coordinator_fence_t coordinator;
    relocation_target_fence_t target;
    relocation_object_t object;
    pb::RelocationRole sender_role = pb::RELOCATION_ROLE_TARGET;
    std::uint32_t failure_code = pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED;
    friend bool operator== (const relocation_failed_t &, const relocation_failed_t &) = default;
};

struct relocation_cutover_t
{
    relocation_id_t relocation;
    std::uint64_t target_attempt_generation = 0;
    relocation_coordinator_fence_t coordinator;
    pb::RelocationRole sender_role = pb::RELOCATION_ROLE_SOURCE;
    relocation_object_t object;
    std::uint64_t boundary_record_count = 0;
    std::uint32_t boundary_checksum_crc32c = 0;
    friend bool operator== (const relocation_cutover_t &, const relocation_cutover_t &) = default;
};

enum class frozen_record_kind_t : std::uint8_t
{
    node_send = service::v1::FrozenRecordBody::kCase1,
    node_request = service::v1::FrozenRecordBody::kCase2,
    channel_send = service::v1::FrozenRecordBody::kCase3,
    channel_request = service::v1::FrozenRecordBody::kCase4,
    spot_send = service::v1::FrozenRecordBody::kCase5,
    spot_request = service::v1::FrozenRecordBody::kCase6,
    spot_multicast = service::v1::FrozenRecordBody::kCase7,
    spot_control = service::v1::FrozenRecordBody::kCase8,
    actor_send = service::v1::FrozenRecordBody::kCase9,
    actor_request = service::v1::FrozenRecordBody::kCase10,
    completion = service::v1::FrozenRecordBody::kCase11,
    send_ready = service::v1::FrozenRecordBody::kCase12,
    relocation_control = service::v1::FrozenRecordBody::kCase13,
    instance_spot_activation = service::v1::FrozenRecordBody::kCase14,
    join_relocation_saved_work = service::v1::FrozenRecordBody::kJoinRelocationSavedWork
};

enum class frozen_source_kind_t : std::uint8_t
{
    node = pb::FrozenSourceIdentity::kCase1,
    spot = pb::FrozenSourceIdentity::kCase2,
    actor = pb::FrozenSourceIdentity::kCase3,
    bound_session = pb::FrozenSourceIdentity::kCase4
};

struct frozen_target_identity_t
{
    relocation_object_kind_t kind = relocation_object_kind_t::actor;
    std::string object_id;
    std::uint64_t object_generation = 0;
    std::vector<std::uint8_t> target_node_routing_id;
    std::uint64_t target_node_generation = 0;
    std::uint64_t authority_owner_generation = 0;
    std::uint64_t owner_lease_generation = 0;
    friend bool operator== (const frozen_target_identity_t &,
                            const frozen_target_identity_t &) = default;
};

struct instance_spot_activation_target_t
{
    std::vector<std::uint8_t> target_node_routing_id;
    std::uint64_t target_node_generation = 0;
    std::string spot_id;
    std::string mesh_name;
    std::string stable_type;
    std::string descriptor_version;
    std::uint64_t deadline_unix_ms = 0;
    // authorityOwnerGeneration > 0은 기존 instance-route-v1 Ready variant이다.
    std::uint64_t object_generation = 0;
    std::uint64_t authority_owner_generation = 0;
    std::string owner_id;
    std::uint64_t owner_lease_generation = 0;
    std::string store_version;
    bool instance_intent = false;

    friend bool operator== (const instance_spot_activation_target_t &,
                            const instance_spot_activation_target_t &) = default;
};

struct frozen_instance_spot_route_t
{
    instance_spot_activation_target_t target;
    std::uint64_t source_node_generation = 0;

    friend bool operator== (const frozen_instance_spot_route_t &,
                            const frozen_instance_spot_route_t &) = default;
};

struct frozen_metadata_entry_t
{
    std::string key;
    std::string value;
    friend bool operator== (const frozen_metadata_entry_t &,
                            const frozen_metadata_entry_t &) = default;
};

struct actor_join_recovery_record_t;

struct join_relocation_saved_work_t
{
    std::shared_ptr<const actor_join_recovery_record_t> recovery;

    friend bool operator== (const join_relocation_saved_work_t &,
                            const join_relocation_saved_work_t &);
};

struct frozen_control_body_t
{
    std::shared_ptr<const service::v1::FrozenRecordBody> record;

    friend bool operator== (const frozen_control_body_t &, const frozen_control_body_t &);
};

struct frozen_record_t
{
    frozen_record_kind_t kind = frozen_record_kind_t::node_send;
    frozen_source_kind_t source_kind = frozen_source_kind_t::node;
    request_source_fence_t source;
    std::optional<std::string> source_spot_id;
    std::optional<std::pair<std::string, std::uint64_t>> source_actor;
    std::optional<std::vector<std::uint8_t>> source_session_routing_id;
    std::uint64_t source_binding_generation = 0;
    std::uint64_t source_session_sequence = 0;
    bool has_metadata = false;
    std::uint8_t message_follow_hop_count = 0;
    wire_operation_id_t operation;
    service::v1::MeshOperationKind operation_kind{};
    std::optional<std::uint64_t> reply_route_id;
    std::optional<std::uint64_t> deadline_unix_ms;
    std::optional<std::chrono::steady_clock::time_point> received_request_deadline;
    std::optional<frozen_target_identity_t> target;
    std::optional<frozen_instance_spot_route_t> instance_route;
    std::vector<frozen_metadata_entry_t> instance_metadata;
    std::string channel_name;
    std::string topic;
    std::uint32_t terminal_result = pb::REQUEST_TERMINAL_RESULT_OK;
    std::uint32_t failure_code = pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED;
    // Infrastructure bodies replay as the same validated protobuf oneof.
    frozen_control_body_t control_body;
    std::optional<application_payload_t> application;
    join_relocation_saved_work_t join_relocation;
    friend bool operator== (const frozen_record_t &, const frozen_record_t &) = default;
};

struct stored_frozen_record_t
{
    service::v1::FrozenRecord record;
    zlink::message_t payload;
    // A newly captured Join has only its typed attachment. A read Join also retains its wire bytes.
    std::optional<service::v1::JoinRelocationSavedWorkPayload> join_attachment;

    friend bool operator== (const stored_frozen_record_t &, const stored_frozen_record_t &);
};

stored_frozen_record_t freeze_saved_record (const frozen_record_t &record);
stored_frozen_record_t decode_saved_record (std::span<const std::uint8_t> bytes);
std::span<const std::uint8_t> frozen_source_node_rid (const service::v1::FrozenRecord &record);
request_source_fence_t saved_request_source (const service::v1::FrozenRecord &record);
std::optional<std::uint64_t> saved_reply_route_id (const service::v1::FrozenRecord &record);
const service::v1::PayloadDescriptor *
saved_application_descriptor (const service::v1::FrozenRecord &record);
std::optional<std::size_t> saved_application_payload_bytes (const stored_frozen_record_t &record);
frozen_record_t project_saved_record_header (const service::v1::FrozenRecord &record);
frozen_record_t project_saved_record (const stored_frozen_record_t &record);

struct frozen_spot_application_body_t
{
    spot_route_fence_t target;
    std::uint64_t expected_owner_lease_generation = 0;
    application_payload_t application;

    friend bool operator== (const frozen_spot_application_body_t &,
                            const frozen_spot_application_body_t &) = default;
};

struct frozen_actor_application_body_t
{
    actor_route_fence_t target;
    application_payload_t application;

    friend bool operator== (const frozen_actor_application_body_t &,
                            const frozen_actor_application_body_t &) = default;
};

struct frozen_instance_spot_application_body_t
{
    frozen_instance_spot_route_t route;
    bool request = false;
    application_payload_t application;

    friend bool operator== (const frozen_instance_spot_application_body_t &,
                            const frozen_instance_spot_application_body_t &) = default;
};

// A publish names no target Spot. The relocation participant that carries the
// record is its target.
struct frozen_spot_multicast_body_t
{
    std::string channel_name;
    std::string topic;
    application_payload_t application;

    friend bool operator== (const frozen_spot_multicast_body_t &,
                            const frozen_spot_multicast_body_t &) = default;
};

// Typed capture input for the application records that can be admitted to an
// Actor or Spot mailbox. Infrastructure records use their dedicated writers.
struct frozen_application_record_t
{
    frozen_record_kind_t kind = frozen_record_kind_t::spot_send;
    frozen_source_kind_t source_kind = frozen_source_kind_t::node;
    request_source_fence_t source;
    std::optional<std::string> source_spot_id;
    std::optional<std::pair<std::string, std::uint64_t>> source_actor;
    std::optional<std::vector<std::uint8_t>> source_session_routing_id;
    std::uint64_t source_binding_generation = 0;
    std::uint64_t source_session_sequence = 0;
    std::uint8_t message_follow_hop_count = 0;
    std::vector<frozen_metadata_entry_t> metadata;
    wire_operation_id_t operation;
    service::v1::MeshOperationKind operation_kind{};
    std::optional<std::uint64_t> reply_route_id;
    std::optional<std::uint64_t> deadline_unix_ms;
    std::optional<std::chrono::steady_clock::time_point> received_request_deadline;
    std::variant<frozen_spot_application_body_t,
                 frozen_actor_application_body_t,
                 frozen_instance_spot_application_body_t,
                 frozen_spot_multicast_body_t>
      body;

    friend bool operator== (const frozen_application_record_t &,
                            const frozen_application_record_t &) = default;
};

stored_frozen_record_t freeze_saved_record (const frozen_application_record_t &record);

struct relocation_data_t
{
    relocation_id_t relocation;
    std::uint64_t target_attempt_generation = 0;
    relocation_coordinator_fence_t coordinator;
    pb::RelocationRole sender_role = pb::RELOCATION_ROLE_SOURCE;
    relocation_object_t object;
    stored_frozen_record_t record;
    std::vector<std::uint8_t> frozen_wire_bytes;
    std::shared_ptr<const std::vector<zlink::message_t>> outbound_frames;
    friend bool operator== (const relocation_data_t &, const relocation_data_t &) = default;
};

struct relocation_state_t
{
    relocation_id_t relocation;
    std::uint64_t target_attempt_generation = 0;
    relocation_coordinator_fence_t coordinator;
    pb::RelocationRole sender_role = pb::RELOCATION_ROLE_SOURCE;
    relocation_object_t object;
    std::uint32_t chunk_ordinal = 0;
    std::vector<std::uint8_t> chunk_data;
    friend bool operator== (const relocation_state_t &, const relocation_state_t &) = default;
};

using relocation_control_t = std::variant<relocation_prepare_t,
                                          relocation_ready_t,
                                          relocation_failed_t,
                                          relocation_data_t,
                                          relocation_cutover_t,
                                          relocation_state_t>;

struct reply_relay_t
{
    wire_operation_id_t operation;
    std::uint64_t reply_route_id = 0;
    relocation_id_t relocation;
    std::uint64_t target_attempt_generation = 0;
    relocation_coordinator_fence_t coordinator;
    std::uint64_t participant_id = 0;
    std::uint64_t sequence = 0;
    std::uint32_t terminal_result = pb::REQUEST_TERMINAL_RESULT_OK;
    pb::FrameworkErrorCode failure_code = pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED;

    friend bool operator== (const reply_relay_t &, const reply_relay_t &) = default;
};

using reply_relay_ack_status_t = service::v1::ReplyRelayAckStatus;

struct reply_relay_ack_t
{
    relocation_id_t relocation;
    relocation_coordinator_fence_t coordinator;
    wire_operation_id_t operation;
    std::uint64_t reply_route_id = 0;
    request_source_fence_t request_source;
    reply_relay_ack_status_t status{};

    friend bool operator== (const reply_relay_ack_t &, const reply_relay_ack_t &) = default;
};

struct actor_identity_t
{
    std::string actor_id;
    std::uint64_t object_generation = 0;

    friend bool operator== (const actor_identity_t &, const actor_identity_t &) = default;
};

enum class session_relocation_route_action_t : std::uint8_t
{
    commit = pb::SessionRelocationRouteUpdate::kCase1,
    abort = pb::SessionRelocationRouteUpdate::kCase2
};

struct session_relocation_route_update_t
{
    session_relocation_route_action_t action = session_relocation_route_action_t::commit;
    std::uint64_t previous_authority_owner_generation = 0;
    std::uint64_t target_authority_owner_generation = 0;
    std::vector<std::uint8_t> target_node_routing_id;
    std::uint64_t target_node_generation = 0;
    std::uint64_t current_authority_owner_generation = 0;
    std::uint64_t target_owner_lease_generation = 0;

    friend bool operator== (const session_relocation_route_update_t &,
                            const session_relocation_route_update_t &) = default;
};

struct session_relocation_seal_t
{
    relocation_id_t relocation;
    relocation_coordinator_fence_t coordinator;
    pb::RelocationRole sender_role = pb::RELOCATION_ROLE_SOURCE;
    actor_route_fence_t actor;
    std::vector<std::uint8_t> session_owner_node_routing_id;
    std::uint64_t session_owner_node_generation = 0;
    std::string session_owner_id;
    std::uint64_t session_owner_lease_generation = 0;
    std::vector<std::uint8_t> session_routing_id;
    std::uint64_t binding_generation = 0;
    std::vector<std::uint8_t> target_node_routing_id;
    std::uint64_t target_node_generation = 0;

    friend bool operator== (const session_relocation_seal_t &,
                            const session_relocation_seal_t &) = default;
};

struct session_relocation_sealed_t
{
    relocation_id_t relocation;
    relocation_coordinator_fence_t coordinator;
    actor_route_fence_t actor;
    std::vector<std::uint8_t> session_owner_node_routing_id;
    std::uint64_t session_owner_node_generation = 0;
    std::string session_owner_id;
    std::uint64_t session_owner_lease_generation = 0;
    std::vector<std::uint8_t> session_routing_id;
    std::uint64_t binding_generation = 0;

    pb::SessionSealResult seal_result = pb::SESSION_SEAL_RESULT_SEALED;

    friend bool operator== (const session_relocation_sealed_t &,
                            const session_relocation_sealed_t &) = default;
};

struct session_relocation_route_t
{
    relocation_id_t relocation;
    relocation_coordinator_fence_t coordinator;
    pb::RelocationRole sender_role = pb::RELOCATION_ROLE_TARGET;
    actor_identity_t actor;
    std::vector<std::uint8_t> session_owner_node_routing_id;
    std::uint64_t session_owner_node_generation = 0;
    std::string session_owner_id;
    std::uint64_t session_owner_lease_generation = 0;
    std::vector<std::uint8_t> session_routing_id;
    std::uint64_t binding_generation = 0;
    session_relocation_route_update_t route;

    friend bool operator== (const session_relocation_route_t &,
                            const session_relocation_route_t &) = default;
};

inline constexpr std::string_view kCreationRequestPacketName = "ZLinkFrameworkCreationRequest";
inline constexpr std::size_t kMaxCreationRequestPayloadBytes = 1024u * 1024u;

struct creation_payload_descriptor_t
{
    std::string packet_name;
    std::string content_type;

    friend bool operator== (const creation_payload_descriptor_t &,
                            const creation_payload_descriptor_t &) = default;
};

struct user_spot_create_header_t
{
    std::uint64_t correlation = 0;
    wire_operation_id_t operation;
    std::vector<std::uint8_t> source_node_routing_id;
    std::uint64_t source_node_generation = 0;
    std::string spot_id;
    std::string stable_type;
    std::uint64_t deadline_unix_ms = 0;
    std::vector<std::uint8_t> target_node_routing_id;
    std::uint64_t target_node_generation = 0;
    creation_payload_descriptor_t payload_descriptor;

    friend bool operator== (const user_spot_create_header_t &,
                            const user_spot_create_header_t &) = default;
};

struct actor_create_header_t
{
    std::uint64_t correlation = 0;
    wire_operation_id_t operation;
    std::vector<std::uint8_t> source_node_routing_id;
    std::uint64_t source_node_generation = 0;
    std::string actor_id;
    std::string stable_type;
    std::uint64_t deadline_unix_ms = 0;
    std::vector<std::uint8_t> target_node_routing_id;
    std::uint64_t target_node_generation = 0;
    creation_payload_descriptor_t payload_descriptor;

    friend bool operator== (const actor_create_header_t &, const actor_create_header_t &) = default;
};

struct instance_spot_activation_header_t
{
    instance_spot_activation_target_t target;
    std::uint64_t source_node_generation = 0;
    std::vector<std::uint8_t> source_node_routing_id;
    std::optional<std::string> source_spot_id;
    bool request = false;
    wire_operation_id_t operation;
    std::uint64_t reply_route_id = 0;
    bool has_metadata = false;
    std::uint8_t message_follow_hop_count = 0;

    friend bool operator== (const instance_spot_activation_header_t &,
                            const instance_spot_activation_header_t &) = default;
};

struct instance_spot_service_record_t
{
    instance_spot_activation_header_t activation;
    std::optional<std::map<std::string, std::string>> metadata;
    std::string packet_name;
    std::string content_type;
};

struct instance_activation_message_t
{
    instance_spot_activation_header_t activation;
    std::optional<std::map<std::string, std::string>> metadata;
    application_payload_t application_payload;

    friend bool operator== (const instance_activation_message_t &,
                            const instance_activation_message_t &) = default;
};

struct user_spot_close_fence_t
{
    std::string spot_id;
    std::uint64_t object_generation = 0;
    std::vector<std::uint8_t> target_node_routing_id;
    std::uint64_t target_node_generation = 0;
    std::uint64_t authority_owner_generation = 0;
    std::string expected_store_version;

    friend bool operator== (const user_spot_close_fence_t &,
                            const user_spot_close_fence_t &) = default;
};

struct user_spot_close_header_t
{
    std::uint64_t correlation = 0;
    wire_operation_id_t operation;
    std::vector<std::uint8_t> source_node_routing_id;
    std::uint64_t source_node_generation = 0;
    user_spot_close_fence_t target;
    std::uint64_t deadline_unix_ms = 0;

    friend bool operator== (const user_spot_close_header_t &,
                            const user_spot_close_header_t &) = default;
};

/* service-wire-v1.schema.json: actor-join-result enum
 * (accepted=0, rejected=1). */
/* actorJoin(28): correlation, actor-route-fence, bool8 entry, then
 * spot-route-fence.  The optional application payload is carried as a second
 * multipart frame by raw_mesh_node_owner_t, not in this header. */
struct actor_join_request_t
{
    std::uint64_t correlation = 0;
    actor_route_fence_t actor;
    bool entry = false;
    spot_route_fence_t target_spot;

    friend bool operator== (const actor_join_request_t &, const actor_join_request_t &) = default;
};

struct actor_join_service_record_t
{
    actor_join_request_t request;
    std::optional<application_payload_t> payload;
};

struct client_server_client_admission_t
{
    std::string channel_name;
    std::string security_identity;
    std::uint32_t effective_max_message_bytes = 0;

    friend bool operator== (const client_server_client_admission_t &,
                            const client_server_client_admission_t &) = default;
};

struct client_server_server_admission_t
{
    std::string channel_name;
    std::vector<std::uint8_t> server_routing_id;
    std::uint64_t lifecycle_generation = 0;
    std::uint64_t descriptor_revision = 0;
    std::uint32_t weight = 100;
    mesh::service_node_state_t state = mesh::service_node_state_t::preparing;
    std::string security_identity;
    std::uint32_t effective_max_message_bytes = 0;
    std::string advertised_endpoint;

    friend bool operator== (const client_server_server_admission_t &,
                            const client_server_server_admission_t &) = default;
};

std::optional<std::span<const std::uint8_t>> decode_application_frame (
  std::string_view packet, std::string_view content, std::span<const std::uint8_t> body);

std::vector<std::uint8_t> encode_raw_application_payload (const application_payload_t &payload);
zlink::message_t encode_service_application_record (const application_payload_t &application,
                                                    const service_head_writer_t &write_head);
zlink::message_t encode_service_payload_frame (const application_payload_t &payload);
application_payload_t::multipart_t decode_service_multipart (zlink::message_t &&bytes);
zlink::message_t encode_route_mesh_send (std::optional<std::string_view> channel_name,
                                         const application_payload_t &application,
                                         std::size_t payload_size,
                                         std::optional<std::uint64_t> correlation = std::nullopt);
zlink::message_t encode_route_mesh_spot (const spot_message_header_t &route,
                                         const application_payload_t &application,
                                         std::size_t payload_bytes);
zlink::message_t encode_route_mesh_actor (const actor_message_header_t &route,
                                          const application_payload_t &application,
                                          std::size_t payload_bytes);
zlink::message_t encode_bound_session_service_send (const bound_session_send_t &send,
                                                    const application_payload_t &application,
                                                    std::size_t payload_bytes);
zlink::message_t
encode_bound_session_service_reply (const bound_session_reply_t &reply,
                                    const application_payload_t *application = nullptr,
                                    std::optional<std::size_t> payload_bytes = std::nullopt);
std::vector<std::uint8_t> encode_bound_session_replied_reply (std::uint64_t correlation);
std::pmr::vector<std::span<const std::byte>>
decode_service_multipart_views (std::span<const std::uint8_t> bytes,
                                std::pmr::memory_resource *resource);
std::vector<std::uint8_t>
encode_route_mesh_reply (service_command_t request,
                         const reply_header_t &header,
                         const application_payload_t *application = nullptr,
                         std::optional<std::size_t> payload_size = std::nullopt);
reply_header_t decode_route_mesh_reply (service_command_t request,
                                        std::uint64_t correlation,
                                        std::span<const std::uint8_t> head,
                                        std::optional<std::size_t> payload_size,
                                        std::pair<std::string, std::string> *descriptor = nullptr);
reply_header_t decode_instance_spot_service_reply (std::uint64_t correlation,
                                                   std::span<const std::uint8_t> head,
                                                   std::optional<std::size_t> payload_size,
                                                   std::pair<std::string, std::string> &descriptor);
std::vector<std::uint8_t> encode_bound_session_bind (const bound_session_bind_t &record);
std::vector<std::uint8_t> encode_bound_session_replaced (const bound_session_replaced_t &record);
std::vector<std::uint8_t> encode_message_follow (const message_follow_notice_t &notice);
message_follow_notice_t decode_message_follow (std::span<const std::uint8_t> bytes);
std::vector<std::uint8_t>
encode_session_relocation_route (const session_relocation_route_t &record);
session_relocation_route_t decode_session_relocation_route (std::span<const std::uint8_t> bytes);
std::vector<std::uint8_t> encode_session_relocation_seal (const session_relocation_seal_t &record);
std::vector<std::uint8_t>
encode_session_relocation_sealed (const session_relocation_sealed_t &record);
std::vector<std::byte>
encode_relocation_completion_reply (const reply_relay_t &relay,
                                    const std::optional<application_payload_t> &reply);
std::vector<std::byte>
encode_relocation_completion_frames (const std::vector<std::vector<std::uint8_t>> &frames);
std::vector<std::vector<std::uint8_t>>
read_relocation_completion_frames (std::span<const std::byte> bytes);
std::pair<reply_relay_t, std::optional<application_payload_t>>
decode_relocation_completion_reply (std::span<const std::byte> bytes);
std::vector<std::uint8_t> encode_reply_relay_ack (const reply_relay_ack_t &record);
std::vector<std::uint8_t> encode_relocation_service_record (const relocation_control_t &control);
std::vector<zlink::message_t> encode_relocation_data_parts (const relocation_data_t &source);
void prepare_relocation_data (relocation_data_t &record);
relocation_control_t decode_relocation_service_reply (std::span<const std::uint8_t> head);
/* CRC-32C (Castagnoli): poly 0x1EDC6F41, init 0xFFFFFFFF, reflected
 * input/output, xorout 0xFFFFFFFF, check("123456789") = 0xE3069283.
 * Shared checksum for relocation payload manifests and cutover boundaries. */
// Builds the validated frozen summary without allocating canonical relocation
// bytes. The relocation owner encodes those bytes only when a snapshot is
// actually retained or transmitted.
frozen_record_t summarize_frozen_application_record (frozen_application_record_t record);
frozen_record_t decode_frozen_record (std::span<const std::uint8_t> bytes);
std::vector<std::uint8_t> encode_user_spot_create_header (const user_spot_create_header_t &record,
                                                          std::size_t payload_bytes = 0);
std::vector<std::uint8_t> encode_actor_create_header (const actor_create_header_t &record,
                                                      std::size_t payload_bytes = 0);
std::vector<std::uint8_t> encode_user_spot_close_header (const user_spot_close_header_t &record);
std::vector<std::uint8_t> encode_application_payload (const application_payload_t &payload);
zlink::message_t
encode_application_envelope_message (std::size_t header_size,
                                     const std::function<void (std::span<std::byte>)> &write_header,
                                     std::span<const std::byte> body,
                                     const service_head_writer_t &write_head);
/* capture_flow gates the observation-only flow pair (flow-correlation §4):
 * false skips it structurally — no semantic validation, no materialization —
 * so malformed observation fields cannot fail a frame at Off or at pure
 * frame-integrity guards. */
application_payload_t decode_application_payload (std::span<const std::uint8_t> bytes,
                                                  bool capture_flow = true);

inline std::span<const std::uint8_t> message_bytes (const zlink::message_t &message) noexcept
{
    return {reinterpret_cast<const std::uint8_t *> (message.data ()), message.size ()};
}
std::size_t application_payload_hwm_bytes (std::string_view packet,
                                           std::string_view content,
                                           std::span<const std::uint8_t> bytes);
std::size_t application_payload_hwm_bytes (const application_payload_t &payload);
std::size_t service_multipart_hwm_bytes (std::span<const std::uint8_t> bytes);
// Validate an encoded application envelope and calculate its HWM charge
// without allocating the application payload vector. Ingress uses this
// before mailbox admission so a full queue does not pay the decode cost.
std::size_t application_payload_hwm_bytes (std::span<const std::uint8_t> bytes);
std::vector<std::uint8_t>
encode_route_mesh_admission (service_command_t kind,
                             const mesh::service_node_descriptor_t &descriptor);
mesh::service_node_descriptor_t
decode_route_mesh_admission (std::span<const std::uint8_t> bytes,
                             service_command_t expected_kind,
                             std::vector<std::uint8_t> source_routing_id);
std::vector<std::uint8_t>
encode_client_server_client_admission (service_command_t kind,
                                       const client_server_client_admission_t &admission);
client_server_client_admission_t
decode_client_server_client_admission (std::span<const std::uint8_t> bytes,
                                       service_command_t expected_kind);
std::vector<std::uint8_t>
encode_client_server_server_admission (service_command_t kind,
                                       const client_server_server_admission_t &admission);
client_server_server_admission_t
decode_client_server_server_admission (std::span<const std::uint8_t> bytes,
                                       service_command_t expected_kind);

std::vector<std::uint8_t> encode_liveness (service_command_t kind, std::uint64_t probe_id);
// Transport liveness §3: store_time is the largest one the sender received from its Store itself.
std::vector<std::uint8_t> encode_liveness_ack (std::uint64_t probe_id,
                                               const std::optional<store_time_t> &store_time);

} // namespace zlink::framework::runtime::protocol
