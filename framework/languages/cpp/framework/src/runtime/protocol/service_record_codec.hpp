/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/operation_reply.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/protocol/record_envelope.hpp"
#include "service-wire-v1.pb.h"

namespace zlink::framework::runtime::protocol
{
class service_wire_validation_error_t : public service_wire_error_t
{
  public:
    service_wire_validation_error_t (std::string_view rule, std::string_view field) :
        service_wire_error_t (std::string (rule) + ": " + std::string (field)), rule (rule)
    {
    }

    const std::string_view rule;
};

namespace service_wire
{
struct command_info_t;
enum class command_transfer : std::uint8_t;
}
const service_wire::command_info_t &
service_record_command (const service::v1::ServiceRecord &record);
service_wire::command_transfer service_record_transfer (const service::v1::ServiceRecord &record,
                                                        const service_wire::command_info_t &info);

bool unsupported_service_hello_version (const service::v1::ServiceRecord &record) noexcept;
bool parse_service_record_head (std::span<const std::uint8_t> head,
                                service::v1::ServiceRecord &record);
void validate_service_record (const service::v1::ServiceRecord &record,
                              std::optional<std::size_t> payload_bytes = std::nullopt);
bool service_record_has_payload (const service::v1::ServiceRecord &record);

void retain_service_reply_fields (std::vector<zlink::message_t> &parts);

template <class Parts> std::vector<zlink::message_t> service_wire_parts (const Parts &parts)
{
    std::vector<zlink::message_t> wire;
    wire.push_back (encode_record_parts (record_kind_t::service, parts));
    return wire;
}

zlink::message_t encode_service_record_frame (const service::v1::ServiceRecord &record,
                                              std::optional<std::size_t> payload_bytes);

spot_message_header_t read_route_mesh_spot (const service::v1::ServiceRecord &record);
actor_message_header_t read_route_mesh_actor (const service::v1::ServiceRecord &record);

zlink::message_t encode_actor_join_service_record (const actor_join_request_t &request,
                                                   const application_payload_t *application,
                                                   std::optional<std::size_t> payload_bytes);
actor_join_service_record_t read_actor_join_service_record (const service::v1::ActorJoin &record,
                                                            const zlink::message_t *payload);

zlink::message_t encode_actor_join_service_reply (const actor_join_reply_tail_t &result,
                                                  const application_payload_t *application,
                                                  std::optional<std::size_t> payload_bytes);
std::pair<actor_join_reply_tail_t, std::optional<application_payload_t>>
decode_actor_join_service_reply (std::uint64_t correlation, std::vector<zlink::message_t> frames);

bound_session_send_t read_bound_session_send (const service::v1::BoundSessionSend &record);
bound_session_reply_t read_bound_session_reply (const service::v1::BoundSessionReply &record);
bound_session_replaced_t
read_bound_session_replaced (const service::v1::BoundSessionReplaced &record);

actor_left_command_t read_actor_left (const service::v1::ActorLeft &record);
actor_destroy_command_t read_actor_destroy (const service::v1::ActorDestroy &record);
message_follow_notice_t read_message_follow (const service::v1::MessageFollow &record);

session_relocation_seal_t
read_session_relocation_seal (const service::v1::SessionRelocationSeal &record);
session_relocation_sealed_t
read_session_relocation_sealed (const service::v1::SessionRelocationSealed &record);
session_relocation_route_t
read_session_relocation_route (const service::v1::SessionRelocationRoute &record);

std::size_t reply_relay_wire_size (const reply_relay_t &value,
                                   const application_payload_t *payload);
std::vector<std::vector<std::uint8_t>>
encode_reply_relay_service_record (const reply_relay_t &relay,
                                   const application_payload_t *payload);
reply_relay_t read_reply_relay (const service::v1::ReplyRelay &record);
reply_relay_ack_t read_reply_relay_ack (const service::v1::ReplyRelayAck &record);

bound_session_bind_t read_bound_session_bind (const service::v1::BoundSessionBind &record);
bound_session_close_t read_bound_session_close (const service::v1::BoundSessionClose &record);
bound_session_unbound_t read_bound_session_unbound (const service::v1::BoundSessionUnbound &record);
actor_create_header_t read_actor_create (const service::v1::ActorCreate &record);
user_spot_create_header_t read_user_spot_create (const service::v1::UserSpotCreate &record);
user_spot_close_header_t read_user_spot_close (const service::v1::UserSpotClose &record);

std::vector<std::vector<std::uint8_t>>
encode_service_infrastructure_reply (const user_spot_create_reply_t &reply,
                                     const application_payload_t *payload);
std::vector<std::vector<std::uint8_t>>
encode_service_infrastructure_reply (const actor_create_reply_t &reply,
                                     const application_payload_t *payload);
std::vector<std::uint8_t>
encode_service_infrastructure_reply (const user_spot_close_reply_t &reply);
std::vector<std::uint8_t> encode_service_binding_reply (
  const reply_header_t &reply, const std::optional<stream_bind_reply_tail_t> &binding, bool active);

operation_reply_t
complete_service_infrastructure_reply (service_command_t request,
                                       std::uint64_t correlation,
                                       std::vector<zlink::message_t> frames,
                                       std::span<const std::uint8_t> actor_create_node = {},
                                       bool active_binding = true);

struct service_control_record_t
{
    service::v1::ServiceRecord record;
};

struct route_mesh_ingress_t
{
    service::v1::ServiceRecord record;
    std::optional<std::pair<service_command_t, std::uint64_t>> reply;
};

void read_route_mesh_ingress (std::span<const std::uint8_t> head,
                              std::optional<std::size_t> payload_bytes,
                              bool has_reply_token,
                              route_mesh_ingress_t &ingress);

relocation_control_t relocation_service_record (service::v1::ServiceRecord record,
                                                std::span<const std::uint8_t> received_head,
                                                const zlink::message_t *payload = nullptr);
mesh::service_node_descriptor_t route_mesh_descriptor (const service::v1::ServiceRecord &record,
                                                       std::vector<std::uint8_t> source_routing_id);
client_server_client_admission_t client_server_hello (const service::v1::ServiceRecord &record);
client_server_server_admission_t
client_server_descriptor (const service::v1::ServiceRecord &record);
std::vector<std::uint8_t> encode_service_reject (service::v1::RejectReason reason);
liveness_record_t service_liveness (const service::v1::ServiceRecord &record);

} // namespace zlink::framework::runtime::protocol
