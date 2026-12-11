/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_wire_codec.hpp"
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

bool parse_service_record_head (std::span<const std::uint8_t> head,
                                service::v1::ServiceRecord &record);
void validate_service_record (const service::v1::ServiceRecord &record, std::size_t frame_count,
                              std::optional<std::size_t> payload_bytes = std::nullopt);
zlink::message_t encode_service_record_frame (const service::v1::ServiceRecord &record,
                                               std::optional<std::size_t> payload_bytes);

zlink::message_t encode_route_mesh_spot (const spot_message_header_t &route,
                                         const application_payload_t &application,
                                         std::size_t payload_bytes);
zlink::message_t encode_route_mesh_actor (const actor_message_header_t &route,
                                          const application_payload_t &application,
                                          std::size_t payload_bytes);
spot_message_header_t read_route_mesh_spot (const service::v1::ServiceRecord &record);
actor_message_header_t read_route_mesh_actor (const service::v1::ServiceRecord &record);

zlink::message_t encode_actor_join_service_record (
  const actor_join_request_t &request, const application_payload_t *application,
  std::optional<std::size_t> payload_bytes);
actor_join_service_record_t read_actor_join_service_record (
  const service::v1::ActorJoin &record, const zlink::message_t *payload);

zlink::message_t encode_actor_join_service_reply (
  const actor_join_reply_tail_t &result, const application_payload_t *application,
  std::optional<std::size_t> payload_bytes);
std::pair<actor_join_reply_tail_t, std::optional<application_payload_t>>
decode_actor_join_service_reply (std::uint64_t correlation,
                                 std::vector<zlink::message_t> frames);

zlink::message_t encode_bound_session_service_send (
  const bound_session_send_t &send, const application_payload_t &application,
  std::size_t payload_bytes);
bound_session_send_t read_bound_session_send (const service::v1::BoundSessionSend &record);
bound_session_replaced_t read_bound_session_replaced (const service::v1::BoundSessionReplaced &record);

actor_left_command_t read_actor_left (const service::v1::ActorLeft &record);
actor_destroy_command_t read_actor_destroy (const service::v1::ActorDestroy &record);
message_follow_notice_t read_message_follow (const service::v1::MessageFollow &record);

session_relocation_seal_t read_session_relocation_seal (const service::v1::SessionRelocationSeal &record);
session_relocation_sealed_t read_session_relocation_sealed (const service::v1::SessionRelocationSealed &record);
session_relocation_route_t read_session_relocation_route (const service::v1::SessionRelocationRoute &record);

std::vector<std::vector<std::uint8_t>> encode_reply_relay_service_record (
  const reply_relay_t &relay, const application_payload_t *payload);
reply_relay_t read_reply_relay (const service::v1::ReplyRelay &record);
reply_relay_ack_t read_reply_relay_ack (const service::v1::ReplyRelayAck &record);

struct service_control_record_t
{
    service::v1::ServiceRecord record;
};

struct route_mesh_ingress_t
{
    service::v1::ServiceRecord record;
    std::optional<std::pair<command, std::uint64_t>> reply;
};

void read_route_mesh_ingress (std::span<const std::uint8_t> head,
                              std::size_t frames,
                              std::optional<std::size_t> payload_bytes,
                              bool has_reply_token,
                              route_mesh_ingress_t &ingress);

relocation_control_t relocation_service_record (
  const service::v1::ServiceRecord &record, const zlink::message_t *payload = nullptr);
mesh::service_node_descriptor_t
route_mesh_descriptor (const service::v1::ServiceRecord &record,
                       std::vector<std::uint8_t> source_routing_id);
client_server_client_admission_t
client_server_hello (const service::v1::ServiceRecord &record);
client_server_server_admission_t
client_server_descriptor (const service::v1::ServiceRecord &record);
std::vector<std::uint8_t> encode_service_reject (service::v1::RejectReason reason);
liveness_record_t service_liveness (const service::v1::ServiceRecord &record);

} // namespace zlink::framework::runtime::protocol
