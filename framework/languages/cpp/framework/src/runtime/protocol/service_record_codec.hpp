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
relocation_control_t relocation_service_record (
  const service::v1::ServiceRecord &record, std::span<const std::uint8_t> payload = {});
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
