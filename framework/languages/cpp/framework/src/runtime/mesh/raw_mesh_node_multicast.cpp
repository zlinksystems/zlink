/* SPDX-License-Identifier: Elastic-2.0 */

#include "raw_mesh_node_owner.hpp"

#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/protocol/service_record_codec.hpp"

#include <array>

namespace zlink::framework::runtime::mesh
{

task_t<zlink::submit_result_t> raw_mesh_node_owner_t::send_logical_multicast (
  const std::vector<std::uint8_t> &target_routing_id,
  const std::string &channel_name,
  const std::string &topic,
  const std::string &source_spot_id,
  const protocol::application_payload_t &application_payload,
  const std::vector<std::uint8_t> &metadata)
{
    try {
        ::zlink::framework::service::v1::ServiceRecord record;
        auto &command = *record.mutable_logical_multicast ();
        command.set_channel_name (channel_name);
        command.set_topic (topic);
        command.set_source_spot_id (source_spot_id);
        auto &descriptor = *command.mutable_payload_descriptor ();
        descriptor.set_packet_name (application_payload.packet_name ());
        descriptor.set_content_type (application_payload.content_type ());
        if (!metadata.empty ()) {
            std::map<std::string, std::string> values;
            if (!detail::mesh_metadata_codec_t::decode (metadata, values))
                throw protocol::service_wire_error_t ("invalid logical multicast metadata");
            for (const auto &[key, value] : values) {
                auto &entry = *command.mutable_metadata ()->add_items ();
                entry.set_key (key);
                entry.set_value (value);
            }
        }
        auto body = protocol::encode_service_payload_frame (application_payload);
        auto head = protocol::encode_service_record_frame (record, body.size ());
        std::array parts{std::move (head), std::move (body)};
        return submit_owned_send_result (target_routing_id, parts, {});
    }
    catch (...) {
        return task_t<zlink::submit_result_t> (
          detail::current_exception_result<zlink::submit_result_t> ());
    }
}

} // namespace zlink::framework::runtime::mesh
