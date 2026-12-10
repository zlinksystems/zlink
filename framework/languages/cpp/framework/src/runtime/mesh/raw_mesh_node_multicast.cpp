/* SPDX-License-Identifier: Elastic-2.0 */

#include "raw_mesh_node_owner.hpp"

#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/protocol/service_wire_codec.hpp"

#include <service_wire_codec_application.hpp>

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
        namespace wire = protocol::generated::detail;
        wire::logicalMulticast_23_t command;
        command.flags =
          metadata.empty () ? 0 : static_cast<std::uint8_t> (protocol::flag::metadata);
        command.channelName.value = channel_name;
        command.topic.value = topic;
        command.sourceSpotId.value = source_spot_id;
        wire::writer_t header;
        if (wire::encode_head_logicalMulticast_23 (header, command) != wire::error_code::ok)
            throw protocol::service_wire_error_t ("invalid logical multicast header");
        std::vector<zlink::message_t> parts;
        parts.reserve (metadata.empty () ? 2 : 3);
        parts.push_back (detail::backend::materialize_binding_part (std::move (header.data)));
        if (!metadata.empty ())
            parts.push_back (zlink::message_t::from (metadata));
        parts.push_back (protocol::encode_application_payload_message (application_payload));
        return submit_owned_send_result (target_routing_id, parts, {});
    }
    catch (...) {
        return task_t<zlink::submit_result_t> (
          detail::current_exception_result<zlink::submit_result_t> ());
    }
}

} // namespace zlink::framework::runtime::mesh
