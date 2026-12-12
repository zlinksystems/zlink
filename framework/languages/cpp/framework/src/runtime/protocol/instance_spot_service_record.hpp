/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_record_codec.hpp"

#include <limits>
#include <map>
#include <utility>

namespace zlink::framework::runtime::protocol
{
namespace instance_spot_wire
{
namespace pb = ::zlink::framework::service::v1;

inline void write_instance_route (const instance_spot_activation_target_t &target, pb::InstanceRouteV1 &wire)
{
    const auto set_route = [&] (auto &route) {
        route.set_target_node_rid (target.target_node_routing_id.data (),
                                   target.target_node_routing_id.size ());
        route.set_target_node_generation (target.target_node_generation);
        route.set_target_spot_id (target.spot_id);
    };
    if (target.authority_owner_generation != 0) {
        auto &ready = *wire.mutable_case_1 ();
        set_route (ready);
        auto &fence = *ready.mutable_authority ();
        fence.set_object_generation (target.object_generation);
        fence.set_owner_id (target.owner_id);
        fence.set_authority_owner_generation (target.authority_owner_generation);
        fence.set_lease_generation (target.owner_lease_generation);
        fence.set_store_version (target.store_version);
        ready.set_instance_intent (target.instance_intent);
    } else {
        auto &cold = *wire.mutable_case_2 ();
        set_route (cold);
        cold.set_target_mesh_name (target.mesh_name);
        cold.set_stable_type (target.stable_type);
        cold.set_target_descriptor_version (target.descriptor_version);
        cold.set_deadline_unix_ms (target.deadline_unix_ms);
    }
}

inline instance_spot_activation_target_t read_instance_route (const pb::InstanceRouteV1 &wire)
{
    instance_spot_activation_target_t target;
    const auto get_route = [&] (const auto &route) {
        target.target_node_routing_id.assign (route.target_node_rid ().begin (),
                                              route.target_node_rid ().end ());
        target.target_node_generation = route.target_node_generation ();
        target.spot_id = route.target_spot_id ();
    };
    if (wire.has_case_1 ()) {
        const auto &ready = wire.case_1 ();
        get_route (ready);
        const auto &fence = ready.authority ();
        target.object_generation = fence.object_generation ();
        target.owner_id = fence.owner_id ();
        target.authority_owner_generation = fence.authority_owner_generation ();
        target.owner_lease_generation = fence.lease_generation ();
        target.store_version = fence.store_version ();
        target.instance_intent = ready.instance_intent ();
    } else {
        const auto &cold = wire.case_2 ();
        get_route (cold);
        target.mesh_name = cold.target_mesh_name ();
        target.stable_type = cold.stable_type ();
        target.descriptor_version = cold.target_descriptor_version ();
        target.deadline_unix_ms = cold.deadline_unix_ms ();
    }
    return target;
}

template <typename Record>
void write_metadata (const std::optional<std::map<std::string, std::string>> &metadata,
                     Record &record)
{
    if (!metadata)
        return;
    for (const auto &[key, value] : *metadata) {
        auto &entry = *record.mutable_metadata ()->add_items ();
        entry.set_key (key);
        entry.set_value (value);
    }
}

inline std::optional<std::map<std::string, std::string>> read_metadata (
  const pb::MetadataFrame &metadata)
{
    if (metadata.items ().empty ())
        return std::nullopt;
    std::map<std::string, std::string> entries;
    for (const auto &item : metadata.items ())
        entries.emplace (item.key (), item.value ());
    return entries;
}

template <typename Record>
void write_instance_source (const instance_spot_activation_header_t &source, Record &record)
{
    record.set_source_node_generation (source.source_node_generation);
    record.set_source_node_rid (source.source_node_routing_id.data (),
                                source.source_node_routing_id.size ());
    if (source.source_spot_id)
        record.set_source_spot_id (*source.source_spot_id);
}

template <typename Record>
void read_instance_source (const Record &record, instance_spot_activation_header_t &source)
{
    source.source_node_generation = record.source_node_generation ();
    source.source_node_routing_id.assign (record.source_node_rid ().begin (),
                                          record.source_node_rid ().end ());
    if (record.has_source_spot_id ())
        source.source_spot_id = record.source_spot_id ();
}

template <typename Record>
void write_application (Record &record,
                        const std::optional<std::map<std::string, std::string>> &metadata,
                        std::string_view packet_name, std::string_view content_type)
{
    write_metadata (metadata, record);
    auto &descriptor = *record.mutable_payload_descriptor ();
    descriptor.set_packet_name (packet_name);
    descriptor.set_content_type (content_type);
}

inline std::vector<std::uint8_t> serialize (const pb::ServiceRecord &record, std::size_t payload_bytes)
{
    validate_service_record (record, 2, payload_bytes);
    const auto head_size = record.ByteSizeLong ();
    if (head_size > static_cast<std::size_t> (std::numeric_limits<int>::max ()))
        throw service_wire_error_t ("Instance Spot head exceeds protobuf size");
    std::vector<std::uint8_t> head (head_size);
    if (!record.SerializeToArray (head.data (), static_cast<int> (head.size ())))
        throw service_wire_error_t ("cannot serialize Instance Spot head");
    return head;
}
} // namespace instance_spot_wire

inline service::v1::ServiceRecord
make_instance_spot_service_record (const instance_spot_activation_header_t &activation,
                                   const std::optional<std::map<std::string, std::string>> &metadata,
                                   std::string_view packet_name, std::string_view content_type)
{
    using namespace instance_spot_wire;
    pb::ServiceRecord record;
    auto &instance = *record.mutable_instance_spot ();
    write_instance_route (activation.target, *instance.mutable_route ());
    write_instance_source (activation, instance);
    instance.set_operation_kind (activation.request ? pb::INSTANCE_OPERATION_KIND_REQUEST
                                                      : pb::INSTANCE_OPERATION_KIND_SEND);
    if (activation.operation != wire_operation_id_t{}) {
        auto &operation = *instance.mutable_operation ();
        operation.set_high (activation.operation.high);
        operation.set_low (activation.operation.low);
    }
    if (activation.reply_route_id != 0)
        instance.mutable_reply_route ()->set_reply_route_id (activation.reply_route_id);
    write_application (instance, metadata, packet_name, content_type);
    return record;
}

inline std::vector<std::uint8_t>
encode_instance_spot_service_record (const instance_spot_activation_header_t &activation,
                                     const std::optional<std::map<std::string, std::string>> &metadata,
                                     std::string_view packet_name, std::string_view content_type,
                                     std::size_t payload_bytes)
{
    return instance_spot_wire::serialize (
      make_instance_spot_service_record (activation, metadata, packet_name, content_type),
      payload_bytes);
}

inline std::vector<std::uint8_t> encode_instance_spot_follow_service_record (
  const instance_spot_activation_header_t &source, const spot_route_fence_t &target,
  std::uint8_t hop, const std::optional<std::map<std::string, std::string>> &metadata,
  std::string_view packet_name, std::string_view content_type, std::size_t payload_bytes)
{
    using namespace instance_spot_wire;
    pb::ServiceRecord record;
    auto &follow = *record.mutable_instance_spot_follow ();
    write_instance_source (source, follow);
    follow.set_message_follow_hop_count (hop);
    auto &route = *follow.mutable_target_spot ();
    route.set_spot_id (target.spot_id);
    route.set_spot_object_generation (target.object_generation);
    route.set_target_node_rid (target.target_node_routing_id.data (),
                                target.target_node_routing_id.size ());
    route.set_target_node_generation (target.target_node_generation);
    route.set_expected_authority_owner_generation (target.authority_owner_generation);
    route.set_expected_owner_lease_generation (target.owner_lease_generation);
    write_application (follow, metadata, packet_name, content_type);
    return serialize (record, payload_bytes);
}

inline instance_spot_service_record_t
read_instance_spot_service_record (const instance_spot_wire::pb::ServiceRecord &record)
{
    using namespace instance_spot_wire;
    instance_spot_service_record_t result;
    const auto read_application = [&] (const auto &message) {
        read_instance_source (message, result.activation);
        result.metadata = read_metadata (message.metadata ());
        result.activation.has_metadata = result.metadata.has_value ();
        result.packet_name = message.payload_descriptor ().packet_name ();
        result.content_type = message.payload_descriptor ().content_type ();
    };
    if (record.has_instance_spot ()) {
        const auto &instance = record.instance_spot ();
        read_application (instance);
        result.activation.target = read_instance_route (instance.route ());
        result.activation.request = instance.operation_kind () == pb::INSTANCE_OPERATION_KIND_REQUEST;
        result.activation.operation = {instance.operation ().high (), instance.operation ().low ()};
        result.activation.reply_route_id = instance.reply_route ().reply_route_id ();
    } else if (record.has_instance_spot_follow ()) {
        const auto &follow = record.instance_spot_follow ();
        read_application (follow);
        const auto &route = follow.target_spot ();
        result.activation.target = {
          .target_node_routing_id = {route.target_node_rid ().begin (), route.target_node_rid ().end ()},
          .target_node_generation = route.target_node_generation (),
          .spot_id = route.spot_id (),
          .object_generation = route.spot_object_generation (),
          .authority_owner_generation = route.expected_authority_owner_generation (),
          .owner_lease_generation = route.expected_owner_lease_generation ()};
        result.activation.message_follow_hop_count =
          static_cast<std::uint8_t> (follow.message_follow_hop_count ());
    } else {
        throw service_wire_error_t ("expected Instance Spot command");
    }
    return result;
}

} // namespace zlink::framework::runtime::protocol
