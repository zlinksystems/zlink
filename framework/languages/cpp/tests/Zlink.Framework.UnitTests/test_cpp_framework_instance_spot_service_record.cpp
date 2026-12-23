/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/instance_spot_service_record.hpp"
#include "../support/cpp_source_root.hpp"

#include <charconv>
#include <fstream>
#include <iostream>
#include <stdexcept>

#include <nlohmann/json.hpp>

namespace
{
namespace protocol = zlink::framework::runtime::protocol;
namespace wire_message = ::zlink::framework::service::v1;

void require (bool condition, const char *reason)
{
    if (!condition)
        throw std::runtime_error (reason);
}

std::vector<std::uint8_t> from_hex (std::string_view hex)
{
    require (hex.size () % 2 == 0, "odd golden hex length");
    std::vector<std::uint8_t> bytes (hex.size () / 2);
    for (std::size_t index = 0; index < bytes.size (); ++index) {
        const auto *begin = hex.data () + index * 2;
        const auto result = std::from_chars (begin, begin + 2, bytes[index], 16);
        require (result.ec == std::errc{} && result.ptr == begin + 2, "invalid golden hex");
    }
    return bytes;
}

wire_message::ServiceRecord parse (std::span<const std::uint8_t> head, std::size_t payload_bytes)
{
    wire_message::ServiceRecord result;
    require (protocol::parse_service_record_head (head, result), "invalid Instance Spot head");
    protocol::validate_service_record (result, payload_bytes);
    return result;
}

void reject (const wire_message::ServiceRecord &record,
             std::optional<std::size_t> payload_bytes,
             std::string_view rule)
{
    try {
        protocol::validate_service_record (record, payload_bytes);
    }
    catch (const protocol::service_wire_validation_error_t &error) {
        require (error.rule == rule, "unexpected Instance Spot validation rule");
        return;
    }
    throw std::runtime_error ("invalid Instance Spot record accepted");
}

void check_follow_golden ()
{
    std::ifstream stream (zlink::framework::test::wire_golden ("stateful-message-v2.json"));
    const auto fixture = nlohmann::json::parse (stream);
    for (const auto &item : fixture.at ("canonical")) {
        if (item.at ("name") != "instanceSpotFollowWithoutSourceSpot")
            continue;
        const auto &frames = item.at ("framesHex");
        const auto head = from_hex (frames.at (0).get<std::string_view> ());
        const auto payload = from_hex (frames.at (1).get<std::string_view> ());
        const auto read =
          protocol::read_instance_spot_service_record (parse (head, payload.size ()));
        const auto &source = read.activation;
        require (!source.source_spot_id && !source.request && source.reply_route_id == 0
                   && !source.has_metadata && !read.metadata
                   && source.operation == protocol::wire_operation_id_t{},
                 "command 55 added fields that are absent in the golden");
        const auto &target = source.target;
        const protocol::spot_route_fence_t fence{target.spot_id,
                                                 target.object_generation,
                                                 target.target_node_routing_id,
                                                 target.target_node_generation,
                                                 target.authority_owner_generation,
                                                 target.owner_lease_generation};
        const auto encoded = protocol::encode_instance_spot_follow_service_record (
          source, fence, source.message_follow_hop_count, std::nullopt, read.packet_name,
          read.content_type, payload.size ());
        require (encoded == head, "command 55 differs from golden or emits empty metadata");
        return;
    }
    throw std::runtime_error ("missing command 55 golden");
}

void check_instance_shapes ()
{
    protocol::instance_spot_activation_header_t cold{
      .target = {.target_node_routing_id = {'d', 's', 't'},
                 .target_node_generation = 8,
                 .spot_id = "room",
                 .mesh_name = "mesh",
                 .stable_type = "Room",
                 .descriptor_version = "revision",
                 .deadline_unix_ms = 1234},
      .source_node_generation = 9,
      .source_node_routing_id = {'s', 'r', 'c'},
      .source_spot_id = "source",
      .operation = {11, 13}};
    auto ready = cold;
    ready.target = {.target_node_routing_id = {'d', 's', 't'},
                    .target_node_generation = 8,
                    .spot_id = "room",
                    .object_generation = 17,
                    .authority_owner_generation = 19,
                    .owner_id = "owner",
                    .owner_lease_generation = 23,
                    .store_version = "version",
                    .instance_intent = true};
    ready.operation = {};

    for (auto route : {cold, ready}) {
        for (bool request : {false, true}) {
            route.request = request;
            if (request) {
                route.reply_route_id = 29;
                route.operation = cold.operation;
            }
            const auto head = protocol::encode_instance_spot_service_record (
              route, std::map<std::string, std::string>{}, "Ping", "application/json", 2);
            auto record = parse (head, 2);
            require (!record.instance_spot ().has_metadata (), "empty metadata should be absent");
            const auto projected = protocol::read_instance_spot_service_record (record);
            require (projected.activation == route && projected.packet_name == "Ping"
                       && projected.content_type == "application/json" && !projected.metadata,
                     "Instance Spot route projection changed fields");
            if (route.target.authority_owner_generation == 0) {
                record.mutable_instance_spot ()->clear_operation ();
                reject (record, 2, "cold-activation-operation-id-nonzero-for-send-and-request");
            }
        }
    }

    const auto metadata = std::map<std::string, std::string>{{"trace", "abc"}};
    const auto absent_metadata = protocol::encode_instance_spot_service_record (
      cold, std::nullopt, "Ping", "application/json", 2);
    const auto empty_metadata = protocol::encode_instance_spot_service_record (
      cold, std::map<std::string, std::string>{}, "Ping", "application/json", 2);
    require (empty_metadata == absent_metadata, "empty metadata produces the absent wire field");
    const auto with_metadata =
      protocol::encode_instance_spot_service_record (cold, metadata, "Ping", "application/json", 2);
    auto record = parse (with_metadata, 2);
    require (protocol::read_instance_spot_service_record (record).metadata == metadata,
             "nonempty Instance Spot metadata changed");
    auto without_descriptor = record;
    without_descriptor.mutable_instance_spot ()->clear_payload_descriptor ();
    reject (without_descriptor, 2, "payload-descriptor-frame");
    record.mutable_instance_spot ()->mutable_metadata ()->clear_items ();
    reject (record, 2, "metadata-entry-total");
}
} // namespace

int main (int, char **)
{
    try {
        check_follow_golden ();
        check_instance_shapes ();
        std::cout
          << "Instance Spot v2 route shapes, metadata normalization and follow golden passed\n";
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 1;
    }
    return 0;
}
