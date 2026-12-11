/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/service_record_codec.hpp"
#include "service_wire_validator.generated.hpp"

#include <charconv>
#include <fstream>
#include <iostream>
#include <stdexcept>

#include <nlohmann/json.hpp>

namespace
{
namespace protocol = zlink::framework::runtime::protocol;
namespace wire = protocol::service_wire;

void require (bool condition, const char *reason)
{
    if (!condition)
        throw std::runtime_error (reason);
}

wire::pb::ServiceRecord decode_control (std::span<const std::uint8_t> bytes,
                                        std::size_t frames = 1)
{
    wire::pb::ServiceRecord record;
    require (protocol::parse_service_record_head (bytes, record), "invalid control head");
    protocol::validate_service_record (record, frames);
    return record;
}

void reject (const wire::pb::ServiceRecord &record, std::size_t frames, std::string_view rule)
{
    const auto head = record.SerializeAsString ();
    try {
        (void) decode_control (
          {reinterpret_cast<const std::uint8_t *> (head.data ()), head.size ()}, frames);
    }
    catch (const protocol::service_wire_validation_error_t &error) {
        require (error.rule == rule, "wrong validation rule");
        return;
    }
    throw std::runtime_error ("invalid control accepted");
}
} // namespace

int main ()
{
    try {
        const protocol::client_server_client_admission_t descriptor{"alpha", "none", 1048576};
        const auto hello = protocol::encode_client_server_client_admission (
          protocol::command::hello, descriptor);
        auto record = decode_control (hello);
        require (record.has_hello (), "wrong HELLO command");
        require (record.hello ().wire_major () == wire::CONSTANTS.wireMajor, "wrong HELLO version");
        require (protocol::client_server_hello (record) == descriptor, "wrong HELLO descriptor");
        reject (record, 2, "payload-descriptor-frame");
        record.mutable_hello ()->set_wire_major (1);
        reject (record, 1, "wire-major");

        const protocol::client_server_server_admission_t server{
          "alpha", {'s', 'r', 'v'}, 3, 7, 100,
          zlink::framework::runtime::mesh::service_node_state_t::serving,
          "none", 1048576, "tcp://127.0.0.1:7002"};
        for (const auto kind : {protocol::command::admit, protocol::command::update}) {
            const auto head = protocol::encode_client_server_server_admission (kind, server);
            auto admission = decode_control (head);
            require (static_cast<int> (admission.command_case ()) == static_cast<int> (kind),
                     "wrong server descriptor command");
            require (protocol::client_server_descriptor (admission) == server,
                     "wrong server descriptor values");
        }
        const auto rejected = decode_control (protocol::encode_service_reject (
          wire::pb::REJECT_REASON_PROTOCOL_VERSION_UNSUPPORTED));
        require (rejected.reject ().reason () == wire::pb::REJECT_REASON_PROTOCOL_VERSION_UNSUPPORTED,
                 "wrong REJECT reason");

        namespace mesh = zlink::framework::runtime::mesh;
        mesh::service_node_descriptor_t node;
        node.mesh_name = "alpha";
        node.node_routing_id = {'n', 'o', 'd', 'e'};
        node.lifecycle_generation = 3;
        node.descriptor_revision = 7;
        node.advertised_endpoint = "tcp://127.0.0.1:7002";
        node.channels = {{"jobs", 100}};
        node.spot_types = {"Worker"};
        node.stateful_capabilities = {{mesh::service_stateful_kind_t::user_spot, "Worker",
                                      zlink::framework::maintenance_policy_kind_t::snapshot}};
        node.maintenance_wave = "wave";
        for (const auto kind :
             {protocol::command::hello, protocol::command::admit, protocol::command::update}) {
            const auto mesh_head = protocol::encode_route_mesh_admission (kind, node);
            auto admission = decode_control (mesh_head);
            require (static_cast<int> (admission.command_case ()) == static_cast<int> (kind),
                     "wrong RouteMesh admission command");
            require (protocol::route_mesh_descriptor (admission, node.node_routing_id) == node,
                     "wrong RouteMesh descriptor values");
            if (admission.has_hello ()) {
                const auto &extension = admission.hello ().admission ().case_1 ().route_mesh ().extension ();
                require (admission.hello ().wire_major () == 2, "wrong RouteMesh HELLO version");
                require (extension.protocol_capabilities ().items (0) == "framework-service-v15",
                         "wrong RouteMesh capability");
                require (extension.spot_types ().items (0) == "Worker"
                           && extension.stateful_capabilities ().items (0).type () == "Worker",
                         "missing typed RouteMesh capabilities");
                admission.mutable_hello ()->set_wire_major (1);
                reject (admission, 1, "wire-major");
            }
            reject (decode_control (mesh_head), 2, "payload-descriptor-frame");
        }

        std::ifstream stream (ZLINK_SERVICE_WIRE_GOLDEN_DIR "/service-decoder-fixtures-v2.json");
        const auto fixture = nlohmann::json::parse (stream);
        std::size_t liveness_cases = 0;
        for (const auto &item : fixture.at ("canonical")) {
            const auto name = item.at ("name").get<std::string_view> ();
            if (name != "livenessProbe" && name != "livenessAck")
                continue;
            const auto hex = item.at ("framesHex").at (0).get<std::string_view> ();
            require (hex.size () % 2 == 0, "odd golden hex length");
            std::vector<std::uint8_t> bytes (hex.size () / 2);
            for (std::size_t i = 0; i < bytes.size (); ++i) {
                const auto *begin = hex.data () + i * 2;
                const auto result = std::from_chars (begin, begin + 2, bytes[i], 16);
                require (result.ec == std::errc{} && result.ptr == begin + 2, "invalid golden hex");
            }
            const auto probe = protocol::service_liveness (decode_control (bytes));
            require (protocol::encode_liveness (probe.kind, probe.probe_id) == bytes,
                     "liveness bytes differ from golden");
            ++liveness_cases;
        }
        require (liveness_cases == 2, "missing golden liveness cases");
        auto truncated = hello;
        truncated.pop_back ();
        wire::pb::ServiceRecord incomplete;
        require (!protocol::parse_service_record_head (truncated, incomplete),
                 "truncated HELLO parsed");
        require (!protocol::parse_service_record_head ({}, incomplete), "empty head parsed");
        std::cout << "HELLO, ADMIT, UPDATE, REJECT and two golden liveness records; "
                     "rejected extra frame, v1 major, truncated and empty head\n";
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 1;
    }
}
