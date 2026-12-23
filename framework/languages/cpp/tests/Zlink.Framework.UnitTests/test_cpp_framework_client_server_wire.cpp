/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/record_envelope.hpp"
#include "service-wire-v1.pb.h"

#include "../support/cpp_source_root.hpp"
#include "../support/service_control_fixture.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "service_wire_validator.generated.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <fstream>
#include <iostream>
#include <stdexcept>

#include <nlohmann/json.hpp>

namespace
{
namespace protocol = zlink::framework::runtime::protocol;
namespace wire = protocol::service_wire;
using zlink::framework::test::decode_service_control;

void require (bool condition, const char *reason)
{
    if (!condition)
        throw std::runtime_error (reason);
}

void reject (const wire::pb::ServiceRecord &record, std::size_t payload_size, std::string_view rule)
{
    const auto head = record.SerializeAsString ();
    try {
        wire::pb::ServiceRecord decoded;
        require (protocol::parse_service_record_head (
                   {reinterpret_cast<const std::uint8_t *> (head.data ()), head.size ()}, decoded),
                 "invalid validator test protobuf");
        protocol::validate_service_record (decoded, payload_size);
    }
    catch (const protocol::service_wire_validation_error_t &error) {
        require (error.rule == rule, "wrong validation rule");
        return;
    }
    throw std::runtime_error ("invalid control accepted");
}
void record_envelope_contract (const std::vector<std::uint8_t> &hello)
{
    using protocol::record_kind_t;
    using zlink::message_t;
    using zlink::framework::framework_error_kind_t;
    using zlink::framework::framework_exception_t;
    const auto hello_wire = protocol::encode_control_record (hello);
    require (hello_wire.size () == hello.size () + 5 && hello_wire[0] == 0x01,
             "HELLO lacks the single-part ServiceRecord prefix");
    const std::span hello_parts (&hello_wire, 1);
    const auto control = protocol::decode_record (hello_parts, record_kind_t::service);
    require (std::ranges::equal (protocol::record_octets (control.head), hello)
               && control.payload.empty (),
             "HELLO envelope fields differ");
    const auto absent = decode_service_control (protocol::record_octets (control.head));
    protocol::validate_service_record (absent, 0);

    wire::pb::ServiceRecord present;
    auto &descriptor = *present.mutable_node_send ()->mutable_payload_descriptor ();
    descriptor.set_packet_name ("Payload");
    descriptor.set_content_type ("application/json");
    const auto service_head = present.SerializeAsString ();
    namespace messaging = zlink::framework::runtime::messaging;
    messaging::envelope_header_t header;
    header.kind = messaging::message_kind_t::command;
    header.channel_name = "alpha";
    header.message_name = "Payload";
    const messaging::envelope_codec_t codec;
    const auto channel_head = codec.encode_header (header);
    for (const auto kind : {record_kind_t::service, record_kind_t::channel}) {
        const auto head = kind == record_kind_t::service ? std::as_bytes (std::span (service_head))
                                                         : channel_head.bytes ();
        for (const auto payload : {std::string_view{}, std::string_view ("{}")}) {
            std::array parts{
              protocol::encode_record (kind, head, std::as_bytes (std::span (payload)))};
            const auto view = protocol::decode_record (parts, kind);
            const auto encoded = parts.front ().bytes ();
            require (encoded[0] == static_cast<std::byte> (kind) && encoded[1] == std::byte{0}
                       && encoded[2] == std::byte{0} && encoded[3] == std::byte{0}
                       && encoded[4] == static_cast<std::byte> (head.size ()),
                     "incorrect record prefix bytes");
            require (std::ranges::equal (head, view.head)
                       && std::ranges::equal (std::as_bytes (std::span (payload)), view.payload)
                       && view.head.data () == encoded.data () + 5
                       && view.payload.data () == encoded.data () + 5 + head.size (),
                     "record fields must be exact views into the Core message");
            if (kind == record_kind_t::service) {
                auto decoded = wire::pb::ServiceRecord{};
                require (protocol::parse_service_record_head (protocol::record_octets (view.head),
                                                              decoded),
                         "ServiceRecord head failed to parse");
                protocol::validate_service_record (decoded, view.payload.size ());
            } else {
                require (codec.decode_header (view.head, false).value ().message_name == "Payload",
                         "ChannelHeader head failed to parse");
            }
            auto retained = protocol::take_record_payload (std::move (parts.front ()), view);
            parts.front () = {};
            require (retained.to_string () == payload, "retained payload lost its message owner");
        }
    }

    const auto expect_protocol_error = [] (const auto &parts) {
        try {
            (void) protocol::decode_record (parts);
        }
        catch (const framework_exception_t &error) {
            require (error.kind () == framework_error_kind_t::protocol_error,
                     "incorrect malformed-record error category");
            return;
        }
        throw std::runtime_error ("malformed record was accepted");
    };
    for (const auto &parts : {std::vector<message_t>{}, std::vector<message_t> (3)}) {
        try {
            (void) protocol::encode_record_parts (record_kind_t::channel, parts);
        }
        catch (const framework_exception_t &error) {
            require (error.kind () == framework_error_kind_t::protocol_error,
                     "incorrect invalid logical part count error category");
            continue;
        }
        throw std::runtime_error ("invalid logical part count was accepted");
    }
    expect_protocol_error (std::array{message_t::from ("12345"), message_t{}});
    expect_protocol_error (std::array{message_t::from ("1234")});
    expect_protocol_error (std::array{std::vector<std::uint8_t>{3, 0, 0, 0, 0}});
    expect_protocol_error (std::array{std::vector<std::uint8_t>{1, 0, 0, 1, 0, 0}});
}

} // namespace

int main (int, char **)
{
    try {
        const protocol::client_server_client_admission_t descriptor{"alpha", "none", 1048576};
        const auto hello = protocol::encode_client_server_client_admission (
          protocol::service_command_t::kHello, descriptor);
        record_envelope_contract (hello);
        auto record = decode_service_control (hello);
        require (record.has_hello (), "wrong HELLO command");
        require (record.hello ().wire_major () == wire::CONSTANTS.wireMajor, "wrong HELLO version");
        require (protocol::client_server_hello (record) == descriptor, "wrong HELLO descriptor");
        reject (record, 1, "payload-descriptor-frame");
        record.mutable_hello ()->set_wire_major (1);
        reject (record, 0, "wire-major");

        const protocol::client_server_server_admission_t server{
          "alpha",
          {'s', 'r', 'v'},
          3,
          7,
          100,
          zlink::framework::runtime::mesh::service_node_state_t::serving,
          "none",
          1048576,
          "tcp://127.0.0.1:7002"};
        for (const auto kind :
             {protocol::service_command_t::kAdmit, protocol::service_command_t::kUpdate}) {
            const auto head = protocol::encode_client_server_server_admission (kind, server);
            auto admission = decode_service_control (head);
            require (static_cast<int> (admission.command_case ()) == static_cast<int> (kind),
                     "wrong server descriptor command");
            require (protocol::client_server_descriptor (admission) == server,
                     "wrong server descriptor values");
        }
        const auto rejected = decode_service_control (
          protocol::encode_service_reject (wire::pb::REJECT_REASON_PROTOCOL_VERSION_UNSUPPORTED));
        require (rejected.reject ().reason ()
                   == wire::pb::REJECT_REASON_PROTOCOL_VERSION_UNSUPPORTED,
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
        node.stateful_capabilities = {
          {zlink::framework::service::v1::STATEFUL_OBJECT_KIND_USER_SPOT, "Worker",
           zlink::framework::maintenance_policy_kind_t::snapshot}};
        node.maintenance_wave = "wave";
        for (const auto kind :
             {protocol::service_command_t::kHello, protocol::service_command_t::kAdmit,
              protocol::service_command_t::kUpdate}) {
            const auto mesh_head = protocol::encode_route_mesh_admission (kind, node);
            auto admission = decode_service_control (mesh_head);
            require (static_cast<int> (admission.command_case ()) == static_cast<int> (kind),
                     "wrong RouteMesh admission command");
            require (protocol::route_mesh_descriptor (admission, node.node_routing_id) == node,
                     "wrong RouteMesh descriptor values");
            if (admission.has_hello ()) {
                const auto &extension =
                  admission.hello ().admission ().case_1 ().route_mesh ().extension ();
                require (admission.hello ().wire_major () == 2, "wrong RouteMesh HELLO version");
                require (extension.protocol_capabilities ().items (0) == "framework-service-v15",
                         "wrong RouteMesh capability");
                require (extension.spot_types ().items (0) == "Worker"
                           && extension.stateful_capabilities ().items (0).type () == "Worker",
                         "missing typed RouteMesh capabilities");
                admission.mutable_hello ()->set_wire_major (1);
                reject (admission, 0, "wire-major");
            }
            reject (decode_service_control (mesh_head), 1, "payload-descriptor-frame");
        }

        std::ifstream stream (
          zlink::framework::test::wire_golden ("service-decoder-fixtures-v2.json"));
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
            const auto probe = protocol::service_liveness (decode_service_control (bytes));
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
    return 0;
}
