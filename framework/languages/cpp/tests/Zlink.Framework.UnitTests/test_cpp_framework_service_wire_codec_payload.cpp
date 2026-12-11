/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/service_wire_codec_test_support.hpp"

#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/spots/instance_spot_application.hpp"

namespace service_wire_codec_tests
{
namespace messaging = zlink::framework::runtime::messaging;

// Frozen pre-Issue-49 encoder: the final wire, including multipart lengths,
// is the compatibility boundary rather than an encode/decode round trip.
void test_application_payload_wire_bytes ()
{
    for (const auto size : {0u, 1u, 1024u, 4096u}) {
        for (const bool multipart : {false, true}) {
            for (const bool traced : {false, true}) {
                std::vector<std::uint8_t> bytes (size);
                for (std::size_t i = 0; i < bytes.size (); ++i)
                    bytes[i] = static_cast<std::uint8_t> (i);
                if (multipart) {
                    std::vector<std::uint8_t> parts;
                    put_u32 (parts, 3);
                    put_u32 (parts, 3);
                    parts.insert (parts.end (), {'h', 0, 255});
                    put_u32 (parts, 0);
                    put_u32 (parts, size);
                    parts.insert (parts.end (), bytes.begin (), bytes.end ());
                    bytes = std::move (parts);
                }
                protocol::application_payload_t payload{
                  multipart ? protocol::framework_multipart_packet_name : "Packet",
                  multipart ? protocol::framework_multipart_content_type : "application/x-protobuf",
                  bytes};
                if (traced) {
                    payload.flow_id = "019fc5b9-9df3-786b-bb69-d55358f6d48b";
                    payload.flow_origin = zlink::framework::flow_origin_t::application;
                }
                std::vector<std::uint8_t> body;
                put_text8 (body, payload.packet_name ());
                put_text8 (body, payload.content_type ());
                put_u32 (body, static_cast<std::uint32_t> (bytes.size ()));
                body.insert (body.end (), bytes.begin (), bytes.end ());
                if (traced) {
                    put_text8 (body, *payload.flow_id);
                    body.push_back (static_cast<std::uint8_t> (*payload.flow_origin));
                }
                std::vector<std::uint8_t> expected{static_cast<std::uint8_t> (traced ? 2 : 1)};
                put_u32 (expected, static_cast<std::uint32_t> (body.size ()));
                expected.insert (expected.end (), body.begin (), body.end ());
                assert (protocol::encode_application_payload (payload) == expected);
                if (multipart) {
                    auto native = [&] {
                        std::vector<zlink::message_t> parts;
                        parts.push_back (
                          zlink::message_t::from (std::vector<std::uint8_t>{'h', 0, 255}));
                        parts.push_back (zlink::message_t::allocate (0));
                        auto body = zlink::message_t::allocate (size);
                        for (std::size_t i = 0; i < size; ++i)
                            body.data ()[i] = static_cast<std::byte> (i);
                        const auto *body_storage = body.data ();
                        parts.push_back (std::move (body));
                        auto retained = protocol::application_payload_t::from_parts (parts);
                        if (size >= 1024)
                            assert (retained.parts ()->back ().data () == body_storage);
                        return retained;
                    }();
                    native.flow_id = payload.flow_id;
                    native.flow_origin = payload.flow_origin;
                    assert (protocol::encode_application_payload (native) == expected);
                    assert (protocol::application_payload_hwm_bytes (native) == size);
                    auto owned_parts = std::vector<zlink::message_t>{
                      zlink::message_t::from (std::vector<std::uint8_t>{'o', 'w', 'n'})};
                    const auto *owned_storage = owned_parts.front ().data ();
                    auto moved_parts =
                      protocol::application_payload_t::from_parts (std::move (owned_parts));
                    assert (owned_parts.empty ());
                    assert (moved_parts.parts ()->front ().data () == owned_storage);
                    const auto retained_copy = native;
                    assert (retained_copy.parts () != native.parts ());
                    if (size >= 1024)
                        assert (retained_copy.parts ()->back ().data ()
                                == native.parts ()->back ().data ());
                    assert (native == retained_copy);
                    assert (native == payload && payload == native);
                    auto separate_parts =
                      protocol::application_payload_t::from_parts (*native.parts ());
                    separate_parts.flow_id = native.flow_id;
                    separate_parts.flow_origin = native.flow_origin;
                    assert (separate_parts.parts () != native.parts ());
                    assert (native == separate_parts);
                    auto mismatched_parts =
                      protocol::application_payload_t::from_parts (std::vector<zlink::message_t>{
                        zlink::message_t::from (std::string ("different"))});
                    mismatched_parts.flow_id = native.flow_id;
                    mismatched_parts.flow_origin = native.flow_origin;
                    assert (!(native == mismatched_parts));
                    auto changed_metadata = protocol::application_payload_t{
                      native.packet_name () + "!", native.content_type (), payload.payload_bytes (),
                      native.flow_id, native.flow_origin};
                    assert (!(native == changed_metadata));
                    for (const auto length : {std::size_t{0}, std::size_t{3}, std::size_t{7},
                                              payload.payload_bytes ().size () - 1}) {
                        auto truncated = payload;
                        truncated.payload_bytes ().resize (length);
                        assert (!(native == truncated) && !(truncated == native));
                    }
                    auto trailing = payload;
                    trailing.payload_bytes ().push_back (0);
                    assert (!(native == trailing) && !(trailing == native));
                    for (const auto offset : {std::size_t{0}, std::size_t{4}, std::size_t{8}}) {
                        auto corrupted = payload;
                        corrupted.payload_bytes ()[offset] ^= 1;
                        assert (!(native == corrupted) && !(corrupted == native));
                    }
                    auto changed_parts = *native.parts ();
                    changed_parts[0] =
                      zlink::message_t::from (std::vector<std::uint8_t>{'x', 0, 255});
                    auto different = protocol::application_payload_t::from_parts (changed_parts);
                    different.flow_id = native.flow_id;
                    different.flow_origin = native.flow_origin;
                    assert (!(native == different));
                }
            }
        }
    }
}

template <typename Command, typename Route>
static void set_route_fixture_fields (Command &command,
                                      const Route &route,
                                      const protocol::application_payload_t &payload)
{
    command.mutable_operation ()->set_high (route.operation.high);
    command.mutable_operation ()->set_low (route.operation.low);
    command.set_message_follow_hop_count (route.message_follow_hop_count);
    command.mutable_payload_descriptor ()->set_packet_name (payload.packet_name ());
    command.mutable_payload_descriptor ()->set_content_type (payload.content_type ());
}

static std::string actor_route_bytes (const protocol::actor_message_header_t &route,
                                      const protocol::application_payload_t &payload)
{
    zlink::framework::service::v1::ServiceRecord record;
    const auto fields = [&] (auto &command) {
        set_route_fixture_fields (command, route, payload);
        auto &actor = *command.mutable_target_actor ();
        actor.set_actor_id (route.target.actor_id);
        actor.set_actor_object_generation (route.target.object_generation);
        actor.set_target_node_rid (route.target.target_node_routing_id.data (),
                                   route.target.target_node_routing_id.size ());
        actor.set_target_node_generation (route.target.target_node_generation);
        actor.set_expected_authority_owner_generation (route.target.authority_owner_generation);
        actor.set_expected_owner_lease_generation (route.target.owner_lease_generation);
        if (route.source_actor) {
            command.mutable_source_actor ()->set_actor_id (route.source_actor->first);
            command.mutable_source_actor ()->set_generation (route.source_actor->second);
        }
        if (route.bound_session_source) {
            auto &tail = *command.mutable_bound_session_tail ();
            const auto &session = *route.bound_session_source;
            tail.set_source_session_rid (session.session_routing_id.data (),
                                         session.session_routing_id.size ());
            tail.set_source_binding_generation (session.binding_generation);
            tail.set_source_session_sequence (session.session_sequence);
        }
    };
    if (route.correlation) {
        auto &request = *record.mutable_actor_request ();
        request.set_correlation (*route.correlation);
        fields (request);
    } else {
        fields (*record.mutable_actor_send ());
    }
    return record.SerializeAsString ();
}

static std::string spot_route_bytes (const protocol::spot_message_header_t &route,
                                     const protocol::application_payload_t &payload)
{
    zlink::framework::service::v1::ServiceRecord record;
    const auto fields = [&] (auto &command) {
        set_route_fixture_fields (command, route, payload);
        command.set_source_spot_id (route.source_spot_id);
        auto &spot = *command.mutable_target_spot ();
        spot.set_spot_id (route.target.spot_id);
        spot.set_spot_object_generation (route.target.object_generation);
        spot.set_target_node_rid (route.target.target_node_routing_id.data (),
                                  route.target.target_node_routing_id.size ());
        spot.set_target_node_generation (route.target.target_node_generation);
        spot.set_expected_authority_owner_generation (route.target.authority_owner_generation);
        spot.set_expected_owner_lease_generation (route.target.owner_lease_generation);
    };
    if (route.correlation) {
        auto &request = *record.mutable_spot_request ();
        request.set_correlation (*route.correlation);
        fields (request);
    } else {
        fields (*record.mutable_spot_send ());
    }
    return record.SerializeAsString ();
}

static std::string bound_session_send_bytes (const protocol::bound_session_send_t &send,
                                             const protocol::application_payload_t &payload)
{
    zlink::framework::service::v1::ServiceRecord record;
    auto &command = *record.mutable_bound_session_send ();
    command.set_expected_binding_generation (send.expected_binding_generation);
    auto &actor = *command.mutable_actor ();
    actor.set_actor_id (send.actor.actor_id);
    actor.set_actor_object_generation (send.actor.object_generation);
    actor.set_target_node_rid (send.actor.target_node_routing_id.data (),
                               send.actor.target_node_routing_id.size ());
    actor.set_target_node_generation (send.actor.target_node_generation);
    actor.set_expected_authority_owner_generation (send.actor.authority_owner_generation);
    actor.set_expected_owner_lease_generation (send.actor.owner_lease_generation);
    command.mutable_payload_descriptor ()->set_packet_name (payload.packet_name ());
    command.mutable_payload_descriptor ()->set_content_type (payload.content_type ());
    return record.SerializeAsString ();
}

void test_native_service_headers ()
{
    const protocol::application_payload_t inline_payload{"p", "c", {}};
    const auto inline_wire = from_hex ("01000000080170016300000000");
    assert (protocol::encode_application_payload (inline_payload) == inline_wire);
    assert (protocol::encode_application_payload_message (inline_payload).to_bytes ()
            == inline_wire);

    for (const auto &[legacy_correlation, correlation] :
         {std::pair{std::uint64_t{1}, std::uint64_t{1}},
          std::pair{std::uint64_t{UINT64_MAX}, std::uint64_t{INT64_MAX}}}) {
        assert (
          protocol::encode_channel_request_header_message (legacy_correlation, "alpha").to_bytes ()
          == protocol::encode_channel_request_header (legacy_correlation, "alpha"));
        assert (protocol::encode_channel_send_header_message ("alpha").to_bytes ()
                == protocol::encode_channel_send_header ("alpha"));
        const protocol::spot_route_fence_t spot{"spot", 3, {'n'}, 5, 7, 8};
        const protocol::actor_route_fence_t actor{"actor", 3, {'n'}, 5, 7, 8};
        for (const bool request : {false, true}) {
            const std::optional<std::uint64_t> reply_route =
              request ? std::make_optional (correlation) : std::nullopt;
            const protocol::spot_message_header_t spot_route{
              {9, 10}, 0, reply_route, "source", spot};
            assert (protocol::encode_route_mesh_spot (spot_route, inline_payload, 0).to_string ()
                    == spot_route_bytes (spot_route, inline_payload));
            for (const bool has_source : {false, true}) {
                const std::optional<std::pair<std::string, std::uint64_t>> source =
                  has_source
                    ? std::make_optional (std::pair<std::string, std::uint64_t>{"source", 1})
                    : std::nullopt;
                for (const bool bound : {false, true}) {
                    const std::optional<protocol::actor_message_header_t::bound_session_source_t>
                      session =
                        bound
                          ? std::make_optional (
                              protocol::actor_message_header_t::bound_session_source_t{{'s'}, 2, 3})
                          : std::nullopt;
                    const protocol::actor_message_header_t actor_route{{9, 10}, 0,     reply_route,
                                                                       source,  actor, session};
                    assert (protocol::encode_route_mesh_actor (actor_route, inline_payload, 0)
                              .to_string ()
                            == actor_route_bytes (actor_route, inline_payload));
                }
            }
        }
        assert (
          protocol::encode_bound_session_service_send ({actor, 1}, inline_payload, 0).to_string ()
          == bound_session_send_bytes ({actor, 1}, inline_payload));
    }
    const protocol::spot_route_fence_t spot{"spot", 3, {'n'}, 5, 7, 8};
    const protocol::actor_route_fence_t actor{"actor", 3, {'n'}, 5, 7, 8};
    for (const auto invalid : {std::uint64_t{INT64_MAX} + 1, std::uint64_t{UINT64_MAX}}) {
        const protocol::spot_message_header_t spot_request{{9, 10}, 0, invalid, "source", spot};
        const protocol::actor_message_header_t actor_request{{9, 10},      0,     invalid,
                                                             std::nullopt, actor, std::nullopt};
        expect_wire_rejection (
          [&] { return protocol::encode_route_mesh_spot (spot_request, inline_payload, 0); },
          "nonzero-u64");
        expect_wire_rejection (
          [&] { return protocol::encode_route_mesh_actor (actor_request, inline_payload, 0); },
          "nonzero-u64");
        expect_wire_rejection (
          [&] {
              const auto head =
                zlink::message_t::from (spot_route_bytes (spot_request, inline_payload));
              return read_ingress_head (protocol::message_bytes (head), 2, true, 0);
          },
          "nonzero-u64");
        expect_wire_rejection (
          [&] {
              const auto head =
                zlink::message_t::from (actor_route_bytes (actor_request, inline_payload));
              return read_ingress_head (protocol::message_bytes (head), 2, true, 0);
          },
          "nonzero-u64");
    }
    bool rejected = false;
    try {
        (void) protocol::encode_node_request_header_message (0);
    }
    catch (const protocol::service_wire_error_t &) {
        rejected = true;
    }
    assert (rejected);
}

void test_native_service_wire_length_boundaries_and_goldens ()
{
    using protocol::command;
    const auto assert_native_and_vector = [] (zlink::message_t native,
                                              const std::vector<std::uint8_t> &vector,
                                              const std::vector<std::uint8_t> &expected) {
        assert (native.to_bytes () == expected);
        assert (vector == expected);
    };
    const auto assert_rejected = [] (auto &&encode) {
        bool rejected = false;
        try {
            (void) encode ();
        }
        catch (const protocol::service_wire_error_t &) {
            rejected = true;
        }
        assert (rejected);
    };
    const auto prefix = [] (std::vector<std::uint8_t> &out, std::uint8_t kind,
                            std::uint8_t flags = 0) {
        out.insert (out.end (), {0x5a, 0x4d, 0x01, kind, flags});
    };
    const auto repeated = [] (std::size_t size, char value) { return std::string (size, value); };

    // Channel name, source/target SpotId and source/target Actor ID are text8.
    const auto name255 = repeated (255, 'c');
    {
        std::vector<std::uint8_t> request;
        prefix (request, static_cast<std::uint8_t> (command::channelRequest));
        put_u64 (request, 9);
        put_text8 (request, name255);
        assert_native_and_vector (protocol::encode_channel_request_header_message (9, name255),
                                  protocol::encode_channel_request_header (9, name255), request);
        std::vector<std::uint8_t> send;
        prefix (send, static_cast<std::uint8_t> (command::channelSend));
        put_text8 (send, name255);
        assert_native_and_vector (protocol::encode_channel_send_header_message (name255),
                                  protocol::encode_channel_send_header (name255), send);
        const auto name256 = repeated (256, 'c');
        assert_rejected (
          [&] { return protocol::encode_channel_request_header_message (9, name256); });
        assert_rejected ([&] { return protocol::encode_channel_send_header_message (name256); });
    }

    const protocol::wire_operation_id_t operation{1, 2};
    const auto rid = std::vector<std::uint8_t>{'r'};
    const auto spot_target = [&] (std::string id, std::vector<std::uint8_t> target_rid) {
        return protocol::spot_route_fence_t{std::move (id), 3, std::move (target_rid), 4, 5, 6};
    };
    const auto actor_target = [&] (std::string id, std::vector<std::uint8_t> target_rid) {
        return protocol::actor_route_fence_t{std::move (id), 3, std::move (target_rid), 4, 5, 6};
    };
    const protocol::application_payload_t route_payload{"p", "c", {0x11, 0x22}};
    const std::vector<std::uint8_t> rid255 (255, 0x71);
    const auto check_spot = [&] (const protocol::spot_message_header_t &route) {
        assert (protocol::encode_route_mesh_spot (route, route_payload, 2).to_string ()
                == spot_route_bytes (route, route_payload));
    };
    const auto check_actor = [&] (const protocol::actor_message_header_t &route) {
        assert (protocol::encode_route_mesh_actor (route, route_payload, 2).to_string ()
                == actor_route_bytes (route, route_payload));
    };
    for (const auto correlation :
         {std::optional<std::uint64_t>{}, std::optional<std::uint64_t>{7}}) {
        auto spot = protocol::spot_message_header_t{operation, 0, correlation, name255,
                                                    spot_target ("target", rid)};
        check_spot (spot);
        spot.source_spot_id.push_back ('s');
        assert_rejected ([&] { return protocol::encode_route_mesh_spot (spot, route_payload, 2); });
        spot.source_spot_id = "source";
        spot.target.spot_id = name255;
        check_spot (spot);
        spot.target.spot_id.push_back ('s');
        assert_rejected ([&] { return protocol::encode_route_mesh_spot (spot, route_payload, 2); });
        spot.target = spot_target ("target", rid255);
        check_spot (spot);
        spot.target.target_node_routing_id.push_back (0x71);
        assert_rejected ([&] { return protocol::encode_route_mesh_spot (spot, route_payload, 2); });

        auto actor = protocol::actor_message_header_t{
          operation, 0, correlation, std::pair{name255, 8ULL}, actor_target ("target", rid)};
        check_actor (actor);
        actor.source_actor->first.push_back ('a');
        assert_rejected (
          [&] { return protocol::encode_route_mesh_actor (actor, route_payload, 2); });
        actor.source_actor = std::pair{std::string ("source"), 8ULL};
        actor.target.actor_id = name255;
        check_actor (actor);
        actor.target.actor_id.push_back ('a');
        assert_rejected (
          [&] { return protocol::encode_route_mesh_actor (actor, route_payload, 2); });
        actor.source_actor.reset ();
        actor.target = actor_target ("target", rid255);
        check_actor (actor);
        actor.target.target_node_routing_id.push_back (0x71);
        assert_rejected (
          [&] { return protocol::encode_route_mesh_actor (actor, route_payload, 2); });
    }
    const auto session_rid_limit = std::min<std::size_t> (255, protocol::ridBytes);
    auto bound_actor = protocol::actor_message_header_t{
      operation,
      0,
      {},
      {},
      actor_target ("target", rid),
      protocol::actor_message_header_t::bound_session_source_t{
        std::vector<std::uint8_t> (session_rid_limit, 0x72), 9, 10}};
    check_actor (bound_actor);
    bound_actor.bound_session_source->session_routing_id.push_back (0x72);
    assert_rejected (
      [&] { return protocol::encode_route_mesh_actor (bound_actor, route_payload, 2); });

    auto owner_route = actor_target ("target", rid255);
    const protocol::application_payload_t bound_payload{"p", "c", {0x11, 0x22}};
    assert (
      protocol::encode_bound_session_service_send ({owner_route, 9}, bound_payload, 2).to_string ()
      == bound_session_send_bytes ({owner_route, 9}, bound_payload));
    owner_route.target_node_routing_id.push_back (0x71);
    assert_rejected ([&] {
        return protocol::encode_bound_session_service_send ({owner_route, 9}, bound_payload, 2);
    });

    // The send helper has no unit-test seam. Mirror its header/[metadata]/application part
    // assembly using the native part constructors and assert the exact part order and bytes.
    const protocol::application_payload_t send_payload{"p", "c", {0x11, 0x22}};
    const auto application_expected = from_hex ("010000000a01700163000000021122");
    std::vector<std::uint8_t> send_header_expected;
    prefix (send_header_expected, static_cast<std::uint8_t> (command::channelSend));
    put_text8 (send_header_expected, "c");
    for (const auto metadata_size :
         {std::size_t{1}, std::size_t{255}, std::size_t{256}, std::size_t{4096}}) {
        std::vector<std::uint8_t> metadata (metadata_size);
        for (std::size_t index = 0; index < metadata.size (); ++index)
            metadata[index] = static_cast<std::uint8_t> (index);
        const auto expected_metadata = metadata;
        const auto native_header = protocol::encode_channel_send_header_message ("c");
        const auto vector_header = protocol::encode_channel_send_header ("c");
        const auto native_application = protocol::encode_application_payload_message (send_payload);
        const auto vector_application = protocol::encode_application_payload (send_payload);
        assert (native_header.to_bytes () == send_header_expected
                && vector_header == send_header_expected);
        assert (native_application.to_bytes () == application_expected
                && vector_application == application_expected);
        std::vector<zlink::message_t> native_parts;
        native_parts.push_back (native_header);
        native_parts.push_back (
          zlink::framework::detail::backend::materialize_binding_part (std::move (metadata)));
        native_parts.push_back (native_application);
        assert (native_parts.size () == 3);
        assert (native_parts[0].to_bytes () == send_header_expected);
        assert (native_parts[1].to_bytes () == expected_metadata);
        assert (native_parts[2].to_bytes () == application_expected);
    }
    {
        const auto native_header = protocol::encode_channel_send_header_message ("c");
        const auto native_application = protocol::encode_application_payload_message (send_payload);
        std::vector<zlink::message_t> without_metadata{native_header, native_application};
        std::vector<zlink::message_t> with_empty_metadata{
          native_header,
          zlink::framework::detail::backend::materialize_binding_part (std::vector<std::uint8_t>{}),
          native_application};
        assert (without_metadata.size () == 2 && with_empty_metadata.size () == 3);
        assert (without_metadata[0].to_bytes () == send_header_expected
                && without_metadata[1].to_bytes () == application_expected);
        assert (with_empty_metadata[0].to_bytes () == send_header_expected
                && with_empty_metadata[1].to_bytes ().empty ()
                && with_empty_metadata[2].to_bytes () == application_expected);
    }

    // Flow version 2 inline and multipart envelopes have test-authored golden bytes.
    const std::string flow_id = "019fc5b9-9df3-786b-bb69-d55358f6d48b";
    const auto traced_inline = protocol::application_payload_t{
      "p", "c", {0xaa}, flow_id, zlink::framework::flow_origin_t::application};
    std::vector<std::uint8_t> inline_golden{2};
    put_u32 (inline_golden, 2 + 2 + 4 + 1 + 1 + flow_id.size () + 1);
    put_text8 (inline_golden, "p");
    put_text8 (inline_golden, "c");
    put_u32 (inline_golden, 1);
    inline_golden.push_back (0xaa);
    put_text8 (inline_golden, flow_id);
    inline_golden.push_back (3);
    assert_native_and_vector (protocol::encode_application_payload_message (traced_inline),
                              protocol::encode_application_payload (traced_inline), inline_golden);

    protocol::application_payload_t::multipart_t payload_parts;
    payload_parts.push_back (zlink::message_t::from (std::vector<std::uint8_t>{0x10, 0x20}));
    payload_parts.push_back (zlink::message_t::from (std::vector<std::uint8_t>{0x30}));
    const auto traced_multipart = protocol::application_payload_t::from_parts (payload_parts);
    auto traced_multipart_with_flow = protocol::application_payload_t{
      "p", "c",
      protocol::decode_application_payload (protocol::encode_application_payload (traced_multipart))
        .payload_bytes ()};
    traced_multipart_with_flow.flow_id = flow_id;
    traced_multipart_with_flow.flow_origin = zlink::framework::flow_origin_t::application;
    std::vector<std::uint8_t> multipart_golden{2};
    put_u32 (multipart_golden, 2 + 2 + 4 + 15 + 1 + flow_id.size () + 1);
    put_text8 (multipart_golden, "p");
    put_text8 (multipart_golden, "c");
    put_u32 (multipart_golden, 15);
    put_u32 (multipart_golden, 2);
    put_u32 (multipart_golden, 2);
    multipart_golden.insert (multipart_golden.end (), {0x10, 0x20});
    put_u32 (multipart_golden, 1);
    multipart_golden.push_back (0x30);
    put_text8 (multipart_golden, flow_id);
    multipart_golden.push_back (3);
    assert_native_and_vector (
      protocol::encode_application_payload_message (traced_multipart_with_flow),
      protocol::encode_application_payload (traced_multipart_with_flow), multipart_golden);
}

void test_instance_spot_application_envelope ()
{
    using messaging::message_kind_t;
    const std::string name = "$zlink.admission-queue.enqueue";
    const std::string flow = "018f0ca4-7e70-7c01-bba2-d41c203c1654";
    const std::vector<std::uint8_t> json{'{', '}'};
    const auto frame = messaging::encode_instance_spot_application (
      {.kind = message_kind_t::request,
       .channel_name = "unrelated-channel",
       .message_name = name,
       .content_type = "application/json",
       .flow_id = messaging::header_text_t (flow),
       .flow_origin = zlink::framework::flow_origin_t::application},
      zlink::message_t::from (json));
    assert (frame.packet_name () == protocol::framework_multipart_packet_name);
    const auto bytes = protocol::encode_application_payload (frame);
    assert (bytes.front () == 1);
    const auto request = messaging::decode_instance_spot_application (
      protocol::decode_application_payload (bytes), message_kind_t::request, true);
    assert (request);
    assert (request.value ().header.message_name == name);
    assert (request.value ().header.channel_name == "unrelated-channel");
    assert (request.value ().header.content_type == "application/json");
    assert (request.value ().header.flow_id && *request.value ().header.flow_id == flow);
    assert (request.value ().header.flow_origin == zlink::framework::flow_origin_t::application);
    assert (request.value ().body.to_bytes () == json);

    const zlink::framework::detail::channel_reply_writer_t replies;
    const auto reply = messaging::encode_instance_spot_application (
      replies.create_reply_header (message_kind_t::response, {}, request.value ().header),
      zlink::message_t::from (json));
    const auto decoded_reply = messaging::decode_instance_spot_application (
      protocol::decode_application_payload (protocol::encode_application_payload (reply)),
      message_kind_t::response);
    assert (decoded_reply && decoded_reply.value ().header.message_name == name + ".reply");
    assert (decoded_reply.value ().body.to_bytes () == json);
    assert (!messaging::decode_instance_spot_application (reply, message_kind_t::request));

    protocol::application_payload_t::multipart_t missing_body;
    missing_body.push_back (messaging::envelope_codec_t{}.encode_header (request.value ().header));
    assert (!messaging::decode_instance_spot_application (
      protocol::application_payload_t::from_parts (std::move (missing_body)),
      message_kind_t::request));
    const auto recovered = messaging::decode_instance_spot_application (
      {name, "application/json", json}, message_kind_t::request);
    assert (recovered && recovered.value ().header.message_name == name);
    assert (recovered.value ().body.to_bytes () == json);
}

// Existing codec accessors expose both container and native payload identity.
void test_moved_multipart_ownership ()
{
    protocol::application_payload_t::multipart_t parts;
    parts.push_back (zlink::message_t::from (std::vector<std::uint8_t> (1024, 0xa5)));
    parts.push_back (zlink::message_t::from (std::vector<std::uint8_t> (2048, 0x5a)));
    const auto *items = parts.data ();
    const auto *first = parts[0].data ();
    const auto *second = parts[1].data ();
    const auto first_refs = parts[0].ref_count ();
    auto payload = protocol::application_payload_t::from_parts (std::move (parts));
    assert (parts.empty ());
    assert (payload.parts ()->data () == items);
    assert ((*payload.parts ())[0].data () == first);
    assert ((*payload.parts ())[1].data () == second);
    assert ((*payload.parts ())[0].ref_count () == first_refs);
    // A retained payload has its own list and shares only the binding storage.
    // A shared multipart wrapper fails this assertion.
    auto retained = payload;
    assert (retained.parts () != payload.parts ());
    assert (retained.parts ()->data () != items);
    assert ((*retained.parts ())[0].data () == first);
    payload = {};
    assert ((*retained.parts ())[0].to_bytes () == std::vector<std::uint8_t> (1024, 0xa5));
}

// Round 3 baseline: retain an in-flight multipart payload after its source
// messages have gone away, and compare every byte with the original wire
// layout. Include empty parts and both small-message and heap storage sizes.
void test_retained_multipart_wire_bytes ()
{
    for (const auto count : {1u, 2u, 7u}) {
        for (const auto size : {0u, 1u, 32u, 1024u, 4096u}) {
            std::vector<std::uint8_t> frozen_parts;
            put_u32 (frozen_parts, count);
            auto retained = [&] {
                std::vector<zlink::message_t> parts;
                for (std::size_t part = 0; part < count; ++part) {
                    const auto length = part % 2 == 0 ? size : 0;
                    std::vector<std::uint8_t> bytes (length);
                    for (std::size_t i = 0; i < length; ++i)
                        bytes[i] = static_cast<std::uint8_t> (i + 17 * part);
                    put_u32 (frozen_parts, length);
                    frozen_parts.insert (frozen_parts.end (), bytes.begin (), bytes.end ());
                    parts.push_back (zlink::message_t::from (bytes));
                }
                return protocol::application_payload_t::from_parts (parts);
            }();
            std::vector<std::uint8_t> frozen_body;
            put_text8 (frozen_body, "ZLinkFrameworkMultipart");
            put_text8 (frozen_body, "application/x-zlink-multipart");
            put_u32 (frozen_body, frozen_parts.size ());
            frozen_body.insert (frozen_body.end (), frozen_parts.begin (), frozen_parts.end ());
            std::vector<std::uint8_t> expected{1};
            put_u32 (expected, frozen_body.size ());
            expected.insert (expected.end (), frozen_body.begin (), frozen_body.end ());
            const auto request = protocol::encode_node_request_header (0x0102030405060708);
            const auto reply = protocol::encode_route_mesh_reply (
              protocol::command::boundSessionClose, {0x0102030405060708, 0, 0});
            const auto send = protocol::encode_node_send_header ();
            assert (request == from_hex ("5a4d0111000102030405060708"));
            assert (reply == from_hex ("a2011008888e98a8c0e0808101100122024200"));
            assert (zlink::framework::detail::backend::materialize_binding_part (reply).to_bytes ()
                    == reply);
            assert (send == from_hex ("5a4d011000"));
            assert (protocol::encode_node_request_header_message (0x0102030405060708).to_bytes ()
                    == request);
            const auto projected = std::get<protocol::reply_header_t> (
              project_reply (protocol::command::boundSessionClose, 0x0102030405060708, reply)
                .value);
            assert (projected.correlation == 0x0102030405060708);
            assert (projected.terminal_result == 0);
            assert (projected.failure_code == 0);
            assert (
              protocol::encode_route_mesh_reply (protocol::command::boundSessionClose, projected)
              == reply);
            assert (protocol::encode_node_send_header_message ().to_bytes () == send);
            const auto native_payload = protocol::encode_application_payload_message (retained);
            assert (native_payload.to_bytes () == expected);
            for (const auto &head : {request, reply, send}) {
                const std::vector<std::vector<std::uint8_t>> expected_wire{head, expected};
                std::vector<std::vector<std::uint8_t>> actual_wire{head,
                                                                   native_payload.to_bytes ()};
                assert (actual_wire == expected_wire);
                actual_wire[1].back () ^= 1;
                assert (actual_wire != expected_wire);
            }
            const auto in_flight = retained;
            assert (protocol::encode_application_payload (retained) == expected);
            assert (protocol::encode_application_payload (in_flight) == expected);
        }
    }
}
} // namespace service_wire_codec_tests
