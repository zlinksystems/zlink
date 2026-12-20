/* SPDX-License-Identifier: Elastic-2.0 */
#include <gtest/gtest.h>
#include "allocation_counter.hpp"
#include "m6b_host_access.hpp"
#include "runtime_failure_fixture.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "service-wire-v1.pb.h"
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>
#include <iostream>
#include <optional>
#include <limits>

namespace
{
namespace fw = zlink::framework;
namespace detail = fw::detail;
namespace msg = fw::runtime::messaging;
using fw::tests::count_allocations;

TEST (ActorHeaderAllocations, BoundSessionSendHeadAllocatesOnlyForProtobufStorage)
{
    namespace protocol = fw::runtime::protocol;
    const auto frame = zlink::message_t::from ("payload");
    const auto application = protocol::application_payload_t::from_parts ({frame.copy ()});
    const auto payload = protocol::encode_service_payload_frame (application);
    for (const auto channel : {std::optional<std::uint8_t>{}, std::optional<std::uint8_t>{255}}) {
        const protocol::bound_session_send_t record{
          {std::string (128, 'a'), 1, {'n'}, 2, 3, 4}, 5, channel};
        fw::service::v1::ServiceRecord expected_record;
        auto &expected_send = *expected_record.mutable_bound_session_send ();
        auto &expected_actor = *expected_send.mutable_actor ();
        expected_actor.set_actor_id (record.actor.actor_id);
        expected_actor.set_actor_object_generation (record.actor.object_generation);
        expected_actor.set_target_node_rid (record.actor.target_node_routing_id.data (),
                                            record.actor.target_node_routing_id.size ());
        expected_actor.set_target_node_generation (record.actor.target_node_generation);
        expected_actor.set_expected_authority_owner_generation (
          record.actor.authority_owner_generation);
        expected_actor.set_expected_owner_lease_generation (record.actor.owner_lease_generation);
        expected_send.set_expected_binding_generation (record.expected_binding_generation);
        if (channel)
            expected_send.set_channel (*channel);
        expected_send.mutable_payload_descriptor ()->set_packet_name (application.packet_name ());
        expected_send.mutable_payload_descriptor ()->set_content_type (application.content_type ());
        const auto expected = expected_record.SerializeAsString ();
        zlink::message_t output;
        (void) protocol::encode_bound_session_service_send (record, application, payload.size ());
        const auto allocations = count_allocations ([&] {
            output =
              protocol::encode_bound_session_service_send (record, application, payload.size ());
        });
        std::cout << "bound Session protobuf head allocations: " << allocations << '\n';
        // 10 = ws2 linux-ninja-release 측정 2회(m66cpp·m66cpp5 job), CI framework-cpp run
        // 49194467158(head 9e874103b0)에서 상한 통과. 근거: service_wire_codec.cpp:1448-1462.
        EXPECT_LE (allocations, 10u);
        EXPECT_EQ (output.to_bytes (),
                   (std::vector<std::uint8_t> (expected.begin (), expected.end ())));
    }
}

TEST (ActorHeaderAllocations, MeshBoundSessionPushDoesNotCopyOrRetainSubmission)
{
    namespace stateful = fw::runtime::stateful;
    namespace host = fw::runtime::host;
    auto builder = fw::test::runtime_failure_builder ();
    builder.stream ("allocation").bind ("udp://127.0.0.1:0");
    fw::serializer_registry_t serializers;
    detail::bind_stream_serializers (builder, serializers);
    auto streams = detail::stream_runtime_t::from (builder);
    auto stream = streams.open_session ("allocation");
    streams.attach_unreliable_receive (stream, {});
    auto owner = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {
        .descriptor = {.mesh_name = "allocation",
                       .node_routing_id = zlink::routing_id_t::from ("session-owner").to_bytes (),
                       .lifecycle_generation = 1,
                       .descriptor_revision = 1,
                       .advertised_endpoint = "tcp://127.0.0.1:0"},
        .runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ()}});
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    fw::dispatch_options_t options;
    options.message_flow (fw::message_flow_log_mode_t::off);
    gateway.set_dispatch (options);
    auto actors = gateway.manager ();
    detail::session_actor_manager_access_t::attach (actors, stream);
    detail::session_actor_manager_access_t::bind_disconnect (
      actors, {}, {},
      std::shared_ptr<stateful::stream_session_registry_t> (owner, &owner->sessions ()));
    const std::string actor_id (209, 'a');
    const auto actor = detail::actor_ref_access_t::make (fw::node_rid_t::from_string ("node"),
                                                         "player", actor_id, 1);
    std::size_t writes = 0;
    streams.attach_transport_writer (
      stream, [&] (const detail::stream_header_t &header, const zlink::message_t &payload) {
          EXPECT_EQ (header.actor_slot (), 11);
          EXPECT_TRUE (header.unreliable);
          if (header.unreliable)
              EXPECT_EQ (header.unreliable->channel, 17);
          EXPECT_FALSE (payload.bytes ().empty ());
          ++writes;
          return fw::task_t<void> (fw::result_t<void>::success ());
      });
    gateway.bind_session_stream (actor_id, stream, fw::stream_codec_t::json, stream.session_id (),
                                 5, actor, 11);
    const auto rid = zlink::routing_id_t::from ("session");
    ASSERT_TRUE (gateway.record_bound_session_route (
      actor, zlink::routing_id_t::from ("session-owner"), rid, 1, 3, 4, 5));
    const auto connection = owner->sessions ().open (rid.to_hex ());
    const auto [binding_error, binding] = owner->sessions ().bind_remote (
      connection, {stateful::object_kind_t::actor, actor_id, 1, 3, "allocation", "node"}, 2, 4, {},
      5);
    ASSERT_EQ (binding_error, stateful::stateful_error_t::none);
    ASSERT_EQ (binding.binding_generation, 5);

    const auto payload = zlink::message_t::from ("{}");
    auto submit = [&] (bool measure) {
        std::string packet_name (120, 'p');
        std::size_t allocations = 0;
        auto delivered = owner->sessions ().submit_outbound (
          actor_id, 1, 5, options, [&] (const auto &matched, auto *reason) {
              std::optional<fw::task_t<void>> result;
              const auto push = [&] {
                  result.emplace (gateway.submit_session_owner_push (
                    matched, std::move (packet_name), fw::stream_codec_t::json, payload, 17,
                    reason));
              };
              if (measure)
                  allocations = count_allocations (push);
              else
                  push ();
              return std::move (*result);
          });
        delivered.result ().value ().value ();
        return allocations;
    };
    (void) submit (false);
    auto state = gateway.weak_state ().lock ();
    // The lane returns the sink through a future. The sink builds and moves an
    // empty-metadata STREAM header into the writer. Both costs follow the STL.
    const auto lane_allocations = count_allocations ([&] {
        const auto sink = state->sync ([&] { return state->bound_session_sinks.at (actor_id); });
        EXPECT_TRUE (sink);
    });
    std::string packet_name (120, 'p');
    std::optional<detail::stream_header_t> writer_header;
    const auto header_allocations = count_allocations ([&] {
        detail::stream_header_t header (
          detail::stream_message_kind_t::send, fw::stream_codec_t::json,
          detail::stream_header_flags_t::none, std::nullopt, std::move (packet_name));
        writer_header.emplace (std::move (header));
    });
    ASSERT_EQ (writer_header->packet_name (), std::string (120, 'p'));
    std::cout << "bound Session gateway lane allocations: " << lane_allocations
              << " STREAM header allocations: " << header_allocations << '\n';
    for (int repeat = 0; repeat != 16; ++repeat) {
        EXPECT_EQ (submit (true), lane_allocations + header_allocations);
        auto call = gateway.actor_context (actor).bound_session ().send (std::string ("push"));
        call.unreliable (17).async ().result ().value ();
    }
    EXPECT_EQ (writes, 33u);
}

TEST (ActorHeaderAllocations, LocalBoundSessionFifoDoesNotCopyTheActorIdIntoItsWork)
{
    auto builder = fw::test::runtime_failure_builder ();
    builder.stream ("allocation").bind ("tcp://127.0.0.1:0");
    fw::serializer_registry_t serializers;
    detail::bind_stream_serializers (builder, serializers);
    auto streams = detail::stream_runtime_t::from (builder);
    auto stream = streams.open_session ("allocation");
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    fw::dispatch_options_t options;
    options.message_flow (fw::message_flow_log_mode_t::off);
    gateway.set_dispatch (std::move (options));
    const std::string actor_id (209, 'a');
    const auto actor = detail::actor_ref_access_t::make (fw::node_rid_t::from_string ("node"),
                                                         "player", actor_id, 1);
    streams.attach_transport_writer (
      stream, [] (const detail::stream_header_t &, const zlink::message_t &) {
          return fw::task_t<void> (fw::result_t<void>::success ());
      });
    gateway.bind_session_stream (actor_id, stream, fw::stream_codec_t::json, stream.session_id (),
                                 1, actor, 1);
    auto call = gateway.actor_context (actor).bound_session ().send (std::string ("push"));
    const auto allocations =
      count_allocations ([&] { call.async ().result ().value (); }, actor_id.size () + 1);
    std::cout << "local bound Session actor-ID-sized allocations: " << allocations << '\n';
    EXPECT_LE (allocations, 6u);
}

TEST (ActorHeaderAllocations, BoundSessionStreamFrameDoesNotAllocateCppStorage)
{
    const detail::stream_header_t header (
      detail::stream_message_kind_t::send, fw::stream_codec_t::raw,
      detail::stream_header_flags_t::none, std::nullopt, "push");
    const auto payload = zlink::message_t::from (std::string (512, 'r'));
    std::optional<zlink::message_t> encoded;
    const auto encode = [&] {
        const auto frame = detail::stream_runtime_t::encode_frame_message (header, payload);
        encoded.emplace (frame.value ());
    };
    encode ();
    EXPECT_EQ (count_allocations (encode), 0u);
    const auto [received, body] = detail::stream_runtime_t::decode_frame (
      fw::runtime::protocol::message_bytes (*encoded), false);
    EXPECT_EQ (received.packet_name (), "push");
    EXPECT_EQ (body.to_string (), payload.to_string ());
}

TEST (ActorHeaderAllocations, BoundSessionIngressKeepsSenderFlowWhenFlowTracingIsOn)
{
    namespace protocol = fw::runtime::protocol;
    namespace mesh = fw::runtime::mesh;
    const auto source = zlink::routing_id_t::from ("node").to_bytes ();
    detail::stream_header_t header (detail::stream_message_kind_t::send, fw::stream_codec_t::raw,
                                    detail::stream_header_flags_t::none, std::nullopt, "push");
    header.with_flow ("01890a5d-ac96-774b-bcce-b302099a8057", fw::flow_origin_t::application);
    const auto frame =
      detail::stream_runtime_t::encode_frame_message (header, zlink::message_t::from ("body"));
    ASSERT_TRUE (frame);
    const auto application = protocol::application_payload_t::from_parts ({frame.value ().copy ()});
    const auto body = protocol::encode_service_payload_frame (application);
    const protocol::bound_session_send_t send{{std::string (9, 'a'), 1, source, 2, 3, 4}, 5, 0};
    const auto head = protocol::encode_bound_session_service_send (send, application, body.size ());
    for (const bool capture_flow : {true, false}) {
        auto record = mesh::service_mailbox_record_t::from_parts (
          "bound-session:actor", mesh::service_mailbox_domain_t::application,
          {head.copy (), body.copy ()}, source, std::nullopt, 2);
        ASSERT_EQ (record.service_header ().kind, protocol::service_command_t::kBoundSessionSend);
        const auto &descriptor =
          record.service_control->record.bound_session_send ().payload_descriptor ();
        auto received = protocol::application_payload_t::from_service_frame (
          descriptor.packet_name (), descriptor.content_type (),
          std::move (record.body_parts ().front ()));
        std::array<std::span<const std::byte>, 2> views{};
        ASSERT_EQ (protocol::decode_application_part_views (received, views), 1u);
        const auto bytes = std::span (
          reinterpret_cast<const std::uint8_t *> (views.front ().data ()), views.front ().size ());
        const auto [decoded, payload] =
          detail::stream_runtime_t::decode_frame_view (bytes, capture_flow);
        EXPECT_EQ (decoded.flow_id ().has_value (), capture_flow);
        if (capture_flow) {
            ASSERT_TRUE (decoded.flow_id ());
            EXPECT_EQ (*decoded.flow_id (), "01890a5d-ac96-774b-bcce-b302099a8057");
        }
        EXPECT_EQ (std::string (reinterpret_cast<const char *> (payload.data ()), payload.size ()),
                   "body");
    }
}

TEST (ActorHeaderAllocations, BoundSessionIngressRejectsPartCountWithoutHeadAllocation)
{
    namespace protocol = fw::runtime::protocol;
    const auto body = zlink::message_t::from ("part");
    const protocol::application_payload_t zero{protocol::framework_multipart_packet_name_text (),
                                               protocol::framework_multipart_content_type_text (),
                                               {0, 0, 0, 0}};
    const auto two = protocol::application_payload_t::from_parts ({body.copy (), body.copy ()});
    // Measure the platform's ::operator new cost of throwing service_wire_error_t:
    // libstdc++'s std::runtime_error allocates its COW string via ::operator new (1),
    // while MSVC's std::runtime_error copies via __std_exception_copy (CRT malloc, 0).
    const auto wire_error_allocations = count_allocations ([&] {
        try {
            throw protocol::service_wire_error_t ("part count mismatch");
        }
        catch (const protocol::service_wire_error_t &) {
        }
    });
    for (const auto *input : {&zero, &two}) {
        const auto raw_frame =
          input == &zero
            ? zlink::message_t::from (std::as_bytes (std::span (input->payload_bytes ())))
            : protocol::encode_service_payload_frame (*input);
        auto received = protocol::application_payload_t::from_service_frame (
          input->packet_name (), input->content_type (), raw_frame.copy ());
        std::array<std::span<const std::byte>, 2> views{};
        std::size_t count = 1;
        bool rejected = false;
        const auto allocations = count_allocations ([&] {
            try {
                count = protocol::decode_application_part_views (received, views);
            }
            catch (const protocol::service_wire_error_t &) {
                rejected = true;
            }
        });
        EXPECT_EQ (allocations, input == &zero ? wire_error_allocations : 0u);
        EXPECT_TRUE (rejected || count != 1u);
    }

    const detail::stream_header_t header (
      detail::stream_message_kind_t::send, fw::stream_codec_t::raw,
      detail::stream_header_flags_t::none, std::nullopt, "push");
    const auto frame = detail::stream_runtime_t::encode_frame_message (header, body);
    ASSERT_TRUE (frame);
    const auto one = protocol::application_payload_t::from_parts ({frame.value ().copy ()});
    const protocol::bound_session_send_t send{{std::string (209, 'a'), 1, {'n'}, 2, 3, 4}, 5, 17};
    const auto payload = protocol::encode_service_payload_frame (one);
    auto received = protocol::application_payload_t::from_service_frame (
      one.packet_name (), one.content_type (), payload.copy ());
    const auto head = protocol::encode_bound_session_service_send (send, one, payload.size ());
    auto mailbox = fw::runtime::mesh::service_mailbox_record_t::from_parts (
      "bound-session:actor", fw::runtime::mesh::service_mailbox_domain_t::application,
      {head.copy (), payload.copy ()}, {'n'}, std::nullopt, 2);
    ASSERT_EQ (mailbox.service_header ().kind, protocol::service_command_t::kBoundSessionSend);
    const auto &wire = mailbox.service_control->record.bound_session_send ();
    std::optional<protocol::bound_session_send_t> decoded;
    const auto head_allocations =
      count_allocations ([&] { decoded.emplace (protocol::read_bound_session_send (wire)); });
    ASSERT_TRUE (decoded);
    EXPECT_GT (head_allocations, 0u);
    std::array<std::span<const std::byte>, 2> views{};
    std::optional<detail::stream_header_t> decoded_frame;
    std::size_t count = 0;
    const auto allocations = count_allocations ([&] {
        count = protocol::decode_application_part_views (received, views);
        if (count == 1) {
            decoded.emplace (protocol::read_bound_session_send (wire));
            const auto bytes =
              std::span (reinterpret_cast<const std::uint8_t *> (views.front ().data ()),
                         views.front ().size ());
            decoded_frame.emplace (
              detail::stream_runtime_t::decode_frame_view (bytes, false).first);
        }
    });
    EXPECT_EQ (count, 1u);
    ASSERT_TRUE (decoded_frame);
    EXPECT_EQ (decoded_frame->packet_name (), "push");
    EXPECT_EQ (allocations, head_allocations);
}

TEST (ActorHeaderAllocations, BoundSessionDispatchRejectsBadPartCountsBeforeOwningTheHead)
{
    namespace host = fw::runtime::host;
    namespace mesh = fw::runtime::mesh;
    namespace protocol = fw::runtime::protocol;
    namespace stateful = fw::runtime::stateful;
    auto owner = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "allocation",
                              .node_routing_id = zlink::routing_id_t::from ("owner").to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0"},
               .runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ()}});
    std::size_t delivered = 0;
    owner->configure_bound_session_operations (
      {.bind =
         [] (const auto &, const auto &, auto, const auto &, const auto &) {
             using result = host::bound_session_bind_operation_result_t;
             return fw::task_t<result> (fw::result_t<result>::success ({}));
         },
       .send =
         [&] (const auto &, const auto &, auto, auto *) {
             ++delivered;
             return fw::task_t<void> (fw::result_t<void>::success ());
         },
       .replaced = [] (const auto &) {},
       .commit_relocation_route = [] (const auto &, const auto &, const auto &) { return true; },
       .prepare_relocation_target_route = [] (const auto &, auto) { return true; }});
    const auto source = zlink::routing_id_t::from ("n").to_bytes ();
    const auto part = zlink::message_t::from ("part");
    const protocol::application_payload_t zero{protocol::framework_multipart_packet_name_text (),
                                               protocol::framework_multipart_content_type_text (),
                                               {0, 0, 0, 0}};
    const auto two = protocol::application_payload_t::from_parts ({part.copy (), part.copy ()});
    const auto dispatch = [&] (std::size_t actor_size,
                               const protocol::application_payload_t &application) {
        const protocol::bound_session_send_t send{
          {std::string (actor_size, 'a'), 1, source, 2, 3, 4}, 5, std::nullopt};
        const auto payload =
          &application == &zero
            ? zlink::message_t::from (std::as_bytes (std::span (application.payload_bytes ())))
            : protocol::encode_service_payload_frame (application);
        const auto head =
          protocol::encode_bound_session_service_send (send, application, payload.size ());
        auto record = mesh::service_mailbox_record_t::from_parts (
          "bound-session:actor", mesh::service_mailbox_domain_t::application,
          {head.copy (), payload.copy ()}, source, std::nullopt, 2);
        EXPECT_EQ (record.service_header ().kind, protocol::service_command_t::kBoundSessionSend);
        bool accepted = true;
        const auto allocations = count_allocations ([&] {
            const auto result =
              host::public_host_runtime_test_access_t::dispatch_bound_session_send (*owner, record)
                .result ();
            accepted = result && result.value ();
        });
        return std::pair{allocations, accepted};
    };
    for (const auto *application : {&zero, &two}) {
        const auto [short_allocations, short_accepted] = dispatch (9, *application);
        const auto [long_allocations, long_accepted] = dispatch (209, *application);
        EXPECT_FALSE (short_accepted);
        EXPECT_FALSE (long_accepted);
        EXPECT_EQ (long_allocations, short_allocations);
    }
    EXPECT_EQ (delivered, 0u);

    const std::string actor_id (209, 'a');
    const auto connection = owner->sessions ().open ("session");
    const auto [error, binding] = owner->sessions ().bind_remote (
      connection, {stateful::object_kind_t::actor, actor_id, 1, 3, "allocation", "n"}, 2, 4, {}, 5);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    ASSERT_EQ (binding.binding_generation, 5);
    const detail::stream_header_t header (
      detail::stream_message_kind_t::send, fw::stream_codec_t::raw,
      detail::stream_header_flags_t::none, std::nullopt, "push");
    const auto frame = detail::stream_runtime_t::encode_frame_message (header, part);
    ASSERT_TRUE (frame);
    const auto one = protocol::application_payload_t::from_parts ({frame.value ().copy ()});
    const auto [allocations, accepted] = dispatch (209, one);
    std::cout << "bound Session dispatch one-part allocations: " << allocations << '\n';
    EXPECT_TRUE (accepted);
    EXPECT_EQ (delivered, 1u);
}

TEST (ActorHeaderAllocations, BoundSessionPushDecodeAllocatesOnlyTheStreamHeader)
{
    namespace mesh = fw::runtime::mesh;
    namespace protocol = fw::runtime::protocol;
    const auto source = zlink::routing_id_t::from ("n").to_bytes ();
    const protocol::bound_session_send_t send{{std::string (209, 'a'), 1, source, 2, 3, 4}, 5, 17};
    // Use a packet name that requires allocation when the STREAM header takes ownership.
    const std::string packet_name (120, 'p');
    const detail::stream_header_t header (
      detail::stream_message_kind_t::send, fw::stream_codec_t::raw,
      detail::stream_header_flags_t::none, std::nullopt, packet_name);
    constexpr std::size_t large_payload = 4096;
    std::size_t decode_allocations[2] = {};
    for (int size_index = 0; size_index != 2; ++size_index) {
        const auto payload = size_index == 0
                               ? zlink::message_t::from ("part")
                               : zlink::message_t::from (std::string (large_payload, 'p'));
        const auto frame = detail::stream_runtime_t::encode_frame_message (header, payload);
        ASSERT_TRUE (frame);
        const auto application =
          protocol::application_payload_t::from_parts ({frame.value ().copy ()});
        const auto service_payload = protocol::encode_service_payload_frame (application);
        const auto head =
          protocol::encode_bound_session_service_send (send, application, service_payload.size ());
        auto record = mesh::service_mailbox_record_t::from_parts (
          "bound-session:actor", mesh::service_mailbox_domain_t::application,
          {head.copy (), service_payload.copy ()}, source, std::nullopt, 2);
        ASSERT_EQ (record.service_header ().kind, protocol::service_command_t::kBoundSessionSend);
        const auto &wire = record.service_control->record.bound_session_send ();
        std::array<std::size_t, 64> sizes{};
        bool accepted = false;
        {
            const fw::tests::process_allocation_scope_t tracking (sizes);
            accepted = record.decode_bound_session_push (wire, false);
        }
        decode_allocations[size_index] = fw::tests::process_allocation_count.load ();
        ASSERT_TRUE (accepted);
        ASSERT_LE (decode_allocations[size_index], sizes.size ());
        EXPECT_TRUE (std::none_of (sizes.begin (), sizes.begin () + decode_allocations[size_index],
                                   [] (std::size_t size) { return size >= large_payload; }));
        const auto *push = record.application.bound_session_push ();
        ASSERT_NE (push, nullptr);
        EXPECT_EQ (push->header.packet_name (), packet_name);
        EXPECT_EQ (push->payload_size, payload.size ());
        ASSERT_GE (record.parts ().back ().size (), payload.size ());
        EXPECT_EQ (push->payload_offset, record.parts ().back ().size () - payload.size ());
    }
    EXPECT_NE (decode_allocations[0], 0u);
    EXPECT_EQ (decode_allocations[0], decode_allocations[1]);
}

msg::envelope_header_t input (bool request, bool metadata)
{
    msg::envelope_header_t header;
    header.kind = request ? msg::message_kind_t::request : msg::message_kind_t::command;
    header.message_name = std::string (128, 'p');
    header.correlation_id = std::string (64, 'c');
    header.flow_id = "01960000-0000-7000-8000-000000000001";
    header.flow_origin = fw::flow_origin_t::application;
    if (metadata)
        header.metadata.emplace (std::string (32, 'k'), std::string (128, 'v'));
    return header;
}

// Baseline uses the same STREAM codec as production, with its former owning
// header construction. It deliberately inherits improvements to that codec.
msg::message_parts_t owning_encode (const msg::envelope_header_t &header, zlink::message_t body)
{
    detail::stream_header_t wire (
      header.kind == msg::message_kind_t::command ? detail::stream_message_kind_t::send
                                                  : detail::stream_message_kind_t::request,
      detail::stream_codec_from_content_type (header.content_type),
      detail::stream_header_flags_t::none,
      header.kind == msg::message_kind_t::command ? std::nullopt : std::make_optional (1ULL),
      header.message_name, detail::stream_metadata_t (header.metadata.values ()));
    if (!header.correlation_id.empty ())
        wire.with_correlation_id (header.correlation_id);
    if (header.flow_id && header.flow_origin)
        wire.with_flow (*header.flow_id, *header.flow_origin);
    detail::stream_runtime_t::propagate_flow (wire);
    auto encoded = detail::stream_runtime_t (nullptr).encode_header (wire);
    return {zlink::message_t::from (encoded.value ()), std::move (body)};
}

TEST (ActorHeaderAllocations, EncoderOwnsOnlyTheFinalPartContainer)
{
    std::optional<msg::message_parts_t> result;
    const auto body = zlink::message_t::from (std::string ("{\"value\":7}"));
    const auto baseline =
      count_allocations ([&] { result.emplace (zlink::message_t{}, body.copy ()); });
    ASSERT_GT (baseline, 0u);
    for (const bool request : {false, true}) {
        for (const bool metadata : {false, true}) {
            const auto header = input (request, metadata);
            const auto expected = owning_encode (header, body.copy ());
            // Warm unrelated runtime initialization before observing new calls.
            result.emplace (detail::encode_actor_packet (header, body.copy ()));
            result.reset ();
            const auto measured = count_allocations (
              [&] { result.emplace (detail::encode_actor_packet (header, body.copy ())); });
            EXPECT_EQ (measured, baseline) << "request=" << request << " metadata=" << metadata;
            ASSERT_EQ (result->size (), 2u);
            EXPECT_EQ ((*result)[0].to_bytes (), expected[0].to_bytes ());
            EXPECT_EQ ((*result)[1].to_string (), body.to_string ());
            EXPECT_EQ (header.message_name, std::string (128, 'p'));
            EXPECT_EQ (header.correlation_id, std::string (64, 'c'));
            EXPECT_EQ (header.metadata.size (), metadata ? 1u : 0u);
            EXPECT_EQ (*header.flow_id, "01960000-0000-7000-8000-000000000001");
            result.reset ();
        }
    }
}

TEST (ActorHeaderAllocations, RequestDecodeDoesNotAllocateAHeaderBuffer)
{
    auto expected = input (true, true);
    expected.channel_name = detail::actor_message_channel_name;
    auto warm = detail::encode_actor_packet (expected, zlink::message_t{});
    fw::runtime::host::receive_record_t record{};
    record.kind = fw::runtime::host::record_kind_t::actor_request;
    auto warm_parts = std::move (warm).take_items ();
    ASSERT_TRUE (fw::runtime::decode_mesh_record_header (record, warm_parts, true));

    std::optional<fw::result_t<std::optional<msg::envelope_header_t>>> result;
    const auto header_size = warm_parts.front ().size ();
    fw::tests::allocation_measurement_t allocations;
    {
        auto parts = detail::encode_actor_packet (expected, zlink::message_t{}).take_items ();
        allocations = fw::tests::measure_allocations (
          [&] { result.emplace (fw::runtime::decode_mesh_record_header (record, parts, true)); });
    }
    std::cout << "actor_request_decode_new=" << allocations.count
              << " largest_new=" << allocations.largest << " header_bytes=" << header_size << '\n';
    // The individual owned fields are smaller than the complete STREAM header.
    EXPECT_LT (allocations.largest, header_size);
    ASSERT_TRUE (*result);
    ASSERT_TRUE (result->value ());
    const auto &decoded = *result->value ();
    EXPECT_EQ (decoded.kind, expected.kind);
    EXPECT_EQ (decoded.channel_name, expected.channel_name);
    EXPECT_EQ (decoded.message_name, expected.message_name);
    EXPECT_EQ (decoded.content_type, expected.content_type);
    EXPECT_EQ (decoded.correlation_id, expected.correlation_id);
    EXPECT_EQ (decoded.metadata, expected.metadata);
    EXPECT_EQ (decoded.flow_id, expected.flow_id);
    EXPECT_EQ (decoded.flow_origin, expected.flow_origin);
}

TEST (ActorHeaderAllocations, RequestDecodePreservesMetadataBoundaries)
{
    // STREAM JSON request with sequence 1, packet name p, and a metadata flag.
    const std::vector<std::uint8_t> prefix{0xf2, 2, 1, 3, 0, 0, 0, 0, 0, 0, 0, 1, 1, 'p'};
    struct invalid_t
    {
        std::vector<std::uint8_t> metadata;
        const char *error;
    };
    const invalid_t cases[]{
      {{0}, "STREAM metadata length is missing"},
      {{0, 2, 0}, "STREAM metadata is incomplete"},
      {{0, 0}, "STREAM metadata count is missing"},
      {{0, 1, 1}, "STREAM metadata key length is missing"},
      {{0, 2, 1, 0}, "STREAM metadata key is incomplete"},
      {{0, 4, 1, 1, 'k', 0}, "STREAM metadata value length is missing"},
      {{0, 5, 1, 1, 'k', 0, 1}, "STREAM metadata value is incomplete"},
      {{0, 2, 0, 0}, "STREAM metadata has trailing bytes"},
    };
    auto decode = [&] (const std::vector<std::uint8_t> &metadata) {
        auto bytes = prefix;
        bytes.insert (bytes.end (), metadata.begin (), metadata.end ());
        return detail::decode_actor_packet_header (
          msg::message_parts_t (zlink::message_t::from (bytes), zlink::message_t{}),
          detail::stream_message_kind_t::request, false);
    };
    for (const auto &[metadata, error] : cases) {
        const auto decoded = decode (metadata);
        ASSERT_FALSE (decoded);
        EXPECT_EQ (decoded.error_kind (), fw::framework_error_kind_t::protocol_error);
        EXPECT_STREQ (decoded.error ()->what (), error);
    }
    const auto duplicate = decode ({0, 13, 2, 1, 'k', 0, 2, 'v', '1', 1, 'k', 0, 2, 'v', '2'});
    ASSERT_TRUE (duplicate);
    EXPECT_EQ (duplicate.value ().metadata.size (), 1u);
    EXPECT_EQ (duplicate.value ().metadata.at ("k"), "v2");
}

TEST (ActorHeaderAllocations, CanonicalRequestHeaderBytes)
{
    msg::envelope_header_t header;
    header.message_name = "p";
    header.correlation_id = "c";
    header.metadata.emplace ("k", "v");
    const auto actual = detail::encode_actor_packet (header, zlink::message_t{});
    // STREAM v2 JSON request: sequence 1, metadata k=v, correlation c.
    const std::vector<std::uint8_t> expected{0xf2, 2,   1, 0x0b, 0, 0, 0,   0, 0, 0,   0, 1,
                                             1,    'p', 0, 6,    1, 1, 'k', 0, 1, 'v', 1, 'c'};
    EXPECT_EQ (actual[0].to_bytes (), expected);
}

TEST (ActorHeaderAllocations, CounterDetectsTheOwningBaseline)
{
    auto header = input (true, true);
    const auto body = zlink::message_t::from (std::string ("{}"));
    std::optional<msg::message_parts_t> result;
    const auto baseline =
      count_allocations ([&] { result.emplace (zlink::message_t{}, body.copy ()); });
    result.reset ();
    const auto legacy =
      count_allocations ([&] { result.emplace (owning_encode (header, body.copy ())); });
    EXPECT_GT (legacy, baseline);
}

TEST (ActorHeaderAllocations, PreservesAmbientAndExplicitFlowSemantics)
{
    const auto body = zlink::message_t::from (std::string ("{}"));
    std::optional<msg::message_parts_t> observed;
    const auto baseline =
      count_allocations ([&] { observed.emplace (zlink::message_t{}, body.copy ()); });
    observed.reset ();
    for (const auto mode :
         {fw::message_flow_log_mode_t::off, fw::message_flow_log_mode_t::normal}) {
        fw::runtime::flow_context_t::scope_t scope (fw::runtime::flow_value_t{
          "01960000-0000-7000-8000-000000000002", fw::flow_origin_t::inbound, mode, std::nullopt});
        for (int variant = 0; variant != 5; ++variant) {
            auto header = input (true, false);
            header.message_name = "short";
            header.correlation_id.clear ();
            if (variant == 0) {
                header.flow_id.reset ();
                header.flow_origin.reset ();
            } else if (variant == 1) {
                header.flow_origin.reset ();
            } else if (variant == 2) {
                header.flow_id.reset ();
            } else if (variant == 3) {
                header.flow_id = "";
            }
            if (variant == 3 && mode == fw::message_flow_log_mode_t::off) {
                EXPECT_THROW (owning_encode (header, body.copy ()), fw::framework_exception_t);
                EXPECT_THROW (detail::encode_actor_packet (header, body.copy ()),
                              fw::framework_exception_t);
                continue;
            }
            const auto expected = owning_encode (header, body.copy ());
            const auto allocations = count_allocations (
              [&] { observed.emplace (detail::encode_actor_packet (header, body.copy ())); });
            EXPECT_EQ (allocations, baseline);
            EXPECT_EQ ((*observed)[0].to_bytes (), expected[0].to_bytes ());
            auto decoded =
              detail::stream_runtime_t::decode_header ((*observed)[0].to_bytes (), true);
            observed.reset ();
            ASSERT_TRUE (decoded);
            if (variant == 4) {
                ASSERT_TRUE (decoded.value ().flow_id ());
                EXPECT_EQ (*decoded.value ().flow_id (), "01960000-0000-7000-8000-000000000001");
            } else if (mode == fw::message_flow_log_mode_t::normal) {
                ASSERT_TRUE (decoded.value ().flow_id ());
                EXPECT_EQ (*decoded.value ().flow_id (), "01960000-0000-7000-8000-000000000002");
            } else {
                EXPECT_FALSE (decoded.value ().flow_id ());
            }
        }
    }
}

TEST (ActorHeaderAllocations, SharedValidationRejectsMalformedFields)
{
    const auto body = zlink::message_t::from (std::string ("{}"));
    for (int variant = 0; variant != 4; ++variant) {
        auto header = input (true, false);
        if (variant == 0)
            header.message_name = std::string (256, 'p');
        else if (variant == 1)
            header.correlation_id = std::string (256, 'c');
        else if (variant == 2)
            header.metadata.emplace ("", "value");
        else
            header.metadata.emplace ("key", std::string (65536, 'v'));
        EXPECT_THROW (owning_encode (header, body.copy ()), fw::framework_exception_t);
        EXPECT_THROW (detail::encode_actor_packet (header, body.copy ()),
                      fw::framework_exception_t);
    }
}

// The pre-change public-accessor body is the timing baseline; both variants
// remain indirect calls so the benchmark cannot inline away that baseline.
void original_accessor_flow (detail::stream_header_t &header)
{
    if (!header.flow_id () && header.kind () != detail::stream_message_kind_t::control) {
        if (const auto &flow = fw::runtime::flow_context_t::current ();
            flow && !flow->flow_id.empty ()
            && fw::runtime::flow_context_t::tracing (flow->diagnostics_mode))
            header.with_flow (flow->flow_id, flow->origin);
    }
}

TEST (ActorHeaderAllocations, OwningFlowAlternatingBenchmark)
{
    if (!std::getenv ("ZLINK_STREAM_FLOW_BENCH"))
        GTEST_SKIP () << "Set ZLINK_STREAM_FLOW_BENCH=1 for public STREAM flow timing";
    std::uint64_t checksum = 0;
    constexpr std::size_t iterations = 1000000;
    for (const bool ambient_off : {false, true}) {
        std::optional<fw::runtime::flow_value_t> ambient;
        if (ambient_off)
            ambient.emplace (fw::runtime::flow_value_t{
              "01960000-0000-7000-8000-000000000002", fw::flow_origin_t::inbound,
              fw::message_flow_log_mode_t::off, std::nullopt});
        fw::runtime::flow_context_t::scope_t scope (std::move (ambient));
        detail::stream_header_t header (detail::stream_message_kind_t::send,
                                        fw::stream_codec_t::json,
                                        detail::stream_header_flags_t::none, std::nullopt, "ping");
        const auto run = [&] (bool legacy, std::size_t count) {
            using propagation_t = void (*) (detail::stream_header_t &);
            propagation_t volatile propagate =
              legacy ? &original_accessor_flow : &detail::stream_runtime_t::propagate_flow;
            const auto start = std::chrono::steady_clock::now ();
            for (std::size_t index = 0; index < count; ++index)
                propagate (header);
            const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds> (
                                   std::chrono::steady_clock::now () - start)
                                   .count ();
            checksum += header.packet_name ().size () + count;
            return static_cast<double> (elapsed) / static_cast<double> (count);
        };
        (void) run (true, 20000);
        (void) run (false, 20000);
        std::array<double, 9> original{}, actual{};
        for (std::size_t pair = 0; pair < original.size (); ++pair) {
            if (pair % 2 == 0) {
                original[pair] = run (true, iterations);
                actual[pair] = run (false, iterations);
            } else {
                actual[pair] = run (false, iterations);
                original[pair] = run (true, iterations);
            }
            std::cout << "stream_flow_pair ambient_off=" << ambient_off << " pair=" << pair
                      << " A_ns=" << original[pair] << " B_ns=" << actual[pair] << '\n';
        }
        std::sort (original.begin (), original.end ());
        std::sort (actual.begin (), actual.end ());
        const auto original_allocations =
          count_allocations ([&] { original_accessor_flow (header); });
        const auto actual_allocations =
          count_allocations ([&] { detail::stream_runtime_t::propagate_flow (header); });
        EXPECT_EQ (original_allocations, 0u);
        EXPECT_EQ (actual_allocations, 0u);
        std::cout << "stream_flow_summary ambient_off=" << ambient_off << " A_ns=" << original[4]
                  << " B_ns=" << actual[4] << " B_over_A=" << actual[4] / original[4]
                  << " A_new=" << original_allocations << " B_new=" << actual_allocations << '\n';
        EXPECT_FALSE (header.flow_id ());
    }
    std::cout << "stream_flow_checksum=" << checksum << '\n';
    EXPECT_NE (checksum, 0u);
}

TEST (ActorHeaderAllocations, AlternatingBenchmark)
{
    if (!std::getenv ("ZLINK_ACTOR_HEADER_BENCH"))
        GTEST_SKIP () << "Set ZLINK_ACTOR_HEADER_BENCH=1 for the alternating microbenchmark";
    const auto body = zlink::message_t::from (std::string ("{\"value\":7}"));
    std::uint64_t checksum = 0;
    constexpr std::size_t iterations = 20000;
    for (unsigned cell = 0; cell != 6; ++cell) {
        const bool short_fields = cell >= 4;
        const bool request = short_fields ? cell == 5 : cell >= 2;
        const bool metadata = !short_fields && cell % 2 != 0;
        auto header = input (request, metadata);
        if (short_fields) {
            header.message_name = "ping";
            header.correlation_id.clear ();
            header.flow_id.reset ();
            header.flow_origin.reset ();
        }
        const auto run = [&] (bool legacy, std::size_t count) {
            const auto start = std::chrono::steady_clock::now ();
            for (std::size_t index = 0; index < count; ++index) {
                const auto parts = legacy ? owning_encode (header, body.copy ())
                                          : detail::encode_actor_packet (header, body.copy ());
                checksum += parts[0].size () + std::to_integer<unsigned> (parts[0].bytes ()[0]);
            }
            return static_cast<double> (std::chrono::duration_cast<std::chrono::nanoseconds> (
                                          std::chrono::steady_clock::now () - start)
                                          .count ())
                   / static_cast<double> (count);
        };
        (void) run (true, 2000);
        (void) run (false, 2000);
        std::array<double, 9> legacy{}, direct{};
        for (std::size_t pair = 0; pair < legacy.size (); ++pair) {
            if (pair % 2 == 0) {
                legacy[pair] = run (true, iterations);
                direct[pair] = run (false, iterations);
            } else {
                direct[pair] = run (false, iterations);
                legacy[pair] = run (true, iterations);
            }
            std::cout << "actor_header_pair request=" << request << " metadata=" << metadata
                      << " short=" << short_fields << " pair=" << pair << " A_ns=" << legacy[pair]
                      << " B_ns=" << direct[pair] << '\n';
        }
        std::sort (legacy.begin (), legacy.end ());
        std::sort (direct.begin (), direct.end ());
        std::optional<msg::message_parts_t> parts;
        const auto a_allocs =
          count_allocations ([&] { parts.emplace (owning_encode (header, body.copy ())); });
        parts.reset ();
        const auto b_allocs = count_allocations (
          [&] { parts.emplace (detail::encode_actor_packet (header, body.copy ())); });
        std::cout << "actor_header_summary request=" << request << " metadata=" << metadata
                  << " short=" << short_fields << " A_ns=" << legacy[4] << " B_ns=" << direct[4]
                  << " B_over_A=" << direct[4] / legacy[4] << " A_new=" << a_allocs
                  << " B_new=" << b_allocs << '\n';
    }
    std::cout << "actor_header_checksum=" << checksum << '\n';
    EXPECT_NE (checksum, 0u);
}
} // namespace

#include "../support/runtime_failure_fixture.hpp"
#include "../support/stream_allocation_baseline.hpp"
#include <future>
#include <thread>

namespace
{
using raw_baseline_t = fw::detail::stream_allocation_test_access_t;

enum class allocation_path_t
{
    reply,
    relay,
    relay_reply
};

template <bool Raw>
class allocation_session_t final
    : public std::conditional_t<Raw, raw_baseline_t::session_t, fw::packet_stream_session_t>
{
  public:
    using packet_t = std::conditional_t<Raw, zlink::message_t, fw::message_t>;
    using stream_type = std::conditional_t<Raw, raw_baseline_t::stream_t, fw::stream_t>;
    allocation_session_t (allocation_path_t path, fw::session_actor_t actor) :
        _path (path), _actor (std::move (actor))
    {
    }
    fw::task_t<void> on_connected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }
    fw::task_t<void> on_packet (stream_type &stream,
                                const fw::session_message_context_t &,
                                const packet_t &payload) override
    {
        if constexpr (!Raw) {
            if (!payload.encoded ())
                throw std::runtime_error ("received packet must remain encoded");
            std::optional<zlink::message_t> first, second;
            const auto copies = count_allocations ([&] {
                first.emplace (detail::message_to_raw (payload, _serializers));
                second.emplace (detail::message_to_raw (payload, _serializers));
            });
            if (copies != 0 || first->data () != second->data ())
                throw std::runtime_error ("encoded forwarding must share native payload storage");
        }
        if (_path == allocation_path_t::reply) {
            co_await stream.reply_packet (payload).async ();
        } else if (_path == allocation_path_t::relay) {
            co_await _actor.relay (payload);
        } else {
            co_await stream.reply_packet (co_await _actor.relay_request (payload).async ())
              .async ();
        }
    }

  private:
    fw::serializer_registry_t _serializers;
    allocation_path_t _path;
    std::conditional_t<Raw, raw_baseline_t::actor_t, fw::session_actor_t> _actor;
};

// Encoded forwarding shares the native payload: its allocations beyond the raw baseline are
// per-packet bookkeeping, the same at every payload size, and none is payload-sized. The raw
// baseline itself differs by standard library, so the contract compares the two variants at
// two payload sizes rather than fixing a count (#55).
TEST (ActorHeaderAllocations, StreamEncodedForwardingCostDoesNotGrowWithPayload)
{
    detail::configure_stream_dispatch_executor ();
    struct executor_guard_t
    {
        ~executor_guard_t () { detail::shutdown_stream_dispatch_executor (); }
    } guard;
    auto builder = fw::test::runtime_failure_builder ();
    builder.stream ("alloc").bind ("tcp://127.0.0.1:0").register_session ("session");
    fw::serializer_registry_t serializers;
    detail::bind_stream_serializers (builder, serializers);
    auto runtime = detail::stream_runtime_t::from (builder);
    auto stream = runtime.open_session ("alloc");
    detail::actor_gateway_runtime_t gateway;
    gateway.bind_serializers (serializers);
    auto actors = gateway.manager ();
    detail::session_actor_manager_access_t::attach (actors, stream);
    auto actor = actors
                   .bind (detail::actor_ref_access_t::make (fw::node_rid_t::from_string ("owner"),
                                                            "type", "actor", 1))
                   .async ()
                   .result ()
                   .value ();
    zlink::message_t body;
    std::size_t writes = 0, relays = 0;
    runtime.attach_transport_writer (
      stream,
      [&] (const detail::stream_header_t &header,
           const zlink::message_t &payload) -> fw::task_t<void> {
          ++writes;
          if (header.codec () != fw::stream_codec_t::raw || payload.size () != body.size ()
              || !std::equal (payload.bytes ().begin (), payload.bytes ().end (),
                              body.bytes ().begin ()))
              throw std::runtime_error ("encoded forwarding changed the packet");
          co_return;
      });
    gateway.on_relay (
      [&] (const fw::actor_ref_t &, fw::actor_context_t, const detail::stream_header_t &,
           const zlink::message_t &payload, std::optional<detail::bound_session_relay_source_t>,
           std::chrono::milliseconds) -> fw::request_task_t<std::optional<zlink::message_t>> {
          ++relays;
          co_await detail::request_admitted_t{};
          co_return std::optional<zlink::message_t> (payload.copy ());
      });
    const detail::stream_header_t header (
      detail::stream_message_kind_t::request, fw::stream_codec_t::raw,
      detail::stream_header_flags_t::has_request_seq, 1, "p", {});
    // Include every continuation thread of the same packet in the existing allocation counter.
    raw_baseline_t::runtime_t raw_runtime (runtime);
    raw_baseline_t::stream_t raw_stream (stream);
    struct sample_t
    {
        std::size_t count = std::numeric_limits<std::size_t>::max ();
        std::array<std::size_t, 256> sizes{};
    };
    const auto measure = [&] (auto &session, auto &dispatch_runtime, auto &dispatch_stream) {
        std::promise<void> done;
        auto ready = done.get_future ();
        fw::result_t<void> result = fw::result_t<void>::success ();
        sample_t sample;
        {
            const fw::tests::process_allocation_scope_t tracking (sample.sizes);
            const auto submitted = dispatch_runtime.dispatch_packet_async (
              session, dispatch_stream, header, body, [&] (const fw::result_t<void> &completed) {
                  result = completed;
                  done.set_value ();
              });
            if (!submitted)
                throw fw::framework_exception_t (submitted.error_kind (),
                                                 submitted.error ()->what ());
            ready.get ();
        }
        sample.count = fw::tests::process_allocation_count.load ();
        if (!result)
            throw fw::framework_exception_t (result.error_kind (), result.error ()->what ());
        return sample;
    };
    // Positive and negative probes prove that the counter detects allocation and the empty path.
    void *probe = nullptr;
    EXPECT_EQ (count_allocations ([&] { probe = ::operator new (64); }), 1u);
    ::operator delete (probe);
    EXPECT_EQ (count_allocations ([] {}), 0u);
    std::array<std::size_t, 1> probe_sizes{};
    {
        const fw::tests::process_allocation_scope_t tracking (probe_sizes);
        probe = ::operator new (64);
    }
    ::operator delete (probe);
    EXPECT_EQ (fw::tests::process_allocation_count.load (), 1u);
    EXPECT_EQ (probe_sizes.front (), 64u);
    {
        const fw::tests::process_allocation_scope_t tracking (probe_sizes);
    }
    EXPECT_EQ (fw::tests::process_allocation_count.load (), 0u);
    const char *names[] = {"receive_reply", "receive_relay", "relay_reply"};
    constexpr std::size_t payload_sizes[] = {64, 4096};
    for (int path = 0; path != 3; ++path) {
        std::ptrdiff_t extra[2] = {};
        for (int size_index = 0; size_index != 2; ++size_index) {
            const auto payload_size = payload_sizes[size_index];
            body = zlink::message_t::from (std::string (payload_size, 'a'));
            allocation_session_t<false> session (static_cast<allocation_path_t> (path), actor);
            allocation_session_t<true> raw_session (static_cast<allocation_path_t> (path), actor);
            for (int warm = 0; warm != 8; ++warm) {
                (void) measure (session, runtime, stream);
                (void) measure (raw_session, raw_runtime, raw_stream);
            }
            // Each packet is one measurement window. Shared diagnostic and executor
            // deques allocate blocks periodically; alternating minimum windows compare
            // both variants without assigning that shared cost to either variant.
            sample_t encoded_sample, raw_sample;
            for (int packet = 0; packet != 32; ++packet) {
                sample_t encoded, raw;
                if (packet % 2 == 0) {
                    raw = measure (raw_session, raw_runtime, raw_stream);
                    encoded = measure (session, runtime, stream);
                } else {
                    encoded = measure (session, runtime, stream);
                    raw = measure (raw_session, raw_runtime, raw_stream);
                }
                if (encoded.count < encoded_sample.count)
                    encoded_sample = encoded;
                if (raw.count < raw_sample.count)
                    raw_sample = raw;
            }
            const auto encoded_minimum = encoded_sample.count;
            const auto raw_minimum = raw_sample.count;
            std::printf (
              "STREAM allocations %s payload=%zu raw=%zu encoded=%zu packets=32 window_packets=1\n",
              names[path], payload_size, raw_minimum, encoded_minimum);
            extra[size_index] = static_cast<std::ptrdiff_t> (encoded_minimum)
                                - static_cast<std::ptrdiff_t> (raw_minimum);
            const auto recorded = encoded_sample.sizes.begin ()
                                  + std::min (encoded_minimum, encoded_sample.sizes.size ());
            const bool payload_sized =
              payload_size > 64
              && std::any_of (encoded_sample.sizes.begin (), recorded,
                              [&] (std::size_t size) { return size >= payload_size; });
            EXPECT_FALSE (payload_sized) << names[path] << " allocated a payload-sized block";
        }
        EXPECT_EQ (extra[0], extra[1])
          << names[path] << " encoded-over-raw allocations grow with payload";
    }
    EXPECT_EQ (writes, 320u);
    EXPECT_EQ (relays, 320u);
}
} // namespace
