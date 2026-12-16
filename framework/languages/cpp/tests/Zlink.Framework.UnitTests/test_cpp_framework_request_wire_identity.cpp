/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "../support/actor_authority_fixture.hpp"

#include <zlink/framework/detail/binary_text_codec.hpp>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <memory>
#include <string>

namespace
{
namespace fw = zlink::framework;
namespace messaging = fw::runtime::messaging;
namespace protocol = fw::runtime::protocol;

messaging::envelope_header_t request_header (int scenario)
{
    messaging::envelope_header_t header;
    header.kind = messaging::message_kind_t::request;
    header.channel_name = scenario == 1 ? "b\\\"ench" : "bench";
    header.message_name = "BenchPayload";
    header.content_type = "application/x-protobuf";
    header.correlation_id = "123abc";
    header.deadline = "2026-11-07T12:34:56Z";
    if (scenario == 2)
        header.metadata = {{"escape\n", "v\\\"\t"}, {"utf8", "한글"}};
    if (scenario == 3) {
        header.flow_id = "019a55d5-0000-7000-8000-000000000001";
        header.flow_origin = fw::flow_origin_t::application;
    }
    if (scenario == 4) {
        header.topic = "topic";
        header.source = "source";
    }
    if (scenario == 5)
        header.deadline.reset ();
    return header;
}

fw::encoded_payload_t request_payload ()
{
    // BenchPayload { bytes body = 1; }: protobuf tag and length, then the 1 KiB body.
    std::string body ("\x0a\x80\x08", 3);
    body.append (1024, '\xab');
    return fw::encoded_payload_t::from_string (body);
}

messaging::message_parts_t encode_request (messaging::envelope_header_t header, bool service)
{
    auto type = std::make_shared<const fw::detail::request_type_plan_t> (
      fw::detail::make_request_type_plan (header.message_name, header.content_type));
    auto channel_fields = std::make_shared<const std::string> (
      messaging::encode_request_channel_header_fields (header.channel_name));
    messaging::client_call_codec_t codec;
    return service
             ? codec.encode_service_payload_parts (std::move (header), request_payload (),
                                                   std::move (type), std::move (channel_fields))
             : codec.encode_payload_parts (std::move (header), request_payload (), std::move (type),
                                           std::move (channel_fields));
}

class RequestWireIdentity : public testing::TestWithParam<int>
{
};

TEST_P (RequestWireIdentity, ServiceAndRoutePreserveHeaderAndBody)
{
    const auto scenario = GetParam ();
    const auto expected_header = request_header (scenario);
    // ChannelHeader fixtures encoded from channel-header-v1.proto independently of the request codec.
    constexpr std::array<std::string_view, 6> canonical{
      "0801120562656e63681a0c42656e63685061796c6f616422166170706c69636174696f6e2f782d70726f746f6275"
      "662a063132336162633214323032362d31312d30375431323a33343a35365a",
      "08011207625c22656e63681a0c42656e63685061796c6f616422166170706c69636174696f6e2f782d70726f746f"
      "6275662a063132336162633214323032362d31312d30375431323a33343a35365a",
      "0801120562656e63681a0c42656e63685061796c6f616422166170706c69636174696f6e2f782d70726f746f6275"
      "662a063132336162633214323032362d31312d30375431323a33343a35365a6a0f0a076573636170650a1204765c"
      "22096a0e0a04757466381206ed959ceab880",
      "0801120562656e63681a0c42656e63685061796c6f616422166170706c69636174696f6e2f782d70726f746f6275"
      "662a063132336162633214323032362d31312d30375431323a33343a35365a4a2430313961353564352d30303030"
      "2d373030302d383030302d3030303030303030303030315003",
      "0801120562656e63681a0c42656e63685061796c6f616422166170706c69636174696f6e2f782d70726f746f6275"
      "662a063132336162633214323032362d31312d30375431323a33343a35365a5a06736f757263656205746f70696"
      "3",
      "0801120562656e63681a0c42656e63685061796c6f616422166170706c69636174696f6e2f782d70726f746f6275"
      "662a06313233616263"};

    SCOPED_TRACE (scenario);
    for (const bool service : {false, true}) {
        SCOPED_TRACE (service ? "MeshNode" : "RouteChannel");
        auto parts = encode_request (expected_header, service);
        auto application = std::move (parts).take_application_payload ();
        auto frame = protocol::encode_service_payload_frame (application);
        const auto decoded_parts = protocol::decode_service_multipart (std::move (frame));
        ASSERT_EQ (decoded_parts.size (), 2u);
        EXPECT_EQ (fw::detail::encode_hex (decoded_parts[0].bytes ()), canonical.at (scenario));
        const auto decoded_header = messaging::envelope_codec_t{}.decode_header (decoded_parts[0]);
        ASSERT_TRUE (decoded_header);
        EXPECT_EQ (decoded_header.value ().kind, expected_header.kind);
        EXPECT_EQ (decoded_header.value ().channel_name, expected_header.channel_name);
        EXPECT_EQ (decoded_header.value ().message_name, expected_header.message_name);
        EXPECT_EQ (decoded_header.value ().content_type, expected_header.content_type);
        EXPECT_EQ (decoded_header.value ().correlation_id, expected_header.correlation_id);
        EXPECT_EQ (decoded_header.value ().deadline, expected_header.deadline);
        EXPECT_EQ (decoded_header.value ().topic, expected_header.topic);
        EXPECT_EQ (decoded_header.value ().source, expected_header.source);
        EXPECT_EQ (decoded_header.value ().error_code, expected_header.error_code);
        EXPECT_EQ (decoded_header.value ().error_message, expected_header.error_message);
        EXPECT_EQ (decoded_header.value ().metadata, expected_header.metadata);
        EXPECT_EQ (decoded_header.value ().flow_id, expected_header.flow_id);
        EXPECT_EQ (decoded_header.value ().flow_origin, expected_header.flow_origin);
        EXPECT_EQ (decoded_parts[1].to_string (), request_payload ().to_string ());
    }
}

INSTANTIATE_TEST_SUITE_P (MainEncoderFixtures, RequestWireIdentity, testing::Range (0, 6));

TEST (RequestWireIdentity, NodeRequestHeaderKeepsMainWireIdentity)
{
    const protocol::application_payload_t payload{"p", "c", {}};
    const auto head = protocol::encode_route_mesh_send (std::nullopt, payload, 0, 0x123abc);
    EXPECT_EQ (fw::detail::encode_hex (head.bytes ()), "8a010c08bcf5481a060a0170120163");
}

TEST (RequestWireIdentity, InvalidMetadataFailsBeforeServicePacking)
{
    for (const bool service : {false, true}) {
        auto header = request_header (0);
        header.metadata = {{std::string ("bad\0key", 7), "value"}};
        try {
            (void) encode_request (std::move (header), service);
            FAIL () << "Invalid metadata reached transport packing";
        }
        catch (const fw::framework_exception_t &error) {
            EXPECT_EQ (error.kind (), fw::framework_error_kind_t::protocol_error);
        }
    }
}

TEST (RequestWireIdentity, InvalidStaticTextFailsBeforeServicePacking)
{
    for (const bool service : {false, true}) {
        for (int field = 0; field != 3; ++field) {
            auto header = request_header (0);
            if (field == 0)
                header.channel_name = std::string (1, '\xff');
            else if (field == 1)
                header.message_name = std::string (1, '\xff');
            else
                header.content_type = std::string (1, '\xff');
            EXPECT_THROW (encode_request (std::move (header), service), fw::framework_exception_t);
        }
    }
}

TEST (RequestWireIdentity, ServiceRetainsSubmitFlowAfterAmbientScopeEnds)
{
    auto parts = [] {
        const fw::runtime::flow_context_t::scope_t flow (fw::runtime::flow_value_t{
          "019a55d5-0000-7000-8000-000000000001", fw::flow_origin_t::application,
          fw::message_flow_log_mode_t::normal});
        return encode_request (request_header (0), true);
    }();
    auto application = std::move (parts).take_application_payload ();
    auto frame = protocol::encode_service_payload_frame (application);
    auto decoded_parts = protocol::decode_service_multipart (std::move (frame));
    ASSERT_EQ (decoded_parts.size (), 2u);
    const auto decoded_header = messaging::envelope_codec_t{}.decode_header (decoded_parts[0]);
    ASSERT_TRUE (decoded_header);
    EXPECT_EQ (decoded_header.value ().flow_id, "019a55d5-0000-7000-8000-000000000001");
    EXPECT_EQ (decoded_header.value ().flow_origin, fw::flow_origin_t::application);
}

TEST (RequestWireIdentity, CopiesCanMaterializePartsAndReleaseWithoutEncoding)
{
    auto parts = encode_request (request_header (2), true);
    auto copied = parts;
    EXPECT_EQ (copied.size (), 2u);
    auto application = std::move (parts).take_application_payload ();
    auto application_copy = application;
    auto materialized =
      protocol::application_payload_t::from_parts (std::move (copied).take_items ());
    EXPECT_EQ (application_copy, materialized);
    EXPECT_EQ (application, application_copy);

    auto discarded = encode_request (request_header (0), true).take_application_payload ();
    discarded.flow_id = "invalid";
    EXPECT_THROW (protocol::encode_application_payload (discarded), protocol::service_wire_error_t);
    // Raw ServiceRecord multipart body with a ChannelHeader carrying an invalid flow UUID.
    const auto invalid_flow =
      fw::tests::from_hex ("00000002000000420801120562656e63681a0c42656e63685061796c6f6164221661707"
                           "06c69636174696f6e2f782d"
                           "70726f746f6275662a063132336162634a07696e76616c6964500300000001ab");
    const auto decoded = protocol::decode_service_multipart (zlink::message_t::from (invalid_flow));
    ASSERT_EQ (decoded.size (), 2u);
    EXPECT_FALSE (messaging::envelope_codec_t{}.decode_header (decoded.front ()));
    EXPECT_NO_THROW (discarded.release_body ());
    ASSERT_NE (discarded.parts (), nullptr);
    EXPECT_TRUE (discarded.parts ()->empty ());
}

TEST (RequestWireIdentity, DurableWriterRejectsUnpairedFlowId)
{
    auto application = encode_request (request_header (0), true).take_application_payload ();
    application.flow_id = request_header (3).flow_id;
    ASSERT_FALSE (application.flow_origin);
    EXPECT_THROW (protocol::encode_application_payload (application),
                  protocol::service_wire_error_t);
}

TEST (RequestWireIdentity, DurableWriterRejectsUnpairedFlowOrigin)
{
    auto application = encode_request (request_header (0), true).take_application_payload ();
    application.flow_origin = fw::flow_origin_t::application;
    ASSERT_FALSE (application.flow_id);
    EXPECT_THROW (protocol::encode_application_payload (application),
                  protocol::service_wire_error_t);
}

TEST (RequestWireIdentity, FlowUsesTheSharedV2HeaderValidationAndWriter)
{
    const std::string flow = "019a55d5-0000-7000-8000-000000000001";
    for (const bool service : {false, true}) {
        auto header = request_header (0);
        header.flow_id = flow;
        EXPECT_THROW (encode_request (header, service), fw::framework_exception_t);
        header.flow_origin = fw::flow_origin_t::application;
        auto application = encode_request (header, service).take_application_payload ();
        auto frame = protocol::encode_service_payload_frame (application);
        auto parts = protocol::decode_service_multipart (std::move (frame));
        ASSERT_EQ (parts.size (), 2u);
        const auto decoded = messaging::envelope_codec_t{}.decode_header (parts.front ());
        ASSERT_TRUE (decoded);
        EXPECT_EQ (decoded.value ().flow_id, flow);
        EXPECT_EQ (decoded.value ().flow_origin, fw::flow_origin_t::application);
        header.flow_id = "invalid";
        EXPECT_THROW (encode_request (header, service), fw::framework_exception_t);
    }
}

TEST (RequestWireIdentity, ServicePayloadFrameMatchesIndependentMultipartBytes)
{
    const auto application = protocol::application_payload_t::from_parts (
      {zlink::message_t::from ("head"), zlink::message_t::from ("body")});
    const auto frame = protocol::encode_service_payload_frame (application);
    EXPECT_EQ (fw::detail::encode_hex (frame.bytes ()), "00000002000000046865616400000004626f6479");
}
} // namespace
