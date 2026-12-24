/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/protocol/record_envelope.hpp"
#include <zlink/json.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include "allocation_counter.hpp"
#include "runtime_failure_fixture.hpp"
#include <cstring>
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/channels/channel_packet_dispatcher.hpp"
#include <zlink/framework.hpp>
#include <cstdio>
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/mesh/service_mailbox.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
namespace
{
using zlink::framework::tests::count_allocations;

namespace fw = zlink::framework;
namespace msg = fw::runtime::messaging;
constexpr std::string_view json_content_type = "application/json";
struct payload_t
{
    int value = 7;
};
}

template <> struct zlink::json::dto_traits<payload_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &payload_t::value)};
};

namespace
{


struct allocation_handler_state_t
{
    unsigned calls = 0;
};

struct allocation_handler_t
{
    explicit allocation_handler_t (allocation_handler_state_t &state) : state (state) {}

    allocation_handler_state_t &state;
    void send (const payload_t &) { ++state.calls; }
    payload_t request (const payload_t &value)
    {
        ++state.calls;
        return value;
    }
};

TEST (EnvelopeAllocations, DisabledTypedChannelDispatchAllocationProbe)
{
    fw::zlink_builder_t builder;
    fw::dispatch_options_t options;
    options.message_flow (fw::message_flow_log_mode_t::off);
    fw::detail::apply_dispatch_options (builder, options);
    builder.channel ("c").enable_server ().bind ("inproc://channel-allocation-probe");
    auto runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
    fw::detail::channel_packet_dispatcher_t dispatcher (runtime);
    fw::serializer_registry_t serializers;
    serializers.add<payload_t> (
      [] (const payload_t &) { return fw::encoded_payload_t::from_string ("7"); },
      [] (const fw::encoded_payload_t &) { return payload_t{}; }, "application/json");
    runtime.bind_serializers (serializers);
    fw::service_collection_t services;
    services.add_singleton<allocation_handler_state_t> ();
    auto provider = services.build_provider ();
    fw::handler_registry_t handlers;
    handlers.on_send<allocation_handler_t, payload_t> ("c", "", &allocation_handler_t::send,
                                                       {.packet_name = "m"});
    handlers.on_request<allocation_handler_t, payload_t, payload_t> (
      "c", "", &allocation_handler_t::request, {.packet_name = "r"});
    msg::envelope_header_t header;
    header.channel_name = "c";
    header.correlation_id = "corr";
    for (const bool request : {false, true}) {
        header.kind = request ? msg::message_kind_t::request : msg::message_kind_t::command;
        header.message_name = request ? "r" : "m";
        const auto parts = msg::envelope_codec_t{}.encode_parts (header, payload_t{}, serializers);
        bool succeeded = true;
        auto invoke = [&] {
            const auto result =
              dispatcher.dispatch_server_message ("c", parts, provider, serializers, handlers);
            succeeded = succeeded && static_cast<bool> (result);
            if (request && result) {
                namespace wire = fw::runtime::protocol;
                const auto record =
                  wire::decode_record (result.value ().items (), wire::record_kind_t::channel);
                const auto reply = msg::envelope_codec_t{}.decode_header (record.head, false);
                succeeded =
                  succeeded && reply && reply.value ().kind == msg::message_kind_t::response;
            }
        };
        for (unsigned index = 0; index < 128; ++index)
            invoke ();
        const auto allocations = count_allocations ([&] {
            for (unsigned index = 0; index < 128; ++index)
                invoke ();
        });
        EXPECT_TRUE (succeeded);
        EXPECT_GT (allocations, 0u);
        std::printf ("Off typed Channel %s: %zu allocations / 128 calls.\n",
                     request ? "request" : "send", allocations);
    }
    EXPECT_EQ (512u, provider.get_required<allocation_handler_state_t> ().calls);
}

TEST (EnvelopeAllocations, DisabledChannelTraceFactoriesDoNotAllocate)
{
    fw::dispatch_options_t options;
    options.message_flow (fw::message_flow_log_mode_t::off);
    fw::detail::dispatch_options_access_t::set_observer_for_tests (options, [] (const auto &) {});
    fw::detail::message_flow_tracer_t flow (options);
    unsigned factories = 0;
    auto trace = [&] {
        for (const auto phase :
             {fw::message_flow_outcome_t::received, fw::message_flow_outcome_t::admitted,
              fw::message_flow_outcome_t::dispatched, fw::message_flow_outcome_t::completed,
              fw::message_flow_outcome_t::replied}) {
            flow.trace (phase, [&] {
                ++factories;
                return fw::message_flow_event_t{phase,
                                                fw::dispatch_error_surface_t::channel,
                                                fw::dispatch_message_kind_t::request,
                                                std::string (128, 'p'),
                                                std::nullopt,
                                                std::nullopt,
                                                std::nullopt,
                                                std::nullopt,
                                                std::nullopt,
                                                std::nullopt,
                                                std::nullopt};
            });
        }
    };
    EXPECT_EQ (0u, count_allocations (trace));
    EXPECT_EQ (0u, factories);
    options.message_flow (fw::message_flow_log_mode_t::normal);
    EXPECT_GT (count_allocations (trace), 0u);
    EXPECT_EQ (5u, factories);
}

TEST (EnvelopeAllocations, CounterDetectsAnOwningStringCopy)
{
    const std::string original (128, 'x');
    std::optional<std::string> copy;
    EXPECT_EQ (count_allocations ([&] {}), 0u);
    EXPECT_EQ (count_allocations ([&] { copy.emplace (original); }), 1u);
    EXPECT_EQ (*copy, original);
    void *probe = nullptr;
    constexpr auto json_allocation_size = json_content_type.size () + 1;
    EXPECT_EQ (count_allocations ([&] { probe = ::operator new (json_allocation_size); },
                                  json_allocation_size),
               1u);
    ::operator delete (probe);
    EXPECT_EQ (count_allocations ([&] { probe = ::operator new (64); }, json_allocation_size), 0u);
    ::operator delete (probe);
}

TEST (EnvelopeAllocations, ViewDecodeBorrowsHeaderStringsWithoutAllocating)
{
    msg::envelope_codec_t codec;
    msg::envelope_header_t header;
    header.channel_name = std::string (128, 'c');
    header.message_name = std::string (128, 'm');
    header.content_type = "application/" + std::string (128, 't');
    header.correlation_id = std::string (32, 'a');
    header.deadline = std::string (96, 'd');
    header.error_code = std::string (48, 'e');
    header.error_message = std::string (96, 'f');
    header.source = std::string (48, 's');
    header.topic = std::string (48, 'p');
    header.flow_id = "0196bc30-dce0-7abc-8def-0123456789ab";
    header.flow_origin = fw::flow_origin_t::inbound;
    auto wire = codec.encode_header (header);
    auto decoded = codec.decode_header_view (wire, true);
    ASSERT_TRUE (decoded);
    EXPECT_EQ (decoded.value ().channel_name, header.channel_name);
    EXPECT_EQ (decoded.value ().message_name, header.message_name);
    EXPECT_EQ (decoded.value ().content_type, header.content_type);
    EXPECT_EQ (decoded.value ().correlation_id, header.correlation_id);
    EXPECT_EQ (decoded.value ().deadline, header.deadline);
    EXPECT_EQ (decoded.value ().error_code, header.error_code);
    EXPECT_EQ (decoded.value ().error_message, header.error_message);
    EXPECT_EQ (decoded.value ().source, header.source);
    EXPECT_EQ (decoded.value ().topic, header.topic);
    EXPECT_EQ (decoded.value ().flow_id, header.flow_id);

    // Mesh receive passes a rejection slot; an accepted header must not be copied into it.
    std::optional<decltype (decoded)> measured;
    std::optional<msg::envelope_header_t> rejected;
    EXPECT_EQ (count_allocations (
                 [&] { measured.emplace (codec.decode_header_view (wire, true, &rejected)); }),
               0u);
    ASSERT_TRUE (*measured);
    EXPECT_FALSE (rejected.has_value ());
    EXPECT_FALSE (codec.decode_header_view (wire, false).value ().flow_id);

    const auto snapshot = measured->value ();
    std::memset (wire.bytes ().data (), 0, wire.size ());
    wire = zlink::message_t{};
    EXPECT_EQ (snapshot.error_code, header.error_code);
    EXPECT_EQ (snapshot.error_message, header.error_message);
    EXPECT_EQ (snapshot.source, header.source);
    EXPECT_EQ (snapshot.topic, header.topic);
    EXPECT_EQ (snapshot.flow_id, header.flow_id);
}

TEST (EnvelopeAllocations, TypedAndErasedEncodingPreservesHeaders)
{
    fw::serializer_registry_t serializers;
    const std::string content_type = "application/" + std::string (128, 'p');
    serializers.add<payload_t> (
      [] (const payload_t &) { return fw::encoded_payload_t::from_string ("7"); },
      [] (const fw::encoded_payload_t &) { return payload_t{}; }, content_type);
    msg::envelope_codec_t codec;
    msg::envelope_header_t header;
    header.channel_name = std::string (128, 'c');
    header.message_name = std::string (128, 'm');
    header.content_type = "application/original";
    header.correlation_id = std::string (32, 'a');
    header.topic = std::string (128, 't');
    header.source = std::string (128, 's');
    header.metadata.emplace (std::string (128, 'k'), std::string (128, 'v'));
    const payload_t value{};
    std::optional<msg::message_parts_t> parts = codec.encode_parts (header, value, serializers);
    auto decoded = codec.decode_header (*parts);
    ASSERT_TRUE (decoded);
    EXPECT_EQ (decoded.value ().metadata, header.metadata);
    EXPECT_EQ (decoded.value ().content_type, content_type);
    EXPECT_EQ ((*parts)[1].to_string (), "7");
    parts.reset ();
    header.correlation_id = std::string (32, 'b');
    parts.emplace (codec.encode_parts (header, value, serializers));
    decoded = codec.decode_header (*parts);
    ASSERT_TRUE (decoded);
    EXPECT_EQ (decoded.value ().correlation_id, header.correlation_id);
    parts.reset ();
    parts.emplace (codec.encode_parts (header, typeid (payload_t), &value, serializers));
    EXPECT_EQ (header.content_type, "application/original");
    decoded = codec.decode_header (*parts);
    ASSERT_TRUE (decoded);
    EXPECT_EQ (decoded.value ().content_type, content_type);
    EXPECT_EQ (decoded.value ().correlation_id, header.correlation_id);
    const auto empty = codec.encode_parts (header, typeid (void), nullptr, serializers);
    decoded = codec.decode_header (empty);
    ASSERT_TRUE (decoded);
    EXPECT_EQ (decoded.value ().content_type, header.content_type);
    EXPECT_EQ (empty[1].size (), 0u);
}

TEST (EnvelopeEncoding, RepeatedHeaderKeepsIndependentWritableBytes)
{
    msg::envelope_codec_t codec;
    msg::envelope_header_t header{.kind = msg::message_kind_t::command,
                                  .channel_name = "cached-channel",
                                  .message_name = "cached-message"};
    auto first = codec.encode_header (header);
    const auto expected = first.to_string ();
    auto second = codec.encode_header (header);
    ASSERT_EQ (second.to_string (), expected);
    first.bytes ()[0] = std::byte{};
    second.bytes ()[1] = std::byte{};
    EXPECT_EQ (codec.encode_header (header).to_string (), expected);
}

TEST (EnvelopeEncoding, ChangedValuesAndInvalidHeadersCannotReusePreviousBytes)
{
    msg::envelope_codec_t codec;
    const msg::envelope_header_t original{.kind = msg::message_kind_t::command,
                                          .channel_name = "cache-values",
                                          .message_name = "message"};
    using mutation_t = std::function<void (msg::envelope_header_t &)>;
    const mutation_t mutations[] = {[] (auto &h) { h.kind = msg::message_kind_t::publish; },
                                    [] (auto &h) { h.channel_name = "other-channel"; },
                                    [] (auto &h) { h.message_name = "other-message"; },
                                    [] (auto &h) { h.content_type = "other/type"; },
                                    [] (auto &h) { h.correlation_id = "correlation"; },
                                    [] (auto &h) { h.deadline = "2026-11-09T00:00:00Z"; },
                                    [] (auto &h) { h.topic = "topic"; },
                                    [] (auto &h) { h.error_code = "unavailable"; },
                                    [] (auto &h) { h.error_message = "error"; },
                                    [] (auto &h) { h.source = "source"; },
                                    [] (auto &h) { h.metadata = {{"k", "v"}}; },
                                    [] (auto &h) {
                                        h.flow_id = "019a55d5-0000-7000-8000-000000000001";
                                        h.flow_origin = fw::flow_origin_t::application;
                                    }};
    for (const auto &mutate : mutations) {
        const auto previous = codec.encode_header (original).to_string ();
        auto changed = original;
        mutate (changed);
        const auto bytes = codec.encode_header (changed).to_string ();
        EXPECT_NE (bytes, previous);
        EXPECT_EQ (codec.encode_header (changed).to_string (), bytes);
        EXPECT_EQ (codec.encode_header (original).to_string (), previous);
    }
    auto invalid = original;
    invalid.correlation_id = std::string (65, 'x');
    EXPECT_THROW (codec.encode_header (invalid), fw::framework_exception_t);
    invalid = original;
    invalid.metadata = {{"", "value"}};
    EXPECT_THROW (codec.encode_header (invalid), fw::framework_exception_t);
    invalid = original;
    invalid.flow_origin = fw::flow_origin_t::application;
    EXPECT_THROW (codec.encode_header (invalid), fw::framework_exception_t);
    const auto recovered = codec.encode_header (original).to_string ();
    const auto recovered_header = codec.decode_header (zlink::message_t::from (recovered));
    ASSERT_TRUE (recovered_header);
    EXPECT_EQ (recovered_header.value ().channel_name, "cache-values");
}

TEST (EnvelopeDecoding, MissingOptionalFieldsKeepTheirDefaults)
{
    const std::string bytes = "\x08\x03\x12\x01"
                              "c"
                              "\x1a\x01"
                              "m"
                              "\x22\x01"
                              "x";
    const auto decoded = msg::envelope_codec_t{}.decode_header (
      std::span<const std::byte> (reinterpret_cast<const std::byte *> (bytes.data ()),
                                  bytes.size ()),
      false);
    ASSERT_TRUE (decoded);
    EXPECT_EQ (decoded.value ().kind, msg::message_kind_t::command);
    EXPECT_EQ (decoded.value ().channel_name, "c");
    EXPECT_EQ (decoded.value ().message_name, "m");
    EXPECT_EQ (decoded.value ().content_type, "x");
    EXPECT_TRUE (decoded.value ().correlation_id.empty ());
    EXPECT_FALSE (decoded.value ().deadline.has_value ());
    EXPECT_FALSE (decoded.value ().error_code.has_value ());
    EXPECT_FALSE (decoded.value ().error_message.has_value ());
    EXPECT_FALSE (decoded.value ().flow_id.has_value ());
    EXPECT_FALSE (decoded.value ().flow_origin.has_value ());
    EXPECT_FALSE (decoded.value ().source.has_value ());
    EXPECT_FALSE (decoded.value ().topic.has_value ());
    EXPECT_TRUE (decoded.value ().metadata.empty ());
}

TEST (EnvelopeDecoding, UnknownProtobufFieldsDoNotChangeHeader)
{
    const std::array<std::byte, 13> bytes{
      std::byte{0x08}, std::byte{0x03}, std::byte{0x12}, std::byte{0x01}, std::byte{'c'},
      std::byte{0x1a}, std::byte{0x01}, std::byte{'m'},  std::byte{0x22}, std::byte{0x01},
      std::byte{'x'},  std::byte{0x78}, std::byte{0x01}};
    const auto decoded = msg::envelope_codec_t{}.decode_header (bytes, false);
    ASSERT_TRUE (decoded);
    EXPECT_EQ (decoded.value ().kind, msg::message_kind_t::command);
    EXPECT_EQ (decoded.value ().channel_name, "c");
    EXPECT_EQ (decoded.value ().message_name, "m");
    EXPECT_EQ (decoded.value ().content_type, "x");
}

TEST (EnvelopeAllocations, HeaderEncodeAndDecodeMessageAllocations)
{
    msg::envelope_codec_t codec;
    msg::envelope_header_t header{.kind = msg::message_kind_t::request,
                                  .channel_name = std::string (64, 'c'),
                                  .message_name = std::string (64, 'm'),
                                  .content_type = "application/x-protobuf",
                                  .correlation_id = std::string (36, 'a'),
                                  .deadline = std::string (20, 'd')};
    auto wire = codec.encode_header (header);
    (void) codec.decode_header (wire, false);
    const auto encode_allocations = count_allocations ([&] {
        for (int index = 0; index != 10; ++index) {
            header.correlation_id[35] = header.correlation_id[35] == 'a' ? 'b' : 'a';
            auto encoded = codec.encode_header (header);
            EXPECT_EQ (encoded.size (), wire.size ());
        }
    });
    const auto decode_allocations = count_allocations ([&] {
        for (int index = 0; index != 10; ++index) {
            auto decoded = codec.decode_header (wire, false);
            EXPECT_TRUE (decoded);
        }
    });
    const void *volatile baseline_sink = nullptr;
    const std::array<std::string_view, 5> header_strings{header.channel_name, header.message_name,
                                                         header.content_type, header.correlation_id,
                                                         *header.deadline};
    const auto decode_baseline = count_allocations ([&] {
        for (int index = 0; index != 10; ++index) {
            for (const auto text : header_strings) {
                std::string copy (text);
                baseline_sink = copy.data ();
            }
        }
    });
    EXPECT_NE (baseline_sink, nullptr);
    std::printf ("header message allocations per 10: encode=%zu decode=%zu baseline=%zu\n",
                 encode_allocations, decode_allocations, decode_baseline);
    EXPECT_EQ (encode_allocations, 0u);
    EXPECT_LE (decode_allocations, decode_baseline);
}

TEST (EnvelopeHeaderMicro, FixedAndChangingCorrelation)
{
    if (!std::getenv ("ZLINK_ENVELOPE_HEADER_MICRO"))
        GTEST_SKIP () << "Set ZLINK_ENVELOPE_HEADER_MICRO=1 to measure header encoding";
    const char *input = std::getenv ("ZLINK_ENVELOPE_HEADER_MICRO_INPUT");
    const bool changing = input && std::string_view (input) == "changing";
    msg::envelope_codec_t codec;
    msg::envelope_header_t header{.kind = msg::message_kind_t::request,
                                  .channel_name = "bench",
                                  .message_name = "BenchPayload",
                                  .content_type = "application/x-protobuf",
                                  .correlation_id = "00000000-0000-0000-0000-000000000000"};
    constexpr std::size_t iterations = 500000;
    std::uint64_t checksum = 0;
    const auto begin = std::chrono::steady_clock::now ();
    for (std::size_t index = 0; index != iterations; ++index) {
        if (changing) {
            auto value = index;
            for (std::size_t digit = header.correlation_id.size (); digit > 26; --digit) {
                header.correlation_id[digit - 1] = static_cast<char> ('0' + value % 10);
                value /= 10;
            }
        }
        auto encoded = codec.encode_header (header);
        checksum += encoded.size ();
    }
    const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds> (
                           std::chrono::steady_clock::now () - begin)
                           .count ();
    std::printf ("header-micro input=%s iterations=%zu total_ns=%lld ns_per_message=%.2f "
                 "checksum=%llu\n",
                 changing ? "changing" : "fixed", iterations, static_cast<long long> (elapsed),
                 static_cast<double> (elapsed) / iterations,
                 static_cast<unsigned long long> (checksum));
}

// Measure header construction without heap-backed strings or metadata entries.
std::size_t header_container_baseline ()
{
    std::optional<msg::envelope_header_t> header;
    return count_allocations ([&] {
        header.emplace (
          msg::envelope_header_t{.channel_name = "c", .message_name = "m", .content_type = "x/y"});
    });
}

void expect_same_header (const msg::envelope_header_t &actual,
                         const msg::envelope_header_t &expected)
{
    EXPECT_EQ (actual.kind, expected.kind);
    EXPECT_EQ (actual.channel_name, expected.channel_name);
    EXPECT_EQ (actual.message_name, expected.message_name);
    EXPECT_EQ (actual.content_type, expected.content_type);
    EXPECT_EQ (actual.correlation_id, expected.correlation_id);
    EXPECT_EQ (actual.deadline, expected.deadline);
    EXPECT_EQ (actual.topic, expected.topic);
    EXPECT_EQ (actual.error_code, expected.error_code);
    EXPECT_EQ (actual.error_message, expected.error_message);
    EXPECT_EQ (actual.source, expected.source);
    EXPECT_EQ (actual.metadata, expected.metadata);
    EXPECT_EQ (actual.flow_id, expected.flow_id);
    EXPECT_EQ (actual.flow_origin, expected.flow_origin);
}

TEST (EnvelopeAllocations, CanonicalHeaderDecodeAddsNoStorageBeyondHeaderOwnership)
{
    msg::envelope_codec_t codec;
    const msg::envelope_header_t header{
      .channel_name = "c", .message_name = "m", .content_type = "x/y"};
    const auto wire = codec.encode_header (header);
    ASSERT_TRUE (codec.decode_header (wire, false));
    using decoded_t = decltype (codec.decode_header (wire, false));
    std::optional<decoded_t> decoded;
    const auto allocations =
      count_allocations ([&] { decoded.emplace (codec.decode_header (wire, false)); });
    ASSERT_TRUE (*decoded);
    EXPECT_EQ (decoded->value ().channel_name, "c");
    EXPECT_EQ (decoded->value ().message_name, "m");
    EXPECT_EQ (decoded->value ().content_type, "x/y");
    std::printf ("canonical protobuf header decode allocations: %zu\n", allocations);
    EXPECT_EQ (allocations, 0u);
}

TEST (EnvelopeAllocations, HeaderViewDecodeDoesNotAllocateAfterWarmup)
{
    msg::envelope_codec_t codec;
    const msg::envelope_header_t header{.channel_name = std::string (48, 'c'),
                                        .message_name = std::string (48, 'm'),
                                        .content_type = std::string (48, 't'),
                                        .correlation_id = std::string (48, 'i'),
                                        .deadline = "2026-11-14T00:00:00Z"};
    const auto wire = codec.encode_header (header);
    ASSERT_TRUE (codec.decode_header_view (wire, false));
    const auto allocations = count_allocations ([&] {
        for (int index = 0; index < 10; ++index) {
            auto decoded = codec.decode_header_view (wire, false);
            EXPECT_TRUE (decoded);
            if (decoded) {
                EXPECT_EQ (decoded.value ().channel_name, header.channel_name);
                EXPECT_EQ (decoded.value ().message_name, header.message_name);
                EXPECT_EQ (decoded.value ().content_type, header.content_type);
                EXPECT_EQ (decoded.value ().correlation_id, header.correlation_id);
                EXPECT_EQ (decoded.value ().deadline, header.deadline);
            }
        }
    });
    std::printf ("warm protobuf header-view decode allocations per message: %zu\n",
                 allocations / 10);
    EXPECT_EQ (allocations, 0u);
}

TEST (EnvelopeAllocations, HeaderViewSurvivesEncodeUntilNextHeaderDecode)
{
    msg::envelope_codec_t codec;
    const msg::envelope_header_t first{.channel_name = std::string (48, 'a'),
                                       .message_name = std::string (48, 'b'),
                                       .content_type = std::string (48, 'c')};
    const msg::envelope_header_t next{.channel_name = std::string (48, 'x'),
                                      .message_name = std::string (48, 'y'),
                                      .content_type = std::string (48, 'z')};
    const auto first_wire = codec.encode_header (first);
    const auto next_wire = codec.encode_header (next);
    auto view = codec.decode_header_view (first_wire, false);
    ASSERT_TRUE (view);
    (void) codec.encode_header (next);
    EXPECT_EQ (view.value ().channel_name, first.channel_name);
    EXPECT_EQ (view.value ().message_name, first.message_name);
    EXPECT_EQ (view.value ().content_type, first.content_type);
    ASSERT_TRUE (codec.decode_header_view (next_wire, false));
}

TEST (EnvelopeL2Cost, SynchronousSendBorrowsNamesUntilEncodingFinishes)
{
    fw::serializer_registry_t serializers;
    serializers.add<payload_t> (
      [] (const payload_t &) { return fw::encoded_payload_t::from_string ("7"); },
      [] (const fw::encoded_payload_t &) { return payload_t{}; }, "application/json");
    for (const bool long_names : {false, true}) {
        const std::string channel = long_names ? std::string (48, 'c') : "bench";
        const std::string packet = long_names ? std::string (48, 'm') : "BenchPayload";
        const auto target = zlink::routing_id_t::from ("n");
        const std::map<std::string, std::string> metadata;
        fw::dispatch_options_t options;
        options.message_flow (fw::message_flow_log_mode_t::off);
        msg::client_call_codec_t calls;
        msg::envelope_codec_t codec;
        auto serialize = [&] {
            return serializers.get<payload_t> ().serialize_with_content_type (payload_t{});
        };
        auto reference = [&] {
            auto serialized = serialize ();
            const msg::envelope_header_t header{.kind = msg::message_kind_t::command,
                                                .channel_name = msg::header_text_t::view (channel),
                                                .message_name = msg::header_text_t::view (packet),
                                                .content_type =
                                                  std::move (serialized.content_type)};
            return codec.encode_raw_body_parts (
              header, fw::detail::encoded_payload_to_raw (std::move (serialized.payload)));
        };
        auto send = [&] {
            return calls.encode_node_send_parts (channel, packet, target, metadata, options,
                                                 serializers,
                                                 [&] (auto &) { return serialize (); });
        };
        (void) reference ();
        (void) send ();
        std::optional<msg::message_parts_t> expected;
        const auto baseline = count_allocations ([&] { expected.emplace (reference ()); });
        std::optional<msg::message_parts_t> actual;
        const auto allocations = count_allocations ([&] { actual.emplace (send ()); });
        std::printf ("synchronous send %s allocations: actual=%zu reference=%zu\n",
                     long_names ? "long" : "short", allocations, baseline);
        EXPECT_EQ (allocations, baseline);
        // The parts vector, and the content type where the library stores it outside the string.
        EXPECT_LE (allocations, 2u);
        ASSERT_TRUE (actual);
        EXPECT_EQ ((*actual)[0].to_string (), (*expected)[0].to_string ());
        EXPECT_EQ ((*actual)[1].to_string (), "7");
    }
}

TEST (EnvelopeL2Cost, CompletionBorrowsNativeAndSpanBackedHeaderText)
{
    fw::serializer_registry_t serializers;
    serializers.add<payload_t> (
      [] (const payload_t &) { return fw::encoded_payload_t::from_string ("7"); },
      [] (const fw::encoded_payload_t &body) {
          if (std::string_view (reinterpret_cast<const char *> (body.bytes ().data ()),
                                body.bytes ().size ())
              != "7")
              throw fw::framework_exception_t (fw::framework_error_kind_t::protocol_error,
                                               "bad body");
          return payload_t{};
      },
      "application/json");
    const msg::envelope_header_t header{.kind = msg::message_kind_t::response,
                                        .channel_name = std::string (48, 'c'),
                                        .message_name = std::string (48, 'm'),
                                        .correlation_id = std::string (64, 'i')};
    const auto parts =
      msg::envelope_codec_t{}.encode_raw_body_parts (header, zlink::message_t::from ("7"));
    const std::array<std::span<const std::byte>, 2> spans{parts.part_bytes (0),
                                                          parts.part_bytes (1)};
    const auto borrowed = msg::message_parts_t::borrow (spans);
    msg::client_call_codec_t calls;
    const std::string empty = "empty";
    const std::string error = "error";
    const std::string operation = "request";
    const auto baseline = count_allocations ([&] {
        const auto view = msg::envelope_codec_t{}.decode_header_view (parts, false);
        EXPECT_TRUE (view);
    });
    for (const auto *reply : {&parts, &borrowed}) {
        ASSERT_TRUE (
          calls.decode_envelope_reply<payload_t> (*reply, serializers, empty, error, operation));
        std::optional<fw::result_t<payload_t>> decoded;
        const auto allocations = count_allocations ([&] {
            decoded.emplace (calls.decode_envelope_reply<payload_t> (*reply, serializers, empty,
                                                                     error, operation));
        });
        std::printf ("completion %s allocations: actual=%zu header-view=%zu\n",
                     reply == &parts ? "native" : "span", allocations, baseline);
        ASSERT_TRUE (*decoded);
        EXPECT_EQ (decoded->value ().value, 7);
        EXPECT_EQ (allocations, baseline);
        EXPECT_EQ (allocations, 0u);
    }
}

TEST (EnvelopeL2Cost, RequestTargetAndResponseCosts)
{
    msg::client_call_codec_t calls;
    msg::envelope_codec_t codec;
    msg::envelope_header_t header{.channel_name = "bench",
                                  .message_name = "BenchPayload",
                                  .correlation_id = "42",
                                  .deadline = "2026-11-14T00:00:00Z"};
    auto type = std::make_shared<const fw::detail::request_type_plan_t> (
      fw::detail::request_type_plan_t{header.content_type});
    (void) codec.encode_header (header);
    auto outbound = header;
    std::optional<msg::message_parts_t> request;
    const auto request_allocations = count_allocations ([&] {
        request.emplace (calls.encode_payload_parts (
          std::move (outbound), fw::encoded_payload_t::from_string ("7"), type));
    });
    ASSERT_TRUE (request);
    std::optional<fw::result_t<msg::envelope_header_t>> received;
    const auto target_allocations =
      count_allocations ([&] { received.emplace (codec.decode_header_view (*request, false)); });
    ASSERT_TRUE (*received);
    fw::detail::channel_reply_writer_t writer;
    auto make_response = [&] {
        return writer.reply_raw_envelope (
          writer.create_reply_header (msg::message_kind_t::response, "bench", received->value ()),
          zlink::message_t::from ("7"));
    };
    (void) make_response ();
    std::optional<msg::message_parts_t> response;
    const auto response_allocations =
      count_allocations ([&] { response.emplace (make_response ()); });
    ASSERT_TRUE (response);
    auto decoded_response = codec.decode_header (*response, false);
    ASSERT_TRUE (decoded_response);
    EXPECT_EQ (decoded_response.value ().correlation_id, "42");
    std::printf ("request-target-response allocations: request=%zu target=%zu response=%zu\n",
                 request_allocations, target_allocations, response_allocations);
    EXPECT_EQ (request_allocations, 1u);
    EXPECT_EQ (target_allocations, 0u);
    EXPECT_EQ (response_allocations, 1u);
}

struct protobuf_request_payload_t
{
    static constexpr const char *packet_name =
      "protobuf-request-payload-with-a-long-production-packet-name";
    int value = 7;
};

TEST (EnvelopeL2Cost, ProductionNodeRequestKeepsNamesAndCompletes)
{
    fw::serializer_registry_t serializers;
    const std::string content_type = "application/" + std::string (117, 'x');
    serializers.add<protobuf_request_payload_t> (
      [] (const protobuf_request_payload_t &) { return fw::encoded_payload_t::from_string ("7"); },
      [] (const fw::encoded_payload_t &) { return protobuf_request_payload_t{}; }, content_type);
    auto builder = fw::test::runtime_failure_builder ();
    auto runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);
    const std::string channel = "protobuf-request-channel-with-a-long-production-name";
    const auto target = zlink::routing_id_t::from ("n");
    unsigned received = 0;
    std::size_t fixed_text_allocations = 0;
    auto completed =
      [] (msg::message_parts_t parts) -> fw::request_task_t<fw::result_t<msg::message_parts_t>> {
        co_return fw::result_t<msg::message_parts_t>::success (std::move (parts));
    };
    runtime.bind_mesh_node_transport (
      channel, {}, [&] (const auto &, auto parts, auto, auto receiver) {
          fixed_text_allocations = fw::tests::tracked_allocation_count;
          const auto decoded = msg::envelope_codec_t{}.decode_header_view (parts, false);
          ASSERT_TRUE (decoded);
          EXPECT_EQ (decoded.value ().channel_name, channel);
          EXPECT_EQ (decoded.value ().message_name, protobuf_request_payload_t::packet_name);
          EXPECT_EQ (decoded.value ().content_type, content_type);
          EXPECT_EQ (decoded.value ().kind, msg::message_kind_t::request);
          EXPECT_TRUE (decoded.value ().deadline);
          EXPECT_FALSE (decoded.value ().correlation_id.empty ());
          const auto canonical = msg::envelope_codec_t{}.encode_header (decoded.value ());
          EXPECT_TRUE (std::ranges::equal (parts.part_bytes (0), canonical.bytes ()));
          ++received;
          fw::detail::channel_reply_writer_t writer;
          auto reply = writer.reply_raw_envelope (
            writer.create_reply_header (msg::message_kind_t::response, channel, decoded.value ()),
            zlink::message_t::from ("7"));
          receiver.observe (completed (std::move (reply)));
      });
    auto client = builder.route_client (serializers);
    const auto request = [&] {
        auto result = client.request_to_node (channel, target, protobuf_request_payload_t{})
                        .async<protobuf_request_payload_t> ()
                        .result ();
        EXPECT_TRUE (result);
        if (result)
            EXPECT_EQ (result.value ().value, 7);
    };
    request ();
    (void) count_allocations (request, content_type.size () + 1);
    std::printf ("registered request media-type allocations=%zu\n", fixed_text_allocations);
    EXPECT_EQ (fixed_text_allocations, 0u);
    EXPECT_EQ (received, 2u);
}

TEST (EnvelopeL2Cost, DeferredServicePackingDoesNotAllocateAHeaderWriter)
{
    msg::client_call_codec_t codec;
    const auto type = std::make_shared<const fw::detail::request_type_plan_t> (
      fw::detail::request_type_plan_t{"application/json"});
    auto header = codec.create_envelope (msg::message_kind_t::request, "mesh", "packet");
    auto parts = codec.encode_service_payload_parts (
      std::move (header), fw::encoded_payload_t::from_string ("7"), type);
    std::optional<msg::message_parts_t> retained;
    const auto copies = count_allocations ([&] { retained.emplace (parts); });
    std::printf ("deferred service encoder copy allocations=%zu\n", copies);
    EXPECT_EQ (copies, 0u);
    auto application = std::move (parts).take_application_payload ();
    zlink::message_t frame;
    const auto allocations = count_allocations (
      [&] { frame = fw::runtime::protocol::encode_service_payload_frame (application); });
    std::printf ("deferred service packing allocations=%zu\n", allocations);
    EXPECT_EQ (allocations, 0u);
    ASSERT_TRUE (frame.valid ());
    const auto decoded = fw::runtime::protocol::decode_service_multipart (frame.copy ());
    ASSERT_EQ (decoded.size (), 2u);
    EXPECT_EQ (decoded.back ().to_string (), "7");
    auto retained_application = std::move (*retained).take_application_payload ();
    auto retained_frame =
      fw::runtime::protocol::encode_service_payload_frame (retained_application);
    EXPECT_TRUE (std::ranges::equal (frame.bytes (), retained_frame.bytes ()));
}

TEST (EnvelopeAllocations, ReplyInitializesOnlyItsFinalFields)
{
    msg::envelope_header_t request;
    request.channel_name = "c";
    request.message_name = "m";
    request.content_type = "x/y";
    request.correlation_id = "id";
    request.metadata.emplace ("key", "value");
    fw::detail::channel_reply_writer_t writer;
    std::optional<msg::envelope_header_t> reply;
    const auto baseline = header_container_baseline ();
    EXPECT_EQ (count_allocations ([&] {
                   reply.emplace (
                     writer.create_reply_header (msg::message_kind_t::response, "c", request));
               }),
               baseline);
    EXPECT_EQ (reply->kind, msg::message_kind_t::response);
    EXPECT_EQ (reply->channel_name, "c");
    EXPECT_EQ (reply->message_name, "m");
    EXPECT_EQ (reply->content_type, "x/y");
    EXPECT_EQ (reply->correlation_id, request.correlation_id);
    EXPECT_TRUE (reply->metadata.empty ());
}

TEST (EnvelopeAllocations, MailboxRecordDoesNotConstructAnUnusedContentType)
{
    using record_t = fw::runtime::mesh::service_mailbox_record_t;
    using header_t = fw::runtime::messaging::envelope_header_t;
    alignas (header_t) std::byte header_storage[sizeof (header_t)];
    alignas (record_t) std::byte actual_storage[sizeof (record_t)];
    header_t *header = nullptr;
    record_t *actual = nullptr;
    // Construct the same header directly to isolate the cost of the mailbox record.
    // A default content type string would add to the record only.
    const auto container_allocations = count_allocations (
      [&] { header = ::new (static_cast<void *> (header_storage)) header_t{.content_type = {}}; });
    const auto allocations =
      count_allocations ([&] { actual = ::new (static_cast<void *> (actual_storage)) record_t{}; });
    EXPECT_EQ (allocations, container_allocations);
    EXPECT_TRUE (actual->envelope_header.content_type.empty ());
    EXPECT_TRUE (actual->parts ().empty ());
    std::destroy_at (header);
    std::destroy_at (actual);
}

TEST (EnvelopeAllocations, NodeSendOwnsOnlyTheSerializedContentType)
{
    fw::serializer_registry_t serializers;
    const std::string content_type = "application/x-protobuf";
    serializers.add<payload_t> (
      [] (const payload_t &) {
          return fw::encoded_payload_t::from_string (std::string (1027, 'p'));
      },
      [] (const fw::encoded_payload_t &) { return payload_t{}; }, content_type);
    const auto serializer = serializers.get<payload_t> ();
    const auto target = zlink::routing_id_t::from ("bench-server");
    fw::dispatch_options_t dispatch;
    dispatch.message_flow (fw::message_flow_log_mode_t::off);
    const std::map<std::string, std::string> metadata;
    msg::client_call_codec_t codec;
    msg::envelope_codec_t envelope;
    const auto encode = [&] { return serializer.serialize_with_content_type (payload_t{}); };
    const auto encode_baseline = [&] {
        auto serialized = encode ();
        msg::envelope_header_t header{.kind = msg::message_kind_t::command,
                                      .channel_name = "bench",
                                      .message_name = "BenchPayload",
                                      .content_type = std::move (serialized.content_type)};
        return envelope.encode_raw_body_parts (
          header, fw::detail::encoded_payload_to_raw (serialized.payload));
    };
    const auto encode_node = [&] {
        return codec.encode_node_send_parts ("bench", "BenchPayload", target, metadata, dispatch,
                                             serializers, [&] (auto &) { return encode (); });
    };
    (void) encode_baseline ();
    (void) encode_node ();
    std::optional<msg::message_parts_t> expected;
    const auto baseline = count_allocations ([&] { expected.emplace (encode_baseline ()); });
    std::optional<msg::message_parts_t> actual;
    const auto allocations = count_allocations ([&] { actual.emplace (encode_node ()); });
    EXPECT_EQ (allocations, baseline);
    ASSERT_TRUE (expected);
    ASSERT_TRUE (actual);
    EXPECT_EQ ((*actual)[0].to_string (), (*expected)[0].to_string ());
    EXPECT_EQ ((*actual)[1].to_string (), (*expected)[1].to_string ());
    auto decoded = envelope.decode_header (*actual, false);
    ASSERT_TRUE (decoded);
    EXPECT_EQ (decoded.value ().content_type, content_type);
}

TEST (EnvelopeAllocations, ClientKeepsOneOwningJsonDefault)
{
    msg::client_call_codec_t codec;
    const std::string json (json_content_type);
    std::optional<std::string> copy;
    const auto final_string_allocations = count_allocations ([&] { copy.emplace (json); });
    const auto baseline = header_container_baseline ();
    std::optional<msg::envelope_header_t> header;
    EXPECT_EQ (count_allocations ([&] {
                   header.emplace (codec.create_envelope (msg::message_kind_t::command, "c", "m"));
               }),
               baseline + final_string_allocations);
    EXPECT_EQ (header->content_type, json);
    EXPECT_EQ (header->kind, msg::message_kind_t::command);
    EXPECT_EQ (header->channel_name, "c");
    EXPECT_EQ (header->message_name, "m");
    EXPECT_TRUE (header->correlation_id.empty ());
    EXPECT_FALSE (header->deadline);
}
} // namespace

TEST (EnvelopeDeadline, IntegerUtcMatchesCalendarBoundaries)
{
    using namespace std::chrono;
    // Reference the original formatter over the full system_clock date range,
    // including leap centuries and negative fractional epochs.
#if defined(_WIN32)
    constexpr int first_year = 1970; // gmtime_s rejects negative time_t values.
#else
    constexpr int first_year = 1680;
#endif
    for (int year = first_year; year <= 2260; ++year) {
        for (unsigned month = 1; month <= 12; ++month) {
            for (int day : {1, 28}) {
                for (int offset : {-1, 0, 1, 86399, 86400}) {
                    const auto value = sys_days (std::chrono::year (year) / month / day)
                                       + seconds (offset) + milliseconds (123);
                    const auto truncated = time_point_cast<seconds> (value);
                    const auto time = system_clock::to_time_t (truncated);
                    std::tm utc{};
#if defined(_WIN32)
                    gmtime_s (&utc, &time);
#else
                    gmtime_r (&time, &utc);
#endif
                    char expected[64];
                    const auto size =
                      std::strftime (expected, sizeof (expected), "%Y-%m-%dT%H:%M:%SZ", &utc);
                    ASSERT_EQ (msg::format_utc_deadline (value), std::string (expected, size));
                }
            }
        }
    }
}

TEST (EnvelopeDeadline, SameSecondEncodingDoesNotAllocateTemporaryText)
{
    using namespace std::chrono;
    const auto second = sys_days (year (2026) / 11 / 21) + hours (8);
    auto first = msg::format_utc_deadline (second + milliseconds (1));
    auto second_text = msg::format_utc_deadline (second + milliseconds (999));
    EXPECT_EQ (first, second_text);
    EXPECT_EQ (msg::format_utc_deadline (second + seconds (1)), "2026-11-21T08:00:01Z");
    msg::envelope_header_t header{
      .channel_name = "mesh", .message_name = "packet", .correlation_id = "1"};
    std::array<char, 20> deadline;
    std::copy (first.begin (), first.end (), deadline.begin ());
    header.deadline = msg::header_text_t (deadline);
    const msg::envelope_codec_t codec;
    (void) codec.encode_header (header);
    zlink::message_t encoded;
    const auto allocations = count_allocations ([&] { encoded = codec.encode_header (header); });
    std::printf ("warmed deadline header allocations=%zu\n", allocations);
    EXPECT_EQ (allocations, 0u);
    auto decoded = codec.decode_header (encoded);
    ASSERT_TRUE (decoded);
    EXPECT_EQ (decoded.value ().deadline, first);
}

TEST (EnvelopeAllocations, DecodedHeadersRetainValuesAcrossCopiesAndSuspension)
{
    namespace msg = zlink::framework::runtime::messaging;
    msg::envelope_codec_t codec;
    const std::string packet (128, 'p');
    std::optional<msg::envelope_header_t> retained;
    {
        msg::envelope_header_t header{.channel_name = "mesh",
                                      .message_name = packet,
                                      .content_type = "application/json",
                                      .correlation_id = std::string (48, 'c')};
        auto wire = codec.encode_header (header);
        auto decoded = codec.decode_header (wire, false);
        ASSERT_TRUE (decoded);
        decoded.value ().retained_header.message = std::move (wire);
        retained.emplace (std::move (decoded.value ()));
    }
    *retained = *retained;
    EXPECT_TRUE (retained->retained_header.message.has_value ());
    EXPECT_EQ (retained->message_name, packet);
    auto moved = std::move (*retained);
    retained.reset ();
    EXPECT_EQ (moved.message_name, packet);
    auto copied = moved;
    moved = {};
    EXPECT_EQ (copied.message_name, packet);
    auto reply = zlink::framework::detail::channel_reply_writer_t{}.create_reply_header (
      msg::message_kind_t::response, "mesh", copied);
    EXPECT_EQ (reply.message_name, packet);
    const auto wire = codec.encode_header (reply);
    EXPECT_EQ (codec.decode_header (wire).value ().message_name, packet);
}

TEST (EnvelopeDeadline, CsitesInlineDeadlineSurvivesHeaderMoveAndCopy)
{
    namespace msg = zlink::framework::runtime::messaging;
    msg::client_call_codec_t calls;
    auto first = calls.create_envelope (msg::message_kind_t::request, "mesh", "packet",
                                        std::chrono::seconds (30));
    ASSERT_TRUE (first.deadline);
    const std::string expected (*first.deadline);
    auto moved = std::move (first);
    first = {};
    auto copied = moved;
    moved = {};
    EXPECT_EQ (std::string (*copied.deadline), expected);
    const auto wire = msg::envelope_codec_t{}.encode_header (copied);
    EXPECT_EQ (std::string (*msg::envelope_codec_t{}.decode_header (wire).value ().deadline),
               expected);
}
