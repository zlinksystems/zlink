/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/messaging/envelope_codec.hpp"
#include "../support/cpp_source_root.hpp"

#include <cassert>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <nlohmann/json.hpp>
#include <string>
#include <utility>
#include <vector>

namespace
{
using json = nlohmann::json;
using zlink::framework::runtime::messaging::envelope_codec_t;
using zlink::framework::runtime::messaging::envelope_header_t;
using zlink::framework::runtime::messaging::message_kind_t;

std::string from_hex (const std::string &hex)
{
    std::string bytes;
    bytes.reserve (hex.size () / 2);
    for (std::size_t i = 0; i < hex.size (); i += 2)
        bytes.push_back (static_cast<char> (std::stoul (hex.substr (i, 2), nullptr, 16)));
    return bytes;
}

envelope_header_t expected_header (const json &value)
{
    envelope_header_t header;
    header.kind = static_cast<message_kind_t> (value.at ("kind").get<int> ());
    header.channel_name = value.at ("channel_name").get<std::string> ();
    header.message_name = value.at ("message_name").get<std::string> ();
    header.content_type = value.at ("content_type").get<std::string> ();
    if (value.contains ("correlation_id"))
        header.correlation_id = value.at ("correlation_id").get<std::string> ();
    constexpr std::pair<const char *, decltype (&envelope_header_t::deadline)> optional_text[] = {
      {"deadline", &envelope_header_t::deadline},
      {"error_code", &envelope_header_t::error_code},
      {"error_message", &envelope_header_t::error_message},
      {"flow_id", &envelope_header_t::flow_id},
      {"source", &envelope_header_t::source},
      {"topic", &envelope_header_t::topic}};
    for (const auto &[name, field] : optional_text)
        if (value.contains (name))
            header.*field = value.at (name).get<std::string> ();
    if (value.contains ("flow_origin"))
        header.flow_origin =
          static_cast<zlink::framework::flow_origin_t> (value.at ("flow_origin").get<int> ());
    if (value.contains ("metadata"))
        for (const auto &entry : value.at ("metadata"))
            header.metadata.emplace (entry.at (0).get<std::string> (),
                                     entry.at (1).get<std::string> ());
    return header;
}

bool same_header (const envelope_header_t &left, const envelope_header_t &right)
{
    return left.kind == right.kind && left.channel_name == right.channel_name
           && left.message_name == right.message_name && left.content_type == right.content_type
           && left.correlation_id == right.correlation_id && left.deadline == right.deadline
           && left.error_code == right.error_code && left.error_message == right.error_message
           && left.flow_id == right.flow_id && left.flow_origin == right.flow_origin
           && left.source == right.source && left.topic == right.topic
           && left.metadata == right.metadata;
}

std::vector<bool> tracing_modes (const json &fixture)
{
    if (!fixture.contains ("tracing"))
        return {true, false};
    std::vector<bool> modes;
    for (const auto &mode : fixture.at ("tracing"))
        modes.push_back (mode.get<std::string> () == "on");
    return modes;
}

void append_varint64 (std::string &out, std::uint64_t value)
{
    while (value >= 0x80u) {
        out.push_back (static_cast<char> ((value & 0x7fu) | 0x80u));
        value >>= 7u;
    }
    out.push_back (static_cast<char> (value));
}

void append_length_delimited (std::string &out, std::uint32_t field_number, std::string_view text)
{
    append_varint64 (out, (static_cast<std::uint64_t> (field_number) << 3u) | 2u);
    append_varint64 (out, text.size ());
    out.append (text.data (), text.size ());
}

std::string build_flow_origin_header_bytes (std::int64_t raw_flow_origin, bool use_coded_fallback)
{
    std::string bytes;
    if (use_coded_fallback) {
        // Unknown empty group (field 99, wire types 3 and 4) forces CodedInputStream fallback.
        append_varint64 (bytes, (99u << 3u) | 3u);
        append_varint64 (bytes, (99u << 3u) | 4u);
    }
    append_varint64 (bytes, (1u << 3u) | 0u);
    append_varint64 (bytes, 1u); // message_kind_t::request
    append_length_delimited (bytes, 2u, "orders");
    append_length_delimited (bytes, 3u, "CreateOrder");
    append_length_delimited (bytes, 4u, "application/json");
    append_length_delimited (bytes, 5u, "corr-1");
    append_length_delimited (bytes, 9u, "01960000-0000-7000-8000-000000000001");
    append_varint64 (bytes, (10u << 3u) | 0u);
    append_varint64 (bytes, static_cast<std::uint64_t> (raw_flow_origin));
    return bytes;
}

bool verify_flow_origin_range (const envelope_codec_t &codec)
{
    bool ok = true;
    constexpr std::string_view kFlowId = "01960000-0000-7000-8000-000000000001";
    constexpr std::int64_t valid_values[] = {1, 2, 3, 4};
    constexpr std::int64_t invalid_values[] = {257, -1, 0, 5};

    for (const bool use_fallback : {false, true}) {
        const char *path_name = use_fallback ? "fallback" : "fast";
        for (const std::int64_t raw : valid_values) {
            const auto bytes = build_flow_origin_header_bytes (raw, use_fallback);
            const auto span = std::span<const std::byte> (
              reinterpret_cast<const std::byte *> (bytes.data ()), bytes.size ());
            const auto message = zlink::message_t::from (bytes);
            const auto expected_origin = static_cast<zlink::framework::flow_origin_t> (raw);

            for (const bool capture_flow : {true, false}) {
                const auto decoded = codec.decode_header (span, capture_flow);
                const auto viewed = codec.decode_header_view (message, capture_flow);
                if (!decoded || !viewed || !same_header (decoded.value (), viewed.value ())) {
                    std::cerr << "flow_origin valid failed: path=" << path_name << " raw=" << raw
                              << " capture_flow=" << capture_flow << "\n";
                    ok = false;
                    continue;
                }
                if (capture_flow) {
                    if (!decoded.value ().flow_id || *decoded.value ().flow_id != kFlowId
                        || decoded.value ().flow_origin != expected_origin) {
                        std::cerr << "flow_origin valid mismatch: path=" << path_name
                                  << " raw=" << raw << "\n";
                        ok = false;
                    }
                } else {
                    if (decoded.value ().flow_id.has_value ()
                        || decoded.value ().flow_origin.has_value ()) {
                        std::cerr << "flow_origin uncaptured leak: path=" << path_name
                                  << " raw=" << raw << "\n";
                        ok = false;
                    }
                }
            }
        }

        for (const std::int64_t raw : invalid_values) {
            const auto bytes = build_flow_origin_header_bytes (raw, use_fallback);
            const auto span = std::span<const std::byte> (
              reinterpret_cast<const std::byte *> (bytes.data ()), bytes.size ());
            const auto message = zlink::message_t::from (bytes);

            std::optional<envelope_header_t> rejected_owned;
            std::optional<envelope_header_t> rejected_view;
            const auto decoded = codec.decode_header (span, true, &rejected_owned);
            const auto viewed = codec.decode_header_view (message, true, &rejected_view);
            if (decoded || viewed
                || decoded.error_kind () != zlink::framework::framework_error_kind_t::protocol_error
                || viewed.error_kind () != zlink::framework::framework_error_kind_t::protocol_error
                || std::string_view (decoded.error ()->what ())
                     != "ZLink envelope flow origin is invalid"
                || std::string_view (viewed.error ()->what ())
                     != "ZLink envelope flow origin is invalid"
                || !rejected_owned || !rejected_view || !same_header (*rejected_owned, *rejected_view)
                || rejected_owned->correlation_id != "corr-1"
                || rejected_owned->flow_id.has_value ()
                || rejected_owned->flow_origin.has_value ()) {
                std::cerr << "flow_origin invalid not rejected: path=" << path_name
                          << " raw=" << raw << "\n";
                ok = false;
            }

            const auto uncaptured_owned = codec.decode_header (span, false);
            const auto uncaptured_view = codec.decode_header_view (message, false);
            if (!uncaptured_owned || !uncaptured_view
                || !same_header (uncaptured_owned.value (), uncaptured_view.value ())
                || uncaptured_owned.value ().correlation_id != "corr-1"
                || uncaptured_owned.value ().flow_id.has_value ()
                || uncaptured_owned.value ().flow_origin.has_value ()) {
                std::cerr << "flow_origin uncaptured invalid failed: path=" << path_name
                          << " raw=" << raw << "\n";
                ok = false;
            }
        }
    }
    return ok;
}

} // namespace

int main (int, char **)
{
    std::ifstream input (zlink::framework::test::wire_golden ("channel-header-v1.json"));
    assert (input.good ());
    const auto golden = json::parse (input);
    envelope_codec_t codec;
    bool all_passed = true;
    for (const auto &fixture : golden.at ("valid")) {
        const auto name = fixture.at ("name").get<std::string> ();
        const auto bytes = from_hex (fixture.at ("hex").get<std::string> ());
        for (const bool capture_flow : tracing_modes (fixture)) {
            const auto wire_header = expected_header (fixture.at ("header"));
            auto expected = wire_header;
            if (!capture_flow) {
                expected.flow_id.reset ();
                expected.flow_origin.reset ();
            }
            // The owned result must remain valid after its source buffer is destroyed.
            const auto decoded = [&] {
                const auto owned_bytes = bytes;
                return codec.decode_header (
                  std::span<const std::byte> (
                    reinterpret_cast<const std::byte *> (owned_bytes.data ()), owned_bytes.size ()),
                  capture_flow);
            }();
            if (!decoded || !same_header (decoded.value (), expected)) {
                std::cerr << "valid fixture failed: " << name
                          << " tracing=" << (capture_flow ? "on" : "off") << " decode\n";
                all_passed = false;
                continue;
            }
            const auto message = zlink::message_t::from (bytes);
            const auto viewed = codec.decode_header_view (message, capture_flow);
            if (!viewed || !same_header (viewed.value (), expected)) {
                std::cerr << "valid fixture failed: " << name
                          << " tracing=" << (capture_flow ? "on" : "off") << " view decode\n";
                all_passed = false;
                continue;
            }
            const auto input_begin = reinterpret_cast<std::uintptr_t> (message.data ());
            const auto input_end = input_begin + message.size ();
            const auto check_borrow = [&] (const auto &text) {
                if (text.empty ())
                    return true;
                const auto begin = reinterpret_cast<std::uintptr_t> (text.data ());
                return begin >= input_begin && begin + text.size () <= input_end;
            };
            if (!check_borrow (viewed.value ().channel_name)
                || !check_borrow (viewed.value ().message_name)
                || !check_borrow (viewed.value ().content_type)
                || (!viewed.value ().correlation_id.empty ()
                    && !check_borrow (viewed.value ().correlation_id))
                || (viewed.value ().deadline && !check_borrow (*viewed.value ().deadline))) {
                std::cerr << "valid fixture failed: " << name
                          << " view did not borrow retained envelope header\n";
                all_passed = false;
            }
            if (fixture.value ("encode", true)) {
                try {
                    const auto encoded_message = codec.encode_header (wire_header);
                    const auto encoded = encoded_message.bytes ();
                    const std::string encoded_bytes (
                      reinterpret_cast<const char *> (encoded.data ()), encoded.size ());
                    if (encoded_bytes == bytes)
                        continue;
                }
                catch (const zlink::framework::framework_exception_t &error) {
                    std::cerr << "valid fixture encode rejected: " << name
                              << " tracing=" << (capture_flow ? "on" : "off")
                              << " error=" << error.what () << "\n";
                }
                {
                    std::cerr << "valid fixture failed: " << name
                              << " tracing=" << (capture_flow ? "on" : "off") << " encode\n";
                    all_passed = false;
                }
            }
        }
    }
    for (const auto &fixture : golden.at ("reject")) {
        const auto name = fixture.at ("name").get<std::string> ();
        const auto bytes = from_hex (fixture.at ("hex").get<std::string> ());
        for (const bool capture_flow : tracing_modes (fixture)) {
            std::optional<envelope_header_t> rejected_owned;
            const auto decoded = codec.decode_header (
              std::span<const std::byte> (reinterpret_cast<const std::byte *> (bytes.data ()),
                                          bytes.size ()),
              capture_flow, &rejected_owned);
            if (decoded
                || decoded.error_kind ()
                     != zlink::framework::framework_error_kind_t::protocol_error) {
                std::cerr << "reject fixture failed: " << name
                          << " tracing=" << (capture_flow ? "on" : "off") << "\n";
                all_passed = false;
            }
            std::optional<envelope_header_t> rejected_view;
            const auto rejection_message = zlink::message_t::from (bytes);
            const auto viewed =
              codec.decode_header_view (rejection_message, capture_flow, &rejected_view);
            if (viewed || viewed.error_kind () != decoded.error_kind ()
                || std::string_view (viewed.error ()->what ())
                     != std::string_view (decoded.error ()->what ())
                || rejected_owned.has_value () != rejected_view.has_value ()
                || (rejected_owned && !same_header (*rejected_owned, *rejected_view))) {
                std::cerr << "reject fixture failed: " << name
                          << " view/owned rejection differs tracing="
                          << (capture_flow ? "on" : "off") << "\n";
                all_passed = false;
            }
        }
    }
    if (!verify_flow_origin_range (codec))
        all_passed = false;
    assert (all_passed);
    return 0;
}
