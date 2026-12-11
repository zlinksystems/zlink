/* SPDX-License-Identifier: Elastic-2.0 */

#include "service_wire_validator.generated.hpp"

#include <charconv>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>

#include <nlohmann/json.hpp>

namespace
{
namespace wire = zlink::framework::runtime::protocol::service_wire;
using nlohmann::json;

std::string decode_hex (std::string_view hex)
{
    if (hex.size () % 2 != 0)
        throw std::runtime_error ("odd fixture hex length");
    std::string bytes (hex.size () / 2, '\0');
    for (std::size_t i = 0; i < bytes.size (); ++i) {
        unsigned value = 0;
        const auto *begin = hex.data () + 2 * i;
        const auto parsed = std::from_chars (begin, begin + 2, value, 16);
        if (parsed.ec != std::errc{} || parsed.ptr != begin + 2)
            throw std::runtime_error ("invalid fixture hex");
        bytes[i] = static_cast<char> (value);
    }
    return bytes;
}

template <class Message>
void check_message (const json &test, bool canonical, std::string_view head,
                    Message &record, const wire::ValidatorContext &context)
{
    const auto layer = test.value ("layer", "");
    const auto parsed = record.ParseFromArray (head.data (), static_cast<int> (head.size ()));
    if (layer == "parse") {
        if (parsed)
            throw std::runtime_error ("protobuf accepted parse reject");
        return;
    }
    if (!parsed)
        throw std::runtime_error ("protobuf rejected fixture");
    const auto error = wire::validate (record, context);
    if (canonical) {
        if (error)
            throw std::runtime_error ("canonical fixture rejected by " + std::string (error->rule));
        if (record.SerializeAsString () != head)
            throw std::runtime_error ("protobuf round trip changed canonical bytes");
        return;
    }
    if (layer != "validator" || !error || error->rule != test.at ("rule").get<std::string> ())
        throw std::runtime_error ("unexpected rejection rule " +
                                  (error ? std::string (error->rule) : "none"));
    const auto name = test.at ("name").get<std::string_view> ();
    if ((name == "relocationDataDescriptorWithoutFrame" || name == "relocationDataFrameWithoutDescriptor")
        && error->field.view () != "relocationData.record.body")
        throw std::runtime_error ("unexpected rejection field " +
                                  std::string (error->field.view ()));
}

wire::ValidatorContext fixture_context (const json &test)
{
    wire::ValidatorContext context;
    if (test.contains ("framesHex")) {
        const auto &frames = test.at ("framesHex");
        context.frameCount = frames.size ();
        if (frames.size () == 2)
            context.payloadBytes = decode_hex (frames.at (1).get<std::string> ()).size ();
    }
    if (test.contains ("validation")) {
        const auto &validation = test.at ("validation");
        if (validation.contains ("maxPayloadBytes"))
            context.maxPayloadBytes = validation.at ("maxPayloadBytes").get<std::uint64_t> ();
        if (validation.contains ("contexts")) {
            const auto &operation = validation.at ("contexts").at ("originalOperationKind");
            wire::pb::MeshOperationKind kind;
            if (!wire::pb::MeshOperationKind_Parse (operation.get<std::string> (), &kind))
                throw std::runtime_error ("unknown operation in fixture context");
            context.originalOperationKind = kind;
        }
    }
    return context;
}

template <class Message>
void check_durable (const json &test, bool canonical, wire::DurableFormat format)
{
    const auto input = decode_hex (test.at ("hex").get<std::string> ());
    const auto opened = wire::open_durable (format, std::as_bytes (std::span (input)));
    if (!canonical) {
        const auto *error = std::get_if<wire::ValidationError> (&opened);
        if (!error || error->rule != test.at ("rule").get<std::string> ()
            || error->field.view () != test.at ("field").get<std::string> ())
            throw std::runtime_error ("unexpected durable envelope rejection");
        return;
    }
    const auto body = std::get<wire::ByteView> (opened);
    Message record;
    check_message (test, true, {reinterpret_cast<const char *> (body.data ()), body.size ()},
                   record, {});
    const auto serialized = record.SerializeAsString ();
    std::string output (input.size (), '\0');
    const auto sealed = wire::seal_durable (format, std::as_bytes (std::span (serialized)),
                                           std::as_writable_bytes (std::span (output)));
    if (!std::holds_alternative<wire::ByteView> (sealed) || output != input)
        throw std::runtime_error ("durable envelope round trip changed canonical bytes");
}

template <class Message> void check_frame (const json &test, bool canonical)
{
    Message record;
    check_message (test, canonical, decode_hex (test.at ("framesHex").at (0).get<std::string> ()),
                   record, fixture_context (test));
}

void count_record (void *data, const wire::pb::RelocationRecordHeader &, wire::ByteView,
                   const wire::RelocationAttachment &)
{
    ++*static_cast<std::size_t *> (data);
}

void check_stream (const json &test, bool canonical)
{
    const auto input = decode_hex (test.at ("streamHex").get<std::string> ());
    const auto bytes = std::as_bytes (std::span (input));
    std::size_t records = 0;
    const wire::RelocationStreamOptions options{
      .declaredBytes = test.at (canonical ? "streamLength" : "declaredBytes").get<std::uint64_t> (),
      .expectedCrc32c = test.at (canonical ? "streamCrc32c" : "expectedCrc32c").get<std::uint32_t> (),
      .onRecord = count_record,
      .userData = &records};
    if (!canonical) {
        wire::RelocationStreamValidator reader (options);
        auto error = reader.push (bytes);
        if (!error)
            error = reader.finish ();
        if (!error || error->rule != test.at ("rule").get<std::string> ())
            throw std::runtime_error ("unexpected relocation stream rejection");
        return;
    }
    const auto expected_records = test.at ("records").get<std::size_t> ();
    for (std::size_t split = 0; split <= bytes.size (); ++split) {
        records = 0;
        wire::RelocationStreamValidator reader (options);
        if (reader.push (bytes.first (split)) || reader.push (bytes.subspan (split))
            || reader.finish () || records != expected_records)
            throw std::runtime_error ("invalid relocation stream at split " + std::to_string (split));
    }
    records = 0;
    wire::RelocationStreamValidator reader (options);
    for (const auto &byte : bytes)
        if (reader.push ({&byte, 1}))
            throw std::runtime_error ("relocation stream rejected a one-byte chunk");
    if (reader.finish () || records != expected_records)
        throw std::runtime_error ("incomplete relocation stream after one-byte chunks");
}

bool check_case (const json &test, bool canonical, wire::pb::ServiceRecord &record)
{
    const auto type = test.value ("message", "");
    if (type == "ServiceRecord")
        check_message (test, canonical, decode_hex (test.at ("framesHex").at (0).get<std::string> ()),
                       record, fixture_context (test));
    else if (type == "InstanceActivationRecoveryV2")
        check_durable<wire::pb::InstanceActivationRecoveryV2> (
          test, canonical, wire::DURABLE::InstanceActivationRecoveryV2);
    else if (type == "RelocationManifestV2")
        check_durable<wire::pb::RelocationManifestV2> (
          test, canonical, wire::DURABLE::RelocationManifestV2);
    else if (type == "RelocationDataChunkV2")
        check_durable<wire::pb::RelocationDataChunkV2> (
          test, canonical, wire::DURABLE::RelocationDataChunkV2);
    else if (type == "CreationOperationTerminalV2")
        check_frame<wire::pb::CreationOperationTerminalV2> (test, canonical);
    else if (type == "RelocationRecordHeader")
        check_frame<wire::pb::RelocationRecordHeader> (test, canonical);
    else if (type == "RelocationTimerRegistration")
        check_frame<wire::pb::RelocationTimerRegistration> (test, canonical);
    else if (type == "SortedText8Vector")
        check_frame<wire::pb::SortedText8Vector> (test, canonical);
    else if (type == "DescriptorExtension")
        check_frame<wire::pb::DescriptorExtension> (test, canonical);
    else if (type == "MetadataFrame")
        check_frame<wire::pb::MetadataFrame> (test, canonical);
    else if (test.contains ("streamHex"))
        check_stream (test, canonical);
    else
        return false;
    return true;
}
} // namespace

int main ()
{
    std::size_t canonical_count = 0;
    std::size_t validator_reject_count = 0;
    std::size_t parse_reject_count = 0;
    std::size_t envelope_reject_count = 0;
    std::size_t stream_reject_count = 0;
    std::size_t failure_count = 0;
    wire::pb::ServiceRecord record;
    for (const auto &file : std::filesystem::directory_iterator (ZLINK_SERVICE_WIRE_GOLDEN_DIR)) {
        if (!file.path ().filename ().string ().ends_with ("-v2.json"))
            continue;
        const auto fixture = json::parse (std::ifstream (file.path ()));
        for (const auto *group : {"canonical", "reject"}) {
            if (!fixture.is_object () || !fixture.contains (group)
                || !fixture.at (group).is_array ())
                continue;
            for (const auto &test : fixture.at (group)) {
                if (!test.is_object ())
                    continue;
                const bool canonical = std::string_view (group) == "canonical";
                try {
                    if (!check_case (test, canonical, record))
                        continue;
                    if (canonical)
                        ++canonical_count;
                    else if (test.at ("layer") == "parse")
                        ++parse_reject_count;
                    else if (test.at ("layer") == "validator")
                        ++validator_reject_count;
                    else if (test.at ("layer") == "durable-envelope")
                        ++envelope_reject_count;
                    else if (test.at ("layer") == "relocation-stream")
                        ++stream_reject_count;
                }
                catch (const std::exception &error) {
                    std::cerr << file.path ().filename () << ' ' << test.at ("name") << ' '
                              << error.what () << '\n';
                    ++failure_count;
                }
            }
        }
    }
    std::cout << canonical_count << " canonical, " << validator_reject_count
              << " validator rejects, " << parse_reject_count << " parse rejects, "
              << envelope_reject_count << " durable rejects, " << stream_reject_count
              << " stream rejects, "
              << failure_count << " failures\n";
    return failure_count == 0 && canonical_count > 0 && validator_reject_count > 0
                   && parse_reject_count > 0 && envelope_reject_count > 0 && stream_reject_count > 0
             ? 0
             : 1;
}
