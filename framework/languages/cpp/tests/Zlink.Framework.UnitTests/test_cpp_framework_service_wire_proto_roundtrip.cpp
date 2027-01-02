/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/reply_failure_fixture.hpp"
#include "../support/authority_aggregate_relocation_case.hpp"
#include "../support/cpp_source_root.hpp"
#include "service_wire_validator.generated.hpp"
#include "runtime/locations/aggregate_inventory.hpp"
#include "runtime/stateful/relocation_transfer.hpp"
#include "runtime/protocol/record_envelope.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>

#include <nlohmann/json.hpp>

namespace
{
namespace runtime = zlink::framework::runtime;
namespace wire = runtime::protocol::service_wire;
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
void check_message (const json &test,
                    bool canonical,
                    std::string_view head,
                    Message &record,
                    const wire::ValidatorContext &context)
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
        throw std::runtime_error ("unexpected rejection rule "
                                  + (error ? std::string (error->rule) : "none"));
    const auto name = test.at ("name").get<std::string_view> ();
    if (name == "relocationDataFrameWithoutDescriptor"
        && error->field.view () != "relocationData.record.body")
        throw std::runtime_error ("unexpected rejection field "
                                  + std::string (error->field.view ()));
}

wire::ValidatorContext fixture_context (const json &test)
{
    wire::ValidatorContext context;
    const auto &frames = test.at ("framesHex");
    if (frames.size () == 2)
        context.payloadBytes = decode_hex (frames.at (1).get<std::string> ()).size ();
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

void count_record (void *data,
                   const wire::pb::RelocationRecordHeader &,
                   wire::ByteView,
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
      .expectedCrc32c =
        test.at (canonical ? "streamCrc32c" : "expectedCrc32c").get<std::uint32_t> (),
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
            throw std::runtime_error ("invalid relocation stream at split "
                                      + std::to_string (split));
    }
    records = 0;
    wire::RelocationStreamValidator reader (options);
    for (const auto &byte : bytes)
        if (reader.push ({&byte, 1}))
            throw std::runtime_error ("relocation stream rejected a one-byte chunk");
    if (reader.finish () || records != expected_records)
        throw std::runtime_error ("incomplete relocation stream after one-byte chunks");
}

void check_authority_phase (const json &value)
{
    // The v2 catalog preserves the source fixture's opaque authority record.
    std::ifstream source (
      zlink::framework::test::wire_golden ("canonical-wire-regressions-v1.json"));
    const auto original = json::parse (source);
    const auto &boundary = original.at ("B");
    const auto &phase = value.at ("phase");
    if (phase != "preparing" && phase != "captured")
        throw std::runtime_error ("unknown authority relocation phase");
    const auto &reference = boundary.at ("records").at (phase == "preparing" ? 0 : 1);
    if (phase != reference.at ("phase") || value.at ("payloadHex") != reference.at ("payloadHex"))
        throw std::runtime_error ("migrated authority fixture differs from golden");

    const auto checksum_input =
      decode_hex (boundary.at ("captureChecksumInputHex").get<std::string> ());
    const auto expected_crc =
      boundary.at ("expected").at ("relocationChecksumCrc32c").get<std::uint32_t> ();
    if (wire::crc32c (std::as_bytes (std::span (checksum_input))) != expected_crc)
        throw std::runtime_error ("authority relocation checksum differs from golden");
}

void check_aggregate (const json &value)
{
    const auto &input = value.at ("input");
    const auto bytes = [&] (const char *key) {
        const auto text = decode_hex (input.at (key).get<std::string> ());
        const auto span = std::as_bytes (std::span (text));
        return std::vector<std::byte> (span.begin (), span.end ());
    };
    if (input.at ("ownerTransition") != "preserve")
        throw std::runtime_error ("unexpected aggregate owner transition");
    const auto tree = runtime::aggregate_inventory::build_tree (
      {{{input.at ("authorityKey").get<std::string> ()},
        input.at ("expectedStoreVersion").get<std::string> (),
        zlink::framework::authority_generation_transition_t::preserve,
        bytes ("authorityPayloadHex"),
        bytes ("membershipMutationHex")}});
    const auto &expected = value.at ("expected");
    auto root_digest_input = tree.root;
    root_digest_input.erase ("digestSha256");
    if (tree.pages.size () != 1
        || tree.pages.front ().body.dump ()
             != decode_hex (expected.at ("pageJcsHex").get<std::string> ())
        || tree.pages.front ().reference.at ("sha256") != expected.at ("pageSha256")
        || root_digest_input.dump ()
             != decode_hex (expected.at ("rootDigestInputJcsHex").get<std::string> ())
        || tree.root.dump () != decode_hex (expected.at ("rootJcsHex").get<std::string> ())
        || tree.root.at ("digestSha256") != expected.at ("digestSha256")
        || tree.root.at ("digestSha256") != expected.at ("sourceInventorySha256"))
        throw std::runtime_error ("aggregate inventory differs from golden");
}

void check_boundary_checksum (const json &test, bool canonical)
{
    const auto bytes = decode_hex (test.at ("inputHex").get<std::string> ());
    const auto expected = test.at ("expectedCrc32c").get<std::uint32_t> ();
    const auto fixture_crc = test.at ("crc32c").get<std::uint32_t> ();
    runtime::stateful::relocation_boundary_checksum_t checksum;
    const auto update = [&] (std::string_view record) {
        checksum.add ({reinterpret_cast<const std::uint8_t *> (record.data ()), record.size ()});
    };
    if (canonical) {
        const auto &records = test.at ("frozenRecordHex");
        if (records.size () != test.at ("boundaryRecordCount").get<std::size_t> ())
            throw std::runtime_error ("unexpected cutover boundary record count");
        std::string concatenated;
        for (const auto &record : records) {
            const auto frozen = decode_hex (record.get<std::string> ());
            wire::pb::FrozenRecord parsed;
            if (!parsed.ParseFromString (frozen) || parsed.SerializeAsString () != frozen)
                throw std::runtime_error ("invalid cutover frozen record");
            update (frozen);
            concatenated += frozen;
        }
        if (concatenated != bytes)
            throw std::runtime_error ("cutover boundary input differs from record bytes");
    } else {
        const auto &rule = test.at ("rule");
        if (test.at ("layer") != "runtime"
            || (rule != "checksum-order" && rule != "checksum-framing"))
            throw std::runtime_error ("unexpected cutover boundary rejection rule");
        update (bytes);
    }
    if (checksum.value () != fixture_crc || (checksum.value () == expected) != canonical)
        throw std::runtime_error ("unexpected cutover boundary checksum");
}

void check_framework_error_codes (const json &test)
{
    const auto &values = test.at ("values");
    if (test.at ("enum") != "FrameworkErrorCode" || values.size () != 25)
        throw std::runtime_error ("unexpected FrameworkErrorCode table");
    std::set<int> codes;
    for (const auto &value : values) {
        wire::pb::FrameworkErrorCode code;
        if (!wire::pb::FrameworkErrorCode_Parse (value.at ("protoName").get<std::string> (), &code)
            || static_cast<int> (code) != value.at ("number").get<int> ()
            || value.at ("legacyWireValue") != value.at ("publicValue")
            || static_cast<std::uint32_t> (code)
                 != zlink::framework::test::conformance_failure_code (
                   value.at ("legacyWireValue").get<std::uint32_t> ())
            || !codes.insert (static_cast<int> (code)).second)
            throw std::runtime_error ("unexpected FrameworkErrorCode "
                                      + value.at ("name").get<std::string> ());
    }
}

void check_metadata_boundary (const json &test)
{
    wire::pb::MetadataFrame metadata;
    auto &entry = *metadata.add_items ();
    entry.set_key (test.at ("key").get<std::string> ());
    const auto unit = test.at ("unit").get<std::string> ();
    std::string value;
    for (std::size_t i = 0; i < test.at ("repeat").get<std::size_t> (); ++i)
        value += unit;
    entry.set_value (value);
    const auto error = wire::validate (metadata);
    const auto &expected = test.at ("error");
    if (error.has_value () != !expected.is_null ()
        || (error && error->rule != expected.get<std::string> ()))
        throw std::runtime_error ("unexpected metadata boundary validation result");
    // The metadata limit counts an empty value as absent. Presence remains
    // mandatory in the serialized MetadataEntry.
    if (value.empty ())
        entry.clear_value ();
    if (metadata.ByteSizeLong () != test.at ("encodedBytes").get<std::size_t> ())
        throw std::runtime_error ("unexpected metadata boundary byte count");
}

void check_wire_utf8 (const json &test)
{
    wire::pb::SortedText8Vector vector;
    const auto bytes = decode_hex (test.at ("hex").get<std::string> ());
    const auto &expected = test.at ("value");
    const bool parsed = vector.ParseFromString (bytes);
    if (parsed != !expected.is_null ()
        || (parsed
            && (wire::validate (vector) || vector.items_size () != 1
                || vector.items (0) != expected.get<std::string> ()
                || vector.SerializeAsString () != bytes)))
        throw std::runtime_error ("unexpected protobuf UTF-8 boundary result");
}

void check_case (const json &test, bool canonical, wire::pb::ServiceRecord &record)
{
    const auto type = test.value ("message", "");
    if (type == "ServiceRecord") {
        namespace protocol = runtime::protocol;
        const auto &frames = test.at ("framesHex");
        const auto head = decode_hex (frames.at (0).get<std::string> ());
        const auto payload =
          frames.size () == 2 ? decode_hex (frames.at (1).get<std::string> ()) : std::string{};
        const auto size = static_cast<std::uint32_t> (head.size ());
        std::string expected{1, static_cast<char> (size >> 24), static_cast<char> (size >> 16),
                             static_cast<char> (size >> 8), static_cast<char> (size)};
        expected += head + payload;
        const std::array parts{protocol::encode_record (protocol::record_kind_t::service,
                                                        std::as_bytes (std::span (head)),
                                                        std::as_bytes (std::span (payload)))};
        if (parts.front ().to_string () != expected)
            throw std::runtime_error ("ServiceRecord envelope differs from golden bytes");
        const auto view = protocol::decode_record (parts, protocol::record_kind_t::service);
        auto context = fixture_context (test);
        context.payloadBytes = view.payload.size ();
        check_message (test, canonical,
                       {reinterpret_cast<const char *> (view.head.data ()), view.head.size ()},
                       record, context);
        if (test.at ("name") == "actorRequest-deadline"
            && (!record.actor_request ().has_deadline_unix_ms ()
                || record.actor_request ().deadline_unix_ms () != 1735689600000ULL))
            throw std::runtime_error ("Actor request deadline differs from golden");
        if (test.at ("name") == "A.relocationPrepareApplicationVersion8"
            && record.relocation_prepare ().application_version () != 8)
            throw std::runtime_error ("relocation prepare application version differs from golden");
    } else if (type == "InstanceActivationRecoveryV2")
        check_durable<wire::pb::InstanceActivationRecoveryV2> (
          test, canonical, wire::DURABLE::InstanceActivationRecoveryV2);
    else if (type == "RelocationManifestV2")
        check_durable<wire::pb::RelocationManifestV2> (test, canonical,
                                                       wire::DURABLE::RelocationManifestV2);
    else if (type == "RelocationDataChunkV2")
        check_durable<wire::pb::RelocationDataChunkV2> (test, canonical,
                                                        wire::DURABLE::RelocationDataChunkV2);
    else if (type == "CreationOperationTerminalV2")
        check_frame<wire::pb::CreationOperationTerminalV2> (test, canonical);
    else if (type == "RelocationRecordHeader") {
        wire::pb::RelocationRecordHeader header;
        const auto &frames = test.at ("framesHex");
        check_message (test, canonical, decode_hex (frames.at (0).get<std::string> ()), header, {});
        if (!canonical || frames.size () != 2)
            throw std::runtime_error ("unexpected saved-work attachment fixture");
        const auto payload = decode_hex (frames.at (1).get<std::string> ());
        wire::RelocationAttachment attachment;
        if (wire::validate_relocation_record_payload (header, std::as_bytes (std::span (payload)),
                                                      attachment)
            || std::get<wire::pb::JoinRelocationSavedWorkPayload> (attachment).SerializeAsString ()
                 != payload)
            throw std::runtime_error ("saved-work attachment differs from golden");
    } else if (type == "ActorRouteFence")
        check_frame<wire::pb::ActorRouteFence> (test, canonical);
    else if (type == "OperationId")
        check_frame<wire::pb::OperationId> (test, canonical);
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
    else if (test.contains ("inputHex"))
        check_boundary_checksum (test, canonical);
    else if (canonical && test.at ("name") == "frameworkErrorCodes")
        check_framework_error_codes (test);
    else if (canonical && test.at ("name") == "E.aggregateStorage")
        check_aggregate (test.at ("value"));
    else if (canonical && test.at ("legacy").get<std::string> ().starts_with ("B.records["))
        check_authority_phase (test.at ("value"));
    else
        throw std::runtime_error ("unsupported golden row");
}
} // namespace

int main (int, char **)
{
    // Canonical, reject and retired rows per pinned fixture.
    const std::map<std::string, std::array<std::size_t, 3>> expected_files{
      {"actor-create-v2.json", {2, 6, 0}},
      {"actor-join-reply-v2.json", {4, 6, 2}},
      {"actor-join-request-v2.json", {4, 2, 0}},
      {"bound-session-close-v2.json", {1, 4, 1}},
      {"bound-session-replaced-v2.json", {1, 4, 0}},
      {"bound-session-reply-v2.json", {3, 10, 0}},
      {"bound-session-unbound-v2.json", {1, 2, 0}},
      {"bound-session-send-v2.json", {3, 3, 4}},
      {"canonical-wire-regressions-v2.json", {5, 2, 0}},
      {"creation-operation-terminal-v2.json", {4, 3, 0}},
      {"instance-activation-recovery-v2.json", {1, 6, 0}},
      {"protobuf-operation-boundaries-v2.json", {14, 22, 0}},
      {"relocation-control-v2.json", {11, 5, 0}},
      {"relocation-data-chunk-v2.json", {1, 6, 0}},
      {"relocation-envelope-v2.json", {1, 6, 0}},
      {"relocation-manifest-v2.json", {1, 6, 0}},
      {"reply-relay-v2.json", {2, 1, 0}},
      {"service-decoder-fixtures-v2.json", {3, 8, 2}},
      {"session-relocation-barrier-v2.json", {5, 3, 1}},
      {"stateful-message-v2.json", {8, 3, 6}},
      {"user-spot-close-v2.json", {1, 2, 1}},
      {"user-spot-create-v2.json", {2, 6, 0}},
      {"zljr-v2.json", {2, 0, 0}}};
    std::set<std::string> seen_files;
    std::map<std::string, std::size_t> counts;
    std::set<std::pair<std::string, std::string>> seen;
    std::size_t failure_count = 0;
    wire::pb::ServiceRecord record;
    for (const auto &file :
         std::filesystem::directory_iterator (zlink::framework::test::wire_golden_root ())) {
        const auto filename = file.path ().filename ().string ();
        if (!filename.ends_with ("-v2.json"))
            continue;
        if (!seen_files.insert (filename).second)
            throw std::runtime_error ("duplicate golden file " + filename);
        if (filename == "authority-aggregate-relocation-v2.json") {
            const auto fixture = nlohmann::ordered_json::parse (std::ifstream (file.path ()));
            if (fixture.at ("cases").size () != 19)
                throw std::runtime_error ("unexpected authority aggregate fixture count");
            for (const auto &item : fixture.at ("cases")) {
                zlink::framework::test::check_authority_aggregate_relocation_case (item);
                ++counts["authority-aggregate"];
            }
            continue;
        }
        const auto fixture = json::parse (std::ifstream (file.path ()));
        if (filename == "protobuf-validator-boundaries-v2.json") {
            if (fixture.at ("metadata").size () != 6 || fixture.at ("wireUtf8").size () != 4)
                throw std::runtime_error ("unexpected validator boundary fixture count");
            for (const auto &test : fixture.at ("metadata")) {
                check_metadata_boundary (test);
                ++counts["metadata"];
            }
            for (const auto &test : fixture.at ("wireUtf8")) {
                check_wire_utf8 (test);
                ++counts["wireUtf8"];
            }
            continue;
        }
        const auto expected_file = expected_files.find (filename);
        if (expected_file == expected_files.end ())
            throw std::runtime_error ("unsupported golden file " + filename);
        const auto &[canonical_count, reject_count, dropped_count] = expected_file->second;
        const auto row_count = [&] (const char *group) {
            if (!fixture.contains (group))
                return std::size_t{0};
            const auto &rows = fixture.at (group);
            if (!rows.is_array ())
                throw std::runtime_error ("expected golden row array in " + filename);
            return rows.size ();
        };
        if (row_count ("canonical") != canonical_count || row_count ("reject") != reject_count
            || row_count ("dropped") != dropped_count)
            throw std::runtime_error ("unexpected golden row count in " + filename);
        if (dropped_count != 0) {
            for (const auto &test : fixture.at ("dropped")) {
                const auto name = test.at ("name").get<std::string> ();
                if (test.at ("legacy").get<std::string> ().empty ()
                    || test.at ("reason").get<std::string> ().empty ()
                    || !seen.emplace (filename, name).second)
                    throw std::runtime_error ("invalid retired golden row in " + filename);
                ++counts["dropped"];
            }
        }
        for (const auto *group : {"canonical", "reject"}) {
            if (!fixture.contains (group))
                continue;
            const auto &rows = fixture.at (group);
            if (!rows.is_array ())
                throw std::runtime_error ("expected golden row array in " + filename);
            for (const auto &test : rows) {
                const auto name = test.at ("name").get<std::string> ();
                const bool canonical = std::string_view (group) == "canonical";
                try {
                    if (!seen.emplace (filename, name).second)
                        throw std::runtime_error ("duplicate golden row");
                    check_case (test, canonical, record);
                    ++counts[canonical ? "canonical" : test.at ("layer").get<std::string> ()];
                }
                catch (const std::exception &error) {
                    std::cerr << filename << ' ' << name << ' ' << error.what () << '\n';
                    ++failure_count;
                }
            }
        }
    }
    const std::map<std::string, std::size_t> expected{
      {"canonical", 80},           {"validator", 68}, {"parse", 22},   {"durable-envelope", 18},
      {"relocation-stream", 6},    {"runtime", 2},    {"metadata", 6}, {"wireUtf8", 4},
      {"authority-aggregate", 19}, {"dropped", 17}};
    for (const auto &[category, count] : counts)
        std::cout << category << ' ' << count << '\n';
    if (counts != expected || seen_files.size () != expected_files.size () + 2)
        std::cerr << "golden coverage differs from the pinned wire catalog\n";
    return failure_count == 0 && counts == expected
               && seen_files.size () == expected_files.size () + 2
             ? 0
             : 1;
}
