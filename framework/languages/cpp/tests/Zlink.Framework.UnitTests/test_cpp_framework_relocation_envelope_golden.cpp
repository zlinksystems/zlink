/* SPDX-License-Identifier: Elastic-2.0 */

#include "service-wire-v1.pb.h"

#include "../support/cpp_source_root.hpp"
#include "../support/frozen_record_fixture.hpp"
#include "runtime/protocol/relocation_envelope_codec.hpp"
#include "runtime/stateful/maintenance_runtime.hpp"

#include <cassert>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <google/protobuf/io/coded_stream.h>
#include <iostream>
#include <limits>
#include <nlohmann/json.hpp>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace
{

namespace protocol = zlink::framework::runtime::protocol;
namespace stateful = zlink::framework::runtime::stateful;

std::vector<std::uint8_t> from_hex (const std::string &value)
{
    const auto digit = [] (char ch) -> unsigned char {
        if (ch >= '0' && ch <= '9')
            return static_cast<unsigned char> (ch - '0');
        if (ch >= 'a' && ch <= 'f')
            return static_cast<unsigned char> (ch - 'a' + 10);
        assert (false);
        return 0;
    };
    assert (value.size () % 2 == 0);
    std::vector<std::uint8_t> result;
    result.reserve (value.size () / 2);
    for (std::size_t index = 0; index < value.size (); index += 2)
        result.push_back (
          static_cast<std::uint8_t> ((digit (value[index]) << 4) | digit (value[index + 1])));
    return result;
}

int failures = 0;

void require (bool condition, const char *message)
{
    if (!condition) {
        ++failures;
        std::cerr << "FAILED: " << message << '\n';
    }
}

} // namespace

int main (int, char **)
{
    std::ifstream input (zlink::framework::test::wire_golden ("relocation-envelope-v2.json"));
    require (input.good (), "golden fixture must open");
    if (!input.good ())
        return EXIT_FAILURE;
    nlohmann::json golden;
    input >> golden;
    require (golden.at ("format") == "relocation-envelope-v2", "golden format tag must match");
    const auto &fixture = golden.at ("canonical").at (0);
    const auto stream = from_hex (fixture.at ("streamHex").get<std::string> ());
    const auto length = fixture.at ("streamLength").get<std::size_t> ();
    const auto crc = fixture.at ("streamCrc32c").get<std::uint32_t> ();
    protocol::frozen_record_t saved;
    saved.kind = protocol::frozen_record_kind_t::spot_request;
    saved.source = {"request-source", 6, {'n'}, 1};
    saved.operation = {0, 42};
    saved.operation_kind = ::zlink::framework::service::v1::MESH_OPERATION_KIND_SPOT_REQUEST;
    saved.reply_route_id = 99;
    saved.target = protocol::frozen_target_identity_t{
      protocol::relocation_object_kind_t::user_spot, "room", 1, {'m'}, 2, 7, 1};
    saved.application.emplace ("ChatRequest", "application/json",
                               std::vector<std::uint8_t>{'{', '"', 'i', 'd', '"', ':', '1', '}'});
    const protocol::relocation_envelope_t expected{
      {0, 9},
      {protocol::relocation_object_kind_t::user_spot, {}, "room", 1, 7},
      1,
      {{1, true, {}}, {2, true, {'{', '}'}}, {3, false, {}}},
      {{2, 1, protocol::freeze_saved_record (saved)}},
      {{3, "heartbeat", "HeartbeatTimer", 1000, 1, 1, false, 4, 5, 1760000000000ULL}},
      {{3, 2, "heartbeat", 5, 6, 1760000000000ULL, 1}},
      {{1, {'s'}, 3, "session-owner", 4, {'c'}, 2}}};

    std::uint32_t encoded_crc = 0;
    require (protocol::encode_relocation_envelope (expected, &encoded_crc) == stream,
             "v2 encoder must match every golden header and payload byte");
    require (encoded_crc == crc, "v2 stream encoder must accumulate the golden checksum");
    protocol::relocation_stream_reader_t reader (length, crc);
    reader.push (stream);
    const auto envelope = reader.finish ();
    require (envelope == expected, "v2 decoder must preserve every golden field");
    require (envelope.saved_work.size () == 1
               && protocol::project_saved_record (std::get<protocol::stored_frozen_record_t> (
                    envelope.saved_work.front ().record))
                    == saved,
             "v2 saved work must project every golden execution field");
    require (protocol::encode_relocation_envelope (envelope) == stream,
             "restored v2 saved work must retain every golden header and payload byte");
    google::protobuf::io::CodedInputStream coded (stream.data (),
                                                  static_cast<int> (stream.size ()));
    // The golden has a Root and three ApplicationState entries before SavedWork.
    for (int index = 0; index < 4; ++index) {
        int header_size = 0;
        zlink::framework::service::v1::RelocationRecordHeader header;
        require (coded.ReadVarintSizeAsInt (&header_size), "golden header length must be present");
        const auto previous_limit = coded.PushLimit (header_size);
        require (header.ParseFromCodedStream (&coded), "golden header must parse");
        coded.PopLimit (previous_limit);
        require (coded.Skip (static_cast<int> (header.payload_length ())),
                 "golden record must carry its declared payload");
    }
    const auto saved_offset = coded.CurrentPosition ();
    int saved_header_size = 0;
    zlink::framework::service::v1::RelocationRecordHeader saved_header;
    require (coded.ReadVarintSizeAsInt (&saved_header_size), "saved header length must be present");
    const auto saved_limit = coded.PushLimit (saved_header_size);
    require (saved_header.ParseFromCodedStream (&coded) && saved_header.has_saved_work (),
             "golden SavedWork header must parse");
    coded.PopLimit (saved_limit);
    require (coded.Skip (static_cast<int> (saved_header.payload_length ())),
             "golden SavedWork must carry its declared payload");
    auto saved_source = expected;
    saved_source.saved_work.front ().record = std::vector<std::uint8_t> (
      stream.begin () + saved_offset, stream.begin () + coded.CurrentPosition ());
    require (protocol::encode_relocation_envelope (saved_source) == stream,
             "stored SavedWork must match the independent v2 golden bytes");
    const auto payload = std::span<const std::uint8_t> (stream).subspan (
      coded.CurrentPosition () - saved_header.payload_length (), saved_header.payload_length ());
    auto remapped = saved_header;
    remapped.mutable_saved_work ()->set_participant_id (1);
    remapped.mutable_saved_work ()->set_order (2);
    saved_source.saved_work.front ().record =
      zlink::framework::tests::frame_relocation_record (remapped, payload);
    require (protocol::encode_relocation_envelope (saved_source) == stream,
             "valid original SavedWork can be assigned to the envelope participant and order");
    for (const auto order : {std::uint64_t{0}, std::numeric_limits<std::uint64_t>::max ()}) {
        auto invalid_destination = saved_source;
        invalid_destination.saved_work.front ().order = order;
        try {
            (void) protocol::encode_relocation_envelope (invalid_destination);
            require (false, "SavedWork writer must reject an out-of-range destination order");
        }
        catch (const protocol::service_wire_error_t &) {
        }
    }
    for (const bool corrupt_order : {false, true}) {
        auto invalid = saved_header;
        if (corrupt_order)
            invalid.mutable_saved_work ()->clear_order ();
        else
            invalid.mutable_saved_work ()->clear_participant_id ();
        auto bytes = zlink::framework::tests::frame_relocation_record (invalid, payload);
        try {
            (void) protocol::decode_saved_record (bytes);
            require (false, "SavedWork reader must reject the original zero identity");
        }
        catch (const protocol::service_wire_error_t &) {
        }
        saved_source.saved_work.front ().record = std::move (bytes);
        try {
            (void) protocol::encode_relocation_envelope (saved_source);
            require (false, "SavedWork writer must reject the original zero identity");
        }
        catch (const protocol::service_wire_error_t &) {
        }
    }
    for (std::size_t split = 0; split <= stream.size (); ++split) {
        protocol::relocation_stream_reader_t reader (length, crc);
        const std::span<const std::uint8_t> view (stream);
        reader.push (view.first (split));
        reader.push (view.subspan (split));
        require (reader.finish () == expected, "two-chunk stream must preserve the envelope");
    }
    protocol::relocation_stream_reader_t byte_reader (length, crc);
    for (const auto &byte : stream)
        byte_reader.push ({&byte, 1});
    require (byte_reader.finish () == expected, "single-byte chunks must preserve the envelope");

    for (const auto &rejected : golden.at ("reject")) {
        const auto bytes = from_hex (rejected.at ("streamHex").get<std::string> ());
        protocol::relocation_stream_reader_t reader (
          rejected.at ("declaredBytes").get<std::uint64_t> (),
          rejected.at ("expectedCrc32c").get<std::uint32_t> ());
        try {
            reader.push (bytes);
            (void) reader.finish ();
            require (false, "invalid golden relocation stream accepted");
        }
        catch (const protocol::service_wire_error_t &error) {
            const auto rule = rejected.at ("rule").get<std::string> () + ": ";
            require (std::string_view (error.what ()).starts_with (rule),
                     "validator rejected the fixture with the wrong rule");
        }
    }

    // Store-derived participant inventory ordering: participantId is the
    // zero-based index plus one after sorting by UTF-8 authority-key bytes.
    // The golden's inventory fixtures are "actor:z" < "actor:é" < "spot:a".
    {
        const auto &inventory = golden.at ("passthrough").at ("participantAuthorityKeyInventory");
        require (inventory.size () == 3
                   && inventory[0].at ("authorityKeyUtf8Fixture").get<std::string> () == "actor:z"
                   && inventory[1].at ("authorityKeyUtf8Fixture").get<std::string> () == "actor:é"
                   && inventory[2].at ("authorityKeyUtf8Fixture").get<std::string> () == "spot:a",
                 "golden inventory fixture must be the declared order");
        const auto identity = [] (stateful::object_kind_t kind, std::string key) {
            stateful::relocation_participant_identity_t value;
            value.owner.kind = kind;
            value.owner.key = std::move (key);
            value.owner.object_generation = 1;
            value.owner.authority_owner_generation = 7;
            value.owner.mesh_name = "mesh";
            value.owner.node_id = "node";
            value.stable_type = "type";
            return value;
        };
        // Deliberately shuffled input: the mapping must sort it into the
        // golden's canonical order before assigning participant ids.
        const auto materialized = stateful::maintenance_runtime_t::materialize_envelope (
          envelope, {identity (stateful::object_kind_t::user_spot, "a"),
                     identity (stateful::object_kind_t::actor, "é"),
                     identity (stateful::object_kind_t::actor, "z")});
        require (materialized.has_value () && materialized->size () == 3,
                 "golden inventory must materialize");
        if (materialized && materialized->size () == 3) {
            require ((*materialized)[0].owner.key == "z"
                       && (*materialized)[0].owner.kind == stateful::object_kind_t::actor,
                     "participant 1 must be actor:z");
            require ((*materialized)[1].owner.key == "é"
                       && (*materialized)[1].owner.kind == stateful::object_kind_t::actor,
                     "participant 2 must be actor:é");
            require ((*materialized)[2].owner.key == "a"
                       && (*materialized)[2].owner.kind == stateful::object_kind_t::user_spot,
                     "participant 3 must be spot:a");
            require ((*materialized)[1].pending_application.size () == 1
                       && (*materialized)[1].pending_application.front ().sequence == 1,
                     "saved work must land on participant 2 (actor:é)");
            require ((*materialized)[2].timers.size () == 1
                       && (*materialized)[2].timers.front ().pending_ticks.size () == 1,
                     "the timer and its pending tick must land on spot:a");
        }
    }

    if (failures != 0) {
        std::cerr << failures << " golden conformance failure(s)\n";
        return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
}
