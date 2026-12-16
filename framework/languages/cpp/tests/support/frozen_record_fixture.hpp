/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/relocation_envelope_codec.hpp"

#include <service-wire-v1.pb.h>

#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/wire_format_lite.h>

#include <cstdint>
#include <span>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace zlink::framework::tests
{
namespace frozen_pb = ::zlink::framework::service::v1;

inline std::vector<std::uint8_t>
frame_relocation_record (const frozen_pb::RelocationRecordHeader &header,
                         std::span<const std::uint8_t> payload = {})
{
    const auto bytes = header.SerializeAsString ();
    std::vector<std::uint8_t> result (
      google::protobuf::io::CodedOutputStream::VarintSize64 (bytes.size ()));
    google::protobuf::io::CodedOutputStream::WriteVarint64ToArray (bytes.size (), result.data ());
    result.insert (result.end (), bytes.begin (), bytes.end ());
    result.insert (result.end (), payload.begin (), payload.end ());
    return result;
}

inline std::vector<std::uint8_t> frame_saved_turn (const frozen_pb::FrozenRecord &record,
                                                   std::span<const std::uint8_t> payload = {})
{
    frozen_pb::RelocationRecordHeader header;
    header.set_payload_length (payload.size ());
    auto &work = *header.mutable_saved_work ();
    work.set_participant_id (1);
    work.set_order (1);
    *work.mutable_record () = record;
    return frame_relocation_record (header, payload);
}

inline frozen_pb::FrozenRecord saved_turn_header (std::span<const std::uint8_t> bytes)
{
    google::protobuf::io::CodedInputStream input (bytes.data (), static_cast<int> (bytes.size ()));
    std::uint32_t size = 0;
    std::string serialized;
    frozen_pb::RelocationRecordHeader header;
    if (!input.ReadVarint32 (&size) || !input.ReadString (&serialized, size)
        || !header.ParseFromString (serialized) || !header.has_saved_work ())
        throw std::runtime_error ("fixture has no saved turn header");
    return header.saved_work ().record ();
}

// Extract the original length-delimited field body from an independently framed test vector.
inline std::string_view fixture_message_field (std::string_view bytes, int field_number)
{
    using google::protobuf::internal::WireFormatLite;
    google::protobuf::io::CodedInputStream input (
      reinterpret_cast<const std::uint8_t *> (bytes.data ()), static_cast<int> (bytes.size ()));
    const auto wanted =
      WireFormatLite::MakeTag (field_number, WireFormatLite::WIRETYPE_LENGTH_DELIMITED);
    while (const auto tag = input.ReadTag ()) {
        if (tag == wanted) {
            int size = 0;
            if (input.ReadVarintSizeAsInt (&size) && input.Skip (size))
                return bytes.substr (input.CurrentPosition () - size, size);
            break;
        }
        if (!WireFormatLite::SkipField (&input, tag))
            break;
    }
    throw std::runtime_error ("fixture is missing a length-delimited protobuf field");
}

inline std::string_view fixture_byte_view (std::span<const std::uint8_t> bytes)
{
    return {reinterpret_cast<const char *> (bytes.data ()), bytes.size ()};
}

inline std::vector<std::vector<std::uint8_t>>
relocation_frame_bytes (const runtime::protocol::relocation_control_t &control)
{
    namespace wire = runtime::protocol;
    if (const auto *data = std::get_if<wire::relocation_data_t> (&control)) {
        const auto parts = wire::encode_relocation_data_parts (*data);
        std::vector<std::vector<std::uint8_t>> frames;
        frames.reserve (parts.size ());
        for (const auto &part : parts) {
            const auto bytes = wire::message_bytes (part);
            frames.emplace_back (bytes.begin (), bytes.end ());
        }
        return frames;
    }
    return {wire::encode_relocation_service_record (control)};
}

inline std::string_view received_frozen_record (std::span<const std::uint8_t> bytes)
{
    const auto relocation_data = fixture_message_field (
      fixture_byte_view (bytes), frozen_pb::ServiceRecord::kRelocationDataFieldNumber);
    return fixture_message_field (relocation_data, frozen_pb::RelocationData::kRecordFieldNumber);
}

inline std::string_view saved_turn_record_bytes (std::span<const std::uint8_t> bytes)
{
    google::protobuf::io::CodedInputStream input (bytes.data (), static_cast<int> (bytes.size ()));
    int size = 0;
    if (!input.ReadVarintSizeAsInt (&size) || !input.Skip (size))
        throw std::runtime_error ("fixture has a truncated saved turn header");
    const auto header = fixture_byte_view (bytes).substr (input.CurrentPosition () - size, size);
    const auto work =
      fixture_message_field (header, frozen_pb::RelocationRecordHeader::kSavedWorkFieldNumber);
    return fixture_message_field (work, frozen_pb::SavedWorkEntry::kRecordFieldNumber);
}

// Exercise the production stream writer and return its final SavedWork frame as a test fixture.
inline std::vector<std::uint8_t>
encode_saved_turn_fixture (const runtime::protocol::stored_frozen_record_t &record)
{
    namespace wire = runtime::protocol;
    const wire::relocation_envelope_t envelope{
      {1, 1},
      {wire::relocation_object_kind_t::instance_spot, "fixture", "fixture", 1, 0},
      1,
      {{1, false, {}}},
      {{1, 1, record}},
      {},
      {},
      {}};
    const auto bytes = wire::encode_relocation_envelope (envelope);
    google::protobuf::io::CodedInputStream input (bytes.data (), static_cast<int> (bytes.size ()));
    // The first two records are Root and absent ApplicationState, with zero payload length.
    for (int index = 0; index < 2; ++index) {
        int size = 0;
        if (!input.ReadVarintSizeAsInt (&size) || !input.Skip (size))
            throw std::runtime_error ("fixture has a truncated relocation prefix");
    }
    return {bytes.begin () + input.CurrentPosition (), bytes.end ()};
}

inline std::vector<std::uint8_t>
encode_saved_turn_fixture (const runtime::protocol::frozen_record_t &record)
{
    return encode_saved_turn_fixture (runtime::protocol::freeze_saved_record (record));
}

inline std::vector<std::uint8_t>
encode_saved_turn_fixture (const runtime::protocol::frozen_application_record_t &record)
{
    return encode_saved_turn_fixture (runtime::protocol::freeze_saved_record (record));
}

inline runtime::protocol::frozen_record_t
make_saved_application_fixture (const runtime::protocol::frozen_application_record_t &record)
{
    (void) encode_saved_turn_fixture (record);
    return runtime::protocol::summarize_frozen_application_record (record);
}

inline std::uint32_t reference_boundary_crc32c (std::string_view bytes)
{
    std::uint32_t crc = 0xffffffffu;
    for (const unsigned char byte : bytes) {
        for (unsigned bit = 0; bit != 8; ++bit) {
            const bool feedback = ((crc >> 31u) ^ (byte >> bit)) & 1u;
            crc <<= 1u;
            if (feedback)
                crc ^= 0x1edc6f41u;
        }
    }
    std::uint32_t reflected = 0;
    for (unsigned bit = 0; bit != 32; ++bit)
        reflected |= ((~crc >> bit) & 1u) << (31u - bit);
    return reflected;
}
}
