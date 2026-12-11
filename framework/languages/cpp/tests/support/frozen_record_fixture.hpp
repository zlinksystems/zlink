/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <service-wire-v1.pb.h>

#include <google/protobuf/io/coded_stream.h>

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

inline std::vector<std::uint8_t>
frame_saved_turn (const frozen_pb::FrozenRecord &record,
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
