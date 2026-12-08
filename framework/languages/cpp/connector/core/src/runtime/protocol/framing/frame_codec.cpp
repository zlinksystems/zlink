/* SPDX-License-Identifier: Apache-2.0 */

#include "runtime/protocol/framing/frame_codec.hpp"

#include <limits>

namespace zlink::stream_connector::detail
{

namespace
{

void write_prefix (std::vector<std::uint8_t> &frame,
                   std::size_t header_size,
                   std::size_t payload_size)
{
    frame.push_back (static_cast<std::uint8_t> ((header_size >> 8) & 0xff));
    frame.push_back (static_cast<std::uint8_t> (header_size & 0xff));
    frame.push_back (static_cast<std::uint8_t> ((payload_size >> 24) & 0xff));
    frame.push_back (static_cast<std::uint8_t> ((payload_size >> 16) & 0xff));
    frame.push_back (static_cast<std::uint8_t> ((payload_size >> 8) & 0xff));
    frame.push_back (static_cast<std::uint8_t> (payload_size & 0xff));
}

} // namespace

result_t<std::vector<std::uint8_t>> frame_codec_t::encode_prefix (std::size_t header_size,
                                                                  std::size_t payload_size)
{
    if (header_size > std::numeric_limits<std::uint16_t>::max ()) {
        return result_t<std::vector<std::uint8_t>>::failure (error_code_t::validation_failed,
                                                             "Header exceeds u16 header_size.");
    }
    if (payload_size > std::numeric_limits<std::uint32_t>::max ()) {
        return result_t<std::vector<std::uint8_t>>::failure (error_code_t::validation_failed,
                                                             "Payload exceeds u32 payload_size.");
    }
    std::vector<std::uint8_t> prefix;
    prefix.reserve (prefix_size);
    write_prefix (prefix, header_size, payload_size);
    return result_t<std::vector<std::uint8_t>>::success (std::move (prefix));
}

result_t<std::vector<std::uint8_t>> frame_codec_t::encode (const std::vector<std::uint8_t> &header,
                                                           const std::vector<std::uint8_t> &payload)
{
    auto prefix = encode_prefix (header.size (), payload.size ());
    if (!prefix) {
        return prefix;
    }
    std::vector<std::uint8_t> frame = std::move (prefix.value ());
    frame.reserve (prefix_size + header.size () + payload.size ());
    frame.insert (frame.end (), header.begin (), header.end ());
    frame.insert (frame.end (), payload.begin (), payload.end ());
    return result_t<std::vector<std::uint8_t>>::success (std::move (frame));
}

} // namespace zlink::stream_connector::detail
