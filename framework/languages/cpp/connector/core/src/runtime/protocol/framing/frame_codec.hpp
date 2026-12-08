/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <zlink/stream_connector/contracts/result.hpp>

#include <cstddef>
#include <cstdint>
#include <vector>

namespace zlink::stream_connector::detail
{

class frame_codec_t
{
  public:
    static constexpr std::size_t prefix_size = sizeof (std::uint16_t) + sizeof (std::uint32_t);

    static result_t<std::vector<std::uint8_t>> encode_prefix (std::size_t header_size,
                                                              std::size_t payload_size);
    static result_t<std::vector<std::uint8_t>> encode (const std::vector<std::uint8_t> &header,
                                                       const std::vector<std::uint8_t> &payload);
};

} // namespace zlink::stream_connector::detail
