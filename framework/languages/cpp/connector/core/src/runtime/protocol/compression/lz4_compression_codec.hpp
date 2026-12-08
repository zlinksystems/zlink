/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <zlink/stream_connector/contracts/compression.hpp>

#include <cstddef>

namespace zlink::stream_connector::detail
{

class lz4_compression_codec_t final : public zlink::stream_connector::compression_codec_t
{
  public:
    static bool available () noexcept;
    std::vector<std::uint8_t> compress (const std::vector<std::uint8_t> &payload) const override;
    std::vector<std::uint8_t> decompress (const std::vector<std::uint8_t> &payload) const override;
};

} // namespace zlink::stream_connector::detail
