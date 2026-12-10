/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace zlink::stream_connector
{

class compression_codec_t
{
  public:
    virtual ~compression_codec_t () = default;

    virtual std::vector<std::uint8_t> compress (const std::vector<std::uint8_t> &payload) const = 0;
    /// Decodes a payload using the size encoded by the compression format.
    virtual std::vector<std::uint8_t>
    decompress (const std::vector<std::uint8_t> &payload) const = 0;
};

std::shared_ptr<const compression_codec_t> lz4_compression_codec ();

} // namespace zlink::stream_connector
