/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_QUIC_SEND_BUFFERS_HPP
#define ZLINK_QUIC_SEND_BUFFERS_HPP

#include <msquic.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace zlink
{
namespace quic
{
inline std::vector<QUIC_BUFFER> make_send_buffers (uint8_t *data_,
                                                   size_t size_)
{
    std::vector<QUIC_BUFFER> buffers;
    const size_t count = size_ == 0 ? 1 : size_ / UINT32_MAX
                                         + (size_ % UINT32_MAX != 0);
    // A size_t-sized message cannot require more than UINT32_MAX buffers.
    buffers.reserve (count);
    size_t offset = 0;
    while (offset < size_) {
        const size_t length = std::min (size_ - offset,
                                        static_cast<size_t> (UINT32_MAX));
        buffers.push_back ({static_cast<uint32_t> (length),
                            reinterpret_cast<uint8_t *> (
                              reinterpret_cast<uintptr_t> (data_) + offset)});
        offset += length;
    }
    if (size_ == 0)
        buffers.push_back ({0, data_});
    return buffers;
}
}
}

#endif
