/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_QUIC_SEND_BUFFERS_HPP
#define ZLINK_QUIC_SEND_BUFFERS_HPP

#include <msquic.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

namespace zlink
{
namespace quic
{
inline size_t send_buffer_count (size_t size_)
{
    return size_ == 0 ? 1 : 1 + (size_ - 1) / UINT32_MAX;
}

template <typename Submit>
inline size_t submit_send_buffers (QUIC_BUFFER *buffers_, size_t count_,
                                   Submit submit_)
{
    size_t submitted = 0;
    while (submitted < count_ && submit_ (buffers_ + submitted))
        ++submitted;
    return submitted;
}

inline size_t remaining_after_send_complete (size_t remaining_)
{
    return remaining_ - 1;
}

inline void make_send_buffers (uint8_t *data_,
                               size_t size_,
                               QUIC_BUFFER *buffers_)
{
    size_t offset = 0;
    do {
        const size_t length = std::min (size_ - offset,
                                        static_cast<size_t> (UINT32_MAX));
        *buffers_++ = {static_cast<uint32_t> (length),
                       reinterpret_cast<uint8_t *> (
                         reinterpret_cast<uintptr_t> (data_) + offset)};
        offset += length;
    } while (offset < size_);
}
}
}

#endif
