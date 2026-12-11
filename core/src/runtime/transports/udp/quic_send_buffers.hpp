/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_QUIC_SEND_BUFFERS_HPP
#define ZLINK_QUIC_SEND_BUFFERS_HPP

#include <msquic.h>

#include <cstddef>
#include <cstdint>
#include <vector>

namespace zlink
{
namespace quic
{
inline std::vector<QUIC_BUFFER> make_send_buffers (const uint8_t *data_,
                                                   size_t size_)
{
    std::vector<QUIC_BUFFER> buffers;
    if (size_ > UINT32_MAX)
        return buffers;
    buffers.push_back ({static_cast<uint32_t> (size_),
                        const_cast<uint8_t *> (data_)});
    return buffers;
}
}
}

#endif
