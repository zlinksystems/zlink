/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_ASIO_ENGINE_PIPELINE_HPP_INCLUDED__
#define __ZLINK_ASIO_ENGINE_PIPELINE_HPP_INCLUDED__

#include "core/msg.hpp"

#include <memory>
#include <vector>

namespace zlink
{
struct asio_engine_pipeline_t
{
    asio_engine_pipeline_t () :
        last_read_bytes (0),
        io_error (false),
        read_pending (false),
        write_pending (false),
        handshake_pending (false),
        async_zero_copy (false),
        async_gather (false),
        in_read_drain (false),
        gather_header_size (0),
        gather_split_offset (0),
        gather_body (NULL),
        gather_body_size (0),
        read_buffer_ptr (NULL),
        last_read_request_size (0),
        stream_decoder_read_target_size (0),
        stream_decoder_read_target_max (0),
        stream_encoder_write_target_size (0),
        stream_encoder_write_target_max (0),
        stream_encoder_pending_resize_size (0)
    {
    }

    std::vector<unsigned char> read_buffer;
    std::vector<unsigned char> write_buffer;
    size_t last_read_bytes;
    msg_t tx_msg;
    bool io_error;
    bool read_pending;
    bool write_pending;
    bool handshake_pending;
    bool async_zero_copy;
    bool async_gather;
    bool in_read_drain;
    unsigned char gather_header[64];
    size_t gather_header_size;
    size_t gather_split_offset;
    const unsigned char *gather_body;
    size_t gather_body_size;
    std::shared_ptr<msg_t> gather_body_owner;
    unsigned char *read_buffer_ptr;
    size_t last_read_request_size;
    size_t stream_decoder_read_target_size;
    size_t stream_decoder_read_target_max;
    size_t stream_encoder_write_target_size;
    size_t stream_encoder_write_target_max;
    size_t stream_encoder_pending_resize_size;
};
}

#endif
