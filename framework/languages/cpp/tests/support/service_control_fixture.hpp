/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_record_codec.hpp"

#include <stdexcept>

namespace zlink::framework::test
{
inline service::v1::ServiceRecord decode_service_control (std::span<const std::uint8_t> bytes,
                                                          std::size_t frames = 1)
{
    service::v1::ServiceRecord record;
    if (!runtime::protocol::parse_service_record_head (bytes, record))
        throw std::runtime_error ("invalid control head");
    runtime::protocol::validate_service_record (record, frames);
    return record;
}
}
