/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_record_codec.hpp"

namespace zlink::framework::test
{
inline service::v1::ServiceRecord decode_service_control (std::span<const std::uint8_t> bytes,
                                                          std::size_t frames = 1)
{
    service::v1::ServiceRecord record;
    if (!runtime::protocol::parse_service_record_head (bytes, record))
        throw runtime::protocol::service_wire_error_t ("invalid control head");
    runtime::protocol::validate_service_record (record, frames);
    return record;
}

inline runtime::protocol::bound_session_bind_t
decode_bound_session_bind (std::span<const std::uint8_t> bytes)
{
    const auto record = decode_service_control (bytes, 1);
    if (!record.has_bound_session_bind ())
        throw runtime::protocol::service_wire_error_t ("expected bound_session_bind command");
    return runtime::protocol::read_bound_session_bind (record.bound_session_bind ());
}

inline runtime::protocol::bound_session_close_t
decode_bound_session_close (std::span<const std::uint8_t> bytes)
{
    const auto record = decode_service_control (bytes, 1);
    if (!record.has_bound_session_close ())
        throw runtime::protocol::service_wire_error_t ("expected bound_session_close command");
    return runtime::protocol::read_bound_session_close (record.bound_session_close ());
}

inline runtime::protocol::actor_create_header_t
decode_actor_create_header (std::span<const std::uint8_t> bytes)
{
    const auto record = decode_service_control (bytes, 1);
    if (!record.has_actor_create ())
        throw runtime::protocol::service_wire_error_t ("expected actor_create command");
    return runtime::protocol::read_actor_create (record.actor_create ());
}

inline runtime::protocol::session_relocation_sealed_t
decode_session_relocation_sealed (std::span<const std::uint8_t> bytes)
{
    const auto record = decode_service_control (bytes, 1);
    if (!record.has_session_relocation_sealed ())
        throw runtime::protocol::service_wire_error_t (
          "expected session_relocation_sealed command");
    return runtime::protocol::read_session_relocation_sealed (record.session_relocation_sealed ());
}

inline runtime::protocol::reply_relay_ack_t
decode_reply_relay_ack (std::span<const std::uint8_t> bytes)
{
    const auto record = decode_service_control (bytes, 1);
    if (!record.has_reply_relay_ack ())
        throw runtime::protocol::service_wire_error_t ("expected reply_relay_ack command");
    return runtime::protocol::read_reply_relay_ack (record.reply_relay_ack ());
}
}
