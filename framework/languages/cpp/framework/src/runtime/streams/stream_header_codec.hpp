/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/detail/stream_unreliable_header.hpp>

#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/errors/result.hpp>
#include <zlink/framework/contracts/streams/stream.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace zlink::framework::detail
{
struct stream_header_fields_t
{
    stream_message_kind_t kind;
    stream_codec_t codec;
    stream_header_flags_t flags;
    std::optional<std::uint64_t> request_seq;
    std::string_view packet_name;
    std::optional<std::string_view> correlation_id;
    std::optional<std::string_view> flow_id;
    std::optional<flow_origin_t> flow_origin;
    std::optional<std::uint16_t> actor_slot;
    std::optional<zlink::detail::stream_wire::unreliable_fields_t> unreliable = std::nullopt;
};

// Borrows sender fields only for the synchronous measure/write call.
struct stream_header_view_t : stream_header_fields_t
{
    const std::map<std::string, std::string> &metadata;
};

// Returned text and metadata callback arguments borrow the input bytes.
// The callback runs synchronously and can receive entries before a later parse error.
result_t<stream_header_fields_t> decode_stream_header_view (
  std::span<const std::byte> bytes,
  bool capture_flow,
  const std::function<void (std::string_view, std::string_view)> &on_metadata,
  bool *forbidden_datagram_kind = nullptr);

void propagate_stream_header_flow (stream_header_view_t &header);
result_t<zlink::message_t> encode_stream_header_message (const stream_header_view_t &header);
} // namespace zlink::framework::detail
