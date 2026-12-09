/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/detail/protobuf_payload.hpp>
#include <zlink/framework/codecs/json_stream_connector.hpp>
#include <zlink/stream_connector/contracts/zlink_stream_codec.hpp>

#include <google/protobuf/message_lite.h>

#include <cstdint>
#include <span>
#include <stdexcept>
#include <type_traits>
#include <vector>

namespace zlink::framework_codecs
{

class protobuf_codec_extension_t : public zlink::stream_connector::typed_codec_t
{
  public:
    zlink::stream_connector::codec_t codec_id () const noexcept override
    {
        return zlink::stream_connector::codec_t::protobuf;
    }

    std::vector<std::uint8_t> encode (const std::vector<std::uint8_t> &payload) const override
    {
        return payload;
    }

    std::vector<std::uint8_t> decode (const std::vector<std::uint8_t> &payload) const override
    {
        return payload;
    }
};

inline protobuf_codec_extension_t protobuf ()
{
    return {};
}

} // namespace zlink::framework_codecs

namespace zlink::stream_connector::codecs
{

template <typename T>
    requires std::is_base_of_v<google::protobuf::MessageLite, T>
struct codec_traits<T>
{
    static constexpr codec_t codec = codec_t::protobuf;

    static std::vector<std::uint8_t> encode (const T &value)
    {
        return zlink::detail::protobuf::serialize_protobuf (value).to_bytes ();
    }

    static T decode (const std::vector<std::uint8_t> &payload)
    {
        T value;
        const auto bytes = std::as_bytes (
          std::span<const std::uint8_t> (payload.data (), payload.size ()));
        zlink::detail::protobuf::parse_protobuf (value, bytes);
        return value;
    }

    static T decode_message_pack (const std::vector<std::uint8_t> &)
    {
        throw std::runtime_error ("protobuf payload cannot be decoded as MessagePack");
    }
};

} // namespace zlink::stream_connector::codecs
