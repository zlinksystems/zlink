/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/configuration/framework_options.hpp>
#include <zlink/stream_connector/contracts/zlink_stream_codec.hpp>

namespace zlink::framework_codecs
{

/// Register once with the server or inject into connector_options_t::typed_codec.
/// Both surfaces serialize typed values before the byte-oriented codec hook.
class messagepack_codec_extension_t : public zlink::stream_connector::typed_codec_t
{
  public:
    template <typename TBuilder> void register_framework_codecs (TBuilder &codecs) const
    {
        using key = zlink::framework::detail::messagepack_registration_key_t;
        codecs.template add_serializer<key> (
          [] (const key &) -> zlink::framework::encoded_payload_t {
              throw std::logic_error ("MessagePack registration marker");
          },
          [] (const zlink::framework::encoded_payload_t &) -> key {
              throw std::logic_error ("MessagePack registration marker");
          },
          zlink::detail::messagepack_profile::content_type);
    }

    zlink::stream_connector::codec_t codec_id () const noexcept override
    {
        return zlink::stream_connector::codec_t::message_pack;
    }

    std::vector<std::uint8_t> encode (const std::vector<std::uint8_t> &payload) const override
    {
        return payload;
    }

    std::vector<std::uint8_t> decode (const std::vector<std::uint8_t> &payload) const override
    {
        return payload;
    }

    template <typename TPayload, typename TBuilder>
    static void register_payload_serializer (TBuilder &codecs)
    {
        const auto serializer = zlink::framework::detail::messagepack_serializer<TPayload> ();
        codecs.template add_serializer<TPayload> (
          [serializer] (const TPayload &value) { return serializer.serialize (value); },
          [serializer] (const zlink::framework::encoded_payload_t &payload) {
              return serializer.deserialize (payload);
          },
          zlink::detail::messagepack_profile::content_type);
    }
};

inline messagepack_codec_extension_t messagepack ()
{
    return {};
}

template <typename TPayload, typename... TPayloads>
messagepack_codec_extension_t messagepack () = delete;

} // namespace zlink::framework_codecs
