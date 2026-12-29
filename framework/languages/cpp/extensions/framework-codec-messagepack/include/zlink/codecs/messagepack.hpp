/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/configuration/framework_options.hpp>
#include <zlink/framework/codecs/messagepack_profile.hpp>

namespace zlink::framework_codecs
{

class messagepack_codec_extension_t
{
  public:
    template <typename TBuilder> void register_framework_codecs (TBuilder &codecs) const
    {
        (void) codecs;
    }

  public:
    template <typename TPayload, typename TBuilder>
    static void register_payload_serializer (TBuilder &codecs)
    {
        codecs.template add_serializer<TPayload> (
          [] (const TPayload &value) {
              const auto bytes = zlink::framework::detail::messagepack_profile::encode (value);
              return zlink::framework::detail::encoded_payload_from_raw (
                zlink::message_t::from (bytes));
          },
          [] (const zlink::framework::encoded_payload_t &payload) {
              return zlink::framework::detail::messagepack_profile::decode<TPayload> (
                zlink::framework::detail::encoded_payload_to_raw (payload).to_bytes ());
          },
          "application/x-msgpack");
    }
};

inline messagepack_codec_extension_t messagepack ()
{
    return {};
}

template <typename TPayload, typename... TPayloads>
messagepack_codec_extension_t messagepack () = delete;

} // namespace zlink::framework_codecs
