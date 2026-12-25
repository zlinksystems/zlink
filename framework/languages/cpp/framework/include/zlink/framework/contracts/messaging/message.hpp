/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/codecs/serializer.hpp>
#include <zlink/framework/contracts/detail/message_name.hpp>

#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <typeindex>
#include <type_traits>
#include <utility>

namespace zlink::framework
{

namespace runtime
{
class actor_client_impl_t;
class mesh_node_host_service_t;
} // namespace runtime

class actor_context_t;
class app_t;
class bound_session_t;
class message_t;
class session_actor_t;
class spot_actor_join_result_t;
class spot_create_response_t;
class spot_handler_registry_t;
class spot_node_builder_t;
class spot_manager_t;
template <typename TActor> class spot_t;

namespace detail
{
class actor_gateway_runtime_t;
class channel_runtime_t;
class mesh_node_runtime_t;
class spot_node_runtime_t;
class stream_runtime_t;
zlink::message_t message_to_raw (const message_t &message,
                                 const serializer_registry_t &serializers);
// Encoding a typed value updates packet_name. Already encoded or empty messages keep it.
zlink::message_t message_to_raw (const message_t &message,
                                 const serializer_registry_t &serializers,
                                 std::string &packet_name);
} // namespace detail

class message_t
{
  public:
    message_t () = default;

    /// Wraps a typed value for APIs that accept message_t. The value is encoded later through the
    /// serializer selected for TValue, so normal JSON payloads do not need per-message registration.
    template <typename TValue> static message_t from (TValue value)
    {
        using value_type = std::remove_cvref_t<TValue>;
        message_t wrapped;
        wrapped._type = std::type_index (typeid (value_type));
        wrapped._value = std::make_shared<value_type> (std::move (value));
        auto typed_value = std::static_pointer_cast<const value_type> (wrapped._value);
        wrapped._encoder = [typed_value] (const serializer_registry_t &serializers,
                                          std::string *packet_name) {
            const auto serializer = serializers.template get<value_type> ();
            auto encoded = serializer.serialize (*typed_value);
            if (packet_name)
                *packet_name =
                  detail::serializer_registry_access_t::request_plan (serializer)->message_name;
            return encoded;
        };
        wrapped._content_type = [] (const serializer_registry_t &serializers) {
            return serializers.template get<value_type> ().content_type ();
        };
        wrapped._decode = std::make_shared<decode_state_t> ();
        return wrapped;
    }

    template <typename TValue> TValue decode () const
    {
        using value_type = std::remove_cvref_t<TValue>;
        if (_value && _type == std::type_index (typeid (value_type))) {
            return *static_cast<const value_type *> (_value.get ());
        }
        const auto &serializers = require_serializers ();
        return decode_encoded<value_type> (serializers);
    }

    template <typename TValue> TValue decode (const serializer_registry_t &serializers) const
    {
        using value_type = std::remove_cvref_t<TValue>;
        if (_value && _type == std::type_index (typeid (value_type))) {
            return *static_cast<const value_type *> (_value.get ());
        }
        return decode_encoded<value_type> (serializers);
    }

    bool encoded () const noexcept { return static_cast<bool> (_raw_payload); }
    bool empty () const noexcept
    {
        if (_raw_payload) {
            return _raw_payload->encoded.empty ();
        }
        return !_value;
    }

  private:
    friend class detail::actor_gateway_runtime_t;
    friend class detail::channel_runtime_t;
    friend class detail::mesh_node_runtime_t;
    friend class detail::spot_node_runtime_t;
    friend class detail::stream_runtime_t;
    friend class runtime::actor_client_impl_t;
    friend class runtime::mesh_node_host_service_t;
    friend class app_t;
    friend zlink::message_t detail::message_to_raw (const message_t &message,
                                                    const serializer_registry_t &serializers);
    friend zlink::message_t detail::message_to_raw (const message_t &message,
                                                    const serializer_registry_t &serializers,
                                                    std::string &packet_name);
    friend class actor_context_t;
    friend class bound_session_t;
    friend class session_actor_t;
    friend class spot_actor_join_result_t;
    friend class spot_create_response_t;
    friend class spot_handler_registry_t;
    friend class spot_node_builder_t;
    friend class spot_manager_t;
    template <typename TActor> friend class spot_t;

    // `content_type` is what the received header announced; it must have static storage. A caller
    // that does not know it leaves it empty.
    static message_t from_raw (zlink::message_t message,
                               const serializer_registry_t *serializers = nullptr,
                               std::string_view content_type = {})
    {
        message_t wrapped;
        auto raw_payload = std::make_shared<raw_payload_state_t> ();
        raw_payload->content_type = content_type;
        raw_payload->encoded = detail::encoded_payload_from_raw (std::move (message));
        wrapped._decode = std::shared_ptr<decode_state_t> (raw_payload, &raw_payload->decode);
        wrapped._raw_payload = std::move (raw_payload);
        wrapped._serializers = serializers;
        return wrapped;
    }

    struct decode_state_t
    {
        std::mutex gate;
        bool attempted = false;
        std::type_index type{typeid (void)};
        std::shared_ptr<const void> value;
        std::exception_ptr failure;
    };

    struct raw_payload_state_t
    {
        encoded_payload_t encoded;
        decode_state_t decode;
        std::string_view content_type;
    };

    template <typename TValue>
    TValue decode_encoded (const serializer_registry_t &serializers) const
    {
        using value_type = std::remove_cvref_t<TValue>;
        if (!_decode) {
            return with_encoded_payload (serializers, [&] (const encoded_payload_t &payload) {
                return serializers.template get<value_type> ().deserialize (payload);
            });
        }

        std::lock_guard lock (_decode->gate);
        if (_decode->attempted) {
            if (_decode->failure)
                std::rethrow_exception (_decode->failure);
            if (_decode->type != std::type_index (typeid (value_type))) {
                throw framework_exception_t (
                  framework_error_kind_t::protocol_error,
                  "framework message was already decoded as another payload type");
            }
            if constexpr (std::is_copy_constructible_v<value_type>) {
                return *static_cast<const value_type *> (_decode->value.get ());
            }
            throw framework_exception_t (
              framework_error_kind_t::protocol_error,
              "decoded framework message payload is not copy constructible");
        }

        _decode->attempted = true;
        _decode->type = std::type_index (typeid (value_type));
        try {
            auto decoded =
              with_encoded_payload (serializers, [&] (const encoded_payload_t &payload) {
                  return serializers.template get<value_type> ().deserialize (payload);
              });
            if constexpr (std::is_copy_constructible_v<value_type>) {
                _decode->value = std::make_shared<const value_type> (decoded);
            }
            return decoded;
        }
        catch (...) {
            _decode->value.reset ();
            _decode->failure = std::current_exception ();
            throw;
        }
    }

    template <typename TVisitor>
    auto with_encoded_payload (const serializer_registry_t &serializers,
                               TVisitor &&visitor,
                               std::string *packet_name = nullptr) const
      -> std::invoke_result_t<TVisitor, const encoded_payload_t &>
    {
        using result_type = std::invoke_result_t<TVisitor, const encoded_payload_t &>;
        static_assert (!std::is_reference_v<result_type>,
                       "encoded payload visitor result must own its value");
        if (_raw_payload) {
            return std::forward<TVisitor> (visitor) (_raw_payload->encoded);
        }
        encoded_payload_t encoded;
        if (!_value) {
            return std::forward<TVisitor> (visitor) (encoded);
        }
        if (_encoder) {
            encoded = _encoder (serializers, packet_name);
        } else {
            encoded = serializers.serialize (_type, _value.get ());
        }
        return std::forward<TVisitor> (visitor) (encoded);
    }

    zlink::message_t to_raw () const
    {
        const auto &serializers = require_serializers ();
        return with_encoded_payload (serializers, [] (const encoded_payload_t &payload) {
            return detail::encoded_payload_to_raw (payload);
        });
    }

    zlink::message_t to_raw (const serializer_registry_t &serializers,
                             std::string *packet_name = nullptr) const
    {
        return with_encoded_payload (
          serializers,
          [] (const encoded_payload_t &payload) {
              return detail::encoded_payload_to_raw (payload);
          },
          packet_name);
    }

    std::shared_ptr<raw_payload_state_t> _raw_payload;
    std::shared_ptr<decode_state_t> _decode;
    std::shared_ptr<const void> _value;
    std::type_index _type = std::type_index (typeid (void));
    std::function<encoded_payload_t (const serializer_registry_t &, std::string *)> _encoder;
    std::string (*_content_type) (const serializer_registry_t &) = nullptr;
    const serializer_registry_t *_serializers = nullptr;

    bool typed () const noexcept { return static_cast<bool> (_encoder); }

    // False for a message that arrived without its content type; `content_type` then says JSON.
    bool knows_content_type () const noexcept
    {
        return typed () || (_raw_payload && !_raw_payload->content_type.empty ());
    }

    // The content type of the encoded payload. The serializer that encodes a typed value names it;
    // a type index alone cannot tell a Protobuf message from a JSON one.
    std::string content_type (const serializer_registry_t &serializers) const
    {
        if (_content_type)
            return _content_type (serializers);
        if (_raw_payload && !_raw_payload->content_type.empty ())
            return std::string (_raw_payload->content_type);
        return serializers.content_type (_type);
    }

    const serializer_registry_t &require_serializers () const
    {
        if (_serializers == nullptr) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "framework message has no serializer registry");
        }
        return *_serializers;
    }
};

namespace detail
{
inline zlink::message_t message_to_raw (const message_t &message,
                                        const serializer_registry_t &serializers)
{
    return message.to_raw (serializers);
}

inline zlink::message_t message_to_raw (const message_t &message,
                                        const serializer_registry_t &serializers,
                                        std::string &packet_name)
{
    return message.to_raw (serializers, &packet_name);
}
} // namespace detail

} // namespace zlink::framework
