/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
#include <zlink/framework/detail/test_creation_probe.hpp>
#endif

#include <zlink/detail/protobuf_payload.hpp>
#include <zlink/detail/messagepack_profile.hpp>
#include <zlink/json_profile.hpp>

#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/detail/message_name.hpp>
#include <zlink/framework/contracts/errors/error.hpp>
#include <zlink/framework/codecs/json.hpp>

#include <google/protobuf/message_lite.h>

#include <exception>
#include <new>
#include <stdexcept>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <typeindex>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework
{

class encoded_payload_t;
class codec_registration_context_t;

namespace detail
{
struct request_type_plan_t
{
    std::string content_type;
    std::string message_name;
    std::string header_fields;
};

request_type_plan_t make_request_type_plan (std::string message_name, std::string content_type);

inline constexpr std::size_t serializer_send_type_cache_capacity = 1024;
class serializer_registry_state_t;
struct serializer_registry_access_t;
struct serializer_registry_test_access_t;
encoded_payload_t encoded_payload_from_raw (const zlink::message_t &message);
encoded_payload_t encoded_payload_from_raw (std::span<const std::byte> bytes);
encoded_payload_t encoded_payload_from_raw (zlink::message_t &&message);
zlink::message_t encoded_payload_to_raw (const encoded_payload_t &payload);
zlink::message_t encoded_payload_to_raw (encoded_payload_t &&payload);
struct wire_body_t;

inline bool &borrow_payload_active () noexcept
{
    static thread_local bool value = false;
    return value;
}

wire_body_t encoded_payload_to_wire_body (encoded_payload_t &&payload);

template <typename T> struct service_packet_codec_t;

struct messagepack_registration_key_t
{
};

struct protobuf_registration_key_t
{
};

template <typename T, typename = void> struct extension_serializer_traits_t
{
    static constexpr bool available = false;
};
} // namespace detail

class encoded_payload_t
{
  public:
    encoded_payload_t () = default;

    encoded_payload_t (const encoded_payload_t &other) :
        encoded_payload_t (zlink::message_t::from (other.bytes ()))
    {
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        detail::test_creation_probe::payload_copies.fetch_add (1, std::memory_order_relaxed);
#endif
    }

    encoded_payload_t &operator= (const encoded_payload_t &other)
    {
        if (this == &other)
            return *this;
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        detail::test_creation_probe::payload_copies.fetch_add (1, std::memory_order_relaxed);
#endif
        const auto source = other.bytes ();
        auto owned = zlink::message_t::from (source);
        if (!owned.valid ())
            throw std::bad_alloc ();
        _storage = std::move (owned);
        return *this;
    }

    encoded_payload_t (encoded_payload_t &&) noexcept = default;
    encoded_payload_t &operator= (encoded_payload_t &&) noexcept = default;

    static encoded_payload_t from_bytes (std::span<const std::byte> bytes)
    {
        return encoded_payload_t (zlink::message_t::from (bytes));
    }

    static encoded_payload_t from_bytes (std::span<const std::uint8_t> bytes)
    {
        return from_bytes (std::as_bytes (bytes));
    }

    static encoded_payload_t from_string (const std::string &text)
    {
        return from_bytes (std::as_bytes (std::span<const char> (text.data (), text.size ())));
    }

    std::span<const std::byte> bytes () const noexcept
    {
        if (const auto *message = std::get_if<zlink::message_t> (&_storage))
            return message->bytes ();
        return std::get<std::span<const std::byte>> (_storage);
    }
    std::vector<std::uint8_t> to_bytes () const
    {
        const auto source = bytes ();
        std::vector<std::uint8_t> result;
        result.reserve (source.size ());
        for (const auto byte : source) {
            result.push_back (static_cast<std::uint8_t> (byte));
        }
        return result;
    }

    std::string to_string () const
    {
        const auto source = bytes ();
        if (source.empty ())
            return {};
        return std::string (reinterpret_cast<const char *> (source.data ()), source.size ());
    }

    std::size_t size () const noexcept { return bytes ().size (); }
    bool empty () const noexcept { return bytes ().empty (); }

  private:
    friend class serializer_registry_t;
    friend class message_t;
    friend encoded_payload_t detail::encoded_payload_from_raw (const zlink::message_t &message);
    friend encoded_payload_t detail::encoded_payload_from_raw (std::span<const std::byte> bytes);
    friend encoded_payload_t detail::encoded_payload_from_raw (zlink::message_t &&message);
    friend zlink::message_t detail::encoded_payload_to_raw (const encoded_payload_t &payload);
    friend zlink::message_t detail::encoded_payload_to_raw (encoded_payload_t &&payload);
    friend detail::wire_body_t detail::encoded_payload_to_wire_body (encoded_payload_t &&payload);

    explicit encoded_payload_t (zlink::message_t &&message) : _storage (std::move (message))
    {
        if (!std::get<zlink::message_t> (_storage).valid ())
            throw std::bad_alloc ();
    }

    static encoded_payload_t from_text (std::string_view text)
    {
        return from_bytes (std::as_bytes (std::span<const char> (text.data (), text.size ())));
    }

    zlink::message_t to_raw () const
    {
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        detail::test_creation_probe::payload_copies.fetch_add (1, std::memory_order_relaxed);
#endif
        if (const auto *message = std::get_if<zlink::message_t> (&_storage))
            return message->copy ();
        return zlink::message_t::from (bytes ());
    }

    // Only the private raw-message bridge creates a borrowed view. Public
    // factories and copies keep value semantics by owning their bytes.
    std::variant<std::span<const std::byte>, zlink::message_t> _storage;
};

/// Encoded bytes and the media type chosen by the same typed serializer.
/// Keeping these values together prevents an erased type lookup from selecting
/// different wire metadata after serialization.
struct serialized_payload_t
{
    encoded_payload_t payload;
    std::string content_type;
};

namespace detail
{
inline encoded_payload_t encoded_payload_from_raw (std::span<const std::byte> bytes)
{
    encoded_payload_t payload;
    payload._storage = bytes;
    return payload;
}

inline encoded_payload_t encoded_payload_from_raw (const zlink::message_t &message)
{
    return encoded_payload_from_raw (message.bytes ());
}

inline encoded_payload_t encoded_payload_from_raw (zlink::message_t &&message)
{
    return encoded_payload_t (std::move (message));
}

inline zlink::message_t encoded_payload_to_raw (const encoded_payload_t &payload)
{
    return payload.to_raw ();
}

inline zlink::message_t encoded_payload_to_raw (encoded_payload_t &&payload)
{
    if (auto *message = std::get_if<zlink::message_t> (&payload._storage))
        return std::move (*message);
    return payload.to_raw ();
}
} // namespace detail

template <typename T> class serializer_t
{
  public:
    using serialize_fn_t = std::function<encoded_payload_t (const T &)>;
    using deserialize_fn_t = std::function<T (const encoded_payload_t &)>;

    serializer_t (serialize_fn_t serialize,
                  deserialize_fn_t deserialize,
                  std::string content_type) :
        _state (std::make_shared<const state_t> (state_t{
          std::move (serialize), std::move (deserialize),
          detail::make_request_type_plan (detail::message_name<T> (), std::move (content_type))}))
    {
    }

    encoded_payload_t serialize (const T &value) const
    {
        try {
            return _state->serialize (value);
        }
        catch (const framework_exception_t &) {
            throw;
        }
        catch (...) {
            std::throw_with_nested (detail::with_cause (detail::make_origin_exception (
              framework_error_kind_t::protocol_error, detail::failure_origin_t::payload_encode,
              "payload serialization failed")));
        }
    }

    serialized_payload_t serialize_with_content_type (const T &value) const
    {
        return serialized_payload_t{serialize (value), _state->plan.content_type};
    }

    T deserialize (const encoded_payload_t &payload) const
    {
        try {
            return _state->deserialize (payload);
        }
        catch (const framework_exception_t &) {
            throw;
        }
        catch (...) {
            std::throw_with_nested (detail::with_cause (detail::make_origin_exception (
              framework_error_kind_t::protocol_error, detail::failure_origin_t::payload_decode,
              "payload deserialization failed")));
        }
    }

    const std::string &content_type () const noexcept { return _state->plan.content_type; }

  private:
    friend struct detail::serializer_registry_access_t;
    struct state_t
    {
        serialize_fn_t serialize;
        deserialize_fn_t deserialize;
        detail::request_type_plan_t plan;
    };

    std::shared_ptr<const state_t> _state;
};

template <typename T>
struct detail::extension_serializer_traits_t<
  T,
  std::enable_if_t<std::is_base_of_v<google::protobuf::MessageLite, T>>>
{
    static constexpr bool available = true;
    using registration_key_type = detail::protobuf_registration_key_t;

    static serializer_t<T> make_serializer ()
    {
        return serializer_t<T> (
          [] (const T &value) {
              return detail::encoded_payload_from_raw (
                zlink::detail::protobuf::serialize_protobuf (value));
          },
          [] (const encoded_payload_t &payload) {
              T value;
              zlink::detail::protobuf::parse_protobuf (value, payload.bytes ());
              return value;
          },
          "application/x-protobuf");
    }
};

namespace detail
{
template <typename T> serializer_t<T> messagepack_serializer ()
{
    namespace mp = zlink::detail::messagepack_profile;
    return serializer_t<T> (
      [] (const T &value) {
          mp::bytes bytes;
          if (!mp::try_encode (value, bytes))
              throw std::invalid_argument ("Invalid MessagePack value for " + message_name<T> ());
          return encoded_payload_t::from_bytes (bytes);
      },
      [] (const encoded_payload_t &payload) {
          const auto bytes = payload.bytes ();
          T value{};
          if (!mp::try_decode (
                {reinterpret_cast<const std::uint8_t *> (bytes.data ()), bytes.size ()}, value))
              throw std::invalid_argument ("Invalid MessagePack payload for " + message_name<T> ());
          return value;
      },
      mp::content_type);
}
} // namespace detail

class serializer_registry_t
{
  public:
    using serialize_any_fn_t = std::function<encoded_payload_t (const void *)>;
    using deserialize_any_fn_t = std::function<void (const encoded_payload_t &, void *)>;

    serializer_registry_t ();
    ~serializer_registry_t ();

    serializer_registry_t (serializer_registry_t &&) noexcept;
    serializer_registry_t &operator= (serializer_registry_t &&) noexcept;
    serializer_registry_t (const serializer_registry_t &) = delete;
    serializer_registry_t &operator= (const serializer_registry_t &) = delete;

    /// Registers a serializer for a payload that cannot use the default JSON path.
    /// The content type is normalized to a parameter-free lowercase ASCII media type.
    /// A later registration replaces an earlier registration with the same normalized
    /// content type. Normal JSON payloads do not need per-message registration.
    template <typename T>
    serializer_registry_t &add (typename serializer_t<T>::serialize_fn_t serialize,
                                typename serializer_t<T>::deserialize_fn_t deserialize,
                                std::string content_type = "application/octet-stream")
    {
        return add_for_registration<T> (std::move (serialize), std::move (deserialize),
                                        std::move (content_type), std::nullopt);
    }

    /// Gets the serializer for T. The default JSON serializer reads dto_traits and enum_traits.
    template <typename T> serializer_t<T> get () const
    {
        const auto type = std::type_index (typeid (T));
        if (const auto cached = cached_serializer (type)) {
            return *std::static_pointer_cast<const serializer_t<T>> (cached);
        }

        auto selected = make_serializer<T> ();
        auto candidate = std::make_shared<const serializer_t<T>> (std::move (selected));
        const auto resolved = cache_serializer (type, candidate);
        return *std::static_pointer_cast<const serializer_t<T>> (resolved);
    }

    encoded_payload_t serialize (std::type_index type, const void *value) const;
    void deserialize (std::type_index type, const encoded_payload_t &payload, void *out) const;
    bool contains (std::type_index type) const;
    std::string content_type (std::type_index type) const;

  private:
    friend struct detail::serializer_registry_access_t;
    friend struct detail::serializer_registry_test_access_t;
    friend class codec_registration_context_t;

    template <typename T>
    [[noreturn]] static void throw_json_failure (detail::failure_origin_t origin,
                                                 const std::string &error)
    {
        throw detail::make_origin_exception (framework_error_kind_t::protocol_error, origin,
                                             "Message '" + detail::message_name<T> ()
                                               + "': " + error);
    }

    template <typename T> static encoded_payload_t encode_default_json (const T &value)
    {
        static_assert (zlink::detail::json_profile::validate_type<T> ());
        thread_local std::string scratch;
        std::string error;
        if (!zlink::detail::json_profile::try_encode (value, scratch, &error)) {
            if (scratch.capacity () > 65536)
                std::string{}.swap (scratch);
            throw_json_failure<T> (detail::failure_origin_t::payload_encode, error);
        }
        if (detail::borrow_payload_active () && scratch.capacity () <= 65536)
            return detail::encoded_payload_from_raw (
              std::as_bytes (std::span<const char> (scratch.data (), scratch.size ())));
        auto payload = encoded_payload_t::from_text (scratch);
        if (scratch.capacity () > 65536)
            std::string{}.swap (scratch);
        return payload;
    }

    template <typename T> static T decode_default_json (const encoded_payload_t &payload)
    {
        static_assert (zlink::detail::json_profile::validate_type<T> ());
        const auto bytes = payload.bytes ();
        const auto *begin = reinterpret_cast<const char *> (bytes.data ());
        const auto *end = begin == nullptr ? begin : begin + bytes.size ();
        std::string error;
        auto decoded = zlink::detail::json_profile::try_decode<T> (begin, end, &error);
        if (!decoded)
            throw_json_failure<T> (detail::failure_origin_t::payload_decode, error);
        return std::move (*decoded);
    }

    template <typename T>
    static constexpr bool is_default_json_type_v =
      !requires { detail::service_packet_codec_t<T>::make_serializer (); }
      && !detail::extension_serializer_traits_t<T>::available
      && zlink::detail::json_profile::is_json_candidate<T> ();

    template <typename T> serializer_t<T> make_serializer () const
    {
        const auto type = std::type_index (typeid (T));
        return [&] {
            auto registered = erased_serializer (type);
            if constexpr (!requires { detail::service_packet_codec_t<T>::make_serializer (); }
                          && !detail::extension_serializer_traits_t<T>::available) {
                const auto registration = messagepack_registration ();
                if (registration && (!registered || *registration > registered->registration)) {
                    if constexpr (zlink::detail::messagepack_profile::supported<T> ())
                        return detail::messagepack_serializer<T> ();
                    else if (!registered)
                        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                                     "Unsupported MessagePack type: "
                                                       + detail::message_name<T> ());
                }
            }
            if (!registered) {
                if constexpr (requires { detail::service_packet_codec_t<T>::make_serializer (); }) {
                    return detail::service_packet_codec_t<T>::make_serializer ();
                } else {
                    if constexpr (detail::extension_serializer_traits_t<T>::available) {
                        using traits_t = detail::extension_serializer_traits_t<T>;
                        const auto extension = erased_serializer (
                          std::type_index (typeid (typename traits_t::registration_key_type)));
                        if (extension) {
                            return traits_t::make_serializer ();
                        }
                    }
                    if constexpr (zlink::detail::json_profile::is_json_candidate<T> ()) {
                        static_assert (zlink::detail::json_profile::validate_type<T> ());
                        return serializer_t<T> (
                          [] (const T &value) { return encode_default_json<T> (value); },
                          [] (const encoded_payload_t &payload) {
                              return decode_default_json<T> (payload);
                          },
                          zlink::detail::json_profile::content_type);
                    } else {
                        return serializer_t<T> (
                          [] (const T &) -> encoded_payload_t {
                              throw_json_failure<T> (
                                detail::failure_origin_t::payload_encode,
                                "No serializer is registered for this payload type");
                          },
                          [] (const encoded_payload_t &) -> T {
                              throw framework_exception_t (
                                framework_error_kind_t::protocol_error,
                                "No serializer is registered for this payload type");
                          },
                          zlink::detail::json_profile::content_type);
                    }
                }
            }
            auto serialize = std::move (registered->serialize);
            auto deserialize = std::move (registered->deserialize);
            return serializer_t<T> (
              [serialize = std::move (serialize)] (const T &value) { return serialize (&value); },
              [deserialize = std::move (deserialize)] (const encoded_payload_t &payload) {
                  T value{};
                  deserialize (payload, &value);
                  return value;
              },
              std::move (registered->content_type));
        }();
    }

    explicit serializer_registry_t (std::shared_ptr<detail::serializer_registry_state_t> state) :
        _state (std::move (state))
    {
    }

    template <typename T>
    serializer_registry_t &
    add_for_registration (typename serializer_t<T>::serialize_fn_t serialize,
                          typename serializer_t<T>::deserialize_fn_t deserialize,
                          std::string content_type,
                          std::optional<std::size_t> registration)
    {
        return add_erased (
          std::type_index (typeid (T)),
          [serialize = std::move (serialize)] (const void *value) {
              return serialize (*static_cast<const T *> (value));
          },
          [deserialize = std::move (deserialize)] (const encoded_payload_t &payload, void *out) {
              *static_cast<T *> (out) = deserialize (payload);
          },
          std::move (content_type), registration);
    }

    struct erased_serializer_t
    {
        serialize_any_fn_t serialize;
        deserialize_any_fn_t deserialize;
        std::string content_type;
        std::size_t registration;
    };

    std::optional<std::size_t> messagepack_registration () const;
    std::optional<erased_serializer_t> erased_serializer (std::type_index type) const;
    std::shared_ptr<const void> cached_serializer (std::type_index type) const noexcept;
    std::shared_ptr<const void> cache_serializer (std::type_index type,
                                                  std::shared_ptr<const void> serializer) const;
    void clear_cached_serializers () noexcept;
    void set_resolved_serializer_cache_capacity_for_tests (std::size_t capacity) noexcept;
    void freeze () noexcept;
    std::size_t begin_registration ();

    serializer_registry_t &add_erased (std::type_index type,
                                       serialize_any_fn_t serialize,
                                       deserialize_any_fn_t deserialize,
                                       std::string content_type,
                                       std::optional<std::size_t> registration);

    std::shared_ptr<detail::serializer_registry_state_t> _state;
};

namespace detail
{

struct serializer_registry_access_t
{
    template <typename T>
    static std::shared_ptr<const request_type_plan_t>
    request_plan (const serializer_t<T> &serializer) noexcept
    {
        return {serializer._state, &serializer._state->plan};
    }
    static serializer_registry_t retain (const serializer_registry_t &registry)
    {
        return serializer_registry_t (registry._state);
    }

    static void freeze (serializer_registry_t &registry) noexcept { registry.freeze (); }
    static bool frozen (const serializer_registry_t &registry) noexcept;
    static bool only_default_serializers (const serializer_registry_t &registry) noexcept;
    template <typename T> static serializer_t<T> bind (const serializer_registry_t &registry)
    {
        return registry.make_serializer<T> ();
    }
    template <typename T>
    static bool uses_direct_default_json (const serializer_registry_t &registry) noexcept
    {
        if constexpr (serializer_registry_t::template is_default_json_type_v<T>)
            return only_default_serializers (registry);
        else
            return false;
    }
    template <typename T>
    static constexpr bool is_default_json_type_v =
      serializer_registry_t::template is_default_json_type_v<T>;
    template <typename T>
    static serialized_payload_t
    serialize_direct_with_content_type (const serializer_registry_t &registry, const T &value)
    {
        if constexpr (serializer_registry_t::template is_default_json_type_v<T>) {
            if (only_default_serializers (registry)) {
                return serialized_payload_t{
                  serializer_registry_t::template encode_default_json<T> (value),
                  zlink::detail::json_profile::content_type};
            }
        }
        return registry.template get<T> ().serialize_with_content_type (value);
    }
    template <typename T>
    static encoded_payload_t serialize_direct (const serializer_registry_t &registry,
                                               const T &value)
    {
        if constexpr (serializer_registry_t::template is_default_json_type_v<T>) {
            if (only_default_serializers (registry))
                return serializer_registry_t::template encode_default_json<T> (value);
        }
        return registry.template get<T> ().serialize (value);
    }
    template <typename T>
    static T deserialize_direct (const serializer_registry_t &registry,
                                 const encoded_payload_t &payload)
    {
        if constexpr (serializer_registry_t::template is_default_json_type_v<T>) {
            if (only_default_serializers (registry))
                return serializer_registry_t::template decode_default_json<T> (payload);
        }
        return registry.template get<T> ().deserialize (payload);
    }
    template <typename T>
    static T deserialize_default_json_payload (const zlink::message_t &message,
                                               std::string_view content_type)
    {
        if (!content_type.empty () && content_type != zlink::detail::json_profile::content_type)
            throw framework_exception_t (
              framework_error_kind_t::protocol_error,
              "inbound content type does not match the typed handler codec");
        return serializer_registry_t::template decode_default_json<T> (
          encoded_payload_from_raw (message));
    }
    template <typename T> static encoded_payload_t serialize_default_json_payload (const T &value)
    {
        return serializer_registry_t::template encode_default_json<T> (value);
    }
};

template <typename TPayload>
TPayload deserialize_typed_payload (const serializer_t<TPayload> &serializer,
                                    const zlink::message_t &message,
                                    std::string_view content_type)
{
    if (!content_type.empty () && content_type != serializer.content_type ())
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "inbound content type does not match the typed handler codec");
    return serializer.deserialize (encoded_payload_from_raw (message));
}

// A handler's immutable construction plan retains descriptors from its registry.
// Standalone invocations before host startup retain the ordinary registry path.
template <typename TRequest, typename TReply = void> struct handler_codec_plan_t
{
    bool request_direct_json = false;
    bool reply_direct_json = false;
    std::optional<serializer_t<TRequest>> request;
    using reply_t =
      std::conditional_t<std::is_void_v<TReply>, std::monostate, serializer_t<TReply>>;
    std::optional<reply_t> reply;
    void bind (serializer_registry_t &serializers)
    {
        if (!serializer_registry_access_t::frozen (serializers))
            return;
        if (serializer_registry_access_t::uses_direct_default_json<TRequest> (serializers)) {
            request_direct_json = true;
        } else {
            request = serializer_registry_access_t::bind<TRequest> (serializers);
        }
        if constexpr (!std::is_void_v<TReply>) {
            if (serializer_registry_access_t::uses_direct_default_json<TReply> (serializers))
                reply_direct_json = true;
            else
                reply = serializer_registry_access_t::bind<TReply> (serializers);
        }
    }
    TRequest deserialize (serializer_registry_t &serializers,
                          const zlink::message_t &message,
                          std::string_view wire_type) const
    {
        if constexpr (serializer_registry_access_t::template is_default_json_type_v<TRequest>) {
            if (request_direct_json) {
                return serializer_registry_access_t::deserialize_default_json_payload<TRequest> (
                  message, wire_type);
            }
        }
        return request
                 ? deserialize_typed_payload (*request, message, wire_type)
                 : deserialize_typed_payload (serializers.get<TRequest> (), message, wire_type);
    }
    template <typename TValue>
    encoded_payload_t serialize (serializer_registry_t &serializers, const TValue &value) const
    {
        if constexpr (!std::is_void_v<TReply>
                      && serializer_registry_access_t::template is_default_json_type_v<TReply>) {
            if (reply_direct_json)
                return serializer_registry_access_t::serialize_default_json_payload<TReply> (value);
        }
        return reply ? reply->serialize (value) : serializers.get<TValue> ().serialize (value);
    }
};

template <typename TPayload>
TPayload deserialize_typed_payload (serializer_registry_t &serializers,
                                    const zlink::message_t &message,
                                    std::string_view content_type)
{
    return deserialize_typed_payload (serializers.get<TPayload> (), message, content_type);
}

} // namespace detail

} // namespace zlink::framework
