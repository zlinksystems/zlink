/* SPDX-License-Identifier: Elastic-2.0 */

#include <zlink/json_profile.hpp>

#include <zlink/framework/contracts/codecs/serializer.hpp>

#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/state_lane.hpp"

#include <atomic>
#include <deque>
#include <limits>
#include <map>
#include <set>
#include <string_view>
#include <unordered_map>
#include <utility>

namespace zlink::framework::detail
{

struct serializer_descriptor_t
{
    serializer_registry_t::serialize_any_fn_t serialize;
    serializer_registry_t::deserialize_any_fn_t deserialize;
    std::string content_type;
    std::size_t registration = 0;
};

class serializer_registry_state_t
{
  public:
    using resolved_serializer_cache_t =
      std::unordered_map<std::type_index, std::shared_ptr<const void>>;

    std::map<std::type_index, serializer_descriptor_t> serializers;
    std::map<std::string, std::set<std::type_index>> types_by_content_type;
    std::deque<resolved_serializer_cache_t> resolved_versions{1};
    static_assert (std::atomic<const resolved_serializer_cache_t *>::is_always_lock_free);
    std::atomic<const resolved_serializer_cache_t *> resolved_serializers{
      &resolved_versions.front ()};

    runtime::state_lane_t resolved_serializers_lane;
    std::atomic_size_t resolved_serializer_cache_capacity{serializer_send_type_cache_capacity};
    std::atomic_bool frozen{false};
    std::atomic_bool has_custom_serializers{false};
    std::size_t next_registration = 1;
};

} // namespace zlink::framework::detail

namespace zlink::framework
{

namespace
{

bool is_media_type_token_character (unsigned char value) noexcept
{
    if ((value >= '0' && value <= '9') || (value >= 'A' && value <= 'Z')
        || (value >= 'a' && value <= 'z'))
        return true;
    constexpr std::string_view punctuation = "!#$%&'*+-.^_`|~";
    return punctuation.find (static_cast<char> (value)) != std::string_view::npos;
}

std::string normalize_content_type (std::string_view input)
{
    while (!input.empty () && (input.front () == ' ' || input.front () == '\t'))
        input.remove_prefix (1);
    while (!input.empty () && (input.back () == ' ' || input.back () == '\t'))
        input.remove_suffix (1);

    const auto slash = input.find ('/');
    if (slash == std::string_view::npos || slash == 0 || slash + 1 == input.size ()
        || input.find ('/', slash + 1) != std::string_view::npos) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "codec content type must be a parameter-free ASCII type/subtype");
    }

    std::string normalized;
    normalized.reserve (input.size ());
    for (std::size_t index = 0; index < input.size (); ++index) {
        const auto value = static_cast<unsigned char> (input[index]);
        if (index == slash) {
            normalized.push_back ('/');
            continue;
        }
        if (!is_media_type_token_character (value)) {
            throw framework_exception_t (
              framework_error_kind_t::protocol_error,
              "codec content type must be a parameter-free ASCII type/subtype");
        }
        normalized.push_back (value >= 'A' && value <= 'Z' ? static_cast<char> (value + ('a' - 'A'))
                                                           : static_cast<char> (value));
    }
    return normalized;
}

} // namespace

serializer_registry_t::serializer_registry_t () :
    _state (std::make_shared<detail::serializer_registry_state_t> ())
{
    add_erased (
      std::type_index (typeid (detail::protobuf_registration_key_t)),
      [] (const void *) -> encoded_payload_t {
          throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                       "Protobuf registration marker cannot serialize payloads");
      },
      [] (const encoded_payload_t &, void *) {
          throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                       "Protobuf registration marker cannot deserialize payloads");
      },
      "application/x-protobuf", begin_registration ());
    _state->has_custom_serializers.store (false, std::memory_order_release);
}

serializer_registry_t::~serializer_registry_t () = default;

serializer_registry_t::serializer_registry_t (serializer_registry_t &&) noexcept = default;

serializer_registry_t &
serializer_registry_t::operator= (serializer_registry_t &&) noexcept = default;

serializer_registry_t &serializer_registry_t::add_erased (std::type_index type,
                                                          serialize_any_fn_t serialize,
                                                          deserialize_any_fn_t deserialize,
                                                          std::string content_type,
                                                          std::optional<std::size_t> registration)
{
    if (_state->frozen.load (std::memory_order_acquire)) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "codec registry is immutable after runtime startup");
    }
    auto normalized = normalize_content_type (content_type);
    const auto registration_id = registration ? *registration : begin_registration ();

    if (const auto existing = _state->serializers.find (type);
        existing != _state->serializers.end ()) {
        const auto indexed = _state->types_by_content_type.find (existing->second.content_type);
        if (indexed != _state->types_by_content_type.end ()) {
            indexed->second.erase (type);
            if (indexed->second.empty ())
                _state->types_by_content_type.erase (indexed);
        }
        _state->serializers.erase (existing);
    }

    if (const auto existing = _state->types_by_content_type.find (normalized);
        existing != _state->types_by_content_type.end ()) {
        const auto first = _state->serializers.find (*existing->second.begin ());
        if (first != _state->serializers.end () && first->second.registration != registration_id) {
            for (const auto &replaced_type : existing->second)
                _state->serializers.erase (replaced_type);
            _state->types_by_content_type.erase (existing);
        }
    }

    _state->serializers.insert_or_assign (
      type, detail::serializer_descriptor_t{std::move (serialize), std::move (deserialize),
                                            normalized, registration_id});
    _state->types_by_content_type[normalized].insert (type);
    _state->has_custom_serializers.store (true, std::memory_order_release);
    // A replaced codec can match payload types beyond its registration key.
    clear_cached_serializers ();
    return *this;
}

std::size_t serializer_registry_t::begin_registration ()
{
    if (_state->next_registration == std::numeric_limits<std::size_t>::max ()) {
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "codec registration identity is exhausted");
    }
    return _state->next_registration++;
}

std::shared_ptr<const void>
serializer_registry_t::cached_serializer (std::type_index type) const noexcept
{
    const auto *cache = _state->resolved_serializers.load (std::memory_order_acquire);
    const auto found = cache->find (type);
    return found == cache->end () ? nullptr : found->second;
}

std::shared_ptr<const void>
serializer_registry_t::cache_serializer (std::type_index type,
                                         std::shared_ptr<const void> serializer) const
{
    return _state->resolved_serializers_lane
      .run ([&] {
          const auto *current = _state->resolved_serializers.load (std::memory_order_acquire);
          if (const auto found = current->find (type); found != current->end ())
              return found->second;

          if (current->size ()
              >= _state->resolved_serializer_cache_capacity.load (std::memory_order_acquire))
              return serializer;

          auto next = *current;
          next.emplace (type, std::move (serializer));
          const auto resolved = next.at (type);
          _state->resolved_versions.push_back (std::move (next));
          _state->resolved_serializers.store (&_state->resolved_versions.back (),
                                              std::memory_order_release);
          return resolved;
      })
      .get ();
}

void serializer_registry_t::clear_cached_serializers () noexcept
{
    _state->resolved_serializers_lane
      .run ([this] {
          const auto *current = _state->resolved_serializers.load (std::memory_order_acquire);
          if (current->empty ())
              return;
          _state->resolved_versions.emplace_back ();
          _state->resolved_serializers.store (&_state->resolved_versions.back (),
                                              std::memory_order_release);
      })
      .get ();
}

void serializer_registry_t::set_resolved_serializer_cache_capacity_for_tests (
  std::size_t capacity) noexcept
{
    _state->resolved_serializer_cache_capacity.store (capacity, std::memory_order_release);
}

bool detail::serializer_registry_access_t::frozen (const serializer_registry_t &registry) noexcept
{
    return registry._state->frozen.load (std::memory_order_acquire);
}

bool detail::serializer_registry_access_t::only_default_serializers (
  const serializer_registry_t &registry) noexcept
{
    return !registry._state->has_custom_serializers.load (std::memory_order_acquire);
}

void serializer_registry_t::freeze () noexcept
{
    _state->frozen.store (true, std::memory_order_release);
}

std::optional<std::size_t> serializer_registry_t::messagepack_registration () const
{
    const auto found = _state->serializers.find (typeid (detail::messagepack_registration_key_t));
    if (found == _state->serializers.end ())
        return std::nullopt;
    return found->second.registration;
}

std::optional<serializer_registry_t::erased_serializer_t>
serializer_registry_t::erased_serializer (std::type_index type) const
{
    const auto found = _state->serializers.find (type);
    if (found == _state->serializers.end ())
        return std::nullopt;
    return erased_serializer_t{found->second.serialize, found->second.deserialize,
                               found->second.content_type, found->second.registration};
}

encoded_payload_t serializer_registry_t::serialize (std::type_index type, const void *value) const
{
    const auto found = _state->serializers.find (type);
    if (found == _state->serializers.end ()) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          std::string ("erased serializer is not registered: ") + type.name ()
            + ". Normal typed JSON payloads use serializer_registry_t::get<T>(); "
              "avoid wrapping them in framework::message_t unless the erased type is registered.");
    }
    try {
        return found->second.serialize (value);
    }
    catch (const framework_exception_t &) {
        throw;
    }
    catch (...) {
        throw detail::with_cause (framework_exception_t (framework_error_kind_t::protocol_error,
                                                         "payload serialization failed"));
    }
}

void serializer_registry_t::deserialize (std::type_index type,
                                         const encoded_payload_t &payload,
                                         void *out) const
{
    const auto found = _state->serializers.find (type);
    if (found == _state->serializers.end ()) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          std::string ("erased serializer is not registered: ") + type.name ()
            + ". Normal typed JSON payloads use serializer_registry_t::get<T>(); "
              "avoid wrapping them in framework::message_t unless the erased type is registered.");
    }
    try {
        found->second.deserialize (payload, out);
    }
    catch (const framework_exception_t &) {
        throw;
    }
    catch (...) {
        throw detail::with_cause (detail::make_origin_exception (
          framework_error_kind_t::protocol_error, detail::failure_origin_t::payload_decode,
          "payload deserialization failed"));
    }
}

bool serializer_registry_t::contains (std::type_index type) const
{
    return _state->serializers.find (type) != _state->serializers.end ();
}

std::string serializer_registry_t::content_type (std::type_index type) const
{
    const auto found = _state->serializers.find (type);
    if (found == _state->serializers.end ()) {
        return zlink::detail::json_profile::content_type;
    }
    if (found->second.content_type.empty ()) {
        return "application/octet-stream";
    }
    return found->second.content_type;
}

} // namespace zlink::framework
