/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/json_profile.hpp>

#include <cstdint>
#include <cstddef>
#include <exception>
#include <limits>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <vector>

namespace zlink::framework::detail::messagepack_profile
{

[[noreturn]] inline void invalid_payload (const char *message)
{
#if ZLINK_HAS_EXCEPTIONS
    throw std::invalid_argument (message);
#else
    (void) message;
    std::terminate ();
#endif
}

template <typename T> nlohmann::json encode_value (const T &value)
{
    using type = std::remove_cvref_t<T>;
    static_assert (zlink::detail::json_profile::validate_type<type> ());
    if constexpr (zlink::detail::json_profile::optional_type<type>::value) {
        return value ? encode_value (*value) : nlohmann::json (nullptr);
    } else if constexpr (std::is_same_v<type, nlohmann::json>) {
        if (!zlink::detail::json_profile::has_finite_numbers (value)
            || !zlink::detail::json_profile::has_valid_strings (value))
            invalid_payload ("invalid MessagePack value");
        return value;
    } else if constexpr (std::is_same_v<type, std::vector<std::byte>>
                         || std::is_same_v<type, std::vector<std::uint8_t>>) {
        std::vector<std::uint8_t> bytes;
        bytes.reserve (value.size ());
        for (const auto byte : value) {
            if constexpr (std::is_same_v<type, std::vector<std::byte>>)
                bytes.push_back (std::to_integer<std::uint8_t> (byte));
            else
                bytes.push_back (byte);
        }
        return nlohmann::json::binary (std::move (bytes));
    } else if constexpr (std::is_integral_v<type> && !std::is_same_v<type, bool>) {
        if constexpr (std::is_signed_v<type>)
            return nlohmann::json (static_cast<std::int64_t> (value));
        else
            return nlohmann::json (static_cast<std::uint64_t> (value));
    } else if constexpr (std::is_floating_point_v<type>) {
        if (!zlink::detail::json_profile::valid_float<type> (value))
            invalid_payload ("non-finite MessagePack number");
        return static_cast<double> (value);
    } else if constexpr (std::is_same_v<type, std::string>) {
        if (!zlink::detail::json_profile::has_valid_strings (nlohmann::json (value)))
            invalid_payload ("invalid MessagePack string");
        return value;
    } else if constexpr (std::is_enum_v<type>) {
        std::string name;
        const auto found = zlink::detail::json_profile::visit_enum_entry<type> (
          [&] (auto entry) { return entry.value == value; },
          [&] (auto entry) { name = entry.name; });
        if (!found)
            invalid_payload ("undeclared MessagePack enum value");
        return name;
    } else if constexpr (zlink::detail::json_profile::vector_type<type>::value) {
        auto result = nlohmann::json::array ();
        for (const auto &item : value)
            result.push_back (encode_value (item));
        return result;
    } else if constexpr (zlink::detail::json_profile::map_type<type>::value) {
        auto result = nlohmann::json::object ();
        for (const auto &[key, item] : value)
            result[key] = encode_value (item);
        return result;
    } else if constexpr (zlink::detail::json_profile::has_dto<type>) {
        auto result = nlohmann::json::object ();
        constexpr auto fields = zlink::json::dto_traits<type>::fields;
        std::apply (
          [&] (const auto &...field) {
              ((result[std::string (field.name)] = encode_value (value.*(field.member))), ...);
          },
          fields);
        return result;
    } else {
        return value;
    }
}

template <typename T> bool decode_value (const nlohmann::json &input, T &value)
{
    using type = std::remove_cvref_t<T>;
    static_assert (zlink::detail::json_profile::validate_type<type> ());
    if constexpr (zlink::detail::json_profile::optional_type<type>::value) {
        if (input.is_null ()) {
            value.reset ();
            return true;
        }
        typename type::value_type decoded{};
        if (!decode_value (input, decoded))
            return false;
        value = std::move (decoded);
        return true;
    } else if constexpr (std::is_same_v<type, nlohmann::json>) {
        if (!zlink::detail::json_profile::has_finite_numbers (input)
            || !zlink::detail::json_profile::has_valid_strings (input))
            return false;
        value = input;
        return true;
    } else if constexpr (std::is_same_v<type, std::string>) {
        if (!input.is_string ())
            return false;
        value = input.get<std::string> ();
        return true;
    } else if constexpr (std::is_same_v<type, bool>) {
        if (!input.is_boolean ())
            return false;
        value = input.get<bool> ();
        return true;
    } else if constexpr (std::is_integral_v<type>) {
        if (!input.is_number_integer ())
            return false;
        if (input.is_number_unsigned ()) {
            const auto raw = input.get<std::uint64_t> ();
            if constexpr (std::is_signed_v<type>) {
                if (raw > static_cast<std::uint64_t> (std::numeric_limits<type>::max ()))
                    return false;
            } else if (raw > std::numeric_limits<type>::max ())
                return false;
            value = static_cast<type> (raw);
        } else {
            const auto raw = input.get<std::int64_t> ();
            if constexpr (std::is_signed_v<type>) {
                if (raw < std::numeric_limits<type>::min ()
                    || raw > std::numeric_limits<type>::max ())
                    return false;
            } else if (raw < 0
                       || static_cast<std::uint64_t> (raw) > std::numeric_limits<type>::max ())
                return false;
            value = static_cast<type> (raw);
        }
        return true;
    } else if constexpr (std::is_floating_point_v<type>) {
        if (!input.is_number ())
            return false;
        const double raw = input.get<double> ();
        if (!zlink::detail::json_profile::valid_float<type> (raw))
            return false;
        value = static_cast<type> (raw);
        return true;
    } else if constexpr (std::is_enum_v<type>) {
        if (!input.is_string ())
            return false;
        const auto name = input.get<std::string> ();
        return zlink::detail::json_profile::visit_enum_entry<type> (
          [&] (auto entry) { return entry.name == name; },
          [&] (auto entry) { value = entry.value; });
    } else if constexpr (std::is_same_v<type, std::vector<std::byte>>
                         || std::is_same_v<type, std::vector<std::uint8_t>>) {
        if (!input.is_binary ())
            return false;
        value.clear ();
        for (const auto byte : input.get_binary ()) {
            if constexpr (std::is_same_v<type, std::vector<std::byte>>)
                value.push_back (std::byte (byte));
            else
                value.push_back (byte);
        }
        return true;
    } else if constexpr (zlink::detail::json_profile::vector_type<type>::value) {
        if (!input.is_array ())
            return false;
        type result;
        for (const auto &item : input) {
            typename type::value_type decoded{};
            if (!decode_value (item, decoded))
                return false;
            result.push_back (std::move (decoded));
        }
        value = std::move (result);
        return true;
    } else if constexpr (zlink::detail::json_profile::map_type<type>::value) {
        if (!input.is_object ())
            return false;
        type result;
        for (const auto &[key, item] : input.items ()) {
            typename type::mapped_type decoded{};
            if (!decode_value (item, decoded))
                return false;
            result[key] = std::move (decoded);
        }
        value = std::move (result);
        return true;
    } else if constexpr (zlink::detail::json_profile::has_dto<type>) {
        if (!input.is_object ())
            return false;
        bool valid = true;
        constexpr auto fields = zlink::json::dto_traits<type>::fields;
        std::apply (
          [&] (const auto &...field) {
              (([&] {
                   const auto it = input.find (std::string (field.name));
                   if (it != input.end () && !decode_value (*it, value.*(field.member)))
                       valid = false;
               }()),
               ...);
          },
          fields);
        return valid;
    } else {
        return false;
    }
}

template <typename T> std::vector<std::uint8_t> encode (const T &value)
{
    const auto encoded = nlohmann::json::to_msgpack (encode_value (value));
    return encoded;
}

template <typename T>
bool try_decode (const std::vector<std::uint8_t> &bytes, T &value, std::string *error = nullptr)
{
    const auto input = nlohmann::json::from_msgpack (bytes, true, false);
    if (input.is_discarded () || !decode_value (input, value))
        return zlink::detail::json_profile::fail (error, "Invalid MessagePack payload");
    return true;
}

#if ZLINK_HAS_EXCEPTIONS
template <typename T> T decode (const std::vector<std::uint8_t> &bytes)
{
    T value{};
    std::string error;
    if (!try_decode (bytes, value, &error))
        throw std::invalid_argument (error);
    return value;
}
#endif

} // namespace zlink::framework::detail::messagepack_profile
