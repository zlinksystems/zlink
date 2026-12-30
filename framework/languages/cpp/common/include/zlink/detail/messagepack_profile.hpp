/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <zlink/json_profile.hpp>
#include <zlink/detail/protobuf_message.hpp>
#include <span>

namespace zlink::detail::messagepack_profile
{
namespace traits = zlink::detail::json_profile;
using bytes = std::vector<std::uint8_t>;
using view = std::span<const std::uint8_t>;
inline constexpr char content_type[] = "application/x-msgpack";
// Count the root as one, as in the Node MessagePack encoder.
inline constexpr unsigned max_depth = 100;

template <typename T>
inline constexpr bool binary =
  std::is_same_v<T, std::vector<std::byte>> || std::is_same_v<T, bytes>;

// Registration is a runtime choice. Merely including the connector must not
// instantiate DTO operations for an application-defined serializer.
template <typename T, typename... Seen> consteval bool supported ()
{
    if constexpr (protobuf_message<T>)
        return false;
    else if constexpr ((std::is_same_v<T, Seen> || ...))
        return true;
    else if constexpr (binary<T>)
        return true;
    else if constexpr (traits::optional_type<T>::value || traits::vector_type<T>::value)
        return supported<typename T::value_type, Seen..., T> ();
    else if constexpr (traits::map_type<T>::value)
        return supported<typename T::mapped_type, Seen..., T> ();
    else if constexpr (traits::has_dto<T>) {
        return std::apply (
          [] (auto... field) {
              return (supported<typename traits::member_type<decltype (field.member)>::value,
                                Seen..., T> ()
                      && ...);
          },
          zlink::json::dto_traits<T>::fields);
    } else if constexpr (std::is_enum_v<T>)
        return traits::has_enum<T>;
    else
        return traits::is_json_candidate<T> ();
}

class writer
{
    bytes &out;

    void big_endian (std::uint64_t value, unsigned width)
    {
        while (width)
            out.push_back (static_cast<std::uint8_t> (value >> (--width * 8)));
    }

    void integer (std::uint64_t bits, bool negative)
    {
        if (negative ? ~bits < 32 : bits < 128) {
            out.push_back (static_cast<std::uint8_t> (bits));
            return;
        }
        const auto magnitude = negative ? (~bits << 1) : bits;
        const unsigned index = magnitude <= UINT8_MAX    ? 0
                               : magnitude <= UINT16_MAX ? 1
                               : magnitude <= UINT32_MAX ? 2
                                                         : 3;
        out.push_back (static_cast<std::uint8_t> ((negative ? 0xd0 : 0xcc) + index));
        big_endian (bits, 1u << index);
    }

    bool header (std::size_t size, std::uint8_t fixed, std::uint8_t tag16)
    {
        if (size > UINT32_MAX)
            return false;
        if (fixed && size < (fixed == 0xa0 ? 32u : 16u)) {
            out.push_back (static_cast<std::uint8_t> (fixed + size));
        } else if ((fixed == 0xa0 || !fixed) && size <= UINT8_MAX) {
            out.push_back (tag16 - 1);
            big_endian (size, 1);
        } else {
            out.push_back (tag16 + (size > UINT16_MAX));
            big_endian (size, size > UINT16_MAX ? 4 : 2);
        }
        return true;
    }

    bool string (std::string_view value)
    {
        if (!traits::valid_utf8 (value) || !header (value.size (), 0xa0, 0xda))
            return false;
        out.insert (out.end (), value.begin (), value.end ());
        return true;
    }

    bool dynamic (const nlohmann::json &value, unsigned depth)
    {
        if (value.is_null ())
            out.push_back (0xc0);
        else if (value.is_boolean ())
            return write (value.get<bool> (), depth);
        else if (value.is_number_unsigned ())
            return write (value.get<std::uint64_t> (), depth);
        else if (value.is_number_integer ())
            return write (value.get<std::int64_t> (), depth);
        else if (value.is_number_float ())
            return write (value.get<double> (), depth);
        else if (value.is_string ())
            return string (value.get_ref<const std::string &> ());
        else if (value.is_binary ())
            return !value.get_binary ().has_subtype ()
                   && write (static_cast<const bytes &> (value.get_binary ()), depth);
        else if (value.is_array ())
            return write (value.get_ref<const nlohmann::json::array_t &> (), depth);
        else if (value.is_object ())
            return write (value.get_ref<const nlohmann::json::object_t &> (), depth);
        else
            return false;
        return true;
    }

  public:
    explicit writer (bytes &output) : out (output) {}

    template <typename T> bool write (const T &value, unsigned depth = 1)
    {
        if (depth > max_depth)
            return false;
        if constexpr (traits::optional_type<T>::value) {
            if (value)
                return write (*value, depth);
            out.push_back (0xc0);
        } else if constexpr (std::is_same_v<T, nlohmann::json>) {
            return dynamic (value, depth);
        } else if constexpr (std::is_same_v<T, std::string>) {
            return string (value);
        } else if constexpr (std::is_same_v<T, bool>) {
            out.push_back (value ? 0xc3 : 0xc2);
        } else if constexpr (std::is_integral_v<T>) {
            integer (static_cast<std::uint64_t> (value), std::is_signed_v<T> && value < 0);
        } else if constexpr (std::is_floating_point_v<T>) {
            if (!traits::valid_float (value))
                return false;
            using bits = std::conditional_t<sizeof (T) == 4, std::uint32_t, std::uint64_t>;
            out.push_back (sizeof (T) == 4 ? 0xca : 0xcb);
            big_endian (std::bit_cast<bits> (value), sizeof (T));
        } else if constexpr (std::is_enum_v<T>) {
            for (const auto entry : zlink::json::enum_traits<T>::values)
                if (entry.value == value)
                    return string (entry.name);
            return false;
        } else if constexpr (binary<T>) {
            if (!header (value.size (), 0, 0xc5))
                return false;
            if (!value.empty ()) {
                const auto *ptr = reinterpret_cast<const std::uint8_t *> (value.data ());
                out.insert (out.end (), ptr, ptr + value.size ());
            }
        } else if constexpr (traits::vector_type<T>::value) {
            if (!header (value.size (), 0x90, 0xdc))
                return false;
            for (const auto &item : value)
                if (!write (item, depth + 1))
                    return false;
        } else if constexpr (traits::map_type<T>::value) {
            if (!header (value.size (), 0x80, 0xde))
                return false;
            for (const auto &[key, item] : value)
                if (!string (key) || !write (item, depth + 1))
                    return false;
        } else {
            constexpr auto fields = zlink::json::dto_traits<T>::fields;
            return header (std::tuple_size_v<decltype (fields)>, 0x80, 0xde)
                   && std::apply (
                     [&] (const auto &...field) {
                         return ((string (field.name) && write (value.*(field.member), depth + 1))
                                 && ...);
                     },
                     fields);
        }
        return true;
    }
};

class reader
{
    view rest;

    bool number (unsigned width, std::uint64_t &value)
    {
        if (rest.size () < width)
            return false;
        value = 0;
        for (auto byte : rest.first (width))
            value = (value << 8) | byte;
        rest = rest.subspan (width);
        return true;
    }

    // Each array element occupies at least one byte and a map entry at least two.
    // Check the count before allocating or iterating over any declared contents.
    bool length (std::uint8_t tag, std::uint8_t fixed, std::uint8_t tag16, std::size_t &size)
    {
        const unsigned mask = fixed == 0xa0 ? 31 : 15;
        if (fixed && (tag & ~mask) == fixed) {
            size = tag & mask;
        } else {
            unsigned width;
            if ((fixed == 0xa0 || !fixed) && tag == tag16 - 1)
                width = 1;
            else if (tag == tag16 || tag == tag16 + 1)
                width = tag == tag16 ? 2 : 4;
            else
                return false;
            std::uint64_t raw;
            if (!number (width, raw))
                return false;
            size = static_cast<std::size_t> (raw);
        }
        return size <= rest.size () / (fixed == 0x80 ? 2 : 1);
    }

    bool string (std::uint8_t tag, std::string_view &value)
    {
        std::size_t size;
        if (!length (tag, 0xa0, 0xda, size))
            return false;
        value = {reinterpret_cast<const char *> (rest.data ()), size};
        rest = rest.subspan (size);
        return traits::valid_utf8 (value);
    }

    template <typename T> bool numeric (std::uint8_t tag, T &value)
    {
        std::uint64_t bits = tag;
        bool negative = tag >= 0xe0;
        if (negative)
            bits |= UINT64_MAX << 8;
        else if (tag == 0xca || tag == 0xcb) {
            if (!std::is_floating_point_v<T> || !number (tag == 0xca ? 4 : 8, bits))
                return false;
            const double raw = tag == 0xca
                                 ? std::bit_cast<float> (static_cast<std::uint32_t> (bits))
                                 : std::bit_cast<double> (bits);
            if (!traits::valid_float<T> (raw))
                return false;
            value = static_cast<T> (raw);
            return true;
        } else if (tag > 127) {
            if (tag < 0xcc || tag > 0xd3)
                return false;
            const unsigned width = 1u << (tag & 3);
            if (!number (width, bits))
                return false;
            negative = tag >= 0xd0 && (bits >> (width * 8 - 1));
            if (negative && width < 8)
                bits |= UINT64_MAX << (width * 8);
        }
        if (negative) {
            const auto raw = std::bit_cast<std::int64_t> (bits);
            if constexpr (std::is_integral_v<T>)
                if (!std::is_signed_v<T>
                    || raw < static_cast<std::int64_t> (std::numeric_limits<T>::min ()))
                    return false;
            value = static_cast<T> (raw);
        } else {
            if constexpr (std::is_integral_v<T>)
                if (bits > static_cast<std::uint64_t> (std::numeric_limits<T>::max ()))
                    return false;
            value = static_cast<T> (bits);
        }
        return true;
    }

    bool skip (unsigned depth)
    {
        if (depth > max_depth || rest.empty ())
            return false;
        const auto tag = rest.front ();
        rest = rest.subspan (1);
        if (tag == 0xc0 || tag == 0xc2 || tag == 0xc3)
            return true;
        std::size_t size;
        if (tag >= 0xc4 && tag <= 0xc6) {
            if (!length (tag, 0, 0xc5, size))
                return false;
            rest = rest.subspan (size);
            return true;
        }
        if ((tag & 0xe0) == 0xa0 || (tag >= 0xd9 && tag <= 0xdb)) {
            std::string_view text;
            return string (tag, text);
        }
        if ((tag & 0xe0) == 0x80 || (tag >= 0xdc && tag <= 0xdf)) {
            const bool map = (tag & 0xf0) == 0x80 || tag >= 0xde;
            if (!length (tag, map ? 0x80 : 0x90, map ? 0xde : 0xdc, size))
                return false;
            for (std::size_t i = 0; i < size; ++i) {
                std::string_view key;
                if ((map && !read (key, depth)) || !skip (depth + 1))
                    return false;
            }
            return true;
        }
        double ignored;
        return numeric (tag, ignored);
    }

  public:
    explicit reader (view input) : rest (input) {}
    bool done () const { return rest.empty (); }

    template <typename T> bool read (T &value, unsigned depth = 1)
    {
        if (depth > max_depth || rest.empty ())
            return false;
        const auto tag = rest.front ();
        if constexpr (std::is_same_v<T, nlohmann::json>) {
            const auto start = rest;
            if (!skip (depth))
                return false;
            value = nlohmann::json::from_msgpack (
              start.begin (), start.begin () + (start.size () - rest.size ()), true, false);
            return !value.is_discarded ();
        } else if constexpr (traits::optional_type<T>::value) {
            if (tag != 0xc0)
                return read (value.emplace (), depth);
            value.reset ();
            rest = rest.subspan (1);
            return true;
        } else {
            rest = rest.subspan (1);
            if constexpr (std::is_same_v<T, bool>) {
                value = tag == 0xc3;
                return tag == 0xc2 || tag == 0xc3;
            } else if constexpr (std::is_arithmetic_v<T>) {
                return numeric (tag, value);
            } else if constexpr (std::is_same_v<T, std::string_view>) {
                return string (tag, value);
            } else if constexpr (std::is_same_v<T, std::string> || std::is_enum_v<T>) {
                std::string_view text;
                if (!string (tag, text))
                    return false;
                if constexpr (std::is_enum_v<T>)
                    return traits::visit_enum_entry<T> (
                      [&] (auto entry) { return entry.name == text; },
                      [&] (auto entry) { value = entry.value; });
                else
                    value = text;
            } else if constexpr (binary<T>) {
                std::size_t size;
                if (!length (tag, 0, 0xc5, size))
                    return false;
                value.resize (size);
                if (size)
                    std::memcpy (value.data (), rest.data (), size);
                rest = rest.subspan (size);
            } else if constexpr (traits::vector_type<T>::value) {
                std::size_t size;
                if (!length (tag, 0x90, 0xdc, size))
                    return false;
                value.clear ();
                for (std::size_t i = 0; i < size; ++i) {
                    typename T::value_type item{};
                    if (!read (item, depth + 1))
                        return false;
                    value.push_back (std::move (item));
                }
            } else {
                std::size_t size;
                if (!length (tag, 0x80, 0xde, size))
                    return false;
                if constexpr (traits::map_type<T>::value)
                    value.clear ();
                for (std::size_t i = 0; i < size; ++i) {
                    std::string_view key;
                    if (!read (key, depth))
                        return false;
                    if constexpr (traits::map_type<T>::value) {
                        if (!read (value[std::string (key)], depth + 1))
                            return false;
                    } else {
                        bool valid = true;
                        const bool found = std::apply (
                          [&] (const auto &...field) {
                              return ((field.name == key
                                       && (valid = read (value.*(field.member), depth + 1), true))
                                      || ...);
                          },
                          zlink::json::dto_traits<T>::fields);
                        if (!valid || (!found && !skip (depth + 1)))
                            return false;
                    }
                }
            }
            return true;
        }
    }
};

template <typename T> bool try_decode (view input, T &value, std::string *error = nullptr)
{
    static_assert (supported<T> (), "Unsupported MessagePack type");
    static_assert (traits::validate_type<T> ());
    reader cursor (input);
    T decoded{};
    if (!cursor.read (decoded) || !cursor.done ())
        return traits::fail (error, "Invalid MessagePack payload");
    value = std::move (decoded);
    return true;
}

template <typename T> bool try_encode (const T &value, bytes &output)
{
    static_assert (supported<T> (), "Unsupported MessagePack type");
    static_assert (traits::validate_type<T> ());
    return writer (output).write (value);
}
} // namespace zlink::detail::messagepack_profile
