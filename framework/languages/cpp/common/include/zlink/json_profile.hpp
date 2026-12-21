/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <nlohmann/json.hpp>
#include <zlink/json.hpp>
#include <zlink/detail/json_profile/string_primitives.hpp>
#include <zlink/detail/json_profile/engine.hpp>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <memory_resource>
#include <utility>
#include <algorithm>
#include <array>
#include <bit>
#if defined(__SSE2__)
#include <emmintrin.h>
#endif
#include <charconv>
#include <cstddef>
#include <limits>
#include <type_traits>
#include <vector>

#include <cmath>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>

#if defined(__cpp_exceptions) || defined(_CPPUNWIND)
#define ZLINK_HAS_EXCEPTIONS 1
#else
#define ZLINK_HAS_EXCEPTIONS 0
#endif

namespace zlink::detail::json_profile
{

inline constexpr char content_type[] = "application/json";
inline constexpr char empty_object[] = "{}";
inline constexpr std::size_t initial_output_capacity = 512;
inline constexpr std::size_t initial_frame_capacity = 4;
inline constexpr std::size_t field_mask_bits = std::numeric_limits<std::uint64_t>::digits;

template <typename T = double> bool valid_float (double value)
{
    return std::isfinite (value) && value <= std::numeric_limits<T>::max ()
           && value >= -std::numeric_limits<T>::max ();
}

template <typename T, typename Match, typename Visit>
bool visit_enum_entry (Match match, Visit visit)
{
    for (const auto entry : zlink::json::enum_traits<T>::values)
        if (match (entry)) {
            visit (entry);
            return true;
        }
    return false;
}

inline bool has_finite_numbers (const nlohmann::json &value)
{
    if (value.is_number_float () && !valid_float (value.get<double> ())) {
        return false;
    }
    if (value.is_array ()) {
        for (const auto &element : value)
            if (!has_finite_numbers (element))
                return false;
    }
    if (value.is_object ()) {
        for (const auto &[_, element] : value.items ())
            if (!has_finite_numbers (element))
                return false;
    }
    return true;
}

template <typename T, typename Iterator>
std::optional<T> try_decode (Iterator begin, Iterator end, std::string *error = nullptr);

template <typename TIterator>
std::optional<nlohmann::json>
try_parse (TIterator begin, TIterator end, std::string *error = nullptr)
{
    return try_decode<nlohmann::json> (begin, end, error);
}

#if ZLINK_HAS_EXCEPTIONS
template <typename TIterator> nlohmann::json parse (TIterator begin, TIterator end)
{
    std::string error;
    auto parsed = try_parse (begin, end, &error);
    if (!parsed)
        throw std::invalid_argument (error);
    return std::move (*parsed);
}
#endif

inline std::string dump (const nlohmann::json &value)
{
    if (!has_finite_numbers (value)) {
#if ZLINK_HAS_EXCEPTIONS
        throw std::invalid_argument ("framework-json-v1 rejects non-finite numbers");
#else
        return {};
#endif
    }
    return value.dump ();
}

} // namespace zlink::detail::json_profile

namespace zlink::detail::json_profile
{
template <typename T> struct optional_type : std::false_type
{
};
template <typename T> struct optional_type<std::optional<T>> : std::true_type
{
    using value_type = T;
};
template <typename T> struct vector_type : std::false_type
{
};
template <typename T, typename A> struct vector_type<std::vector<T, A>> : std::true_type
{
    using value_type = T;
};
template <typename T> struct map_type : std::false_type
{
};
template <typename T, typename C, typename A>
struct map_type<std::map<std::string, T, C, A>> : std::true_type
{
    using value_type = T;
};
template <typename T>
inline constexpr bool has_dto = requires { zlink::json::dto_traits<T>::fields; };
template <typename T>
inline constexpr bool has_enum = requires { zlink::json::enum_traits<T>::values; };
template <typename T> consteval bool is_json_candidate ()
{
    if constexpr (std::is_same_v<T, nlohmann::json> || std::is_same_v<T, bool>
                  || std::is_same_v<T, std::string> || std::is_same_v<T, float>
                  || std::is_same_v<T, double> || std::is_same_v<T, std::vector<std::byte>>
                  || (std::is_integral_v<T> && sizeof (T) <= 8))
        return true;
    else if constexpr (optional_type<T>::value)
        return is_json_candidate<typename optional_type<T>::value_type> ();
    else if constexpr (vector_type<T>::value)
        return is_json_candidate<typename vector_type<T>::value_type> ();
    else if constexpr (map_type<T>::value)
        return is_json_candidate<typename map_type<T>::value_type> ();
    else if constexpr (std::is_enum_v<T>)
        return requires { sizeof (zlink::json::enum_traits<T>); };
    else
        return requires { sizeof (zlink::json::dto_traits<T>); };
}
template <typename T> inline constexpr bool dependent_false = false;
template <typename T> struct member_type;
template <typename C, typename M> struct member_type<M C::*>
{
    using owner = C;
    using value = M;
};

constexpr bool valid_enum_name (std::string_view name)
{
    if (name.empty ())
        return false;
    // Numeric ordinal strings are never enum names (message model §5).
    auto cursor = name.begin ();
    if (*cursor == '-' || *cursor == '+')
        ++cursor;
    bool numeric = cursor != name.end ();
    for (; cursor != name.end (); ++cursor)
        numeric = numeric && *cursor >= '0' && *cursor <= '9';
    return !numeric;
}

template <typename T, typename... Seen> consteval bool validate_type ()
{
    if constexpr ((std::is_same_v<T, Seen> || ...))
        return true;
    else if constexpr (std::is_same_v<T, nlohmann::json> || std::is_same_v<T, bool>
                       || std::is_same_v<T, std::string> || std::is_same_v<T, float>
                       || std::is_same_v<T, double> || std::is_same_v<T, std::vector<std::byte>>)
        return true;
    else if constexpr (std::is_integral_v<T>) {
        static_assert (sizeof (T) <= 8, "framework-json-v1: unsupported integer width");
        return true;
    } else if constexpr (optional_type<T>::value || vector_type<T>::value || map_type<T>::value) {
        if constexpr (optional_type<T>::value)
            return validate_type<typename optional_type<T>::value_type, Seen..., T> ();
        else if constexpr (vector_type<T>::value)
            return validate_type<typename vector_type<T>::value_type, Seen..., T> ();
        else
            return validate_type<typename map_type<T>::value_type, Seen..., T> ();
    } else if constexpr (std::is_enum_v<T>) {
        static_assert (has_enum<T>, "framework-json-v1: enum_traits is required");
        if constexpr (has_enum<T>) {
            constexpr auto values = zlink::json::enum_traits<T>::values;
            static_assert (std::is_same_v<std::remove_cvref_t<decltype (values[0].value)>, T>,
                           "framework-json-v1: enum descriptor must name its declared enum type");
            static_assert (
              [=] {
                  for (std::size_t i = 0; i < values.size (); ++i) {
                      if (!valid_enum_name (values[i].name))
                          return false;
                      for (std::size_t j = 0; j < i; ++j)
                          if (values[i].name == values[j].name
                              || values[i].value == values[j].value)
                              return false;
                  }
                  return true;
              }(),
              "framework-json-v1: enum names and values must be unique; ordinal names are "
              "forbidden");
        }
        return true;
    } else {
        static_assert (has_dto<T>,
                       "framework-json-v1: dto_traits is required; unsupported field type");
        if constexpr (has_dto<T>) {
            static_assert (std::is_default_constructible_v<T>,
                           "framework-json-v1: DTO must be default constructible");
            constexpr auto fields = zlink::json::dto_traits<T>::fields;
            static_assert (
              [=] {
                  return std::apply (
                    [] (auto... f) {
                        std::array<std::string_view, sizeof...(f)> names{f.name...};
                        for (std::size_t i = 0; i < names.size (); ++i)
                            for (std::size_t j = 0; j < i; ++j)
                                if (names[i] == names[j])
                                    return false;
                        return true;
                    },
                    fields);
              }(),
              "framework-json-v1: duplicate wire property name");
            std::apply (
              [] (auto... f) {
                  (
                    []<typename F> (F) {
                        using member = member_type<decltype (F::member)>;
                        static_assert (std::is_same_v<typename member::owner, T>,
                                       "framework-json-v1: field must be declared directly by DTO");
                        static_assert (!std::is_const_v<typename member::value>,
                                       "framework-json-v1: const member is unsupported");
                        static_assert (validate_type<typename member::value, Seen..., T> ());
                    }(f),
                    ...);
              },
              fields);
        }
        return true;
    }
}

inline bool fail (std::string *error, const char *message)
{
    if (error)
        *error = message;
    return false;
}

inline constexpr std::string_view base64_alphabet =
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
inline constexpr auto base64_values = [] {
    std::array<unsigned char, 256> values{};
    values.fill (0xff);
    for (std::size_t i = 0; i < base64_alphabet.size (); ++i)
        values[static_cast<unsigned char> (base64_alphabet[i])] = static_cast<unsigned char> (i);
    return values;
}();

inline bool decode_bytes (std::string_view text, std::vector<std::byte> &bytes)
{
    if (text.size () % 4)
        return false;
    bytes.clear ();
    if (text.empty ())
        return true;
    const std::size_t padding = (text.back () == '=') + (text[text.size () - 2] == '=');
    bytes.resize (text.size () / 4 * 3 - padding);
    auto *destination = bytes.data ();
    for (std::size_t i = 0; i < text.size (); i += 4) {
        const unsigned a = base64_values[static_cast<unsigned char> (text[i])];
        const unsigned b = base64_values[static_cast<unsigned char> (text[i + 1])];
        const unsigned c =
          text[i + 2] == '=' ? 0 : base64_values[static_cast<unsigned char> (text[i + 2])];
        const unsigned d =
          text[i + 3] == '=' ? 0 : base64_values[static_cast<unsigned char> (text[i + 3])];
        if ((a | b | c | d) >= 64)
            return false;
        if (text[i + 2] == '=' && (text[i + 3] != '=' || (b & 15) != 0))
            return false;
        if (text[i + 3] == '=' && ((c & 3) != 0 || i + 4 != text.size ()))
            return false;
        *destination++ = std::byte ((a << 2) | (b >> 4));
        if (text[i + 2] != '=')
            *destination++ = std::byte ((b << 4) | (c >> 2));
        if (text[i + 3] != '=')
            *destination++ = std::byte ((c << 6) | d);
    }
    return true;
}

inline bool valid_utf8 (std::string_view text)
{
    for (std::size_t i = 0; i < text.size ();) {
        const auto lead = static_cast<unsigned char> (text[i++]);
        if (lead >= 0x80 && !consume_utf8 (text, i, lead))
            return false;
    }
    return true;
}

inline bool has_valid_strings (const nlohmann::json &value)
{
    if (value.is_string ())
        return valid_utf8 (value.get_ref<const std::string &> ());
    if (value.is_array ()) {
        for (const auto &item : value)
            if (!has_valid_strings (item))
                return false;
    } else if (value.is_object ()) {
        for (const auto &[key, item] : value.items ())
            if (!valid_utf8 (key) || !has_valid_strings (item))
                return false;
    }
    return true;
}

class byte_output
{
    std::vector<std::uint8_t> &bytes;

  public:
    explicit byte_output (std::vector<std::uint8_t> &out) : bytes (out) {}
    void reserve (std::size_t size) { bytes.reserve (size); }
    std::size_t size () const { return bytes.size (); }
    std::size_t capacity () const { return bytes.capacity (); }
    void resize (std::size_t size) { bytes.resize (size); }
    std::uint8_t *data () { return bytes.data (); }
    void operator+= (char value) { bytes.push_back (static_cast<std::uint8_t> (value)); }
    void operator+= (std::string_view value)
    {
        bytes.insert (bytes.end (), value.begin (), value.end ());
    }
    void append (const char *begin, std::size_t count)
    {
        bytes.insert (bytes.end (), begin, begin + count);
    }
};

// Grow the output by count bytes and return where they start. Writing one
// token through one extension keeps the per-call growth check out of the loop.
template <typename Output> char *extend (Output &out, std::size_t count)
{
    const auto start = out.size ();
    const auto end = start + count;
    if (end > out.capacity ())
        out.reserve (std::max (end + initial_output_capacity, out.capacity () * 2));
    out.resize (end);
    return reinterpret_cast<char *> (out.data ()) + start;
}

// Generated RFC 4648 symbols need no JSON escaping or UTF-8 validation.
template <typename Output> void write_bytes (const std::vector<std::byte> &bytes, Output &out)
{
    const auto length = (bytes.size () / 3 + (bytes.size () % 3 != 0)) * 4;
    auto *text = extend (out, length + 2);
    *text++ = '"';
    std::size_t i = 0;
    for (; bytes.size () - i >= 3; i += 3) {
        const unsigned a = std::to_integer<unsigned> (bytes[i]);
        const unsigned b = std::to_integer<unsigned> (bytes[i + 1]);
        const unsigned c = std::to_integer<unsigned> (bytes[i + 2]);
        text[0] = base64_alphabet[a >> 2];
        text[1] = base64_alphabet[((a & 3) << 4) | (b >> 4)];
        text[2] = base64_alphabet[((b & 15) << 2) | (c >> 6)];
        text[3] = base64_alphabet[c & 63];
        text += 4;
    }
    if (i < bytes.size ()) {
        const unsigned a = std::to_integer<unsigned> (bytes[i]);
        const unsigned b = i + 1 < bytes.size () ? std::to_integer<unsigned> (bytes[i + 1]) : 0;
        text[0] = base64_alphabet[a >> 2];
        text[1] = base64_alphabet[((a & 3) << 4) | (b >> 4)];
        text[2] = i + 1 < bytes.size () ? base64_alphabet[(b & 15) << 2] : '=';
        text[3] = '=';
        text += 4;
    }
    *text = '"';
}

template <typename T, typename Output> void write_integer (T value, Output &out)
{
    char buffer[32];
    auto result = std::to_chars (buffer, buffer + sizeof buffer, value);
    out.append (buffer, static_cast<std::size_t> (result.ptr - buffer));
}

// A 64-bit integer is a JSON string; one append writes quotes and digits.
template <typename T, typename Output> void write_quoted_integer (T value, Output &out)
{
    char buffer[32];
    buffer[0] = '"';
    auto result = std::to_chars (buffer + 1, buffer + sizeof buffer - 1, value);
    *result.ptr++ = '"';
    out.append (buffer, static_cast<std::size_t> (result.ptr - buffer));
}

template <typename T> bool read_decimal (std::string_view text, T &out, std::string *error)
{
    if (text.empty () || text.front () == '+' || text == "-0")
        return fail (error, "invalid decimal string");
    const auto start = text.front () == '-' ? 1u : 0u;
    if (start == text.size () || (text[start] == '0' && text.size () - start > 1))
        return fail (error, "invalid decimal string");
    for (std::size_t i = start; i < text.size (); ++i)
        if (text[i] < '0' || text[i] > '9')
            return fail (error, "invalid decimal string");
    const auto result = std::from_chars (text.data (), text.data () + text.size (), out);
    return (result.ec == std::errc{} && result.ptr == text.data () + text.size ())
           || fail (error, "64-bit integer out of range");
}

template <typename T> struct dto_layout
{
    static constexpr auto fields = zlink::json::dto_traits<T>::fields;
    static constexpr std::size_t count = std::tuple_size_v<decltype (fields)>;
    static constexpr auto names = std::apply (
      [] (auto... field) { return std::array<std::string_view, count>{field.name...}; }, fields);
    static constexpr auto required_masks = [] {
        std::array<std::uint64_t, (count + field_mask_bits - 1) / field_mask_bits> masks{};
        std::apply (
          [&] (auto... field) {
              std::size_t index = 0;
              ((masks[index / field_mask_bits] |=
                field.is_defaulted ? 0 : (std::uint64_t{1} << (index % field_mask_bits)),
                ++index),
               ...);
          },
          fields);
        return masks;
    }();
    static constexpr auto order = [] {
        std::array<std::size_t, count> indices{};
        for (std::size_t i = 0; i < count; ++i)
            indices[i] = i;
        std::sort (indices.begin (), indices.end (),
                   [] (auto a, auto b) { return names[a] < names[b]; });
        return indices;
    }();
    static std::size_t find (std::string_view key)
    {
        const auto it =
          std::lower_bound (order.begin (), order.end (), key,
                            [] (auto index, auto name) { return names[index] < name; });
        return it != order.end () && names[*it] == key ? *it : count;
    }
};

template <typename Output> void write_float (double value, Output &out)
{
    // Message model §5 fixes only "finite JSON number"; the text is the shortest
    // round-trip form. Negative zero keeps a fraction so a reader sees a float.
    if (value == 0 && std::signbit (value)) {
        out += "-0.0";
        return;
    }
    if (std::trunc (value) == value && value >= -9007199254740991.0
        && value <= 9007199254740991.0) {
        write_integer (static_cast<std::int64_t> (value), out);
        return;
    }
    char buffer[64];
    const auto converted = std::to_chars (buffer, buffer + sizeof buffer, value);
    out.append (buffer, static_cast<std::size_t> (converted.ptr - buffer));
}

// Field names are compile-time constants; a name that needs no escaping is
// laid out once as `<lead>"name":` and written with a single append.
constexpr bool plain_key (std::string_view name)
{
    for (const char ch : name)
        if (static_cast<unsigned char> (ch) < 0x20 || static_cast<unsigned char> (ch) >= 0x80
            || ch == '"' || ch == '\\')
            return false;
    return true;
}
template <std::size_t N>
constexpr std::array<char, N + 4> key_prefix (std::string_view name, char lead)
{
    std::array<char, N + 4> text{};
    text[0] = lead;
    text[1] = '"';
    for (std::size_t i = 0; i < N; ++i)
        text[i + 2] = name[i];
    text[N + 2] = '"';
    text[N + 3] = ':';
    return text;
}

#if defined(__SSE2__)
// Bit i is set when byte i of the 16 bytes at text needs more than a copy: a control byte, a quote,
// a backslash, or a non-ASCII byte (signed bytes below 0x20 include 0x80..0xFF).
inline unsigned special_mask16 (const char *text) noexcept
{
    const __m128i block = _mm_loadu_si128 (reinterpret_cast<const __m128i *> (text));
    const __m128i special =
      _mm_or_si128 (_mm_or_si128 (_mm_cmplt_epi8 (block, _mm_set1_epi8 (0x20)),
                                  _mm_cmpeq_epi8 (block, _mm_set1_epi8 ('"'))),
                    _mm_cmpeq_epi8 (block, _mm_set1_epi8 ('\\')));
    return static_cast<unsigned> (_mm_movemask_epi8 (special));
}
#endif

// Sixteen bytes at a time where SSE2 exists, then word at a time through the shared primitive;
// the tail runs byte by byte so a short string never pays for a variable-length copy.
template <bool UseSimd = true> inline std::size_t plain_run (const char *text, std::size_t size)
{
    std::size_t index = 0;
#if defined(__SSE2__)
    if constexpr (UseSimd) {
        for (; size - index >= 16; index += 16) {
            if (const auto mask = special_mask16 (text + index))
                return index + static_cast<std::size_t> (std::countr_zero (mask));
        }
    }
#endif
    for (; size - index >= 8; index += 8) {
        std::uint64_t word;
        std::memcpy (&word, text + index, sizeof word);
        const auto count = plain_ascii_prefix (word);
        if (count != 8)
            return index + count;
    }
    for (; index < size; ++index) {
        const auto byte = static_cast<unsigned char> (text[index]);
        if (byte < 0x20 || byte >= 0x80 || byte == '"' || byte == '\\')
            break;
    }
    return index;
}

// One traversal validates the UTF-8 and sizes the escapes, so the write that
// follows extends the output exactly once.
template <bool UseSimd = true>
inline bool measure_escapes (std::string_view value, std::size_t &extra)
{
    const char *const text = value.data ();
    const std::size_t size = value.size ();
    extra = 0;
    for (std::size_t index = 0; index < size;) {
        index += plain_run<UseSimd> (text + index, size - index);
        if (index == size)
            break;
        const auto lead = static_cast<unsigned char> (text[index++]);
        if (lead >= 0x80) {
            if (!consume_utf8 (value, index, lead))
                return false;
        } else
            extra += lead == '"' || lead == '\\' || lead == '\b' || lead == '\f' || lead == '\n'
                         || lead == '\r' || lead == '\t'
                       ? 1
                       : 5;
    }
    return true;
}

template <typename Output, bool UseSimd = true>
bool write_string (std::string_view value, Output &out, std::string *error)
{
    const char *const text = value.data ();
    const std::size_t size = value.size ();
    const auto start = out.size ();
    if (out.capacity () - start >= size + 2) {
        auto *destination = extend (out, size + 2);
        *destination++ = '"';
        std::size_t index = 0;
        bool plain = true;
#if defined(__SSE2__)
        if constexpr (UseSimd) {
            for (; size - index >= 16; index += 16) {
                if (special_mask16 (text + index) != 0) {
                    plain = false;
                    break;
                }
                _mm_storeu_si128 (
                  reinterpret_cast<__m128i *> (destination + index),
                  _mm_loadu_si128 (reinterpret_cast<const __m128i *> (text + index)));
            }
        }
#endif
        for (; plain && size - index >= 8; index += 8) {
            std::uint64_t word;
            std::memcpy (&word, text + index, sizeof word);
            if (plain_ascii_prefix (word) != 8) {
                plain = false;
                break;
            }
            std::memcpy (destination + index, &word, sizeof word);
        }
        if (plain) {
            for (; index < size; ++index) {
                const auto byte = static_cast<unsigned char> (text[index]);
                if (byte < 0x20 || byte >= 0x80 || byte == '"' || byte == '\\') {
                    plain = false;
                    break;
                }
                destination[index] = text[index];
            }
        }
        if (plain) {
            destination[size] = '"';
            return true;
        }
        out.resize (start);
    }
    std::size_t extra;
    if (!measure_escapes<UseSimd> (value, extra))
        return fail (error, "invalid UTF-8 string");
    auto *destination = extend (out, size + extra + 2);
    *destination++ = '"';
    if (extra == 0) {
        if (size != 0)
            std::memcpy (destination, text, size);
        destination += size;
    } else {
        constexpr char hex[] = "0123456789abcdef";
        std::size_t copied = 0;
        for (std::size_t index = 0; index < size;) {
            index += plain_run<UseSimd> (text + index, size - index);
            if (index == size)
                break;
            const auto byte = static_cast<unsigned char> (text[index]);
            if (byte >= 0x80) {
                ++index;
                continue;
            }
            if (index != copied) {
                std::memcpy (destination, text + copied, index - copied);
                destination += index - copied;
            }
            copied = ++index;
            *destination++ = '\\';
            switch (byte) {
                case '"':
                case '\\':
                    *destination++ = static_cast<char> (byte);
                    break;
                case '\b':
                    *destination++ = 'b';
                    break;
                case '\f':
                    *destination++ = 'f';
                    break;
                case '\n':
                    *destination++ = 'n';
                    break;
                case '\r':
                    *destination++ = 'r';
                    break;
                case '\t':
                    *destination++ = 't';
                    break;
                default:
                    *destination++ = 'u';
                    *destination++ = '0';
                    *destination++ = '0';
                    *destination++ = hex[byte >> 4];
                    *destination++ = hex[byte & 15];
            }
        }
        if (size != copied) {
            std::memcpy (destination, text + copied, size - copied);
            destination += size - copied;
        }
    }
    *destination = '"';
    return true;
}

template <typename T> std::size_t estimate_encoded_size (const T &value) noexcept
{
    if constexpr (std::is_same_v<T, nlohmann::json>)
        return 64;
    else if constexpr (optional_type<T>::value)
        return value ? estimate_encoded_size (*value) : 4;
    else if constexpr (std::is_same_v<T, std::string>)
        return value.size () + 2;
    else if constexpr (std::is_same_v<T, bool>)
        return 5;
    else if constexpr (std::is_integral_v<T>)
        return sizeof (T) == 8 ? 22 : 12;
    else if constexpr (std::is_floating_point_v<T>)
        return 24;
    else if constexpr (std::is_enum_v<T>)
        return 24;
    else if constexpr (std::is_same_v<T, std::vector<std::byte>>)
        return (value.size () + 2) / 3 * 4 + 2;
    else if constexpr (vector_type<T>::value) {
        std::size_t total = 2 + value.size ();
        for (const auto &element : value)
            total += estimate_encoded_size (element);
        return total;
    } else if constexpr (map_type<T>::value) {
        std::size_t total = 2;
        for (const auto &[key, element] : value)
            total += key.size () + 4 + estimate_encoded_size (element);
        return total;
    } else {
        using layout = dto_layout<T>;
        std::size_t total = 2;
        [&]<std::size_t... I> (std::index_sequence<I...>) {
            ((total += std::get<I> (layout::fields).name.size () + 4
                       + estimate_encoded_size (value.*(std::get<I> (layout::fields).member))),
             ...);
        }(std::make_index_sequence<layout::count>{});
        return total;
    }
}

template <typename T, typename Output>
bool write_value (const T &value, Output &out, std::string *error)
{
    static_assert (validate_type<T> ());
    if constexpr (std::is_same_v<T, nlohmann::json>) {
        if (!has_finite_numbers (value) || !has_valid_strings (value))
            return fail (error, "invalid JSON value");
        out += dump (value);
    } else if constexpr (optional_type<T>::value) {
        if (value)
            return write_value (*value, out, error);
        out += "null";
    } else if constexpr (std::is_same_v<T, std::string>)
        return write_string (value, out, error);
    else if constexpr (std::is_same_v<T, bool>)
        out += value ? "true" : "false";
    else if constexpr (std::is_integral_v<T>) {
        if constexpr (sizeof (T) == 8)
            write_quoted_integer (value, out);
        else
            write_integer (value, out);
    } else if constexpr (std::is_floating_point_v<T>) {
        if (!valid_float (value))
            return fail (error, "non-finite number; use a finite JSON number");
        write_float (static_cast<double> (value), out);
    } else if constexpr (std::is_enum_v<T>) {
        bool written = false;
        const auto found = visit_enum_entry<T> (
          [&] (auto entry) { return entry.value == value; },
          [&] (auto entry) { written = write_string (entry.name, out, error); });
        return (found && written) || fail (error, "undeclared enum value");
    } else if constexpr (std::is_same_v<T, std::vector<std::byte>>)
        write_bytes (value, out);
    else if constexpr (vector_type<T>::value) {
        out += '[';
        bool first = true;
        for (const auto &element : value) {
            if (!first)
                out += ',';
            first = false;
            if (!write_value<typename vector_type<T>::value_type> (element, out, error))
                return false;
        }
        out += ']';
    } else if constexpr (map_type<T>::value) {
        out += '{';
        bool first = true;
        // JSON object order is lexical even when the application's map comparator differs.
        std::vector<const typename T::value_type *> entries;
        entries.reserve (value.size ());
        for (const auto &entry : value)
            entries.push_back (&entry);
        std::sort (entries.begin (), entries.end (),
                   [] (auto a, auto b) { return a->first < b->first; });
        for (const auto entry : entries) {
            if (!first)
                out += ',';
            first = false;
            if (!write_string (entry->first, out, error))
                return false;
            out += ':';
            if (!write_value (entry->second, out, error))
                return false;
        }
        out += '}';
    } else {
        using layout = dto_layout<T>;
        const auto write_field = [&]<std::size_t Position> () {
            constexpr auto field = std::get<layout::order[Position]> (layout::fields);
            if constexpr (plain_key (field.name)) {
                constexpr auto prefix =
                  key_prefix<field.name.size ()> (field.name, Position == 0 ? '{' : ',');
                out.append (prefix.data (), prefix.size ());
            } else {
                out += Position == 0 ? '{' : ',';
                if (!write_string (field.name, out, error))
                    return false;
                out += ':';
            }
            if (write_value (value.*(field.member), out, error))
                return true;
            if (error) {
                error->insert (0, ": ");
                error->insert (0, field.name);
            }
            return false;
        };
        if constexpr (layout::count == 0)
            out += '{';
        else if (![&]<std::size_t... I> (std::index_sequence<I...>) {
                     return (write_field.template operator()<I> () && ...);
                 }(std::make_index_sequence<layout::count>{}))
            return false;
        out += '}';
    }
    return true;
}

enum class sax_kind
{
    null,
    boolean,
    integer,
    unsigned_integer,
    floating,
    string,
    object,
    array
};
struct sax_event
{
    sax_kind kind;
    bool boolean = false;
    std::int64_t integer = 0;
    std::uint64_t unsigned_integer = 0;
    std::size_t array_size = 0;
    double floating = 0;
    std::string_view text{};
};


class typed_sax final
{
    struct destination
    {
        void *value;
        bool (*accept) (typed_sax &, void *, const sax_event &);
    };
    struct frame
    {
        sax_kind kind;
        void *value;
        destination (*child) (frame &);
        bool (*finish) (typed_sax &, frame &);
        std::vector<std::string> keys;
        bool (*key) (frame &, std::string_view) = &remember_key;
        destination next{nullptr, &skip_value};
        std::uint64_t seen = 0;
        std::vector<std::uint64_t> extra_seen;
        std::string_view field_name;
        std::size_t next_element = 0;
        std::size_t next_key_pos = 0;

        std::uint64_t &seen_word (std::size_t index)
        {
            return index == 0 ? seen : extra_seen[index - 1];
        }
    };
    static constexpr std::size_t inline_frame_capacity = 8;
    alignas (frame) std::array<std::byte, inline_frame_capacity * sizeof (frame)> frame_storage;
    std::pmr::monotonic_buffer_resource frame_resource;
    std::pmr::vector<frame> frames;
    destination root;
    std::string *error;
    bool started = false;
    bool healthy = true;

    bool annotate_failure ()
    {
        healthy = false;
        if (!error)
            return false;
        std::string path;
        for (const auto &parent : frames) {
            if (!parent.field_name.empty ()) {
                if (!path.empty ())
                    path += '.';
                path += parent.field_name;
            } else if (parent.kind == sax_kind::array && parent.next_element != 0) {
                path += '[';
                path += std::to_string (parent.next_element - 1);
                path += ']';
            }
        }
        if (!path.empty ())
            *error = std::move (path) + ": " + *error;
        return false;
    }
    bool reject (const char *message)
    {
        fail (error, message);
        return annotate_failure ();
    }
    bool reject_type (const sax_event &event, const char *message)
    {
        return reject (event.kind == sax_kind::null
                         ? "does not allow null; declare std::optional<T> to allow null"
                         : message);
    }
    static bool finish_container (typed_sax &, frame &) { return true; }
    static destination skipped_child (frame &) { return {nullptr, &skip_value}; }
    static bool skip_value (typed_sax &in, void *, const sax_event &event)
    {
        if (event.kind == sax_kind::object || event.kind == sax_kind::array)
            in.frames.push_back ({event.kind, nullptr, &skipped_child, &finish_container, {}});
        return true;
    }
    template <typename T> static destination target (T &value) { return {&value, &accept<T>}; }
    template <typename T>
    static bool append_boolean (typed_sax &in, void *pointer, const sax_event &event)
    {
        bool value{};
        if (!accept<bool> (in, &value, event))
            return false;
        static_cast<T *> (pointer)->push_back (value);
        return true;
    }
    template <typename T> static destination child (frame &parent)
    {
        auto &value = *static_cast<T *> (parent.value);
        if constexpr (std::is_same_v<T, nlohmann::json>) {
            if (parent.kind == sax_kind::object)
                return target (value[parent.keys.back ()]);
            value.emplace_back ();
            return target (value.back ());
        } else if constexpr (vector_type<T>::value) {
            if constexpr (std::is_same_v<typename vector_type<T>::value_type, bool>)
                return {&value, &append_boolean<T>};
            else {
                value.emplace_back ();
                return target (value.back ());
            }
        } else if constexpr (map_type<T>::value)
            return target (value[parent.keys.back ()]);
        else {
            return parent.next;
        }
    }
    static bool remember_key (frame &parent, std::string_view key, std::size_t index)
    {
        const bool known = index != std::numeric_limits<std::size_t>::max ();
        auto *word = known ? &parent.seen_word (index / field_mask_bits) : nullptr;
        const auto bit = std::uint64_t{1} << (index % field_mask_bits);
        const bool duplicate =
          known ? ((*word & bit) != 0)
                : std::find (parent.keys.begin (), parent.keys.end (), key) != parent.keys.end ();
        if (duplicate)
            return false;
        if (known)
            *word |= bit;
        else
            parent.keys.emplace_back (key);
        return true;
    }
    static bool remember_key (frame &parent, std::string_view key)
    {
        return remember_key (parent, key, std::numeric_limits<std::size_t>::max ());
    }
    template <typename T> static bool dto_key (frame &parent, std::string_view key)
    {
        using layout = dto_layout<T>;
        std::size_t index = layout::count;
        if (parent.next_key_pos < layout::count) {
            const auto candidate = layout::order[parent.next_key_pos];
            const auto expected = layout::names[candidate];
            if (expected.size () == key.size ()
                && std::memcmp (expected.data (), key.data (), key.size ()) == 0) {
                index = candidate;
                ++parent.next_key_pos;
            }
        }
        if (index == layout::count)
            index = layout::find (key);
        parent.next = {nullptr, &skip_value};
        parent.field_name = index == layout::count ? std::string_view{} : layout::names[index];
        if (!remember_key (parent, key,
                           index == layout::count ? std::numeric_limits<std::size_t>::max ()
                                                  : index))
            return false;
        if (index == layout::count)
            return true;
        using select = destination (*) (T &);
        static constexpr auto targets = []<std::size_t... I> (std::index_sequence<I...>) {
            return std::array<select, layout::count>{
              +[] (T &value) { return target (value.*(std::get<I> (layout::fields).member)); }...};
        }(std::make_index_sequence<layout::count>{});
        parent.next = targets[index](*static_cast<T *> (parent.value));
        return true;
    }
    template <typename T> static bool finish (typed_sax &in, frame &parent)
    {
        if constexpr (has_dto<T>) {
            constexpr auto required = dto_layout<T>::required_masks;
            for (std::size_t index = 0; index < required.size (); ++index) {
                const auto missing = required[index] & ~parent.seen_word (index);
                if (missing != 0) {
                    parent.field_name =
                      dto_layout<T>::names[index * field_mask_bits + std::countr_zero (missing)];
                    return in.reject ("missing required property");
                }
            }
        }
        return true;
    }
    template <typename T> bool container (T &out, const sax_event &event, sax_kind expected)
    {
        if (event.kind != expected)
            return reject_type (event, "unexpected JSON container");
        if constexpr (vector_type<T>::value)
            out.reserve (event.array_size);
        frame next{expected, &out, &child<T>, &finish<T>, {}};
        if constexpr (has_dto<T>) {
            next.key = &dto_key<T>;
            if constexpr (dto_layout<T>::count > field_mask_bits)
                next.extra_seen.resize ((dto_layout<T>::count - 1) / field_mask_bits);
        }
        frames.push_back (std::move (next));
        return true;
    }
    template <typename T> static bool accept (typed_sax &in, void *pointer, const sax_event &event)
    {
        static_assert (validate_type<T> ());
        auto &out = *static_cast<T *> (pointer);
        if constexpr (std::is_same_v<T, nlohmann::json>) {
            switch (event.kind) {
                case sax_kind::object:
                    out = nlohmann::json::object ();
                    return in.container (out, event, sax_kind::object);
                case sax_kind::array:
                    out = nlohmann::json::array ();
                    return in.container (out, event, sax_kind::array);
                case sax_kind::null:
                    out = nullptr;
                    break;
                case sax_kind::boolean:
                    out = event.boolean;
                    break;
                case sax_kind::integer:
                    out = event.integer;
                    break;
                case sax_kind::unsigned_integer:
                    out = event.unsigned_integer;
                    break;
                case sax_kind::floating:
                    out = event.floating;
                    break;
                case sax_kind::string:
                    out = event.text;
                    break;
            }
        } else if constexpr (optional_type<T>::value) {
            if (event.kind == sax_kind::null)
                out.reset ();
            else {
                out.emplace ();
                return accept<typename optional_type<T>::value_type> (in, &*out, event);
            }
        } else if constexpr (std::is_same_v<T, std::string>) {
            if (event.kind != sax_kind::string)
                return in.reject_type (event, "expected string");
            out = event.text;
        } else if constexpr (std::is_same_v<T, bool>) {
            if (event.kind != sax_kind::boolean)
                return in.reject_type (event, "expected boolean");
            out = event.boolean;
        } else if constexpr (std::is_integral_v<T>) {
            if constexpr (sizeof (T) == 8) {
                if (event.kind != sax_kind::string)
                    return in.reject_type (event, "expected 64-bit decimal string");
                return read_decimal (event.text, out, in.error) || in.annotate_failure ();
            } else {
                using integer_type = std::conditional_t<std::is_signed_v<T>, std::make_signed_t<T>,
                                                        std::make_unsigned_t<T>>;
                const auto assign = [&] (auto value) {
                    if (!std::in_range<integer_type> (value))
                        return in.reject ("integer out of range");
                    out = static_cast<T> (value);
                    return true;
                };
                if (event.kind == sax_kind::unsigned_integer)
                    return assign (event.unsigned_integer);
                if (event.kind == sax_kind::integer)
                    return assign (event.integer);
                return in.reject_type (event, "expected integer number");
            }
        } else if constexpr (std::is_floating_point_v<T>) {
            double value{};
            if (event.kind == sax_kind::integer)
                value = static_cast<double> (event.integer);
            else if (event.kind == sax_kind::unsigned_integer)
                value = static_cast<double> (event.unsigned_integer);
            else if (event.kind == sax_kind::floating)
                value = event.floating;
            else
                return in.reject_type (event, "expected finite number");
            // Number tokens have already passed the reader's finite decision.
            if (value < -static_cast<double> (std::numeric_limits<T>::max ())
                || value > static_cast<double> (std::numeric_limits<T>::max ()))
                return in.reject ("floating point out of range");
            out = static_cast<T> (value);
        } else if constexpr (std::is_enum_v<T>) {
            if (event.kind != sax_kind::string)
                return in.reject_type (event, "expected enum name string");
            return visit_enum_entry<T> ([&] (auto entry) { return entry.name == event.text; },
                                        [&] (auto entry) { out = entry.value; })
                   || in.reject ("undeclared enum name");
        } else if constexpr (std::is_same_v<T, std::vector<std::byte>>) {
            return (event.kind == sax_kind::string && decode_bytes (event.text, out))
                   || in.reject_type (event, "invalid base64");
        } else if constexpr (vector_type<T>::value) {
            out.clear ();
            return in.container (out, event, sax_kind::array);
        } else if constexpr (map_type<T>::value) {
            out.clear ();
            return in.container (out, event, sax_kind::object);
        } else
            return in.container (out, event, sax_kind::object);
        return true;
    }
    bool dispatch (const sax_event &event)
    {
        if (!healthy)
            return false;
        destination next = root;
        if (frames.empty ()) {
            started = true;
        } else {
            auto &parent = frames.back ();
            if (parent.kind == sax_kind::array)
                ++parent.next_element;
            next = parent.child (parent);
        }
        return next.accept (*this, next.value, event);
    }
    bool end ()
    {
        if (!frames.back ().finish (*this, frames.back ()))
            return false;
        frames.pop_back ();
        return true;
    }

  public:
    template <typename T>
    typed_sax (T &out, std::string *failure) :
        frame_resource (frame_storage.data (), frame_storage.size ()),
        frames (&frame_resource),
        root (target (out)),
        error (failure)
    {
        frames.reserve (initial_frame_capacity);
    }
    typed_sax (const typed_sax &) = delete;
    typed_sax &operator= (const typed_sax &) = delete;
    typed_sax (typed_sax &&) = delete;
    typed_sax &operator= (typed_sax &&) = delete;
    bool complete () const { return healthy && started && frames.empty (); }
    bool syntax_error () { return !healthy ? false : reject ("invalid JSON"); }
    bool value (const sax_event &event)
    {
        return (event.kind != sax_kind::floating || std::isfinite (event.floating))
               && dispatch (event);
    }
    bool borrowed_key (std::string_view value)
    {
        auto &parent = frames.back ();
        if (!parent.key (parent, value))
            return reject ("framework-json-v1 rejects duplicate properties");
        return true;
    }
    bool end_container () { return end (); }
};

template <typename T>
bool try_encode (const T &value, std::string &out, std::string *error = nullptr)
{
    static_assert (validate_type<T> ());
    out.clear ();
    if constexpr (std::is_arithmetic_v<T>) {
        return write_value (value, out, error);
    }
    const std::size_t estimated =
      std::is_same_v<T, std::vector<std::byte>>
        ? estimate_encoded_size (value)
        : std::max (initial_output_capacity, estimate_encoded_size (value));
    if (out.capacity () < estimated)
        out.reserve (estimated);
    return write_value (value, out, error);
}
template <typename T>
std::optional<std::string> try_encode (const T &value, std::string *error = nullptr)
{
    static_assert (validate_type<T> ());
    std::string out;
    if (!try_encode (value, out, error))
        return std::nullopt;
    return out;
}
template <typename T, typename Iterator>
std::optional<T> try_decode (Iterator begin, Iterator end, std::string *error)
{
    auto cursor = begin;
    unsigned char prefix[3]{};
    std::size_t size = 0;
    while (size != 3 && cursor != end)
        prefix[size++] = static_cast<unsigned char> (*cursor++);
    if (size == 3 && prefix[0] == 0xef && prefix[1] == 0xbb && prefix[2] == 0xbf) {
        fail (error, "framework-json-v1 rejects a UTF-8 BOM");
        return std::nullopt;
    }
    T value{};
    typed_sax handler (value, error);
    if (!read_document ({reinterpret_cast<const char *> (std::to_address (begin)),
                         static_cast<std::size_t> (end - begin)},
                        handler)
        || !handler.complete ()) {
        handler.syntax_error ();
        return std::nullopt;
    }
    return value;
}

template <typename T>
bool to_value (const T &value, nlohmann::json &out, std::string *error = nullptr)
{
    auto text = try_encode (value, error);
    if (!text)
        return false;
    auto parsed = try_parse (text->begin (), text->end (), error);
    if (!parsed)
        return false;
    out = std::move (*parsed);
    return true;
}
template <typename T>
bool from_value (const nlohmann::json &in, T &out, std::string *error = nullptr)
{
    if (!has_finite_numbers (in) || !has_valid_strings (in))
        return fail (error, "invalid JSON value");
    const auto text = dump (in);
    auto value = try_decode<T> (text.begin (), text.end (), error);
    if (!value)
        return false;
    out = std::move (*value);
    return true;
}
#if ZLINK_HAS_EXCEPTIONS
template <typename T> nlohmann::json encode_value (const T &value)
{
    nlohmann::json out;
    std::string error;
    if (!to_value (value, out, &error))
        throw std::invalid_argument (error);
    return out;
}
template <typename T> T decode_value (const nlohmann::json &in)
{
    T out{};
    std::string error;
    if (!from_value (in, out, &error))
        throw std::invalid_argument (error);
    return out;
}
#endif
#if ZLINK_HAS_EXCEPTIONS
template <typename T> std::string encode (const T &value)
{
    std::string error;
    auto result = try_encode (value, &error);
    if (!result)
        throw std::invalid_argument (error);
    return std::move (*result);
}
template <typename T, typename Iterator> T decode (Iterator begin, Iterator end)
{
    std::string error;
    auto result = try_decode<T> (begin, end, &error);
    if (!result)
        throw std::invalid_argument (error);
    return std::move (*result);
}
#endif
} // namespace zlink::detail::json_profile
