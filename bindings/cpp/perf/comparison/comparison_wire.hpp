#ifndef CPP_PERF_COMPARISON_WIRE_HPP
#define CPP_PERF_COMPARISON_WIRE_HPP

#include <string>
#include <string_view>

namespace perf::comparison
{
inline std::string payload_pattern (int size)
{
    static constexpr char alphabet[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve (static_cast<size_t> ((size + 2) / 3 * 4));
    for (int i = 0; i < size; i += 3) {
        const auto byte = [] (int n) {
            return static_cast<unsigned> ((31 * n + 17 * (n / 251) + 29) % 256);
        };
        const unsigned value = (byte (i) << 16) | (i + 1 < size ? byte (i + 1) << 8 : 0)
                               | (i + 2 < size ? byte (i + 2) : 0);
        out += alphabet[(value >> 18) & 63];
        out += alphabet[(value >> 12) & 63];
        out += i + 1 < size ? alphabet[(value >> 6) & 63] : '=';
        out += i + 2 < size ? alphabet[value & 63] : '=';
    }
    return out;
}

inline bool consume (std::string_view &bytes, std::string_view expected)
{
    if (!bytes.starts_with (expected))
        return false;
    bytes.remove_prefix (expected.size ());
    return true;
}

} // namespace perf::comparison

#endif
