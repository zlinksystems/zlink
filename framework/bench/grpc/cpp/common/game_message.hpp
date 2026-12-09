/* SPDX-License-Identifier: Elastic-2.0 */
#ifndef ZLINK_CPP_BENCH_GAME_MESSAGE_HPP
#define ZLINK_CPP_BENCH_GAME_MESSAGE_HPP

#include "bench_common.hpp"

#include <zlink/json.hpp>
#include <zlink/json_profile.hpp>
#include <nlohmann/json.hpp>

#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <tuple>
#include <vector>

namespace zlink_cpp_bench
{

struct game_item_t
{
    int32_t count = 0;
    std::string id;
    int32_t slot = 0;
};

struct game_message_t
{
    static constexpr const char *packet_name = "GameMessage";
    std::string display_name;
    int64_t gold = 987654321;
    int32_t heading = 271;
    int64_t hp = 287;
    std::vector<game_item_t> items;
    int64_t level = 42;
    int64_t mp = 164;
    bool online = true;
    int64_t phase = 0;
    std::string player_id;
    std::string room_id;
    int64_t run = 0;
    int64_t sent_ns = 0;
    int64_t seq = 0;
    std::string session;
    int32_t x = -123456;
    int32_t y = 7890;
    int32_t z = 654321;
};

struct small_message_t
{
    static constexpr const char *packet_name = "SmallMessage";
    std::string display_name;
    int32_t phase = 0;
    int64_t run = 0;
    int64_t seq = 0;
};

inline constexpr uint64_t game_run_base = 1'000'000'000;
inline constexpr uint64_t game_run_limit = 9'000'000'000;
inline constexpr uint64_t game_seq_base = 1'000'000'000'000'000;
inline constexpr uint64_t game_stream_stride = 1'000'000'000'000;
inline constexpr uint64_t game_stream_limit = 900;
inline constexpr uint64_t game_timestamp_base = 1'000'000'000'000'000'000;

inline int64_t game_encoded_run (uint64_t run)
{
    if (run >= game_run_limit)
        throw std::out_of_range ("JSON benchmark run");
    return static_cast<int64_t> (game_run_base + run);
}

inline int64_t game_encoded_seq (uint64_t stream, uint64_t ordinal)
{
    if (stream >= game_stream_limit || ordinal >= game_stream_stride)
        throw std::out_of_range ("JSON benchmark stream or ordinal");
    return static_cast<int64_t> (game_seq_base + stream * game_stream_stride + ordinal);
}

inline int32_t game_encoded_phase (phase_t phase)
{
    if (phase != phase_warmup && phase != phase_active)
        throw std::out_of_range ("JSON benchmark phase");
    return phase;
}

inline int64_t game_encoded_timestamp (uint64_t monotonic_ns)
{
    if (monotonic_ns > static_cast<uint64_t> (std::numeric_limits<int64_t>::max ())
                         - game_timestamp_base)
        throw std::out_of_range ("JSON benchmark sentNs");
    return static_cast<int64_t> (game_timestamp_base + monotonic_ns);
}

inline uint64_t game_monotonic_timestamp (int64_t encoded)
{
    if (encoded < static_cast<int64_t> (game_timestamp_base))
        throw std::out_of_range ("JSON benchmark sentNs");
    return static_cast<uint64_t> (encoded) - game_timestamp_base;
}

inline small_message_t make_small_message (
  uint64_t run, phase_t phase, uint64_t ordinal, uint64_t monotonic_ns = now_ns (),
  uint64_t stream = 0)
{
    constexpr char base64url[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    std::string display_name (10, 'A');
    for (auto digit = display_name.rbegin (); digit != display_name.rend (); ++digit) {
        *digit = base64url[monotonic_ns & 63];
        monotonic_ns >>= 6;
    }
    return {display_name, game_encoded_phase (phase), game_encoded_run (run),
            game_encoded_seq (stream, ordinal)};
}

inline size_t game_item_count (size_t payload_size)
{
    switch (payload_size) {
        case 1024:
            return 16;
        case 4096:
            return 88;
        case 65536:
            return 1527;
        default:
            throw std::invalid_argument ("zlink-cpp-json and zlink-framework-cpp-json support "
                                         "payload sizes 1024, 4096, and 65536 only");
    }
}

inline game_message_t make_game_message (
  size_t payload_size, uint64_t run, phase_t phase, uint64_t ordinal, uint64_t monotonic_ns = now_ns (),
  uint64_t stream = 0)
{
    game_message_t value;
    value.phase = game_encoded_phase (phase);
    value.run = game_encoded_run (run);
    value.sent_ns = game_encoded_timestamp (monotonic_ns);
    value.seq = game_encoded_seq (stream, ordinal);
    const size_t count = game_item_count (payload_size);
    switch (payload_size) {
        case 1024:
            value.display_name = "Player_1";
            break;
        case 4096:
            value.display_name = "Play";
            break;
        default:
            value.display_name = "Player_1234567890";
            break;
    }
    value.player_id = "player-0000000000000001";
    value.room_id = "room-000000000000000001";
    value.session = "session-0000000000000001";
    value.items.reserve (count);
    for (size_t i = 0; i < count; ++i) {
        const auto digits = std::to_string (i + 1);
        value.items.push_back (
          {static_cast<int32_t> (i % 9 + 1),
           "item-" + std::string (digits.size () < 8 ? 8 - digits.size () : 0, '0') + digits,
           static_cast<int32_t> (i % 32)});
    }
    return value;
}

inline bool game_stamp_valid (const game_message_t &value)
{
    return value.run >= static_cast<int64_t> (game_run_base)
           && value.run < static_cast<int64_t> (game_run_base + game_run_limit)
           && value.seq >= static_cast<int64_t> (game_seq_base)
           && value.seq < static_cast<int64_t> (game_seq_base + game_stream_limit * game_stream_stride)
           && value.phase >= phase_warmup && value.phase <= phase_active
           && value.sent_ns >= static_cast<int64_t> (game_timestamp_base);
}

inline bool game_stamp_matches (
  const game_message_t &value, uint64_t run, phase_t phase, uint64_t ordinal, size_t payload_size,
  uint64_t stream = 0)
{
    return game_stamp_valid (value) && value.run == game_encoded_run (run)
           && value.phase == game_encoded_phase (phase)
           && value.seq == game_encoded_seq (stream, ordinal)
           && value.items.size () == game_item_count (payload_size);
}

} // namespace zlink_cpp_bench

namespace zlink::json
{
template <> struct dto_traits<zlink_cpp_bench::game_item_t>
{
    static constexpr auto fields = std::tuple{field ("count", &zlink_cpp_bench::game_item_t::count),
                                              field ("id", &zlink_cpp_bench::game_item_t::id),
                                              field ("slot", &zlink_cpp_bench::game_item_t::slot)};
};
template <> struct dto_traits<zlink_cpp_bench::game_message_t>
{
    static constexpr auto fields =
      std::tuple{field ("displayName", &zlink_cpp_bench::game_message_t::display_name),
                 field ("gold", &zlink_cpp_bench::game_message_t::gold),
                 field ("heading", &zlink_cpp_bench::game_message_t::heading),
                 field ("hp", &zlink_cpp_bench::game_message_t::hp),
                 field ("items", &zlink_cpp_bench::game_message_t::items),
                 field ("level", &zlink_cpp_bench::game_message_t::level),
                 field ("mp", &zlink_cpp_bench::game_message_t::mp),
                 field ("online", &zlink_cpp_bench::game_message_t::online),
                 field ("phase", &zlink_cpp_bench::game_message_t::phase),
                 field ("playerId", &zlink_cpp_bench::game_message_t::player_id),
                 field ("roomId", &zlink_cpp_bench::game_message_t::room_id),
                 field ("run", &zlink_cpp_bench::game_message_t::run),
                 field ("sentNs", &zlink_cpp_bench::game_message_t::sent_ns),
                 field ("seq", &zlink_cpp_bench::game_message_t::seq),
                 field ("session", &zlink_cpp_bench::game_message_t::session),
                 field ("x", &zlink_cpp_bench::game_message_t::x),
                 field ("y", &zlink_cpp_bench::game_message_t::y),
                 field ("z", &zlink_cpp_bench::game_message_t::z)};
};
template <> struct dto_traits<zlink_cpp_bench::small_message_t>
{
    static constexpr auto fields =
      std::tuple{field ("d", &zlink_cpp_bench::small_message_t::display_name),
                 field ("p", &zlink_cpp_bench::small_message_t::phase),
                 field ("r", &zlink_cpp_bench::small_message_t::run),
                 field ("s", &zlink_cpp_bench::small_message_t::seq)};
};
} // namespace zlink::json

namespace zlink_cpp_bench
{
inline std::string encode_game_json (const game_message_t &value)
{
    return zlink::detail::json_profile::encode (value);
}

inline game_message_t decode_game_json (const void *data, size_t size)
{
    const auto *begin = static_cast<const char *> (data);
    return zlink::detail::json_profile::decode<game_message_t> (begin, begin + size);
}
} // namespace zlink_cpp_bench

#endif
