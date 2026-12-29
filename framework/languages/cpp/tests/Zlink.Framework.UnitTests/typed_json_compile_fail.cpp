/* SPDX-License-Identifier: Apache-2.0 */
#include <zlink/json_profile.hpp>
#if CASE == 18
#include <zlink/framework/codecs/json_stream_connector.hpp>
#endif

#include <map>
#include <optional>
#include <string>
#include <vector>

namespace
{
/* Stands in for a generated Protobuf message: a class with no dto_traits. The JSON profile knows
 * nothing about Protobuf, so this is all it sees of one. */
class protobuf_message
{
};
struct protobuf_holder
{
    protobuf_message message;
    std::vector<protobuf_message> messages;
};
struct base
{
    int member;
};
struct dto : base
{
    int value;
    const int immutable = 0;
    long double unsupported;
};
enum class state
{
    Ready,
    Alias = Ready,
    Closed
};
} // namespace
#if CASE == 0
namespace
{
void to_json (nlohmann::json &, const dto &)
{
}
void from_json (const nlohmann::json &, dto &)
{
}
} // namespace
#elif CASE == 1
template <> struct zlink::json::dto_traits<dto>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("x", &dto::value), zlink::json::field ("x", &dto::value)};
};
#elif CASE == 2
template <> struct zlink::json::dto_traits<dto>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("x", &dto::immutable)};
};
#elif CASE == 3
template <> struct zlink::json::dto_traits<dto>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("x", &dto::member)};
};
#elif CASE == 4
template <> struct zlink::json::dto_traits<dto>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("x", &dto::unsupported)};
};
#elif CASE == 6
template <> struct zlink::json::enum_traits<state>
{
    static constexpr auto values = std::array{zlink::json::enum_value (state::Ready, "Ready"),
                                              zlink::json::enum_value (state::Closed, "Ready")};
};
#elif CASE == 7
template <> struct zlink::json::enum_traits<state>
{
    static constexpr auto values = std::array{zlink::json::enum_value (state::Ready, "Ready"),
                                              zlink::json::enum_value (state::Alias, "Alias")};
};
#elif CASE == 8
template <> struct zlink::json::enum_traits<state>
{
    static constexpr auto values = std::array{zlink::json::enum_value (state::Ready, "1")};
};
#elif CASE == 9
template <> struct zlink::json::enum_traits<state>
{
    static constexpr auto values = std::array{zlink::json::enum_value (state::Ready, "")};
};
#elif CASE == 10
template <> struct zlink::json::dto_traits<dto>
{
};
#elif CASE == 11
template <> struct zlink::json::enum_traits<state>
{
};
#elif CASE == 12 || CASE == 18
template <> struct zlink::json::dto_traits<protobuf_holder>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("message", &protobuf_holder::message)};
};
#elif CASE == 13
template <> struct zlink::json::dto_traits<protobuf_holder>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("messages", &protobuf_holder::messages)};
};
#endif
int main ()
{
#if CASE == 18
    (void) zlink::stream_connector::codecs::codec_traits<protobuf_holder>::decode_message_pack ({});
#elif CASE == 12 || CASE == 13
    return zlink::detail::json_profile::try_encode (protobuf_holder{}).has_value ();
#elif CASE == 14
    return zlink::detail::json_profile::try_encode (protobuf_message{}).has_value ();
#elif CASE == 15
    return zlink::detail::json_profile::try_encode (std::vector<protobuf_message>{}).has_value ();
#elif CASE == 16
    return zlink::detail::json_profile::try_encode (std::optional<protobuf_message>{}).has_value ();
#elif CASE == 17
    return zlink::detail::json_profile::try_encode (std::map<std::string, protobuf_message>{})
      .has_value ();
#elif CASE < 5 || CASE == 10
    static_assert (zlink::detail::json_profile::is_json_candidate<dto> () == (CASE != 0));
    return zlink::detail::json_profile::try_encode (dto{}).has_value ();
#else
    static_assert (zlink::detail::json_profile::is_json_candidate<state> () == (CASE != 5));
    return zlink::detail::json_profile::try_encode (state::Ready).has_value ();
#endif
}