/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/framework/codecs/json_stream_connector.hpp>
#include <zlink/codecs/messagepack.hpp>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace
{
enum class state
{
    Ready,
    Closed
};
struct dto
{
    std::string id = "p-1";
    std::uint32_t level = 7;
    std::int64_t signed64 = std::numeric_limits<std::int64_t>::min ();
    std::uint64_t unsigned64 = std::numeric_limits<std::uint64_t>::max ();
    std::vector<std::byte> bytes{std::byte{0}, std::byte{0xff}};
    std::vector<std::uint8_t> octets{1, 2};
    state status = state::Closed;
};
struct common_fixture
{
    std::string id;
    std::uint8_t level = 0;
};
struct serializer_builder
{
    std::function<zlink::framework::encoded_payload_t (const dto &)> encode;
    std::function<dto (const zlink::framework::encoded_payload_t &)> decode;
    std::string content_type;

    template <typename T, typename TEncode, typename TDecode>
    void add_serializer (TEncode encode_value, TDecode decode_value, const char *type)
    {
        encode = std::move (encode_value);
        decode = std::move (decode_value);
        content_type = type;
    }
};
} // namespace
template <> struct zlink::json::enum_traits<state>
{
    static constexpr auto values = std::array{zlink::json::enum_value (state::Ready, "Ready"),
                                              zlink::json::enum_value (state::Closed, "Closed")};
};
template <> struct zlink::json::dto_traits<dto>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("signed64", &dto::signed64),
                                              zlink::json::field ("id", &dto::id),
                                              zlink::json::field ("level", &dto::level),
                                              zlink::json::field ("unsigned64", &dto::unsigned64),
                                              zlink::json::field ("bytes", &dto::bytes),
                                              zlink::json::field ("octets", &dto::octets),
                                              zlink::json::field ("status", &dto::status)};
};
template <> struct zlink::json::dto_traits<common_fixture>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("id", &common_fixture::id),
                                              zlink::json::field ("level", &common_fixture::level)};
};
int main ()
{
    const common_fixture fixture{"p-1", 7};
    const std::vector<std::uint8_t> common_bytes{0x82, 0xa2, 'i', 'd', 0xa3, 'p', '-', '1',
                                                 0xa5, 'l',  'e', 'v', 'e',  'l', 0x07};
    assert (zlink::framework::detail::messagepack_profile::encode (fixture) == common_bytes);

    const auto wire = nlohmann::json{{"id", "p-1"},
                                     {"level", 7},
                                     {"signed64", std::numeric_limits<std::int64_t>::min ()},
                                     {"unsigned64", std::numeric_limits<std::uint64_t>::max ()},
                                     {"bytes", nlohmann::json::binary ({0, 255})},
                                     {"octets", nlohmann::json::binary ({1, 2})},
                                     {"status", "Closed"}};
    const auto packed = nlohmann::json::to_msgpack (wire);
    const auto unpacked =
      zlink::stream_connector::codecs::codec_traits<dto>::decode_message_pack (packed);
    assert (unpacked.id == "p-1");
    assert (unpacked.level == 7);
    assert (unpacked.signed64 == std::numeric_limits<std::int64_t>::min ());
    assert (unpacked.unsigned64 == std::numeric_limits<std::uint64_t>::max ());
    assert (unpacked.bytes == std::vector<std::byte> ({std::byte{0}, std::byte{0xff}}));
    assert (unpacked.octets == std::vector<std::uint8_t> ({1, 2}));
    assert (unpacked.status == state::Closed);
    assert (zlink::framework::detail::messagepack_profile::encode (unpacked) == packed);
    serializer_builder builder;
    zlink::framework_codecs::messagepack_codec_extension_t::register_payload_serializer<dto> (
      builder);
    const auto extension_payload = builder.encode (unpacked);
    assert (builder.content_type == "application/x-msgpack");
    assert (extension_payload.to_bytes () == packed);
    assert (builder.decode (extension_payload).level == 7);
    dto stream_value{};
    assert (zlink::stream_connector::from_stream_payload (
      zlink::stream_connector::codec_t::message_pack, packed, stream_value));
    assert (stream_value.id == unpacked.id);
    const auto received = zlink::stream_connector::detail::decode_typed_message<dto> (
      zlink::stream_connector::codec_t::message_pack, packed);
    assert (received && received.value ().id == unpacked.id);
    for (const auto &bad :
         {nlohmann::json (7.0), nlohmann::json ("01"), nlohmann::json ("9223372036854775808")}) {
        auto invalid = wire;
        invalid["signed64"] = bad;
        assert (!zlink::stream_connector::detail::decode_typed_message<dto> (
          zlink::stream_connector::codec_t::message_pack, nlohmann::json::to_msgpack (invalid)));
    }
    for (const auto &bad : {nlohmann::json (1), nlohmann::json ("1"), nlohmann::json ("Other")}) {
        auto invalid = wire;
        invalid["status"] = bad;
        assert (!zlink::stream_connector::detail::decode_typed_message<dto> (
          zlink::stream_connector::codec_t::message_pack, nlohmann::json::to_msgpack (invalid)));
    }
    assert (!zlink::stream_connector::detail::decode_typed_message<dto> (
      zlink::stream_connector::codec_t::message_pack, {0xc1}));
    auto trailing = packed;
    trailing.push_back (0xc0);
    assert (!zlink::stream_connector::detail::decode_typed_message<dto> (
      zlink::stream_connector::codec_t::message_pack, trailing));
    const std::string json_bytes = R"({"id":"p-1","level":7})";
    assert (!zlink::stream_connector::detail::decode_typed_message<dto> (
      zlink::stream_connector::codec_t::message_pack,
      std::vector<std::uint8_t> (json_bytes.begin (), json_bytes.end ())));

    dto value{};
    zlink::stream_connector::codecs::decode_payload (zlink::stream_connector::codec_t::message_pack,
                                                     packed, value);
    assert (value.id == unpacked.id);
}
