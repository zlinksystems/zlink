/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/codecs/messagepack.hpp>
#include <zlink/codecs/protobuf.hpp>
#include <google/protobuf/wrappers.pb.h>
#include <zlink/framework/codecs/json_stream_connector.hpp>

#include <cassert>
#include <fstream>
#include <limits>

namespace sc = zlink::stream_connector;
namespace fw = zlink::framework;
using bytes = std::vector<std::uint8_t>;

namespace
{
enum class state
{
    unset,
    ready
};
struct dto
{
    std::string str;
    std::vector<std::byte> bin;
    std::int64_t min{}, max{}, edge{}, outside{}, negative_edge{}, negative_outside{};
    double fraction{};
    state status{};
    std::optional<int> nil = 1;
    std::vector<int> array;
    std::map<std::string, int> map;
    std::string date, decimal, uuid;
    bool operator== (const dto &) const = default;
};
bytes hex (const nlohmann::json &value)
{
    const auto text = value.get<std::string> ();
    assert (!text.empty () && text.size () % 2 == 0);
    bytes result;
    for (std::size_t i = 0; i < text.size (); i += 2)
        result.push_back (static_cast<std::uint8_t> (std::stoul (text.substr (i, 2), nullptr, 16)));
    return result;
}
} // namespace

template <> struct zlink::json::enum_traits<state>
{
    static constexpr auto values = std::array{zlink::json::enum_value (state::unset, "UNSET"),
                                              zlink::json::enum_value (state::ready, "READY")};
};
template <> struct zlink::json::dto_traits<dto>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("str", &dto::str),
                 zlink::json::field ("bin", &dto::bin),
                 zlink::json::field ("i64min", &dto::min),
                 zlink::json::field ("i64max", &dto::max),
                 zlink::json::field ("safeEdge", &dto::edge),
                 zlink::json::field ("safeOutside", &dto::outside),
                 zlink::json::field ("negativeSafeEdge", &dto::negative_edge),
                 zlink::json::field ("negativeSafeOutside", &dto::negative_outside),
                 zlink::json::field ("fraction", &dto::fraction),
                 zlink::json::field ("enum", &dto::status),
                 zlink::json::field ("nil", &dto::nil),
                 zlink::json::field ("array", &dto::array),
                 zlink::json::field ("map", &dto::map),
                 zlink::json::field ("date", &dto::date),
                 zlink::json::field ("decimal", &dto::decimal),
                 zlink::json::field ("uuid", &dto::uuid)};
};

template <typename T>
void check (fw::serializer_registry_t &registry, const bytes &wire, const T &expected)
{
    const auto codec = registry.get<T> ();
    assert (codec.content_type () == "application/x-msgpack");
    assert (codec.serialize (expected).to_bytes () == wire);
    assert (codec.deserialize (fw::encoded_payload_t::from_bytes (wire)) == expected);
    sc::packet_t packet;
    packet.codec = sc::codec_t::message_pack;
    const auto sent = sc::detail::encode_typed_packet ({}, packet, expected);
    assert (sent && sent.value ().payload == wire);
    const auto received = sc::detail::decode_typed_message<T> (packet.codec, wire);
    assert (received && received.value () == expected);
    T output{};
    sc::codecs::decode_payload (packet.codec, wire, output);
    assert (output == expected);
}

namespace app
{
struct wrapped
{
    google::protobuf::StringValue nested;
};
int conversions = 0;
bytes to_stream_payload (const wrapped &value)
{
    ++conversions;
    const auto json = nlohmann::json (value.nested.value ()).dump ();
    return {json.begin (), json.end ()};
}
bool from_stream_payload (sc::codec_t, const bytes &payload, wrapped &value)
{
    ++conversions;
    value.nested.set_value (nlohmann::json::parse (payload).get<std::string> ());
    return true;
}
struct custom
{
    void register_framework_codecs (fw::codec_registration_context_t &context) const
    {
        context.add_serializer<wrapped> (
          [] (const wrapped &value) {
              return fw::encoded_payload_t::from_bytes (to_stream_payload (value));
          },
          [] (const fw::encoded_payload_t &payload) {
              wrapped value;
              from_stream_payload (sc::codec_t::json, payload.to_bytes (), value);
              return value;
          },
          "application/custom");
    }
};
void check_runtime_selection ()
{
    wrapped input;
    input.nested.set_value ("hello");
    const auto json = sc::detail::encode_packet_payload (sc::codec_t::json, input);
    assert (json);
    auto decoded = sc::detail::decode_typed_message<wrapped> (sc::codec_t::json, json.value ());
    assert (decoded && decoded.value ().nested.value () == "hello" && conversions == 2);

    sc::connector_options_t config;
    config.typed_codec =
      std::make_shared<zlink::framework_codecs::messagepack_codec_extension_t> ();
    auto connector = sc::connector_factory_t::create (config);
    std::vector<sc::error_code_t> errors;
    auto subscription =
      connector.on_error ([&] (const sc::error_t &error) { errors.push_back (error.code); });
    connector.send (input).submit ();
    (void) connector.dispatch ();
    assert (errors == std::vector<sc::error_code_t>{sc::error_code_t::validation_failed});
    const auto refused = connector.request (input).submit<wrapped> ();
    assert (!refused && refused.error_code () == sc::error_code_t::validation_failed);
    connector.close ();
    const auto rejected =
      sc::detail::decode_typed_message<wrapped> (sc::codec_t::message_pack, json.value ());
    assert (!rejected && rejected.error_code () == sc::error_code_t::frame_decode_failed);
    assert (conversions == 2);

    for (bool first : {true, false}) {
        fw::serializer_registry_t registry;
        fw::codec_options_builder_t options (registry);
        if (first)
            options.use (custom{});
        options.use (zlink::framework_codecs::messagepack ());
        if (!first) {
            try {
                (void) registry.get<wrapped> ();
                assert (false);
            }
            catch (const fw::framework_exception_t &error) {
                assert (error.kind () == fw::framework_error_kind_t::protocol_error);
                assert (std::string (error.what ()).find ("wrapped") != std::string::npos);
            }
            options.use (custom{});
        }
        auto codec = registry.get<wrapped> ();
        assert (codec.content_type () == "application/custom");
        assert (codec.deserialize (codec.serialize (input)).nested.value () == "hello");
    }
}
} // namespace app

int main ()
{
    app::check_runtime_selection ();
    dto plain;
    const bytes json{'{', '}'};
    assert (!sc::from_stream_payload (sc::codec_t::protobuf, json, plain));
    try {
        sc::codecs::decode_payload (sc::codec_t::protobuf, json, plain);
        assert (false);
    }
    catch (const std::invalid_argument &) {
    }
    sc::connector_options_t config;
    config.typed_codec = std::make_shared<zlink::framework_codecs::protobuf_codec_extension_t> ();
    auto connector = sc::connector_factory_t::create (config);
    std::vector<sc::error_code_t> errors;
    auto subscription =
      connector.on_error ([&] (const sc::error_t &error) { errors.push_back (error.code); });
    connector.send (plain).submit ();
    (void) connector.dispatch ();
    assert (errors == std::vector<sc::error_code_t>{sc::error_code_t::validation_failed});
    const auto refused = connector.request (plain).submit<dto> ();
    assert (!refused && refused.error_code () == sc::error_code_t::validation_failed);
    const auto valid =
      connector.request (google::protobuf::StringValue{}).submit<google::protobuf::StringValue> ();
    assert (!valid && valid.error_code () == sc::error_code_t::disconnected);
    connector.close ();

    const auto vectors =
      nlohmann::json::parse (std::ifstream (ZLINK_FIXTURES "/typed-msgpack-payloads.json"))
        .at ("vectors");
    const auto boundaries =
      nlohmann::json::parse (std::ifstream (ZLINK_FIXTURES "/typed-msgpack-boundaries.json"));
    const auto packed = hex (vectors.at ("all-types").at ("hex"));
    const dto expected{"hello",
                       {std::byte{0}, std::byte{255}, std::byte{127}},
                       INT64_MIN,
                       INT64_MAX,
                       9007199254740991LL,
                       9007199254740992LL,
                       -9007199254740991LL,
                       -9007199254740992LL,
                       1.5,
                       state::ready,
                       std::nullopt,
                       {1, 2},
                       {{"x", 1}},
                       "2026-12-28",
                       "12.340",
                       "123e4567-e89b-12d3-a456-426614174000"};
    fw::serializer_registry_t registry;
    fw::codec_options_builder_t options (registry);
    assert (registry.get<dto> ().content_type () == "application/json");
    options.use (zlink::framework_codecs::messagepack ());
    check (registry, packed, expected);
    fw::serializer_registry_t explicit_registry;
    fw::codec_registration_context_t registration (explicit_registry);
    zlink::framework_codecs::messagepack_codec_extension_t::register_payload_serializer<dto> (
      registration);
    assert (explicit_registry.get<dto> ().serialize (expected).to_bytes () == packed);
    assert (explicit_registry.get<dto> ().deserialize (fw::encoded_payload_t::from_bytes (packed))
            == expected);
    const auto positive = hex (vectors.at ("positive-signed-int64").at ("hex"));
    assert (
      registry.get<std::uint64_t> ().deserialize (fw::encoded_payload_t::from_bytes (positive))
      == 5000000000ULL);
    check (registry, {0xca, 0x3f, 0xc0, 0, 0}, 1.5f);
    check (registry, {0x92, 0xc3, 0xc2}, std::vector<bool>{true, false});
    check (registry, {0x81, 0xa1, 'x', 0xc4, 0x01, 0xff},
           nlohmann::json{{"x", nlohmann::json::binary ({255})}});
    for (const std::size_t size : {31, 32, 255, 256, 65535, 65536}) {
        const std::string text (size, 'x');
        check (registry, nlohmann::json::to_msgpack (text), text);
        const bytes data (size, 0xff);
        check (registry, nlohmann::json::to_msgpack (nlohmann::json::binary (data)), data);
    }
    check (registry, hex (boundaries.at ("integers").at ("hex")),
           boundaries.at ("integers").at ("expected").get<std::vector<std::int64_t>> ());
    check (registry, hex (boundaries.at ("flags").at ("hex")),
           boundaries.at ("flags")
             .at ("expected")
             .get<std::map<std::string, std::map<std::string, bool>>> ());
    check (registry, hex (vectors.at ("typed-failures").at ("unsigned-64-max")), UINT64_MAX);
    check (registry, hex (vectors.at ("binary")), bytes{255});

    auto codec = registry.get<dto> ();
    const auto partial = codec.deserialize (
      fw::encoded_payload_t::from_bytes (hex (vectors.at ("missing-and-unknown").at ("hex"))));
    assert (partial.str == "hi" && partial.nil == 1);
    const auto reordered = codec.deserialize (fw::encoded_payload_t::from_bytes (
      nlohmann::json::to_msgpack ({{"str", "hi"}, {"fraction", 7}, {"enum", "READY"}})));
    assert (reordered.fraction == 7 && reordered.str == "hi" && reordered.status == state::ready);
    auto reject = [&] (const bytes &input) {
        assert (!sc::detail::decode_typed_message<dto> (sc::codec_t::message_pack, input));
        try {
            (void) codec.deserialize (fw::encoded_payload_t::from_bytes (input));
            assert (false);
        }
        catch (const fw::framework_exception_t &error) {
            assert (error.kind () == fw::framework_error_kind_t::protocol_error);
        }
    };
    for (std::size_t size = 0; size < packed.size (); ++size)
        reject (bytes (packed.begin (), packed.begin () + size));
    auto trailing = packed;
    trailing.push_back (0xc0);
    reject (trailing);
    reject (hex (vectors.at ("dto-place-json-bytes").at ("hex")));
    for (const auto tag : {0xdb, 0xc6, 0xdd, 0xdf})
        reject ({0x81, 0xa1, 'x', static_cast<std::uint8_t> (tag), 255, 255, 255, 255});
    bytes deep{0x81, 0xa1, 'x'};
    deep.insert (deep.end (), 10000, 0x91);
    deep.push_back (0xc0);
    reject (deep);
    reject ({0x81, 0xa1, 'x', 0xa1, 0xff});
    reject ({0x81, 0x01, 0xc0});
    reject ({0xc1});
    const auto dynamic_codec = registry.get<nlohmann::json> ();
    bytes nested (99, 0x91);
    nested.push_back (0xc0);
    const auto value = dynamic_codec.deserialize (fw::encoded_payload_t::from_bytes (nested));
    assert (dynamic_codec.serialize (value).to_bytes () == nested);
    nested.insert (nested.begin (), 0x91);
    assert (!sc::detail::decode_typed_message<nlohmann::json> (sc::codec_t::message_pack, nested));
    assert (!sc::detail::encode_packet_payload (sc::codec_t::message_pack,
                                                nlohmann::json::array ({value})));
    assert (!sc::detail::encode_packet_payload (sc::codec_t::message_pack,
                                                std::numeric_limits<double>::infinity ()));
    assert (!sc::detail::encode_packet_payload (sc::codec_t::message_pack, std::string ("\xff")));
    assert (!sc::detail::decode_typed_message<std::uint64_t> (sc::codec_t::message_pack, {0xff}));
    assert (
      !sc::detail::decode_typed_message<std::int8_t> (sc::codec_t::message_pack, {0xcc, 0x80}));
    for (auto bad : {nlohmann::json ("7"), nlohmann::json (UINT64_MAX), nlohmann::json (1.5)})
        reject (nlohmann::json::to_msgpack ({{"i64min", bad}}));
    for (auto bad : {nlohmann::json (1), nlohmann::json ("1"), nlohmann::json ("Other")})
        reject (nlohmann::json::to_msgpack ({{"enum", bad}}));
}
