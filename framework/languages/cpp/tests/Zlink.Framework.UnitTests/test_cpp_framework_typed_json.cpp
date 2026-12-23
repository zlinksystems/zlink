/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/json.hpp>
#include <zlink/framework.hpp>
#include <zlink/framework/codecs/json_stream_connector.hpp>
#include "../support/cpp_source_root.hpp"
#ifdef NDEBUG
#undef NDEBUG
#endif
#include <cassert>
#include <fstream>
#include <limits>
#include <bit>
#include <random>
#include <iostream>
namespace
{
enum class state
{
    Ready,
    Closed
};
struct dto
{
    std::int64_t signed64;
    std::uint64_t unsigned64;
    state status;
    std::optional<std::string> nullable;
    std::vector<std::byte> bytes;
    std::map<std::string, std::vector<std::int64_t>> nested;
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
                                              zlink::json::field ("unsigned64", &dto::unsigned64),
                                              zlink::json::field ("status", &dto::status),
                                              zlink::json::field ("nullable", &dto::nullable),
                                              zlink::json::field ("bytes", &dto::bytes),
                                              zlink::json::field ("nested", &dto::nested)};
};
struct golden_dto
{
    std::int64_t signed64;
    std::uint64_t unsigned64;
    std::int32_t int32;
    double ratio;
    state status;
    std::vector<std::byte> bytes;
    std::optional<std::string> nullable;
    std::map<std::string, int> labels;
};
struct required_presence_dto
{
    std::string code;
    std::optional<std::string> access_token;
    std::int32_t account_id;
    std::int32_t attempts = 5;
};
template <> struct zlink::json::dto_traits<required_presence_dto>
{
    static constexpr auto fields = std::tuple{
      zlink::json::field ("code", &required_presence_dto::code),
      zlink::json::field ("accessToken", &required_presence_dto::access_token),
      zlink::json::field ("accountId", &required_presence_dto::account_id),
      zlink::json::field ("attempts", &required_presence_dto::attempts, zlink::json::defaulted)};
};
template <> struct zlink::json::dto_traits<golden_dto>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("signed64", &golden_dto::signed64),
                 zlink::json::field ("unsigned64", &golden_dto::unsigned64),
                 zlink::json::field ("int32", &golden_dto::int32),
                 zlink::json::field ("ratio", &golden_dto::ratio),
                 zlink::json::field ("state", &golden_dto::status),
                 zlink::json::field ("bytes", &golden_dto::bytes),
                 zlink::json::field ("nullable", &golden_dto::nullable),
                 zlink::json::field ("labels", &golden_dto::labels)};
};
void verify_goldens ()
{
    namespace p = zlink::detail::json_profile;
    std::ifstream input (zlink::framework::test::wire_golden ("framework-json-v1.json"));
    assert (input);
    const auto fixture = nlohmann::json::parse (input);
    for (const auto &item : fixture.at ("valid")) {
        const auto text = item.at ("jsonUtf8").get<std::string> ();
        auto value = p::try_decode<golden_dto> (text.begin (), text.end ());
        assert (value);
        const auto wire = p::encode_value (*value);
        auto expected = nlohmann::json::parse (text);
        expected.erase ("unknownFuture");
        assert (wire == expected);
    }
    for (const auto &item : fixture.at ("invalid")) {
        const auto text = item.at ("jsonUtf8").get<std::string> ();
        assert (!p::try_decode<golden_dto> (text.begin (), text.end ()));
    }
}
void verify_required_presence ()
{
    namespace p = zlink::detail::json_profile;
    std::ifstream input (
      zlink::framework::test::wire_golden ("framework-json-required-presence.txt"));
    assert (input);
    std::string line;
    while (std::getline (input, line)) {
        const auto separator = line.find ('\t');
        assert (separator != std::string::npos);
        const auto expected = line.substr (0, separator) == "valid";
        const auto text = line.substr (separator + 1);
        auto value = p::try_decode<required_presence_dto> (text.begin (), text.end ());
        assert (value.has_value () == expected);
        if (value)
            assert (value->attempts == (text.find ("\"attempts\"") == std::string::npos ? 5 : 12));
    }
}
struct tree_leaf
{
    std::int64_t number = 0;
    state status = state::Ready;
};
struct tree
{
    tree_leaf nested;
    std::vector<tree_leaf> list;
    std::map<std::string, tree_leaf> map;
};
template <> struct zlink::json::dto_traits<tree_leaf>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("number", &tree_leaf::number),
                                              zlink::json::field ("status", &tree_leaf::status)};
};
template <> struct zlink::json::dto_traits<tree>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("nested", &tree::nested),
                 zlink::json::field ("list", &tree::list), zlink::json::field ("map", &tree::map)};
};
void verify_boundaries ()
{
    namespace p = zlink::detail::json_profile;
    for (auto value :
         {INT64_MIN, INT64_MAX, std::int64_t (-1), std::int64_t (0), std::int64_t (1)}) {
        const auto wire = p::encode_value (value);
        assert (wire.is_string ());
        assert (p::decode_value<std::int64_t> (wire) == value);
    }
    for (auto value : {std::uint64_t (0), std::uint64_t (1), UINT64_MAX}) {
        const auto wire = p::encode_value (value);
        assert (wire.is_string ());
        assert (p::decode_value<std::uint64_t> (wire) == value);
    }
    for (const auto &invalid :
         {"-1", "18446744073709551616", "01", "+1", "1.0", "1e0", " 1", "", "-0"}) {
        std::uint64_t out{};
        assert (!p::from_value (nlohmann::json (invalid), out));
    }
    std::int64_t signed_value{};
    std::uint64_t unsigned_value{};
    assert (!p::from_value (nlohmann::json (7), signed_value));
    assert (!p::from_value (nlohmann::json (7), unsigned_value));
    std::int32_t small{};
    std::uint32_t unsigned_small{};
    assert (!p::from_value (nlohmann::json (2147483648LL), small));
    assert (!p::from_value (nlohmann::json (-2147483649LL), small));
    assert (!p::from_value (nlohmann::json (-1), unsigned_small));
    assert (!p::from_value (nlohmann::json (4294967296ULL), unsigned_small));
    assert (!p::from_value (nlohmann::json (1.5), small));
    assert (!p::from_value (nlohmann::json ("1"), small));
    assert (p::encode_value (INT32_MIN).is_number_integer ());
    assert (p::encode_value (UINT32_MAX).is_number_integer ());
    assert (!p::try_encode (std::numeric_limits<double>::infinity ()));
    assert (!p::try_encode (std::numeric_limits<float>::quiet_NaN ()));
    assert (!p::try_encode (std::string ("\xff", 1)));
    std::vector<std::byte> bytes;
    for (auto text : {"AQI", "AB==", "A===", "====", "/x==", "AQI=AAAA", "AA=A"})
        assert (!p::decode_bytes (text, bytes));
    assert (p::decode_bytes ("", bytes));
    assert (p::decode_bytes ("AQI=", bytes));
    assert (bytes.size () == 2);
    tree value{
      {1, state::Closed}, {{INT64_MAX, state::Ready}}, {{"leaf", {INT64_MIN, state::Closed}}}};
    auto wire = p::encode_value (value);
    assert (wire["nested"]["number"] == "1");
    auto decoded = p::decode_value<tree> (wire);
    assert (decoded.map.at ("leaf").number == INT64_MIN);
    wire["list"][0]["status"] = 0;
    tree rejected;
    assert (!p::from_value (wire, rejected));
    std::string bom = "\xef\xbb\xbf{}", duplicate = "{\"outer\":{\"x\":0,\"x\":1}}";
    assert (!p::try_parse (bom.begin (), bom.end ()));
    assert (!p::try_parse (duplicate.begin (), duplicate.end ()));
}
void verify_sax_boundaries ()
{
    namespace p = zlink::detail::json_profile;
    const tree value{};
    const auto wire = p::encode (value);
    for (const auto *suffix : {" true", " {}", " []", " trailing"}) {
        const auto text = wire + suffix;
        assert (!p::try_decode<tree> (text.begin (), text.end ()));
    }
    const auto spaced = wire + " \r\n\t";
    assert (p::try_decode<tree> (spaced.begin (), spaced.end ()));
    const auto prefix = wire.substr (0, wire.size () - 1) + ",\"ignored\":";
    const auto unknown = prefix + "{\"array\":[{\"x\":1},null,42],\"x\":2}}";
    assert (p::try_decode<tree> (unknown.begin (), unknown.end ()));
    for (const auto &bad :
         std::vector<std::string>{"{\"x\":1,\"x\":2}", "[{\"x\":1,\"x\":2}]", "1e999",
                                  R"({"x":"\ud800"})", std::string ("\"") + char (0x80) + '"'}) {
        const auto text = prefix + bad + '}';
        assert (!p::try_decode<tree> (text.begin (), text.end ()));
    }
    const auto bom = std::string ("\xef\xbb\xbf") + wire;
    assert (!p::try_decode<tree> (bom.begin (), bom.end ()));
}

void verify_float_round_trips ()
{
    namespace p = zlink::detail::json_profile;
    std::size_t checked = 0;
    const auto verify = [&] (double value) {
        assert (std::isfinite (value));
        const auto wire = p::encode (value);
        const auto decoded = p::try_decode<double> (wire.begin (), wire.end ());
        assert (decoded);
        assert (std::bit_cast<std::uint64_t> (*decoded) == std::bit_cast<std::uint64_t> (value));
        // Message model §5 fixes only a finite JSON number, not its text form.
        assert (nlohmann::json::parse (wire).is_number ());
        ++checked;
    };
    for (double value :
         {0.0, -0.0, std::numeric_limits<double>::denorm_min (),
          std::numeric_limits<double>::min (), std::numeric_limits<double>::max (), 0.0001, 0.00001,
          1e15, 1e16, 61700135196713504.0, 4.6198674636351205e304, -666672776458465.75}) {
        verify (value);
        verify (-value);
        for (double direction : {-std::numeric_limits<double>::infinity (),
                                 std::numeric_limits<double>::infinity ()}) {
            const auto adjacent = std::nextafter (value, direction);
            if (std::isfinite (adjacent))
                verify (adjacent);
        }
    }
    for (std::uint64_t exponent = 0; exponent < 2047; ++exponent)
        for (std::uint64_t mantissa : {std::uint64_t (0), std::uint64_t (1),
                                       (std::uint64_t (1) << 51), (std::uint64_t (1) << 52) - 1})
            for (std::uint64_t sign : {std::uint64_t (0), std::uint64_t (1) << 63})
                verify (std::bit_cast<double> (sign | (exponent << 52) | mantissa));
    std::mt19937_64 random (1713);
    std::size_t random_checked = 0;
    while (random_checked != 200000) {
        const double value = std::bit_cast<double> (random ());
        if (!std::isfinite (value))
            continue;
        verify (value);
        ++random_checked;
    }
    std::cout << "double_round_trips=" << checked << " random=" << random_checked << '\n';
}

void verify_float_bytes ()
{
    namespace p = zlink::detail::json_profile;
    // Integral doubles within the safe range use the integer form.
    for (const auto &[value, expected] :
         std::array{std::pair{0.0, "0"}, std::pair{120.0, "120"}, std::pair{60.0, "60"},
                    std::pair{9007199254740991.0, "9007199254740991"}})
        assert (p::encode (value) == expected);
    // Every other value is a JSON number that reads back to the same bits.
    for (const auto value :
         std::array{-0.0, 0.0001, 0.00001, 1e16, 1000000.25, 61700135196713504.0,
                    4.6198674636351205e304, -666672776458465.75, 9007199254740994.0}) {
        const auto text = p::encode (value);
        assert (nlohmann::json::parse (text).is_number ());
        const auto decoded = p::decode<double> (text.begin (), text.end ());
        assert (std::bit_cast<std::uint64_t> (decoded) == std::bit_cast<std::uint64_t> (value));
    }
}

std::string legacy_encode_bytes (const std::vector<std::byte> &bytes)
{
    std::string text;
    text.reserve ((bytes.size () / 3 + (bytes.size () % 3 != 0)) * 4);
    for (std::size_t i = 0; i < bytes.size (); i += 3) {
        const unsigned a = std::to_integer<unsigned> (bytes[i]);
        const unsigned b = i + 1 < bytes.size () ? std::to_integer<unsigned> (bytes[i + 1]) : 0;
        const unsigned c = i + 2 < bytes.size () ? std::to_integer<unsigned> (bytes[i + 2]) : 0;
        text += zlink::detail::json_profile::base64_alphabet[a >> 2];
        text += zlink::detail::json_profile::base64_alphabet[((a & 3) << 4) | (b >> 4)];
        text += i + 1 < bytes.size ()
                  ? zlink::detail::json_profile::base64_alphabet[((b & 15) << 2) | (c >> 6)]
                  : '=';
        text += i + 2 < bytes.size () ? zlink::detail::json_profile::base64_alphabet[c & 63] : '=';
    }
    return text;
}
bool legacy_decode_bytes (std::string_view text, std::vector<std::byte> &bytes)
{
    namespace p = zlink::detail::json_profile;
    if (text.size () % 4)
        return false;
    bytes.clear ();
    for (std::size_t i = 0; i < text.size (); i += 4) {
        unsigned v[4]{};
        for (unsigned j = 0; j < 4; ++j) {
            if (text[i + j] == '=' && j >= 2 && i + 4 == text.size ())
                continue;
            const auto n = p::base64_alphabet.find (text[i + j]);
            if (n == std::string_view::npos)
                return false;
            v[j] = static_cast<unsigned> (n);
        }
        bytes.push_back (std::byte ((v[0] << 2) | (v[1] >> 4)));
        if (text[i + 2] != '=')
            bytes.push_back (std::byte ((v[1] << 4) | (v[2] >> 2)));
        if (text[i + 3] != '=')
            bytes.push_back (std::byte ((v[2] << 6) | v[3]));
    }
    return legacy_encode_bytes (bytes) == text;
}
void verify_base64_padding ()
{
    namespace p = zlink::detail::json_profile;
    std::vector<std::byte> previous, current;
    std::size_t canonical = 0, noncanonical = 0;
    const auto verify = [&] (const std::string &text) {
        const bool expected = legacy_decode_bytes (text, previous);
        assert (p::decode_bytes (text, current) == expected);
        if (expected) {
            assert (current == previous);
            ++canonical;
        } else
            ++noncanonical;
    };
    for (const std::string prefix : {"", "AAAA"}) {
        for (const char a : p::base64_alphabet)
            for (const char b : p::base64_alphabet) {
                verify (prefix + a + b + "==");
                for (const char c : p::base64_alphabet)
                    verify (prefix + a + b + c + "=");
            }
    }
    for (const std::string text : {"", "AAAA", "AQIDBAUG", "A", "AAA", "AAAA=", "=AAA", "A=AA",
                                   "AA=A", "AA==AAAA", "AAAA\n", "AA-_", "AA?="})
        verify (text);
    for (unsigned ch = 0; ch < 256; ++ch)
        for (std::size_t position = 0; position < 4; ++position) {
            auto text = std::string ("AAAA");
            text[position] = static_cast<char> (ch);
            verify (text);
            verify ("AAAA" + text);
            verify (text + "AAAA");
        }
    assert (canonical > 0 && noncanonical > 0);
    std::cout << "base64_canonical=" << canonical << " base64_noncanonical=" << noncanonical
              << '\n';
}
struct bytes_dto
{
    std::vector<std::byte> body;
};
template <> struct zlink::json::dto_traits<bytes_dto>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("body", &bytes_dto::body)};
};
void verify_byte_sequence_wire ()
{
    namespace fw = zlink::framework;
    namespace p = zlink::detail::json_profile;
    fw::serializer_registry_t registry;
    const auto serializer = registry.get<bytes_dto> ();
    assert (serializer.content_type () == "application/json");
    std::ifstream goldens (zlink::framework::test::cpp_source_root ()
                           / "tests/Zlink.Framework.UnitTests/typed_json_bytes_golden.jsonl");
    assert (goldens);
    for (const auto size : {0, 1, 2, 3, 127, 128, 1024, 4096}) {
        bytes_dto input;
        input.body.resize (size);
        for (int i = 0; i < size; ++i)
            input.body[i] = std::byte (i % 256);
        std::string expected;
        assert (std::getline (goldens, expected));
        auto encoded = serializer.serialize (input);
        assert (encoded.to_string () == expected);
        assert (serializer.deserialize (encoded).body == input.body);
        assert (serializer.deserialize (fw::encoded_payload_t::from_string (expected)).body
                == input.body);
        const auto message = zlink::message_t::from_json (input);
        assert (std::string (reinterpret_cast<const char *> (message.data ()), message.size ())
                == expected);
        assert (message.parse_json<bytes_dto> ().body == input.body);
        auto connector = zlink::stream_connector::detail::to_packet_payload (input, 0);
        assert (connector);
        assert (std::string (connector.value ().begin (), connector.value ().end ()) == expected);
        auto decoded = zlink::stream_connector::detail::decode_typed_message<bytes_dto> (
          zlink::stream_connector::codec_t::json, connector.value ());
        assert (decoded && decoded.value ().body == input.body);
        const auto atom = expected.substr (8, expected.size () - 9);
        using collection_t = std::vector<std::vector<std::byte>>;
        const collection_t collection{input.body, {}, input.body};
        assert (p::encode (input.body) == atom);
        const auto array = "[" + atom + ",\"\"," + atom + "]";
        assert (p::encode (collection) == array);
        const auto back = p::try_decode<collection_t> (array.begin (), array.end ());
        assert (back && *back == collection);
    }
    std::string extra;
    assert (!std::getline (goldens, extra));
    for (const std::string text : {R"({"body":"\u0041A=="})", R"({"body":"\/w=="})"}) {
        const auto value = serializer.deserialize (fw::encoded_payload_t::from_string (text));
        assert (value.body.size () == 1);
    }
    for (const std::string text :
         {R"({"body":null})", R"({"body":[0]})", R"({"body":"AB=="})", R"({"body":"AAF="})",
          R"({"body":"AA"})", R"({"body":"AA==AA=="})"}) {
        bool rejected = false;
        try {
            (void) serializer.deserialize (fw::encoded_payload_t::from_string (text));
        }
        catch (const fw::framework_exception_t &) {
            rejected = true;
        }
        assert (rejected);
    }
    std::cout << "byte_sequence_wire_sizes=0,1,2,3,127,128,1024,4096\n";
}
struct mask_dto
{
    int value = 0;
};
struct empty_dto
{
};
template <> struct zlink::json::dto_traits<empty_dto>
{
    static constexpr auto fields = std::tuple{};
};
template <> struct zlink::json::dto_traits<mask_dto>
{
    static constexpr auto names = [] {
        std::array<std::array<char, 3>, 65> result{};
        for (std::size_t i = 0; i < result.size (); ++i)
            result[i] = {'f', static_cast<char> ('0' + i / 10), static_cast<char> ('0' + i % 10)};
        return result;
    }();
    static constexpr auto fields = []<std::size_t... I> (std::index_sequence<I...>) {
        return std::tuple{
          zlink::json::field (std::string_view (names[I].data (), 3), &mask_dto::value)...};
    }(std::make_index_sequence<65>{});
};
void verify_field_masks ()
{
    namespace p = zlink::detail::json_profile;
    const auto wire = p::encode (mask_dto{7});
    auto value = p::try_decode<mask_dto> (wire.begin (), wire.end ());
    assert (value && value->value == 7);
    for (const std::string name : {"f00", "f63", "f64"}) {
        auto duplicate = wire;
        duplicate.insert (1, "\"" + name + "\":7,");
        assert (!p::try_decode<mask_dto> (duplicate.begin (), duplicate.end ()));
        auto missing = wire;
        const auto start = missing.find ("\"" + name + "\":7");
        missing.erase (start, 7);
        if (start == 1)
            missing.erase (start, 1);
        else
            missing.erase (start - 1, 1);
        assert (!p::try_decode<mask_dto> (missing.begin (), missing.end ()));
    }
    for (const std::string text : {"{}", "{\"future\":{\"nested\":[[[[1]]]]}}"})
        assert (p::try_decode<empty_dto> (text.begin (), text.end ()));
    for (const std::string text : {"{\"future\":1,\"future\":2}", "{\"future\":{\"x\":1,\"x\":2}}"})
        assert (!p::try_decode<empty_dto> (text.begin (), text.end ()));
}

struct payload_contract_dto
{
    std::vector<std::byte> body;
};
template <> struct zlink::json::dto_traits<payload_contract_dto>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("body", &payload_contract_dto::body)};
};
struct property_contract_dto
{
    std::vector<std::byte> body;
};
template <> struct zlink::json::dto_traits<property_contract_dto>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("body", &property_contract_dto::body, zlink::json::defaulted)};
};
struct encode_string_dto
{
    std::string value;
};
template <> struct zlink::json::dto_traits<encode_string_dto>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("wireValue", &encode_string_dto::value)};
};
struct encode_object_dto
{
    encode_string_dto value;
};
template <> struct zlink::json::dto_traits<encode_object_dto>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("wireValue", &encode_object_dto::value)};
};
struct encode_nullable_dto
{
    std::optional<std::string> text;
    std::optional<encode_string_dto> child;
};
template <> struct zlink::json::dto_traits<encode_nullable_dto>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("text", &encode_nullable_dto::text),
                 zlink::json::field ("child", &encode_nullable_dto::child)};
};

void verify_payload_contract ()
{
    namespace p = zlink::detail::json_profile;
    std::ifstream input (zlink::framework::test::repository_root ()
                         / "framework/test/fixtures/typed-json-payload.tsv");
    assert (input);
    std::string line;
    int failures = 0;
    while (std::getline (input, line)) {
        if (line.empty () || line[0] == '#')
            continue;
        const auto a = line.find ('\t');
        const auto b = line.find ('\t', a + 1);
        const auto c = line.find ('\t', b + 1);
        const auto text = line.substr (c + 1);
        const auto shape = line.substr (b + 1, c - b - 1);
        if (shape.starts_with ("encode-")) {
            const bool expected = line.substr (a + 1, b - a - 1) == "accept";
            if (shape == "encode-nullable") {
                const auto wire = p::try_encode (encode_nullable_dto{});
                std::cout << "ENCODE_CONTRACT " << line.substr (0, a)
                          << " wire=" << wire.value_or ("<error>") << std::endl;
                assert (expected && wire
                        && nlohmann::json::parse (*wire) == nlohmann::json::parse (text));
            } else {
                // By-value string/DTO fields cannot contain null. Raw and smart pointers
                // are not typed JSON candidates; optional<T> is the nullable declaration.
                // Assigning a null C string violates std::string preconditions; it
                // does not create a valid null string and must not be used as a probe.
                static_assert (!std::is_assignable_v<encode_string_dto &, std::nullptr_t>);
                static_assert (!p::is_json_candidate<std::string *> ());
                static_assert (!p::is_json_candidate<std::shared_ptr<encode_string_dto>> ());
                const bool representable =
                  shape == "encode-string"
                    ? p::try_decode<encode_string_dto> (text.begin (), text.end ()).has_value ()
                    : p::try_decode<encode_object_dto> (text.begin (), text.end ()).has_value ();
                std::cout << "ENCODE_CONTRACT " << line.substr (0, a)
                          << " null-not-representable=" << !representable << std::endl;
                assert (!expected && !representable);
                assert (p::try_encode (encode_string_dto{""}) == "{\"wireValue\":\"\"}");
                assert (p::try_encode (encode_object_dto{})
                        == "{\"wireValue\":{\"wireValue\":\"\"}}");
            }
            continue;
        }
        const bool accepted =
          line.substr (b + 1, c - b - 1) == "ctor"
            ? p::try_decode<payload_contract_dto> (text.begin (), text.end ()).has_value ()
            : p::try_decode<property_contract_dto> (text.begin (), text.end ()).has_value ();
        const bool expected = line.substr (a + 1, b - a - 1) == "accept";
        std::cout << "PAYLOAD_CONTRACT " << line.substr (0, a) << " accepted=" << accepted
                  << " expected=" << expected << std::endl;
        failures += accepted != expected;
    }
    assert (failures == 0);
}
// Exercise syntax and profile validation across skipped and typed containers.
void verify_parser_boundaries ()
{
    namespace p = zlink::detail::json_profile;
    for (const std::string text : {"null", "true", "false", "-0", "18446744073709551616", "1e-400",
                                   R"([{},[],{"a":[true,null,{"b":"\uD83D\uDE00"}]},"é",-2.5e+3])",
                                   R"({"a":"\"\\\n","b":[0,1],"c":{"d":"last"}})"}) {
        const auto actual = p::try_decode<nlohmann::json> (text.begin (), text.end ());
        assert (actual && *actual == nlohmann::json::parse (text));
    }
    for (const std::string text : {"",
                                   " ",
                                   "-",
                                   "00",
                                   "-01",
                                   "1.",
                                   "1e",
                                   "1e+",
                                   "1e400",
                                   "[1,]",
                                   "[,1]",
                                   "[}",
                                   "{]",
                                   R"({"a" 1})",
                                   R"({"a":})",
                                   R"({"a":1,})",
                                   R"({"a":1 "b":2})",
                                   R"({"a":1,"\u0061":2})",
                                   "{}[]",
                                   R"("\uD800")"}) {
        assert (!p::try_decode<nlohmann::json> (text.begin (), text.end ()));
    }
    for (const auto &[text, expected] :
         {std::pair{std::string (R"("01")"), "invalid decimal string"},
          std::pair{std::string (R"("9223372036854775808")"), "64-bit integer out of range"}}) {
        std::string error;
        assert (!p::try_decode<std::int64_t> (text.begin (), text.end (), &error));
        assert (error == expected);
    }
    const std::string skipped =
      R"({"code":"ok","accessToken":null,"accountId":1,"future":[{"text":"é\n","n":1.5}]})";
    assert (p::try_decode<required_presence_dto> (skipped.begin (), skipped.end ()));
    const std::string duplicate_unknown =
      R"({"code":"ok","accessToken":null,"accountId":1,"future":{"x":[],"x":{}}})";
    assert (
      !p::try_decode<required_presence_dto> (duplicate_unknown.begin (), duplicate_unknown.end ()));
}

// Nesting depth must not grow the call stack: a peer can send a body nested
// far deeper than any DTO, and decoding it has to fail or skip, not overflow.
void verify_deep_nesting ()
{
    namespace p = zlink::detail::json_profile;
    constexpr std::size_t depth = 100000;
    const std::string arrays = std::string (depth, '[') + std::string (depth, ']');
    std::string objects;
    for (std::size_t i = 0; i < depth; ++i)
        objects += "{\"a\":";
    objects += "1" + std::string (depth, '}');
    for (const std::string &nested : {arrays, objects}) {
        assert (!p::try_decode<std::vector<std::int64_t>> (nested.begin (), nested.end ()));
        const std::string unknown = "{\"future\":" + nested + "}";
        assert (p::try_decode<empty_dto> (unknown.begin (), unknown.end ()));
    }
}

void verify_string_encoding_parity ()
{
    namespace p = zlink::detail::json_profile;
    const auto scalar_plain_run = [] (std::string_view value) -> std::size_t {
        for (std::size_t i = 0; i < value.size (); ++i) {
            const auto b = static_cast<unsigned char> (value[i]);
            if (b < 0x20 || b >= 0x80 || b == '"' || b == '\\')
                return i;
        }
        return value.size ();
    };
    const auto check = [&] (std::string_view input, bool expected_ok) {
        const auto ref_run = scalar_plain_run (input);
        assert (p::plain_run<true> (input.data (), input.size ()) == ref_run);
        assert (p::plain_run<false> (input.data (), input.size ()) == ref_run);
        for (const bool pre_reserve : {false, true}) {
            std::string simd_out = "p:";
            std::string scalar_out = "p:";
            if (pre_reserve) {
                simd_out.reserve (simd_out.size () + input.size () + 64);
                scalar_out.reserve (scalar_out.size () + input.size () + 64);
            }
            std::string simd_err;
            std::string scalar_err;
            const bool simd_ok = p::write_string<std::string, true> (input, simd_out, &simd_err);
            const bool scalar_ok =
              p::write_string<std::string, false> (input, scalar_out, &scalar_err);
            assert (simd_ok == expected_ok);
            assert (scalar_ok == expected_ok);
            if (expected_ok) {
                assert (simd_out == scalar_out);
            } else {
                assert (simd_err == scalar_err);
            }
        }
    };
    // Plain ASCII across every 16B / 8B / 1B boundary.
    for (std::size_t len = 0; len <= 67; ++len) {
        std::string plain (len, 'a');
        for (std::size_t i = 0; i < len; ++i)
            plain[i] = static_cast<char> (0x20 + (i % 95));
        for (char &ch : plain)
            if (ch == '"' || ch == '\\')
                ch = '_';
        check (plain, true);
    }
    // Special ASCII bytes at every offset up to 48 (crossing multiple 16B/8B lanes).
    const std::vector<unsigned char> specials = {0x00, 0x01, 0x08, 0x09, 0x0a, 0x0c,
                                                 0x0d, 0x1f, '"',  '\\', 0x7f};
    for (const std::size_t len :
         {std::size_t{1}, std::size_t{8}, std::size_t{15}, std::size_t{16}, std::size_t{17},
          std::size_t{31}, std::size_t{32}, std::size_t{33}, std::size_t{48}}) {
        for (const unsigned char sp : specials) {
            for (std::size_t pos = 0; pos < len; ++pos) {
                std::string s (len, 'x');
                s[pos] = static_cast<char> (sp);
                check (s, true);
            }
        }
    }
    // Valid and invalid UTF-8 placed across 16B/8B boundaries.
    const std::vector<std::pair<std::string, bool>> utf8_cases = {
      {"\xc3\xa9", true},          // 2-byte UTF-8
      {"\xed\x95\x9c", true},      // 3-byte UTF-8
      {"\xf0\x9f\x98\x80", true},  // 4-byte UTF-8
      {"\x80", false},             // bare continuation
      {"\xc0\xaf", false},         // overlong 2-byte
      {"\xe0\x80\xaf", false},     // overlong 3-byte
      {"\xed\xa0\x80", false},     // UTF-16 surrogate
      {"\xf4\x90\x80\x80", false}, // above U+10FFFF
      {"\xc3", false},             // truncated 2-byte
      {"\xed\x95", false},         // truncated 3-byte
      {"\xf0\x9f\x98", false},     // truncated 4-byte
    };
    for (const std::size_t prefix :
         {std::size_t{0}, std::size_t{7}, std::size_t{8}, std::size_t{15}, std::size_t{16},
          std::size_t{17}, std::size_t{31}, std::size_t{32}}) {
        for (const auto &[seq, ok] : utf8_cases) {
            check (std::string (prefix, 'A') + seq + "tail_0123456789abcdef", ok);
            if (ok)
                check (std::string (prefix, 'A') + '"' + seq + '\\' + '\n' + "end", true);
        }
    }
}

int main (int, char **)
{
    verify_string_encoding_parity ();
    verify_deep_nesting ();
    verify_parser_boundaries ();
    verify_payload_contract ();
    verify_byte_sequence_wire ();
    verify_base64_padding ();
    verify_field_masks ();
    verify_float_round_trips ();
    verify_goldens ();
    verify_required_presence ();
    verify_boundaries ();
    namespace p = zlink::detail::json_profile;
    dto d{INT64_MIN,    UINT64_MAX,       state::Closed,
          std::nullopt, {std::byte{255}}, {{"n", {1, INT64_MAX}}}};
    auto text = p::try_encode (d);
    assert (text);
    auto wire = nlohmann::json::parse (*text);
    assert (wire["signed64"] == "-9223372036854775808"
            && wire["unsigned64"] == "18446744073709551615" && wire["status"] == "Closed"
            && wire["bytes"] == "/w==");
    auto result = p::try_decode<dto> (text->begin (), text->end ());
    assert (result && result->signed64 == d.signed64 && result->nested == d.nested);

    zlink::framework::serializer_registry_t registry;
    auto serializer = registry.get<dto> ();
    assert (nlohmann::json::parse (serializer.serialize (d).to_string ()) == wire);
    auto message = zlink::framework::codecs::json::make_message (d);
    assert (zlink::framework::codecs::json::parse_message<dto> (message).signed64 == d.signed64);
    auto connector = zlink::stream_connector::detail::to_packet_payload (d, 0);
    assert (connector);
    assert (nlohmann::json::parse (connector.value ()) == wire);
    assert (nlohmann::json::parse (zlink::stream_connector::codecs::codec_traits<dto>::encode (d))
            == wire);
    auto valid = wire;
    for (auto bad :
         {"01", "-0", "+1", "9223372036854775808", "-9223372036854775809", "1e0", " 1", ""}) {
        wire = valid;
        wire["signed64"] = bad;
        dto v{};
        assert (!p::from_value (wire, v));
    }
    for (auto bad : {nlohmann::json (1), nlohmann::json ("1"), nlohmann::json ("Other"),
                     nlohmann::json (nullptr)}) {
        wire = valid;
        wire["status"] = bad;
        dto v{};
        assert (!p::from_value (wire, v));
    }
    wire = valid;
    wire.erase ("nullable");
    dto v{};
    assert (!p::from_value (wire, v));
    wire = valid;
    wire["unknown"] = 1;
    assert (p::from_value (wire, v));
    std::string dup = "{\"x\":1,\"x\":2}";
    assert (!p::try_parse (dup.begin (), dup.end ()));
    d.status = static_cast<state> (9);
    assert (!p::try_encode (d));
    verify_sax_boundaries ();
    verify_float_bytes ();
    return 0;
}
