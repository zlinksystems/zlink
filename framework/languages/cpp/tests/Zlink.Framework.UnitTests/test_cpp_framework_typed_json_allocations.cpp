/* SPDX-License-Identifier: Apache-2.0 */
#include <zlink/json_profile.hpp>
#include "allocation_counter.hpp"
#include <cassert>
#include <iostream>

enum class status_t
{
    ready,
    closed
};
struct allocation_dto_t
{
    std::string name = std::string (64, 'a');
    std::string description = std::string (96, 'b');
    int count = 42;
    short rank = -12;
    unsigned flags = 7;
    std::int64_t id = 9223372036854775807LL;
    status_t status = status_t::closed;
    std::optional<int> optional = 8;
};
template <> struct zlink::json::enum_traits<status_t>
{
    static constexpr auto values = std::array{zlink::json::enum_value (status_t::ready, "Ready"),
                                              zlink::json::enum_value (status_t::closed, "Closed")};
};
template <> struct zlink::json::dto_traits<allocation_dto_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("status", &allocation_dto_t::status),
                 zlink::json::field ("name", &allocation_dto_t::name),
                 zlink::json::field ("description", &allocation_dto_t::description),
                 zlink::json::field ("id", &allocation_dto_t::id),
                 zlink::json::field ("flags", &allocation_dto_t::flags),
                 zlink::json::field ("count", &allocation_dto_t::count),
                 zlink::json::field ("rank", &allocation_dto_t::rank),
                 zlink::json::field ("optional", &allocation_dto_t::optional)};
};
struct nested_allocation_dto_t
{
    std::map<std::string, std::vector<std::optional<int>>> values;
    std::vector<std::byte> bytes;
};
struct bytes_encode_dto_t
{
    std::vector<std::byte> bytes;
};
struct multi_bytes_encode_dto_t
{
    std::vector<std::byte> first;
    std::vector<std::byte> second;
};
struct double_encode_dto_t
{
    double value;
};
struct mixed_item_t
{
    int count;
    std::string id;
    int slot;
};
struct mixed_allocation_dto_t
{
    std::vector<mixed_item_t> items;
    std::string player_id;
    std::string room_id;
    std::string session;
    std::string display_name;
};
template <> struct zlink::json::dto_traits<mixed_item_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("count", &mixed_item_t::count),
                                              zlink::json::field ("id", &mixed_item_t::id),
                                              zlink::json::field ("slot", &mixed_item_t::slot)};
};
template <> struct zlink::json::dto_traits<mixed_allocation_dto_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("items", &mixed_allocation_dto_t::items),
                 zlink::json::field ("player_id", &mixed_allocation_dto_t::player_id),
                 zlink::json::field ("room_id", &mixed_allocation_dto_t::room_id),
                 zlink::json::field ("session", &mixed_allocation_dto_t::session),
                 zlink::json::field ("display_name", &mixed_allocation_dto_t::display_name)};
};
template <> struct zlink::json::dto_traits<nested_allocation_dto_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("values", &nested_allocation_dto_t::values),
                 zlink::json::field ("bytes", &nested_allocation_dto_t::bytes)};
};
template <> struct zlink::json::dto_traits<bytes_encode_dto_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("bytes", &bytes_encode_dto_t::bytes)};
};
template <> struct zlink::json::dto_traits<multi_bytes_encode_dto_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("first", &multi_bytes_encode_dto_t::first),
                 zlink::json::field ("second", &multi_bytes_encode_dto_t::second)};
};
template <> struct zlink::json::dto_traits<double_encode_dto_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &double_encode_dto_t::value)};
};

void verify_byte_sequence_allocations ()
{
    using namespace zlink::detail::json_profile;
    using zlink::framework::tests::count_allocations;
    for (const auto size : {0, 1, 2, 3, 127, 128, 1024, 4096}) {
        const std::vector<std::byte> input (size, std::byte{0xab});
        std::string wire;
        const auto enc = count_allocations ([&] { wire = encode (input); });
        assert (enc <= 1);
        std::vector<std::byte> decoded;
        const auto dec = count_allocations ([&] {
            assert (decode_bytes (std::string_view (wire).substr (1, wire.size () - 2), decoded));
        });
        assert (decoded == input);
        // The decoded size is known before any bytes are written.
        assert (dec == (size == 0 ? 0u : 1u));
        std::cout << "byte_sequence_size=" << size << " encode_new=" << enc
                  << " base64_decode_new=" << dec << '\n';
    }
}

void verify_scalar_encode_allocations ()
{
    using zlink::detail::json_profile::encode;
    using zlink::framework::tests::count_allocations;
    const bytes_encode_dto_t bytes{std::vector<std::byte> (127, std::byte{0xab})};
    const double_encode_dto_t number{3.141592653589793};
    std::string bytes_wire;
    const auto bytes_new = count_allocations ([&] { bytes_wire = encode (bytes); });
    std::string number_wire;
    const auto number_new = count_allocations ([&] { number_wire = encode (number); });
    const multi_bytes_encode_dto_t multi_bytes{bytes.bytes, bytes.bytes};
    std::string multi_bytes_wire;
    const auto multi_bytes_new =
      count_allocations ([&] { multi_bytes_wire = encode (multi_bytes); });
    std::cerr << "bytes127_dto_encode_new=" << bytes_new
              << " multi_bytes127_dto_encode_new=" << multi_bytes_new
              << " double_dto_encode_new=" << number_new << '\n';
    assert (bytes_wire.size () == 184);
    assert (number_wire == "{\"value\":3.141592653589793}");
    assert (multi_bytes_wire.size () == 368);
    assert (bytes_new == 1);
    assert (multi_bytes_new == 1);
    assert (number_new == 1);
}

void verify_mixed_decode_allocations ()
{
    using namespace zlink::detail::json_profile;
    using zlink::framework::tests::count_allocations;
    constexpr int item_count = 1527;
    mixed_allocation_dto_t input{{},
                                 std::string (64, 'p'),
                                 std::string (64, 'r'),
                                 std::string (64, 's'),
                                 std::string (64, 'd')};
    input.items.reserve (item_count);
    for (int i = 0; i < item_count; ++i)
        input.items.push_back ({i % 9 + 1, "item-" + std::to_string (10000000 + i), i % 32});
    const auto wire = encode (input);
    std::optional<mixed_allocation_dto_t> decoded;
    const auto allocations = count_allocations (
      [&] { decoded = try_decode<mixed_allocation_dto_t> (wire.begin (), wire.end ()); });
    // One allocation for the item storage, plus four owned strings. The frame stack is inline.
    constexpr std::size_t expected_allocations = 5;
    std::cout << "mixed_items=" << item_count << " decode_new=" << allocations
              << " expected_new=" << expected_allocations << std::endl;
    assert (decoded && decoded->items.size () == item_count && encode (*decoded) == wire);
    assert (allocations == expected_allocations);
}

int main (int argc, char **argv)
{
    verify_byte_sequence_allocations ();
    verify_scalar_encode_allocations ();
    verify_mixed_decode_allocations ();
    const std::string_view injection = argc > 1 ? argv[1] : "";
    const auto inject = [&] (std::string_view direction) {
        if (injection == direction) {
            auto *memory = ::operator new (1);
            ::operator delete (memory);
        }
    };
    using namespace zlink::detail::json_profile;
    using nlohmann::detail::zlink_dom_constructions;
    allocation_dto_t input;
    auto wire = encode (input);
    const auto expected = std::string ("{\"count\":42,\"description\":\"") + std::string (96, 'b')
                          + "\",\"flags\":7,\"id\":\"9223372036854775807\",\"name\":\""
                          + std::string (64, 'a')
                          + "\",\"optional\":8,\"rank\":-12,\"status\":\"Closed\"}";
    assert (wire == expected);
    const auto before_control = zlink_dom_constructions;
    auto control = zlink::framework::tests::count_allocations ([&] {
        auto dom = try_parse (wire.begin (), wire.end ());
        assert (dom);
    });
    assert (zlink_dom_constructions > before_control);
    std::string encoded;
    auto before = zlink_dom_constructions;
    auto enc = zlink::framework::tests::count_allocations ([&] {
        encoded = encode (input);
        inject ("--inject-encode-allocation");
    });
    auto enc_dom = zlink_dom_constructions - before;
    std::optional<allocation_dto_t> decoded;
    before = zlink_dom_constructions;
    auto dec = zlink::framework::tests::count_allocations ([&] {
        decoded = try_decode<allocation_dto_t> (wire.begin (), wire.end ());
        inject ("--inject-decode-allocation");
    });
    auto dec_dom = zlink_dom_constructions - before;
    assert (decoded && encoded == wire && decoded->name == input.name && decoded->id == input.id);
    std::cout << "encode_new=" << enc << " decode_new=" << dec << " encode_dom=" << enc_dom
              << " decode_dom=" << dec_dom << " positive_control_new=" << control << std::endl;
    // Public helpers must add no allocation or nlohmann DOM to codec primitives.
    std::string reference_encoded;
    const auto reference_enc = zlink::framework::tests::count_allocations ([&] {
        reference_encoded.reserve (initial_output_capacity);
        assert (write_value (input, reference_encoded, nullptr));
    });
    std::optional<allocation_dto_t> reference_decoded;
    const auto parse_reference = [&] () -> std::optional<allocation_dto_t> {
        allocation_dto_t value;
        typed_sax handler (value, nullptr);
        if (!read_document (wire, handler) || !handler.complete ())
            return std::nullopt;
        return value;
    };
    const auto reference_dec =
      zlink::framework::tests::count_allocations ([&] { reference_decoded = parse_reference (); });
    std::cout << "reference_encode_new=" << reference_enc
              << " reference_decode_new=" << reference_dec << std::endl;
    assert (reference_encoded == encoded && reference_decoded);
    assert (enc == 1);
    assert (enc == reference_enc);
    assert (dec == 2);
    assert (dec == reference_dec);
    std::vector<std::uint8_t> payload;
    const auto payload_allocations = zlink::framework::tests::count_allocations ([&] {
        byte_output out (payload);
        out.reserve (initial_output_capacity);
        assert (write_value (input, out, nullptr));
    });
    assert (std::string (payload.begin (), payload.end ()) == wire);
    std::vector<std::uint8_t> reference_payload;
    const auto reference_payload_allocations = zlink::framework::tests::count_allocations ([&] {
        reference_payload.reserve (initial_output_capacity);
        reference_payload.insert (reference_payload.end (), wire.begin (), wire.end ());
    });
    assert (payload_allocations == reference_payload_allocations);
    assert (decoded->description == input.description && decoded->count == input.count
            && decoded->rank == input.rank && decoded->flags == input.flags
            && decoded->status == input.status && decoded->optional == input.optional);
#ifdef ZLINK_JSON_EXPECT_NLOHMANN_FREE
    const nested_allocation_dto_t nested{{{"z", {1, std::nullopt, 2}}, {"a", {3}}},
                                         {std::byte{0}, std::byte{255}}};
    before = zlink_dom_constructions;
    const auto nested_wire = encode (nested);
    assert (nested_wire == "{\"bytes\":\"AP8=\",\"values\":{\"a\":[3],\"z\":[1,null,2]}}");
    const auto nested_back =
      try_decode<nested_allocation_dto_t> (nested_wire.begin (), nested_wire.end ());
    assert (nested_back && nested_back->values == nested.values
            && nested_back->bytes == nested.bytes);
    const std::string invalid = "{\"bytes\":\"AP8=\",\"values\":{},\"unknown\":{\"x\":1,\"x\":2}}";
    assert (!try_decode<nested_allocation_dto_t> (invalid.begin (), invalid.end ()));
    assert (zlink_dom_constructions == before);
#endif
#ifdef ZLINK_JSON_EXPECT_NLOHMANN_FREE
    assert (enc_dom == 0 && dec_dom == 0);
#endif
}
