/* SPDX-License-Identifier: Elastic-2.0 */
#include "../common/game_message.hpp"
#include <zlink/framework.hpp>

#include <fstream>
#include <iostream>
#include <stdexcept>

namespace fw = zlink::framework;

void require (bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error (message);
}

int main ()
{
    std::ifstream input (BENCH_GAME_JSON_FIXTURE);
    require (static_cast<bool> (input), "cannot open shared game JSON fixture");
    const auto fixture = nlohmann::json::parse (input);
    const fw::serializer_registry_t registry;
    const auto serializer = registry.get<zlink_cpp_bench::game_message_t> ();
    using namespace zlink_cpp_bench;
    constexpr uint64_t monotonic_ns = 700'000'000'000'000'000;

    for (const auto payload_size : {1024U, 4096U, 65536U}) {
        const auto &golden = fixture.at ("golden").at (std::to_string (payload_size));
        const auto expected = golden.at ("json").get<std::string> ();
        require (expected.size () == golden.at ("byteLength").get<size_t> (),
                 "fixture golden JSON byte length mismatch");
        const auto value = zlink_cpp_bench::make_game_message (
          payload_size, 123, zlink_cpp_bench::phase_active, 456, monotonic_ns);
        require (value.items.size () == golden.at ("itemCount").get<size_t> (),
                 "fixture item count differs from the selected payload size");
        const auto raw_encoded = zlink_cpp_bench::encode_game_json (value);
        require (raw_encoded == expected, "binding game JSON differs from golden bytes");
        const auto framework_encoded = serializer.serialize (value).to_string ();
        require (framework_encoded == expected, "framework typed JSON differs from golden bytes");

        for (const auto edge : {0U, 1U}) {
            const uint64_t run = edge == 0 ? 0 : game_run_limit - 1;
            const uint64_t stream = edge == 0 ? 0 : game_stream_limit - 1;
            const uint64_t ordinal = edge == 0 ? 0 : game_stream_stride - 1;
            const auto phase = edge == 0 ? phase_warmup : phase_active;
            const auto runtime = make_game_message (payload_size, run, phase, ordinal, now_ns (), stream);
            const auto bytes = serializer.serialize (runtime).to_string ();
            require (bytes.size () == expected.size (), "runtime mixed JSON length differs from golden");
            const auto decoded = decode_game_json (bytes.data (), bytes.size ());
            require (game_stamp_matches (decoded, run, phase, ordinal, payload_size, stream),
                     "runtime mixed JSON lost the stamp fields");
        }

        const auto raw_decoded =
          zlink_cpp_bench::decode_game_json (expected.data (), expected.size ());
        require (zlink_cpp_bench::game_stamp_matches (
                   raw_decoded, 123, zlink_cpp_bench::phase_active, 456, payload_size),
                 "raw JSON decoder lost the stamp fields");
        const auto framework_decoded =
          serializer.deserialize (fw::detail::encoded_payload_from_raw (std::span<const std::byte> (
            reinterpret_cast<const std::byte *> (expected.data ()), expected.size ())));
        require (zlink_cpp_bench::game_stamp_matches (
                   framework_decoded, 123, zlink_cpp_bench::phase_active, 456, payload_size),
                 "framework typed JSON decoder lost the stamp fields");
        require (zlink_cpp_bench::encode_game_json (raw_decoded) == expected,
                 "binding JSON decoder changed body fields");
        require (serializer.serialize (framework_decoded).to_string () == expected,
                 "framework JSON decoder changed body fields");
    }
    for (const auto payload_size : {1024U, 4096U}) {
        const auto valid = nlohmann::json::parse (
          fixture.at ("golden").at (std::to_string (payload_size)).at ("json").get<std::string> ());
        std::vector<nlohmann::json> invalid;
        for (const auto &[name, ignored] : valid.items ()) {
            auto missing = valid;
            missing.erase (name);
            invalid.push_back (missing);
            auto null_field = valid;
            null_field[name] = nullptr;
            invalid.push_back (null_field);
        }
        for (const auto &[name, ignored] : valid.at ("items").at (0).items ()) {
            auto missing = valid;
            missing["items"][0].erase (name);
            invalid.push_back (missing);
            auto null_field = valid;
            null_field["items"][0][name] = nullptr;
            invalid.push_back (null_field);
        }
        for (const auto &bad_gold : {nlohmann::json ("01"), nlohmann::json (1)}) {
            auto bad = valid;
            bad["gold"] = bad_gold;
            invalid.push_back (bad);
        }
        auto bad_heading = valid;
        bad_heading["heading"] = "1";
        invalid.push_back (bad_heading);
        for (const auto &bad : invalid) {
            const auto text = bad.dump ();
            bool raw_rejected = false;
            bool framework_rejected = false;
            std::string raw_error;
            std::string framework_error;
            try {
                (void) zlink_cpp_bench::decode_game_json (text.data (), text.size ());
            }
            catch (const std::invalid_argument &error) {
                raw_error = error.what ();
                raw_rejected = true;
            }
            try {
                (void) serializer.deserialize (
                  fw::detail::encoded_payload_from_raw (std::span<const std::byte> (
                    reinterpret_cast<const std::byte *> (text.data ()), text.size ())));
            }
            catch (const fw::framework_exception_t &error) {
                require (error.kind () == fw::framework_error_kind_t::protocol_error,
                         "framework must classify payload decode failure as protocol_error");
                try {
                    std::rethrow_if_nested (error);
                }
                catch (const std::invalid_argument &cause) {
                    framework_error = cause.what ();
                    framework_rejected = true;
                }
            }
            require (raw_rejected && framework_rejected && raw_error == framework_error,
                     "both JSON codecs must reject with the same invalid_argument cause");
        }
    }
    const auto &small_golden = fixture.at ("golden").at ("64");
    require (small_golden.at ("shape").get<std::string> () == "small"
               && small_golden.at ("itemCount").get<size_t> () == 0,
             "fixture 64-byte JSON must use the no-item small shape");
    const auto small_expected = small_golden.at ("json").get<std::string> ();
    require (small_expected.size () == small_golden.at ("byteLength").get<size_t> (),
             "fixture small JSON byte length mismatch");
    const auto small = make_small_message (123, phase_active, 456, 0);
    const auto small_raw = zlink::detail::json_profile::encode (small);
    const fw::serializer_registry_t small_registry;
    const auto small_serializer = small_registry.get<zlink_cpp_bench::small_message_t> ();
    const auto small_framework = small_serializer.serialize (small).to_string ();
    require (small_raw == small_expected, "binding small JSON differs from golden bytes");
    require (small_framework == small_expected, "framework small JSON differs from golden bytes");
    for (const auto edge : {0U, 1U}) {
        const uint64_t run = edge == 0 ? 0 : game_run_limit - 1;
        const uint64_t stream = edge == 0 ? 0 : game_stream_limit - 1;
        const uint64_t ordinal = edge == 0 ? 0 : game_stream_stride - 1;
        const auto phase = edge == 0 ? phase_warmup : phase_active;
        const auto runtime = make_small_message (run, phase, ordinal, now_ns (), stream);
        const auto bytes = small_serializer.serialize (runtime).to_string ();
        require (bytes.size () == small_expected.size (), "runtime small JSON length differs from golden");
    }
    for (const auto &[run, stream, ordinal] :
         {std::tuple{game_run_limit, uint64_t{0}, uint64_t{0}},
          std::tuple{uint64_t{0}, game_stream_limit, uint64_t{0}},
          std::tuple{uint64_t{0}, uint64_t{0}, game_stream_stride}}) {
        bool rejected = false;
        try {
            (void) make_small_message (run, phase_active, ordinal, now_ns (), stream);
        }
        catch (const std::out_of_range &) {
            rejected = true;
        }
        require (rejected, "out-of-range JSON stamp was accepted");
    }
    std::cout << "cpp game JSON fixture 64/1024/4096/65536 encode and decode PASS\n";
}
