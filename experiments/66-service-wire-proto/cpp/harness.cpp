#include "service_wire_codec_infrastructure.hpp"
#include "service_commands.pb.h"

#include <google/protobuf/util/message_differencer.h>
#include <google/protobuf/arena.h>

#include <array>
#include <charconv>
#include <chrono>
#include <fstream>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <sstream>
#include <string_view>

namespace wire = zlink::framework::runtime::protocol::generated::detail;
namespace service_pb = ::zlink::experiment::service::v1;
using Bytes = std::vector<std::uint8_t>;
using Frames = std::vector<Bytes>;

namespace {
bool env_switch(const char* name)
{
    const char* value = std::getenv(name);
    if (!value || std::string_view(value) == "0") return false;
    if (std::string_view(value) == "1") return true;
    throw std::invalid_argument(std::string(name) + " must be 0 or 1");
}

bool parse_only()
{
    const char* value = std::getenv("WIRE_DECODE_MODE");
    if (!value || std::string_view(value) == "parse_validate") return false;
    if (std::string_view(value) == "parse") return true;
    throw std::invalid_argument("WIRE_DECODE_MODE must be parse or parse_validate");
}

Bytes from_hex(std::string_view hex)
{
    if (hex.size() % 2)
        throw std::runtime_error("Odd hex length");
    Bytes bytes;
    bytes.reserve(hex.size() / 2);
    for (std::size_t pos = 0; pos < hex.size(); pos += 2) {
        unsigned value{};
        const char *begin = hex.data() + pos;
        const auto [end, error] = std::from_chars(begin, begin + 2, value, 16);
        if (error != std::errc{} || end != begin + 2)
            throw std::runtime_error("Invalid hex");
        bytes.push_back(static_cast<std::uint8_t>(value));
    }
    return bytes;
}

template<class T>
T checked(wire::result_t<T> result, std::string_view label)
{
    if (!result)
        throw std::runtime_error(std::string(label) + " legacy codec error " +
                                 std::to_string(static_cast<int>(result.error)));
    return std::move(result.value);
}

template<class Operation>
void loop(std::string_view label, bool measure, int iterations, Operation operation)
{
    const auto run = [&] {
        const auto result = operation();
        // Keep encode/decode results observable in the optimized Linux benchmark.
        asm volatile("" : : "g"(&result) : "memory");
    };
    if (measure)
        for (int iteration = 0; iteration < 100; ++iteration)
            run();
    const auto start = std::chrono::steady_clock::now();
    for (int iteration = 0; iteration < iterations; ++iteration)
        run();
    const auto elapsed = std::chrono::duration<double, std::micro>(
        std::chrono::steady_clock::now() - start);
    if (measure)
        std::cout << label << ' ' << std::fixed << std::setprecision(3)
                  << elapsed.count() / iterations << '\n';
}

template<class Proto, class Encode, class Decode>
void check(const std::string& label, std::uint8_t id, const Frames& legacy,
           const Frames& protobuf_frames, bool measure, int iterations, Encode encode, Decode decode)
{
    const std::array<std::uint8_t, 5> header{0x5a, 0x4d, 1, id, 0};
    if (protobuf_frames.empty())
        throw std::runtime_error(label + " missing protobuf command frame");
    if (protobuf_frames.size() != legacy.size() ||
        !std::equal(protobuf_frames.begin() + 1, protobuf_frames.end(), legacy.begin() + 1))
        throw std::runtime_error(label + " opaque payload frames");
    const auto encode_proto = [&](const Proto& value) {
        const auto size = value.ByteSizeLong();
        Bytes frame(header.size() + size);
        std::copy(header.begin(), header.end(), frame.begin());
        if (!value.SerializeToArray(frame.data() + header.size(), static_cast<int>(size)))
            throw std::runtime_error(label + " protobuf encode");
        return frame;
    };
    const auto decode_proto = [&](const Bytes& frame) {
        Proto value;
        if (frame.size() < header.size() || !std::equal(header.begin(), header.end(), frame.begin()) ||
            !value.ParseFromArray(frame.data() + header.size(), static_cast<int>(frame.size() - header.size())))
            throw std::runtime_error(label + " protobuf decode");
        return value;
    };

    const auto legacy_value = checked(decode(legacy), label);
    const auto legacy_encoded = checked(encode(legacy_value), label);
    if (legacy_encoded != legacy)
        throw std::runtime_error(label + " legacy round trip");
    const auto protobuf_value = decode_proto(protobuf_frames.front());
    const auto protobuf_encoded = encode_proto(protobuf_value);
    if (protobuf_encoded != protobuf_frames.front() ||
        !google::protobuf::util::MessageDifferencer::Equals(protobuf_value, decode_proto(protobuf_encoded)))
        throw std::runtime_error(label + " protobuf round trip");

    const char* order = std::getenv("WIRE_COMPARE_ORDER");
    const bool protobuf_first = order && std::string_view(order) == "protobuf-first";
    if (order && std::string_view(order) != "legacy-first" && !protobuf_first)
        throw std::invalid_argument("WIRE_COMPARE_ORDER must be legacy-first or protobuf-first");
    const auto legacy_operations = [&] {
        loop(label + " legacy encode", measure, iterations, [&] { return encode(legacy_value); });
        loop(label + " legacy decode", measure, iterations, [&] { return decode(legacy_encoded); });
    };
    const auto protobuf_operations = [&] {
        loop(label + " protobuf encode", measure, iterations, [&] { return encode_proto(protobuf_value); });
        const char* input = label.starts_with("relocationPrepare ")
            ? std::getenv("WIRE_RELOCATION_DECODE") : nullptr;
        Bytes alternate;
        if (input) {
            const std::string_view replacement(input);
            const std::string prefix = label.substr(std::string_view("relocationPrepare ").size()) + ":";
            if (replacement.starts_with(prefix)) {
                alternate = from_hex(replacement.substr(prefix.size()));
                decode_proto(alternate);
            }
        }
        const auto& frame = alternate.empty() ? protobuf_frames.front() : alternate;
        const bool raw = parse_only();
        const bool reuse = env_switch("WIRE_REUSE");
        const bool use_arena = env_switch("WIRE_ARENA");
        if (!raw && !reuse && !use_arena) {
            loop(label + " protobuf decode", measure, iterations, [&] { return decode_proto(frame); });
        } else if (use_arena) {
            google::protobuf::Arena arena;
            Proto* value = google::protobuf::Arena::Create<Proto>(&arena);
            loop(label + " protobuf decode", measure, iterations, [&] {
                if (!reuse) { arena.Reset(); value = google::protobuf::Arena::Create<Proto>(&arena); }
                if (!raw && (frame.size() < header.size() ||
                    !std::equal(header.begin(), header.end(), frame.begin())))
                    throw std::runtime_error(label + " protobuf header");
                if (!value->ParseFromArray(frame.data() + header.size(), static_cast<int>(frame.size() - header.size())))
                    throw std::runtime_error(label + " protobuf parse");
                return value;
            });
        } else if (reuse) {
            Proto value;
            loop(label + " protobuf decode", measure, iterations, [&] {
                if (!raw && (frame.size() < header.size() ||
                    !std::equal(header.begin(), header.end(), frame.begin())))
                    throw std::runtime_error(label + " protobuf header");
                if (!value.ParseFromArray(frame.data() + header.size(), static_cast<int>(frame.size() - header.size())))
                    throw std::runtime_error(label + " protobuf parse");
                return &value;
            });
        } else {
            loop(label + " protobuf decode", measure, iterations, [&] {
                Proto value;
                if (!value.ParseFromArray(frame.data() + header.size(), static_cast<int>(frame.size() - header.size())))
                    throw std::runtime_error(label + " protobuf parse");
                return value;
            });
        }
    };
    if (protobuf_first) { protobuf_operations(); legacy_operations(); }
    else { legacy_operations(); protobuf_operations(); }
}
}

int main(int argc, char** argv)
{
    try {
        if (argc != 2 && (argc != 4 || std::string_view(argv[2]) != "--measure"))
            throw std::invalid_argument("usage: wire-compare fixtures.tsv [--measure iterations]");
        const bool measure = argc == 4;
        const int iterations = measure ? std::stoi(argv[3]) : 100;
        if (iterations < 100)
            throw std::invalid_argument("at least 100 iterations required");
        std::ifstream fixtures(argv[1]);
        if (!fixtures)
            throw std::runtime_error("Cannot open fixtures");

        int count = 0;
        for (std::string row; std::getline(fixtures, row); ++count) {
            std::istringstream fields(row);
            std::string command, set, legacy_hex, protobuf_hex, overhead;
            if (!std::getline(fields, command, '\t') || !std::getline(fields, set, '\t') ||
                !std::getline(fields, legacy_hex, '\t') || !std::getline(fields, protobuf_hex, '\t') ||
                !std::getline(fields, overhead, '\t'))
                throw std::runtime_error("Malformed fixture row");
            Frames legacy;
            std::istringstream legacy_frames(legacy_hex);
            for (std::string frame; std::getline(legacy_frames, frame, ',');)
                legacy.push_back(from_hex(frame));
            Frames protobuf;
            std::istringstream protobuf_frames(protobuf_hex);
            for (std::string frame; std::getline(protobuf_frames, frame, ',');)
                protobuf.push_back(from_hex(frame));
            const auto label = command + " " + set;

            if (command == "hello") {
                check<service_pb::Hello>(label, 1, legacy, protobuf, measure, iterations,
                                 wire::encode_hello_1_frames, wire::decode_hello_1_frames);
            } else if (command == "actorJoin") {
                const wire::codec_context_t context{65536 - std::stoll(overhead), 65536};
                check<service_pb::ActorJoin>(label, 28, legacy, protobuf, measure, iterations,
                    [&](const auto& value) { return wire::encode_actorJoin_28_frames(value, context); },
                    [&](const auto& frames) { return wire::decode_actorJoin_28_frames(frames, context); });
            } else if (command == "relocationPrepare") {
                check<service_pb::RelocationPrepare>(label, 40, legacy, protobuf, measure, iterations,
                                             wire::encode_relocationPrepare_40_frames,
                                             wire::decode_relocationPrepare_40_frames);
            } else {
                throw std::runtime_error("Unknown command " + command);
            }
            const auto size = std::accumulate(legacy.begin(), legacy.end(), std::size_t{},
                [](std::size_t sum, const Bytes& frame) { return sum + frame.size(); });
            const auto protobuf_size = std::accumulate(protobuf.begin(), protobuf.end(), std::size_t{},
                [](std::size_t sum, const Bytes& frame) { return sum + frame.size(); });
            std::cout << label << ' ' << size << ' ' << protobuf_size << '\n';
        }
        if (count != 9)
            throw std::runtime_error("Expected 9 fixtures");
        std::cout << "C++ OK (" << count << " cases, " << iterations << " iterations per operation)\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
