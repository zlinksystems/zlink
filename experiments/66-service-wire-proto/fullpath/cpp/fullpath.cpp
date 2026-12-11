#include "service_wire_codec_application.hpp"
#include "service_wire_codec_infrastructure.hpp"
#include "service-wire-v1.pb.h"

#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <fstream>
#include <iostream>
#include <memory>
#include <ranges>
#include <set>
#include <sstream>
#include <stdexcept>
#include <thread>

namespace wire = zlink::framework::runtime::protocol::generated::detail;
namespace pb = zlink::framework::service::v1;
using Bytes = std::vector<uint8_t>;
using Frame = std::shared_ptr<const Bytes>;
using Frames = std::vector<Frame>;

void check(bool condition, const char* rule) {
    if (!condition) throw std::runtime_error(rule);
}
bool text(const std::string& value, size_t min, size_t max) {
    return value.size() >= min && value.size() <= max && value.find('\0') == std::string::npos
        && wire::validUtf8(value, true);
}
bool rid(const std::string& value) { return !value.empty() && value.size() <= 255; }
bool nz(uint64_t v) { return v != 0 && v <= INT64_MAX; }
bool small(uint32_t v, uint32_t max) { return v <= max; }
bool nonzeroPair(uint64_t high, uint64_t low) { return high || low; }
bool logicalLength(uint64_t v) { return v <= 274877906944ULL; }
bool applicationVersion(int64_t v) { return v >= 0; }
bool terminalFailure(int terminal, int failure) {
    using zlink::framework::runtime::protocol::framework_error_code;
    return zlink::framework::runtime::protocol::valid_terminal_failure(
        terminal - 1, static_cast<framework_error_code>(failure - 1));
}
void validateMetadata(const pb::MetadataFrame& metadata) {
    check(metadata.ByteSizeLong() <= 1024 && metadata.items_size() <= 255, "metadata-frame");
    std::set<std::string_view> keys;
    for (const auto& item : metadata.items()) {
        check(text(item.key(), 1, 255), "text8");
        check(item.has_value() && text(item.value(), 0, 1024), "metadata-value");
        check(keys.insert(item.key()).second, "metadata-frame");
    }
}

#include "rules.inc"

struct Fence {
    std::string id;
    Bytes node;
    uint64_t generation{}, node_generation{}, authority{}, lease{};
    bool operator==(const Fence&) const = default;
};
struct Projection {
    int command{};
    uint64_t correlation{}, high{}, low{}, attempt{};
    Fence primary, secondary;
    Frame payload;
    unsigned connection{};
    bool operator==(const Projection&) const = default;
};
static_assert(std::is_same_v<decltype(Fence::id), std::string>);
static_assert(std::is_same_v<decltype(Fence::node), Bytes>);
static_assert(std::is_same_v<decltype(Projection::payload), Frame>);

struct Admission {
    Bytes rid;
    uint64_t generation;
    unsigned serial;
};
using Peer = std::shared_ptr<const Admission>;
struct Fixture {
    std::string label;
    Frames today, pass;
    Bytes rid;
    uint64_t generation{};
};

template<class Range>
Bytes bytes(const Range& range) { return {range.begin(), range.end()}; }

template<class Range>
bool matches(const Admission& peer, const Range& node, uint64_t generation) {
    return peer.generation == generation && std::ranges::equal(peer.rid, node,
        {}, {}, [](auto byte) { return static_cast<uint8_t>(byte); });
}
template<>
bool matches(const Admission& peer, const Bytes& node, uint64_t generation) {
    return peer.rid == node && peer.generation == generation;
}

Fence fence(const pb::ActorRouteFence& f) {
    return {f.actor_id(), bytes(f.target_node_rid()), f.actor_object_generation(),
            f.target_node_generation(), f.expected_authority_owner_generation(), f.expected_owner_lease_generation()};
}
Fence fence(const pb::SpotRouteFence& f) {
    return {f.spot_id(), bytes(f.target_node_rid()), f.spot_object_generation(),
            f.target_node_generation(), f.expected_authority_owner_generation(), f.expected_owner_lease_generation()};
}
Fence fence(const wire::actor_route_fence_t& f) {
    return {f.actor.actorId.value, f.targetNodeRid.value, f.actor.objectGeneration.value,
            f.targetNodeGeneration.value, f.expectedAuthorityOwnerGeneration.value, f.expectedOwnerLeaseGeneration.value};
}
Fence fence(const wire::spot_route_fence_t& f) {
    return {f.spot.spotId.value, f.targetNodeRid.value, f.spot.objectGeneration.value,
            f.targetNodeGeneration.value, f.expectedAuthorityOwnerGeneration.value, f.expectedOwnerLeaseGeneration.value};
}

struct Scratch {
    std::weak_ptr<const Admission> owner;
    std::optional<pb::ServiceRecord> message;
    uint64_t lifetime{};
};
thread_local Scratch scratch;

const pb::ServiceRecord& parse(const Bytes& head, const Peer& admitted) {
    if (!scratch.message || scratch.owner.owner_before(admitted) || admitted.owner_before(scratch.owner)) {
        scratch.message.emplace();
        scratch.owner = admitted;
        ++scratch.lifetime;
    }
    check(scratch.message->ParseFromArray(head.data(), static_cast<int>(head.size())), "parse");
    return *scratch.message;
}

Projection project(const pb::ServiceRecord& record, const Frames& frames, const Peer& peer) {
    Projection out;
    out.command = record.command_case();
    out.connection = peer->serial;
    if (frames.size() == 2) out.payload = frames[1];
    switch (record.command_case()) {
        case pb::ServiceRecord::kActorSend: {
            check(frames.size() == 2, "actorSend");
            const auto& v = record.actor_send();
            validateActorSend(v);
            out.primary = fence(v.target_actor());
            out.high = v.operation().high();
            out.low = v.operation().low();
            check(matches(*peer, out.primary.node, out.primary.node_generation), "target-node-fence");
            break;
        }
        case pb::ServiceRecord::kActorRequest: {
            check(frames.size() == 2, "actorRequest");
            const auto& v = record.actor_request();
            validateActorRequest(v);
            out.primary = fence(v.target_actor());
            out.correlation = v.correlation();
            out.high = v.operation().high();
            out.low = v.operation().low();
            check(matches(*peer, out.primary.node, out.primary.node_generation), "target-node-fence");
            break;
        }
        case pb::ServiceRecord::kActorJoin: {
            check(frames.size() <= 2, "actorJoin");
            const auto& v = record.actor_join();
            validateActorJoin(v);
            out.primary = fence(v.actor());
            out.secondary = fence(v.target_spot());
            out.correlation = v.correlation();
            check(matches(*peer, out.primary.node, out.primary.node_generation), "admitted-source-fence");
            break;
        }
        case pb::ServiceRecord::kReply: {
            check(frames.size() <= 2, "reply");
            const auto& v = record.reply();
            validateReply(v);
            out.correlation = v.correlation();
            out.high = v.terminal_result() - 1;
            out.low = v.failure_code() - 1;
            check(out.correlation == 3, "reply-correlation");
            check((out.high == 0) == bool(out.payload), "reply-payload");
            break;
        }
        case pb::ServiceRecord::kRelocationPrepare: {
            check(frames.size() == 1, "relocationPrepare");
            const auto& v = record.relocation_prepare();
            validateRelocationPrepare(v);
            const auto& t = v.target();
            const auto& c = v.coordinator();
            const auto& o = v.object();
            out.primary = {"", bytes(t.target_node_rid()), 0, t.target_node_generation(), 0, t.target_owner_lease_generation()};
            if (o.has_case_1()) {
                out.primary.id = o.case_1().actor_id();
                out.primary.generation = o.case_1().actor_object_generation();
                out.primary.authority = o.case_1().expected_authority_owner_generation();
            } else if (o.has_case_2()) {
                out.primary.id = o.case_2().spot_id();
                out.primary.generation = o.case_2().spot_object_generation();
                out.primary.authority = o.case_2().expected_authority_owner_generation();
            } else {
                out.primary.id = o.case_3().spot_id();
                out.primary.generation = o.case_3().object_generation();
            }
            out.secondary = {c.coordinator_owner_id(), bytes(c.coordinator_node_rid()),
                c.coordinator_lease_generation(), c.coordinator_node_generation(), 0, 0};
            const auto role = v.initiator_role();
            check(role == pb::RELOCATION_ROLE_TARGET ? matches(*peer, t.target_node_rid(), t.target_node_generation())
                : role == pb::RELOCATION_ROLE_COORDINATOR ? matches(*peer, c.coordinator_node_rid(), c.coordinator_node_generation())
                : matches(*peer, v.source_node_rid(), v.source_node_generation()), "admitted-source-fence");
            out.high = v.relocation().high();
            out.low = v.relocation().low();
            out.attempt = v.target_attempt_generation();
            break;
        }
        default:
            check(false, "ServiceRecord");
    }
    return out;
}

constexpr wire::codec_context_t legacy_context{65000, 65536};
constexpr auto reply_kind = wire::mesh_operation_kind_t::actorRequest;
void decoded(wire::error_code error) { check(error == wire::error_code::ok, "today decode"); }
Frame application_frames(const Frames& frames, unsigned flags) {
    const bool metadata = flags & 1;
    check(frames.size() == (metadata ? 3 : 2), "today application frames");
    if (metadata) {
        wire::reader_t reader(*frames[1]);
        wire::metadata_frame_t value;
        decoded(wire::decode_value_metadata_frame(reader, value));
        check(reader.empty(), "today metadata");
    }
    return frames.back();
}

Projection receive_today(const Frames& frames, const Peer& peer) {
    const auto& head = *frames.front();
    check(head.size() >= 5 && head[0] == 90 && head[1] == 77 && head[2] == 1, "header");
    wire::reader_t reader(head);
    Projection out;
    out.command = head[3];
    out.connection = peer->serial;
    switch (out.command) {
        case 24: {
            wire::actorSend_24_t v;
            decoded(wire::decode_head_actorSend_24(reader, v));
            out.payload = application_frames(frames, v.flags);
            out.primary = fence(v.targetActor);
            out.high = v.operation.high.value;
            out.low = v.operation.low.value;
            break;
        }
        case 25: {
            wire::actorRequest_25_t v;
            decoded(wire::decode_head_actorRequest_25(reader, v));
            out.payload = application_frames(frames, v.flags);
            out.primary = fence(v.targetActor);
            out.correlation = v.correlation.value;
            out.high = v.operation.high.value;
            out.low = v.operation.low.value;
            break;
        }
        case 28: {
            std::vector<Bytes> copied;
            for (const auto& frame : frames) copied.push_back(*frame);
            const auto v = wire::decode_actorJoin_28_frames(copied, legacy_context);
            decoded(v.error);
            out.primary = fence(v.value.actor);
            out.secondary = fence(v.value.targetSpot);
            out.correlation = v.value.correlation.value;
            if (frames.size() == 2) out.payload = frames[1];
            check(matches(*peer, out.primary.node, out.primary.node_generation), "admitted-source-fence");
            break;
        }
        case 20: {
            wire::reply_20_t v;
            decoded(wire::decode_head_reply_20(reader, v, reply_kind));
            check(frames.size() <= 2, "reply");
            if (frames.size() == 2) {
                out.payload = frames[1];
                decoded(wire::decode_application_payload_envelope_v1(*out.payload, legacy_context).error);
            }
            out.correlation = v.correlation.value;
            out.high = static_cast<unsigned>(v.terminalResult);
            out.low = static_cast<unsigned>(v.failureCode);
            check(out.correlation == 3, "reply-correlation");
            check((out.high == 0) == bool(out.payload), "reply-payload");
            break;
        }
        case 40: {
            wire::relocationPrepare_40_t v;
            decoded(wire::decode_head_relocationPrepare_40(reader, v));
            check(frames.size() == 1, "relocationPrepare");
            const auto& t = v.target;
            const auto& c = v.coordinator;
            out.primary = {"", t.targetNodeRid.value, 0, t.targetNodeGeneration.value, 0, t.targetOwnerLeaseGeneration.value};
            std::visit([&](const auto& object) {
                if constexpr (requires { object.actor; }) {
                    out.primary.id = object.actor.actorId.value;
                    out.primary.generation = object.actor.objectGeneration.value;
                    out.primary.authority = object.expectedAuthorityOwnerGeneration.value;
                } else if constexpr (requires { object.spot; }) {
                    out.primary.id = object.spot.spotId.value;
                    out.primary.generation = object.spot.objectGeneration.value;
                    out.primary.authority = object.expectedAuthorityOwnerGeneration.value;
                } else {
                    out.primary.id = object.spotId.value;
                    out.primary.generation = object.objectGeneration.value;
                }
            }, v.object.value);
            out.secondary = {c.coordinatorOwnerId.value, c.coordinatorNodeRid.value,
                c.coordinatorLeaseGeneration.value, c.coordinatorNodeGeneration.value, 0, 0};
            check(v.initiatorRole == wire::relocation_role_t::target ? matches(*peer, t.targetNodeRid.value, t.targetNodeGeneration.value)
                : v.initiatorRole == wire::relocation_role_t::coordinator ? matches(*peer, c.coordinatorNodeRid.value, c.coordinatorNodeGeneration.value)
                : matches(*peer, v.sourceNodeRid.value, v.sourceNodeGeneration.value), "admitted-source-fence");
            out.high = v.relocation.high.value;
            out.low = v.relocation.low.value;
            out.attempt = v.targetAttemptGeneration.value;
            break;
        }
        default: check(false, "header");
    }
    if (out.command == 24 || out.command == 25)
        check(matches(*peer, out.primary.node, out.primary.node_generation), "target-node-fence");
    return out;
}

Projection receive_pass(const Frames& frames, const Peer& peer) {
    return project(parse(*frames.front(), peer), frames, peer);
}

uint64_t touch(const Projection& record) {
    auto value = record.command ^ record.correlation ^ record.high ^ record.low ^ record.attempt ^ record.connection;
    for (const auto* f : {&record.primary, &record.secondary})
        if (!f->id.empty())
            value ^= f->id.size() ^ f->id.front() ^ f->node.front() ^ f->generation ^ f->node_generation ^ f->authority ^ f->lease;
    return value ^ (record.payload ? record.payload->size() : 0);
}

uint64_t mailbox(const Fixture& fixture, bool today, unsigned connections, size_t iterations, bool measure) {
    std::vector<Peer> peers;
    for (unsigned i = 0; i < connections; ++i)
        peers.push_back(std::make_shared<Admission>(Admission{fixture.rid, fixture.generation, i}));
    constexpr size_t capacity = 256;
    std::array<Projection, capacity> queue;
    alignas(64) std::atomic<size_t> offered{0};
    alignas(64) std::atomic<size_t> consumed{0};
    std::atomic<bool> cancelled{false};
    uint64_t checksum = 0;
    std::barrier ready(2);
    std::jthread consumer([&] {
        ready.arrive_and_wait();
        for (size_t i = 0; i < iterations; ++i) {
            while (offered.load(std::memory_order_acquire) <= i) {
                if (cancelled.load(std::memory_order_relaxed)) return;
                std::this_thread::yield();
            }
            auto& slot = queue[i % capacity];
            checksum += touch(slot);
            slot = {};
            consumed.store(i + 1, std::memory_order_release);
        }
    });
    ready.arrive_and_wait();
    const auto start = measure ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
    try {
        for (size_t i = 0; i < iterations; ++i) {
            auto record = today ? receive_today(fixture.today, peers[i % connections])
                                : receive_pass(fixture.pass, peers[i % connections]);
            while (i - consumed.load(std::memory_order_acquire) >= capacity)
                std::this_thread::yield();
            queue[i % capacity] = std::move(record);
            offered.store(i + 1, std::memory_order_release);
        }
    } catch (...) {
        cancelled.store(true, std::memory_order_relaxed);
        throw;
    }
    consumer.join();
    if (measure) {
        const auto secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
        std::cout << fixture.label << ' ' << (today ? "today" : "pass4") << ' ' << connections
                  << ' ' << iterations / secs << ' ' << secs * 1e6 / iterations << ' ' << checksum << '\n';
    }
    return checksum;
}

Bytes unhex(const std::string& hex) {
    Bytes out;
    for (size_t i = 0; i < hex.size(); i += 2)
        out.push_back(static_cast<uint8_t>(std::stoul(hex.substr(i, 2), nullptr, 16)));
    return out;
}
std::vector<std::string> split(const std::string& input, char delim) {
    std::istringstream stream(input);
    std::vector<std::string> out;
    for (std::string field; std::getline(stream, field, delim);) out.push_back(field);
    return out;
}

void scratch_tests(const Fixture& fixture) {
    auto peer = std::make_shared<Admission>(Admission{fixture.rid, fixture.generation, 0});
    auto replacement = std::make_shared<Admission>(*peer);
    auto first = receive_pass(fixture.pass, peer);
    const auto initial = scratch.lifetime;
    auto different = parse(*fixture.pass[0], peer);
    auto* join = different.mutable_actor_join();
    join->set_correlation(join->correlation() - 1);
    join->mutable_actor()->set_actor_id("other");
    join->mutable_actor()->set_actor_object_generation(8);
    auto encoded = different.SerializeAsString();
    Frames next{std::make_shared<const Bytes>(bytes(encoded))};
    const auto second = receive_pass(next, peer);
    check(scratch.lifetime == initial && second.correlation + 1 == first.correlation
        && second.primary.generation == 8 && !second.payload
        && first.primary.id == "actor" && first.primary.generation == fixture.generation - 1
        && first.payload == fixture.pass[1], "scratch owning projection");
    bool malformed = false;
    try { parse(Bytes{0xff}, peer); } catch (const std::runtime_error&) { malformed = true; }
    check(malformed && receive_pass(fixture.pass, peer) == first, "scratch reset after failure");
    receive_pass(fixture.pass, replacement);
    check(scratch.lifetime == initial + 1, "scratch replacement");
    receive_pass(fixture.pass, peer);
    check(scratch.lifetime == initial + 2, "scratch A/B/A");

    for (const auto& other : {peer, replacement}) {
        std::barrier parsed(2);
        std::array<const pb::ServiceRecord*, 2> addresses{};
        std::array<Projection, 2> results;
        std::jthread a([&] {
            const auto& message = parse(*fixture.pass[0], peer);
            addresses[0] = &message;
            parsed.arrive_and_wait();
            results[0] = project(message, fixture.pass, peer);
            parsed.arrive_and_wait();
        });
        std::jthread b([&] {
            const auto& message = parse(*next[0], other);
            addresses[1] = &message;
            parsed.arrive_and_wait();
            results[1] = project(message, next, other);
            parsed.arrive_and_wait();
        });
        a.join();
        b.join();
        check(addresses[0] != addresses[1] && results[0] == first && results[1] == second, "scratch thread isolation");
    }
    std::cout << "scratch lifetime, ownership and thread isolation\n";
}

int main(int argc, char** argv) {
    try {
        std::vector<Fixture> fixtures;
        std::ifstream input("fixtures.tsv");
        for (std::string line; std::getline(input, line);) {
            const auto f = split(line, '\t');
            Fixture row{f[0] + " " + f[1], {}, {}, unhex(f[4]), std::stoull(f[5])};
            for (const auto& part : split(f[2], ',')) row.today.push_back(std::make_shared<const Bytes>(unhex(part)));
            row.pass.push_back(std::make_shared<const Bytes>(unhex(f[3])));
            if (row.today.size() > 1) row.pass.push_back(row.today.back());
            fixtures.push_back(std::move(row));
        }
        check(fixtures.size() == 9, "fixtures");
        if (argc == 5 && std::string_view(argv[1]) == "--measure") {
            const auto connections = std::stoul(argv[2]);
            const auto iterations = std::stoull(argv[3]);
            const bool today_first = std::string_view(argv[4]) == "today-first";
            for (const auto& row : fixtures)
                for (bool today : {today_first, !today_first}) {
                    mailbox(row, today, connections, std::min<size_t>(10000, iterations), false);
                    mailbox(row, today, connections, iterations, true);
                }
            return 0;
        }
        check(argc == 1, "arguments");
        for (const auto& row : fixtures) {
            auto peer = std::make_shared<Admission>(Admission{row.rid, row.generation, 0});
            const auto today = receive_today(row.today, peer);
            const auto pass = receive_pass(row.pass, peer);
            check(today == pass && (row.pass.size() == 1 || pass.payload == row.pass[1]), "projection");
            check(bytes(scratch.message->SerializeAsString()) == *row.pass[0], "protobuf round-trip");
            for (unsigned connections : {1, 4})
                check(mailbox(row, true, connections, 513, false) ==
                      mailbox(row, false, connections, 513, false), "mailbox");
            std::cout << "round-trip " << row.label << '\n';
        }
        scratch_tests(fixtures[6]);
        std::ifstream negatives("invalid.tsv");
        size_t count = 0;
        for (std::string line; std::getline(negatives, line); ++count) {
            const auto f = split(line, '\t');
            const auto& row = fixtures.at(std::stoul(f[0]));
            const auto peer = std::make_shared<Admission>(Admission{row.rid, row.generation, 0});
            Frames frames{std::make_shared<const Bytes>(unhex(f[1]))};
            if (f[3] == "1") frames.push_back(row.pass[1]);
            bool rejected = false;
            try { receive_pass(frames, peer); }
            catch (const std::runtime_error& error) { rejected = error.what() == f[2]; }
            check(rejected, f[2].c_str());
            std::cout << "reject " << f[2] << '\n';
        }
        check(count > 0, "negative fixtures");
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
