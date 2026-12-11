#include "service_wire_codec_application.hpp"
#include "service_wire_codec_infrastructure.hpp"
#include "service_wire_pilot_codec.hpp"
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
namespace spb = zlink::framework::service::v1;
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
void validateMetadata(const spb::MetadataFrame& metadata) {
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
// Packet name / content type as the consumer sees them (size and first byte; the scratch message is reused, so no
// string copy). Set where today's receive result carries them: join (pilot decode envelope) and reply (payload scan).
struct Descriptor {
    uint32_t packet_size{}, content_size{};
    uint8_t packet_first{}, content_first{};
    bool operator==(const Descriptor&) const = default;
};
Descriptor describe(std::string_view packet, std::string_view content) {
    return {static_cast<uint32_t>(packet.size()), static_cast<uint32_t>(content.size()),
            packet.empty() ? uint8_t{} : static_cast<uint8_t>(packet.front()),
            content.empty() ? uint8_t{} : static_cast<uint8_t>(content.front())};
}
struct Projection {
    int command{};
    uint64_t correlation{}, high{}, low{}, attempt{};
    Fence primary, secondary;
    Descriptor descriptor;
    Frame payload;  // the original owned frame: today = application payload envelope, pass 5 = raw payload bytes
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
    bool reply{};  // reply callbacks never use the receive scratch (owner rule, reuse-design.md:13-14)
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

Fence fence(const spb::ActorRouteFence& f) {
    return {f.actor_id(), bytes(f.target_node_rid()), f.actor_object_generation(),
            f.target_node_generation(), f.expected_authority_owner_generation(), f.expected_owner_lease_generation()};
}
Fence fence(const spb::SpotRouteFence& f) {
    return {f.spot_id(), bytes(f.target_node_rid()), f.spot_object_generation(),
            f.target_node_generation(), f.expected_authority_owner_generation(), f.expected_owner_lease_generation()};
}
// The today-side decode results are locals that die right after the projection, and the runtime keeps no second record
// of them at receive, so these overloads move the strings/bytes out instead of copying (pass 5 must copy from its scratch).
Fence fence(wire::actor_route_fence_t& f) {
    return {std::move(f.actor.actorId.value), std::move(f.targetNodeRid.value), f.actor.objectGeneration.value,
            f.targetNodeGeneration.value, f.expectedAuthorityOwnerGeneration.value, f.expectedOwnerLeaseGeneration.value};
}
Fence fence(wire::spot_route_fence_t& f) {
    return {std::move(f.spot.spotId.value), std::move(f.targetNodeRid.value), f.spot.objectGeneration.value,
            f.targetNodeGeneration.value, f.expectedAuthorityOwnerGeneration.value, f.expectedOwnerLeaseGeneration.value};
}

Fence fence(zlink::framework::runtime::protocol::service_wire_pilot_fence& f) {
    return {std::move(f.id), std::move(f.target_node_rid), f.generation, f.target_node_generation,
            f.expected_authority_owner_generation, f.expected_owner_lease_generation};
}

constexpr wire::codec_context_t legacy_context{65000, 65536};
void decoded(wire::error_code error) { check(error == wire::error_code::ok, "today decode"); }

// Port of the runtime's header-level application payload scan, no copy
// (service_wire_codec.cpp:3541-3597 application_payload_hwm_bytes; helpers :161-171 read_u32, :198-216 read_text8_view).
// Used by BOTH sides for the reply payload frame, because the runtime reply completion runs it on the payload frame
// whatever the head encoding is (raw_mesh_node_owner.cpp:901).
uint32_t read_u32(std::span<const uint8_t> bytes, size_t& offset) {
    check(bytes.size() - offset >= 4, "truncated u32 field");
    uint32_t value = 0;
    for (size_t i = 0; i < 4; ++i) value = (value << 8u) | bytes[offset++];
    return value;
}
std::string_view read_text8_view(std::span<const uint8_t> bytes, size_t& offset) {
    check(offset < bytes.size(), "truncated text8");
    const auto length = bytes[offset++];
    check(length != 0 && bytes.size() - offset >= length, "invalid text8");
    const std::string_view value(reinterpret_cast<const char*>(bytes.data() + offset), length);
    check(wire::validUtf8(value, true), "invalid UTF-8");
    offset += length;
    return value;
}
// Pass 5 has no envelope: packet name and content type come from the head's payload_descriptor and the frame is the
// application payload itself. This is the tail of application_payload_hwm_bytes below (multipart part-table walk or the
// payload length), so both paths end in the same scan.
size_t application_bytes_of(std::string_view packet_name, std::string_view content_type, std::span<const uint8_t> application) {
    if (packet_name != "ZLinkFrameworkMultipart" || content_type != "application/x-zlink-multipart")
        return application.size();
    size_t multipart_offset = 0;
    const auto count = read_u32(application, multipart_offset);
    check(count != 0 && count <= (application.size() - multipart_offset) / 4, "framework multipart part count is invalid");
    size_t application_bytes = 0;
    for (uint32_t index = 0; index != count; ++index) {
        const auto part_bytes = read_u32(application, multipart_offset);
        check(part_bytes <= application.size() - multipart_offset, "framework multipart part is truncated");
        if (index + 1 == count) application_bytes = part_bytes;
        multipart_offset += part_bytes;
    }
    check(multipart_offset == application.size(), "framework multipart payload has trailing bytes");
    return application_bytes;
}
size_t application_payload_hwm_bytes(std::span<const uint8_t> bytes, Descriptor* descriptor = nullptr) {
    check(bytes.size() >= 5 && (bytes[0] == 1 || bytes[0] == 2), "invalid application payload version");
    const bool has_flow = bytes[0] == 2;
    size_t offset = 1;
    const auto body_length = read_u32(bytes, offset);
    check(body_length == bytes.size() - offset, "application payload body length does not match frame");
    const auto body = bytes.subspan(offset, body_length);
    size_t body_offset = 0;
    const auto packet_name = read_text8_view(body, body_offset);
    const auto content_type = read_text8_view(body, body_offset);
    const auto payload_length = read_u32(body, body_offset);
    check(payload_length <= body.size() - body_offset, "application payload length does not match frame");
    const auto application = body.subspan(body_offset, payload_length);
    body_offset += payload_length;
    if (has_flow) {
        check(body_offset < body.size(), "truncated flow id");
        const size_t flow_length = body[body_offset++];
        check(flow_length != 0 && body.size() - body_offset >= flow_length + 1, "invalid flow id");
        body_offset += flow_length + 1;
    }
    check(body_offset == body.size(), "application payload has trailing fields");
    if (descriptor) *descriptor = describe(packet_name, content_type);
    return application_bytes_of(packet_name, content_type, application);
}

struct Scratch {
    std::weak_ptr<const Admission> owner;
    std::optional<spb::ServiceRecord> message;
    uint64_t lifetime{};
};
thread_local Scratch scratch;

const spb::ServiceRecord& parse(const Bytes& head, const Peer& admitted) {
    if (!scratch.message || scratch.owner.owner_before(admitted) || admitted.owner_before(scratch.owner)) {
        scratch.message.emplace();
        scratch.owner = admitted;
        ++scratch.lifetime;
    }
    check(scratch.message->ParseFromArray(head.data(), static_cast<int>(head.size())), "parse");
    return *scratch.message;
}

// Reply completion is not receive_next: only receive_next owns the thread-local scratch, reply callbacks stay fresh
// (reuse-design.md:13-14). One message is constructed and parsed per reply record.
spb::ServiceRecord parse_fresh(const Bytes& head) {
    spb::ServiceRecord message;
    check(message.ParseFromArray(head.data(), static_cast<int>(head.size())), "parse");
    return message;
}

Projection project(const spb::ServiceRecord& record, const Frames& frames, const Peer& peer) {
    Projection out;
    out.command = record.command_case();
    out.connection = peer->serial;
    if (frames.size() == 2) out.payload = frames[1];
    switch (record.command_case()) {
        case spb::ServiceRecord::kActorSend: {
            check(frames.size() == 2, "actorSend");
            const auto& v = record.actor_send();
            validateActorSend(v, frames.size() == 2);
            out.primary = fence(v.target_actor());
            out.high = v.operation().high();
            out.low = v.operation().low();
            check(matches(*peer, out.primary.node, out.primary.node_generation), "target-node-fence");
            break;
        }
        case spb::ServiceRecord::kActorRequest: {
            check(frames.size() == 2, "actorRequest");
            const auto& v = record.actor_request();
            validateActorRequest(v, frames.size() == 2);
            out.primary = fence(v.target_actor());
            out.correlation = v.correlation();
            out.high = v.operation().high();
            out.low = v.operation().low();
            check(matches(*peer, out.primary.node, out.primary.node_generation), "target-node-fence");
            break;
        }
        case spb::ServiceRecord::kActorJoin: {
            check(frames.size() <= 2, "actorJoin");
            const auto& v = record.actor_join();
            validateActorJoin(v, frames.size() == 2);
            // Pass 5 (O-17): no envelope on the wire, so nothing to decode here; the payload frame stays the original owned
            // bytes and the descriptor is read from the head (the consumer touches it like today's decoded envelope fields).
            if (v.has_payload_descriptor())
                out.descriptor = describe(v.payload_descriptor().packet_name(), v.payload_descriptor().content_type());
            out.primary = fence(v.actor());
            out.secondary = fence(v.target_spot());
            out.correlation = v.correlation();
            check(matches(*peer, out.primary.node, out.primary.node_generation), "admitted-source-fence");
            break;
        }
        case spb::ServiceRecord::kReply: {
            check(frames.size() <= 2, "reply");
            const auto& v = record.reply();
            validateReply(v, frames.size() == 2);
            out.correlation = v.correlation();
            out.high = v.terminal_result() - 1;
            out.low = v.failure_code() - 1;
            check(out.correlation == 3, "reply-correlation");
            check((out.high == 0) == bool(out.payload), "reply-payload");
            if (out.payload) {  // same scan as the runtime reply completion (raw_mesh_node_owner.cpp:901), descriptor from the head
                const auto& d = v.payload_descriptor();
                application_bytes_of(d.packet_name(), d.content_type(), *out.payload);
                out.descriptor = describe(d.packet_name(), d.content_type());
            }
            break;
        }
        case spb::ServiceRecord::kRelocationPrepare: {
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
            check(role == spb::RELOCATION_ROLE_TARGET ? matches(*peer, t.target_node_rid(), t.target_node_generation())
                : role == spb::RELOCATION_ROLE_COORDINATOR ? matches(*peer, c.coordinator_node_rid(), c.coordinator_node_generation())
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

struct RtPrepare {  // port of protocol::relocation_prepare_t (service_wire_codec.hpp:414-430)
    uint64_t relocation_high{}, relocation_low{}, attempt{};
    struct { std::string owner_id; uint64_t lease{}; Bytes rid; uint64_t generation{}; std::string store_version; } coordinator;
    struct { Bytes rid; uint64_t generation{}; std::string owner_id; uint64_t lease{}; } target;
    int role{};
    struct { int kind{}; std::string stable_type, id; uint64_t generation{}, authority{}; } object;
    Bytes source_rid;
    uint64_t source_generation{}, payload_total_length{}, application_version{}, deadline{};
    uint32_t payload_chunk_count{}, payload_checksum{};
};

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
            // Runtime: raw_mesh_node_receive.cpp:420-424 copies the received parts (copy_binding_parts) and calls the pilot
            // codec protocol::decode_actor_join_28 (service_wire_pilot_codec.hpp, includes the payload envelope decode),
            // then compares the actor fence with the admitted peer (:445-449).
            std::vector<Bytes> copied;
            for (const auto& frame : frames) copied.push_back(*frame);
            auto v = zlink::framework::runtime::protocol::decode_actor_join_28(copied);
            out.primary = fence(v.actor);
            out.secondary = fence(v.target_spot);
            out.correlation = v.correlation;
            if (frames.size() == 2) out.payload = frames[1];
            if (v.payload) out.descriptor = describe(v.payload->packet_name, v.payload->content_type);
            check(matches(*peer, out.primary.node, out.primary.node_generation), "admitted-source-fence");
            break;
        }
        case 20: {
            // Runtime generic reply completion, raw_mesh_node_owner.cpp:877-913: frame count 1..2, decode_reply_header
            // (service_wire_codec.cpp:4003-4023), exact 21-byte head (empty tail), correlation match, terminal/payload
            // part-count rule, then the header-level payload size scan without copy (application_payload_hwm_bytes).
            check(!frames.empty() && frames.size() <= 2, "reply");
            check(head[4] == 0 && head[3] == 20 && head.size() >= 21, "invalid reply header");
            size_t offset = 5;
            uint64_t correlation = 0;
            for (int i = 0; i < 8; ++i) correlation = (correlation << 8) | head[offset++];
            const auto terminal = read_u32(head, offset);
            const auto failure = read_u32(head, offset);
            check(correlation != 0 && zlink::framework::runtime::protocol::valid_terminal_failure(
                terminal, static_cast<zlink::framework::runtime::protocol::framework_error_code>(failure)), "invalid reply terminal fields");
            check(head.size() == 21, "generic request reply carries an operation-specific tail");
            check(correlation == 3, "reply-correlation");
            if (terminal != 0) {
                check(frames.size() == 1, "failed request reply cannot carry a payload");
            } else {
                check(frames.size() == 2, "successful request reply must carry a payload");
                application_payload_hwm_bytes(*frames[1], &out.descriptor);
                out.payload = frames[1];
            }
            out.correlation = correlation;
            out.high = terminal;
            out.low = failure;
            break;
        }
        case 40: {
            check(frames.size() == 1, "relocationPrepare");
            // Runtime: raw_mesh_node_receive.cpp:456-470 -> decode_relocation_control (service_wire_codec.cpp:1813-1842):
            // flags == 0, copy the frame, decode_relocationPrepare_40_frames, convert to relocation_prepare_t (own strings
            // and byte vectors), then the source-fence selection by initiator role (:473-486) and the admitted-peer compare.
            check(head[4] == 0, "invalid relocation control flags");
            const auto decoded_prepare = wire::decode_relocationPrepare_40_frames({head});
            decoded(decoded_prepare.error);
            const auto& g = decoded_prepare.value;
            RtPrepare v;
            v.relocation_high = g.relocation.high.value;
            v.relocation_low = g.relocation.low.value;
            v.attempt = g.targetAttemptGeneration.value;
            v.coordinator = {g.coordinator.coordinatorOwnerId.value, g.coordinator.coordinatorLeaseGeneration.value,
                g.coordinator.coordinatorNodeRid.value, g.coordinator.coordinatorNodeGeneration.value,
                g.coordinator.expectedAuthorityStoreVersion.value};
            v.target = {g.target.targetNodeRid.value, g.target.targetNodeGeneration.value, g.target.targetOwnerId.value,
                g.target.targetOwnerLeaseGeneration.value};
            v.role = static_cast<int>(g.initiatorRole);
            std::visit([&](const auto& object) {
                if constexpr (requires { object.actor; }) {
                    v.object = {1, "", object.actor.actorId.value, object.actor.objectGeneration.value,
                        object.expectedAuthorityOwnerGeneration.value};
                } else if constexpr (requires { object.spot; }) {
                    v.object = {2, "", object.spot.spotId.value, object.spot.objectGeneration.value,
                        object.expectedAuthorityOwnerGeneration.value};
                } else {
                    v.object = {3, object.instanceType.value, object.spotId.value, object.objectGeneration.value, 0};
                }
            }, g.object.value);
            v.source_rid = g.sourceNodeRid.value;
            v.source_generation = g.sourceNodeGeneration.value;
            v.payload_total_length = g.payloadTotalLength.value;
            v.payload_chunk_count = g.payloadChunkCount.value;
            v.payload_checksum = g.payloadChecksumCrc32c.value;
            v.application_version = static_cast<uint64_t>(g.applicationVersion.value);
            v.deadline = g.deadlineUnixMs.value;
            const bool source = v.role == static_cast<int>(wire::relocation_role_t::source);
            const bool target = v.role == static_cast<int>(wire::relocation_role_t::target);
            // Compare by reference (no Bytes copy). The runtime builds a std::pair copy here (raw_mesh_node_receive.cpp:473-486);
            // pass 5 compares the message fields in place, so the harness does the same.
            const Bytes& source_rid = source ? v.source_rid : target ? v.target.rid : v.coordinator.rid;
            const uint64_t source_generation = source ? v.source_generation : target ? v.target.generation : v.coordinator.generation;
            check(matches(*peer, source_rid, source_generation), "admitted-source-fence");
            out.primary = {std::move(v.object.id), std::move(v.target.rid), v.object.generation, v.target.generation, v.object.authority, v.target.lease};
            out.secondary = {std::move(v.coordinator.owner_id), std::move(v.coordinator.rid), v.coordinator.lease, v.coordinator.generation, 0, 0};
            out.high = v.relocation_high;
            out.low = v.relocation_low;
            out.attempt = v.attempt;
            break;
        }
        default: check(false, "header");
    }
    if (out.command == 24 || out.command == 25)
        check(matches(*peer, out.primary.node, out.primary.node_generation), "target-node-fence");
    return out;
}

Projection receive_pass(const Frames& frames, const Peer& peer, bool reply_path = false) {
    if (reply_path) return project(parse_fresh(*frames.front()), frames, peer);
    return project(parse(*frames.front(), peer), frames, peer);
}

// payload_size: the owned payload frame size (today: envelope frame, pass 5: raw bytes); the correctness runs pass the
// raw size for both sides so the checksums are comparable.
uint64_t touch(const Projection& record, size_t payload_size) {
    auto value = record.command ^ record.correlation ^ record.high ^ record.low ^ record.attempt ^ record.connection;
    for (const auto* f : {&record.primary, &record.secondary})
        if (!f->id.empty())
            value ^= f->id.size() ^ f->id.front() ^ f->node.front() ^ f->generation ^ f->node_generation ^ f->authority ^ f->lease;
    const auto& d = record.descriptor;
    return value ^ payload_size ^ d.packet_size ^ d.content_size ^ d.packet_first ^ d.content_first;
}

uint64_t mailbox(const Fixture& fixture, bool today, unsigned connections, size_t iterations, bool measure, bool normalize = false) {
    std::vector<Peer> peers;
    for (unsigned i = 0; i < connections; ++i)
        peers.push_back(std::make_shared<Admission>(Admission{fixture.rid, fixture.generation, i}));
    constexpr size_t capacity = 256;
    std::array<Projection, capacity> queue;
    alignas(64) std::atomic<size_t> offered{0};
    alignas(64) std::atomic<size_t> consumed{0};
    std::atomic<bool> cancelled{false};
    uint64_t checksum = 0;
    const size_t raw_size = fixture.pass.size() > 1 ? fixture.pass[1]->size() : 0;
    std::barrier ready(2);
    std::jthread consumer([&] {
        ready.arrive_and_wait();
        for (size_t i = 0; i < iterations; ++i) {
            while (offered.load(std::memory_order_acquire) <= i) {
                if (cancelled.load(std::memory_order_relaxed)) return;
                std::this_thread::yield();
            }
            auto& slot = queue[i % capacity];
            checksum += touch(slot, normalize ? raw_size : (slot.payload ? slot.payload->size() : 0));
            slot = {};
            consumed.store(i + 1, std::memory_order_release);
        }
    });
    ready.arrive_and_wait();
    const auto start = measure ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
    try {
        for (size_t i = 0; i < iterations; ++i) {
            auto record = today ? receive_today(fixture.today, peers[i % connections])
                                : receive_pass(fixture.pass, peers[i % connections], fixture.reply);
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
        std::cout << fixture.label << ' ' << (today ? "today" : "pass5") << ' ' << connections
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
    join->clear_payload_descriptor();  // the replacement record has no payload frame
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
        std::array<const spb::ServiceRecord*, 2> addresses{};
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
            Fixture row{f[0] + " " + f[1], {}, {}, unhex(f[4]), std::stoull(f[5]), f[0] == "reply"};
            for (const auto& part : split(f[2], ',')) row.today.push_back(std::make_shared<const Bytes>(unhex(part)));
            row.pass.push_back(std::make_shared<const Bytes>(unhex(f[3])));
            // column 7: raw application payload (pass 5 payload frame), '-' when the record has none
            if (f[6] != "-") row.pass.push_back(std::make_shared<const Bytes>(unhex(f[6])));
            fixtures.push_back(std::move(row));
        }
        check(fixtures.size() == 9, "fixtures");
        if (argc == 5 && std::string_view(argv[1]) == "--measure") {
            const auto connections = std::stoul(argv[2]);
            const auto iterations = std::stoull(argv[3]);
            const bool today_first = std::string_view(argv[4]) == "today-first";  // else pass5-first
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
            const auto pass = receive_pass(row.pass, peer, row.reply);
            // The projections match except for the owned payload frame: today holds the envelope frame, pass 5 the raw one.
            auto without_payload = [](Projection p) { p.payload = nullptr; return p; };
            check(without_payload(today) == without_payload(pass)
                && pass.payload == (row.pass.size() > 1 ? row.pass[1] : nullptr)
                && today.payload == (row.today.size() > 1 ? row.today.back() : nullptr), "projection");
            if (row.reply) {
                const auto lifetime = scratch.lifetime;
                const auto prior = scratch.message ? scratch.message->SerializeAsString() : std::string();
                receive_pass(row.pass, peer, true);
                check(scratch.lifetime == lifetime && (scratch.message ? scratch.message->SerializeAsString() : std::string()) == prior,
                      "reply path must not touch the receive scratch");
                std::cout << "reply path leaves the receive scratch untouched\n";
            }
            check(bytes(parse_fresh(*row.pass[0]).SerializeAsString()) == *row.pass[0], "protobuf round-trip");
            for (unsigned connections : {1, 4})
                check(mailbox(row, true, connections, 513, false, true) ==
                      mailbox(row, false, connections, 513, false, true), "mailbox");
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
            try { receive_pass(frames, peer, row.reply); }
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
