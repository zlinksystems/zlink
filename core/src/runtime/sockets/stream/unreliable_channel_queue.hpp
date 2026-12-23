/* SPDX-License-Identifier: MPL-2.0 */

#pragma once

// Transport-neutral latest-per-channel unreliable queue (#6860).
//
// One slot per channel (0-255): a new frame replaces the queued one (counted in
// ChannelMetrics::replaced) until the transport serializes it. SendFromPending
// commits only the prefix the packet builder accepted, so the rest stays
// replaceable. The receive side drops stale sequences (RFC 1982).
//
// UDP includes it directly. This header owns the unreliable size limits
// (InlinePayloadBytes, MaxUnreliableBodyBytes) for every route, and must not
// depend on any UDP-only include so non-UDP STREAM transports can use the
// same queue and see the same limits.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <chrono>
#include <map>
#include <utility>
#include <vector>

namespace zlink {
namespace unreliable {
static constexpr size_t MaxPayloadBytes = 65536;

inline uint64_t ChannelClockMilliseconds() {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count());
}

struct ChannelMetrics {
    uint64_t replaced = 0;
    uint64_t discarded = 0;
    uint64_t expired = 0;
    uint64_t invalid_frame = 0;
    uint64_t stale_sequence = 0;
    uint64_t stale_binding = 0;
};

struct UnreliableFrame {
    uint8_t channel = 0;
    uint32_t sequence = 0;
    uint16_t binding_generation = 0;
    uint16_t header_length = 0;
    std::vector<uint8_t> body;
};

class ChannelLayer {
public:
    using Clock = std::function<uint64_t()>; // monotonic milliseconds
    using Sender = std::function<void(const std::vector<uint8_t> &)>;
    static constexpr uint64_t QueueLifetimeMs = 100;
    static constexpr size_t PrefixBytes = 10;
    static constexpr size_t ChannelCount = size_t (UINT8_MAX) + 1;

    // Without a clock a queued frame never expires: it lives until it is replaced, sent or cleared
    // with its connection (the UDP client C ABI).
    ChannelLayer() : lifetime_ms_(0) {}
    explicit ChannelLayer(Clock clock, uint64_t lifetime_ms = QueueLifetimeMs)
        : clock_(std::move(clock)), lifetime_ms_(lifetime_ms) {}

    bool QueueUnreliable(uint8_t channel, uint16_t bind_generation,
                         uint16_t header_length, const uint8_t *body,
                         size_t body_size) {
        if (body_size > MaxPayloadBytes || header_length > body_size || (body_size && !body)) return false;
        std::vector<uint8_t> copy;
        if (body_size) copy.assign(body, body + body_size);
        auto &sequence = next_sequence_[channel];
        auto &slot = pending_[channel];
        if (slot.present) ++metrics_.replaced;
        slot.present = true;
        slot.queued_at = clock_ ? clock_() : 0;
        slot.sequence = sequence++;
        slot.binding_generation = bind_generation;
        slot.header_length = header_length;
        slot.body.swap(copy);
        return true;
    }

    // Drops queued frames without sending them. Used when the transport is gone: "latest only,
    // 100 ms lifetime" means a frame that missed its connection is never replayed on a later one.
    void ClearPending() {
        RecordDiscarded(pending_.size());
        pending_.clear();
    }

    void RecordDiscarded(size_t count = 1) { metrics_.discarded += count; }

    size_t SendPending(const Sender &send, const std::function<bool()> &can_send = {}) {
        size_t sent = 0;
        std::vector<uint8_t> wire;
        for (auto it = pending_.begin(); it != pending_.end();) {
            auto &slot = it->second;
            if (can_send && !can_send()) break;
            if (lifetime_ms_ && clock_() - slot.queued_at > lifetime_ms_) {
                ++metrics_.expired;
                it = pending_.erase(it);
                continue;
            }
            Encode(it->first, slot, wire);
            send(wire);
            ++sent;
            it = pending_.erase(it);
        }
        return sent;
    }

    // Commit only the prefix the packet builder serialized.
    template <typename SendPacket>
    size_t SendFromPending(SendPacket send_packet) {
        if (pending_.empty()) return 0;
        auto first = pending_.lower_bound(next_send_channel_);
        if (first == pending_.end()) first = pending_.begin();

        auto candidate = first;
        size_t remaining = pending_.size();
        const size_t serialized = send_packet([&](std::vector<uint8_t> &wire) {
            if (remaining == 0) return false;
            Encode(candidate->first, candidate->second, wire);
            if (++candidate == pending_.end()) candidate = pending_.begin();
            --remaining;
            return true;
        });

        auto sent = first;
        for (size_t count = 0; count < serialized; ++count) {
            next_send_channel_ = static_cast<uint8_t>(sent->first + 1);
            sent = pending_.erase(sent);
            if (sent == pending_.end()) sent = pending_.begin();
        }
        return serialized;
    }

    bool ReceiveUnreliable(const uint8_t *wire, size_t size,
                           uint16_t current_binding_generation,
                           UnreliableFrame &out) {
        return ReceiveUnreliableWithBinding(wire, size, &current_binding_generation, out);
    }

    // The STREAM transport leaves binding validation to its application.
    bool ReceiveUnreliable(const uint8_t *wire, size_t size, UnreliableFrame &out) {
        return ReceiveUnreliableWithBinding(wire, size, nullptr, out);
    }

private:
    bool ReceiveUnreliableWithBinding(const uint8_t *wire, size_t size,
                                      const uint16_t *current_binding_generation,
                                      UnreliableFrame &out) {
        if (!wire || size < PrefixBytes || wire[0] != 1) {
            ++metrics_.invalid_frame;
            return false;
        }
        const uint8_t channel = wire[1];
        const uint32_t sequence = Get32(wire + 2);
        const uint16_t binding = Get16(wire + 6);
        const uint16_t header_length = Get16(wire + 8);
        if (size - PrefixBytes < header_length) {
            ++metrics_.invalid_frame;
            return false;
        }
        if (current_binding_generation && binding != *current_binding_generation) {
            ++metrics_.stale_binding;
            return false;
        }
        auto previous = received_sequence_.find(channel);
        if (previous != received_sequence_.end() && !SequenceNewer(sequence, previous->second)) {
            ++metrics_.stale_sequence;
            return false;
        }
        received_sequence_[channel] = sequence;
        out.channel = channel;
        out.sequence = sequence;
        out.binding_generation = binding;
        out.header_length = header_length;
        out.body.assign(wire + PrefixBytes, wire + size);
        return true;
    }

public:
    const ChannelMetrics &Metrics() const { return metrics_; }

    // Queued frames, at most one per channel (so at most 256).
    size_t PendingCount() const { return pending_.size(); }

    // Sum of queued body bytes, without the wire prefix. Walks at most 256 slots.
    size_t PendingBytes() const {
        size_t bytes = 0;
        for (const auto &entry : pending_) bytes += entry.second.body.size();
        return bytes;
    }

    // RFC 1982 serial arithmetic: only forward distances below half the
    // uint32 range are newer. Exactly half-range is ambiguous and rejected.
    static bool SequenceNewer(uint32_t candidate, uint32_t previous) {
        const uint32_t distance = candidate - previous;
        return distance != 0 && distance < 0x80000000u;
    }

private:
    struct Pending {
        bool present = false;
        uint64_t queued_at = 0;
        uint32_t sequence = 0;
        uint16_t binding_generation = 0;
        uint16_t header_length = 0;
        std::vector<uint8_t> body;
    };
    static void Encode(uint8_t channel, const Pending &slot, std::vector<uint8_t> &wire) {
        wire.resize(PrefixBytes + slot.body.size());
        wire[0] = 1;
        wire[1] = channel;
        Put32(wire.data() + 2, slot.sequence);
        Put16(wire.data() + 6, slot.binding_generation);
        Put16(wire.data() + 8, slot.header_length);
        std::copy(slot.body.begin(), slot.body.end(), wire.begin() + PrefixBytes);
    }
    static void Put16(uint8_t *p, uint16_t v) { p[0] = uint8_t(v >> 8); p[1] = uint8_t(v); }
    static void Put32(uint8_t *p, uint32_t v) {
        p[0] = uint8_t(v >> 24); p[1] = uint8_t(v >> 16); p[2] = uint8_t(v >> 8); p[3] = uint8_t(v);
    }
    static uint16_t Get16(const uint8_t *p) { return uint16_t(uint16_t(p[0]) << 8 | p[1]); }
    static uint32_t Get32(const uint8_t *p) {
        return uint32_t(p[0]) << 24 | uint32_t(p[1]) << 16 | uint32_t(p[2]) << 8 | p[3];
    }
    Clock clock_;
    uint64_t lifetime_ms_;
    std::map<uint8_t, Pending> pending_;
    std::map<uint8_t, uint32_t> next_sequence_;
    std::map<uint8_t, uint32_t> received_sequence_;
    ChannelMetrics metrics_;
    uint8_t next_send_channel_ = 0;
};

// One inline UDP payload: leaves room for message, connection and reliable
// headers in a 1200-byte packet. UDP sends a larger reliable payload as a block.
static constexpr size_t InlinePayloadBytes = 900;
// Largest zlink_stream_send_unreliable body on every route: one inline payload
// minus the unreliable prefix, so a body that fits one transport fits all.
static constexpr size_t MaxUnreliableBodyBytes = InlinePayloadBytes - ChannelLayer::PrefixBytes;
}
}
