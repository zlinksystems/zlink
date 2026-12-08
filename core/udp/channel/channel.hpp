#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <vector>

namespace zlink_udp {
struct ChannelMetrics {
    uint64_t replaced = 0;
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
    using Sender = std::function<void(const std::vector<uint8_t> &)>;
    static constexpr size_t PrefixBytes = 10;

    bool QueueUnreliable(uint8_t channel, uint16_t bind_generation,
                         uint16_t header_length, const uint8_t *body,
                         size_t body_size) {
        if (body_size > 65536u || header_length > body_size || (body_size && !body)) return false;
        std::vector<uint8_t> copy;
        if (body_size) copy.assign(body, body + body_size);
        auto &sequence = next_sequence_[channel];
        // yojimbo requires only cxx_std_11 (CMakeLists.txt), so targets may build this header as C++11.
        auto entry = pending_.find(channel);
        if (entry == pending_.end()) entry = pending_.emplace(channel, Pending()).first;
        else ++metrics_.replaced;
        auto &slot = entry->second;
        slot.sequence = sequence++;
        slot.binding_generation = bind_generation;
        slot.header_length = header_length;
        slot.body.swap(copy);
        return true;
    }

    // Pending frames belong to this connection and are discarded when it closes.
    void ClearPending() { pending_.clear(); }

    size_t SendPending(const Sender &send, const std::function<bool()> &can_send = {}) {
        size_t sent = 0;
        for (auto it = pending_.begin(); it != pending_.end();) {
            auto &slot = it->second;
            if (can_send && !can_send()) break;
            std::vector<uint8_t> wire(PrefixBytes + slot.body.size());
            wire[0] = 1;
            wire[1] = it->first;
            Put32(wire.data() + 2, slot.sequence);
            Put16(wire.data() + 6, slot.binding_generation);
            Put16(wire.data() + 8, slot.header_length);
            std::copy(slot.body.begin(), slot.body.end(), wire.begin() + PrefixBytes);
            send(wire);
            ++sent;
            it = pending_.erase(it);
        }
        return sent;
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

    // RFC 1982 serial arithmetic: only forward distances below half the
    // uint32 range are newer. Exactly half-range is ambiguous and rejected.
    static bool SequenceNewer(uint32_t candidate, uint32_t previous) {
        const uint32_t distance = candidate - previous;
        return distance != 0 && distance < 0x80000000u;
    }

private:
    struct Pending {
        uint32_t sequence = 0;
        uint16_t binding_generation = 0;
        uint16_t header_length = 0;
        std::vector<uint8_t> body;
    };
    static void Put16(uint8_t *p, uint16_t v) { p[0] = uint8_t(v >> 8); p[1] = uint8_t(v); }
    static void Put32(uint8_t *p, uint32_t v) {
        p[0] = uint8_t(v >> 24); p[1] = uint8_t(v >> 16); p[2] = uint8_t(v >> 8); p[3] = uint8_t(v);
    }
    static uint16_t Get16(const uint8_t *p) { return uint16_t(uint16_t(p[0]) << 8 | p[1]); }
    static uint32_t Get32(const uint8_t *p) {
        return uint32_t(p[0]) << 24 | uint32_t(p[1]) << 16 | uint32_t(p[2]) << 8 | p[3];
    }
    std::map<uint8_t, Pending> pending_;
    std::map<uint8_t, uint32_t> next_sequence_;
    std::map<uint8_t, uint32_t> received_sequence_;
    ChannelMetrics metrics_;
};
}
