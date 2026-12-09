#include "../../src/runtime/sockets/stream/unreliable_channel_queue.hpp"
#include <cstdio>
#include <cstdlib>
#include <iostream>

namespace {
int failures = 0;
#define CHECK(expr) do { if (!(expr)) { std::cerr << "FAIL " << __LINE__ << ": " #expr "\n"; ++failures; } } while (0)

void LatestOnlyWhileBlocked() {
    zlink::unreliable::ChannelLayer layer;
    const uint8_t frame_body[] = {0x10, 0x11, 0};
    for (uint32_t n = 0; n < 1000; ++n) {
        uint8_t body[] = {0x10, 0x11, uint8_t(n)};
        CHECK(layer.QueueUnreliable(4, 7, 2, body, sizeof body));
    }
    CHECK(layer.Metrics().replaced == 999);
    std::vector<std::vector<uint8_t>> sent;
    CHECK(layer.SendPending([&](const auto &wire) { sent.push_back(wire); }) == 1);
    CHECK(sent.size() == 1 && sent[0][1] == 4 && sent[0][5] == 0xe7);
    zlink::unreliable::UnreliableFrame frame;
    zlink::unreliable::ChannelLayer receiver;
    CHECK(receiver.ReceiveUnreliable(sent[0].data(), sent[0].size(), 7, frame));
    CHECK(frame.sequence == 999 && frame.body.size() == 3 && frame.body[2] == 231);

    CHECK(layer.QueueUnreliable(2, 7, 0, frame_body, sizeof frame_body));
    CHECK(layer.SendPending([&](const auto &) { CHECK(false); }, [] { return false; }) == 0);
    CHECK(layer.SendPending([&](const auto &wire) { sent.push_back(wire); }) == 1);
    CHECK(sent.size() == 2 && sent.back()[1] == 2);
}

void PacketCommitRetainsSuffixAndRotates() {
    uint64_t now = 0;
    zlink::unreliable::ChannelLayer layer([&] { return now; }, 0);
    uint8_t body = 1;
    for (const uint8_t channel : {0, 5, 255})
        CHECK(layer.QueueUnreliable(channel, 0, 1, &body, 1));

    // No transport capacity. The first candidate must remain pending.
    CHECK(layer.SendFromPending([](auto) { return 0; }) == 0);
    CHECK(layer.SendFromPending([&](auto next) {
        std::vector<uint8_t> wire;
        CHECK(next(wire) && wire[1] == 0);
        CHECK(next(wire) && wire[1] == 5);
        return 1;
    }) == 1);

    // Replace the unaccepted channel 5 and refill 0 before the next tick.
    body = 2;
    now = 10000;
    CHECK(layer.QueueUnreliable(5, 0, 1, &body, 1));
    CHECK(layer.QueueUnreliable(0, 0, 1, &body, 1));
    CHECK(layer.SendFromPending([&](auto next) {
        std::vector<uint8_t> wire;
        CHECK(next(wire) && wire[1] == 5 && wire.back() == 2);
        CHECK(next(wire) && wire[1] == 255 && wire.back() == 1);
        return 2;
    }) == 2);
    CHECK(layer.SendFromPending([&](auto next) {
        std::vector<uint8_t> wire;
        CHECK(next(wire) && wire[1] == 0 && wire.back() == 2);
        CHECK(!next(wire));
        return 1;
    }) == 1);
    CHECK(layer.SendFromPending([](auto) { CHECK(false); return 0; }) == 0);
}

void StaleInputsAndWrap() {
    zlink::unreliable::ChannelLayer sender;
    zlink::unreliable::ChannelLayer receiver;
    const uint8_t body[] = {0xaa, 0xbb};
    std::vector<uint8_t> wire;
    sender.QueueUnreliable(3, 10, 1, body, sizeof body);
    sender.SendPending([&](const auto &packet) { wire = packet; });
    zlink::unreliable::UnreliableFrame frame;
    CHECK(receiver.ReceiveUnreliable(wire.data(), wire.size(), 10, frame));
    CHECK(!receiver.ReceiveUnreliable(wire.data(), wire.size(), 10, frame));
    CHECK(receiver.Metrics().stale_sequence == 1);
    CHECK(!receiver.ReceiveUnreliable(wire.data(), wire.size(), 11, frame));
    CHECK(receiver.Metrics().stale_binding == 1);

    CHECK(zlink::unreliable::ChannelLayer::SequenceNewer(0, 0xffffffffu));
    CHECK(!zlink::unreliable::ChannelLayer::SequenceNewer(0xffffffffu, 0));
    CHECK(!zlink::unreliable::ChannelLayer::SequenceNewer(0x80000000u, 0));
}
}

int main() {
    LatestOnlyWhileBlocked();
    StaleInputsAndWrap();
    PacketCommitRetainsSuffixAndRotates();
    if (failures) return 1;
    std::puts("channel tests passed: latest=1000 stale_seq=1 stale_gen=1 (reliable order and loss/delay are checked by interop_peer)");
    return 0;
}
