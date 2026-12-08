#include "message.hpp"
#include <vector>

int main() {
    zlink_udp::Adapter adapter([](const yojimbo::Address &, const uint8_t *, int) {});
    const yojimbo::Address source("127.0.0.1", 9000);
    adapter.Push(source, nullptr, 0);
    std::vector<uint8_t> oversized(zlink_udp::Adapter::MaxDatagramBytes + 1, 0x41);
    adapter.Push(source, oversized.data(), oversized.size());
    const uint8_t valid[] = {1,2,3};
    adapter.Push(source, valid, sizeof valid);
    uint8_t packet[zlink_udp::Adapter::MaxDatagramBytes]{};
    yojimbo::Address from;
    const int received=adapter.ReceivePacket(from,packet,sizeof packet);
    if (received != 3 || packet[0] != 1 || packet[1] != 2 || packet[2] != 3) return 1;
    if (adapter.ReceivePacket(from,packet,sizeof packet) != 0) return 2;
    return 0;
}
