#pragma once
#include "../channel/channel.hpp"
#include "yojimbo.h"
#include "netcode.h"
#include "reliable.h"
#include <algorithm>
#include <vector>
#include <deque>
#include <functional>
#include <utility>
#include <cstring>
#include <chrono>
#include <new>

namespace zlink_udp {
static const uint32_t MaxWireBytes = MaxPayloadBytes + static_cast<uint32_t>(ChannelLayer::PrefixBytes);
static constexpr int BlockFragmentBytes = 1024;

// Two send rounds let reliable blocks use a 1 Mbps link at a 16 ms tick.
inline constexpr int MaxSendRoundsPerTick = 2;

template <typename SendRound>
void SendPacketsForTick(SendRound send_round, bool first_packet_sent = false) {
    for (int round = first_packet_sent ? 1 : 0; round < MaxSendRoundsPerTick; ++round)
        send_round();
}

class PendingReliableBytes;
class ReliableSendBudget {
public:
    enum class Result { Sent, Busy, Error };
    ReliableSendBudget() = default;
    ReliableSendBudget(const ReliableSendBudget &) = delete;
    ReliableSendBudget &operator=(const ReliableSendBudget &) = delete;
    bool Empty() const { return bytes_ == 0; }

    template <typename Create, typename Send>
    Result Submit(size_t size, Create create, Send send);

private:
    friend class PendingReliableBytes;
    // The 1 MiB connection allocator also holds channel tables, receive blocks and packet buffers.
    static constexpr size_t Limit = 128 * 1024;
    size_t bytes_ = 0;
};

class PendingReliableBytes {
public:
    ~PendingReliableBytes() {
        if (budget_) budget_->bytes_ -= size_;
    }

private:
    friend class ReliableSendBudget;
    void Charge(ReliableSendBudget &budget, size_t size) {
        budget_ = &budget;
        size_ = size;
        budget.bytes_ += size;
    }

    ReliableSendBudget *budget_ = nullptr;
    size_t size_ = 0;
};

struct PayloadMessage : yojimbo::Message, PendingReliableBytes {
    std::vector<uint8_t> bytes;
    template <typename Stream> bool Serialize(Stream &stream) {
        uint32_t size = static_cast<uint32_t>(bytes.size());
        serialize_bits(stream, size, 32);
        if (Stream::IsReading) {
            if (size > MaxWireBytes) return false;
            try {
                bytes.resize(size);
            } catch (const std::bad_alloc &) {
                return false;
            }
        }
        if (size) serialize_bytes(stream, bytes.data(), size);
        return true;
    }
    YOJIMBO_VIRTUAL_SERIALIZE_FUNCTIONS()
};
struct PayloadBlockMessage : yojimbo::BlockMessage, PendingReliableBytes {};
enum { PayloadMessageType, PayloadBlockMessageType, PayloadMessageCount };
template <typename Create, typename Send>
ReliableSendBudget::Result ReliableSendBudget::Submit(size_t size, Create create, Send send) {
    if (size > Limit - bytes_) return Result::Busy;
    auto *message = create();
    if (!message) return Result::Error;
    // The queue releases the message after its ACKs or on connection teardown.
    PendingReliableBytes &charge = message->GetType() == PayloadBlockMessageType
        ? static_cast<PendingReliableBytes &>(*static_cast<PayloadBlockMessage *>(message))
        : static_cast<PendingReliableBytes &>(*static_cast<PayloadMessage *>(message));
    charge.Charge(*this, size);
    send(message);
    return Result::Sent;
}

YOJIMBO_MESSAGE_FACTORY_START(PayloadFactory, PayloadMessageCount);
YOJIMBO_DECLARE_MESSAGE_TYPE(PayloadMessageType, PayloadMessage);
YOJIMBO_DECLARE_MESSAGE_TYPE(PayloadBlockMessageType, PayloadBlockMessage);
YOJIMBO_MESSAGE_FACTORY_FINISH();
inline int PayloadType(int channel, size_t size) {
    if (size > MaxPayloadBytes) return -1;
    if (channel != 0 && size > InlinePayloadBytes) return -1;
    return channel == 0 && size > InlinePayloadBytes ? PayloadBlockMessageType : PayloadMessageType;
}
inline bool IsPayloadMessage(const yojimbo::Message *message) {
    return message && (message->GetType() == PayloadMessageType ||
                       message->GetType() == PayloadBlockMessageType);
}
inline std::pair<const uint8_t *, size_t> PayloadBytes(const yojimbo::Message *message) {
    if (message->GetType() == PayloadBlockMessageType) {
        const auto *block = static_cast<const PayloadBlockMessage *>(message);
        return {block->GetBlockData(), static_cast<size_t>(block->GetBlockSize())};
    }
    const auto &bytes = static_cast<const PayloadMessage *>(message)->bytes;
    return {bytes.data(), bytes.size()};
}
inline yojimbo::Message *CreatePayload(yojimbo::Client &client, int channel, const uint8_t *data, size_t size) {
    const int type = PayloadType(channel, size);
    if (type < 0) return nullptr;
    if (type == PayloadBlockMessageType) {
        auto *message = client.CreateMessage(PayloadBlockMessageType);
        if (!message) return nullptr;
        auto *block = client.AllocateBlock(static_cast<int>(size));
        if (!block) { client.ReleaseMessage(message); return nullptr; }
        std::memcpy(block, data, size);
        client.AttachBlockToMessage(message, block, static_cast<int>(size));
        return message;
    }
    auto *message = static_cast<PayloadMessage *>(client.CreateMessage(PayloadMessageType));
    if (message && size) {
        try { message->bytes.assign(data, data + size); }
        catch (...) { client.ReleaseMessage(message); throw; }
    }
    return message;
}
inline yojimbo::Message *CreatePayload(yojimbo::Server &server, int client, int channel, const uint8_t *data, size_t size) {
    const int type = PayloadType(channel, size);
    if (type < 0) return nullptr;
    if (type == PayloadBlockMessageType) {
        auto *message = server.CreateMessage(client, PayloadBlockMessageType);
        if (!message) return nullptr;
        auto *block = server.AllocateBlock(client, static_cast<int>(size));
        if (!block) { server.ReleaseMessage(client, message); return nullptr; }
        std::memcpy(block, data, size);
        server.AttachBlockToMessage(client, message, block, static_cast<int>(size));
        return message;
    }
    auto *message = static_cast<PayloadMessage *>(server.CreateMessage(client, PayloadMessageType));
    if (message && size) {
        try { message->bytes.assign(data, data + size); }
        catch (const std::bad_alloc &) {
            server.ReleaseMessage(client, message);
            return nullptr;
        }
    }
    return message;
}
class Adapter : public yojimbo::Adapter {
public:
    static constexpr size_t MaxQueuedPackets = 1024;
    static constexpr size_t MaxDatagramBytes = yojimbo::MaxAdapterPacketBytes;
    using Send = std::function<void(const yojimbo::Address &, const uint8_t *, int)>;
    using Disconnect = std::function<void(int)>;
    using TokenRejected = std::function<void(const yojimbo::Address &)>;
    explicit Adapter(Send send, Disconnect disconnect = {},
                     Disconnect connected = {}, TokenRejected rejected = {})
        : send_(std::move(send)), disconnect_(std::move(disconnect)),
          connected_(std::move(connected)), rejected_(std::move(rejected)) {}
    yojimbo::MessageFactory *CreateMessageFactory(yojimbo::Allocator &a) override {
        return YOJIMBO_NEW(a, PayloadFactory, a);
    }
    bool UseCustomPacketIO() const override { return true; }
    void SendPacket(const yojimbo::Address &to, const uint8_t *data, int size) override { send_(to, data, size); }
    int ReceivePacket(yojimbo::Address &from, uint8_t *data, int capacity) override {
        while (!received_.empty()) {
            auto packet = std::move(received_.front()); received_.pop_front();
            if (packet.data.empty() || packet.data.size() > static_cast<size_t>(capacity) ||
                packet.data.size() > MaxDatagramBytes) continue;
            from = packet.from; std::memcpy(data, packet.data.data(), packet.data.size());
            return static_cast<int>(packet.data.size());
        }
        return 0;
    }
    void Push(const yojimbo::Address &from, const uint8_t *data, size_t size) {
        if (received_.size() >= MaxQueuedPackets) { ++dropped_packets_; return; }
        Packet p; p.from=from;
        if (size) p.data.assign(data, data + size);
        received_.push_back(std::move(p));
        peak_queue_depth_ = std::max(peak_queue_depth_, received_.size());
    }
    uint64_t DroppedPackets() const { return dropped_packets_; }
    size_t PeakQueueDepth() const { return peak_queue_depth_; }
    uint64_t ConnectedEvents() const { return connected_events_; }
    void OnServerClientConnected(int index) override {
        ++connected_events_;
        if (connected_) connected_(index);
    }
    void OnServerTokenRejected(const yojimbo::Address &from) override {
        if (rejected_) rejected_(from);
    }
    void OnServerClientDisconnected(int client) override {
        if (disconnect_) disconnect_(client);
    }
private:
    struct Packet { yojimbo::Address from; std::vector<uint8_t> data; };
    Send send_; Disconnect disconnect_; Disconnect connected_; TokenRejected rejected_; std::deque<Packet> received_; uint64_t dropped_packets_=0, connected_events_=0; size_t peak_queue_depth_=0;
};
inline constexpr int ChannelCount = 2;

inline yojimbo::ClientServerConfig Config(uint64_t protocol) {
    yojimbo::ClientServerConfig c; c.protocolId = protocol; c.numChannels = ChannelCount;
    c.clientMemory = 1024 * 1024;
    // The global allocator backs each reliable endpoint and its buffers (~33 KiB
    // per slot on 64-bit builds, yojimbo_base_server.cpp:125-143, reliable.c:675-752).
    // Netcode's server state uses another ~9 KiB per slot (netcode.c:4139-4173,4295).
    // Budget 60 KiB per slot, leaving ~18 KiB per slot in the shared pool for
    // queued receive payloads, fragment reassembly and allocator overhead
    // (netcode.c:2233,5012, reliable.c:1441).
    c.serverGlobalMemory = yojimbo::MaxClients * 60 * 1024;
    c.serverPerClientMemory = 1024 * 1024;
    c.channel[0].type = yojimbo::CHANNEL_TYPE_RELIABLE_ORDERED;
    c.channel[1].type = yojimbo::CHANNEL_TYPE_UNRELIABLE_UNORDERED;
    c.maxPacketSize = 1200;
    // Keep block fragments in one datagram when their reliable header fits in netcode.
    c.fragmentPacketsAbove = NETCODE_MAX_PACKET_SIZE - RELIABLE_MAX_PACKET_HEADER_BYTES;
    c.maxPacketFragments = 2;
    c.channel[0].maxBlockSize = MaxPayloadBytes;
    c.channel[0].blockFragmentSize = BlockFragmentBytes;
    c.networkSimulator = false; return c;
}
inline double Now() {
    using Clock = std::chrono::steady_clock;
    // Use the same nonzero starting time as the yojimbo/reliable fixtures for relative timers.
    constexpr double InitialTransportTimeSeconds = 100.0;
    static const auto start = Clock::now();
    return InitialTransportTimeSeconds + std::chrono::duration<double>(Clock::now() - start).count();
}
}
