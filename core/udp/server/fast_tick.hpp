/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include "message.hpp"
#include "reliable.h"
#include "../external/yojimbo/source/yojimbo_address_conversion.h"

#include <array>
#include <bitset>
#include <chrono>

namespace zlink_udp {

// Send an ACK to one client using the same connection packet codec as the base tick.
class FastTickServer : public yojimbo::Server {
public:
    FastTickServer(yojimbo::Allocator &allocator, const uint8_t privateKey[], const yojimbo::Address &address,
                   const yojimbo::ClientServerConfig &config, yojimbo::Adapter &adapter, double time)
        : Server(allocator, privateKey, address, config, adapter, time), max_packet_bytes_(config.maxPacketSize) {}

    int SendAck(int client) {
        auto &connection = GetClientConnection(client);
        for (int channel = 0; channel < ChannelCount; ++channel)
            if (connection.HasMessagesToSend(channel)) return 0;

        auto *endpoint = GetClientEndpoint(client);
        uint8_t *packet = GetPacketBuffer();
        int bytes = 0;
        const uint16_t sequence = reliable_endpoint_next_packet_sequence(endpoint);
        if (!connection.GeneratePacket(GetContext(), sequence, packet, max_packet_bytes_, bytes) ||
            bytes == 0)
            return 0;
        reliable_endpoint_send_packet(endpoint, packet, bytes);
        return bytes;
    }

    uint64_t PacketsReceived(int client) {
        return reliable_endpoint_counters(GetClientEndpoint(client))[RELIABLE_ENDPOINT_COUNTER_NUM_PACKETS_RECEIVED];
    }

private:
    int max_packet_bytes_;
};

// Poll recent uploads between base ticks to ACK receive progress sooner.
class FastTickPolicy {
public:
    static constexpr int LargeDatagramBytes = 256;
    static constexpr double HoldSeconds = 0.25;  // blockFragmentResendTime default
    static constexpr std::chrono::milliseconds Interval{2};

    static bool IsLargeDatagram(const uint8_t *data, size_t bytes) {
        constexpr uint8_t NetcodePayloadPacket = 5;
        return bytes >= LargeDatagramBytes && (data[0] & 0x0f) == NetcodePayloadPacket;
    }

    void ObserveDatagram(FastTickServer &server, const yojimbo::Address &from,
                         const uint8_t *data, size_t bytes) {
        if (!IsLargeDatagram(data, bytes) || server.GetNumConnectedClients() == 0)
            return;
        for (int client = 0; client < server.GetMaxClients(); ++client) {
            if (server.IsClientConnected(client) &&
                from == yojimbo::AddressFromNetcode(*server.GetClientAddress(client))) {
                large_datagram_.set(client);
                return;
            }
        }
    }

    bool ObserveReceiveProgress(FastTickServer &server, int client, double now) {
        if (large_datagram_[client] && HasNewPackets(server, client))
            NoteLargeDatagram(client, now);
        large_datagram_.reset(client);
        return RecentUpload(client, now);
    }

    void NoteLargeDatagram(int client, double now) {
        upload_until_[client] = now + HoldSeconds;
    }

    bool RecentUpload(int client, double now) const {
        return now < upload_until_[client];
    }

    bool HasNewPackets(FastTickServer &server, int client) const {
        return server.PacketsReceived(client) != acked_received_[client];
    }

    int SendFast(FastTickServer &server, int client, double now) {
        if (!RecentUpload(client, now) || !HasNewPackets(server, client)) return 0;
        const int bytes = server.SendAck(client);
        if (bytes) NoteSent(server, client);
        return bytes;
    }

    void NoteSent(FastTickServer &server, int client) {
        acked_received_[client] = server.PacketsReceived(client);
    }

    void Reset(int client) {
        large_datagram_.reset(client);
        upload_until_[client] = 0;
        acked_received_[client] = 0;
    }

private:
    std::bitset<yojimbo::MaxClients> large_datagram_;
    std::array<double, yojimbo::MaxClients> upload_until_{};
    std::array<uint64_t, yojimbo::MaxClients> acked_received_{};
};

}  // namespace zlink_udp
