/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include "message.hpp"
#include "reliable.h"
#include "../external/yojimbo/source/yojimbo_address_conversion.h"

#include <algorithm>
#include <array>
#include <bitset>
#include <chrono>

namespace zlink_udp {

// Send an ACK to one client using the same connection packet codec as the base tick.
class FastTickServer : public yojimbo::Server {
public:
    FastTickServer(yojimbo::Allocator &allocator, const uint8_t privateKey[], const yojimbo::Address &address,
                   const yojimbo::ClientServerConfig &config, yojimbo::Adapter &adapter, double time)
        : Server(allocator, privateKey, address, config, adapter, time) {}

    double BlockFragmentResendSeconds() const { return GetConfig().channel[0].blockFragmentResendTime; }

    int SendAck(int client) {
        auto &connection = GetClientConnection(client);
        for (int channel = 0; channel < ChannelCount; ++channel)
            if (connection.HasMessagesToSend(channel)) return 0;

        auto *endpoint = GetClientEndpoint(client);
        uint8_t *packet = GetPacketBuffer();
        int bytes = 0;
        const uint16_t sequence = reliable_endpoint_next_packet_sequence(endpoint);
        if (!connection.GeneratePacket(GetContext(), sequence, packet, GetConfig().maxPacketSize, bytes) ||
            bytes == 0)
            return 0;
        reliable_endpoint_send_packet(endpoint, packet, bytes);
        return bytes;
    }

    uint64_t PacketsReceived(int client) {
        return reliable_endpoint_counters(GetClientEndpoint(client))[RELIABLE_ENDPOINT_COUNTER_NUM_PACKETS_RECEIVED];
    }

};

// Poll recent uploads between base ticks to ACK receive progress sooner.
class FastTickPolicy {
public:
    static constexpr uint8_t NetcodePayloadPacket = 5;
    // #6533 scope 3, ft/logs/test-listener-after.log: 256 B gate, no idle fast ticks.
    static constexpr int LargeDatagramBytes = 256;
    // #6533 scope 3, ft/logs/test-listener-after.log: 2 ms interval, 64-341 fast ACKs per case.
    static constexpr std::chrono::milliseconds Interval{2};

    template <typename RunTick>
    static std::chrono::steady_clock::time_point RunScheduledTick(
        std::chrono::steady_clock::time_point started,
        std::chrono::steady_clock::time_point &next_base,
        std::chrono::milliseconds base_interval, RunTick run_tick) {
        const bool base_tick = started >= next_base;
        // Skip missed base deadlines without sending catch-up packets.
        if (base_tick)
            next_base += base_interval * ((started - next_base) / base_interval + 1);
        return run_tick(base_tick) ? std::min(next_base, started + Interval) : next_base;
    }

    static bool IsPayloadDatagram(const uint8_t *data, size_t bytes) {
        return bytes != 0 && (data[0] & 0x0f) == NetcodePayloadPacket;
    }

    static bool IsLargeDatagram(const uint8_t *data, size_t bytes) {
        return bytes >= LargeDatagramBytes && IsPayloadDatagram(data, bytes);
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
            upload_until_[client] = now + server.BlockFragmentResendSeconds();
        large_datagram_.reset(client);
        return RecentUpload(client, now);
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
