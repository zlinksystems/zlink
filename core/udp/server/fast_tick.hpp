/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include "yojimbo.h"
#include "reliable.h"

#include <array>
#include <chrono>

namespace zlink_udp {

// Server that can send the next packet to one client only. yojimbo::Server::SendPackets
// visits every connected client; an adaptive fast tick must not send to idle clients.
// The body mirrors Server::SendPackets for a single slot through protected accessors,
// so the vendored yojimbo tree stays unmodified.
class FastTickServer : public yojimbo::Server {
public:
    FastTickServer(yojimbo::Allocator &allocator, const uint8_t privateKey[], const yojimbo::Address &address,
                   const yojimbo::ClientServerConfig &config, yojimbo::Adapter &adapter, double time)
        : Server(allocator, privateKey, address, config, adapter, time), max_packet_bytes_(config.maxPacketSize) {}

    bool SendPacketsTo(int client, bool allow_ack_only) {
        uint8_t *packet = GetPacketBuffer();
        int bytes = 0;
        const uint16_t sequence = reliable_endpoint_next_packet_sequence(GetClientEndpoint(client));
        if (!GetClientConnection(client).GeneratePacket(GetContext(), sequence, packet, max_packet_bytes_, bytes) ||
            bytes == 0)
            return false;
        // A connection packet with no channel entries serializes to just the one-byte channel count.
        if (bytes == 1 && !allow_ack_only) return false;
        reliable_endpoint_send_packet(GetClientEndpoint(client), packet, bytes);
        return true;
    }

    uint64_t PacketsReceived(int client) {
        return reliable_endpoint_counters(GetClientEndpoint(client))[RELIABLE_ENDPOINT_COUNTER_NUM_PACKETS_RECEIVED];
    }

private:
    int max_packet_bytes_;
};

// Adaptive fast tick: while a reliable transfer with a client is in flight, the server runs
// extra ticks between its base ticks and sends to that client only. A client is busy while
// the server has reliable messages to send to it, or for HoldSeconds after a datagram from
// it at or above LargeDatagramBytes (block fragments; control and state packets are smaller).
// A fast tick may send an ACK-only packet only after receiving a new packet from that client.
class FastTickPolicy {
public:
    static constexpr int LargeDatagramBytes = 256;
    static constexpr double HoldSeconds = 0.25;  // blockFragmentResendTime default
    static constexpr std::chrono::milliseconds Interval{2};

    static bool IsLargeDatagram(const uint8_t *data, size_t bytes) {
        constexpr uint8_t NetcodePayloadPacket = 5;
        return bytes >= LargeDatagramBytes && (data[0] & 0x0f) == NetcodePayloadPacket;
    }

    void NoteLargeDatagram(int client, double now) {
        busy_until_[client] = now + HoldSeconds;
    }

    bool Busy(FastTickServer &server, int client, double now) const {
        return server.HasMessagesToSend(client, 0) || now < busy_until_[client];
    }

    bool AnyBusy(FastTickServer &server, int max_clients, double now) const {
        for (int i = 0; i < max_clients; ++i)
            if (server.IsClientConnected(i) && Busy(server, i, now)) return true;
        return false;
    }

    bool HasNewPackets(FastTickServer &server, int client) const {
        return server.PacketsReceived(client) != acked_received_[client];
    }

    bool SendFast(FastTickServer &server, int client) {
        const bool new_packets = HasNewPackets(server, client);
        if (!new_packets && !server.HasMessagesToSend(client, 0)) return false;
        if (!server.SendPacketsTo(client, new_packets)) return false;
        NoteSent(server, client);
        return true;
    }

    void NoteSent(FastTickServer &server, int client) {
        acked_received_[client] = server.PacketsReceived(client);
    }

    void Reset(int client) {
        busy_until_[client] = 0;
        acked_received_[client] = 0;
    }

private:
    std::array<double, yojimbo::MaxClients> busy_until_{};
    std::array<uint64_t, yojimbo::MaxClients> acked_received_{};
};

}  // namespace zlink_udp
