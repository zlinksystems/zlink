/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include "yojimbo.h"
#include "reliable.h"

#include <array>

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

    void SendPacketsTo(int client) {
        if (!IsClientConnected(client)) return;
        uint8_t *packet = GetPacketBuffer();
        int bytes = 0;
        const uint16_t sequence = reliable_endpoint_next_packet_sequence(GetClientEndpoint(client));
        if (GetClientConnection(client).GeneratePacket(GetContext(), sequence, packet, max_packet_bytes_, bytes))
            reliable_endpoint_send_packet(GetClientEndpoint(client), packet, bytes);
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
// On a fast tick a receiving-only client gets a packet only when new packets arrived since
// the last send, so acknowledgement packets never outnumber received packets.
class FastTickPolicy {
public:
    static constexpr int LargeDatagramBytes = 256;
    static constexpr double HoldSeconds = 0.25;  // blockFragmentResendTime default

    void NoteDatagram(int client, int bytes, double now) {
        if (client >= 0 && client < yojimbo::MaxClients && bytes >= LargeDatagramBytes) last_large_[client] = now;
    }

    bool Busy(FastTickServer &server, int client, double now) const {
        return server.HasMessagesToSend(client, 0) || now - last_large_[client] < HoldSeconds;
    }

    bool AnyBusy(FastTickServer &server, int max_clients, double now) const {
        for (int i = 0; i < max_clients; ++i)
            if (server.IsClientConnected(i) && Busy(server, i, now)) return true;
        return false;
    }

    bool ShouldSendFast(FastTickServer &server, int client, double now) {
        if (!server.IsClientConnected(client) || !Busy(server, client, now)) return false;
        const uint64_t received = server.PacketsReceived(client);
        if (received == acked_received_[client] && !server.HasMessagesToSend(client, 0)) return false;
        acked_received_[client] = received;
        return true;
    }

    void NoteSent(FastTickServer &server, int client) {
        if (server.IsClientConnected(client)) acked_received_[client] = server.PacketsReceived(client);
    }

private:
    std::array<double, yojimbo::MaxClients> last_large_{};
    std::array<uint64_t, yojimbo::MaxClients> acked_received_{};
};

}  // namespace zlink_udp
