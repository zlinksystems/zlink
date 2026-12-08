/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.contracts.sockets;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.SendOperation;
import systems.zlink.contracts.messaging.StreamPacket;

/** Exchanges framed packets with raw TCP peers. */
public interface StreamSocket extends Socket {
    void bind(String endpoint);
    void unbind(String endpoint);
    /** Disconnects the peer identified by its STREAM routing id. */
    void disconnectRid(RoutingId rid);
    void setRoutingId(RoutingId rid);
    RoutingId getRoutingId();
    /** Builds a send to the peer identified by {@code rid}. */
    SendOperation send(RoutingId rid);
    boolean recv(Received result, RecvFlags flags);
    boolean recvPacket(StreamPacket result, RecvFlags flags);
    /** Sets the PACKET-mode UDP options before binding. */
    void configureUdp(byte[] key, byte[] previousKey, long protocolId, String publicAddress);

    /**
     * Submits an unreliable STREAM packet. Returns false for a non-UDP transport.
     * The binding copies the bytes before returning.
     */
    boolean sendUnreliable(
        RoutingId rid, int channel, int bindingGeneration, byte[] header, byte[] payload);

    /** Reads UDP receive metadata from a header returned by recvPacket. */
    UdpMessageInfo udpMessageInfo(Message header);

    record UdpMessageInfo(long sequence, int bindingGeneration, int channel, boolean unreliable) {}

    @Override StreamSocketOptions options();
}
