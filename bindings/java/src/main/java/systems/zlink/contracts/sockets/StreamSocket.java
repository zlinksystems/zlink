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
     * Submits an unreliable message on a logical channel into Core's per-connection
     * latest-per-channel queue. Every network STREAM route has one: UDP sends the body as a
     * datagram with the Core unreliable prefix, and TCP, TLS, WS, WSS and IPC send it in the
     * byte stream, where the encoded header must be an Unreliable (kind 6) header. The body is
     * the encoded STREAM header and payload; the binding copies the bytes before returning. A
     * body over 890 bytes (STREAM_UDP_MAX_UNRELIABLE_BODY) fails with EMSGSIZE.
     *
     * <p>Returns true when queued. Returns false when Core reports NOT_SUPPORTED because the
     * route has no unreliable queue (an inproc peer); treat it as a failure. There is no
     * reliable fallback (stream-connector spec 5.1).
     */
    boolean sendUnreliable(
        RoutingId rid, int channel, int bindingGeneration, byte[] header, byte[] payload);

    /** Reads UDP receive metadata from a header returned by recvPacket. */
    UdpMessageInfo udpMessageInfo(Message header);

    record UdpMessageInfo(long sequence, int bindingGeneration, int channel, boolean unreliable) {}

    @Override StreamSocketOptions options();
}
