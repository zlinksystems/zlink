/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.runtime.sockets;

import systems.zlink.internal.ContractAccess;
import systems.zlink.internal.NativeErrorCodes;
import systems.zlink.internal.sockets.SocketOption;

import systems.zlink.contracts.sockets.*;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.StreamPacket;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.SendOperation;
import systems.zlink.runtime.messaging.MessageOperations;
import systems.zlink.runtime.framework.FrameworkStreamOperations;
import systems.zlink.runtime.nativeapi.InternalAccess;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import systems.zlink.contracts.errors.ConfigResult;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.runtime.nativeapi.Native;
import systems.zlink.runtime.nativeapi.NativeRoutingIds;
import systems.zlink.runtime.nativeapi.NativeLayouts;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

final class NativeStreamSocket extends NativeSocketBase implements StreamSocket {
    private static final ThreadLocal<UnreliableSendScratch> UNRELIABLE_SEND =
        ThreadLocal.withInitial(UnreliableSendScratch::new);

    private static final class UnreliableSendScratch {
        final MemorySegment target = Arena.ofAuto().allocate(NativeLayouts.ROUTING_ID_LAYOUT);
        MemorySegment body;
    }

    private static final int UDP_MESSAGE_INFO_BYTES = 12;
    private static final ThreadLocal<MemorySegment> UDP_MESSAGE_INFO = ThreadLocal.withInitial(
        () -> Arena.ofAuto().allocate(UDP_MESSAGE_INFO_BYTES, ValueLayout.JAVA_INT.byteAlignment()));

    static {
        FrameworkStreamOperations.register((socket, routingId, parts, timeout) ->
            ((NativeStreamSocket) socket).runtime().submitSend(
                routingId, parts).admitted(),
            (socket, rid, channel, generation, headerLength, body) ->
                ((NativeStreamSocket) socket).sendUnreliable(
                    rid, channel, generation, headerLength, body));
    }

    private final StreamSocketOptions options = ContractAccess.streamSocketOptions(this);
    NativeStreamSocket(Context ctx) {
        super(ctx, SocketType.STREAM);
    }

    public void bind(String endpoint) { runtime().bind(endpoint); }
    public void unbind(String endpoint) { runtime().unbind(endpoint); }
    public void disconnectRid(RoutingId rid) { runtime().disconnectRid(rid); }
    public void setRoutingId(RoutingId rid) { runtime().setRoutingId(rid); }
    public RoutingId getRoutingId() { return runtime().getRoutingId(); }

    boolean send(int rid, Message part) {
        return runtime().send(RoutingId.from(Integer.toUnsignedLong(rid)),
            part, SendFlag.NONE);
    }
    boolean send(int rid, Message part, SendFlags flags) {
        return runtime().send(RoutingId.from(Integer.toUnsignedLong(rid)),
            part, SendFlag.fromValue(flags.value()));
    }
    SendResult sendNoWaitResult(int rid, Message part) {
        return runtime().sendNoWaitResult(
            RoutingId.from(Integer.toUnsignedLong(rid)), part);
    }
    SendResult sendNoWaitResult(RoutingId rid, Message part) {
        return runtime().sendNoWaitResult(rid, part);
    }
    int send(int rid, MemorySegment payload, int length, SendFlags flags) {
        return runtime().send(rid, payload, length, flags.value());
    }
    int sendCopied(int rid, MemorySegment payload, int length,
                   SendFlags flags) {
        return runtime().sendCopied(rid, payload, length, flags.value());
    }
    SendResult sendNoWaitResult(RoutingId rid, List<Message> parts) {
        return runtime().sendNoWaitResult(rid, parts);
    }
    public SendOperation send(RoutingId rid) {
        Objects.requireNonNull(rid, "rid");
        return MessageOperations.send(
            parts -> runtime().submitSend(rid, parts),
            parts -> runtime().submitSendBlocking(rid, parts));
    }
    /** Receives into caller-provided storage. */
    public boolean recv(Received result, RecvFlags flags) {
        Objects.requireNonNull(result, "result");
        Objects.requireNonNull(flags, "flags");
        Received fresh = runtime().recv(ReceiveFlag.fromValue(flags.value()));
        if (fresh == null) return false;
        ContractAccess.receivedAdoptFrom(result, fresh);
        result.getRoutingId().ifPresent(rid ->
            ContractAccess.receivedSetSendSubmitters(result,
                parts -> runtime().submitSend(rid, parts),
                parts -> runtime().submitSendBlocking(rid, parts)));
        return true;
    }
    @Override
    public void configureUdp(byte[] key, byte[] previousKey, long protocolId, String publicAddress) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(publicAddress, "publicAddress");
        runtime().socketCore().reserveNativeCall();
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment nativeKey = arena.allocateFrom(ValueLayout.JAVA_BYTE, key);
            MemorySegment nativePreviousKey = previousKey == null
                ? MemorySegment.NULL : arena.allocateFrom(ValueLayout.JAVA_BYTE, previousKey);
            try {
                setUdpOption(SocketOption.STREAM_UDP_PRIVATE_KEY, nativeKey, nativeKey.byteSize());
                setUdpOption(SocketOption.STREAM_UDP_PREVIOUS_PRIVATE_KEY, nativePreviousKey, nativePreviousKey.byteSize());
                MemorySegment protocol = arena.allocateFrom(ValueLayout.JAVA_LONG, protocolId);
                setUdpOption(SocketOption.STREAM_UDP_PROTOCOL_ID, protocol, protocol.byteSize());
                MemorySegment address = arena.allocateFrom(publicAddress);
                setUdpOption(SocketOption.STREAM_UDP_PUBLIC_ADDRESS, address, address.byteSize() - 1);
            } finally {
                nativeKey.fill((byte) 0);
                if (previousKey != null) nativePreviousKey.fill((byte) 0);
            }
        } finally {
            runtime().socketCore().releaseNativeCall();
        }
    }

    private void setUdpOption(SocketOption option, MemorySegment value, long size) {
        int result = Native.setStreamOption(runtime().handle(), option.getValue(), value, size);
        if (result != ConfigResult.OK.value()) {
            throw new ZlinkConfigException(ConfigResult.fromValue(result), Native.errno());
        }
    }

    @Override
    public boolean sendUnreliable(
            RoutingId rid, int channel, int bindingGeneration, byte[] header, byte[] payload) {
        Objects.requireNonNull(rid, "rid");
        Objects.requireNonNull(header, "header");
        Objects.requireNonNull(payload, "payload");
        validateUnreliableFields(channel, bindingGeneration, header.length);
        UnreliableSendScratch scratch = UNRELIABLE_SEND.get();
        if (scratch.body == null) {
            scratch.body = Arena.ofAuto().allocate(1024);
        }
        long length = (long) header.length + payload.length;
        MemorySegment body = length <= scratch.body.byteSize()
            ? scratch.body : Arena.ofAuto().allocate(length);
        MemorySegment.copy(MemorySegment.ofArray(header), 0, body, 0, header.length);
        MemorySegment.copy(MemorySegment.ofArray(payload), 0, body, header.length, payload.length);
        boolean accepted = sendUnreliable(
            rid, channel, bindingGeneration, header.length, body.asSlice(0, length));
        // Retain larger buffers only when Core accepts that size.
        if (accepted) {
            scratch.body = body;
        }
        return accepted;
    }

    private static void validateUnreliableFields(int channel, int bindingGeneration, int headerLength) {
        if (channel < 0 || channel > 255 || bindingGeneration < 0 || bindingGeneration > 65535
                || headerLength < 0 || headerLength > 65535) {
            throw new IllegalArgumentException("Invalid unreliable STREAM packet fields");
        }
    }

    private boolean sendUnreliable(
            RoutingId rid, int channel, int bindingGeneration, int headerLength, ByteBuffer body) {
        validateUnreliableFields(channel, bindingGeneration, headerLength);
        return sendUnreliable(rid, channel, bindingGeneration, headerLength, MemorySegment.ofBuffer(body));
    }

    private boolean sendUnreliable(
            RoutingId rid, int channel, int bindingGeneration, int headerLength, MemorySegment body) {
        MemorySegment target = UNRELIABLE_SEND.get().target;
        NativeRoutingIds.write(target, rid);
        runtime().socketCore().reserveNativeCall();
        try {
            int result = Native.streamSendUnreliable(
                runtime().handle(), target, channel, bindingGeneration,
                headerLength, body, body.byteSize());
            if (result == SubmitResult.NOT_SUPPORTED.value()) return false;
            if (result != SubmitResult.OK.value()) {
                ZlinkSubmitException failure =
                    new ZlinkSubmitException(SubmitResult.fromValue(result), Native.errno());
                if (failure.getResult() == SubmitResult.INVALID_ARGUMENT
                        && failure.getNativeErrno() == NativeErrorCodes.EMSGSIZE) {
                    throw new IllegalArgumentException("Unreliable STREAM body exceeds Core limit", failure);
                }
                throw failure;
            }
            return true;
        } finally {
            runtime().socketCore().releaseNativeCall();
        }
    }

    @Override
    public UdpMessageInfo udpMessageInfo(Message header) {
        Objects.requireNonNull(header, "header");
        MemorySegment info = UDP_MESSAGE_INFO.get();
        info.fill((byte) 0);
        info.set(ValueLayout.JAVA_INT, 0, UDP_MESSAGE_INFO_BYTES);
        int result = Native.streamGetUdpMessageInfo(InternalAccess.messageNativeHandle(header), info);
        if (result != ConfigResult.OK.value()) {
            throw new ZlinkConfigException(ConfigResult.fromValue(result), Native.errno());
        }
        return new UdpMessageInfo(
            Integer.toUnsignedLong(info.get(ValueLayout.JAVA_INT, 4)),
            Short.toUnsignedInt(info.get(ValueLayout.JAVA_SHORT, 8)),
            Byte.toUnsignedInt(info.get(ValueLayout.JAVA_BYTE, 10)),
            info.get(ValueLayout.JAVA_BYTE, 11) != 0);
    }

    /** Receives into caller-provided storage. */
    @Override
    public boolean recvPacket(StreamPacket result, RecvFlags flags) {
        MemorySegment handle = runtime().handle();
        Objects.requireNonNull(result, "result");
        Objects.requireNonNull(flags, "flags");

        ContractAccess.streamPacketBegin(result);
        Message header = InternalAccess.messageAcquireReceive();
        Message body = InternalAccess.messageAcquireReceive();
        try {
            runtime().socketCore().reserveNativeCall();
            try (java.lang.foreign.Arena arena =
                     java.lang.foreign.Arena.ofConfined()) {
                MemorySegment ridOut = arena.allocate(
                    java.lang.foreign.ValueLayout.ADDRESS);
                int rc = systems.zlink.runtime.nativeapi.Native.streamRecvPacket(
                    handle, ridOut,
                    InternalAccess.messageNativeHandle(header),
                    InternalAccess.messageNativeHandle(body), flags.value());
                if (rc == RecvResult.NO_DATA.value()) {
                    header.close();
                    body.close();
                    ContractAccess.streamPacketFail(result);
                    return false;
                }
                if (rc != RecvResult.OK.value()) {
                    throw new systems.zlink.contracts.errors.ZlinkRecvException(
                        RecvResult.fromValue(rc),
                        systems.zlink.runtime.nativeapi.Native.errno());
                }
                InternalAccess.messageFinishReceive(header, false);
                InternalAccess.messageFinishReceive(body, false);
                RoutingId rid = systems.zlink.runtime.nativeapi.NativeRoutingIds
                    .readOut(ridOut);
                ContractAccess.streamPacketComplete(result, rid, header, body);
                return true;
            } finally {
                runtime().socketCore().releaseNativeCall();
            }
        } catch (RuntimeException | Error failure) {
            try { header.close(); } catch (RuntimeException ignored) { }
            try { body.close(); } catch (RuntimeException ignored) { }
            ContractAccess.streamPacketFail(result);
            throw failure;
        }
    }
    @Override
    public void close() {
        runtime().close();
    }
    @Override public StreamSocketOptions options() { return options; }

}
