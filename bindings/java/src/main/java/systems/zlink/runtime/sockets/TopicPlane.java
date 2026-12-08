/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.runtime.sockets;

import systems.zlink.internal.ContractAccess;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.SubscriptionEvent;
import systems.zlink.contracts.messaging.TopicMessage;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.contracts.sockets.SendResult;
import systems.zlink.runtime.nativeapi.InternalAccess;
import systems.zlink.runtime.nativeapi.Native;
import systems.zlink.runtime.nativeapi.NativeLayouts;
import systems.zlink.runtime.nativeapi.NativeRoutingIds;
import systems.zlink.runtime.nativeapi.RecvScratch;

final class TopicPlane {
    private final NativeSocketRuntime socket;
    private ContractAccess.TopicMessageAccess topicMessageAccess;
    // Reuse the latest decoded topic for the common case where a subscription
    // receives a long sequence of frames on one topic.
    private MemorySegment lastReceivedTopicSegment;
    private String lastReceivedTopic;

    TopicPlane(NativeSocketRuntime socket) {
        this.socket = socket;
    }

    void publish(String topicId, Message part) {
        publish(topicId, part, SendFlag.NONE);
    }

    void publish(String topicId, Message part, SendFlag flags) {
        Objects.requireNonNull(part, "part");
        Objects.requireNonNull(topicId, "topicId");
        socket.publishMessageFrame(topicId, part, flags);
    }

    void publish(String topicId, List<Message> parts) {
        publish(topicId, parts, SendFlag.NONE);
    }

    void publish(String topicId, List<Message> parts, SendFlag flags) {
        Objects.requireNonNull(topicId, "topicId");
        Objects.requireNonNull(parts, "parts");
        Objects.requireNonNull(flags, "flags");
        socket.publishParts(topicId, parts, flags);
    }

    SendResult publishNoWaitResult(String topicId, Message part) {
        Objects.requireNonNull(part, "part");
        Objects.requireNonNull(topicId, "topicId");
        return socket.publishMessageFrameNoWaitResult(topicId, part);
    }

    SendResult publishNoWaitResult(String topicId, List<Message> parts) {
        Objects.requireNonNull(topicId, "topicId");
        Objects.requireNonNull(parts, "parts");
        return socket.publishNoWaitPartsResult(topicId, parts);
    }

    TopicMessage subscribe() {
        return subscribe(ReceiveFlag.NONE);
    }

    TopicMessage subscribe(ReceiveFlag flags) {
        Objects.requireNonNull(flags, "flags");
        TopicMessage message = subscribeInternal(flags,
            flags == ReceiveFlag.DONTWAIT);
        if (message == null) {
            throw new ZlinkRecvException(RecvResult.NO_DATA, Native.errno());
        }
        return message;
    }

    Optional<TopicMessage> subscribeNoWait() {
        return Optional.ofNullable(subscribeInternal(ReceiveFlag.DONTWAIT,
            true));
    }

    boolean subscribe(TopicMessage result, ReceiveFlag flags) {
        Objects.requireNonNull(result, "result");
        if (flags == ReceiveFlag.DONTWAIT) {
            return subscribeIntoFastNoWait(result);
        }
        TopicMessage fresh = subscribe(flags);
        if (fresh == null)
            return false;
        ContractAccess.topicMessageAdoptFrom(result, fresh);
        return true;
    }

    SubscriptionEvent subscriptionEvent(ReceiveFlag flags) {
        Objects.requireNonNull(flags, "flags");
        MemorySegment handle = socket.socketCore().ensureOpen();
        socket.socketCore().reserveNativeCall();
        try {
            socket.prepareRecvLikeOperation();
            RecvScratch scratch = socket.recvScratch();
            resetSubscriptionScratch(scratch);
            int rc = Native.subscriptionEvent(handle, scratch,
                flags.getValue());
            if (rc != RecvResult.OK.value())
                throw new ZlinkRecvException(RecvResult.fromValue(rc), Native.errno());
            return subscriptionEventFromNative(scratch);
        } finally {
            socket.socketCore().releaseNativeCall();
        }
    }

    Optional<SubscriptionEvent> trySubscriptionEvent() {
        MemorySegment handle = socket.socketCore().ensureOpen();
        socket.socketCore().reserveNativeCall();
        try {
            socket.prepareRecvLikeOperation();
            RecvScratch scratch = socket.recvScratch();
            resetSubscriptionScratch(scratch);
            int rc = Native.subscriptionEvent(handle, scratch,
                ReceiveFlag.DONTWAIT.getValue());
            if (rc == 0) {
                return Optional.of(subscriptionEventFromNative(scratch));
            }
            int errno = Native.errno();
            RecvResult result = RecvResult.fromValue(rc);
            if (result == RecvResult.NO_DATA) {
                return Optional.empty();
            }
            throw new ZlinkRecvException(result, errno);
        } finally {
            socket.socketCore().releaseNativeCall();
        }
    }

    private TopicMessage subscribeInternal(ReceiveFlag flags,
                                           boolean allowNoData) {
        MemorySegment handle = socket.socketCore().ensureOpen();

        socket.socketCore().reserveNativeCall();
        try {
            socket.prepareRecvLikeOperation();
            RecvScratch scratch = socket.recvScratch();
            int rc = Native.subscribe(handle, scratch, flags.getValue());
            if (rc == RecvResult.OK.value()) {
                Message[] parts =
                    InternalAccess.messageFromOwnedMessageVector(
                        scratch.partsOut.get(ValueLayout.ADDRESS, 0),
                        scratch.partCountOut.get(ValueLayout.JAVA_LONG, 0));
                boolean adopted = false;
                try {
                    RoutingId routingId = NativeRoutingIds.readOut(
                        scratch.sourceRidOut);
                    int topicLength =
                        NativeSocketRuntime.normalizeTopicLength(
                            scratch.topicOut,
                            scratch.topicLenOut.get(ValueLayout.JAVA_LONG, 0));
                    TopicMessage result = ContractAccess.topicMessage(
                        routingId, decodeReceivedTopicString(
                            scratch.topicOut, topicLength), parts);
                    adopted = true;
                    return result;
                } finally {
                    if (!adopted) {
                        Message.closeAll(parts);
                    }
                }
            }
            int errno = Native.errno();
            RecvResult result = RecvResult.fromValue(rc);
            if (allowNoData && result == RecvResult.NO_DATA) {
                return null;
            }
            throw new ZlinkRecvException(result, errno);
        } finally {
            socket.socketCore().releaseNativeCall();
        }
    }

    // Non-allocating subscribe hot path for the DONT_WAIT single-part case
    // (the perf/streaming common path). Multipart payloads fall back to the
    // general allocating reader to preserve exact semantics.
    private boolean subscribeIntoFastNoWait(TopicMessage result) {
        MemorySegment handle = socket.socketCore().ensureOpen();

        socket.socketCore().reserveNativeCall();
        try {
            socket.prepareRecvLikeOperation();
            ContractAccess.TopicMessageAccess access = topicMessageAccess;
            if (access == null) {
                // HOT PATH: TopicMessage has registered its contract bridge before
                // a caller can supply it here. Cache that bridge per socket so the
                // single-part receive path does not perform two volatile bridge
                // lookups for every delivered frame.
                access = ContractAccess.topicMessageAccessForRuntime();
                topicMessageAccess = access;
            }
            RecvScratch scratch = socket.recvScratch();
            int rc = Native.subscribe(handle, scratch,
                ReceiveFlag.DONTWAIT.getValue());
            int errno = rc == RecvResult.OK.value() ? 0 : Native.errno();
            if (rc == RecvResult.OK.value()) {
                Message[] parts =
                    InternalAccess.messageFromOwnedMessageVector(
                        scratch.partsOut.get(ValueLayout.ADDRESS, 0),
                        scratch.partCountOut.get(ValueLayout.JAVA_LONG, 0));
                boolean adopted = false;
                try {
                    RoutingId routingId = NativeRoutingIds.readOut(
                        scratch.sourceRidOut);
                    int topicLength = NativeSocketRuntime.normalizeTopicLength(
                        scratch.topicOut,
                        scratch.topicLenOut.get(ValueLayout.JAVA_LONG, 0));
                    String topicId = decodeReceivedTopicString(
                        scratch.topicOut, topicLength);
                    if (parts.length == 1) {
                        access.adoptSingle(result, routingId, topicId,
                            parts[0]);
                    } else {
                        TopicMessage fresh = ContractAccess.topicMessage(
                            routingId, topicId, parts);
                        ContractAccess.topicMessageAdoptFrom(result, fresh);
                    }
                    adopted = true;
                    return true;
                } finally {
                    if (!adopted) {
                        Message.closeAll(parts);
                    }
                }
            }
            RecvResult failure = RecvResult.fromValue(rc);
            if (failure == RecvResult.NO_DATA) {
                return false;
            }
            throw new ZlinkRecvException(failure, errno);
        } finally {
            socket.socketCore().releaseNativeCall();
        }
    }

    private static String decodeTopicString(MemorySegment topicOut,
                                            int topicLength) {
        if (topicLength == 0) {
            return "";
        }
        byte[] raw = topicOut.asSlice(0, topicLength)
            .toArray(ValueLayout.JAVA_BYTE);
        return new String(raw, StandardCharsets.UTF_8);
    }

    private String decodeReceivedTopicString(MemorySegment topicOut,
                                             int topicLength) {
        if (topicLength == 0) {
            return "";
        }
        MemorySegment previous = lastReceivedTopicSegment;
        if (previous != null && previous.byteSize() == topicLength
            && topicOut.asSlice(0, topicLength).mismatch(previous) == -1) {
            return lastReceivedTopic;
        }
        byte[] raw = topicOut.asSlice(0, topicLength)
            .toArray(ValueLayout.JAVA_BYTE);
        lastReceivedTopicSegment = MemorySegment.ofArray(raw);
        lastReceivedTopic = new String(raw, StandardCharsets.UTF_8);
        return lastReceivedTopic;
    }

    void setRoutingId(RoutingId rid) {
        Objects.requireNonNull(rid, "rid");
        byte[] value = InternalAccess.routingIdTrustedBytes(rid);
        socket.setRoutingIdBytes(value, 0, value.length);
    }

    RoutingId getRoutingId() {
        return RoutingId.from(socket.getRoutingIdBytes());
    }

    void setSubscription(String filter) {
        Objects.requireNonNull(filter, "filter");
        byte[] bytes = filter.getBytes(StandardCharsets.UTF_8);
        socket.setSubscriptionBytes(bytes, 0, bytes.length, true);
    }

    void setSubscription(byte[] filter) {
        Objects.requireNonNull(filter, "filter");
        socket.setSubscriptionBytes(filter, 0, filter.length, true);
    }

    void unsetSubscription(String filter) {
        Objects.requireNonNull(filter, "filter");
        byte[] bytes = filter.getBytes(StandardCharsets.UTF_8);
        socket.setSubscriptionBytes(bytes, 0, bytes.length, false);
    }

    void unsetSubscription(byte[] filter) {
        Objects.requireNonNull(filter, "filter");
        socket.setSubscriptionBytes(filter, 0, filter.length, false);
    }

    private static SubscriptionEvent subscriptionEventFromNative(
        RecvScratch scratch) {
        int topicLength = NativeSocketRuntime.normalizeTopicLength(
            scratch.topicOut,
            scratch.topicLenOut.get(ValueLayout.JAVA_LONG, 0));
        String filter = decodeTopicString(scratch.topicOut,
            topicLength);
        return ContractAccess.subscriptionEvent(Optional.ofNullable(
            NativeRoutingIds.read(scratch.routingIdOut)),
            filter, scratch.subscribedOut.get(ValueLayout.JAVA_INT, 0) != 0);
    }

    private static void resetSubscriptionScratch(RecvScratch scratch) {
        scratch.routingIdOut.set(ValueLayout.JAVA_BYTE,
            NativeLayouts.ROUTING_ID_SIZE_OFFSET,
            (byte) 0);
        scratch.subscribedOut.set(ValueLayout.JAVA_INT, 0, 0);
    }

}
