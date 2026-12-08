/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.runtime.sockets;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendResult;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.runtime.nativeapi.InternalAccess;
import systems.zlink.runtime.nativeapi.Native;
import systems.zlink.runtime.nativeapi.NativeLayouts;
import systems.zlink.runtime.nativeapi.NativeMessage;
import systems.zlink.runtime.nativeapi.NativeRoutingIds;
import systems.zlink.runtime.nativeapi.NativeSubmitErrors;
import systems.zlink.runtime.nativeapi.SendScratch;

import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

final class SocketSendPlane {
    private final NativeSocketRuntime socket;
    private final ThreadLocal<SendScratch> sendScratch =
        ThreadLocal.withInitial(SendScratch::new);

    SocketSendPlane(NativeSocketRuntime socket) {
        this.socket = socket;
    }

    void sendMessageFrame(RoutingId routingId, Message message, SendFlag flag) {
        MemorySegment handle = socket.socketCore().submitHandle();
        Objects.requireNonNull(routingId, "routingId");
        Objects.requireNonNull(message, "message");
        Objects.requireNonNull(flag, "flag");
        ensureBlockingSendAllowed(flag);
        WholeSubmitter submitter = sendSubmitter(handle, routingId, flag.getValue());
        PartAttempt attempt = isDontWait(flag)
            ? submitTrackedNoWait(submitter, message)
            : submitSingleAttempt(submitter, message);
        requireSuccess(attempt);
    }

    SendResult sendMessageFrameNoWaitResult(RoutingId routingId,
                                             Message message) {
        MemorySegment handle = socket.socketCore().submitHandle();
        Objects.requireNonNull(routingId, "routingId");
        Objects.requireNonNull(message, "message");
        return sendResult(submitTrackedNoWait(
            sendSubmitter(handle, routingId, SendFlag.DONTWAIT.getValue()), message));
    }

    boolean send(byte[] routingIdBytes, Message part, SendFlag flags) {
        MemorySegment handle = socket.socketCore().submitHandle();
        Objects.requireNonNull(routingIdBytes, "routingIdBytes");
        Objects.requireNonNull(part, "part");
        Objects.requireNonNull(flags, "flags");
        ensureBlockingSendAllowed(flags);
        RoutingId target = RoutingId.from(routingIdBytes);
        PartAttempt attempt = isDontWait(flags)
            ? submitTrackedNoWait(
                sendSubmitter(handle, target, flags.getValue()), part)
            : submitSingleAttempt(sendSubmitter(handle, target, flags.getValue()),
                part);
        if (attempt.result() == SubmitResult.OK.value()) {
            return true;
        }
        if (isDontWait(flags)
                && attempt.result() == SubmitResult.BACKPRESSURED.value()
                && NativeSubmitErrors.isBackpressured(attempt.errno())) {
            return false;
        }
        throwFailure(attempt);
        return false;
    }

    void send(int rid, Message part, SendFlag flags) {
        MemorySegment handle = socket.socketCore().submitHandle();
        Objects.requireNonNull(part, "part");
        Objects.requireNonNull(flags, "flags");
        ensureBlockingSendAllowed(flags);
        RoutingId target = RoutingId.from(Integer.toUnsignedLong(rid));
        WholeSubmitter submitter = sendSubmitter(handle, target, flags.getValue());
        PartAttempt attempt = isDontWait(flags)
            ? submitTrackedNoWait(submitter, part)
            : submitSingleAttempt(submitter, part);
        requireSuccess(attempt);
    }

    int send(int rid, MemorySegment payload, int length, int sendFlags) {
        Objects.requireNonNull(payload, "payload");
        return sendCopied(rid, payload, length, sendFlags);
    }

    int sendCopied(int rid, MemorySegment payload, int length, int sendFlags) {
        Objects.requireNonNull(payload, "payload");
        MemorySegment handle = socket.socketCore().submitHandle();
        SendFlag flag = SendFlag.fromValue(sendFlags);
        ensureBlockingSendAllowed(flag);
        SendScratch scratch = sendScratch.get();
        MemorySegment nativeMsg = scratch.nativeMsg;
        int rc = NativeMessage.messageInitSize(nativeMsg, length);
        if (rc != 0) {
            throw new systems.zlink.contracts.errors.ZlinkConfigException(
                systems.zlink.contracts.errors.ConfigResult.fromValue(rc), Native.errno());
        }
        if (length > 0) {
            MemorySegment.copy(payload, 0,
                NativeMessage.messageData(nativeMsg),
                0, length);
        }
        boolean[] submitted = {false};
        try {
            RoutingId target = RoutingId.from(Integer.toUnsignedLong(rid));
            MemorySegment nativeTarget = nativeRoutingId(scratch, target);
            PartAttempt attempt;
            if (isDontWait(flag)) {
                CompletionOwner.NoWaitAttempt tracked =
                    socket.completionOwner().trackNoWaitSend(
                        (context, idOut) -> {
                            submitted[0] = true;
                            return Native.sendRidNoWaitCritical(
                                handle, nativeTarget, nativeMsg, 1L,
                                flag.getValue(), context, idOut);
                        });
                attempt = new PartAttempt(tracked.result(), tracked.errno());
            } else {
                submitted[0] = true;
                int result = Native.sendRid(handle, nativeTarget,
                    nativeMsg, 1L, flag.getValue(), MemorySegment.NULL,
                    MemorySegment.NULL);
                int errno = result == SubmitResult.OK.value()
                    ? 0 : Native.errno();
                attempt = new PartAttempt(result, errno);
            }
            requireSuccess(attempt);
        } finally {
            if (!submitted[0]) {
                try {
                    NativeMessage.messageClose(nativeMsg);
                } catch (RuntimeException ignored) {
                }
            }
        }
        return length;
    }

    void publishMessageFrame(String topicId, Message message, SendFlag flags) {
        MemorySegment handle = socket.socketCore().submitHandle();
        Objects.requireNonNull(topicId, "topicId");
        Objects.requireNonNull(message, "message");
        Objects.requireNonNull(flags, "flags");
        ensureBlockingSendAllowed(flags);
        requireSuccess(submitSingleAttempt(
            publishSubmitter(handle, topicId, flags.getValue()), message));
    }

    SendResult publishMessageFrameNoWaitResult(String topicId,
                                                Message message) {
        MemorySegment handle = socket.socketCore().submitHandle();
        Objects.requireNonNull(topicId, "topicId");
        Objects.requireNonNull(message, "message");
        return sendResult(submitSingleAttempt(publishSubmitter(handle, topicId,
            SendFlag.DONTWAIT.getValue()), message));
    }

    void sendMessageFrame(Message message, SendFlag flag) {
        MemorySegment handle = socket.socketCore().submitHandle();
        Objects.requireNonNull(message, "message");
        Objects.requireNonNull(flag, "flag");
        ensureBlockingSendAllowed(flag);
        WholeSubmitter submitter = sendSubmitter(handle, null, flag.getValue());
        PartAttempt attempt = isDontWait(flag)
            ? submitTrackedNoWait(submitter, message)
            : submitSingleAttempt(submitter, message);
        requireSuccess(attempt);
    }

    boolean sendMessageFrameNoWaitResult(Message message, SendFlag flag) {
        MemorySegment handle = socket.socketCore().submitHandle();
        Objects.requireNonNull(message, "message");
        Objects.requireNonNull(flag, "flag");
        WholeSubmitter submitter = sendSubmitter(handle, null, flag.getValue());
        PartAttempt attempt = isDontWait(flag)
            ? submitTrackedNoWait(submitter, message)
            : submitSingleAttempt(submitter, message);
        if (attempt.result() == SubmitResult.OK.value()) {
            return true;
        }
        if (isDontWait(flag)
                && attempt.result() == SubmitResult.BACKPRESSURED.value()
                && NativeSubmitErrors.isBackpressured(attempt.errno())) {
            return false;
        }
        throwFailure(attempt);
        return false;
    }

    SendResult sendMessageFrameNoWaitResult(Message message) {
        MemorySegment handle = socket.socketCore().submitHandle();
        Objects.requireNonNull(message, "message");
        return sendResult(submitTrackedNoWait(
            sendSubmitter(handle, null, SendFlag.DONTWAIT.getValue()), message));
    }

    void sendParts(RoutingId routingId, List<Message> parts,
                   SendFlag flags, boolean nonBlocking) {
        // Multipart sends keep the local IllegalStateException on a closed socket (unchanged public behavior).
        MemorySegment handle = socket.socketCore().ensureOpen();
        validateParts(parts);
        ensureBlockingSendAllowed(flags);
        WholeSubmitter submitter = sendSubmitter(handle, routingId, flags.getValue());
        PartAttempt attempt = isDontWait(flags)
            ? submitTrackedNoWait(submitter, parts)
            : submitPartsAttempt(submitter, parts);
        requireSuccess(attempt);
    }

    SendResult sendNoWaitPartsResult(RoutingId routingId,
                                     List<Message> parts) {
        MemorySegment handle = socket.socketCore().ensureOpen();
        validateParts(parts);
        return sendResult(submitTrackedNoWait(
            sendSubmitter(handle, routingId, SendFlag.DONTWAIT.getValue()), parts));
    }

    void publishParts(String topicId, List<Message> parts,
                      SendFlag flags) {
        MemorySegment handle = socket.socketCore().submitHandle();
        validateParts(parts);
        ensureBlockingSendAllowed(flags);
        requireSuccess(submitPartsAttempt(
            publishSubmitter(handle, topicId, flags.getValue()), parts));
    }

    SendResult publishNoWaitPartsResult(String topicId,
                                        List<Message> parts) {
        MemorySegment handle = socket.socketCore().submitHandle();
        validateParts(parts);
        return sendResult(submitPartsAttempt(publishSubmitter(handle, topicId,
            SendFlag.DONTWAIT.getValue()), parts));
    }

    private WholeSubmitter sendSubmitter(MemorySegment handle, RoutingId routingId,
                                         int flags) {
        SendScratch scratch = sendScratch.get();
        MemorySegment nativeRoutingId = routingId == null
            ? MemorySegment.NULL : nativeRoutingId(scratch, routingId);
        boolean critical = (flags & SendFlag.DONTWAIT.getValue()) != 0;
        if (nativeRoutingId.address() == 0L) {
            return (parts, count, context, idOut) -> critical
                ? Native.sendNoWaitCritical(handle, parts, count,
                    flags, context, idOut)
                : Native.send(handle, parts, count, flags, context,
                    idOut);
        }
        return (parts, count, context, idOut) -> critical
            ? Native.sendRidNoWaitCritical(handle, nativeRoutingId,
                parts, count, flags, context, idOut)
            : Native.sendRid(handle, nativeRoutingId, parts, count,
                flags, context, idOut);
    }

    private WholeSubmitter publishSubmitter(MemorySegment handle, String topicId,
                                            int flags) {
        MemorySegment nativeTopic = nativeTopic(sendScratch.get(), topicId);
        boolean critical = (flags & SendFlag.DONTWAIT.getValue()) != 0;
        return (parts, count, context, idOut) -> critical
            ? Native.publishNoWaitCritical(handle, nativeTopic,
                parts, count, flags)
            : Native.publish(handle, nativeTopic, parts, count,
                flags);
    }

    private PartAttempt submitSingleAttempt(WholeSubmitter submitter,
                                            Message message) {
        int result = submitter.submit(
            InternalAccess.messageNativeHandle(message), 1L,
            MemorySegment.NULL, MemorySegment.NULL);
        int errno = result == SubmitResult.OK.value() ? 0 : Native.errno();
        InternalAccess.messageMarkTransferred(message);
        return new PartAttempt(result, errno);
    }

    private PartAttempt submitPartsAttempt(WholeSubmitter submitter,
                                           List<Message> parts) {
        SendScratch scratch = sendScratch.get();
        MemorySegment nativeParts = scratch.parts(parts.size());
        long partSize = NativeLayouts.MESSAGE_LAYOUT.byteSize();
        int moved = 0;
        boolean submitted = false;
        try {
            for (; moved < parts.size(); moved++) {
                InternalAccess.messageMoveTo(parts.get(moved),
                    nativeParts.asSlice(partSize * moved, partSize));
            }
            submitted = true;
            int result = submitter.submit(nativeParts, parts.size(),
                MemorySegment.NULL, MemorySegment.NULL);
            int errno = result == SubmitResult.OK.value() ? 0 : Native.errno();
            return new PartAttempt(result, errno);
        } finally {
            if (!submitted && moved > 0) {
                restoreMovedParts(parts, nativeParts, partSize, moved);
            }
        }
    }

    private PartAttempt submitTrackedNoWait(WholeSubmitter submitter,
                                            Message message) {
        CompletionOwner.NoWaitAttempt attempt =
            socket.completionOwner().trackNoWaitSend(
                (context, idOut) -> {
                    int result = submitter.submit(
                        InternalAccess.messageNativeHandle(message), 1L,
                        context, idOut);
                    InternalAccess.messageMarkTransferred(message);
                    return result;
                });
        return new PartAttempt(attempt.result(), attempt.errno());
    }

    private PartAttempt submitTrackedNoWait(WholeSubmitter submitter,
                                            List<Message> parts) {
        SendScratch scratch = sendScratch.get();
        MemorySegment nativeParts = scratch.parts(parts.size());
        long partSize = NativeLayouts.MESSAGE_LAYOUT.byteSize();
        int moved = 0;
        boolean[] nativeCalled = {false};
        try {
            for (; moved < parts.size(); moved++) {
                InternalAccess.messageMoveTo(parts.get(moved),
                    nativeParts.asSlice(partSize * moved, partSize));
            }
            CompletionOwner.NoWaitAttempt attempt =
                socket.completionOwner().trackNoWaitSend(
                    (context, idOut) -> {
                        nativeCalled[0] = true;
                        return submitter.submit(nativeParts, parts.size(),
                            context, idOut);
                    });
            return new PartAttempt(attempt.result(), attempt.errno());
        } finally {
            if (!nativeCalled[0] && moved > 0) {
                restoreMovedParts(parts, nativeParts, partSize, moved);
            }
        }
    }

    private static void restoreMovedParts(List<Message> parts,
                                          MemorySegment nativeParts,
                                          long partSize, int moved) {
        try {
            for (int i = moved - 1; i >= 0; i--) {
                Message part = parts.get(i);
                InternalAccess.messageRestoreFromNative(part,
                    nativeParts.asSlice(partSize * i, partSize), part.more(),
                    null);
            }
        } finally {
            NativeMessage.multipartClose(nativeParts, moved);
        }
    }

    private static SendResult sendResult(PartAttempt attempt) {
        if (attempt.result() == SubmitResult.OK.value()) {
            return SendResult.SENT;
        }
        ZlinkSubmitException failure = NativeSubmitErrors.submitException(
            attempt.result(), attempt.errno());
        return switch (failure.getResult()) {
            case BACKPRESSURED -> SendResult.BACKPRESSURED;
            case NOT_CONNECTED -> SendResult.NOT_READY;
            default -> throw failure;
        };
    }

    private static void requireSuccess(PartAttempt attempt) {
        if (attempt.result() != SubmitResult.OK.value()) {
            throwFailure(attempt);
        }
    }

    private static void throwFailure(PartAttempt attempt) {
        throw NativeSubmitErrors.submitException(attempt.result(),
            attempt.errno());
    }

    private static boolean isDontWait(SendFlag flag) {
        return (flag.getValue() & SendFlag.DONTWAIT.getValue()) != 0;
    }

    private static void validateParts(List<Message> parts) {
        Objects.requireNonNull(parts, "parts");
        if (parts.isEmpty()) {
            throw new IllegalArgumentException("parts must not be empty");
        }
        for (int i = 0; i < parts.size(); i++) {
            if (parts.get(i) == null) {
                throw new IllegalArgumentException(
                    "parts[" + i + "] is null");
            }
        }
    }

    private static void ensureBlockingSendAllowed(SendFlag flags) {
        Objects.requireNonNull(flags, "flags");
        if (InternalAccess.inCallback()
            && (flags.getValue() & SendFlag.DONTWAIT.getValue()) == 0) {
            throw new IllegalStateException(
                "blocking send is not supported from callback context; use SendFlag.DONTWAIT");
        }
    }

    private static MemorySegment nativeRoutingId(SendScratch scratch,
                                                  RoutingId routingId) {
        MemorySegment nativeRid = scratch.nativeRoutingId;
        if (scratch.lastRoutingId != routingId) {
            NativeRoutingIds.write(nativeRid, routingId);
            scratch.lastRoutingId = routingId;
        }
        return nativeRid;
    }

    private static MemorySegment nativeTopic(SendScratch scratch,
                                             String topicId) {
        if (topicId.equals(scratch.lastTopicId)) {
            return scratch.lastNativeTopic;
        }
        MemorySegment nativeTopic = scratch.arena.allocateFrom(topicId,
            StandardCharsets.UTF_8);
        scratch.lastTopicId = topicId;
        scratch.lastNativeTopic = nativeTopic;
        return nativeTopic;
    }

    @FunctionalInterface
    private interface WholeSubmitter {
        int submit(MemorySegment parts, long partCount,
                   MemorySegment userContext,
                   MemorySegment completionIdOut);
    }

    private record PartAttempt(int result, int errno) {
    }
}
