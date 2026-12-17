/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.contracts.messaging;

import io.netty.buffer.ByteBuf;

import systems.zlink.contracts.errors.ConfigResult;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.internal.ContractAccess;
import systems.zlink.internal.NativeErrorCodes;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Owns one native zlink frame and exposes canonical copy factories for Java
 * payload inputs.
 *
 * <p>{@code copyOf*} always copies into message-owned storage. Java does not
 * expose borrowed payload wrappers because native queue lifetime is not safely
 * bounded by Java object reachability.
 *
 * <p>After a send consumes ownership or {@link #close()} releases ownership,
 * reads of the payload return empty data and size zero, and submitting the
 * message fails with {@link SubmitResult#INVALID_HANDLE}. Receive paths may
 * reuse a wrapper after its owning receive result releases it. That release
 * ends the lifetime of all references to the wrapper.
 */
public final class Message implements AutoCloseable {
    private static final ContractAccess.NativeMessageAccess NATIVE_ACCESS;

    private final NativeMessageSlot ownedMsgSlot;
    private final Object msg;
    private final boolean wrapperPoolEligible;
    private final long wrapperPoolOwnerThreadId;
    private boolean valid;
    private boolean closed;
    private boolean recvArmed;
    private boolean more;
    private int cachedSize;
    private Object cachedPayload;
    // `dataBuffer()` is often read more than once by codecs and framework
    // handlers. Keep one base view for the currently owned native frame; the
    // cache is cleared whenever ownership or the native payload changes.
    private ByteBuffer cachedReadOnlyDataBuffer;
    static {
        ContractAccess.register(new ContractAccess.MessageAccess() {
            @Override
            public Object dataSegment(Message message) {
                return message.dataSegment();
            }

            @Override
            public Object dataSegment(Message message, int knownSize) {
                return message.dataSegment(knownSize);
            }

            @Override
            public void copyTo(Message message, Object destination) {
                message.copyTo(destination);
            }

            @Override
            public void moveTo(Message message, Object destination) {
                message.moveTo(destination);
            }

            @Override
            public Object nativeHandle(Message message) {
                return message.nativeHandle();
            }

            @Override
            public void setMore(Message message, boolean more) {
                message.setMore(more);
            }

            @Override
            public boolean more(Message message) {
                return message.more();
            }

            @Override
            public void finishReceive(Message message, boolean more) {
                message.finishReceive(more);
            }

            @Override
            public void transferTo(Message message, Object destination) {
                message.requireSubmittable();
                message.transferTo(destination);
            }

            @Override
            public void restoreFromNative(Message message, Object source,
                                          boolean moreFlag) {
                message.restoreFromNative(source, moreFlag);
            }

            @Override
            public void markTransferred(Message message) {
                message.markTransferred();
            }

            @Override
            public int moveInto(Message source, Message target,
                                boolean moreFlag) {
                return source.moveInto(target, moreFlag);
            }

            @Override
            public Message sharedCopyOf(Message message) {
                message.requireValidNativeOwnership();
                return message.copyShared();
            }

            @Override
            public Message adoptVectorPart(Object source, boolean more, boolean pooled) {
                return Message.adoptVectorPart(source, more, pooled);
            }

            @Override
            public void resetReusable(Message message) {
                message.resetForReuse();
            }

            @Override
            public Message adoptOwnedNative(Object nativeMsg) {
                return Message.adoptOwnedNative(nativeMsg);
            }

            @Override
            public Message fromSegment(Object segment, long offset,
                                       long length) {
                return Message.from(segment, offset, length);
            }

            @Override
            public boolean isReusable(Message message) {
                return message.isReusable();
            }

            @Override
            public Message acquireReceive() {
                return Message.acquireReceive();
            }

        });
        // HOT PATH: receive wrappers call init, size, data, and close for
        // every frame. Resolve the native bridge once after registration,
        // rather than doing a volatile ContractAccess lookup per operation.
        NATIVE_ACCESS = ContractAccess.nativeMessageAccessForRuntime();
    }

    private Message(Object adoptedMsg) {
        this.ownedMsgSlot = null;
        this.msg = Objects.requireNonNull(adoptedMsg, "adoptedMsg");
        this.wrapperPoolEligible = false;
        this.wrapperPoolOwnerThreadId = 0L;
        this.valid = true;
        this.closed = false;
        this.recvArmed = false;
        this.more = false;
        cachePayload((int) ContractAccess.nativeMessageSize(adoptedMsg));
    }

    private Message(NativeMessageSlot ownedMsgSlot) {
        this(ownedMsgSlot, false);
    }

    private Message(NativeMessageSlot ownedMsgSlot,
                    boolean wrapperPoolEligible) {
        this.ownedMsgSlot = Objects.requireNonNull(ownedMsgSlot,
            "ownedMsgSlot");
        this.msg = ownedMsgSlot.handle;
        this.wrapperPoolEligible = wrapperPoolEligible;
        this.wrapperPoolOwnerThreadId = wrapperPoolEligible
            ? Thread.currentThread().threadId() : 0L;
        this.valid = false;
        this.closed = false;
        this.recvArmed = false;
        this.more = false;
        this.cachedSize = 0;
        this.cachedPayload = null;
    }

    private Message(boolean raw) {
        this(allocateOwnedMsgSlot());
    }

    private static Message acquireReceiveWrapper() {
        Message message = MessageWrapperPool.acquire();
        if (message == null) {
            return new Message(allocateOwnedMsgSlot(), true);
        }
        message.closed = false;
        return message;
    }

    private static Message acquireReceive() {
        Message message = acquireReceiveWrapper();
        int rc = NATIVE_ACCESS.init(message.msg);
        if (rc != 0) {
            int errno = ContractAccess.nativeErrno();
            message.retireWrapperSlot();
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), errno);
        }
        message.valid = true;
        message.recvArmed = true;
        message.more = false;
        message.clearPayloadCache();
        return message;
    }

    private static Message adoptVectorPart(Object source, boolean more, boolean pooled) {
        Message target = pooled ? acquireReceiveWrapper() : new Message(true);
        boolean success = false;
        try {
            // The target owns raw header storage. Core adopts into it and
            // resets the source before the receive vector is reused.
            int rc = NATIVE_ACCESS.adopt(target.msg, source);
            if (rc != ConfigResult.OK.value()) {
                throw new ZlinkConfigException(ConfigResult.fromValue(rc), ContractAccess.nativeErrno());
            }
            target.finishReceive(more);
            success = true;
            return target;
        } finally {
            if (!success) {
                target.close();
            }
        }
    }

    public Message() {
        this(true);
        int rc = ContractAccess.nativeMessageInit(msg);
        if (rc != 0) {
            int errno = ContractAccess.nativeErrno();
            releaseOwnedResources();
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), errno);
        }
        valid = true;
        recvArmed = true;
        more = false;
        clearPayloadCache();
    }

    public Message(int size) {
        this(true);
        if (size < 0)
            throw new IllegalArgumentException("size must be >= 0");
        int rc = ContractAccess.nativeMessageInitSize(msg, size);
        if (rc != 0) {
            int errno = ContractAccess.nativeErrno();
            releaseOwnedResources();
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), errno);
        }
        valid = true;
        recvArmed = false;
        more = false;
        cachePayload(size);
    }

    public static Message allocate(int size) {
        return new Message(size);
    }

    /** Copies the full byte array into a new message-owned frame. */
    public static Message from(byte[] data) {
        return from(data, 0, data.length);
    }

    /** Copies the selected byte array range into a new message-owned frame. */
    public static Message from(byte[] data, int offset, int length) {
        Objects.requireNonNull(data, "data");
        validateRange(data.length, offset, length, "data");
        return fromValidatedArray(data, offset, length);
    }

    private static Message fromValidatedArray(byte[] data, int offset,
                                              int length) {
        Message msg = new Message(length);
        if (length > 0) {
            NATIVE_ACCESS.copyFromArray(data, offset, msg.payload(), 0,
                length);
        }
        return msg;
    }

    /** Copies the full source message into a new message-owned frame. */
    public static Message from(Message source) {
        Objects.requireNonNull(source, "source");
        int size = source.size();
        Message msg = new Message(size);
        if (size > 0) {
            NATIVE_ACCESS.copyFromSegment(source.payload(), 0,
                msg.payload(), 0, size);
        }
        msg.more = source.more;
        return msg;
    }

    /**
     * Returns a new message sharing this message's native payload, or a new
     * empty message if this message was consumed or closed.
     */
    public Message copy() {
        return valid() ? copyShared() : new Message();
    }

    /** Returns a new message holding an independent copy of this payload. */
    @Override
    public Message clone() {
        return from(this);
    }

    /**
     * Moves this message's native payload into {@code dest}, replacing its
     * previous payload and leaving this message empty.
     */
    public void move(Message dest) {
        Objects.requireNonNull(dest, "dest");
        requireValidNativeOwnership();
        dest.requireValidNativeOwnership();

        boolean moreFlag = more;
        int size = cachedSize;
        int rc = ContractAccess.nativeMessageMove(dest.msg, msg);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), ContractAccess.nativeErrno());

        dest.valid = true;
        dest.recvArmed = false;
        dest.more = moreFlag;
        if (size > 0) {
            dest.cachePayload(size);
        } else {
            dest.clearPayloadCache();
        }
        valid = true;
        recvArmed = false;
        more = false;
        clearPayloadCache();
    }

    /** Moves this message into a new owned message instance. */
    Message move() {
        requireValidNativeOwnership();
        Message target = new Message(true);
        boolean moreFlag = more;
        int size = cachedSize;
        transferTo(target.msg);
        target.valid = true;
        target.recvArmed = false;
        target.more = moreFlag;
        if (size > 0) {
            target.cachePayload(size);
        } else {
            target.clearPayloadCache();
        }
        return target;
    }

    /** Encodes the string as UTF-8 and copies it into a new frame. */
    public static Message from(String value) {
        Objects.requireNonNull(value, "value");
        return from(value.getBytes(StandardCharsets.UTF_8));
    }

    private Message copyShared() {
        Message msg = new Message(true);
        int rc = ContractAccess.nativeMessageInit(msg.msg);
        if (rc != 0) {
            int errno = ContractAccess.nativeErrno();
            ZlinkConfigException failure = new ZlinkConfigException(ConfigResult.fromValue(rc), errno);
            try {
                msg.releaseOwnedResources();
            } catch (RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
        msg.valid = true;
        rc = ContractAccess.nativeMessageCopy(msg.msg, this.msg);
        if (rc != 0) {
            int errno = ContractAccess.nativeErrno();
            ZlinkConfigException failure = new ZlinkConfigException(ConfigResult.fromValue(rc), errno);
            try {
                msg.close();
            } catch (RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
        msg.recvArmed = false;
        msg.more = more;
        msg.cachePayload(cachedSize);
        return msg;
    }

    /** Copies the remaining bytes from the buffer without mutating its cursor. */
    public static Message from(ByteBuffer data) {
        Objects.requireNonNull(data, "data");
        int length = data.remaining();
        Message msg = new Message(length);
        if (length > 0) {
            ByteBuffer src = data.slice();
            ContractAccess.nativeMessageCopyFromBuffer(src,
                msg.dataSegment(length), 0, length);
        }
        return msg;
    }

    /** Copies the readable bytes from a Netty buffer without mutating its cursor. */
    public static Message from(ByteBuf data) {
        Objects.requireNonNull(data, "data");
        int length = data.readableBytes();
        if (length <= 0) {
            return new Message(0);
        }
        int readerIndex = data.readerIndex();
        Message msg = new Message(length);
        if (data.hasMemoryAddress()) {
            NATIVE_ACCESS.copyFromSegment(NATIVE_ACCESS.segmentFromAddress(
                data.memoryAddress() + readerIndex, length), 0,
                msg.payload(), 0, length);
            return msg;
        }
        if (data.hasArray()) {
            NATIVE_ACCESS.copyFromArray(data.array(),
                data.arrayOffset() + readerIndex, msg.payload(), 0, length);
            return msg;
        }
        try {
            ByteBuffer source = data.nioBufferCount() == 1
                ? data.internalNioBuffer(readerIndex, length)
                : data.nioBuffer(readerIndex, length);
            ContractAccess.nativeMessageCopyFromBuffer(source,
                msg.dataSegment(length), 0, length);
            return msg;
        } catch (UnsupportedOperationException ex) {
            byte[] tmp = new byte[length];
            data.getBytes(readerIndex, tmp);
            NATIVE_ACCESS.copyFromArray(tmp, 0, msg.payload(), 0, length);
            return msg;
        }
    }

    /** Copies the selected memory segment range into a new message-owned frame. */
    static Message from(Object data, long offset, long length) {
        Objects.requireNonNull(data, "data");
        validateRange(Long.MAX_VALUE, offset, length, "data");
        if (length > Integer.MAX_VALUE)
            throw new IllegalArgumentException("length too large: " + length);
        Message msg = new Message((int) length);
        if (length > 0) {
            ContractAccess.nativeMessageCopyFromSegment(data, offset,
                msg.dataSegment((int) length), 0, length);
        }
        return msg;
    }

    public int size() {
        return valid() ? cachedSize : 0;
    }

    public boolean more() {
        return more;
    }

    public int refCount() {
        return valid() ? ContractAccess.nativeMessageRefCount(msg) : 0;
    }

    Object dataSegment() {
        return valid() && cachedSize > 0
            ? payload()
            : ContractAccess.nativeMessageHandleFromAddress(0L);
    }

    Object dataSegment(int knownSize) {
        if (!valid() || knownSize <= 0 || cachedSize <= 0)
            return ContractAccess.nativeMessageHandleFromAddress(0L);
        return NATIVE_ACCESS.slice(payload(), 0, knownSize);
    }

    Object nativeHandle() {
        requireSubmittable();
        return msg;
    }

    public int readIntLe(int offset) {
        int size = size();
        validateRange(size, offset, Integer.BYTES, "offset");
        return readIntLeUnchecked(offset);
    }

    public int readIntBe(int offset) {
        int size = size();
        validateRange(size, offset, Integer.BYTES, "offset");
        return NATIVE_ACCESS.readIntBe(payload(), offset);
    }

    public byte readByte(int offset) {
        int size = size();
        validateRange(size, offset, 1, "offset");
        return NATIVE_ACCESS.readByte(payload(), offset);
    }

    short readShortBe(int offset) {
        int size = size();
        validateRange(size, offset, Short.BYTES, "offset");
        return NATIVE_ACCESS.readShortBe(payload(), offset);
    }

    public boolean contentEquals(byte[] expected) {
        Objects.requireNonNull(expected, "expected");
        int size = size();
        if (size != expected.length)
            return false;
        return size == 0 || NATIVE_ACCESS.contentEquals(payload(), expected);
    }

    public long readLongLe(int offset) {
        int size = size();
        validateRange(size, offset, Long.BYTES, "offset");
        return readLongLeUnchecked(offset);
    }

    private int readIntLeUnchecked(int offset) {
        return NATIVE_ACCESS.readIntLe(payload(), offset);
    }

    private long readLongLeUnchecked(int offset) {
        return NATIVE_ACCESS.readLongLe(payload(), offset);
    }

    public ByteBuffer dataBuffer() {
        if (!valid() || cachedSize == 0)
            return ByteBuffer.allocate(0).asReadOnlyBuffer();
        ByteBuffer base = cachedReadOnlyDataBuffer;
        if (base == null) {
            base = ContractAccess.nativeMessageAsReadOnlyBuffer(
                dataSegment(cachedSize));
            cachedReadOnlyDataBuffer = base;
        }
        // A duplicate preserves the public method's independent cursor
        // semantics while avoiding a new FFM MemorySegment-to-ByteBuffer view
        // for every read of the same message frame.
        return base.duplicate();
    }

    public ByteBuffer mutableDataBuffer() {
        Object seg = dataSegment(cachedSize);
        if (ContractAccess.nativeMessageAddress(seg) == 0)
            return ByteBuffer.allocate(0);
        return ContractAccess.nativeMessageAsMutableBuffer(seg);
    }

    public byte[] toByteArray() {
        return data();
    }

    public String toUtf8String() {
        return new String(data(), StandardCharsets.UTF_8);
    }

    public boolean empty() {
        return size() == 0;
    }

    public boolean isEmpty() {
        return empty();
    }

    boolean valid() {
        return valid && !closed;
    }

    public byte[] data() {
        int size = size();
        if (size <= 0)
            return new byte[0];
        byte[] out = new byte[size];
        NATIVE_ACCESS.copyToArray(payload(), 0, out, 0, size);
        return out;
    }

    public int copyTo(byte[] destination) {
        return copyTo(destination, 0);
    }

    public int copyTo(byte[] destination, int offset) {
        Objects.requireNonNull(destination, "destination");
        int size = size();
        validateRange(destination.length, offset, size, "destination");
        if (size == 0)
            return 0;
        NATIVE_ACCESS.copyToArray(payload(), 0, destination, offset, size);
        return size;
    }

    public int copyTo(byte[] destination, int sourceOffset, int destinationOffset,
                      int length) {
        Objects.requireNonNull(destination, "destination");
        int size = size();
        validateRange(size, sourceOffset, length, "source");
        validateRange(destination.length, destinationOffset, length, "destination");
        if (length == 0)
            return 0;
        NATIVE_ACCESS.copyToArray(payload(), sourceOffset, destination,
            destinationOffset, length);
        return length;
    }

    public int copyTo(ByteBuffer destination) {
        Objects.requireNonNull(destination, "destination");
        int size = size();
        if (destination.remaining() < size)
            throw new IllegalArgumentException("destination buffer too small");
        if (size == 0)
            return 0;
        ContractAccess.nativeMessageCopyToBuffer(dataSegment(), 0, destination, size);
        destination.position(destination.position() + size);
        return size;
    }

    public int copyTo(ByteBuf destination) {
        Objects.requireNonNull(destination, "destination");
        int size = size();
        if (destination.writableBytes() < size)
            throw new IllegalArgumentException("destination buffer too small");
        if (size == 0)
            return 0;
        if (destination.hasMemoryAddress()) {
            int writerIndex = destination.writerIndex();
            NATIVE_ACCESS.copyFromSegment(payload(), 0,
                NATIVE_ACCESS.segmentFromAddress(
                    destination.memoryAddress() + writerIndex, size), 0, size);
            destination.writerIndex(writerIndex + size);
            return size;
        }
        destination.writeBytes(dataBuffer());
        return size;
    }

    public boolean tryCopyTo(ByteBuffer destination) {
        Objects.requireNonNull(destination, "destination");
        int size = size();
        if (destination.remaining() < size)
            return false;
        copyTo(destination);
        return true;
    }

    public boolean tryCopyTo(ByteBuf destination) {
        Objects.requireNonNull(destination, "destination");
        if (destination.writableBytes() < size())
            return false;
        copyTo(destination);
        return true;
    }

    /**
     * Reinitializes this reusable message with a new owned frame of {@code size}
     * bytes.
     *
     * <p>Sending a message transfers its native frame to the socket. Call this
     * method before filling and sending the same {@code Message} instance again.
     */
    void reset(int size) {
        if (ownedMsgSlot == null)
            throw new IllegalStateException("message is not reusable");
        if (size < 0)
            throw new IllegalArgumentException("size must be >= 0");
        if (closed)
            throw new IllegalStateException("message is closed");
        if (valid) {
            int closeRc = ContractAccess.nativeMessageClose(msg);
            if (closeRc != 0)
                throw new ZlinkConfigException(ConfigResult.fromValue(closeRc), ContractAccess.nativeErrno());
            valid = false;
        }
        int rc = size == 0 ? ContractAccess.nativeMessageInit(msg)
            : ContractAccess.nativeMessageInitSize(msg, size);
        if (rc != 0) {
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), ContractAccess.nativeErrno());
        }
        valid = true;
        recvArmed = false;
        more = false;
        if (size == 0) {
            clearPayloadCache();
        } else {
            cachePayload(size);
        }
    }

    public void writeByte(int offset, byte value) {
        int size = size();
        validateRange(size, offset, 1, "offset");
        NATIVE_ACCESS.writeByte(payload(), offset, value);
    }

    public void fill(byte value) {
        fill(value, 0, size());
    }

    public void fill(byte value, int offset, int length) {
        int size = size();
        validateRange(size, offset, length, "offset");
        if (length == 0)
            return;
        NATIVE_ACCESS.fill(payload(), offset, length, value);
    }

    public void writeIntLe(int offset, int value) {
        int size = size();
        validateRange(size, offset, Integer.BYTES, "offset");
        NATIVE_ACCESS.writeIntLe(payload(), offset, value);
    }

    public void writeLongLe(int offset, long value) {
        int size = size();
        validateRange(size, offset, Long.BYTES, "offset");
        NATIVE_ACCESS.writeLongLe(payload(), offset, value);
    }

    public void writeShortBe(int offset, short value) {
        int size = size();
        validateRange(size, offset, Short.BYTES, "offset");
        NATIVE_ACCESS.writeShortBe(payload(), offset, value);
    }

    public void writeIntBe(int offset, int value) {
        int size = size();
        validateRange(size, offset, Integer.BYTES, "offset");
        NATIVE_ACCESS.writeIntBe(payload(), offset, value);
    }

    public int copyFrom(byte[] source, int sourceOffset, int destinationOffset,
                        int length) {
        Objects.requireNonNull(source, "source");
        validateRange(source.length, sourceOffset, length, "source");
        int size = size();
        validateRange(size, destinationOffset, length, "destination");
        if (length == 0)
            return 0;
        NATIVE_ACCESS.copyFromArray(source, sourceOffset,
            payload(), destinationOffset, length);
        return length;
    }

    public int copyFrom(Message source, int sourceOffset, int destinationOffset,
                        int length) {
        Objects.requireNonNull(source, "source");
        int sourceSize = source.size();
        validateRange(sourceSize, sourceOffset, length, "source");
        int size = size();
        validateRange(size, destinationOffset, length, "destination");
        if (length == 0)
            return 0;
        NATIVE_ACCESS.copyFromSegment(source.payload(), sourceOffset,
            payload(), destinationOffset, length);
        return length;
    }

    void copyTo(Object destination) {
        requireSubmittable();
        int rc = ContractAccess.nativeMessageInit(destination);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), ContractAccess.nativeErrno());
        rc = ContractAccess.nativeMessageCopy(destination, msg);
        if (rc != 0) {
            int errno = ContractAccess.nativeErrno();
            ZlinkConfigException failure = new ZlinkConfigException(ConfigResult.fromValue(rc), errno);
            try {
                ContractAccess.nativeMessageClose(destination);
            } catch (RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    void moveTo(Object destination) {
        requireSubmittable();
        int rc = ContractAccess.nativeMessageMove(destination, msg);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), ContractAccess.nativeErrno());
        valid = false;
        recvArmed = false;
        clearPayloadCache();
    }

    private void transferTo(Object destination) {
        int rc = ContractAccess.nativeMessageInit(destination);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), ContractAccess.nativeErrno());
        rc = ContractAccess.nativeMessageMove(destination, msg);
        if (rc != 0) {
            int errno = ContractAccess.nativeErrno();
            ZlinkConfigException failure = new ZlinkConfigException(ConfigResult.fromValue(rc), errno);
            try {
                ContractAccess.nativeMessageClose(destination);
            } catch (RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
        valid = false;
        recvArmed = false;
        more = false;
        clearPayloadCache();
    }

    void restoreFromNative(Object source, boolean moreFlag) {
        prepareForReceive();
        int rc = ContractAccess.nativeMessageMove(msg, source);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), ContractAccess.nativeErrno());
        valid = true;
        recvArmed = false;
        more = moreFlag;
        cachePayload((int) NATIVE_ACCESS.size(msg));
    }

    void resetForReuse() {
        if (ownedMsgSlot == null)
            throw new IllegalStateException("message is not reusable");
        if (closed)
            throw new IllegalStateException("message is closed");
        if (valid) {
            int rc = ContractAccess.nativeMessageClose(msg);
            if (rc != 0)
                throw new ZlinkConfigException(ConfigResult.fromValue(rc), ContractAccess.nativeErrno());
            valid = false;
        }
        int rc = ContractAccess.nativeMessageInit(msg);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), ContractAccess.nativeErrno());
        valid = true;
        recvArmed = true;
        more = false;
        clearPayloadCache();
    }

    boolean isReusable() {
        return !closed && ownedMsgSlot != null;
    }

    static Message adoptOwnedNative(Object nativeMsg) {
        if (nativeMsg == null
            || ContractAccess.nativeMessageAddress(nativeMsg) == 0)
            throw new IllegalArgumentException("nativeMsg is null");
        return new Message(nativeMsg);
    }

    public static void closeAll(Message[] parts) {
        if (parts == null)
            return;
        RuntimeException failure = null;
        for (Message part : parts) {
            failure = closeOwnedPart(part, failure);
        }
        if (failure != null) throw failure;
    }

    public static void closeAll(Iterable<? extends Message> parts) {
        if (parts == null)
            return;
        RuntimeException failure = null;
        if (parts instanceof java.util.List<? extends Message> list) {
            for (int index = 0; index < list.size(); index++) {
                failure = closeOwnedPart(list.get(index), failure);
            }
        } else {
            for (Message part : parts) {
                failure = closeOwnedPart(part, failure);
            }
        }
        if (failure != null) throw failure;
    }

    private static RuntimeException closeOwnedPart(Message part, RuntimeException failure) {
        if (part != null && part.isReusable()) {
            try {
                part.close();
            } catch (RuntimeException closeFailure) {
                if (failure == null) return closeFailure;
                if (closeFailure != failure) failure.addSuppressed(closeFailure);
            }
        }
        return failure;
    }

    Object handle() {
        return nativeHandle();
    }

    int moveInto(Message target, boolean moreFlag) {
        Objects.requireNonNull(target, "target");
        requireValidNativeOwnership();
        target.prepareForReceive();
        int rc = ContractAccess.nativeMessageMove(target.msg, msg);
        if (rc != 0)
            throw new ZlinkConfigException(ConfigResult.fromValue(rc), ContractAccess.nativeErrno());
        target.valid = true;
        target.recvArmed = false;
        target.more = moreFlag;
        if (cachedSize > 0) {
            target.cachePayload(cachedSize);
        } else {
            target.clearPayloadCache();
        }
        valid = false;
        recvArmed = false;
        more = false;
        clearPayloadCache();
        return target.size();
    }

    void markTransferred() {
        valid = false;
        recvArmed = false;
        more = false;
        clearPayloadCache();
    }

    void setMore(boolean moreFlag) {
        more = moreFlag;
    }

    void finishReceive(boolean moreFlag) {
        valid = true;
        recvArmed = false;
        more = moreFlag;
        cachePayload((int) NATIVE_ACCESS.size(msg));
    }

    @Override
    public void close() {
        closeInternal(false);
    }

    void closeFromOwner() {
        closeInternal(true);
    }

    private void closeInternal(boolean ownerDetached) {
        if (closed)
            return;
        if (valid) {
            int result = NATIVE_ACCESS.close(msg);
            if (result != ConfigResult.OK.value()) {
                throw new ZlinkConfigException(
                        ConfigResult.fromValue(result), ContractAccess.nativeErrno());
            }
            valid = false;
        }
        recvArmed = false;
        more = false;
        clearPayloadCache();
        if (ownerDetached && wrapperPoolEligible
            && wrapperPoolOwnerThreadId == Thread.currentThread().threadId()
            && MessageWrapperPool.release(this)) {
            closed = true;
            return;
        }
        releaseOwnedResources();
    }

    private void retireWrapperSlot() {
        MessageSlotPool.release(ownedMsgSlot);
        closed = true;
    }

    private void prepareForReceive() {
        if (!recvArmed) {
            resetForReuse();
        }
    }

    private Object payload() {
        Object payload = cachedPayload;
        if (payload == null) {
            payload = NATIVE_ACCESS.data(msg);
            cachedPayload = payload;
        }
        return payload;
    }

    private void cachePayload(int size) {
        cachedSize = size;
        cachedPayload = null;
        // A receive, move, or resize can replace the native frame address.
        // Never let a view of the preceding frame escape through dataBuffer().
        cachedReadOnlyDataBuffer = null;
    }

    private void clearPayloadCache() {
        cachedSize = 0;
        cachedPayload = null;
        cachedReadOnlyDataBuffer = null;
    }

    private void releaseOwnedResources() {
        if (ownedMsgSlot != null) {
            MessageSlotPool.release(ownedMsgSlot);
        }
        closed = true;
    }

    private static NativeMessageSlot allocateOwnedMsgSlot() {
        return MessageSlotPool.acquire();
    }

    private void requireValidNativeOwnership() {
        if (!valid()) {
            throw new IllegalStateException("message is closed");
        }
    }

    private void requireSubmittable() {
        if (!valid()) {
            throw new ZlinkSubmitException(SubmitResult.INVALID_HANDLE,
                NativeErrorCodes.EFAULT);
        }
    }

    private static void validateRange(int total, int offset, int length, String name) {
        if (offset < 0 || length < 0 || offset > total - length)
            throw new IndexOutOfBoundsException(name + " range out of bounds");
    }

    private static void validateRange(long total, long offset, long length, String name) {
        if (offset < 0 || length < 0 || offset > total - length)
            throw new IndexOutOfBoundsException(name + " range out of bounds");
    }

    /**
     * Bounded cache for the native message header storage owned by Java
     * Message instances. The native frame itself is always closed before a
     * slot is returned, so reuse changes only allocation cost and does not
     * retain payload ownership. Same-thread returns stay thread-local and
     * synchronization-free. A bounded shared fallback returns slots that are
     * closed by an asynchronous completion worker to their next allocating
     * thread instead of repeatedly allocating native memory.
     */
    private static final class MessageSlotPool {
        private static final ThreadLocal<Pool> POOL =
            ThreadLocal.withInitial(Pool::new);
        private static final int SHARED_CAPACITY = 4096;
        private static final ConcurrentLinkedQueue<NativeMessageSlot> SHARED =
            new ConcurrentLinkedQueue<>();
        // Include producers that reserved capacity but have not published yet.
        private static final AtomicInteger SHARED_SLOTS = new AtomicInteger();

        private MessageSlotPool() {
        }

        static NativeMessageSlot acquire() {
            NativeMessageSlot slot =
                Thread.currentThread().isVirtual() ? null : POOL.get().acquire();
            if (slot == null) {
                slot = SHARED.poll();
                if (slot != null)
                    SHARED_SLOTS.decrementAndGet();
            }
            if (slot == null) {
                slot = new NativeMessageSlot();
            }
            slot.ownerThreadId = Thread.currentThread().threadId();
            return slot;
        }

        static void release(NativeMessageSlot slot) {
            if (slot == null) {
                return;
            }
            // A virtual thread usually ends with its task; a slot kept in its
            // thread-local pool would be neither reused nor closed.
            Thread current = Thread.currentThread();
            if (!current.isVirtual()
                && slot.ownerThreadId == current.threadId()
                && POOL.get().release(slot)) {
                return;
            }
            int previous = SHARED_SLOTS.getAndUpdate(n -> n < SHARED_CAPACITY ? n + 1 : n);
            if (previous < SHARED_CAPACITY)
                SHARED.offer(slot);
            else
                NATIVE_ACCESS.closeMessageScope(slot.scope);
        }

        private static final class Pool {
            private static final int CAPACITY = 32;
            private final NativeMessageSlot[] slots =
                new NativeMessageSlot[CAPACITY];
            private int count;

            NativeMessageSlot acquire() {
                if (count > 0) {
                    NativeMessageSlot slot = slots[--count];
                    slots[count] = null;
                    return slot;
                }
                return null;
            }

            boolean release(NativeMessageSlot slot) {
                if (count < CAPACITY) {
                    slots[count++] = slot;
                    return true;
                }
                return false;
            }
        }
    }

    private static final class NativeMessageSlot {
        private final Object scope;
        private final Object handle;
        private long ownerThreadId;

        private NativeMessageSlot() {
            // Slots can be returned by a completion thread and acquired by
            // another thread. Keep the shared arena until the pool evicts it.
            this.scope = NATIVE_ACCESS.openSharedMessageScope();
            Object storage = NATIVE_ACCESS.allocate(scope);
            // Preserve the non-owning native handle: Message ownership already
            // bounds its use, and a scoped handle adds shared-session atomics
            // to every downcall. The slot alone owns and releases the storage.
            this.handle = NATIVE_ACCESS.handleFromAddress(
                NATIVE_ACCESS.address(storage));
        }
    }

    private static final class MessageWrapperPool {
        private static final ThreadLocal<Pool> POOL =
            ThreadLocal.withInitial(Pool::new);

        private MessageWrapperPool() {
        }

        // Virtual threads do not pool wrappers: the pool would end with the
        // thread and keep each wrapper's native slot unreachable.
        static Message acquire() {
            return Thread.currentThread().isVirtual() ? null : POOL.get().acquire();
        }

        static boolean release(Message message) {
            return !Thread.currentThread().isVirtual() && POOL.get().release(message);
        }

        private static final class Pool {
            private static final int CAPACITY = 32;
            private final Message[] messages = new Message[CAPACITY];
            private int count;

            Message acquire() {
                if (count == 0) {
                    return null;
                }
                Message message = messages[--count];
                messages[count] = null;
                return message;
            }

            boolean release(Message message) {
                if (count == CAPACITY) {
                    return false;
                }
                messages[count++] = message;
                return true;
            }
        }
    }

}
