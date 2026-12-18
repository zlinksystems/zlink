/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.runtime.messaging;

import systems.zlink.runtime.nativeapi.Native;
import systems.zlink.internal.ContractAccess;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.runtime.nativeapi.NativeLayouts;
import systems.zlink.runtime.nativeapi.NativeMessage;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

/**
 * Native-backed message operations used by the public Message value.
 */
final class NativeMessageRuntime {
    private static final ValueLayout.OfShort SHORT_BE =
        ValueLayout.JAVA_SHORT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
    private static final ValueLayout.OfInt INT_LE =
        ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
    private static final ValueLayout.OfInt INT_BE =
        ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
    private static final ValueLayout.OfLong LONG_LE =
        ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);

    static {
        ContractAccess.register(new ContractAccess.NativeMessageAccess() {
            @Override
            public long layoutSize() {
                return NativeMessageRuntime.layoutSize();
            }

            @Override
            public Object openSharedMessageScope() {
                return Arena.ofShared();
            }

            @Override
            public void closeMessageScope(Object scope) {
                ((Arena) scope).close();
            }

            @Override
            public Object allocate(Object arena) {
                return NativeMessageRuntime.allocate((Arena) arena);
            }

            @Override
            public Object handleFromAddress(long address) {
                return MemorySegment.ofAddress(address)
                    .reinterpret(NativeMessageRuntime.layoutSize());
            }

            @Override
            public Object segmentFromAddress(long address, long size) {
                return NativeMessageRuntime.segmentFromAddress(address, size);
            }

            @Override
            public Object slice(Object segment, long offset, long size) {
                return ((MemorySegment) segment).asSlice(offset, size);
            }

            @Override
            public long address(Object segment) {
                return ((MemorySegment) segment).address();
            }

            @Override
            public int init(Object msg) {
                return NativeMessageRuntime.init((MemorySegment) msg);
            }

            @Override
            public int initSize(Object msg, int size) {
                return NativeMessageRuntime.initSize((MemorySegment) msg,
                    size);
            }

            @Override
            public int close(Object msg) {
                return NativeMessageRuntime.close((MemorySegment) msg);
            }

            @Override
            public int move(Object destination, Object source) {
                return NativeMessageRuntime.move((MemorySegment) destination,
                    (MemorySegment) source);
            }

            @Override
            public int adopt(Object destination, Object source) {
                return NativeMessage.messageAdopt((MemorySegment) destination,
                    (MemorySegment) source);
            }

            @Override
            public int copy(Object destination, Object source) {
                return NativeMessageRuntime.copy((MemorySegment) destination,
                    (MemorySegment) source);
            }

            @Override
            public long size(Object msg) {
                return NativeMessageRuntime.size((MemorySegment) msg);
            }

            @Override
            public Object data(Object msg) {
                return NativeMessageRuntime.data((MemorySegment) msg);
            }

            @Override
            public int refCount(Object msg) {
                return NativeMessageRuntime.refCount((MemorySegment) msg);
            }

            @Override
            public Message[] materializeVector(Object parts, long count,
                                               boolean pooled) {
                return NativeMessageRuntime.materializeVector(
                    (MemorySegment) parts, count, pooled);
            }

            @Override
            public void populateReceive(Received target, Object parts, long count) {
                NativeMessageRuntime.populateReceive(target, (MemorySegment) parts, count);
            }

            @Override
            public Message materializeSingleVectorShared(Object parts) {
                return NativeMessageRuntime.materializeSingleVectorShared(
                    (MemorySegment) parts);
            }

            @Override
            public Message materializeVectorPartShared(Object part,
                                                       boolean hasMore) {
                return NativeMessageRuntime.materializeVectorPartShared(
                    (MemorySegment) part, hasMore);
            }

            @Override
            public Message adoptOwnedMessage(Object nativeMsg) {
                return ContractAccess.messageAdoptOwnedNative(nativeMsg);
            }

            @Override
            public byte readByte(Object payload, int offset) {
                return ((MemorySegment) payload)
                    .get(ValueLayout.JAVA_BYTE, offset);
            }

            @Override
            public void writeByte(Object payload, int offset, byte value) {
                ((MemorySegment) payload)
                    .set(ValueLayout.JAVA_BYTE, offset, value);
            }

            @Override
            public short readShortBe(Object payload, int offset) {
                return ((MemorySegment) payload)
                    .get(SHORT_BE, offset);
            }

            @Override
            public void writeShortBe(Object payload, int offset, short value) {
                ((MemorySegment) payload)
                    .set(SHORT_BE, offset, value);
            }

            @Override
            public int readIntLe(Object payload, int offset) {
                return ((MemorySegment) payload)
                    .get(INT_LE, offset);
            }

            @Override
            public void writeIntLe(Object payload, int offset, int value) {
                ((MemorySegment) payload)
                    .set(INT_LE, offset, value);
            }

            @Override
            public int readIntBe(Object payload, int offset) {
                return ((MemorySegment) payload)
                    .get(INT_BE, offset);
            }

            @Override
            public void writeIntBe(Object payload, int offset, int value) {
                ((MemorySegment) payload)
                    .set(INT_BE, offset, value);
            }

            @Override
            public long readLongLe(Object payload, int offset) {
                return ((MemorySegment) payload)
                    .get(LONG_LE, offset);
            }

            @Override
            public void writeLongLe(Object payload, int offset, long value) {
                ((MemorySegment) payload)
                    .set(LONG_LE, offset, value);
            }

            @Override
            public void fill(Object payload, int offset, int length, byte value) {
                ((MemorySegment) payload).asSlice(offset, length).fill(value);
            }

            @Override
            public boolean contentEquals(Object payload, byte[] expected) {
                return MemorySegment.mismatch((MemorySegment) payload, 0,
                    expected.length, MemorySegment.ofArray(expected), 0,
                    expected.length) == -1;
            }

            @Override
            public void copyFromArray(byte[] source, int sourceOffset,
                                      Object destination, int destinationOffset,
                                      int length) {
                MemorySegment.copy(MemorySegment.ofArray(source), sourceOffset,
                    (MemorySegment) destination, destinationOffset, length);
            }

            @Override
            public void copyToArray(Object source, int sourceOffset,
                                    byte[] destination, int destinationOffset,
                                    int length) {
                MemorySegment.copy((MemorySegment) source, ValueLayout.JAVA_BYTE,
                    sourceOffset, destination, destinationOffset, length);
            }

            @Override
            public void copyFromSegment(Object source, long sourceOffset,
                                        Object destination,
                                        long destinationOffset, long length) {
                MemorySegment.copy((MemorySegment) source,
                    ValueLayout.JAVA_BYTE, sourceOffset,
                    (MemorySegment) destination, ValueLayout.JAVA_BYTE,
                    destinationOffset, length);
            }

            @Override
            public void copyFromBuffer(ByteBuffer source, Object destination,
                                       long destinationOffset, long length) {
                MemorySegment.copy(MemorySegment.ofBuffer(source), 0,
                    (MemorySegment) destination, destinationOffset, length);
            }

            @Override
            public void copyToBuffer(Object source, long sourceOffset,
                                     ByteBuffer destination, long length) {
                MemorySegment.copy((MemorySegment) source, sourceOffset,
                    MemorySegment.ofBuffer(destination), 0, length);
            }

            @Override
            public ByteBuffer asReadOnlyBuffer(Object source) {
                return ((MemorySegment) source).asByteBuffer().asReadOnlyBuffer();
            }

            @Override
            public ByteBuffer asMutableBuffer(Object source) {
                return ((MemorySegment) source).asByteBuffer();
            }
        });
    }

    private NativeMessageRuntime() {
    }

    static long layoutSize() {
        return NativeLayouts.MESSAGE_LAYOUT.byteSize();
    }

    private static MemorySegment segmentFromAddress(long address, long size) {
        // This view does not own the native payload. Message validates ranges
        // and invalidates its cached view when Core consumes or closes the frame.
        return MemorySegment.ofAddress(address).reinterpret(size);
    }

    static MemorySegment allocate(Arena arena) {
        return arena.allocate(NativeLayouts.MESSAGE_LAYOUT);
    }

    static int init(MemorySegment msg) {
        return NativeMessage.messageInit(msg);
    }

    static int initSize(MemorySegment msg, int size) {
        return NativeMessage.messageInitSize(msg, size);
    }

    static int close(MemorySegment msg) {
        return NativeMessage.messageClose(msg);
    }

    static int move(MemorySegment destination, MemorySegment source) {
        return NativeMessage.messageMove(destination, source);
    }

    static int copy(MemorySegment destination, MemorySegment source) {
        return NativeMessage.messageCopy(destination, source);
    }

    static long size(MemorySegment msg) {
        return NativeMessage.messageSize(msg);
    }

    static MemorySegment data(MemorySegment msg) {
        return NativeMessage.messageData(msg);
    }

    static int refCount(MemorySegment msg) {
        return NativeMessage.messageRefCount(msg);
    }

    private static void populateReceive(Received target, MemorySegment partsAddr,
                                        long count) {
        ContractAccess.ReceivedAccess access = ContractAccess.receivedAccessForRuntime();
        if (count < 1 || count > 2 || partsAddr == null || partsAddr.address() == 0) {
            Message[] parts = materializeVector(partsAddr, count, true);
            boolean adopted = false;
            try {
                access.populateRoutedParts(target, null, parts, 0L, false, null, null);
                adopted = true;
            } finally {
                if (!adopted) {
                    Message.closeAll(parts);
                }
            }
            return;
        }

        long messageSize = layoutSize();
        MemorySegment parts = partsAddr.reinterpret(messageSize * count);
        Message first = null;
        Message second = null;
        boolean adopted = false;
        try {
            first = ContractAccess.messageAdoptVectorPart(
                parts.asSlice(0, messageSize), count == 2, true);
            if (count == 1) {
                access.populateRoutedSinglePart(target, null, first, 0L, false, null, null);
            } else {
                second = ContractAccess.messageAdoptVectorPart(
                    parts.asSlice(messageSize, messageSize), false, true);
                access.populateRoutedTwoParts(target, null, first, second, 0L, false, null, null);
            }
            adopted = true;
        } finally {
            if (!adopted) {
                int built = second != null ? 2 : first != null ? 1 : 0;
                closeRemaining(parts, built, count, messageSize);
                try {
                    if (first != null) {
                        first.close();
                    }
                } finally {
                    if (second != null) {
                        second.close();
                    }
                }
            }
        }
    }

    static Message[] materializeVector(MemorySegment partsAddr,
                                       long count,
                                       boolean pooled) {
        if (partsAddr == null || partsAddr.address() == 0 || count <= 0)
            return new Message[0];
        if (count > Integer.MAX_VALUE)
            throw new IllegalArgumentException("msg vector too large: " + count);
        long messageSize = layoutSize();
        if (count > Long.MAX_VALUE / messageSize)
            throw new IllegalArgumentException("msg vector too large: " + count);

        Message[] out = new Message[(int) count];
        int built = 0;
        boolean success = false;
        MemorySegment parts = MemorySegment.ofAddress(partsAddr.address())
            .reinterpret(messageSize * count);
        try {
            for (int i = 0; i < count; i++) {
                MemorySegment src = parts.asSlice((long) i * messageSize, messageSize);
                out[i] = ContractAccess.messageAdoptVectorPart(src, i + 1 < count, pooled);
                built++;
            }
            success = true;
            return out;
        } finally {
            if (!success) {
                closeRemaining(parts, built, count, messageSize);
                Message.closeAll(out);
            }
        }
    }

    static Message materializeSingleVectorShared(MemorySegment partsAddr) {
        return materializeVectorPartShared(partsAddr, false);
    }

    static Message materializeVectorPartShared(MemorySegment partsAddr,
                                               boolean hasMore) {
        if (partsAddr == null || partsAddr.address() == 0) {
            throw new IllegalArgumentException("message vector is empty");
        }
        return ContractAccess.messageAdoptVectorPart(partsAddr, hasMore, false);
    }

    private static void closeRemaining(MemorySegment parts, int built,
                                       long count, long messageSize) {
        for (int i = built; i < count; i++) {
            MemorySegment src = parts.asSlice((long) i * messageSize, messageSize);
            try {
                close(src);
            } catch (RuntimeException ignored) {
            }
        }
    }
}
