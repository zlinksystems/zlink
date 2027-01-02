package systems.zlink.framework.runtime.messaging;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.util.BufferRecycler;
import com.fasterxml.jackson.core.util.RecyclerPool;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.module.SimpleModule;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.runtime.internal.json.ZLinkFrameworkJsonProfile;
import systems.zlink.framework.runtime.internal.json.ZLinkJsonDiagnostic;
import systems.zlink.framework.runtime.internal.messaging.ZLinkEncodedPayloadAccess;
import systems.zlink.framework.runtime.internal.messaging.ZLinkOwnedMessageSerializer;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.spots.SpotRef;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

public final class ZLinkJsonMessageSerializer
        implements ZLinkMessageSerializer, ZLinkOwnedMessageSerializer {
    private static final String FIELD_ACTOR_ID = "actorId";
    private static final String FIELD_OBJECT_GENERATION = "objectGeneration";
    private static final String FIELD_MESH_NAME = "meshName";
    private static final String FIELD_NODE_RID = "nodeRid";
    private static final String FIELD_SPOT_ID = "spotId";
    private static final int INITIAL_JSON_BUFFER_BYTES = 1024;
    private static final int MAX_RETAINED_JSON_BUFFER_BYTES = 64 * 1024;
    private static final int MAX_POOLED_JSON_BUFFERS = 64;
    private static final ConcurrentLinkedQueue<PooledJsonBuffer> JSON_BUFFER_POOL =
            new ConcurrentLinkedQueue<>();
    private static final AtomicInteger POOLED_JSON_BUFFERS = new AtomicInteger();
    private static final StripedRecyclerPool RECYCLER_POOL = new StripedRecyclerPool();
    private static final StripedDecodeBufferPool DECODE_BUFFER_POOL = new StripedDecodeBufferPool();
    private final ObjectMapper mapper;
    private final ClassValue<ObjectReader> readerCache =
            new ClassValue<>() {
                @Override
                protected ObjectReader computeValue(Class<?> type) {
                    return mapper.readerFor(type);
                }
            };

    public ZLinkJsonMessageSerializer() {
        this(ZLinkFrameworkJsonProfile.mapper(actorRefModule(), spotRefModule()));
    }

    ZLinkJsonMessageSerializer(ObjectMapper mapper) {
        this.mapper = mapper;
        // Fixed-size striped pool avoids ThreadLocal resets on completion workers, leaks on
        // short-lived virtual threads, and single-deque contention across worker threads.
        mapper.getFactory().setRecyclerPool(RECYCLER_POOL);
    }

    @Override
    public <T> ZLinkEncodedPayload serialize(T value) {
        if (value instanceof Message message) {
            return ZLinkEncodedPayloadAccess.fromOwned(message.toByteArray());
        }
        byte[] rawBytes = rawBytes(value);
        if (rawBytes != null) {
            return ZLinkEncodedPayload.from(rawBytes);
        }
        return ZLinkEncodedPayloadAccess.fromOwned(encodeJson(value));
    }

    ZLinkFrameworkMultipartView serializeRetained(Object value) {
        byte[] rawBytes = rawBytes(value);
        if (rawBytes != null) {
            return ZLinkFrameworkMultipartView.snapshot(rawBytes);
        }
        if (value instanceof Message) {
            return ZLinkFrameworkMultipartView.encoded(serialize(value));
        }
        return ZLinkFrameworkMultipartView.owned(encodePooledJson(value));
    }

    @Override
    public Message serializeOwned(Object value) {
        if (value instanceof Message message) {
            return Message.from(message);
        }
        byte[] rawBytes = rawBytes(value);
        if (rawBytes != null) {
            return Message.from(rawBytes);
        }
        try (PooledJsonBuffer buffer = encodePooledJson(value)) {
            Message message = Message.allocate(buffer.size());
            try {
                buffer.writeTo(message.mutableDataBuffer());
                return message;
            } catch (RuntimeException | Error failure) {
                message.close();
                throw failure;
            }
        }
    }

    private PooledJsonBuffer encodePooledJson(Object value) {
        PooledJsonBuffer buffer = PooledJsonBuffer.acquire(INITIAL_JSON_BUFFER_BYTES);
        try {
            mapper.writeValue(buffer.output, value);
            return buffer;
        } catch (IOException ex) {
            buffer.close();
            var diagnostic = value == null ? null : ZLinkJsonDiagnostic.from(value.getClass(), ex);
            if (diagnostic != null) throw diagnostic;
            throw new IllegalArgumentException(
                    "failed to serialize message as JSON: " + valueTypeName(value), ex);
        } catch (RuntimeException | Error failure) {
            buffer.close();
            throw failure;
        }
    }

    private byte[] encodeJson(Object value) {
        try {
            return mapper.writeValueAsBytes(value);
        } catch (JsonProcessingException ex) {
            var diagnostic = value == null ? null : ZLinkJsonDiagnostic.from(value.getClass(), ex);
            if (diagnostic != null) throw diagnostic;
            throw new IllegalArgumentException(
                    "failed to serialize message as JSON: " + valueTypeName(value), ex);
        }
    }

    private static byte[] rawBytes(Object value) {
        return value instanceof byte[] bytes ? bytes : null;
    }

    @Override
    public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
        return decodeJson(ByteBuffer.wrap(payload.bytes()), type);
    }

    @Override
    public <T> T deserializeBorrowed(ByteBuffer payload, Class<T> type) {
        return decodeJson(payload, type);
    }

    // Package-private for the heap-range regression test.
    <T> T decodeJson(ByteBuffer bytes, Class<T> type) {
        if (type == Message.class) {
            return type.cast(Message.from(bytes));
        }
        if (type == byte[].class) {
            byte[] owned;
            if (bytes.hasArray()
                    && bytes.arrayOffset() == 0
                    && bytes.position() == 0
                    && bytes.remaining() == bytes.array().length) {
                owned = bytes.array();
            } else {
                owned = new byte[bytes.remaining()];
                bytes.get(owned);
            }
            return type.cast(owned);
        }
        try {
            ObjectReader reader = readerCache.get(type);
            if (bytes.hasArray()) {
                return reader.readValue(
                        bytes.array(), bytes.arrayOffset() + bytes.position(), bytes.remaining());
            }
            int length = bytes.remaining();
            byte[] scratch = DECODE_BUFFER_POOL.acquire(length);
            try {
                if (length > 0) {
                    bytes.get(bytes.position(), scratch, 0, length);
                }
                return reader.readValue(scratch, 0, length);
            } finally {
                DECODE_BUFFER_POOL.release(scratch);
            }
        } catch (IOException ex) {
            var diagnostic = ZLinkJsonDiagnostic.from(type, ex);
            if (diagnostic != null) throw diagnostic;
            throw new IllegalArgumentException(
                    "failed to deserialize JSON message as " + type.getName(), ex);
        }
    }

    private static final class StripedPool<T> {
        private static final int STRIPES = 64;
        private static final int MASK = STRIPES - 1;
        private static final int CAPACITY_PER_STRIPE = 8;

        private static final class Stripe {
            @SuppressWarnings("unused")
            long p0, p1, p2, p3, p4, p5, p6;

            private final Object[] items = new Object[CAPACITY_PER_STRIPE];
            private int size;

            @SuppressWarnings("unused")
            long q0, q1, q2, q3, q4, q5, q6;

            synchronized Object pop() {
                if (size == 0) {
                    return null;
                }
                Object value = items[--size];
                items[size] = null;
                return value;
            }

            synchronized void push(Object value) {
                if (size < CAPACITY_PER_STRIPE) {
                    items[size++] = value;
                }
            }
        }

        private final Stripe[] stripes = new Stripe[STRIPES];

        StripedPool() {
            for (int index = 0; index < STRIPES; index++) {
                stripes[index] = new Stripe();
            }
        }

        static int stripeIndex(long threadId) {
            long h = threadId;
            h ^= (h >>> 33);
            h *= 0xff51afd7ed558ccdL;
            h ^= (h >>> 33);
            return (int) h & MASK;
        }

        private Stripe currentStripe() {
            return stripes[stripeIndex(Thread.currentThread().threadId())];
        }

        @SuppressWarnings("unchecked")
        T poll() {
            return (T) currentStripe().pop();
        }

        void offer(T value) {
            if (value != null) {
                currentStripe().push(value);
            }
        }
    }

    private static final class StripedRecyclerPool implements RecyclerPool<BufferRecycler> {
        private final StripedPool<BufferRecycler> pool = new StripedPool<>();

        @Override
        public BufferRecycler acquirePooled() {
            BufferRecycler recycled = pool.poll();
            return recycled != null ? recycled : new BufferRecycler();
        }

        @Override
        public void releasePooled(BufferRecycler pooled) {
            pool.offer(pooled);
        }
    }

    static int recyclerPoolStripeCount() {
        return StripedPool.STRIPES;
    }

    static int recyclerPoolStripeIndex(long threadId) {
        return StripedPool.stripeIndex(threadId);
    }

    private static final class StripedDecodeBufferPool {
        private final StripedPool<byte[]> pool = new StripedPool<>();

        byte[] acquire(int minLength) {
            if (minLength > MAX_RETAINED_JSON_BUFFER_BYTES) {
                return new byte[minLength];
            }
            byte[] buf = pool.poll();
            if (buf != null && buf.length >= minLength) {
                return buf;
            }
            return new byte[Math.max(INITIAL_JSON_BUFFER_BYTES, minLength)];
        }

        void release(byte[] buf) {
            if (buf != null && buf.length <= MAX_RETAINED_JSON_BUFFER_BYTES) {
                pool.offer(buf);
            }
        }
    }

    private static final class PooledJsonBuffer implements ZLinkFrameworkMultipartView.EncodedPart {
        private byte[] buf;
        private int count;
        private final boolean poolable;
        private boolean released;
        // Jackson AUTO_CLOSE_TARGET calls close() after writeValue; ownership ends in close()
        // below.
        private final OutputStream output =
                new OutputStream() {
                    @Override
                    public void write(int b) {
                        ensureCapacity(count + 1);
                        buf[count++] = (byte) b;
                    }

                    @Override
                    public void write(byte[] b, int off, int len) {
                        Objects.checkFromIndexSize(off, len, b.length);
                        if (len == 0) return;
                        ensureCapacity(count + len);
                        System.arraycopy(b, off, buf, count, len);
                        count += len;
                    }
                };

        private PooledJsonBuffer(int capacity, boolean poolable) {
            this.buf = new byte[capacity];
            this.poolable = poolable;
        }

        static PooledJsonBuffer acquire(int minCapacity) {
            if (minCapacity > MAX_RETAINED_JSON_BUFFER_BYTES) {
                return new PooledJsonBuffer(minCapacity, false);
            }
            PooledJsonBuffer pooled = JSON_BUFFER_POOL.poll();
            if (pooled != null) {
                POOLED_JSON_BUFFERS.decrementAndGet();
                pooled.released = false;
                pooled.count = 0;
                pooled.ensureCapacity(minCapacity);
                return pooled;
            }
            return new PooledJsonBuffer(Math.max(INITIAL_JSON_BUFFER_BYTES, minCapacity), true);
        }

        private void ensureCapacity(int required) {
            if (required <= buf.length) return;
            int doubled = buf.length << 1;
            int next = doubled > 0 && doubled >= required ? doubled : required;
            buf = Arrays.copyOf(buf, next);
        }

        @Override
        public int size() {
            return count;
        }

        @Override
        public ByteBuffer buffer() {
            return ByteBuffer.wrap(buf, 0, count);
        }

        @Override
        public void writeTo(ByteBuffer target) {
            if (count > 0) target.put(buf, 0, count);
        }

        @Override
        public void close() {
            if (released) return;
            released = true;
            count = 0;
            // Soft bound: concurrent offers may briefly exceed MAX_POOLED_JSON_BUFFERS without
            // leaking.
            if (poolable
                    && buf.length <= MAX_RETAINED_JSON_BUFFER_BYTES
                    && POOLED_JSON_BUFFERS.get() < MAX_POOLED_JSON_BUFFERS) {
                POOLED_JSON_BUFFERS.incrementAndGet();
                JSON_BUFFER_POOL.offer(this);
            }
        }
    }

    @Override
    public void prepare(Class<?> type) {
        if (type == null || type == Void.class || type == Message.class || type == byte[].class) {
            return;
        }
        mapper.canSerialize(type);
        mapper.canDeserialize(mapper.constructType(type));
        readerCache.get(type);
    }

    private static String valueTypeName(Object value) {
        return value == null ? "null" : value.getClass().getName();
    }

    private static SimpleModule actorRefModule() {
        SimpleModule module = new SimpleModule("zlink-actor-ref");
        module.addSerializer(
                ActorRef.class,
                new JsonSerializer<>() {
                    @Override
                    public void serialize(
                            ActorRef value, JsonGenerator generator, SerializerProvider serializers)
                            throws IOException {
                        generator.writeStartObject();
                        generator.writeStringField(FIELD_ACTOR_ID, value.actorId());
                        generator.writeStringField(
                                FIELD_OBJECT_GENERATION,
                                Long.toUnsignedString(value.objectGeneration()));
                        generator.writeStringField(FIELD_MESH_NAME, value.meshName());
                        generator.writeStringField(FIELD_NODE_RID, value.nodeRid().toHex());
                        generator.writeEndObject();
                    }
                });
        module.addDeserializer(
                ActorRef.class,
                new JsonDeserializer<>() {
                    @Override
                    public ActorRef deserialize(JsonParser parser, DeserializationContext context)
                            throws IOException {
                        if (parser.currentToken() != JsonToken.START_OBJECT) {
                            throw JsonMappingException.from(
                                    parser, "ActorRef must be a JSON object");
                        }
                        String actorId = null;
                        String objectGeneration = null;
                        String meshName = null;
                        String nodeRid = null;
                        Set<String> seen = new HashSet<>();
                        while (parser.nextToken() != JsonToken.END_OBJECT) {
                            String field = parser.currentName();
                            parser.nextToken();
                            if (!seen.add(field)) {
                                throw context.weirdStringException(
                                        field, ActorRef.class, "duplicate ActorRef property");
                            }
                            switch (field) {
                                case FIELD_ACTOR_ID ->
                                        actorId = requireString(parser, context, field);
                                case FIELD_OBJECT_GENERATION ->
                                        objectGeneration = requireString(parser, context, field);
                                case FIELD_MESH_NAME ->
                                        meshName = requireString(parser, context, field);
                                case FIELD_NODE_RID ->
                                        nodeRid = requireString(parser, context, field);
                                default ->
                                        throw JsonMappingException.from(
                                                parser, "unknown ActorRef property: " + field);
                            }
                        }
                        if (actorId == null
                                || objectGeneration == null
                                || meshName == null
                                || nodeRid == null
                                || !objectGeneration.matches("[1-9][0-9]*")) {
                            throw JsonMappingException.from(
                                    parser,
                                    "ActorRef requires actorId, positive decimal-string "
                                            + "objectGeneration, meshName and nodeRid");
                        }
                        try {
                            return new ActorRef(
                                    actorId,
                                    Long.parseUnsignedLong(objectGeneration),
                                    meshName,
                                    RoutingId.fromHex(nodeRid));
                        } catch (RuntimeException failure) {
                            throw context.weirdStringException(
                                    objectGeneration, ActorRef.class, "invalid ActorRef");
                        }
                    }

                    private String requireString(
                            JsonParser parser, DeserializationContext context, String field)
                            throws IOException {
                        if (parser.currentToken() != JsonToken.VALUE_STRING) {
                            throw JsonMappingException.from(
                                    parser, "ActorRef " + field + " must be a string");
                        }
                        return parser.getText();
                    }
                });
        return module;
    }

    private static SimpleModule spotRefModule() {
        SimpleModule module = new SimpleModule("zlink-spot-ref");
        module.addSerializer(
                SpotRef.class,
                new JsonSerializer<>() {
                    @Override
                    public void serialize(
                            SpotRef value, JsonGenerator generator, SerializerProvider serializers)
                            throws IOException {
                        generator.writeStartObject();
                        generator.writeStringField(FIELD_SPOT_ID, value.spotId());
                        generator.writeStringField(
                                FIELD_OBJECT_GENERATION,
                                Long.toUnsignedString(value.objectGeneration()));
                        generator.writeStringField(FIELD_MESH_NAME, value.meshName());
                        generator.writeStringField(FIELD_NODE_RID, value.nodeRid().toHex());
                        generator.writeEndObject();
                    }
                });
        module.addDeserializer(
                SpotRef.class,
                new JsonDeserializer<>() {
                    @Override
                    public SpotRef deserialize(JsonParser parser, DeserializationContext context)
                            throws IOException {
                        if (parser.currentToken() != JsonToken.START_OBJECT) {
                            throw JsonMappingException.from(
                                    parser, "SpotRef must be a JSON object");
                        }
                        String spotId = null;
                        String objectGeneration = null;
                        String meshName = null;
                        String nodeRid = null;
                        Set<String> seen = new HashSet<>();
                        while (parser.nextToken() != JsonToken.END_OBJECT) {
                            String field = parser.currentName();
                            parser.nextToken();
                            if (!seen.add(field)) {
                                throw context.weirdStringException(
                                        field, SpotRef.class, "duplicate SpotRef property");
                            }
                            switch (field) {
                                case FIELD_SPOT_ID ->
                                        spotId = requireRefString(parser, field, "SpotRef");
                                case FIELD_OBJECT_GENERATION ->
                                        objectGeneration =
                                                requireRefString(parser, field, "SpotRef");
                                case FIELD_MESH_NAME ->
                                        meshName = requireRefString(parser, field, "SpotRef");
                                case FIELD_NODE_RID ->
                                        nodeRid = requireRefString(parser, field, "SpotRef");
                                default ->
                                        throw JsonMappingException.from(
                                                parser, "unknown SpotRef property: " + field);
                            }
                        }
                        if (spotId == null
                                || objectGeneration == null
                                || meshName == null
                                || nodeRid == null
                                || !objectGeneration.matches("[1-9][0-9]*")) {
                            throw JsonMappingException.from(
                                    parser,
                                    "SpotRef requires spotId, positive decimal-string "
                                            + "objectGeneration, meshName and nodeRid");
                        }
                        try {
                            return new SpotRef(
                                    spotId,
                                    Long.parseUnsignedLong(objectGeneration),
                                    meshName,
                                    RoutingId.fromHex(nodeRid));
                        } catch (RuntimeException failure) {
                            throw context.weirdStringException(
                                    objectGeneration, SpotRef.class, "invalid SpotRef");
                        }
                    }
                });
        return module;
    }

    private static String requireRefString(JsonParser parser, String field, String typeName)
            throws IOException {
        if (parser.currentToken() != JsonToken.VALUE_STRING) {
            throw JsonMappingException.from(parser, typeName + " " + field + " must be a string");
        }
        return parser.getText();
    }
}
