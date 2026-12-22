package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.json.ZLinkFrameworkJsonProfile;
import systems.zlink.framework.testsupport.JfrAllocations;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

final class ZLinkJsonProfileParserAllocationTest {
    private static final int SAMPLES = 100;
    private static final ObjectMapper MAPPER = ZLinkFrameworkJsonProfile.mapper();

    record FlatDto(String id, long seq, String name, boolean ok) {}

    record NestedDto(String id, FlatDto inner) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    record IgnoreUnknownDto(String id) {}

    record WideDto(
            int f00,
            int f01,
            int f02,
            int f03,
            int f04,
            int f05,
            int f06,
            int f07,
            int f08,
            int f09,
            int f10,
            int f11,
            int f12,
            int f13,
            int f14,
            int f15,
            int f16,
            int f17,
            int f18,
            int f19,
            int f20,
            int f21,
            int f22,
            int f23,
            int f24,
            int f25,
            int f26,
            int f27,
            int f28,
            int f29,
            int f30,
            int f31,
            int f32,
            int f33,
            int f34,
            int f35,
            int f36,
            int f37,
            int f38,
            int f39,
            int f40,
            int f41,
            int f42,
            int f43,
            int f44,
            int f45,
            int f46,
            int f47,
            int f48,
            int f49,
            int f50,
            int f51,
            int f52,
            int f53,
            int f54,
            int f55,
            int f56,
            int f57,
            int f58,
            int f59,
            int f60,
            int f61,
            int f62,
            int f63,
            int f64,
            int f65) {}

    @Test
    void flatObjectParseAllocatesNoObjectScopeOrDupDetector() throws Exception {
        JfrAllocations.runInChild(Probe.class);
    }

    @Test
    void nestedKnownFieldsAllocateNoDupDetector() throws Exception {
        JfrAllocations.runInChild(NestedProbe.class);
    }

    @Test
    void nestedAndWideAndDuplicateValidationRemainIntact() throws Exception {
        NestedDto nested =
                MAPPER.readValue(
                        "{\"id\":\"n1\",\"inner\":{\"id\":\"f1\",\"seq\":\"7\",\"name\":\"a\",\"ok\":true}}",
                        NestedDto.class);
        assertEquals("f1", nested.inner().id());

        assertDuplicateRejected(
                "{\"id\":\"a\",\"id\":\"b\",\"seq\":\"1\",\"name\":\"x\",\"ok\":true}",
                FlatDto.class);
        assertDuplicateRejected(
                "{\"id\":\"a\",\"\\u0069d\":\"b\",\"seq\":\"1\",\"name\":\"x\",\"ok\":true}",
                FlatDto.class);
        assertDuplicateRejected(
                "{\"id\":\"n1\",\"inner\":{\"id\":\"f1\",\"id\":\"f2\",\"seq\":\"7\",\"name\":\"a\",\"ok\":true}}",
                NestedDto.class);
        assertDuplicateRejected(
                "{\"id\":\"ok\",\"extra\":{\"x\":1,\"x\":2}}", IgnoreUnknownDto.class);
        assertDuplicateRejected(
                "{\"id\":\"ok\",\"unknown\":1,\"unknown\":2}", IgnoreUnknownDto.class);

        StringBuilder wideJson = new StringBuilder("{");
        for (int i = 0; i < 66; i++) {
            if (i > 0) wideJson.append(',');
            wideJson.append(String.format("\"f%02d\":%d", i, i));
        }
        wideJson.append('}');
        WideDto wide = MAPPER.readValue(wideJson.toString(), WideDto.class);
        assertEquals(65, wide.f65());

        wideJson.setLength(wideJson.length() - 1);
        wideJson.append(",\"f65\":99}");
        assertDuplicateRejected(wideJson.toString(), WideDto.class);

        byte[] withBom = new byte[] {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF, '{', '}'};
        assertThrows(IOException.class, () -> MAPPER.readValue(withBom, IgnoreUnknownDto.class));
        assertThrows(
                JsonMappingException.class,
                () ->
                        MAPPER.readValue(
                                "{\"id\":\"a\",\"seq\":\"1\",\"name\":\"x\",\"ok\":true,\"extra\":1e309}",
                                FlatDto.class));
        assertDuplicateRejected(
                "[{\"id\":\"a\",\"id\":\"b\",\"seq\":\"1\",\"name\":\"x\",\"ok\":true}]",
                FlatDto[].class);
        FlatDto[] rootArray =
                MAPPER.readValue(
                        "[{\"id\":\"a\",\"seq\":\"1\",\"name\":\"x\",\"ok\":true},{\"id\":\"b\",\"seq\":\"2\",\"name\":\"y\",\"ok\":false}]",
                        FlatDto[].class);
        assertEquals(2, rootArray.length);
        assertEquals("a", rootArray[0].id());
        assertEquals("b", rootArray[1].id());

        assertTrue(MAPPER.readValue("{\"id\":\"a\"}", IgnoreUnknownDto.class).id().equals("a"));
    }

    private static void assertDuplicateRejected(String json, Class<?> type) {
        Throwable thrown =
                assertThrows(JsonProcessingException.class, () -> MAPPER.readValue(json, type));
        assertTrue(
                thrown.getMessage() != null && thrown.getMessage().contains("Duplicate field"),
                "expected duplicate field error, got: " + thrown.getMessage());
    }

    public static final class Probe {
        private Probe() {}

        public static void main(String[] args) throws Exception {
            byte[] json =
                    "{\"id\":\"order-1\",\"seq\":\"42\",\"name\":\"widget\",\"ok\":true}"
                            .getBytes(StandardCharsets.UTF_8);

            for (int i = 0; i < 16; i++) {
                MAPPER.readValue(json, FlatDto.class);
            }

            List<JfrAllocations.Event> events =
                    JfrAllocations.record(
                            () -> {
                                for (int i = 0; i < SAMPLES; i++) {
                                    MAPPER.readValue(json, FlatDto.class);
                                }
                            });

            String scopeType =
                    ZLinkFrameworkJsonProfile.class.getName() + "$ProfileParser$ObjectScope";
            long flatDtoAllocs =
                    JfrAllocations.count(events, e -> e.type().equals(FlatDto.class.getName()));
            long scopeAllocs = JfrAllocations.count(events, e -> e.type().equals(scopeType));
            long scopeArrayAllocs =
                    JfrAllocations.count(events, e -> e.type().equals("[L" + scopeType + ";"));
            long dupDetectorAllocs =
                    JfrAllocations.count(
                            events,
                            e ->
                                    e.type().equals("com.fasterxml.jackson.core.json.DupDetector")
                                            && (e.passesThroughType(
                                                            ZLinkFrameworkJsonProfile.class
                                                                    .getName())
                                                    || e.passesThroughType(
                                                            ZLinkFrameworkJsonProfile.class
                                                                            .getName()
                                                                    + "$ProfileParser")
                                                    || e.passesThroughType(scopeType)));

            System.out.println(
                    "JSON_PROFILE_ALLOC samples="
                            + SAMPLES
                            + " flatDtoAllocs="
                            + flatDtoAllocs
                            + " scopeAllocs="
                            + scopeAllocs
                            + " scopeArrayAllocs="
                            + scopeArrayAllocs
                            + " dupDetectorAllocs="
                            + dupDetectorAllocs);
            assertTrue(
                    flatDtoAllocs >= SAMPLES,
                    "expected positive control FlatDto allocations >= "
                            + SAMPLES
                            + ", got "
                            + flatDtoAllocs);
            assertEquals(0, scopeArrayAllocs, "flat JSON parse must not allocate ObjectScope[]");
            assertEquals(0, dupDetectorAllocs, "flat JSON parse must not allocate DupDetector");
        }
    }

    public static final class NestedProbe {
        private NestedProbe() {}

        public static void main(String[] args) throws Exception {
            byte[] json =
                    "{\"id\":\"n1\",\"inner\":{\"id\":\"f1\",\"seq\":\"7\",\"name\":\"a\",\"ok\":true}}"
                            .getBytes(StandardCharsets.UTF_8);

            for (int i = 0; i < 16; i++) {
                MAPPER.readValue(json, NestedDto.class);
            }

            List<JfrAllocations.Event> events =
                    JfrAllocations.record(
                            () -> {
                                for (int i = 0; i < SAMPLES; i++) {
                                    MAPPER.readValue(json, NestedDto.class);
                                }
                            });

            String scopeType =
                    ZLinkFrameworkJsonProfile.class.getName() + "$ProfileParser$ObjectScope";
            long nestedDtoAllocs =
                    JfrAllocations.count(events, e -> e.type().equals(NestedDto.class.getName()));
            long dupDetectorAllocs =
                    JfrAllocations.count(
                            events,
                            e ->
                                    e.type().equals("com.fasterxml.jackson.core.json.DupDetector")
                                            && (e.passesThroughType(
                                                            ZLinkFrameworkJsonProfile.class
                                                                    .getName())
                                                    || e.passesThroughType(
                                                            ZLinkFrameworkJsonProfile.class
                                                                            .getName()
                                                                    + "$ProfileParser")
                                                    || e.passesThroughType(scopeType)));

            System.out.println(
                    "JSON_PROFILE_NESTED_ALLOC samples="
                            + SAMPLES
                            + " nestedDtoAllocs="
                            + nestedDtoAllocs
                            + " dupDetectorAllocs="
                            + dupDetectorAllocs);
            assertTrue(
                    nestedDtoAllocs >= SAMPLES,
                    "expected positive control NestedDto allocations >= "
                            + SAMPLES
                            + ", got "
                            + nestedDtoAllocs);
            assertEquals(
                    0,
                    dupDetectorAllocs,
                    "nested known-field JSON parse must not allocate DupDetector");
        }
    }
}
