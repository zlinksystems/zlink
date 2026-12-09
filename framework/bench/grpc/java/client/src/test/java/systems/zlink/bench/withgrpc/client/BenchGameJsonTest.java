/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.bench.withgrpc.client;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import systems.zlink.bench.withgrpc.shared.BenchGameJson;
import systems.zlink.bench.withgrpc.shared.BenchGamePayload;
import systems.zlink.bench.withgrpc.shared.BenchJsonStamp;
import systems.zlink.bench.withgrpc.shared.BenchMetricHeader;
import systems.zlink.bench.withgrpc.shared.BenchSmallPayload;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

final class BenchGameJsonTest {
    public static void main(String[] args) throws Exception {
        ObjectMapper fixtureMapper = new ObjectMapper();
        Path fixture =
                java.util.stream.Stream.of(
                                Path.of("ladder-mixed-payload.json"),
                                Path.of("..", "ladder-mixed-payload.json"),
                                Path.of("..", "..", "ladder-mixed-payload.json"))
                        .filter(path -> path.toFile().isFile())
                        .findFirst()
                        .orElseThrow(
                                () -> new IllegalStateException("shared JSON fixture not found"));
        JsonNode root = fixtureMapper.readTree(fixture.toFile());
        ZLinkJsonMessageSerializer frameworkJson = new ZLinkJsonMessageSerializer();

        for (String size : new String[] {"1024", "4096", "65536"}) {
            JsonNode golden = root.path("golden").path(size);
            byte[] expected = golden.path("json").asText().getBytes(StandardCharsets.UTF_8);
            BenchGamePayload payload =
                    BenchGamePayload.create(
                            Integer.parseInt(size), 123, (byte) 1, 456, 1_700_000_000_000_000_000L);

            assertBytes(expected, BenchGameJson.encode(payload), "raw JSON " + size);
            assertBytes(
                    expected,
                    frameworkJson.serialize(payload, BenchGamePayload.class).bytes(),
                    "framework typed JSON " + size);

            BenchGamePayload rawDecoded = BenchGameJson.decode(expected);
            BenchGamePayload frameworkDecoded =
                    frameworkJson.deserialize(
                            ZLinkEncodedPayload.from(expected), BenchGamePayload.class);
            assertStamp(rawDecoded, golden);
            assertStamp(frameworkDecoded, golden);
            assertBytes(expected, BenchGameJson.encode(rawDecoded), "binding decoded body " + size);
            assertBytes(
                    expected,
                    frameworkJson.serialize(frameworkDecoded, BenchGamePayload.class).bytes(),
                    "framework decoded body " + size);
            ObjectNode valid = (ObjectNode) fixtureMapper.readTree(expected);
            List<ObjectNode> invalid = new ArrayList<>();
            valid.fieldNames()
                    .forEachRemaining(
                            name -> {
                                ObjectNode missing = valid.deepCopy();
                                missing.remove(name);
                                invalid.add(missing);
                                ObjectNode nullField = valid.deepCopy();
                                nullField.putNull(name);
                                invalid.add(nullField);
                            });
            valid.path("items")
                    .path(0)
                    .fieldNames()
                    .forEachRemaining(
                            name -> {
                                ObjectNode missing = valid.deepCopy();
                                ((ObjectNode) missing.path("items").path(0)).remove(name);
                                invalid.add(missing);
                                ObjectNode nullField = valid.deepCopy();
                                ((ObjectNode) nullField.path("items").path(0)).putNull(name);
                                invalid.add(nullField);
                            });
            ObjectNode noncanonical = valid.deepCopy();
            noncanonical.put("gold", "01");
            invalid.add(noncanonical);
            ObjectNode numeric = valid.deepCopy();
            numeric.put("gold", 1);
            invalid.add(numeric);
            ObjectNode stringHeading = valid.deepCopy();
            stringHeading.put("heading", "1");
            // The current Framework profile delegates int32 coercion to Jackson.
            // This case checks PM parity; missing/null fields below must both reject.
            byte[] stringHeadingBytes = fixtureMapper.writeValueAsBytes(stringHeading);
            BenchGamePayload rawStringHeading = BenchGameJson.decode(stringHeadingBytes);
            BenchGamePayload frameworkStringHeading =
                    frameworkJson.deserialize(
                            ZLinkEncodedPayload.from(stringHeadingBytes), BenchGamePayload.class);
            assertEquals(1, rawStringHeading.heading());
            assertEquals(rawStringHeading, frameworkStringHeading);
            for (ObjectNode bad : invalid) {
                byte[] bytes = fixtureMapper.writeValueAsBytes(bad);
                Throwable rawError = rejection(() -> BenchGameJson.decode(bytes), "binding " + bad);
                Throwable frameworkError =
                        rejection(
                                () ->
                                        frameworkJson.deserialize(
                                                ZLinkEncodedPayload.from(bytes),
                                                BenchGamePayload.class),
                                "framework " + bad);
                if (!(rawError.getCause() instanceof JsonMappingException)
                        || rawError.getCause().getClass() != frameworkError.getCause().getClass()) {
                    throw new AssertionError("JSON mapping error categories differ", rawError);
                }
            }
            System.out.println("Java fixture " + size + " bytes/decode/rejection parity PASS");
        }
        JsonNode smallGolden = root.path("golden").path("64");
        if (!"small".equals(smallGolden.path("shape").asText())
                || smallGolden.path("itemCount").asInt() != 0) {
            throw new AssertionError("64-byte fixture must select the no-item small shape");
        }
        byte[] smallExpected = smallGolden.path("json").asText().getBytes(StandardCharsets.UTF_8);
        if (smallExpected.length != smallGolden.path("byteLength").asInt()) {
            throw new AssertionError("small fixture byte length mismatch");
        }
        BenchSmallPayload small = BenchSmallPayload.fixtureValue();
        assertBytes(smallExpected, BenchGameJson.encodeSmall(small), "raw small JSON 64");
        assertBytes(
                smallExpected,
                frameworkJson.serialize(small, BenchSmallPayload.class).bytes(),
                "framework small typed JSON 64");
        for (int edge = 0; edge < 2; edge++) {
            long run = edge == 0 ? 0 : 8_999_999_999L;
            byte phase = (byte) edge;
            int stream = edge == 0 ? 0 : 899;
            long ordinal = edge == 0 ? 0 : 999_999_999_999L;
            long index = BenchJsonStamp.sequenceIndex(stream, ordinal);
            for (int size : new int[] {64, 1024, 4096, 65536}) {
                var goldenSize = root.path("golden").path(Integer.toString(size));
                byte[] runtime;
                if (size == 64) {
                    var value = BenchSmallPayload.createStamped(run, phase, index, BenchMetricHeader.nowNs());
                    runtime = frameworkJson.serialize(value, BenchSmallPayload.class).bytes();
                    var decoded = frameworkJson.deserialize(ZLinkEncodedPayload.from(runtime), BenchSmallPayload.class);
                    assertEquals(true, decoded.hasExpectedStamp(run, phase, index));
                    assertEquals(value.timestampNs(), decoded.timestampNs());
                } else {
                    var value = BenchGamePayload.create(size, run, phase, index, BenchGamePayload.timestampNow());
                    runtime = frameworkJson.serialize(value, BenchGamePayload.class).bytes();
                    var decoded = frameworkJson.deserialize(ZLinkEncodedPayload.from(runtime), BenchGamePayload.class);
                    assertEquals(true, decoded.hasExpectedStamp(run, phase, index));
                }
                assertEquals(goldenSize.path("byteLength").asInt(), runtime.length);
            }
        }
        rejection(() -> BenchSmallPayload.createStamped(-1, 1, 0, 0), "negative run");
        rejection(() -> BenchSmallPayload.createStamped(9_000_000_000L, 1, 0, 0), "run bound");
        rejection(() -> BenchJsonStamp.sequenceIndex(-1, 0), "negative stream");
        rejection(() -> BenchJsonStamp.sequenceIndex(900, 0), "stream bound");
        rejection(() -> BenchJsonStamp.sequenceIndex(0, -1), "negative ordinal");
        rejection(() -> BenchJsonStamp.sequenceIndex(0, 1_000_000_000_000L), "ordinal bound");
        rejection(() -> BenchGamePayload.create(1024, 0, (byte) 1, 0, 999_999_999_999_999_999L),
                "sentNs width");
        System.out.println("Java runtime stamp boundaries and all four golden lengths PASS");
        System.out.println("Java small fixture 64 bytes PASS (" + smallExpected.length + " bytes)");
    }

    private static Throwable rejection(Runnable decode, String label) {
        try {
            decode.run();
        } catch (IllegalArgumentException error) {
            return error;
        }
        throw new AssertionError("invalid JSON contract was accepted: " + label);
    }

    private static void assertStamp(BenchGamePayload payload, JsonNode golden) {
        if (!payload.hasExpectedStamp(golden.path("run").asLong(), (byte) golden.path("phase").asInt(),
                BenchJsonStamp.sequenceIndex(golden.path("stream").asInt(), golden.path("seq").asLong()))) {
            throw new AssertionError("decoded JSON stamp differs from golden");
        }
    }

    private static void assertBytes(byte[] expected, byte[] actual, String label) {
        if (!java.util.Arrays.equals(expected, actual)) {
            throw new AssertionError(label + " did not match fixture golden bytes");
        }
    }

    private static void assertEquals(Object expected, Object actual) {
        if (!java.util.Objects.equals(expected, actual)) {
            throw new AssertionError("expected " + expected + " but got " + actual);
        }
    }
}
