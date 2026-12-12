package systems.zlink.framework;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.codecs.msgpack.ZLinkMessagePackCodec;
import systems.zlink.framework.codecs.protobuf.ZLinkProtobufCodec;
import systems.zlink.framework.configuration.ZLinkFrameworkOptions;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationOptions;
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer;
import systems.zlink.httpclient.ZLinkHttpCallback;
import systems.zlink.httpclient.ZLinkHttpRequestBuilder;
import systems.zlink.stream.connector.ZLinkStreamConnector;

import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

final class JavaTerminatorInventoryTest {
    private static final String CALL_TYPE_PREFIX = "ZLink";
    private static final String CALL_TYPE_SUFFIX = "Call";
    private static final Set<String> EMPTY_TERMINATOR_TYPES =
            Set.of(
                    "systems.zlink.framework.actors.ZLinkActorJoinCall",
                    "systems.zlink.framework.spots.ZLinkSpotRelocationReadyCall");

    private static final List<String> TABLE_HEADER =
            List.of("언어", "일반 비동기 완료", "동기 blocking", "Spot turn 반납", "언어별 interface owner");
    private static final List<String> TERMINATOR_KINDS = List.of("async", "blocking", "yield");
    private static final Pattern SPEC_METHOD =
            Pattern.compile("`([A-Za-z_][A-Za-z0-9_]*)\\([^`]*\\)`");

    @Test
    void javaAndKotlinManifestNamesMatchSection16() throws Exception {
        List<List<String>> table;
        try (var lines =
                Files.lines(
                        JvmTerminatorInventory.repositoryRoot()
                                .resolve(JvmTerminatorInventory.SPEC_PATH))) {
            table =
                    lines.dropWhile(line -> !line.startsWith("## 16. "))
                            .skip(1)
                            .takeWhile(line -> !line.startsWith("## "))
                            .dropWhile(line -> !line.startsWith("| 언어 |"))
                            .takeWhile(line -> line.startsWith("|"))
                            .map(JavaTerminatorInventoryTest::cells)
                            .toList();
        }

        assertTrue(table.size() > 2, "Missing §16 language table");
        assertEquals(TABLE_HEADER, table.getFirst());
        Map<String, List<String>> rows = new HashMap<>();
        for (List<String> row : table.subList(2, table.size())) {
            assertEquals(TABLE_HEADER.size(), row.size(), "Invalid §16 row " + row);
            assertFalse(
                    rows.containsKey(row.getFirst()), "Duplicate §16 language " + row.getFirst());
            rows.put(row.getFirst(), row);
        }
        for (String language : List.of("Java", "Kotlin")) {
            List<String> row = rows.get(language);
            assertNotNull(row, "Missing §16 language " + language);
            var names = JvmTerminatorInventory.language(language).required("terminators");
            Set<String> kinds = new TreeSet<>();
            names.fieldNames().forEachRemaining(kinds::add);
            assertEquals(Set.copyOf(TERMINATOR_KINDS), kinds, language + " terminator kinds");

            for (int index = 0; index < TERMINATOR_KINDS.size(); index++) {
                String kind = TERMINATOR_KINDS.get(index);
                var matcher = SPEC_METHOD.matcher(row.get(index + 1));
                assertTrue(matcher.find(), "Missing §16 method for " + language + " " + kind);
                assertEquals(
                        matcher.group(1),
                        JvmTerminatorInventory.text(names.required(kind)),
                        "§16 " + language + " " + kind);
                assertFalse(matcher.find(), "Multiple §16 methods for " + language + " " + kind);
            }
        }
    }

    @Test
    void javaPublicCallTypesAndTerminatorsMatchManifest() throws Exception {
        JvmTerminatorInventory.assertSurface(
                JvmTerminatorInventory.language("Java"),
                JvmTerminatorInventory.javaSurface(ZLinkFrameworkOptions.class),
                CALL_TYPE_PREFIX,
                CALL_TYPE_SUFFIX,
                EMPTY_TERMINATOR_TYPES,
                Map.of());
    }

    @Test
    void javaHttpClientMatchesManifest() throws Exception {
        var inventory = JvmTerminatorInventory.packageLanguage("httpClient", "Java");
        var executionTurns = Map.of(
                "systems.zlink.httpclient.ZLinkHttpExecutionTurn", Set.of("yield"),
                "systems.zlink.httpclient.ZLinkFrameworkHttpExecutionTurn", Set.of("yield"));
        JvmTerminatorInventory.assertFilter(
                inventory, Map.of("namePrefix", "ZLink", "nameSuffixes",
                        List.of("RequestBuilder", "HttpExecutionTurn"),
                        "outputs", List.of("zlink.http.client")));
        JvmTerminatorInventory.assertPackageSurface(
                inventory, "Java", JvmTerminatorInventory.javaSurface(ZLinkHttpRequestBuilder.class),
                type -> JvmTerminatorInventory.matches(type, "ZLink", "RequestBuilder")
                        || JvmTerminatorInventory.matches(type, "ZLink", "HttpExecutionTurn"),
                executionTurns.keySet(), executionTurns,
                method -> Arrays.asList(method.getParameterTypes()).contains(ZLinkHttpCallback.class));
    }

    @Test
    void javaStreamConnectorMatchesManifest() throws Exception {
        var inventory = JvmTerminatorInventory.packageLanguage("streamConnector", "Java");
        JvmTerminatorInventory.assertFilter(
                inventory, Map.of("namePrefix", "ZLink", "nameSuffix", "Call",
                        "outputs", List.of("zlink.stream.connector")));
        String lifecycle = "systems.zlink.stream.connector.ZLinkStreamLifecycleCall";
        JvmTerminatorInventory.assertPackageSurface(
                inventory, "Java", JvmTerminatorInventory.javaSurface(ZLinkStreamConnector.class),
                type -> JvmTerminatorInventory.matches(type, "ZLink", "Call"),
                Set.of(lifecycle), Map.of(lifecycle, Set.of("submit")), method -> false);
    }

    @Test
    void javaExtensionsMatchManifest() throws Exception {
        var inventory = JvmTerminatorInventory.packageLanguage("extensions", "Java");
        var packages = List.of(
                "systems.zlink.framework.codecs.msgpack",
                "systems.zlink.framework.codecs.protobuf",
                "systems.zlink.framework.locations.etcd",
                "systems.zlink.framework.locations.redis",
                "systems.zlink.framework.spring");
        JvmTerminatorInventory.assertFilter(inventory, Map.of(
                "namePrefix", "ZLink", "nameSuffix", "Call", "outputs", packages));
        var surface = JvmTerminatorInventory.javaSurface(
                ZLinkMessagePackCodec.class, ZLinkProtobufCodec.class, ZLinkEtcdLocationOptions.class,
                ZLinkRedisLocationOptions.class, ZLinkFrameworkConfigurer.class);
        JvmTerminatorInventory.assertPackageSurface(
                inventory, "Java", surface,
                type -> JvmTerminatorInventory.matches(type, "ZLink", "Call"),
                Set.of(), Map.of(), method -> false);
    }

    private static List<String> cells(String line) {
        String[] cells = line.split("\\|", -1);
        return Arrays.stream(cells, 1, cells.length - 1).map(String::strip).toList();
    }
}
