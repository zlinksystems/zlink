package systems.zlink.framework;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.codecs.msgpack.ZLinkMessagePackCodec;
import systems.zlink.framework.codecs.protobuf.ZLinkProtobufCodec;
import systems.zlink.framework.configuration.ZLinkFrameworkOptions;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions;
import systems.zlink.framework.locations.postgresql.ZLinkPostgresqlLocationOptions;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationOptions;
import systems.zlink.framework.runtime.internal.binding.spot.MeshMonitorEvent;
import systems.zlink.framework.runtime.internal.json.ZLinkJsonDiagnostic;
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer;
import systems.zlink.framework.testkit.FakeZLinkBackendAdapterFactory;
import systems.zlink.httpclient.ZLinkHttpCallback;
import systems.zlink.httpclient.ZLinkHttpRequestBuilder;
import systems.zlink.stream.connector.ZLinkStreamConnector;

import java.lang.module.ModuleFinder;
import java.nio.file.Files;
import java.nio.file.Path;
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
        var executionTurns =
                Map.of(
                        "systems.zlink.httpclient.ZLinkHttpExecutionTurn", Set.of("yield"),
                        "systems.zlink.httpclient.ZLinkFrameworkHttpExecutionTurn",
                                Set.of("yield"));
        JvmTerminatorInventory.assertFilter(
                inventory,
                Map.of(
                        "namePrefix",
                        "ZLink",
                        "nameSuffixes",
                        List.of("RequestBuilder", "HttpExecutionTurn"),
                        "outputs",
                        List.of("zlink-http-client")));
        JvmTerminatorInventory.assertOutputFilter(
                inventory, List.of("zlink-http-client"), ZLinkHttpRequestBuilder.class);
        JvmTerminatorInventory.assertPackageSurface(
                inventory,
                "Java",
                JvmTerminatorInventory.javaSurface(ZLinkHttpRequestBuilder.class),
                type ->
                        JvmTerminatorInventory.matches(type, "ZLink", "RequestBuilder")
                                || JvmTerminatorInventory.matches(
                                        type, "ZLink", "HttpExecutionTurn"),
                executionTurns.keySet(),
                executionTurns,
                method ->
                        Arrays.asList(method.getParameterTypes())
                                .contains(ZLinkHttpCallback.class));
    }

    @Test
    void javaStreamConnectorMatchesManifest() throws Exception {
        var inventory = JvmTerminatorInventory.packageLanguage("streamConnector", "Java");
        JvmTerminatorInventory.assertFilter(
                inventory,
                Map.of(
                        "namePrefix",
                        "ZLink",
                        "nameSuffix",
                        "Call",
                        "outputs",
                        List.of("zlink-stream-connector")));
        JvmTerminatorInventory.assertOutputFilter(
                inventory, List.of("zlink-stream-connector"), ZLinkStreamConnector.class);
        String lifecycle = "systems.zlink.stream.connector.ZLinkStreamLifecycleCall";
        JvmTerminatorInventory.assertPackageSurface(
                inventory,
                "Java",
                JvmTerminatorInventory.javaSurface(ZLinkStreamConnector.class),
                type -> JvmTerminatorInventory.matches(type, "ZLink", "Call"),
                Set.of(lifecycle),
                Map.of(lifecycle, Set.of("submit")),
                method -> false);
    }

    @Test
    void javaExtensionsMatchManifest() throws Exception {
        var inventory = JvmTerminatorInventory.packageLanguage("extensions", "Java");
        var outputs =
                List.of(
                        "zlink-framework-codec-msgpack",
                        "zlink-framework-codec-protobuf",
                        "zlink-framework-locations-etcd",
                        "zlink-framework-locations-postgresql",
                        "zlink-framework-locations-redis",
                        "zlink-framework-spring-boot-starter");
        JvmTerminatorInventory.assertFilter(
                inventory, Map.of("namePrefix", "ZLink", "nameSuffix", "Call", "outputs", outputs));
        JvmTerminatorInventory.assertOutputFilter(
                inventory,
                outputs,
                ZLinkMessagePackCodec.class,
                ZLinkProtobufCodec.class,
                ZLinkEtcdLocationOptions.class,
                ZLinkPostgresqlLocationOptions.class,
                ZLinkRedisLocationOptions.class,
                ZLinkFrameworkConfigurer.class);
        var surface =
                JvmTerminatorInventory.javaSurface(
                        ZLinkMessagePackCodec.class,
                        ZLinkProtobufCodec.class,
                        ZLinkEtcdLocationOptions.class,
                        ZLinkPostgresqlLocationOptions.class,
                        ZLinkRedisLocationOptions.class,
                        ZLinkFrameworkConfigurer.class);
        JvmTerminatorInventory.assertPackageSurface(
                inventory,
                "Java",
                surface,
                type -> JvmTerminatorInventory.matches(type, "ZLink", "Call"),
                Set.of(),
                Map.of(),
                method -> false);
    }

    @Test
    void publishedJvmPackagesMatchTheScan() throws Exception {
        var inventory = JvmTerminatorInventory.language("Java");
        var scanAnchors =
                List.of(
                        ZLinkFrameworkOptions.class,
                        ZLinkHttpRequestBuilder.class,
                        ZLinkStreamConnector.class,
                        ZLinkMessagePackCodec.class,
                        ZLinkProtobufCodec.class,
                        ZLinkEtcdLocationOptions.class,
                        ZLinkPostgresqlLocationOptions.class,
                        ZLinkRedisLocationOptions.class,
                        ZLinkFrameworkConfigurer.class,
                        ZLinkStoreKey.class,
                        FakeZLinkBackendAdapterFactory.class);
        var scanned = new TreeSet<String>();
        for (var anchor : scanAnchors) {
            JvmTerminatorInventory.javaSurface(anchor);
            scanned.add(JvmTerminatorInventory.outputId(anchor));
        }
        var excluded =
                Map.of(
                        "zlink-framework-binding-internal",
                                "JPMS exports only to named ZLink modules.",
                        "zlink-framework-json-internal",
                                "JPMS exports only to named ZLink modules.");
        var expected = new TreeSet<>(scanned);
        expected.addAll(excluded.keySet());
        for (var entry : inventory.required("separatelyScannedPackages")) {
            expected.add(entry.required("name").asText());
        }
        assertEquals(
                expected,
                JvmTerminatorInventory.names(inventory.required("publishedPackages")),
                "JVM manifest package list differs from scan");
        var recordedExclusions = new HashMap<String, String>();
        for (var entry : inventory.required("excludedPackages")) {
            var name = entry.required("name").asText();
            assertNull(
                    recordedExclusions.put(name, entry.required("reason").asText()),
                    "Duplicate excluded JVM package " + name);
        }
        assertEquals(excluded, recordedExclusions, "JVM excluded packages");
        var excludedBindings = inventory.required("excludedBuildBindings");
        assertEquals(1, excludedBindings.size(), "JVM excluded included-build bindings");
        assertEquals("systems.zlink:zlink", excludedBindings.get(0).required("name").asText());
        assertEquals(
                "The included build supplies the local binding dependency and is not a Framework Maven publication.",
                excludedBindings.get(0).required("reason").asText());
        var bindingSettings =
                Files.readString(
                        JvmTerminatorInventory.repositoryRoot()
                                .resolve(
                                        "framework/languages/java/gradle/zlink-local-packages.settings.gradle.kts"));
        assertTrue(bindingSettings.contains("includeBuild(file(zlinkBindingsSource))"));
        assertTrue(bindingSettings.contains("substitute(module(\"systems.zlink:zlink\"))"));
        for (var anchor : List.of(MeshMonitorEvent.class, ZLinkJsonDiagnostic.class)) {
            var output =
                    Path.of(anchor.getProtectionDomain().getCodeSource().getLocation().toURI());
            var modules = ModuleFinder.of(output).findAll();
            assertEquals(1, modules.size(), "Expected one excluded JPMS module in " + output);
            var module = modules.iterator().next().descriptor();
            assertFalse(
                    module.isAutomatic()
                            || module.exports().stream().anyMatch(export -> !export.isQualified()),
                    module.name() + " exposes a public package and must be scanned");
        }
        var publications = System.getProperty("zlink.framework.publishedPackages");
        assertNotNull(publications, "Gradle must supply the Maven publication list");
        assertEquals(
                List.copyOf(expected),
                List.of(publications.split(",")),
                "JVM published package list differs from scan");
    }

    @Test
    void javaSharedPackagesMatchManifest() throws Exception {
        var inventory = JvmTerminatorInventory.packageLanguage("shared", "Java");
        var outputs = List.of("zlink-framework-provider-abstractions", "zlink-framework-testkit");
        JvmTerminatorInventory.assertFilter(
                inventory, Map.of("namePrefix", "ZLink", "nameSuffix", "Call", "outputs", outputs));
        JvmTerminatorInventory.assertOutputFilter(
                inventory, outputs, ZLinkStoreKey.class, FakeZLinkBackendAdapterFactory.class);
        var surface =
                JvmTerminatorInventory.javaSurface(
                        ZLinkStoreKey.class, FakeZLinkBackendAdapterFactory.class);
        JvmTerminatorInventory.assertPackageSurface(
                inventory,
                "Java",
                surface,
                type -> JvmTerminatorInventory.matches(type, "ZLink", "Call"),
                Set.of(),
                Map.of(),
                method -> false);
    }

    private static List<String> cells(String line) {
        String[] cells = line.split("\\|", -1);
        return Arrays.stream(cells, 1, cells.length - 1).map(String::strip).toList();
    }
}
