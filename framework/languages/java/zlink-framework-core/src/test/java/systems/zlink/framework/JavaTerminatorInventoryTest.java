package systems.zlink.framework;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.configuration.ZLinkFrameworkOptions;

import java.lang.module.ModuleFinder;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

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
        Class<?> anchor = ZLinkFrameworkOptions.class;
        Path output = Path.of(anchor.getProtectionDomain().getCodeSource().getLocation().toURI());
        var module = ModuleFinder.of(output).find("systems.zlink.framework").orElseThrow();
        Set<String> exports =
                module.descriptor().exports().stream()
                        .filter(export -> !export.isQualified())
                        .map(export -> export.source())
                        .collect(Collectors.toSet());

        Map<Class<?>, List<Method>> surface = new HashMap<>();
        try (var reader = module.open();
                var entries = reader.list()) {
            for (String entry : entries.filter(name -> name.endsWith(".class")).toList()) {
                int separator = entry.lastIndexOf('/');
                if (separator < 0
                        || !exports.contains(entry.substring(0, separator).replace('/', '.'))) {
                    continue;
                }
                String name =
                        entry.substring(0, entry.length() - ".class".length()).replace('/', '.');
                Class<?> type = JvmTerminatorInventory.loadClass(name, anchor);
                if (JvmTerminatorInventory.isPublicType(type)) {
                    surface.put(type, JvmTerminatorInventory.publicMethods(type));
                }
            }
        }

        JvmTerminatorInventory.assertSurface(
                JvmTerminatorInventory.language("Java"),
                surface,
                CALL_TYPE_PREFIX,
                CALL_TYPE_SUFFIX,
                EMPTY_TERMINATOR_TYPES,
                Map.of());
    }

    private static List<String> cells(String line) {
        String[] cells = line.split("\\|", -1);
        return Arrays.stream(cells, 1, cells.length - 1).map(String::strip).toList();
    }
}
