package systems.zlink.framework;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;

public final class JvmTerminatorInventory {
    private static final String MANIFEST_PATH = "framework/doc/contract-inventory/terminators.json";
    static final String SPEC_PATH =
            "framework/doc/framework/common/spec/server/01-execution/01-submit-and-completion.ko.md";

    private JvmTerminatorInventory() {}

    static Path repositoryRoot() {
        for (Path path = Path.of("").toAbsolutePath(); path != null; path = path.getParent()) {
            if (Files.isRegularFile(path.resolve("framework/languages/java/settings.gradle.kts"))
                    && Files.isRegularFile(path.resolve(SPEC_PATH))) {
                return path;
            }
        }
        throw new IllegalStateException("Repository root containing " + SPEC_PATH + " not found");
    }

    public static JsonNode language(String language) throws IOException {
        return new ObjectMapper()
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .readTree(repositoryRoot().resolve(MANIFEST_PATH).toFile())
                .required("languages")
                .required(language);
    }

    public static Class<?> loadClass(String name, Class<?> anchor) {
        try {
            return Class.forName(name, false, anchor.getClassLoader());
        } catch (ClassNotFoundException error) {
            throw new AssertionError("Cannot load " + name, error);
        }
    }

    public static boolean isPublicType(Class<?> type) {
        for (Class<?> enclosing = type;
                enclosing != null;
                enclosing = enclosing.getEnclosingClass()) {
            if (!Modifier.isPublic(enclosing.getModifiers()) || enclosing.isSynthetic()) {
                return false;
            }
        }
        return true;
    }

    public static List<Method> publicMethods(Class<?> type) {
        return Arrays.stream(type.getMethods())
                .filter(method -> !method.isSynthetic() && !method.isBridge())
                .toList();
    }

    public static void assertSurface(
            JsonNode language,
            Map<Class<?>, List<Method>> surface,
            String prefix,
            String suffix,
            Set<String> emptyTerminatorTypes,
            Map<String, Class<?>> javaBlockingTypes) {
        assertSurface(language, surface, prefix, suffix, emptyTerminatorTypes, javaBlockingTypes, Method::getName);
    }

    public static void assertSurface(
            JsonNode language,
            Map<Class<?>, List<Method>> surface,
            String prefix,
            String suffix,
            Set<String> emptyTerminatorTypes,
            Map<String, Class<?>> javaBlockingTypes,
            Function<Method, String> methodName) {
        JsonNode filter = language.required("callTypeFilter");
        assertEquals(prefix, text(filter.required("namePrefix")));
        assertEquals(suffix, text(filter.required("nameSuffix")));

        JsonNode rows = language.required("callTypes");
        assertTrue(rows.isArray(), "callTypes must be an array");
        Map<String, JsonNode> expected = new TreeMap<>();
        Set<String> emptyRows = new TreeSet<>();
        Map<String, String> blockingRows = new TreeMap<>();
        for (JsonNode row : rows) {
            String name = text(row.required("type"));
            assertFalse(expected.containsKey(name), "Duplicate manifest call type " + name);
            expected.put(name, row);
            if (names(row.required("terminators")).isEmpty()) {
                emptyRows.add(name);
            }
            if (row.has("javaBlockingType")) {
                blockingRows.put(name, text(row.required("javaBlockingType")));
            }
        }
        assertEquals(emptyTerminatorTypes, emptyRows, "Call types with empty terminators");
        Map<String, String> expectedBlockingRows = new TreeMap<>();
        javaBlockingTypes.forEach(
                (wrapper, owner) -> expectedBlockingRows.put(wrapper, owner.getName()));
        assertEquals(expectedBlockingRows, blockingRows, "Kotlin call types using Java blocking");

        JsonNode terminators = language.required("terminators");
        Set<String> sectionNames =
                Set.of(
                        text(terminators.required("async")),
                        text(terminators.required("blocking")),
                        text(terminators.required("yield")));
        Map<String, Class<?>> actual = new TreeMap<>();
        List<String> differences = new ArrayList<>();
        surface.forEach(
                (type, methods) -> {
                    if (type.isInterface()
                            && type.getSimpleName().startsWith(prefix)
                            && type.getSimpleName().endsWith(suffix)) {
                        actual.put(type.getName(), type);
                    } else {
                        methods.stream()
                                .map(methodName)
                                .filter(sectionNames::contains)
                                .distinct()
                                .sorted()
                                .forEach(
                                        name ->
                                                differences.add(
                                                        type.getName()
                                                                + "."
                                                                + name
                                                                + ": §16 method is outside the call"
                                                                + " type filter"));
                    }
                });

        assertFalse(actual.isEmpty() && expected.isEmpty(), "Public call inventory is empty");
        for (String type : difference(actual.keySet(), expected.keySet())) {
            differences.add(type + ": public call type is missing from " + MANIFEST_PATH);
        }
        for (String type : difference(expected.keySet(), actual.keySet())) {
            differences.add(type + ": manifest call type is missing from the public API");
        }

        actual.forEach(
                (name, type) -> {
                    JsonNode row = expected.get(name);
                    if (row == null) {
                        return;
                    }
                    Set<String> expectedNames = names(row.required("terminators"));
                    for (String method : difference(expectedNames, sectionNames)) {
                        differences.add(
                                name + "." + method + ": manifest terminator is absent from §16");
                    }
                    if (row.has("otherMethods")) {
                        for (String method : names(row.required("otherMethods"))) {
                            if (sectionNames.contains(method)) {
                                differences.add(
                                        name
                                                + "."
                                                + method
                                                + ": §16 terminator is listed as another method");
                            }
                            expectedNames.add(method);
                        }
                    }

                    Set<String> actualNames = new TreeSet<>();
                    for (Method method : surface.get(type)) {
                        if (Modifier.isStatic(method.getModifiers())) {
                            continue;
                        }
                        String exposedName = methodName.apply(method);
                        if (!returnsCallBuilder(type, method)) {
                            actualNames.add(exposedName);
                        } else if (sectionNames.contains(exposedName)) {
                            differences.add(
                                    name
                                            + "."
                                            + exposedName
                                            + ": §16 terminator returns a call builder");
                        }
                    }

                    Class<?> javaOwner = javaBlockingTypes.get(name);
                    if (javaOwner != null) {
                        String blocking = text(terminators.required("blocking"));
                        if (actualNames.contains(blocking)) {
                            differences.add(
                                    name
                                            + "."
                                            + blocking
                                            + ": blocking method belongs to "
                                            + javaOwner.getName());
                        }
                        if (publicMethods(javaOwner).stream()
                                .anyMatch(
                                        method ->
                                                method.getName().equals(blocking)
                                                        && !Modifier.isStatic(method.getModifiers())
                                                        && !returnsCallBuilder(
                                                                javaOwner, method))) {
                            actualNames.add(blocking);
                        } else {
                            differences.add(
                                    javaOwner.getName()
                                            + "."
                                            + blocking
                                            + ": missing Java blocking method for "
                                            + name);
                        }
                    }

                    for (String method : difference(expectedNames, actualNames)) {
                        differences.add(
                                name
                                        + "."
                                        + method
                                        + ": manifest method is missing from the public call type");
                    }
                    for (String method : difference(actualNames, expectedNames)) {
                        differences.add(
                                name
                                        + "."
                                        + method
                                        + ": unexpected public call method is absent from the"
                                        + " manifest");
                    }
                });
        differences.sort(String::compareTo);
        assertTrue(differences.isEmpty(), String.join(System.lineSeparator(), differences));
    }

    static String text(JsonNode value) {
        assertTrue(
                value.isTextual() && !value.textValue().isBlank(), "Expected a name, got " + value);
        return value.textValue();
    }

    private static Set<String> names(JsonNode values) {
        assertTrue(values.isArray(), "Expected an array, got " + values);
        Set<String> names = new TreeSet<>();
        for (JsonNode value : values) {
            assertTrue(names.add(text(value)), "Duplicate method name " + value);
        }
        return names;
    }

    private static Set<String> difference(Set<String> left, Set<String> right) {
        Set<String> result = new TreeSet<>(left);
        result.removeAll(right);
        return result;
    }

    private static boolean returnsCallBuilder(Class<?> callType, Method method) {
        return method.getReturnType() == callType
                || method.getReturnType() == method.getDeclaringClass();
    }
}
