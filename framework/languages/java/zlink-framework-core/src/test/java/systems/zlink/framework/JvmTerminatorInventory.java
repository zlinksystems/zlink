package systems.zlink.framework;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.lang.module.ModuleFinder;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.WildcardType;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;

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
        return manifest().required("languages").required(language);
    }

    public static JsonNode packageLanguage(String packageName, String language) throws IOException {
        return manifest()
                .required("packages")
                .required(packageName)
                .required("languages")
                .required(language);
    }

    private static JsonNode manifest() throws IOException {
        return new ObjectMapper()
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .readTree(repositoryRoot().resolve(MANIFEST_PATH).toFile());
    }

    public static void assertFilter(JsonNode inventory, Map<String, ?> filter) {
        assertEquals(new ObjectMapper().valueToTree(filter), inventory.required("callTypeFilter"));
    }

    static void assertOutputFilter(JsonNode inventory, List<String> expected, Class<?>... anchors)
            throws Exception {
        assertEquals(
                new TreeSet<>(expected),
                names(inventory.required("callTypeFilter").required("outputs")));
        var actual = new TreeSet<String>();
        for (Class<?> anchor : anchors) {
            Path output =
                    Path.of(anchor.getProtectionDomain().getCodeSource().getLocation().toURI());
            Path project = output;
            while (project != null && !Files.isRegularFile(project.resolve("build.gradle.kts"))) {
                project = project.getParent();
            }
            assertTrue(
                    project != null,
                    "Cannot resolve Gradle project output for " + anchor.getName());
            if (Files.exists(output.resolve("module-info.class"))) {
                var modules = ModuleFinder.of(output).findAll();
                assertEquals(1, modules.size(), "Expected one JPMS module in " + output);
                assertFalse(
                        modules.iterator().next().descriptor().isAutomatic(),
                        "Automatic module " + output);
            }
            actual.add(project.getFileName().toString());
        }
        assertEquals(
                new TreeSet<>(expected),
                actual,
                "Manifest outputs must identify scanned Gradle class outputs");
    }

    public static String outputId(Class<?> anchor) throws URISyntaxException {
        Path output = Path.of(anchor.getProtectionDomain().getCodeSource().getLocation().toURI());
        for (Path project = output; project != null; project = project.getParent()) {
            if (Files.isRegularFile(project.resolve("build.gradle.kts")))
                return project.getFileName().toString();
        }
        throw new AssertionError("Cannot resolve Gradle project output for " + anchor.getName());
    }

    public static boolean matches(Class<?> type, String prefix, String suffix) {
        return type.getSimpleName().startsWith(prefix) && type.getSimpleName().endsWith(suffix);
    }

    static Map<Class<?>, List<Method>> javaSurface(Class<?>... anchors)
            throws IOException, URISyntaxException {
        Map<Class<?>, List<Method>> surface = new HashMap<>();
        Set<Path> scannedOutputs = new HashSet<>();
        for (Class<?> anchor : anchors) {
            var location = anchor.getProtectionDomain().getCodeSource().getLocation();
            Path output = Path.of(location.toURI());
            scannedOutputs.add(output.toRealPath());
            scanOutput(surface, anchor, output);
        }

        // Exported types and types reached through their return signatures are callable.
        var pending = new ArrayDeque<Type>();
        surface.values()
                .forEach(
                        methods ->
                                methods.forEach(
                                        method -> pending.add(method.getGenericReturnType())));
        var visited = new HashSet<Type>();
        while (!pending.isEmpty()) {
            Type type = pending.removeFirst();
            if (!visited.add(type)) continue;
            if (type instanceof ParameterizedType generic) {
                pending.add(generic.getRawType());
                pending.addAll(Arrays.asList(generic.getActualTypeArguments()));
            } else if (type instanceof WildcardType wildcard) {
                pending.addAll(Arrays.asList(wildcard.getUpperBounds()));
                pending.addAll(Arrays.asList(wildcard.getLowerBounds()));
            } else if (type instanceof GenericArrayType array) {
                pending.add(array.getGenericComponentType());
            } else if (type instanceof Class<?> returned) {
                if (returned.isArray()) {
                    pending.add(returned.componentType());
                } else if (returned.getPackageName().startsWith("systems.zlink.")) {
                    var codeSource = returned.getProtectionDomain().getCodeSource();
                    if (codeSource == null)
                        throw new AssertionError(
                                "ZLink return type has no output: " + returned.getName());
                    Path output = Path.of(codeSource.getLocation().toURI()).toRealPath();
                    if (!scannedOutputs.contains(output)) {
                        if (isExcludedOutput(output)) continue;
                        if (!isPublishedOutput(output)) {
                            throw new AssertionError(
                                    "Return type is outside scanned ZLink outputs: "
                                            + returned.getName());
                        }
                        continue;
                    }
                    if (!surface.containsKey(returned)) {
                        var methods = publicMethods(returned);
                        surface.put(returned, methods);
                        methods.forEach(method -> pending.add(method.getGenericReturnType()));
                    }
                } else if (returned.getProtectionDomain().getCodeSource() != null
                        && scannedOutputs.contains(
                                Path.of(
                                                returned.getProtectionDomain()
                                                        .getCodeSource()
                                                        .getLocation()
                                                        .toURI())
                                        .toRealPath())
                        && !surface.containsKey(returned)) {
                    var methods = publicMethods(returned);
                    surface.put(returned, methods);
                    methods.forEach(method -> pending.add(method.getGenericReturnType()));
                }
            }
        }
        assertFalse(surface.isEmpty(), "Java public surface is empty");
        return surface;
    }

    private static boolean isExcludedOutput(Path output) throws IOException {
        var language = language("Java");
        String file = output.getFileName().toString();
        String artifact =
                file.endsWith(".jar")
                        ? file.substring(0, file.length() - 4).replaceFirst("-\\d.*$", "")
                        : file;
        if (Files.isDirectory(output)) {
            for (Path project = output; project != null; project = project.getParent()) {
                if (Files.isRegularFile(project.resolve("build.gradle.kts"))) {
                    artifact = project.getFileName().toString();
                    break;
                }
            }
        }
        for (var exclusion : language.required("excludedPackages")) {
            if (artifact.equals(text(exclusion.required("name")))) return true;
        }
        for (var exclusion : language.required("excludedBuildBindings")) {
            String name = text(exclusion.required("name"));
            if (name.equals("systems.zlink:zlink")
                    && (artifact.equals("zlink") || output.toString().contains("/bindings/java/")))
                return true;
        }
        return false;
    }

    private static boolean isPublishedOutput(Path output) {
        String artifact = output.getFileName().toString();
        if (artifact.endsWith(".jar"))
            artifact = artifact.substring(0, artifact.length() - 4).replaceFirst("-\\d.*$", "");
        if (Files.isDirectory(output)) {
            for (Path project = output; project != null; project = project.getParent()) {
                if (Files.isRegularFile(project.resolve("build.gradle.kts"))) {
                    artifact = project.getFileName().toString();
                    break;
                }
            }
        }
        String packages = System.getProperty("zlink.framework.publishedPackages", "");
        return Arrays.asList(packages.split(",")).contains(artifact);
    }

    private static void scanOutput(
            Map<Class<?>, List<Method>> surface, Class<?> anchor, Path output) throws IOException {
        int previousSize = surface.size();
        if (Files.isDirectory(output) && !Files.exists(output.resolve("module-info.class"))) {
            // The classpath-only extensions publish all their public classes.
            try (var files = Files.walk(output)) {
                for (Path file :
                        files.filter(path -> path.toString().endsWith(".class")).toList()) {
                    addPublicClass(
                            surface, anchor, output.relativize(file).toString().replace('\\', '/'));
                }
            }
        } else {
            var modules = ModuleFinder.of(output).findAll();
            assertEquals(1, modules.size(), "Expected one Java module in " + output);
            var module = modules.iterator().next();
            var exports = new HashSet<String>();
            module.descriptor().exports().stream()
                    .filter(export -> !export.isQualified())
                    .forEach(export -> exports.add(export.source()));
            try (var reader = module.open();
                    var entries = reader.list()) {
                for (String entry : entries.filter(name -> name.endsWith(".class")).toList()) {
                    int separator = entry.lastIndexOf('/');
                    if (module.descriptor().isAutomatic()
                            || (separator >= 0
                                    && exports.contains(
                                            entry.substring(0, separator).replace('/', '.')))) {
                        addPublicClass(surface, anchor, entry);
                    }
                }
            }
        }
        assertTrue(surface.size() > previousSize, "No new public classes found in " + output);
    }

    private static void addPublicClass(
            Map<Class<?>, List<Method>> surface, Class<?> anchor, String entry) {
        if (entry.endsWith("package-info.class") || entry.endsWith("module-info.class")) return;
        String name = entry.substring(0, entry.length() - ".class".length()).replace('/', '.');
        Class<?> type = loadClass(name, anchor);
        if (isPublicType(type)) surface.put(type, publicMethods(type));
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
        assertSurface(
                language,
                surface,
                prefix,
                suffix,
                emptyTerminatorTypes,
                javaBlockingTypes,
                Method::getName);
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

        assertSurface(
                language,
                language.required("terminators"),
                surface,
                type -> type.isInterface() && matches(type, prefix, suffix),
                emptyTerminatorTypes,
                javaBlockingTypes,
                Map.of(),
                methodName,
                method -> false,
                false);
    }

    static void assertPackageSurface(
            JsonNode inventory,
            String language,
            Map<Class<?>, List<Method>> surface,
            Predicate<Class<?>> callFilter,
            Set<String> emptyTypes,
            Map<String, Set<String>> otherTerminators,
            Predicate<Method> callback)
            throws IOException {
        assertSurface(
                inventory,
                language(language).required("terminators"),
                surface,
                callFilter,
                emptyTypes,
                Map.of(),
                otherTerminators,
                Method::getName,
                callback,
                true);
    }

    public static void assertKotlinPackageMembers(
            JsonNode inventory,
            Map<Class<?>, List<Method>> surface,
            Predicate<Class<?>> callFilter,
            Set<String> emptyTypes,
            Map<String, Set<String>> otherTerminators,
            Function<Method, String> methodName)
            throws IOException {
        assertSurface(
                inventory,
                language("Kotlin").required("terminators"),
                surface,
                callFilter,
                emptyTypes,
                Map.of(),
                otherTerminators,
                methodName,
                method -> false,
                true);
    }

    public static Set<String> sectionNames(String language) throws IOException {
        return sectionNames(language(language).required("terminators"));
    }

    private static Set<String> sectionNames(JsonNode terminators) {
        return Set.of(
                text(terminators.required("async")),
                text(terminators.required("blocking")),
                text(terminators.required("yield")));
    }

    private static void assertSurface(
            JsonNode inventory,
            JsonNode terminators,
            Map<Class<?>, List<Method>> surface,
            Predicate<Class<?>> callFilter,
            Set<String> emptyTerminatorTypes,
            Map<String, Class<?>> javaBlockingTypes,
            Map<String, Set<String>> otherTerminators,
            Function<Method, String> methodName,
            Predicate<Method> callback,
            boolean allowEmpty) {
        JsonNode rows = inventory.required("callTypes");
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

        Set<String> sectionNames = sectionNames(terminators);
        Map<String, Class<?>> actual = new TreeMap<>();
        List<String> differences = new ArrayList<>();
        surface.forEach(
                (type, methods) -> {
                    if (isPublicType(type) && callFilter.test(type)) {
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

        assertFalse(
                !allowEmpty && actual.isEmpty() && expected.isEmpty(),
                "Public call inventory is empty");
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
                    Set<String> other = optionalNames(row, "otherMethods");
                    Set<String> exceptions = otherTerminators.getOrDefault(name, Set.of());
                    Set<String> sectionOtherNames = new TreeSet<>(other);
                    sectionOtherNames.retainAll(sectionNames);
                    assertEquals(
                            exceptions, sectionOtherNames, name + " non-contract §16 method names");
                    assertTrue(java.util.Collections.disjoint(exceptions, expectedNames), name);
                    expectedNames.addAll(other);

                    Set<String> actualNames = new TreeSet<>();
                    Set<String> actualCallbacks = new TreeSet<>();
                    Map<String, Map<String, Integer>> overloads = new TreeMap<>();
                    for (Method method : surface.get(type)) {
                        if (method.getDeclaringClass() == Object.class) continue;
                        String exposedName = methodName.apply(method);
                        if (Modifier.isStatic(method.getModifiers())
                                || returnsCallBuilder(type, method)) {
                            if (sectionNames.contains(exposedName)) {
                                differences.add(
                                        name
                                                + "."
                                                + exposedName
                                                + ": §16 terminator is static or returns a call builder");
                            }
                        } else {
                            boolean sectionMethod = sectionNames.contains(exposedName);
                            boolean isCallback = sectionMethod && callback.test(method);
                            if (sectionMethod) countOverload(overloads, exposedName, isCallback);
                            if (isCallback) actualCallbacks.add(exposedName);
                            else actualNames.add(exposedName);
                        }
                    }
                    assertEquals(
                            optionalNames(row, "callbackTerminators"),
                            actualCallbacks,
                            name + " callback terminators");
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
                        var blockingMethods =
                                publicMethods(javaOwner).stream()
                                        .filter(
                                                method ->
                                                        method.getName().equals(blocking)
                                                                && !Modifier.isStatic(
                                                                        method.getModifiers())
                                                                && !returnsCallBuilder(
                                                                        javaOwner, method))
                                        .toList();
                        if (!blockingMethods.isEmpty()) {
                            actualNames.add(blocking);
                            blockingMethods.forEach(
                                    method -> countOverload(overloads, blocking, false));
                        } else {
                            differences.add(
                                    javaOwner.getName()
                                            + "."
                                            + blocking
                                            + ": missing Java blocking method for "
                                            + name);
                        }
                    }

                    compareOverloads(row, name, overloads, differences);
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

    public static Set<String> optionalNames(JsonNode row, String field) {
        return row.has(field) ? names(row.required(field)) : Set.of();
    }

    public static Set<String> names(JsonNode values) {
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

    public static void countOverload(
            Map<String, Map<String, Integer>> overloads, String method, boolean callback) {
        var counts =
                overloads.computeIfAbsent(
                        method,
                        ignored -> {
                            var initial = new TreeMap<String, Integer>();
                            initial.put("regular", 0);
                            initial.put("callback", 0);
                            return initial;
                        });
        counts.merge(callback ? "callback" : "regular", 1, Integer::sum);
    }

    public static void compareOverloads(
            JsonNode row,
            String owner,
            Map<String, Map<String, Integer>> counts,
            List<String> differences) {
        var mapper = new ObjectMapper();
        var actual = mapper.createObjectNode();
        counts.forEach(
                (method, count) -> {
                    if (count.get("regular") > 1 || count.get("callback") > 1) {
                        actual.set(method, mapper.valueToTree(count));
                    }
                });
        var expected =
                row.has("overloadCounts") ? row.get("overloadCounts") : mapper.createObjectNode();
        var methods = new TreeSet<String>();
        actual.fieldNames().forEachRemaining(methods::add);
        expected.fieldNames().forEachRemaining(methods::add);
        for (String method : methods) {
            if (!java.util.Objects.equals(actual.get(method), expected.get(method))) {
                differences.add(
                        owner
                                + "."
                                + method
                                + ": overload counts public "
                                + actual.get(method)
                                + ", manifest "
                                + expected.get(method));
            }
        }
        if (!expected.isObject()) differences.add(owner + ": overloadCounts must be an object");
    }

    private static boolean returnsCallBuilder(Class<?> callType, Method method) {
        return method.getReturnType() == callType
                || method.getReturnType() == method.getDeclaringClass();
    }
}
