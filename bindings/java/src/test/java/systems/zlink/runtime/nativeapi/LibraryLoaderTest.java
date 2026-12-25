package systems.zlink.runtime.nativeapi;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

class LibraryLoaderTest {
    private static final String RESOURCE =
            "/systems/zlink/runtime/nativeapi/native-test.bin";
    private static final String FILE_NAME = "libzlink-test.so";
    private static final long PROBE_TIMEOUT_SECONDS = 30;
    private static final String OLD_CORE_LIBRARY_ENV = "ZLINK_TEST_OLD_CORE_LIBRARY";

    @TempDir
    Path temporaryDirectory;

    @Test
    void reusesOneContentAddressedCacheEntryWithoutCreatingNativeTempDirectory()
            throws Exception {
        Path cacheRoot = temporaryDirectory.resolve("cache");
        Set<Path> tempDirectoriesBefore = nativeTempDirectories();

        Path first = LibraryLoader.extractCachedResource(RESOURCE, FILE_NAME, cacheRoot);
        Path second = LibraryLoader.extractCachedResource(RESOURCE, FILE_NAME, cacheRoot);

        assertEquals(first, second);
        assertEquals(HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(resourceBytes())),
                first.getParent().getFileName().toString());
        try (Stream<Path> cachedFiles = Files.list(first.getParent())) {
            assertEquals(1, cachedFiles.filter(Files::isRegularFile).count());
        }
        assertEquals(tempDirectoriesBefore, nativeTempDirectories());
    }

    @Test
    void replacesCacheEntryThatDiffersFromTheResource() throws IOException {
        Path cacheRoot = temporaryDirectory.resolve("cache");
        Path extracted = LibraryLoader.extractCachedResource(RESOURCE, FILE_NAME, cacheRoot);
        for (byte[] broken : brokenCopies(resourceBytes())) {
            Files.write(extracted, broken);

            Path repaired = LibraryLoader.extractCachedResource(RESOURCE, FILE_NAME, cacheRoot);

            assertEquals(extracted, repaired);
            assertArrayEquals(resourceBytes(), Files.readAllBytes(repaired));
        }
    }

    @Test
    void replacesCachedDependencyThatDiffersFromTheResource() throws IOException {
        Path cacheRoot = temporaryDirectory.resolve("cache");
        List<String> dependencies = LibraryLoader.dependencyNames("darwin", "test");
        Path library = LibraryLoader.extractCachedBundle(
                "darwin", "test", dependencies, cacheRoot);
        for (String name : dependencies) {
            byte[] expected = resourceBytes("/native/darwin-test/" + name);
            for (byte[] broken : brokenCopies(expected)) {
                Files.write(library.resolveSibling(name), broken);

                LibraryLoader.extractCachedBundle("darwin", "test", dependencies, cacheRoot);

                assertArrayEquals(expected, Files.readAllBytes(library.resolveSibling(name)));
            }
        }
        try (Stream<Path> cachedFiles = Files.list(library.getParent())) {
            assertEquals(3, cachedFiles.count(), "no temporary file may stay in the cache");
        }
    }

    // A file that an earlier run did not finish, and a changed file of the same size.
    private static List<byte[]> brokenCopies(byte[] content) {
        byte[] changed = content.clone();
        changed[0] ^= 1;
        return List.of(Arrays.copyOf(content, content.length / 2), changed);
    }

    @Test
    void processesThatExtractAtTheSameTimeFindCompleteFiles() throws Exception {
        Path cacheRoot = temporaryDirectory.resolve("cache");
        int probes = 4;
        List<Process> processes = new ArrayList<>();
        try {
            for (int i = 0; i < probes; i++) {
                processes.add(probe(LibraryLoaderConcurrentProbe.class, List.of(), "",
                        cacheRoot.toString(), Integer.toString(probes)).start());
            }
            for (Process process : processes) {
                ProcessResult result = finish(process);
                assertEquals(0, result.exitCode(), result.output());
            }
        } finally {
            processes.forEach(Process::destroyForcibly);
        }
    }

    // On Windows an open file cannot be replaced, like a library that another process has loaded.
    @Test
    void loadsWhileBrokenCacheEntriesAreInUse() throws Exception {
        Path cacheRoot = temporaryDirectory.resolve("cache");
        ProcessResult first = runLoader(cacheRoot, List.of(), "");
        assertEquals(0, first.exitCode(), first.output());
        List<Path> cached;
        try (Stream<Path> entries = Files.walk(cacheRoot)) {
            cached = entries.filter(Files::isRegularFile).toList();
        }
        assertFalse(cached.isEmpty());
        List<RandomAccessFile> users = new ArrayList<>();
        try {
            for (Path file : cached) {
                Files.write(file, new byte[(int) Files.size(file)]);
                users.add(new RandomAccessFile(file.toFile(), "r"));
            }

            ProcessResult second = runLoader(cacheRoot, List.of(), "");

            assertEquals(0, second.exitCode(), second.output());
        } finally {
            for (RandomAccessFile user : users)
                user.close();
        }
    }

    @Test
    void namesTheListedDependencyThatTheJarLacks() throws Exception {
        for (String os : List.of("linux", "darwin", "windows")) {
            Path natives = Files.createDirectories(
                    temporaryDirectory.resolve("jar/native/" + os + "-incomplete"));
            for (String library : List.of("libzlink.so", "libzlink.dylib", "zlink.dll"))
                Files.writeString(natives.resolve(library), "not a library");
            Files.writeString(natives.resolve("dependencies.list"), "libabsent-3.lib\n");
        }

        ProcessResult result = runLoader(temporaryDirectory.resolve("cache"),
                List.of("-Dos.arch=incomplete"),
                File.pathSeparator + temporaryDirectory.resolve("jar"));

        assertTrue(result.exitCode() != 0, result.output());
        assertTrue(result.output().contains("-incomplete/libabsent-3.lib"), result.output());
    }

    @Test
    void extractsListedDependenciesNextToTheMacLibraryUnchanged() throws IOException {
        // Fake resources in src/test/resources/native/darwin-test.
        List<String> dependencies = LibraryLoader.dependencyNames("darwin", "test");
        Path library = LibraryLoader.extractCachedBundle(
                "darwin", "test", dependencies, temporaryDirectory.resolve("cache"));

        assertEquals(List.of("libcrypto.3.dylib", "libssl.3.dylib"), dependencies);
        assertEquals("libzlink.dylib", library.getFileName().toString());
        for (String name : List.of("libzlink.dylib", "libcrypto.3.dylib", "libssl.3.dylib")) {
            assertArrayEquals(resourceBytes("/native/darwin-test/" + name),
                    Files.readAllBytes(library.resolveSibling(name)));
        }
        assertEquals(List.of(), LibraryLoader.dependencyNames("linux", "test"));
    }

    @Test
    void loadsThroughTempFallbackWhenConfiguredCacheCannotBeCreated() throws Exception {
        Path unusableCache = temporaryDirectory.resolve("cache-is-a-file");
        Files.writeString(unusableCache, "not a directory");
        ProcessResult result = runLoader(unusableCache, List.of(), "");
        assertEquals(0, result.exitCode(), result.output());
    }

    @Test
    void compatibleCoreCreatesContextBeforeAnySnapshot() throws Exception {
        ProcessResult result = runContextProbe(null);
        assertEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains("CONTEXT_CREATED"), result.output());
    }

    @Test
    @EnabledIfEnvironmentVariable(named = OLD_CORE_LIBRARY_ENV, matches = ".+")
    void coreWithoutSnapshotExportIsRejectedBeforeContextCreation() throws Exception {
        ProcessResult result = runContextProbe(System.getenv(OLD_CORE_LIBRARY_ENV));
        assertTrue(result.exitCode() != 0, result.output());
        assertTrue(
                result.output()
                        .contains(
                                "Missing native symbol 'zlink_socket_connection_attempts_snapshot'"),
                result.output());
        assertFalse(result.output().contains("CONTEXT_CREATED"), result.output());
    }

    private ProcessResult runContextProbe(String library) throws Exception {
        ProcessBuilder builder = probe(ConnectionContextProbe.class, List.of(), "");
        if (library != null) builder.environment().put("ZLINK_LIBRARY_PATH", library);
        return finish(builder.start());
    }

    private ProcessResult runLoader(Path cacheRoot, List<String> vmArgs,
            String extraClassPath) throws Exception {
        // An installed library must not answer when the packaged one does not load.
        List<String> allVmArgs = new ArrayList<>(vmArgs);
        allVmArgs.add("-Djava.library.path=" + temporaryDirectory.resolve("no-libraries"));
        ProcessBuilder builder =
                probe(LibraryLoaderFallbackProbe.class, allVmArgs, extraClassPath);
        builder.environment().put("ZLINK_JAVA_NATIVE_CACHE", cacheRoot.toString());
        builder.environment().remove("ZLINK_LIBRARY_PATH");
        return finish(builder.start());
    }

    private static ProcessBuilder probe(Class<?> main, List<String> vmArgs,
            String extraClassPath, String... args) {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.addAll(vmArgs);
        command.addAll(List.of("--enable-native-access=ALL-UNNAMED", "-cp",
                System.getProperty("java.class.path") + extraClassPath, main.getName()));
        command.addAll(List.of(args));
        return new ProcessBuilder(command).redirectErrorStream(true);
    }

    private static ProcessResult finish(Process process) throws Exception {
        if (!process.waitFor(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            fail("loader probe did not terminate");
        }
        return new ProcessResult(
                process.exitValue(),
                new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
    }

    private record ProcessResult(int exitCode, String output) {}

    private byte[] resourceBytes() throws IOException {
        return resourceBytes(RESOURCE);
    }

    private byte[] resourceBytes(String resource) throws IOException {
        try (var in = LibraryLoaderTest.class.getResourceAsStream(resource)) {
            if (in == null)
                throw new IOException("missing test resource: " + resource);
            return in.readAllBytes();
        }
    }

    private Set<Path> nativeTempDirectories() throws IOException {
        Path systemTemp = Path.of(System.getProperty("java.io.tmpdir"));
        try (Stream<Path> entries = Files.list(systemTemp)) {
            return entries.filter(Files::isDirectory)
                    .filter(path -> path.getFileName().toString()
                            .startsWith("zlink-native-"))
                    .collect(Collectors.toSet());
        }
    }
}
