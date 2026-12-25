package systems.zlink.runtime.nativeapi;

import java.lang.foreign.SymbolLookup;
import java.lang.foreign.Arena;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.ReadOnlyFileSystemException;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

final class LibraryLoader {
    private static final String NATIVE_CACHE_ENV = "ZLINK_JAVA_NATIVE_CACHE";
    private static final String DEPENDENCY_INDEX = "dependencies.list";
    private static final Object LOCK = new Object();
    private static final List<Path> LOADED_LIBRARY_PATHS = new ArrayList<>();
    private static volatile SymbolLookup LOOKUP;

    private LibraryLoader() {}

    public static SymbolLookup lookup() {
        SymbolLookup lookup = LOOKUP;
        if (lookup != null) {
            return lookup;
        }
        synchronized (LOCK) {
            lookup = LOOKUP;
            if (lookup != null) {
                return lookup;
            }
            String path = System.getenv("ZLINK_LIBRARY_PATH");
            if (path != null && !path.isEmpty()) {
                Path p = Path.of(path);
                if (!p.isAbsolute())
                    p = p.toAbsolutePath();
                System.load(p.toString());
                rememberLoaded(p);
                LOOKUP = combinedLookup();
                return LOOKUP;
            }
            try {
                loadFromResources();
                LOOKUP = combinedLookup();
                return LOOKUP;
            } catch (UnsatisfiedLinkError e) {
                System.loadLibrary("zlink");
                LOOKUP = combinedLookup();
                return LOOKUP;
            }
        }
    }

    private static void loadFromResources() {
        String os = normalizeOs(System.getProperty("os.name"));
        String arch = normalizeArch(System.getProperty("os.arch"));
        try {
            List<String> dependencies = dependencyNames(os, arch);
            Path extracted = extractNativeBundle(os, arch, dependencies);
            if ("windows".equals(os))
                preloadWindowsDeps(extracted, dependencies);
            System.load(extracted.toAbsolutePath().toString());
            rememberLoaded(extracted);
        } catch (IOException e) {
            throw new UnsatisfiedLinkError("failed to load zlink native resource: " + e.getMessage());
        }
    }

    private static Path extractNativeBundle(String os, String arch,
            List<String> dependencies) throws IOException {
        try {
            return extractCachedBundle(os, arch, dependencies, nativeCacheRoot());
        } catch (IOException | SecurityException | InvalidPathException
                 | ReadOnlyFileSystemException ignored) {
            return extractTemporaryBundle(os, arch, dependencies);
        }
    }

    static Path extractCachedBundle(String os, String arch, List<String> dependencies,
            Path cacheRoot) throws IOException {
        String libFile = libraryFileName(os);
        Path extracted = extractCachedResource(
                resourcePath(os, arch, libFile), libFile, cacheRoot);
        for (String dep : dependencies) {
            String resourcePath = resourcePath(os, arch, dep);
            placeCachedResource(resourcePath, dep, extracted.getParent(),
                    digestResource(resourcePath));
        }
        return extracted;
    }

    static Path extractCachedResource(String resourcePath, String fileName,
            Path cacheRoot) throws IOException {
        ResourceDigest digest = digestResource(resourcePath);
        return placeCachedResource(resourcePath, fileName,
                cacheRoot.resolve(digest.sha256()), digest);
    }

    private static Path placeCachedResource(String resourcePath, String fileName,
            Path cacheDir, ResourceDigest expected) throws IOException {
        Files.createDirectories(cacheDir);
        Path target = cacheDir.resolve(fileName);
        if (matches(target, expected))
            return target;

        // Processes in containers can share the cache and have the same process ID.
        Path temporary = cacheDir.resolve(fileName + "." + UUID.randomUUID() + ".tmp");
        try {
            try (InputStream in = openRequiredResource(resourcePath)) {
                Files.copy(in, temporary);
            }
            if (!matches(temporary, expected))
                throw new IOException("native resource changed while extracting: "
                        + resourcePath);
            // One step replaces a broken entry, so no process finds the entry missing or partial.
            Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException failure) {
            // Windows does not replace a file that another process has loaded.
            if (!matches(target, expected))
                throw failure;
        } finally {
            Files.deleteIfExists(temporary);
        }
        return target;
    }

    private static Path extractTemporaryBundle(String os, String arch,
            List<String> dependencies) throws IOException {
        Path tempDir = Files.createTempDirectory("zlink-native-");
        tempDir.toFile().deleteOnExit();
        String libFile = libraryFileName(os);
        Path extracted = copyTemporaryResource(
                resourcePath(os, arch, libFile), libFile, tempDir);
        for (String dep : dependencies)
            copyTemporaryResource(resourcePath(os, arch, dep), dep, tempDir);
        return extracted;
    }

    private static Path copyTemporaryResource(String resourcePath, String fileName,
            Path tempDir) throws IOException {
        Path target = tempDir.resolve(fileName);
        try (InputStream in = openRequiredResource(resourcePath)) {
            Files.copy(in, target, StandardCopyOption.REPLACE_EXISTING);
        }
        target.toFile().deleteOnExit();
        return target;
    }

    private static ResourceDigest digestResource(String resourcePath) throws IOException {
        try (InputStream in = openRequiredResource(resourcePath)) {
            return digest(in);
        }
    }

    private static ResourceDigest digest(InputStream in) throws IOException {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError("SHA-256 is required by the Java runtime", e);
        }
        long size = 0;
        byte[] buffer = new byte[64 * 1024];
        int read;
        while ((read = in.read(buffer)) != -1) {
            digest.update(buffer, 0, read);
            size += read;
        }
        return new ResourceDigest(HexFormat.of().formatHex(digest.digest()), size);
    }

    private static InputStream openRequiredResource(String resourcePath)
            throws IOException {
        InputStream in = LibraryLoader.class.getResourceAsStream(resourcePath);
        if (in == null)
            throw new FileNotFoundException(
                    "zlink native resource not found: " + resourcePath);
        return in;
    }

    private static Path nativeCacheRoot() {
        String configured = System.getenv(NATIVE_CACHE_ENV);
        if (configured != null && !configured.isEmpty())
            return Path.of(configured);
        return Path.of(System.getProperty("user.home", "."), ".cache", "zlink", "native");
    }

    private static boolean matches(Path path, ResourceDigest expected) throws IOException {
        if (!Files.isRegularFile(path) || Files.size(path) != expected.size())
            return false;
        try (InputStream in = Files.newInputStream(path)) {
            return digest(in).equals(expected);
        }
    }

    /** The files that the library needs in its own folder; none when the platform has no list. */
    static List<String> dependencyNames(String os, String arch) throws IOException {
        String resourcePath = resourcePath(os, arch, DEPENDENCY_INDEX);
        Set<String> names = new LinkedHashSet<>();
        try (InputStream in = LibraryLoader.class.getResourceAsStream(resourcePath)) {
            if (in == null)
                return List.of();
            for (String line : new String(in.readAllBytes(),
                    java.nio.charset.StandardCharsets.UTF_8).split("\\R")) {
                String name = line.trim();
                if (name.isEmpty())
                    continue;
                if (!Path.of(name).getFileName().toString().equals(name))
                    throw new IOException("invalid native dependency name: " + name);
                String dependency = resourcePath(os, arch, name);
                // Not a link error: lookup() would answer it with another library.
                if (LibraryLoader.class.getResource(dependency) == null)
                    throw new IllegalStateException("zlink native dependency not found: "
                            + dependency + ", listed in " + resourcePath);
                names.add(name);
            }
        }
        return List.copyOf(names);
    }

    private record ResourceDigest(String sha256, long size) {}

    private static void rememberLoaded(Path path) {
        LOADED_LIBRARY_PATHS.add(path.toAbsolutePath().normalize());
    }

    private static SymbolLookup combinedLookup() {
        List<SymbolLookup> lookups = new ArrayList<>();
        for (Path path : LOADED_LIBRARY_PATHS) {
            try {
                lookups.add(SymbolLookup.libraryLookup(path, Arena.global()));
            } catch (IllegalArgumentException | IllegalStateException
                     | UnsatisfiedLinkError ignored) {
            }
        }
        lookups.add(SymbolLookup.loaderLookup());
        return name -> {
            for (SymbolLookup lookup : lookups) {
                Optional<java.lang.foreign.MemorySegment> symbol = lookup.find(name);
                if (symbol.isPresent()) {
                    return symbol;
                }
            }
            return Optional.empty();
        };
    }

    private static void preloadWindowsDeps(Path library, List<String> dependencies) {
        for (String dep : dependencies) {
            try {
                System.load(library.resolveSibling(dep).toAbsolutePath().toString());
            } catch (UnsatisfiedLinkError ignored) {
            }
        }
    }

    private static String normalizeOs(String name) {
        String os = name.toLowerCase();
        if (os.contains("win"))
            return "windows";
        if (os.contains("mac") || os.contains("darwin"))
            return "darwin";
        if (os.contains("linux"))
            return "linux";
        return os.replaceAll("\\s+", "");
    }

    private static String normalizeArch(String arch) {
        String a = arch.toLowerCase();
        if (a.equals("amd64") || a.equals("x86_64"))
            return "x86_64";
        if (a.equals("aarch64") || a.equals("arm64"))
            return "aarch64";
        return a.replaceAll("\\s+", "");
    }

    private static String libraryFileName(String os) {
        if ("windows".equals(os))
            return "zlink.dll";
        if ("darwin".equals(os))
            return "libzlink.dylib";
        return "libzlink.so";
    }

    private static String resourcePath(String os, String arch, String fileName) {
        return "/native/" + os + "-" + arch + "/" + fileName;
    }

}
