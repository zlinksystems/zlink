package systems.zlink.framework.runtime.streams;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.foreign.ValueLayout.JAVA_SHORT;

import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.streams.ZLinkConnectTokenClaims;

import java.io.IOException;
import java.io.InputStream;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

final class ZLinkUdpConnectTokenOpener {
    static final int TOKEN_BYTES = 2048;
    static final int KEY_BYTES = 32;
    private static final long ADDRESS_OFFSET = 3L * Long.BYTES;
    private static final long USER_DATA_OFFSET = ADDRESS_OFFSET + 256;
    private static final int USER_DATA_BYTES = 256;
    private static final long MAX_UNIX_SECONDS = 253402300799L;

    /** The platform folders under native/ in this JAR; build.gradle.kts packs the same ones. */
    static final List<String> BUNDLED_PLATFORMS =
            List.of("linux-x64", "linux-arm64", "macos-arm64", "win-x64");

    private ZLinkUdpConnectTokenOpener() {}

    static void ensureAvailable() {
        Native.ensureLoaded();
    }

    static Opened open(long protocolId, byte[] token, byte[] key, byte[] previousKey) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment input = arena.allocateFrom(JAVA_BYTE, token);
            MemorySegment nativeKey = arena.allocate(KEY_BYTES);
            MemorySegment output = arena.allocate(USER_DATA_OFFSET + USER_DATA_BYTES, Long.BYTES);
            try {
                if (!open(protocolId, input, nativeKey, key, output)
                        && (previousKey == null
                                || !open(protocolId, input, nativeKey, previousKey, output))) {
                    return null;
                }
                return readClaims(output);
            } finally {
                input.fill((byte) 0);
                output.fill((byte) 0);
            }
        }
    }

    private static boolean open(
            long protocolId,
            MemorySegment input,
            MemorySegment nativeKey,
            byte[] key,
            MemorySegment output) {
        nativeKey.copyFrom(MemorySegment.ofArray(key));
        try {
            return (int)
                            Native.open()
                                    .invokeExact(
                                            protocolId,
                                            input,
                                            input.byteSize(),
                                            nativeKey,
                                            nativeKey.byteSize(),
                                            output)
                    == 0;
        } catch (RuntimeException | Error failure) {
            throw failure;
        } catch (Throwable failure) {
            throw new IllegalStateException("UDP issuer open call failed", failure);
        } finally {
            nativeKey.fill((byte) 0);
        }
    }

    private static Opened readClaims(MemorySegment output) {
        MemorySegment address = output.asSlice(ADDRESS_OFFSET, 256);
        long end = 0;
        while (end < address.byteSize() && address.get(JAVA_BYTE, end) != 0) {
            end++;
        }
        if (end == 0 || end == address.byteSize()) return null;

        MemorySegment userData = output.asSlice(USER_DATA_OFFSET, USER_DATA_BYTES);
        long issued = userData.get(JAVA_LONG.withOrder(ByteOrder.LITTLE_ENDIAN), 0);
        long expires = output.get(JAVA_LONG, 2L * Long.BYTES);
        int length =
                Short.toUnsignedInt(
                        userData.get(JAVA_SHORT.withOrder(ByteOrder.LITTLE_ENDIAN), Long.BYTES));
        int applicationOffset = Long.BYTES + Short.BYTES;
        if (issued < 0
                || issued > MAX_UNIX_SECONDS
                || expires < 0
                || expires > MAX_UNIX_SECONDS
                || length > USER_DATA_BYTES - applicationOffset) {
            return null;
        }
        // The Framework issuer defines the length prefix and padding inside authenticated user
        // data.
        for (int i = applicationOffset + length; i < USER_DATA_BYTES; i++) {
            if (userData.get(JAVA_BYTE, i) != 0) return null;
        }
        return new Opened(
                new ZLinkConnectTokenClaims(
                        output.get(JAVA_LONG, 0),
                        address.getString(0),
                        Instant.ofEpochSecond(issued),
                        userData.asSlice(applicationOffset, length).toArray(JAVA_BYTE)),
                Instant.ofEpochSecond(expires));
    }

    record Opened(ZLinkConnectTokenClaims claims, Instant expiresAt) {}

    /** Names the bundled platform folder for the running OS and CPU, or null when unsupported. */
    static String bundledPlatform() {
        return bundledPlatform(
                System.getProperty("os.name", ""), System.getProperty("os.arch", ""));
    }

    static String bundledPlatform(String osName, String osArch) {
        String os = osName.toLowerCase(Locale.ROOT);
        String system =
                os.contains("linux")
                        ? "linux"
                        : os.contains("windows") ? "win" : os.contains("mac") ? "macos" : "";
        String cpu =
                switch (osArch.toLowerCase(Locale.ROOT)) {
                    case "amd64", "x86_64" -> "x64";
                    case "aarch64", "arm64" -> "arm64";
                    default -> "";
                };
        String platform = system + "-" + cpu;
        return BUNDLED_PLATFORMS.contains(platform) ? platform : null;
    }

    /**
     * Extracts the issuer bundled in this JAR once per JVM; null when this platform has no bundled
     * copy.
     */
    static Path bundledLibrary() throws IOException {
        return Bundled.extract();
    }

    static String unavailableMessage(String file, List<String> attempts) {
        return "UDP connect token verification needs the native library "
                + file
                + " for "
                + System.getProperty("os.name")
                + "/"
                + System.getProperty("os.arch")
                + " (bundled platforms: "
                + String.join(", ", BUNDLED_PLATFORMS)
                + "), but it could not be loaded: "
                + String.join("; ", attempts)
                + ". If the file exists, a dependency such as OpenSSL libcrypto (libcrypto.so.3 on"
                + " Linux) is usually missing. Set ZLINK_UDP_NATIVE_DIR to a directory containing "
                + file
                + " or put it on java.library.path.";
    }

    private static final class Bundled {
        private static Path extracted;
        private static boolean attempted;

        static synchronized Path extract() throws IOException {
            if (attempted) return extracted;
            attempted = true;
            String platform = bundledPlatform();
            if (platform == null) return null;
            String file = System.mapLibraryName(LIBRARY);
            String resource = "/native/" + platform + "/" + file;
            try (InputStream in = ZLinkUdpConnectTokenOpener.class.getResourceAsStream(resource)) {
                if (in == null) return null;
                Path directory = Files.createTempDirectory("zlink-udp-issuer");
                // deleteOnExit runs in reverse order, so the file goes before its directory.
                directory.toFile().deleteOnExit();
                Path target = directory.resolve(file);
                target.toFile().deleteOnExit();
                Files.copy(in, target);
                extracted = target;
                return target;
            }
        }
    }

    private static final String LIBRARY = "zlink_udp_issuer";

    private static final class Native {
        static final MethodHandle OPEN;
        static final ZLinkConfigurationException FAILURE;

        static {
            MethodHandle open = null;
            ZLinkConfigurationException failure = null;
            try {
                open = load();
            } catch (ZLinkConfigurationException e) {
                failure = e;
            }
            OPEN = open;
            FAILURE = failure;
        }

        static void ensureLoaded() {
            if (FAILURE != null) throw FAILURE;
        }

        static MethodHandle open() {
            ensureLoaded();
            return OPEN;
        }

        private static MethodHandle load() {
            String file = System.mapLibraryName(LIBRARY);
            List<String> attempts = new ArrayList<>();
            SymbolLookup lookup = null;
            String directory = System.getenv("ZLINK_UDP_NATIVE_DIR");
            if (directory != null && !directory.isBlank()) {
                Path path = Path.of(directory, file).toAbsolutePath();
                try {
                    lookup = SymbolLookup.libraryLookup(path, Arena.global());
                } catch (RuntimeException | UnsatisfiedLinkError e) {
                    attempts.add("ZLINK_UDP_NATIVE_DIR " + path + ": " + e.getMessage());
                }
            }
            if (lookup == null) {
                try {
                    Path bundled = bundledLibrary();
                    if (bundled == null) {
                        attempts.add("no copy bundled in the JAR for this platform");
                    } else {
                        lookup = SymbolLookup.libraryLookup(bundled, Arena.global());
                    }
                } catch (IOException | RuntimeException | UnsatisfiedLinkError e) {
                    attempts.add("bundled copy: " + e.getMessage());
                }
            }
            if (lookup == null) {
                try {
                    System.loadLibrary(LIBRARY);
                    lookup = SymbolLookup.loaderLookup();
                } catch (RuntimeException | UnsatisfiedLinkError e) {
                    attempts.add("java.library.path: " + e.getMessage());
                }
            }
            if (lookup == null) {
                throw new ZLinkConfigurationException(unavailableMessage(file, attempts));
            }
            Linker linker = Linker.nativeLinker();
            var size = linker.canonicalLayouts().get("size_t");
            MethodHandle open;
            try {
                open =
                        linker.downcallHandle(
                                lookup.findOrThrow("zlink_udp_open_connect_token"),
                                FunctionDescriptor.of(
                                        JAVA_INT, JAVA_LONG, ADDRESS, size, ADDRESS, size,
                                        ADDRESS));
            } catch (RuntimeException e) {
                throw new ZLinkConfigurationException(
                        unavailableMessage(file, List.of("symbol lookup: " + e.getMessage())), e);
            }
            return MethodHandles.explicitCastArguments(
                    open,
                    MethodType.methodType(
                            int.class,
                            long.class,
                            MemorySegment.class,
                            long.class,
                            MemorySegment.class,
                            long.class,
                            MemorySegment.class));
        }
    }
}
