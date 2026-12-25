package systems.zlink.framework.runtime.streams;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.foreign.ValueLayout.JAVA_SHORT;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Objects;

/**
 * Opens a connect token with the zlink-framework-core JAR on the class path, using only the UDP
 * issuer that the JAR carries. The opener is not public, so this program is in its package.
 *
 * <p>Compile it with javac against the JAR, then run the class with the name of the native folder
 * of this platform.
 */
final class FrameworkJavaNativeConsumer {
    private static final long PROTOCOL = 7;
    private static final long CLIENT = 42;
    private static final String SPOT = "127.0.0.1:34600";

    private FrameworkJavaNativeConsumer() {}

    public static void main(String[] args) throws Throwable {
        expect(null, System.getenv("ZLINK_UDP_NATIVE_DIR"));
        expect(args[0], ZLinkUdpConnectTokenOpener.bundledPlatform());
        ZLinkUdpConnectTokenOpener.ensureAvailable();
        Path library =
                Objects.requireNonNull(
                        ZLinkUdpConnectTokenOpener.bundledLibrary(), "the JAR has no issuer");

        byte[] key = new byte[ZLinkUdpConnectTokenOpener.KEY_BYTES];
        key[0] = 11;
        byte[] token = issue(library, key);
        var claims = ZLinkUdpConnectTokenOpener.open(PROTOCOL, token, key, null).claims();
        expect(CLIENT, claims.clientId());
        expect(SPOT, claims.spotAddress());
        expect("abc", new String(claims.applicationData(), StandardCharsets.US_ASCII));
        token[100] ^= 1;
        expect(null, ZLinkUdpConnectTokenOpener.open(PROTOCOL, token, key, null));
        System.out.println("opened a connect token on " + args[0] + " with " + library);
    }

    // The framework only opens tokens; the issuer library also makes them. Every platform of the
    // JAR is little-endian with a 64-bit size_t.
    private static byte[] issue(Path library, byte[] key) throws Throwable {
        try (Arena arena = Arena.ofConfined()) {
            var issue =
                    Linker.nativeLinker()
                            .downcallHandle(
                                    SymbolLookup.libraryLookup(library, arena)
                                            .findOrThrow("zlink_udp_issue_connect_token"),
                                    FunctionDescriptor.of(
                                            JAVA_INT, JAVA_LONG, JAVA_LONG, ADDRESS, JAVA_LONG,
                                            ADDRESS, JAVA_LONG, JAVA_INT, ADDRESS, JAVA_LONG,
                                            ADDRESS, JAVA_LONG, ADDRESS));
            MemorySegment addresses = arena.allocateFrom(ADDRESS, arena.allocateFrom(SPOT));
            // Issue time, length of the application data, application data.
            MemorySegment data = arena.allocate(Long.BYTES + Short.BYTES + 3, Long.BYTES);
            data.set(JAVA_LONG, 0, Instant.now().getEpochSecond());
            data.set(JAVA_SHORT, 8, (short) 3);
            MemorySegment.copy(
                    "abc".getBytes(StandardCharsets.US_ASCII), 0, data, JAVA_BYTE, 10, 3);
            MemorySegment token = arena.allocate(ZLinkUdpConnectTokenOpener.TOKEN_BYTES);
            int result =
                    (int)
                            issue.invokeExact(
                                    PROTOCOL,
                                    CLIENT,
                                    addresses,
                                    1L,
                                    data,
                                    data.byteSize(),
                                    30,
                                    arena.allocateFrom(JAVA_BYTE, key),
                                    (long) key.length,
                                    token,
                                    token.byteSize(),
                                    arena.allocate(JAVA_LONG));
            expect(0, result);
            return token.toArray(JAVA_BYTE);
        }
    }

    private static void expect(Object expected, Object actual) {
        if (!Objects.equals(expected, actual)) {
            throw new AssertionError("expected " + expected + ", got " + actual);
        }
    }
}
