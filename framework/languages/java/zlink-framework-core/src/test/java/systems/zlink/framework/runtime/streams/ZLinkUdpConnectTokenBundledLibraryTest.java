package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import static java.lang.foreign.ValueLayout.JAVA_INT;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.SymbolLookup;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

class ZLinkUdpConnectTokenBundledLibraryTest {
    private static Path bundled() throws Exception {
        assumeTrue(
                ZLinkUdpConnectTokenOpener.bundledPlatform() != null,
                "no bundled issuer for this platform");
        Path library = ZLinkUdpConnectTokenOpener.bundledLibrary();
        assumeTrue(library != null, "issuer not bundled; build with -Pzlink.udpIssuerDir=<dir>");
        return library;
    }

    @Test
    void extractsTheBundledIssuerOnceAndLoadsIt() throws Throwable {
        Path library = bundled();
        assertTrue(Files.isRegularFile(library));
        assertSame(library, ZLinkUdpConnectTokenOpener.bundledLibrary());
        try (Arena arena = Arena.ofConfined()) {
            var lookup = SymbolLookup.libraryLookup(library, arena);
            var abi =
                    Linker.nativeLinker()
                            .downcallHandle(
                                    lookup.findOrThrow("zlink_udp_issuer_abi_version"),
                                    FunctionDescriptor.of(JAVA_INT));
            assertTrue((int) abi.invokeExact() > 0);
        }
    }

    @Test
    void openerVerifiesATokenThroughTheBundledIssuerWithoutEnvironmentVariable() throws Throwable {
        Path library = bundled();
        assumeTrue(
                System.getenv("ZLINK_UDP_NATIVE_DIR") == null,
                "run without ZLINK_UDP_NATIVE_DIR to prove the JAR resource path");
        byte[] key = ConnectTokenFixture.key((byte) 1);
        Instant now = Instant.now();
        byte[] token =
                ConnectTokenFixture.issue(
                        library, key, ConnectTokenFixture.CLIENT, ConnectTokenFixture.SPOT, now);
        ZLinkUdpConnectTokenOpener.ensureAvailable();
        var opened =
                ZLinkUdpConnectTokenOpener.open(ConnectTokenFixture.PROTOCOL, token, key, null);
        assertNotNull(opened);
        assertEquals(ConnectTokenFixture.CLIENT, opened.claims().clientId());
    }

    @ParameterizedTest
    @CsvSource({
        "Linux, amd64, linux-x64",
        "Linux, aarch64, linux-arm64",
        "Linux, arm64, linux-arm64",
        "Mac OS X, aarch64, macos-arm64",
        "Mac OS X, arm64, macos-arm64",
        "Windows 11, amd64, win-x64",
        "Windows Server 2022, x86_64, win-x64",
        "Mac OS X, x86_64,",
        "Windows 11, aarch64,",
        "Linux, riscv64,",
        "FreeBSD, amd64,",
    })
    void namesTheBundledFolderOfASupportedPlatformOnly(String os, String arch, String folder) {
        assertEquals(folder, ZLinkUdpConnectTokenOpener.bundledPlatform(os, arch));
    }

    @Test
    void unavailableMessageNamesTheFilePlatformAndEveryAttempt() {
        String message =
                ZLinkUdpConnectTokenOpener.unavailableMessage(
                        "libzlink_udp_issuer.so", List.of("a: x", "b: y"));
        assertTrue(message.contains("libzlink_udp_issuer.so"));
        assertTrue(message.contains(System.getProperty("os.name")));
        assertTrue(message.contains(System.getProperty("os.arch")));
        assertTrue(
                message.contains(
                        "(bundled platforms: linux-x64, linux-arm64, macos-arm64, win-x64)"));
        assertTrue(message.contains("a: x; b: y"));
        assertTrue(message.contains("ZLINK_UDP_NATIVE_DIR"));
    }
}
