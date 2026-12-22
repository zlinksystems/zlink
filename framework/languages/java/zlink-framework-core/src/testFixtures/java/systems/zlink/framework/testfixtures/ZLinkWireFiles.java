package systems.zlink.framework.testfixtures;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Single place that locates wire and runtime input files for tests: the fetched zlink-wire folder
 * (framework/runtime/wire: golden, generated) and the shared fixtures kept in framework/runtime
 * (conformance, protocol/fixtures). Gradle passes the wire folder as the {@code zlink.wire.dir}
 * system property; without it (IDE runs) and for the other framework/runtime files the file is
 * searched upwards from the working directory.
 */
public final class ZLinkWireFiles {
    private static final String PROPERTY = "zlink.wire.dir";

    private ZLinkWireFiles() {}

    public static Path golden(String name) {
        return wire("golden/" + name);
    }

    public static Path generated(String relative) {
        return wire("generated/" + relative);
    }

    /** A shared Framework conformance fixture: framework/runtime/conformance/{name}. */
    public static Path conformance(String name) {
        return runtime("conformance/" + name);
    }

    /** A shared protocol fixture: framework/runtime/protocol/fixtures/{name}. */
    public static Path protocolFixture(String name) {
        return runtime("protocol/fixtures/" + name);
    }

    /** Wraps independently generated protobuf bytes, including malformed fixture heads. */
    public static byte[] record(int kind, byte[] head, byte[] payload) {
        return java.nio.ByteBuffer.allocate(5 + head.length + payload.length)
                .put((byte) kind)
                .putInt(head.length)
                .put(head)
                .put(payload)
                .array();
    }

    public static byte[] serviceRecord(byte[] head) {
        return record(1, head, new byte[0]);
    }

    public static byte[] serviceRecord(byte[] head, byte[] payload) {
        return record(1, head, payload);
    }

    private static Path wire(String relative) {
        String configured = System.getProperty(PROPERTY);
        if (configured != null && !configured.isBlank()) {
            return require(Path.of(configured).resolve(relative));
        }
        return runtime("wire/" + relative);
    }

    private static Path runtime(String relative) {
        for (Path current = Path.of("").toAbsolutePath();
                current != null;
                current = current.getParent()) {
            for (String root : new String[] {"framework/runtime/", "runtime/"}) {
                Path candidate = current.resolve(root + relative);
                if (Files.isRegularFile(candidate)) {
                    return candidate;
                }
            }
        }
        throw new IllegalStateException(
                "framework/runtime file not found: "
                        + relative
                        + " (zlink-wire files: run scripts/wire/fetch-wire.sh)");
    }

    private static Path require(Path path) {
        if (!Files.isRegularFile(path)) {
            throw new IllegalStateException(
                    "zlink-wire file not found: " + path + " (run scripts/wire/fetch-wire.sh)");
        }
        return path;
    }
}
