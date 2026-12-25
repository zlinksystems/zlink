package systems.zlink.runtime.nativeapi;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/** Extracts into one new cache folder after another at nearly the same moments as the other probes. */
public final class LibraryLoaderConcurrentProbe {
    private static final int ROUNDS = 300;
    private static final long ROUND_MS = 5;
    // Probes in step would check, write and rename together and never meet between two steps.
    private static final long SPREAD_NANOS = 300_000;

    private LibraryLoaderConcurrentProbe() {}

    public static void main(String[] args) throws Exception {
        List<String> dependencies = LibraryLoader.dependencyNames("darwin", "test");
        for (int round = 0; round < ROUNDS; round++) {
            Path cacheRoot = Path.of(args[0], Integer.toString(round));
            long start = Long.parseLong(args[1]) + round * ROUND_MS;
            while (System.currentTimeMillis() < start)
                Thread.onSpinWait();
            long begin = System.nanoTime() + ThreadLocalRandom.current().nextLong(SPREAD_NANOS);
            while (System.nanoTime() < begin)
                Thread.onSpinWait();
            Path library;
            try {
                library = LibraryLoader.extractCachedBundle(
                        "darwin", "test", dependencies, cacheRoot);
            } catch (IOException ignored) {
                continue; // The loader uses its temporary folder instead.
            }
            // An application loads the files right after this point.
            check(library);
            for (String name : dependencies)
                check(library.resolveSibling(name));
        }
    }

    private static void check(Path file) throws IOException {
        String resource = "/native/darwin-test/" + file.getFileName();
        try (var in = LibraryLoaderConcurrentProbe.class.getResourceAsStream(resource)) {
            if (!Arrays.equals(in.readAllBytes(), Files.readAllBytes(file)))
                throw new IllegalStateException("incomplete cache entry: " + file);
        }
    }
}
