package systems.zlink.runtime.nativeapi;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Stream;

/** Extracts into one new cache folder after another at nearly the same moments as the other probes. */
public final class LibraryLoaderConcurrentProbe {
    private static final int ROUNDS = 300;
    private static final long ROUND_MS = 5;
    // Probes in step would check, write and rename together and never meet between two steps.
    private static final long SPREAD_NANOS = 300_000;
    private static final long START_DELAY_MS = 100;

    private LibraryLoaderConcurrentProbe() {}

    public static void main(String[] args) throws Exception {
        List<String> dependencies = LibraryLoader.dependencyNames("darwin", "test");
        long firstRound = awaitOtherProbes(Path.of(args[0], "ready"), Integer.parseInt(args[1]));
        int extracted = 0;
        for (int round = 0; round < ROUNDS; round++) {
            Path cacheRoot = Path.of(args[0], Integer.toString(round));
            long start = firstRound + round * ROUND_MS;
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
            extracted++;
        }
        if (extracted == 0)
            throw new IllegalStateException("no round used the cache");
    }

    /** Waits until every probe runs and returns the same start time in each of them. */
    private static long awaitOtherProbes(Path folder, int probes) throws Exception {
        Files.createDirectories(folder);
        Files.createFile(folder.resolve(UUID.randomUUID().toString()));
        while (true) {
            List<Path> ready;
            try (Stream<Path> files = Files.list(folder)) {
                ready = files.toList();
            }
            if (ready.size() == probes) {
                long last = 0;
                for (Path file : ready)
                    last = Math.max(last, Files.getLastModifiedTime(file).toMillis());
                return last + START_DELAY_MS;
            }
            Thread.sleep(5);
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
