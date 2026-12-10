package systems.zlink.framework.locations.postgresql;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import static systems.zlink.framework.locations.contract.LocationProviderContract.await;
import static systems.zlink.framework.locations.postgresql.PostgresqlStoreTest.request;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import systems.zlink.framework.locationprovider.*;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;

class PostgresqlOperationLatencyTest {
    private static final int SAMPLES = 1_000;

    @Test
    void measuresLocationReadWriteAndRelocationRead() throws Throwable {
        assumeTrue(
                "1".equals(System.getenv("ZLINK_POSTGRESQL_TEST_LATENCY")),
                "Enable the latency measurement");
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(db.options());
                var relocation = new ZLinkPostgresqlRelocationStore(db.options())) {
            var key = new ZLinkStoreKey("measure");
            var reference = new ZLinkBlobReference("measure");
            var batch = request(List.of(), new ZLinkStorePut(key, new byte[] {1}, null));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(store.write(batch, null)));
            for (int run = 1; run <= 5; run++) {
                measure(
                        "read",
                        run,
                        () ->
                                assertInstanceOf(
                                        ZLinkStoreReadFound.class, await(store.read(key, null))));
                measure(
                        "write",
                        run,
                        () ->
                                assertInstanceOf(
                                        ZLinkStoreWriteApplied.class,
                                        await(store.write(batch, null))));
                measure(
                        "relocation_read",
                        run,
                        () ->
                                assertInstanceOf(
                                        ZLinkBlobMissing.class,
                                        await(relocation.read(reference, null))));
            }
        }
    }

    private static void measure(String name, int run, Executable work) throws Throwable {
        for (int warmup = 0; warmup < 100; warmup++) work.execute();
        var samples = new long[SAMPLES];
        for (int sample = 0; sample < samples.length; sample++) {
            long started = System.nanoTime();
            work.execute();
            samples[sample] = System.nanoTime() - started;
        }
        Arrays.sort(samples);
        System.out.printf(
                Locale.ROOT,
                "%s run=%d n=%d median_ms=%.4f p99_ms=%.4f%n",
                name,
                run,
                samples.length,
                samples[499] / 1_000_000.0,
                samples[989] / 1_000_000.0);
    }
}
