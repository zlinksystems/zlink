package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationOptions;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.testsupport.ZLinkTestRedis;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

@EnabledIfEnvironmentVariable(named = "J26R_INVENTORY_LOAD", matches = "true")
final class ZLinkRedisAggregateInventoryLoadTest {
    @Test
    void stores10100ParticipantsUnderLoadAndFiveSecondPause() throws Exception {
        var bindingJar =
                Path.of(RoutingId.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        var bindingSha256 =
                HexFormat.of()
                        .formatHex(
                                MessageDigest.getInstance("SHA-256")
                                        .digest(Files.readAllBytes(bindingJar)));
        System.out.printf("JAVA_BINDING_LOADED path=%s sha256=%s%n", bindingJar, bindingSha256);
        var options =
                new ZLinkRedisLocationOptions()
                        .setConnectionString(ZLinkTestRedis.endpoint())
                        .setKeyPrefix("j26r:inventory-load:" + UUID.randomUUID())
                        .setCommandTimeout(Duration.ofSeconds(5));
        try (var provider = new ZLinkRedisLocationStore(options)) {
            var inventory = new ZLinkAggregateInventoryStore(provider);
            var participants = new ArrayList<ZLinkAggregateParticipant>(10_100);
            for (int index = 0; index < 10_100; index++) {
                participants.add(
                        new ZLinkAggregateParticipant(
                                ZLinkAuthorityKeyCodec.actor(String.format("actor-%05d", index)),
                                1,
                                1,
                                "v1",
                                ZLinkAuthorityGenerationTransition.PRESERVE,
                                new byte[] {1},
                                new byte[] {2}));
            }

            var stop = new AtomicBoolean();
            var workers = new ArrayList<Thread>();
            for (int index = 0; index < 12; index++) {
                var worker =
                        new Thread(
                                () -> {
                                    long value = 1;
                                    while (!stop.get()) value = value * 1664525 + 1013904223;
                                    if (value == 0) throw new AssertionError();
                                },
                                "j26r-busy-" + index);
                worker.start();
                workers.add(worker);
            }
            try {
                ZLinkAggregateFence lastFence = null;
                byte[] lastDigest = null;
                for (int attempt = 0; attempt < 30; attempt++) {
                    var fence = new ZLinkAggregateFence(UUID.randomUUID(), 1);
                    var started = System.nanoTime();
                    var digest =
                            inventory.store(fence, participants, () -> false)
                                    .toCompletableFuture()
                                    .join();
                    lastFence = fence;
                    lastDigest = digest;
                    System.out.printf(
                            "TRIAL attempt=%d elapsed_ms=%d result=PASS%n",
                            attempt + 1,
                            Duration.ofNanos(System.nanoTime() - started).toMillis());
                }
                assertEquals(
                        10_100,
                        inventory.load(lastFence, 10_100, lastDigest, () -> false)
                                .toCompletableFuture()
                                .join()
                                .size());
                var ready = System.getenv("J26R_PAUSE_READY_FILE");
                if (ready != null && !ready.isBlank()) {
                    Files.writeString(Path.of(ready), "ready");
                    var release = Path.of(System.getenv("J26R_PAUSE_RELEASE_FILE"));
                    while (!Files.exists(release)) Thread.sleep(5);
                }
                var fence = new ZLinkAggregateFence(UUID.randomUUID(), 1);
                var started = System.nanoTime();
                inventory.store(fence, participants, () -> false).toCompletableFuture().join();
                System.out.printf(
                        "PAUSE_TRIAL elapsed_ms=%d result=PASS%n",
                        Duration.ofNanos(System.nanoTime() - started).toMillis());
            } finally {
                stop.set(true);
                for (var worker : workers) worker.join();
            }
            assertEquals(10_100, participants.size());
        }
    }
}
