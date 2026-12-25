package systems.zlink.framework.spring;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

import systems.zlink.framework.actors.*;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreScanItem;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locations.redis.*;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.spots.*;
import systems.zlink.framework.testsupport.ZLinkHostServing;
import systems.zlink.framework.testsupport.ZLinkTestRedis;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class ZLinkEndedActorOwnerIntegrationTest {
    private static final String CREATED_PREFIX = "CREATED generation=";
    private static final Pattern CREATED =
            Pattern.compile(Pattern.quote(CREATED_PREFIX) + "(\\d+)");
    private static final Pattern LISTENER_ENDPOINT =
            Pattern.compile("LISTEN_ENDPOINT=tcp://127\\.0\\.0\\.1:(\\d+)");
    private static final String RELEASE_WAIT_OBSERVED = "AUTHORITY_RELEASE_WAIT_OBSERVED";
    private static volatile Duration renewInterval;

    @Configuration(proxyBeanMethods = false)
    @EnableZLinkFramework
    @Import(ZLinkFrameworkAutoConfiguration.class)
    public static class Config {
        @Bean
        public ZLinkFrameworkConfigurer framework(ZLinkRedisLocationStore store) {
            return options -> {
                options.addLocationStore(store);
                // The test waits for the lease and the release in real time. A short lease keeps
                // the rules between the values (location runtime §5).
                var locations = options.configureLocations();
                locations.setOwnerLeaseRenewInterval(Duration.ofSeconds(1));
                locations.setOwnerLeaseRenewTimeout(Duration.ofSeconds(1));
                locations.setOwnerLeaseFencingMargin(Duration.ofSeconds(2));
                locations.setOwnerLeaseTtl(Duration.ofSeconds(10));
                locations.setOwnerIsolationTimeout(Duration.ofSeconds(27));
                System.out.println("LEASE_TTL_MS=" + locations.ownerLeaseTtl().toMillis());
                renewInterval = locations.ownerLeaseRenewInterval();
                options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
                var node = options.addRouteMesh("probe");
                // Each process uses a fresh MeshNode identity for the Actor recovery scenario.
                node.listen("tcp://127.0.0.1:0");
                node.objects().server().addEntrySpot(Entry.class);
                node.objects()
                        .server()
                        .addActorFactory(
                                "player", Player.class, Factory.class, f -> f.disableRelocation());
            };
        }

        @Bean(destroyMethod = "close")
        public ZLinkRedisLocationStore store() {
            return new ZLinkRedisLocationStore(
                    new ZLinkRedisLocationOptions()
                            .setConnectionString(System.getProperty("probe.redis"))
                            .setKeyPrefix(System.getProperty("probe.prefix")));
        }
    }

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;

        public Player(ZLinkActorContext context) {
            this.context = context;
        }

        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class Factory implements ZLinkActorFactory {
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            System.out.println("FACTORY_INIT pid=" + ProcessHandle.current().pid());
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class Entry implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        public ZLinkEntrySpotContext context() {
            return context;
        }

        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final class ActorProcess implements AutoCloseable {
        private final Process process;
        private final ExecutorService outputReader;
        private final CompletableFuture<String> createdOutput;
        private final Future<?> outputTask;
        private final boolean reclaim;

        private ActorProcess(
                Process process,
                ExecutorService outputReader,
                CompletableFuture<String> createdOutput,
                Future<?> outputTask,
                boolean reclaim) {
            this.process = process;
            this.outputReader = outputReader;
            this.createdOutput = createdOutput;
            this.outputTask = outputTask;
            this.reclaim = reclaim;
        }

        private static ActorProcess start(
                String redis,
                String prefix,
                String mode,
                boolean hold,
                boolean reclaim,
                Path output)
                throws IOException {
            var command =
                    new ArrayList<>(
                            List.of(
                                    Path.of(System.getProperty("java.home"), "bin", "java")
                                            .toString(),
                                    "--enable-native-access=ALL-UNNAMED",
                                    "-Dprobe.redis=" + redis,
                                    "-Dprobe.prefix=" + prefix,
                                    "-Dprobe.reclaim=" + reclaim,
                                    "-cp",
                                    System.getProperty("zlink.test.classpath"),
                                    ZLinkEndedActorOwnerIntegrationTest.class.getName(),
                                    mode));
            if (hold) command.add("hold");
            Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
            var outputReader =
                    Executors.newSingleThreadExecutor(
                            task -> new Thread(task, "ended-actor-owner-output"));
            var createdOutput = new CompletableFuture<String>();
            var outputTask =
                    outputReader.submit(
                            () -> {
                                var content = new StringBuilder();
                                try (var reader = process.inputReader(StandardCharsets.UTF_8);
                                        var writer = Files.newBufferedWriter(output)) {
                                    String line;
                                    while ((line = reader.readLine()) != null) {
                                        writer.write(line);
                                        writer.newLine();
                                        writer.flush();
                                        content.append(line).append('\n');
                                        if (line.startsWith(CREATED_PREFIX))
                                            createdOutput.complete(content.toString());
                                    }
                                    createdOutput.completeExceptionally(
                                            new AssertionError(
                                                    "Public Actor creation did not complete: "
                                                            + content));
                                } catch (IOException failure) {
                                    createdOutput.completeExceptionally(failure);
                                    throw new UncheckedIOException(failure);
                                }
                            });
            return new ActorProcess(process, outputReader, createdOutput, outputTask, reclaim);
        }

        private long awaitCreated(long previous) throws Exception {
            String content = createdOutput.get(60, TimeUnit.SECONDS);
            Matcher created = CREATED.matcher(content);
            Assertions.assertTrue(created.find(), content);
            long generation = Long.parseLong(created.group(1));
            Matcher listener = LISTENER_ENDPOINT.matcher(content);
            Assertions.assertTrue(listener.find(), content);
            Assertions.assertTrue(Integer.parseInt(listener.group(1)) > 0);
            Assertions.assertTrue(generation > previous);
            Assertions.assertTrue(content.contains("FACTORY_INIT pid=" + process.pid()));
            Assertions.assertEquals(
                    reclaim, content.contains(RELEASE_WAIT_OBSERVED), "authority release wait");
            return generation;
        }

        @Override
        public void close() throws Exception {
            try {
                process.getOutputStream().close();
            } finally {
                try {
                    process.waitFor();
                } finally {
                    try {
                        outputTask.get();
                    } finally {
                        outputReader.shutdown();
                    }
                }
            }
        }
    }

    @Test
    void disabledFactoryRecreatesActorFromEndedOwnerRecordsAfterNormalProcessExit()
            throws Exception {
        String redis = ZLinkTestRedis.endpoint();
        var logs = Files.createTempDirectory("zlink-1570-public-");
        System.out.println("Ended Actor owner logs: " + logs);
        String prefix = "actor-reclaim-" + UUID.randomUUID() + ":";
        try (var store =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(redis)
                                .setKeyPrefix(prefix))) {
            long previous = 0;
            for (int index = 0; index < 3; index++) {
                String mode = index == 1 ? "getOrCreate" : "create";
                var output = logs.resolve("node-" + index + ".log");
                ZLinkStoreKey ownerKey = null;
                List<ZLinkStoreScanItem> retained = List.of();
                var child = ActorProcess.start(redis, prefix, mode, index < 2, index > 0, output);
                try (child) {
                    long generation = child.awaitCreated(previous);
                    previous = generation;
                    System.out.println(mode + " generation=" + generation);
                    if (index < 2) {
                        var page =
                                Assertions.assertInstanceOf(
                                        ZLinkStoreScanPageResult.class,
                                        store.scan(
                                                        new ZLinkStoreScanRequest(
                                                                "owner-lease\0", null, 2),
                                                        () -> false)
                                                .toCompletableFuture()
                                                .get());
                        Assertions.assertEquals(1, page.value().items().size());
                        ownerKey = page.value().items().get(0).key();
                        retained = ZLinkEndedOwnerStoreFixture.snapshot(store);
                        child.process.getOutputStream().close();
                        Assertions.assertTrue(child.process.waitFor(10, TimeUnit.SECONDS));
                    } else {
                        Assertions.assertTrue(child.process.waitFor(30, TimeUnit.SECONDS));
                    }
                }
                Assertions.assertEquals(0, child.process.exitValue());
                if (index < 2) {
                    ZLinkEndedOwnerStoreFixture.restore(store, retained);
                    Assertions.assertInstanceOf(
                            ZLinkStoreReadMissing.class,
                            store.read(ownerKey, () -> false).toCompletableFuture().get());
                    System.out.println("OWNER_LEASE_ENDED node=" + index);
                }
            }
        }
    }

    @Test
    void disabledFactoryRecreatesActorAfterOwnerProcessIsKilled() throws Exception {
        String redis = ZLinkTestRedis.endpoint();
        var logs = Files.createTempDirectory("zlink-1570-public-");
        System.out.println("Actor crash logs: " + logs);
        String prefix = "actor-reclaim-" + UUID.randomUUID() + ":";
        try (var store =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(redis)
                                .setKeyPrefix(prefix))) {
            long previous = 0;
            for (int index = 0; index < 3; index++) {
                String mode = index == 1 ? "getOrCreate" : "create";
                var output = logs.resolve("node-" + index + ".log");
                var child = ActorProcess.start(redis, prefix, mode, index < 2, index > 0, output);
                try (child) {
                    long generation = child.awaitCreated(previous);
                    previous = generation;
                    System.out.println(mode + " generation=" + generation);
                    if (index < 2) {
                        var page =
                                Assertions.assertInstanceOf(
                                        ZLinkStoreScanPageResult.class,
                                        store.scan(
                                                        new ZLinkStoreScanRequest(
                                                                "owner-lease\0", null, 2),
                                                        () -> false)
                                                .toCompletableFuture()
                                                .get());
                        Assertions.assertEquals(1, page.value().items().size());
                        Assertions.assertNull(page.value().nextCursor());
                        ZLinkStoreKey ownerKey = page.value().items().get(0).key();
                        var leaseExpiry = page.value().items().get(0).value().expiresAt();
                        Assertions.assertNotNull(leaseExpiry);
                        var durableRecords = ZLinkEndedOwnerStoreFixture.snapshot(store);
                        child.process.destroyForcibly();
                        Assertions.assertTrue(child.process.waitFor(10, TimeUnit.SECONDS));
                        Assertions.assertNotEquals(
                                0,
                                child.process.exitValue(),
                                "Owner must end through process crash");
                        var lease = store.read(ownerKey, () -> false).toCompletableFuture().get();
                        if (lease instanceof ZLinkStoreReadFound found)
                            leaseExpiry = found.value().expiresAt();
                        // A local timer can finish before the provider clock reaches expiry.
                        while (lease instanceof ZLinkStoreReadFound found) {
                            Assertions.assertNotNull(leaseExpiry);
                            Assertions.assertEquals(leaseExpiry, found.value().expiresAt());
                            var remaining = Duration.between(found.value().storeNow(), leaseExpiry);
                            Assertions.assertTrue(remaining.isPositive());
                            CompletableFuture.runAsync(
                                            () -> {},
                                            CompletableFuture.delayedExecutor(
                                                    remaining.toNanos(), TimeUnit.NANOSECONDS))
                                    .get();
                            lease = store.read(ownerKey, () -> false).toCompletableFuture().get();
                        }
                        var expired =
                                Assertions.assertInstanceOf(ZLinkStoreReadMissing.class, lease);
                        Assertions.assertFalse(leaseExpiry.isAfter(expired.storeNow()));
                        for (var record : durableRecords) {
                            Assertions.assertNull(record.value().expiresAt());
                            var persisted =
                                    Assertions.assertInstanceOf(
                                                    ZLinkStoreReadFound.class,
                                                    store.read(record.key(), () -> false)
                                                            .toCompletableFuture()
                                                            .get())
                                            .value();
                            Assertions.assertEquals(record.value().version(), persisted.version());
                            Assertions.assertArrayEquals(record.value().bytes(), persisted.bytes());
                        }
                        System.out.println("OWNER_LEASE_ENDED node=" + index);
                    } else {
                        Assertions.assertTrue(child.process.waitFor(30, TimeUnit.SECONDS));
                    }
                }
                if (index == 2) Assertions.assertEquals(0, child.process.exitValue());
            }
        }
    }

    public static void main(String[] args) throws Exception {
        try (var app =
                new SpringApplicationBuilder(Config.class).web(WebApplicationType.NONE).run()) {
            var runtime = app.getBean(ZLinkFrameworkRuntime.class);
            // Startup can return with owner admission closed until lease recovery finishes.
            ZLinkHostServing.await(runtime);
            Assertions.assertTrue(runtime.isReady());
            System.out.println(
                    "LISTEN_ENDPOINT="
                            + runtime.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "probe")
                                    .endpoint());
            var actors = app.getBean(ZLinkActorManager.class);
            boolean reclaim = Boolean.getBoolean("probe.reclaim");
            // An ended owner's Actor is re-created only after the authority release wait
            // (Location runtime §6.1, #3877): a reclaim's first attempt must report that wait,
            // and each later attempt either reports it again, is Created, or fails the run.
            ZLinkActorCreateResult result = null;
            for (int attempt = 0; result == null; attempt++) {
                try {
                    result =
                            args[0].equals("create")
                                    ? actors.create("reclaim-actor", "player")
                                            .inMesh("probe")
                                            .submit()
                                            .toCompletableFuture()
                                            .get()
                                    : actors.getOrCreate("reclaim-actor", "player")
                                            .inMesh("probe")
                                            .submit()
                                            .toCompletableFuture()
                                            .get();
                } catch (ExecutionException failure) {
                    if (!(failure.getCause() instanceof ZLinkFrameworkException cause)
                            || cause.kind() != ZLinkFrameworkErrorKind.UNAVAILABLE
                            || !String.valueOf(cause.getMessage())
                                    .contains("authority release wait")) throw failure;
                    if (attempt == 0) System.out.println(RELEASE_WAIT_OBSERVED);
                    Thread.sleep(renewInterval.toMillis());
                    continue;
                }
                if (attempt == 0 && reclaim)
                    throw new AssertionError(
                            "An ended owner's Actor was re-created before the authority release wait");
            }
            if (!(result instanceof ZLinkActorCreateResult.Created created))
                throw new AssertionError("Expected Created, got " + result);
            System.out.println(CREATED_PREFIX + created.actor().objectGeneration());
            System.out.flush();
            if (args.length > 1) System.in.read();
        }
    }
}
