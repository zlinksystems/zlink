package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore;
import systems.zlink.framework.locations.postgresql.ZLinkPostgresqlLocationOptions;
import systems.zlink.framework.locations.postgresql.ZLinkPostgresqlLocationStore;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationOptions;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/** Run live cases in disposable, initialized test namespaces with a Store clock. */
final class ZLinkAuthorityIsolationProviderTest {
    @Test
    void memory() throws Exception {
        verify(new ZLinkInMemoryProviderLocationStore());
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "ZLINK_REDIS_TEST_ENDPOINT", matches = ".+")
    void redis() throws Exception {
        try (var store =
                new ZLinkRedisLocationStore(
                        new ZLinkRedisLocationOptions()
                                .setConnectionString(System.getenv("ZLINK_REDIS_TEST_ENDPOINT"))
                                .setKeyPrefix("isolation-" + UUID.randomUUID()))) {
            verify(store);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "ZLINK_POSTGRESQL_NAMESPACE", matches = ".+")
    void postgresql() throws Exception {
        try (var store =
                new ZLinkPostgresqlLocationStore(
                        new ZLinkPostgresqlLocationOptions()
                                .setConnectionString(System.getenv("ZLINK_POSTGRESQL_JDBC_URL"))
                                .setSchema(System.getenv("ZLINK_POSTGRESQL_NAMESPACE"))
                                .setNamespace(System.getenv("ZLINK_POSTGRESQL_NAMESPACE")))) {
            verify(store);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "ZLINK_ETCD_NAMESPACE", matches = ".+")
    void etcd() throws Exception {
        try (var store =
                new ZLinkEtcdLocationStore(
                        new ZLinkEtcdLocationOptions()
                                .setEndpoints(
                                        List.of(System.getenv("ZLINK_ETCD_ENDPOINTS").split(",")))
                                .setNamespace(System.getenv("ZLINK_ETCD_NAMESPACE")))) {
            verify(store);
        }
    }

    private static void verify(ZLinkLocationStore store) throws Exception {
        var repository = new ZLinkProviderLocationRepository(store);
        String id = UUID.randomUUID().toString();
        var authority = ZLinkAuthorityKeyCodec.actor(id);
        var row = ZLinkAuthorityKeyCodec.storeKey(authority);
        var marker = ZLinkOpaqueRecordKey.of("authority-isolation", "actor", id);
        var broken = new byte[] {'{'};
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(new ZLinkStoreMissingCondition(row)),
                                        List.of(new ZLinkStorePut(row, broken, null))),
                                () -> false)
                        .toCompletableFuture()
                        .join());
        var raw = found(store, row);
        var error =
                assertThrows(
                        CompletionException.class,
                        () -> repository.read(authority, () -> false).toCompletableFuture().join());
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, error.getCause()).kind());
        var json = new ObjectMapper().readTree(found(store, marker).bytes());
        assertEquals(raw.version().value(), json.get("brokenRawVersion").textValue());
        assertTrue(json.path("isolatedAtStoreMs").isIntegralNumber());
        assertEquals(raw.version(), found(store, row).version());
        assertArrayEquals(broken, found(store, row).bytes());
        var token =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repository
                                        .claimOwnerLease(
                                                id,
                                                Duration.ofMinutes(1),
                                                repository
                                                        .readOrCreateStoreId(() -> false)
                                                        .toCompletableFuture()
                                                        .join(),
                                                isolated -> {
                                                    assertEquals(Set.of(authority), isolated);
                                                    return CompletableFuture.completedFuture(null);
                                                })
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var ack =
                ZLinkOpaqueRecordKey.of(
                        "authority-isolation-ack",
                        "actor",
                        id,
                        json.get("isolationGeneration").textValue(),
                        id,
                        Long.toUnsignedString(token.leaseGeneration()));
        assertEquals(
                raw.version().value(),
                new ObjectMapper()
                        .readTree(found(store, ack).bytes())
                        .get("brokenRawVersion")
                        .textValue());
        // The unit tests control the Store clock. Here the CAS must work on native provider
        // versions. The first pass may only read the leases that begin the wait.
        if (!cleanup(repository, authority)) assertTrue(cleanup(repository, authority));
        for (var key : List.of(row, marker, ack))
            assertInstanceOf(
                    ZLinkStoreReadMissing.class,
                    store.read(key, () -> false).toCompletableFuture().join());
        repository.releaseOwnerLease(token).toCompletableFuture().join();
    }

    private static boolean cleanup(ZLinkProviderLocationRepository repository, String authority) {
        return repository.cleanupIsolation(authority, () -> false).toCompletableFuture().join();
    }

    private static ZLinkStoreValue found(ZLinkLocationStore store, ZLinkStoreKey key) {
        return assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        store.read(key, () -> false).toCompletableFuture().join())
                .value();
    }
}
