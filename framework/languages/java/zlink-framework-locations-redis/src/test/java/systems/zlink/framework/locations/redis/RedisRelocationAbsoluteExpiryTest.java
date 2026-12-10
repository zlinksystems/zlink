package systems.zlink.framework.locations.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import static systems.zlink.framework.locations.contract.LocationProviderContract.NEVER;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.ZLinkBlobReference;
import systems.zlink.framework.locationprovider.ZLinkBlobRenewMissing;
import systems.zlink.framework.locationprovider.ZLinkBlobStored;

import java.time.Duration;

final class RedisRelocationAbsoluteExpiryTest {
    private static final Duration RETENTION = Duration.ofHours(1);

    @Test
    void expiredRenewKeepsOriginalRedisExpiry() throws Exception {
        try (var backend = new RedisProviderContractBackend()) {
            var reference = new ZLinkBlobReference("expired-renew");
            var observed =
                    RedisRelocationExpiry.atExpiry(
                            backend,
                            reference,
                            new byte[] {1},
                            (store, redis, key) -> {
                                var renew = store.renew(reference, RETENTION, NEVER);
                                return renew.thenCombine(
                                        redis.pexpiretime(key),
                                        (result, expiry) -> {
                                            var missing =
                                                    assertInstanceOf(
                                                            ZLinkBlobRenewMissing.class, result);
                                            assertEquals(missing.storeNow().toEpochMilli(), expiry);
                                            return missing;
                                        });
                            });
            assertEquals(observed.expiresAt(), observed.result().storeNow());
        }
    }

    @Test
    void storedResultReportsNewRedisExpiry() throws Exception {
        try (var backend = new RedisProviderContractBackend()) {
            var reference = new ZLinkBlobReference("expired-put");
            var observed =
                    RedisRelocationExpiry.atExpiry(
                            backend,
                            reference,
                            new byte[] {1},
                            (store, redis, key) -> {
                                var put = store.put(reference, new byte[] {2}, RETENTION, NEVER);
                                return put.thenCombine(
                                        redis.pexpiretime(key),
                                        (result, expiry) -> {
                                            var stored =
                                                    assertInstanceOf(ZLinkBlobStored.class, result);
                                            assertEquals(stored.expiresAt().toEpochMilli(), expiry);
                                            return stored;
                                        });
                            });
            assertEquals(observed.expiresAt(), observed.result().storeNow());
        }
    }
}
