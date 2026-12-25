package systems.zlink.framework.locations.etcd

import java.util.concurrent.TimeUnit
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Test
import systems.zlink.framework.locationprovider.ZLinkLocationStore
import systems.zlink.framework.locationprovider.ZLinkStoreKey
import systems.zlink.framework.locationprovider.ZLinkStoreMissingCondition
import systems.zlink.framework.locationprovider.ZLinkStorePut
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest

class EtcdKotlinContractTest {
    @Test
    fun usesTheJavaStoreThroughTheSpi() {
        EtcdTestServer().use { server ->
            ZLinkEtcdLocationStore(server.options()).use { store: ZLinkLocationStore ->
                val key = ZLinkStoreKey("key")
                val missing = store.read(key) { false }.toCompletableFuture()
                assertInstanceOf(
                    ZLinkStoreReadMissing::class.java,
                    missing.get(5, TimeUnit.SECONDS),
                )
                val request =
                    ZLinkStoreWriteRequest(
                        listOf(ZLinkStoreMissingCondition(key)),
                        listOf(ZLinkStorePut(key, byteArrayOf(1), null)),
                    )
                val written = store.write(request) { false }.toCompletableFuture()
                assertInstanceOf(
                    ZLinkStoreWriteApplied::class.java,
                    written.get(5, TimeUnit.SECONDS),
                )
                val found =
                    assertInstanceOf(
                        ZLinkStoreReadFound::class.java,
                        store.read(key) { false }.toCompletableFuture().get(5, TimeUnit.SECONDS),
                    )
                assertArrayEquals(byteArrayOf(1), found.value().bytes())
            }
        }
    }
}
