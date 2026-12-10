package systems.zlink.framework.locations.postgresql

import java.time.Duration
import java.time.Instant
import java.util.concurrent.TimeUnit
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import systems.zlink.framework.locationprovider.ZLinkBlobReference
import systems.zlink.framework.locationprovider.ZLinkBlobStored
import systems.zlink.framework.locationprovider.ZLinkLocationStore
import systems.zlink.framework.locationprovider.ZLinkRelocationStore
import systems.zlink.framework.locationprovider.ZLinkStoreKey
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing

class PostgresqlKotlinContractTest {
    @Test
    fun usesJavaStoresForBothSpiInterfaces() {
        PostgresqlTestDatabase().use { database ->
            val options = database.options()
            ZLinkPostgresqlLocationStore(options).use { location: ZLinkLocationStore ->
                ZLinkPostgresqlRelocationStore(options).use { relocation: ZLinkRelocationStore ->
                    val read = location.read(ZLinkStoreKey("missing")) { false }
                    assertEquals(
                        ZLinkStoreReadMissing(
                            Instant.ofEpochMilli(PostgresqlTestDatabase.INITIAL_STORE_NOW)
                        ),
                        read.toCompletableFuture().get(5, TimeUnit.SECONDS),
                    )
                    val result =
                        relocation.put(
                            ZLinkBlobReference("blob"),
                            byteArrayOf(1),
                            Duration.ofSeconds(1),
                        ) {
                            false
                        }
                    assertEquals(
                        ZLinkBlobStored(
                            Instant.ofEpochMilli(PostgresqlTestDatabase.INITIAL_STORE_NOW)
                                .plusSeconds(1),
                            Instant.ofEpochMilli(PostgresqlTestDatabase.INITIAL_STORE_NOW),
                        ),
                        result.toCompletableFuture().get(5, TimeUnit.SECONDS),
                    )
                }
            }
        }
    }
}
