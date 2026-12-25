package systems.zlink.framework.locations.postgresql

import java.time.Instant
import java.util.concurrent.TimeUnit
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import systems.zlink.framework.locationprovider.ZLinkLocationStore
import systems.zlink.framework.locationprovider.ZLinkStoreKey
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing

class PostgresqlKotlinContractTest {
    @Test
    fun usesJavaStoreForLocationSpiInterface() {
        PostgresqlTestDatabase().use { database ->
            val options = database.options()
            ZLinkPostgresqlLocationStore(options).use { location: ZLinkLocationStore ->
                val read = location.read(ZLinkStoreKey("missing")) { false }
                assertEquals(
                    ZLinkStoreReadMissing(
                        Instant.ofEpochMilli(PostgresqlTestDatabase.INITIAL_STORE_NOW)
                    ),
                    read.toCompletableFuture().get(5, TimeUnit.SECONDS),
                )
            }
        }
    }
}
