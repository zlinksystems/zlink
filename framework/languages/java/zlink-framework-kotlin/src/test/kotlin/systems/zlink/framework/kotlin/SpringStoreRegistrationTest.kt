package systems.zlink.framework.kotlin

import java.util.concurrent.atomic.AtomicInteger
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.springframework.context.annotation.AnnotationConfigApplicationContext
import org.springframework.context.annotation.Configuration
import org.springframework.context.support.beans
import systems.zlink.framework.locationprovider.ZLinkLocationStore
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository
import systems.zlink.framework.spring.EnableZLinkFramework
import systems.zlink.framework.spring.ZLinkFrameworkAutoConfiguration
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer
import systems.zlink.framework.testkit.FakeZLinkBackendAdapterFactory

class SpringStoreRegistrationTest {
    @Test
    fun kotlinBeansDslClosesRegisteredStoreOnce() {
        val closes = AtomicInteger()
        val store = CountingStore(closes)
        AnnotationConfigApplicationContext().use { context ->
            beans {
                    bean<CountingStore> { store }
                    bean<ZLinkBackendAdapterProvider> { FakeZLinkBackendAdapterFactory() }
                    bean<ZLinkFrameworkConfigurer> {
                        ZLinkFrameworkConfigurer { options ->
                            options.addLocationStore(ref<CountingStore>())
                        }
                    }
                }
                .initialize(context)
            context.register(EnabledConfig::class.java, ZLinkFrameworkAutoConfiguration::class.java)
            context.refresh()
            assertEquals(0, closes.get())
        }
        assertEquals(1, closes.get())
    }

    @Configuration(proxyBeanMethods = false) @EnableZLinkFramework class EnabledConfig

    class CountingStore(private val closes: AtomicInteger) :
        ZLinkLocationStore by ZLinkInMemoryLocationRepository(), AutoCloseable {
        override fun close() {
            closes.incrementAndGet()
        }
    }
}
