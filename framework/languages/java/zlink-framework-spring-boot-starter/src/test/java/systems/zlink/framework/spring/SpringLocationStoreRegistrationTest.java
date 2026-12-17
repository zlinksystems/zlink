package systems.zlink.framework.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ClassPathBeanDefinitionScanner;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.type.filter.AssignableTypeFilter;
import org.springframework.stereotype.Component;

import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.testkit.FakeZLinkBackendAdapterFactory;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class SpringLocationStoreRegistrationTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void registeredStoreClosesOnceWhenSpringContextCloses(boolean customOptions) {
        AtomicInteger closes;
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(
                    ZLinkBackendAdapterProvider.class, FakeZLinkBackendAdapterFactory::new);
            context.register(OwnedStoreConfig.class, ZLinkFrameworkAutoConfiguration.class);
            if (customOptions) {
                context.registerBean(
                        DefaultZLinkFrameworkOptions.class,
                        () -> {
                            var options = new DefaultZLinkFrameworkOptions();
                            options.addLocationStore(context.getBean(CountingStore.class));
                            return options;
                        });
            }
            context.refresh();
            closes = context.getBean(AtomicInteger.class);
            assertNotNull(context.getBean(ZLinkFrameworkRuntime.class).spotHandleResolver());
            assertEquals(0, closes.get());
        }
        assertEquals(1, closes.get());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "explicit",
                "shutdown",
                "callbacks",
                "component",
                "registerBean",
                "unregistered"
            })
    void springRegistrationClosesStoreOnce(String registration) {
        AtomicInteger closes;
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(
                    ZLinkBackendAdapterProvider.class, FakeZLinkBackendAdapterFactory::new);
            switch (registration) {
                case "explicit" -> context.register(ExplicitStoreConfig.class);
                case "shutdown" -> context.register(ShutdownStoreConfig.class);
                case "callbacks" -> context.registerBean(CallbackStore.class);
                case "component" -> {
                    var scanner = new ClassPathBeanDefinitionScanner(context, false);
                    scanner.addIncludeFilter(new AssignableTypeFilter(CountingStore.class));
                    scanner.addExcludeFilter(new AssignableTypeFilter(CallbackStore.class));
                    scanner.scan(CountingStore.class.getPackageName());
                }
                default -> context.registerBean(CountingStore.class);
            }
            if (!registration.equals("unregistered")) {
                context.registerBean(
                        ZLinkFrameworkConfigurer.class,
                        () ->
                                options ->
                                        options.addLocationStore(
                                                context.getBean(CountingStore.class)));
            }
            context.register(EnabledConfig.class, ZLinkFrameworkAutoConfiguration.class);
            context.refresh();
            closes = context.getBean(CountingStore.class).closes;
            assertEquals(0, closes.get());
        }
        assertEquals(1, closes.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"zlinkFrameworkLifecycle", "zlinkFrameworkRuntime"})
    void refreshFailureBeforeFrameworkStartClosesStoreOnce(String dependency) {
        var store = new AtomicReference<CountingStore>();
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(
                    ZLinkBackendAdapterProvider.class, FakeZLinkBackendAdapterFactory::new);
            context.register(OwnedStoreConfig.class, ZLinkFrameworkAutoConfiguration.class);
            context.registerBean(
                    "failBeforeStart",
                    Object.class,
                    () -> {
                        store.set(context.getBean(CountingStore.class));
                        throw new IllegalStateException("refresh fails before Framework start");
                    },
                    definition -> definition.setDependsOn(dependency));
            var failure = assertThrows(RuntimeException.class, context::refresh);
            assertEquals("refresh fails before Framework start", failure.getCause().getMessage());
        }
        assertEquals(1, store.get().closes.get());
    }

    @Test
    void locationStoreBeanAloneLeavesRuntimeWithoutAStore() {
        try (var context = context(0)) {
            context.refresh();
            var failure =
                    assertThrows(
                            ZLinkConfigurationException.class,
                            () ->
                                    context.getBean(ZLinkFrameworkRuntime.class)
                                            .spotHandleResolver());
            assertEquals(
                    "SpotHandleResolver requires a configured location store",
                    failure.getMessage());
        }
    }

    @Test
    void oneExplicitRegistrationWorksWithALocationStoreBean() {
        try (var context = context(1)) {
            context.refresh();
            assertNotNull(context.getBean(ZLinkFrameworkRuntime.class).spotHandleResolver());
        }
    }

    @Test
    void twoExplicitRegistrationsRejectTheSecondCall() {
        try (var context = context(2)) {
            var failure = assertThrows(RuntimeException.class, context::refresh);
            Throwable cause = failure;
            while (cause.getCause() != null) {
                cause = cause.getCause();
            }
            assertTrue(cause instanceof ZLinkConfigurationException, cause.toString());
            assertTrue(cause.getMessage().contains("already registered"), cause.getMessage());
        }
    }

    private static AnnotationConfigApplicationContext context(int registrations) {
        var context = new AnnotationConfigApplicationContext();
        context.registerBean(
                ZLinkBackendAdapterProvider.class, FakeZLinkBackendAdapterFactory::new);
        var store = new ZLinkInMemoryLocationStore();
        context.registerBean(ZLinkLocationStore.class, () -> store);
        context.registerBean(
                ZLinkFrameworkConfigurer.class,
                () ->
                        options -> {
                            for (int index = 0; index < registrations; index++) {
                                options.addLocationStore(store);
                            }
                        });
        context.register(EnabledConfig.class, ZLinkFrameworkAutoConfiguration.class);
        return context;
    }

    @Configuration
    @EnableZLinkFramework
    static class EnabledConfig {}

    @Component
    static class CountingStore implements ZLinkLocationStore, AutoCloseable {
        private final AtomicInteger closes;
        private final ZLinkInMemoryLocationStore store = new ZLinkInMemoryLocationStore();

        CountingStore() {
            this(new AtomicInteger());
        }

        CountingStore(AtomicInteger closes) {
            this.closes = closes;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return store.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return store.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return store.scan(request, cancellation);
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }
    }

    @Configuration
    static class ExplicitStoreConfig {
        @Bean(destroyMethod = "close")
        CountingStore explicitStore() {
            return new CountingStore();
        }
    }

    @Configuration
    static class ParentStoreConfig {
        @Bean(destroyMethod = "")
        CountingStore registeredStore() {
            return new CountingStore();
        }
    }

    @Test
    void frameworkClosesParentContextStoreExactlyOnce() {
        CountingStore store;
        try (var parent = new AnnotationConfigApplicationContext(ParentStoreConfig.class)) {
            store = parent.getBean(CountingStore.class);
            try (var child = new AnnotationConfigApplicationContext()) {
                child.setParent(parent);
                child.registerBean(
                        ZLinkBackendAdapterProvider.class, FakeZLinkBackendAdapterFactory::new);
                child.registerBean(
                        ZLinkFrameworkConfigurer.class,
                        () -> options -> options.addLocationStore(store));
                child.register(EnabledConfig.class, ZLinkFrameworkAutoConfiguration.class);
                child.refresh();
                assertEquals(0, store.closes.get());
            }
            assertEquals(1, store.closes.get());
        }
        assertEquals(1, store.closes.get());
    }

    @Configuration
    static class ShutdownStoreConfig {
        @Bean(destroyMethod = "shutdown")
        CallbackStore shutdownStore() {
            return new CallbackStore();
        }
    }

    static class CallbackStore extends CountingStore implements DisposableBean {
        public void shutdown() {
            close();
        }

        @Override
        public void destroy() {
            close();
        }
    }

    @Configuration
    @EnableZLinkFramework
    static class OwnedStoreConfig {
        @Bean
        AtomicInteger storeCloses() {
            return new AtomicInteger();
        }

        @Bean
        CountingStore registeredStore(AtomicInteger closes) {
            return new CountingStore(closes);
        }

        @Bean
        ZLinkFrameworkConfigurer storeConfigurer(CountingStore store) {
            return options -> options.addLocationStore(store);
        }
    }
}
