package systems.zlink.framework.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.beans.factory.config.DependencyDescriptor;
import org.springframework.beans.factory.support.AbstractBeanDefinition;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.context.ApplicationContextException;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.annotation.Scope;
import org.springframework.context.support.SimpleThreadScope;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkHandlerFilter;
import systems.zlink.framework.ZLinkHandlerFilterContext;
import systems.zlink.framework.ZLinkHandlerFilterNext;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.channels.ZLinkClient;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.handlers.ZLinkPacket;
import systems.zlink.framework.handlers.ZLinkStreamPacket;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotManager;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkSessionPacketDispatcher;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.framework.testkit.FakeZLinkBackendAdapterFactory;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkSpringHandlerFactoryTest {
    @Test
    void explicitActorFactoryResultRemainsASpringBeanWithoutConstructorValidation() {
        var options = new DefaultZLinkFrameworkOptions();
        var node = options.addRouteMesh("factory.mesh");
        node.objects()
                .server()
                .addActorFactory(
                        "factory.actor",
                        ZLinkFrameworkAutoConfigurationTest.InjectedPlayerActor.class,
                        ZLinkFrameworkAutoConfigurationTest.InjectedPlayerActorFactory.class,
                        factory -> factory.disableRelocation());
        var resultType = ZLinkFrameworkAutoConfigurationTest.InjectedPlayerActor.class;
        assertTrue(options.registration().applicationTypes().contains(resultType));
        Assertions.assertFalse(options.registration().constructionTypes().contains(resultType));
        assertTrue(
                options.registration()
                        .constructionTypes()
                        .contains(
                                ZLinkFrameworkAutoConfigurationTest.InjectedPlayerActorFactory
                                        .class));
        var beans = new DefaultListableBeanFactory();
        ZLinkApplicationBeanRegistrar.register(beans, beans, options);
        assertEquals(1, beans.getBeanNamesForType(resultType, true, false).length);
    }

    @Test
    void preparedSpringConstructionUsesTheSpringActivation() {
        var factory = new ZLinkSpringHandlerFactory(new DefaultListableBeanFactory());
        var services = ZLinkHandlerActivator.services(factory);
        var plan =
                services.prepareConstruction(
                        SpringCatalogHandler.class, Set.of(FieldDependency.class));
        var dependency = new FieldDependency("runtime");
        try (var activation = services.openActivation()) {
            var handler = (SpringCatalogHandler) plan.create(activation, type -> dependency);
            assertSame(dependency, handler.dependency);
        }
    }

    @Test
    void singletonFactoryMethodSharesTheActivationStrategyButCreatesAndDestroysEachHandler() {
        LifecycleRequestHandler.reset();
        ActivationDependency.destroyed.set(0);
        try (var context = new AnnotationConfigApplicationContext()) {
            context.register(SingletonLifecycleHandlerConfig.class);
            context.refresh();
            var springHandler = context.getBean(LifecycleRequestHandler.class);
            var services =
                    ZLinkHandlerActivator.services(
                            new ZLinkSpringHandlerFactory(context.getBeanFactory()));
            services.prepare(LifecycleRequestHandler.class);

            LifecycleRequestHandler previous = null;
            ZLinkHandlerActivator.Activation previousActivation = null;
            for (int index = 0; index < 2; index++) {
                var activation =
                        ZLinkHandlerInstanceOwner.openActivation(
                                services, LifecycleRequestHandler.class);
                if (previousActivation != null) {
                    assertSame(previousActivation, activation);
                }
                var handler =
                        (LifecycleRequestHandler)
                                ZLinkHandlerInstanceOwner.createSingle(
                                        activation, LifecycleRequestHandler.class);
                assertNotSame(springHandler, handler);
                assertSame(springHandler.dependency, handler.dependency);
                if (previous != null) {
                    assertNotSame(previous, handler);
                }
                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
                previous = handler;
                previousActivation = activation;
            }

            assertEquals(3, LifecycleRequestHandler.created.get());
            assertEquals(2, LifecycleRequestHandler.destroyed.get());
            assertEquals(0, ActivationDependency.destroyed.get());
        }
        assertEquals(3, LifecycleRequestHandler.destroyed.get());
        assertEquals(1, ActivationDependency.destroyed.get());
    }

    @Test
    void prototypeHandlerIsCreatedAndDestroyedForEachDispatch() {
        LifecycleRequestHandler.reset();
        var beans = new DefaultListableBeanFactory();
        var definition = new RootBeanDefinition(LifecycleRequestHandler.class);
        definition.setScope(BeanDefinition.SCOPE_PROTOTYPE);
        definition.setAutowireMode(AbstractBeanDefinition.AUTOWIRE_CONSTRUCTOR);
        beans.registerBeanDefinition("prototypeHandler", definition);
        try (var context = new AnnotationConfigApplicationContext(beans)) {
            context.refresh();
            var services =
                    ZLinkHandlerActivator.services(
                            new ZLinkSpringHandlerFactory(context.getBeanFactory()));
            services.prepare(LifecycleRequestHandler.class);
            LifecycleRequestHandler previous = null;

            for (int index = 0; index < 2; index++) {
                var activation =
                        ZLinkHandlerInstanceOwner.openActivation(
                                services, LifecycleRequestHandler.class);
                var handler =
                        (LifecycleRequestHandler)
                                ZLinkHandlerInstanceOwner.createSingle(
                                        activation, LifecycleRequestHandler.class);
                if (previous != null) {
                    assertNotSame(previous, handler);
                }
                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
                previous = handler;
            }

            assertEquals(2, LifecycleRequestHandler.created.get());
            assertEquals(2, LifecycleRequestHandler.destroyed.get());
        }
    }

    @Test
    void prototypeHandlerReusesPreparedConstructionAndRunsLifecyclePerDispatch() {
        PrototypeLifecycleRequestHandler.reset();
        ActivationDependency.destroyed.set(0);
        var beans = new DefaultListableBeanFactory();
        beans.registerBeanDefinition(
                "activationDependency", new RootBeanDefinition(ActivationDependency.class));
        var postProcessed = new AtomicInteger();
        beans.addBeanPostProcessor(
                new BeanPostProcessor() {
                    @Override
                    public Object postProcessAfterInitialization(Object bean, String beanName) {
                        if (bean instanceof PrototypeLifecycleRequestHandler) {
                            postProcessed.incrementAndGet();
                        }
                        return bean;
                    }
                });
        var definition = new RootBeanDefinition(PrototypeLifecycleRequestHandler.class);
        definition.setScope(BeanDefinition.SCOPE_PROTOTYPE);
        definition.setAutowireMode(AbstractBeanDefinition.AUTOWIRE_CONSTRUCTOR);
        beans.registerBeanDefinition("prototypeLifecycleHandler", definition);
        try (var context = new AnnotationConfigApplicationContext(beans)) {
            context.refresh();
            var dependency = context.getBean(ActivationDependency.class);
            var services =
                    ZLinkHandlerActivator.services(
                            new ZLinkSpringHandlerFactory(context.getBeanFactory()));
            services.prepare(PrototypeLifecycleRequestHandler.class);

            ZLinkHandlerActivator.Activation previousActivation = null;
            PrototypeLifecycleRequestHandler previousHandler = null;
            for (int index = 0; index < 2; index++) {
                var activation =
                        ZLinkHandlerInstanceOwner.openActivation(
                                services, PrototypeLifecycleRequestHandler.class);
                if (previousActivation != null) {
                    assertSame(previousActivation, activation);
                }
                var handler =
                        (PrototypeLifecycleRequestHandler)
                                ZLinkHandlerInstanceOwner.createSingle(
                                        activation, PrototypeLifecycleRequestHandler.class);
                if (previousHandler != null) {
                    assertNotSame(previousHandler, handler);
                }
                assertSame(dependency, handler.dependency);
                assertEquals(index + 1, PrototypeLifecycleRequestHandler.created.get());
                assertEquals(index + 1, PrototypeLifecycleRequestHandler.initialized.get());
                assertEquals(index + 1, postProcessed.get());
                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
                assertEquals(index + 1, PrototypeLifecycleRequestHandler.destroyed.get());
                previousActivation = activation;
                previousHandler = handler;
            }

            assertEquals(0, ActivationDependency.destroyed.get());
        }
        assertEquals(1, ActivationDependency.destroyed.get());
    }

    @Test
    void scopedConstructorDependencyKeepsThePerDispatchSpringActivation() {
        ScopedDependency.instances.set(0);
        var beans = new DefaultListableBeanFactory();
        var dependencyDefinition =
                new RootBeanDefinition(
                        ScopedDependency.class, () -> new ScopedDependency("selected"));
        dependencyDefinition.setScope(BeanDefinition.SCOPE_PROTOTYPE);
        beans.registerBeanDefinition("selected", dependencyDefinition);
        var handlerDefinition = new RootBeanDefinition(ScopedPrototypeHandler.class);
        handlerDefinition.setScope(BeanDefinition.SCOPE_PROTOTYPE);
        beans.registerBeanDefinition("scopedPrototypeHandler", handlerDefinition);
        try (var context = new AnnotationConfigApplicationContext(beans)) {
            context.refresh();
            var services =
                    ZLinkHandlerActivator.services(
                            new ZLinkSpringHandlerFactory(context.getBeanFactory()));
            services.prepare(ScopedPrototypeHandler.class);

            ZLinkHandlerActivator.Activation previousActivation = null;
            ScopedPrototypeHandler previousHandler = null;
            ScopedDependency previousDependency = null;
            for (int index = 0; index < 2; index++) {
                var activation =
                        ZLinkHandlerInstanceOwner.openActivation(
                                services, ScopedPrototypeHandler.class);
                if (previousActivation != null) {
                    assertNotSame(previousActivation, activation);
                }
                var handler =
                        (ScopedPrototypeHandler)
                                ZLinkHandlerInstanceOwner.createSingle(
                                        activation, ScopedPrototypeHandler.class);
                if (previousHandler != null) {
                    assertNotSame(previousHandler, handler);
                    assertNotSame(previousDependency, handler.dependency);
                }
                assertEquals("selected", handler.dependency.value);
                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
                previousActivation = activation;
                previousHandler = handler;
                previousDependency = handler.dependency;
            }
            assertEquals(2, ScopedDependency.instances.get());
        }
    }

    @Test
    void failedPrototypeHandlerConstructionDestroysItsScopedDependencyOnce() {
        ThrowingScopedDependency.destroyed.set(0);
        var beans = new DefaultListableBeanFactory();
        var dependencyDefinition = new RootBeanDefinition(ThrowingScopedDependency.class);
        dependencyDefinition.setScope(BeanDefinition.SCOPE_PROTOTYPE);
        beans.registerBeanDefinition("throwingScopedDependency", dependencyDefinition);
        var handlerDefinition = new RootBeanDefinition(ThrowingScopedHandler.class);
        handlerDefinition.setScope(BeanDefinition.SCOPE_PROTOTYPE);
        beans.registerBeanDefinition("throwingScopedHandler", handlerDefinition);
        try (var context = new AnnotationConfigApplicationContext(beans)) {
            context.refresh();
            var services =
                    ZLinkHandlerActivator.services(
                            new ZLinkSpringHandlerFactory(context.getBeanFactory()));
            services.prepare(ThrowingScopedHandler.class);
            var activation =
                    ZLinkHandlerInstanceOwner.openActivation(services, ThrowingScopedHandler.class);

            Assertions.assertThrows(
                    IllegalStateException.class,
                    () ->
                            ZLinkHandlerInstanceOwner.createSingle(
                                    activation, ThrowingScopedHandler.class));
            assertEquals(1, ThrowingScopedDependency.destroyed.get());
        }
    }

    @Test
    void requestScopedHandlerIsCreatedAndDestroyedForEachDispatch() {
        LifecycleRequestHandler.reset();
        var beans = new DefaultListableBeanFactory();
        beans.registerScope("request", new SimpleThreadScope());
        var definition = new RootBeanDefinition(LifecycleRequestHandler.class);
        definition.setScope("request");
        definition.setAutowireMode(AbstractBeanDefinition.AUTOWIRE_CONSTRUCTOR);
        beans.registerBeanDefinition("requestHandler", definition);
        var services = ZLinkHandlerActivator.services(new ZLinkSpringHandlerFactory(beans));
        services.prepare(LifecycleRequestHandler.class);
        LifecycleRequestHandler previous = null;

        for (int index = 0; index < 2; index++) {
            var activation =
                    ZLinkHandlerInstanceOwner.openActivation(
                            services, LifecycleRequestHandler.class);
            var handler =
                    (LifecycleRequestHandler)
                            ZLinkHandlerInstanceOwner.createSingle(
                                    activation, LifecycleRequestHandler.class);
            if (previous != null) {
                assertNotSame(previous, handler);
            }
            ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
            previous = handler;
        }

        assertEquals(2, LifecycleRequestHandler.created.get());
        assertEquals(2, LifecycleRequestHandler.destroyed.get());
    }

    @Test
    void runtimeServiceOverrideKeepsSingletonHandlerOnTheExistingActivationPath() {
        FieldDependency springDependency = new FieldDependency("spring");
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("fieldDependency", springDependency);
        var definition = new RootBeanDefinition(RuntimeOverrideHandler.class);
        definition.setAutowireMode(AbstractBeanDefinition.AUTOWIRE_CONSTRUCTOR);
        beans.registerBeanDefinition("runtimeOverrideHandler", definition);
        try (var context = new AnnotationConfigApplicationContext(beans)) {
            context.refresh();
            var springHandler = context.getBean(RuntimeOverrideHandler.class);
            var runtimeDependency = new FieldDependency("runtime");
            var services =
                    ZLinkHandlerActivator.services(
                                    new ZLinkSpringHandlerFactory(context.getBeanFactory()))
                            .add(FieldDependency.class, runtimeDependency);
            services.prepare(RuntimeOverrideHandler.class);

            var activation =
                    ZLinkHandlerInstanceOwner.openActivation(
                            services, RuntimeOverrideHandler.class);
            var handler =
                    (RuntimeOverrideHandler)
                            ZLinkHandlerInstanceOwner.createSingle(
                                    activation, RuntimeOverrideHandler.class);

            assertNotSame(springHandler, handler);
            assertSame(runtimeDependency, handler.dependency);
            ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
        }
    }

    @Test
    void nestedRuntimeServiceOverrideHasTheSamePrecedenceInTypedAndRegularActivation() {
        var beans = new DefaultListableBeanFactory();
        var springDependency = new FieldDependency("spring");
        beans.registerBeanDefinition(
                "fieldDependency",
                new RootBeanDefinition(FieldDependency.class, () -> springDependency));
        var definition = new RootBeanDefinition(RuntimeOverrideHandler.class);
        definition.setAutowireMode(AbstractBeanDefinition.AUTOWIRE_CONSTRUCTOR);
        beans.registerBeanDefinition("runtimeOverrideHandler", definition);
        try (var context = new AnnotationConfigApplicationContext(beans)) {
            context.refresh();
            var factory = new ZLinkSpringHandlerFactory(context.getBeanFactory());
            factory.prepare(RuntimeOverrideHandler.class);
            var runtimeDependency = new FieldDependency("runtime");
            var services =
                    ZLinkHandlerActivator.services(ZLinkHandlerActivator.services(factory))
                            .add(FieldDependency.class, runtimeDependency);
            services.prepare(RuntimeOverrideHandler.class);

            var regularActivation = ZLinkHandlerInstanceOwner.openActivation(services);
            var regularHandler =
                    (RuntimeOverrideHandler)
                            ZLinkHandlerInstanceOwner.createSingle(
                                    regularActivation, RuntimeOverrideHandler.class);
            try {
                assertSame(runtimeDependency, regularHandler.dependency);
            } finally {
                ZLinkHandlerInstanceOwner.closeSingle(regularActivation, regularHandler);
            }

            var typedActivation =
                    ZLinkHandlerInstanceOwner.openActivation(
                            services, RuntimeOverrideHandler.class);
            var typedHandler =
                    (RuntimeOverrideHandler)
                            ZLinkHandlerInstanceOwner.createSingle(
                                    typedActivation, RuntimeOverrideHandler.class);
            try {
                assertSame(runtimeDependency, typedHandler.dependency);
            } finally {
                ZLinkHandlerInstanceOwner.closeSingle(typedActivation, typedHandler);
            }
        }
    }

    @Test
    void lazyConstructorDependencyRemainsLazyOnThePerDispatchActivationPath() {
        LazyConstructorHandler.reset();
        LazyDependency.created.set(0);
        LazyDependency.destroyed.set(0);
        try (var context = new AnnotationConfigApplicationContext()) {
            context.register(LazyDependencyConfig.class);
            context.getDefaultListableBeanFactory()
                    .registerBeanDefinition(
                            "lazyConstructorHandler",
                            new RootBeanDefinition(LazyConstructorHandler.class));
            context.refresh();
            var services =
                    ZLinkHandlerActivator.services(
                            new ZLinkSpringHandlerFactory(context.getBeanFactory()));
            services.prepare(LazyConstructorHandler.class);

            Assertions.assertFalse(
                    context.getDefaultListableBeanFactory().containsSingleton("lazyDependency"));
            ZLinkHandlerActivator.Activation previousActivation = null;
            for (int index = 0; index < 2; index++) {
                var activation =
                        ZLinkHandlerInstanceOwner.openActivation(
                                services, LazyConstructorHandler.class);
                if (previousActivation != null) {
                    assertNotSame(previousActivation, activation);
                }
                var handler =
                        (LazyConstructorHandler)
                                ZLinkHandlerInstanceOwner.createSingle(
                                        activation, LazyConstructorHandler.class);

                if (index == 0) {
                    Assertions.assertFalse(
                            context.getDefaultListableBeanFactory()
                                    .containsSingleton("lazyDependency"));
                }
                assertEquals("ready", handler.dependency.status());
                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
                previousActivation = activation;
            }

            assertEquals(3, LazyConstructorHandler.created.get());
            assertEquals(1, LazyDependency.created.get());
            assertEquals(2, LazyConstructorHandler.destroyed.get());
        }
        assertEquals(1, LazyDependency.destroyed.get());
    }

    @Configuration
    static class LazyDependencyConfig {
        @Bean
        @Lazy
        LazyDependency lazyDependency() {
            return new LazyDependency();
        }
    }

    public static final class LazyConstructorHandler
            implements ZLinkRequestHandler<String, String>, DisposableBean {
        static final AtomicInteger created = new AtomicInteger();
        static final AtomicInteger destroyed = new AtomicInteger();

        final LazyDependency dependency;

        public LazyConstructorHandler(@Lazy LazyDependency dependency) {
            this.dependency = dependency;
            created.incrementAndGet();
        }

        static void reset() {
            created.set(0);
            destroyed.set(0);
        }

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }

        @Override
        public void destroy() {
            destroyed.incrementAndGet();
        }
    }

    public static class LazyDependency implements DisposableBean {
        static final AtomicInteger created = new AtomicInteger();
        static final AtomicInteger destroyed = new AtomicInteger();

        public LazyDependency() {
            created.incrementAndGet();
        }

        public String status() {
            return "ready";
        }

        @Override
        public void destroy() {
            destroyed.incrementAndGet();
        }
    }

    public static final class LifecycleRequestHandler
            implements ZLinkRequestHandler<String, String>, DisposableBean {
        static final AtomicInteger created = new AtomicInteger();
        static final AtomicInteger destroyed = new AtomicInteger();
        final ActivationDependency dependency;

        public LifecycleRequestHandler() {
            this(null);
        }

        public LifecycleRequestHandler(ActivationDependency dependency) {
            this.dependency = dependency;
            created.incrementAndGet();
        }

        static void reset() {
            created.set(0);
            destroyed.set(0);
        }

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }

        @Override
        public void destroy() {
            destroyed.incrementAndGet();
        }
    }

    @Configuration
    static class SingletonLifecycleHandlerConfig {
        @Bean
        ActivationDependency activationDependency() {
            return new ActivationDependency();
        }

        @Bean
        @Lazy
        LifecycleRequestHandler lifecycleRequestHandler(ActivationDependency dependency) {
            return new LifecycleRequestHandler(dependency);
        }
    }

    public static final class ActivationDependency implements DisposableBean {
        static final AtomicInteger destroyed = new AtomicInteger();

        @Override
        public void destroy() {
            destroyed.incrementAndGet();
        }
    }

    public static final class PrototypeLifecycleRequestHandler
            implements ZLinkRequestHandler<String, String>, InitializingBean, DisposableBean {
        static final AtomicInteger created = new AtomicInteger();
        static final AtomicInteger initialized = new AtomicInteger();
        static final AtomicInteger destroyed = new AtomicInteger();
        final ActivationDependency dependency;

        public PrototypeLifecycleRequestHandler(ActivationDependency dependency) {
            this.dependency = dependency;
            created.incrementAndGet();
        }

        static void reset() {
            created.set(0);
            initialized.set(0);
            destroyed.set(0);
        }

        @Override
        public void afterPropertiesSet() {
            initialized.incrementAndGet();
        }

        @Override
        public void destroy() {
            destroyed.incrementAndGet();
        }

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    public static final class ScopedPrototypeHandler
            implements ZLinkRequestHandler<String, String> {
        final ScopedDependency dependency;

        public ScopedPrototypeHandler(@Qualifier("selected") ScopedDependency dependency) {
            this.dependency = dependency;
        }

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    public static final class ThrowingScopedHandler implements ZLinkRequestHandler<String, String> {
        public ThrowingScopedHandler(ThrowingScopedDependency dependency) {
            throw new IllegalStateException("handler constructor failed");
        }

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    public static final class ThrowingScopedDependency implements DisposableBean {
        static final AtomicInteger destroyed = new AtomicInteger();

        @Override
        public void destroy() {
            destroyed.incrementAndGet();
        }
    }

    public static final class RuntimeOverrideHandler
            implements ZLinkRequestHandler<String, String> {
        final FieldDependency dependency;

        public RuntimeOverrideHandler(FieldDependency dependency) {
            this.dependency = dependency;
        }

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    @Test
    void packetHandlerReceivesRuntimeSessionContextAndProcessesPacket() throws Exception {
        var backend = new FakeZLinkBackendAdapterFactory();
        ContextPacketHandler.handled = new CompletableFuture<>();
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(ZLinkBackendAdapterProvider.class, () -> backend);
            context.registerBean(
                    ZLinkFrameworkConfigurer.class,
                    () ->
                            options -> {
                                var stream = options.addStreamNode("context.stream");
                                stream.bind("inproc://context-stream");
                                stream.registerSession(ContextSession.class);
                                stream.addSessionPacketHandler(ContextPacketHandler.class);
                            });
            context.register(ChannelConfig.class, ZLinkFrameworkAutoConfiguration.class);
            context.refresh();
            backend.dispatchStreamPacket(
                    "context.packet",
                    Message.from("{\"value\":\"payload\"}".getBytes(StandardCharsets.UTF_8)),
                    ZLinkStreamCodec.JSON);
            assertEquals("payload", ContextPacketHandler.handled.get(2, TimeUnit.SECONDS));
        }
    }

    public static final class ContextPacketHandler {
        static CompletableFuture<String> handled;
        private final ZLinkSessionContext context;

        public ContextPacketHandler(ZLinkSessionContext context) {
            this.context = context;
        }

        public Class<ContextPacket> messageType() {
            return ContextPacket.class;
        }

        public String packetName() {
            return "context.packet";
        }

        @ZLinkStreamPacket
        public CompletionStage<Void> handle(
                ZLinkSessionContext context,
                ZLinkSessionDispatchContext dispatch,
                ContextPacket packet) {
            assertSame(this.context, context);
            handled.complete(packet.value());
            return CompletableFuture.completedFuture(null);
        }
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    public static final class ContextSession implements ZLinkSession {
        private final ZLinkSessionContext context;
        private final ZLinkSessionPacketDispatcher dispatcher;

        public ContextSession(
                ZLinkSessionContext context, ZLinkSessionPacketDispatcher dispatcher) {
            this.context = context;
            this.dispatcher = dispatcher;
        }

        public ZLinkSessionContext context() {
            return context;
        }

        public CompletionStage<Void> onConnected() {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onDisconnected() {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            return dispatcher.tryHandle(context, dispatch, payload).thenApply(ignored -> null);
        }
    }

    @ZLinkPacket("context.packet")
    public record ContextPacket(String value) {}

    @Test
    void spotReceivesRuntimeContextAndActivatesInSpring() throws Exception {
        ContextSpot.activated = new CompletableFuture<>();
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(
                    ZLinkBackendAdapterProvider.class, ZLinkJavaBackendAdapterFactory::new);
            context.registerBean(
                    ZLinkFrameworkConfigurer.class,
                    () ->
                            options -> {
                                options.addLocationStore(new ZLinkInMemoryLocationStore());
                                var mesh = options.addRouteMesh("context.mesh");
                                mesh.listen("inproc://context-spot");
                                mesh.channelName("context.mesh").server();
                                mesh.objects()
                                        .server()
                                        .addSpotFactory(
                                                "context.spot",
                                                ContextSpot.class,
                                                factory -> factory.disableRelocation());
                            });
            context.register(ChannelConfig.class, ZLinkFrameworkAutoConfiguration.class);
            context.refresh();
            context.getBean(ZLinkSpotManager.class)
                    .create("context.spot")
                    .inMesh("context.mesh")
                    .submit()
                    .toCompletableFuture()
                    .join();
            Assertions.assertNotNull(ContextSpot.activated.get(2, TimeUnit.SECONDS));
        }
    }

    public static final class ContextSpot implements ZLinkSpot<ZLinkActor> {
        static CompletableFuture<ZLinkSpotContext> activated;
        private final ZLinkSpotContext context;

        public ContextSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        public ZLinkSpotContext context() {
            return context;
        }

        public CompletionStage<Void> onInitialize() {
            activated.complete(context);
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    @Test
    void aSharedSpringFactoryKeepsRegistrationCatalogPlansSeparate() {
        var factory = new ZLinkSpringHandlerFactory(new DefaultListableBeanFactory());
        var first = ZLinkHandlerActivator.services(factory);
        var second = ZLinkHandlerActivator.services(factory);
        var dependency = new FieldDependency("runtime");
        first.add(FieldDependency.class, dependency);
        first.prepare(SpringCatalogHandler.class);
        second.prepare(SpringCatalogHandler.class);
        try (var activation = first.openActivation()) {
            assertSame(
                    dependency,
                    ((SpringCatalogHandler) activation.create(SpringCatalogHandler.class))
                            .dependency);
        }
        try (var activation = second.openActivation()) {
            Assertions.assertNull(
                    ((SpringCatalogHandler) activation.create(SpringCatalogHandler.class))
                            .dependency);
        }
    }

    public static final class SpringCatalogHandler {
        final FieldDependency dependency;

        public SpringCatalogHandler(FieldDependency dependency) {
            this.dependency = dependency;
        }

        public SpringCatalogHandler() {
            dependency = null;
        }
    }

    @Test
    void frameworkServicesAreAvailableWhenCompilingTheStartupPlan() {
        try (var context = channelContext(new CountingBeanFactory(), RuntimeHandler.class, null)) {
            assertEquals("reply", reply(context));
        }
    }

    public static final class RuntimeHandler implements ZLinkRequestHandler<String, String> {
        public RuntimeHandler(ZLinkFrameworkRuntime runtime) {
            Assertions.assertNotNull(runtime);
        }

        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture("reply");
        }
    }

    @Test
    void preparedChannelConstructionNeverQueriesRejectedDependencies() {
        var beans = new CountingBeanFactory();
        try (var context = channelContext(beans, PlannedHandler.class, PlannedFilter.class)) {
            PlannedHandler.calls.set(0);
            PlannedFilter.calls.set(0);
            beans.missingSearches.set(0);
            ScopedDependency previous = null;
            for (int index = 0; index < 3; index++) {
                assertEquals("reply", reply(context));
                assertSame(PlannedHandler.dependency, PlannedFilter.dependency);
                if (previous != null) {
                    assertNotSame(previous, PlannedHandler.dependency);
                }
                previous = PlannedHandler.dependency;
            }
            assertEquals(3, PlannedHandler.calls.get());
            assertEquals(3, PlannedFilter.calls.get());
            assertEquals(0, beans.missingSearches.get());
        }
    }

    @Test
    void constructorBodyFailureDoesNotExecuteAnAlternativeConstructor() {
        ThrowingHandler.alternatives.set(0);
        try (var context = channelContext(new CountingBeanFactory(), ThrowingHandler.class, null)) {
            Assertions.assertThrows(CompletionException.class, () -> reply(context));
            assertEquals(0, ThrowingHandler.alternatives.get());
        }
    }

    @Test
    void filterConstructorFailureDoesNotExecuteAnAlternativeConstructor() {
        ThrowingFilter.alternatives.set(0);
        try (var context =
                channelContext(
                        new CountingBeanFactory(), PlannedHandler.class, ThrowingFilter.class)) {
            Assertions.assertThrows(CompletionException.class, () -> reply(context));
            assertEquals(0, ThrowingFilter.alternatives.get());
        }
    }

    @Test
    void ambiguousConstructorFailsHostStartupWithoutCreatingPrototypeDependencies() {
        ScopedDependency.instances.set(0);
        Assertions.assertThrows(
                ApplicationContextException.class,
                () -> {
                    try (var ignored =
                            channelContext(
                                    new CountingBeanFactory(), AmbiguousHandler.class, null)) {}
                });
        assertEquals(0, ScopedDependency.instances.get());
    }

    public static final class ThrowingFilter implements ZLinkHandlerFilter {
        static final AtomicInteger alternatives = new AtomicInteger();

        public ThrowingFilter(@Qualifier("selected") ScopedDependency dependency) {
            throw new IllegalStateException("filter constructor body failed");
        }

        public ThrowingFilter() {
            alternatives.incrementAndGet();
        }

        public <T> CompletionStage<T> invoke(
                ZLinkHandlerFilterContext context, ZLinkHandlerFilterNext<T> next) {
            return next.invoke();
        }
    }

    public static final class AmbiguousHandler implements ZLinkRequestHandler<String, String> {
        public AmbiguousHandler(ScopedDependency dependency) {
            throw new AssertionError("Ambiguous handler constructor executed");
        }

        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture("reply");
        }
    }

    @Test
    void unavailableConstructorFailsHostStartupWithoutConstructingAnything() {
        UnavailableHandler.calls.set(0);
        ScopedDependency.instances.set(0);
        Assertions.assertThrows(
                ApplicationContextException.class,
                () -> {
                    try (var ignored =
                            channelContext(
                                    new CountingBeanFactory(), UnavailableHandler.class, null)) {}
                });
        assertEquals(0, UnavailableHandler.calls.get());
        assertEquals(0, ScopedDependency.instances.get());
    }

    private static AnnotationConfigApplicationContext channelContext(
            CountingBeanFactory beans,
            Class<? extends ZLinkRequestHandler<String, String>> handler,
            Class<?> filter) {
        var context = new AnnotationConfigApplicationContext(beans);
        context.register(ShortcutConfig.class, ChannelConfig.class);
        context.registerBean(
                ZLinkFrameworkConfigurer.class,
                () ->
                        options -> {
                            if (filter != null) {
                                options.useFilter(filter.asSubclass(ZLinkHandlerFilter.class));
                            }
                            var channel = options.addClientServerChannel("construction");
                            channel.client();
                            channel.server()
                                    .listen()
                                    .addRequestHandler(handler, String.class, String.class);
                        });
        context.register(ZLinkFrameworkAutoConfiguration.class);
        try {
            context.refresh();
            return context;
        } catch (RuntimeException failure) {
            context.close();
            throw failure;
        }
    }

    @Configuration
    @EnableZLinkFramework
    static class ChannelConfig {}

    private static String reply(AnnotationConfigApplicationContext context) {
        return context.getBean(ZLinkClient.class)
                .requestToChannel("construction", "request")
                .submit(String.class)
                .toCompletableFuture()
                .join();
    }

    public static final class PlannedHandler implements ZLinkRequestHandler<String, String> {
        static final AtomicInteger calls = new AtomicInteger();
        static ScopedDependency dependency;

        public PlannedHandler(
                MissingDependency missing, @Qualifier("selected") ScopedDependency value) {
            throw new AssertionError("Rejected constructor executed");
        }

        public PlannedHandler(@Qualifier("selected") ScopedDependency value) {
            calls.incrementAndGet();
            dependency = value;
        }

        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture("reply");
        }
    }

    public static final class PlannedFilter implements ZLinkHandlerFilter {
        static final AtomicInteger calls = new AtomicInteger();
        static ScopedDependency dependency;

        public PlannedFilter(
                MissingDependency missing, @Qualifier("selected") ScopedDependency value) {
            throw new AssertionError("Rejected constructor executed");
        }

        public PlannedFilter(@Qualifier("selected") ScopedDependency value) {
            calls.incrementAndGet();
            dependency = value;
        }

        public <T> CompletionStage<T> invoke(
                ZLinkHandlerFilterContext context, ZLinkHandlerFilterNext<T> next) {
            return next.invoke();
        }
    }

    public static final class ThrowingHandler implements ZLinkRequestHandler<String, String> {
        static final AtomicInteger alternatives = new AtomicInteger();

        public ThrowingHandler(@Qualifier("selected") ScopedDependency dependency) {
            throw new IllegalStateException("constructor body failed");
        }

        public ThrowingHandler() {
            alternatives.incrementAndGet();
        }

        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture("reply");
        }
    }

    public static final class UnavailableHandler implements ZLinkRequestHandler<String, String> {
        static final AtomicInteger calls = new AtomicInteger();

        public UnavailableHandler(
                @Qualifier("selected") ScopedDependency dependency, MissingDependency missing) {
            calls.incrementAndGet();
        }

        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture("reply");
        }
    }

    @Test
    void optionalServiceLookupPreservesCreationFailureAndReturnsNullOnlyForAbsence() {
        var beans = new DefaultListableBeanFactory();
        var factory = new ZLinkSpringHandlerFactory(beans);
        org.junit.jupiter.api.Assertions.assertNull(factory.findService(FieldDependency.class));
        var original = new IllegalStateException("service creation failed");
        var definition =
                new org.springframework.beans.factory.support.RootBeanDefinition(
                        FieldDependency.class);
        definition.setInstanceSupplier(
                () -> {
                    throw original;
                });
        beans.registerBeanDefinition("dependency", definition);
        var failure =
                org.junit.jupiter.api.Assertions.assertThrows(
                        org.springframework.beans.factory.BeanCreationException.class,
                        () -> factory.findService(FieldDependency.class));
        assertSame(original, failure.getMostSpecificCause());
    }

    @Test
    void ignoresUnrelatedAutowiredAnnotationWithTheSameSimpleName() throws Exception {
        try (AnnotationConfigApplicationContext context =
                new AnnotationConfigApplicationContext(ShortcutConfig.class)) {
            var factory = new ZLinkSpringHandlerFactory(context.getBeanFactory());
            try (var activation = factory.openActivation()) {
                var handler =
                        (AnnotationIdentityHandler)
                                activation.create(AnnotationIdentityHandler.class);
                assertTrue(handler.springConstructorSelected());
            }
        }
    }

    @Test
    void unrelatedPreDestroyAnnotationDoesNotSuppressAutoCloseable() {
        var factory = new ZLinkSpringHandlerFactory(new DefaultListableBeanFactory());
        var handler =
                (AnnotationIdentityCloseable) factory.create(AnnotationIdentityCloseable.class);
        factory.destroy(handler);
        assertEquals(1, handler.closeCount());
    }

    private static final class UnrelatedAnnotations {
        @java.lang.annotation.Retention(java.lang.annotation.RetentionPolicy.RUNTIME)
        @java.lang.annotation.Target(java.lang.annotation.ElementType.CONSTRUCTOR)
        @interface Autowired {}

        @java.lang.annotation.Retention(java.lang.annotation.RetentionPolicy.RUNTIME)
        @java.lang.annotation.Target(java.lang.annotation.ElementType.METHOD)
        @interface PreDestroy {}
    }

    public static final class AnnotationIdentityHandler {
        private final boolean springConstructorSelected;

        @Autowired
        public AnnotationIdentityHandler(FieldDependency dependency) {
            springConstructorSelected = true;
        }

        @UnrelatedAnnotations.Autowired
        public AnnotationIdentityHandler(
                FieldDependency dependency, @Qualifier("selected") ScopedDependency scoped) {
            springConstructorSelected = false;
        }

        public boolean springConstructorSelected() {
            return springConstructorSelected;
        }
    }

    public static final class AnnotationIdentityCloseable implements AutoCloseable {
        private int closeCount;

        @Override
        @UnrelatedAnnotations.PreDestroy
        public void close() {
            closeCount++;
        }

        public int closeCount() {
            return closeCount;
        }
    }

    @Test
    void preparesConstructorAndScalarDependencyBeforeFirstActivation() throws Exception {
        CountingBeanFactory beanFactory = new CountingBeanFactory();
        try (AnnotationConfigApplicationContext context =
                new AnnotationConfigApplicationContext(beanFactory)) {
            context.register(ShortcutConfig.class);
            context.refresh();
            ZLinkSpringHandlerFactory factory = new ZLinkSpringHandlerFactory(beanFactory);
            ScopedDependency.instances.set(0);

            factory.prepare(PreparedHandler.class);
            beanFactory.resetCandidateSearches();
            assertEquals(
                    0,
                    ScopedDependency.instances.get(),
                    "preparation must not create a scoped dependency");

            try (var owner = new ZLinkHandlerInstanceOwner(factory)) {
                PreparedHandler handler = (PreparedHandler) owner.instance(PreparedHandler.class);
                assertEquals("selected", handler.dependency.value);
            }

            assertEquals(
                    0,
                    beanFactory.candidateSearches(),
                    "the first activation must use registration-time dependency metadata");
            assertEquals(1, ScopedDependency.instances.get());
        }
    }

    @Test
    void cachesFrozenScalarCandidateWithoutChangingScopeOrBeanLifecycle() {
        CountingBeanFactory beanFactory = new CountingBeanFactory();
        try (AnnotationConfigApplicationContext context =
                new AnnotationConfigApplicationContext(beanFactory)) {
            context.register(ShortcutConfig.class);
            context.refresh();
            beanFactory.resetCandidateSearches();
            ShortcutPostProcessor.reset();
            ZLinkSpringHandlerFactory factory = new ZLinkSpringHandlerFactory(beanFactory);

            ScopedDependency first;
            try (var owner = new ZLinkHandlerInstanceOwner(factory)) {
                ShortcutHandler handler = (ShortcutHandler) owner.instance(ShortcutHandler.class);
                ShortcutFilter filter = (ShortcutFilter) owner.instance(ShortcutFilter.class);
                first = handler.dependency;

                assertEquals("selected", first.value);
                assertSame(first, filter.dependency);
                assertEquals("field", handler.field.value);
                assertEquals("method", handler.method.value);
            }
            int candidateSearchesAfterFirstActivation = beanFactory.candidateSearches();
            assertTrue(candidateSearchesAfterFirstActivation > 0);
            assertEquals(2, ShortcutPostProcessor.initialized.get());

            try (var owner = new ZLinkHandlerInstanceOwner(factory)) {
                ShortcutHandler handler = (ShortcutHandler) owner.instance(ShortcutHandler.class);
                ShortcutFilter filter = (ShortcutFilter) owner.instance(ShortcutFilter.class);

                assertNotSame(first, handler.dependency);
                assertSame(handler.dependency, filter.dependency);
                assertEquals("field", handler.field.value);
                assertEquals("method", handler.method.value);
            }

            assertEquals(
                    candidateSearchesAfterFirstActivation,
                    beanFactory.candidateSearches(),
                    "the second activation must use the cached name shortcut");
            assertEquals(4, ShortcutPostProcessor.initialized.get());
        }
    }

    @Test
    void preservesAggregateOptionalAndProviderResolutionOutsideTheShortcut() {
        CountingBeanFactory beanFactory = new CountingBeanFactory();
        try (AnnotationConfigApplicationContext context =
                new AnnotationConfigApplicationContext(beanFactory)) {
            context.register(ShortcutConfig.class);
            context.refresh();
            beanFactory.resetCandidateSearches();
            ZLinkSpringHandlerFactory factory = new ZLinkSpringHandlerFactory(beanFactory);

            List<ScopedDependency> firstAggregate;
            List<FieldDependency> firstSingleAggregate;
            ScopedDependency firstProvided;
            try (var owner = new ZLinkHandlerInstanceOwner(factory)) {
                AggregateHandler aggregate =
                        (AggregateHandler) owner.instance(AggregateHandler.class);
                SingleAggregateHandler singleAggregate =
                        (SingleAggregateHandler) owner.instance(SingleAggregateHandler.class);
                LazyHandler lazy = (LazyHandler) owner.instance(LazyHandler.class);
                firstAggregate = aggregate.dependencies;
                firstSingleAggregate = singleAggregate.dependencies;
                firstProvided = lazy.selected.getObject();

                assertEquals(2, firstAggregate.size());
                assertEquals(1, firstSingleAggregate.size());
                assertEquals("field", firstSingleAggregate.getFirst().value);
                assertTrue(lazy.missing.isEmpty());
                assertEquals("selected", firstProvided.value);
            }
            int candidateSearchesAfterFirstActivation = beanFactory.candidateSearches();

            try (var owner = new ZLinkHandlerInstanceOwner(factory)) {
                AggregateHandler aggregate =
                        (AggregateHandler) owner.instance(AggregateHandler.class);
                SingleAggregateHandler singleAggregate =
                        (SingleAggregateHandler) owner.instance(SingleAggregateHandler.class);
                LazyHandler lazy = (LazyHandler) owner.instance(LazyHandler.class);

                assertNotSame(firstAggregate, aggregate.dependencies);
                assertEquals(2, aggregate.dependencies.size());
                assertNotSame(firstSingleAggregate, singleAggregate.dependencies);
                assertEquals(1, singleAggregate.dependencies.size());
                assertSame(
                        firstSingleAggregate.getFirst(), singleAggregate.dependencies.getFirst());
                assertTrue(lazy.missing.isEmpty());
                assertNotSame(firstProvided, lazy.selected.getObject());
            }

            assertTrue(
                    beanFactory.candidateSearches() > candidateSearchesAfterFirstActivation,
                    "aggregate resolution must remain on Spring's normal path");
        }
    }

    @Configuration
    static class ShortcutConfig {
        @Bean("selected")
        @Qualifier("selected")
        @Scope(ConfigurableBeanFactory.SCOPE_PROTOTYPE)
        ScopedDependency selectedDependency() {
            return new ScopedDependency("selected");
        }

        @Bean("other")
        @Qualifier("other")
        @Scope(ConfigurableBeanFactory.SCOPE_PROTOTYPE)
        ScopedDependency otherDependency() {
            return new ScopedDependency("other");
        }

        @Bean
        FieldDependency fieldDependency() {
            return new FieldDependency("field");
        }

        @Bean
        MethodDependency methodDependency() {
            return new MethodDependency("method");
        }

        @Bean
        ShortcutPostProcessor shortcutPostProcessor() {
            return new ShortcutPostProcessor();
        }
    }

    static final class CountingBeanFactory extends DefaultListableBeanFactory {
        private final AtomicInteger candidateSearches = new AtomicInteger();
        private final AtomicInteger missingSearches = new AtomicInteger();

        @Override
        protected Map<String, Object> findAutowireCandidates(
                String beanName, Class<?> requiredType, DependencyDescriptor descriptor) {
            candidateSearches.incrementAndGet();
            if (requiredType == MissingDependency.class) {
                missingSearches.incrementAndGet();
            }
            return super.findAutowireCandidates(beanName, requiredType, descriptor);
        }

        int candidateSearches() {
            return candidateSearches.get();
        }

        void resetCandidateSearches() {
            candidateSearches.set(0);
        }
    }

    public static final class ShortcutHandler {
        private final ScopedDependency dependency;
        @Autowired private FieldDependency field;
        private MethodDependency method;

        public ShortcutHandler(@Qualifier("selected") ScopedDependency dependency) {
            this.dependency = dependency;
        }

        @Autowired
        void setMethod(MethodDependency value) {
            method = value;
        }
    }

    public static final class PreparedHandler {
        private final ScopedDependency dependency;

        public PreparedHandler(@Qualifier("selected") ScopedDependency dependency) {
            this.dependency = dependency;
        }
    }

    public static final class ShortcutFilter {
        private final ScopedDependency dependency;

        public ShortcutFilter(@Qualifier("selected") ScopedDependency dependency) {
            this.dependency = dependency;
        }
    }

    public static final class AggregateHandler {
        private final List<ScopedDependency> dependencies;

        public AggregateHandler(List<ScopedDependency> dependencies) {
            this.dependencies = dependencies;
        }
    }

    public static final class SingleAggregateHandler {
        private final List<FieldDependency> dependencies;

        public SingleAggregateHandler(List<FieldDependency> dependencies) {
            this.dependencies = dependencies;
        }
    }

    public static final class LazyHandler {
        private final Optional<MissingDependency> missing;
        private final ObjectProvider<ScopedDependency> selected;

        public LazyHandler(
                Optional<MissingDependency> missing,
                @Qualifier("selected") ObjectProvider<ScopedDependency> selected) {
            this.missing = missing;
            this.selected = selected;
        }
    }

    static final class ScopedDependency {
        private static final AtomicInteger instances = new AtomicInteger();
        private final String value;

        ScopedDependency(String value) {
            instances.incrementAndGet();
            this.value = value;
        }
    }

    static final class FieldDependency {
        private final String value;

        FieldDependency(String value) {
            this.value = value;
        }
    }

    static final class MethodDependency {
        private final String value;

        MethodDependency(String value) {
            this.value = value;
        }
    }

    static final class MissingDependency {}

    static final class ShortcutPostProcessor implements BeanPostProcessor {
        private static final AtomicInteger initialized = new AtomicInteger();

        static void reset() {
            initialized.set(0);
        }

        @Override
        public Object postProcessAfterInitialization(Object bean, String beanName) {
            if (bean instanceof ShortcutHandler || bean instanceof ShortcutFilter) {
                initialized.incrementAndGet();
            }
            return bean;
        }
    }

    @Test
    void plainSingletonHandlerSkipsBeanWrapperImplAllocation() throws Exception {
        var javaBin =
                ProcessHandle.current()
                        .info()
                        .command()
                        .orElse(
                                java.nio.file.Path.of(
                                                System.getProperty("java.home"), "bin", "java")
                                        .toString());
        var process =
                new ProcessBuilder(
                                javaBin,
                                "-XX:-UseTLAB",
                                "-XX:-DoEscapeAnalysis",
                                "-XX:ActiveProcessorCount=2",
                                "-cp",
                                System.getProperty("java.class.path"),
                                PlainSingletonBeanWrapperProbe.class.getName())
                        .redirectErrorStream(true)
                        .start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int exitCode = process.waitFor();
        assertEquals(0, exitCode, output);
    }

    public static final class PlainSingletonBeanWrapperProbe {
        public static void main(String[] args) throws Exception {
            try (var context = new AnnotationConfigApplicationContext()) {
                context.registerBean(ActivationDependency.class);
                context.refresh();
                var dependency = context.getBean(ActivationDependency.class);
                var services =
                        ZLinkHandlerActivator.services(
                                new ZLinkSpringHandlerFactory(context.getBeanFactory()));
                services.prepare(PlainSingletonRequestHandler.class);

                PlainSingletonRequestHandler previous = null;
                for (int index = 0; index < 10; index++) {
                    var activation =
                            ZLinkHandlerInstanceOwner.openActivation(
                                    services, PlainSingletonRequestHandler.class);
                    var handler =
                            (PlainSingletonRequestHandler)
                                    ZLinkHandlerInstanceOwner.createSingle(
                                            activation, PlainSingletonRequestHandler.class);
                    assertSame(dependency, handler.dependency);
                    if (previous != null) {
                        assertNotSame(previous, handler);
                    }
                    ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
                    previous = handler;
                }

                java.nio.file.Path jfrFile =
                        java.nio.file.Files.createTempFile("zlink-beanwrapper-", ".jfr");
                long beanWrapperAllocations = 0L;
                try {
                    try (var recording = new jdk.jfr.Recording()) {
                        recording.enable("jdk.ObjectAllocationOutsideTLAB");
                        recording.start();
                        try {
                            for (int index = 0; index < 100; index++) {
                                var activation =
                                        ZLinkHandlerInstanceOwner.openActivation(
                                                services, PlainSingletonRequestHandler.class);
                                var handler =
                                        (PlainSingletonRequestHandler)
                                                ZLinkHandlerInstanceOwner.createSingle(
                                                        activation,
                                                        PlainSingletonRequestHandler.class);
                                assertSame(dependency, handler.dependency);
                                assertNotSame(previous, handler);
                                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
                                previous = handler;
                            }
                        } finally {
                            recording.stop();
                            recording.dump(jfrFile);
                        }
                    }
                    try (var reader = new jdk.jfr.consumer.RecordingFile(jfrFile)) {
                        while (reader.hasMoreEvents()) {
                            var event = reader.readEvent();
                            if (event.getEventType()
                                            .getName()
                                            .equals("jdk.ObjectAllocationOutsideTLAB")
                                    && event.getClass("objectClass")
                                            .getName()
                                            .equals("org.springframework.beans.BeanWrapperImpl")) {
                                beanWrapperAllocations++;
                            }
                        }
                    }
                } finally {
                    java.nio.file.Files.deleteIfExists(jfrFile);
                }
        assertEquals(
                0L,
                beanWrapperAllocations,
                "plain singleton handler must not allocate BeanWrapperImpl on each"
                        + " dispatch");
            }
        }
    }

    @Test
    void springBootStyleRegisterSingletonWithStandardBppsSkipsBeanWrapperImplAllocation()
            throws Exception {
        var javaBin =
                ProcessHandle.current()
                        .info()
                        .command()
                        .orElse(
                                java.nio.file.Path.of(
                                                System.getProperty("java.home"), "bin", "java")
                                        .toString());
        var process =
                new ProcessBuilder(
                                javaBin,
                                "-XX:-UseTLAB",
                                "-XX:-DoEscapeAnalysis",
                                "-XX:ActiveProcessorCount=2",
                                "-cp",
                                System.getProperty("java.class.path"),
                                SpringBootStyleBeanWrapperProbe.class.getName())
                        .redirectErrorStream(true)
                        .start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int exitCode = process.waitFor();
        assertEquals(0, exitCode, output);
    }

    public static final class SpringBootStyleBeanWrapperProbe {
        public static void main(String[] args) throws Exception {
            try (var context = new AnnotationConfigApplicationContext()) {
                var dependency = new ActivationDependency();
                context.getDefaultListableBeanFactory()
                        .registerSingleton("activationDependency", dependency);
                org.springframework.boot.context.properties
                        .ConfigurationPropertiesBindingPostProcessor.register(
                        context.getDefaultListableBeanFactory());
                try {
                    Class<?> autoProxy =
                            Class.forName(
                                    "org.springframework.aop.framework.autoproxy"
                                            + ".InfrastructureAdvisorAutoProxyCreator");
                    context.getDefaultListableBeanFactory()
                            .registerBeanDefinition(
                                    "org.springframework.aop.config.internalAutoProxyCreator",
                                    new RootBeanDefinition(autoProxy));
                } catch (ClassNotFoundException ignored) {
                    // spring-aop is not on every standalone unit-test classpath.
                }
                context.refresh();
                var services =
                        ZLinkHandlerActivator.services(
                                new ZLinkSpringHandlerFactory(context.getBeanFactory()));
                services.prepare(PlainSingletonRequestHandler.class);

                PlainSingletonRequestHandler previous = null;
                for (int index = 0; index < 10; index++) {
                    var activation =
                            ZLinkHandlerInstanceOwner.openActivation(
                                    services, PlainSingletonRequestHandler.class);
                    var handler =
                            (PlainSingletonRequestHandler)
                                    ZLinkHandlerInstanceOwner.createSingle(
                                            activation, PlainSingletonRequestHandler.class);
                    assertSame(dependency, handler.dependency);
                    if (previous != null) {
                        assertNotSame(previous, handler);
                    }
                    ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
                    previous = handler;
                }

                java.nio.file.Path jfrFile =
                        java.nio.file.Files.createTempFile("zlink-sb-beanwrapper-", ".jfr");
                long beanWrapperAllocations = 0L;
                try {
                    try (var recording = new jdk.jfr.Recording()) {
                        recording.enable("jdk.ObjectAllocationOutsideTLAB");
                        recording.start();
                        try {
                            for (int index = 0; index < 100; index++) {
                                var activation =
                                        ZLinkHandlerInstanceOwner.openActivation(
                                                services, PlainSingletonRequestHandler.class);
                                var handler =
                                        (PlainSingletonRequestHandler)
                                                ZLinkHandlerInstanceOwner.createSingle(
                                                        activation,
                                                        PlainSingletonRequestHandler.class);
                                assertSame(dependency, handler.dependency);
                                assertNotSame(previous, handler);
                                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
                                previous = handler;
                            }
                        } finally {
                            recording.stop();
                            recording.dump(jfrFile);
                        }
                    }
                    try (var reader = new jdk.jfr.consumer.RecordingFile(jfrFile)) {
                        while (reader.hasMoreEvents()) {
                            var event = reader.readEvent();
                            if (event.getEventType()
                                            .getName()
                                            .equals("jdk.ObjectAllocationOutsideTLAB")
                                    && event.getClass("objectClass")
                                            .getName()
                                            .equals("org.springframework.beans.BeanWrapperImpl")) {
                                beanWrapperAllocations++;
                            }
                        }
                    }
                } finally {
                    java.nio.file.Files.deleteIfExists(jfrFile);
                }
                assertEquals(
                        0L,
                        beanWrapperAllocations,
                        "Spring Boot registerSingleton + standard BPPs must not allocate"
                                + " BeanWrapperImpl on each dispatch");
            }
        }
    }

    @Test
    void mixedScopeHandlerCreatesFreshPrototypeDependencyPerDispatch() {
        ScopedDependency.instances.set(0);
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(ActivationDependency.class);
            var protoDef =
                    new RootBeanDefinition(
                            ScopedDependency.class, () -> new ScopedDependency("proto"));
            protoDef.setScope(BeanDefinition.SCOPE_PROTOTYPE);
            context.getDefaultListableBeanFactory()
                    .registerBeanDefinition("protoDependency", protoDef);
            context.refresh();
            var singleton = context.getBean(ActivationDependency.class);
            var services =
                    ZLinkHandlerActivator.services(
                            new ZLinkSpringHandlerFactory(context.getBeanFactory()));
            services.prepare(MixedScopeRequestHandler.class);

            ScopedDependency previousProto = null;
            for (int index = 0; index < 3; index++) {
                var activation =
                        ZLinkHandlerInstanceOwner.openActivation(
                                services, MixedScopeRequestHandler.class);
                var handler =
                        (MixedScopeRequestHandler)
                                ZLinkHandlerInstanceOwner.createSingle(
                                        activation, MixedScopeRequestHandler.class);
                assertSame(singleton, handler.singleton);
                if (previousProto != null) {
                    assertNotSame(previousProto, handler.prototype);
                }
                previousProto = handler.prototype;
                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
            }
            assertEquals(3, ScopedDependency.instances.get());
        }
    }

    @Test
    void handlersWithSpringInjectionLifecycleAwareOrCustomBppKeepExistingPath() {
        LifecycleCallbacksHandler.postConstructCalls.set(0);
        LifecycleCallbacksHandler.afterPropertiesCalls.set(0);
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(ActivationDependency.class);
            var customBppCalls = new AtomicInteger();
            context.getDefaultListableBeanFactory()
                    .addBeanPostProcessor(
                            new BeanPostProcessor() {
                                @Override
                                public Object postProcessAfterInitialization(
                                        Object bean, String beanName) {
                                    if (bean instanceof PlainSingletonRequestHandler) {
                                        customBppCalls.incrementAndGet();
                                    }
                                    return bean;
                                }
                            });
            context.refresh();
            var dependency = context.getBean(ActivationDependency.class);
            var services =
                    ZLinkHandlerActivator.services(
                            new ZLinkSpringHandlerFactory(context.getBeanFactory()));

            // @Autowired field injection
            services.prepare(AutowiredFieldHandler.class);
            var autowiredActivation =
                    ZLinkHandlerInstanceOwner.openActivation(services, AutowiredFieldHandler.class);
            var autowiredHandler =
                    (AutowiredFieldHandler)
                            ZLinkHandlerInstanceOwner.createSingle(
                                    autowiredActivation, AutowiredFieldHandler.class);
            assertSame(dependency, autowiredHandler.fieldDependency);
            ZLinkHandlerInstanceOwner.closeSingle(autowiredActivation, autowiredHandler);

            // @PostConstruct + InitializingBean + BeanFactoryAware
            services.prepare(LifecycleCallbacksHandler.class);
            var lifecycleActivation =
                    ZLinkHandlerInstanceOwner.openActivation(
                            services, LifecycleCallbacksHandler.class);
            var lifecycleHandler =
                    (LifecycleCallbacksHandler)
                            ZLinkHandlerInstanceOwner.createSingle(
                                    lifecycleActivation, LifecycleCallbacksHandler.class);
            assertEquals(1, LifecycleCallbacksHandler.postConstructCalls.get());
            assertEquals(1, LifecycleCallbacksHandler.afterPropertiesCalls.get());
            assertSame(context.getBeanFactory(), lifecycleHandler.beanFactory);
            ZLinkHandlerInstanceOwner.closeSingle(lifecycleActivation, lifecycleHandler);

            // Plain handler with custom BeanPostProcessor must still go through initializeBean
            services.prepare(PlainSingletonRequestHandler.class);
            var plainActivation =
                    ZLinkHandlerInstanceOwner.openActivation(
                            services, PlainSingletonRequestHandler.class);
            var plainHandler =
                    (PlainSingletonRequestHandler)
                            ZLinkHandlerInstanceOwner.createSingle(
                                    plainActivation, PlainSingletonRequestHandler.class);
            assertEquals(1, customBppCalls.get());
            ZLinkHandlerInstanceOwner.closeSingle(plainActivation, plainHandler);
        }
    }

    @Test
    void configurationPropertiesHandlerBindsPropertiesInSpringBootStyleContext() {
        try (var context = new AnnotationConfigApplicationContext()) {
            var environment = new org.springframework.core.env.StandardEnvironment();
            environment
                    .getPropertySources()
                    .addFirst(
                            new org.springframework.core.env.MapPropertySource(
                                    "test", java.util.Map.of("zlink.test.prefix", "bound-value")));
            context.setEnvironment(environment);
            var dependency = new ActivationDependency();
            context.getDefaultListableBeanFactory()
                    .registerSingleton("activationDependency", dependency);
            org.springframework.boot.context.properties
                    .ConfigurationPropertiesBindingPostProcessor.register(
                    context.getDefaultListableBeanFactory());
            context.refresh();
            var services =
                    ZLinkHandlerActivator.services(
                            new ZLinkSpringHandlerFactory(context.getBeanFactory()));
            services.prepare(ConfigurationPropertiesRequestHandler.class);

            var activation =
                    ZLinkHandlerInstanceOwner.openActivation(
                            services, ConfigurationPropertiesRequestHandler.class);
            var handler =
                    (ConfigurationPropertiesRequestHandler)
                            ZLinkHandlerInstanceOwner.createSingle(
                                    activation, ConfigurationPropertiesRequestHandler.class);
            try {
                assertSame(dependency, handler.dependency);
                assertEquals("bound-value", handler.getPrefix());
            } finally {
                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
            }
        }
    }

    @Test
    void infrastructureAdvisorAutoProxyCreatorWrapsMatchingHandler() throws Exception {
        ProxiedRequestHandler.adviceCalls.set(0);
        try (var context = new AnnotationConfigApplicationContext()) {
            var dependency = new ActivationDependency();
            context.getDefaultListableBeanFactory()
                    .registerSingleton("activationDependency", dependency);
            var autoProxyDef =
                    new RootBeanDefinition(
                            org.springframework.aop.framework.autoproxy
                                    .InfrastructureAdvisorAutoProxyCreator.class);
            autoProxyDef.setRole(BeanDefinition.ROLE_INFRASTRUCTURE);
            autoProxyDef.getPropertyValues().add("proxyTargetClass", true);
            context.getDefaultListableBeanFactory()
                    .registerBeanDefinition(
                            "org.springframework.aop.config.internalAutoProxyCreator",
                            autoProxyDef);

            var pointcut =
                    new org.springframework.aop.support.StaticMethodMatcherPointcut() {
                        @Override
                        public boolean matches(
                                java.lang.reflect.Method method, Class<?> targetClass) {
                            return targetClass == ProxiedRequestHandler.class
                                    && method.getName().equals("handle");
                        }
                    };
            org.aopalliance.intercept.MethodInterceptor advice =
                    invocation -> {
                        ProxiedRequestHandler.adviceCalls.incrementAndGet();
                        Object result = invocation.proceed();
                        if (result instanceof CompletionStage<?> stage) {
                            @SuppressWarnings("unchecked")
                            CompletionStage<String> typed = (CompletionStage<String>) stage;
                            return typed.thenApply(value -> "proxied:" + value);
                        }
                        return result;
                    };
            var advisor =
                    new org.springframework.aop.support.DefaultPointcutAdvisor(pointcut, advice);
            var advisorDef =
                    new RootBeanDefinition(
                            org.springframework.aop.support.DefaultPointcutAdvisor.class,
                            () -> advisor);
            advisorDef.setRole(BeanDefinition.ROLE_INFRASTRUCTURE);
            context.getDefaultListableBeanFactory()
                    .registerBeanDefinition("testInfrastructureAdvisor", advisorDef);
            context.refresh();

            var services =
                    ZLinkHandlerActivator.services(
                            new ZLinkSpringHandlerFactory(context.getBeanFactory()));
            services.prepare(ProxiedRequestHandler.class);

            var activation =
                    ZLinkHandlerInstanceOwner.openActivation(
                            services, ProxiedRequestHandler.class);
            var handler =
                    (ProxiedRequestHandler)
                            ZLinkHandlerInstanceOwner.createSingle(
                                    activation, ProxiedRequestHandler.class);
            try {
                assertTrue(
                        org.springframework.aop.support.AopUtils.isAopProxy(handler),
                        "Matching handler must be wrapped by InfrastructureAdvisorAutoProxyCreator");
                String response =
                        handler.handle("hello", null)
                                .toCompletableFuture()
                                .get(2, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals("proxied:hello", response);
                assertEquals(1, ProxiedRequestHandler.adviceCalls.get());
            } finally {
                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
            }
        }
    }

    @org.springframework.boot.context.properties.ConfigurationProperties(prefix = "zlink.test")
    public static final class ConfigurationPropertiesRequestHandler
            implements ZLinkRequestHandler<String, String> {
        final ActivationDependency dependency;
        private String prefix;

        public ConfigurationPropertiesRequestHandler(ActivationDependency dependency) {
            this.dependency = dependency;
        }

        public String getPrefix() {
            return prefix;
        }

        public void setPrefix(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(prefix + ":" + request);
        }
    }

    public static class ProxiedRequestHandler
            implements ZLinkRequestHandler<String, String> {
        static final AtomicInteger adviceCalls = new AtomicInteger();
        final ActivationDependency dependency;

        public ProxiedRequestHandler(ActivationDependency dependency) {
            this.dependency = dependency;
        }

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    public static final class PlainSingletonRequestHandler
            implements ZLinkRequestHandler<String, String> {
        final ActivationDependency dependency;

        public PlainSingletonRequestHandler(ActivationDependency dependency) {
            this.dependency = dependency;
        }

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    public static final class MixedScopeRequestHandler
            implements ZLinkRequestHandler<String, String> {
        final ActivationDependency singleton;
        final ScopedDependency prototype;

        public MixedScopeRequestHandler(
                ActivationDependency singleton, ScopedDependency prototype) {
            this.singleton = singleton;
            this.prototype = prototype;
        }

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    public static final class AutowiredFieldHandler
            implements ZLinkRequestHandler<String, String> {
        @Autowired ActivationDependency fieldDependency;

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    public static final class LifecycleCallbacksHandler
            implements ZLinkRequestHandler<String, String>,
                    InitializingBean,
                    org.springframework.beans.factory.BeanFactoryAware {
        static final AtomicInteger postConstructCalls = new AtomicInteger();
        static final AtomicInteger afterPropertiesCalls = new AtomicInteger();
        final ActivationDependency dependency;
        org.springframework.beans.factory.BeanFactory beanFactory;

        public LifecycleCallbacksHandler(ActivationDependency dependency) {
            this.dependency = dependency;
        }

        @jakarta.annotation.PostConstruct
        void init() {
            postConstructCalls.incrementAndGet();
        }

        @Override
        public void afterPropertiesSet() {
            afterPropertiesCalls.incrementAndGet();
        }

        @Override
        public void setBeanFactory(org.springframework.beans.factory.BeanFactory beanFactory) {
            this.beanFactory = beanFactory;
        }

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }
}
