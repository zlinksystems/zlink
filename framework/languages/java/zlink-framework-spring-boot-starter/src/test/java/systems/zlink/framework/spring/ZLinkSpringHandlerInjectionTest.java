package systems.zlink.framework.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import jakarta.annotation.PostConstruct;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.AutowiredAnnotationBeanPostProcessor;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.ConfigurationPropertiesBindingPostProcessor;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.CommonAnnotationBeanPostProcessor;
import org.springframework.core.env.MapPropertySource;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Every injection and initialization Spring performs on a bean also happens on a handler. */
class ZLinkSpringHandlerInjectionTest {
    @Test
    void metaAnnotatedFieldIsInjected() {
        try (var fixture = new Fixture()) {
            assertSame(
                    fixture.dependency, fixture.create(MetaAnnotatedFieldHandler.class).dependency);
        }
    }

    @Test
    void metaAnnotatedMethodIsInjected() {
        try (var fixture = new Fixture()) {
            assertSame(
                    fixture.dependency,
                    fixture.create(MetaAnnotatedMethodHandler.class).dependency);
        }
    }

    @Test
    void interfaceDefaultMethodIsInjected() {
        try (var fixture = new Fixture()) {
            assertSame(
                    fixture.dependency, fixture.create(InterfaceInjectionHandler.class).dependency);
        }
    }

    @Test
    void inheritedInterfaceDefaultMethodIsInjected() {
        try (var fixture = new Fixture()) {
            assertSame(
                    fixture.dependency,
                    fixture.create(InheritedInterfaceInjectionHandler.class).dependency);
        }
    }

    @Test
    void interfaceDefaultPostConstructRuns() {
        try (var fixture = new Fixture()) {
            assertEquals(1, fixture.create(InterfaceInitializationHandler.class).initialized);
        }
    }

    @Test
    void metaAnnotatedConfigurationPropertiesAreBound() {
        try (var fixture = new Fixture()) {
            assertEquals("bound", fixture.create(MetaAnnotatedPropertiesHandler.class).value);
        }
    }

    @Test
    void injectionAnnotationAddedToTheStandardProcessorIsHonored() {
        try (var fixture = new Fixture()) {
            fixture.context
                    .getBean(AutowiredAnnotationBeanPostProcessor.class)
                    .setAutowiredAnnotationType(ApplicationInject.class);
            assertSame(
                    fixture.dependency,
                    fixture.create(ApplicationAnnotationHandler.class).dependency);
        }
    }

    @Test
    void initAnnotationAddedToTheStandardProcessorIsHonored() {
        try (var fixture = new Fixture()) {
            fixture.context
                    .getBean(CommonAnnotationBeanPostProcessor.class)
                    .addInitAnnotationType(ApplicationInit.class);
            assertEquals(1, fixture.create(ApplicationAnnotationHandler.class).initialized);
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final AnnotationConfigApplicationContext context =
                new AnnotationConfigApplicationContext();
        private final ZLinkHandlerActivator services;
        private final Dependency dependency;

        private Fixture() {
            context.getEnvironment()
                    .getPropertySources()
                    .addFirst(new MapPropertySource("test", Map.of("handler.value", "bound")));
            context.registerBean(Dependency.class);
            ConfigurationPropertiesBindingPostProcessor.register(
                    context.getDefaultListableBeanFactory());
            context.refresh();
            dependency = context.getBean(Dependency.class);
            services =
                    ZLinkHandlerActivator.services(
                            new ZLinkSpringHandlerFactory(context.getBeanFactory()));
        }

        private <T> T create(Class<T> type) {
            services.prepare(type);
            var activation = ZLinkHandlerInstanceOwner.openActivation(services, type);
            Object handler = ZLinkHandlerInstanceOwner.createSingle(activation, type);
            ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
            return type.cast(handler);
        }

        @Override
        public void close() {
            context.close();
        }
    }

    public static final class Dependency {}

    @Target({ElementType.FIELD, ElementType.METHOD})
    @Retention(RetentionPolicy.RUNTIME)
    @Autowired
    @interface Injected {}

    @Target(ElementType.FIELD)
    @Retention(RetentionPolicy.RUNTIME)
    @interface ApplicationInject {}

    @Target(ElementType.METHOD)
    @Retention(RetentionPolicy.RUNTIME)
    @interface ApplicationInit {}

    @Target(ElementType.TYPE)
    @Retention(RetentionPolicy.RUNTIME)
    @ConfigurationProperties("handler")
    @interface HandlerProperties {}

    interface InjectionPoint {
        @Autowired
        default void inject(Dependency dependency) {
            accept(dependency);
        }

        void accept(Dependency dependency);
    }

    interface InitializationPoint {
        @PostConstruct
        default void initialize() {
            initialized();
        }

        void initialized();
    }

    abstract static class EchoHandler implements ZLinkRequestHandler<String, String> {
        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    public static final class MetaAnnotatedFieldHandler extends EchoHandler {
        @Injected Dependency dependency;
    }

    public static final class MetaAnnotatedMethodHandler extends EchoHandler {
        Dependency dependency;

        @Injected
        void inject(Dependency dependency) {
            this.dependency = dependency;
        }
    }

    public static class InterfaceInjectionHandler extends EchoHandler implements InjectionPoint {
        Dependency dependency;

        @Override
        public void accept(Dependency dependency) {
            this.dependency = dependency;
        }
    }

    public static final class InheritedInterfaceInjectionHandler
            extends InterfaceInjectionHandler {}

    public static final class InterfaceInitializationHandler extends EchoHandler
            implements InitializationPoint {
        int initialized;

        @Override
        public void initialized() {
            initialized++;
        }
    }

    public static final class ApplicationAnnotationHandler extends EchoHandler {
        @ApplicationInject Dependency dependency;
        int initialized;

        @ApplicationInit
        void initialize() {
            initialized++;
        }
    }

    @HandlerProperties
    public static final class MetaAnnotatedPropertiesHandler extends EchoHandler {
        private String value;

        public void setValue(String value) {
            this.value = value;
        }
    }
}
