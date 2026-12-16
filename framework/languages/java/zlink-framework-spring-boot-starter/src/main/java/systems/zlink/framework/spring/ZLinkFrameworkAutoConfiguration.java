package systems.zlink.framework.spring;

import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.support.AbstractBeanDefinition;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;

import systems.zlink.framework.channels.ZLinkChannelRuntimeOptions;
import systems.zlink.framework.channels.ZLinkClient;
import systems.zlink.framework.channels.ZLinkFanoutClient;
import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.channels.ZLinkRouteMeshRuntimeOptions;
import systems.zlink.framework.monitoring.ZLinkClientServerRuntime;
import systems.zlink.framework.monitoring.ZLinkFanoutRuntime;
import systems.zlink.framework.monitoring.ZLinkRouteMeshRuntime;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.spots.ActorSpotHandleResolver;
import systems.zlink.framework.spots.SpotHandle;
import systems.zlink.framework.spots.SpotHandleResolver;
import systems.zlink.framework.spring.internal.runtime.ZLinkFrameworkLifecycle;
import systems.zlink.framework.spring.internal.runtime.ZLinkRouteMeshRuntimeOptionsService;
import systems.zlink.httpclient.ZLinkFrameworkHttpExecutionTurn;
import systems.zlink.httpclient.ZLinkHttpExecutionTurn;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

@AutoConfiguration
public class ZLinkFrameworkAutoConfiguration {
    private static final String DRAIN_READINESS_BEAN_NAME = "zlinkDrainReadiness";

    @Bean
    @ConditionalOnMissingBean
    public ZLinkHttpExecutionTurn zlinkHttpExecutionTurn() {
        return new ZLinkFrameworkHttpExecutionTurn();
    }

    @Bean
    @ConditionalOnBean(ZLinkFrameworkEnabled.class)
    public static BeanFactoryPostProcessor zlinkFrameworkCapabilityBeanRegistrar() {
        return new ZLinkFrameworkCapabilityBeanRegistrar();
    }

    @Bean
    @ConditionalOnBean(ZLinkFrameworkEnabled.class)
    @ConditionalOnMissingBean
    public DefaultZLinkFrameworkOptions zlinkFrameworkOptions(
            List<ZLinkFrameworkConfigurer> configurers) {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        for (ZLinkFrameworkConfigurer configurer : configurers) {
            configurer.configure(options);
        }
        return options;
    }

    @Bean
    @ConditionalOnMissingBean
    public ZLinkBackendAdapterProvider zlinkBackendAdapterFactory() {
        return new ZLinkJavaBackendAdapterFactory();
    }

    @Bean
    @ConditionalOnBean(DefaultZLinkFrameworkOptions.class)
    @ConditionalOnMissingBean
    public ZLinkHandlerActivator zlinkHandlerFactory(AutowireCapableBeanFactory beanFactory) {
        return new ZLinkSpringHandlerFactory(beanFactory);
    }

    @Bean(destroyMethod = "destroy")
    @ConditionalOnBean(DefaultZLinkFrameworkOptions.class)
    @ConditionalOnMissingBean
    public ZLinkFrameworkLifecycle zlinkFrameworkLifecycle(
            DefaultZLinkFrameworkOptions options,
            ZLinkBackendAdapterProvider backendAdapterFactory,
            ZLinkHandlerActivator handlerFactory,
            DefaultListableBeanFactory beanFactory) {
        var lifecycle = new ZLinkFrameworkLifecycle(options, backendAdapterFactory, handlerFactory);
        var registration = options.registration();
        transferStoreDestruction(beanFactory, registration.locations().storeInstance());
        transferStoreDestruction(beanFactory, registration.relocationStore());
        return lifecycle;
    }

    private static void transferStoreDestruction(
            DefaultListableBeanFactory beanFactory, Object store) {
        if (!(store instanceof AutoCloseable)) {
            return;
        }
        for (String name : beanFactory.getSingletonNames()) {
            if (beanFactory.getSingleton(name) != store
                    || !beanFactory.containsBeanDefinition(name)) {
                continue;
            }
            var definition = (RootBeanDefinition) beanFactory.getMergedBeanDefinition(name);
            String destroyMethod = definition.getDestroyMethodName();
            if (destroyMethod == null
                    || AbstractBeanDefinition.INFER_METHOD.equals(destroyMethod)
                    || "close".equals(destroyMethod)) {
                definition.registerExternallyManagedDestroyMethod("close");
                // The Store was already instantiated for the configurer. Rebuild Spring's
                // destruction callback from the updated definition, preserving other callbacks.
                beanFactory.registerDisposableBean(
                        name, () -> beanFactory.destroyBean(name, store));
            }
        }
    }

    @Bean(destroyMethod = "")
    @ConditionalOnBean(ZLinkFrameworkLifecycle.class)
    @ConditionalOnMissingBean
    public ZLinkFrameworkRuntime zlinkFrameworkRuntime(ZLinkFrameworkLifecycle lifecycle) {
        return lifecycle.runtimeBean();
    }

    @Bean
    @ConditionalOnBean(ZLinkFrameworkLifecycle.class)
    @ConditionalOnMissingBean
    public ZLinkClient zlinkClient(ZLinkFrameworkLifecycle lifecycle) {
        return lifecycle;
    }

    @Bean
    @ConditionalOnBean(ZLinkFrameworkLifecycle.class)
    @ConditionalOnMissingBean
    public ZLinkChannelRuntimeOptions zlinkChannelRuntimeOptions(
            ZLinkFrameworkLifecycle lifecycle) {
        return lifecycle;
    }

    @Bean
    @ConditionalOnBean(ZLinkFrameworkLifecycle.class)
    @ConditionalOnMissingBean
    public ZLinkFanoutClient zlinkFanoutClient(ZLinkFrameworkLifecycle lifecycle) {
        return lifecycle;
    }

    @Bean
    @ConditionalOnBean(ZLinkFrameworkLifecycle.class)
    @ConditionalOnMissingBean
    public ZLinkRouteClient zlinkRouteClient(ZLinkFrameworkLifecycle lifecycle) {
        return lifecycle;
    }

    @Bean
    @ConditionalOnBean(ZLinkFrameworkLifecycle.class)
    @ConditionalOnMissingBean
    public ZLinkRouteMeshRuntime zlinkRouteMeshRuntime(ZLinkFrameworkLifecycle lifecycle) {
        return lifecycle.routeMeshRuntime();
    }

    @Bean
    @ConditionalOnBean(ZLinkFrameworkLifecycle.class)
    @ConditionalOnMissingBean
    public ZLinkClientServerRuntime zlinkClientServerRuntime(ZLinkFrameworkLifecycle lifecycle) {
        return lifecycle.clientServerRuntime();
    }

    @Bean
    @ConditionalOnBean(ZLinkFrameworkLifecycle.class)
    @ConditionalOnMissingBean
    public ZLinkFanoutRuntime zlinkFanoutRuntime(ZLinkFrameworkLifecycle lifecycle) {
        return lifecycle.fanoutRuntime();
    }

    @Bean
    @ConditionalOnBean(ZLinkFrameworkLifecycle.class)
    @ConditionalOnMissingBean
    public ZLinkRouteMeshRuntimeOptions zlinkRouteMeshRuntimeOptions(
            ZLinkFrameworkLifecycle lifecycle) {
        return new ZLinkRouteMeshRuntimeOptionsService(lifecycle);
    }

    @Bean
    @ConditionalOnBean(ZLinkFrameworkLifecycle.class)
    @ConditionalOnMissingBean
    public SpotHandleResolver zlinkSpotHandleResolver(ZLinkFrameworkLifecycle lifecycle) {
        return new SpotHandleResolver() {
            @Override
            public CompletionStage<Optional<SpotHandle>> resolveSpotHandle(
                    String meshName, String spotId) {
                return lifecycle.spotHandleResolver().resolveSpotHandle(meshName, spotId);
            }

            @Override
            public CompletionStage<Optional<SpotHandle>> resolveSpotHandle(String spotId) {
                return lifecycle.spotHandleResolver().resolveSpotHandle(spotId);
            }
        };
    }

    @Bean
    @ConditionalOnBean(ZLinkFrameworkLifecycle.class)
    @ConditionalOnMissingBean
    public ActorSpotHandleResolver zlinkActorSpotHandleResolver(ZLinkFrameworkLifecycle lifecycle) {
        return actorId -> lifecycle.actorSpotHandleResolver().resolveActorSpotHandle(actorId);
    }

    @Bean(DRAIN_READINESS_BEAN_NAME)
    @ConditionalOnClass(name = "org.springframework.boot.actuate.health.HealthIndicator")
    @ConditionalOnBean(ZLinkFrameworkLifecycle.class)
    @ConditionalOnMissingBean(name = DRAIN_READINESS_BEAN_NAME)
    public ZLinkDrainReadinessContributor zlinkDrainReadinessContributor(
            ZLinkFrameworkLifecycle lifecycle) {
        return new ZLinkDrainReadinessContributor(lifecycle);
    }
}
