package systems.zlink.samples.tictactoe.server.play;

import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.StandardEnvironment;

import systems.zlink.framework.locations.redis.ZLinkRedisLocationStore;
import systems.zlink.framework.locations.redis.ZLinkRedisRelocationOptions;
import systems.zlink.framework.locations.redis.ZLinkRedisRelocationStore;
import systems.zlink.framework.monitoring.ZLinkRouteMeshRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.spring.EnableZLinkFramework;
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer;
import systems.zlink.samples.tictactoe.server.configuration.PlaySettings;
import systems.zlink.samples.tictactoe.server.configuration.SampleLocationStore;
import systems.zlink.samples.tictactoe.server.configuration.TicTacToeReadinessReporter;
import systems.zlink.samples.tictactoe.server.play.infrastructure.zlink.spots.tictactoegamespot.handlers.TicTacToeGameCreatedHandler;

import java.nio.file.Path;

@EnableZLinkFramework
@EnableConfigurationProperties(PlaySettings.class)
@SpringBootApplication(proxyBeanMethods = false, scanBasePackageClasses = PlayServer.class)
public final class PlayServerApplication {
    private PlayServerApplication() {}

    public static ConfigurableApplicationContext run(String configPath) {
        StandardEnvironment environment = new StandardEnvironment();
        environment
                .getPropertySources()
                .remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
        environment
                .getPropertySources()
                .remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
        SpringApplicationBuilder builder =
                new SpringApplicationBuilder(PlayServerApplication.class)
                        .environment(environment)
                        .web(WebApplicationType.NONE)
                        .properties(
                                "spring.config.location="
                                        + Path.of(configPath).toAbsolutePath().toUri());
        builder.application().setKeepAlive(true);
        return builder.run(new String[0]);
    }

    @Bean
    ZLinkFrameworkConfigurer playFramework(PlaySettings settings) {
        ZLinkFrameworkConfigurer server = PlayServer.configure(settings);
        return options -> {
            options.configureLocations();
            options.addLocationStore(SampleLocationStore.create(settings));
            options.addRelocationStore(
                    new ZLinkRedisRelocationStore(
                            new ZLinkRedisRelocationOptions()
                                    .setConnectionString(settings.redisEndpoint())
                                    .setKeyPrefix(settings.redisKeyPrefix() + "relocation:")));
            server.configure(options);
        };
    }

    @Bean
    TicTacToeGameCreatedHandler ticTacToeGameCreatedHandler() {
        return new TicTacToeGameCreatedHandler();
    }

    @Bean(destroyMethod = "")
    ZLinkRedisLocationStore locationStore(PlaySettings settings) {
        return SampleLocationStore.create(settings);
    }

    @Bean(destroyMethod = "close")
    TicTacToeReadinessReporter ticTacToeReadinessReporter(
            PlaySettings settings, ZLinkRouteMeshRuntime meshes, ZLinkFrameworkRuntime host) {
        String peer = settings.nodeId().equals("play-a") ? "play-b" : "play-a";
        return TicTacToeReadinessReporter.peerRoute(settings.nodeId(), peer, meshes, host);
    }

    @Bean
    ObjectMapper ticTacToeJsonMapper() {
        return JsonMapper.builder()
                .configure(MapperFeature.ACCEPT_CASE_INSENSITIVE_PROPERTIES, true)
                .configure(MapperFeature.USE_STD_BEAN_NAMING, true)
                .findAndAddModules()
                .build();
    }
}
