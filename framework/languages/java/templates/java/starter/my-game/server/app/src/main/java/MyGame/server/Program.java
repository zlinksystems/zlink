package MyGame.server;

import MyGame.*;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore;
import systems.zlink.framework.spring.EnableZLinkFramework;
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer;

import java.util.List;

// Run: app                       (single server, no Docker)
//      app session|room|api      (multi-server with etcd)
@EnableZLinkFramework
@SpringBootApplication(proxyBeanMethods = false)
public class Program {
    @Bean
    public ZLinkFrameworkConfigurer framework(StartupSummary startup) {
        return options -> {
            Hosting.configure(options);
            String layout = startup.layout();
            switch (layout) {
                case "single" -> {
                    startup.useStore(options, new ZLinkInMemoryLocationStore());
                    Parts.rooms(options, startup, "127.0.0.1", 0);
                    Parts.api(options, startup, "127.0.0.1", 0);
                    Parts.apiCalls(options, startup);
                    Parts.players(options, startup, envOr("STREAM_BIND", "ws://0.0.0.0:7000"));
                }
                case "session" -> {
                    startup.useStore(options, sharedStore());
                    Parts.roomCalls(options, startup, env("HOST_IP"), 7102);
                    Parts.apiCalls(options, startup);
                    Parts.players(options, startup, envOr("STREAM_BIND", "ws://0.0.0.0:7000"));
                }
                case "room" -> {
                    startup.useStore(options, sharedStore());
                    Parts.rooms(options, startup, env("HOST_IP"), 7101);
                    Parts.apiCalls(options, startup);
                }
                case "api" -> {
                    startup.useStore(options, sharedStore());
                    Parts.api(options, startup, env("HOST_IP"), 7201);
                }
                default ->
                        throw new IllegalArgumentException(
                                "Unknown layout: "
                                        + layout
                                        + ". Expected: single, session, room, api.");
            }
        };
    }

    private static ZLinkEtcdLocationStore sharedStore() {
        // STREAM_BIND and ETCD_ENDPOINT have defaults here and may be overridden by tests.
        return new ZLinkEtcdLocationStore(
                new ZLinkEtcdLocationOptions()
                        .setEndpoints(List.of(envOr("ETCD_ENDPOINT", "http://127.0.0.1:2379")))
                        .setNamespace("zlink"));
    }

    private static String env(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(name + " is required.");
        }
        return value;
    }

    private static String envOr(String name, String fallback) {
        String value = System.getenv(name);
        return (value != null && !value.isBlank()) ? value : fallback;
    }

    public static void main(String[] args) throws Exception {
        Hosting.run(Program.class, args);
    }
}
