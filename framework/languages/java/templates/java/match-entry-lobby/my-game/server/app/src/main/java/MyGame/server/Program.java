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

// Run: app                  (single server, no Docker)
//      app session|match    (multi-server with etcd)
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
                    Parts.match(
                            options,
                            startup,
                            "127.0.0.1",
                            0,
                            envIntOr("ROOM_CAPACITY", Integer.MAX_VALUE));
                    Parts.players(options, startup, envOr("STREAM_BIND", "ws://0.0.0.0:7000"));
                    startup.setBootstrapMatchmaking(true);
                }
                case "session" -> {
                    startup.useStore(options, sharedStore());
                    Parts.matchCalls(options, startup, env("HOST_IP"), envIntOr("MESH_PORT", 7102));
                    Parts.players(options, startup, envOr("STREAM_BIND", "ws://0.0.0.0:7000"));
                }
                case "match" -> {
                    startup.useStore(options, sharedStore());
                    Parts.match(
                            options,
                            startup,
                            env("HOST_IP"),
                            envIntOr("MESH_PORT", 7101),
                            envIntOr("ROOM_CAPACITY", Integer.MAX_VALUE));
                    startup.setBootstrapMatchmaking(
                            !"false".equalsIgnoreCase(System.getenv("BOOTSTRAP_MATCHMAKING")));
                }
                default ->
                        throw new IllegalArgumentException(
                                "Unknown layout: "
                                        + layout
                                        + ". Expected: single, session, match.");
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

    private static int envIntOr(String name, int fallback) {
        String value = System.getenv(name);
        return (value != null && !value.isBlank()) ? Integer.parseInt(value) : fallback;
    }

    public static void main(String[] args) throws Exception {
        Hosting.run(Program.class, args);
    }
}
