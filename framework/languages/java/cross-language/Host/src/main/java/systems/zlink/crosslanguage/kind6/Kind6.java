package systems.zlink.crosslanguage.kind6;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.annotation.Bean;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.spring.EnableZLinkFramework;
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.stream.connector.ZLinkStreamConnectorFactory;
import systems.zlink.stream.connector.ZLinkStreamConnectorOptions;
import systems.zlink.stream.connector.ZLinkStreamDispatchMode;

@EnableZLinkFramework
@SpringBootApplication(proxyBeanMethods = false)
public class Kind6 {
    private static final CompletableFuture<ZLinkSessionContext> SESSION = new CompletableFuture<>();
    private static String endpoint;

    public record Kind6Probe(String value) {}

    public static void main(String[] args) throws Exception {
        endpoint = args[1];
        var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        if ("server".equals(args[0])) {
            server(input);
        } else {
            client(input);
        }
    }

    @Bean
    ZLinkFrameworkConfigurer kind6Configurer() {
        return options -> options.addStreamNode("kind6.probe").bind(endpoint)
                .registerSession(Session.class);
    }

    private static void server(BufferedReader input) throws Exception {
        try (var host = new SpringApplicationBuilder(Kind6.class)
                .web(WebApplicationType.NONE)
                .run("--spring.main.banner-mode=off", "--logging.level.root=OFF")) {
            line("READY", "");
            for (String text; (text = input.readLine()) != null; ) {
                var fields = text.split("\t");
                if ("CLOSE".equals(fields[0])) break;
                var payload = new Kind6Probe(fields[2] + "x".repeat(Integer.parseInt(fields[3])));
                var send = SESSION.join().client().send(payload);
                if (!"-".equals(fields[1])) send = send.unreliable(Integer.parseInt(fields[1]));
                send.submit().toCompletableFuture().join();
                line("ACCEPT", fields[2]);
            }
        }
    }

    private static void client(BufferedReader input) throws Exception {
        var defaults = ZLinkStreamConnectorOptions.createDefault(URI.create(endpoint));
        var options = new ZLinkStreamConnectorOptions(defaults.endpoint(),
                ZLinkStreamDispatchMode.IMMEDIATE, defaults.requestTimeout(),
                defaults.maxReconnectAttempts(), defaults.connectTimeout(), false,
                defaults.heartbeatInterval(), defaults.heartbeatTimeout(), false,
                defaults.reconnectInitialDelay(), defaults.reconnectMaxDelay(), defaults.reconnectBackoffFactor());
        var connector = ZLinkStreamConnectorFactory.create(options);
        try (var push = connector.on("Kind6Probe", Kind6Probe.class, message -> {
                    line("PUSH", message.payload().value());
                    return CompletableFuture.completedFuture(null);
                });
                var errors = connector.onErrorReceived(error -> {
                    line("ERROR", error.toString());
                    return CompletableFuture.completedFuture(null);
                })) {
            connector.connect().submit().toCompletableFuture().join();
            line("READY", "");
            try {
                for (String text; (text = input.readLine()) != null; ) {
                    var fields = text.split("\t");
                    if ("CLOSE".equals(fields[0])) break;
                    var reply = connector.request("Kind6Control", new Kind6Probe(fields[1]))
                            .submit(Kind6Probe.class).toCompletableFuture().join();
                    line("ECHO", reply.value());
                }
            } finally {
                connector.close().submit().toCompletableFuture().join();
                line("CLOSED", connector.closeReason().orElseThrow().name());
            }
        }
    }

    private static void line(String event, String value) {
        System.out.println(event + "\t" + value);
    }

    public record Session(ZLinkSessionContext context) implements ZLinkSession {
        @Override
        public CompletionStage<Void> onConnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            line("ERROR", error.toString());
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDispatch(ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            if (!SESSION.complete(context) && SESSION.join() != context)
                throw new IllegalStateException("Unexpected second session");
            return context.client().reply(payload.decode(Kind6Probe.class)).submit();
        }
    }
}
