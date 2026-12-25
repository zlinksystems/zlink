package systems.zlink.crosslanguage.host;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkFanoutClient;
import systems.zlink.framework.channels.ZLinkFanoutHandler;
import systems.zlink.framework.channels.ZLinkPublishMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.configuration.ZLinkFrameworkOptions;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locations.redis.ZLinkRedisRelocationStore;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * ClientServer and fanout roles that find their peer through the shared Redis Location Store. The
 * packet names, event lines and arguments are those of the C++, .NET and Node peer hosts.
 */
public final class ChannelScenario {
    private static final String LOOPBACK = "127.0.0.1";

    /**
     * Discovery reads the Store once per second (ZLinkLocationOptions polling interval), so a
     * connection gets twenty turns.
     */
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(20);

    private static final long PUBLISH_INTERVAL_MILLIS = 200;

    private ChannelScenario() {}

    public record TestHostProfileRequest(String value) {}

    public record TestHostProfileReply(String value) {}

    public record TestHostProfileSend(String value) {}

    public record TestHostPublishedEvent(String value) {}

    static boolean enabled(HostArgs args) {
        return switch (args.mode()) {
            case "channel-server", "channel-client", "channel-publisher", "channel-subscriber" ->
                    true;
            default -> false;
        };
    }

    static void configure(
            ZLinkFrameworkOptions options,
            HostArgs args,
            ZLinkLocationStore locationStore,
            ZLinkRedisRelocationStore relocationStore) {
        options.addLocationStore(
                Objects.requireNonNull(locationStore, "--redis-endpoint is required"));
        options.addRelocationStore(Objects.requireNonNull(relocationStore));
        String channel = args.require("channel-name");
        switch (args.mode()) {
            case "channel-server" ->
                    options.addClientServerChannel(channel)
                            .server()
                            .setBindHost(LOOPBACK)
                            .setAdvertiseHost(LOOPBACK)
                            .listen()
                            .addRequestHandler(
                                    ProfileRequestHandler.class,
                                    TestHostProfileRequest.class,
                                    TestHostProfileReply.class)
                            .addSendHandler(ProfileSendHandler.class, TestHostProfileSend.class);
            case "channel-client" -> options.addClientServerChannel(channel).client();
            case "channel-publisher" ->
                    options.addFanoutChannel(channel)
                            .enablePublisher()
                            .setBindHost(LOOPBACK)
                            .setAdvertiseHost(LOOPBACK)
                            .setRoutingIdPrefix("cross-publisher");
            case "channel-subscriber" ->
                    options.addFanoutChannel(channel)
                            .enableSubscriber()
                            .addPublishHandler(
                                    PublishedEventHandler.class, TestHostPublishedEvent.class);
            default -> throw new IllegalArgumentException("not a channel mode: " + args.mode());
        }
    }

    /** Starts the sending roles; the server and the subscriber only handle messages. */
    static void run(
            HostArgs args, EventSink sink, ZLinkRouteClient client, ZLinkFanoutClient publisher)
            throws InterruptedException, ExecutionException {
        if ("channel-client".equals(args.mode())) {
            request(args, sink, client);
        } else if ("channel-publisher".equals(args.mode())) {
            Program.startDaemon("channel-publisher", () -> publish(args, publisher));
        }
    }

    private static void request(HostArgs args, EventSink sink, ZLinkRouteClient client)
            throws InterruptedException, ExecutionException {
        String channel = args.require("channel-name");
        String value = args.option("value", "java-to-peer");
        long submitted = System.nanoTime();
        TestHostProfileReply reply;
        try {
            reply =
                    client.requestToChannel(channel, new TestHostProfileRequest(value))
                            .timeout(REQUEST_TIMEOUT)
                            .submit(TestHostProfileReply.class)
                            .toCompletableFuture()
                            .get();
        } catch (ExecutionException failure) {
            sink.append(
                    "channel-client-error|"
                            + Program.errorKind(failure)
                            + "|"
                            + Program.describe(failure));
            throw failure;
        }
        sink.append(
                "channel-client-elapsed-ms|"
                        + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - submitted));
        sink.append("channel-client-reply|" + reply.value());
        client.sendToChannel(channel, new TestHostProfileSend(value + "-send"))
                .submit()
                .toCompletableFuture()
                .get();
        sink.append("channel-client-sent|" + value + "-send");
    }

    /**
     * An event published before the subscriber connects is lost, so the publisher repeats until the
     * process stops, as the peer publishers do.
     */
    private static void publish(HostArgs args, ZLinkFanoutClient publisher) {
        String channel = args.require("channel-name");
        String topic = args.require("topic");
        var event = new TestHostPublishedEvent(args.option("value", "java-publish"));
        while (true) {
            publisher.publish(channel, topic, event).submit().toCompletableFuture().join();
            Program.sleepQuietly(PUBLISH_INTERVAL_MILLIS);
        }
    }

    public static final class ProfileRequestHandler
            implements ZLinkRequestHandler<TestHostProfileRequest, TestHostProfileReply> {
        private final EventSink sink;

        public ProfileRequestHandler(EventSink sink) {
            this.sink = sink;
        }

        @Override
        public CompletionStage<TestHostProfileReply> handle(
                TestHostProfileRequest request, ZLinkMessageContext context) {
            sink.append("channel-server-request|" + request.value());
            return CompletableFuture.completedFuture(new TestHostProfileReply(request.value()));
        }
    }

    public static final class ProfileSendHandler implements ZLinkSendHandler<TestHostProfileSend> {
        private final EventSink sink;

        public ProfileSendHandler(EventSink sink) {
            this.sink = sink;
        }

        @Override
        public CompletionStage<Void> handle(
                TestHostProfileSend message, ZLinkMessageContext context) {
            sink.append("channel-server-send|" + message.value());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PublishedEventHandler
            implements ZLinkFanoutHandler<TestHostPublishedEvent> {
        private final EventSink sink;

        public PublishedEventHandler(EventSink sink) {
            this.sink = sink;
        }

        @Override
        public CompletionStage<Void> handle(
                TestHostPublishedEvent event, ZLinkPublishMessageContext context) {
            sink.append(context.topic() + ":" + event.value());
            return CompletableFuture.completedFuture(null);
        }
    }
}
