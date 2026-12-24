package check;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.AppenderBase;

import com.sun.management.HotSpotDiagnosticMXBean;

import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.spring.EnableZLinkFramework;
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Two processes, one mesh node each. args: seconds, big answers asked at once, one|two (who asks).
 * Eight more callers ask for 1 KiB at the same time. The last line is the summary.
 */
@EnableZLinkFramework
@SpringBootApplication
public class Answers {
    static final int BIG = 1400 * 1024;
    static final int SMALL = 1024;
    static final int SMALL_CALLERS = 8;
    static final Duration TIMEOUT = Duration.ofSeconds(10);
    static final String BIG_TEXT = "x".repeat(BIG);
    static final String SMALL_TEXT = "x".repeat(SMALL);

    static int node;
    static int[] ports;
    static final Object gate = new Object();
    static boolean asks;
    static long big, small, failed, over900, last, longestAnswer, longestFailure, longestGap;
    static final Map<String, Integer> errors = new TreeMap<>();
    static final Map<String, Integer> logged = new TreeMap<>();

    public record Ask(int size) {}

    public record Answer(String text) {}

    public static final class Handler implements ZLinkRequestHandler<Ask, Answer> {
        @Override
        public CompletionStage<Answer> handle(Ask ask, ZLinkMessageContext context) {
            if (!asks) seen();
            return CompletableFuture.completedFuture(
                    new Answer(ask.size() == BIG ? BIG_TEXT : SMALL_TEXT));
        }
    }

    @Bean
    ZLinkFrameworkConfigurer zlink() {
        return options -> {
            options.addHandlersFromPackageOf(Answers.class);
            var mesh = options.addRouteMesh("m").listen("tcp://127.0.0.1:" + ports[node]);
            mesh.channelName("n" + node)
                    .server()
                    .addRequestHandler(Handler.class, Ask.class, Answer.class);
            mesh.channelName("n" + (1 - node)).client();
            if (node == 0) mesh.peerConnections().connect("tcp://127.0.0.1:" + ports[1]);
        };
    }

    static long now() {
        return System.nanoTime() / 1_000_000;
    }

    /** An answer came (or, in a process that only answers, a request came). */
    static void seen() {
        synchronized (gate) {
            long now = now();
            if (last != 0) longestGap = Math.max(longestGap, now - last);
            last = now;
        }
    }

    static String text(Throwable error) {
        var line = new StringBuilder();
        for (int depth = 0; error != null && depth < 4; error = error.getCause(), depth++) {
            if (depth > 0) line.append(" <- ");
            line.append(error.getClass().getSimpleName()).append(": ").append(error.getMessage());
        }
        return clean(line.toString());
    }

    static String clean(String line) {
        line = line.replaceAll("[\\r\\n]+", " ").replaceAll("[0-9a-f]{12,}", "#");
        return line.length() > 260 ? line.substring(0, 260) : line;
    }

    static void one(ZLinkRouteClient client, int size, boolean count) {
        long from = now();
        try {
            var answer =
                    client.requestToChannel("n" + (1 - node), new Ask(size))
                            .timeout(count ? TIMEOUT : Duration.ofSeconds(1))
                            .submit_sync(Answer.class);
            if (answer.text().length() != size) throw new IllegalStateException("length");
            if (!count) return;
            seen();
            long took = now() - from;
            synchronized (gate) {
                if (size == BIG) big++;
                else small++;
                longestAnswer = Math.max(longestAnswer, took);
                if (took > 900) over900++;
            }
        } catch (RuntimeException error) {
            if (!count) throw error;
            long took = now() - from;
            synchronized (gate) {
                failed++;
                longestFailure = Math.max(longestFailure, took);
                errors.merge((size == BIG ? "big: " : "small: ") + text(error), 1, Integer::sum);
            }
            sleep(50);
        }
    }

    static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException stop) {
            Thread.currentThread().interrupt();
        }
    }

    // Platform threads from getAllStackTraces, virtual threads from the JVM's own dump.
    static String stacks() {
        var out = new StringBuilder();
        Thread.getAllStackTraces()
                .forEach(
                        (thread, frames) -> {
                            var text = new StringBuilder();
                            for (var frame : frames) text.append("      ").append(frame).append('\n');
                            if (text.indexOf("systems.zlink") >= 0
                                    && text.indexOf("check.Answers.one") < 0)
                                out.append("    ").append(thread).append('\n').append(text);
                        });
        try {
            File file = File.createTempFile("threads", ".txt");
            file.delete();
            ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class)
                    .dumpThreads(
                            file.getAbsolutePath(),
                            HotSpotDiagnosticMXBean.ThreadDumpFormat.TEXT_PLAIN);
            for (String thread : Files.readString(file.toPath()).split("\\R\\R"))
                if (thread.contains("virtual") && thread.contains("systems.zlink"))
                    out.append("    ").append(thread.replaceAll("\\R", "\n    ")).append('\n');
            file.delete();
        } catch (Exception error) {
            out.append("    ").append(error).append('\n');
        }
        return out.toString();
    }

    // Taken after 300 ms without an answer (-Dquiet=<ms>), printed once, when the same quiet time triples.
    static void watch(long end) {
        long limit = Long.getLong("quiet", 300);
        String held = null;
        long heldLast = 0;
        for (int taken = 0; now() < end; sleep(Math.min(20, limit))) {
            long seen;
            synchronized (gate) {
                seen = last;
            }
            if (seen == 0) continue;
            long quiet = now() - seen;
            if (quiet > limit && heldLast != seen && taken < 20) {
                taken++;
                heldLast = seen;
                long asked = now();
                held = stacks();
                held = "taken " + quiet + " ms after the last one, in " + (now() - asked) + " ms\n" + held;
            }
            if (quiet > 3 * limit && heldLast == seen) {
                System.out.println("STACKS node " + node + " " + held);
                return;
            }
        }
    }

    static void collectLogs() {
        var appender =
                new AppenderBase<ILoggingEvent>() {
                    @Override
                    protected void append(ILoggingEvent event) {
                        if (!event.getLevel().isGreaterOrEqual(Level.WARN)) return;
                        var line = new StringBuilder(event.getLevel() + " " + event.getFormattedMessage());
                        IThrowableProxy cause = event.getThrowableProxy();
                        for (int depth = 0; cause != null && depth < 4; cause = cause.getCause(), depth++)
                            line.append(" <- ").append(cause.getClassName()).append(": ").append(cause.getMessage());
                        synchronized (gate) {
                            logged.merge(clean(line.toString()), 1, Integer::sum);
                        }
                    }
                };
        var root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        appender.setContext(root.getLoggerContext());
        appender.start();
        root.addAppender(appender);
    }

    /** Runs this process's part and returns "big small failed longestAnswer longestFailure longestGap over900". */
    static String run(ZLinkRouteClient client, int seconds, int bigs) {
        long end;
        synchronized (gate) {
            last = now();
            longestGap = 0;
            end = last + seconds * 1000L;
        }
        var callers = new ArrayList<Thread>();
        for (int index = 0; asks && index < bigs + SMALL_CALLERS; index++) {
            int size = index < bigs ? BIG : SMALL;
            var caller = new Thread(() -> { while (now() < end) one(client, size, true); }, "caller-" + index);
            caller.setDaemon(true);
            caller.start();
            callers.add(caller);
        }
        watch(end);
        while (now() < end) sleep(20);
        synchronized (gate) {
            longestGap = Math.max(longestGap, now() - last);
            last = 0;
        }
        for (var caller : callers) {
            try {
                caller.join(Math.max(1, end + TIMEOUT.toMillis() + 2000 - now()));
            } catch (InterruptedException stop) {
                break;
            }
        }
        synchronized (gate) {
            errors.forEach((what, count) -> System.out.println("  node " + node + " failed " + count + " x " + what));
            logged.forEach((what, count) -> System.out.println("  node " + node + " logged " + count + " x " + what));
            return big + " " + small + " " + failed + " " + longestAnswer + " " + longestFailure
                    + " " + (asks ? longestGap : 0) + " " + over900;
        }
    }

    static ZLinkRouteClient start() {
        var app = new SpringApplication(Answers.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        app.setBannerMode(org.springframework.boot.Banner.Mode.OFF);
        app.setDefaultProperties(Map.of("logging.level.root", "WARN"));
        app.setKeepAlive(true);
        var client = app.run().getBean(ZLinkRouteClient.class);
        collectLogs();
        return client;
    }

    static void reach(ZLinkRouteClient client) {
        for (long until = now() + 30_000; ; sleep(200)) {
            try {
                one(client, SMALL, false);
                synchronized (gate) {
                    logged.clear();
                }
                return;
            } catch (RuntimeException error) {
                if (now() > until) throw error;
            }
        }
    }

    public static void main(String[] args) throws Exception {
        int seconds = Integer.parseInt(args[0]);
        int bigs = Integer.parseInt(args[1]);
        boolean two = args[2].equals("two");
        if (args.length > 3) {
            node = 1;
            ports = new int[] {Integer.parseInt(args[3]), Integer.parseInt(args[4])};
            asks = two;
            var in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            var client = start();
            reach(client);
            System.out.println("READY");
            if (in.readLine() == null) System.exit(1);
            System.out.println("PART " + run(client, seconds, bigs));
            System.out.flush();
            in.readLine();
            Runtime.getRuntime().halt(0);
        }
        asks = true;
        ports = new int[2];
        try (var a = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                var b = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            ports[0] = a.getLocalPort();
            ports[1] = b.getLocalPort();
        }
        var command = new ArrayList<String>();
        command.add(ProcessHandle.current().info().command().orElse("java"));
        command.addAll(ManagementFactory.getRuntimeMXBean().getInputArguments());
        Collections.addAll(command, "-cp", System.getProperty("java.class.path"), "check.Answers",
                args[0], args[1], args[2], "" + ports[0], "" + ports[1]);
        var child = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        Runtime.getRuntime().addShutdownHook(new Thread(child::destroyForcibly));
        var ready = new CompletableFuture<Void>();
        var part = new CompletableFuture<String>();
        var reader = new Thread(() -> {
            try (var out = child.inputReader(StandardCharsets.UTF_8)) {
                for (String line; (line = out.readLine()) != null; ) {
                    if (line.equals("READY")) ready.complete(null);
                    else if (line.startsWith("PART ")) part.complete(line.substring(5));
                    else System.out.println(line);
                }
            } catch (java.io.IOException closed) {
                // The summary below reports a part that never came.
            }
            ready.completeExceptionally(new IllegalStateException("the other process ended"));
            part.complete("");
        });
        reader.setDaemon(true);
        reader.start();
        var client = start();
        reach(client);
        ready.get(40, java.util.concurrent.TimeUnit.SECONDS);
        var go = child.outputWriter();
        go.write("go\n");
        go.flush();
        String mine = run(client, seconds, bigs);
        String other;
        try {
            other = part.get(30, java.util.concurrent.TimeUnit.SECONDS);
        } catch (java.util.concurrent.TimeoutException late) {
            other = "";
        }
        long[] sum = new long[7];
        for (String line : List.of(mine, other)) {
            if (line.isEmpty()) continue;
            String[] fields = line.split(" ");
            for (int index = 0; index < 7; index++) {
                long value = Long.parseLong(fields[index]);
                sum[index] = index >= 3 && index <= 5 ? Math.max(sum[index], value) : sum[index] + value;
            }
        }
        System.out.printf(
                "RESULT java %s x%d %d s: big %d, small %d, failed %d, longest answer %d ms, longest failure %d ms, longest time without an answer %d ms, over 900 ms %d%s%n",
                args[2], bigs, seconds, sum[0], sum[1], sum[2], sum[3], sum[4], sum[5], sum[6],
                other.isEmpty() ? ", the other process gave no part" : "");
        System.out.flush();
        child.destroyForcibly();
        Runtime.getRuntime().halt(0);
    }
}
