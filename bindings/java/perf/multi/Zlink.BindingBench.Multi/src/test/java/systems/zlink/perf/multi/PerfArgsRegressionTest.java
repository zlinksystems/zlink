package systems.zlink.perf.multi;



import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.perf.PerfUtil;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PerfArgsRegressionTest {
    @Test
    void singleArgsRejectUnknownOption() {
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
            () -> PerfUtil.parseSingleArgs(new String[] {
                "PAIR", "tcp", "64", "--unknown", "1"
            }));

        assertTrue(failure.getMessage().contains("unknown option"));
    }

    @Test
    void singleContextUsesOneIoThreadAndDisablesAutoHwm() {
        var config = PerfUtil.parseSingleArgs(new String[] {"PAIR", "tcp", "64"});
        assertEquals(1, config.ioThreads());
        try (var context = PerfUtil.newContext(config)) {
            assertEquals(1, context.options().ioThreads());
            assertFalse(context.options().autoHwmEnabled());
        }
    }

    @Test
    void singleIoThreadsMustBePositive() {
        for (String value : List.of("0", "-1")) {
            var failure = assertThrows(IllegalArgumentException.class,
                () -> PerfUtil.parseSingleArgs(new String[] {
                    "PAIR", "tcp", "64", "--io-threads", value
                }));
            assertTrue(failure.getMessage().contains("must be >= 1"));
        }
        assertEquals(2, PerfUtil.parseSingleArgs(new String[] {
            "PAIR", "tcp", "64", "--io-threads", "2"
        }).ioThreads());
    }

    @Test
    void singleSocketTimeoutsMustBePositive() {
        for (String option : List.of("--sndtimeo", "--rcvtimeo")) {
            for (String value : List.of("0", "-1")) {
                var failure = assertThrows(IllegalArgumentException.class,
                    () -> PerfUtil.parseSingleArgs(new String[] {
                        "PAIR", "tcp", "64", option, value
                    }));
                assertTrue(failure.getMessage().contains("must be >= 1 ms"));
            }
        }
        var config = PerfUtil.parseSingleArgs(new String[] {
            "PAIR", "tcp", "64", "--sndtimeo", "1", "--rcvtimeo", "1"
        });
        assertEquals(1, config.sendTimeoutMs());
        assertEquals(1, config.recvTimeoutMs());
    }

    @Test
    void singleBatchDefaultsFollowPolicy() {
        int[] sizes = {64, 256, 1024, 4096, 16384, 65536};
        int[] oneWay = {1024, 1024, 1024, 1024, 256, 64};
        int[] reqRep = {1024, 1024, 1024, 466, 7, 1};
        for (int i = 0; i < sizes.length; i++) {
            String size = Integer.toString(sizes[i]);
            var oneWayConfig = PerfUtil.parseSingleArgs(new String[] {"PAIR", "tcp", size});
            assertEquals(oneWay[i], oneWayConfig.batchSize(), size);
            assertEquals(0, oneWayConfig.sendHwm());
            assertEquals(0, oneWayConfig.recvHwm());
            for (String pattern : new String[] {"DEALER_ROUTER_REQREP", "ROUTER_ROUTER_REQREP"}) {
                assertEquals(reqRep[i], PerfUtil.parseSingleArgs(
                    new String[] {pattern, "tcp", size}).batchSize(), pattern + "/" + size);
            }
        }
    }

    @Test
    void singleReqRepRejectsUntabledSizeAndAcceptsExplicitBatchForTableSize() {
        assertThrows(IllegalArgumentException.class,
            () -> PerfUtil.parseSingleArgs(new String[] {"DEALER_ROUTER_REQREP", "tcp", "512", "--batch", "1"}));
        assertEquals(2048, PerfUtil.parseSingleArgs(new String[] {
            "ROUTER_ROUTER_REQREP", "inproc", "16384", "--batch", "2048"
        }).batchSize());
    }

    @Test
    void singleManualOverrideRequiresExactlyOne() throws Exception {
        String java = ProcessHandle.current().info().command().orElseThrow();
        String classpath = String.join(File.pathSeparator, List.of(
            classpathEntry(ParseSingleOptions.class), classpathEntry(PerfUtil.class),
            classpathEntry(Message.class)));
        for (String allow : List.of("", "0", "2", "1")) {
            var process = new ProcessBuilder(java, "-cp", classpath,
                ParseSingleOptions.class.getName()).redirectErrorStream(true);
            var env = process.environment();
            env.keySet().removeIf(name -> name.startsWith("PERF_"));
            env.put("PERF_ALLOW_MANUAL_SOCKET_OVERRIDES", "1");
            env.put("PERF_SINGLE_BATCH", "9");
            env.put("PERF_SINGLE_PUBSUB_RCVTIMEO_MS", "701");
            if (!allow.isEmpty()) {
                env.put("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES", allow);
            }
            var child = process.start();
            String output = new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            boolean allowed = "1".equals(allow);
            assertEquals(allowed ? 0 : 1, child.waitFor(), output);
            assertTrue(output.contains(allowed ? "11,13,3,702" :
                "socket overrides require PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1"), output);
        }
    }

    private static String classpathEntry(Class<?> type) throws Exception {
        return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
    }

    public static final class ParseSingleOptions {
        public static void main(String[] args) {
            var config = PerfUtil.parseSingleArgs(new String[] {
                "PUBSUB", "tcp", "64", "--send-hwm", "11", "--recv-hwm", "13",
                "--batch", "3", "--rcvtimeo", "702"
            });
            System.out.printf("%d,%d,%d,%d%n", config.sendHwm(), config.recvHwm(),
                config.batchSize(), config.recvTimeoutMs());
        }
    }

    @Test
    void singleFailsWithoutValidActiveSamples() {
        for (String pattern : new String[] {"PAIR", "DEALER_ROUTER_REQREP"}) {
            var config = PerfUtil.parseSingleArgs(new String[] {pattern, "tcp", "64"});
            assertEquals("fail", new PerfUtil.Metrics(config).finishSingle(config).status());
        }
    }

    @Test
    void multiArgsRejectMissingOptionValue() {
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
            () -> PerfUtil.parseMultiArgs(new String[] {
                "--multi-server", "DEALER_DEALER", "tcp", "64",
                "--duration"
            }));

        assertTrue(failure.getMessage().contains("requires a value"));
    }

    @Test
    void multiArgsRejectLegacyPrefixedPattern() {
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
            () -> PerfUtil.parseMultiArgs(new String[] {
                "--multi-server", "MULTI_ROUTER_ROUTER", "tcp", "64"
            }));

        assertTrue(failure.getMessage().contains("unsupported pattern"));
    }

    @Test
    void bandwidthDirectionIsSuiteAware() {
        assertEquals("0.001", bandwidthValue("single", "DEALER_ROUTER"));
        assertEquals("0.002", bandwidthValue("multi", "DEALER_ROUTER"));
        assertEquals("0.001", bandwidthValue("single", "ROUTER_ROUTER"));
        assertEquals("0.001", bandwidthValue("single", "DEALER_ROUTER_REQREP"));
        assertEquals("0.001", bandwidthValue("single", "ROUTER_ROUTER_REQREP"));
        assertEquals("0.002", bandwidthValue("multi", "DEALER_ROUTER_REQREP"));
        assertEquals("0.002", bandwidthValue("multi", "ROUTER_ROUTER_REQREP"));
        assertEquals("0.002", bandwidthValue("multi", "DEALER_ROUTER_SENDSEND"));
    }

    private static String bandwidthValue(String suite, String pattern) {
        PerfUtil.Config config = new PerfUtil.Config(suite, pattern, "tcp",
            1_000, 1, "", 1, 1, 0, 0, 0, 0, 200, 200, 1_000,
            1_000, 128, 0);
        PerfUtil.Metrics metrics = new PerfUtil.Metrics(config);
        metrics.recordEvent();
        PerfUtil.Result result = "single".equals(suite)
            ? metrics.finishSingle(config)
            : metrics.finishMulti(config);
        for (String line : result.toLine("current")
                 .split(System.lineSeparator())) {
            String[] fields = line.split(",", -1);
            if (fields.length == 7 && "bandwidth".equals(fields[5])) {
                return fields[6];
            }
        }
        throw new AssertionError("bandwidth RESULT line missing");
    }
}
