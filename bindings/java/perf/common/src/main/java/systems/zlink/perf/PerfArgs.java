/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf;



import java.util.Locale;
import java.util.Map;

final class PerfArgs {
    /** Single perf context I/O threads (PERF_SINGLE_TEST_POLICY.md: default 1 for every language). */
    private static final int SINGLE_DEFAULT_IO_THREADS = 1;
    // doc/perf/PERF_SINGLE_TEST_POLICY.md §7.2 (SNDTIMEO and RCVTIMEO).
    private static final int SINGLE_DEFAULT_SOCKET_TIMEOUT_MS = 200;
    // doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 (one-way byte budget).
    private static final int SINGLE_BATCH_BYTE_BUDGET = 4 * 1024 * 1024;
    // doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 (one-way batch maximum).
    private static final int SINGLE_BATCH_MAX = 1024;
    // doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 (N_rr by payload size).
    private static final Map<Integer, Integer> SINGLE_REQREP_BATCH = Map.of(
        64, 1024, 256, 1024, 1024, 1024, 4096, 466, 16384, 7, 65536, 1);

    private PerfArgs() {
    }

    static PerfUtil.Config parseSingleArgs(String[] args) {
        if (args.length < 3) {
            throw new IllegalArgumentException("usage: <pattern> <transport> <size> [--batch N] [options]");
        }
        String pattern = args[0].toUpperCase(Locale.ROOT);
        String transport = args[1].toLowerCase(Locale.ROOT);
        int size = Integer.parseInt(args[2]);
        if (size < PerfUtil.HEADER_SIZE) {
            throw new IllegalArgumentException("msg size must be >= " + PerfUtil.HEADER_SIZE);
        }
        int duration = intEnv("PERF_SINGLE_DURATION_SECONDS", 5);
        int ioThreads = intEnv("PERF_IO_THREADS", SINGLE_DEFAULT_IO_THREADS);
        long hwm = unsignedLongEnv("PERF_SINGLE_HWM", 0);
        Long sendHwm = null;
        Long recvHwm = null;
        int buffer = 0;
        Integer sendBuffer = null;
        Integer recvBuffer = null;
        int sendTimeoutMs = intEnv("PERF_SINGLE_SNDTIMEO_MS", SINGLE_DEFAULT_SOCKET_TIMEOUT_MS);
        Integer recvTimeoutMs = null;
        Integer batchSize = null;
        String monitorHwmBytes = null;
        int connectReadyTimeoutMs = intEnv("PERF_CONNECT_READY_TIMEOUT_MS", 1_000);
        for (int i = 3; i < args.length; i += 2) {
            requireOptionValue(args, i);
            switch (args[i]) {
                case "--duration" -> duration = parseIntOption(args, i);
                case "--batch" -> batchSize = parseIntOption(args, i);
                case "--io-threads" -> ioThreads = parseIntOption(args, i);
                case "--hwm" -> hwm = parseUnsignedLongOption(args, i);
                case "--send-hwm" -> sendHwm = parseUnsignedLongOption(args, i);
                case "--recv-hwm" -> recvHwm = parseUnsignedLongOption(args, i);
                case "--buf" -> buffer = parseBufferSize(args[i + 1]);
                case "--sndbuf" -> sendBuffer = parseBufferSize(args[i + 1]);
                case "--rcvbuf" -> recvBuffer = parseBufferSize(args[i + 1]);
                case "--sndtimeo", "--send-timeout-ms" ->
                    sendTimeoutMs = parseIntOption(args, i);
                case "--rcvtimeo", "--recv-timeout-ms" ->
                    recvTimeoutMs = parseIntOption(args, i);
                case "--monitor-hwm-bytes" -> monitorHwmBytes = args[i + 1];
                case "--connect-ready-timeout-ms" ->
                    connectReadyTimeoutMs = parseIntOption(args, i);
                default -> throw unknownOption(args[i]);
            }
        }
        if (ioThreads < 1) {
            throw new IllegalArgumentException("--io-threads and PERF_IO_THREADS must be >= 1");
        }
        if (recvTimeoutMs == null) {
            recvTimeoutMs = intEnv("PERF_SINGLE_RCVTIMEO_MS", SINGLE_DEFAULT_SOCKET_TIMEOUT_MS);
            if ("PUBSUB".equals(pattern)) {
                recvTimeoutMs = intEnv("PERF_SINGLE_PUBSUB_RCVTIMEO_MS", recvTimeoutMs);
            }
        }
        if (sendTimeoutMs < 1 || recvTimeoutMs < 1) {
            throw new IllegalArgumentException("single SNDTIMEO and RCVTIMEO must be >= 1 ms");
        }
        long effectiveSendHwm = sendHwm == null ? unsignedLongEnv("PERF_SINGLE_SNDHWM", hwm) : sendHwm;
        long effectiveRecvHwm = recvHwm == null ? unsignedLongEnv("PERF_SINGLE_RCVHWM", hwm) : recvHwm;
        int effectiveSendBuffer = sendBuffer == null ? parseBufferEnv("PERF_SINGLE_SNDBUF", buffer) : sendBuffer;
        int effectiveRecvBuffer = recvBuffer == null ? parseBufferEnv("PERF_SINGLE_RCVBUF", buffer) : recvBuffer;
        if ((effectiveSendHwm != 0 || effectiveRecvHwm != 0
            || effectiveSendBuffer > 0 || effectiveRecvBuffer > 0)
            && !singleManualSocketOverridesEnabled()) {
            throw new IllegalArgumentException("socket overrides require PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1");
        }
        return new PerfUtil.Config("single", pattern, transport, size, duration,
            "", 1, ioThreads, effectiveSendHwm, effectiveRecvHwm, effectiveSendBuffer,
            effectiveRecvBuffer, sendTimeoutMs, recvTimeoutMs,
            resolveMonitorHwmBytes(monitorHwmBytes, false), connectReadyTimeoutMs, 0,
            resolveSingleBatchSize(pattern, size, batchSize));
    }

    static boolean singleManualSocketOverridesEnabled() {
        return "1".equals(System.getenv("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES"));
    }

    private static int resolveSingleBatchSize(String pattern, int size, Integer batchOverride) {
        int defaultBatch;
        if ("DEALER_ROUTER_REQREP".equals(pattern) || "ROUTER_ROUTER_REQREP".equals(pattern)) {
            Integer reqRepBatch = SINGLE_REQREP_BATCH.get(size);
            if (reqRepBatch == null) {
                throw new IllegalArgumentException("unsupported single REQREP message size: " + size);
            }
            defaultBatch = reqRepBatch;
        } else {
            defaultBatch = Math.min(SINGLE_BATCH_MAX, Math.max(1, SINGLE_BATCH_BYTE_BUDGET / size));
        }
        int batchSize = batchOverride == null
            ? intEnv("PERF_SINGLE_BATCH", defaultBatch) : batchOverride;
        if (batchSize <= 0) {
            throw new IllegalArgumentException("--batch and PERF_SINGLE_BATCH must be positive");
        }
        return batchSize;
    }

    static PerfUtil.Config parseMultiArgs(String[] args) {
        if (args.length < 4) {
            throw new IllegalArgumentException("usage: --multi-(server|client) ...");
        }
        String pattern = args[1].toUpperCase(Locale.ROOT);
        if (pattern.startsWith("MULTI_")) {
            throw new IllegalArgumentException(
                "unsupported pattern: " + pattern);
        }
        String transport = args[2].toLowerCase(Locale.ROOT);
        int size = Integer.parseInt(args[3]);
        if (size < PerfUtil.HEADER_SIZE) {
            throw new IllegalArgumentException("msg size must be >= " + PerfUtil.HEADER_SIZE);
        }
        boolean streamPattern = "STREAM".equals(pattern);
        int duration = intEnv("PERF_MULTI_DURATION_SECONDS",
            intEnv("PERF_DURATION_SECONDS", 5));
        String endpoint = "";
        int defaultClients = streamPattern
            ? intEnv("PERF_MULTI_DEFAULT_STREAM_CLIENTS",
                intEnv("PERF_STREAM_DEFAULT_CLIENTS", 100))
            : intEnv("PERF_MULTI_DEFAULT_CLIENTS",
                intEnv("PERF_DEFAULT_CLIENTS", 100));
        int clients = intEnv("PERF_MULTI_CLIENTS",
            intEnv("PERF_CLIENTS", defaultClients));
        int defaultIoThreads = intEnv("PERF_MULTI_DEFAULT_IO_THREADS",
            intEnv("PERF_DEFAULT_IO_THREADS", 4));
        int ioThreads = defaultIoThreads;
        if ("--multi-server".equals(args[0])) {
            ioThreads = intEnv(
                streamPattern ? "PERF_MULTI_STREAM_SERVER_IO_THREADS" : "PERF_MULTI_SERVER_IO_THREADS",
                streamPattern ? 4 : defaultIoThreads);
        } else if ("--multi-client".equals(args[0])) {
            ioThreads = intEnv(
                streamPattern ? "PERF_MULTI_STREAM_CLIENT_IO_THREADS" : "PERF_MULTI_CLIENT_IO_THREADS",
                streamPattern ? 4 : defaultIoThreads);
        }
        long sendHwm = unsignedLongEnv("PERF_MULTI_SNDHWM",
            unsignedLongEnv("PERF_SNDHWM", unsignedLongEnv("PERF_MULTI_HWM",
                unsignedLongEnv("PERF_HWM", 0L))));
        long recvHwm = unsignedLongEnv("PERF_MULTI_RCVHWM",
            unsignedLongEnv("PERF_RCVHWM", unsignedLongEnv("PERF_MULTI_HWM",
                unsignedLongEnv("PERF_HWM", 0L))));
        int sendBuffer = parseBufferEnv("PERF_MULTI_SNDBUF",
            parseBufferEnv("PERF_SNDBUF", 0));
        int recvBuffer = parseBufferEnv("PERF_MULTI_RCVBUF",
            parseBufferEnv("PERF_RCVBUF", 0));
        int sendTimeoutMs = intEnv("PERF_MULTI_SNDTIMEO_MS",
            intEnv("PERF_SNDTIMEO_MS", 200));
        int recvTimeoutMs = intEnv("PERF_MULTI_RCVTIMEO_MS",
            intEnv("PERF_RCVTIMEO_MS", 200));
        String monitorHwmBytes = null;
        int connectReadyTimeoutMs = intEnv("PERF_MULTI_CONNECT_READY_TIMEOUT_MS",
            intEnv("PERF_CONNECT_READY_TIMEOUT_MS", 10_000));
        int connectConcurrency = intEnv("PERF_MULTI_CONNECT_CONCURRENCY",
            intEnv("PERF_CONNECT_CONCURRENCY", 0));
        boolean connectConcurrencySet = connectConcurrency > 0;
        for (int i = 4; i < args.length; i += 2) {
            requireOptionValue(args, i);
            switch (args[i]) {
                case "--duration" -> duration = parseIntOption(args, i);
                case "--endpoint" -> endpoint = args[i + 1];
                case "--clients" -> clients = parseIntOption(args, i);
                case "--io-threads" -> ioThreads = parseIntOption(args, i);
                case "--hwm" -> {
                    long hwm = parseUnsignedLongOption(args, i);
                    sendHwm = hwm;
                    recvHwm = hwm;
                }
                case "--send-hwm" -> sendHwm = parseUnsignedLongOption(args, i);
                case "--recv-hwm" -> recvHwm = parseUnsignedLongOption(args, i);
                case "--sndbuf" -> sendBuffer = parseBufferSize(args[i + 1]);
                case "--rcvbuf" -> recvBuffer = parseBufferSize(args[i + 1]);
                case "--sndtimeo", "--send-timeout-ms" ->
                    sendTimeoutMs = parseIntOption(args, i);
                case "--rcvtimeo", "--recv-timeout-ms" ->
                    recvTimeoutMs = parseIntOption(args, i);
                case "--monitor-hwm-bytes" -> monitorHwmBytes = args[i + 1];
                case "--connect-ready-timeout-ms" ->
                    connectReadyTimeoutMs = parseIntOption(args, i);
                case "--connect-concurrency" -> {
                    connectConcurrency = parseIntOption(args, i);
                    connectConcurrencySet = true;
                }
                case "--control-port" -> parseIntOption(args, i);
                default -> throw unknownOption(args[i]);
            }
        }
        if (!connectConcurrencySet || connectConcurrency <= 0) {
            connectConcurrency = clients >= 10_000 ? 1024 : 128;
        }
        return new PerfUtil.Config("multi", pattern, transport, size, duration,
            endpoint, clients, ioThreads, sendHwm, recvHwm, sendBuffer,
            recvBuffer, sendTimeoutMs, recvTimeoutMs, resolveMonitorHwmBytes(monitorHwmBytes, true),
            connectReadyTimeoutMs, connectConcurrency, 0);
    }

    private static long resolveMonitorHwmBytes(String explicit, boolean multi) {
        for (String legacy : new String[] {"PERF_MULTI_MONITOR_HWM", "PERF_MONITOR_HWM"}) {
            if (System.getenv(legacy) != null) {
                throw new IllegalArgumentException(legacy + " is obsolete. Use " + legacy + "_BYTES.");
            }
        }
        String value = explicit;
        if (value == null) {
            value = multi ? System.getenv("PERF_MULTI_MONITOR_HWM_BYTES") : null;
            if (value == null || value.isEmpty()) {
                value = System.getenv("PERF_MONITOR_HWM_BYTES");
            }
            if (value == null || value.isEmpty()) {
                return 4_096_000;
            }
        }
        try {
            if (value.matches("[0-9]+")) {
                return Long.parseLong(value);
            }
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException("monitor HWM bytes must fit in a non-negative long: " + value, ex);
        }
        throw new IllegalArgumentException("monitor HWM bytes must be a non-negative integer: " + value);
    }

    private static int intEnv(String name, int fallback) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        return Integer.parseInt(value);
    }

    private static long unsignedLongEnv(String name, long fallback) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        return Long.parseUnsignedLong(value);
    }

    private static void requireOptionValue(String[] args, int optionIndex) {
        if (optionIndex + 1 >= args.length || args[optionIndex + 1].startsWith("--")) {
            throw new IllegalArgumentException(
                args[optionIndex] + " requires a value");
        }
    }

    private static int parseIntOption(String[] args, int optionIndex) {
        try {
            return Integer.parseInt(args[optionIndex + 1]);
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(
                args[optionIndex] + " must be an integer: "
                    + args[optionIndex + 1], ex);
        }
    }

    private static long parseUnsignedLongOption(String[] args,
                                                int optionIndex) {
        try {
            return Long.parseUnsignedLong(args[optionIndex + 1]);
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(
                args[optionIndex] + " must be an unsigned 64-bit integer: "
                    + args[optionIndex + 1], ex);
        }
    }

    private static IllegalArgumentException unknownOption(String option) {
        return new IllegalArgumentException("unknown option: " + option);
    }

    private static int parseBufferEnv(String name, int fallback) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        return parseBufferSize(value);
    }

    private static int parseBufferSize(String value) {
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        int multiplier = 1;
        if (normalized.endsWith("kb")) {
            multiplier = 1024;
            normalized = normalized.substring(0, normalized.length() - 2);
        } else if (normalized.endsWith("k")) {
            multiplier = 1024;
            normalized = normalized.substring(0, normalized.length() - 1);
        } else if (normalized.endsWith("mb")) {
            multiplier = 1024 * 1024;
            normalized = normalized.substring(0, normalized.length() - 2);
        } else if (normalized.endsWith("m")) {
            multiplier = 1024 * 1024;
            normalized = normalized.substring(0, normalized.length() - 1);
        } else if (normalized.endsWith("b")) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        return Math.toIntExact(Long.parseLong(normalized) * (long) multiplier);
    }
}
