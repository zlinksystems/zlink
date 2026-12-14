package systems.zlink.perf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/** Shared STREAM admission drain bound from the existing multi benchmark policy. */
public final class PerfStreamTimeout {
    private PerfStreamTimeout() {}

    public static int drainTimeoutMs() {
        int policyMs;
        try (var resource = PerfStreamTimeout.class.getResourceAsStream(
                "/stream_drain_timeout_ms.txt")) {
            if (resource == null) {
                throw new IllegalStateException("missing STREAM drain timeout resource");
            }
            policyMs = Integer.parseInt(new String(resource.readAllBytes(),
                StandardCharsets.US_ASCII).strip());
        } catch (IOException failure) {
            throw new IllegalStateException("cannot read STREAM drain timeout resource", failure);
        }
        String override = System.getenv("PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS");
        if (override == null || override.isEmpty()) {
            override = System.getenv("PERF_SERVER_SHUTDOWN_TIMEOUT_MS");
        }
        if (override != null) {
            try {
                int configuredMs = Integer.parseInt(override);
                if (configuredMs >= 0) {
                    return Math.min(policyMs, configuredMs);
                }
            } catch (NumberFormatException ignored) {
                // A direct invocation with an invalid override uses the policy limit.
            }
        }
        return policyMs;
    }
}
