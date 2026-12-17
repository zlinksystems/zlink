/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf;

import java.util.Arrays;
import java.util.concurrent.atomic.LongAdder;

final class PerfMetricsCollector {
    private final boolean singleThreaded;
    private final LongAdder count = new LongAdder();
    private final LongAdder sampleCount = new LongAdder();
    private final LongAdder sum = new LongAdder();
    private long singleCount;
    private long singleSampleCount;
    private long singleSum;
    private final int latencyCapacity;
    private LatencyReservoir singleReservoir;
    private final LatencyReservoir[] stripes;

    PerfMetricsCollector(String suite) {
        singleThreaded = "single".equals(suite);
        latencyCapacity = resolveLatencyCapacity(suite);
        // Fixed for the measurement, including when completion workers turn over.
        stripes = singleThreaded ? null
            : new LatencyReservoir[Runtime.getRuntime().availableProcessors()];
        if (stripes != null) {
            Arrays.setAll(stripes, index -> new LatencyReservoir(latencyCapacity));
        }
    }

    void recordNanos(long value) {
        recordEvent();
        recordLatencySampleNanos(value);
    }

    void recordEvent() {
        if (singleThreaded) {
            singleCount++;
            return;
        }
        count.increment();
    }

    void recordLatencySampleNanos(long value) {
        if (singleThreaded) {
            singleSampleCount++;
            singleSum += value;
            if (singleReservoir == null) {
                singleReservoir = new LatencyReservoir(latencyCapacity);
            }
            singleReservoir.add(value);
            return;
        }
        sampleCount.increment();
        sum.add(value);
        // Thread IDs with the same remainder share a reservoir and its cap.
        int index = (int) (Thread.currentThread().threadId() % stripes.length);
        LatencyReservoir stripe = stripes[index];
        synchronized (stripe) {
            stripe.add(value);
        }
    }

    long eventCount() {
        return singleThreaded ? singleCount : count.sum();
    }

    long latencySampleCount() {
        return singleThreaded ? singleSampleCount : sampleCount.sum();
    }

    PerfUtil.Result finishSingle(PerfUtil.Config config) {
        return finish(config, 1_000_000.0d);
    }

    PerfUtil.Result finishMulti(PerfUtil.Config config) {
        PerfUtil.Result result = finish(config, 1_000_000.0d);
        return "ok".equals(result.status()) && latencySampleCount() == 0
            ? result.withInvalidLatency("no_latency_samples") : result;
    }

    private PerfUtil.Result finish(PerfUtil.Config config, double latencyDivisor) {
        long totalCount = eventCount();
        if (totalCount == 0) {
            return new PerfUtil.Result("fail", "no_active_samples", config.pattern(),
                config.transport(), config.size(), 0.0d, 0.0d, 0.0d,
                0.0d, 0.0d);
        }
        long[] merged = sortedLatencySamples();
        double throughput = totalCount / (double) config.durationSeconds();
        double bandwidth = throughput * config.size()
            * (PerfMeasurement.isEchoPattern(config.suite(), config.pattern())
                ? 2.0d : 1.0d)
            / 1_000_000.0d;
        long totalSampleCount = latencySampleCount();
        long totalSum = singleThreaded ? singleSum : sum.sum();
        double mean = totalSampleCount == 0
            ? 0.0d
            : (totalSum / (double) totalSampleCount) / latencyDivisor;
        double p95 = merged.length == 0
            ? mean : percentile(merged, 0.95d) / latencyDivisor;
        double p99 = merged.length == 0
            ? mean : percentile(merged, 0.99d) / latencyDivisor;
        return new PerfUtil.Result("ok", "-", config.pattern(), config.transport(),
            config.size(), throughput, bandwidth, mean, p95, p99);
    }

    double[] latencyPercentilesNanos(double[] percentiles) {
        long[] samples = sortedLatencySamples();
        return Arrays.stream(percentiles).map(p -> percentile(samples, p)).toArray();
    }

    private long[] sortedLatencySamples() {
        long[] samples = singleThreaded
            ? (singleReservoir == null ? new long[0] : singleReservoir.snapshot())
            : mergeStripes();
        Arrays.sort(samples);
        return samples;
    }

    private long[] mergeStripes() {
        long[][] snapshots = new long[stripes.length][];
        int totalLength = 0;
        for (int i = 0; i < stripes.length; i++) {
            LatencyReservoir stripe = stripes[i];
            synchronized (stripe) {
                snapshots[i] = stripe.snapshot();
            }
            totalLength += snapshots[i].length;
        }
        long[] merged = new long[totalLength];
        int offset = 0;
        for (long[] samples : snapshots) {
            System.arraycopy(samples, 0, merged, offset, samples.length);
            offset += samples.length;
        }
        return merged;
    }

    private static final class LatencyReservoir {
        private final long[] samples;
        private int size;
        private final int sampleCap;
        private long samplesSeen;
        private int randomState = 0xA341316C;

        LatencyReservoir(int sampleCap) {
            this.sampleCap = sampleCap;
            this.samples = new long[sampleCap];
        }

        void add(long value) {
            samplesSeen++;
            if (sampleCap == 0) {
                return;
            }
            if (size < sampleCap) {
                samples[size++] = value;
                return;
            }
            randomState = randomState * 1664525 + 1013904223;
            long slot = Integer.toUnsignedLong(randomState) % samplesSeen;
            if (slot < sampleCap) {
                samples[(int) slot] = value;
            }
        }

        long[] snapshot() {
            return Arrays.copyOf(samples, size);
        }
    }

    private static double percentile(long[] sorted, double percentile) {
        if (sorted.length == 0) {
            return 0.0d;
        }
        if (percentile <= 0.0d) {
            return sorted[0];
        }
        if (percentile >= 1.0d) {
            return sorted[sorted.length - 1];
        }
        double pos = (sorted.length - 1) * percentile;
        int lo = (int) pos;
        int hi = lo + 1 < sorted.length ? lo + 1 : lo;
        double frac = pos - lo;
        return sorted[lo] + (sorted[hi] - sorted[lo]) * frac;
    }

    private static int resolveLatencyCapacity(String suite) {
        String envName = "multi".equals(suite)
            ? "PERF_MULTI_LATENCY_SAMPLE_CAP"
            : "PERF_SINGLE_LATENCY_SAMPLE_CAP";
        int fallback = "multi".equals(suite) ? 65_536 : 1_000_000;
        return Math.max(0, intEnv(envName, fallback));
    }

    private static int intEnv(String name, int fallback) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        return Integer.parseInt(value);
    }
}
