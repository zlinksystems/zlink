/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.single;



import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.perf.PerfUtil;

public final class PerfMain {
    private PerfMain() {
    }

    public static void main(String[] args) {
        Thread.currentThread().setName("perf-single");
        System.err.printf("WARMUP_MS,%d%n", PerfSingleBatch.SINGLE_WARMUP_MS);
        PerfUtil.Config config = PerfUtil.parseSingleArgs(args);
        PerfUtil.Result result;
        try {
            result = PerfPatternRegistry.run(config);
        } catch (Throwable failure) {
            if (failure instanceof ZlinkSubmitException submit) {
                System.err.printf("Submit failed with %s (errno %d)%n",
                    submit.getResult(), submit.getNativeErrno());
            }
            if ("1".equals(System.getenv("PERF_DEBUG"))) {
                failure.printStackTrace(System.err);
            }
            result = PerfUtil.classifyFailure(config, failure);
        }
        String line = result.toLine("current");
        if (!line.isEmpty()) {
            System.out.println(line);
        }
        if ("fail".equals(result.status())) {
            System.exit(1);
        }
    }
}
