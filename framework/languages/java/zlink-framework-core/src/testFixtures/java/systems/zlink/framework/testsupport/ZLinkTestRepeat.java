package systems.zlink.framework.testsupport;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.RepetitionInfo;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ConditionEvaluationResult;
import org.junit.jupiter.api.extension.ExecutionCondition;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.Extension;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;
import org.junit.jupiter.api.extension.TestTemplateInvocationContext;
import org.junit.jupiter.api.extension.TestTemplateInvocationContextProvider;
import org.junit.jupiter.api.extension.TestWatcher;
import org.junit.platform.commons.support.AnnotationSupport;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Decides how many times this run repeats the same scene: once, or the full count when {@code
 * ZLINK_TEST_FULL=1}.
 */
public final class ZLinkTestRepeat {
    private static final boolean FULL = isFull(System.getenv("ZLINK_TEST_FULL"));

    private ZLinkTestRepeat() {}

    /** Returns the repetitions of this run for a scene whose full count is {@code full}. */
    public static int count(int full) {
        return FULL ? full : 1;
    }

    static boolean isFull(String setting) {
        return "1".equals(setting);
    }

    /**
     * Replaces JUnit's {@link RepeatedTest}, whose count is fixed at compile time. The name of a
     * reduced run ends with the full count: "repetition 1 of 1 (full 100)".
     *
     * <p>Use this for a test whose full count takes 0.5 seconds or more in total on Linux or
     * Windows CI, or an unknown time; keep {@link RepeatedTest} for a test that takes less, because
     * reducing it saves nothing.
     */
    @Target(ElementType.METHOD)
    @Retention(RetentionPolicy.RUNTIME)
    @TestTemplate
    @ExtendWith(Repetitions.class)
    public @interface RepeatTest {
        /** The full count. */
        int value();

        /** Skips the remaining repetitions after this many failures. */
        int failureThreshold() default Integer.MAX_VALUE;
    }

    private static final class Repetitions implements TestTemplateInvocationContextProvider {
        @Override
        public boolean supportsTestTemplate(ExtensionContext context) {
            return AnnotationSupport.isAnnotated(context.getTestMethod(), RepeatTest.class);
        }

        @Override
        public Stream<TestTemplateInvocationContext> provideTestTemplateInvocationContexts(
                ExtensionContext context) {
            var repeat =
                    AnnotationSupport.findAnnotation(context.getTestMethod(), RepeatTest.class)
                            .orElseThrow();
            // As RepeatedTest does: a wrong number must fail, not skip or shrink the test.
            if (repeat.value() < 1 || repeat.failureThreshold() < 1) {
                throw new IllegalArgumentException(
                        "RepeatTest needs a positive count and failure threshold");
            }
            int total = count(repeat.value());
            var reduced = total == repeat.value() ? "" : " (full " + repeat.value() + ")";
            var failures = new AtomicInteger();
            return IntStream.rangeClosed(1, total)
                    .mapToObj(
                            current ->
                                    new Repetition(
                                            current,
                                            total,
                                            repeat.failureThreshold(),
                                            failures,
                                            reduced));
        }
    }

    private record Repetition(
            int current, int total, int failureThreshold, AtomicInteger failures, String reduced)
            implements TestTemplateInvocationContext,
                    RepetitionInfo,
                    ParameterResolver,
                    ExecutionCondition,
                    TestWatcher {
        @Override
        public String getDisplayName(int invocationIndex) {
            return "repetition " + current + " of " + total + reduced;
        }

        @Override
        public List<Extension> getAdditionalExtensions() {
            return List.of(this);
        }

        @Override
        public boolean supportsParameter(ParameterContext parameter, ExtensionContext context) {
            return parameter.getParameter().getType() == RepetitionInfo.class;
        }

        @Override
        public Object resolveParameter(ParameterContext parameter, ExtensionContext context) {
            return this;
        }

        @Override
        public ConditionEvaluationResult evaluateExecutionCondition(ExtensionContext context) {
            return failures.get() < failureThreshold
                    ? ConditionEvaluationResult.enabled("below the failure threshold")
                    : ConditionEvaluationResult.disabled(
                            "failure threshold " + failureThreshold + " reached");
        }

        @Override
        public void testFailed(ExtensionContext context, Throwable cause) {
            failures.incrementAndGet();
        }

        @Override
        public int getCurrentRepetition() {
            return current;
        }

        @Override
        public int getTotalRepetitions() {
            return total;
        }

        @Override
        public int getFailureCount() {
            return failures.get();
        }

        @Override
        public int getFailureThreshold() {
            return failureThreshold;
        }
    }
}
