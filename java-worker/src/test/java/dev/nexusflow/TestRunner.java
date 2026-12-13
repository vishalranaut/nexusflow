package dev.nexusflow;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Zero-dependency test runner and assertion library for NexusFlow.
 */
public final class TestRunner {

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    public record TestCase(String suite, String name, ThrowingRunnable body) {
    }

    public static final class AssertionFailedError extends AssertionError {
        public AssertionFailedError(String message) {
            super(message);
        }
    }

    private final List<TestCase> cases = new ArrayList<>();

    public void add(String suite, String name, ThrowingRunnable body) {
        cases.add(new TestCase(suite, name, body));
    }

    public int runAll() {
        int passed = 0;
        int failed = 0;
        long startAll = System.nanoTime();

        for (TestCase tc : cases) {
            long start = System.nanoTime();
            try {
                tc.body().run();
                long ms = (System.nanoTime() - start) / 1_000_000L;
                System.out.printf("[PASS] %s.%s (%d ms)%n", tc.suite(), tc.name(), ms);
                passed++;
            } catch (Throwable t) {
                long ms = (System.nanoTime() - start) / 1_000_000L;
                System.err.printf("[FAIL] %s.%s (%d ms): %s%n", tc.suite(), tc.name(), ms, t.getMessage());
                t.printStackTrace(System.err);
                failed++;
            }
        }

        long totalMs = (System.nanoTime() - startAll) / 1_000_000L;
        System.out.printf("%nTest Summary: total=%d, passed=%d, failed=%d, duration=%d ms%n",
                cases.size(), passed, failed, totalMs);
        return failed;
    }

    public static void assertEquals(Object expected, Object actual) {
        if (!Objects.equals(expected, actual)) {
            throw new AssertionFailedError("Expected <" + expected + "> but was <" + actual + ">");
        }
    }

    public static void assertEquals(double expected, double actual, double delta) {
        if (Double.isNaN(actual) || Math.abs(expected - actual) > delta) {
            throw new AssertionFailedError("Expected <" + expected + "> +/- " + delta + " but was <" + actual + ">");
        }
    }

    public static void assertNotEquals(Object unexpected, Object actual) {
        if (Objects.equals(unexpected, actual)) {
            throw new AssertionFailedError("Expected value not equal to <" + unexpected + ">");
        }
    }

    public static void assertTrue(boolean condition) {
        assertTrue(condition, "Expected condition to be true");
    }

    public static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionFailedError(message);
        }
    }

    public static void assertFalse(boolean condition) {
        assertFalse(condition, "Expected condition to be false");
    }

    public static void assertFalse(boolean condition, String message) {
        if (condition) {
            throw new AssertionFailedError(message);
        }
    }

    public static void assertNotNull(Object value) {
        if (value == null) {
            throw new AssertionFailedError("Expected non-null value");
        }
    }

    public static void assertNull(Object value) {
        if (value != null) {
            throw new AssertionFailedError("Expected null but was <" + value + ">");
        }
    }

    public static <T extends Throwable> T assertThrows(Class<T> expectedType, ThrowingRunnable action) {
        try {
            action.run();
        } catch (Throwable t) {
            if (expectedType.isInstance(t)) {
                return expectedType.cast(t);
            }
            throw new AssertionFailedError("Expected " + expectedType.getName() + " but threw " + t.getClass().getName());
        }
        throw new AssertionFailedError("Expected " + expectedType.getName() + " to be thrown, but nothing was thrown");
    }

    public static void main(String[] args) {
        TestRunner runner = new TestRunner();
        JsonTest.register(runner);
        SchedulerTest.register(runner);
        CircuitBreakerTest.register(runner);
        PipelineTest.register(runner);
        StoreTest.register(runner);
        ApiServerTest.register(runner);

        int failures = runner.runAll();
        if (failures > 0) {
            System.exit(1);
        }
    }
}
