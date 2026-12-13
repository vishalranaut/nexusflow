package dev.nexusflow;

import dev.nexusflow.scheduler.CircuitBreaker;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.concurrent.atomic.AtomicLong;

import static dev.nexusflow.TestRunner.assertEquals;
import static dev.nexusflow.TestRunner.assertThrows;

/**
 * Unit tests for {@link CircuitBreaker} state transitions.
 */
public final class CircuitBreakerTest {

    private static final class MutableClock extends Clock {
        private final AtomicLong millis;

        MutableClock(long initialMillis) {
            this.millis = new AtomicLong(initialMillis);
        }

        void advanceMillis(long delta) {
            millis.addAndGet(delta);
        }

        @Override
        public ZoneId getZone() {
            return ZoneId.of("UTC");
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis.get());
        }

        @Override
        public long millis() {
            return millis.get();
        }
    }

    private CircuitBreakerTest() {
    }

    public static void register(TestRunner runner) {
        runner.add("CircuitBreakerTest", "tripsOpenAndRecovers", CircuitBreakerTest::tripsOpenAndRecovers);
        runner.add("CircuitBreakerTest", "reopensOnHalfOpenFailure", CircuitBreakerTest::reopensOnHalfOpenFailure);
    }

    private static void tripsOpenAndRecovers() throws Exception {
        MutableClock clock = new MutableClock(1_000L);
        CircuitBreaker cb = new CircuitBreaker("test-cb", 2, 500L, 2, clock);

        assertEquals(CircuitBreaker.State.CLOSED, cb.getState());

        assertThrows(RuntimeException.class, () -> cb.execute(() -> {
            throw new RuntimeException("boom-1");
        }));
        assertEquals(CircuitBreaker.State.CLOSED, cb.getState());

        assertThrows(RuntimeException.class, () -> cb.execute(() -> {
            throw new RuntimeException("boom-2");
        }));
        assertEquals(CircuitBreaker.State.OPEN, cb.getState());

        assertThrows(CircuitBreaker.CircuitOpenException.class, () -> cb.execute(() -> "blocked"));

        clock.advanceMillis(600L);
        assertEquals(CircuitBreaker.State.HALF_OPEN, cb.getState());

        assertEquals("probe-1", cb.execute(() -> "probe-1"));
        assertEquals(CircuitBreaker.State.HALF_OPEN, cb.getState());

        assertEquals("probe-2", cb.execute(() -> "probe-2"));
        assertEquals(CircuitBreaker.State.CLOSED, cb.getState());
    }

    private static void reopensOnHalfOpenFailure() {
        MutableClock clock = new MutableClock(5_000L);
        CircuitBreaker cb = new CircuitBreaker("reopen-cb", 1, 200L, 1, clock);

        assertThrows(RuntimeException.class, () -> cb.execute(() -> {
            throw new RuntimeException("fail");
        }));
        assertEquals(CircuitBreaker.State.OPEN, cb.getState());

        clock.advanceMillis(250L);
        assertEquals(CircuitBreaker.State.HALF_OPEN, cb.getState());

        assertThrows(RuntimeException.class, () -> cb.execute(() -> {
            throw new RuntimeException("probe-fail");
        }));
        assertEquals(CircuitBreaker.State.OPEN, cb.getState());
    }
}
