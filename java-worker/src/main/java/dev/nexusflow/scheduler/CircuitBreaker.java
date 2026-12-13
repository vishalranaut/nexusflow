package dev.nexusflow.scheduler;

import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.Callable;

/**
 * Thread-safe Circuit Breaker implementing CLOSED, OPEN, and HALF_OPEN states
 * with configurable failure threshold, open-state cooldown, and half-open probe limit.
 */
public final class CircuitBreaker {

    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    public static final class CircuitOpenException extends RuntimeException {
        public CircuitOpenException(String message) {
            super(message);
        }
    }

    public record Metrics(
            String name,
            State state,
            int consecutiveFailures,
            int halfOpenSuccesses,
            long totalCalls,
            long totalFailures,
            long totalRejected,
            long openedAtMillis) {
    }

    private final String name;
    private final int failureThreshold;
    private final long openDurationMs;
    private final int halfOpenMaxSuccesses;
    private final Clock clock;

    private State state = State.CLOSED;
    private int consecutiveFailures = 0;
    private int halfOpenSuccesses = 0;
    private int halfOpenInFlight = 0;
    private long openedAtMillis = 0L;
    private long totalCalls = 0L;
    private long totalFailures = 0L;
    private long totalRejected = 0L;

    public CircuitBreaker(String name, int failureThreshold, long openDurationMs, int halfOpenMaxSuccesses) {
        this(name, failureThreshold, openDurationMs, halfOpenMaxSuccesses, Clock.systemUTC());
    }

    public CircuitBreaker(
            String name,
            int failureThreshold,
            long openDurationMs,
            int halfOpenMaxSuccesses,
            Clock clock) {
        if (failureThreshold <= 0) {
            throw new IllegalArgumentException("failureThreshold must be positive");
        }
        if (openDurationMs < 0) {
            throw new IllegalArgumentException("openDurationMs must be non-negative");
        }
        if (halfOpenMaxSuccesses <= 0) {
            throw new IllegalArgumentException("halfOpenMaxSuccesses must be positive");
        }
        this.name = Objects.requireNonNull(name, "name must not be null");
        this.failureThreshold = failureThreshold;
        this.openDurationMs = openDurationMs;
        this.halfOpenMaxSuccesses = halfOpenMaxSuccesses;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public synchronized boolean allowRequest() {
        long now = clock.millis();
        if (state == State.OPEN) {
            if (now - openedAtMillis >= openDurationMs) {
                state = State.HALF_OPEN;
                halfOpenSuccesses = 0;
                halfOpenInFlight = 0;
            } else {
                totalRejected++;
                return false;
            }
        }
        if (state == State.HALF_OPEN) {
            if (halfOpenInFlight >= halfOpenMaxSuccesses) {
                totalRejected++;
                return false;
            }
            halfOpenInFlight++;
            totalCalls++;
            return true;
        }
        totalCalls++;
        return true;
    }

    public synchronized void recordSuccess() {
        if (state == State.HALF_OPEN) {
            halfOpenInFlight = Math.max(0, halfOpenInFlight - 1);
            halfOpenSuccesses++;
            if (halfOpenSuccesses >= halfOpenMaxSuccesses) {
                state = State.CLOSED;
                consecutiveFailures = 0;
                halfOpenSuccesses = 0;
                halfOpenInFlight = 0;
            }
        } else if (state == State.CLOSED) {
            consecutiveFailures = 0;
        }
    }

    public synchronized void recordFailure() {
        totalFailures++;
        if (state == State.HALF_OPEN) {
            halfOpenInFlight = Math.max(0, halfOpenInFlight - 1);
            tripOpen();
            return;
        }
        if (state == State.CLOSED) {
            consecutiveFailures++;
            if (consecutiveFailures >= failureThreshold) {
                tripOpen();
            }
        }
    }

    private void tripOpen() {
        state = State.OPEN;
        openedAtMillis = clock.millis();
        halfOpenSuccesses = 0;
        halfOpenInFlight = 0;
    }

    public <T> T execute(Callable<T> action) throws Exception {
        Objects.requireNonNull(action, "action must not be null");
        if (!allowRequest()) {
            throw new CircuitOpenException("CircuitBreaker '" + name + "' is OPEN");
        }
        try {
            T result = action.call();
            recordSuccess();
            return result;
        } catch (Exception | Error ex) {
            recordFailure();
            throw ex;
        }
    }

    public synchronized State getState() {
        if (state == State.OPEN && (clock.millis() - openedAtMillis >= openDurationMs)) {
            state = State.HALF_OPEN;
            halfOpenSuccesses = 0;
            halfOpenInFlight = 0;
        }
        return state;
    }

    public synchronized void reset() {
        state = State.CLOSED;
        consecutiveFailures = 0;
        halfOpenSuccesses = 0;
        halfOpenInFlight = 0;
        openedAtMillis = 0L;
    }

    public synchronized Metrics getMetrics() {
        State current = getState();
        return new Metrics(
                name,
                current,
                consecutiveFailures,
                halfOpenSuccesses,
                totalCalls,
                totalFailures,
                totalRejected,
                openedAtMillis);
    }

    public String getName() {
        return name;
    }
}
