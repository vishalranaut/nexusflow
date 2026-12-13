package dev.nexusflow.scheduler;

import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Predicate;

/**
 * Configurable retry policy with exponential backoff and optional jitter.
 */
public final class RetryPolicy {

    private final int maxAttempts;
    private final long initialDelayMs;
    private final long maxDelayMs;
    private final double multiplier;
    private final double jitterFactor;
    private final Predicate<Throwable> retryablePredicate;

    private RetryPolicy(Builder builder) {
        this.maxAttempts = Math.max(1, builder.maxAttempts);
        this.initialDelayMs = Math.max(0L, builder.initialDelayMs);
        this.maxDelayMs = Math.max(this.initialDelayMs, builder.maxDelayMs);
        this.multiplier = Math.max(1.0, builder.multiplier);
        this.jitterFactor = Math.max(0.0, Math.min(1.0, builder.jitterFactor));
        this.retryablePredicate = builder.retryablePredicate != null
                ? builder.retryablePredicate
                : t -> !(t instanceof InterruptedException);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static RetryPolicy noRetry() {
        return builder().maxAttempts(1).initialDelayMs(0L).build();
    }

    public static RetryPolicy exponential(int maxAttempts, long initialDelayMs, long maxDelayMs) {
        return builder()
                .maxAttempts(maxAttempts)
                .initialDelayMs(initialDelayMs)
                .maxDelayMs(maxDelayMs)
                .multiplier(2.0)
                .jitterFactor(0.2)
                .build();
    }

    public static RetryPolicy fixed(int maxAttempts, long delayMs) {
        return builder()
                .maxAttempts(maxAttempts)
                .initialDelayMs(delayMs)
                .maxDelayMs(delayMs)
                .multiplier(1.0)
                .jitterFactor(0.0)
                .build();
    }

    /**
     * Computes delay in milliseconds for a given 1-based failed attempt index.
     */
    public long computeDelayMs(int attempt) {
        if (attempt <= 0 || initialDelayMs == 0L) {
            return 0L;
        }
        double raw = initialDelayMs * Math.pow(multiplier, attempt - 1);
        long capped = Math.min(maxDelayMs, Math.round(raw));
        if (jitterFactor <= 0.0 || capped == 0L) {
            return capped;
        }
        double delta = capped * jitterFactor;
        double min = Math.max(0.0, capped - delta);
        double max = capped + delta;
        return Math.round(ThreadLocalRandom.current().nextDouble(min, max));
    }

    public <T> T execute(Callable<T> action) throws Exception {
        Objects.requireNonNull(action, "action must not be null");
        Exception lastException = null;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                return action.call();
            } catch (Exception ex) {
                lastException = ex;
                if (attempt >= maxAttempts || !retryablePredicate.test(ex)) {
                    throw ex;
                }
                long delayMs = computeDelayMs(attempt);
                if (delayMs > 0L) {
                    Thread.sleep(delayMs);
                }
            }
        }
        throw lastException;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    public long getInitialDelayMs() {
        return initialDelayMs;
    }

    public long getMaxDelayMs() {
        return maxDelayMs;
    }

    public double getMultiplier() {
        return multiplier;
    }

    public double getJitterFactor() {
        return jitterFactor;
    }

    public static final class Builder {
        private int maxAttempts = 3;
        private long initialDelayMs = 100L;
        private long maxDelayMs = 10_000L;
        private double multiplier = 2.0;
        private double jitterFactor = 0.2;
        private Predicate<Throwable> retryablePredicate;

        private Builder() {
        }

        public Builder maxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
            return this;
        }

        public Builder initialDelayMs(long initialDelayMs) {
            this.initialDelayMs = initialDelayMs;
            return this;
        }

        public Builder maxDelayMs(long maxDelayMs) {
            this.maxDelayMs = maxDelayMs;
            return this;
        }

        public Builder multiplier(double multiplier) {
            this.multiplier = multiplier;
            return this;
        }

        public Builder jitterFactor(double jitterFactor) {
            this.jitterFactor = jitterFactor;
            return this;
        }

        public Builder retryIf(Predicate<Throwable> predicate) {
            this.retryablePredicate = predicate;
            return this;
        }

        public RetryPolicy build() {
            return new RetryPolicy(this);
        }
    }
}
