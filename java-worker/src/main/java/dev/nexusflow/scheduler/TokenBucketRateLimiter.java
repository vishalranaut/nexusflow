package dev.nexusflow.scheduler;

/**
 * Thread-safe token bucket rate limiter with smooth nanosecond-precision refilling.
 */
public final class TokenBucketRateLimiter {

    private final double capacity;
    private final double refillTokensPerNanos;
    private double availableTokens;
    private long lastRefillNanos;

    public TokenBucketRateLimiter(double capacity, double tokensPerSecond) {
        if (capacity <= 0.0) {
            throw new IllegalArgumentException("capacity must be positive: " + capacity);
        }
        if (tokensPerSecond <= 0.0) {
            throw new IllegalArgumentException("tokensPerSecond must be positive: " + tokensPerSecond);
        }
        this.capacity = capacity;
        this.refillTokensPerNanos = tokensPerSecond / 1_000_000_000.0;
        this.availableTokens = capacity;
        this.lastRefillNanos = System.nanoTime();
    }

    public boolean tryAcquire() {
        return tryAcquire(1);
    }

    public synchronized boolean tryAcquire(int permits) {
        if (permits <= 0) {
            throw new IllegalArgumentException("permits must be positive: " + permits);
        }
        refill();
        if (availableTokens >= permits) {
            availableTokens -= permits;
            return true;
        }
        return false;
    }

    public void acquire() throws InterruptedException {
        acquire(1);
    }

    public void acquire(int permits) throws InterruptedException {
        if (permits <= 0) {
            throw new IllegalArgumentException("permits must be positive: " + permits);
        }
        while (true) {
            long waitNanos;
            synchronized (this) {
                refill();
                if (availableTokens >= permits) {
                    availableTokens -= permits;
                    return;
                }
                double missing = permits - availableTokens;
                waitNanos = Math.max(100_000L, (long) Math.ceil(missing / refillTokensPerNanos));
            }
            long millis = waitNanos / 1_000_000L;
            int nanos = (int) (waitNanos % 1_000_000L);
            Thread.sleep(millis, nanos);
        }
    }

    public synchronized double availableTokens() {
        refill();
        return availableTokens;
    }

    public double getCapacity() {
        return capacity;
    }

    private void refill() {
        long now = System.nanoTime();
        long elapsed = now - lastRefillNanos;
        if (elapsed > 0) {
            double added = elapsed * refillTokensPerNanos;
            availableTokens = Math.min(capacity, availableTokens + added);
            lastRefillNanos = now;
        }
    }
}
