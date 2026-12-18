package org.freequantdb.infrastructure.torrent;

/** Token-bucket budget capping outbound DHT operations regardless of torrent count. */
final class DhtBudget {
    static final double DEFAULT_TOKENS_PER_SECOND = 0.2;
    static final double DEFAULT_CAPACITY = 20.0;

    private final double tokensPerSecond;
    private final double capacity;
    private double tokens;
    private double lastRefillSeconds;

    DhtBudget() {
        this(DEFAULT_TOKENS_PER_SECOND, DEFAULT_CAPACITY);
    }

    DhtBudget(double tokensPerSecond, double capacity) {
        if (tokensPerSecond <= 0 || capacity < 1) {
            throw new IllegalArgumentException("DHT budget rate and capacity must be positive");
        }
        this.tokensPerSecond = tokensPerSecond;
        this.capacity = capacity;
        this.tokens = capacity;
        this.lastRefillSeconds = 0.0;
    }

    synchronized boolean tryAcquire(double nowSeconds) {
        refill(nowSeconds);
        if (tokens < 1.0) return false;
        tokens -= 1.0;
        return true;
    }

    synchronized double availableTokens(double nowSeconds) {
        refill(nowSeconds);
        return tokens;
    }

    private void refill(double nowSeconds) {
        if (nowSeconds <= lastRefillSeconds) return;
        double elapsed = nowSeconds - lastRefillSeconds;
        tokens = Math.min(capacity, tokens + elapsed * tokensPerSecond);
        lastRefillSeconds = nowSeconds;
    }
}
