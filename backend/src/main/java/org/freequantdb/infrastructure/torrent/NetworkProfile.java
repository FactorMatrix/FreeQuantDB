package org.freequantdb.infrastructure.torrent;

import java.util.Locale;

/** Preset network resource budgets keeping home, server, and overlay nodes predictable. */
enum NetworkProfile {
    HOME("home", 50, 8_000, 32, 16, 64, 5, 0.2, 20.0, 64, false, 45.0),
    SERVER("server", 200, 32_000, 128, 32, 256, 15, 1.0, 20.0, 128, true, 0.0),
    OVERLAY("overlay", 50, 0, 32, 16, 64, 5, 0.0, 1.0, 0, false, 0.0);

    private final String id;
    private final int defaultConnectionsLimit;
    private final int dhtUploadRateLimit;
    private final int activeSeeds;
    private final int maxActiveDownloads;
    private final int activeLimit;
    private final int connectionSpeed;
    private final double dhtBudgetRate;
    private final double dhtBudgetCapacity;
    private final int defaultHotSetSize;
    private final boolean optimisticReachable;
    private final double probeSeconds;

    NetworkProfile(String id, int defaultConnectionsLimit, int dhtUploadRateLimit, int activeSeeds,
                   int maxActiveDownloads, int activeLimit, int connectionSpeed,
                   double dhtBudgetRate, double dhtBudgetCapacity, int defaultHotSetSize,
                   boolean optimisticReachable, double probeSeconds) {
        this.id = id;
        this.defaultConnectionsLimit = defaultConnectionsLimit;
        this.dhtUploadRateLimit = dhtUploadRateLimit;
        this.activeSeeds = activeSeeds;
        this.maxActiveDownloads = maxActiveDownloads;
        this.activeLimit = activeLimit;
        this.connectionSpeed = connectionSpeed;
        this.dhtBudgetRate = dhtBudgetRate;
        this.dhtBudgetCapacity = dhtBudgetCapacity;
        this.defaultHotSetSize = defaultHotSetSize;
        this.optimisticReachable = optimisticReachable;
        this.probeSeconds = probeSeconds;
    }

    static NetworkProfile parse(String raw) {
        if (raw == null || raw.isBlank()) return HOME;
        return switch (raw.trim().toLowerCase(Locale.ROOT)) {
            case "home" -> HOME;
            case "server" -> SERVER;
            case "overlay" -> OVERLAY;
            default -> throw new IllegalArgumentException("Unknown network_profile: " + raw);
        };
    }

    String id() { return id; }
    int effectiveConnectionsLimit(int configured) {
        return this == SERVER && configured <= HOME.defaultConnectionsLimit ? defaultConnectionsLimit : configured;
    }
    int dhtUploadRateLimit() { return dhtUploadRateLimit; }
    int activeSeeds() { return activeSeeds; }
    int activeDownloads(int connectionsLimit) {
        return Math.max(4, Math.min(maxActiveDownloads, Math.max(4, connectionsLimit / 4)));
    }
    int activeLimit() { return activeLimit; }
    int connectionSpeed() { return connectionSpeed; }
    double dhtBudgetRate() { return dhtBudgetRate; }
    double dhtBudgetCapacity() { return dhtBudgetCapacity; }
    int defaultHotSetSize() { return defaultHotSetSize; }
    boolean optimisticReachable() { return optimisticReachable; }
    double probeSeconds() { return probeSeconds; }
}
