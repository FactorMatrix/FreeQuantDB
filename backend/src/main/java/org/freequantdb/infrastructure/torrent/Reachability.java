package org.freequantdb.infrastructure.torrent;

import com.frostwire.jlibtorrent.Address;

/** Tracks whether peers can reach this session directly so NAT'd seeds avoid DHT pollution. */
final class Reachability {
    enum Mode {
        OVERLAY,
        PROBING,
        REACHABLE,
        NAT
    }

    private final NetworkProfile profile;
    private Mode mode;
    private boolean incomingEnabled;
    private int externalPort;
    private boolean portmapFailed;
    private int incomingConnections;
    private String externalIp;
    private double probeDeadline;

    Reachability(boolean overlay, NetworkProfile profile, boolean incomingEnabled, double now, double probeSeconds) {
        this.profile = profile;
        this.incomingEnabled = incomingEnabled;
        if (overlay || profile == NetworkProfile.OVERLAY) {
            this.mode = Mode.OVERLAY;
        } else if (!incomingEnabled) {
            this.mode = Mode.NAT;
        } else if (profile.optimisticReachable()) {
            this.mode = Mode.REACHABLE;
        } else {
            this.mode = Mode.PROBING;
            this.probeDeadline = now + Math.max(0.0, probeSeconds);
        }
    }

    boolean onPortmap(int externalPort) {
        if (mode == Mode.OVERLAY || externalPort <= 0) return false;
        this.externalPort = externalPort;
        return promoteReachable();
    }

    boolean onPortmapError(double now) {
        if (mode == Mode.OVERLAY) return false;
        this.portmapFailed = true;
        return evaluate(now);
    }

    boolean onIncomingConnection() {
        if (mode == Mode.OVERLAY) return false;
        incomingConnections++;
        return promoteReachable();
    }

    void onExternalIp(Address address) {
        if (address == null || address.isUnspecified() || address.isLoopback() || address.isMulticast()) return;
        externalIp = address.toString();
    }

    boolean onInboundSettingsChanged(boolean enabled, double now) {
        this.incomingEnabled = enabled;
        if (mode == Mode.OVERLAY) return false;
        if (!enabled && mode != Mode.NAT) {
            mode = Mode.NAT;
            return true;
        }
        if (enabled && mode == Mode.NAT && (externalPort > 0 || incomingConnections > 0)) {
            mode = Mode.REACHABLE;
            return true;
        }
        return evaluate(now);
    }

    boolean evaluate(double now) {
        if (mode != Mode.PROBING) return false;
        if (!incomingEnabled) {
            mode = Mode.NAT;
            return true;
        }
        if (externalPort > 0 || incomingConnections > 0) {
            mode = Mode.REACHABLE;
            return true;
        }
        if (!profile.optimisticReachable() && now >= probeDeadline) {
            mode = Mode.NAT;
            return true;
        }
        return false;
    }

    private boolean promoteReachable() {
        if (!incomingEnabled || mode == Mode.REACHABLE || mode == Mode.OVERLAY) return false;
        mode = Mode.REACHABLE;
        return true;
    }

    Mode mode() { return mode; }
    boolean allowsSupplyAnnounce() { return mode == Mode.PROBING || mode == Mode.REACHABLE; }
    boolean shouldPollDemand() { return mode == Mode.NAT; }
    int externalPort() { return externalPort; }
    String externalIp() { return externalIp; }
    boolean portmapFailed() { return portmapFailed; }
    int incomingConnections() { return incomingConnections; }
}
