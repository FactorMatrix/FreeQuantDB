package org.freequantdb.security;

import org.springframework.stereotype.Component;

/** Serialize listener retirement with request admission. Never hold this monitor during I/O. */
@Component
public final class RequestAdmission {
    private int active;
    private boolean checking;
    private boolean stopping = true;

    public synchronized void open() {
        if (active != 0) throw new IllegalStateException("Previous listener still draining");
        checking = stopping = false;
    }

    public synchronized boolean enter() {
        if (checking || stopping) return false;
        active++;
        return true;
    }

    public synchronized void leave() {
        active--;
        notifyAll();
    }

    /** Reserve retirement only when idle or when the release command itself is the sole request. */
    public synchronized boolean reserve(int allowed) {
        if (checking || stopping || active != allowed) return false;
        checking = true;
        return true;
    }

    public synchronized void finish(boolean stop) {
        stopping |= stop;
        checking = false;
    }

    public synchronized void drain() {
        stopping = true;
        long deadline = System.nanoTime() + 4_000_000_000L;
        while (active > 0) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) break;
            try { wait(Math.max(1,remaining / 1_000_000)); }
            catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }
}
