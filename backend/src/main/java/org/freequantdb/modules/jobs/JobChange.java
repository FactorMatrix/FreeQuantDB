package org.freequantdb.modules.jobs;

import java.util.List;

/** Legal transitions applied atomically in SQLite, including cancellation racing completion. */
public record JobChange(Action action, Double progress, String detail, String result, String error) {
    public enum Action {
        START("running", "queued"),
        PROGRESS(null, "running"),
        COMPLETE("complete", "running"),
        FAIL("failed", "running"),
        CANCEL("cancelled", "queued", "running");

        final String status;
        final List<String> predecessors;

        Action(String status, String... predecessors) {
            this.status = status;
            this.predecessors = List.of(predecessors);
        }
    }

    static JobChange start() { return new JobChange(Action.START, null, null, null, null); }
    static JobChange cancel() { return new JobChange(Action.CANCEL, null, null, null, null); }
    static JobChange complete(String json) { return new JobChange(Action.COMPLETE, 1.0, "completed", json, null); }
    static JobChange failed(String error) { return new JobChange(Action.FAIL, null, null, null, error); }

    static JobChange progress(double fraction, String detail) {
        if (!Double.isFinite(fraction) || fraction < 0 || fraction > 1)
            throw new IllegalArgumentException("Invalid job progress");
        return new JobChange(Action.PROGRESS, fraction, detail, null, null);
    }
}
