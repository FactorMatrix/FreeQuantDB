package org.freequantdb.modules.jobs;

import org.freequantdb.infrastructure.sqlite.WorkerRoot;

/** Execution context supplied to registered {@link JobHandler} implementations. */
public record JobContext(String jobId, WorkerRoot root, String database, ProgressReporter reporter) {
    @FunctionalInterface
    public interface ProgressReporter {
        void report(double fraction, String detail);
    }

    public JobContext(String jobId, WorkerRoot root, String database) {
        this(jobId, root, database, (fraction, detail) -> {});
    }

    public void report(double fraction, String detail) {
        if (reporter != null) reporter.report(fraction, detail);
    }
}
