package org.freequantdb.modules.jobs;

import org.freequantdb.infrastructure.sqlite.WorkerRoot;

/** Execution context supplied to registered {@link JobHandler} implementations. */
public record JobContext(String jobId, WorkerRoot root, String database) {}
