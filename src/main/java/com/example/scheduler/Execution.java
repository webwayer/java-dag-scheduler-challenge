package com.example.scheduler;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

/** Handle to one running graph, returned by {@link JobScheduler#execute}. */
public interface Execution {
    /** Completes with one result per job once every job has reached a terminal status. */
    CompletableFuture<Map<String, JobResult>> completion();

    JobStatus status(String jobId);

    boolean cancel(String jobId);

    void cancelAll();
}
