package com.example.scheduler;

/**
 * Final outcome of one job.
 *
 * @param value result of {@link Job#run} for SUCCEEDED jobs, otherwise null
 * @param error exception thrown by {@link Job#run} for FAILED jobs, otherwise null
 */
public record JobResult(String jobId, JobStatus status, Object value, Throwable error) {}
