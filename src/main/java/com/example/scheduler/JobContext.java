package com.example.scheduler;

/** Handed to {@link Job#run(JobContext)}; gives access to dependency results and the cancellation flag. */
public interface JobContext {
    /**
     * Result of a direct dependency.
     *
     * @throws IllegalArgumentException for any id that is not a direct dependency of this job
     */
    Object resultOf(String jobId);

    /** True after this job is cancelled; long-running jobs should check it. */
    boolean isCancelled();
}
