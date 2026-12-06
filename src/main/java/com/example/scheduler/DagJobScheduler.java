package com.example.scheduler;

import java.util.Collection;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * In-memory DAG job scheduler. All executions share one pool of {@code parallelism} threads,
 * so at most {@code parallelism} jobs run at the same time across all executions.
 */
public final class DagJobScheduler implements JobScheduler {

    private final Object lock = new Object();
    private final ExecutorService pool;
    private final Set<DagExecution> unfinished = ConcurrentHashMap.newKeySet();
    private boolean closed; // guarded by lock

    public DagJobScheduler(int parallelism) {
        if (parallelism < 1) {
            throw new IllegalArgumentException("parallelism must be at least 1, was " + parallelism);
        }
        pool = Executors.newFixedThreadPool(parallelism);
    }

    /**
     * @throws NullPointerException     if jobs is null
     * @throws IllegalArgumentException if the jobs do not form a valid DAG
     * @throws IllegalStateException    if the scheduler is closed
     */
    @Override
    public Execution execute(Collection<Job> jobs) {
        GraphValidator.validate(jobs);
        DagExecution execution = new DagExecution(jobs, pool);
        synchronized (lock) {
            if (closed) {
                throw new IllegalStateException("scheduler is closed");
            }
            unfinished.add(execution);
        }
        execution.completion().whenComplete((results, error) -> unfinished.remove(execution));
        execution.start();
        return execution;
    }

    /**
     * Rejects new executions, cancels all unfinished jobs and waits until running jobs have
     * returned. A job that ignores both isCancelled() and interrupts delays close() until it ends.
     * Only the first call cancels and shuts down, but every call waits, so no caller returns
     * while jobs are still running.
     */
    @Override
    public void close() {
        boolean firstCall;
        synchronized (lock) {
            firstCall = !closed;
            closed = true;
        }
        if (firstCall) {
            for (DagExecution execution : unfinished) {
                execution.cancelAll();
            }
            pool.shutdown();
        }
        // A later call may get here before the first call has shut the pool down. That is fine:
        // awaitTermination() simply keeps waiting until the pool is shut down and empty.
        try {
            pool.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS); // no time limit
        } catch (InterruptedException e) {
            pool.shutdownNow();                 // interrupt everything once more
            Thread.currentThread().interrupt(); // keep the interrupt for our caller
        }
    }
}
