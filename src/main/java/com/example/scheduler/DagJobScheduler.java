package com.example.scheduler;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * In-memory DAG job scheduler.
 *
 * <p>All executions share one fixed pool of {@code parallelism} threads, so at most
 * {@code parallelism} jobs run at the same time across all executions. Only ready jobs (all
 * dependencies succeeded) are queued, in FIFO order of becoming ready.
 */
public final class DagJobScheduler implements JobScheduler {

    private static final AtomicInteger SCHEDULER_COUNTER = new AtomicInteger();

    private final ThreadPoolExecutor executor;
    private final Set<DagExecution> active = ConcurrentHashMap.newKeySet();
    private final Object lock = new Object();
    private boolean closed; // guarded by lock

    public DagJobScheduler(int parallelism) {
        if (parallelism < 1) {
            throw new IllegalArgumentException("parallelism must be >= 1, was " + parallelism);
        }
        this.executor = new ThreadPoolExecutor(
                parallelism, parallelism, 0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(), namedThreads());
    }

    /**
     * @throws NullPointerException     if {@code jobs} is null
     * @throws IllegalArgumentException if the graph is invalid (see {@link JobGraph#of})
     * @throws IllegalStateException    if the scheduler is closed
     */
    @Override
    public Execution execute(Collection<Job> jobs) {
        JobGraph graph = JobGraph.of(jobs); // calls user code (id/dependsOn), so outside the lock
        DagExecution execution = new DagExecution(graph, executor);
        synchronized (lock) {
            if (closed) {
                throw new IllegalStateException("Scheduler is closed");
            }
            active.add(execution);
        }
        execution.internalCompletion().whenComplete((results, error) -> active.remove(execution));
        execution.start();
        return execution;
    }

    /**
     * Rejects new executions, cancels all unfinished jobs of running executions, and waits until
     * running jobs have returned and the worker threads have exited. A job that ignores both
     * {@link JobContext#isCancelled()} and interruption delays close() until it finishes.
     * Idempotent; every call waits for termination.
     */
    @Override
    public void close() {
        List<DagExecution> toCancel;
        synchronized (lock) {
            closed = true;
            toCancel = new ArrayList<>(active);
        }
        toCancel.forEach(DagExecution::cancelAll);
        executor.shutdown();

        boolean interrupted = false;
        while (true) {
            try {
                if (executor.awaitTermination(1, TimeUnit.MINUTES)) {
                    break;
                }
            } catch (InterruptedException e) {
                // Same policy as ExecutorService.close() in JDK 19+: escalate, keep waiting, restore flag.
                executor.shutdownNow();
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static ThreadFactory namedThreads() {
        int schedulerId = SCHEDULER_COUNTER.incrementAndGet();
        AtomicInteger threadCounter = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable,
                    "dag-scheduler-" + schedulerId + "-worker-" + threadCounter.incrementAndGet());
            thread.setDaemon(false);
            return thread;
        };
    }
}
