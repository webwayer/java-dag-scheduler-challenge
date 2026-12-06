package com.example.scheduler;

import static com.example.scheduler.JobStatus.CANCELLED;
import static com.example.scheduler.JobStatus.FAILED;
import static com.example.scheduler.JobStatus.PENDING;
import static com.example.scheduler.JobStatus.RUNNING;
import static com.example.scheduler.JobStatus.SKIPPED;
import static com.example.scheduler.JobStatus.SUCCEEDED;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * One run of a job graph (one call to {@link JobScheduler#execute}).
 *
 * <p>Three rules keep it simple:
 * <ol>
 *   <li>A job is given to the thread pool only when all its dependencies have SUCCEEDED,
 *       so pool threads never wait for other jobs.</li>
 *   <li>Job state is read and changed only while holding {@link #lock}.</li>
 *   <li>Job code ({@code run}) and completion callbacks never run while holding the lock.</li>
 * </ol>
 */
final class DagExecution implements Execution {

    private final Object lock = new Object();
    private final Executor pool;
    /** Filled in the constructor, only read afterwards. Keeps input order. */
    private final Map<String, Node> nodes = new LinkedHashMap<>();
    private final CompletableFuture<Map<String, JobResult>> completion = new CompletableFuture<>();
    private int finishedCount; // guarded by lock: jobs that are in a final status

    /** Expects jobs that {@link GraphValidator} has already accepted. */
    DagExecution(Collection<Job> jobs, Executor pool) {
        this.pool = pool;
        for (Job job : jobs) {
            nodes.put(job.id(), new Node(job));
        }
        for (Node node : nodes.values()) {
            for (String depId : node.dependsOn) {
                nodes.get(depId).dependents.add(node);
            }
        }
    }

    /** Sends the jobs without dependencies to the pool. Not done in the constructor on purpose. */
    void start() {
        synchronized (lock) {
            for (Node node : nodes.values()) {
                if (node.dependsOn.isEmpty() && node.status == PENDING) {
                    submit(node);
                }
            }
        }
        completeIfDone(); // an empty graph is done right away
    }

    @Override
    public CompletableFuture<Map<String, JobResult>> completion() {
        // A copy, so a caller cannot complete or cancel our own future.
        return completion.copy();
    }

    @Override
    public JobStatus status(String jobId) {
        Node node = getNode(jobId);
        synchronized (lock) {
            return node.status;
        }
    }

    /**
     * PENDING job: becomes CANCELLED now, jobs below it become SKIPPED.
     * RUNNING job: isCancelled() turns true and its thread is interrupted; it becomes
     * CANCELLED when run() returns. Finished job: nothing happens.
     *
     * @return true if this call cancelled the job (or asked it to stop)
     */
    @Override
    public boolean cancel(String jobId) {
        Node node = getNode(jobId);
        boolean cancelled = false;
        synchronized (lock) {
            if (node.status == PENDING) {
                finish(node, CANCELLED, null, null);
                cancelled = true;
            } else if (node.status == RUNNING) {
                cancelled = askToStop(node);
            }
        }
        completeIfDone();
        return cancelled;
    }

    /** Every job that has not finished yet ends up CANCELLED. */
    @Override
    public void cancelAll() {
        synchronized (lock) {
            for (Node node : nodes.values()) {
                if (node.status == PENDING) {
                    node.status = CANCELLED; // directly, without SKIPPED: every job is cancelled
                    finishedCount++;
                } else if (node.status == RUNNING) {
                    askToStop(node);
                }
            }
        }
        completeIfDone();
    }

    /** Runs in a pool thread. */
    private void runJob(Node node) {
        synchronized (lock) {
            if (node.status != PENDING) {
                return; // cancelled while waiting in the pool's queue
            }
            node.status = RUNNING;
            node.runner = Thread.currentThread();
        }

        Object value = null;
        Throwable error = null;
        try {
            value = node.job.run(node); // the node is also this job's JobContext
        } catch (Throwable t) {         // Errors too, otherwise the job would stay RUNNING forever
            error = t;
        }

        synchronized (lock) {
            node.runner = null; // from now on cancel() will not interrupt this thread
            if (node.cancelRequested) {
                finish(node, CANCELLED, null, null);
            } else if (error != null) {
                finish(node, FAILED, null, error);
            } else {
                finish(node, SUCCEEDED, value, null);
            }
        }
        // cancel() may have interrupted us after run() returned. Clear the flag,
        // so it does not hit the next job that runs on this pool thread.
        Thread.interrupted();
        completeIfDone();
    }

    /** Call with the lock held. Records a final status and updates the jobs below. */
    private void finish(Node node, JobStatus status, Object value, Throwable error) {
        node.status = status;
        node.value = value;
        node.error = error;
        finishedCount++;

        if (status == SUCCEEDED) {
            for (Node child : node.dependents) {
                child.remainingDeps--;
                if (child.remainingDeps == 0 && child.status == PENDING) {
                    submit(child);
                }
            }
        } else {
            skipEverythingBelow(node);
        }
    }

    /** Call with the lock held. A loop, not recursion, so long chains cannot overflow the stack. */
    private void skipEverythingBelow(Node node) {
        Deque<Node> toVisit = new ArrayDeque<>(node.dependents);
        while (!toVisit.isEmpty()) {
            Node child = toVisit.poll();
            if (child.status == PENDING) { // skip each job once; never touch CANCELLED ones
                child.status = SKIPPED;
                finishedCount++;
                toVisit.addAll(child.dependents);
            }
        }
    }

    /** Call with the lock held, for a RUNNING job. */
    private boolean askToStop(Node node) {
        if (node.cancelRequested) {
            return false; // already asked
        }
        node.cancelRequested = true; // isCancelled() now returns true
        node.runner.interrupt();     // wakes the job up if it sleeps or waits
        return true;
    }

    /**
     * Call with the lock held. Only puts the task in the pool's queue (unbounded), so it never
     * blocks. The pool is never shut down while a job can still become ready: close() first
     * cancels every job.
     */
    private void submit(Node node) {
        pool.execute(() -> runJob(node));
    }

    /** Completes the future once every job is in a final status. */
    private void completeIfDone() {
        Map<String, JobResult> results = new LinkedHashMap<>();
        synchronized (lock) {
            if (finishedCount < nodes.size()) {
                return;
            }
            for (Node node : nodes.values()) {
                results.put(node.id, new JobResult(node.id, node.status, node.value, node.error));
            }
        }
        // Outside the lock, because callbacks attached to the future run on this thread.
        // complete() only works the first time; later calls do nothing.
        completion.complete(Collections.unmodifiableMap(results));
    }

    private Node getNode(String jobId) {
        Node node = nodes.get(jobId);
        if (node == null) {
            throw new IllegalArgumentException("unknown job id: " + jobId);
        }
        return node;
    }

    /** State of one job. It is also the JobContext handed to Job.run(). */
    private class Node implements JobContext {
        final Job job;
        final String id;
        final Set<String> dependsOn;
        final List<Node> dependents = new ArrayList<>(); // jobs that depend on this one

        // Guarded by lock:
        int remainingDeps;          // dependencies that have not succeeded yet
        JobStatus status = PENDING;
        Object value;               // result, if SUCCEEDED
        Throwable error;            // exception, if FAILED
        Thread runner;              // the thread inside run(), otherwise null

        // Written under the lock, but the job reads it without the lock, hence volatile.
        volatile boolean cancelRequested;

        Node(Job job) {
            this.job = job;
            this.id = job.id();
            this.dependsOn = new HashSet<>(job.dependsOn());
            this.remainingDeps = dependsOn.size();
        }

        @Override
        public Object resultOf(String jobId) {
            if (!dependsOn.contains(jobId)) {
                throw new IllegalArgumentException(jobId + " is not a direct dependency of " + id);
            }
            synchronized (lock) {
                return nodes.get(jobId).value;
            }
        }

        @Override
        public boolean isCancelled() {
            return cancelRequested;
        }
    }
}
