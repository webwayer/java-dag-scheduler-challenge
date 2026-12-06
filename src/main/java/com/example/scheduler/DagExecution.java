package com.example.scheduler;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

/**
 * One run of a job graph.
 *
 * <p><b>Concurrency model.</b> All mutable per-job state is guarded by a single {@link #lock}.
 * {@link Job#run} itself always executes <em>outside</em> the lock, and so does completing the
 * {@link #completion} future (its callbacks run on the completing thread) and submitting work to
 * the executor. A job is handed to the executor only once all of its dependencies have succeeded,
 * so pool threads never block waiting for other jobs.
 *
 * <p><b>Status transitions.</b>
 * <pre>
 *   PENDING -> RUNNING -> SUCCEEDED | FAILED | CANCELLED
 *   PENDING -> CANCELLED   (cancel() before the job started)
 *   PENDING -> SKIPPED     (some transitive dependency did not succeed)
 * </pre>
 * A dependent can only be PENDING while any of its dependencies is unfinished, because RUNNING
 * requires all dependencies to be SUCCEEDED, which is final.
 */
final class DagExecution implements Execution {

    private final Object lock = new Object();
    private final Executor executor;
    /** Input order; the map and node wiring are immutable after construction. */
    private final Map<String, Node> nodes;
    private final CompletableFuture<Map<String, JobResult>> completion = new CompletableFuture<>();

    // Guarded by lock.
    private int finishedCount;
    private boolean completionFired;

    DagExecution(JobGraph graph, Executor executor) {
        this.executor = executor;
        Map<String, Node> byId = new LinkedHashMap<>();
        for (String id : graph.ids()) {
            byId.put(id, new Node(id, graph.job(id), graph.dependenciesOf(id)));
        }
        for (Node node : byId.values()) {
            for (String dependent : graph.dependentsOf(node.id)) {
                node.dependents.add(byId.get(dependent));
            }
        }
        this.nodes = Collections.unmodifiableMap(byId);
    }

    /** Submits all jobs without dependencies. Separate from the constructor so {@code this} doesn't escape early. */
    void start() {
        List<Node> roots = new ArrayList<>();
        Map<String, JobResult> result;
        synchronized (lock) {
            for (Node node : nodes.values()) {
                if (node.remainingDependencies == 0 && node.status == JobStatus.PENDING) {
                    roots.add(node);
                }
            }
            result = resultsIfDoneLocked(); // empty graph, or everything was cancelled before start
        }
        submitAll(roots);
        fire(result);
    }

    /** The internal future; the scheduler uses it for bookkeeping. Never handed to users. */
    CompletableFuture<Map<String, JobResult>> internalCompletion() {
        return completion;
    }

    /**
     * Returns a new dependent copy on each call, so callers cannot complete or cancel the internal
     * future (and so cannot corrupt the execution or what other callers observe).
     */
    @Override
    public CompletableFuture<Map<String, JobResult>> completion() {
        return completion.copy();
    }

    @Override
    public JobStatus status(String jobId) {
        Node node = requireNode(jobId);
        synchronized (lock) {
            return node.status;
        }
    }

    /**
     * Cancels one job.
     * <ul>
     *   <li>PENDING: becomes CANCELLED immediately; its transitive dependents become SKIPPED.</li>
     *   <li>RUNNING: {@link JobContext#isCancelled()} turns true and the worker thread is
     *       interrupted. The job stays RUNNING until {@code run} returns, then becomes CANCELLED
     *       whatever it returned or threw.</li>
     *   <li>Already finished, or cancellation already requested: no effect.</li>
     * </ul>
     *
     * @return true if this call cancelled the job or requested its cancellation
     * @throws IllegalArgumentException if the id is not part of this execution
     */
    @Override
    public boolean cancel(String jobId) {
        Node node = requireNode(jobId);
        Map<String, JobResult> result;
        synchronized (lock) {
            switch (node.status) {
                case PENDING -> {
                    finishLocked(node, JobStatus.CANCELLED, null, null, new ArrayList<>());
                    result = resultsIfDoneLocked();
                }
                case RUNNING -> {
                    return requestCancelLocked(node);
                }
                default -> {
                    return false;
                }
            }
        }
        fire(result);
        return true;
    }

    /** Every job that has not finished yet ends up CANCELLED (none become SKIPPED). */
    @Override
    public void cancelAll() {
        Map<String, JobResult> result;
        synchronized (lock) {
            // Two passes, so the outcome doesn't depend on iteration order: first cancel every
            // PENDING job directly (no SKIPPED propagation needed - all of them are cancelled)...
            for (Node node : nodes.values()) {
                if (node.status == JobStatus.PENDING) {
                    node.status = JobStatus.CANCELLED;
                    finishedCount++;
                }
            }
            // ...then ask running jobs to stop. They finish as CANCELLED when run() returns.
            for (Node node : nodes.values()) {
                if (node.status == JobStatus.RUNNING) {
                    requestCancelLocked(node);
                }
            }
            result = resultsIfDoneLocked();
        }
        fire(result);
    }

    // ---------------------------------------------------------------- worker side

    private void runJob(Node node) {
        JobContext ctx;
        synchronized (lock) {
            if (node.status != JobStatus.PENDING) {
                return; // cancelled while waiting in the executor queue
            }
            node.status = JobStatus.RUNNING;
            node.runner = Thread.currentThread();
            Map<String, Object> dependencyResults = new HashMap<>(); // HashMap: null results are allowed
            for (String dep : node.dependencies) {
                dependencyResults.put(dep, nodes.get(dep).value);
            }
            ctx = new Context(node, dependencyResults);
        }

        Object value = null;
        Throwable error = null;
        try {
            value = node.job.run(ctx);
        } catch (Throwable t) { // also Errors: otherwise the job would stay RUNNING forever
            error = t;
        }

        List<Node> ready = new ArrayList<>();
        Map<String, JobResult> result;
        synchronized (lock) {
            node.runner = null; // from here on cancel() will not interrupt this thread
            if (node.cancelRequested) {
                finishLocked(node, JobStatus.CANCELLED, null, null, ready);
            } else if (error != null) {
                finishLocked(node, JobStatus.FAILED, null, error, ready);
            } else {
                finishLocked(node, JobStatus.SUCCEEDED, value, null, ready);
            }
            result = resultsIfDoneLocked();
        }
        // cancel() may have interrupted us after run() returned but before we took the lock.
        // Clear the flag so it cannot leak into the next job executed on this pool thread.
        Thread.interrupted();

        submitAll(ready);
        fire(result);
    }

    private void submitAll(List<Node> ready) {
        for (Node node : ready) {
            try {
                executor.execute(() -> runJob(node));
            } catch (RejectedExecutionException e) {
                // Scheduler is shutting down. close() cancels executions first, so this is only a safety net.
                Map<String, JobResult> result;
                synchronized (lock) {
                    if (node.status != JobStatus.PENDING) {
                        continue;
                    }
                    finishLocked(node, JobStatus.CANCELLED, null, null, new ArrayList<>());
                    result = resultsIfDoneLocked();
                }
                fire(result);
            }
        }
    }

    // ---------------------------------------------------------------- state transitions (lock held)

    /**
     * Records a terminal status. On success, collects dependents that became ready into
     * {@code readyOut} (to be submitted after the lock is released); otherwise skips all transitive
     * PENDING dependents.
     */
    private void finishLocked(Node node, JobStatus status, Object value, Throwable error, List<Node> readyOut) {
        node.status = status;
        node.value = value;
        node.error = error;
        finishedCount++;

        if (status == JobStatus.SUCCEEDED) {
            for (Node dependent : node.dependents) {
                dependent.remainingDependencies--;
                if (dependent.remainingDependencies == 0 && dependent.status == JobStatus.PENDING) {
                    readyOut.add(dependent);
                }
            }
        } else {
            skipDependentsLocked(node);
        }
    }

    /** Iterative BFS, so long chains cannot overflow the stack. */
    private void skipDependentsLocked(Node failed) {
        Deque<Node> queue = new ArrayDeque<>(failed.dependents);
        while (!queue.isEmpty()) {
            Node node = queue.poll();
            if (node.status == JobStatus.PENDING) { // already-SKIPPED nodes were expanded before
                node.status = JobStatus.SKIPPED;
                finishedCount++;
                queue.addAll(node.dependents);
            }
        }
    }

    private boolean requestCancelLocked(Node node) {
        if (node.cancelRequested) {
            return false;
        }
        node.cancelRequested = true;
        // Under the lock, and runner != null, so the thread is still inside this job's run().
        node.runner.interrupt();
        return true;
    }

    /** Builds the final result map exactly once, when every job is terminal; otherwise null. */
    private Map<String, JobResult> resultsIfDoneLocked() {
        if (completionFired || finishedCount < nodes.size()) {
            return null;
        }
        completionFired = true;
        Map<String, JobResult> results = new LinkedHashMap<>();
        for (Node node : nodes.values()) {
            results.put(node.id, new JobResult(node.id, node.status, node.value, node.error));
        }
        return Collections.unmodifiableMap(results);
    }

    /** Completes the future outside the lock: dependent stages run synchronously on this thread. */
    private void fire(Map<String, JobResult> result) {
        if (result != null) {
            completion.complete(result);
        }
    }

    private Node requireNode(String jobId) {
        Node node = nodes.get(jobId);
        if (node == null) {
            throw new IllegalArgumentException("Unknown job id '" + jobId + "'");
        }
        return node;
    }

    // ---------------------------------------------------------------- types

    private static final class Node {
        final String id;
        final Job job;
        final Set<String> dependencies;
        final List<Node> dependents = new ArrayList<>();

        // Guarded by lock.
        int remainingDependencies;
        JobStatus status = JobStatus.PENDING;
        Object value;
        Throwable error;
        /** Worker thread while run() executes, otherwise null. */
        Thread runner;

        /** Written under lock; volatile because the job reads it without the lock via isCancelled(). */
        volatile boolean cancelRequested;

        Node(String id, Job job, Set<String> dependencies) {
            this.id = id;
            this.job = job;
            this.dependencies = dependencies;
            this.remainingDependencies = dependencies.size();
        }
    }

    /** Immutable view handed to a job; dependency results are captured when the job starts. */
    private static final class Context implements JobContext {
        private final Node node;
        private final Map<String, Object> dependencyResults;

        Context(Node node, Map<String, Object> dependencyResults) {
            this.node = node;
            this.dependencyResults = dependencyResults;
        }

        @Override
        public Object resultOf(String jobId) {
            if (!node.dependencies.contains(jobId)) {
                throw new IllegalArgumentException(
                        "'" + jobId + "' is not a direct dependency of job '" + node.id + "'");
            }
            return dependencyResults.get(jobId);
        }

        @Override
        public boolean isCancelled() {
            return node.cancelRequested;
        }
    }
}
